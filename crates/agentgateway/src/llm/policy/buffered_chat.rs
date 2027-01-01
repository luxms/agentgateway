//! Bounded Chat Completions assembly and whole-field SSE replay.
//! The caller retains the upstream owner and enforces the absolute deadline.

use std::collections::{BTreeMap, BTreeSet};

use agent_llm::parse::sse_decoder::{SseDecoder, SseFrame};
use agent_llm::types::completions;
use agent_llm::{ContentScope, LLMResponse, LogContentFields, ResponseText, ResponseType};
use bytes::{Bytes, BytesMut};
use serde_json::{Map, Value, json};
use tokio_util::codec::Decoder;

use super::buffered_sse::{Event, Replay, collect_wire, replay};
use super::chat_events::{ChatEventState, FIELDS, SIGNATURES};
use super::chat_tool_events::ChatToolEvents;
use super::streaming_replay::bounded_json;

fn error(reason: &'static str) -> crate::http::Error {
	crate::http::Error::new(std::io::Error::other(reason))
}

struct FieldPosition {
	event: usize,
	choice: usize,
	field: &'static str,
	index: u64,
}

pub(crate) struct BufferedChat {
	pub response: completions::Response,
	original: Value,
	wire: Bytes,
	events: Vec<Event>,
	fields: Vec<FieldPosition>,
	tools: Option<ChatToolEvents>,
	limit: usize,
	trailers: Option<::http::HeaderMap>,
}

/// Collect through a borrowed owner so EOF does not finalize its accounting before guards run.
pub(crate) async fn collect<B>(
	body: &mut B,
	limit: usize,
) -> Result<BufferedChat, crate::http::Error>
where
	B: http_body::Body<Data = Bytes, Error = crate::http::Error> + Unpin,
{
	let (wire, trailers) = collect_wire(body, limit).await?;
	assemble(wire, trailers, limit, false).await
}

/// Explicit decoded ToolInput reference. Messages-only callers keep `collect`.
pub(crate) async fn collect_with_tools<B>(
	body: &mut B,
	limit: usize,
) -> Result<BufferedChat, crate::http::Error>
where
	B: http_body::Body<Data = Bytes, Error = crate::http::Error> + Unpin,
{
	let (wire, trailers) = collect_wire(body, limit).await?;
	assemble(wire, trailers, limit, true).await
}

async fn assemble(
	wire: Bytes,
	trailers: Option<::http::HeaderMap>,
	limit: usize,
	with_tools: bool,
) -> Result<BufferedChat, crate::http::Error> {
	let mut decoder = SseDecoder::new(limit);
	let mut input = BytesMut::from(wire.as_ref());
	let mut events = Vec::new();
	let mut positions = Vec::new();
	let mut protocol = ChatEventState::new(None);
	let mut messages = BTreeMap::<u64, Map<String, Value>>::new();
	let mut semantic_bytes = 0usize;
	let mut tools = with_tools.then(|| ChatToolEvents::new(limit));
	let max_entries = (limit / 64).max(1);
	let max_fields = (limit / 16).max(1);
	loop {
		let start = wire.len() - input.len();
		let frame = decoder
			.decode_eof(&mut input)
			.map_err(|_| error("invalid or incomplete buffered Chat SSE framing"))?;
		let Some(frame) = frame else { break };
		let end = wire.len() - input.len();
		let data = match frame {
			SseFrame::Event(data) => data,
			SseFrame::TooLarge => return Err(error("buffered Chat SSE event exceeds its budget")),
		};
		if data.as_ref() == b"[DONE]" {
			protocol.observe_done()?;
			// Keep its range out of mutable events; unchanged wire is replayed between records.
			continue;
		}
		if events.len() >= max_entries {
			return Err(error("buffered Chat event count limit exceeded"));
		}
		let value = super::streaming_json::from_slice(&data)
			.map_err(|_| error("invalid buffered Chat event JSON"))?;
		protocol.observe_json(&value, max_entries, |field| {
			semantic_bytes = semantic_bytes
				.checked_add(field.text.len())
				.filter(|bytes| *bytes <= limit)
				.ok_or_else(|| error("buffered Chat semantic text budget exceeded"))?;
			if positions.len() >= max_fields {
				return Err(error("buffered Chat field count limit exceeded"));
			}
			let target = messages
				.entry(field.choice_index)
				.or_default()
				.entry(field.field)
				.or_insert_with(|| Value::String(String::new()));
			if let Value::String(target) = target {
				target.push_str(field.text);
			} else {
				return Err(error("inconsistent buffered Chat message field"));
			}
			positions.push(FieldPosition {
				event: events.len(),
				choice: field.choice_position,
				field: field.field,
				index: field.choice_index,
			});
			Ok(())
		})?;
		if let Some(tools) = &mut tools {
			tools.observe(&value, events.len())?;
		}
		events.push(Event {
			wire: start..end,
			value,
		});
		if events.len() % 32 == 0 {
			tokio::task::yield_now().await;
		}
	}
	protocol.validate_eof()?;
	if let Some(tools) = &mut tools {
		tools.finish(semantic_bytes)?;
	}
	let (mut metadata, choices) = protocol.into_parts();
	let canonical_choices: Vec<_> = choices
		.into_iter()
		.map(|(index, mut choice)| {
			let mut message = messages.remove(&index).unwrap_or_default();
			message.append(&mut choice.message_metadata);
			message.entry("role").or_insert_with(|| json!("assistant"));
			if let Some(tools) = &tools {
				tools.insert_canonical(index, &mut message);
			}
			json!({"index": index, "message": message, "finish_reason": choice.finish_reason})
		})
		.collect();
	metadata.entry("model").or_insert_with(|| json!(""));
	metadata.insert("choices".into(), Value::Array(canonical_choices));
	let canonical = Value::Object(metadata);
	let canonical_bytes = bounded_json(&canonical, limit)?;
	let response: completions::Response = serde_json::from_slice(&canonical_bytes)
		.map_err(|_| error("invalid buffered Chat response metadata"))?;
	let original = serde_json::from_slice(&bounded_json(&response, limit)?)
		.map_err(|_| error("invalid buffered Chat canonical response"))?;
	Ok(BufferedChat {
		response,
		original,
		wire,
		events,
		fields: positions,
		tools,
		limit,
		trailers,
	})
}

impl BufferedChat {
	pub(crate) fn guard_response(&mut self) -> BufferedGuardResponse<'_> {
		BufferedGuardResponse {
			response: &mut self.response,
			original: &self.original,
			tools: self.tools.as_mut(),
			limit: self.limit,
		}
	}
	/// Coalesce changed fields once, preserving all untouched wire and event metadata.
	pub fn replay(mut self) -> Result<Replay, crate::http::Error> {
		if self.tools.is_some() {
			self
				.guard_response()
				.serialize()
				.map_err(|_| error("invalid or over-budget buffered Chat mutation"))?;
		}
		let staging_limit = canonical_staging_limit(self.limit, self.tools.is_some())?;
		let updated: Value = serde_json::from_slice(&bounded_json(&self.response, staging_limit)?)
			.map_err(|_| error("invalid buffered Chat mutation"))?;
		let changes = changed_fields(&self.original, &updated)?;
		if changes.is_empty() && self.tools.is_none() {
			return Ok(Replay {
				bytes: self.wire,
				trailers: self.trailers,
			});
		}
		let mut applied = BTreeSet::new();
		let mut changed_events = BTreeSet::new();
		for field in &self.fields {
			let key = (field.index, field.field);
			if let Some(text) = changes.get(&key) {
				let replacement = if applied.insert(key) {
					text.clone()
				} else {
					String::new()
				};
				self.events[field.event].value["choices"][field.choice]["delta"][field.field] =
					Value::String(replacement);
				changed_events.insert(field.event);
			}
		}
		if applied.len() != changes.len() {
			return Err(error("buffered Chat mutation cannot be projected"));
		}
		if let Some(tools) = &self.tools {
			tools.replay(&mut self.events, &mut changed_events)?;
		}
		if changed_events.is_empty() {
			return Ok(Replay {
				bytes: self.wire,
				trailers: self.trailers,
			});
		}
		Ok(Replay {
			bytes: replay(&self.wire, &self.events, &changed_events, self.limit)?,
			trailers: self.trailers,
		})
	}
}

/// The complete guard loop sees the same response visitors, with stricter mutation
/// and serialization boundaries for SSE replay. Ordinary response types are unchanged.
pub(crate) struct BufferedGuardResponse<'a> {
	response: &'a mut completions::Response,
	original: &'a Value,
	tools: Option<&'a mut ChatToolEvents>,
	limit: usize,
}

impl ResponseType for BufferedGuardResponse<'_> {
	fn to_llm_response(&self, fields: LogContentFields) -> LLMResponse {
		// Runtime takes the validated original response context before guards run.
		// Sidecar mutations are serialized for subsequent guards/replay; this is
		// not a promise of sanitized post-mutation tool telemetry.
		self.response.to_llm_response(fields)
	}
	fn to_webhook_choices(&self) -> Vec<agent_llm::webhook::ResponseChoice> {
		self.response.to_webhook_choices()
	}
	fn set_webhook_choices(
		&mut self,
		choices: Vec<agent_llm::webhook::ResponseChoice>,
	) -> anyhow::Result<()> {
		anyhow::ensure!(
			choices.len() == self.response.choices.len(),
			"buffered webhook choice count changed"
		);
		// Check the whole positional mapping before applying any replacement.
		for (before, after) in self.response.choices.iter().zip(&choices) {
			let role = before.message.role.as_deref().unwrap_or_default();
			anyhow::ensure!(
				after.message.role.as_str() == role,
				"buffered webhook role changed"
			);
			match &before.message.content {
				Some(completions::ResponseContent::Text(_)) => {},
				None if after.message.content.is_empty() => {},
				_ => anyhow::bail!("buffered webhook mutation has no original content position"),
			}
		}
		let mut total = Some(0usize);
		self.response.visit_text_mut(&mut |kind, text| {
			if self.tools.is_none() || kind.scope != ContentScope::ToolInput {
				total = total.and_then(|n| n.checked_add(text.len()));
			}
		});
		if let Some(tools) = &self.tools {
			total = total.and_then(|n| n.checked_add(tools.text_bytes()?));
		}
		for before in &self.response.choices {
			if let Some(completions::ResponseContent::Text(text)) = &before.message.content {
				total = total.and_then(|n| n.checked_sub(text.len()));
			}
		}
		for after in &choices {
			total = total.and_then(|n| n.checked_add(after.message.content.len()));
		}
		anyhow::ensure!(
			total.is_some_and(|n| n <= self.limit),
			"buffered guard text limit exceeded"
		);
		for (before, after) in self.response.choices.iter_mut().zip(choices) {
			if let Some(completions::ResponseContent::Text(content)) = &mut before.message.content {
				*content = after.message.content.to_string();
			}
		}
		Ok(())
	}
	fn serialize(&self) -> serde_json::Result<Vec<u8>> {
		let staging_limit = canonical_staging_limit(self.limit, self.tools.is_some())
			.map_err(serde::ser::Error::custom)?;
		let bytes = bounded_json(self.response, staging_limit).map_err(serde::ser::Error::custom)?;
		let mut updated = serde_json::from_slice(&bytes)?;
		changed_fields(self.original, &updated).map_err(serde::ser::Error::custom)?;
		if let Some(tools) = &self.tools {
			let messages = message_text_bytes(&updated).map_err(serde::ser::Error::custom)?;
			if !tools
				.text_bytes()
				.and_then(|n| n.checked_add(messages))
				.is_some_and(|n| n <= self.limit)
			{
				return Err(serde::ser::Error::custom(
					"buffered Chat message and tool text budget exceeded",
				));
			}
			tools
				.update_canonical(&mut updated)
				.map_err(serde::ser::Error::custom)?;
			return bounded_json(&updated, self.limit).map_err(serde::ser::Error::custom);
		}
		Ok(bytes)
	}
	fn visit_text_mut(&mut self, visitor: &mut dyn FnMut(ResponseText, &mut String)) {
		if let Some(tools) = &mut self.tools {
			self.response.visit_text_mut(&mut |kind, text| {
				if kind.scope != ContentScope::ToolInput {
					visitor(kind, text);
				}
			});
			tools.visit(visitor);
		} else {
			self.response.visit_text_mut(visitor);
		}
	}
}

// Tool trees may shrink before a later guard grows Messages. The unsynchronized
// typed view still contains original argument strings (at most B); any feasible
// final non-tool portion is at most B. Only that intermediate gets checked 2B.
fn canonical_staging_limit(limit: usize, tools: bool) -> Result<usize, crate::http::Error> {
	if tools {
		limit
			.checked_mul(2)
			.ok_or_else(|| error("Chat canonical staging budget overflow"))
	} else {
		Ok(limit)
	}
}

fn message_text_bytes(value: &Value) -> Result<usize, crate::http::Error> {
	let mut total = 0usize;
	for choice in value["choices"]
		.as_array()
		.ok_or_else(|| error("invalid Chat canonical choices"))?
	{
		for field in FIELDS {
			if let Some(text) = choice["message"].get(field).and_then(Value::as_str) {
				total = total
					.checked_add(text.len())
					.ok_or_else(|| error("Chat message size overflow"))?;
			}
		}
	}
	Ok(total)
}

fn changed_fields(
	original: &Value,
	updated: &Value,
) -> Result<BTreeMap<(u64, &'static str), String>, crate::http::Error> {
	let originals = original["choices"]
		.as_array()
		.expect("typed response choices");
	let updates = updated["choices"]
		.as_array()
		.expect("typed response choices");
	if originals.len() != updates.len() {
		return Err(error("unrepresentable buffered Chat choice mutation"));
	}
	let mut unchanged = updated.clone();
	let mut changes = BTreeMap::<(u64, &'static str), String>::new();
	for (position, (before, after)) in originals.iter().zip(updates).enumerate() {
		let index = before["index"].as_u64().expect("validated choice index");
		let signed = SIGNATURES.iter().any(|key| {
			before["message"]
				.get(*key)
				.is_some_and(|value| !value.is_null() && value.as_str() != Some(""))
		});
		for field in FIELDS {
			let old = before["message"].get(field);
			let new = after["message"].get(field);
			if old == new {
				continue;
			}
			if signed && matches!(field, "reasoning" | "reasoning_content") {
				return Err(error("buffered Chat cannot mutate signed reasoning"));
			}
			let Some(Value::String(text)) = new else {
				return Err(error("unrepresentable buffered Chat field mutation"));
			};
			if !old.is_some_and(Value::is_string) {
				return Err(error(
					"buffered Chat mutation has no original field position",
				));
			}
			changes.insert((index, field), text.clone());
			unchanged["choices"][position]["message"][field] = old.expect("original string").clone();
		}
	}
	if &unchanged != original {
		return Err(error("buffered Chat mutation changed unsupported metadata"));
	}
	Ok(changes)
}

#[cfg(all(test, feature = "recognizer-ssn"))]
mod tests;

#[cfg(test)]
mod tool_tests {
	use super::*;

	fn wire(arguments: &str) -> Bytes {
		let value = json!({"id":"chat","model":"m","choices":[{"index":0,"delta":{
			"role":"assistant","content":"message@example.com",
			"tool_calls":[{"index":7,"id":"call","type":"function","function":{"name":"lookup","arguments":arguments}}]
		},"finish_reason":"tool_calls"}]});
		Bytes::from(format!(
			": retained\r\ndata: {value}\r\n\r\ndata: [DONE]\r\n\r\n"
		))
	}

	#[tokio::test]
	async fn buffered_tool_opt_in_preserves_ordinary_opaque_arguments() {
		let original = wire("not JSON");
		assert!(assemble(original.clone(), None, 8192, false).await.is_ok());
		assert!(assemble(original, None, 8192, true).await.is_err());
		let original = wire(r#" { "leaf" : "alice\u0040example.com", "n":123 } "#);
		let mut collected = assemble(original.clone(), None, 8192, true).await.unwrap();
		let mut texts = Vec::new();
		collected
			.guard_response()
			.visit_text_mut(&mut |kind, text| texts.push((kind.scope, text.clone())));
		assert_eq!(
			texts,
			[
				(ContentScope::Messages, "message@example.com".into()),
				(ContentScope::ToolInput, "alice@example.com".into())
			]
		);
		assert_eq!(collected.replay().unwrap().bytes, original);
	}

	#[tokio::test]
	async fn buffered_tool_mutation_serializes_decoded_leaves_and_replays_valid_json() {
		let mut collected = assemble(
			wire(r#"{"key@example.com":["alice\u0040example.com",123]}"#),
			None,
			8192,
			true,
		)
		.await
		.unwrap();
		let mut guard = collected.guard_response();
		guard.visit_text_mut(&mut |kind, text| {
			if kind.scope == ContentScope::ToolInput {
				*text = "<EMAIL>\"\\\n".into();
			}
		});
		let canonical: Value = serde_json::from_slice(&guard.serialize().unwrap()).unwrap();
		assert_eq!(
			canonical["choices"][0]["message"]["content"],
			"message@example.com"
		);
		let args = canonical["choices"][0]["message"]["tool_calls"][0]["function"]["arguments"]
			.as_str()
			.unwrap();
		assert_eq!(
			super::super::streaming_json::from_slice(args.as_bytes()).unwrap(),
			json!({"key@example.com":["<EMAIL>\"\\\n",123]})
		);
		let output = collected.replay().unwrap().bytes;
		let replayed = assemble(output, None, 8192, true).await.unwrap();
		assert_eq!(
			replayed.response.choices[0].message.rest["tool_calls"][0]["function"]["arguments"],
			args
		);
	}

	#[tokio::test]
	async fn buffered_tool_canonical_metadata_and_aggregate_growth_cannot_bypass_manifest() {
		let mut collected = assemble(wire(r#"{"leaf":"safe"}"#), None, 8192, true)
			.await
			.unwrap();
		collected.response.choices[0].message.rest["tool_calls"][0]["id"] = json!("different");
		assert!(collected.guard_response().serialize().is_err());
		let mut collected = assemble(wire(r#"{"leaf":"safe"}"#), None, 8192, true)
			.await
			.unwrap();
		collected
			.guard_response()
			.visit_text_mut(&mut |kind, text| {
				if kind.scope == ContentScope::ToolInput {
					*text = "x".repeat(8192);
				}
			});
		assert!(collected.guard_response().serialize().is_err());
		assert!(collected.replay().is_err());
	}
	#[tokio::test]
	async fn buffered_tool_shrink_then_message_growth_uses_final_canonical_budget() {
		let original_args = serde_json::to_string(&"x".repeat(4000)).unwrap();
		let mut collected = assemble(wire(&original_args), None, 8192, true)
			.await
			.unwrap();
		collected
			.guard_response()
			.visit_text_mut(&mut |kind, text| {
				if kind.scope == ContentScope::ToolInput {
					text.clear();
				} else {
					*text = "m".repeat(5000);
				}
			});
		assert!(
			bounded_json(&collected.response, 8192).is_err(),
			"stale args plus new Messages exceed B"
		);
		assert!(collected.guard_response().serialize().unwrap().len() <= 8192);
		assert!(collected.replay().unwrap().bytes.len() <= 8192);
	}
}
