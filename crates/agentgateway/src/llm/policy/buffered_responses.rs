//! Native Responses assembly and all-copy replay for explicit Buffered guards.
//! The caller owns the upstream body and absolute deadline throughout inspection.

use std::collections::{BTreeMap, BTreeSet};

use agent_llm::parse::sse_decoder::{SseDecoder, SseFrame};
use agent_llm::types::responses::typed::{OutputItem, OutputMessageContent};
use agent_llm::types::responses::{self};
use agent_llm::{LLMResponse, LogContentFields, ResponseText, ResponseType};
use bytes::{Bytes, BytesMut};
use serde_json::Value;
use tokio_util::codec::Decoder;

use super::buffered_sse::{Event, Replay, collect_wire, replay};
use super::responses_events::{Key, Kind, ResponsesEventState};
use super::streaming_replay::bounded_json;
use super::tool_arguments::{DecodeBudget, DecodedArguments};

fn error(reason: &'static str) -> crate::http::Error {
	crate::http::Error::new(std::io::Error::other(reason))
}

type DecodedTools = BTreeMap<Key, DecodedArguments>;

pub(crate) struct BufferedResponses {
	pub response: responses::Response,
	original: Value,
	wire: Bytes,
	events: Vec<Event>,
	protocol: ResponsesEventState,
	visitor_keys: Vec<Key>,
	tools: Option<DecodedTools>,
	limit: usize,
	trailers: Option<::http::HeaderMap>,
}

pub(crate) async fn collect<B>(
	body: &mut B,
	limit: usize,
) -> Result<BufferedResponses, crate::http::Error>
where
	B: http_body::Body<Data = Bytes, Error = crate::http::Error> + Unpin,
{
	collect_inner(body, limit, false).await
}

pub(crate) async fn collect_with_tools<B>(
	body: &mut B,
	limit: usize,
) -> Result<BufferedResponses, crate::http::Error>
where
	B: http_body::Body<Data = Bytes, Error = crate::http::Error> + Unpin,
{
	collect_inner(body, limit, true).await
}

async fn collect_inner<B>(
	body: &mut B,
	limit: usize,
	inspect_tools: bool,
) -> Result<BufferedResponses, crate::http::Error>
where
	B: http_body::Body<Data = Bytes, Error = crate::http::Error> + Unpin,
{
	let (wire, trailers) = collect_wire(body, limit).await?;
	let mut decoder = SseDecoder::new(limit).with_event_type();
	let mut input = BytesMut::from(wire.as_ref());
	let mut events = Vec::new();
	let mut protocol = if inspect_tools {
		ResponsesEventState::new_with_tools(limit)
	} else {
		ResponsesEventState::new(limit)
	};
	let mut canonical = None;
	loop {
		let start = wire.len() - input.len();
		let frame = decoder
			.decode_eof(&mut input)
			.map_err(|_| error("invalid or incomplete buffered Responses SSE framing"))?;
		let Some(frame) = frame else { break };
		let end = wire.len() - input.len();
		let data = match frame {
			SseFrame::Event(data) => data,
			SseFrame::TooLarge => return Err(error("buffered Responses SSE event exceeds its budget")),
		};
		let name = decoder
			.event_type()
			.filter(|name| !name.is_empty() && *name != b"event");
		if data.as_ref() == b"[DONE]" {
			if name.is_some() {
				return Err(error(
					"buffered Responses DONE has an incompatible event name",
				));
			}
			protocol.done()?;
			continue;
		}
		if events.len() >= (limit / 64).max(1) {
			return Err(error("buffered Responses event count limit exceeded"));
		}
		let value = super::streaming_json::from_slice(&data)
			.map_err(|_| error("invalid buffered Responses event JSON"))?;
		if name.is_some_and(|name| {
			value.get("type").and_then(Value::as_str).map(str::as_bytes) != Some(name)
		}) {
			return Err(error(
				"buffered Responses event name disagrees with JSON type",
			));
		}
		if let Some(response) = protocol.observe(&value, events.len())? {
			canonical = Some(response);
		}
		events.push(Event {
			wire: start..end,
			value,
		});
		if events.len() % 32 == 0 {
			tokio::task::yield_now().await;
		}
	}
	protocol.finish()?;
	let canonical = canonical.ok_or_else(|| error("buffered Responses has no terminal response"))?;
	let (response, original) = protocol.canonical(&canonical)?;
	// Follow native ResponseType visitation order, including excluded tool text.
	// This positional list is derived from the validated terminal structure, not arrival order.
	let mut visitor_keys = Vec::new();
	for (output, item) in original["output"]
		.as_array()
		.expect("typed output array")
		.iter()
		.enumerate()
	{
		match item["type"].as_str() {
			Some("message") => {
				for (part, value) in item["content"]
					.as_array()
					.expect("typed content array")
					.iter()
					.enumerate()
				{
					let kind = if value["type"] == "output_text" {
						Kind::Text
					} else {
						Kind::Refusal
					};
					visitor_keys.push(Key { output, part, kind });
				}
			},
			Some("reasoning") => {
				for (list, kind) in [("summary", Kind::Summary), ("content", Kind::Reasoning)] {
					if let Some(parts) = item[list].as_array() {
						for part in 0..parts.len() {
							visitor_keys.push(Key { output, part, kind });
						}
					}
				}
			},
			Some("function_call") => visitor_keys.push(Key {
				output,
				part: 0,
				kind: Kind::Arguments,
			}),
			Some("custom_tool_call") => visitor_keys.push(Key {
				output,
				part: 0,
				kind: Kind::ToolInput,
			}),
			_ => return Err(error("unsupported buffered Responses canonical item")),
		}
	}
	let tools = if inspect_tools {
		let plain_bytes = protocol
			.channels
			.iter()
			.filter(|(key, _)| key.kind != Kind::Arguments)
			.try_fold(0usize, |total, (_, field)| {
				total.checked_add(field.text.len())
			})
			.ok_or_else(|| error("buffered Responses decoded text budget exceeded"))?;
		let mut budget = DecodeBudget::with_text(plain_bytes);
		let mut tools = BTreeMap::new();
		for (key, field) in &protocol.channels {
			if key.kind == Kind::Arguments {
				tools.insert(
					*key,
					DecodedArguments::parse(field.text.clone(), limit, &mut budget)?,
				);
			}
		}
		Some(tools)
	} else {
		None
	};
	Ok(BufferedResponses {
		tools,
		response,
		original,
		wire,
		events,
		protocol,
		visitor_keys,
		limit,
		trailers,
	})
}

impl BufferedResponses {
	pub(crate) fn guard_response(&mut self) -> BufferedResponsesGuardResponse<'_> {
		BufferedResponsesGuardResponse {
			response: &mut self.response,
			original: &self.original,
			protocol: &self.protocol,
			visitor_keys: &self.visitor_keys,
			tools: self.tools.as_mut(),
			limit: self.limit,
		}
	}
	pub(crate) fn replay(mut self) -> Result<Replay, crate::http::Error> {
		let (_, changes) = prepare_mutation(
			&self.response,
			&self.original,
			&self.protocol,
			self.tools.as_ref(),
			self.limit,
		)?;
		// Every snapshot stores its own replacement. Reserve their aggregate before
		// cloning any expanded value; the final writer separately bounds escaped wire.
		let mut replacement_bytes = 0usize;
		for (ordinal, copy) in self.protocol.copies.iter().enumerate() {
			let Some(text) = changes.get(&copy.key) else {
				continue;
			};
			let first = emission_owner(copy.key, &self.protocol)?;
			if ordinal >= first && (!copy.append || ordinal == first) {
				replacement_bytes = replacement_bytes
					.checked_add(text.len())
					.filter(|bytes| *bytes <= self.limit)
					.ok_or_else(|| error("buffered Responses replacement copies exceed output budget"))?;
			}
		}
		let mut changed_events = BTreeSet::new();
		for (ordinal, copy) in self.protocol.copies.iter().enumerate() {
			let Some(text) = changes.get(&copy.key) else {
				continue;
			};
			let first = emission_owner(copy.key, &self.protocol)?;
			if ordinal < first {
				continue;
			}
			let replacement = if copy.append && ordinal != first {
				String::new()
			} else {
				text.clone()
			};
			copy.set(&mut self.events[copy.event].value, replacement);
			changed_events.insert(copy.event);
		}
		let bytes = if changed_events.is_empty() {
			self.wire
		} else {
			replay(&self.wire, &self.events, &changed_events, self.limit)?
		};
		Ok(Replay {
			bytes,
			trailers: self.trailers,
		})
	}
}

fn emission_owner(key: Key, protocol: &ResponsesEventState) -> Result<usize, crate::http::Error> {
	let field = &protocol.channels[&key];
	field
		.first
		.or(field.first_final)
		.ok_or_else(|| error("buffered Responses mutation has no emission position"))
}

fn changed_fields(
	original: &Value,
	updated: &Value,
	protocol: &ResponsesEventState,
	inspect_tools: bool,
) -> Result<BTreeMap<Key, String>, crate::http::Error> {
	let mut restored = updated.clone();
	let mut changed = BTreeMap::new();
	for (key, field) in &protocol.channels {
		let before = key.value(original);
		let after = key.value(updated);
		if before == after {
			continue;
		}
		if !key.kind.protected()
			&& !(inspect_tools && matches!(key.kind, Kind::Arguments | Kind::ToolInput))
		{
			return Err(error("buffered Responses cannot mutate excluded tool text"));
		}
		if field.immutable {
			return Err(error(
				"buffered Responses cannot mutate signed or annotated text",
			));
		}
		let (Some(before), Some(after)) = (before.as_str(), after.as_str()) else {
			return Err(error("unrepresentable buffered Responses field mutation"));
		};
		emission_owner(*key, protocol)?;
		key.set(&mut restored, before.to_owned());
		changed.insert(*key, after.to_owned());
	}
	if &restored != original {
		return Err(error(
			"unrepresentable buffered Responses metadata mutation",
		));
	}
	Ok(changed)
}

fn prepare_mutation(
	response: &responses::Response,
	original: &Value,
	protocol: &ResponsesEventState,
	tools: Option<&DecodedTools>,
	limit: usize,
) -> Result<(Vec<u8>, BTreeMap<Key, String>), crate::http::Error> {
	// Typed function arguments remain original while decoded leaves mutate. A
	// message can grow after a tool shrinks, so stage at original + final size.
	let staging = if tools.is_some() {
		limit
			.checked_mul(2)
			.ok_or_else(|| error("buffered Responses staging budget overflow"))?
	} else {
		limit
	};
	let bytes = bounded_json(response, staging)?;
	let mut updated: Value =
		serde_json::from_slice(&bytes).map_err(|_| error("invalid buffered Responses mutation"))?;
	if let Some(tools) = tools {
		let mut decoded = 0usize;
		let mut encoded = 0usize;
		for (key, field) in &protocol.channels {
			if let Some(arguments) = tools.get(key) {
				if key.value(&updated).as_str() != Some(arguments.source()) {
					return Err(error(
						"buffered Responses opaque arguments changed outside decoded view",
					));
				}
				if field.immutable && arguments.changed() {
					return Err(error(
						"buffered Responses cannot mutate signed tool arguments",
					));
				}
				decoded = arguments
					.current_decoded_bytes()
					.and_then(|n| decoded.checked_add(n))
					.filter(|n| *n <= limit)
					.ok_or_else(|| error("buffered Responses decoded text budget exceeded"))?;
				if let Some(text) = arguments.rewrite(limit.saturating_sub(encoded))? {
					encoded = encoded
						.checked_add(text.len())
						.filter(|n| *n <= limit)
						.ok_or_else(|| error("buffered Responses tool argument budget exceeded"))?;
					key.set(&mut updated, text);
				} else {
					encoded = encoded
						.checked_add(arguments.source_bytes())
						.filter(|n| *n <= limit)
						.ok_or_else(|| error("buffered Responses tool argument budget exceeded"))?;
				}
			} else {
				let text = key
					.value(&updated)
					.as_str()
					.ok_or_else(|| error("invalid buffered Responses text mapping"))?;
				decoded = decoded
					.checked_add(text.len())
					.filter(|n| *n <= limit)
					.ok_or_else(|| error("buffered Responses decoded text budget exceeded"))?;
			}
		}
	}
	let bytes = if tools.is_some() {
		bounded_json(&updated, limit)?
	} else {
		bytes
	};
	let changes = changed_fields(original, &updated, protocol, tools.is_some())?;
	Ok((bytes, changes))
}

pub(crate) struct BufferedResponsesGuardResponse<'a> {
	response: &'a mut responses::Response,
	original: &'a Value,
	protocol: &'a ResponsesEventState,
	visitor_keys: &'a [Key],
	tools: Option<&'a mut DecodedTools>,
	limit: usize,
}
impl ResponseType for BufferedResponsesGuardResponse<'_> {
	fn to_llm_response(&self, fields: LogContentFields) -> LLMResponse {
		self.response.to_llm_response(fields)
	}
	fn to_webhook_choices(&self) -> Vec<agent_llm::webhook::ResponseChoice> {
		self.response.to_webhook_choices()
	}
	fn set_webhook_choices(
		&mut self,
		choices: Vec<agent_llm::webhook::ResponseChoice>,
	) -> anyhow::Result<()> {
		let before = self.response.to_webhook_choices();
		anyhow::ensure!(
			choices.len() == before.len(),
			"buffered Responses webhook choice count changed"
		);
		let mut replacements = Vec::new();
		let mut choice_index = 0;
		let mut total = Some(0usize);
		self.visit_text_mut(&mut |_, text| total = total.and_then(|n| n.checked_add(text.len())));
		for (output, item) in self.response.output.iter().enumerate() {
			let OutputItem::Message(message) = item else {
				continue;
			};
			let after = &choices[choice_index];
			anyhow::ensure!(
				after.message.role == before[choice_index].message.role,
				"buffered Responses webhook role changed"
			);
			if after.message.content != before[choice_index].message.content {
				let mut text_parts = message
					.content
					.iter()
					.enumerate()
					.filter_map(|(part, value)| {
						if let OutputMessageContent::OutputText(text) = value {
							Some((part, text))
						} else {
							None
						}
					});
				let Some((part, old)) = text_parts.next() else {
					anyhow::bail!("buffered Responses webhook has no original content position");
				};
				anyhow::ensure!(
					text_parts.next().is_none(),
					"buffered Responses webhook multipart mutation is ambiguous"
				);
				let key = Key {
					output,
					part,
					kind: Kind::Text,
				};
				anyhow::ensure!(
					!self.protocol.channels[&key].immutable,
					"buffered Responses cannot mutate signed or annotated text"
				);
				emission_owner(key, self.protocol)?;
				total = total
					.and_then(|n| n.checked_sub(old.text.len()))
					.and_then(|n| n.checked_add(after.message.content.len()));
				replacements.push((output, part, after.message.content.to_string()));
			}
			choice_index += 1;
		}
		anyhow::ensure!(
			total.is_some_and(|n| n <= self.limit),
			"buffered Responses guard text limit exceeded"
		);
		for (output, part, replacement) in replacements {
			let OutputItem::Message(message) = &mut self.response.output[output] else {
				unreachable!("validated message position")
			};
			let OutputMessageContent::OutputText(text) = &mut message.content[part] else {
				unreachable!("validated text position")
			};
			text.text = replacement;
		}
		Ok(())
	}
	fn serialize(&self) -> serde_json::Result<Vec<u8>> {
		prepare_mutation(
			self.response,
			self.original,
			self.protocol,
			self.tools.as_deref(),
			self.limit,
		)
		.map(|(bytes, _)| bytes)
		.map_err(serde::ser::Error::custom)
	}
	fn visit_text_mut(&mut self, visitor: &mut dyn FnMut(ResponseText, &mut String)) {
		let mut index = 0;
		self.response.visit_text_mut(&mut |mut kind, text| {
			let key = self.visitor_keys.get(index);
			index += 1;
			if let Some(key) = key {
				kind.signed |= self.protocol.channels[key].immutable;
				if let Some(arguments) = self
					.tools
					.as_deref_mut()
					.and_then(|tools| tools.get_mut(key))
				{
					arguments.visit(&mut |leaf| visitor(kind, leaf));
					return;
				}
			}
			visitor(kind, text);
		});
	}
}
