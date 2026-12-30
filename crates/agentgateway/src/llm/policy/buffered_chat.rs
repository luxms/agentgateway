//! Bounded Chat Completions assembly and whole-field SSE replay.
//! The caller retains the upstream owner and enforces the absolute deadline.

use std::collections::{BTreeMap, BTreeSet};
use std::io::Write;
use std::ops::Range;

use agent_llm::parse::sse_decoder::{SseDecoder, SseFrame};
use agent_llm::types::completions;
use bytes::{Bytes, BytesMut};
use http_body_util::BodyExt;
use serde::Serialize;
use serde_json::{Map, Value, json};
use tokio_util::codec::Decoder;

use super::chat_events::{ChatEventState, FIELDS, SIGNATURES};

fn error(reason: &'static str) -> crate::http::Error {
	crate::http::Error::new(std::io::Error::other(reason))
}

struct Event {
	wire: Range<usize>,
	value: Value,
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
	limit: usize,
	trailers: Option<::http::HeaderMap>,
}

pub(crate) struct Replay {
	pub bytes: Bytes,
	pub trailers: Option<::http::HeaderMap>,
}

/// Collect through a borrowed owner so EOF does not finalize its accounting before guards run.
pub(crate) async fn collect<B>(
	body: &mut B,
	limit: usize,
) -> Result<BufferedChat, crate::http::Error>
where
	B: http_body::Body<Data = Bytes, Error = crate::http::Error> + Unpin,
{
	let mut wire = BytesMut::new();
	let mut trailers = None;
	let mut steps = 0;
	while let Some(frame) = body.frame().await {
		match frame?.into_data() {
			Ok(data) => {
				if data.len() > limit.saturating_sub(wire.len()) {
					return Err(error(
						"buffered Chat response exceeds the total wire budget",
					));
				}
				wire.extend_from_slice(&data);
			},
			Err(frame) => {
				trailers = Some(frame.into_trailers().expect("non-data frame is trailers"));
				break;
			},
		}
		steps += 1;
		if steps % 32 == 0 {
			tokio::task::yield_now().await;
		}
	}
	assemble(wire.freeze(), trailers, limit).await
}

async fn assemble(
	wire: Bytes,
	trailers: Option<::http::HeaderMap>,
	limit: usize,
) -> Result<BufferedChat, crate::http::Error> {
	let mut decoder = SseDecoder::new(limit);
	let mut input = BytesMut::from(wire.as_ref());
	let mut events = Vec::new();
	let mut positions = Vec::new();
	let mut protocol = ChatEventState::new(None);
	let mut messages = BTreeMap::<u64, Map<String, Value>>::new();
	let mut semantic_bytes = 0usize;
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
		events.push(Event {
			wire: start..end,
			value,
		});
		if events.len() % 32 == 0 {
			tokio::task::yield_now().await;
		}
	}
	protocol.validate_eof()?;
	let (mut metadata, choices) = protocol.into_parts();
	let canonical_choices: Vec<_> = choices
		.into_iter()
		.map(|(index, mut choice)| {
			let mut message = messages.remove(&index).unwrap_or_default();
			message.append(&mut choice.message_metadata);
			message.entry("role").or_insert_with(|| json!("assistant"));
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
		limit,
		trailers,
	})
}

impl BufferedChat {
	/// Coalesce changed fields once, preserving all untouched wire and event metadata.
	pub fn replay(mut self) -> Result<Replay, crate::http::Error> {
		let updated: Value = serde_json::from_slice(&bounded_json(&self.response, self.limit)?)
			.map_err(|_| error("invalid buffered Chat mutation"))?;
		let originals = self.original["choices"]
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
		if unchanged != self.original {
			return Err(error("buffered Chat mutation changed unsupported metadata"));
		}
		if changes.is_empty() {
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
		let mut output = LimitedWriter::new(self.limit);
		let mut offset = 0;
		for (index, event) in self.events.iter().enumerate() {
			output
				.write_all(&self.wire[offset..event.wire.start])
				.map_err(|_| error("buffered Chat replay exceeds output budget"))?;
			let raw = &self.wire[event.wire.clone()];
			if changed_events.contains(&index) {
				let data = bounded_json(&event.value, self.limit)?;
				replace_data(raw, &data, &mut output)?;
			} else {
				output
					.write_all(raw)
					.map_err(|_| error("buffered Chat replay exceeds output budget"))?;
			}
			offset = event.wire.end;
		}
		output
			.write_all(&self.wire[offset..])
			.map_err(|_| error("buffered Chat replay exceeds output budget"))?;
		Ok(Replay {
			bytes: output.bytes.into(),
			trailers: self.trailers,
		})
	}
}

struct LimitedWriter {
	bytes: Vec<u8>,
	limit: usize,
}
impl LimitedWriter {
	fn new(limit: usize) -> Self {
		Self {
			bytes: Vec::new(),
			limit,
		}
	}
}
impl Write for LimitedWriter {
	fn write(&mut self, data: &[u8]) -> std::io::Result<usize> {
		if data.len() > self.limit.saturating_sub(self.bytes.len()) {
			return Err(std::io::Error::other("buffer budget exceeded"));
		}
		self.bytes.extend_from_slice(data);
		Ok(data.len())
	}
	fn flush(&mut self) -> std::io::Result<()> {
		Ok(())
	}
}
fn bounded_json(value: &impl Serialize, limit: usize) -> Result<Vec<u8>, crate::http::Error> {
	let mut output = LimitedWriter::new(limit);
	serde_json::to_writer(&mut output, value)
		.map_err(|_| error("buffered Chat serialized content budget exceeded"))?;
	Ok(output.bytes)
}

fn replace_data(
	mut raw: &[u8],
	data: &[u8],
	output: &mut LimitedWriter,
) -> Result<(), crate::http::Error> {
	let write_error = |_| error("buffered Chat replay exceeds output budget");
	if let Some(rest) = raw.strip_prefix(b"\xef\xbb\xbf") {
		output.write_all(b"\xef\xbb\xbf").map_err(write_error)?;
		raw = rest;
	}
	let mut replaced = false;
	while !raw.is_empty() {
		let end = raw
			.iter()
			.position(|byte| matches!(byte, b'\r' | b'\n'))
			.unwrap_or(raw.len());
		let newline = if raw[end..].starts_with(b"\r\n") {
			2
		} else {
			usize::from(end < raw.len())
		};
		let next = end + newline;
		if raw[..end] == *b"data" || raw[..end].starts_with(b"data:") {
			if !replaced {
				output.write_all(b"data: ").map_err(write_error)?;
				output.write_all(data).map_err(write_error)?;
				output.write_all(&raw[end..next]).map_err(write_error)?;
				replaced = true;
			}
		} else {
			output.write_all(&raw[..next]).map_err(write_error)?;
		}
		raw = &raw[next..];
	}
	if !replaced {
		return Err(error("buffered Chat event has no writable data field"));
	}
	Ok(())
}

#[cfg(test)]
mod tests;
