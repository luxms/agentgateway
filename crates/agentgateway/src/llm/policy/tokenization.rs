use std::collections::{BTreeMap, HashMap};
use std::io::Write;
use std::sync::Arc;

use agent_llm::parse::sse_decoder::{SseDecoder, SseFrame};
use bytes::{Bytes, BytesMut};
use futures_util::StreamExt;
use http_body_util::BodyDataStream;
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::{Value, json};
use tokio_util::codec::Decoder;

use super::recognizers;
use super::streaming_replay::{LimitedWriter, replace_data};
use crate::llm::AIError;
use crate::llm::types::{RequestType, ResponseType};

/// Per-recognizer reversible tokenization. Omitted keys inherit from a broader scope.
#[derive(Debug, Clone, Default, Serialize)]
#[serde(transparent)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct Tokenization {
	pub recognizers: BTreeMap<String, bool>,
}

impl<'de> Deserialize<'de> for Tokenization {
	fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
		struct Visitor;
		impl<'de> serde::de::Visitor<'de> for Visitor {
			type Value = Tokenization;
			fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
				f.write_str("a map of recognizer IDs to booleans")
			}
			fn visit_map<M: serde::de::MapAccess<'de>>(
				self,
				mut map: M,
			) -> Result<Self::Value, M::Error> {
				let mut recognizers = BTreeMap::new();
				while let Some((id, enabled)) = map.next_entry::<String, bool>()? {
					if recognizers.insert(id.clone(), enabled).is_some() {
						return Err(serde::de::Error::custom(format!(
							"duplicate tokenization recognizer '{id}'"
						)));
					}
				}
				Ok(Tokenization { recognizers })
			}
		}
		deserializer.deserialize_map(Visitor)
	}
}

impl Tokenization {
	pub fn any_enabled(&self) -> bool {
		self.recognizers.values().any(|enabled| *enabled)
	}

	pub(crate) fn validate(&self) -> Result<(), String> {
		recognizers::validate_registry()?;
		for (id, enabled) in &self.recognizers {
			let descriptor = recognizers::descriptor(id).ok_or_else(|| {
				format!("tokenization recognizer '{id}' is not compiled into this gateway")
			})?;
			if *enabled && descriptor.tokenization.is_none() {
				return Err(format!("recognizer '{id}' does not support tokenization"));
			}
		}
		Ok(())
	}

	/// Apply only explicitly configured keys, preserving unrelated inherited values.
	pub(crate) fn overlay(&mut self, overrides: Self) {
		self.recognizers.extend(overrides.recognizers);
	}
}

struct TokenValue {
	tag: &'static str,
	original: String,
}

/// Request-owned storage shared by every tokenizing recognizer. Recognizers
/// return ranges; the provider sees issued markers, never the original-value map.
pub struct TokenStore {
	nonce: String,
	prefixes: BTreeMap<&'static str, String>,
	values: Vec<TokenValue>,
	indices: HashMap<(&'static str, String), usize>,
}

impl std::fmt::Debug for TokenStore {
	fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
		f.debug_struct("TokenStore")
			.field("count", &self.values.len())
			.finish_non_exhaustive()
	}
}

impl TokenStore {
	fn new() -> Self {
		Self {
			nonce: uuid::Uuid::new_v4().simple().to_string(),
			prefixes: BTreeMap::new(),
			values: Vec::new(),
			indices: HashMap::new(),
		}
	}

	fn issue(&mut self, tag: &'static str, original: &str) -> Result<String, AIError> {
		// Tags are registry-owned; keep this boundary defensive for future adapters.
		if !recognizers::valid_token_tag(tag) {
			return Err(AIError::UnsupportedContent);
		}
		let key = (tag, original.to_owned());
		let index = if let Some(index) = self.indices.get(&key) {
			*index
		} else {
			if self.values.len() == 4096 {
				return Err(AIError::RequestTooLarge);
			}
			let index = self.values.len();
			self.values.push(TokenValue {
				tag,
				original: original.to_owned(),
			});
			self.indices.insert(key, index);
			index
		};
		let prefix = self
			.prefixes
			.entry(tag)
			.or_insert_with(|| format!("<AGW_TOKEN_{tag}_{}_", self.nonce));
		Ok(format!("{prefix}{index}>"))
	}

	pub fn tokenize(
		req: &mut impl RequestType,
		configuration: &Tokenization,
	) -> Result<Arc<Self>, AIError> {
		configuration
			.validate()
			.map_err(|_| AIError::UnsupportedContent)?;
		let mut active = Vec::new();
		for (id, enabled) in &configuration.recognizers {
			if !enabled {
				continue;
			}
			let descriptor = recognizers::descriptor(id).ok_or(AIError::UnsupportedContent)?;
			let tag = descriptor
				.tokenization
				.ok_or(AIError::UnsupportedContent)?
				.tag;
			let recognizer = recognizers::get_by_id(id).ok_or(AIError::UnsupportedContent)?;
			active.push((tag, recognizer));
		}
		let mut tokens = Self::new();
		let mut failure = None;
		req.visit_text_mut(&mut |_, text| {
			if failure.is_some() {
				return;
			}
			match tokens.tokenize_text(text, &active) {
				Ok(Some(output)) => *text = output,
				Ok(None) => {},
				Err(error) => failure = Some(error),
			}
		});
		if let Some(error) = failure {
			return Err(error);
		}
		Ok(Arc::new(tokens))
	}

	fn tokenize_text(
		&mut self,
		text: &str,
		active: &[(&'static str, &dyn recognizers::Recognizer)],
	) -> Result<Option<String>, AIError> {
		// Inspect original text with every recognizer, never generated markers.
		let mut spans = Vec::new();
		for (priority, (tag, recognizer)) in active.iter().enumerate() {
			let findings: Vec<recognizers::RecognizerResult> = recognizer.recognize(text);
			for found in findings {
				if found.start >= found.end
					|| found.end > text.len()
					|| !text.is_char_boundary(found.start)
					|| !text.is_char_boundary(found.end)
				{
					return Err(AIError::UnsupportedContent);
				}
				spans.push((found.start, priority, found.end, *tag));
			}
		}
		// Resolve exact duplicates deterministically, but reject partial overlaps:
		// skipping a finding could expose its otherwise unprotected suffix.
		spans.sort_unstable();
		let mut previous = None;
		for &(start, _, stop, _) in &spans {
			if let Some((previous_start, previous_stop)) = previous
				&& start < previous_stop
				&& (start, stop) != (previous_start, previous_stop)
			{
				return Err(AIError::UnsupportedContent);
			}
			previous = Some((start, stop));
		}
		let mut output = String::new();
		let mut end = 0;
		for (start, _, stop, tag) in spans {
			if start < end {
				continue;
			}
			let token = self.issue(tag, &text[start..stop])?;
			output.push_str(&text[end..start]);
			output.push_str(&token);
			end = stop;
		}
		if end == 0 {
			return Ok(None);
		}
		output.push_str(&text[end..]);
		Ok(Some(output))
	}

	pub fn restore_response(&self, response: &mut dyn ResponseType) {
		response.visit_text_mut(&mut |context, text| {
			if !context.signed {
				*text = self.restore(text, &mut String::new(), true);
			}
		});
	}

	fn restore(&self, text: &str, pending: &mut String, finished: bool) -> String {
		let input = std::mem::take(pending) + text;
		let mut rest = input.as_str();
		let mut output = String::new();
		while let Some((start, tag, prefix)) = self
			.prefixes
			.iter()
			.filter_map(|(tag, prefix)| rest.find(prefix).map(|start| (start, *tag, prefix)))
			.min_by_key(|(start, _, _)| *start)
		{
			output.push_str(&rest[..start]);
			rest = &rest[start..];
			let tail = &rest[prefix.len()..];
			let digits_end = tail.bytes().take_while(u8::is_ascii_digit).count();
			let suffix = &tail[digits_end..];
			if digits_end > 0 && suffix.starts_with('>') {
				let digits = &tail[..digits_end];
				let size = prefix.len() + digits_end + 1;
				let value = digits
					.parse::<usize>()
					.ok()
					.filter(|index| index.to_string() == digits)
					.and_then(|index| self.values.get(index))
					.filter(|value| value.tag == tag);
				output.push_str(
					value
						.map(|value| value.original.as_str())
						.unwrap_or(&rest[..size]),
				);
				rest = &rest[size..];
			} else if !finished && digits_end <= 20 && suffix.is_empty() {
				pending.push_str(rest);
				return output;
			} else {
				output.push_str(&rest[..prefix.len()]);
				rest = tail;
			}
		}
		let hold = if finished {
			0
		} else {
			self
				.prefixes
				.values()
				.filter_map(|prefix| {
					(1..prefix.len())
						.rev()
						.find(|&n| rest.ends_with(&prefix[..n]))
				})
				.max()
				.unwrap_or(0)
		};
		output.push_str(&rest[..rest.len() - hold]);
		pending.push_str(&rest[rest.len() - hold..]);
		output
	}

	pub fn restore_stream(
		self: Arc<Self>,
		body: agent_http::RawBody,
		limit: usize,
	) -> agent_http::RawBody {
		if self.values.is_empty() {
			return body;
		}
		let state = SseRestorer {
			body: BodyDataStream::new(body),
			decoder: SseDecoder::new(limit),
			buffer: BytesMut::new(),
			wire: BytesMut::new(),
			tokens: StreamTokens {
				tokens: self,
				pending: BTreeMap::new(),
			},
			eof: false,
		};
		agent_http::RawBody::from_stream(futures_util::stream::try_unfold(
			state,
			move |mut state| async move {
				loop {
					let before = state.buffer.len();
					let frame = if state.eof {
						state.decoder.decode_eof(&mut state.buffer)
					} else {
						state.decoder.decode(&mut state.buffer)
					}
					.map_err(|_| stream_error())?;
					let wire = state.wire.split_to(before - state.buffer.len()).freeze();
					match frame {
						Some(SseFrame::TooLarge) => return Err(stream_error()),
						Some(SseFrame::Event(data)) => {
							let data = if data.as_ref() == b"[DONE]" {
								state.tokens.check_finished()?;
								data
							} else {
								let mut value: Value = serde_json::from_slice(&data).map_err(|_| stream_error())?;
								state.tokens.restore_event(&mut value)?;
								serde_json::to_vec(&value)
									.map_err(|_| stream_error())?
									.into()
							};
							let encoded = replace_sse_data(&wire, &data, state.eof)?;
							return Ok(Some((encoded, state)));
						},
						None if !wire.is_empty() => return Ok(Some((wire, state))),
						None => {},
					}
					if state.eof {
						state.tokens.check_finished()?;
						return Ok(None);
					}
					match state.body.next().await {
						Some(Ok(bytes)) => {
							state.buffer.extend_from_slice(&bytes);
							state.wire.extend_from_slice(&bytes);
						},
						Some(Err(_)) => return Err(stream_error()),
						None => state.eof = true,
					}
				}
			},
		))
	}
}

struct SseRestorer {
	body: BodyDataStream<agent_http::RawBody>,
	decoder: SseDecoder,
	buffer: BytesMut,
	wire: BytesMut,
	tokens: StreamTokens,
	eof: bool,
}

fn replace_sse_data(wire: &[u8], data: &[u8], eof: bool) -> Result<Bytes, std::io::Error> {
	// The decoder has confirmed a data event. Preserve its framing through the
	// same helper as guard replay, retaining the restorer's EOF delimiter.
	let limit = wire
		.len()
		.checked_add(data.len())
		.and_then(|n| n.checked_add(8))
		.ok_or_else(stream_error)?;
	let mut output = LimitedWriter::new(limit);
	replace_data(wire, data, &mut output).map_err(|_| stream_error())?;
	if eof {
		output.write_all(b"\n\n").map_err(|_| stream_error())?;
	}
	Ok(output.into_bytes().into())
}

fn stream_error() -> std::io::Error {
	std::io::Error::other("invalid or incomplete tokenized Chat Completions stream")
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Channel {
	Text(String),
	Tool(u64, String, String),
	Function,
}

struct StreamTokens {
	tokens: Arc<TokenStore>,
	pending: BTreeMap<(u64, Channel), String>,
}

impl StreamTokens {
	fn check_finished(&self) -> Result<(), std::io::Error> {
		if self.pending.values().any(|value| !value.is_empty()) {
			return Err(stream_error());
		}
		Ok(())
	}

	fn restore_text(
		&mut self,
		choice: u64,
		channel: Channel,
		value: &mut Value,
	) -> Result<(), std::io::Error> {
		let Some(text) = value.as_str() else {
			return Ok(());
		};
		let key = (choice, channel);
		if self.pending.len() >= 1024 && !self.pending.contains_key(&key) {
			return Err(stream_error());
		}
		let pending = self.pending.entry(key).or_default();
		*value = self.tokens.restore(text, pending, false).into();
		Ok(())
	}

	fn restore_event(&mut self, event: &mut Value) -> Result<(), std::io::Error> {
		if event.get("error").is_some() {
			self.pending.clear();
			return Ok(());
		}
		let Some(choices) = event.get_mut("choices").and_then(Value::as_array_mut) else {
			return Ok(());
		};
		for choice in choices {
			let index = choice
				.get("index")
				.and_then(Value::as_u64)
				.ok_or_else(stream_error)?;
			let finished = choice.get("finish_reason").is_some_and(|v| !v.is_null());
			if choice.get("delta").is_none() {
				choice["delta"] = json!({});
			}
			let delta = &mut choice["delta"];
			if !delta.is_object() {
				return Err(stream_error());
			}
			for field in ["content", "reasoning_content", "reasoning", "refusal"] {
				if let Some(value) = delta.get_mut(field) {
					self.restore_text(index, Channel::Text(field.to_owned()), value)?;
				}
			}
			if let Some(calls) = delta.get_mut("tool_calls").and_then(Value::as_array_mut) {
				for call in calls {
					if !call.is_object() {
						return Err(stream_error());
					}
					let tool = call
						.get("index")
						.and_then(Value::as_u64)
						.ok_or_else(stream_error)?;
					for (kind, field) in [("function", "arguments"), ("custom", "input")] {
						if let Some(value) = call.get_mut(kind).and_then(|v| v.get_mut(field)) {
							self.restore_text(
								index,
								Channel::Tool(tool, kind.to_owned(), field.to_owned()),
								value,
							)?;
						}
					}
				}
			}
			if let Some(value) = delta
				.get_mut("function_call")
				.and_then(|v| v.get_mut("arguments"))
			{
				self.restore_text(index, Channel::Function, value)?;
			}
			if finished {
				let keys: Vec<_> = self
					.pending
					.keys()
					.filter(|(i, _)| *i == index)
					.cloned()
					.collect();
				for key in keys {
					let tail = self.pending.remove(&key).unwrap_or_default();
					if tail.is_empty() {
						continue;
					}
					let target = match key.1 {
						Channel::Text(field) => &mut delta[field],
						Channel::Function => {
							if delta.get("function_call").is_some_and(|v| !v.is_object()) {
								return Err(stream_error());
							}
							if delta.get("function_call").is_none() {
								delta["function_call"] = json!({});
							}
							&mut delta["function_call"]["arguments"]
						},
						Channel::Tool(tool, kind, field) => {
							if delta.get("tool_calls").is_none() {
								delta["tool_calls"] = json!([]);
							}
							let calls = delta["tool_calls"]
								.as_array_mut()
								.ok_or_else(stream_error)?;
							let pos = calls.iter().position(|c| c["index"].as_u64() == Some(tool));
							let pos = pos.unwrap_or_else(|| {
								calls.push(json!({"index":tool}));
								calls.len() - 1
							});
							if calls[pos].get(&kind).is_some_and(|v| !v.is_object()) {
								return Err(stream_error());
							}
							if calls[pos].get(&kind).is_none() {
								calls[pos][&kind] = json!({});
							}
							&mut calls[pos][kind][field]
						},
					};
					*target = (target.as_str().unwrap_or_default().to_owned() + &tail).into();
				}
			}
		}
		Ok(())
	}
}

#[cfg(all(test, feature = "recognizer-email"))]
#[path = "tokenization_tests.rs"]
mod tests;

#[cfg(test)]
#[path = "token_store_tests.rs"]
mod store_tests;
