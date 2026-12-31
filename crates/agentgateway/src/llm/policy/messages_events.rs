//! Strict native Messages block identities and original text destinations.
//! Raw indices need not be contiguous; canonical slots follow their sorted order.

use std::collections::BTreeMap;

use serde_json::Value;

use super::streaming_replay::bounded_json;

type Error = crate::http::Error;
fn error(reason: &'static str) -> Error {
	Error::new(std::io::Error::other(reason))
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Kind {
	Text,
	Thinking,
	Tool,
	Redacted,
}
impl Kind {
	pub(super) fn field(self) -> Option<&'static str> {
		match self {
			Self::Text => Some("text"),
			Self::Thinking => Some("thinking"),
			_ => None,
		}
	}
}
#[derive(Clone, Copy)]
pub(super) enum Location {
	Start,
	Delta,
}
#[derive(Clone)]
pub(super) struct Copy {
	pub event: usize,
	pub index: u64,
	pub location: Location,
	pub field: &'static str,
}
impl Copy {
	pub(super) fn set(&self, value: &mut Value, text: String) {
		let parent = match self.location {
			Location::Start => "content_block",
			Location::Delta => "delta",
		};
		value[parent][self.field] = Value::String(text);
	}
}
pub(super) struct Block {
	pub kind: Kind,
	pub value: Value,
	pub immutable: bool,
	pub closed: bool,
	pub first_copy: Option<usize>,
	tool_json: Option<String>,
}
pub(super) struct MessagesEventState {
	pub blocks: BTreeMap<u64, Block>,
	pub copies: Vec<Copy>,
	message: Option<Value>,
	delta_seen: bool,
	stopped: bool,
	limit: usize,
	retained_bytes: usize,
	semantic_bytes: usize,
}
impl MessagesEventState {
	pub(super) fn new(limit: usize) -> Self {
		Self {
			blocks: BTreeMap::new(),
			copies: Vec::new(),
			message: None,
			delta_seen: false,
			stopped: false,
			limit,
			retained_bytes: 0,
			semantic_bytes: 0,
		}
	}
	fn charge(&mut self, bytes: usize) -> Result<(), Error> {
		self.retained_bytes = self
			.retained_bytes
			.checked_add(bytes)
			.filter(|n| *n <= self.limit)
			.ok_or_else(|| error("Messages retained content exceeds budget"))?;
		Ok(())
	}
	fn text_charge(&mut self, bytes: usize) -> Result<(), Error> {
		self.semantic_bytes = self
			.semantic_bytes
			.checked_add(bytes)
			.filter(|n| *n <= self.limit)
			.ok_or_else(|| error("Messages text exceeds budget"))?;
		Ok(())
	}
	fn record(
		&mut self,
		index: u64,
		event: usize,
		location: Location,
		field: &'static str,
	) -> Result<(), Error> {
		if self.copies.len() >= (self.limit / 64).max(1) {
			return Err(error("Messages text-copy count exceeds budget"));
		}
		let block = self.blocks.get_mut(&index).expect("registered block");
		block.first_copy.get_or_insert(self.copies.len());
		self.copies.push(Copy {
			event,
			index,
			location,
			field,
		});
		Ok(())
	}
	pub(super) fn observe(&mut self, value: &Value, event: usize) -> Result<(), Error> {
		let object = value
			.as_object()
			.ok_or_else(|| error("Messages event must be an object"))?;
		unsupported_state(value)?;
		let kind = string(value, "type")?;
		if self.stopped {
			return Err(error("Messages event follows message_stop"));
		}
		if kind == "ping" {
			return Ok(());
		}
		if kind == "message_start" {
			if self.message.is_some() {
				return Err(error("duplicate Messages message_start"));
			}
			let message = object
				.get("message")
				.filter(|v| v.is_object())
				.ok_or_else(|| error("invalid Messages message_start"))?;
			unsupported_state(message)?;
			if string(message, "type")? != "message"
				|| string(message, "role")? != "assistant"
				|| message["content"].as_array().is_none_or(|v| !v.is_empty())
				|| message.get("stop_reason").is_some_and(|v| !v.is_null())
				|| message.get("stop_sequence").is_some_and(|v| !v.is_null())
			{
				return Err(error("unsupported Messages initial response"));
			}
			string(message, "id")?;
			string(message, "model")?;
			validate_usage(&message["usage"])?;
			// Require complete initial counters; subsequent deltas are partial cumulative updates.
			if message["usage"]["input_tokens"].as_u64().is_none()
				|| message["usage"]["output_tokens"].as_u64().is_none()
			{
				return Err(error("Messages initial usage lacks counters"));
			}
			self.charge(bounded_json(message, self.limit)?.len())?;
			self.message = Some(message.clone());
			return Ok(());
		}
		if self.message.is_none() {
			return Err(error("Messages event precedes message_start"));
		}
		match kind {
			"content_block_start" => self.start(value, event),
			"content_block_delta" => self.delta(value, event),
			"content_block_stop" => self.stop_block(value),
			"message_delta" => self.message_delta(value),
			"message_stop" => {
				if !self.delta_seen
					|| self.blocks.values().any(|b| !b.closed)
					|| self
						.message
						.as_ref()
						.and_then(|m| m["stop_reason"].as_str())
						.is_none_or(str::is_empty)
				{
					return Err(error(
						"Messages message_stop lacks closed blocks or stop reason",
					));
				}
				self.stopped = true;
				Ok(())
			},
			"error" => Err(error("Messages provider reported an error")),
			_ => Err(error("unsupported Messages event type")),
		}
	}
	fn start(&mut self, value: &Value, event: usize) -> Result<(), Error> {
		if self.delta_seen {
			return Err(error("Messages block starts after message_delta"));
		}
		let index = index(value)?;
		if self.blocks.contains_key(&index) {
			return Err(error("duplicate Messages block index"));
		}
		if self.blocks.len() >= (self.limit / 64).max(1) {
			return Err(error("Messages block count exceeds budget"));
		}
		let block = value
			.get("content_block")
			.filter(|v| v.is_object())
			.ok_or_else(|| error("invalid Messages block"))?;
		unsupported_state(block)?;
		let kind = match string(block, "type")? {
			"text" => Kind::Text,
			"thinking" => Kind::Thinking,
			"tool_use" => Kind::Tool,
			"redacted_thinking" => Kind::Redacted,
			_ => return Err(error("unsupported Messages content block type")),
		};
		// Exclude alternate content families; unrelated provider metadata remains opaque.
		for field in ["text", "thinking", "input", "data"] {
			let allowed = match kind {
				Kind::Text => "text",
				Kind::Thinking => "thinking",
				Kind::Tool => "input",
				Kind::Redacted => "data",
			};
			if field != allowed && block.get(field).is_some_and(|v| !v.is_null()) {
				return Err(error("Messages block mixes content families"));
			}
		}
		let text = match kind {
			Kind::Text => Some(string(block, "text")?),
			Kind::Thinking => Some(string(block, "thinking")?),
			Kind::Tool => {
				string(block, "id")?;
				string(block, "name")?;
				if !block["input"].is_object() {
					return Err(error("Messages tool input must be an object"));
				}
				None
			},
			Kind::Redacted => {
				string(block, "data")?;
				None
			},
		};
		let mut immutable = false;
		for field in [
			"signature",
			"thoughtSignature",
			"thought_signature",
			"reasoning_signature",
			"fingerprint",
		] {
			if let Some(v) = block.get(field).filter(|v| !v.is_null()) {
				immutable |= v.as_str().is_none_or(|s| !s.is_empty());
			}
		}
		if let Some(v) = block.get("citations").filter(|v| !v.is_null()) {
			let citations = v
				.as_array()
				.ok_or_else(|| error("invalid Messages citations"))?;
			if kind != Kind::Text || citations.iter().any(|v| !v.is_object()) {
				return Err(error("invalid Messages citations"));
			}
			immutable |= !citations.is_empty();
		}
		self.charge(bounded_json(block, self.limit)?.len())?;
		if let Some(text) = text {
			self.text_charge(text.len())?;
		}
		self.blocks.insert(
			index,
			Block {
				kind,
				value: block.clone(),
				immutable,
				closed: false,
				first_copy: None,
				tool_json: None,
			},
		);
		if text.is_some() {
			self.record(
				index,
				event,
				Location::Start,
				kind.field().expect("protected field"),
			)?;
		}
		Ok(())
	}
	fn delta(&mut self, value: &Value, event: usize) -> Result<(), Error> {
		let index = index(value)?;
		let block = self
			.blocks
			.get(&index)
			.filter(|b| !b.closed)
			.ok_or_else(|| error("Messages delta has no open block"))?;
		let delta = value
			.get("delta")
			.filter(|v| v.is_object())
			.ok_or_else(|| error("invalid Messages block delta"))?;
		unsupported_state(delta)?;
		let kind = string(delta, "type")?;
		let expected = match kind {
			"text_delta" => "text",
			"thinking_delta" => "thinking",
			"signature_delta" => "signature",
			"citations_delta" => "citation",
			"input_json_delta" => "partial_json",
			_ => "",
		};
		for field in [
			"text",
			"thinking",
			"input",
			"data",
			"partial_json",
			"signature",
			"thoughtSignature",
			"thought_signature",
			"reasoning_signature",
			"fingerprint",
			"citation",
			"citations",
		] {
			if field != expected && delta.get(field).is_some_and(|v| !v.is_null()) {
				return Err(error("Messages delta mixes content or signature fields"));
			}
		}
		match (block.kind, kind) {
			(Kind::Text, "text_delta") | (Kind::Thinking, "thinking_delta") => {
				let field = block.kind.field().expect("protected field");
				let text = string(delta, field)?;
				self.text_charge(text.len())?;
				self.charge(text.len())?;
				self.record(index, event, Location::Delta, field)?;
				if let Value::String(old) =
					&mut self.blocks.get_mut(&index).expect("open block").value[field]
				{
					old.push_str(text);
				}
			},
			(Kind::Thinking, "signature_delta") => {
				let signature = string(delta, "signature")?;
				self.charge(signature.len())?;
				let block = self.blocks.get_mut(&index).expect("open block");
				if block.value.get("signature").is_none_or(Value::is_null) {
					block.value["signature"] = Value::String(String::new());
				}
				let Value::String(old) = &mut block.value["signature"] else {
					return Err(error("invalid Messages signature"));
				};
				old.push_str(signature);
				block.immutable |= !signature.is_empty();
			},
			(Kind::Text, "citations_delta") => {
				// Official Messages API uses singular `citation`, not the conversion enum's plural vector.
				let citation = delta
					.get("citation")
					.filter(|v| v.is_object())
					.ok_or_else(|| error("invalid Messages citation delta"))?;
				if delta.get("citations").is_some() {
					return Err(error("unsupported Messages plural citation delta"));
				}
				self.charge(bounded_json(citation, self.limit)?.len())?;
				let block = self.blocks.get_mut(&index).expect("open block");
				if block.value.get("citations").is_none_or(Value::is_null) {
					block.value["citations"] = Value::Array(Vec::new());
				}
				block.value["citations"]
					.as_array_mut()
					.expect("validated citations")
					.push(citation.clone());
				block.immutable = true;
			},
			(Kind::Tool, "input_json_delta") => {
				let fragment = string(delta, "partial_json")?;
				if !block.value["input"]
					.as_object()
					.expect("validated tool input")
					.is_empty()
				{
					return Err(error(
						"Messages tool JSON delta conflicts with initial input",
					));
				}
				self.charge(fragment.len())?;
				self
					.blocks
					.get_mut(&index)
					.expect("open block")
					.tool_json
					.get_or_insert_with(String::new)
					.push_str(fragment);
			},
			_ => return Err(error("Messages delta does not match its block kind")),
		}
		Ok(())
	}
	fn stop_block(&mut self, value: &Value) -> Result<(), Error> {
		let block = self
			.blocks
			.get_mut(&index(value)?)
			.filter(|b| !b.closed)
			.ok_or_else(|| error("Messages stop has no open block"))?;
		if let Some(json) = block.tool_json.take() {
			let input = super::streaming_json::from_slice(json.as_bytes())
				.map_err(|_| error("invalid Messages tool JSON"))?;
			if !input.is_object() {
				return Err(error("Messages tool JSON must be an object"));
			}
			block.value["input"] = input;
		}
		block.closed = true;
		Ok(())
	}
	fn message_delta(&mut self, value: &Value) -> Result<(), Error> {
		if self.blocks.values().any(|b| !b.closed) {
			return Err(error("Messages message_delta precedes block stop"));
		}
		let delta = value
			.get("delta")
			.filter(|v| v.is_object())
			.ok_or_else(|| error("invalid Messages message_delta"))?;
		unsupported_state(delta)?;
		for key in ["content", "id", "role", "model", "type", "usage"] {
			if delta.get(key).is_some() {
				return Err(error(
					"Messages message_delta changes response identity or content",
				));
			}
		}
		let mut message = self.message.as_ref().expect("started response").clone();
		for key in ["stop_reason", "stop_sequence"] {
			if let Some(v) = delta.get(key).filter(|v| !v.is_null()) {
				let text = v
					.as_str()
					.ok_or_else(|| error("invalid Messages stop metadata"))?;
				if key == "stop_reason" && text.is_empty() {
					return Err(error("empty Messages stop reason"));
				}
				if message
					.get(key)
					.is_some_and(|old| !old.is_null() && old != v)
				{
					return Err(error("conflicting Messages stop metadata"));
				}
				message[key] = v.clone();
			}
		}
		for (key, value) in delta.as_object().expect("validated message delta") {
			if !matches!(key.as_str(), "stop_reason" | "stop_sequence") {
				message[key] = value.clone();
			}
		}
		if let Some(usage) = value.get("usage") {
			validate_usage(usage)?;
			merge_usage(&mut message["usage"], usage)?;
		}
		let old = bounded_json(self.message.as_ref().expect("started response"), self.limit)?.len();
		let new = bounded_json(&message, self.limit)?.len();
		self.retained_bytes = self
			.retained_bytes
			.checked_sub(old)
			.ok_or_else(|| error("Messages accounting underflow"))?;
		self.charge(new)?;
		self.message = Some(message);
		self.delta_seen = true;
		Ok(())
	}
	pub(super) fn finish(&self) -> Result<(), Error> {
		if !self.stopped {
			return Err(error("Messages stream has no message_stop"));
		}
		Ok(())
	}
	pub(super) fn canonical(&self) -> Result<(agent_llm::types::messages::Response, Value), Error> {
		self.finish()?;
		let mut message = self
			.message
			.clone()
			.ok_or_else(|| error("Messages has no initial response"))?;
		message["content"] = Value::Array(self.blocks.values().map(|b| b.value.clone()).collect());
		let response: agent_llm::types::messages::Response =
			serde_json::from_slice(&bounded_json(&message, self.limit)?)
				.map_err(|_| error("invalid canonical Messages response"))?;
		let original = serde_json::from_slice(&bounded_json(&response, self.limit)?)
			.map_err(|_| error("invalid canonical Messages serialization"))?;
		Ok((response, original))
	}
}
fn string<'a>(value: &'a Value, field: &str) -> Result<&'a str, Error> {
	value
		.get(field)
		.and_then(Value::as_str)
		.ok_or_else(|| error("Messages required string is missing or invalid"))
}
fn index(value: &Value) -> Result<u64, Error> {
	value
		.get("index")
		.and_then(Value::as_u64)
		.ok_or_else(|| error("invalid Messages block index"))
}
fn unsupported_state(value: &Value) -> Result<(), Error> {
	if let Some(details) = value.get("stop_details").filter(|v| !v.is_null()) {
		if !details.is_object() {
			return Err(error("invalid Messages stop details"));
		}
		for key in ["incomplete", "resumed", "resume", "resumption"] {
			if details
				.get(key)
				.is_some_and(|v| !v.is_null() && v != &Value::Bool(false))
			{
				return Err(error("unsupported incomplete or resumed Messages state"));
			}
		}
	}
	for key in ["incomplete", "resumed", "resume", "resumption"] {
		if value
			.get(key)
			.is_some_and(|v| !v.is_null() && v != &Value::Bool(false))
		{
			return Err(error("unsupported incomplete or resumed Messages state"));
		}
	}
	Ok(())
}
fn validate_usage(value: &Value) -> Result<(), Error> {
	let usage = value
		.as_object()
		.ok_or_else(|| error("invalid Messages usage"))?;
	for (key, value) in usage {
		if key.ends_with("_tokens") && !value.is_null() && value.as_u64().is_none() {
			return Err(error("invalid Messages usage counter"));
		}
	}
	if let Some(cache) = usage.get("cache_creation").filter(|v| !v.is_null()) {
		let cache = cache
			.as_object()
			.ok_or_else(|| error("invalid Messages cache usage"))?;
		if cache
			.iter()
			.any(|(key, v)| key.ends_with("_tokens") && !v.is_null() && v.as_u64().is_none())
		{
			return Err(error("invalid Messages cache usage counter"));
		}
	}
	if let Some(iterations) = usage.get("iterations") {
		let iterations = iterations
			.as_array()
			.ok_or_else(|| error("invalid Messages usage iterations"))?;
		for iteration in iterations {
			validate_usage(iteration)?;
		}
	}
	Ok(())
}
fn merge_usage(target: &mut Value, update: &Value) -> Result<(), Error> {
	let target = target
		.as_object_mut()
		.ok_or_else(|| error("invalid Messages initial usage"))?;
	for (key, value) in update.as_object().expect("validated usage") {
		// The native writer serializes absent optional delta counters as null.
		// Treat these as absent updates, preserving earlier cumulative evidence.
		if value.is_null() && (key.ends_with("_tokens") || key == "cache_creation") {
			continue;
		}
		if key == "cache_creation" && value.is_object() {
			let entry = target
				.entry(key.clone())
				.or_insert_with(|| Value::Object(Default::default()));
			if entry.is_null() {
				*entry = Value::Object(Default::default());
			}
			let entry = entry
				.as_object_mut()
				.ok_or_else(|| error("invalid Messages cache usage"))?;
			for (key, value) in value.as_object().expect("cache object") {
				if value.is_null() && key.ends_with("_tokens") {
					continue;
				}
				entry.insert(key.clone(), value.clone());
			}
		} else {
			target.insert(key.clone(), value.clone());
		}
	}
	Ok(())
}
