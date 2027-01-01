//! Structural checks shared by complete and incrementally inspected Chat streams.
//! Text storage and wire release belong to the caller.

use std::collections::{BTreeMap, BTreeSet};
use std::io::Write;

use agent_llm::types::completions;
use serde_json::{Map, Value};

pub(super) const FIELDS: [&str; 4] = ["content", "refusal", "reasoning", "reasoning_content"];
pub(super) const SIGNATURES: [&str; 5] = [
	"signature",
	"thoughtSignature",
	"thought_signature",
	"reasoning_signature",
	"fingerprint",
];

fn error(reason: &'static str) -> crate::http::Error {
	crate::http::Error::new(std::io::Error::other(reason))
}

pub(super) fn nonempty_signature(value: &Value) -> bool {
	!value.is_null() && value.as_str() != Some("")
}

pub(super) struct ChatTextRef<'a> {
	pub choice_index: u64,
	pub choice_position: usize,
	pub field: &'static str,
	pub text: &'a str,
}

#[derive(Default)]
pub(super) struct ChatChoiceState {
	pub message_metadata: Map<String, Value>,
	pub finish_reason: Option<Value>,
}

pub(super) struct ChatEventState {
	metadata: Map<String, Value>,
	choices: BTreeMap<u64, ChatChoiceState>,
	done: bool,
	unfinished_choices: usize,
	budget: MetadataBudget,
}

impl ChatEventState {
	/// Buffered input already has a total wire bound. Incremental callers supply
	/// a separate bound for metadata retained across an arbitrarily long stream.
	pub fn new(metadata_limit: Option<usize>) -> Self {
		Self {
			metadata: Map::new(),
			choices: BTreeMap::new(),
			done: false,
			unfinished_choices: 0,
			budget: MetadataBudget {
				limit: metadata_limit,
				used: 0,
			},
		}
	}

	pub fn observe_done(&mut self) -> Result<(), crate::http::Error> {
		if self.done {
			return Err(error("repeated Chat stream terminal marker"));
		}
		self.done = true;
		Ok(())
	}

	/// Visit fields in their original choice/field order; completion takes effect
	/// after the fields of that event. An error is terminal, with no rollback.
	pub fn observe_json(
		&mut self,
		value: &Value,
		max_choices: usize,
		mut on_text: impl FnMut(ChatTextRef<'_>) -> Result<(), crate::http::Error>,
	) -> Result<Vec<u64>, crate::http::Error> {
		if self.done {
			return Err(error("Chat stream data follows its terminal marker"));
		}
		let object = value
			.as_object()
			.ok_or_else(|| error("Chat stream events must be JSON objects"))?;
		if SIGNATURES
			.iter()
			.any(|key| object.get(*key).is_some_and(nonempty_signature))
		{
			return Err(error("unsupported Chat stream event signature placement"));
		}
		for key in [
			"error",
			"logprobs",
			"message",
			"response",
			"output",
			"content",
			"text",
			"delta",
			"audio",
			"reasoning_details",
			"type",
		] {
			if object.get(key).is_some_and(|value| !value.is_null()) {
				return Err(error("unsupported Chat stream event content or error"));
			}
		}
		for key in [
			"id",
			"model",
			"service_tier",
			"created",
			"system_fingerprint",
		] {
			if let Some(value) = object.get(key).filter(|value| !value.is_null()) {
				// Buffered also checks these in its final typed Response conversion.
				// Validate them now so incremental callers cannot release malformed metadata.
				if matches!(key, "model" | "service_tier") && !value.is_string() {
					return Err(error("invalid Chat stream response metadata"));
				}
				consistent(&mut self.metadata, key, value, &mut self.budget)?;
			}
		}
		if let Some(usage) = object.get("usage").filter(|value| !value.is_null()) {
			serde_json::from_value::<completions::Usage>(usage.clone())
				.map_err(|_| error("invalid Chat stream usage metadata"))?;
			self
				.budget
				.replace("usage", self.metadata.get("usage"), usage)?;
			self.metadata.insert("usage".into(), usage.clone());
		}
		let mut finished = Vec::new();
		if let Some(stream_choices) = object.get("choices") {
			let stream_choices = stream_choices
				.as_array()
				.ok_or_else(|| error("Chat stream choices must be an array"))?;
			let mut seen = BTreeSet::new();
			for (position, choice) in stream_choices.iter().enumerate() {
				let index = choice
					.get("index")
					.and_then(Value::as_u64)
					.ok_or_else(|| error("Chat stream choice requires an unsigned index"))?;
				if !seen.insert(index) {
					return Err(error("duplicate Chat stream choice index in one event"));
				}
				if !self.choices.contains_key(&index) {
					if self.choices.len() >= max_choices {
						return Err(error("Chat stream choice count limit exceeded"));
					}
					self.choices.insert(index, ChatChoiceState::default());
					self.unfinished_choices += 1;
				}
				if SIGNATURES
					.iter()
					.any(|key| choice.get(*key).is_some_and(nonempty_signature))
				{
					return Err(error("unsupported Chat stream choice signature placement"));
				}
				if choice.get("logprobs").is_some_and(|value| !value.is_null()) {
					return Err(error(
						"Chat stream token log probabilities are not supported",
					));
				}
				let state = self.choices.get_mut(&index).expect("choice inserted above");
				for key in ["message", "text", "content", "audio", "reasoning_details"] {
					if choice.get(key).is_some_and(|value| !value.is_null()) {
						return Err(error("unsupported Chat stream choice snapshot"));
					}
				}
				if let Some(delta) = choice.get("delta").filter(|value| !value.is_null()) {
					let delta = delta
						.as_object()
						.ok_or_else(|| error("Chat stream delta must be an object"))?;
					if state.finish_reason.is_some() && !delta.is_empty() {
						return Err(error("Chat stream content follows choice completion"));
					}
					for key in [
						"reasoning_details",
						"audio",
						"message",
						"output",
						"text",
						"content_blocks",
					] {
						if delta.get(key).is_some_and(|value| !value.is_null()) {
							return Err(error("unsupported Chat stream message content"));
						}
					}
					for key in std::iter::once("role").chain(SIGNATURES) {
						if let Some(value) = delta.get(key).filter(|value| !value.is_null()) {
							if key == "role" && !value.is_string() {
								return Err(error("invalid Chat stream response metadata"));
							}
							consistent(&mut state.message_metadata, key, value, &mut self.budget)?;
						}
					}
					for field in FIELDS {
						let Some(value) = delta.get(field).filter(|value| !value.is_null()) else {
							continue;
						};
						let text = value
							.as_str()
							.ok_or_else(|| error("Chat stream message fields must be strings"))?;
						on_text(ChatTextRef {
							choice_index: index,
							choice_position: position,
							field,
							text,
						})?;
					}
				}
				if let Some(finish) = choice.get("finish_reason").filter(|value| !value.is_null()) {
					if !finish.is_string()
						|| state
							.finish_reason
							.as_ref()
							.is_some_and(|previous| previous != finish)
					{
						return Err(error("inconsistent Chat stream finish reason"));
					}
					if state.finish_reason.is_none() {
						self.budget.replace("finish_reason", None, finish)?;
						state.finish_reason = Some(finish.clone());
						self.unfinished_choices -= 1;
					}
					finished.push(index);
				}
			}
		}
		Ok(finished)
	}

	pub fn validate_eof(&self) -> Result<(), crate::http::Error> {
		if !self.done && (self.choices.is_empty() || self.unfinished_choices != 0) {
			return Err(error("Chat stream response has no complete termination"));
		}
		Ok(())
	}

	pub fn into_parts(self) -> (Map<String, Value>, BTreeMap<u64, ChatChoiceState>) {
		(self.metadata, self.choices)
	}
}

fn consistent(
	target: &mut Map<String, Value>,
	key: &str,
	value: &Value,
	budget: &mut MetadataBudget,
) -> Result<(), crate::http::Error> {
	if let Some(previous) = target.get(key) {
		if previous != value {
			return Err(error("inconsistent repeated Chat stream metadata"));
		}
		return Ok(());
	}
	budget.replace(key, None, value)?;
	target.insert(key.to_owned(), value.clone());
	Ok(())
}

struct MetadataBudget {
	limit: Option<usize>,
	used: usize,
}

impl MetadataBudget {
	/// Charge encoded key/value bytes and colon/comma overhead, before retaining
	/// a copy. Container/node overhead is separately bounded by choice count.
	fn replace(
		&mut self,
		key: &str,
		old: Option<&Value>,
		new: &Value,
	) -> Result<(), crate::http::Error> {
		let Some(limit) = self.limit else {
			return Ok(());
		};
		let previous = old
			.map(|value| metadata_size(key, value, limit))
			.transpose()?
			.unwrap_or(0);
		let retained = self
			.used
			.checked_sub(previous)
			.ok_or_else(|| error("Chat metadata budget accounting failed"))?;
		let next = metadata_size(key, new, limit.saturating_sub(retained))?;
		self.used = retained
			.checked_add(next)
			.filter(|used| *used <= limit)
			.ok_or_else(|| error("Chat retained metadata budget exceeded"))?;
		Ok(())
	}
}

fn metadata_size(key: &str, value: &Value, limit: usize) -> Result<usize, crate::http::Error> {
	struct Counter {
		used: usize,
		limit: usize,
	}
	impl Write for Counter {
		fn write(&mut self, data: &[u8]) -> std::io::Result<usize> {
			self.used = self
				.used
				.checked_add(data.len())
				.filter(|used| *used <= self.limit)
				.ok_or_else(|| std::io::Error::other("metadata budget exceeded"))?;
			Ok(data.len())
		}
		fn flush(&mut self) -> std::io::Result<()> {
			Ok(())
		}
	}
	let mut counter = Counter { used: 2, limit };
	if counter.used > limit {
		return Err(error("Chat retained metadata budget exceeded"));
	}
	serde_json::to_writer(&mut counter, key)
		.and_then(|()| serde_json::to_writer(&mut counter, value))
		.map_err(|_| error("Chat retained metadata budget exceeded"))?;
	Ok(counter.used)
}

#[cfg(test)]
mod tests;
