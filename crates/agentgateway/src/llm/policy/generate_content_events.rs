//! Strict GenerateContent candidate identities and semantic text runs.
//! A chunk-local Part position is a replay destination, never a persistent channel.

use std::collections::{BTreeMap, BTreeSet};

use serde_json::{Map, Value};

use super::streaming_replay::bounded_json;

type Error = crate::http::Error;
fn error(reason: &'static str) -> Error {
	Error::new(std::io::Error::other(reason))
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(super) struct Key {
	pub candidate: u32,
	pub part: usize,
}
pub(super) struct Run {
	pub value: Value,
	pub thought: bool,
	pub immutable: bool,
	pub first_copy: Option<usize>,
	observed_source: u64,
}
#[derive(Clone, Copy)]
pub(super) struct Destination {
	candidate_position: usize,
	part_position: usize,
}
impl Destination {
	pub(super) fn text(self, value: &Value) -> &str {
		value["candidates"][self.candidate_position]["content"]["parts"][self.part_position]["text"]
			.as_str()
			.expect("classified GenerateContent text")
	}
	pub(super) fn set(self, value: &mut Value, text: String) {
		value["candidates"][self.candidate_position]["content"]["parts"][self.part_position]["text"] =
			Value::String(text);
	}
}
pub(super) struct Copy {
	pub key: Key,
	pub event: usize,
	pub candidate_position: usize,
	pub part_position: usize,
	pub source: std::ops::Range<u64>,
}
impl Copy {
	pub(super) fn destination(&self) -> Destination {
		Destination {
			candidate_position: self.candidate_position,
			part_position: self.part_position,
		}
	}
	pub(super) fn set(&self, value: &mut Value, text: String) {
		self.destination().set(value, text);
	}
}
enum Part {
	Text(Key),
	Opaque(Value),
}
struct Candidate {
	metadata: Map<String, Value>,
	content: Map<String, Value>,
	parts: Vec<Part>,
	active: Option<Key>,
	immutable: bool,
	finish: Option<String>,
}
#[derive(Clone, Copy, PartialEq, Eq)]
enum Retention {
	Buffered,
	Incremental,
}
pub(super) struct GenerateContentEventState {
	pub runs: BTreeMap<Key, Run>,
	pub copies: Vec<Copy>,
	pub newly_immutable: Vec<Key>,
	finished: Vec<(usize, Key)>,
	retention: Retention,
	metadata_bytes: usize,
	candidates: BTreeMap<u32, Candidate>,
	metadata: Map<String, Value>,
	limit: usize,
	input_bytes: usize,
	text_bytes: usize,
	part_count: usize,
}
impl GenerateContentEventState {
	pub(super) fn new(limit: usize) -> Self {
		Self {
			runs: BTreeMap::new(),
			copies: Vec::new(),
			newly_immutable: Vec::new(),
			finished: Vec::new(),
			retention: Retention::Buffered,
			metadata_bytes: 0,
			candidates: BTreeMap::new(),
			metadata: Map::new(),
			limit,
			input_bytes: 0,
			text_bytes: 0,
			part_count: 0,
		}
	}
	pub(super) fn new_incremental(limit: usize) -> Self {
		Self {
			retention: Retention::Incremental,
			..Self::new(limit)
		}
	}
	pub(super) fn take_copies(&mut self) -> Vec<Copy> {
		std::mem::take(&mut self.copies)
	}
	pub(super) fn take_finished(&mut self) -> Vec<(usize, Key)> {
		std::mem::take(&mut self.finished)
	}
	fn charge_metadata(&mut self, value: &Value) -> Result<(), Error> {
		if self.retention == Retention::Incremental {
			self.metadata_bytes = self
				.metadata_bytes
				.checked_add(bounded_json(value, self.limit)?.len())
				.filter(|n| *n <= self.limit)
				.ok_or_else(|| error("GenerateContent retained metadata exceeds budget"))?;
		}
		Ok(())
	}
	fn max_entries(&self) -> usize {
		(self.limit / 64).max(1)
	}
	pub(super) fn observe(&mut self, value: &Value, event: usize) -> Result<(), Error> {
		self.newly_immutable.clear();
		self.finished.clear();
		let object = value
			.as_object()
			.ok_or_else(|| error("GenerateContent event must be an object"))?;
		for alias in [
			"response_id",
			"model_version",
			"prompt_feedback",
			"usage_metadata",
		] {
			if object.contains_key(alias) {
				return Err(error("unsupported GenerateContent response field alias"));
			}
		}
		if object.get("error").is_some_and(|v| !v.is_null()) {
			return Err(error("GenerateContent provider reported an error"));
		}
		if self.retention == Retention::Buffered {
			// Buffered retains the complete input; incremental text belongs to events.
			self.input_bytes = self
				.input_bytes
				.checked_add(bounded_json(value, self.limit)?.len())
				.filter(|n| *n <= self.limit)
				.ok_or_else(|| error("GenerateContent retained input exceeds budget"))?;
		}
		for field in ["responseId", "modelVersion"] {
			if let Some(value) = object.get(field).filter(|v| !v.is_null()) {
				if !value.is_string() {
					return Err(error("invalid GenerateContent response identity"));
				}
				if !value.as_str().expect("validated identity").is_empty()
					&& self
						.metadata
						.get(field)
						.is_some_and(|old| old.as_str().is_some_and(|s| !s.is_empty()) && old != value)
				{
					return Err(error("conflicting GenerateContent response identity"));
				}
			}
		}
		for (key, value) in object {
			if key == "candidates" || value.is_null() {
				continue;
			}
			if matches!(key.as_str(), "responseId" | "modelVersion") && value.as_str() == Some("") {
				continue;
			}
			if key == "usageMetadata" {
				validate_usage(value)?;
				if !self.metadata.contains_key(key) {
					retain_entry(
						&mut self.metadata,
						key,
						&Value::Object(Map::new()),
						&mut self.metadata_bytes,
						self.limit,
						self.retention,
					)?;
				}
				let target = self
					.metadata
					.get_mut(key)
					.expect("usage entry")
					.as_object_mut()
					.ok_or_else(|| error("invalid GenerateContent usage metadata"))?;
				for (key, value) in value.as_object().expect("validated usage") {
					if !value.is_null() {
						retain_entry(
							target,
							key,
							value,
							&mut self.metadata_bytes,
							self.limit,
							self.retention,
						)?;
					}
				}
			} else {
				retain_entry(
					&mut self.metadata,
					key,
					value,
					&mut self.metadata_bytes,
					self.limit,
					self.retention,
				)?;
			}
		}
		if let Some(feedback) = self.metadata.get("promptFeedback") {
			let feedback = feedback
				.as_object()
				.ok_or_else(|| error("invalid GenerateContent prompt feedback"))?;
			if feedback.contains_key("block_reason") {
				return Err(error("unsupported GenerateContent prompt feedback alias"));
			}
			if feedback
				.get("blockReason")
				.is_some_and(|v| !v.is_null() && !v.is_string())
			{
				return Err(error("invalid GenerateContent prompt block reason"));
			}
		}
		let Some(candidates) = object.get("candidates") else {
			return Ok(());
		};
		let candidates = candidates
			.as_array()
			.ok_or_else(|| error("invalid GenerateContent candidates"))?;
		let mut seen = BTreeSet::new();
		for (position, candidate) in candidates.iter().enumerate() {
			let object = candidate
				.as_object()
				.ok_or_else(|| error("invalid GenerateContent candidate"))?;
			// Proto3 index defaults to zero. It is not the position in this chunk.
			let index = match object.get("index") {
				None | Some(Value::Null) => 0,
				Some(value) => value
					.as_u64()
					.filter(|n| *n <= i32::MAX as u64)
					.ok_or_else(|| error("invalid GenerateContent candidate index"))?
					as u32,
			};
			if !seen.insert(index) {
				return Err(error("duplicate GenerateContent candidate index"));
			}
			self.candidate(index, position, candidate, event)?;
		}
		Ok(())
	}
	fn candidate(
		&mut self,
		index: u32,
		position: usize,
		value: &Value,
		event: usize,
	) -> Result<(), Error> {
		for alias in [
			"grounding_metadata",
			"citation_metadata",
			"logprobs_result",
			"finish_reason",
		] {
			if value.get(alias).is_some() {
				return Err(error("unsupported GenerateContent candidate field alias"));
			}
		}
		for field in ["continuationToken", "continuation_token"] {
			if value.get(field).is_some_and(nonempty) {
				return Err(error("GenerateContent continuation is unsupported"));
			}
		}
		if !self.candidates.contains_key(&index) {
			if self.candidates.len() >= self.max_entries() {
				return Err(error("GenerateContent candidate count exceeds budget"));
			}
			self.candidates.insert(
				index,
				Candidate {
					metadata: Map::new(),
					content: Map::new(),
					parts: Vec::new(),
					active: None,
					immutable: false,
					finish: None,
				},
			);
		}
		let mut newly_immutable = false;
		{
			let candidate = self
				.candidates
				.get_mut(&index)
				.expect("registered candidate");
			for (key, value) in value.as_object().expect("candidate object") {
				if matches!(key.as_str(), "content" | "index") || value.is_null() {
					continue;
				}
				if key == "finishReason" {
					let reason = value
						.as_str()
						.filter(|s| !s.is_empty())
						.ok_or_else(|| error("invalid GenerateContent finish reason"))?;
					if reason == "CONTINUATION" {
						return Err(error("GenerateContent continuation is unsupported"));
					}
					if reason == "FINISH_REASON_UNSPECIFIED" && candidate.finish.is_some() {
						continue;
					}
					if reason != "FINISH_REASON_UNSPECIFIED" {
						if candidate.finish.as_deref().is_some_and(|old| old != reason) {
							return Err(error("conflicting GenerateContent finish reason"));
						}
						candidate.finish = Some(reason.to_owned());
					}
				}
				if matches!(
					key.as_str(),
					"groundingMetadata" | "citationMetadata" | "logprobsResult"
				) {
					if !value.is_object() {
						return Err(error("invalid GenerateContent annotation metadata"));
					}
					if nonempty(value) {
						newly_immutable |= !candidate.immutable;
						candidate.immutable = true;
					}
				}
				retain_entry(
					&mut candidate.metadata,
					key,
					value,
					&mut self.metadata_bytes,
					self.limit,
					self.retention,
				)?;
			}
		}
		if newly_immutable {
			for (key, run) in self.runs.range_mut(
				Key {
					candidate: index,
					part: 0,
				}..=Key {
					candidate: index,
					part: usize::MAX,
				},
			) {
				if !run.immutable {
					self.newly_immutable.push(*key);
				}
				run.immutable = true;
			}
		}
		let Some(content) = value.get("content").filter(|v| !v.is_null()) else {
			return Ok(());
		};
		let content = content
			.as_object()
			.ok_or_else(|| error("invalid GenerateContent content"))?;
		if content
			.get("role")
			.is_some_and(|v| !v.is_null() && !matches!(v.as_str(), Some("" | "model")))
		{
			return Err(error("unsupported GenerateContent content role"));
		}
		for (key, value) in content {
			if key == "role"
				&& value.as_str() == Some("")
				&& self.candidates[&index]
					.content
					.get("role")
					.is_some_and(|v| v.as_str() == Some("model"))
			{
				continue;
			}
			if key != "parts" && !value.is_null() {
				retain_entry(
					&mut self.candidates.get_mut(&index).expect("candidate").content,
					key,
					value,
					&mut self.metadata_bytes,
					self.limit,
					self.retention,
				)?;
			}
		}
		let Some(parts) = content.get("parts") else {
			return Ok(());
		};
		let parts = parts
			.as_array()
			.ok_or_else(|| error("invalid GenerateContent parts"))?;
		for (part_position, part) in parts.iter().enumerate() {
			self.part(index, position, part_position, part, event)?;
		}
		Ok(())
	}
	fn part(
		&mut self,
		index: u32,
		position: usize,
		part_position: usize,
		value: &Value,
		event: usize,
	) -> Result<(), Error> {
		let object = value
			.as_object()
			.ok_or_else(|| error("invalid GenerateContent part"))?;
		let families = [
			"text",
			"functionCall",
			"function_call",
			"functionResponse",
			"function_response",
			"inlineData",
			"inline_data",
			"fileData",
			"file_data",
			"executableCode",
			"executable_code",
			"codeExecutionResult",
			"code_execution_result",
			"toolCall",
			"tool_call",
			"toolResponse",
			"tool_response",
		];
		let supplied: Vec<_> = families
			.into_iter()
			.filter(|key| object.contains_key(*key))
			.collect();
		if supplied.len() > 1 {
			return Err(error("GenerateContent part mixes content families"));
		}
		let thought = match object.get("thought") {
			None | Some(Value::Null) => false,
			Some(Value::Bool(value)) => *value,
			_ => return Err(error("invalid GenerateContent thought flag")),
		};
		let signed = has_signature(value);
		for key in ["thoughtSignature", "thought_signature"] {
			if value
				.get(key)
				.is_some_and(|v| !v.is_null() && !v.is_string())
			{
				return Err(error("invalid GenerateContent thought signature"));
			}
		}
		if object.contains_key("thoughtSignature") && object.contains_key("thought_signature") {
			return Err(error("duplicate GenerateContent signature aliases"));
		}
		let text = if supplied.first() == Some(&"text") {
			Some(
				value["text"]
					.as_str()
					.ok_or_else(|| error("invalid GenerateContent text"))?,
			)
		} else {
			None
		};
		if let Some(text) = text {
			let previous = self.candidates[&index].active;
			// Empty signed text is a metadata attachment, even when its wire thought
			// flag differs. Only actual text can change the semantic run's kind.
			let thought = if text.is_empty() && signed {
				previous.map_or(thought, |key| self.runs[&key].thought)
			} else {
				thought
			};
			let key = previous.filter(|key| self.runs[key].thought == thought);
			let key = if let Some(key) = key {
				key
			} else {
				if let Some(previous) = previous {
					self.finished.push((self.copies.len(), previous));
				}
				self.add_part()?;
				let key = Key {
					candidate: index,
					part: self.candidates[&index].parts.len(),
				};
				let retained = Value::Object(
					object
						.iter()
						.filter(|(key, _)| !SIGNATURES.contains(&key.as_str()))
						.map(|(key, value)| {
							(
								key.clone(),
								if key == "text" {
									Value::String(String::new())
								} else {
									value.clone()
								},
							)
						})
						.collect(),
				);
				self.charge_metadata(&retained)?;
				let candidate = self.candidates.get_mut(&index).expect("candidate");
				self.runs.insert(
					key,
					Run {
						value: retained,
						thought,
						immutable: candidate.immutable || signed,
						first_copy: None,
						observed_source: 0,
					},
				);
				if candidate.immutable || signed {
					self.newly_immutable.push(key);
				}
				candidate.parts.push(Part::Text(key));
				candidate.active = Some(key);
				key
			};
			if self.copies.len() >= self.max_entries() {
				return Err(error("GenerateContent text-copy count exceeds budget"));
			}
			let run = self.runs.get_mut(&key).expect("registered run");
			let start = run.observed_source;
			let end = u64::try_from(text.len())
				.ok()
				.and_then(|len| start.checked_add(len))
				.ok_or_else(|| error("GenerateContent source offset overflow"))?;
			run.observed_source = end;
			if !run.immutable && signed {
				self.newly_immutable.push(key);
			}
			run.immutable |= signed;
			if self.retention == Retention::Buffered {
				self.text_bytes = self
					.text_bytes
					.checked_add(text.len())
					.filter(|n| *n <= self.limit)
					.ok_or_else(|| error("GenerateContent text exceeds budget"))?;
				let Value::String(old) = &mut run.value["text"] else {
					unreachable!("validated run")
				};
				old.push_str(text);
				run.first_copy.get_or_insert(self.copies.len());
			}
			self.copies.push(Copy {
				key,
				event,
				candidate_position: position,
				part_position,
				source: start..end,
			});
			return Ok(());
		}
		let family = supplied
			.first()
			.copied()
			.ok_or_else(|| error("unsupported GenerateContent part"))?;
		let payload = value[family]
			.as_object()
			.ok_or_else(|| error("invalid GenerateContent opaque payload"))?;
		if matches!(
			family,
			"inlineData" | "inline_data" | "fileData" | "file_data"
		) {
			for key in ["audioTranscription", "audio_transcription"] {
				if value.get(key).is_some_and(nonempty) || payload.get(key).is_some_and(nonempty) {
					return Err(error(
						"GenerateContent streamed audio transcription is unsupported",
					));
				}
			}
		}
		// Do not admit the native DTO's Unknown fallback as a content family.
		let typed: agent_llm::types::generate_content::typed::Part =
			serde_json::from_value(value.clone())
				.map_err(|_| error("invalid GenerateContent opaque part"))?;
		if matches!(
			typed,
			agent_llm::types::generate_content::typed::Part::Unknown(_)
				| agent_llm::types::generate_content::typed::Part::Text(_)
		) {
			return Err(error(
				"unsupported or malformed GenerateContent opaque part",
			));
		}
		if matches!(
			family,
			"functionCall" | "function_call" | "functionResponse" | "function_response"
		) {
			if payload
				.get("name")
				.and_then(Value::as_str)
				.is_none_or(str::is_empty)
			{
				return Err(error("invalid GenerateContent function identity"));
			}
			let argument = if matches!(family, "functionCall" | "function_call") {
				"args"
			} else {
				"response"
			};
			if payload
				.get(argument)
				.is_some_and(|value| !value.is_null() && !value.is_object())
			{
				return Err(error("invalid GenerateContent function payload"));
			}
		}

		self.add_part()?;
		self.charge_metadata(value)?;
		let candidate = self.candidates.get_mut(&index).expect("candidate");
		candidate.parts.push(Part::Opaque(value.clone()));
		if let Some(previous) = candidate.active.take() {
			self.finished.push((self.copies.len(), previous));
		}
		Ok(())
	}
	fn add_part(&mut self) -> Result<(), Error> {
		if self.part_count >= self.max_entries() {
			return Err(error("GenerateContent part count exceeds budget"));
		}
		self.part_count += 1;
		Ok(())
	}
	pub(super) fn canonical(
		&self,
	) -> Result<
		(
			agent_llm::types::generate_content::Response,
			Value,
			BTreeMap<u32, usize>,
		),
		Error,
	> {
		if self.retention != Retention::Buffered {
			return Err(error(
				"incremental GenerateContent has no complete text response",
			));
		}
		let (response, slots) = self.typed_response()?;
		let original = serde_json::from_slice(&bounded_json(&response.0, self.limit)?)
			.map_err(|_| error("invalid canonical GenerateContent serialization"))?;
		Ok((response, original, slots))
	}
	pub(super) fn validate_eof(&self) -> Result<(), Error> {
		let (response, _) = self.typed_response()?;
		bounded_json(&response.0, self.limit)?;
		Ok(())
	}
	fn typed_response(
		&self,
	) -> Result<
		(
			agent_llm::types::generate_content::Response,
			BTreeMap<u32, usize>,
		),
		Error,
	> {
		let blocked = self
			.metadata
			.get("promptFeedback")
			.and_then(|v| v.get("blockReason"))
			.and_then(Value::as_str)
			.is_some_and(|s| !s.is_empty() && s != "BLOCK_REASON_UNSPECIFIED");
		if self.candidates.is_empty() && !blocked
			|| self.candidates.values().any(|c| c.finish.is_none())
		{
			return Err(error(
				"GenerateContent stream has no complete finish evidence",
			));
		}
		if blocked && !self.candidates.is_empty() {
			return Err(error(
				"GenerateContent prompt blocking conflicts with candidates",
			));
		}
		let mut root = self.metadata.clone();
		let mut slots = BTreeMap::new();
		let mut candidates = Vec::new();
		for (index, candidate) in &self.candidates {
			slots.insert(*index, candidates.len());
			let mut value = candidate.metadata.clone();
			value.insert("index".into(), Value::from(*index));
			if !candidate.content.is_empty() || !candidate.parts.is_empty() {
				let mut content = candidate.content.clone();
				content.insert(
					"parts".into(),
					Value::Array(
						candidate
							.parts
							.iter()
							.map(|part| match part {
								Part::Text(key) => self.runs[key].value.clone(),
								Part::Opaque(value) => value.clone(),
							})
							.collect(),
					),
				);
				value.insert("content".into(), Value::Object(content));
			}
			candidates.push(Value::Object(value));
		}
		root.insert("candidates".into(), Value::Array(candidates));
		let typed = serde_json::from_slice(&bounded_json(&Value::Object(root), self.limit)?)
			.map_err(|_| error("invalid canonical GenerateContent response"))?;
		let response = agent_llm::types::generate_content::Response(typed);
		for key in self.runs.keys() {
			let part = response.0.candidates[slots[&key.candidate]]
				.content
				.as_ref()
				.and_then(|content| content.parts.get(key.part));
			if !matches!(
				part,
				Some(agent_llm::types::generate_content::typed::Part::Text(_))
			) {
				return Err(error("invalid canonical GenerateContent text run"));
			}
		}
		if let Some(usage) = &response.0.usage_metadata {
			let completion = usage
				.candidates_token_count
				.unwrap_or(0)
				.checked_add(usage.thoughts_token_count.unwrap_or(0))
				.ok_or_else(|| error("GenerateContent usage overflow"))?;
			usage
				.prompt_token_count
				.unwrap_or(0)
				.checked_add(completion)
				.ok_or_else(|| error("GenerateContent usage overflow"))?;
		}
		Ok((response, slots))
	}
}
fn validate_usage(value: &Value) -> Result<(), Error> {
	let object = value
		.as_object()
		.ok_or_else(|| error("invalid GenerateContent usage metadata"))?;
	for (key, value) in object {
		if key.ends_with("TokenCount") && !value.is_null() && value.as_u64().is_none() {
			return Err(error("invalid GenerateContent token count"));
		}
	}
	Ok(())
}
fn nonempty(value: &Value) -> bool {
	match value {
		Value::Null => false,
		Value::String(s) => !s.is_empty(),
		Value::Array(v) => !v.is_empty(),
		Value::Object(v) => !v.is_empty(),
		_ => true,
	}
}
const SIGNATURES: [&str; 5] = [
	"signature",
	"thoughtSignature",
	"thought_signature",
	"reasoning_signature",
	"fingerprint",
];
fn has_signature(value: &Value) -> bool {
	SIGNATURES.iter().any(|key| {
		value
			.get(*key)
			.is_some_and(|v| !v.is_null() && v.as_str().is_none_or(|s| !s.is_empty()))
	})
}

// Incremental metadata uses replacement charges, not cumulative incoming bytes.
// Each entry charges its JSON key/value and punctuation conservatively; map and
// allocator overhead are separately bounded by the lifetime record limit.
fn retain_entry(
	map: &mut Map<String, Value>,
	key: &str,
	value: &Value,
	bytes: &mut usize,
	limit: usize,
	retention: Retention,
) -> Result<(), Error> {
	if map.get(key) == Some(value) {
		return Ok(());
	}
	if retention == Retention::Incremental {
		let key_bytes = bounded_json(&key, limit)?
			.len()
			.checked_add(2)
			.ok_or_else(|| error("GenerateContent metadata size overflow"))?;
		let old = match map.get(key) {
			Some(old) => key_bytes.checked_add(bounded_json(old, limit)?.len()),
			None => Some(0),
		}
		.ok_or_else(|| error("GenerateContent metadata size overflow"))?;
		let new = key_bytes
			.checked_add(bounded_json(value, limit)?.len())
			.ok_or_else(|| error("GenerateContent metadata size overflow"))?;
		*bytes = bytes
			.checked_sub(old)
			.and_then(|n| n.checked_add(new))
			.filter(|n| *n <= limit)
			.ok_or_else(|| error("GenerateContent retained metadata exceeds budget"))?;
	}
	map.insert(key.to_owned(), value.clone());
	Ok(())
}

#[cfg(test)]
mod tests {
	use serde_json::json;

	use super::*;

	#[test]
	fn incremental_generate_content_retains_metadata_not_lifetime_text_or_copies() {
		let mut state = GenerateContentEventState::new_incremental(1024);
		let event = json!({"responseId":"r","candidates":[{"content":{"role":"model","parts":[{"text":"é".repeat(64)},{"text":"z"}]}}]});
		for ordinal in 0..256 {
			state.observe(&event, ordinal).unwrap();
			let copies = state.take_copies();
			assert_eq!(copies.len(), 2);
			let offset = ordinal as u64 * 129;
			assert_eq!(copies[0].source, offset..offset + 128);
			assert_eq!(copies[1].source, offset + 128..offset + 129);
			assert_eq!(copies[0].destination().text(&event), "é".repeat(64));
			assert!(state.copies.is_empty());
			assert!(state.take_finished().is_empty());
			assert_eq!(state.runs.len(), 1);
			assert_eq!(state.runs.values().next().unwrap().value["text"], "");
			assert_eq!((state.input_bytes, state.text_bytes), (0, 0));
		}
		state
			.observe(&json!({"candidates":[{"finishReason":"STOP"}]}), 256)
			.unwrap();
		assert!(
			state.take_finished().is_empty(),
			"finishReason must not end the run"
		);
		state.validate_eof().unwrap();
		assert!(state.canonical().is_err());
	}

	#[test]
	fn incremental_generate_content_real_boundaries_and_candidate_wide_immutability() {
		let mut state = GenerateContentEventState::new_incremental(4096);
		state.observe(&json!({"candidates":[{"content":{"parts":[{"text":"thought","thought":true},{"text":"","thought":false,"thoughtSignature":"s"},{"text":"visible"},{"functionCall":{"name":"f","args":{}}},{"text":"tail"}]}}]}),0).unwrap();
		let copies = state.take_copies();
		assert_eq!(copies[0].key, copies[1].key);
		assert_eq!(copies[1].source, 7..7);
		assert_eq!(
			state.take_finished(),
			[(2, copies[0].key), (3, copies[2].key)]
		);
		assert!(state.runs[&copies[0].key].immutable);
		assert!(!state.runs[&copies[2].key].immutable);
		state
			.observe(
				&json!({"candidates":[{"groundingMetadata":{"source":"opaque"},"finishReason":"STOP"}]}),
				1,
			)
			.unwrap();
		assert!(state.newly_immutable.contains(&copies[2].key));
		assert!(state.newly_immutable.contains(&copies[3].key));
		assert!(state.runs.values().all(|run| run.immutable));
		assert!(state.take_finished().is_empty());
		state.validate_eof().unwrap();
	}

	#[test]
	fn incremental_generate_content_offsets_fail_before_publishing_overflow() {
		let mut state = GenerateContentEventState::new_incremental(1024);
		state
			.observe(
				&json!({"candidates":[{"content":{"parts":[{"text":""}]}}]}),
				0,
			)
			.unwrap();
		let key = state.take_copies()[0].key;
		state.runs.get_mut(&key).unwrap().observed_source = u64::MAX - 1;
		assert!(
			state
				.observe(
					&json!({"candidates":[{"content":{"parts":[{"text":"é"}]}}]}),
					1
				)
				.is_err()
		);
		assert!(state.copies.is_empty());
		assert_eq!(state.runs[&key].observed_source, u64::MAX - 1);
	}

	#[test]
	fn incremental_generate_content_metadata_replaces_values_but_limits_retained_growth() {
		let mut state = GenerateContentEventState::new_incremental(1024);
		for ordinal in 0..256 {
			state
				.observe(
					&json!({"usageMetadata":{"promptTokenCount":ordinal,"vendor":"v".repeat(128)}}),
					ordinal,
				)
				.unwrap();
			assert!(state.metadata_bytes < 256);
		}
		let before = state.metadata_bytes;
		assert!(
			state
				.observe(&json!({"vendorHuge":"x".repeat(1024)}), 256)
				.is_err()
		);
		assert_eq!(state.metadata_bytes, before);
		assert!(!state.metadata.contains_key("vendorHuge"));
		assert!(
			state.validate_eof().is_err(),
			"metadata alone is not completion"
		);
	}
	#[test]
	fn incremental_generate_content_lifetime_quotas_survive_event_descriptor_retirement() {
		const LIMIT: usize = 512;
		const CAP: usize = LIMIT / 64;
		for kind in ["candidate", "run", "opaque"] {
			let mut state = GenerateContentEventState::new_incremental(LIMIT);
			let event = |ordinal: usize| match kind {
				"candidate" => json!({"candidates":[{"index":ordinal,"finishReason":"STOP"}]}),
				"run" => {
					json!({"candidates":[{"content":{"parts":[{"text":"","thought":ordinal % 2 == 1}]}}]})
				},
				"opaque" => {
					json!({"candidates":[{"content":{"parts":[{"functionCall":{"name":"f","args":{}}}]}}]})
				},
				_ => unreachable!(),
			};
			for ordinal in 0..CAP {
				state.observe(&event(ordinal), ordinal).unwrap();
				let copies = state.take_copies();
				assert_eq!(copies.len(), usize::from(kind == "run"), "{kind}");
				state.take_finished();
				assert!(state.copies.is_empty());
				assert!(
					state.metadata_bytes < LIMIT,
					"{kind}: metadata must not mask the identity limit"
				);
				assert_eq!(
					state.candidates.len(),
					if kind == "candidate" { ordinal + 1 } else { 1 }
				);
				assert_eq!(
					state.part_count,
					if kind == "candidate" { 0 } else { ordinal + 1 }
				);
				assert_eq!(
					state.runs.len(),
					if kind == "run" { ordinal + 1 } else { 0 }
				);
				assert_eq!((state.input_bytes, state.text_bytes), (0, 0));
			}
			let before = (
				state.candidates.len(),
				state.part_count,
				state.runs.len(),
				state.metadata_bytes,
				state
					.candidates
					.values()
					.map(|candidate| candidate.parts.len())
					.sum::<usize>(),
			);
			let error = state.observe(&event(CAP), CAP).unwrap_err();
			assert!(
				error.to_string().contains(if kind == "candidate" {
					"candidate count"
				} else {
					"part count"
				}),
				"{kind}: {error}"
			);
			assert_eq!(
				(
					state.candidates.len(),
					state.part_count,
					state.runs.len(),
					state.metadata_bytes,
					state
						.candidates
						.values()
						.map(|candidate| candidate.parts.len())
						.sum::<usize>()
				),
				before,
				"{kind}: failed insertion must not consume a slot"
			);
			assert!(
				state.copies.is_empty(),
				"{kind}: no descriptor may be published on failure"
			);
		}
	}
}
