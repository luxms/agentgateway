//! Complete-value Chat ToolInput work for the shared streaming inspector.
//! This owns protocol data and one decoded call, never a scanner or transport loop.

use std::collections::{BTreeSet, VecDeque};

use serde_json::Value;

pub(super) use super::chat_tool_events::{ArgumentPosition, Key};
use super::chat_tool_events::{ChatToolEvents, SealedTool};
pub(super) use super::tool_arguments::encoded_string_len;

fn error(reason: &'static str) -> crate::http::Error {
	crate::http::Error::new(std::io::Error::other(reason))
}

#[derive(Debug)]
pub(super) struct Observation {
	pub positions: Vec<ArgumentPosition>,
}

#[derive(Clone, Copy, Debug)]
pub(super) struct ToolJobInfo {
	pub key: Key,
	pub signed: bool,
	pub leaf_count: usize,
	pub first_event: u64,
}

#[derive(Debug)]
pub(super) struct PreparedToolCall {
	pub key: Key,
	/// None preserves every original argument fragment byte-for-byte.
	pub arguments: Option<String>,
	pub positions: Vec<ArgumentPosition>,
}

struct ChoiceCursor {
	choice: u64,
	after: Option<u64>,
}

pub(super) struct ChatToolsInspection {
	ledger: ChatToolEvents,
	limit: usize,
	closed: BTreeSet<u64>,
	ready: VecDeque<ChoiceCursor>,
	active: Option<SealedTool>,
	eof: bool,
	eof_done: bool,
	eof_after: Option<Key>,
}

impl ChatToolsInspection {
	pub(super) fn new(limit: usize) -> Self {
		Self {
			ledger: ChatToolEvents::new_incremental(limit),
			limit,
			closed: BTreeSet::new(),
			ready: VecDeque::new(),
			active: None,
			eof: false,
			eof_done: false,
			eof_after: None,
		}
	}

	/// The caller validates the same event through ChatEventState first, including
	/// completion and DONE ordering. New wire is not admitted while work is pending.
	pub(super) fn observe(
		&mut self,
		value: &Value,
		event: u64,
	) -> Result<Observation, crate::http::Error> {
		if self.has_work() || self.eof {
			return Err(error(
				"Chat tool event admitted while semantic work is pending",
			));
		}
		if let Some(choices) = value.get("choices").and_then(Value::as_array) {
			for choice in choices {
				let index = choice["index"]
					.as_u64()
					.ok_or_else(|| error("invalid Chat tool choice identity"))?;
				if self.closed.contains(&index)
					&& choice["delta"]
						.get("tool_calls")
						.is_some_and(|v| !v.is_null())
				{
					return Err(error("Chat tool data follows choice closure"));
				}
			}
		}
		let positions = self.ledger.observe(
			value,
			usize::try_from(event).map_err(|_| error("Chat tool event offset overflow"))?,
		)?;
		if let Some(choices) = value.get("choices").and_then(Value::as_array) {
			for choice in choices {
				let index = choice["index"]
					.as_u64()
					.ok_or_else(|| error("invalid Chat tool choice identity"))?;
				if choice.get("finish_reason").is_some_and(|v| !v.is_null())
					&& self.ledger.first_in_choice(index, None).is_some()
					&& self.closed.insert(index)
				{
					self.ready.push_back(ChoiceCursor {
						choice: index,
						after: None,
					});
				}
			}
		}
		Ok(Observation { positions })
	}

	/// Called only after the shared protocol validates actual EOF. A DONE marker
	/// alone does not seal unfinished calls or make their original wire releasable.
	pub(super) fn finish_eof(&mut self) -> Result<(), crate::http::Error> {
		self.eof = true;
		Ok(())
	}

	pub(super) fn has_work(&self) -> bool {
		self.active.is_some() || !self.ready.is_empty() || (self.eof && !self.eof_done)
	}

	pub(super) fn active_job(&self) -> Option<ToolJobInfo> {
		self.active.as_ref().map(|job| ToolJobInfo {
			key: job.key,
			signed: job.signed,
			leaf_count: job.arguments.leaf_count(),
			first_event: job.positions[0].event,
		})
	}

	/// One call decode or one bounded cursor step. None may accompany has_work()
	/// when a closed choice or already-retired EOF entry has just been skipped.
	pub(super) fn begin_next(&mut self) -> Result<Option<ToolJobInfo>, crate::http::Error> {
		if self.active.is_some() {
			return Err(error("Chat tool job already active"));
		}
		let key = if let Some(cursor) = self.ready.front_mut() {
			let Some(key) = self.ledger.first_in_choice(cursor.choice, cursor.after) else {
				self.ready.pop_front();
				return Ok(None);
			};
			cursor.after = Some(key.1);
			key
		} else if self.eof && !self.eof_done {
			let Some(key) = self.ledger.next_call(self.eof_after) else {
				self.eof_done = true;
				return Ok(None);
			};
			self.eof_after = Some(key);
			key
		} else {
			return Ok(None);
		};
		if self.ledger.retired(key) {
			return Ok(None);
		}
		self.active = Some(self.ledger.seal(key)?);
		Ok(self.active_job())
	}

	pub(super) fn leaf(&self, ordinal: usize) -> Result<&str, crate::http::Error> {
		self
			.active
			.as_ref()
			.ok_or_else(|| error("no active Chat tool job"))?
			.arguments
			.leaf(ordinal)
	}

	/// Only the current leaf may grow; untouched leaves and decoded keys retain
	/// their allowance. Scanner metadata remains under the caller's global limit.
	pub(super) fn leaf_budget(&self, ordinal: usize) -> Result<usize, crate::http::Error> {
		self
			.active
			.as_ref()
			.ok_or_else(|| error("no active Chat tool job"))?
			.arguments
			.leaf_budget(ordinal, self.limit)
	}

	pub(super) fn replace_leaf(
		&mut self,
		ordinal: usize,
		text: String,
	) -> Result<(), crate::http::Error> {
		let job = self
			.active
			.as_mut()
			.ok_or_else(|| error("no active Chat tool job"))?;
		if job.signed && job.arguments.leaf(ordinal)? != text {
			return Err(error("unrepresentable Chat tool argument mutation"));
		}
		job.arguments.replace_leaf(ordinal, text, self.limit)
	}

	/// Reconstruction has passed its exact escaped-size check before ownership
	/// transfers. The caller must still preflight affected event JSON accounting,
	/// apply positions atomically, and only then resolve their wire dependencies.
	pub(super) fn prepare_call(&mut self) -> Result<PreparedToolCall, crate::http::Error> {
		let job = self
			.active
			.as_ref()
			.ok_or_else(|| error("no active Chat tool job"))?;
		let arguments = job.arguments.rewrite(self.limit)?;
		if job.signed && arguments.is_some() {
			return Err(error("unrepresentable Chat tool argument mutation"));
		}
		self
			.ledger
			.retire(job.key, job.arguments.source_bytes(), job.positions.len())?;
		let job = self.active.take().expect("active tool job");
		Ok(PreparedToolCall {
			key: job.key,
			arguments,
			positions: job.positions,
		})
	}

	/// Suppressed output needs no executable-argument reconstruction. Earlier
	/// reachable guards still consume the same leaves before this retirement.
	pub(super) fn discard_call(&mut self) -> Result<(), crate::http::Error> {
		let job = self
			.active
			.as_ref()
			.ok_or_else(|| error("no active Chat tool job"))?;
		self
			.ledger
			.retire(job.key, job.arguments.source_bytes(), job.positions.len())?;
		self.active = None;
		Ok(())
	}

	pub(super) fn source_bytes(&self) -> usize {
		self.ledger.source_bytes()
	}
	/// Actual two string owners: original decoded leaves + current leaf values.
	/// Each component has its own B bound; this reports their combined usage.
	pub(super) fn decoded_bytes(&self) -> usize {
		self.active.as_ref().map_or(0, |job| {
			job
				.arguments
				.decoded_bytes()
				.expect("bounded decoded bytes")
		})
	}
	pub(super) fn metadata_bytes(&self) -> usize {
		self.ledger.metadata_bytes()
	}
	pub(super) fn record_count(&self) -> usize {
		self.ledger.record_count()
			+ self.closed.len()
			+ self.ready.len()
			+ self
				.active
				.as_ref()
				.map_or(0, |job| job.arguments.leaf_count())
	}
}

#[cfg(test)]
mod tests {
	use serde_json::json;

	use super::*;

	fn event(choice: u64, tool: u64, arguments: &str, start: bool, finish: bool) -> Value {
		let mut value = json!({"choices":[{"index":choice,"delta":{"tool_calls":[{
			"index":tool,"function":{"arguments":arguments}
		}]}}]});
		if start {
			let call = &mut value["choices"][0]["delta"]["tool_calls"][0];
			call["id"] = json!(format!("id_{choice}_{tool}"));
			call["type"] = json!("function");
			call["function"]["name"] = json!("lookup");
		}
		if finish {
			value["choices"][0]["finish_reason"] = json!("tool_calls");
		}
		value
	}

	fn drain_cursors(inspection: &mut ChatToolsInspection) {
		for _ in 0..128 {
			if !inspection.has_work() {
				return;
			}
			assert!(
				inspection.begin_next().unwrap().is_none(),
				"unexpected unprocessed call"
			);
		}
		panic!("cursor retirement did not terminate");
	}

	#[test]
	fn streaming_tool_choice_closure_jobs_keep_original_positions_and_sorted_calls() {
		let mut inspection = ChatToolsInspection::new(4096);
		let first = inspection
			.observe(&event(4, 9, "\"later\"", true, false), 10)
			.unwrap();
		assert_eq!(first.positions[0].event, 10);
		inspection
			.observe(&event(0, 8, "\"middle\"", true, false), 11)
			.unwrap();
		inspection
			.observe(&event(0, 2, "\"first\"", true, true), 12)
			.unwrap();
		let info = inspection.begin_next().unwrap().unwrap();
		assert_eq!(info.key, (0, 2));
		assert_eq!(info.first_event, 12);
		assert_eq!(inspection.leaf(0).unwrap(), "first");
		let call = inspection.prepare_call().unwrap();
		assert_eq!(call.positions[0].key, (0, 2));
		assert!(call.arguments.is_none());
		let info = inspection.begin_next().unwrap().unwrap();
		assert_eq!(info.key, (0, 8));
		assert_eq!(info.first_event, 11);
		inspection.discard_call().unwrap();
		drain_cursors(&mut inspection);
		assert_eq!(inspection.source_bytes(), 7);
		inspection.finish_eof().unwrap();
		let mut found = false;
		for _ in 0..8 {
			if let Some(info) = inspection.begin_next().unwrap() {
				assert_eq!(info.key, (4, 9));
				assert_eq!(info.first_event, 10);
				found = true;
				inspection.discard_call().unwrap();
			}
			if !inspection.has_work() {
				break;
			}
		}
		assert!(found);
		assert!(!inspection.has_work());
		assert_eq!(
			(inspection.source_bytes(), inspection.decoded_bytes()),
			(0, 0)
		);
	}

	#[test]
	fn streaming_tool_parseable_prefix_waits_for_real_semantic_seal() {
		let mut inspection = ChatToolsInspection::new(4096);
		inspection
			.observe(&event(0, 0, "{}", true, false), 0)
			.unwrap();
		assert!(!inspection.has_work());
		assert!(inspection.begin_next().unwrap().is_none());
		inspection
			.observe(&event(0, 0, "true", false, false), 1)
			.unwrap();
		assert!(!inspection.has_work());
		inspection.finish_eof().unwrap();
		assert_eq!(
			inspection.begin_next().unwrap_err().to_string(),
			"invalid Chat tool argument JSON"
		);
	}

	#[test]
	fn streaming_tool_flat_leaves_and_numeric_reconstruction_match_buffered_reference() {
		for source in [
			r#" { "n":18446744073709551617,"f":0.123456789012345678901,"v":["alice\u0040example.com","{\"email\":\"literal\"}"] } "#,
			r#"["alice@","example.com","\uD83D\uDE00"]"#,
			r#""root""#,
			"null",
			"true",
			"123",
			"[]",
			"{}",
		] {
			let value = event(0, 0, source, true, true);
			let mut buffered = ChatToolEvents::new(8192);
			buffered.observe(&value, 0).unwrap();
			buffered.finish(0).unwrap();
			let mut expected = Vec::new();
			buffered.visit(&mut |kind, text| {
				assert!(!kind.signed);
				expected.push(text.clone());
				*text = format!("masked:{text}");
			});
			let mut canonical = json!({"choices":[{"index":0,"message":{}}]});
			buffered.insert_canonical(
				0,
				canonical["choices"][0]["message"].as_object_mut().unwrap(),
			);
			buffered.update_canonical(&mut canonical).unwrap();
			let expected_args =
				canonical["choices"][0]["message"]["tool_calls"][0]["function"]["arguments"]
					.as_str()
					.unwrap();
			let mut inspection = ChatToolsInspection::new(8192);
			inspection.observe(&value, 0).unwrap();
			let info = inspection.begin_next().unwrap().unwrap();
			assert_eq!(info.leaf_count, expected.len());
			for (index, expected) in expected.iter().enumerate() {
				assert_eq!(inspection.leaf(index).unwrap(), expected);
				inspection
					.replace_leaf(index, format!("masked:{expected}"))
					.unwrap();
			}
			let prepared = inspection.prepare_call().unwrap();
			assert_eq!(
				prepared.arguments.as_deref().unwrap_or(source),
				expected_args
			);
			assert_eq!(inspection.source_bytes(), 0);
			assert_eq!(inspection.decoded_bytes(), 0);
		}
	}

	#[test]
	fn streaming_tool_retirement_releases_payload_across_more_than_one_budget() {
		const LIMIT: usize = 4096;
		let source = serde_json::to_string(&"x".repeat(512)).unwrap();
		let mut inspection = ChatToolsInspection::new(LIMIT);
		for choice in 0..16 {
			inspection
				.observe(&event(choice, 0, &source, true, true), choice)
				.unwrap();
			assert_eq!(inspection.source_bytes(), source.len());
			assert_eq!(inspection.begin_next().unwrap().unwrap().leaf_count, 1);
			assert_eq!(inspection.decoded_bytes(), 1024);
			inspection.replace_leaf(0, "<MASK>".into()).unwrap();
			assert_eq!(
				inspection.prepare_call().unwrap().arguments.as_deref(),
				Some("\"<MASK>\"")
			);
			drain_cursors(&mut inspection);
			assert_eq!(inspection.source_bytes(), 0);
			assert_eq!(inspection.decoded_bytes(), 0);
			assert_eq!(inspection.record_count(), 2 * (choice as usize + 1));
		}
		assert!(source.len() * 16 > LIMIT);
		assert!(inspection.metadata_bytes() < LIMIT);
		inspection.finish_eof().unwrap();
		drain_cursors(&mut inspection);
	}

	#[test]
	fn streaming_tool_shared_source_and_lifetime_metadata_limits_remain_real() {
		let mut inspection = ChatToolsInspection::new(1024);
		inspection
			.observe(&event(0, 0, &"x".repeat(700), true, false), 0)
			.unwrap();
		assert!(
			inspection
				.observe(&event(1, 0, &"x".repeat(400), true, false), 1)
				.is_err()
		);
		assert_eq!(inspection.source_bytes(), 700);
		let mut inspection = ChatToolsInspection::new(1024);
		for choice in 0..4 {
			let mut value = event(choice, 0, "{}", true, true);
			value["choices"][0]["delta"]["tool_calls"][0]["id"] = json!("i".repeat(220));
			inspection.observe(&value, choice).unwrap();
			inspection.begin_next().unwrap().unwrap();
			inspection.discard_call().unwrap();
			drain_cursors(&mut inspection);
		}
		let before = inspection.metadata_bytes();
		let mut value = event(5, 0, "{}", true, true);
		value["choices"][0]["delta"]["tool_calls"][0]["id"] = json!("i".repeat(220));
		assert!(
			inspection
				.observe(&value, 5)
				.unwrap_err()
				.to_string()
				.contains("identity metadata")
		);
		assert_eq!(inspection.metadata_bytes(), before);
		assert_eq!(inspection.source_bytes(), 0);
	}

	#[test]
	fn streaming_tool_leaf_allowance_is_aggregate_and_replacements_are_atomic() {
		let mut inspection = ChatToolsInspection::new(1024);
		inspection
			.observe(&event(0, 0, r#"["abc","defg"]"#, true, true), 0)
			.unwrap();
		inspection.begin_next().unwrap().unwrap();
		assert_eq!(inspection.leaf_budget(0).unwrap(), 1020);
		inspection.replace_leaf(0, "x".repeat(1020)).unwrap();
		assert_eq!(inspection.decoded_bytes(), 1031);
		assert!(inspection.replace_leaf(0, "y".repeat(1021)).is_err());
		assert_eq!(inspection.leaf(0).unwrap(), "x".repeat(1020));
		assert!(
			inspection.prepare_call().is_err(),
			"encoded JSON still must fitB"
		);
		assert!(inspection.active_job().is_some());
		inspection.discard_call().unwrap();
		assert_eq!(inspection.source_bytes(), 0);
		assert_eq!(inspection.decoded_bytes(), 0);
	}

	#[test]
	fn streaming_tool_known_immutable_and_closed_identity_are_not_reopened() {
		let mut inspection = ChatToolsInspection::new(4096);
		let mut value = event(0, 0, r#""alice@example.com""#, true, true);
		value["choices"][0]["delta"]["tool_calls"][0]["extra_content"] =
			json!({"google":{"thought_signature":"opaque"}});
		inspection.observe(&value, 0).unwrap();
		assert!(inspection.begin_next().unwrap().unwrap().signed);
		assert!(inspection.replace_leaf(0, "<EMAIL>".into()).is_err());
		assert_eq!(inspection.leaf(0).unwrap(), "alice@example.com");
		assert!(inspection.prepare_call().unwrap().arguments.is_none());
		drain_cursors(&mut inspection);
		assert!(
			inspection
				.observe(&event(0, 1, "{}", true, false), 1)
				.is_err()
		);
	}

	#[test]
	fn streaming_tool_outer_encoded_string_counter_matches_serde_exactly() {
		for value in ["", "ascii", "\"\\\n\t", "😀é", "\u{0}\u{1}"] {
			let expected = serde_json::to_vec(value).unwrap().len();
			assert_eq!(encoded_string_len(value, expected).unwrap(), expected);
			assert!(encoded_string_len(value, expected - 1).is_err());
		}
	}
}
