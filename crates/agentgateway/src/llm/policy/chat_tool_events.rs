//! Opt-in Chat function-call assembly. Arguments are one strict JSON value;
//! only decoded string values are inspection fields, never keys or raw syntax.

use std::collections::{BTreeMap, BTreeSet};
use std::io::Write;
use std::ops::Range;

use agent_llm::{ContentScope, ResponseText};
use serde_json::{Map, Value, json};

use super::buffered_sse::Event;
use super::chat_events::{SIGNATURES, nonempty_signature};
use super::streaming_replay::LimitedWriter;

type Key = (u64, u64);

fn error(reason: &'static str) -> crate::http::Error {
	crate::http::Error::new(std::io::Error::other(reason))
}

struct Position {
	event: usize,
	choice: usize,
	tool: usize,
}

#[derive(Default)]
struct Call {
	id: Option<String>,
	name: Option<String>,
	kind: Option<String>,
	arguments: String,
	positions: Vec<Position>,
	signed: bool,
	tree: Option<Value>,
	original: Option<Value>,
	string_tokens: Vec<Range<usize>>,
}

pub(super) struct ChatToolEvents {
	calls: BTreeMap<Key, Call>,
	limit: usize,
	encoded_bytes: usize,
	positions: usize,
}

impl ChatToolEvents {
	pub(super) fn new(limit: usize) -> Self {
		Self {
			calls: BTreeMap::new(),
			limit,
			encoded_bytes: 0,
			positions: 0,
		}
	}

	/// ChatEventState validates choices, completion, and event ordering first.
	pub(super) fn observe(&mut self, value: &Value, event: usize) -> Result<(), crate::http::Error> {
		let Some(choices) = value.get("choices").and_then(Value::as_array) else {
			return Ok(());
		};
		for (choice_position, choice) in choices.iter().enumerate() {
			let index = choice["index"]
				.as_u64()
				.ok_or_else(|| error("invalid Chat tool choice identity"))?;
			let Some(delta) = choice.get("delta").filter(|v| !v.is_null()) else {
				continue;
			};
			if delta.get("function_call").is_some_and(|v| !v.is_null()) {
				return Err(error(
					"deprecated Chat function_call is unsupported for toolInput",
				));
			}
			let Some(tools) = delta.get("tool_calls").filter(|v| !v.is_null()) else {
				continue;
			};
			let tools = tools
				.as_array()
				.ok_or_else(|| error("Chat tool_calls must be an array"))?;
			let mut seen = BTreeSet::new();
			for (tool_position, tool) in tools.iter().enumerate() {
				let object = tool
					.as_object()
					.ok_or_else(|| error("Chat tool call must be an object"))?;
				let tool_index = object
					.get("index")
					.and_then(Value::as_u64)
					.filter(|i| *i <= u32::MAX as u64)
					.ok_or_else(|| error("Chat tool call requires an unsigned index"))?;
				if !seen.insert(tool_index) {
					return Err(error("duplicate Chat tool index in one event"));
				}
				for key in ["custom", "input", "arguments", "content", "output"] {
					if object.get(key).is_some_and(|v| !v.is_null()) {
						return Err(error("unsupported Chat tool call content"));
					}
				}
				let key = (index, tool_index);
				if !self.calls.contains_key(&key) && self.calls.len() >= (self.limit / 96).max(1) {
					return Err(error("Chat tool call count exceeds budget"));
				}
				let call = self.calls.entry(key).or_default();
				bind(&mut call.id, object.get("id"))?;
				bind(&mut call.kind, object.get("type"))?;
				if call.kind.as_deref().is_some_and(|kind| kind != "function") {
					return Err(error("only Chat function tools support toolInput"));
				}
				call.signed |= signatures(object);
				validate_signature_placements(object, &["function", "extra_content"], true)?;
				if let Some(extra) = object.get("extra_content").filter(|v| !v.is_null()) {
					let extra = extra
						.as_object()
						.ok_or_else(|| error("invalid Chat tool signature metadata"))?;
					validate_signature_placements(extra, &["google"], false)?;
					if let Some(google) = extra.get("google").filter(|v| !v.is_null()) {
						let google = google
							.as_object()
							.ok_or_else(|| error("invalid Chat tool signature metadata"))?;
						call.signed |= signatures(google);
						validate_signature_placements(google, &[], true)?;
					}
				}
				if let Some(function) = object.get("function").filter(|v| !v.is_null()) {
					let function = function
						.as_object()
						.ok_or_else(|| error("Chat tool function must be an object"))?;
					bind(&mut call.name, function.get("name"))?;
					call.signed |= signatures(function);
					validate_signature_placements(function, &["arguments"], true)?;
					for key in ["input", "custom", "content", "output"] {
						if function.get(key).is_some_and(|v| !v.is_null()) {
							return Err(error("unsupported Chat function content"));
						}
					}
					if let Some(arguments) = function.get("arguments").filter(|v| !v.is_null()) {
						let arguments = arguments
							.as_str()
							.ok_or_else(|| error("Chat tool arguments must be string fragments"))?;
						let encoded = self
							.encoded_bytes
							.checked_add(arguments.len())
							.filter(|n| *n <= self.limit)
							.ok_or_else(|| error("Chat tool encoded arguments exceed budget"))?;
						if self.positions >= (self.limit / 16).max(1) {
							return Err(error("Chat tool argument positions exceed budget"));
						}
						call.arguments.push_str(arguments);
						call.positions.push(Position {
							event,
							choice: choice_position,
							tool: tool_position,
						});
						self.positions += 1;
						self.encoded_bytes = encoded;
					}
				}
			}
		}
		Ok(())
	}

	/// Decode only at actual valid stream completion, never at a parseable prefix.
	/// The strict parser's allocation is O(encoded bytes), already aggregate-bounded;
	/// validate nodes/decoded bytes before retaining the separate mutation baseline.
	pub(super) fn finish(&mut self, message_bytes: usize) -> Result<(), crate::http::Error> {
		let mut nodes = 0usize;
		let mut decoded = 0usize;
		let mut text = message_bytes;
		let mut leaves = 0usize;
		for call in self.calls.values_mut() {
			if call.id.is_none()
				|| call.name.is_none()
				|| call.kind.as_deref() != Some("function")
				|| call.positions.is_empty()
			{
				return Err(error("incomplete Chat function tool identity or arguments"));
			}
			call.signed |= agent_llm::conversion::generate_content::has_tool_call_signature(
				call.id.as_deref().expect("validated ID"),
			);
			let tree = super::streaming_json::from_slice(call.arguments.as_bytes())
				.map_err(|_| error("invalid Chat tool argument JSON"))?;
			measure(&tree, &mut nodes, &mut decoded, &mut text, self.limit)?;
			let raw: &serde_json::value::RawValue = serde_json::from_str(&call.arguments)
				.map_err(|_| error("invalid Chat tool argument JSON"))?;
			collect_string_tokens(
				&call.arguments,
				raw,
				&mut call.string_tokens,
				&mut leaves,
				self.limit,
			)?;
			call.original = Some(tree.clone());
			call.tree = Some(tree);
		}
		Ok(())
	}

	pub(super) fn insert_canonical(&self, choice: u64, message: &mut Map<String, Value>) {
		let calls: Vec<_> = self.calls.range((choice, 0)..=(choice, u64::MAX)).map(|(_, call)| {
			json!({"id": call.id, "type":"function", "function":{"name":call.name,"arguments":call.arguments}})
		}).collect();
		if !calls.is_empty() {
			message.insert("tool_calls".into(), Value::Array(calls));
		}
	}

	pub(super) fn visit(&mut self, visitor: &mut dyn FnMut(ResponseText, &mut String)) {
		for call in self.calls.values_mut() {
			if let Some(tree) = &mut call.tree {
				visit(
					tree,
					ResponseText {
						scope: ContentScope::ToolInput,
						signed: call.signed,
					},
					visitor,
				);
			}
		}
	}

	pub(super) fn text_bytes(&self) -> Option<usize> {
		self.calls.values().try_fold(0usize, |total, call| {
			text_bytes(call.tree.as_ref()?).and_then(|n| total.checked_add(n))
		})
	}

	/// Serialize each changed tree once; total transformed arguments are bounded
	/// before cloning any replacements into canonical or wire event destinations.
	fn replacements(&self) -> Result<BTreeMap<Key, String>, crate::http::Error> {
		let mut result = BTreeMap::new();
		let mut encoded = 0usize;
		let mut nodes = 0usize;
		let mut decoded = 0usize;
		let mut text = 0usize;
		for (key, call) in &self.calls {
			let tree = call
				.tree
				.as_ref()
				.ok_or_else(|| error("unfinished Chat tool arguments"))?;
			let original = call
				.original
				.as_ref()
				.ok_or_else(|| error("unfinished Chat tool arguments"))?;
			measure(tree, &mut nodes, &mut decoded, &mut text, self.limit)?;
			if tree == original {
				encoded = encoded
					.checked_add(call.arguments.len())
					.filter(|n| *n <= self.limit)
					.ok_or_else(|| error("Chat tool transformed arguments exceed budget"))?;
				continue;
			}
			if call.signed || !same_shape(original, tree) {
				return Err(error("unrepresentable Chat tool argument mutation"));
			}
			let bytes = rewrite_strings(call, tree, self.limit.saturating_sub(encoded))?;
			encoded += bytes.len();
			let text = String::from_utf8(bytes).map_err(|_| error("invalid Chat tool JSON encoding"))?;
			result.insert(*key, text);
		}
		Ok(result)
	}

	pub(super) fn update_canonical(&self, value: &mut Value) -> Result<(), crate::http::Error> {
		let replacements = self.replacements()?;
		let choices = value["choices"]
			.as_array_mut()
			.ok_or_else(|| error("invalid Chat canonical choices"))?;
		for choice in choices {
			let index = choice["index"]
				.as_u64()
				.ok_or_else(|| error("invalid Chat canonical choice identity"))?;
			for (position, (key, _)) in self.calls.range((index, 0)..=(index, u64::MAX)).enumerate() {
				if let Some(arguments) = replacements.get(key) {
					choice["message"]["tool_calls"][position]["function"]["arguments"] =
						Value::String(arguments.clone());
				}
			}
		}
		Ok(())
	}

	pub(super) fn replay(
		&self,
		events: &mut [Event],
		changed: &mut BTreeSet<usize>,
	) -> Result<(), crate::http::Error> {
		for (key, arguments) in self.replacements()? {
			let call = &self.calls[&key];
			for (ordinal, position) in call.positions.iter().enumerate() {
				events[position.event].value["choices"][position.choice]["delta"]["tool_calls"]
					[position.tool]["function"]["arguments"] = Value::String(if ordinal == 0 {
					arguments.clone()
				} else {
					String::new()
				});
				changed.insert(position.event);
			}
		}
		Ok(())
	}
}

/// RawValue borrows exact token ranges from the already strict-validated source.
/// Serde walks containers; no hand-written JSON lexer or second acceptance grammar.
/// Object insertion order matches Value's workspace preserve_order feature.
fn collect_string_tokens(
	source: &str,
	raw: &serde_json::value::RawValue,
	tokens: &mut Vec<Range<usize>>,
	count: &mut usize,
	limit: usize,
) -> Result<(), crate::http::Error> {
	let text = raw.get();
	match text.as_bytes().first() {
		Some(b'"') => {
			if *count >= (limit / 16).max(1) {
				return Err(error("Chat tool string position budget exceeded"));
			}
			let start = (text.as_ptr() as usize)
				.checked_sub(source.as_ptr() as usize)
				.ok_or_else(|| error("invalid Chat tool string source position"))?;
			let end = start
				.checked_add(text.len())
				.filter(|end| *end <= source.len())
				.ok_or_else(|| error("invalid Chat tool string source position"))?;
			tokens.push(start..end);
			*count += 1;
		},
		Some(b'[') => {
			let children: Vec<&serde_json::value::RawValue> =
				serde_json::from_str(text).map_err(|_| error("invalid Chat tool array source"))?;
			for child in children {
				collect_string_tokens(source, child, tokens, count, limit)?;
			}
		},
		Some(b'{') => {
			let children: indexmap::IndexMap<String, &serde_json::value::RawValue> =
				serde_json::from_str(text).map_err(|_| error("invalid Chat tool object source"))?;
			for child in children.values() {
				collect_string_tokens(source, child, tokens, count, limit)?;
			}
		},
		_ => {},
	}
	Ok(())
}

fn rewrite_strings(call: &Call, tree: &Value, limit: usize) -> Result<Vec<u8>, crate::http::Error> {
	let mut ordinal = 0;
	let mut changes = Vec::new();
	changed_strings(
		call.original.as_ref().expect("decoded baseline"),
		tree,
		&call.string_tokens,
		&mut ordinal,
		&mut changes,
	)?;
	if ordinal != call.string_tokens.len() {
		return Err(error("Chat tool string source mapping changed"));
	}
	let mut removed = 0usize;
	let mut inserted = 0usize;
	for (token, text) in &changes {
		removed = removed
			.checked_add(token.len())
			.ok_or_else(|| error("Chat tool string size overflow"))?;
		let mut counter = StringSize { bytes: 0, limit };
		serde_json::to_writer(&mut counter, text)
			.map_err(|_| error("Chat tool transformed arguments exceed budget"))?;
		inserted = inserted
			.checked_add(counter.bytes)
			.filter(|n| *n <= limit)
			.ok_or_else(|| error("Chat tool transformed arguments exceed budget"))?;
	}
	call
		.arguments
		.len()
		.checked_sub(removed)
		.and_then(|n| n.checked_add(inserted))
		.filter(|n| *n <= limit)
		.ok_or_else(|| error("Chat tool transformed arguments exceed budget"))?;
	// Exact escaped output size is proved before allocating the replacement buffer.
	let mut output = LimitedWriter::new(limit);
	let mut offset = 0;
	for (token, text) in changes {
		if token.start < offset {
			return Err(error("Chat tool string source order changed"));
		}
		output
			.write_all(&call.arguments.as_bytes()[offset..token.start])
			.map_err(|_| error("Chat tool transformed arguments exceed budget"))?;
		serde_json::to_writer(&mut output, text)
			.map_err(|_| error("Chat tool transformed arguments exceed budget"))?;
		offset = token.end;
	}
	output
		.write_all(&call.arguments.as_bytes()[offset..])
		.map_err(|_| error("Chat tool transformed arguments exceed budget"))?;
	Ok(output.into_bytes())
}

struct StringSize {
	bytes: usize,
	limit: usize,
}
impl Write for StringSize {
	fn write(&mut self, data: &[u8]) -> std::io::Result<usize> {
		self.bytes = self
			.bytes
			.checked_add(data.len())
			.filter(|n| *n <= self.limit)
			.ok_or_else(|| std::io::Error::other("Chat tool escaped string budget exceeded"))?;
		Ok(data.len())
	}
	fn flush(&mut self) -> std::io::Result<()> {
		Ok(())
	}
}

fn changed_strings<'a>(
	before: &Value,
	after: &'a Value,
	tokens: &'a [Range<usize>],
	ordinal: &mut usize,
	changes: &mut Vec<(&'a Range<usize>, &'a str)>,
) -> Result<(), crate::http::Error> {
	match (before, after) {
		(Value::String(old), Value::String(new)) => {
			let token = tokens
				.get(*ordinal)
				.ok_or_else(|| error("Chat tool string source mapping changed"))?;
			*ordinal += 1;
			if old != new {
				changes.push((token, new));
			}
		},
		(Value::Array(a), Value::Array(b)) => {
			for (a, b) in a.iter().zip(b) {
				changed_strings(a, b, tokens, ordinal, changes)?;
			}
		},
		(Value::Object(a), Value::Object(b)) => {
			for (key, a) in a {
				changed_strings(a, &b[key], tokens, ordinal, changes)?;
			}
		},
		_ => {},
	}
	Ok(())
}

fn bind(target: &mut Option<String>, value: Option<&Value>) -> Result<(), crate::http::Error> {
	let Some(value) = value.filter(|v| !v.is_null()) else {
		return Ok(());
	};
	let value = value
		.as_str()
		.ok_or_else(|| error("Chat tool identity must be a string"))?;
	if value.is_empty() {
		return Ok(());
	}
	if target.as_ref().is_some_and(|old| old != value) {
		return Err(error("conflicting Chat tool identity"));
	}
	if target.is_none() {
		*target = Some(value.to_owned());
	}
	Ok(())
}

/// Only metadata branches not already classified above are searched. In particular,
/// function.arguments is excluded before traversal, even when its decoded JSON has
/// keys named signature. This does not discover or inspect arbitrary payload text.
fn validate_signature_placements(
	object: &Map<String, Value>,
	handled: &[&str],
	direct_supported: bool,
) -> Result<(), crate::http::Error> {
	for (key, value) in object {
		if handled.contains(&key.as_str()) || (direct_supported && SIGNATURES.contains(&key.as_str())) {
			continue;
		}
		if (SIGNATURES.contains(&key.as_str()) && nonempty_signature(value)) || nested_signature(value)
		{
			return Err(error("unsupported Chat tool signature placement"));
		}
	}
	Ok(())
}

fn nested_signature(value: &Value) -> bool {
	match value {
		Value::Object(object) => object.iter().any(|(key, value)| {
			(SIGNATURES.contains(&key.as_str()) && nonempty_signature(value)) || nested_signature(value)
		}),
		Value::Array(values) => values.iter().any(nested_signature),
		_ => false,
	}
}

fn signatures(object: &Map<String, Value>) -> bool {
	SIGNATURES
		.iter()
		.any(|key| object.get(*key).is_some_and(nonempty_signature))
}

fn visit(
	value: &mut Value,
	kind: ResponseText,
	visitor: &mut dyn FnMut(ResponseText, &mut String),
) {
	match value {
		Value::String(text) => visitor(kind, text),
		Value::Array(values) => {
			for value in values {
				visit(value, kind, visitor);
			}
		},
		Value::Object(values) => {
			for value in values.values_mut() {
				visit(value, kind, visitor);
			}
		},
		_ => {},
	}
}

fn text_bytes(value: &Value) -> Option<usize> {
	match value {
		Value::String(text) => Some(text.len()),
		Value::Array(values) => values
			.iter()
			.try_fold(0usize, |sum, v| sum.checked_add(text_bytes(v)?)),
		Value::Object(values) => values
			.values()
			.try_fold(0usize, |sum, v| sum.checked_add(text_bytes(v)?)),
		_ => Some(0),
	}
}

fn measure(
	value: &Value,
	nodes: &mut usize,
	decoded: &mut usize,
	text: &mut usize,
	limit: usize,
) -> Result<(), crate::http::Error> {
	*nodes = nodes
		.checked_add(1)
		.filter(|n| *n <= limit.max(1))
		.ok_or_else(|| error("Chat tool JSON node budget exceeded"))?;
	match value {
		Value::String(value) => {
			*decoded = decoded
				.checked_add(value.len())
				.filter(|n| *n <= limit)
				.ok_or_else(|| error("Chat tool decoded JSON budget exceeded"))?;
			*text = text
				.checked_add(value.len())
				.filter(|n| *n <= limit)
				.ok_or_else(|| error("Chat message and tool text budget exceeded"))?;
		},
		Value::Array(values) => {
			for value in values {
				measure(value, nodes, decoded, text, limit)?;
			}
		},
		Value::Object(values) => {
			for (key, value) in values {
				*decoded = decoded
					.checked_add(key.len())
					.filter(|n| *n <= limit)
					.ok_or_else(|| error("Chat tool decoded JSON budget exceeded"))?;
				measure(value, nodes, decoded, text, limit)?;
			}
		},
		_ => {},
	}
	Ok(())
}

fn same_shape(before: &Value, after: &Value) -> bool {
	match (before, after) {
		(Value::String(_), Value::String(_)) => true,
		(Value::Array(a), Value::Array(b)) => {
			a.len() == b.len() && a.iter().zip(b).all(|(a, b)| same_shape(a, b))
		},
		(Value::Object(a), Value::Object(b)) => {
			a.len() == b.len()
				&& a
					.iter()
					.all(|(key, a)| b.get(key).is_some_and(|b| same_shape(a, b)))
		},
		_ => before == after,
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	fn delta(choice: u64, tool: u64, arguments: &str, start: bool) -> Value {
		let mut value = json!({"choices":[{"index":choice,"delta":{"tool_calls":[{
			"index":tool,"function":{"arguments":arguments}
		}]}}]});
		if start {
			let call = &mut value["choices"][0]["delta"]["tool_calls"][0];
			call["id"] = json!(format!("call_{choice}_{tool}"));
			call["type"] = json!("function");
			call["function"]["name"] = json!("lookup");
		}
		value
	}

	#[test]
	fn chat_tools_strict_roots_and_escaped_leaf_boundaries() {
		for arguments in [
			r#"{"alice@example.com":["alice\u0040example.com",123,true,null,{"x":"{\"y\":1}"}]}"#,
			r#"["alice@","example.com","\uD83D\uDE00"]"#,
			r#""root""#,
			"123",
			"true",
			"null",
			"[]",
			"{}",
		] {
			for cut in 0..=arguments.len() {
				if !arguments.is_char_boundary(cut) {
					continue;
				}
				let mut ledger = ChatToolEvents::new(8192);
				ledger
					.observe(&delta(4, 9, &arguments[..cut], true), 0)
					.unwrap();
				ledger
					.observe(&delta(4, 9, &arguments[cut..], false), 1)
					.unwrap();
				ledger.finish(0).unwrap();
				let mut seen = Vec::new();
				ledger.visit(&mut |kind, text| {
					assert_eq!(kind.scope, ContentScope::ToolInput);
					assert!(!kind.signed);
					seen.push(text.clone());
				});
				let expected = match arguments {
					v if v.starts_with("{\"alice") => vec!["alice@example.com", "{\"y\":1}"],
					v if v.starts_with("[\"alice") => vec!["alice@", "example.com", "😀"],
					"\"root\"" => vec!["root"],
					_ => Vec::new(),
				};
				assert_eq!(seen, expected);
				assert!(ledger.replacements().unwrap().is_empty());
			}
		}
	}

	#[test]
	fn chat_tools_malformed_arguments_never_become_a_prefix_success() {
		for arguments in [
			"",
			"{}[]",
			"{\"a\":1,\"a\":2}",
			"{\"a\":1,\"\\u0061\":2}",
			"[",
			"\"\\uD800\"",
			"\"bad\\q\"",
			"NaN",
		] {
			let mut ledger = ChatToolEvents::new(8192);
			ledger.observe(&delta(0, 0, arguments, true), 0).unwrap();
			let failure = ledger.finish(0).unwrap_err().to_string();
			assert_eq!(failure, "invalid Chat tool argument JSON");
		}
		let mut ledger = ChatToolEvents::new(8192);
		ledger.observe(&delta(0, 0, "{}", true), 0).unwrap();
		ledger.observe(&delta(0, 0, "true", false), 1).unwrap();
		assert!(ledger.finish(0).is_err());
	}

	#[test]
	fn chat_tools_identity_is_bound_and_order_is_canonical() {
		let mut ledger = ChatToolEvents::new(8192);
		for (event, (choice, tool, text)) in [
			(4, 9, "\"last\""),
			(0, 8, "\"middle\""),
			(0, 2, "\"first\""),
		]
		.into_iter()
		.enumerate()
		{
			ledger
				.observe(&delta(choice, tool, text, true), event)
				.unwrap();
		}
		ledger.finish(0).unwrap();
		let mut seen = Vec::new();
		ledger.visit(&mut |_, text| seen.push(text.clone()));
		assert_eq!(seen, ["first", "middle", "last"]);
		for path in ["id", "type", "name"] {
			let mut ledger = ChatToolEvents::new(8192);
			ledger.observe(&delta(0, 0, "{}", true), 0).unwrap();
			let mut next = delta(0, 0, "", false);
			let call = &mut next["choices"][0]["delta"]["tool_calls"][0];
			if path == "name" {
				call["function"][path] = json!("different");
			} else {
				call[path] = json!("different");
			}
			assert!(ledger.observe(&next, 1).is_err());
		}
		let mut duplicated = delta(0, 0, "{}", true);
		let calls = duplicated["choices"][0]["delta"]["tool_calls"]
			.as_array_mut()
			.unwrap();
		calls.push(calls[0].clone());
		assert!(ChatToolEvents::new(8192).observe(&duplicated, 0).is_err());
	}

	#[test]
	fn chat_tools_known_signatures_cover_all_decoded_leaves() {
		for location in ["call", "function", "google", "converted"] {
			let mut value = delta(0, 0, r#"["alice@example.com","safe"]"#, true);
			let call = &mut value["choices"][0]["delta"]["tool_calls"][0];
			match location {
				"call" => call["reasoning_signature"] = json!("opaque"),
				"function" => call["function"]["signature"] = json!({"opaque":true}),
				"google" => call["extra_content"] = json!({"google":{"thought_signature":"opaque"}}),
				_ => call["id"] = json!("base__thought__opaque"),
			}
			let mut ledger = ChatToolEvents::new(8192);
			ledger.observe(&value, 0).unwrap();
			ledger.finish(0).unwrap();
			let mut count = 0;
			ledger.visit(&mut |kind, _| {
				assert!(kind.signed, "{location}");
				count += 1;
			});
			assert_eq!(count, 2);
			ledger.visit(&mut |_, text| *text = "changed".into());
			assert!(ledger.replacements().is_err());
		}
	}

	#[test]
	fn chat_tools_replay_encodes_values_once_without_changing_structure() {
		let values = [
			delta(0, 0, r#" { "n":123,"key": ["alice@"#, true),
			delta(0, 0, r#"example.com",false] } "#, false),
		];
		let mut ledger = ChatToolEvents::new(8192);
		for (event, value) in values.iter().enumerate() {
			ledger.observe(value, event).unwrap();
		}
		ledger.finish(0).unwrap();
		ledger.visit(&mut |_, text| *text = "<EMAIL>\"\\\n😀".into());
		let mut events: Vec<_> = values
			.into_iter()
			.map(|value| Event { wire: 0..0, value })
			.collect();
		let mut changed = BTreeSet::new();
		ledger.replay(&mut events, &mut changed).unwrap();
		let arguments =
			&events[0].value["choices"][0]["delta"]["tool_calls"][0]["function"]["arguments"];
		let decoded =
			super::super::streaming_json::from_slice(arguments.as_str().unwrap().as_bytes()).unwrap();
		assert_eq!(decoded, json!({"n":123,"key":["<EMAIL>\"\\\n😀",false]}));
		assert_eq!(
			events[1].value["choices"][0]["delta"]["tool_calls"][0]["function"]["arguments"],
			""
		);
		assert_eq!(changed, BTreeSet::from([0, 1]));
		assert_eq!(
			events[0].value["choices"][0]["delta"]["tool_calls"][0]["id"],
			"call_0_0"
		);
	}

	#[test]
	fn chat_tools_aggregate_and_expansion_limits_are_checked() {
		let mut ledger = ChatToolEvents::new(128);
		assert!(
			ledger
				.observe(&delta(0, 0, &"x".repeat(129), true), 0)
				.is_err()
		);
		assert_eq!(ledger.encoded_bytes, 0);
		assert_eq!(ledger.positions, 0);
		let mut ledger = ChatToolEvents::new(128);
		ledger.observe(&delta(0, 0, "\"abcd\"", true), 0).unwrap();
		assert!(ledger.finish(125).is_err());
		let mut ledger = ChatToolEvents::new(128);
		ledger.observe(&delta(0, 0, "\"a\"", true), 0).unwrap();
		ledger.finish(0).unwrap();
		ledger.visit(&mut |_, text| *text = "\n".repeat(64));
		assert!(
			ledger.replacements().is_err(),
			"JSON escaping must be bounded too"
		);
	}
	#[test]
	fn chat_tools_changed_strings_preserve_exact_numeric_tokens_and_keys() {
		let source = r#" { "n":18446744073709551617, "f":0.12345678901234567890123456789, "e":1.234567890123456789e+20, "z":-0, "nested":["alice\u0040example.com",{"escaped\u0040key":"safe","n":1e-10}] } "#;
		let mut ledger = ChatToolEvents::new(8192);
		ledger.observe(&delta(0, 0, source, true), 0).unwrap();
		ledger.finish(0).unwrap();
		ledger.visit(&mut |_, text| {
			if text == "alice@example.com" {
				*text = "<EMAIL>".into();
			}
		});
		let result = ledger.replacements().unwrap();
		assert_eq!(
			result[&(0, 0)],
			source.replace(r#""alice\u0040example.com""#, r#""<EMAIL>""#)
		);
		assert!(super::super::streaming_json::from_slice(result[&(0, 0)].as_bytes()).is_ok());
	}
	#[test]
	fn chat_tools_unsupported_signature_metadata_excludes_argument_data() {
		for location in ["function", "vendor", "extra_vendor"] {
			let mut value = delta(0, 0, "{}", true);
			let call = &mut value["choices"][0]["delta"]["tool_calls"][0];
			match location {
				"function" => {
					call["function"]["extra_content"] = json!({"google":{"thought_signature":"opaque"}})
				},
				"vendor" => call["vendor"] = json!([{"nested":{"signature":false}}]),
				_ => call["extra_content"] = json!({"vendor":{"fingerprint":"opaque"}}),
			}
			let error = ChatToolEvents::new(8192).observe(&value, 0).unwrap_err();
			assert_eq!(
				error.to_string(),
				"unsupported Chat tool signature placement"
			);
		}
		let arguments = r#"{"signature":"alice@example.com","nested":{"thought_signature":"safe"},"json":"{\"signature\":\"data\"}"}"#;
		let mut ledger = ChatToolEvents::new(8192);
		ledger.observe(&delta(0, 0, arguments, true), 0).unwrap();
		ledger.finish(0).unwrap();
		let mut seen = Vec::new();
		ledger.visit(&mut |kind, text| {
			assert!(!kind.signed);
			seen.push(text.clone());
		});
		assert_eq!(
			seen,
			["alice@example.com", "safe", "{\"signature\":\"data\"}"]
		);
		ledger.visit(&mut |_, text| *text = "changed".into());
		let changed = ledger.replacements().unwrap();
		assert_eq!(
			super::super::streaming_json::from_slice(changed[&(0, 0)].as_bytes()).unwrap(),
			json!({"signature":"changed","nested":{"thought_signature":"changed"},"json":"changed"})
		);
	}
}
