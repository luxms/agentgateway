//! Concrete native Responses identities and text-copy destinations.
//! Snapshots extend an observed prefix; they never append that prefix a second time.

use std::collections::{BTreeMap, BTreeSet, VecDeque};

use serde_json::Value;

/// Inspect metadata only; arguments/input/delta are opaque payloads here.
fn tool_metadata_signatures(
	object: &serde_json::Map<String, Value>,
	handled: &[&str],
	direct: bool,
) -> Result<bool, crate::http::Error> {
	let mut signed = false;
	for (key, value) in object {
		if handled.contains(&key.as_str()) {
			continue;
		}
		if super::chat_events::SIGNATURES.contains(&key.as_str())
			&& super::chat_events::nonempty_signature(value)
		{
			if !direct {
				return Err(error("unsupported Responses tool signature placement"));
			}
			signed = true;
		} else if nested_tool_signature(value) {
			return Err(error("unsupported Responses tool signature placement"));
		}
	}
	Ok(signed)
}
fn nested_tool_signature(value: &Value) -> bool {
	match value {
		Value::Object(object) => object.iter().any(|(key, value)| {
			(super::chat_events::SIGNATURES.contains(&key.as_str())
				&& super::chat_events::nonempty_signature(value))
				|| nested_tool_signature(value)
		}),
		Value::Array(values) => values.iter().any(nested_tool_signature),
		_ => false,
	}
}

fn error(reason: &'static str) -> crate::http::Error {
	crate::http::Error::new(std::io::Error::other(reason))
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum Kind {
	Text,
	Refusal,
	Reasoning,
	Summary,
	Arguments,
	ToolInput,
}
impl Kind {
	fn field(self) -> &'static str {
		match self {
			Self::Refusal => "refusal",
			Self::Arguments => "arguments",
			Self::ToolInput => "input",
			_ => "text",
		}
	}
	fn list(self) -> &'static str {
		if self == Self::Summary {
			"summary"
		} else {
			"content"
		}
	}
	pub(super) fn protected(self) -> bool {
		!matches!(self, Self::Arguments | Self::ToolInput)
	}
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(super) struct Key {
	pub output: usize,
	pub part: usize,
	pub kind: Kind,
}
impl Key {
	pub(super) fn value<'a>(&self, response: &'a Value) -> &'a Value {
		let item = &response["output"][self.output];
		if self.kind.protected() {
			&item[self.kind.list()][self.part][self.kind.field()]
		} else {
			&item[self.kind.field()]
		}
	}
	pub(super) fn set(&self, response: &mut Value, text: String) {
		let item = &mut response["output"][self.output];
		if self.kind.protected() {
			item[self.kind.list()][self.part][self.kind.field()] = Value::String(text);
		} else {
			item[self.kind.field()] = Value::String(text);
		}
	}
}
#[derive(Clone, Copy, Debug)]
pub(super) enum Location {
	Scalar(&'static str),
	Part,
	Item,
	Response,
}
#[derive(Clone)]
pub(super) struct Copy {
	pub event: usize,
	pub key: Key,
	pub location: Location,
	pub fresh: std::ops::Range<usize>,
	pub source: std::ops::Range<u64>,
	pub append: bool,
}
#[derive(Clone, Copy, Debug)]
pub(super) struct Destination {
	pub key: Key,
	location: Location,
}
impl Copy {
	pub(super) fn destination(&self) -> Destination {
		Destination {
			key: self.key,
			location: self.location,
		}
	}
	pub(super) fn set(&self, value: &mut Value, text: String) {
		self.destination().set(value, text);
	}
}
impl Destination {
	pub(super) fn text<'a>(&self, value: &'a Value) -> &'a str {
		let value = match self.location {
			Location::Scalar(field) => &value[field],
			Location::Part => &value["part"][self.key.kind.field()],
			Location::Item => {
				let item = &value["item"];
				if self.key.kind.protected() {
					&item[self.key.kind.list()][self.key.part][self.key.kind.field()]
				} else {
					&item[self.key.kind.field()]
				}
			},
			Location::Response => self.key.value(&value["response"]),
		};
		value.as_str().expect("validated Responses copy text")
	}
	pub(super) fn set(&self, value: &mut Value, text: String) {
		match self.location {
			Location::Scalar(field) => value[field] = Value::String(text),
			Location::Part => value["part"][self.key.kind.field()] = Value::String(text),
			Location::Item => {
				let item = &mut value["item"];
				if self.key.kind.protected() {
					item[self.key.kind.list()][self.key.part][self.key.kind.field()] = Value::String(text);
				} else {
					item[self.key.kind.field()] = Value::String(text);
				}
			},
			Location::Response => self.key.set(&mut value["response"], text),
		}
	}
}
pub(super) struct Channel {
	pub text: String,
	pub first: Option<usize>,
	pub first_final: Option<usize>,
	pub immutable: bool,
	pub finalized: bool,
	added: bool,
	scalar_done: bool,
	part_done: bool,
}
#[derive(Clone, Copy)]
enum SnapshotKind {
	Added,
	Done,
	Progress,
	Completed,
	Incomplete,
}

#[derive(PartialEq, Eq)]
struct Carrier {
	call_id: String,
	signature: String,
}

fn decode_tool_carrier(encoded: &str) -> Result<Carrier, crate::http::Error> {
	let carrier = agent_llm::conversion::ToolCallSignatureCarrier::decode(encoded)
		.filter(|carrier| !carrier.call_id.is_empty())
		.ok_or_else(|| error("malformed Responses tool signature carrier"))?;
	Ok(Carrier {
		call_id: carrier.call_id,
		signature: carrier.signature,
	})
}
fn replay_carriers(pieces: &[ReasoningReplay]) -> impl Iterator<Item = &Carrier> {
	pieces.iter().filter_map(|piece| match piece {
		ReasoningReplay::Carrier(carrier) => Some(carrier),
		ReasoningReplay::Barrier => None,
	})
}

fn carrier_bytes(pieces: &[ReasoningReplay]) -> Result<usize, crate::http::Error> {
	pieces.iter().try_fold(0usize, |bytes, piece| match piece {
		ReasoningReplay::Carrier(carrier) => bytes
			.checked_add(carrier.call_id.len())
			.and_then(|n| n.checked_add(carrier.signature.len()))
			.ok_or_else(|| error("Responses tool carrier metadata exceeds budget")),
		ReasoningReplay::Barrier => Ok(bytes),
	})
}

#[derive(PartialEq, Eq)]
enum ReasoningReplay {
	Carrier(Carrier),
	Barrier,
}

struct Item {
	kind: String,
	id: Option<String>,
	name: Option<String>,
	call_id: Option<String>,
	added: bool,
	closed: bool,
	done_seen: bool,
	final_status: Option<&'static str>,
	immutable: bool,
	replay: Vec<ReasoningReplay>,
}
pub(super) struct ResponsesEventState {
	pub channels: BTreeMap<Key, Channel>,
	pub copies: Vec<Copy>,
	pub newly_immutable: Vec<Key>,
	pub newly_closed_tools: Vec<Key>,
	items: BTreeMap<usize, Item>,
	ids: BTreeMap<String, usize>,
	annotations: BTreeSet<(Key, usize)>,
	response_id: Option<String>,
	model: Option<String>,
	sequence: Option<u64>,
	terminal: bool,
	done: bool,
	bytes: usize,
	metadata_bytes: usize,
	limit: usize,
	max_entries: usize,
	max_copies: usize,
	inspect_tools: bool,
	replay_entries: usize,
}
impl ResponsesEventState {
	pub(super) fn new(limit: usize) -> Self {
		Self {
			channels: BTreeMap::new(),
			copies: Vec::new(),
			newly_immutable: Vec::new(),
			newly_closed_tools: Vec::new(),
			items: BTreeMap::new(),
			ids: BTreeMap::new(),
			annotations: BTreeSet::new(),
			response_id: None,
			model: None,
			sequence: None,
			terminal: false,
			done: false,
			bytes: 0,
			metadata_bytes: 0,
			limit,
			max_entries: (limit / 64).max(1),
			max_copies: (limit / 16).max(1),
			inspect_tools: false,
			replay_entries: 0,
		}
	}
	pub(super) fn new_with_tools(limit: usize) -> Self {
		Self {
			inspect_tools: true,
			..Self::new(limit)
		}
	}
	pub(super) fn sealed_tool(&self, key: Key) -> Result<(&str, bool), crate::http::Error> {
		let item = self
			.items
			.get(&key.output)
			.filter(|item| item.closed)
			.ok_or_else(|| error("Responses tool item is not closed"))?;
		if key.kind.protected()
			|| item.name.as_deref().is_none_or(str::is_empty)
			|| item.call_id.as_deref().is_none_or(str::is_empty)
		{
			return Err(error("incomplete Responses tool identity"));
		}
		let field = self
			.channels
			.get(&key)
			.filter(|field| field.finalized)
			.ok_or_else(|| error("Responses tool field is not finalized"))?;
		Ok((&field.text, field.immutable))
	}
	pub(super) fn is_terminal(&self) -> bool {
		self.terminal
	}
	pub(super) fn retained_source_bytes(&self) -> usize {
		self.bytes
	}
	pub(super) fn retained_metadata_bytes(&self) -> usize {
		self.metadata_bytes
	}

	pub(super) fn take_copies(&mut self) -> Vec<Copy> {
		std::mem::take(&mut self.copies)
	}
	pub(super) fn canonical(
		&self,
		value: &Value,
	) -> Result<(agent_llm::types::responses::Response, Value), crate::http::Error> {
		let response: agent_llm::types::responses::Response =
			serde_json::from_slice(&super::streaming_replay::bounded_json(value, self.limit)?)
				.map_err(|_| error("invalid buffered Responses canonical response"))?;
		let original: Value = serde_json::from_slice(&super::streaming_replay::bounded_json(
			&response, self.limit,
		)?)
		.map_err(|_| error("invalid buffered Responses canonical response"))?;
		for (key, field) in &self.channels {
			if key.value(&original).as_str() != Some(field.text.as_str()) {
				return Err(error("buffered Responses canonical field mapping changed"));
			}
		}
		Ok((response, original))
	}

	pub(super) fn next_sequence(&self) -> Option<u64> {
		self
			.sequence
			.map_or(Some(0), |sequence| sequence.checked_add(1))
	}

	pub(super) fn done(&mut self) -> Result<(), crate::http::Error> {
		if !self.terminal || self.done {
			return Err(error("invalid buffered Responses DONE ordering"));
		}
		self.done = true;
		Ok(())
	}
	pub(super) fn finish(&self) -> Result<(), crate::http::Error> {
		if !self.terminal {
			return Err(error("buffered Responses ended without terminal response"));
		}
		Ok(())
	}
	fn index(&self, value: &Value, field: &str) -> Result<usize, crate::http::Error> {
		let index = value
			.get(field)
			.and_then(Value::as_u64)
			.and_then(|n| usize::try_from(n).ok())
			.filter(|index| *index < self.max_entries)
			.ok_or_else(|| error("invalid buffered Responses index"))?;
		Ok(index)
	}
	fn bind_item(
		&mut self,
		output: usize,
		kind: &str,
		id: Option<&str>,
	) -> Result<(), crate::http::Error> {
		if output >= self.max_entries {
			return Err(error("buffered Responses item limit exceeded"));
		}
		if !matches!(
			kind,
			"message" | "reasoning" | "function_call" | "custom_tool_call"
		) {
			return Err(error("unsupported buffered Responses item type"));
		}
		if !self.items.contains_key(&output) {
			if self.items.len() >= self.max_entries {
				return Err(error("buffered Responses item limit exceeded"));
			}
			self.items.insert(
				output,
				Item {
					kind: kind.into(),
					id: None,
					name: None,
					call_id: None,
					added: false,
					closed: false,
					done_seen: false,
					final_status: None,
					immutable: false,
					replay: Vec::new(),
				},
			);
		}
		let item = self.items.get_mut(&output).expect("inserted item");
		if item.kind != kind {
			return Err(error("buffered Responses item type changed"));
		}
		if let Some(id) = id {
			if item.id.as_deref().is_some_and(|old| old != id) {
				return Err(error("buffered Responses item identity changed"));
			}
			if item.id.is_none() {
				self.metadata_bytes = self
					.metadata_bytes
					.checked_add(id.len())
					.filter(|n| *n <= self.limit)
					.ok_or_else(|| error("buffered Responses identity budget exceeded"))?;
				if !id.is_empty() {
					if self.ids.get(id).is_some_and(|slot| *slot != output) {
						return Err(error("buffered Responses item identity reused"));
					}
					self.ids.insert(id.to_owned(), output);
				}
				item.id = Some(id.to_owned());
			}
		}
		Ok(())
	}
	fn bind_tool_metadata(
		&mut self,
		output: usize,
		value: &Value,
		snapshot: bool,
	) -> Result<(), crate::http::Error> {
		let item = self.items.get_mut(&output).expect("bound item");
		for (field, established) in [("name", &mut item.name), ("call_id", &mut item.call_id)] {
			let supplied = value
				.get(field)
				.map(|value| {
					value
						.as_str()
						.ok_or_else(|| error("invalid buffered Responses tool identity"))
				})
				.transpose()?;
			if let Some(text) = supplied {
				if established.as_deref().is_some_and(|old| old != text) {
					return Err(error("buffered Responses tool identity changed"));
				}
				if established.is_none() {
					self.metadata_bytes = self
						.metadata_bytes
						.checked_add(text.len())
						.filter(|n| *n <= self.limit)
						.ok_or_else(|| error("buffered Responses identity budget exceeded"))?;
					*established = Some(text.to_owned());
				}
			} else if snapshot && established.is_some() {
				return Err(error("buffered Responses snapshot omits tool identity"));
			}
		}
		Ok(())
	}

	fn mark_immutable(&mut self, output: usize) {
		self.items.get_mut(&output).expect("bound item").immutable = true;
		for (key, channel) in self.channels.range_mut(item_fields(output)) {
			if !channel.immutable {
				channel.immutable = true;
				self.newly_immutable.push(*key);
			}
		}
	}
	fn tool_signatures(&mut self, output: usize, value: &Value) -> Result<(), crate::http::Error> {
		let object = value
			.as_object()
			.ok_or_else(|| error("invalid Responses tool metadata"))?;
		let mut signed = tool_metadata_signatures(
			object,
			&["arguments", "input", "delta", "extra_content"],
			true,
		)?;
		if let Some(extra) = object.get("extra_content").filter(|v| !v.is_null()) {
			let extra = extra
				.as_object()
				.ok_or_else(|| error("invalid Responses tool signature metadata"))?;
			tool_metadata_signatures(extra, &["google"], false)?;
			if let Some(google) = extra.get("google").filter(|v| !v.is_null()) {
				signed |= tool_metadata_signatures(
					google
						.as_object()
						.ok_or_else(|| error("invalid Responses tool signature metadata"))?,
					&[],
					true,
				)?;
			}
		}
		let item = &self.items[&output];
		signed |= [&item.id, &item.call_id]
			.into_iter()
			.flatten()
			.any(|id| agent_llm::conversion::generate_content::has_tool_call_signature(id));
		if signed {
			self.mark_immutable(output);
		}
		Ok(())
	}

	fn bind_carrier(&mut self, output: usize, value: &Value) -> Result<(), crate::http::Error> {
		use agent_llm::conversion::{ReasoningCarrier, ToolCallSignatureCarrier};
		let encrypted = value.get("encrypted_content").and_then(Value::as_str);
		if encrypted.is_some_and(|text| text.len() > self.limit) {
			return Err(error("Responses tool carrier metadata exceeds budget"));
		}
		let mut replay = Vec::new();
		if let Some(encoded) = encrypted.filter(|s| ToolCallSignatureCarrier::is_encoded(s)) {
			replay.push(ReasoningReplay::Carrier(decode_tool_carrier(encoded)?));
		} else if let Some(blocks) = encrypted.and_then(ReasoningCarrier::decode) {
			if blocks.len() > self.max_copies {
				return Err(error("Responses replay descriptor budget exceeded"));
			}
			for block in blocks {
				replay.push(match block {
					ReasoningCarrier::Thinking { signature, .. }
						if ToolCallSignatureCarrier::is_encoded(&signature) =>
					{
						ReasoningReplay::Carrier(decode_tool_carrier(&signature)?)
					},
					_ => ReasoningReplay::Barrier,
				});
			}
		} else {
			// read_reasoning_item ignores summary and emits one item per content part,
			// including an empty-text part. Empty decoded blocks likewise emit no item.
			let count = value
				.get("content")
				.and_then(Value::as_array)
				.map_or(0, Vec::len);
			if count > self.max_copies {
				return Err(error("Responses replay descriptor budget exceeded"));
			}
			replay.resize_with(count, || ReasoningReplay::Barrier);
		}
		let old = &self.items[&output].replay;
		if old
			.iter()
			.any(|piece| matches!(piece, ReasoningReplay::Carrier(_)))
			&& !replay_carriers(old).eq(replay_carriers(&replay))
		{
			return Err(error(
				"Responses tool signature carrier changed or disappeared",
			));
		}
		let entries = self
			.replay_entries
			.checked_sub(old.len())
			.and_then(|n| n.checked_add(replay.len()))
			.filter(|n| *n <= self.max_copies)
			.ok_or_else(|| error("Responses replay descriptor budget exceeded"))?;
		let old_bytes = carrier_bytes(old)?;
		let new_bytes = carrier_bytes(&replay)?;
		let metadata = self
			.metadata_bytes
			.checked_sub(old_bytes)
			.and_then(|n| n.checked_add(new_bytes))
			.filter(|n| *n <= self.limit)
			.ok_or_else(|| error("Responses tool carrier metadata exceeds budget"))?;
		self.items.get_mut(&output).expect("bound item").replay = replay;
		self.metadata_bytes = metadata;
		self.replay_entries = entries;
		Ok(())
	}
	fn attach_tool_carriers(&mut self) -> Result<(), crate::http::Error> {
		enum Replay<'a> {
			Call(usize, &'a str),
			Carrier(&'a Carrier),
			Barrier,
		}
		// Flatten exactly the replay-visible ordering of read_reasoning_item. A
		// single raw reasoning item may emit zero, one, or several carrier/barriers.
		let mut replay = Vec::new();
		for (output, item) in &self.items {
			match item.kind.as_str() {
				"function_call" | "custom_tool_call" => {
					let call_id = item
						.call_id
						.as_deref()
						.filter(|id| !id.is_empty())
						.ok_or_else(|| error("incomplete Responses tool identity"))?;
					if item.name.as_deref().is_none_or(str::is_empty) {
						return Err(error("incomplete Responses tool identity"));
					}
					replay.push(Replay::Call(*output, call_id));
				},
				"reasoning" => {
					for piece in &item.replay {
						replay.push(match piece {
							ReasoningReplay::Carrier(carrier) => Replay::Carrier(carrier),
							ReasoningReplay::Barrier => Replay::Barrier,
						});
					}
				},
				_ => replay.push(Replay::Barrier),
			}
		}
		// Match conversion::ir::attach_turn_signatures: next unsigned replay call
		// first, then FIFO remaining calls. Only prior carrier assignments consume
		// targets: direct metadata signedness does not change the replay parser's
		// initially unsigned call list. Raw output slots remain target identity.
		let mut assigned = BTreeSet::new();
		let mut detached = Vec::new();
		let mut pieces = replay.iter().peekable();
		while let Some(piece) = pieces.next() {
			let Replay::Carrier(carrier) = piece else {
				continue;
			};
			if let Some(Replay::Call(output, call_id)) = pieces.peek().copied()
				&& *call_id == carrier.call_id
				&& !assigned.contains(output)
			{
				assigned.insert(*output);
			} else {
				detached.push(*carrier);
			}
		}
		let mut targets: BTreeMap<&str, VecDeque<usize>> = BTreeMap::new();
		for piece in &replay {
			if let Replay::Call(output, call_id) = piece
				&& !assigned.contains(output)
			{
				targets.entry(call_id).or_default().push_back(*output);
			}
		}
		for carrier in detached {
			let output = targets
				.get_mut(carrier.call_id.as_str())
				.and_then(VecDeque::pop_front)
				.ok_or_else(|| error("unresolved Responses tool signature carrier"))?;
			assigned.insert(output);
		}
		drop(targets);
		drop(replay);
		for output in assigned {
			self.mark_immutable(output);
		}
		Ok(())
	}

	fn field(
		&mut self,
		key: Key,
		text: &str,
		event: usize,
		location: Location,
		append: bool,
		finalize: bool,
	) -> Result<(), crate::http::Error> {
		if self.copies.len() >= self.max_copies {
			return Err(error("buffered Responses copy limit exceeded"));
		}
		if !self.channels.contains_key(&key) {
			if self.items[&key.output].closed {
				return Err(error("buffered Responses field follows finalized item"));
			}
			if self.channels.len() >= self.max_entries || key.part >= self.max_entries {
				return Err(error("buffered Responses field limit exceeded"));
			}
			if self
				.channels
				.range(
					Key {
						kind: Kind::Text,
						..key
					}..=Key {
						kind: Kind::ToolInput,
						..key
					},
				)
				.any(|(old, _)| old.kind.list() == key.kind.list())
			{
				return Err(error("buffered Responses part type changed"));
			}
			self.channels.insert(
				key,
				Channel {
					text: String::new(),
					first: None,
					first_final: None,
					immutable: self
						.annotations
						.range((key, 0)..=(key, usize::MAX))
						.next()
						.is_some(),
					finalized: false,
					added: false,
					scalar_done: false,
					part_done: false,
				},
			);
		}
		let channel = self.channels.get_mut(&key).expect("inserted channel");
		let before = channel.text.len();
		let suffix = if append {
			if channel.finalized || self.items[&key.output].closed {
				return Err(error("buffered Responses delta follows finalized field"));
			}
			text
		} else {
			if !text.starts_with(&channel.text) || (channel.finalized && text != channel.text) {
				return Err(error("buffered Responses snapshot disagrees with text"));
			}
			&text[channel.text.len()..]
		};
		self.bytes = self
			.bytes
			.checked_add(suffix.len())
			.filter(|n| *n <= self.limit)
			.ok_or_else(|| error("buffered Responses semantic text budget exceeded"))?;
		channel.text.push_str(suffix);
		channel.finalized |= finalize;
		if finalize && channel.first_final.is_none() {
			channel.first_final = Some(self.copies.len());
		}
		if self.items[&key.output].immutable && !channel.immutable {
			channel.immutable = true;
			self.newly_immutable.push(key);
		}
		if !text.is_empty() && channel.first.is_none() {
			channel.first = Some(self.copies.len());
		}
		self.copies.push(Copy {
			event,
			key,
			location,
			fresh: if append {
				0..text.len()
			} else {
				before..text.len()
			},
			source: before as u64..channel.text.len() as u64,
			append,
		});
		Ok(())
	}
	fn part(
		&mut self,
		(output, part): (usize, usize),
		value: &Value,
		event: usize,
		location: Location,
		summary: bool,
		finalize: bool,
	) -> Result<Key, crate::http::Error> {
		let kind = match value.get("type").and_then(Value::as_str) {
			Some("output_text") if !summary && self.items[&output].kind == "message" => Kind::Text,
			Some("refusal") if !summary && self.items[&output].kind == "message" => Kind::Refusal,
			Some("reasoning_text") if !summary && self.items[&output].kind == "reasoning" => {
				Kind::Reasoning
			},
			Some("summary_text") if summary && self.items[&output].kind == "reasoning" => Kind::Summary,
			_ => return Err(error("unsupported buffered Responses part type")),
		};
		if value.get("logprobs").is_some_and(nonempty) {
			return Err(error("buffered Responses cannot inspect log probabilities"));
		}
		let text = value
			.get(kind.field())
			.and_then(Value::as_str)
			.ok_or_else(|| error("invalid buffered Responses text field"))?;
		let key = Key { output, part, kind };
		self.field(key, text, event, location, false, finalize)?;
		if value.get("annotations").is_some_and(nonempty) {
			let field = self.channels.get_mut(&key).expect("observed field");
			if !field.immutable {
				field.immutable = true;
				self.newly_immutable.push(key);
			}
		}
		Ok(key)
	}
	fn item(
		&mut self,
		output: usize,
		value: &Value,
		event: usize,
		location: Location,
		snapshot: SnapshotKind,
	) -> Result<(), crate::http::Error> {
		let kind = value
			.get("type")
			.and_then(Value::as_str)
			.ok_or_else(|| error("invalid buffered Responses item"))?;
		let id = value
			.get("id")
			.map(|id| {
				id.as_str()
					.ok_or_else(|| error("invalid buffered Responses item id"))
			})
			.transpose()?;
		self.bind_item(output, kind, id)?;
		if id.is_none()
			&& self.items[&output]
				.id
				.as_deref()
				.is_some_and(|id| !id.is_empty())
		{
			return Err(error("buffered Responses snapshot omits item identity"));
		}
		if matches!(kind, "function_call" | "custom_tool_call") {
			self.bind_tool_metadata(output, value, true)?;
		}
		if self.inspect_tools {
			if matches!(kind, "function_call" | "custom_tool_call") {
				self.tool_signatures(output, value)?;
			} else if kind == "reasoning" {
				self.bind_carrier(output, value)?;
			}
		}
		if kind == "message" && value.get("role").and_then(Value::as_str) != Some("assistant") {
			return Err(error("unsupported buffered Responses message role"));
		}
		let status = value
			.get("status")
			.map(|status| match status.as_str() {
				Some("in_progress") => Ok("in_progress"),
				Some("completed") => Ok("completed"),
				Some("incomplete") => Ok("incomplete"),
				_ => Err(error("invalid buffered Responses item status")),
			})
			.transpose()?;
		let item = self.items.get_mut(&output).expect("bound item");
		let valid_status = match snapshot {
			SnapshotKind::Added => status.is_none_or(|status| status == "in_progress"),
			SnapshotKind::Done | SnapshotKind::Completed => status != Some("in_progress"),
			SnapshotKind::Progress | SnapshotKind::Incomplete => true,
		};
		if !valid_status
			|| (item.closed && status == Some("in_progress"))
			|| item
				.final_status
				.is_some_and(|old| status.is_some_and(|status| old != status))
		{
			return Err(error("invalid buffered Responses item status transition"));
		}
		if matches!(status, Some("completed" | "incomplete")) {
			item.final_status = status;
		}
		let finalize = item.closed
			|| item.final_status.is_some()
			|| matches!(
				snapshot,
				SnapshotKind::Done | SnapshotKind::Completed | SnapshotKind::Incomplete
			);

		let immutable = std::iter::once("encrypted_content")
			.chain(super::chat_events::SIGNATURES)
			.any(|key| value.get(key).is_some_and(nonempty));
		if immutable {
			self.items.get_mut(&output).expect("bound item").immutable = true;
			for (key, channel) in self.channels.range_mut(item_fields(output)) {
				if !channel.immutable {
					channel.immutable = true;
					self.newly_immutable.push(*key);
				}
			}
		}
		let mut seen = BTreeSet::new();
		match kind {
			"message" | "reasoning" => {
				for list in if kind == "message" {
					&["content"][..]
				} else {
					&["summary", "content"][..]
				} {
					let parts = match value.get(*list) {
						Some(Value::Array(parts)) => parts.as_slice(),
						None | Some(Value::Null) if kind == "reasoning" && *list == "content" => &[],
						_ => return Err(error("invalid buffered Responses item parts")),
					};
					for (part, value) in parts.iter().enumerate() {
						seen.insert(self.part(
							(output, part),
							value,
							event,
							location,
							*list == "summary",
							finalize,
						)?);
					}
				}
			},
			"function_call" | "custom_tool_call" => {
				let kind = if kind == "function_call" {
					Kind::Arguments
				} else {
					Kind::ToolInput
				};
				let text = value
					.get(kind.field())
					.and_then(Value::as_str)
					.ok_or_else(|| error("invalid buffered Responses tool text"))?;
				let key = Key {
					output,
					part: 0,
					kind,
				};
				self.field(key, text, event, location, false, finalize)?;
				seen.insert(key);
			},
			_ => unreachable!(),
		}
		if finalize
			&& self
				.channels
				.range(item_fields(output))
				.any(|(key, _)| !seen.contains(key))
		{
			return Err(error(
				"buffered Responses item snapshot omits observed field",
			));
		}
		if finalize {
			if self.inspect_tools
				&& !self.items[&output].closed
				&& matches!(kind, "function_call" | "custom_tool_call")
			{
				self.newly_closed_tools.push(Key {
					output,
					part: 0,
					kind: if kind == "function_call" {
						Kind::Arguments
					} else {
						Kind::ToolInput
					},
				});
			}
			self.items.get_mut(&output).expect("bound item").closed = true;
		}
		Ok(())
	}
	pub(super) fn observe(
		&mut self,
		value: &Value,
		event: usize,
	) -> Result<Option<Value>, crate::http::Error> {
		self.newly_immutable.clear();
		self.newly_closed_tools.clear();
		if self.terminal || self.done {
			return Err(error("buffered Responses data follows terminal response"));
		}
		if let Some(sequence) = value.get("sequence_number") {
			let sequence = sequence
				.as_u64()
				.ok_or_else(|| error("invalid buffered Responses sequence number"))?;
			if self.sequence.is_some_and(|old| sequence <= old) {
				return Err(error(
					"buffered Responses sequence number is not increasing",
				));
			}
			self.sequence = Some(sequence);
		}
		let event_type = value
			.get("type")
			.and_then(Value::as_str)
			.ok_or_else(|| error("invalid buffered Responses event type"))?;
		match event_type {
			"response.created"
			| "response.in_progress"
			| "response.completed"
			| "response.incomplete" => {
				let response = value
					.get("response")
					.filter(|value| value.is_object())
					.ok_or_else(|| error("invalid buffered Responses response snapshot"))?;
				let terminal = matches!(event_type, "response.completed" | "response.incomplete");
				let expected = match event_type {
					"response.completed" => "completed",
					"response.incomplete" => "incomplete",
					_ => "in_progress",
				};
				if response.get("status").and_then(Value::as_str) != Some(expected) {
					return Err(error(
						"buffered Responses response status disagrees with event",
					));
				}
				for (field, established) in [("id", &mut self.response_id), ("model", &mut self.model)] {
					let text = response
						.get(field)
						.and_then(Value::as_str)
						.ok_or_else(|| error("invalid buffered Responses response identity"))?;
					if established.as_deref().is_some_and(|old| old != text) {
						return Err(error("buffered Responses response identity changed"));
					}
					if established.is_none() {
						self.metadata_bytes = self
							.metadata_bytes
							.checked_add(text.len())
							.filter(|n| *n <= self.limit)
							.ok_or_else(|| error("buffered Responses identity budget exceeded"))?;
						*established = Some(text.to_owned());
					}
				}
				if event_type == "response.incomplete"
					&& !matches!(
						response
							.get("incomplete_details")
							.and_then(|details| details.get("reason"))
							.and_then(Value::as_str),
						Some("max_output_tokens" | "content_filter")
					) {
					return Err(error("unsupported buffered Responses incomplete reason"));
				}
				if response.get("error").is_some_and(|v| !v.is_null()) {
					return Err(error("buffered Responses response carries an error"));
				}
				let output = response
					.get("output")
					.and_then(Value::as_array)
					.ok_or_else(|| error("invalid buffered Responses output snapshot"))?;
				if output.len() > self.max_entries {
					return Err(error("buffered Responses item limit exceeded"));
				}
				for (index, item) in output.iter().enumerate() {
					self.item(
						index,
						item,
						event,
						Location::Response,
						match event_type {
							"response.completed" => SnapshotKind::Completed,
							"response.incomplete" => SnapshotKind::Incomplete,
							_ => SnapshotKind::Progress,
						},
					)?;
				}
				if terminal {
					if self
						.annotations
						.iter()
						.any(|(key, _)| !self.channels.contains_key(key))
					{
						return Err(error("buffered Responses terminal omits annotated field"));
					}
					if self.items.keys().any(|index| *index >= output.len()) {
						return Err(error("buffered Responses terminal omits observed item"));
					}
					if self.inspect_tools {
						self.attach_tool_carriers()?;
					}
					self.terminal = true;
					return Ok(Some(response.clone()));
				}
			},
			"response.output_item.added" | "response.output_item.done" => {
				let output = self.index(value, "output_index")?;
				let done = event_type.ends_with(".done");
				if self.items.get(&output).is_some_and(|item| {
					if done {
						item.done_seen
					} else {
						item.added || item.closed
					}
				}) {
					return Err(error("invalid buffered Responses item lifecycle"));
				}
				self.item(
					output,
					&value["item"],
					event,
					Location::Item,
					if done {
						SnapshotKind::Done
					} else {
						SnapshotKind::Added
					},
				)?;
				if done {
					self
						.items
						.get_mut(&output)
						.expect("observed item")
						.done_seen = true;
				}
				if !done {
					self.items.get_mut(&output).expect("observed item").added = true;
				}
			},
			"response.content_part.added"
			| "response.content_part.done"
			| "response.reasoning_summary_part.added"
			| "response.reasoning_summary_part.done" => {
				let output = self.index(value, "output_index")?;
				let summary = event_type.starts_with("response.reasoning_summary");
				let part = self.index(
					value,
					if summary {
						"summary_index"
					} else {
						"content_index"
					},
				)?;
				let kind = if summary || value["part"]["type"] == "reasoning_text" {
					"reasoning"
				} else {
					"message"
				};
				let id = value
					.get("item_id")
					.and_then(Value::as_str)
					.ok_or_else(|| error("invalid buffered Responses item id"))?;
				self.bind_item(output, kind, Some(id))?;
				if self.items[&output].closed {
					return Err(error("buffered Responses part follows finalized item"));
				}
				let done = event_type.ends_with(".done");
				let key = self.part(
					(output, part),
					&value["part"],
					event,
					Location::Part,
					summary,
					done,
				)?;
				let channel = self.channels.get_mut(&key).expect("observed part");
				if if done {
					channel.part_done
				} else {
					channel.added || channel.finalized
				} {
					return Err(error("invalid buffered Responses part lifecycle"));
				}
				if done {
					channel.part_done = true;
				} else {
					channel.added = true;
				}
			},
			"response.output_text.annotation.added" => {
				let output = self.index(value, "output_index")?;
				let part = self.index(value, "content_index")?;
				let annotation = self.index(value, "annotation_index")?;
				let id = value
					.get("item_id")
					.and_then(Value::as_str)
					.ok_or_else(|| error("invalid buffered Responses item id"))?;
				self.bind_item(output, "message", Some(id))?;
				if self.items[&output].closed || !value.get("annotation").is_some_and(Value::is_object) {
					return Err(error("invalid buffered Responses annotation lifecycle"));
				}
				let key = Key {
					output,
					part,
					kind: Kind::Text,
				};
				if self.annotations.len() >= self.max_copies || !self.annotations.insert((key, annotation))
				{
					return Err(error("invalid buffered Responses annotation index"));
				}
				if let Some(channel) = self.channels.get_mut(&key)
					&& !channel.immutable
				{
					channel.immutable = true;
					self.newly_immutable.push(key);
				}
			},
			"response.output_text.delta"
			| "response.output_text.done"
			| "response.refusal.delta"
			| "response.refusal.done"
			| "response.reasoning_text.delta"
			| "response.reasoning_text.done"
			| "response.reasoning_summary_text.delta"
			| "response.reasoning_summary_text.done"
			| "response.function_call_arguments.delta"
			| "response.function_call_arguments.done"
			| "response.custom_tool_call_input.delta"
			| "response.custom_tool_call_input.done" => {
				let output = self.index(value, "output_index")?;
				let kind = if event_type.starts_with("response.output_text.") {
					Kind::Text
				} else if event_type.starts_with("response.refusal.") {
					Kind::Refusal
				} else if event_type.starts_with("response.reasoning_summary_text.") {
					Kind::Summary
				} else if event_type.starts_with("response.reasoning_text.") {
					Kind::Reasoning
				} else if event_type.starts_with("response.function_call_arguments.") {
					Kind::Arguments
				} else {
					Kind::ToolInput
				};
				let item_kind = match kind {
					Kind::Text | Kind::Refusal => "message",
					Kind::Reasoning | Kind::Summary => "reasoning",
					Kind::Arguments => "function_call",
					Kind::ToolInput => "custom_tool_call",
				};
				let part = if !kind.protected() {
					0
				} else {
					self.index(
						value,
						if kind == Kind::Summary {
							"summary_index"
						} else {
							"content_index"
						},
					)?
				};
				let id = value
					.get("item_id")
					.and_then(Value::as_str)
					.ok_or_else(|| error("invalid buffered Responses item id"))?;
				self.bind_item(output, item_kind, Some(id))?;
				if !kind.protected() {
					self.bind_tool_metadata(output, value, false)?;
					if self.inspect_tools {
						self.tool_signatures(output, value)?;
					}
				}
				if self.items[&output].closed {
					return Err(error("buffered Responses text follows finalized item"));
				}
				if value.get("logprobs").is_some_and(nonempty) {
					return Err(error("buffered Responses cannot inspect log probabilities"));
				}
				let done = event_type.ends_with(".done");
				let key = Key { output, part, kind };
				if done
					&& self
						.channels
						.get(&key)
						.is_some_and(|channel| channel.scalar_done)
				{
					return Err(error("duplicate buffered Responses field done"));
				}
				let field = if done { kind.field() } else { "delta" };
				let text = value
					.get(field)
					.and_then(Value::as_str)
					.ok_or_else(|| error("invalid buffered Responses text field"))?;
				self.field(key, text, event, Location::Scalar(field), !done, done)?;
				if done {
					self
						.channels
						.get_mut(&key)
						.expect("observed field")
						.scalar_done = true;
				}
			},
			"response.failed" | "error" => return Err(error("buffered Responses provider failed")),
			_ => return Err(error("unsupported buffered Responses event type")),
		}
		Ok(None)
	}
}
fn nonempty(value: &Value) -> bool {
	match value {
		Value::Null => false,
		Value::String(text) => !text.is_empty(),
		Value::Array(values) => !values.is_empty(),
		_ => true,
	}
}

// Key ordering groups one item's fields, then one part's small kind namespace.
// These ranges avoid visiting unrelated items on every snapshot or new field.
fn item_fields(output: usize) -> std::ops::RangeInclusive<Key> {
	Key {
		output,
		part: 0,
		kind: Kind::Text,
	}..=Key {
		output,
		part: usize::MAX,
		kind: Kind::ToolInput,
	}
}

#[cfg(test)]
mod tool_tests;
