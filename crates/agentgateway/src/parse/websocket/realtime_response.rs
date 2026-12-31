//! Realtime response containment. Windows remain legacy inspection, not verified
//! incremental frontiers; previously released text/audio cannot be recalled.
//! Active original text and identity strings each have an aggregate B bound. Retained
//! wire has a separate 2B bound; provisional parsed items have a separate B bound
//! (replacement can temporarily retain old and new snapshots). Lifetime identities
//! and pending copy references have B-derived caps; completed text is retired.

use std::collections::{BTreeMap, VecDeque};
use std::sync::Arc;

use bytes::Bytes;
use serde_json::Value;

use crate::cel::RequestSnapshot;
use crate::llm::policy::streaming_guardrails::{
	DEFAULT_EVAL_THRESHOLD, OVERLAP_BYTES, evaluate_window,
};
use crate::llm::policy::{PromptGuard, StreamingEvaluator, StreamingGuardrailOutcome};
use crate::proxy::httpproxy::PolicyClient;
use crate::telemetry::log::GuardrailLog;

fn error(message: &'static str) -> crate::http::Error {
	crate::http::Error::new(std::io::Error::other(message))
}
fn string<'a>(value: &'a Value, field: &str) -> Result<&'a str, crate::http::Error> {
	value
		.get(field)
		.and_then(Value::as_str)
		.filter(|s| !s.is_empty())
		.ok_or_else(|| error("invalid Realtime identity or type"))
}
fn text<'a>(value: &'a Value, field: &str) -> Result<&'a str, crate::http::Error> {
	value
		.get(field)
		.and_then(Value::as_str)
		.ok_or_else(|| error("invalid Realtime text field"))
}
fn index(value: &Value, field: &str, limit: usize) -> Result<usize, crate::http::Error> {
	value
		.get(field)
		.and_then(Value::as_u64)
		.and_then(|v| usize::try_from(v).ok())
		.filter(|v| *v < limit)
		.ok_or_else(|| error("invalid Realtime content index"))
}
// Count canonical bytes before retaining a provisional parsed snapshot. The
// parser already bounds depth/nodes; this adds an aggregate retained-copy bound.
fn json_size(value: &Value, limit: usize) -> Result<usize, crate::http::Error> {
	struct Counter {
		bytes: usize,
		limit: usize,
	}
	impl std::io::Write for Counter {
		fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
			self.bytes = self
				.bytes
				.checked_add(bytes.len())
				.filter(|n| *n <= self.limit)
				.ok_or_else(|| std::io::Error::other("Realtime provisional item budget exceeded"))?;
			Ok(bytes.len())
		}
		fn flush(&mut self) -> std::io::Result<()> {
			Ok(())
		}
	}
	let mut counter = Counter { bytes: 0, limit };
	serde_json::to_writer(&mut counter, value).map_err(crate::http::Error::new)?;
	Ok(counter.bytes)
}
type ChannelKey = (usize, usize);
#[derive(Clone, Copy, PartialEq, Eq)]
enum TextKind {
	Text,
	Transcript,
}
struct Channel {
	kind: TextKind,
	text: String,
	ready: usize,
	closed: bool,
	added: bool,
	done: bool,
	part_done: bool,
	final_evaluated: bool,
	retired: bool,
}
struct Item {
	id: String,
	kind: String,
	closed: bool,
	added: bool,
	done: bool,
}
struct Response {
	evaluators: Vec<Box<dyn StreamingEvaluator>>,
	items: BTreeMap<usize, Item>,
	channels: BTreeMap<ChannelKey, Channel>,
	blocked: bool,
	terminal: bool,
}
struct Unbound {
	item: Option<Value>,
	bytes: usize,
	complete: bool,
	blocked: bool,
}
struct Held {
	raw: Bytes,
	owner: Option<String>,
	needs: Vec<(ChannelKey, usize)>,
	unbound: Option<String>,
}
struct Update<'a> {
	key: ChannelKey,
	kind: TextKind,
	text: &'a str,
	append: bool,
	close: bool,
	added: bool,
	done: bool,
	part_done: bool,
}

pub(super) enum Directive {
	Forward(Bytes),
	Intervene {
		response_id: Option<String>,
		outcome: StreamingGuardrailOutcome,
	},
	Cancel {
		response_id: String,
	},
}
pub(super) struct RealtimeResponses {
	guard: PromptGuard,
	client: PolicyClient,
	headers: ::http::HeaderMap,
	original: Option<Arc<RequestSnapshot>>,
	log: GuardrailLog,
	responses: BTreeMap<String, Response>,
	owners: BTreeMap<String, (String, usize)>,
	unbound: BTreeMap<String, Unbound>,
	provisional_bytes: usize,
	held: VecDeque<Held>,
	wire_bytes: usize,
	text_bytes: usize,
	metadata_bytes: usize,
	records: usize,
	held_refs: usize,
	limit: usize,
	max_records: usize,
}
impl RealtimeResponses {
	pub(super) fn new(
		guard: &PromptGuard,
		client: &PolicyClient,
		headers: &::http::HeaderMap,
		original: Option<Arc<RequestSnapshot>>,
		log: GuardrailLog,
		limit: usize,
	) -> Self {
		Self {
			guard: guard.clone(),
			client: client.clone(),
			headers: headers.clone(),
			original,
			log,
			responses: BTreeMap::new(),
			owners: BTreeMap::new(),
			unbound: BTreeMap::new(),
			provisional_bytes: 0,
			held: VecDeque::new(),
			wire_bytes: 0,
			text_bytes: 0,
			metadata_bytes: 0,
			records: 0,
			held_refs: 0,
			limit,
			max_records: (limit / 64).max(1),
		}
	}
	fn charge_record(&mut self, bytes: usize) -> Result<(), crate::http::Error> {
		if self.records >= self.max_records {
			return Err(error("Realtime identity record budget exceeded"));
		}
		self.metadata_bytes = self
			.metadata_bytes
			.checked_add(bytes)
			.filter(|n| *n <= self.limit)
			.ok_or_else(|| error("Realtime identity byte budget exceeded"))?;
		self.records += 1;
		Ok(())
	}
	fn create(&mut self, id: &str) -> Result<(), crate::http::Error> {
		if self.responses.contains_key(id) {
			return Err(error("duplicate Realtime response identity"));
		}
		self.charge_record(id.len())?;
		self.responses.insert(
			id.to_owned(),
			Response {
				evaluators: self.guard.begin_streaming_response_guard(
					&self.client,
					&self.headers,
					self.original.clone(),
					None,
					self.log.clone(),
				),
				items: BTreeMap::new(),
				channels: BTreeMap::new(),
				blocked: false,
				terminal: false,
			},
		);
		Ok(())
	}
	fn bind_item(
		&mut self,
		response: &str,
		output: usize,
		id: &str,
		kind: &str,
	) -> Result<(), crate::http::Error> {
		let state = self
			.responses
			.get(response)
			.ok_or_else(|| error("unknown Realtime response identity"))?;
		if let Some(old) = state.items.get(&output) {
			if old.id != id || old.kind != kind {
				return Err(error("Realtime item identity changed"));
			}
			return Ok(());
		}
		if state.terminal && !state.blocked {
			return Err(error("Realtime item follows terminal response"));
		}
		if self
			.owners
			.get(id)
			.is_some_and(|(owner, slot)| owner != response || *slot != output)
		{
			return Err(error("Realtime item identity reused"));
		}
		let bytes = id
			.len()
			.checked_mul(2)
			.and_then(|n| n.checked_add(response.len()))
			.and_then(|n| n.checked_add(kind.len()))
			.ok_or_else(|| error("Realtime identity byte budget exceeded"))?;
		self.charge_record(bytes)?;
		self
			.owners
			.insert(id.to_owned(), (response.to_owned(), output));
		self
			.responses
			.get_mut(response)
			.expect("bound response")
			.items
			.insert(
				output,
				Item {
					id: id.to_owned(),
					kind: kind.to_owned(),
					closed: false,
					added: false,
					done: false,
				},
			);
		Ok(())
	}
	fn part<'a>(
		&self,
		key: ChannelKey,
		value: &'a Value,
		close: bool,
		added: bool,
		part_done: bool,
	) -> Result<Update<'a>, crate::http::Error> {
		let (kind, field) = match string(value, "type")? {
			"text" | "output_text" => (TextKind::Text, "text"),
			"audio" | "output_audio" => (TextKind::Transcript, "transcript"),
			_ => return Err(error("unsupported Realtime response content part")),
		};
		// Known audio data is opaque; textual transcript is always protected separately.
		if kind == TextKind::Transcript
			&& value
				.get("audio")
				.is_some_and(|v| !v.is_null() && !v.is_string())
		{
			return Err(error("invalid Realtime audio content"));
		}
		Ok(Update {
			key,
			kind,
			text: if kind == TextKind::Transcript && !close && value.get(field).is_none() {
				""
			} else {
				text(value, field)?
			},
			append: false,
			close,
			added,
			done: false,
			part_done,
		})
	}
	fn item<'a>(
		&mut self,
		response: &str,
		output: usize,
		value: &'a Value,
		close: bool,
		explicit_added: bool,
		explicit_done: bool,
	) -> Result<Vec<Update<'a>>, crate::http::Error> {
		let id = string(value, "id")?;
		let kind = string(value, "type")?;
		if !matches!(
			kind,
			"message"
				| "function_call"
				| "function_call_output"
				| "mcp_call"
				| "mcp_list_tools"
				| "mcp_approval_request"
				| "mcp_approval_response"
		) {
			return Err(error("unsupported Realtime output item"));
		}
		self.bind_item(response, output, id, kind)?;
		let old = &self.responses[response].items[&output];
		if explicit_added && (old.added || old.closed) || explicit_done && old.done {
			return Err(error("duplicate Realtime item lifecycle event"));
		}
		if value
			.get("status")
			.is_some_and(|v| !matches!(v.as_str(), Some("in_progress" | "completed" | "incomplete")))
		{
			return Err(error("invalid Realtime item status"));
		}
		if old.closed && value.get("status").and_then(Value::as_str) == Some("in_progress") {
			return Err(error("Realtime item status reopened"));
		}
		let mut updates = Vec::new();
		if kind == "message" {
			if string(value, "role")? != "assistant" {
				return Err(error("unsupported Realtime output message role"));
			}
			let parts = value
				.get("content")
				.and_then(Value::as_array)
				.ok_or_else(|| error("invalid Realtime message content"))?;
			if parts.len() > self.max_records {
				return Err(error("Realtime content record budget exceeded"));
			}
			for (part, part_value) in parts.iter().enumerate() {
				updates.push(self.part((output, part), part_value, close, false, false)?);
			}
			if close
				&& self.responses[response]
					.channels
					.range((output, 0)..=(output, usize::MAX))
					.any(|((_, part), _)| *part >= parts.len())
			{
				return Err(error("Realtime item snapshot omits text"));
			}
		} else {
			// Preserve valid known tools without claiming ToolInput/ToolOutput inspection.
			serde_json::from_value::<async_openai::types::realtime::RealtimeConversationItem>(
				value.clone(),
			)
			.map_err(|_| error("invalid Realtime opaque tool item"))?;
		}
		let item = self
			.responses
			.get_mut(response)
			.expect("response")
			.items
			.get_mut(&output)
			.expect("item");
		item.added |= explicit_added;
		item.done |= explicit_done;
		item.closed |= close;
		Ok(updates)
	}
	fn update(&mut self, response: &str, update: &Update<'_>) -> Result<usize, crate::http::Error> {
		let state = &self.responses[response];
		if !state.channels.contains_key(&update.key) {
			if state.terminal || (state.items[&update.key.0].closed && !update.close) {
				return Err(error("Realtime text follows item closure"));
			}
			self.charge_record(0)?;
			self
				.responses
				.get_mut(response)
				.expect("response")
				.channels
				.insert(
					update.key,
					Channel {
						kind: update.kind,
						text: String::new(),
						ready: 0,
						closed: false,
						added: false,
						done: false,
						part_done: false,
						final_evaluated: false,
						retired: false,
					},
				);
		}
		let channel = self
			.responses
			.get_mut(response)
			.expect("response")
			.channels
			.get_mut(&update.key)
			.expect("channel");
		if channel.kind != update.kind
			|| update.added && (channel.added || channel.closed)
			|| update.done && channel.done
			|| update.part_done && channel.part_done
		{
			return Err(error("invalid Realtime text channel lifecycle"));
		}
		if update.append && channel.closed {
			return Err(error("Realtime text delta follows closure"));
		}
		let suffix = if channel.retired {
			if update.append || !update.close {
				return Err(error("Realtime text follows retired channel"));
			}
			channel.final_evaluated = false;
			update.text
		} else if update.append {
			update.text
		} else {
			if !update.text.starts_with(&channel.text) || channel.closed && update.text != channel.text {
				return Err(error("Realtime text snapshot disagrees with deltas"));
			}
			&update.text[channel.text.len()..]
		};
		self.text_bytes = self
			.text_bytes
			.checked_add(suffix.len())
			.filter(|n| *n <= self.limit)
			.ok_or_else(|| error("Realtime retained text budget exceeded"))?;
		channel.text.push_str(suffix);
		channel.closed |= update.close;
		channel.added |= update.added;
		channel.done |= update.done;
		channel.part_done |= update.part_done;
		Ok(channel.text.len())
	}
	async fn evaluate(
		&mut self,
		response: &str,
		key: ChannelKey,
		final_copy: bool,
		out: &mut Vec<Directive>,
	) -> Result<(), crate::http::Error> {
		let state = self.responses.get_mut(response).expect("response");
		if state.blocked {
			return Ok(());
		}
		let channel = state.channels.get_mut(&key).expect("channel");
		if channel.text.is_empty()
			|| final_copy && channel.final_evaluated
			|| !final_copy && channel.ready == channel.text.len()
		{
			return Ok(());
		}
		let mut start = if final_copy {
			0
		} else {
			channel.ready.saturating_sub(OVERLAP_BYTES)
		};
		while !channel.text.is_char_boundary(start) {
			start -= 1;
		}
		let blocked = evaluate_window(&mut state.evaluators, &channel.text[start..]).await;
		if let Some(outcome) = blocked {
			state.blocked = true;
			// A blocked response keeps identity ownership but does not retain dead text.
			for channel in state.channels.values_mut() {
				self.text_bytes -= channel.text.len();
				channel.text = String::new();
				channel.ready = 0;
			}
			out.push(Directive::Intervene {
				response_id: Some(response.to_owned()),
				outcome,
			});
		} else {
			channel.ready = channel.ready.max(channel.text.len());
			channel.final_evaluated |= final_copy;
		}
		Ok(())
	}
	fn drain(&mut self, out: &mut Vec<Directive>) {
		while let Some(entry) = self.held.front() {
			let state = entry.owner.as_ref().map(|id| &self.responses[id]);
			let unbound = entry.unbound.as_ref().map(|id| &self.unbound[id]);
			let blocked =
				state.is_some_and(|state| state.blocked) || unbound.is_some_and(|item| item.blocked);
			if !blocked && unbound.is_some_and(|item| !item.complete) {
				break;
			}
			if !blocked
				&& !entry.needs.iter().all(|(key, end)| {
					state.is_some_and(|state| {
						state
							.channels
							.get(key)
							.is_some_and(|channel| channel.ready >= *end)
					})
				}) {
				break;
			}
			let entry = self.held.pop_front().expect("front");
			self.wire_bytes -= entry.raw.len();
			self.held_refs -= entry.needs.len();
			if !blocked {
				out.push(Directive::Forward(entry.raw));
			}
		}
	}
	async fn flush_pending(&mut self, out: &mut Vec<Directive>) -> Result<(), crate::http::Error> {
		let work = self
			.responses
			.iter()
			.flat_map(|(id, state)| {
				state
					.channels
					.iter()
					.filter(|(_, c)| c.ready < c.text.len())
					.map(move |(key, _)| (id.clone(), *key))
			})
			.collect::<Vec<_>>();
		for (id, key) in work {
			self.evaluate(&id, key, false, out).await?;
		}
		self.drain(out);
		Ok(())
	}
	fn retire_text(&mut self, response: &str) {
		for channel in self
			.responses
			.get_mut(response)
			.expect("response")
			.channels
			.values_mut()
		{
			self.text_bytes -= channel.text.len();
			channel.text = String::new();
			channel.retired = true;
			// Keep the proved endpoint: an earlier FIFO entry may still depend on it.
		}
	}
	async fn observe_unbound(
		&mut self,
		id: &str,
		item: &Value,
		complete: bool,
		out: &mut Vec<Directive>,
	) -> Result<(), crate::http::Error> {
		if self.unbound.get(id).is_some_and(|state| state.blocked) {
			return Ok(());
		}
		if item
			.get("status")
			.is_some_and(|v| !matches!(v.as_str(), Some("in_progress" | "completed" | "incomplete")))
		{
			return Err(error("invalid Realtime unbound item status"));
		}
		if self.unbound.get(id).is_some_and(|state| state.complete) && !complete {
			return Err(error("Realtime unbound item reopened"));
		}
		let parts = item
			.get("content")
			.and_then(Value::as_array)
			.ok_or_else(|| error("invalid Realtime message content"))?;
		if parts.len() > self.max_records {
			return Err(error("Realtime content record budget exceeded"));
		}
		let mut total = 0usize;
		for (slot, part) in parts.iter().enumerate() {
			let update = self.part((0, slot), part, complete, false, false)?;
			total = total
				.checked_add(update.text.len())
				.filter(|n| *n <= self.limit)
				.ok_or_else(|| error("Realtime retained text budget exceeded"))?;
		}
		// Every older held snapshot must be a prefix of this one. Replacing a pending
		// sensitive snapshot with unrelated safe text must never release the old wire.
		if let Some(previous) = self.unbound.get(id).and_then(|state| state.item.as_ref()) {
			let old = previous["content"].as_array().expect("validated content");
			if old.len() > parts.len() {
				return Err(error("Realtime unbound snapshot omits text"));
			}
			for (slot, old_part) in old.iter().enumerate() {
				let before = self.part((0, slot), old_part, false, false, false)?;
				let after = self.part((0, slot), &parts[slot], complete, false, false)?;
				if before.kind != after.kind || !after.text.starts_with(before.text) {
					return Err(error("Realtime unbound snapshot disagrees with text"));
				}
			}
		}
		if !self.unbound.contains_key(id) {
			self.charge_record(id.len())?;
			self.unbound.insert(
				id.to_owned(),
				Unbound {
					item: None,
					bytes: 0,
					complete: false,
					blocked: false,
				},
			);
		}
		let old_bytes = self.unbound[id].bytes;
		if complete {
			let mut evaluators = self.guard.begin_streaming_response_guard(
				&self.client,
				&self.headers,
				self.original.clone(),
				None,
				self.log.clone(),
			);
			let mut blocked = false;
			for (slot, part) in parts.iter().enumerate() {
				let update = self.part((0, slot), part, true, false, false)?;
				if !update.text.is_empty()
					&& let Some(outcome) = evaluate_window(&mut evaluators, update.text).await
				{
					out.push(Directive::Intervene {
						response_id: None,
						outcome,
					});
					blocked = true;
					break;
				}
			}
			self.provisional_bytes -= old_bytes;
			let state = self.unbound.get_mut(id).expect("item");
			state.item = None;
			state.bytes = 0;
			state.complete = true;
			state.blocked = blocked;
		} else {
			let bytes = json_size(item, self.limit)?;
			let next = self
				.provisional_bytes
				.checked_sub(old_bytes)
				.and_then(|n| n.checked_add(bytes))
				.filter(|n| *n <= self.limit)
				.ok_or_else(|| error("Realtime provisional item budget exceeded"))?;
			let state = self.unbound.get_mut(id).expect("item");
			state.item = Some(item.clone());
			state.bytes = bytes;
			self.provisional_bytes = next;
		}
		Ok(())
	}
	async fn resolve_unbound(
		&mut self,
		response: &str,
		output: usize,
		id: &str,
		out: &mut Vec<Directive>,
	) -> Result<(), crate::http::Error> {
		if !self.unbound.contains_key(id) {
			return Ok(());
		}
		self.bind_item(response, output, id, "message")?;
		let state = self.unbound.get_mut(id).expect("item");
		let pending = state.item.take();
		self.provisional_bytes -= state.bytes;
		state.bytes = 0;
		let blocked = state.blocked;
		let mut needs = Vec::new();
		if blocked && !self.blocked(response)? {
			self.responses.get_mut(response).expect("response").blocked = true;
			self.retire_text(response);
			out.push(Directive::Cancel {
				response_id: response.to_owned(),
			});
		} else if let Some(item) = pending
			&& !self.blocked(response)?
		{
			let updates = self.item(response, output, &item, false, false, false)?;
			for update in &updates {
				needs.push((update.key, self.update(response, update)?));
			}
		}
		let count = self
			.held
			.iter()
			.filter(|entry| entry.unbound.as_deref() == Some(id))
			.count();
		self.held_refs = needs
			.len()
			.checked_mul(count)
			.and_then(|n| self.held_refs.checked_add(n))
			.filter(|n| *n <= (self.limit / 16).max(1))
			.ok_or_else(|| error("Realtime held reference budget exceeded"))?;
		for entry in &mut self.held {
			if entry.unbound.as_deref() == Some(id) {
				entry.unbound = None;
				entry.owner = Some(response.to_owned());
				entry.needs = needs.clone();
			}
		}
		Ok(())
	}
	fn blocked(&self, id: &str) -> Result<bool, crate::http::Error> {
		self
			.responses
			.get(id)
			.map(|state| state.blocked)
			.ok_or_else(|| error("unknown Realtime response identity"))
	}
	pub(super) async fn process(
		&mut self,
		value: &Value,
		raw: Bytes,
	) -> Result<Vec<Directive>, crate::http::Error> {
		if self.guard.response.is_empty() {
			return Ok(vec![Directive::Forward(raw)]);
		}
		let kind = string(value, "type")?;
		let mut out = Vec::new();
		let mut owner = None;
		let mut updates = Vec::new();
		let mut terminal = false;
		let mut unbound_owner = None;
		// Resolve provisional conversation copies before the corresponding response snapshot.
		// They use the same channel/evaluator path and retain their original FIFO position.
		if kind == "response.created" {
			let response = &value["response"];
			if string(response, "status")? != "in_progress" {
				return Err(error("invalid Realtime created status"));
			}
			self.create(string(response, "id")?)?;
		}
		if matches!(kind, "response.created" | "response.done") {
			let response = &value["response"];
			let id = string(response, "id")?;
			if let Some(items) = response.get("output").and_then(Value::as_array) {
				for (slot, item) in items.iter().enumerate() {
					self
						.resolve_unbound(id, slot, string(item, "id")?, &mut out)
						.await?;
				}
			}
		} else if kind.starts_with("response.") && value.get("item_id").is_some() {
			self
				.resolve_unbound(
					string(value, "response_id")?,
					index(value, "output_index", self.max_records)?,
					string(value, "item_id")?,
					&mut out,
				)
				.await?;
		} else if matches!(
			kind,
			"response.output_item.added" | "response.output_item.done"
		) {
			self
				.resolve_unbound(
					string(value, "response_id")?,
					index(value, "output_index", self.max_records)?,
					string(&value["item"], "id")?,
					&mut out,
				)
				.await?;
		}
		match kind {
			"response.created" => {
				let response = &value["response"];
				let id = string(response, "id")?;
				if string(response, "status")? != "in_progress" {
					return Err(error("invalid Realtime created status"));
				}
				owner = Some(id.to_owned());
				if let Some(items) = response.get("output") {
					let items = items
						.as_array()
						.ok_or_else(|| error("invalid Realtime response output"))?;
					for (slot, item) in items.iter().enumerate() {
						if slot >= self.max_records {
							return Err(error("Realtime item budget exceeded"));
						}
						updates.extend(self.item(id, slot, item, false, false, false)?);
					}
				}
			},
			"response.done" => {
				let response = &value["response"];
				let id = string(response, "id")?;
				if !matches!(
					string(response, "status")?,
					"completed" | "incomplete" | "cancelled" | "failed"
				) {
					return Err(error("invalid Realtime terminal status"));
				}
				if !self.responses.contains_key(id) {
					return Err(error("unknown Realtime terminal response"));
				}
				if string(response, "status")? == "failed" && !self.blocked(id)? {
					return Err(error("Realtime provider response failed"));
				}
				owner = Some(id.to_owned());
				terminal = true;
				let items = response
					.get("output")
					.and_then(Value::as_array)
					.ok_or_else(|| error("invalid Realtime terminal output"))?;
				if items.len() > self.max_records {
					return Err(error("Realtime item budget exceeded"));
				}
				for (slot, item) in items.iter().enumerate() {
					if self.blocked(id)? {
						self.bind_item(id, slot, string(item, "id")?, string(item, "type")?)?;
					} else {
						updates.extend(self.item(id, slot, item, true, false, false)?);
					}
				}
				if !self.blocked(id)?
					&& self.responses[id]
						.items
						.keys()
						.any(|slot| *slot >= items.len())
				{
					return Err(error("Realtime terminal omits observed item"));
				}
			},
			"response.output_item.added" | "response.output_item.done" => {
				let id = string(value, "response_id")?;
				let slot = index(value, "output_index", self.max_records)?;
				owner = Some(id.to_owned());
				let item = &value["item"];
				if self.blocked(id)? {
					self.bind_item(id, slot, string(item, "id")?, string(item, "type")?)?;
				} else {
					if self.responses[id].terminal {
						return Err(error("Realtime output follows terminal response"));
					}
					updates = self.item(
						id,
						slot,
						item,
						kind.ends_with(".done"),
						kind.ends_with(".added"),
						kind.ends_with(".done"),
					)?;
				}
			},
			"response.content_part.added"
			| "response.content_part.done"
			| "response.output_text.delta"
			| "response.output_text.done"
			| "response.output_audio_transcript.delta"
			| "response.output_audio_transcript.done"
			| "response.output_audio.delta"
			| "response.output_audio.done" => {
				let id = string(value, "response_id")?;
				let slot = index(value, "output_index", self.max_records)?;
				let part = index(value, "content_index", self.max_records)?;
				self.bind_item(id, slot, string(value, "item_id")?, "message")?;
				owner = Some(id.to_owned());
				if !self.blocked(id)? {
					if self.responses[id].terminal {
						return Err(error("Realtime output follows terminal response"));
					}
					if kind.starts_with("response.content_part.") {
						updates.push(self.part(
							(slot, part),
							&value["part"],
							kind.ends_with(".done"),
							kind.ends_with(".added"),
							kind.ends_with(".done"),
						)?);
					} else if !matches!(
						kind,
						"response.output_audio.delta" | "response.output_audio.done"
					) {
						let transcript = kind.starts_with("response.output_audio_transcript.");
						let done = kind.ends_with(".done");
						updates.push(Update {
							key: (slot, part),
							kind: if transcript {
								TextKind::Transcript
							} else {
								TextKind::Text
							},
							text: text(
								value,
								if !done {
									"delta"
								} else if transcript {
									"transcript"
								} else {
									"text"
								},
							)?,
							append: !done,
							close: done,
							added: false,
							done,
							part_done: false,
						});
					} else if kind.ends_with(".delta") {
						text(value, "delta")?;
					}
				}
			},
			"response.function_call_arguments.delta"
			| "response.function_call_arguments.done"
			| "response.mcp_call_arguments.delta"
			| "response.mcp_call_arguments.done"
			| "response.mcp_call.in_progress"
			| "response.mcp_call.completed"
			| "response.mcp_call.failed" => {
				let id = string(value, "response_id")?;
				let slot = index(value, "output_index", self.max_records)?;
				let item_kind = if kind.starts_with("response.function_call_") {
					"function_call"
				} else {
					"mcp_call"
				};
				self.bind_item(id, slot, string(value, "item_id")?, item_kind)?;
				owner = Some(id.to_owned());
				if !self.blocked(id)? && self.responses[id].terminal {
					return Err(error("Realtime tool event follows terminal response"));
				}
				if kind.ends_with("arguments.delta") {
					text(value, "delta")?;
				} else if kind.ends_with("arguments.done") {
					text(value, "arguments")?;
				}
			},
			"conversation.item.created"
			| "conversation.item.added"
			| "conversation.item.done"
			| "conversation.item.retrieved" => {
				let item = &value["item"];
				let id = string(item, "id")?;
				if self.unbound.get(id).is_some_and(|item| item.blocked) {
					unbound_owner = Some(id.to_owned());
				} else if let Some((response, slot)) = self.owners.get(id).cloned() {
					owner = Some(response.clone());
					if !self.blocked(&response)? {
						updates = self.item(
							&response,
							slot,
							item,
							kind.ends_with(".done") || self.responses[&response].terminal,
							false,
							false,
						)?;
					}
				} else {
					let role = item.get("role").and_then(Value::as_str);
					if string(item, "type")? == "message" && matches!(role, Some("user" | "system")) {
						serde_json::from_value::<async_openai::types::realtime::RealtimeConversationItem>(
							item.clone(),
						)
						.map_err(|_| error("invalid Realtime input conversation echo"))?;
					} else if matches!(
						string(item, "type")?,
						"function_call_output" | "mcp_approval_response"
					) {
						serde_json::from_value::<async_openai::types::realtime::RealtimeConversationItem>(
							item.clone(),
						)
						.map_err(|_| error("invalid Realtime input tool echo"))?;
					} else {
						if string(item, "type")? != "message" || role != Some("assistant") {
							return Err(error("unsupported unbound Realtime conversation copy"));
						}
						let complete = kind.ends_with(".done")
							|| kind.ends_with(".retrieved")
							|| matches!(
								item.get("status").and_then(Value::as_str),
								Some("completed" | "incomplete")
							);
						self.observe_unbound(id, item, complete, &mut out).await?;
						unbound_owner = Some(id.to_owned());
					}
				}
			},
			"conversation.item.deleted"
			| "conversation.item.truncated"
			| "mcp_list_tools.in_progress"
			| "mcp_list_tools.completed"
			| "mcp_list_tools.failed" => {
				let id = string(value, "item_id")?;
				if let Some((response, _)) = self.owners.get(id) {
					owner = Some(response.clone());
				} else if self.unbound.contains_key(id) {
					unbound_owner = Some(id.to_owned());
				}
			},
			"output_audio_buffer.started"
			| "output_audio_buffer.stopped"
			| "output_audio_buffer.cleared" => {
				let id = string(value, "response_id")?;
				self.blocked(id)?;
				owner = Some(id.to_owned());
			},
			"session.created"
			| "session.updated"
			| "rate_limits.updated"
			| "input_audio_buffer.committed"
			| "input_audio_buffer.cleared"
			| "input_audio_buffer.speech_started"
			| "input_audio_buffer.speech_stopped"
			| "input_audio_buffer.timeout_triggered"
			| "input_audio_buffer.dtmf_event_received"
			| "conversation.item.input_audio_transcription.delta"
			| "conversation.item.input_audio_transcription.completed"
			| "conversation.item.input_audio_transcription.segment"
			| "conversation.item.input_audio_transcription.failed" => {
				if let Some(id) = value.get("item_id").and_then(Value::as_str)
					&& (self.owners.contains_key(id) || self.unbound.contains_key(id))
				{
					return Err(error("Realtime input event aliases output item"));
				}
				if value.get("response_id").is_some() {
					return Err(error("unexpected Realtime response ownership"));
				}
			},
			"error" => return Err(error("Realtime provider reported an error")),
			_ => return Err(error("unsupported Realtime server event")),
		}
		let mut needs = Vec::new();
		if let Some(id) = owner.as_deref() {
			if !self.blocked(id)? {
				for update in &updates {
					let end = self.update(id, update)?;
					needs.push((update.key, end));
					let channel = &self.responses[id].channels[&update.key];
					if update.close
						|| channel.text.len().saturating_sub(channel.ready)
							>= DEFAULT_EVAL_THRESHOLD.min(self.limit.max(1))
					{
						self
							.evaluate(id, update.key, update.close, &mut out)
							.await?;
					}
					if self.blocked(id)? {
						break;
					}
				}
			}
			if terminal {
				let state = self.responses.get_mut(id).expect("response");
				state.terminal = true;
			}
			if self.responses[id].terminal {
				self.retire_text(id);
			}
			if self.blocked(id)? {
				self.drain(&mut out);
				return Ok(out);
			}
		}
		self.drain(&mut out);
		if self
			.wire_bytes
			.checked_add(raw.len())
			.is_none_or(|n| n > self.limit.saturating_mul(2))
			|| self.held.len() >= self.max_records
			|| self
				.held_refs
				.checked_add(needs.len())
				.is_none_or(|n| n > (self.limit / 16).max(1))
		{
			self.flush_pending(&mut out).await?;
		}
		if owner
			.as_deref()
			.is_some_and(|id| self.responses[id].blocked)
		{
			return Ok(out);
		}
		self.wire_bytes = self
			.wire_bytes
			.checked_add(raw.len())
			.filter(|n| *n <= self.limit.saturating_mul(2))
			.ok_or_else(|| error("Realtime held wire budget exceeded"))?;
		self.held_refs = self
			.held_refs
			.checked_add(needs.len())
			.filter(|n| *n <= (self.limit / 16).max(1))
			.ok_or_else(|| error("Realtime held reference budget exceeded"))?;
		if self.held.len() >= self.max_records {
			return Err(error("Realtime held event budget exceeded"));
		}
		self.held.push_back(Held {
			raw,
			owner,
			needs,
			unbound: unbound_owner,
		});
		self.drain(&mut out);
		Ok(out)
	}
	pub(super) fn finish(&self) -> Result<(), crate::http::Error> {
		if self.guard.response.is_empty() {
			return Ok(());
		}
		if self.responses.values().any(|state| !state.terminal) || !self.held.is_empty() {
			return Err(error("Realtime connection ended with unfinished response"));
		}
		Ok(())
	}
}

#[cfg(test)]
mod tests {
	use serde_json::json;

	use super::*;

	fn inspection(limit: usize) -> RealtimeResponses {
		let guard: PromptGuard = serde_json::from_value(json!({"streaming":"Enabled","response":[{"regex":{"action":"reject","rules":[{"builtin":"email"}]},"rejection":{"body":"blocked","status":451}}]})).unwrap();
		RealtimeResponses::new(
			&guard,
			&crate::test_helpers::policy_client(),
			&::http::HeaderMap::new(),
			None,
			GuardrailLog::default(),
			limit,
		)
	}
	async fn send(
		state: &mut RealtimeResponses,
		value: Value,
	) -> Result<Vec<Directive>, crate::http::Error> {
		let raw = Bytes::from(serde_json::to_vec(&value).unwrap());
		state.process(&value, raw).await
	}
	fn created(id: &str) -> Value {
		json!({"type":"response.created","response":{"id":id,"status":"in_progress","output":[]}})
	}
	fn item(id: &str, text: &str, status: &str) -> Value {
		json!({"id":id,"type":"message","role":"assistant","status":status,"content":[{"type":"output_text","text":text}]})
	}
	fn done(id: &str, items: Vec<Value>) -> Value {
		json!({"type":"response.done","response":{"id":id,"status":"completed","output":items}})
	}
	fn forwards(out: &[Directive]) -> usize {
		out
			.iter()
			.filter(|d| matches!(d, Directive::Forward(_)))
			.count()
	}

	#[tokio::test]
	async fn realtime_completed_text_retires_and_retrieval_is_reinspected() {
		let mut state = inspection(4096);
		for n in 0..3 {
			let id = format!("r{n}");
			let item_id = format!("i{n}");
			send(&mut state, created(&id)).await.unwrap();
			let out = send(
				&mut state,
				done(&id, vec![item(&item_id, &"x".repeat(1800), "completed")]),
			)
			.await
			.unwrap();
			assert_eq!(forwards(&out), 1);
			assert_eq!(state.text_bytes, 0);
			assert_eq!(state.responses[&id].channels[&(0, 0)].ready, 1800);
		}
		let out = send(
			&mut state,
			json!({"type":"conversation.item.retrieved","item":item("i0","alice@example.com","completed")}),
		)
		.await
		.unwrap();
		assert!(matches!(&out[..],[Directive::Intervene{response_id:Some(id),..}] if id=="r0"));
		assert!(
			send(
				&mut state,
				done("r0", vec![item("i0", "alice@example.com", "completed")])
			)
			.await
			.unwrap()
			.is_empty()
		);
		assert_eq!(state.text_bytes, 0);
	}

	#[tokio::test]
	async fn realtime_retired_ready_end_survives_earlier_fifo_owner() {
		let mut state = inspection(8192);
		send(&mut state, created("a")).await.unwrap();
		send(&mut state, created("b")).await.unwrap();
		assert!(send(&mut state,json!({"type":"response.output_item.added","response_id":"a","output_index":0,"item":item("ia","pending","in_progress")})).await.unwrap().is_empty());
		assert!(
			send(&mut state, done("b", vec![item("ib", "safe", "completed")]))
				.await
				.unwrap()
				.is_empty()
		);
		assert_eq!(state.responses["b"].channels[&(0, 0)].text.capacity(), 0);
		let out = send(
			&mut state,
			done("a", vec![item("ia", "pending", "completed")]),
		)
		.await
		.unwrap();
		assert_eq!(forwards(&out), 3);
		assert_eq!(state.wire_bytes, 0);
		state.finish().unwrap();
	}

	#[tokio::test]
	async fn realtime_unbound_blocked_copy_gains_targeted_cancel_without_second_error() {
		let mut state = inspection(8192);
		let out = send(
			&mut state,
			json!({"type":"conversation.item.done","item":item("i","alice@example.com","completed")}),
		)
		.await
		.unwrap();
		assert!(matches!(
			&out[..],
			[Directive::Intervene {
				response_id: None,
				..
			}]
		));
		send(&mut state, created("r")).await.unwrap();
		let out=send(&mut state,json!({"type":"response.output_item.added","response_id":"r","output_index":0,"item":item("i","","in_progress")})).await.unwrap();
		assert!(matches!(&out[..],[Directive::Cancel{response_id}] if response_id=="r"));
		assert!(
			send(
				&mut state,
				done("r", vec![item("i", "alice@example.com", "completed")])
			)
			.await
			.unwrap()
			.is_empty()
		);
	}

	#[tokio::test]
	async fn realtime_unbound_prefixes_wait_for_binding_and_cannot_be_replaced() {
		let mut state = inspection(8192);
		assert!(
			send(
				&mut state,
				json!({"type":"conversation.item.added","item":item("i","alice@","in_progress")})
			)
			.await
			.unwrap()
			.is_empty()
		);
		send(&mut state, created("r")).await.unwrap();
		let out = send(
			&mut state,
			done("r", vec![item("i", "alice@example.com", "completed")]),
		)
		.await
		.unwrap();
		assert!(
			out
				.iter()
				.any(|d| matches!(d,Directive::Intervene{response_id:Some(id),..} if id=="r"))
		);
		assert!(
			!out
				.iter()
				.any(|d| matches!(d,Directive::Forward(bytes) if bytes.windows(6).any(|s|s==b"alice@")))
		);
		assert_eq!(state.provisional_bytes, 0);
		let mut other = inspection(8192);
		send(
			&mut other,
			json!({"type":"conversation.item.added","item":item("x","alice@","in_progress")}),
		)
		.await
		.unwrap();
		assert!(
			send(
				&mut other,
				json!({"type":"conversation.item.done","item":item("x","safe","completed")})
			)
			.await
			.is_err()
		);
	}

	#[tokio::test]
	async fn realtime_audio_added_without_transcript_then_transcript_done_is_inspected() {
		let mut state = inspection(8192);
		send(&mut state, created("r")).await.unwrap();
		send(&mut state,json!({"type":"response.content_part.added","response_id":"r","item_id":"i","output_index":0,"content_index":0,"part":{"type":"audio"}})).await.unwrap();
		let out=send(&mut state,json!({"type":"response.output_audio_transcript.done","response_id":"r","item_id":"i","output_index":0,"content_index":0,"transcript":"alice@example.com"})).await.unwrap();
		assert!(matches!(&out[..],[Directive::Intervene{response_id:Some(id),..}] if id=="r"));
	}
}
