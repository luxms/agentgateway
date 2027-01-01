//! Realtime identity, copy projection and connection-wide wire ownership.
//! Admitted built-in sequences use the shared commitment pipeline; other admitted
//! guards retain explicitly legacy windows. Audio bytes remain uninspected.
//! Active original and transformed histories each have an aggregate B bound;
//! shared pipeline text has a separate B bound and one derived Phone workspace.
//! Held wire and parsed JSON each have a 2B bound; provisional parsed items have
//! a B bound (replacement may temporarily retain old and new snapshots). Identity,
//! pipeline metadata and pending copy references have B-derived caps. Completed
//! scopes retire; later complete retrievals are fresh bounded policy operations.

use std::collections::{BTreeMap, VecDeque};
use std::sync::Arc;

use bytes::Bytes;
use serde_json::Value;

use crate::cel::RequestSnapshot;
use crate::llm::policy::realtime_sequence::{Charges, Limits, RealtimeSequence};
use crate::llm::policy::streaming_guardrails::{
	DEFAULT_EVAL_THRESHOLD, OVERLAP_BYTES, evaluate_window,
};
use crate::llm::policy::{
	PromptGuard, StreamingEvaluator, StreamingGuardrailOutcome, VerifiedBuiltinSequence,
};
use crate::proxy::httpproxy::PolicyClient;
use crate::telemetry::log::GuardrailLog;

fn error(message: &'static str) -> crate::http::Error {
	crate::http::Error::new(std::io::Error::other(message))
}
// One process call can release old held snapshots plus its current event. Each
// nonempty raw text copy can grow to one maximum marker per source byte, including
// early partial snapshots of a match completed later. Markers have no @ or digits
// and real <> boundaries, so none of the five detectors can remask/cross them.
// Reserve at most ten bytes for each newly encoded unmasked WebSocket frame.
fn forward_allowance(
	held_wire: usize,
	current_wire: usize,
	held_records: usize,
) -> Result<usize, crate::http::Error> {
	held_wire
		.checked_add(current_wire)
		.and_then(|n| n.checked_mul(crate::llm::policy::realtime_sequence::max_marker_len()))
		.and_then(|n| {
			held_records
				.checked_add(1)
				.and_then(|records| records.checked_mul(10))
				.and_then(|headers| n.checked_add(headers))
		})
		.ok_or_else(|| error("Realtime prepared output budget exceeded"))
}
fn charge_forward(used: &mut usize, limit: usize, bytes: usize) -> Result<(), crate::http::Error> {
	let next = used
		.checked_add(bytes)
		.filter(|n| *n <= limit)
		.ok_or_else(|| error("Realtime prepared output budget exceeded"))?;
	*used = next;
	Ok(())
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
fn json_size(
	value: &(impl serde::Serialize + ?Sized),
	limit: usize,
) -> Result<usize, crate::http::Error> {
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
fn replace_charge(
	total: &mut Charges,
	before: Charges,
	after: Charges,
) -> Result<(), crate::http::Error> {
	for (value, old, new) in [
		(&mut total.bytes, before.bytes, after.bytes),
		(&mut total.records, before.records, after.records),
		(&mut total.edits, before.edits, after.edits),
		(&mut total.workspace, before.workspace, after.workspace),
		(&mut total.metadata, before.metadata, after.metadata),
	] {
		*value = value
			.checked_sub(old)
			.and_then(|n| n.checked_add(new))
			.ok_or_else(|| error("Realtime sequence accounting overflow"))?;
	}
	Ok(())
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
	operation: Option<u64>,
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
#[derive(Clone, Copy)]
enum Location {
	Root(&'static str),
	Part(&'static str),
	Item(usize, &'static str),
	Response(usize, usize, &'static str),
}
impl Location {
	fn get(self, value: &Value) -> &str {
		self.at(value).as_str().expect("validated text")
	}
	fn at(self, value: &Value) -> &Value {
		match self {
			Self::Root(field) => &value[field],
			Self::Part(field) => &value["part"][field],
			Self::Item(part, field) => &value["item"]["content"][part][field],
			Self::Response(output, part, field) => {
				&value["response"]["output"][output]["content"][part][field]
			},
		}
	}
	fn set(self, value: &mut Value, text: String) {
		let target = match self {
			Self::Root(field) => &mut value[field],
			Self::Part(field) => &mut value["part"][field],
			Self::Item(part, field) => &mut value["item"]["content"][part][field],
			Self::Response(output, part, field) => {
				&mut value["response"]["output"][output]["content"][part][field]
			},
		};
		*target = Value::String(text);
	}
}
struct Copy {
	key: ChannelKey,
	start: u64,
	end: u64,
	fresh: bool,
	append: bool,
	location: Location,
}
struct History {
	end: u64,
	text: String,
}
struct Operation {
	sequence: RealtimeSequence,
	owner: Option<String>,
	unbound: Option<String>,
	completed: bool,
	inspected: bool,
	histories: BTreeMap<ChannelKey, History>,
	intervened: bool,
	queued_events: usize,
	retirement_queued: bool,
}
struct Held {
	event: u64,
	operation: Option<u64>,
	value: Option<Value>,
	json_charge: usize,
	copies: Vec<Copy>,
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
	verified: Option<VerifiedBuiltinSequence>,
	operations: BTreeMap<u64, Operation>,
	next_operation: u64,
	next_event: u64,
	json_bytes: usize,
	transformed_bytes: usize,
	sequence_charges: Charges,
	retiring: VecDeque<u64>,
	prepared: Vec<(u64, u64)>,
	settled_reports: Vec<u64>,
	work_since_yield: usize,
	forward_limit: usize,
	forward_bytes: usize,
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
			verified: VerifiedBuiltinSequence::from_guards(&guard.response),
			operations: BTreeMap::new(),
			next_operation: 0,
			next_event: 0,
			json_bytes: 0,
			transformed_bytes: 0,
			sequence_charges: Charges::default(),
			retiring: VecDeque::new(),
			prepared: Vec::new(),
			settled_reports: Vec::new(),
			work_since_yield: 0,
			forward_limit: 0,
			forward_bytes: 0,
		}
	}
	fn forward(&mut self, out: &mut Vec<Directive>, wire: Bytes) -> Result<(), crate::http::Error> {
		charge_forward(&mut self.forward_bytes, self.forward_limit, wire.len())?;
		out.push(Directive::Forward(wire));
		Ok(())
	}
	#[cfg(test)]
	pub(super) fn forward_budget(&self) -> (usize, usize) {
		(self.forward_limit, self.forward_bytes)
	}
	fn validate_mask_metadata(&self, value: &Value) -> Result<(), crate::http::Error> {
		use crate::llm::policy::realtime_sequence::immutable_metadata;
		if !self
			.verified
			.as_ref()
			.is_some_and(|capability| capability.has_mask)
		{
			return Ok(());
		}
		let check = |value: &Value| {
			if immutable_metadata(value) {
				Err(error(
					"Realtime Mask signed or annotated metadata is unsupported",
				))
			} else {
				Ok(())
			}
		};
		let item = |value: &Value| -> Result<(), crate::http::Error> {
			if value.get("type").and_then(Value::as_str) == Some("message")
				&& value.get("role").and_then(Value::as_str) == Some("assistant")
			{
				check(value)?;
				if let Some(parts) = value.get("content").and_then(Value::as_array) {
					for part in parts {
						check(part)?;
					}
				}
			}
			Ok(())
		};
		let kind = value.get("type").and_then(Value::as_str).unwrap_or("");
		if kind.starts_with("response.") {
			check(value)?;
		}
		if matches!(kind, "response.created" | "response.done") {
			check(&value["response"])?;
			if let Some(items) = value["response"].get("output").and_then(Value::as_array) {
				for value in items {
					item(value)?;
				}
			}
		} else if kind.starts_with("response.content_part.") {
			check(&value["part"])?;
		}
		if let Some(value) = value.get("item") {
			item(value)?;
		}
		Ok(())
	}
	#[cfg(test)]
	pub(super) fn has_pending_card(&self) -> bool {
		self
			.operations
			.values()
			.any(|op| op.sequence.has_pending_card())
	}
	#[cfg(test)]
	pub(super) fn has_phone_workspace(&self) -> bool {
		self.sequence_charges.workspace > 0
	}
	fn new_operation(
		&mut self,
		owner: Option<String>,
		unbound: Option<String>,
	) -> Result<u64, crate::http::Error> {
		if self.operations.len() >= self.max_records {
			return Err(error("Realtime operation record budget exceeded"));
		}
		let capability = self.verified.as_ref().expect("verified");
		let metadata = capability
			.actions
			.len()
			.checked_mul(96)
			.and_then(|n| self.sequence_charges.metadata.checked_add(n))
			.filter(|n| *n <= self.limit)
			.ok_or_else(|| error("Realtime sequence metadata budget exceeded"))?;
		let sequence = RealtimeSequence::new(capability, self.limit)?;
		self.sequence_charges.metadata = metadata;
		let id = self.next_operation;
		self.next_operation = id
			.checked_add(1)
			.ok_or_else(|| error("Realtime operation ordinal overflow"))?;
		self.operations.insert(
			id,
			Operation {
				sequence,
				owner,
				unbound,
				completed: false,
				inspected: false,
				histories: BTreeMap::new(),
				intervened: false,
				queued_events: 0,
				retirement_queued: false,
			},
		);
		Ok(id)
	}
	fn operation_limits(&self, id: u64) -> Result<Limits, crate::http::Error> {
		let own = self.operations[&id].sequence.charges();
		let all = self.sequence_charges;
		Ok(Limits {
			bytes: self.limit.saturating_sub(
				all
					.bytes
					.checked_sub(own.bytes)
					.ok_or_else(|| error("Realtime sequence accounting overflow"))?,
			),
			records: self.max_records.saturating_sub(
				all
					.records
					.checked_sub(own.records)
					.ok_or_else(|| error("Realtime sequence accounting overflow"))?,
			),
			edits: self.max_records.saturating_sub(
				all
					.edits
					.checked_sub(own.edits)
					.ok_or_else(|| error("Realtime sequence accounting overflow"))?,
			),
			metadata: self.limit.saturating_sub(
				all
					.metadata
					.checked_sub(own.metadata)
					.ok_or_else(|| error("Realtime sequence accounting overflow"))?,
			),
		})
	}
	fn account_operation(&mut self, id: u64, before: Charges) -> Result<(), crate::http::Error> {
		replace_charge(
			&mut self.sequence_charges,
			before,
			self.operations[&id].sequence.charges(),
		)
	}
	fn queue_retirement(&mut self, id: u64) {
		let op = self.operations.get_mut(&id).expect("operation");
		if (op.completed || op.intervened) && op.queued_events == 0 && !op.retirement_queued {
			op.retirement_queued = true;
			self.retiring.push_back(id);
		}
	}
	async fn drive(&mut self, id: u64, out: &mut Vec<Directive>) -> Result<(), crate::http::Error> {
		loop {
			let limits = self.operation_limits(id)?;
			let before = self.operations[&id].sequence.charges();
			let progress = self
				.operations
				.get_mut(&id)
				.expect("operation")
				.sequence
				.advance(limits)?;
			self.account_operation(id, before)?;
			if !progress.worked {
				break;
			}
			self.work_since_yield += 1;
			if progress.evaluated_row || self.work_since_yield >= 32 {
				self.work_since_yield = 0;
				tokio::task::yield_now().await;
			}
		}
		self.settle_operation(id, out);
		Ok(())
	}
	async fn feed_standalone(
		&mut self,
		op: u64,
		value: &Value,
		event: u64,
		complete: bool,
		out: &mut Vec<Directive>,
	) -> Result<Vec<Copy>, crate::http::Error> {
		let parts = value["item"]["content"]
			.as_array()
			.ok_or_else(|| error("invalid Realtime message content"))?;
		let mut copies = Vec::new();
		for (index, part) in parts.iter().enumerate() {
			let update = self.part((0, index), part, complete, false, false)?;
			let before = usize::try_from(self.operations[&op].sequence.observed(update.key))
				.map_err(|_| error("Realtime source offset overflow"))?;
			let suffix = update
				.text
				.get(before..)
				.ok_or_else(|| error("Realtime unbound source offset invalid"))?;
			let (start, fresh) = self
				.feed_verified(
					op,
					update.key,
					suffix,
					update.text.len() as u64,
					event,
					complete,
					out,
				)
				.await?;
			copies.push(Copy {
				key: update.key,
				start,
				end: update.text.len() as u64,
				fresh,
				append: false,
				location: Location::Item(
					index,
					if update.kind == TextKind::Transcript {
						"transcript"
					} else {
						"text"
					},
				),
			});
		}
		Ok(copies)
	}
	async fn inspect_pending_unbound(
		&mut self,
		id: &str,
		op: u64,
		binding: Option<(&str, usize)>,
		out: &mut Vec<Directive>,
	) -> Result<(), crate::http::Error> {
		// Move one already-bounded JSON owner out while inspecting it; never clone a
		// complete queue. Old field boundaries remain original event boundaries.
		for position in 0..self.held.len() {
			if self.held[position].unbound.as_deref() != Some(id)
				|| self.held[position].operation.is_some()
			{
				continue;
			}
			let value = self.held[position]
				.value
				.take()
				.expect("retained provisional JSON");
			let event = self.held[position].event;
			let copies = if let Some((response, output)) = binding {
				let updates = self.item(response, output, &value["item"], false, false, false)?;
				let mut copies = Vec::new();
				for update in &updates {
					let old = self.responses[response]
						.channels
						.get(&update.key)
						.map_or(0, |channel| channel.text.len());
					let end = self.update(response, update)?;
					let (start, fresh) = self
						.feed_verified(
							op,
							update.key,
							&update.text[old..],
							end as u64,
							event,
							false,
							out,
						)
						.await?;
					copies.push(Copy {
						key: update.key,
						start,
						end: end as u64,
						fresh,
						append: false,
						location: Self::location("conversation.item.added", update),
					});
				}
				copies
			} else {
				self.feed_standalone(op, &value, event, false, out).await?
			};
			self.held_refs = self
				.held_refs
				.checked_add(copies.len())
				.filter(|n| *n <= (self.limit / 16).max(1))
				.ok_or_else(|| error("Realtime held reference budget exceeded"))?;
			let entry = &mut self.held[position];
			entry.value = Some(value);
			entry.operation = Some(op);
			self
				.operations
				.get_mut(&op)
				.expect("operation")
				.queued_events += 1;
			entry.needs = copies
				.iter()
				.map(|copy| (copy.key, copy.end as usize))
				.collect();
			entry.copies = copies;
			if let Some((response, _)) = binding {
				entry.owner = Some(response.to_owned());
				entry.unbound = None;
			}
		}
		Ok(())
	}
	fn settle_operation(&mut self, id: u64, out: &mut Vec<Directive>) {
		let operation = self.operations.get_mut(&id).expect("operation");
		if operation.intervened || operation.sequence.winner(operation.completed).is_none() {
			return;
		}
		let outcome = operation
			.sequence
			.rejection(&self.guard.response, self.original.as_deref(), true)
			.expect("settled winner");
		self.settled_reports.push(id);
		operation.intervened = true;
		let owner = operation.owner.clone();
		if let Some(item) = &operation.unbound
			&& let Some(state) = self.unbound.get_mut(item)
		{
			state.blocked = true;
		}
		if let Some(owner) = &owner {
			self.responses.get_mut(owner).expect("response").blocked = true;
			self.retire_text(owner);
		}
		out.push(Directive::Intervene {
			response_id: owner,
			outcome,
		});
		self.queue_retirement(id);
	}
	#[allow(clippy::too_many_arguments)]
	async fn feed_verified(
		&mut self,
		id: u64,
		key: ChannelKey,
		source: &str,
		end: u64,
		event: u64,
		close: bool,
		out: &mut Vec<Directive>,
	) -> Result<(u64, bool), crate::http::Error> {
		let start = self.operations[&id].sequence.observed(key);
		let fresh = !source.is_empty();
		if fresh {
			self.operations.get_mut(&id).expect("operation").inspected = true;
			let limits = self.operation_limits(id)?;
			let before = self.operations[&id].sequence.charges();
			self
				.operations
				.get_mut(&id)
				.expect("operation")
				.sequence
				.register_field(key, end, event, limits)
				.await?;
			self.account_operation(id, before)?;
			let mut offset = 0;
			while offset < source.len() {
				let limits = self.operation_limits(id)?;
				let before = self.operations[&id].sequence.charges();
				let sequence = &mut self.operations.get_mut(&id).expect("operation").sequence;
				let amount = sequence.input_len(key, &source[offset..], limits)?;
				sequence.append(key, &source[offset..offset + amount], limits)?;
				self.account_operation(id, before)?;
				offset += amount;
				self.drive(id, out).await?;
			}
		}
		if close {
			self
				.operations
				.get_mut(&id)
				.expect("operation")
				.sequence
				.finish_channel(key)?;
			self.drive(id, out).await?;
		}
		Ok((start, fresh))
	}
	fn location(kind: &str, update: &Update<'_>) -> Location {
		let field = if update.kind == TextKind::Transcript {
			"transcript"
		} else {
			"text"
		};
		if matches!(kind, "response.created" | "response.done") {
			Location::Response(update.key.0, update.key.1, field)
		} else if kind.starts_with("response.content_part.") {
			Location::Part(field)
		} else if kind.starts_with("response.output_text.")
			|| kind.starts_with("response.output_audio_transcript.")
		{
			Location::Root(if update.append { "delta" } else { field })
		} else {
			Location::Item(update.key.1, field)
		}
	}
	fn prepare_verified(&mut self, entry: &mut Held) -> Result<(), crate::http::Error> {
		let Some(id) = entry.operation else {
			return Ok(());
		};
		let operation = self.operations.get_mut(&id).expect("operation");
		let value = entry.value.as_mut().expect("retained verified JSON");
		// One bounded scratch copy of the ready field outputs. Full snapshots borrow
		// the archive in preflight; they are not cloned once per destination here.
		let mut outputs = Vec::with_capacity(entry.copies.len());
		let mut removed = 0usize;
		let mut inserted = 0usize;
		let mut changed = false;
		for copy in &entry.copies {
			if copy.end == 0 {
				outputs.push(None);
				continue;
			}
			let fresh = if copy.fresh {
				Some(
					operation
						.sequence
						.field_text(copy.key, copy.end, self.limit)?,
				)
			} else {
				None
			};
			if let Some(fresh) = &fresh {
				let history = operation
					.histories
					.entry(copy.key)
					.or_insert_with(|| History {
						end: 0,
						text: String::new(),
					});
				if history.end != copy.start {
					return Err(error("Realtime transformed history is out of order"));
				}
				self.transformed_bytes = self
					.transformed_bytes
					.checked_add(fresh.len())
					.filter(|n| *n <= self.limit)
					.ok_or_else(|| error("Realtime transformed history budget exceeded"))?;
				history.text.push_str(fresh);
				history.end = copy.end;
			}
			let history = operation
				.histories
				.get(&copy.key)
				.ok_or_else(|| error("Realtime transformed history missing"))?;
			if history.end != copy.end {
				return Err(error("Realtime snapshot precedes transformed frontier"));
			}
			let replacement = if copy.append {
				fresh.as_deref().unwrap_or("")
			} else {
				&history.text
			};
			let original = copy.location.get(value);
			if replacement != original {
				removed = removed
					.checked_add(json_size(original, self.limit)?)
					.ok_or_else(|| error("Realtime projected event budget exceeded"))?;
				inserted = inserted
					.checked_add(json_size(replacement, self.limit)?)
					.ok_or_else(|| error("Realtime projected event budget exceeded"))?;
				changed = true;
			}
			outputs.push(fresh);
		}
		// Check final simultaneous ownership, not a field-order-dependent temporary
		// expansion before another field in this same event shrinks.
		let next = entry
			.json_charge
			.checked_sub(removed)
			.and_then(|n| n.checked_add(inserted))
			.filter(|n| *n <= self.limit)
			.ok_or_else(|| error("Realtime projected event budget exceeded"))?;
		let global = self
			.json_bytes
			.checked_sub(entry.json_charge)
			.and_then(|n| n.checked_add(next))
			.filter(|n| *n <= self.limit.saturating_mul(2))
			.ok_or_else(|| error("Realtime retained JSON budget exceeded"))?;
		for (copy, fresh) in entry.copies.iter().zip(&outputs) {
			if copy.end == 0 {
				continue;
			}
			let replacement = if copy.append {
				fresh.as_deref().unwrap_or("")
			} else {
				&operation.histories[&copy.key].text
			};
			if replacement != copy.location.get(value) {
				copy.location.set(value, replacement.to_owned());
			}
		}
		self.json_bytes = global;
		entry.json_charge = next;
		if changed {
			let bytes = serde_json::to_vec(value).map_err(crate::http::Error::new)?;
			if bytes.len() > self.limit {
				return Err(error("Realtime projected event budget exceeded"));
			}
			entry.raw = super::encode_ws_text_frame(&bytes);
		}
		for copy in &entry.copies {
			if copy.fresh {
				let before = operation.sequence.charges();
				operation.sequence.release_field(copy.key, copy.end)?;
				replace_charge(
					&mut self.sequence_charges,
					before,
					operation.sequence.charges(),
				)?;
			}
		}
		// Only the successful process handoff commits these tickets. A later error
		// in this call discards its local output vector and must not publish Mask.
		self.prepared.push((id, entry.event));
		Ok(())
	}
	fn drain_verified(&mut self, out: &mut Vec<Directive>) -> Result<(), crate::http::Error> {
		while let Some(entry) = self.held.front() {
			let blocked = entry
				.owner
				.as_ref()
				.is_some_and(|owner| self.responses[owner].blocked)
				|| entry
					.unbound
					.as_ref()
					.is_some_and(|id| self.unbound[id].blocked)
				|| entry
					.operation
					.is_some_and(|id| self.operations[&id].sequence.suppressing());
			if !blocked {
				if entry
					.unbound
					.as_ref()
					.is_some_and(|id| !self.unbound[id].complete)
					&& entry.operation.is_none()
				{
					break;
				}
				if let Some(id) = entry.operation {
					if !entry
						.copies
						.iter()
						.all(|copy| self.operations[&id].sequence.committed(copy.key) >= copy.end)
					{
						break;
					}
				} else if !entry.needs.is_empty() {
					break;
				}
			}
			let mut entry = self.held.pop_front().expect("front");
			let original_wire = entry.raw.len();
			if !blocked {
				self.prepare_verified(&mut entry)?;
			}
			self.wire_bytes -= original_wire;
			self.held_refs -= entry.needs.len();
			self.json_bytes -= entry.json_charge;
			if let Some(id) = entry.operation {
				let op = self.operations.get_mut(&id).expect("operation");
				op.queued_events = op
					.queued_events
					.checked_sub(1)
					.ok_or_else(|| error("Realtime event ownership underflow"))?;
				self.queue_retirement(id);
			}
			if !blocked {
				self.forward(out, entry.raw)?;
			}
		}
		Ok(())
	}
	fn plan_retirement(&mut self) -> Result<(Vec<u64>, Charges, usize), crate::http::Error> {
		let mut ids = Vec::new();
		let mut charges = self.sequence_charges;
		let mut history = self.transformed_bytes;
		while let Some(id) = self.retiring.pop_front() {
			let operation = self.operations.get_mut(&id).expect("retirement owner");
			operation.retirement_queued = false;
			if operation.queued_events != 0 {
				continue;
			}
			replace_charge(
				&mut charges,
				operation.sequence.charges(),
				Charges::default(),
			)?;
			for field in operation.histories.values() {
				history = history
					.checked_sub(field.text.len())
					.ok_or_else(|| error("Realtime history accounting underflow"))?;
			}
			ids.push(id);
		}
		Ok((ids, charges, history))
	}
	fn retire_operations(&mut self, plan: (Vec<u64>, Charges, usize)) {
		let (ids, charges, history) = plan;
		self.sequence_charges = charges;
		self.transformed_bytes = history;
		for id in ids {
			let mut operation = self
				.operations
				.remove(&id)
				.expect("prevalidated retirement");
			if operation.inspected {
				let _ = operation.sequence.report(
					&self.guard.response,
					&self.client,
					self.original.as_deref(),
					&self.log,
					operation.completed,
				);
			}
			if let Some(owner) = operation.owner
				&& self.responses[&owner].operation == Some(id)
			{
				self.responses.get_mut(&owner).expect("response").operation = None;
			}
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
		let operation = if self.verified.is_some() {
			Some(self.new_operation(Some(id.to_owned()), None)?)
		} else {
			None
		};
		self.responses.insert(
			id.to_owned(),
			Response {
				operation,
				evaluators: if self.verified.is_some() {
					Vec::new()
				} else {
					self.guard.begin_streaming_response_guard(
						&self.client,
						&self.headers,
						self.original.clone(),
						None,
						self.log.clone(),
					)
				},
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
	fn drain(&mut self, out: &mut Vec<Directive>) -> Result<(), crate::http::Error> {
		if self.verified.is_some() {
			return self.drain_verified(out);
		}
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
				self.forward(out, entry.raw)?;
			}
		}
		Ok(())
	}
	async fn flush_pending(&mut self, out: &mut Vec<Directive>) -> Result<(), crate::http::Error> {
		if self.verified.is_some() {
			self.drain(out)?;
			return Ok(());
		}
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
		self.drain(out)?;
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
			if self.verified.is_some() {
				self.provisional_bytes -= old_bytes;
				let state = self.unbound.get_mut(id).expect("item");
				state.item = None;
				state.bytes = 0;
				state.complete = true;
				return Ok(());
			}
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
		if !self.unbound.contains_key(id) || self.owners.contains_key(id) {
			return Ok(());
		}
		self.bind_item(response, output, id, "message")?;
		for entry in &mut self.held {
			if entry.unbound.as_deref() == Some(id) && entry.operation.is_some() {
				entry.owner = Some(response.to_owned());
			}
		}
		let state = self.unbound.get_mut(id).expect("item");
		let pending = state.item.take();
		self.provisional_bytes -= state.bytes;
		state.bytes = 0;
		let blocked = state.blocked;
		if self.verified.is_some() && !blocked && !self.blocked(response)? {
			let operation = self.responses[response]
				.operation
				.ok_or_else(|| error("Realtime response operation missing"))?;
			self
				.inspect_pending_unbound(id, operation, Some((response, output)), out)
				.await?;
			return Ok(());
		}
		let mut needs = Vec::new();
		if blocked && !self.blocked(response)? {
			self.responses.get_mut(response).expect("response").blocked = true;
			if let Some(id) = self.responses[response].operation {
				self.operations.get_mut(&id).expect("operation").intervened = true;
				self.queue_retirement(id);
			}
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
		self.forward_limit = forward_allowance(self.wire_bytes, raw.len(), self.held.len())?;
		self.forward_bytes = 0;
		self.validate_mask_metadata(value)?;
		let mut result = self.process_inner(value, raw).await;
		if let Ok(directives) = &mut result {
			// The ID on a directive controls only provider cancellation. Final-copy
			// findings still block and report, but cancelling a completed response can
			// produce a provider error that disrupts an unrelated active response.
			directives.retain_mut(|directive| match directive {
				Directive::Intervene { response_id, .. } => {
					if response_id
						.as_ref()
						.is_some_and(|id| self.responses.get(id).is_some_and(|state| state.terminal))
					{
						*response_id = None;
					}
					true
				},
				Directive::Cancel { response_id } => !self
					.responses
					.get(response_id)
					.is_some_and(|state| state.terminal),
				Directive::Forward(_) => true,
			});
			let retirement = self.plan_retirement()?;
			for (operation, event) in self.prepared.drain(..) {
				self
					.operations
					.get_mut(&operation)
					.expect("preparation owner")
					.sequence
					.mark_prepared(event);
			}
			for id in self.settled_reports.drain(..) {
				let _ = self
					.operations
					.get_mut(&id)
					.expect("settled operation")
					.sequence
					.report(
						&self.guard.response,
						&self.client,
						self.original.as_deref(),
						&self.log,
						true,
					);
			}
			self.retire_operations(retirement);
		} else {
			self.prepared.clear();
			self.settled_reports.clear();
		}
		result
	}
	async fn process_inner(
		&mut self,
		value: &Value,
		raw: Bytes,
	) -> Result<Vec<Directive>, crate::http::Error> {
		if self.guard.response.is_empty() {
			let mut out = Vec::new();
			self.forward(&mut out, raw)?;
			return Ok(out);
		}
		let kind = string(value, "type")?;
		let event = self.next_event;
		self.next_event = self
			.next_event
			.checked_add(1)
			.ok_or_else(|| error("Realtime event ordinal overflow"))?;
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
		let mut copies = Vec::new();
		let mut operation = None;
		if self.verified.is_some()
			&& value.get("item").is_some()
			&& let Some(id) = unbound_owner.as_deref()
			&& self.unbound[id].complete
			&& !self.unbound[id].blocked
		{
			let op = self.new_operation(None, Some(id.to_owned()))?;
			self.inspect_pending_unbound(id, op, None, &mut out).await?;
			copies = self
				.feed_standalone(op, value, event, true, &mut out)
				.await?;
			needs = copies
				.iter()
				.map(|copy| (copy.key, copy.end as usize))
				.collect();
			self.operations.get_mut(&op).expect("operation").completed = true;
			self.queue_retirement(op);
			self.drive(op, &mut out).await?;
			operation = Some(op);
		}
		if let Some(id) = owner.as_deref() {
			if self.verified.is_some() && !self.blocked(id)? {
				operation = Some(if self.responses[id].terminal {
					self.new_operation(Some(id.to_owned()), None)?
				} else {
					self.responses[id].operation.expect("response operation")
				});
			}
			if !self.blocked(id)? {
				for update in &updates {
					let old = self.responses[id]
						.channels
						.get(&update.key)
						.map_or(0, |channel| {
							if channel.retired {
								0
							} else {
								channel.text.len()
							}
						});
					let end = self.update(id, update)?;
					needs.push((update.key, end));
					if let Some(op) = operation {
						let source = if update.append {
							update.text
						} else {
							&update.text[old..]
						};
						let (start, fresh) = self
							.feed_verified(
								op,
								update.key,
								source,
								end as u64,
								event,
								update.close,
								&mut out,
							)
							.await?;
						copies.push(Copy {
							key: update.key,
							start,
							end: end as u64,
							fresh,
							append: update.append,
							location: Self::location(kind, update),
						});
						let committed = self.operations[&op].sequence.committed(update.key);
						self
							.responses
							.get_mut(id)
							.expect("response")
							.channels
							.get_mut(&update.key)
							.expect("channel")
							.ready = usize::try_from(committed)
							.map_err(|_| error("Realtime source offset overflow"))?
							.max(old);
					} else {
						let channel = &self.responses[id].channels[&update.key];
						if update.close
							|| channel.text.len().saturating_sub(channel.ready)
								>= DEFAULT_EVAL_THRESHOLD.min(self.limit.max(1))
						{
							self
								.evaluate(id, update.key, update.close, &mut out)
								.await?;
						}
					}
					if self.blocked(id)? {
						break;
					}
				}
			}
			if terminal {
				self.responses.get_mut(id).expect("response").terminal = true;
			}
			if self.responses[id].terminal {
				if let Some(op) = operation {
					self.operations.get_mut(&op).expect("operation").completed = true;
					self.queue_retirement(op);
					self.drive(op, &mut out).await?;
				}
				self.retire_text(id);
			}
			if self.blocked(id)? {
				self.drain(&mut out)?;
				return Ok(out);
			}
		}
		self.drain(&mut out)?;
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
		let json_charge = if self.verified.is_some() {
			json_size(value, self.limit)?
		} else {
			0
		};
		self.json_bytes = self
			.json_bytes
			.checked_add(json_charge)
			.filter(|n| *n <= self.limit.saturating_mul(2))
			.ok_or_else(|| error("Realtime retained JSON budget exceeded"))?;
		if let Some(id) = operation {
			self
				.operations
				.get_mut(&id)
				.expect("operation")
				.queued_events += 1;
		}
		self.held.push_back(Held {
			event,
			operation,
			copies,
			json_charge,
			value: self.verified.is_some().then(|| value.clone()),
			raw,
			owner,
			needs,
			unbound: unbound_owner,
		});
		self.drain(&mut out)?;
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

impl Drop for RealtimeResponses {
	fn drop(&mut self) {
		for operation in self.operations.values_mut() {
			if operation.inspected {
				let _ = operation.sequence.report(
					&self.guard.response,
					&self.client,
					self.original.as_deref(),
					&self.log,
					false,
				);
			}
		}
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

	#[test]
	fn realtime_forward_charge_is_fixed_until_next_process_call() {
		let limit = forward_allowance(80, 20, 3).unwrap();
		assert_eq!(limit, 15 * 100 + 10 * 4);
		let mut used = 0;
		charge_forward(&mut used, limit, 100).unwrap();
		charge_forward(&mut used, limit, limit - 100).unwrap();
		assert!(charge_forward(&mut used, limit, 1).is_err());
		assert_eq!(used, limit);
		assert!(forward_allowance(usize::MAX, 1, 0).is_err());
		assert!(forward_allowance(0, 0, usize::MAX).is_err());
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
		assert!(matches!(
			&out[..],
			[Directive::Intervene {
				response_id: None,
				..
			}]
		));
		assert!(state.responses["r0"].blocked && state.responses["r0"].terminal);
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
	async fn realtime_terminal_binding_drops_only_the_obsolete_cancel() {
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
		let out = send(
			&mut state,
			done("r", vec![item("i", "alice@example.com", "completed")]),
		)
		.await
		.unwrap();
		assert!(out.is_empty());
		assert!(state.responses["r"].blocked && state.responses["r"].terminal);
		state.finish().unwrap();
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
		assert!(out.iter().any(|d| matches!(
			d,
			Directive::Intervene {
				response_id: None,
				..
			}
		)));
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
