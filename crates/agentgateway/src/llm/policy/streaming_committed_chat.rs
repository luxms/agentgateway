//! Ordered original-wire commitments for built-in Reject sets and singleton Mask guards.
//! Transport decoding and raw bytes remain owned by GuardedSseBody.

use std::collections::{BTreeMap, VecDeque};
use std::ops::Bound::{Excluded, Unbounded};
use std::ops::Range;

use agent_llm::parse::sse_decoder::SseFrame;
use bytes::Bytes;
use serde_json::Value;

use super::chat_events::{ChatEventState, FIELDS};
use super::streaming_channel::{ChannelState, StreamingBuiltin, StreamingBuiltins};
use super::streaming_finite::extend_component;
use super::streaming_replay::{LimitedWriter, bounded_json, replace_data};

type Key = (u64, &'static str);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum VerifiedAction {
	Reject,
	Mask,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Advance {
	Continue,
	WorkYield,
	Rejected,
}

pub(super) struct PreparedRelease {
	pub through_wire: u64,
	pub replacements: Vec<(Range<u64>, Bytes)>,
	pub masked: bool,
}

fn error(reason: &'static str) -> crate::http::Error {
	crate::http::Error::new(std::io::Error::other(reason))
}

struct Channel {
	text: ChannelState,
	waiters: VecDeque<(u64, u64)>, // original field end, retained event id
	finished: bool,
	edits: VecDeque<Range<u64>>,
	released: u64,
}

impl Channel {
	fn new(detectors: impl Into<StreamingBuiltins>) -> Self {
		Self {
			text: ChannelState::from_set(detectors.into()),
			waiters: VecDeque::new(),
			finished: false,
			edits: VecDeque::new(),
			released: 0,
		}
	}
	fn insert_edits(
		&mut self,
		edits: Vec<Range<u64>>,
		global_count: &mut usize,
		limit: usize,
		merge_components: bool,
	) -> Result<(), crate::http::Error> {
		for edit in edits {
			if merge_components && extend_component(self.edits.back_mut(), &edit) {
				continue;
			}
			self.retire_released(global_count);
			if *global_count >= limit {
				return Err(error("verified Chat retained edit limit exceeded"));
			}
			self.edits.push_back(edit);
			*global_count += 1;
		}
		self.retire_released(global_count);
		Ok(())
	}

	fn retire_released(&mut self, global_count: &mut usize) {
		while self.edits.front().is_some_and(|edit| {
			edit.end <= self.released
				&& edit.end <= self.text.committed()
				&& self.text.open_component_start() != Some(edit.start)
		}) {
			self.edits.pop_front();
			*global_count -= 1;
		}
	}
}

struct EventField {
	key: Key,
	choice_position: usize,
	source: Range<u64>,
}

struct MaskEvent {
	value: Option<Value>,
	fields: Vec<EventField>,
	json_charge: usize,
}

struct RetainedEvent {
	wire: Range<u64>,
	mask: Option<MaskEvent>,
	unresolved: usize,
	complete: bool,
	terminal: bool,
}

struct ActiveField {
	key: Key,
	choice_position: usize,
	offset: usize,
	round_end: usize,
	detector_index: usize,
}

#[derive(Clone, Copy)]
struct PendingChannel {
	key: Key,
	finishing: bool,
	detector_index: usize,
}

struct ActiveEvent {
	id: u64,
	value: Option<Value>,
	fields: VecDeque<ActiveField>,
	finished: VecDeque<Key>,
	pending_channel: Option<PendingChannel>,
	finish_all: bool,
	last_finished: Option<Key>,
}

pub(super) struct CommittedChatInspection {
	protocol: ChatEventState,
	action: VerifiedAction,
	detectors: StreamingBuiltins,
	limit: usize,
	wire_limit: usize,
	last_wire_end: u64,
	json_bytes: usize,
	retained_fields: usize,
	edits: usize,
	channels: BTreeMap<Key, Channel>,
	events: BTreeMap<u64, RetainedEvent>,
	active: Option<ActiveEvent>,
	next_event: u64,
	max_events: usize,
	max_channels: usize,
	max_fields: usize,
	max_choices: usize,
	associations: usize,
	// Source retention shares the operation budget; one phone workspace has its own derived cap.
	pending_bytes: usize,
	phone_work_bytes: usize,
	eof_validated: bool,
	inspected_text: bool,
}

impl CommittedChatInspection {
	pub(super) fn new(limit: usize, detectors: StreamingBuiltins, action: VerifiedAction) -> Self {
		assert!(detectors.len() > 0, "admitted set is nonempty");
		assert!(
			action == VerifiedAction::Reject || detectors.single().is_some(),
			"Mask requires one detector"
		);
		Self {
			protocol: ChatEventState::new(Some(limit)),
			action,
			detectors,
			limit,
			wire_limit: limit
				.checked_mul(4)
				.and_then(|v| v.checked_add(8))
				.unwrap_or(0),
			last_wire_end: 0,
			json_bytes: 0,
			retained_fields: 0,
			edits: 0,
			channels: BTreeMap::new(),
			events: BTreeMap::new(),
			active: None,
			next_event: 0,
			// Nominal logical metadata charges; these are not allocator/RSS bounds.
			max_events: (limit / 64).max(1),
			max_channels: (limit / (96 * detectors.len())).max(1),
			max_fields: (limit / 64).max(1),
			max_choices: (limit / 64).max(1),
			associations: 0,
			pending_bytes: 0,
			phone_work_bytes: 0,
			eof_validated: false,
			inspected_text: false,
		}
	}

	pub(super) fn pending_bytes(&self) -> usize {
		self.pending_bytes.saturating_add(self.phone_work_bytes)
	}

	pub(super) fn is_complete(&self) -> bool {
		self.eof_validated && self.events.is_empty() && self.active.is_none()
	}

	pub(super) fn inspected_text(&self) -> bool {
		self.inspected_text
	}

	pub(super) fn has_active(&self) -> bool {
		self.active.is_some()
	}

	/// Admit exactly one decoder-confirmed unit. No later event is admitted while it is active.
	pub(super) fn on_unit(
		&mut self,
		frame: Option<SseFrame>,
		wire_end: u64,
		progress: bool,
		final_unit: bool,
	) -> Result<(), crate::http::Error> {
		debug_assert!(self.active.is_none());
		if final_unit {
			self.protocol.validate_eof()?;
			self.eof_validated = true;
		}
		if frame.is_none() && !progress {
			return Ok(());
		}
		if self.events.len() >= self.max_events {
			return Err(error("verified Chat pending event limit exceeded"));
		}
		let id = self.next_event;
		self.next_event = self
			.next_event
			.checked_add(1)
			.ok_or_else(|| error("verified Chat event offset overflow"))?;
		let mut fields = VecDeque::new();
		let mut finished = VecDeque::new();
		let mut terminal = false;
		let mut value = None;
		let mut mask = None;
		match frame {
			Some(SseFrame::TooLarge) => return Err(error("verified Chat SSE event exceeds its budget")),
			Some(SseFrame::Event(data)) if data.as_ref() == b"[DONE]" => {
				self.protocol.observe_done()?;
				terminal = true;
			},
			Some(SseFrame::Event(data)) => {
				if self.action == VerifiedAction::Mask {
					self.json_bytes = self
						.json_bytes
						.checked_add(data.len())
						.filter(|bytes| *bytes <= self.wire_limit)
						.ok_or_else(|| error("verified Chat retained JSON budget exceeded"))?;
					mask = Some(MaskEvent {
						value: None,
						fields: Vec::new(),
						json_charge: data.len(),
					});
				}
				let parsed = super::streaming_json::from_slice(&data)
					.map_err(|_| error("invalid verified Chat event JSON"))?;
				finished = self
					.protocol
					.observe_json(&parsed, self.max_choices, |text| {
						if text.text.is_empty() {
							return Ok(());
						}
						if self.action == VerifiedAction::Mask && !matches!(text.field, "content" | "refusal") {
							return Err(error(
								"incremental built-in masking does not support nonempty reasoning fields; use content and refusal",
							));
						}
						let key = (text.choice_index, text.field);
						if !self.channels.contains_key(&key) && self.channels.len() >= self.max_channels {
							return Err(error("verified Chat channel limit exceeded"));
						}
						if self.associations >= self.max_fields {
							return Err(error("verified Chat field association limit exceeded"));
						}
						let channel = self.channels.entry(key).or_insert_with(|| Channel::new(self.detectors));
						let end = channel
							.text
							.observed()
							.checked_add(text.text.len() as u64)
							.ok_or_else(|| error("verified Chat field offset overflow"))?;
						if let Some(mask) = &mut mask {
							if self.retained_fields >= self.max_fields {
								return Err(error("verified Chat retained field limit exceeded"));
							}
							self.retained_fields += 1;
							mask.fields.push(EventField {
								key,
								choice_position: text.choice_position,
								source: channel.text.observed()..end,
							});
						}
						channel.waiters.push_back((end, id));
						self.associations += 1;
						fields.push_back(ActiveField {
							key,
							choice_position: text.choice_position,
							offset: 0,
							round_end: 0,
							detector_index: 0,
						});
						Ok(())
					})?
					.into();
				value = Some(parsed);
			},
			None => {},
		}
		let active = value.is_some() || terminal;
		self.events.insert(
			id,
			RetainedEvent {
				wire: self.last_wire_end..wire_end,
				mask,
				unresolved: fields.len(),
				complete: !active,
				terminal,
			},
		);
		self.last_wire_end = wire_end;
		if active {
			self.active = Some(ActiveEvent {
				id,
				value,
				fields,
				finished: finished
					.into_iter()
					.flat_map(|choice| FIELDS.map(|field| (choice, field)))
					.collect(),
				pending_channel: None,
				finish_all: terminal,
				last_finished: None,
			});
		}
		Ok(())
	}

	fn candidate_limit(&self) -> usize {
		if self.detectors.len() > 1
			|| self
				.detectors
				.single()
				.is_some_and(|d| d.extends_components() || d == StreamingBuiltin::Phone)
		{
			self.max_fields
		} else {
			self.max_fields.saturating_sub(self.edits)
		}
	}

	fn channel_budget(&self, retained: usize) -> Result<usize, crate::http::Error> {
		if self.detectors.len() > 1
			|| matches!(
				self.detectors.single(),
				Some(StreamingBuiltin::Email | StreamingBuiltin::Phone)
			) {
			let others = self
				.pending_bytes
				.checked_sub(retained)
				.ok_or_else(|| error("verified Chat pending text accounting overflow"))?;
			Ok(self.limit.saturating_sub(others))
		} else {
			// Finite scanners build a scan context and a retained tail.
			Ok(self.limit.saturating_sub(self.pending_bytes) / 2)
		}
	}

	fn member_budget(&self, key: Key, index: usize) -> Result<usize, crate::http::Error> {
		let channel = &self.channels[&key];
		if self.detectors.len() == 1 {
			return self.channel_budget(channel.text.retained_len());
		}
		let retained = channel.text.member(index).retained_len();
		let detector = self
			.detectors
			.iter()
			.nth(index)
			.expect("scheduled detector");
		if matches!(detector, StreamingBuiltin::Email | StreamingBuiltin::Phone) {
			let others = self
				.pending_bytes
				.checked_sub(retained)
				.ok_or_else(|| error("verified Chat pending text accounting overflow"))?;
			Ok(self.limit.saturating_sub(others))
		} else {
			Ok(self.limit.saturating_sub(self.pending_bytes) / 2)
		}
	}

	fn account_channel(&mut self, key: Key, before: usize) -> Result<(), crate::http::Error> {
		let channel = &self.channels[&key];
		self.pending_bytes = self
			.pending_bytes
			.checked_sub(before)
			.and_then(|bytes| bytes.checked_add(channel.text.retained_len()))
			.ok_or_else(|| error("verified Chat pending text accounting overflow"))?;
		// Pending phone work drains before another channel is scheduled, so there is one workspace.
		self.phone_work_bytes = channel.text.work_charge();
		Ok(())
	}

	/// One bounded semantic step. A phone row requests a yield before any other semantic work.
	pub(super) fn advance(&mut self) -> Result<Advance, crate::http::Error> {
		let Some(mut active) = self.active.take() else {
			return Ok(Advance::Continue);
		};
		let mut outcome = Advance::Continue;
		if let Some(pending) = active.pending_channel {
			let before = self.channels[&pending.key].text.retained_len();
			let budget = self.member_budget(pending.key, pending.detector_index)?;
			#[cfg(test)]
			super::streaming_finite::set_allocation_scope(
				super::streaming_finite::FiniteAllocationScope {
					aggregate_retained: self.pending_bytes,
					budget: self.limit,
					working_limit: self.channels[&pending.key]
						.text
						.member(pending.detector_index)
						.pending_allocation_limit()
						.unwrap_or(budget),
					finishing: pending.finishing,
					context_retained: true,
				},
			);

			let candidate_limit = self.candidate_limit();
			let channel = self
				.channels
				.get_mut(&pending.key)
				.expect("pending channel");
			let progress = channel
				.text
				.member_mut(pending.detector_index)
				.resume_pending(
					self.action == VerifiedAction::Reject,
					budget,
					candidate_limit,
				)?;
			channel.insert_edits(
				progress.edits,
				&mut self.edits,
				self.max_fields,
				self
					.detectors
					.iter()
					.nth(pending.detector_index)
					.expect("pending detector")
					.extends_components(),
			)?;
			if !channel.text.has_pending_work() {
				active.pending_channel = None;
			}
			self.account_channel(pending.key, before)?;
			if progress.rejected {
				return Ok(Advance::Rejected);
			}
			if active.pending_channel.is_none()
				&& pending.finishing
				&& self.finish_members(
					pending.key,
					pending.detector_index + 1,
					&mut active.pending_channel,
				)? {
				return Ok(Advance::Rejected);
			}
			self.resolve(pending.key);
			if progress.evaluated_row {
				outcome = Advance::WorkYield;
			}
		} else if let Some(field) = active.fields.front_mut() {
			let text =
				active.value.as_ref().expect("data event")["choices"][field.choice_position]["delta"]
					[field.key.1]
					.as_str()
					.expect("shared classifier checked field");
			let remaining = &text[field.offset..];
			let candidate_limit = self.candidate_limit();
			let before = self.channels[&field.key].text.retained_len();
			let detector = self
				.detectors
				.iter()
				.nth(field.detector_index)
				.expect("scheduled detector");
			let working_limit = self.member_budget(field.key, field.detector_index)?;
			if field.round_end == field.offset {
				let size = if self.detectors.len() > 1 {
					let budget = self.channel_budget(before)?;
					self.channels[&field.key].text.reject_round_len(
						remaining,
						budget,
						candidate_limit,
						self
							.detectors
							.iter()
							.any(|d| d == StreamingBuiltin::CreditCard),
					)
				} else {
					let state = &self.channels[&field.key].text;
					let mut size = remaining.len().min(state.scan_quantum(candidate_limit));
					if let Some(capacity) = state.phone_input_capacity(working_limit) {
						size = size.min(capacity);
					} else if detector != StreamingBuiltin::Email {
						size = size.min(working_limit.saturating_sub(before));
					}
					while !remaining.is_char_boundary(size) {
						size -= 1;
					}
					size
				};
				if size == 0 {
					return Err(error("built-in candidate text budget exceeded"));
				}
				field.round_end = field.offset + size;
			}
			let part = &text[field.offset..field.round_end];
			if self.detectors.len() > 1
				&& matches!(
					detector,
					StreamingBuiltin::Ssn | StreamingBuiltin::CaSin | StreamingBuiltin::CreditCard
				)
				&& self.channels[&field.key]
					.text
					.member(field.detector_index)
					.retained_len()
					.checked_add(part.len())
					.is_none_or(|n| n > working_limit)
			{
				return Err(error("built-in candidate text budget exceeded"));
			}
			let channel = self
				.channels
				.get_mut(&field.key)
				.expect("registered channel");
			#[cfg(test)]
			super::streaming_finite::set_allocation_scope(
				super::streaming_finite::FiniteAllocationScope {
					aggregate_retained: self.pending_bytes,
					budget: self.limit,
					working_limit,
					finishing: false,
					context_retained: false,
				},
			);
			let blocked = match self.action {
				VerifiedAction::Reject => channel
					.text
					.member_mut(field.detector_index)
					.append_reject(part, working_limit, candidate_limit)?,
				VerifiedAction::Mask => {
					let edits = channel.text.member_mut(field.detector_index).append_mask(
						part,
						working_limit,
						candidate_limit,
					)?;
					channel.insert_edits(
						edits,
						&mut self.edits,
						self.max_fields,
						detector.extends_components(),
					)?;
					false
				},
			};
			if channel.text.has_pending_work() {
				active.pending_channel = Some(PendingChannel {
					key: field.key,
					finishing: false,
					detector_index: field.detector_index,
				});
			}
			self.inspected_text = true;
			self.account_channel(field.key, before)?;
			if blocked {
				return Ok(Advance::Rejected);
			}
			self.resolve(field.key);
			field.detector_index += 1;
			if field.detector_index == self.detectors.len() {
				field.detector_index = 0;
				field.offset = field.round_end;
				if field.offset == text.len() {
					active.fields.pop_front();
				}
			}
		} else if let Some(key) = active.finished.pop_front() {
			if self.finish_channel(key, &mut active.pending_channel)? {
				return Ok(Advance::Rejected);
			}
		} else if active.finish_all {
			let next = match active.last_finished {
				Some(last) => self.channels.range((Excluded(last), Unbounded)).next(),
				None => self.channels.first_key_value(),
			}
			.map(|(key, _)| *key);
			if let Some(key) = next {
				if self.finish_channel(key, &mut active.pending_channel)? {
					return Ok(Advance::Rejected);
				}
				active.last_finished = Some(key);
			} else {
				active.finish_all = false;
			}
		} else {
			let event = self.events.get_mut(&active.id).expect("active event");
			if let Some(mask) = &mut event.mask {
				mask.value = active.value.take();
			}
			event.complete = true;
			return Ok(Advance::Continue);
		}
		self.active = Some(active);
		Ok(outcome)
	}

	fn finish_channel(
		&mut self,
		key: Key,
		pending: &mut Option<PendingChannel>,
	) -> Result<bool, crate::http::Error> {
		self.finish_members(key, 0, pending)
	}

	fn finish_members(
		&mut self,
		key: Key,
		start_index: usize,
		pending: &mut Option<PendingChannel>,
	) -> Result<bool, crate::http::Error> {
		let Some(channel) = self.channels.get(&key) else {
			return Ok(false);
		};
		if channel.finished {
			return Ok(false);
		}
		let candidate_limit = self.candidate_limit();
		// Stop at the first asynchronous member and resume from its successor after
		// its context has drained. Card and Phone workspaces never overlap.
		for (index, detector) in self.detectors.iter().enumerate().skip(start_index) {
			let before = self.channels[&key].text.retained_len();
			let budget = self.member_budget(key, index)?;
			if self.detectors.len() > 1
				&& matches!(
					detector,
					StreamingBuiltin::Ssn | StreamingBuiltin::CaSin | StreamingBuiltin::CreditCard
				)
				&& self.channels[&key].text.member(index).retained_len() > budget
			{
				return Err(error("built-in candidate text budget exceeded"));
			}
			let channel = self.channels.get_mut(&key).expect("registered channel");
			#[cfg(test)]
			super::streaming_finite::set_allocation_scope(
				super::streaming_finite::FiniteAllocationScope {
					aggregate_retained: self.pending_bytes,
					budget: self.limit,
					working_limit: budget,
					finishing: true,
					context_retained: false,
				},
			);
			match self.action {
				VerifiedAction::Reject => {
					if channel
						.text
						.member_mut(index)
						.finish_reject(budget, candidate_limit)?
					{
						return Ok(true);
					}
				},
				VerifiedAction::Mask => {
					let edits = channel
						.text
						.member_mut(index)
						.finish_mask(budget, candidate_limit)?;
					channel.insert_edits(
						edits,
						&mut self.edits,
						self.max_fields,
						detector.extends_components(),
					)?;
				},
			}
			if channel.text.has_pending_work() {
				*pending = Some(PendingChannel {
					key,
					finishing: true,
					detector_index: index,
				});
			}
			self.account_channel(key, before)?;
			if pending.is_some() {
				self.resolve(key);
				return Ok(false);
			}
		}
		if pending.is_none() {
			self
				.channels
				.get_mut(&key)
				.expect("registered channel")
				.finished = true;
		}
		self.resolve(key);
		Ok(false)
	}

	fn resolve(&mut self, key: Key) {
		let channel = self.channels.get_mut(&key).expect("registered channel");
		while channel
			.waiters
			.front()
			.is_some_and(|(end, _)| *end <= channel.text.committed())
		{
			let (_, id) = channel.waiters.pop_front().unwrap();
			self
				.events
				.get_mut(&id)
				.expect("retained waiter event")
				.unresolved -= 1;
			self.associations -= 1;
		}
	}

	/// Prepare a bounded consecutive prefix before retiring any state or releasing raw bytes.
	pub(super) fn prepare_ready(
		&mut self,
		wire_base: u64,
		wire: &[u8],
	) -> Result<Option<PreparedRelease>, crate::http::Error> {
		let mut ids = Vec::new();
		let mut replacements = Vec::new();
		let mut output_bytes = 0usize;
		let mut through_wire = wire_base;
		let mut edit_positions = BTreeMap::<Key, usize>::new();
		for (&id, event) in self.events.iter_mut().take(32) {
			if !(event.complete && event.unresolved == 0 && (!event.terminal || self.eof_validated)) {
				break;
			}
			let mut changed = false;
			if let Some(mask) = &mut event.mask {
				let value = mask.value.as_mut().expect("completed Mask event owns JSON");
				let mut projected_bytes = 0usize;
				for field in &mask.fields {
					let text = value["choices"][field.choice_position]["delta"][field.key.1]
						.as_str()
						.expect("validated field");
					if let Some(projected) = project_field(
						text,
						&field.source,
						&self.channels[&field.key].edits,
						edit_positions.entry(field.key).or_default(),
						self.detectors.single().expect("Mask singleton").marker(),
						self.limit.saturating_sub(projected_bytes),
					)? {
						projected_bytes += projected.len();
						value["choices"][field.choice_position]["delta"][field.key.1] =
							Value::String(projected);
						changed = true;
					}
				}
				if changed {
					let data = bounded_json(value, self.limit)?;
					let start = event
						.wire
						.start
						.checked_sub(wire_base)
						.and_then(|n| usize::try_from(n).ok())
						.ok_or_else(|| error("verified Chat release offset invalid"))?;
					let end = event
						.wire
						.end
						.checked_sub(wire_base)
						.and_then(|n| usize::try_from(n).ok())
						.ok_or_else(|| error("verified Chat release offset invalid"))?;
					let raw = wire
						.get(start..end)
						.ok_or_else(|| error("verified Chat release range invalid"))?;
					let mut output = LimitedWriter::new(self.wire_limit.saturating_sub(output_bytes));
					replace_data(raw, &data, &mut output)?;
					let bytes = Bytes::from(output.into_bytes());
					output_bytes = output_bytes
						.checked_add(bytes.len())
						.ok_or_else(|| error("verified Chat prepared output budget exceeded"))?;
					replacements.push((event.wire.clone(), bytes));
				}
			}
			if !changed {
				let size = usize::try_from(event.wire.end - event.wire.start)
					.map_err(|_| error("verified Chat release offset invalid"))?;
				output_bytes = output_bytes
					.checked_add(size)
					.filter(|n| *n <= self.wire_limit)
					.ok_or_else(|| error("verified Chat prepared output budget exceeded"))?;
			}
			through_wire = event.wire.end;
			ids.push(id);
		}
		if ids.is_empty() {
			return Ok(None);
		}
		for id in ids {
			let event = self.events.remove(&id).expect("prepared retained event");
			if let Some(mask) = event.mask {
				self.json_bytes -= mask.json_charge;
				self.retained_fields -= mask.fields.len();
				for field in mask.fields {
					let channel = self
						.channels
						.get_mut(&field.key)
						.expect("retained field channel");
					channel.released = field.source.end;
					channel.retire_released(&mut self.edits);
				}
			}
		}
		Ok(Some(PreparedRelease {
			through_wire,
			masked: !replacements.is_empty(),
			replacements,
		}))
	}
}

/// Project from original source coordinates; a cross-delta edit emits its marker only once.
fn project_field(
	text: &str,
	source: &Range<u64>,
	edits: &VecDeque<Range<u64>>,
	edit_position: &mut usize,
	marker: &'static str,
	limit: usize,
) -> Result<Option<String>, crate::http::Error> {
	let mut output = String::new();
	let mut cursor = source.start;
	let mut changed = false;
	let push = |output: &mut String, part: &str| -> Result<(), crate::http::Error> {
		if part.len() > limit.saturating_sub(output.len()) {
			return Err(error("verified Chat projected text budget exceeded"));
		}
		output.push_str(part);
		Ok(())
	};
	while let Some(edit) = edits.get(*edit_position) {
		if edit.end <= source.start {
			*edit_position += 1;
			continue;
		}
		if edit.start >= source.end {
			break;
		}
		changed = true;
		let before = edit.start.max(source.start);
		if cursor < before {
			let part = text
				.get((cursor - source.start) as usize..(before - source.start) as usize)
				.ok_or_else(|| error("verified Chat edit offset invalid"))?;
			push(&mut output, part)?;
		}
		if source.start <= edit.start {
			push(&mut output, marker)?;
		}
		cursor = edit.end.min(source.end);
		if edit.end <= source.end {
			*edit_position += 1;
		} else {
			break;
		}
	}
	if !changed {
		return Ok(None);
	}
	let remainder = text
		.get((cursor - source.start) as usize..)
		.ok_or_else(|| error("verified Chat edit offset invalid"))?;
	push(&mut output, remainder)?;
	Ok(Some(output))
}

#[cfg(test)]
mod component_tests;
