//! Ordered, field-owned masking through the existing concrete detector states.
//! Field barriers carry ownership only; they are never lexical delimiters or EOF.

use std::collections::{BTreeMap, VecDeque};
use std::ops::Range;
use std::sync::Arc;

use bytes::Bytes;

use super::streaming_channel::{ChannelState, PendingProgress, StreamingBuiltin};
use super::streaming_finite::extend_component;
use super::streaming_projection::{ProjectionFragment, visit_projected};
use super::{BuiltinGuardAction, VerifiedGuardStage, VerifiedMaskStage};

fn failure(reason: &'static str) -> crate::http::Error {
	crate::http::Error::new(std::io::Error::other(reason))
}

struct TextPiece {
	owner: u64,
	source: Range<u64>,
	bytes: Bytes,
}
enum Item {
	Text(TextPiece),
	Barrier { owner: u64, at: u64 },
}
struct Stage {
	guard: usize,
	action: BuiltinGuardAction,
	detector: StreamingBuiltin,
	scanner: ChannelState,
	items: VecDeque<Item>,
	feed_index: usize,
	queued_end: u64,
	projected: u64,
	edits: VecDeque<Range<u64>>,
	ended: bool,
}
struct FieldOutput {
	event: u64,
	fragments: VecDeque<Bytes>,
	complete: bool,
}
#[derive(Clone, Copy)]
struct Pending {
	stage: usize,
	finishing: bool,
}

/// One stage operation can affect several owners, but only one configured guard.
pub(super) struct GuardEffect {
	pub(super) guard: usize,
	pub(super) action: BuiltinGuardAction,
	pub(super) event: Option<u64>,
}

pub(super) struct MaskPipeline {
	stages: Vec<Stage>,
	fields: BTreeMap<u64, FieldOutput>,
	input_field: Option<u64>,
	observed: u64,
	committed: u64,
	finish_requested: bool,
	pending: Option<Pending>,
	scanner_bytes: usize,
	queued_bytes: usize,
	output_bytes: usize,
	records: usize,
	edits: usize,
	record_limit: usize,
	edit_limit: usize,
	effect: Option<GuardEffect>,
	discarding: bool,
	control_revision: u64,
	control_cursor: usize,
	#[cfg(all(test, agw_all_builtin_recognizers))]
	allocation_context: (usize, usize),
}

impl MaskPipeline {
	pub(super) fn new(
		limit: usize,
		detectors: Arc<[StreamingBuiltin]>,
	) -> Result<Self, crate::http::Error> {
		if detectors.len() < 2 {
			return Err(failure("ordered Mask stage metadata budget exceeded"));
		}
		Self::build(
			limit,
			detectors.iter().map(|&detector| VerifiedGuardStage {
				detector,
				guard: 0,
				action: BuiltinGuardAction::Mask,
			}),
		)
	}
	pub(super) fn new_guarded(
		limit: usize,
		stages: &[VerifiedMaskStage],
	) -> Result<Self, crate::http::Error> {
		if stages.len() < 2 {
			return Err(failure("ordered Mask stage metadata budget exceeded"));
		}
		Self::build(
			limit,
			stages.iter().map(|stage| VerifiedGuardStage {
				detector: stage.detector,
				guard: stage.guard,
				action: BuiltinGuardAction::Mask,
			}),
		)
	}
	pub(super) fn new_sequence(
		limit: usize,
		stages: &[VerifiedGuardStage],
	) -> Result<Self, crate::http::Error> {
		Self::build(limit, stages.iter().copied())
	}
	/// Reconcile one bounded stage or output-owner record. The inspector completes this
	/// pass across all channels before permitting new semantic work or provider input.
	pub(super) fn reconcile_step(
		&mut self,
		revision: u64,
		cutoff: Option<usize>,
		audit_hit: impl Fn(usize) -> bool,
	) -> bool {
		if self.control_revision != revision {
			self.control_revision = revision;
			self.control_cursor = 0;
		}
		self.discarding |= cutoff.is_some();
		if let Some(stage) = self
			.stages
			.pop_if(|stage| cutoff.is_some_and(|guard| stage.guard >= guard))
		{
			let index = self.stages.len();
			if self.pending.is_some_and(|pending| pending.stage == index) {
				self.pending = None;
			}
			self.scanner_bytes -= stage.scanner.retained_len();
			self.edits -= stage.edits.len();
			self.records -= stage.items.len();
			self.queued_bytes -= stage
				.items
				.iter()
				.map(|item| match item {
					Item::Text(piece) => piece.bytes.len(),
					Item::Barrier { .. } => 0,
				})
				.sum::<usize>();
			return false;
		}
		if self.discarding
			&& let Some((_, field)) = self.fields.pop_first()
		{
			self.records -= 1 + field.fragments.len();
			self.output_bytes -= field.fragments.iter().map(Bytes::len).sum::<usize>();
			return false;
		}
		if self.control_cursor < self.stages.len() {
			let index = self.control_cursor;
			self.control_cursor += 1;
			let stage = &mut self.stages[index];
			if stage.action == BuiltinGuardAction::Audit && audit_hit(stage.guard) {
				if self.pending.is_some_and(|pending| pending.stage == index) {
					self.pending = None;
				}
				self.scanner_bytes -= stage.scanner.retained_len();
				stage.scanner.deactivate(stage.queued_end);
				stage.feed_index = stage.items.len();
			}
			return false;
		}
		if self.discarding && self.stages.is_empty() {
			// Scoped cutoff can remove every stage while an earlier guard in
			// another scope still needs input. All owned records are now retired;
			// keep original-source progress without manufacturing scanner output.
			self.committed = self.observed;
		}
		true
	}

	fn build(
		limit: usize,
		stages: impl ExactSizeIterator<Item = VerifiedGuardStage>,
	) -> Result<Self, crate::http::Error> {
		if stages.len() == 0
			|| stages
				.len()
				.checked_mul(96)
				.is_none_or(|charge| charge > limit)
		{
			return Err(failure("ordered Mask stage metadata budget exceeded"));
		}
		let stages = stages
			.map(|stage| Stage {
				guard: stage.guard,
				action: stage.action,
				detector: stage.detector,
				scanner: ChannelState::new(stage.detector),
				items: VecDeque::new(),
				feed_index: 0,
				queued_end: 0,
				projected: 0,
				edits: VecDeque::new(),
				ended: false,
			})
			.collect();
		Ok(Self {
			stages,
			fields: BTreeMap::new(),
			input_field: None,
			observed: 0,
			committed: 0,
			finish_requested: false,
			pending: None,
			scanner_bytes: 0,
			queued_bytes: 0,
			output_bytes: 0,
			records: 0,
			edits: 0,
			record_limit: (limit / 64).max(1),
			edit_limit: (limit / 64).max(1),
			effect: None,
			discarding: false,
			control_revision: 0,
			control_cursor: 0,
			#[cfg(all(test, agw_all_builtin_recognizers))]
			allocation_context: (0, limit),
		})
	}
	/// For an immutable channel, matching a configured Mask must reject without changing
	/// the guard's identity. The caller first settles any earlier semantic Mask hit;
	/// this conversion does not undo already-produced edits or prepared output.
	pub(super) fn reject_masking(&mut self) {
		for stage in &mut self.stages {
			if stage.action == BuiltinGuardAction::Mask {
				stage.action = BuiltinGuardAction::Reject;
			}
		}
	}

	pub(super) fn take_guard_effect(&mut self) -> Option<GuardEffect> {
		self.effect.take()
	}

	pub(super) fn observed(&self) -> u64 {
		self.observed
	}
	pub(super) fn committed(&self) -> u64 {
		self.committed
	}
	pub(super) fn retained_len(&self) -> usize {
		self
			.scanner_bytes
			.saturating_add(self.queued_bytes)
			.saturating_add(self.output_bytes)
	}
	pub(super) fn record_count(&self) -> usize {
		self.records
	}
	pub(super) fn edit_count(&self) -> usize {
		self.edits
	}
	pub(super) fn work_charge(&self) -> usize {
		self.pending.map_or(0, |pending| {
			self.stages[pending.stage].scanner.work_charge()
		})
	}
	pub(super) fn set_limits(&mut self, records: usize, edits: usize) {
		self.record_limit = records;
		self.edit_limit = edits;
	}
	#[cfg(all(test, agw_all_builtin_recognizers))]
	pub(super) fn set_allocation_context(&mut self, others: usize, budget: usize) {
		self.allocation_context = (others, budget);
	}
	#[cfg(all(test, agw_all_builtin_recognizers))]
	pub(super) fn accounting(&self) -> (usize, usize, usize, usize, usize) {
		let kind = self.pending.map(|p| self.stages[p.stage].detector);
		(
			self.scanner_bytes,
			self.queued_bytes,
			self.output_bytes,
			usize::from(kind == Some(StreamingBuiltin::CreditCard)),
			usize::from(kind == Some(StreamingBuiltin::Phone)),
		)
	}
	#[cfg(all(test, agw_all_builtin_recognizers))]
	fn allocation_scope(&self, index: usize, allowance: usize, finishing: bool, retained: bool) {
		super::streaming_finite::set_allocation_scope(super::streaming_finite::FiniteAllocationScope {
			aggregate_retained: self.allocation_context.0 + self.retained_len(),
			budget: self.allocation_context.1,
			working_limit: if retained {
				self.stages[index]
					.scanner
					.pending_allocation_limit()
					.unwrap_or(allowance)
			} else {
				allowance
			},
			finishing,
			context_retained: retained,
		});
	}

	#[cfg(all(test, agw_all_builtin_recognizers))]
	pub(super) fn register_field(&mut self, end: u64) -> Result<(), crate::http::Error> {
		self.register_event_field(end, 0)
	}
	pub(super) fn register_event_field(
		&mut self,
		end: u64,
		event: u64,
	) -> Result<(), crate::http::Error> {
		if self.input_field.is_some() || end <= self.observed || self.finish_requested {
			return Err(failure("ordered Mask field sequence invalid"));
		}
		if self.discarding {
			self.input_field = Some(end);
			return Ok(());
		}
		self.check_records(self.records.checked_add(1))?;
		self.fields.insert(
			end,
			FieldOutput {
				event,
				fragments: VecDeque::new(),
				complete: false,
			},
		);
		self.input_field = Some(end);
		self.records += 1;
		Ok(())
	}
	pub(super) fn input_len(&self, text: &str, budget: usize) -> Result<usize, crate::http::Error> {
		let Some(stage) = self.stages.first() else {
			if !self.discarding {
				return Err(failure("ordered guard has no stages"));
			}
			let mut amount = text.len().min(4096);
			while !text.is_char_boundary(amount) {
				amount -= 1;
			}
			return if amount > 0 {
				Ok(amount)
			} else {
				Err(failure("ordered guard input is empty"))
			};
		};
		let free = budget.saturating_sub(self.retained_len());
		if matches!(stage.scanner, ChannelState::Inactive { .. }) {
			let mut amount = text.len().min(4096).min(free);
			while !text.is_char_boundary(amount) {
				amount -= 1;
			}
			return if amount > 0 {
				Ok(amount)
			} else {
				Err(failure("ordered guard input budget exceeded"))
			};
		}
		let mut amount = match stage.detector {
			StreamingBuiltin::Email | StreamingBuiltin::Phone => free / 2,
			_ => free.saturating_sub(stage.scanner.retained_len().saturating_mul(2)) / 3,
		}
		.min(4096)
		.min(text.len());
		while !text.is_char_boundary(amount) {
			amount -= 1;
		}
		if amount == 0 {
			amount = text.chars().next().map_or(0, char::len_utf8);
		}
		if amount == 0 || amount > free {
			return Err(failure("ordered Mask input budget exceeded"));
		}
		if matches!(
			stage.detector,
			StreamingBuiltin::Ssn | StreamingBuiltin::CaSin | StreamingBuiltin::CreditCard
		) && stage
			.scanner
			.retained_len()
			.checked_add(amount)
			.and_then(|n| n.checked_mul(2))
			.and_then(|n| n.checked_add(amount))
			.is_none_or(|n| n > free)
		{
			return Err(failure("ordered Mask scan copy budget exceeded"));
		}
		if stage.detector == StreamingBuiltin::Phone && amount.saturating_mul(2) > free {
			return Err(failure("ordered Mask phone copy budget exceeded"));
		}
		Ok(amount)
	}
	pub(super) fn append(&mut self, text: &str, budget: usize) -> Result<(), crate::http::Error> {
		if text.len() > 4096 {
			return Err(failure("ordered Mask input quantum exceeded"));
		}
		let owner = self
			.input_field
			.ok_or_else(|| failure("ordered Mask field missing"))?;
		let end = self
			.observed
			.checked_add(text.len() as u64)
			.filter(|end| *end <= owner)
			.ok_or_else(|| failure("ordered Mask input offset invalid"))?;
		let barrier = end == owner;
		if self.stages.is_empty() {
			if !self.discarding {
				return Err(failure("ordered guard has no stages"));
			}
			// This is a discard sink, not an identity stage. It retains no source,
			// emits no outcome and needs no byte/record allowance to advance.
			self.observed = end;
			self.committed = end;
			if barrier {
				self.input_field = None;
			}
			return Ok(());
		}
		self.check_records(
			self
				.records
				.checked_add(usize::from(!text.is_empty()) + usize::from(barrier)),
		)?;
		if self
			.retained_len()
			.checked_add(text.len())
			.is_none_or(|n| n > budget)
		{
			return Err(failure("ordered Mask input budget exceeded"));
		}
		let stage = &mut self.stages[0];
		if !text.is_empty() {
			stage.items.push_back(Item::Text(TextPiece {
				owner,
				source: self.observed..end,
				bytes: Bytes::copy_from_slice(text.as_bytes()),
			}));
			self.records += 1;
			self.queued_bytes += text.len();
		}
		stage.queued_end = end;
		self.observed = end;
		if barrier {
			stage.items.push_back(Item::Barrier { owner, at: end });
			self.records += 1;
			self.input_field = None;
		}
		Ok(())
	}
	pub(super) fn finish(&mut self) -> Result<(), crate::http::Error> {
		if self.input_field.is_some() {
			return Err(failure("ordered Mask unfinished input field"));
		}
		self.finish_requested = true;
		Ok(())
	}
	fn can_finish(&self, index: usize) -> bool {
		let stage = &self.stages[index];
		!stage.ended
			&& stage.feed_index == stage.items.len()
			&& if index == 0 {
				self.finish_requested
			} else {
				self.stages[index - 1].ended && self.stages[index - 1].items.is_empty()
			}
	}
	fn can_project(&self, index: usize) -> bool {
		let stage = &self.stages[index];
		match stage.items.front() {
			Some(Item::Text(piece)) => piece.source.start < stage.scanner.committed(),
			Some(Item::Barrier { at, .. }) => *at <= stage.scanner.committed(),
			None => false,
		}
	}
	pub(super) fn has_work(&self) -> bool {
		self.pending.is_some()
			|| (0..self.stages.len()).any(|i| {
				self.can_project(i)
					|| self.stages[i].feed_index < self.stages[i].items.len()
					|| self.can_finish(i)
			})
	}
	pub(super) fn step(
		&mut self,
		budget: usize,
		candidates: usize,
	) -> Result<PendingProgress, crate::http::Error> {
		if self.retained_len() > budget {
			return Err(failure("ordered Mask retained text budget exceeded"));
		}
		if let Some(pending) = self.pending {
			// Publish already-inspected prefixes without starting another scanner while a
			// Card/Phone job owns the sole pending workspace.
			let tail_reserve = if self.stages[pending.stage].detector == StreamingBuiltin::CreditCard {
				self.stages[pending.stage].scanner.retained_len()
			} else {
				0
			};
			for index in (0..self.stages.len()).rev() {
				if self.can_project(index) && self.project(index, budget, tail_reserve)? {
					return Ok(idle());
				}
			}
			let before = self.stages[pending.stage].scanner.retained_len();
			let allowance = self.scanner_budget(pending.stage, budget);
			#[cfg(all(test, agw_all_builtin_recognizers))]
			self.allocation_scope(pending.stage, allowance, pending.finishing, true);
			let probe = self.stages[pending.stage].action != BuiltinGuardAction::Mask;
			let progress = self.stages[pending.stage]
				.scanner
				.resume_pending(probe, allowance, candidates)?;
			if probe && progress.rejected {
				let stage = &mut self.stages[pending.stage];
				stage.scanner.deactivate(stage.scanner.observed());
				self.effect = Some(GuardEffect {
					guard: stage.guard,
					action: stage.action,
					event: None,
				});
			}
			self.account_scanner(pending.stage, before)?;
			if !probe {
				self.insert_edits(pending.stage, progress.edits)?;
			}
			if !self.stages[pending.stage].scanner.has_pending_work() {
				self.stages[pending.stage].ended |= pending.finishing;
				self.pending = None;
			}
			self.retire_edits(pending.stage);
			return Ok(PendingProgress {
				edits: Vec::new(),
				rejected: false,
				evaluated_row: progress.evaluated_row,
			});
		}
		for index in (0..self.stages.len()).rev() {
			if self.can_project(index) {
				self.project(index, budget, 0)?;
				return Ok(idle());
			}
			let stage = &self.stages[index];
			if stage.feed_index < stage.items.len() {
				if matches!(stage.items[stage.feed_index], Item::Barrier { .. }) {
					self.stages[index].feed_index += 1;
					return Ok(idle());
				}
				self.feed(index, budget, candidates)?;
				return Ok(idle());
			}
			if self.can_finish(index) {
				let before = self.stages[index].scanner.retained_len();
				let allowance = self.scanner_budget(index, budget);
				#[cfg(all(test, agw_all_builtin_recognizers))]
				self.allocation_scope(index, allowance, true, false);
				if self.stages[index].action == BuiltinGuardAction::Mask {
					let edits = self.stages[index]
						.scanner
						.finish_mask(allowance, candidates)?;
					self.account_scanner(index, before)?;
					self.insert_edits(index, edits)?;
				} else {
					let found = self.stages[index]
						.scanner
						.finish_reject(allowance, candidates)?;
					if found {
						let stage = &mut self.stages[index];
						stage.scanner.deactivate(stage.scanner.observed());
						self.effect = Some(GuardEffect {
							guard: stage.guard,
							action: stage.action,
							event: None,
						});
					}
					self.account_scanner(index, before)?;
				}
				if self.stages[index].scanner.has_pending_work() {
					self.pending = Some(Pending {
						stage: index,
						finishing: true,
					});
				} else {
					self.stages[index].ended = true;
				}
				self.retire_edits(index);
				return Ok(idle());
			}
		}
		Ok(idle())
	}
	fn scanner_budget(&self, index: usize, budget: usize) -> usize {
		let retained = self.stages[index].scanner.retained_len();
		match self.stages[index].detector {
			StreamingBuiltin::Email | StreamingBuiltin::Phone => {
				budget.saturating_sub(self.retained_len().saturating_sub(retained))
			},
			_ => budget.saturating_sub(self.retained_len()) / 2,
		}
	}
	fn account_scanner(&mut self, index: usize, before: usize) -> Result<(), crate::http::Error> {
		self.scanner_bytes = self
			.scanner_bytes
			.checked_sub(before)
			.and_then(|n| n.checked_add(self.stages[index].scanner.retained_len()))
			.ok_or_else(|| failure("ordered Mask scanner accounting invalid"))?;
		Ok(())
	}
	fn feed(
		&mut self,
		index: usize,
		budget: usize,
		candidates: usize,
	) -> Result<(), crate::http::Error> {
		let allowance = self.scanner_budget(index, budget);
		#[cfg(all(test, agw_all_builtin_recognizers))]
		self.allocation_scope(index, allowance, false, false);
		let stage = &mut self.stages[index];
		let Item::Text(piece) = &stage.items[stage.feed_index] else {
			unreachable!("text feed")
		};
		let offset = usize::try_from(
			stage
				.scanner
				.observed()
				.checked_sub(piece.source.start)
				.ok_or_else(|| failure("ordered Mask feed offset invalid"))?,
		)
		.map_err(|_| failure("ordered Mask feed offset invalid"))?;
		let text = std::str::from_utf8(&piece.bytes[offset..])
			.map_err(|_| failure("ordered Mask text invalid"))?;
		let before = stage.scanner.retained_len();
		let mut amount = text.len().min(stage.scanner.scan_quantum(candidates));
		if !matches!(stage.scanner, ChannelState::Inactive { .. }) {
			if let Some(capacity) = stage.scanner.phone_input_capacity(allowance) {
				amount = amount.min(capacity);
			} else if stage.detector != StreamingBuiltin::Email {
				amount = amount.min(allowance.saturating_sub(before));
			}
		}
		while !text.is_char_boundary(amount) {
			amount -= 1;
		}
		if amount == 0 {
			return Err(failure("ordered Mask scan copy budget exceeded"));
		}
		let mask = stage.action == BuiltinGuardAction::Mask;
		let edits = if mask {
			stage
				.scanner
				.append_mask(&text[..amount], allowance, candidates)?
		} else {
			let target = stage
				.scanner
				.observed()
				.checked_add(amount as u64)
				.ok_or_else(|| failure("ordered guard source offset overflow"))?;
			if stage
				.scanner
				.append_reject(&text[..amount], allowance, candidates)?
			{
				// Email may find a match before consuming this whole bounded input slice.
				// This read-only guard is now final, so its identity frontier covers the slice.
				stage.scanner.deactivate(target);
				self.effect = Some(GuardEffect {
					guard: stage.guard,
					action: stage.action,
					event: None,
				});
			}
			Vec::new()
		};
		if stage.scanner.observed() == piece.source.end {
			stage.feed_index += 1;
		}
		let pending = stage.scanner.has_pending_work();
		self.account_scanner(index, before)?;
		if mask {
			self.insert_edits(index, edits)?;
		}
		if pending {
			self.pending = Some(Pending {
				stage: index,
				finishing: false,
			});
		}
		self.retire_edits(index);
		Ok(())
	}
	fn insert_edits(
		&mut self,
		index: usize,
		edits: Vec<Range<u64>>,
	) -> Result<(), crate::http::Error> {
		let matched = !edits.is_empty();
		for edit in edits {
			if self.stages[index].detector.extends_components()
				&& extend_component(self.stages[index].edits.back_mut(), &edit)
			{
				continue;
			}
			self.retire_edits(index);
			if self.edits >= self.edit_limit {
				return Err(failure("ordered Mask edit limit exceeded"));
			}
			self.stages[index].edits.push_back(edit);
			self.edits += 1;
		}
		self.retire_edits(index);
		if matched {
			self.effect = Some(GuardEffect {
				guard: self.stages[index].guard,
				action: BuiltinGuardAction::Mask,
				event: None,
			});
		}
		Ok(())
	}
	fn retire_edits(&mut self, index: usize) {
		let stage = &mut self.stages[index];
		while stage.edits.front().is_some_and(|edit| {
			edit.end <= stage.projected
				&& edit.end <= stage.scanner.committed()
				&& stage.scanner.open_component_start() != Some(edit.start)
		}) {
			stage.edits.pop_front();
			self.edits -= 1;
		}
	}
	fn check_records(&self, count: Option<usize>) -> Result<(), crate::http::Error> {
		if count.is_none_or(|count| count > self.record_limit) {
			return Err(failure("ordered Mask piece limit exceeded"));
		}
		Ok(())
	}

	// Inspect the whole currently committed prefix before transferring ownership. In particular,
	// a marker replacing text spread across several owners must free all covered bytes atomically.
	fn visit_ready(
		&self,
		index: usize,
		mut emit: impl FnMut(u64, Option<Bytes>) -> Result<(), crate::http::Error>,
	) -> Result<(usize, usize, u64, Option<u64>), crate::http::Error> {
		let stage = &self.stages[index];
		let committed = stage.scanner.committed();
		let mut consumed = 0usize;
		let mut removed = 0usize;
		let mut through = stage.projected;
		let mut edit_position = 0;
		let mut first_event: Option<u64> = None;
		for item in &stage.items {
			match item {
				Item::Barrier { owner, at } if *at <= committed => {
					emit(*owner, None)?;
					removed += 1;
				},
				Item::Text(piece) if piece.source.start < committed => {
					let end = piece.source.end.min(committed);
					let amount = usize::try_from(end - piece.source.start)
						.map_err(|_| failure("ordered Mask projection offset invalid"))?;
					let bytes = piece.bytes.slice(..amount);
					let text = std::str::from_utf8(&bytes)
						.map_err(|_| failure("ordered Mask projection boundary invalid"))?;
					let changed = visit_projected(
						text,
						&(piece.source.start..end),
						&stage.edits,
						&mut edit_position,
						stage.detector.marker(),
						|fragment| {
							let bytes = match fragment {
								ProjectionFragment::Original(range) => bytes.slice(range),
								ProjectionFragment::Marker(marker) => Bytes::from_static(marker.as_bytes()),
							};
							if !bytes.is_empty() {
								emit(piece.owner, Some(bytes))?;
							}
							Ok(())
						},
					)?;
					if changed && !self.discarding {
						let event = self
							.fields
							.get(&piece.owner)
							.ok_or_else(|| failure("ordered Mask effect owner missing"))?
							.event;
						first_event = Some(first_event.map_or(event, |old| old.min(event)));
					}
					if !changed && !bytes.is_empty() {
						emit(piece.owner, Some(bytes))?;
					}
					consumed += amount;
					through = end;
					if end == piece.source.end {
						removed += 1;
					} else {
						break;
					}
				},
				_ => break,
			}
		}
		Ok((consumed, removed, through, first_event))
	}

	fn project(
		&mut self,
		index: usize,
		budget: usize,
		tail_reserve: usize,
	) -> Result<bool, crate::http::Error> {
		let final_stage = index + 1 == self.stages.len();
		let sink = final_stage && self.discarding;
		let mut last_owner = None;
		let mut produced = 0usize;
		let mut added = 0usize;
		let (consumed, removed, through, effect_event) = self.visit_ready(index, |owner, bytes| {
			if sink {
				if bytes.is_none() {
					last_owner = Some(owner);
				}
				return Ok(());
			}
			if let Some(bytes) = bytes {
				produced = produced
					.checked_add(bytes.len())
					.ok_or_else(|| failure("ordered Mask output offset overflow"))?;
				added += 1;
			} else if !final_stage {
				added += 1;
			}
			Ok(())
		})?;
		if self
			.retained_len()
			.checked_sub(consumed)
			.and_then(|n| n.checked_add(produced))
			.and_then(|n| n.checked_add(tail_reserve))
			.is_none_or(|n| n > budget)
		{
			// A retained Card context may still need a replacement tail of up to its
			// own length. Projection growth cannot spend that reservation. Continue
			// the existing drain instead, then retry after the context is retired.
			if tail_reserve > 0 {
				return Ok(false);
			}
			return Err(failure("ordered Mask projected text budget exceeded"));
		}
		self.check_records(
			self
				.records
				.checked_sub(removed)
				.and_then(|n| n.checked_add(added)),
		)?;
		if !final_stage {
			self.stages[index + 1]
				.queued_end
				.checked_add(produced as u64)
				.ok_or_else(|| failure("ordered Mask transformed offset overflow"))?;
		}
		// The descriptor plan is bounded by the same global piece cap, and contains only slices of
		// <=4096-byte admitted slabs or static markers, never a new transformed String.
		let mut transfer = Vec::new();
		if !sink {
			transfer.reserve(added + usize::from(final_stage) * removed);
			self.visit_ready(index, |owner, bytes| {
				transfer.push((owner, bytes));
				Ok(())
			})?;
		}
		let stage = &mut self.stages[index];
		for _ in 0..removed {
			stage.items.pop_front();
		}
		stage.feed_index = stage.feed_index.saturating_sub(removed);
		if let Some(Item::Text(piece)) = stage.items.front_mut()
			&& piece.source.start < through
		{
			let offset = usize::try_from(through - piece.source.start)
				.map_err(|_| failure("ordered Mask partial projection offset invalid"))?;
			piece.bytes = piece.bytes.slice(offset..);
			piece.source.start = through;
		}
		stage.projected = through;
		self.queued_bytes -= consumed;
		self.records = self.records - removed + added;
		if let Some(owner) = last_owner {
			self.committed = owner;
		}
		for (owner, bytes) in transfer {
			if final_stage {
				let field = self
					.fields
					.get_mut(&owner)
					.ok_or_else(|| failure("ordered Mask output owner missing"))?;
				if let Some(bytes) = bytes {
					self.output_bytes += bytes.len();
					field.fragments.push_back(bytes);
				} else {
					field.complete = true;
					self.committed = owner;
				}
			} else {
				let next = &mut self.stages[index + 1];
				if let Some(bytes) = bytes {
					let end = next.queued_end + bytes.len() as u64;
					self.queued_bytes += bytes.len();
					next.items.push_back(Item::Text(TextPiece {
						owner,
						source: next.queued_end..end,
						bytes,
					}));
					next.queued_end = end;
				} else {
					next.items.push_back(Item::Barrier {
						owner,
						at: next.queued_end,
					});
				}
			}
		}
		self.retire_edits(index);
		if let Some(event) = effect_event {
			self.effect = Some(GuardEffect {
				guard: self.stages[index].guard,
				action: BuiltinGuardAction::Mask,
				event: Some(event),
			});
		}
		Ok(true)
	}

	pub(super) fn field_text(&self, owner: u64, limit: usize) -> Result<String, crate::http::Error> {
		let field = self
			.fields
			.get(&owner)
			.filter(|field| field.complete)
			.ok_or_else(|| failure("ordered Mask output field not ready"))?;
		let length = field
			.fragments
			.iter()
			.try_fold(0usize, |n, bytes| {
				n.checked_add(bytes.len()).filter(|n| *n <= limit)
			})
			.ok_or_else(|| failure("ordered Mask output field budget exceeded"))?;
		let mut text = String::with_capacity(length);
		for bytes in &field.fragments {
			text.push_str(
				std::str::from_utf8(bytes).map_err(|_| failure("ordered Mask output text invalid"))?,
			);
		}
		Ok(text)
	}
	pub(super) fn release_field(&mut self, owner: u64) -> Result<(), crate::http::Error> {
		let field = self
			.fields
			.remove(&owner)
			.filter(|field| field.complete)
			.ok_or_else(|| failure("ordered Mask released field missing"))?;
		self.records -= 1 + field.fragments.len();
		self.output_bytes -= field.fragments.iter().map(Bytes::len).sum::<usize>();
		Ok(())
	}
	#[cfg(test)]
	pub(super) fn has_pending_card(&self) -> bool {
		self.pending.is_some_and(|pending| {
			self.stages[pending.stage].detector == StreamingBuiltin::CreditCard
				&& self.stages[pending.stage].scanner.has_pending_work()
		})
	}
}

fn idle() -> PendingProgress {
	PendingProgress {
		edits: Vec::new(),
		rejected: false,
		evaluated_row: false,
	}
}

#[cfg(all(test, agw_all_builtin_recognizers))]
mod allocation_tests;

#[cfg(all(test, agw_all_builtin_recognizers))]
mod reservation_tests;

#[cfg(all(test, agw_all_builtin_recognizers))]
mod immutable_tests;

#[cfg(all(test, agw_all_builtin_recognizers))]
mod cutoff_tests;
