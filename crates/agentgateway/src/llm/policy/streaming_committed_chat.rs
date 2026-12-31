//! Original-wire commitments for built-in Reject guards and ordered Mask rules.
//! Transport decoding and raw bytes remain owned by GuardedSseBody.

use std::collections::{BTreeMap, VecDeque};
use std::ops::Bound::{Excluded, Unbounded};
use std::ops::Range;
use std::sync::Arc;

use agent_llm::parse::sse_decoder::SseFrame;
use bytes::Bytes;
#[cfg(test)]
pub(super) use ordered_observer::{
	OrderedSnapshot, start_ordered_observation, take_ordered_observation,
};
use serde_json::Value;

use super::chat_events::{ChatEventState, ChatTextRef, FIELDS};
use super::streaming_channel::{ChannelState, StreamingBuiltin, StreamingBuiltins};
use super::streaming_finite::extend_component;
use super::streaming_mask_pipeline::MaskPipeline;
use super::streaming_replay::{LimitedWriter, bounded_json, replace_data};
use super::{
	BuiltinGuardAction, VerifiedBuiltinMaskGuards, VerifiedBuiltinRejectGuards,
	VerifiedBuiltinSequence, VerifiedGuardStage,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Key {
	Chat(u64, &'static str),
	Tool(ToolKey, usize),
	Responses(super::responses_events::Key),
	Messages(u64),
	GenerateContent(super::generate_content_events::Key),
}
enum Protocol {
	Chat(ChatEventState),
	ChatTools {
		state: ChatEventState,
		tools: Box<super::streaming_chat_tools::ChatToolsInspection>,
	},
	Responses(Box<super::streaming_responses::ResponsesInspection>),
	Messages(Box<super::streaming_messages::MessagesInspection>),
	GenerateContent(Box<super::streaming_generate_content::GenerateContentInspection>),
}
impl Protocol {
	fn tool_leaf(&self, ordinal: usize) -> Result<&str, crate::http::Error> {
		match self {
			Self::ChatTools { tools, .. } => tools.leaf(ordinal),
			Self::Responses(native) => native.tool_ref().expect("native tool job").leaf(ordinal),
			_ => Err(error("no active streamed tool protocol")),
		}
	}
	fn tool_leaf_budget(&self, ordinal: usize) -> Result<usize, crate::http::Error> {
		match self {
			Self::ChatTools { tools, .. } => tools.leaf_budget(ordinal),
			Self::Responses(native) => native
				.tool_ref()
				.expect("native tool job")
				.leaf_budget(ordinal),
			_ => Err(error("no active streamed tool protocol")),
		}
	}
	fn replace_tool_leaf(&mut self, ordinal: usize, text: String) -> Result<(), crate::http::Error> {
		match self {
			Self::ChatTools { tools, .. } => tools.replace_leaf(ordinal, text),
			Self::Responses(native) => native
				.tool_parts()
				.expect("native tool job")
				.1
				.replace_leaf(ordinal, text),
			_ => Err(error("no active streamed tool protocol")),
		}
	}
}

enum ToolProjection {
	Chat(super::streaming_chat_tools::PreparedToolCall),
	Responses(super::streaming_responses_tools::PreparedToolCall),
}
#[derive(Clone, Copy)]
enum ToolLocation {
	Chat(super::streaming_chat_tools::ArgumentPosition),
	Responses(super::responses_events::Destination),
}
#[derive(Clone, Copy)]
enum ToolReplacement {
	Original,
	Empty,
	Full,
}
impl ToolLocation {
	fn text(self, value: &Value) -> Result<&str, crate::http::Error> {
		match self {
			Self::Chat(p) => value["choices"][p.choice_position]["delta"]["tool_calls"][p.tool_position]
				["function"]["arguments"]
				.as_str()
				.ok_or_else(|| error("invalid streamed tool argument destination")),
			Self::Responses(p) => Ok(p.text(value)),
		}
	}
	fn set(self, value: &mut Value, text: String) {
		match self {
			Self::Chat(p) => {
				value["choices"][p.choice_position]["delta"]["tool_calls"][p.tool_position]["function"]["arguments"] =
					Value::String(text)
			},
			Self::Responses(p) => p.set(value, text),
		}
	}
}
impl ToolProjection {
	fn key(&self) -> ToolKey {
		match self {
			Self::Chat(p) => ToolKey::Chat(p.key),
			Self::Responses(p) => ToolKey::Responses(p.key),
		}
	}
	fn replacement(&self) -> &Option<String> {
		match self {
			Self::Chat(p) => &p.arguments,
			Self::Responses(p) => &p.replacement,
		}
	}
	fn take_replacement(&mut self) -> Option<String> {
		match self {
			Self::Chat(p) => p.arguments.take(),
			Self::Responses(p) => p.replacement.take(),
		}
	}
	fn len(&self) -> usize {
		match self {
			Self::Chat(p) => p.positions.len(),
			Self::Responses(p) => p.positions.len(),
		}
	}
	fn position(
		&self,
		index: usize,
		started: &mut bool,
	) -> Result<(u64, ToolLocation, ToolReplacement), crate::http::Error> {
		Ok(match self {
			Self::Chat(p) => {
				let position = p.positions[index];
				if position.key != p.key {
					return Err(error("streamed tool prepared identity mismatch"));
				}
				(
					position.event,
					ToolLocation::Chat(position),
					if index == 0 {
						ToolReplacement::Full
					} else {
						ToolReplacement::Empty
					},
				)
			},
			Self::Responses(p) => {
				let position = p.positions[index];
				if position.destination.key != p.key || (position.first && *started) {
					return Err(error("streamed tool prepared identity mismatch"));
				}
				*started |= position.first;
				let replacement = if !*started {
					ToolReplacement::Original
				} else if position.append && !position.first {
					ToolReplacement::Empty
				} else {
					ToolReplacement::Full
				};
				(
					position.event,
					ToolLocation::Responses(position.destination),
					replacement,
				)
			},
		})
	}
}

#[derive(Clone, Copy)]
enum FieldLocation {
	Messages(super::messages_events::Destination),
	GenerateContent(super::generate_content_events::Destination),
	Chat {
		choice: usize,
		field: &'static str,
	},
	Responses {
		destination: super::responses_events::Destination,
		append: bool,
	},
}
impl FieldLocation {
	fn text<'a>(&self, value: &'a Value) -> &'a str {
		match self {
			Self::Chat { choice, field } => value["choices"][*choice]["delta"][*field]
				.as_str()
				.expect("classified Chat field"),
			Self::Responses { destination, .. } => destination.text(value),
			Self::Messages(destination) => destination.text(value),
			Self::GenerateContent(destination) => destination.text(value),
		}
	}
	fn set(&self, value: &mut Value, text: String) {
		match self {
			Self::Chat { choice, field } => {
				value["choices"][*choice]["delta"][*field] = Value::String(text)
			},
			Self::Responses { destination, .. } => destination.set(value, text),
			Self::Messages(destination) => destination.set(value, text),
			Self::GenerateContent(destination) => destination.set(value, text),
		}
	}
}
enum ClassifiedWork {
	Text(ClassifiedField),
	Finish(Key),
}

struct ClassifiedField {
	key: Key,
	location: FieldLocation,
	fresh: Range<usize>,
	source: Option<Range<u64>>,
}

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
	pub through_event: u64,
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
	pipeline_records: usize,
	pipeline_edits: usize,
	work_charge: usize,
	first_mask_hit: Option<usize>,
}

impl Channel {
	fn new(detectors: impl Into<StreamingBuiltins>) -> Self {
		Self {
			text: ChannelState::from_set(detectors.into()),
			waiters: VecDeque::new(),
			finished: false,
			edits: VecDeque::new(),
			released: 0,
			pipeline_records: 0,
			pipeline_edits: 0,
			work_charge: 0,
			first_mask_hit: None,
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
	location: FieldLocation,
	fresh: Range<usize>,
	source: Range<u64>,
}

struct MaskEvent {
	tool_changed: bool,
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

enum FieldSource {
	Event(FieldLocation),
	ToolLeaf(usize),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum ToolKey {
	Chat(super::streaming_chat_tools::Key),
	Responses(super::responses_events::Key),
}
#[derive(Clone, Copy)]
struct ToolJobInfo {
	key: ToolKey,
	signed: bool,
	leaf_count: usize,
	first_event: u64,
}
impl From<super::streaming_chat_tools::ToolJobInfo> for ToolJobInfo {
	fn from(info: super::streaming_chat_tools::ToolJobInfo) -> Self {
		Self {
			key: ToolKey::Chat(info.key),
			signed: info.signed,
			leaf_count: info.leaf_count,
			first_event: info.first_event,
		}
	}
}
impl From<super::streaming_responses_tools::ToolJobInfo> for ToolJobInfo {
	fn from(info: super::streaming_responses_tools::ToolJobInfo) -> Self {
		Self {
			key: ToolKey::Responses(info.key),
			signed: info.signed,
			leaf_count: info.leaf_count,
			first_event: info.first_event,
		}
	}
}
struct ActiveTool {
	info: ToolJobInfo,
	next_leaf: usize,
}

struct ActiveField {
	key: Key,
	// Gemini can append several parts to one run in this event. Register each
	// input owner only after the preceding part and pending scanner work finish.
	registration_end: Option<u64>,
	source: FieldSource,
	fresh: Range<usize>,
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

enum ActiveWork {
	Text(ActiveField),
	Finish(Key),
	CollectToolLeaf { key: Key, ordinal: usize, end: u64 },
}
impl ActiveWork {
	fn text_key(&self) -> Option<Key> {
		match self {
			Self::Text(field) => Some(field.key),
			Self::Finish(_) | Self::CollectToolLeaf { .. } => None,
		}
	}
}

struct ActiveEvent {
	tool: Option<ActiveTool>,
	// None represents bounded EOF finishing work with no synthetic wire event.
	id: Option<u64>,
	value: Option<Value>,
	fields: VecDeque<ActiveWork>,
	finished: VecDeque<Key>,
	pending_channel: Option<PendingChannel>,
	finish_all: bool,
	last_finished: Option<Key>,
}

/// Stable detector slots share work, while rejection priority remains raw guard order.
struct RejectGuardOrder {
	first_guard: [usize; 5],
	tentative: Option<usize>,
	cleanup_pending: bool,
	cleanup_after: Option<Key>,
}
impl RejectGuardOrder {
	fn new(capability: &VerifiedBuiltinRejectGuards) -> Self {
		let mut first_guard = [usize::MAX; 5];
		for (index, members) in capability.guards.iter().enumerate() {
			for detector in members.iter() {
				first_guard[detector as usize] = first_guard[detector as usize].min(index);
			}
		}
		Self {
			first_guard,
			tentative: None,
			cleanup_pending: false,
			cleanup_after: None,
		}
	}
	fn needed(&self, detector: StreamingBuiltin) -> bool {
		self
			.tentative
			.is_none_or(|candidate| self.first_guard[detector as usize] < candidate)
	}
}

#[derive(Default)]
struct MaskEvidence {
	hit: bool,
	first_effect_event: Option<u64>,
}
struct MaskGuardLedger {
	capability: VerifiedBuiltinMaskGuards,
	evidence: Vec<MaskEvidence>,
	prepared_through: Option<u64>,
}

struct ScopedStages {
	messages: Arc<[VerifiedGuardStage]>,
	tools: Arc<[VerifiedGuardStage]>,
	message_has_mask: bool,
}

struct SequenceGuardLedger {
	scoped: Option<ScopedStages>,
	capability: VerifiedBuiltinSequence,
	evidence: Vec<MaskEvidence>,
	prepared_through: Option<u64>,
	candidate: Option<usize>,
	first_reject: Option<usize>,
	drain_pending: bool,
	drain_after: Option<Key>,
	drain_current: Option<Key>,
	revision: u64,
	cleanup_pending: bool,
	cleanup_after: Option<Key>,
	cleanup_current: Option<Key>,
}
impl SequenceGuardLedger {
	fn message_stages(&self) -> &[VerifiedGuardStage] {
		self
			.scoped
			.as_ref()
			.map_or(&self.capability.stages, |scoped| &scoped.messages)
	}
	fn tool_stages(&self) -> &[VerifiedGuardStage] {
		&self.scoped.as_ref().expect("scoped Chat capability").tools
	}
	fn observe(
		&mut self,
		guard: usize,
		event: Option<u64>,
		action: BuiltinGuardAction,
	) -> Result<(), crate::http::Error> {
		let evidence = self
			.evidence
			.get_mut(guard)
			.ok_or_else(|| error("verified Chat guard effect invalid"))?;
		let first = !evidence.hit;
		evidence.hit = true;
		if let Some(event) = event {
			evidence.first_effect_event = Some(
				evidence
					.first_effect_event
					.map_or(event, |old| old.min(event)),
			);
		}
		let changed = match action {
			BuiltinGuardAction::Mask => false,
			BuiltinGuardAction::Audit => first,
			BuiltinGuardAction::Reject => {
				let earlier = self.candidate.is_none_or(|old| guard < old);
				self.candidate = Some(self.candidate.map_or(guard, |old| old.min(guard)));
				earlier
			},
		};
		if changed {
			self.revision = self
				.revision
				.checked_add(1)
				.ok_or_else(|| error("verified Chat guard revision overflow"))?;
			self.cleanup_pending = true;
			self.cleanup_after = None;
			self.cleanup_current = None;
			self.drain_pending = false;
			self.drain_after = None;
			self.drain_current = None;
		}
		Ok(())
	}
	fn audit_hit(&self, guard: usize) -> bool {
		self.capability.actions[guard] == BuiltinGuardAction::Audit && self.evidence[guard].hit
	}
}

pub(super) struct CommittedChatInspection {
	protocol: Protocol,
	action: VerifiedAction,
	detectors: StreamingBuiltins,
	ordered_mask: Option<Arc<[StreamingBuiltin]>>,
	reject_guards: Option<RejectGuardOrder>,
	mask_guards: Option<MaskGuardLedger>,
	sequence: Option<SequenceGuardLedger>,
	pipeline_records: usize,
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
			protocol: Protocol::Chat(ChatEventState::new(Some(limit))),
			action,
			detectors,
			ordered_mask: None,
			reject_guards: None,
			mask_guards: None,
			sequence: None,
			pipeline_records: 0,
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

	pub(super) fn new_ordered_mask(limit: usize, order: Arc<[StreamingBuiltin]>) -> Self {
		let first = *order.first().expect("admitted ordered Mask is nonempty");
		let mut inspection = Self::new(limit, first.into(), VerifiedAction::Mask);
		inspection.max_channels = order
			.len()
			.checked_mul(96)
			.filter(|charge| *charge != 0)
			.map_or(0, |charge| limit / charge);
		inspection.ordered_mask = Some(order);
		inspection
	}

	pub(super) fn new_mask_guards(
		limit: usize,
		capability: VerifiedBuiltinMaskGuards,
	) -> Result<Self, crate::http::Error> {
		// Nominal operation ledger plus per-channel stage metadata share one bound;
		// this is not a claim about allocator bookkeeping or process RSS.
		let ledger_charge = capability
			.guard_count
			.checked_mul(96)
			.ok_or_else(|| error("verified Chat mask metadata budget exceeded"))?;
		let channel_charge = capability
			.stages
			.len()
			.checked_mul(96)
			.filter(|charge| *charge > 0)
			.ok_or_else(|| error("verified Chat mask metadata budget exceeded"))?;
		if capability.guard_count < 2
			|| capability.stages.len() < capability.guard_count
			|| capability
				.stages
				.iter()
				.any(|stage| stage.guard >= capability.guard_count)
			|| ledger_charge
				.checked_add(channel_charge)
				.is_none_or(|charge| charge > limit)
		{
			return Err(error("verified Chat mask metadata budget exceeded"));
		}
		let mut inspection = Self::new(
			limit,
			capability.stages[0].detector.into(),
			VerifiedAction::Mask,
		);
		inspection.max_channels = (limit - ledger_charge) / channel_charge;
		inspection.mask_guards = Some(MaskGuardLedger {
			evidence: (0..capability.guard_count)
				.map(|_| MaskEvidence::default())
				.collect(),
			capability,
			prepared_through: None,
		});
		Ok(inspection)
	}
	pub(super) fn new_sequence(
		limit: usize,
		capability: VerifiedBuiltinSequence,
	) -> Result<Self, crate::http::Error> {
		let mut ledger = capability
			.actions
			.len()
			.checked_mul(96)
			.ok_or_else(|| error("verified Chat sequence metadata budget exceeded"))?;
		let channel = capability
			.stages
			.len()
			.checked_mul(96)
			.filter(|charge| *charge > 0)
			.ok_or_else(|| error("verified Chat sequence metadata budget exceeded"))?;
		if capability.actions.is_empty()
			|| capability.stages.len() < capability.actions.len()
			|| capability
				.stages
				.iter()
				.any(|stage| stage.guard >= capability.actions.len())
			|| ledger
				.checked_add(channel)
				.is_none_or(|charge| charge > limit)
		{
			return Err(error("verified Chat sequence metadata budget exceeded"));
		}
		// Cache scoped stage lists once, retaining original guard indices.
		// Charge the descriptors before allocation; evidence stays response-wide.
		let scoped = if let Some(scopes) = &capability.scopes {
			if scopes.len() != capability.actions.len()
				|| scopes
					.iter()
					.any(|scope| !scope.messages && !scope.tool_input)
				|| !scopes.iter().any(|scope| scope.tool_input)
			{
				return Err(error("invalid scoped Chat capability"));
			}
			let selected = capability
				.stages
				.iter()
				.try_fold(0usize, |count, stage| {
					let scope = scopes[stage.guard];
					count.checked_add(usize::from(scope.messages) + usize::from(scope.tool_input))
				})
				.ok_or_else(|| error("scoped Chat stage count overflow"))?;
			ledger = selected
				.checked_mul(std::mem::size_of::<VerifiedGuardStage>())
				.and_then(|charge| charge.checked_add(std::mem::size_of_val(scopes.as_ref())))
				.and_then(|charge| charge.checked_add(6 * std::mem::size_of::<usize>()))
				.and_then(|charge| ledger.checked_add(charge))
				.filter(|ledger| {
					ledger
						.checked_add(channel)
						.is_some_and(|total| total <= limit)
				})
				.ok_or_else(|| error("scoped Chat sequence metadata budget exceeded"))?;
			let messages: Arc<[VerifiedGuardStage]> = capability
				.stages
				.iter()
				.filter(|stage| scopes[stage.guard].messages)
				.copied()
				.collect();
			let tools = capability
				.stages
				.iter()
				.filter(|stage| scopes[stage.guard].tool_input)
				.copied()
				.collect();
			Some(ScopedStages {
				message_has_mask: messages
					.iter()
					.any(|stage| stage.action == BuiltinGuardAction::Mask),
				messages,
				tools,
			})
		} else {
			None
		};
		let mut inspection = Self::new(
			limit,
			capability.stages[0].detector.into(),
			VerifiedAction::Mask,
		);
		inspection.max_channels = (limit - ledger) / channel;
		inspection.sequence = Some(SequenceGuardLedger {
			scoped,
			evidence: (0..capability.actions.len())
				.map(|_| MaskEvidence::default())
				.collect(),
			first_reject: capability
				.actions
				.iter()
				.position(|action| *action == BuiltinGuardAction::Reject),
			capability,
			prepared_through: None,
			candidate: None,
			revision: 0,
			drain_pending: false,
			drain_after: None,
			drain_current: None,
			cleanup_pending: false,
			cleanup_after: None,
			cleanup_current: None,
		});
		Ok(inspection)
	}
	pub(super) fn new_chat_tools_sequence(
		limit: usize,
		capability: VerifiedBuiltinSequence,
	) -> Result<Self, crate::http::Error> {
		Self::new_native_sequence(
			limit,
			capability,
			Protocol::ChatTools {
				state: ChatEventState::new(Some(limit)),
				tools: Box::new(super::streaming_chat_tools::ChatToolsInspection::new(limit)),
			},
		)
	}
	pub(super) fn new_responses_sequence(
		limit: usize,
		capability: VerifiedBuiltinSequence,
	) -> Result<Self, crate::http::Error> {
		let native = if capability.scopes.is_some() {
			super::streaming_responses::ResponsesInspection::new_with_tools(limit)
		} else {
			super::streaming_responses::ResponsesInspection::new(limit)
		};
		Self::new_native_sequence(limit, capability, Protocol::Responses(Box::new(native)))
	}
	pub(super) fn new_messages_sequence(
		limit: usize,
		capability: VerifiedBuiltinSequence,
	) -> Result<Self, crate::http::Error> {
		Self::new_native_sequence(
			limit,
			capability,
			Protocol::Messages(Box::new(
				super::streaming_messages::MessagesInspection::new(limit),
			)),
		)
	}
	pub(super) fn new_generate_content_sequence(
		limit: usize,
		capability: VerifiedBuiltinSequence,
	) -> Result<Self, crate::http::Error> {
		Self::new_native_sequence(
			limit,
			capability,
			Protocol::GenerateContent(Box::new(
				super::streaming_generate_content::GenerateContentInspection::new(limit),
			)),
		)
	}
	fn new_native_sequence(
		limit: usize,
		capability: VerifiedBuiltinSequence,
		protocol: Protocol,
	) -> Result<Self, crate::http::Error> {
		let mut inspection = Self::new_sequence(limit, capability)?;
		let ledger = inspection.sequence.as_mut().expect("sequence constructor");
		// A native Mask may still reject a future immutable field. This is the
		// conservative abort-evidence boundary, not a change to configured action.
		ledger.first_reject = ledger
			.capability
			.actions
			.iter()
			.position(|action| *action != BuiltinGuardAction::Audit);
		inspection.protocol = protocol;
		Ok(inspection)
	}

	pub(super) fn native_error_sequence(&self) -> Option<u64> {
		match &self.protocol {
			Protocol::Responses(native) => native.next_sequence(),
			Protocol::Chat(_)
			| Protocol::ChatTools { .. }
			| Protocol::Messages(_)
			| Protocol::GenerateContent(_) => None,
		}
	}

	pub(super) fn sequence_outcome(
		&self,
		index: usize,
		completed: bool,
	) -> Option<crate::telemetry::metrics::GuardrailAction> {
		use crate::telemetry::metrics::GuardrailAction;
		let ledger = self.sequence.as_ref().expect("sequence ledger");
		if ledger.candidate.is_some_and(|candidate| index > candidate) {
			return None;
		}
		let evidence = &ledger.evidence[index];
		let action = if ledger.candidate == Some(index) {
			BuiltinGuardAction::Reject
		} else {
			ledger.capability.actions[index]
		};
		if completed {
			return Some(if !evidence.hit {
				GuardrailAction::Allow
			} else {
				match action {
					BuiltinGuardAction::Mask => GuardrailAction::Mask,
					BuiltinGuardAction::Audit => GuardrailAction::Audit,
					BuiltinGuardAction::Reject => GuardrailAction::Reject,
				}
			});
		}
		if ledger.first_reject.is_some_and(|first| {
			index > first
				|| (index == first
					&& (matches!(self.protocol, Protocol::Chat(_))
						|| ledger.capability.actions[index] != BuiltinGuardAction::Mask))
		}) {
			return None;
		}
		match action {
			BuiltinGuardAction::Audit if evidence.hit => Some(GuardrailAction::Audit),
			BuiltinGuardAction::Mask
				if evidence.first_effect_event.is_some_and(|event| {
					ledger
						.prepared_through
						.is_some_and(|through| event <= through)
				}) =>
			{
				Some(GuardrailAction::Mask)
			},
			_ => None,
		}
	}
	fn cleanup_sequence_channel(&mut self) -> Result<bool, crate::http::Error> {
		let Some(ledger) = self
			.sequence
			.as_mut()
			.filter(|ledger| ledger.cleanup_pending)
		else {
			return Ok(false);
		};
		let key = if let Some(key) = ledger.cleanup_current {
			key
		} else {
			let next = match ledger.cleanup_after {
				Some(key) => self.channels.range((Excluded(key), Unbounded)).next(),
				None => self.channels.first_key_value(),
			}
			.map(|(key, _)| *key);
			let Some(key) = next else {
				ledger.cleanup_pending = false;
				ledger.drain_pending = true;
				ledger.drain_after = None;
				// Control changes occur after the matching probe drops its workspace.
				// Reconcile globally before admitting work on any retained channel.
				ledger.drain_current = None;
				return Ok(true);
			};
			ledger.cleanup_current = Some(key);
			key
		};
		let channel = self
			.channels
			.get_mut(&key)
			.expect("sequence cleanup channel");
		let before = channel.text.retained_len();
		if ledger.candidate.is_some() {
			self.associations -= channel.waiters.len();
			channel.waiters.clear();
		}
		let done = channel
			.text
			.ordered_mask_mut()
			.expect("sequence pipeline")
			.reconcile_step(ledger.revision, ledger.candidate, |guard| {
				ledger.audit_hit(guard)
			});
		if done {
			ledger.cleanup_after = Some(key);
			ledger.cleanup_current = None;
		}
		self.account_channel(key, before)?;
		Ok(true)
	}

	fn drain_sequence_channel(&mut self) -> Result<Option<Advance>, crate::http::Error> {
		let Some(ledger) = self.sequence.as_mut().filter(|ledger| ledger.drain_pending) else {
			return Ok(None);
		};
		let key = if let Some(key) = ledger.drain_current {
			key
		} else {
			let next = match ledger.drain_after {
				Some(key) => self.channels.range((Excluded(key), Unbounded)).next(),
				None => self.channels.first_key_value(),
			}
			.map(|(key, _)| *key);
			let Some(key) = next else {
				ledger.drain_pending = false;
				return Ok(None);
			};
			ledger.drain_current = Some(key);
			key
		};
		if !self.channels[&key].text.has_pending_work() {
			ledger.drain_after = Some(key);
			ledger.drain_current = None;
			return Ok(Some(Advance::Continue));
		}
		let before = self.channels[&key].text.retained_len();
		let budget = self.channel_budget(before)?;
		self.set_pipeline_limits(key);
		let progress = self
			.channels
			.get_mut(&key)
			.expect("sequence drain channel")
			.text
			.ordered_mask_mut()
			.expect("sequence pipeline")
			.step(budget, self.max_fields)?;
		self.account_channel(key, before)?;
		self.resolve(key);
		Ok(Some(if progress.evaluated_row {
			Advance::WorkYield
		} else {
			Advance::Continue
		}))
	}

	fn uses_mask_pipeline(&self) -> bool {
		self.ordered_mask.is_some() || self.mask_guards.is_some() || self.sequence.is_some()
	}
	pub(super) fn mark_prepared(&mut self, event: u64) {
		if let Some(ledger) = &mut self.sequence {
			ledger.prepared_through = Some(ledger.prepared_through.map_or(event, |old| old.max(event)));
		}
		if let Some(ledger) = &mut self.mask_guards {
			ledger.prepared_through = Some(ledger.prepared_through.map_or(event, |old| old.max(event)));
		}
	}
	pub(super) fn mask_guard_has_match(&self, index: usize) -> bool {
		self
			.mask_guards
			.as_ref()
			.expect("multiple Mask ledger")
			.evidence[index]
			.hit
	}
	pub(super) fn mask_guard_was_prepared(&self, index: usize) -> bool {
		let ledger = self.mask_guards.as_ref().expect("multiple Mask ledger");
		ledger.evidence[index]
			.first_effect_event
			.is_some_and(|event| {
				ledger
					.prepared_through
					.is_some_and(|prepared| event <= prepared)
			})
	}

	pub(super) fn new_reject_guards(
		limit: usize,
		capability: VerifiedBuiltinRejectGuards,
	) -> Result<Self, crate::http::Error> {
		if capability.guards.len() < 2
			|| capability
				.guards
				.len()
				.checked_mul(96)
				.is_none_or(|charge| charge > limit)
		{
			return Err(error("verified Chat guard metadata budget exceeded"));
		}
		let mut inspection = Self::new(limit, capability.detectors, VerifiedAction::Reject);
		inspection.reject_guards = Some(RejectGuardOrder::new(&capability));
		Ok(inspection)
	}

	pub(super) fn suppressing(&self) -> bool {
		self
			.reject_guards
			.as_ref()
			.is_some_and(|order| order.tentative.is_some())
			|| self
				.sequence
				.as_ref()
				.is_some_and(|ledger| ledger.candidate.is_some())
	}
	pub(super) fn rejection_winner(&self) -> Option<usize> {
		if let Some(ledger) = &self.sequence {
			let candidate = ledger.candidate?;
			let completed = self.eof_validated && !self.has_active();
			return ledger.capability.actions[..candidate]
				.iter()
				.enumerate()
				.all(|(index, action)| {
					completed
						|| (ledger.evidence[index].hit
							&& match self.protocol {
								Protocol::Responses(_)
								| Protocol::Messages(_)
								| Protocol::GenerateContent(_)
								| Protocol::ChatTools { .. } => *action == BuiltinGuardAction::Audit,
								Protocol::Chat(_) => *action != BuiltinGuardAction::Reject,
							})
				})
				.then_some(candidate);
		}
		self
			.reject_guards
			.as_ref()
			.and_then(|order| order.tentative)
			.filter(|index| *index == 0 || (self.eof_validated && !self.has_active()))
	}

	fn note_rejection(&mut self, detector: StreamingBuiltin) -> bool {
		let Some(order) = &mut self.reject_guards else {
			return true;
		};
		let candidate = order.first_guard[detector as usize];
		order.tentative = Some(order.tentative.map_or(candidate, |old| old.min(candidate)));
		order.cleanup_pending = true;
		order.cleanup_after = None;
		order.tentative == Some(0)
	}
	/// Drop one lifetime channel's obsolete contexts per scheduler step before more input.
	fn cleanup_reject_channel(&mut self) -> Result<bool, crate::http::Error> {
		let Some(order) = self
			.reject_guards
			.as_mut()
			.filter(|order| order.cleanup_pending)
		else {
			return Ok(false);
		};
		let next = match order.cleanup_after {
			Some(key) => self.channels.range((Excluded(key), Unbounded)).next(),
			None => self.channels.first_key_value(),
		}
		.map(|(key, _)| *key);
		let Some(key) = next else {
			order.cleanup_pending = false;
			return Ok(false);
		};
		order.cleanup_after = Some(key);
		let channel = self.channels.get_mut(&key).expect("cleanup channel");
		let before = channel.text.retained_len();
		for (index, detector) in self.detectors.iter().enumerate() {
			if !order.needed(detector) {
				let state = channel.text.member_mut(index);
				state.deactivate(state.observed());
			}
		}
		self.associations -= channel.waiters.len();
		channel.waiters.clear();
		self.account_channel(key, before)?;
		Ok(true)
	}

	#[cfg(test)]
	pub(super) fn has_pending_card(&self) -> bool {
		self.channels.values().any(|channel| {
			channel
				.text
				.ordered_mask()
				.is_some_and(MaskPipeline::has_pending_card)
		})
	}

	pub(super) fn pending_bytes(&self) -> usize {
		let tools = match &self.protocol {
			Protocol::ChatTools { tools, .. } => tools
				.source_bytes()
				.saturating_add(tools.decoded_bytes())
				.saturating_add(tools.metadata_bytes())
				.saturating_add(tools.record_count().saturating_mul(16)),
			Protocol::Responses(native) => native.tool_ref().map_or(0, |tools| {
				tools
					.source_bytes()
					.saturating_add(tools.decoded_bytes())
					.saturating_add(tools.archive_bytes())
					.saturating_add(tools.metadata_bytes())
					.saturating_add(tools.record_count().saturating_mul(16))
			}),
			_ => 0,
		};
		self
			.pending_bytes
			.saturating_add(self.phone_work_bytes)
			.saturating_add(tools)
	}

	pub(super) fn is_complete(&self) -> bool {
		self.eof_validated && self.events.is_empty() && !self.has_active()
	}

	pub(super) fn inspected_text(&self) -> bool {
		self.inspected_text
	}

	pub(super) fn has_active(&self) -> bool {
		self.sequence.as_ref().is_some_and(|ledger| {
			ledger.cleanup_pending
				|| ledger.drain_pending
				|| (ledger.candidate.is_some() && !self.events.is_empty())
		}) || self.active.is_some()
			|| self.reject_guards.as_ref().is_some_and(|order| {
				order.cleanup_pending || (order.tentative.is_some() && !self.events.is_empty())
			})
	}

	/// Admit exactly one decoder-confirmed unit; the transport remains shared.
	#[cfg(test)]
	pub(super) fn on_unit(
		&mut self,
		frame: Option<SseFrame>,
		wire_end: u64,
		progress: bool,
		final_unit: bool,
	) -> Result<(), crate::http::Error> {
		self.on_typed_unit(frame, wire_end, progress, final_unit, None)
	}
	pub(super) fn on_typed_unit(
		&mut self,
		frame: Option<SseFrame>,
		wire_end: u64,
		progress: bool,
		final_unit: bool,
		event_type: Option<&[u8]>,
	) -> Result<(), crate::http::Error> {
		debug_assert!(self.active.is_none());
		if final_unit {
			match &self.protocol {
				Protocol::Chat(protocol) => protocol.validate_eof()?,
				Protocol::ChatTools { state, .. } => state.validate_eof()?,
				Protocol::Responses(protocol) => protocol.validate_eof()?,
				Protocol::Messages(protocol) => protocol.validate_eof()?,
				Protocol::GenerateContent(protocol) => protocol.validate_eof()?,
			}
			if let Protocol::ChatTools { tools, .. } = &mut self.protocol {
				tools.finish_eof()?;
			}
			self.eof_validated = true;
		}
		let finish_at_eof = final_unit
			&& matches!(
				self.protocol,
				Protocol::GenerateContent(_) | Protocol::ChatTools { .. }
			);
		if frame.is_none() && !progress {
			if finish_at_eof {
				self.active = Some(ActiveEvent {
					tool: None,
					id: None,
					value: None,
					fields: VecDeque::new(),
					finished: VecDeque::new(),
					pending_channel: None,
					finish_all: true,
					last_finished: None,
				});
			}
			return Ok(());
		}
		if self.events.len() >= self.max_events {
			return Err(error("verified stream pending event limit exceeded"));
		}
		let id = self.next_event;
		self.next_event = id
			.checked_add(1)
			.ok_or_else(|| error("verified stream event offset overflow"))?;
		let mut fields = VecDeque::new();
		let mut finished = VecDeque::new();
		let mut wait_keys = Vec::new();
		let mut tool_dependencies = 0;
		let mut terminal = finish_at_eof;
		let mut value = None;
		let mut mask = None;
		match frame {
			Some(SseFrame::TooLarge) => {
				return Err(error("verified stream SSE event exceeds its budget"));
			},
			Some(SseFrame::Event(data)) if data.as_ref() == b"[DONE]" => match &mut self.protocol {
				Protocol::Chat(protocol) => {
					protocol.observe_done()?;
					terminal = true;
				},
				Protocol::ChatTools { state, .. } => {
					state.observe_done()?;
					terminal = true;
				},
				Protocol::Messages(_) => return Err(error("Messages does not support DONE")),
				Protocol::GenerateContent(_) => return Err(error("GenerateContent does not support DONE")),
				Protocol::Responses(protocol) => {
					protocol.observe_done(event_type)?;
					terminal = true;
				},
			},
			Some(SseFrame::Event(data)) => {
				if self.action == VerifiedAction::Mask && !self.suppressing() {
					self.json_bytes = self
						.json_bytes
						.checked_add(data.len())
						.filter(|n| *n <= self.wire_limit)
						.ok_or_else(|| error("verified stream retained JSON budget exceeded"))?;
					mask = Some(MaskEvent {
						tool_changed: false,
						value: None,
						fields: Vec::new(),
						json_charge: data.len(),
					});
				}
				let parsed = super::streaming_json::from_slice(&data)
					.map_err(|_| error("invalid verified stream event JSON"))?;
				let mask_fields_only =
					self
						.sequence
						.as_ref()
						.map_or(self.action == VerifiedAction::Mask, |ledger| {
							ledger
								.scoped
								.as_ref()
								.map_or(ledger.capability.has_mask, |scoped| scoped.message_has_mask)
						});
				let inspect_messages = self
					.sequence
					.as_ref()
					.is_none_or(|ledger| !ledger.message_stages().is_empty());
				let mut classified = Vec::new();
				let mut classify_chat = |text: ChatTextRef<'_>| {
					if !inspect_messages || text.text.is_empty() {
						return Ok(());
					}
					if mask_fields_only && !matches!(text.field, "content" | "refusal") {
						return Err(error(concat!(
							"incremental built-in masking does not support nonempty reasoning fields; ",
							"use content and refusal"
						)));
					}
					classified.push(ClassifiedWork::Text(ClassifiedField {
						key: Key::Chat(text.choice_index, text.field),
						location: FieldLocation::Chat {
							choice: text.choice_position,
							field: text.field,
						},
						fresh: 0..text.text.len(),
						source: None,
					}));
					Ok(())
				};
				match &mut self.protocol {
					Protocol::Chat(protocol) => {
						let choices = protocol.observe_json(&parsed, self.max_choices, &mut classify_chat)?;
						finished.extend(
							choices
								.into_iter()
								.flat_map(|choice| FIELDS.map(|field| Key::Chat(choice, field))),
						);
					},
					Protocol::ChatTools { state, tools } => {
						let choices = state.observe_json(&parsed, self.max_choices, &mut classify_chat)?;
						if inspect_messages {
							finished.extend(
								choices
									.into_iter()
									.flat_map(|choice| FIELDS.map(|field| Key::Chat(choice, field))),
							);
						}
						let observation = tools.observe(&parsed, id)?;
						tool_dependencies = observation.positions.len();
						if let Some(mask) = &mut mask {
							// Establish one canonical event charge. Later tool overlays use exact
							// JSON-string size deltas rather than reserialize for every call.
							let canonical = bounded_json(&parsed, self.limit)?.len();
							self.json_bytes = self.json_bytes - mask.json_charge + canonical;
							if self.json_bytes > self.wire_limit {
								return Err(error("Chat tool retained JSON budget exceeded"));
							}
							mask.json_charge = canonical;
						}
					},
					Protocol::Messages(protocol) => {
						let observation = protocol.observe(&parsed, id, event_type)?;
						terminal = observation.terminal;
						for index in protocol.newly_immutable() {
							if let Some(channel) = self.channels.get_mut(&Key::Messages(*index)) {
								if let Some(guard) = channel.first_mask_hit {
									self.sequence.as_mut().expect("native sequence").observe(
										guard,
										None,
										BuiltinGuardAction::Reject,
									)?;
								}
								if let Some(pipeline) = channel.text.ordered_mask_mut() {
									pipeline.reject_masking();
								}
							}
						}
						finished.extend(observation.finished.into_iter().map(Key::Messages));
						for field in observation.fields {
							if field.source.is_empty() {
								continue;
							}
							let len = field.destination.text(&parsed).len();
							classified.push(ClassifiedWork::Text(ClassifiedField {
								key: Key::Messages(field.index),
								location: FieldLocation::Messages(field.destination),
								fresh: 0..len,
								source: Some(field.source),
							}));
						}
					},
					Protocol::GenerateContent(protocol) => {
						let observation = protocol.observe(&parsed, id, event_type)?;
						for index in protocol.newly_immutable() {
							if let Some(channel) = self.channels.get_mut(&Key::GenerateContent(*index)) {
								if let Some(guard) = channel.first_mask_hit {
									self.sequence.as_mut().expect("native sequence").observe(
										guard,
										None,
										BuiltinGuardAction::Reject,
									)?;
								}
								if let Some(pipeline) = channel.text.ordered_mask_mut() {
									pipeline.reject_masking();
								}
							}
						}
						for work in observation.work {
							match work {
								super::streaming_generate_content::Work::Finish(key) => {
									classified.push(ClassifiedWork::Finish(Key::GenerateContent(key)))
								},
								super::streaming_generate_content::Work::Text(field) => {
									if field.source.is_empty() {
										continue;
									}
									let len = field.destination.text(&parsed).len();
									classified.push(ClassifiedWork::Text(ClassifiedField {
										key: Key::GenerateContent(field.key),
										location: FieldLocation::GenerateContent(field.destination),
										fresh: 0..len,
										source: Some(field.source),
									}));
								},
							}
						}
					},
					Protocol::Responses(protocol) => {
						let (copies, is_terminal) = protocol.observe(&parsed, id, event_type)?;
						terminal = is_terminal;
						tool_dependencies = protocol.take_tool_positions().len();
						for (_, guard) in protocol.take_promotions() {
							self.sequence.as_mut().expect("native sequence").observe(
								guard,
								None,
								BuiltinGuardAction::Reject,
							)?;
						}
						if protocol.tool_ref().is_some()
							&& let Some(mask) = &mut mask
						{
							let canonical = bounded_json(&parsed, self.limit)?.len();
							self.json_bytes = self.json_bytes - mask.json_charge + canonical;
							if self.json_bytes > self.wire_limit {
								return Err(error("Responses tool retained JSON budget exceeded"));
							}
							mask.json_charge = canonical;
						}
						for native_key in protocol.newly_immutable() {
							if let Some(channel) = self.channels.get_mut(&Key::Responses(*native_key)) {
								if let Some(guard) = channel.first_mask_hit {
									self.sequence.as_mut().expect("native sequence").observe(
										guard,
										None,
										BuiltinGuardAction::Reject,
									)?;
								}
								if let Some(pipeline) = channel.text.ordered_mask_mut() {
									pipeline.reject_masking();
								}
							}
						}
						for copy in copies {
							if !inspect_messages {
								continue;
							}
							if copy.finalized {
								finished.push_back(Key::Responses(copy.key));
							}
							if copy.source.end == 0 {
								continue;
							}
							classified.push(ClassifiedWork::Text(ClassifiedField {
								key: Key::Responses(copy.key),
								location: FieldLocation::Responses {
									destination: copy.copy,
									append: copy.append,
								},
								fresh: copy.fresh,
								source: Some(copy.source),
							}));
						}
					},
				}
				let deferred_registration = matches!(self.protocol, Protocol::GenerateContent(_));
				// One reservation per classified run, bounded by the existing field/channel limits.
				let mut reserved_ends = BTreeMap::<Key, u64>::new();
				for work in classified {
					let field = match work {
						ClassifiedWork::Text(field) => field,
						ClassifiedWork::Finish(key) => {
							fields.push_back(ActiveWork::Finish(key));
							continue;
						},
					};
					let key = field.key;
					let text = &field.location.text(&parsed)[field.fresh.clone()];
					if !self.channels.contains_key(&key) && self.channels.len() >= self.max_channels {
						return Err(error("verified stream channel limit exceeded"));
					}
					if self.associations >= self.max_fields {
						return Err(error(match self.protocol {
							Protocol::Chat(_) | Protocol::ChatTools { .. } => {
								"verified Chat field association limit exceeded"
							},
							Protocol::Responses(_) => "verified Responses field association limit exceeded",
							Protocol::Messages(_) => "verified Messages field association limit exceeded",
							Protocol::GenerateContent(_) => {
								"verified GenerateContent field association limit exceeded"
							},
						}));
					}
					let suppressed = self.suppressing();
					let channel = match self.channels.entry(key) {
						std::collections::btree_map::Entry::Occupied(entry) => entry.into_mut(),
						std::collections::btree_map::Entry::Vacant(entry) => {
							let mut channel = Channel::new(self.detectors);
							if let Some(order) = &self.reject_guards {
								for (index, detector) in self.detectors.iter().enumerate() {
									if !order.needed(detector) {
										channel.text.member_mut(index).deactivate(0);
									}
								}
							}
							if let Some(ledger) = &self.sequence {
								let mut pipeline = MaskPipeline::new_sequence(self.limit, ledger.message_stages())?;
								while !pipeline.reconcile_step(ledger.revision, ledger.candidate, |guard| {
									ledger.audit_hit(guard)
								}) {}
								channel.text = ChannelState::OrderedMask(Box::new(pipeline));
							} else if let Some(ledger) = &self.mask_guards {
								channel.text = ChannelState::OrderedMask(Box::new(MaskPipeline::new_guarded(
									self.limit,
									&ledger.capability.stages,
								)?));
							} else if let Some(order) = &self.ordered_mask {
								channel.text = ChannelState::OrderedMask(Box::new(MaskPipeline::new(
									self.limit,
									order.clone(),
								)?));
							}
							entry.insert(channel)
						},
					};
					let immutable = match (key, &self.protocol) {
						(Key::Responses(key), Protocol::Responses(native)) => native.immutable(key),
						(Key::Messages(index), Protocol::Messages(native)) => native.immutable(index),
						(Key::GenerateContent(key), Protocol::GenerateContent(native)) => {
							native.immutable(&key)
						},
						_ => false,
					};
					if immutable && let Some(pipeline) = channel.text.ordered_mask_mut() {
						pipeline.reject_masking();
					}
					let start = if deferred_registration {
						*reserved_ends
							.entry(key)
							.or_insert_with(|| channel.text.observed())
					} else {
						channel.text.observed()
					};
					let end = start
						.checked_add(text.len() as u64)
						.ok_or_else(|| error("verified stream field offset overflow"))?;
					if field
						.source
						.as_ref()
						.is_some_and(|source| source.start != start || source.end != end)
					{
						return Err(error("native fresh source disagrees with scanner"));
					}
					if deferred_registration {
						reserved_ends.insert(key, end);
					}
					if !deferred_registration
						&& !text.is_empty()
						&& let Some(pipeline) = channel.text.ordered_mask_mut()
					{
						pipeline.set_limits(
							self
								.max_fields
								.saturating_sub(self.pipeline_records - channel.pipeline_records),
							self
								.max_fields
								.saturating_sub(self.edits - channel.pipeline_edits),
						);
						pipeline.register_event_field(end, id)?;
						self.pipeline_records =
							self.pipeline_records - channel.pipeline_records + pipeline.record_count();
						channel.pipeline_records = pipeline.record_count();
					}
					if let Some(mask) = &mut mask {
						if self.retained_fields >= self.max_fields {
							return Err(error("verified stream retained field limit exceeded"));
						}
						self.retained_fields += 1;
						mask.fields.push(EventField {
							key,
							location: field.location,
							fresh: field.fresh.clone(),
							source: start..end,
						});
					}
					if !suppressed {
						channel.waiters.push_back((end, id));
						self.associations += 1;
						wait_keys.push(key);
					}
					if !text.is_empty() {
						fields.push_back(ActiveWork::Text(ActiveField {
							key,
							registration_end: deferred_registration.then_some(end),
							source: FieldSource::Event(field.location),
							fresh: field.fresh,
							offset: 0,
							round_end: 0,
							detector_index: 0,
						}));
					}
				}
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
				unresolved: wait_keys.len() + tool_dependencies,
				complete: !active,
				terminal,
			},
		);
		self.last_wire_end = wire_end;
		for key in wait_keys {
			self.resolve(key);
		}
		if active {
			self.active = Some(ActiveEvent {
				tool: None,
				id: Some(id),
				value,
				fields,
				finished,
				pending_channel: None,
				finish_all: terminal,
				last_finished: None,
			});
		}
		#[cfg(test)]
		self.observe_ordered();
		Ok(())
	}

	#[cfg(test)]
	fn observe_ordered(&self) {
		if !self.uses_mask_pipeline() {
			return;
		}
		let mut snapshot = OrderedSnapshot {
			budget: self.limit,
			record_limit: self.max_fields,
			edit_limit: self.max_fields,
			reported_work_bytes: self.phone_work_bytes,
			records: self.pipeline_records,
			edits: self.edits,
			..Default::default()
		};
		for channel in self.channels.values() {
			snapshot.actual_work_bytes += channel.text.work_charge();
			if let Some(pipeline) = channel.text.ordered_mask() {
				let (scanner, queued, output, cards, phones) = pipeline.accounting();
				snapshot.scanner_bytes += scanner;
				snapshot.queued_bytes += queued;
				snapshot.final_output_bytes += output;
				snapshot.pending_cards += cards;
				snapshot.pending_phones += phones;
			}
		}
		ordered_observer::record(snapshot);
	}

	fn candidate_limit(&self) -> usize {
		if self.uses_mask_pipeline()
			|| self.detectors.len() > 1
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
		if self.uses_mask_pipeline()
			|| self.detectors.len() > 1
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

		if matches!(channel.text.member(index), ChannelState::Inactive { .. }) {
			return Ok(usize::MAX);
		}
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

	fn set_pipeline_limits(&mut self, key: Key) {
		let channel = self.channels.get_mut(&key).expect("registered channel");
		if let Some(pipeline) = channel.text.ordered_mask_mut() {
			#[cfg(test)]
			pipeline.set_allocation_context(self.pending_bytes - pipeline.retained_len(), self.limit);
			pipeline.set_limits(
				self
					.max_fields
					.saturating_sub(self.pipeline_records - channel.pipeline_records),
				self
					.max_fields
					.saturating_sub(self.edits - channel.pipeline_edits),
			);
		}
	}

	fn account_channel(&mut self, key: Key, before: usize) -> Result<(), crate::http::Error> {
		let channel = self.channels.get_mut(&key).expect("registered channel");
		if let Some(pipeline) = channel.text.ordered_mask_mut() {
			if let Some(effect) = pipeline.take_guard_effect() {
				if effect.action == BuiltinGuardAction::Mask {
					if let Key::Tool(ToolKey::Responses(native_key), _) = key {
						let Protocol::Responses(native) = &mut self.protocol else {
							unreachable!("native tool key");
						};
						let (_, tools) = native.tool_parts().expect("native tool capability");
						tools.record_mask_hit(native_key, effect.guard)?;
					}
					channel.first_mask_hit = Some(
						channel
							.first_mask_hit
							.map_or(effect.guard, |old| old.min(effect.guard)),
					);
				}
				if let Some(ledger) = &mut self.sequence {
					ledger.observe(effect.guard, effect.event, effect.action)?;
				} else if let Some(ledger) = &mut self.mask_guards {
					let evidence = ledger
						.evidence
						.get_mut(effect.guard)
						.ok_or_else(|| error("verified Chat Mask effect guard invalid"))?;
					evidence.hit = true;
					if let Some(event) = effect.event {
						evidence.first_effect_event = Some(
							evidence
								.first_effect_event
								.map_or(event, |old| old.min(event)),
						);
					}
				}
			}
			self.pipeline_records =
				self.pipeline_records - channel.pipeline_records + pipeline.record_count();
			self.edits = self.edits - channel.pipeline_edits + pipeline.edit_count();
			channel.pipeline_records = pipeline.record_count();
			channel.pipeline_edits = pipeline.edit_count();
		}
		self.pending_bytes = self
			.pending_bytes
			.checked_sub(before)
			.and_then(|bytes| bytes.checked_add(channel.text.retained_len()))
			.ok_or_else(|| error("verified Chat pending text accounting overflow"))?;
		// Releasing an earlier ready field may account another channel while the sole
		// Phone job is still pending. Preserve its workspace charge across that release.
		let work_charge = channel.text.work_charge();
		self.phone_work_bytes = self
			.phone_work_bytes
			.checked_sub(channel.work_charge)
			.and_then(|bytes| bytes.checked_add(work_charge))
			.ok_or_else(|| error("verified Chat phone workspace accounting overflow"))?;
		channel.work_charge = work_charge;
		#[cfg(test)]
		self.observe_ordered();
		Ok(())
	}

	/// One bounded semantic step. A phone row requests a yield before any other semantic work.
	pub(super) fn advance(&mut self) -> Result<Advance, crate::http::Error> {
		if self.suppressing()
			&& self.events.first_key_value().is_some_and(|(id, _)| {
				self
					.active
					.as_ref()
					.is_none_or(|active| active.id != Some(*id))
			}) {
			if let Some((_, event)) = self.events.pop_first()
				&& let Some(mask) = event.mask
			{
				self.json_bytes -= mask.json_charge;
				self.retained_fields -= mask.fields.len();
			}
			return Ok(Advance::Continue);
		}
		if self.cleanup_sequence_channel()? {
			return Ok(Advance::Continue);
		}
		if let Some(outcome) = self.drain_sequence_channel()? {
			return Ok(outcome);
		}
		if self.cleanup_reject_channel()? {
			return Ok(Advance::Continue);
		}
		let Some(mut active) = self.active.take() else {
			return Ok(Advance::Continue);
		};
		if let Some(key) = active
			.pending_channel
			.map(|p| p.key)
			.or_else(|| active.fields.front().and_then(ActiveWork::text_key))
		{
			self.set_pipeline_limits(key);
		}
		let mut outcome = Advance::Continue;
		if let Some(pending) = active.pending_channel {
			if !self.channels[&pending.key]
				.text
				.member(pending.detector_index)
				.has_pending_work()
			{
				active.pending_channel = None;
				if pending.finishing
					&& self.finish_members(
						pending.key,
						pending.detector_index + 1,
						&mut active.pending_channel,
					)? {
					return Ok(Advance::Rejected);
				}
				self.active = Some(active);
				return Ok(Advance::Continue);
			}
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
				let detector = self
					.detectors
					.iter()
					.nth(pending.detector_index)
					.expect("pending detector");
				if self.note_rejection(detector) {
					return Ok(Advance::Rejected);
				}
				active.pending_channel = pending.finishing.then_some(pending);
				self.active = Some(active);
				return Ok(if progress.evaluated_row {
					Advance::WorkYield
				} else {
					Advance::Continue
				});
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
		} else if matches!(active.fields.front(), Some(ActiveWork::Finish(_))) {
			let Some(ActiveWork::Finish(key)) = active.fields.pop_front() else {
				unreachable!()
			};
			if self.finish_channel(key, &mut active.pending_channel)? {
				return Ok(Advance::Rejected);
			}
		} else if let Some(ActiveWork::Text(field)) = active.fields.front_mut() {
			if let Some(end) = field.registration_end.take() {
				let before = self.channels[&field.key].text.retained_len();
				if let Some(pipeline) = self
					.channels
					.get_mut(&field.key)
					.expect("registered channel")
					.text
					.ordered_mask_mut()
				{
					pipeline.register_event_field(end, active.id.expect("data event"))?;
				}
				self.account_channel(field.key, before)?;
			}
			let text = match field.source {
				FieldSource::Event(location) => {
					&location.text(active.value.as_ref().expect("data event"))[field.fresh.clone()]
				},
				FieldSource::ToolLeaf(ordinal) => self.protocol.tool_leaf(ordinal)?,
			};
			let text_len = text.len();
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
				let size = if let Some(pipeline) = self.channels[&field.key].text.ordered_mask() {
					pipeline.input_len(remaining, working_limit)?
				} else if self.detectors.len() > 1 {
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
			let target = channel
				.text
				.member(field.detector_index)
				.observed()
				.checked_add(part.len() as u64)
				.ok_or_else(|| error("verified Chat detector source offset overflow"))?;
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
			if blocked && self.reject_guards.is_some() {
				channel
					.text
					.member_mut(field.detector_index)
					.deactivate(target);
			}
			if channel.text.has_pending_work() {
				active.pending_channel = Some(PendingChannel {
					key: field.key,
					finishing: false,
					detector_index: field.detector_index,
				});
			}
			self.inspected_text = true;
			self.account_channel(field.key, before)?;
			if blocked && self.note_rejection(detector) {
				return Ok(Advance::Rejected);
			}
			self.resolve(field.key);
			field.detector_index += 1;
			if field.detector_index == self.detectors.len() {
				field.detector_index = 0;
				field.offset = field.round_end;
				if field.offset == text_len {
					active.fields.pop_front();
				}
			}
		} else if matches!(
			active.fields.front(),
			Some(ActiveWork::CollectToolLeaf { .. })
		) {
			let Some(ActiveWork::CollectToolLeaf { key, ordinal, end }) = active.fields.pop_front()
			else {
				unreachable!()
			};
			self.collect_tool_leaf(key, ordinal, end)?;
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
		} else if self.advance_tool_job(&mut active)? {
			// Finish closed message channels before starting sealed tool leaves.
			// Each transition yields through the same pending-work scheduler.
		} else {
			if let Some(id) = active.id {
				let event = self.events.get_mut(&id).expect("active event");
				if let Some(mask) = &mut event.mask {
					mask.value = active.value.take();
				}
				event.complete = true;
			}
			return Ok(Advance::Continue);
		}
		self.active = Some(active);
		Ok(outcome)
	}

	/// Tool leaves reuse Text/Finish work. Only the source and atomic projection
	/// differ from an event-backed message channel.
	fn advance_tool_job(&mut self, active: &mut ActiveEvent) -> Result<bool, crate::http::Error> {
		let suppressed = self.suppressing();
		if active.tool.is_none() {
			let info = match &mut self.protocol {
				Protocol::ChatTools { tools, .. } => {
					if !tools.has_work() {
						return Ok(false);
					}
					tools.begin_next()?.map(ToolJobInfo::from)
				},
				Protocol::Responses(native) => {
					let Some((protocol, tools)) = native.tool_parts() else {
						return Ok(false);
					};
					if suppressed {
						tools.suppress();
					}
					if !tools.has_work() {
						return Ok(false);
					}
					tools.begin_next(protocol)?.map(ToolJobInfo::from)
				},
				_ => return Ok(false),
			};
			active.tool = info.map(|info| ActiveTool { info, next_leaf: 0 });
			return Ok(true);
		}
		let job = active.tool.as_mut().expect("active tool job");
		if job.next_leaf < job.info.leaf_count {
			let ordinal = job.next_leaf;
			job.next_leaf += 1;
			let len = self.protocol.tool_leaf(ordinal)?.len();
			if len == 0 {
				return Ok(true);
			}
			let key = Key::Tool(job.info.key, ordinal);
			if self.channels.len() >= self.max_channels {
				return Err(error("Chat tool scanner channel budget exceeded"));
			}
			let ledger = self.sequence.as_ref().expect("tool sequence");
			let mut pipeline = MaskPipeline::new_sequence(self.limit, ledger.tool_stages())?;
			while !pipeline.reconcile_step(ledger.revision, ledger.candidate, |guard| {
				ledger.audit_hit(guard)
			}) {}
			if job.info.signed {
				pipeline.reject_masking();
			}
			let mut channel = Channel::new(self.detectors);
			channel.text = ChannelState::OrderedMask(Box::new(pipeline));
			self.channels.insert(key, channel);
			self.set_pipeline_limits(key);
			self
				.channels
				.get_mut(&key)
				.expect("tool channel")
				.text
				.ordered_mask_mut()
				.expect("tool pipeline")
				.register_event_field(len as u64, job.info.first_event)?;
			self.account_channel(key, 0)?;
			active.fields.push_back(ActiveWork::Text(ActiveField {
				key,
				registration_end: None,
				source: FieldSource::ToolLeaf(ordinal),
				fresh: 0..len,
				offset: 0,
				round_end: 0,
				detector_index: 0,
			}));
			active.fields.push_back(ActiveWork::Finish(key));
			active.fields.push_back(ActiveWork::CollectToolLeaf {
				key,
				ordinal,
				end: len as u64,
			});
			return Ok(true);
		}
		match &mut self.protocol {
			Protocol::ChatTools { tools, .. } => {
				if suppressed {
					tools.discard_call()?;
				} else {
					let prepared = tools.prepare_call()?;
					self.apply_tool_call(active, prepared)?;
				}
			},
			Protocol::Responses(native) => {
				let (protocol, tools) = native.tool_parts().expect("native tool job");
				if suppressed {
					tools.discard_call()?;
				} else if let Some(prepared) = tools.prepare_call(protocol)? {
					self.apply_responses_tool_call(active, prepared)?;
				}
			},
			_ => unreachable!("active tool protocol"),
		}
		active.tool = None;
		Ok(true)
	}

	fn collect_tool_leaf(
		&mut self,
		key: Key,
		ordinal: usize,
		end: u64,
	) -> Result<(), crate::http::Error> {
		if !self.suppressing() {
			let output = self.channels[&key]
				.text
				.ordered_mask()
				.expect("tool pipeline")
				.field_text(end, self.protocol.tool_leaf_budget(ordinal)?)?;
			self.protocol.replace_tool_leaf(ordinal, output)?;
			let before = self.channels[&key].text.retained_len();
			self
				.channels
				.get_mut(&key)
				.expect("tool channel")
				.text
				.ordered_mask_mut()
				.expect("tool pipeline")
				.release_field(end)?;
			self.account_channel(key, before)?;
		}
		let channel = self.channels.remove(&key).expect("finished tool channel");
		debug_assert!(
			channel.finished && channel.waiters.is_empty() && !channel.text.has_pending_work()
		);
		self.pending_bytes -= channel.text.retained_len();
		self.phone_work_bytes -= channel.work_charge;
		self.pipeline_records -= channel.pipeline_records;
		self.edits -= channel.pipeline_edits + channel.edits.len();
		#[cfg(test)]
		self.observe_ordered();
		Ok(())
	}

	fn apply_tool_call(
		&mut self,
		active: &mut ActiveEvent,
		prepared: super::streaming_chat_tools::PreparedToolCall,
	) -> Result<(), crate::http::Error> {
		self.apply_tool_projection(active, ToolProjection::Chat(prepared))
	}
	fn apply_responses_tool_call(
		&mut self,
		active: &mut ActiveEvent,
		prepared: super::streaming_responses_tools::PreparedToolCall,
	) -> Result<(), crate::http::Error> {
		self.apply_tool_projection(active, ToolProjection::Responses(prepared))
	}
	// Both protocols preflight all owners, escaped sizes and dependencies before
	// changing a single event. Native snapshots reuse a full value; Chat has one.
	fn apply_tool_projection(
		&mut self,
		active: &mut ActiveEvent,
		mut prepared: ToolProjection,
	) -> Result<(), crate::http::Error> {
		use super::tool_arguments::encoded_string_len;
		if active
			.tool
			.as_ref()
			.is_none_or(|job| job.info.key != prepared.key())
		{
			return Err(error("streamed tool prepared identity mismatch"));
		}
		let mut dependencies = BTreeMap::<u64, usize>::new();
		let mut charges = BTreeMap::new();
		let full_size = prepared
			.replacement()
			.as_deref()
			.map(|text| encoded_string_len(text, self.limit))
			.transpose()?;
		let mut started = false;
		let mut last_full = None;
		for ordinal in 0..prepared.len() {
			let (id, location, replacement) = prepared.position(ordinal, &mut started)?;
			let event = self
				.events
				.get(&id)
				.ok_or_else(|| error("missing streamed tool destination"))?;
			let count = dependencies.entry(id).or_default();
			*count = count
				.checked_add(1)
				.filter(|count| *count <= event.unresolved)
				.ok_or_else(|| error("streamed tool dependency accounting invalid"))?;
			let mask = event
				.mask
				.as_ref()
				.ok_or_else(|| error("missing streamed tool JSON owner"))?;
			let value = if active.id == Some(id) {
				active.value.as_ref()
			} else {
				mask.value.as_ref()
			}
			.ok_or_else(|| error("missing streamed tool event JSON"))?;
			let original = location.text(value)?;
			if let Some(full_size) = full_size {
				let new = match replacement {
					ToolReplacement::Original => continue,
					ToolReplacement::Empty => 2,
					ToolReplacement::Full => {
						last_full = Some(ordinal);
						full_size
					},
				};
				let old = encoded_string_len(original, self.limit)?;
				// Pending message projection may shrink the same original event.
				let staging = if mask.fields.is_empty() && matches!(prepared, ToolProjection::Chat(_)) {
					self.limit
				} else {
					self
						.limit
						.checked_mul(2)
						.ok_or_else(|| error("streamed tool staging budget overflow"))?
				};
				let charge = charges.entry(id).or_insert(mask.json_charge);
				*charge = charge
					.checked_sub(old)
					.and_then(|n| n.checked_add(new))
					.filter(|n| *n <= staging)
					.ok_or_else(|| error("streamed tool escaped event budget exceeded"))?;
			}
		}
		if full_size.is_some() && last_full.is_none() {
			return Err(error("streamed tool mutation has no emission owner"));
		}
		let mut removed = 0usize;
		let mut inserted = 0usize;
		for (id, charge) in &charges {
			removed = removed
				.checked_add(
					self.events[id]
						.mask
						.as_ref()
						.expect("preflighted owner")
						.json_charge,
				)
				.ok_or_else(|| error("streamed tool retained JSON accounting overflow"))?;
			inserted = inserted
				.checked_add(*charge)
				.ok_or_else(|| error("streamed tool retained JSON accounting overflow"))?;
		}
		let total = self
			.json_bytes
			.checked_sub(removed)
			.and_then(|n| n.checked_add(inserted))
			.filter(|n| *n <= self.wire_limit)
			.ok_or_else(|| error("streamed tool retained JSON budget exceeded"))?;
		let mut started = false;
		for ordinal in 0..prepared.len() {
			let (id, location, replacement) = prepared
				.position(ordinal, &mut started)
				.expect("preflighted tool position");
			let text = if full_size.is_some() {
				match replacement {
					ToolReplacement::Original => None,
					ToolReplacement::Empty => Some(String::new()),
					ToolReplacement::Full => Some(if last_full == Some(ordinal) {
						prepared.take_replacement().expect("prepared tool value")
					} else {
						prepared
							.replacement()
							.as_ref()
							.expect("prepared tool value")
							.clone()
					}),
				}
			} else {
				None
			};
			let event = self
				.events
				.get_mut(&id)
				.expect("preflighted tool destination");
			if let Some(text) = text {
				let mask = event.mask.as_mut().expect("tool JSON owner");
				let value = if active.id == Some(id) {
					active.value.as_mut()
				} else {
					mask.value.as_mut()
				}
				.expect("tool event JSON");
				location.set(value, text);
				mask.tool_changed = true;
				mask.json_charge = charges[&id];
			}
			event.unresolved -= 1;
		}
		self.json_bytes = total;
		Ok(())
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
		self.set_pipeline_limits(key);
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
			let mut rejected = false;
			match self.action {
				VerifiedAction::Reject => {
					rejected = channel
						.text
						.member_mut(index)
						.finish_reject(budget, candidate_limit)?;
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
			if rejected {
				if self.note_rejection(detector) {
					return Ok(true);
				}
				*pending = Some(PendingChannel {
					key,
					finishing: true,
					detector_index: index,
				});
				return Ok(false);
			}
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
		if self.suppressing() {
			return;
		}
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
		if self.suppressing() {
			return Ok(None);
		}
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
				changed |= mask.tool_changed;
				let value = mask.value.as_mut().expect("completed Mask event owns JSON");
				let mut projected_bytes = 0usize;
				for field in &mask.fields {
					let original = field.location.text(value);
					let text = &original[field.fresh.clone()];
					let fresh_projection = if field.fresh.is_empty() {
						None
					} else if let Some(pipeline) = self.channels[&field.key].text.ordered_mask() {
						let output =
							pipeline.field_text(field.source.end, self.limit.saturating_sub(projected_bytes))?;
						(output != text).then_some(output)
					} else {
						project_field(
							text,
							&field.source,
							&self.channels[&field.key].edits,
							edit_positions.entry(field.key).or_default(),
							self.detectors.single().expect("Mask singleton").marker(),
							self.limit.saturating_sub(projected_bytes),
						)?
					};
					let projected = match (&mut self.protocol, field.location) {
						(
							Protocol::Responses(native),
							FieldLocation::Responses {
								destination,
								append,
							},
						) => native.project(
							super::streaming_responses::CopyView {
								destination,
								source: &field.source,
								fresh: &field.fresh,
								append,
							},
							value,
							(!field.fresh.is_empty()).then(|| fresh_projection.as_deref().unwrap_or(text)),
							self.limit.saturating_sub(projected_bytes),
						)?,
						(Protocol::Messages(native), FieldLocation::Messages(_)) => {
							if fresh_projection.is_some() {
								let Key::Messages(index) = field.key else {
									unreachable!()
								};
								native.record_projection(index)?;
							}
							fresh_projection
						},
						(Protocol::GenerateContent(native), FieldLocation::GenerateContent(_)) => {
							if fresh_projection.is_some() {
								let Key::GenerateContent(index) = field.key else {
									unreachable!()
								};
								native.record_projection(index)?;
							}
							fresh_projection
						},
						_ => fresh_projection,
					};
					if let Some(projected) = projected {
						projected_bytes = projected_bytes
							.checked_add(projected.len())
							.filter(|n| *n <= self.limit)
							.ok_or_else(|| error("verified stream projected text budget exceeded"))?;
						field.location.set(value, projected);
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
		let through_event = *ids.last().expect("nonempty prepared prefix");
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
					let before = channel.text.retained_len();
					if !field.fresh.is_empty()
						&& let Some(pipeline) = channel.text.ordered_mask_mut()
					{
						pipeline.release_field(field.source.end)?;
					}
					channel.released = field.source.end;
					channel.retire_released(&mut self.edits);
					self.account_channel(field.key, before)?;
				}
			}
		}
		Ok(Some(PreparedRelease {
			through_wire,
			through_event,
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
	use super::streaming_projection::{ProjectionFragment, visit_projected};
	let mut output = String::new();
	let changed = visit_projected(text, source, edits, edit_position, marker, |fragment| {
		let part = match fragment {
			ProjectionFragment::Original(range) => &text[range],
			ProjectionFragment::Marker(marker) => marker,
		};
		if part.len() > limit.saturating_sub(output.len()) {
			return Err(error("verified Chat projected text budget exceeded"));
		}
		output.push_str(part);
		Ok(())
	})?;
	Ok(changed.then_some(output))
}

#[cfg(test)]
mod chat_tool_tests;
#[cfg(test)]
mod component_tests;
#[cfg(test)]
mod generate_content_tests;
#[cfg(test)]
mod tool_projection_tests;

/// Actual logical ownership after each pipeline operation, across every channel.
/// Transient finite context/tail copies use the separate allocation-site observer.
#[cfg(test)]
mod ordered_observer {
	#[derive(Debug, Default)]
	pub(in crate::llm::policy) struct OrderedSnapshot {
		pub budget: usize,
		pub record_limit: usize,
		pub edit_limit: usize,
		pub scanner_bytes: usize,
		pub queued_bytes: usize,
		pub final_output_bytes: usize,
		pub records: usize,
		pub edits: usize,
		pub pending_cards: usize,
		pub pending_phones: usize,
		pub actual_work_bytes: usize,
		pub reported_work_bytes: usize,
	}
	thread_local! {
		static SNAPSHOTS: std::cell::RefCell<Option<Vec<OrderedSnapshot>>> = const { std::cell::RefCell::new(None) };
	}
	pub(in crate::llm::policy) fn start_ordered_observation() {
		SNAPSHOTS.with(|records| *records.borrow_mut() = Some(Vec::new()));
	}
	pub(in crate::llm::policy) fn take_ordered_observation() -> Vec<OrderedSnapshot> {
		SNAPSHOTS.with(|records| records.borrow_mut().take().unwrap_or_default())
	}
	pub(super) fn record(snapshot: OrderedSnapshot) {
		SNAPSHOTS.with(|records| {
			if let Some(records) = records.borrow_mut().as_mut() {
				records.push(snapshot);
			}
		});
	}
}

#[cfg(test)]
mod responses_tool_tests;
