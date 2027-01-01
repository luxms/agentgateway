//! Concrete Realtime facade over the shared ordered detector pipeline.
//! Transport identities, wire copies and response completion stay with the WS owner.

use std::collections::BTreeMap;
use std::ops::Bound::{Excluded, Unbounded};

use super::streaming_mask_pipeline::MaskPipeline;
use super::streaming_sequence_evidence::SequenceEvidence;
use super::{ResponseGuard, StreamingGuardrailOutcome, VerifiedBuiltinSequence};
use crate::cel::RequestSnapshot;
use crate::proxy::httpproxy::PolicyClient;
use crate::telemetry::log::GuardrailLog;
use crate::telemetry::metrics::GuardrailPhase;

pub(crate) type ChannelKey = (usize, usize);

#[derive(Clone, Copy)]
pub(crate) struct Limits {
	pub bytes: usize,
	pub records: usize,
	pub edits: usize,
	pub metadata: usize,
}
#[derive(Clone, Copy, Default)]
pub(crate) struct Charges {
	pub bytes: usize,
	pub records: usize,
	pub edits: usize,
	pub workspace: usize,
	pub metadata: usize,
}
pub(crate) struct Progress {
	pub worked: bool,
	pub evaluated_row: bool,
}
fn error(message: &'static str) -> crate::http::Error {
	crate::http::Error::new(std::io::Error::other(message))
}
fn charge(pipeline: &MaskPipeline) -> Charges {
	Charges {
		bytes: pipeline.retained_len(),
		records: pipeline.record_count(),
		edits: pipeline.edit_count(),
		workspace: pipeline.work_charge(),
		metadata: 0,
	}
}

pub(crate) struct RealtimeSequence {
	capability: VerifiedBuiltinSequence,
	evidence: SequenceEvidence,
	channels: BTreeMap<ChannelKey, MaskPipeline>,
	charges: Charges,
	limit: usize,
	cleanup: bool,
	cleanup_current: Option<ChannelKey>,
	cleanup_after: Option<ChannelKey>,
	active: Option<ChannelKey>,
	reported: bool,
}
impl RealtimeSequence {
	pub(crate) fn new(
		capability: &VerifiedBuiltinSequence,
		limit: usize,
	) -> Result<Self, crate::http::Error> {
		let metadata = capability
			.actions
			.len()
			.checked_add(capability.stages.len())
			.and_then(|n| n.checked_mul(96))
			.filter(|n| *n <= limit)
			.ok_or_else(|| error("Realtime sequence metadata budget exceeded"))?;
		let guard_metadata = capability.actions.len() * 96;
		debug_assert!(guard_metadata <= metadata);
		Ok(Self {
			capability: capability.clone(),
			evidence: SequenceEvidence::new(capability.actions.clone()),
			channels: BTreeMap::new(),
			charges: Charges {
				metadata: guard_metadata,
				..Charges::default()
			},
			limit,
			cleanup: false,
			cleanup_current: None,
			cleanup_after: None,
			active: None,
			reported: false,
		})
	}
	#[cfg(test)]
	pub(crate) fn has_pending_card(&self) -> bool {
		self.channels.values().any(MaskPipeline::has_pending_card)
	}
	pub(crate) fn charges(&self) -> Charges {
		self.charges
	}
	pub(crate) fn suppressing(&self) -> bool {
		self.evidence.candidate().is_some()
	}
	pub(crate) fn winner(&self, completed: bool) -> Option<usize> {
		self.evidence.winner(completed)
	}
	pub(crate) fn mark_prepared(&mut self, event: u64) {
		self.evidence.mark_prepared(event);
	}
	pub(crate) fn committed(&self, key: ChannelKey) -> u64 {
		self.channels.get(&key).map_or(0, MaskPipeline::committed)
	}
	pub(crate) fn observed(&self, key: ChannelKey) -> u64 {
		self.channels.get(&key).map_or(0, MaskPipeline::observed)
	}

	fn limits(&mut self, key: ChannelKey, limits: Limits) -> Result<usize, crate::http::Error> {
		let pipeline = self
			.channels
			.get_mut(&key)
			.ok_or_else(|| error("Realtime pipeline channel missing"))?;
		let current = charge(pipeline);
		pipeline.set_limits(
			limits
				.records
				.saturating_sub(self.charges.records - current.records),
			limits
				.edits
				.saturating_sub(self.charges.edits - current.edits),
		);
		let others = self.charges.bytes - current.bytes;
		#[cfg(all(test, agw_all_builtin_recognizers))]
		pipeline.set_allocation_context(others, self.limit);
		Ok(limits.bytes.saturating_sub(others))
	}
	fn account(&mut self, key: ChannelKey, before: Charges) -> Result<(), crate::http::Error> {
		let pipeline = self.channels.get_mut(&key).expect("channel");
		let after = charge(pipeline);
		for (total, old, new) in [
			(&mut self.charges.bytes, before.bytes, after.bytes),
			(&mut self.charges.records, before.records, after.records),
			(&mut self.charges.edits, before.edits, after.edits),
			(
				&mut self.charges.workspace,
				before.workspace,
				after.workspace,
			),
		] {
			*total = total
				.checked_sub(old)
				.and_then(|n| n.checked_add(new))
				.ok_or_else(|| error("Realtime pipeline accounting overflow"))?;
		}
		if let Some(effect) = pipeline.take_guard_effect()
			&& self
				.evidence
				.observe(effect.guard, effect.event, effect.action)?
		{
			self.cleanup = true;
			self.cleanup_current = None;
			self.cleanup_after = None;
		}
		Ok(())
	}
	pub(crate) async fn register_field(
		&mut self,
		key: ChannelKey,
		end: u64,
		event: u64,
		limits: Limits,
	) -> Result<(), crate::http::Error> {
		if !self.channels.contains_key(&key) {
			let metadata = self
				.charges
				.metadata
				.checked_add(
					self
						.capability
						.stages
						.len()
						.checked_mul(96)
						.ok_or_else(|| error("Realtime sequence metadata budget exceeded"))?,
				)
				.filter(|n| *n <= limits.metadata)
				.ok_or_else(|| error("Realtime sequence metadata budget exceeded"))?;
			let mut pipeline = MaskPipeline::new_sequence(self.limit, &self.capability.stages)?;
			let mut steps = 0;
			while !pipeline.reconcile_step(
				self.evidence.revision(),
				self.evidence.candidate(),
				|guard| self.evidence.audit_hit(guard),
			) {
				steps += 1;
				if steps == 32 {
					tokio::task::yield_now().await;
					steps = 0;
				}
			}
			self.channels.insert(key, pipeline);
			self.charges.metadata = metadata;
		}
		self.limits(key, limits)?;
		let before = charge(&self.channels[&key]);
		self
			.channels
			.get_mut(&key)
			.expect("channel")
			.register_event_field(end, event)?;
		self.account(key, before)
	}
	pub(crate) fn input_len(
		&mut self,
		key: ChannelKey,
		text: &str,
		limits: Limits,
	) -> Result<usize, crate::http::Error> {
		let budget = self.limits(key, limits)?;
		self.channels[&key].input_len(text, budget)
	}
	pub(crate) fn append(
		&mut self,
		key: ChannelKey,
		text: &str,
		limits: Limits,
	) -> Result<(), crate::http::Error> {
		let budget = self.limits(key, limits)?;
		let before = charge(&self.channels[&key]);
		self
			.channels
			.get_mut(&key)
			.expect("channel")
			.append(text, budget)?;
		self.active = Some(key);
		self.account(key, before)
	}
	pub(crate) fn finish_channel(&mut self, key: ChannelKey) -> Result<(), crate::http::Error> {
		if let Some(pipeline) = self.channels.get_mut(&key) {
			pipeline.finish()?;
			self.active = Some(key);
		}
		Ok(())
	}
	/// One shared pipeline step, or one channel reconciliation step. The WS owner
	/// yields after a real Phone row and after its ordinary bounded work quantum.
	pub(crate) fn advance(&mut self, limits: Limits) -> Result<Progress, crate::http::Error> {
		if self.cleanup {
			let key = self.cleanup_current.or_else(|| match self.cleanup_after {
				Some(after) => self
					.channels
					.range((Excluded(after), Unbounded))
					.next()
					.map(|(key, _)| *key),
				None => self.channels.first_key_value().map(|(key, _)| *key),
			});
			if let Some(key) = key {
				self.cleanup_current = Some(key);
				let before = charge(&self.channels[&key]);
				if self
					.channels
					.get_mut(&key)
					.expect("channel")
					.reconcile_step(
						self.evidence.revision(),
						self.evidence.candidate(),
						|guard| self.evidence.audit_hit(guard),
					) {
					self.cleanup_after = Some(key);
					self.cleanup_current = None;
				}
				self.account(key, before)?;
				return Ok(Progress {
					worked: true,
					evaluated_row: false,
				});
			}
			self.cleanup = false;
		}
		let key = self
			.active
			.filter(|key| self.channels[key].has_work())
			.or_else(|| {
				self
					.channels
					.iter()
					.find(|(_, p)| p.has_work())
					.map(|(key, _)| *key)
			});
		let Some(key) = key else {
			self.active = None;
			return Ok(Progress {
				worked: false,
				evaluated_row: false,
			});
		};
		self.active = Some(key);
		let budget = self.limits(key, limits)?;
		let before = charge(&self.channels[&key]);
		let progress = self
			.channels
			.get_mut(&key)
			.expect("channel")
			.step(budget, (self.limit / 64).max(1))?;
		self.account(key, before)?;
		Ok(Progress {
			worked: true,
			evaluated_row: progress.evaluated_row,
		})
	}
	pub(crate) fn field_text(
		&self,
		key: ChannelKey,
		end: u64,
		limit: usize,
	) -> Result<String, crate::http::Error> {
		self
			.channels
			.get(&key)
			.ok_or_else(|| error("Realtime pipeline channel missing"))?
			.field_text(end, limit)
	}
	pub(crate) fn release_field(
		&mut self,
		key: ChannelKey,
		end: u64,
	) -> Result<(), crate::http::Error> {
		let before = charge(&self.channels[&key]);
		self
			.channels
			.get_mut(&key)
			.expect("channel")
			.release_field(end)?;
		self.account(key, before)
	}
	pub(crate) fn report(
		&mut self,
		guards: &[ResponseGuard],
		client: &PolicyClient,
		original: Option<&RequestSnapshot>,
		log: &GuardrailLog,
		completed: bool,
	) -> Option<StreamingGuardrailOutcome> {
		if self.reported {
			return None;
		}
		self.reported = true;
		let scope_log = GuardrailLog::default();
		for (index, guard) in guards.iter().enumerate() {
			if let Some(action) = self.evidence.outcome(index, completed) {
				super::record_guardrail(
					Some(&scope_log),
					GuardrailPhase::Response,
					guard.kind.name(),
					action,
					None,
				);
				super::Policy::record_guardrail_trip(client, GuardrailPhase::Response, action);
			}
		}
		super::merge_most_severe_guardrails(log, scope_log);
		self.rejection(guards, original, completed)
	}
	pub(crate) fn rejection(
		&self,
		guards: &[ResponseGuard],
		original: Option<&RequestSnapshot>,
		completed: bool,
	) -> Option<StreamingGuardrailOutcome> {
		self.evidence.winner(completed).map(|winner| {
			let guard = &guards[winner];
			StreamingGuardrailOutcome::Blocked(
				guard
					.rejection
					.render_body(
						GuardrailPhase::Response,
						guard.kind.name(),
						None,
						super::webhook::EvaluationContext::response(original, None),
					)
					.unwrap_or_else(|| guard.rejection.body.clone()),
			)
		})
	}
}

/// Realtime Mask currently admits plain metadata only. These known extensions
/// cannot be preserved beside rewritten text; their opaque contents are not decoded.
pub(crate) fn immutable_metadata(value: &serde_json::Value) -> bool {
	let Some(object) = value.as_object() else {
		return false;
	};
	if super::chat_events::SIGNATURES.iter().any(|key| {
		object
			.get(*key)
			.is_some_and(super::chat_events::nonempty_signature)
	}) {
		return true;
	}
	if ["encrypted_content", "encryptedContent", "encrypted"]
		.iter()
		.any(|key| {
			object
				.get(*key)
				.is_some_and(super::chat_events::nonempty_signature)
		}) {
		return true;
	}
	if [
		"annotations",
		"citations",
		"logprobs",
		"logprobsResult",
		"logprobs_result",
	]
	.iter()
	.any(|key| {
		object
			.get(*key)
			.is_some_and(|value| !value.is_null() && !value.as_array().is_some_and(Vec::is_empty))
	}) {
		return true;
	}
	// Known extension envelopes, not user text or opaque function/audio payloads.
	["extra_content", "extraContent", "google"]
		.iter()
		.any(|key| object.get(*key).is_some_and(immutable_metadata))
}

/// Maximum replacement marker among the closed admitted detector set. A raw copy
/// can consist of only the first byte of a later-completed match, so complete-copy
/// amplification uses this maximum rather than a detector's minimum match width.
pub(crate) fn max_marker_len() -> usize {
	use super::StreamingBuiltin::{CaSin, CreditCard, Email, Phone, Ssn};
	[Ssn, CaSin, CreditCard, Email, Phone]
		.into_iter()
		.map(|detector| detector.marker().len())
		.max()
		.expect("nonempty closed detector set")
}

#[cfg(test)]
pub(crate) fn phone_evaluated_rows() -> usize {
	super::pii::phone_evaluated_rows()
}

#[cfg(test)]
mod tests {
	use serde_json::json;

	use super::super::PromptGuard;
	use super::*;

	fn capability(rules: serde_json::Value) -> VerifiedBuiltinSequence {
		let guard: PromptGuard = serde_json::from_value(json!({"response":rules})).unwrap();
		VerifiedBuiltinSequence::from_guards(&guard.response).unwrap()
	}
	fn limits(bytes: usize) -> Limits {
		Limits {
			bytes,
			records: (bytes / 64).max(1),
			edits: (bytes / 64).max(1),
			metadata: bytes,
		}
	}
	fn drain(sequence: &mut RealtimeSequence, budget: usize) {
		for _ in 0..10000 {
			if !sequence.advance(limits(budget)).unwrap().worked {
				return;
			}
		}
		panic!("pipeline failed to quiesce");
	}
	async fn feed(
		sequence: &mut RealtimeSequence,
		key: ChannelKey,
		text: &str,
		event: u64,
		budget: usize,
	) {
		let end = sequence.observed(key) + text.len() as u64;
		sequence
			.register_field(key, end, event, limits(budget))
			.await
			.unwrap();
		let mut offset = 0;
		while offset < text.len() {
			let n = sequence
				.input_len(key, &text[offset..], limits(budget))
				.unwrap();
			sequence
				.append(key, &text[offset..offset + n], limits(budget))
				.unwrap();
			offset += n;
			drain(sequence, budget);
		}
	}
	#[test]
	fn realtime_forward_marker_bound_tracks_all_admitted_replacements() {
		use super::super::StreamingBuiltin::{CaSin, CreditCard, Email, Phone, Ssn};
		let markers = [Ssn, CaSin, CreditCard, Email, Phone].map(|detector| detector.marker());
		assert_eq!(
			max_marker_len(),
			markers.iter().map(|marker| marker.len()).max().unwrap()
		);
		assert_eq!(max_marker_len(), 15);
		for marker in markers {
			assert!(marker.starts_with('<') && marker.ends_with('>'));
			assert!(!marker.contains('@') && !marker.bytes().any(|byte| byte.is_ascii_digit()));
		}
	}
	#[test]
	fn realtime_mask_metadata_uses_existing_signature_absence_rules() {
		for key in super::super::chat_events::SIGNATURES
			.into_iter()
			.chain(["encrypted_content", "encryptedContent"])
		{
			for absent in [serde_json::Value::Null, json!("")] {
				assert!(!immutable_metadata(&json!({key:absent})), "{key}");
			}
			for present in [json!("sig"), json!(false), json!(0), json!([]), json!({})] {
				assert!(immutable_metadata(&json!({key:present})), "{key}");
			}
		}
		for absent in [serde_json::Value::Null, json!([])] {
			assert!(!immutable_metadata(&json!({"annotations":absent})));
		}
		for unsupported in [json!([{}]), json!(""), json!({}), json!(0)] {
			assert!(immutable_metadata(&json!({"annotations":unsupported})));
		}
		assert!(immutable_metadata(
			&json!({"extra_content":{"google":{"thought_signature":"sig"}}})
		));
		assert!(!immutable_metadata(
			&json!({"text":"signature: alice@example.com","function":{"arguments":{"signature":"user payload"}}})
		));
	}
	#[tokio::test]
	async fn realtime_facade_checks_metadata_before_channel_allocation() {
		let cap = capability(json!([{"regex":{"action":"mask","rules":[{"builtin":"email"}]}}]));
		assert!(RealtimeSequence::new(&cap, 191).is_err());
		let mut sequence = RealtimeSequence::new(&cap, 192).unwrap();
		sequence
			.register_field((0, 0), 1, 0, limits(192))
			.await
			.unwrap();
		assert_eq!(sequence.charges().metadata, 192);
		assert!(
			sequence
				.register_field((1, 0), 1, 1, limits(192))
				.await
				.is_err()
		);
		assert_eq!(sequence.channels.len(), 1);
	}
	#[tokio::test]
	async fn realtime_facade_uses_shared_order_and_retains_marker_ownership() {
		let cap = capability(
			json!([{"regex":{"action":"mask","rules":[{"builtin":"email"}]}},{"regex":{"action":"reject","rules":[{"builtin":"ssn"}]}}]),
		);
		let mut sequence = RealtimeSequence::new(&cap, 8192).unwrap();
		feed(&mut sequence, (0, 0), "alice@", 3, 8192).await;
		assert_eq!(sequence.committed((0, 0)), 0);
		feed(&mut sequence, (0, 0), "example.com>", 4, 8192).await;
		sequence.finish_channel((0, 0)).unwrap();
		drain(&mut sequence, 8192);
		assert_eq!(
			sequence.field_text((0, 0), 6, 8192).unwrap(),
			"<EMAIL_ADDRESS>"
		);
		assert_eq!(sequence.field_text((0, 0), 18, 8192).unwrap(), ">");
		assert_eq!(sequence.winner(true), None);
		assert!(sequence.evidence.outcome(0, false).is_none());
		sequence.mark_prepared(3);
		assert_eq!(
			sequence.evidence.outcome(0, false),
			Some(crate::telemetry::metrics::GuardrailAction::Mask)
		);
		sequence.release_field((0, 0), 6).unwrap();
		sequence.release_field((0, 0), 18).unwrap();
		assert_eq!(sequence.charges().bytes, 0);
		assert_eq!(sequence.charges().workspace, 0);
	}
}
