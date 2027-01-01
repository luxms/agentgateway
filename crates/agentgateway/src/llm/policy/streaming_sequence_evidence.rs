//! Configured-order evidence shared by HTTP streams and Realtime responses.
//! Transport owners decide completion and mark only fully prepared output.
use std::sync::Arc;

use super::BuiltinGuardAction;
use crate::telemetry::metrics::GuardrailAction;

#[derive(Default)]
struct Effect {
	hit: bool,
	first_event: Option<u64>,
}

pub(super) struct SequenceEvidence {
	actions: Arc<[BuiltinGuardAction]>,
	effects: Vec<Effect>,
	prepared_through: Option<u64>,
	candidate: Option<usize>,
	first_reject: Option<usize>,
	masks_may_reject: bool,
	revision: u64,
}
impl SequenceEvidence {
	// The owning inspector charges action descriptors/evidence before construction.
	pub(super) fn new(actions: Arc<[BuiltinGuardAction]>) -> Self {
		Self {
			effects: (0..actions.len()).map(|_| Effect::default()).collect(),
			first_reject: actions
				.iter()
				.position(|a| *a == BuiltinGuardAction::Reject),
			actions,
			prepared_through: None,
			candidate: None,
			masks_may_reject: false,
			revision: 0,
		}
	}
	/// Native signed/immutable fields can turn a configured Mask into a Reject.
	/// Configure this before accepting any effect.
	pub(super) fn masks_may_reject(&mut self) {
		self.masks_may_reject = true;
		self.first_reject = self
			.actions
			.iter()
			.position(|a| *a != BuiltinGuardAction::Audit);
	}
	pub(super) fn observe(
		&mut self,
		guard: usize,
		event: Option<u64>,
		action: BuiltinGuardAction,
	) -> Result<bool, crate::http::Error> {
		let effect = self.effects.get_mut(guard).ok_or_else(|| {
			crate::http::Error::new(std::io::Error::other(
				"verified streaming guard effect invalid",
			))
		})?;
		let first = !effect.hit;
		effect.hit = true;
		if let Some(event) = event {
			effect.first_event = Some(effect.first_event.map_or(event, |old| old.min(event)));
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
			self.revision = self.revision.checked_add(1).ok_or_else(|| {
				crate::http::Error::new(std::io::Error::other(
					"verified streaming guard revision overflow",
				))
			})?;
		}
		Ok(changed)
	}
	pub(super) fn candidate(&self) -> Option<usize> {
		self.candidate
	}
	pub(super) fn revision(&self) -> u64 {
		self.revision
	}
	pub(super) fn audit_hit(&self, guard: usize) -> bool {
		self.actions[guard] == BuiltinGuardAction::Audit && self.effects[guard].hit
	}
	pub(super) fn mark_prepared(&mut self, event: u64) {
		self.prepared_through = Some(self.prepared_through.map_or(event, |old| old.max(event)));
	}
	pub(super) fn winner(&self, completed: bool) -> Option<usize> {
		let candidate = self.candidate?;
		self.actions[..candidate]
			.iter()
			.enumerate()
			.all(|(index, action)| {
				completed
					|| (self.effects[index].hit
						&& if self.masks_may_reject {
							*action == BuiltinGuardAction::Audit
						} else {
							*action != BuiltinGuardAction::Reject
						})
			})
			.then_some(candidate)
	}
	pub(super) fn outcome(&self, index: usize, completed: bool) -> Option<GuardrailAction> {
		if self.candidate.is_some_and(|candidate| index > candidate) {
			return None;
		}
		let effect = &self.effects[index];
		let action = if self.candidate == Some(index) {
			BuiltinGuardAction::Reject
		} else {
			self.actions[index]
		};
		if completed {
			return Some(if !effect.hit {
				GuardrailAction::Allow
			} else {
				match action {
					BuiltinGuardAction::Mask => GuardrailAction::Mask,
					BuiltinGuardAction::Audit => GuardrailAction::Audit,
					BuiltinGuardAction::Reject => GuardrailAction::Reject,
				}
			});
		}
		if self.first_reject.is_some_and(|first| {
			index > first
				|| (index == first
					&& (!self.masks_may_reject || self.actions[index] != BuiltinGuardAction::Mask))
		}) {
			return None;
		}
		match action {
			BuiltinGuardAction::Audit if effect.hit => Some(GuardrailAction::Audit),
			BuiltinGuardAction::Mask
				if effect.first_event.is_some_and(|event| {
					self
						.prepared_through
						.is_some_and(|through| event <= through)
				}) =>
			{
				Some(GuardrailAction::Mask)
			},
			_ => None,
		}
	}
}

#[cfg(test)]
mod tests {
	use BuiltinGuardAction::{Audit, Mask, Reject};

	use super::*;

	#[test]
	fn later_rejection_waits_for_earlier_future_evidence() {
		let mut ledger = SequenceEvidence::new([Reject, Reject].into());
		ledger.observe(1, None, Reject).unwrap();
		assert_eq!(ledger.winner(false), None);
		ledger.observe(0, None, Reject).unwrap();
		assert_eq!(ledger.winner(false), Some(0));
		assert_eq!(ledger.outcome(1, true), None);
		assert_eq!(ledger.outcome(0, true), Some(GuardrailAction::Reject));
	}
	#[test]
	fn immutable_mask_waits_but_stable_mask_and_audit_can_settle() {
		for immutable in [false, true] {
			let mut ledger = SequenceEvidence::new([Mask, Audit, Reject].into());
			if immutable {
				ledger.masks_may_reject();
			}
			ledger.observe(2, None, Reject).unwrap();
			ledger.observe(0, Some(7), Mask).unwrap();
			ledger.observe(1, None, Audit).unwrap();
			assert_eq!(ledger.winner(false), (!immutable).then_some(2));
			assert_eq!(ledger.winner(true), Some(2));
			assert_eq!(ledger.outcome(0, false), None);
			ledger.mark_prepared(7);
			assert_eq!(ledger.outcome(0, false), Some(GuardrailAction::Mask));
			assert_eq!(
				ledger.outcome(1, false),
				(!immutable).then_some(GuardrailAction::Audit)
			);
		}
	}
	#[test]
	fn abort_never_invents_allow_or_unprepared_mask() {
		let mut ledger = SequenceEvidence::new([Audit, Mask, Reject, Audit].into());
		assert_eq!(ledger.outcome(0, false), None);
		ledger.observe(0, None, Audit).unwrap();
		ledger.observe(1, Some(9), Mask).unwrap();
		ledger.observe(3, None, Audit).unwrap();
		ledger.mark_prepared(8);
		assert_eq!(ledger.outcome(0, false), Some(GuardrailAction::Audit));
		assert_eq!(ledger.outcome(1, false), None);
		assert_eq!(ledger.outcome(2, false), None);
		assert_eq!(ledger.outcome(3, false), None);
		ledger.mark_prepared(9);
		assert_eq!(ledger.outcome(1, false), Some(GuardrailAction::Mask));
	}
}
