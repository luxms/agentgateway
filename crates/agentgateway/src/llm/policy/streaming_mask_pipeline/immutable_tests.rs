//! Effective immutable-channel actions reuse the real detector/pipeline state.
use super::*;

const B: usize = 16_384;
const CANDIDATES: usize = B / 64;

fn pipeline(stages: &[(StreamingBuiltin, usize, BuiltinGuardAction)]) -> MaskPipeline {
	let stages: Vec<_> = stages
		.iter()
		.map(|&(detector, guard, action)| VerifiedGuardStage {
			detector,
			guard,
			action,
		})
		.collect();
	MaskPipeline::new_sequence(B, &stages).unwrap()
}

fn start(pipeline: &mut MaskPipeline, text: &str) {
	pipeline.register_field(text.len() as u64).unwrap();
	pipeline.append(text, B).unwrap();
	pipeline.finish().unwrap();
}

fn next_effect(pipeline: &mut MaskPipeline) -> Option<GuardEffect> {
	for _ in 0..20_000 {
		if let Some(effect) = pipeline.take_guard_effect() {
			return Some(effect);
		}
		if !pipeline.has_work() {
			return None;
		}
		pipeline.step(B, CANDIDATES).unwrap();
	}
	panic!("bounded test pipeline did not progress")
}

#[test]
fn immutable_mask_matches_report_actual_reject_with_original_guard_identity() {
	for (detector, text) in [
		(StreamingBuiltin::Ssn, "123-45-6789>"),
		(StreamingBuiltin::CaSin, "123-456-789>"),
		(StreamingBuiltin::CreditCard, "4111-1111-1111-1111>"),
		(StreamingBuiltin::Email, "alice@example.com>"),
		(StreamingBuiltin::Phone, "+49 30 1234 5678>"),
	] {
		let mut pipeline = pipeline(&[(detector, 7, BuiltinGuardAction::Mask)]);
		pipeline.reject_masking();
		pipeline.reject_masking(); // monotone and idempotent
		start(&mut pipeline, text);
		let effect = next_effect(&mut pipeline).expect("actual detector finding");
		assert_eq!(effect.guard, 7);
		assert_eq!(effect.action, BuiltinGuardAction::Reject);
		assert_eq!(effect.event, None, "a rejection is not a prepared mask");
		assert!(pipeline.stages[0].edits.is_empty());
	}
}

#[test]
fn immutable_nonmatching_text_passes_without_inventing_a_rejection() {
	let text = "ordinary prose>";
	let mut pipeline = pipeline(&[(StreamingBuiltin::Email, 4, BuiltinGuardAction::Mask)]);
	pipeline.reject_masking();
	start(&mut pipeline, text);
	assert!(next_effect(&mut pipeline).is_none());
	assert_eq!(pipeline.field_text(text.len() as u64, B).unwrap(), text);
}

#[test]
fn immutable_conversion_preserves_existing_audit_and_reject_actions() {
	let mut pipeline = pipeline(&[
		(StreamingBuiltin::Ssn, 2, BuiltinGuardAction::Reject),
		(StreamingBuiltin::Email, 5, BuiltinGuardAction::Audit),
		(StreamingBuiltin::Email, 8, BuiltinGuardAction::Mask),
	]);
	pipeline.reject_masking();
	start(&mut pipeline, "alice@example.com>");
	let audit = next_effect(&mut pipeline).unwrap();
	assert_eq!((audit.guard, audit.action), (5, BuiltinGuardAction::Audit));
	let reject = next_effect(&mut pipeline).unwrap();
	assert_eq!(
		(reject.guard, reject.action),
		(8, BuiltinGuardAction::Reject)
	);
	assert!(pipeline.stages.iter().all(|stage| stage.edits.is_empty()));
}

#[test]
fn ordinary_mask_keeps_mask_effects_and_transformed_output() {
	let text = "alice@example.com>";
	let mut pipeline = pipeline(&[(StreamingBuiltin::Email, 3, BuiltinGuardAction::Mask)]);
	start(&mut pipeline, text);
	let mut semantic = false;
	let mut projected = false;
	while let Some(effect) = next_effect(&mut pipeline) {
		assert_eq!((effect.guard, effect.action), (3, BuiltinGuardAction::Mask));
		semantic |= effect.event.is_none();
		projected |= effect.event.is_some();
	}
	assert!(semantic && projected);
	assert_eq!(
		pipeline.field_text(text.len() as u64, B).unwrap(),
		"<EMAIL_ADDRESS>>"
	);
}

#[test]
fn immutable_conversion_keeps_pending_card_and_phone_work_until_actual_finding() {
	for (detector, text) in [
		(StreamingBuiltin::CreditCard, "4111-1111-1111-1111>"),
		(StreamingBuiltin::Phone, "+49 30 1234 5678>"),
	] {
		let mut pipeline = pipeline(&[(detector, 6, BuiltinGuardAction::Mask)]);
		start(&mut pipeline, text);
		for _ in 0..100 {
			if pipeline.pending.is_some() {
				break;
			}
			pipeline.step(B, CANDIDATES).unwrap();
			assert!(
				pipeline.take_guard_effect().is_none(),
				"convert before a semantic Mask hit"
			);
		}
		let before = pipeline
			.pending
			.expect("real scanner must retain resumable work");
		let charge = pipeline.retained_len();
		pipeline.reject_masking();
		let after = pipeline
			.pending
			.expect("conversion must not drop pending work");
		assert_eq!(
			(before.stage, before.finishing),
			(after.stage, after.finishing)
		);
		assert_eq!(pipeline.retained_len(), charge);
		let effect = next_effect(&mut pipeline).expect("pending detector must finish");
		assert_eq!(
			(effect.guard, effect.action),
			(6, BuiltinGuardAction::Reject)
		);
		assert_eq!(effect.event, None);
	}
}
