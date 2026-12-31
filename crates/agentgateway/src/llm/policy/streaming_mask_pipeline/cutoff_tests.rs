//! Scope filtering can leave no local stages while earlier guards still run elsewhere.
use super::*;

const B: usize = 16_384;
const K: usize = B / 64;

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

fn reconcile(pipeline: &mut MaskPipeline, cutoff: usize) {
	for _ in 0..128 {
		if pipeline.reconcile_step(1, Some(cutoff), |_| false) {
			return;
		}
	}
	panic!("bounded reconciliation did not finish");
}

fn assert_empty_sink(pipeline: &MaskPipeline) {
	assert!(pipeline.discarding);
	assert!(pipeline.stages.is_empty());
	assert!(pipeline.fields.is_empty());
	assert!(pipeline.pending.is_none());
	assert_eq!(pipeline.retained_len(), 0);
	assert_eq!(pipeline.record_count(), 0);
	assert_eq!(pipeline.edit_count(), 0);
	assert_eq!(pipeline.work_charge(), 0);
	assert!(!pipeline.has_work());
}

#[test]
fn cutoff_empty_stage_sink_preserves_initial_empty_rejection_and_bounded_progress() {
	assert!(MaskPipeline::new_sequence(B, &[]).is_err());
	let mut pipeline = pipeline(&[(StreamingBuiltin::Email, 4, BuiltinGuardAction::Mask)]);
	reconcile(&mut pipeline, 4);
	assert_empty_sink(&pipeline);
	pipeline.set_limits(0, 0);
	let source = "😀x".repeat(3000);
	pipeline
		.register_event_field(source.len() as u64, 91)
		.unwrap();
	let mut offset = 0;
	while offset < source.len() {
		let amount = pipeline.input_len(&source[offset..], 0).unwrap();
		assert!(amount > 0 && amount <= 4096);
		assert!(source.is_char_boundary(offset + amount));
		pipeline
			.append(&source[offset..offset + amount], 0)
			.unwrap();
		offset += amount;
		assert_eq!(pipeline.observed(), offset as u64);
		assert_eq!(pipeline.committed(), offset as u64);
		assert_empty_sink(&pipeline);
		assert!(pipeline.take_guard_effect().is_none());
	}
	assert!(pipeline.input_field.is_none());
	pipeline.finish().unwrap();
	assert!(pipeline.finish_requested);
	let step = pipeline.step(0, 0).unwrap();
	assert!(!step.evaluated_row && !step.rejected && step.edits.is_empty());
	assert!(
		pipeline
			.register_event_field(pipeline.observed() + 1, 92)
			.is_err()
	);
	assert!(pipeline.take_guard_effect().is_none());
}

#[test]
fn cutoff_empty_sink_finishes_an_already_partially_admitted_owner() {
	let mut pipeline = pipeline(&[(StreamingBuiltin::Email, 3, BuiltinGuardAction::Mask)]);
	pipeline.register_event_field(10, 77).unwrap();
	pipeline.append("abc", B).unwrap();
	pipeline.step(B, K).unwrap();
	assert_eq!(pipeline.observed(), 3);
	assert!(pipeline.retained_len() > 0);
	reconcile(&mut pipeline, 3);
	assert_empty_sink(&pipeline);
	assert_eq!(pipeline.input_field, Some(10));
	assert_eq!(pipeline.committed(), 3);
	assert!(pipeline.finish().is_err());
	assert!(pipeline.register_event_field(11, 78).is_err());
	assert_eq!(pipeline.input_len("1234567", 0).unwrap(), 7);
	pipeline.append("1234567", 0).unwrap();
	assert_eq!(pipeline.committed(), 10);
	assert!(pipeline.input_field.is_none());
	pipeline.register_event_field(11, 78).unwrap();
	pipeline.append(">", 0).unwrap();
	pipeline.finish().unwrap();
	assert_empty_sink(&pipeline);
	assert_eq!((pipeline.observed(), pipeline.committed()), (11, 11));
	assert!(pipeline.take_guard_effect().is_none());
}

#[test]
fn cutoff_empty_sink_cancels_actual_card_and_phone_owned_work() {
	for (detector, text) in [
		(StreamingBuiltin::CreditCard, "4111-1111-1111-1111>"),
		(StreamingBuiltin::Phone, "+49 30 1234 5678>"),
	] {
		let mut pipeline = pipeline(&[(detector, 6, BuiltinGuardAction::Mask)]);
		pipeline
			.register_event_field(text.len() as u64, 22)
			.unwrap();
		pipeline.append(text, B).unwrap();
		let mut owned = false;
		for _ in 0..100 {
			if pipeline.pending.is_some()
				&& (detector == StreamingBuiltin::CreditCard || pipeline.work_charge() > 0)
			{
				owned = true;
				break;
			}
			let progress = pipeline.step(B, K).unwrap();
			assert!(
				!progress.evaluated_row,
				"cancel Phone before the first actual row"
			);
			assert!(pipeline.take_guard_effect().is_none());
		}
		assert!(
			owned,
			"real scanner must retain its pending context/workspace"
		);
		assert!(pipeline.retained_len() > 0);
		let rows = super::super::pii::phone_evaluated_rows();
		reconcile(&mut pipeline, 6);
		assert_empty_sink(&pipeline);
		assert_eq!(pipeline.committed(), text.len() as u64);
		pipeline
			.register_event_field(text.len() as u64 + 5, 23)
			.unwrap();
		pipeline.append("tail>", 0).unwrap();
		pipeline.finish().unwrap();
		let progress = pipeline.step(0, 0).unwrap();
		assert!(!progress.evaluated_row && !progress.rejected);
		assert_eq!(super::super::pii::phone_evaluated_rows(), rows);
		assert!(pipeline.take_guard_effect().is_none());
		assert_empty_sink(&pipeline);
	}
}

#[test]
fn cutoff_keeps_pending_work_of_an_earlier_surviving_stage() {
	let text = "1 1 1 1>";
	let mut pipeline = pipeline(&[
		(StreamingBuiltin::Phone, 1, BuiltinGuardAction::Audit),
		(StreamingBuiltin::Email, 5, BuiltinGuardAction::Mask),
	]);
	pipeline.register_event_field(text.len() as u64, 8).unwrap();
	pipeline.append(text, B).unwrap();
	pipeline.finish().unwrap();
	for _ in 0..100 {
		if pipeline.work_charge() > 0 {
			break;
		}
		pipeline.step(B, K).unwrap();
		assert!(pipeline.take_guard_effect().is_none());
	}
	let charge = pipeline.work_charge();
	assert!(charge > 0);
	let pending = pipeline.pending.expect("actual Phone pending job");
	reconcile(&mut pipeline, 5);
	assert_eq!(pipeline.stages.len(), 1);
	assert_eq!(pipeline.work_charge(), charge);
	assert_eq!(pipeline.pending.unwrap().stage, pending.stage);
	let mut rows = 0;
	for _ in 0..1000 {
		if !pipeline.has_work() {
			break;
		}
		let before = super::super::pii::phone_evaluated_rows();
		let progress = pipeline.step(B, K).unwrap();
		let actual = super::super::pii::phone_evaluated_rows() - before;
		assert!(actual <= 1);
		assert_eq!(usize::from(progress.evaluated_row), actual);
		rows += actual;
		assert!(pipeline.take_guard_effect().is_none());
	}
	assert_eq!(rows, 4);
	assert!(!pipeline.has_work());
	assert_eq!(pipeline.work_charge(), 0);
	assert_eq!(pipeline.retained_len(), 0);
	assert_eq!(pipeline.committed(), text.len() as u64);
}

#[test]
fn cutoff_drops_old_output_owners_without_fabricating_new_mask_evidence() {
	let text = "a@b.c>";
	let mut pipeline = pipeline(&[(StreamingBuiltin::Email, 7, BuiltinGuardAction::Mask)]);
	pipeline
		.register_event_field(text.len() as u64, 123)
		.unwrap();
	pipeline.append(text, B).unwrap();
	pipeline.finish().unwrap();
	let mut semantic = false;
	let mut prepared = false;
	for _ in 0..1000 {
		if !pipeline.has_work() {
			break;
		}
		pipeline.step(B, K).unwrap();
		if let Some(effect) = pipeline.take_guard_effect() {
			assert_eq!((effect.guard, effect.action), (7, BuiltinGuardAction::Mask));
			semantic |= effect.event.is_none();
			prepared |= effect.event == Some(123);
		}
	}
	assert!(semantic && prepared);
	assert_eq!(
		pipeline.field_text(text.len() as u64, B).unwrap(),
		"<EMAIL_ADDRESS>>"
	);
	reconcile(&mut pipeline, 7);
	assert_empty_sink(&pipeline);
	assert_eq!(pipeline.committed(), text.len() as u64);
	assert!(pipeline.field_text(text.len() as u64, B).is_err());
	assert!(pipeline.take_guard_effect().is_none());
	pipeline.step(0, 0).unwrap();
	assert!(pipeline.take_guard_effect().is_none());
}

#[test]
fn cutoff_empty_sink_checks_owner_quantum_and_offset_before_advancing() {
	let mut pipeline = pipeline(&[(StreamingBuiltin::Ssn, 2, BuiltinGuardAction::Reject)]);
	reconcile(&mut pipeline, 2);
	let boundary = format!("{}😀", "x".repeat(4095));
	assert_eq!(pipeline.input_len(&boundary, 0).unwrap(), 4095);
	assert!(pipeline.input_len("", 0).is_err());
	pipeline.register_event_field(1, 1).unwrap();
	assert!(pipeline.append("ab", 0).is_err());
	assert!(pipeline.append(&"x".repeat(4097), 0).is_err());
	assert_eq!((pipeline.observed(), pipeline.committed()), (0, 0));
	pipeline.observed = u64::MAX - 1;
	pipeline.committed = u64::MAX - 1;
	pipeline.input_field = Some(u64::MAX);
	assert!(pipeline.append("é", 0).is_err());
	assert_eq!(
		(pipeline.observed(), pipeline.committed()),
		(u64::MAX - 1, u64::MAX - 1)
	);
	pipeline.append("x", 0).unwrap();
	pipeline.finish().unwrap();
	assert_eq!(
		(pipeline.observed(), pipeline.committed()),
		(u64::MAX, u64::MAX)
	);
	assert_empty_sink(&pipeline);
}
