//! Transactional reserve preflight under an externally constrained allowance.
//! This tests the real helper contract, not a reachable current-scheduler bug.

use serde_json::{Value, json};

use super::*;
use crate::llm::policy::pii::{self, Recognizer};
use crate::llm::policy::{Policy, RegexResult, RegexRules};
use crate::telemetry::metrics::GuardrailPhase;

fn owned_state(pipeline: &MaskPipeline) -> Value {
	let stages: Vec<_> = pipeline
		.stages
		.iter()
		.map(|stage| {
			let items: Vec<_> = stage
				.items
				.iter()
				.map(|item| match item {
					Item::Text(piece) => json!([
						"text",
						piece.owner,
						piece.source.start,
						piece.source.end,
						piece.bytes.to_vec()
					]),
					Item::Barrier { owner, at } => json!(["barrier", owner, at]),
				})
				.collect();
			let edits: Vec<_> = stage
				.edits
				.iter()
				.map(|edit| (edit.start, edit.end))
				.collect();
			json!({"detector":format!("{:?}",stage.detector),"observed":stage.scanner.observed(),
            "committed":stage.scanner.committed(),"retained":stage.scanner.retained_len(),
            "items":items,"feed_index":stage.feed_index,"queued_end":stage.queued_end,
            "projected":stage.projected,"edits":edits,"ended":stage.ended})
		})
		.collect();
	let fields: Vec<_> = pipeline
		.fields
		.iter()
		.map(|(owner, field)| {
			let fragments: Vec<_> = field.fragments.iter().map(|bytes| bytes.to_vec()).collect();
			json!([owner, field.complete, fragments])
		})
		.collect();
	json!({"stages":stages,"fields":fields,"input_field":pipeline.input_field,
        "observed":pipeline.observed,"committed":pipeline.committed,
        "finish_requested":pipeline.finish_requested,
        "pending":pipeline.pending.map(|pending|(pending.stage,pending.finishing)),
        "scanner_bytes":pipeline.scanner_bytes,"queued_bytes":pipeline.queued_bytes,
        "output_bytes":pipeline.output_bytes,"records":pipeline.records,"edits":pipeline.edits,
        "record_limit":pipeline.record_limit,"edit_limit":pipeline.edit_limit})
}

#[test]
fn ordered_mask_reservation_preflight_defers_without_mutation_then_real_pipeline_completes() {
	const BUDGET: usize = 384;
	const CANDIDATES: usize = BUDGET / 64;
	let mut groups = ["4000", "5000", "6000", "3000", "1000"].repeat(2);
	groups[8] = "3002";
	let text = format!("{}>", groups.join("-"));
	assert_eq!(text.len(), 50);
	let raw = pii::card_spans(&text, 0, usize::MAX).unwrap();
	assert_eq!(raw.raw.len(), 7);
	let hits = pii::CC.recognize(&text);
	assert_eq!(hits.len(), 1);
	assert_eq!((hits[0].start, hits[0].end), (25, 44));
	let rules: RegexRules = serde_json::from_value(
		json!({"action":"mask","rules":[{"builtin":"creditCard"},{"builtin":"email"}]}),
	)
	.unwrap();
	let Some(RegexResult::Mask(expected)) = Policy::apply_prompt_guard_regex_with_limit(
		&text,
		&rules,
		GuardrailPhase::Response,
		Some(BUDGET),
	)
	.unwrap() else {
		panic!("complete ordered Mask oracle must change the card")
	};
	let mut pipeline = MaskPipeline::new(
		BUDGET,
		Arc::from([StreamingBuiltin::CreditCard, StreamingBuiltin::Email]),
	)
	.unwrap();
	pipeline.register_field(text.len() as u64).unwrap();
	assert_eq!(pipeline.input_len(&text, BUDGET).unwrap(), text.len());
	pipeline.append(&text, BUDGET).unwrap();
	pii::CardScanner::reset_drain_counters();
	let mut reached = false;
	for _ in 0..500 {
		pipeline.step(BUDGET, CANDIDATES).unwrap();
		if pipeline.has_pending_card() && pipeline.can_project(0) {
			reached = true;
			break;
		}
	}
	assert!(
		reached,
		"real bounded scanner must own pending context with projectable prefix"
	);
	let (_, consumed_candidates, peak) = pii::CardScanner::drain_counters();
	assert_eq!(consumed_candidates, CANDIDATES);
	assert_eq!(peak, CANDIDATES);
	let mut produced = 0;
	let (consumed, _, _, _) = pipeline
		.visit_ready(0, |_, bytes| {
			produced += bytes.map_or(0, |bytes| bytes.len());
			Ok(())
		})
		.unwrap();
	assert_eq!(
		produced - consumed,
		8,
		"partial accepted interval expands the committed prefix"
	);
	let reserve = pipeline.stages[0].scanner.retained_len();
	let required = pipeline.retained_len() - consumed + produced + reserve;
	assert!(
		required <= BUDGET,
		"the actual admitted operation has valid original headroom"
	);
	let constrained = required - 1;
	assert!(constrained >= pipeline.retained_len());
	// Deliberately constrain only this helper invocation. The production body
	// is not claimed to reach this allowance after reserving the original copy.
	let before = owned_state(&pipeline);
	let before_counters = pii::CardScanner::drain_counters();
	assert!(!pipeline.project(0, constrained, reserve).unwrap());
	assert_eq!(
		owned_state(&pipeline),
		before,
		"no source, edits, barriers or output transferred on deferral"
	);
	assert_eq!(pii::CardScanner::drain_counters(), before_counters);
	// Retry with the original valid allowance; drain the same owned scanner,
	// project through the actual Email stage, and propagate genuine completion.
	pipeline.finish().unwrap();
	for _ in 0..1000 {
		if !pipeline.has_work() {
			break;
		}
		let progress = pipeline.step(BUDGET, CANDIDATES).unwrap();
		assert!(!progress.rejected);
		assert!(pipeline.retained_len() <= BUDGET);
	}
	assert!(!pipeline.has_work());
	assert!(pipeline.stages.iter().all(|stage| stage.ended));
	assert_eq!(
		pipeline.field_text(text.len() as u64, BUDGET).unwrap(),
		expected
	);
	assert_eq!(pii::CardScanner::drain_counters().1, raw.raw.len());
	pipeline.release_field(text.len() as u64).unwrap();
	assert_eq!(pipeline.retained_len(), 0);
	assert_eq!(pipeline.record_count(), 0);
	assert_eq!(pipeline.edit_count(), 0);
}
