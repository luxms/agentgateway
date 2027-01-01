use std::ops::Range;

use super::*;
use crate::llm::policy::pii::Recognizer;

const BUDGET: usize = 65_536;
const MARKERS: [&str; 5] = [
	"<SSN>",
	"<CA_SIN>",
	"<CREDIT_CARD>",
	"<PHONE_NUMBER>",
	"<EMAIL_ADDRESS>",
];
fn complete(text: &str) -> Vec<Range<u64>> {
	PHONE
		.recognize(text)
		.into_iter()
		.map(|hit| hit.start as u64..hit.end as u64)
		.collect()
}
fn drain(state: &mut PhoneCommitState, edits: &mut Vec<Range<u64>>) -> usize {
	let mut rows = 0;
	let mut steps = 0;
	while state.has_pending() {
		steps += 1;
		assert!(steps < 2000);
		let progress = state.resume(false, BUDGET, 256).unwrap();
		assert!(!progress.rejected);
		rows += usize::from(progress.evaluated_row);
		edits.extend(progress.edits);
	}
	rows
}
fn check(text: &str, parts: &[&str]) {
	let expected = complete(text);
	let mut state = PhoneCommitState::new();
	let mut edits = Vec::new();
	for part in parts {
		state.begin(part, BUDGET).unwrap();
		drain(&mut state, &mut edits);
		if part.ends_with('>') {
			assert_eq!(
				state.committed(),
				state.observed(),
				"actual delimiter must release its settled prefix"
			);
		}
		for byte in 0..state.committed() {
			assert_eq!(
				edits.iter().any(|r| r.contains(&byte)),
				expected.iter().any(|r| r.contains(&byte)),
				"committed phone coverage at{byte}: {text:?}"
			);
		}
	}
	state.begin_finish(BUDGET).unwrap();
	drain(&mut state, &mut edits);
	assert_eq!(edits, expected, "{text:?}");
	assert_eq!(state.committed(), text.len() as u64);
	assert_eq!(state.retained_len(), 0);
	assert_eq!(state.work_charge(), 0);
}

#[test]
fn phone_actual_markers_consumed_prefix_and_later_words_match_oracle_at_all_cuts() {
	for marker in MARKERS {
		for text in [
			marker.to_owned(),
			format!("{marker}212-555-0100>"),
			format!("212-555-0100>{marker}+49 30 1234 5678>"),
			format!("😀{marker}0000000+212-555-0100>646-555-0199>"),
			format!("{marker}212-555-0100123456>"),
		] {
			for cut in text
				.char_indices()
				.map(|(at, _)| at)
				.chain(std::iter::once(text.len()))
			{
				check(&text, &[&text[..cut], &text[cut..]]);
			}
			let parts: Vec<_> = text
				.char_indices()
				.map(|(at, c)| &text[at..at + c.len_utf8()])
				.collect();
			check(&text, &parts);
		}
	}
}

#[test]
fn phone_candidate_starting_on_released_delimiter_waits_for_real_closure() {
	let marker = "<PHONE_NUMBER>";
	let mut state = PhoneCommitState::new();
	let mut edits = Vec::new();
	state.begin(marker, BUDGET).unwrap();
	assert_eq!(drain(&mut state, &mut edits), 0);
	assert_eq!(state.committed(), marker.len() as u64);
	for part in ["212-555-", "0100"] {
		state.begin(part, BUDGET).unwrap();
		assert_eq!(drain(&mut state, &mut edits), 0);
		assert!(edits.is_empty());
		assert_eq!(state.committed(), marker.len() as u64);
	}
	state.begin(">", BUDGET).unwrap();
	assert_eq!(drain(&mut state, &mut edits), 1);
	assert_eq!(edits.len(), 1);
	assert_eq!(edits[0], marker.len() as u64..(marker.len() + 12) as u64);
	assert_eq!(state.committed(), state.observed());
	state.begin("646-555-0199>", BUDGET).unwrap();
	assert_eq!(drain(&mut state, &mut edits), 1);
	assert_eq!(edits, complete("<PHONE_NUMBER>212-555-0100>646-555-0199>"));
}

#[test]
fn phone_delta_end_does_not_finalize_a_candidate_that_later_words_or_digits_change() {
	for (prefix, suffix) in [(">212-555-0100", "123456>"), (">+49 30 1234", " 5678>")] {
		let mut state = PhoneCommitState::new();
		let mut edits = Vec::new();
		state.begin(prefix, BUDGET).unwrap();
		assert_eq!(drain(&mut state, &mut edits), 0);
		assert!(edits.is_empty());
		assert_eq!(state.committed(), 1);
		state.begin(suffix, BUDGET).unwrap();
		drain(&mut state, &mut edits);
		assert_eq!(edits, complete(&format!("{prefix}{suffix}")));
		assert_eq!(state.committed(), state.observed());
	}
}

#[test]
fn phone_repeated_marker_compaction_keeps_true_raw_prefix_and_never_invents_start_anchor() {
	let prefix = "😀<PHONE_NUMBER>".repeat(90);
	for tail in [
		"212-555-0100>",
		"92125550100>",
		"0000000+212-555-0100>646-555-0199>",
	] {
		let text = format!("{prefix}{tail}");
		let mut parts: Vec<_> = prefix
			.char_indices()
			.map(|(at, c)| &prefix[at..at + c.len_utf8()])
			.collect();
		parts.push(tail);
		check(&text, &parts);
	}
}
