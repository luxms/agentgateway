use std::ops::Range;

use super::*;
use crate::llm::policy::pii::Recognizer;
use crate::llm::policy::{Builtin, Policy, RegexResult, RegexRules};
use crate::telemetry::metrics::GuardrailPhase;

const MARKERS: [&str; 5] = [
	"<SSN>",
	"<CA_SIN>",
	"<CREDIT_CARD>",
	"<PHONE_NUMBER>",
	"<EMAIL_ADDRESS>",
];
fn oracle(detector: FiniteBuiltin, text: &str) -> String {
	let builtin = match detector {
		FiniteBuiltin::Ssn => Builtin::Ssn,
		FiniteBuiltin::CaSin => Builtin::CaSin,
		FiniteBuiltin::CreditCard => Builtin::CreditCard,
	};
	let rules: RegexRules =
		serde_json::from_value(serde_json::json!({"action":"mask","rules":[{"builtin":builtin}]}))
			.unwrap();
	match Policy::apply_prompt_guard_regex_with_limit(
		text,
		&rules,
		GuardrailPhase::Response,
		Some(1_048_576),
	)
	.unwrap()
	{
		Some(RegexResult::Mask(masked)) => masked,
		None => text.to_owned(),
		_ => panic!("unexpected Mask oracle result"),
	}
}
fn project(text: &str, mut edits: Vec<Range<u64>>, marker: &str) -> String {
	edits.sort_by_key(|edit| (edit.start, edit.end));
	let mut merged: Vec<Range<u64>> = Vec::new();
	for edit in edits {
		if let Some(last) = merged.last_mut()
			&& edit.start < last.end
		{
			last.end = last.end.max(edit.end);
		} else {
			merged.push(edit);
		}
	}
	let mut output = String::new();
	let mut at = 0;
	for edit in merged {
		output.push_str(&text[at..edit.start as usize]);
		output.push_str(marker);
		at = edit.end as usize;
	}
	output.push_str(&text[at..]);
	output
}
fn check(detector: FiniteBuiltin, text: &str, parts: &[&str]) {
	let marker = match detector {
		FiniteBuiltin::Ssn => "<SSN>",
		FiniteBuiltin::CaSin => "<CA_SIN>",
		FiniteBuiltin::CreditCard => "<CREDIT_CARD>",
	};
	let expected = oracle(detector, text);
	let mut state = FiniteCommitState::new(detector);
	let mut edits = Vec::new();
	for part in parts {
		edits.extend(state.append_mask(part, 16_384, 256).unwrap());
		if part.ends_with('>') {
			assert_eq!(
				state.committed(),
				state.observed(),
				"actual delimiter must settle its preceding source"
			);
		}
	}
	edits.extend(state.finish_mask(16_384, 256).unwrap());
	assert_eq!(
		project(text, edits, marker),
		expected,
		"{detector:?}: {text:?}"
	);
}

#[test]
fn finite_actual_markers_and_delimited_numbers_match_complete_oracle_at_every_scalar_cut() {
	for (detector, number) in [
		(FiniteBuiltin::Ssn, "000-00-0000"),
		(FiniteBuiltin::CaSin, "000-000-000"),
		(FiniteBuiltin::CreditCard, "4111111111111111"),
	] {
		for marker in MARKERS {
			for text in [
				marker.to_owned(),
				format!("{number}>{marker}{number}>"),
				format!("Ж{number}>{marker}{number}x>"),
				format!("😀{marker}{number}>"),
			] {
				for cut in text
					.char_indices()
					.map(|(at, _)| at)
					.chain(std::iter::once(text.len()))
				{
					check(detector, &text, &[&text[..cut], &text[cut..]]);
				}
				let parts: Vec<_> = text
					.char_indices()
					.map(|(at, c)| &text[at..at + c.len_utf8()])
					.collect();
				check(detector, &text, &parts);
			}
		}
	}
}

#[test]
fn finite_plain_delta_end_is_not_a_delimiter_and_word_continuation_remains_original() {
	for (detector, number) in [
		(FiniteBuiltin::Ssn, "000-00-0000"),
		(FiniteBuiltin::CaSin, "000-000-000"),
		(FiniteBuiltin::CreditCard, "4111111111111111"),
	] {
		let mut reject = FiniteCommitState::new(detector);
		assert!(!reject.append_reject(number, 4096, 64).unwrap());
		assert_eq!(reject.committed(), 0);
		assert!(
			reject.append_reject(">", 4096, 64).unwrap(),
			"real delimiter finalizes a valid number"
		);
		let mut mask = FiniteCommitState::new(detector);
		assert!(mask.append_mask(number, 4096, 64).unwrap().is_empty());
		assert_eq!(mask.committed(), 0);
		let suffix = if detector == FiniteBuiltin::CreditCard {
			"1>"
		} else {
			"x>"
		};
		let text = format!("{number}{suffix}");
		let mut edits = mask.append_mask(suffix, 4096, 64).unwrap();
		edits.extend(mask.finish_mask(4096, 64).unwrap());
		assert_eq!(oracle(detector, &text), text);
		assert!(edits.is_empty());
	}
}

#[test]
fn card_delimiters_preserve_invalid_raw_suppression_overlap_components_and_burst_limits() {
	for prefix in [
		"4000 4000 4000 4000 4008",
		"4999-4111-1111-1111-1111",
		"4001 5000 0000 0000 0009",
		"4111-1111-1111-1111 4111-1111-1111-1111 ",
	] {
		let text = format!("{prefix}>4111111111111111>");
		for cut in text
			.char_indices()
			.map(|(at, _)| at)
			.chain(std::iter::once(text.len()))
		{
			check(
				FiniteBuiltin::CreditCard,
				&text,
				&[&text[..cut], &text[cut..]],
			);
		}
	}
	assert!(pii::CC.recognize("4000 4000 4000 4000 4008").is_empty());
	let text = "4111111111111111>4111111111111111>";
	let mut state = FiniteCommitState::new(FiniteBuiltin::CreditCard);
	assert!(
		state.append_mask(text, 4096, 1).is_err(),
		"two disjoint results cannot evade one-result quota through delimiter substeps"
	);
	let mut state = FiniteCommitState::new(FiniteBuiltin::CreditCard);
	let edits = state.append_mask(text, 4096, 64).unwrap();
	assert_eq!(state.committed(), text.len() as u64);
	assert_eq!(
		project(text, edits, "<CREDIT_CARD>"),
		"<CREDIT_CARD>><CREDIT_CARD>>"
	);
}
