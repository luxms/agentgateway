use super::*;
use crate::llm::policy::pii::{self, Recognizer};

const FORMS: [&str; 5] = [
	"123456789",
	"12345-6789",
	"123-456789",
	"123-45-6789",
	"123 45.6789",
];

fn cuts(text: &str) -> Vec<usize> {
	text
		.char_indices()
		.map(|(at, _)| at)
		.chain(std::iter::once(text.len()))
		.collect()
}

#[test]
fn incremental_verdict_and_commitment_match_complete_ssn_recognizer() {
	for number in FORMS {
		for left in [
			"", " ", "x", "9", "_", "Ж", "界", "\u{301}", "\u{203f}", "\u{200d}", "😀",
		] {
			for right in [
				"", " ", "0", "x", "_", "\u{301}", "\u{203f}", "\u{200d}", "😀",
			] {
				let full = format!("{left}{number}{right}");
				let matches = pii::SSN.recognize(&full);
				let first = matches.iter().map(|found| found.start as u64).min();
				for cut in cuts(number) {
					let mut state = FiniteCommitState::new(StreamingBuiltin::Ssn);
					let chunks = [left, &number[..cut], &number[cut..], right];
					let mut blocked = false;
					for chunk in chunks {
						if let Some(start) = first {
							assert!(
								state.committed() <= start,
								"candidate prefix committed for {full:?}"
							);
						}
						if state.append(chunk).unwrap() {
							blocked = true;
							break;
						}
						assert!(state.committed() <= state.observed());
						// At most eleven ASCII lookahead bytes, up to three UTF-8 alignment
						// bytes and the actual preceding scalar (at most four bytes).
						assert!(
							state.retained_len() <= 18,
							"unbounded SSN candidate retention"
						);
					}
					if !blocked {
						if let Some(start) = first {
							assert!(state.committed() <= start);
						}
						blocked = state.finish();
					}
					assert_eq!(
						blocked,
						!matches.is_empty(),
						"left={left:?} number={number:?} right={right:?} cut={cut}"
					);
					if !blocked {
						assert_eq!(state.committed(), full.len() as u64);
					}
				}
			}
		}
	}
}

#[test]
fn end_of_available_chunk_is_not_a_semantic_right_boundary() {
	for number in FORMS {
		let mut state = FiniteCommitState::new(StreamingBuiltin::Ssn);
		assert!(
			!state.append(number).unwrap(),
			"a match at temporary chunk end remains provisional"
		);
		assert_eq!(state.committed(), 0);
		assert!(
			state.finish(),
			"true semantic end settles the existing full-text match"
		);
		for continuation in ["0", "x", "_", "\u{301}", "\u{200d}"] {
			let mut state = FiniteCommitState::new(StreamingBuiltin::Ssn);
			assert!(!state.append(number).unwrap());
			assert!(!state.append(continuation).unwrap());
			assert!(
				!state.finish(),
				"word continuation must cancel provisional match"
			);
		}
	}
}

#[test]
fn actual_left_context_survives_compaction_at_every_scalar_boundary() {
	for context in [
		"x", "9", "_", "Ж", "界", "\u{301}", "\u{203f}", "\u{200d}", "😀", " ",
	] {
		for offset in [0, 1, 10, 11, 12, 1023, 1024, 4095, 4096, 4097] {
			let prefix = format!("{}{}", "z ".repeat(offset), context);
			let full = format!("{prefix}123-45-6789 ");
			let expected = !pii::SSN.recognize(&full).is_empty();
			let mut state = FiniteCommitState::new(StreamingBuiltin::Ssn);
			// One-scalar feeds repeatedly compact across non-ASCII predecessor positions.
			for scalar in prefix.chars() {
				assert!(!state.append(scalar.encode_utf8(&mut [0; 4])).unwrap());
			}
			let mut blocked = false;
			for scalar in "123-45-6789 ".chars() {
				if state.append(scalar.encode_utf8(&mut [0; 4])).unwrap() {
					blocked = true;
					break;
				}
			}
			if !blocked {
				blocked = state.finish();
			}
			assert_eq!(blocked, expected, "context={context:?}, offset={offset}");
		}
	}
}

#[test]
fn long_safe_input_advances_frontier_with_constant_candidate_storage() {
	let mut state = FiniteCommitState::new(StreamingBuiltin::Ssn);
	let piece = "plain text 世界 😀 ".repeat(1000);
	for _ in 0..32 {
		assert!(!state.append(&piece).unwrap());
		assert!(state.retained_len() <= 18);
		assert!(state.observed() - state.committed() <= 14);
	}
	assert!(
		state.committed() > 500_000,
		"safe output must make progressive commitments"
	);
	assert!(!state.finish());
	assert_eq!(state.committed(), state.observed());
}

fn complete_mask(text: &str) -> String {
	use crate::llm::policy::{Policy, RegexResult, RegexRules};
	let rules: RegexRules =
		serde_json::from_value(serde_json::json!({"action":"mask","rules":[{"builtin":"ssn"}]}))
			.unwrap();
	match Policy::apply_prompt_guard_regex_with_limit(
		text,
		&rules,
		crate::telemetry::metrics::GuardrailPhase::Response,
		Some(65536),
	)
	.unwrap()
	{
		Some(RegexResult::Mask(masked)) => masked,
		None => text.to_owned(),
		_ => panic!("Mask rule produced another action"),
	}
}
fn apply_source_edits(text: &str, edits: &[std::ops::Range<u64>]) -> String {
	let mut output = String::new();
	let mut offset = 0;
	for span in edits {
		let start = usize::try_from(span.start).unwrap();
		let end = usize::try_from(span.end).unwrap();
		assert!(start >= offset && end > start && end <= text.len());
		assert!(text.is_char_boundary(start) && text.is_char_boundary(end));
		output.push_str(&text[offset..start]);
		output.push_str("<SSN>");
		offset = end;
	}
	output.push_str(&text[offset..]);
	output
}

#[test]
fn mask_frontier_retains_a_finalized_span_crossing_the_conservative_cut() {
	let mut state = FiniteCommitState::new(StreamingBuiltin::Ssn);
	assert!(state.append_mask("123-45-6789 ", 64, 8).unwrap().is_empty());
	assert_eq!(
		state.committed(),
		0,
		"real right context alone does not make the crossing edit releasable"
	);
	let edits = state.append_mask("abcdefghij ", 64, 8).unwrap();
	assert_eq!(edits.len(), 1);
	assert_eq!(edits[0], 0..11);
	assert!(state.committed() >= 11);
	assert!(state.finish_mask(64, 8).unwrap().is_empty());
	let mut state = FiniteCommitState::new(StreamingBuiltin::Ssn);
	assert!(state.append_mask("123-45-6789 ", 64, 8).unwrap().is_empty());
	let edits = state.finish_mask(64, 8).unwrap();
	assert_eq!(edits.len(), 1);
	assert_eq!(edits[0], 0..11);
}

#[test]
fn mask_frontier_edits_match_complete_rule_at_every_delta_cut_and_unicode_boundary() {
	for number in FORMS {
		for left in ["", "x", "9", "_", "Ж", "\u{301}", "\u{200d}", "😀"] {
			for right in ["", "x", "0", "_", "\u{301}", "\u{200d}", " ", "😀"] {
				let full = format!("{left}{number}{right}");
				let expected = complete_mask(&full);
				for cut in cuts(number) {
					let mut state = FiniteCommitState::new(StreamingBuiltin::Ssn);
					let mut edits = Vec::new();
					for chunk in [left, &number[..cut], &number[cut..], right] {
						let fresh = state.append_mask(chunk, 128, 16).unwrap();
						assert!(fresh.iter().all(|span| span.end <= state.committed()));
						edits.extend(fresh);
					}
					edits.extend(state.finish_mask(128, 16).unwrap());
					assert_eq!(state.committed(), full.len() as u64);
					assert_eq!(
						apply_source_edits(&full, &edits),
						expected,
						"left={left:?}, number={number:?}, right={right:?}, cut={cut}"
					);
				}
			}
		}
	}
}

#[test]
fn mask_frontier_retires_original_offsets_after_many_completed_edits() {
	let chunk = "前 123-45-6789 後 ";
	let mut state = FiniteCommitState::new(StreamingBuiltin::Ssn);
	let mut edits = Vec::new();
	let mut original = String::new();
	for _ in 0..200 {
		original.push_str(chunk);
		edits.extend(state.append_mask(chunk, 256, 32).unwrap());
		assert!(state.retained_len() <= 256);
		assert!(state.committed() <= state.observed());
	}
	edits.extend(state.finish_mask(256, 32).unwrap());
	assert_eq!(
		edits.len(),
		200,
		"same-span SSN3/SSN5 matches must coalesce"
	);
	assert_eq!(
		apply_source_edits(&original, &edits),
		complete_mask(&original)
	);
}

#[test]
fn mask_candidate_quota_counts_raw_pattern_hits_before_coalescing() {
	let text = "123-45-6789 safe continuation ";
	let hits = pii::SSN.recognize(text);
	assert_eq!(
		hits.len(),
		2,
		"SSN3 and SSN5 both recognize this exact span"
	);
	assert!(hits.iter().all(|hit| hit.start == 0 && hit.end == 11));
	let mut exact = FiniteCommitState::new(StreamingBuiltin::Ssn);
	assert_eq!(
		exact.append_mask(text, 128, hits.len()).unwrap(),
		vec![0..11]
	);
	assert!(exact.finish_mask(128, hits.len()).unwrap().is_empty());
	assert_eq!(exact.committed(), text.len() as u64);
	let mut short = FiniteCommitState::new(StreamingBuiltin::Ssn);
	let error = short.append_mask(text, 128, hits.len() - 1).unwrap_err();
	assert!(
		error
			.to_string()
			.contains("finite builtin candidate span limit exceeded"),
		"{error}"
	);
	assert_eq!(
		short.committed(),
		0,
		"quota failure cannot advance the release frontier"
	);
}
