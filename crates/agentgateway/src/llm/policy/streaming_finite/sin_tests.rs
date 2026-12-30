use super::*;
use crate::llm::policy::pii::{self, Recognizer};
use crate::llm::policy::{Builtin, Policy, RegexResult, RegexRules};
use crate::telemetry::metrics::GuardrailPhase;

const FORMS: [&str; 7] = [
	"123456789",
	"123-456-789",
	"123 456 789",
	"123-456 789",
	"123 456-789",
	"000000000",
	"000-000-000",
];
fn complete_mask(text: &str) -> String {
	let rules: RegexRules = serde_json::from_value(
		serde_json::json!({"action":"mask","rules":[{"builtin":Builtin::CaSin}]}),
	)
	.unwrap();
	match Policy::apply_prompt_guard_regex_with_limit(
		text,
		&rules,
		GuardrailPhase::Response,
		Some(65536),
	)
	.unwrap()
	{
		Some(RegexResult::Mask(masked)) => masked,
		None => text.to_owned(),
		_ => panic!("unexpected single Mask rule result"),
	}
}
fn project(text: &str, edits: &[std::ops::Range<u64>]) -> String {
	let mut output = String::new();
	let mut previous = 0;
	for range in edits {
		let (start, end) = (range.start as usize, range.end as usize);
		assert!(start >= previous && end > start && end <= text.len());
		output.push_str(&text[previous..start]);
		output.push_str("<CA_SIN>");
		previous = end;
	}
	output.push_str(&text[previous..]);
	output
}

#[test]
fn sin_frontier_matches_current_recognizer_and_mask_rule_at_all_delta_and_unicode_boundaries() {
	// 123456789 fails the SIN checksum; current recognition deliberately has no validator.
	for number in FORMS {
		assert!(!pii::CA_SIN.recognize(number).is_empty());
		for left in ["", " ", "x", "9", "_", "Ж", "\u{301}", "\u{200d}", "😀"] {
			for right in ["", " ", "x", "0", "_", "\u{301}", "\u{200d}", "😀"] {
				let text = format!("{left}{number}{right}");
				let found = pii::CA_SIN.recognize(&text);
				let first = found.iter().map(|hit| hit.start as u64).min();
				for cut in 0..=number.len() {
					let mut reject = FiniteCommitState::new(StreamingBuiltin::CaSin);
					let mut mask = FiniteCommitState::new(StreamingBuiltin::CaSin);
					let mut blocked = false;
					let mut edits = Vec::new();
					for chunk in [left, &number[..cut], &number[cut..], right] {
						if !blocked {
							if let Some(first) = first {
								assert!(reject.committed() <= first);
							}
							blocked = reject.append(chunk).unwrap();
						}
						edits.extend(mask.append_mask(chunk, 128, 16).unwrap());
						assert!(edits.iter().all(|edit| edit.end <= mask.committed()));
						assert!(mask.retained_len() <= 32);
					}
					blocked |= reject.finish();
					edits.extend(mask.finish_mask(128, 16).unwrap());
					assert_eq!(blocked, !found.is_empty(), "{text:?} split {cut}");
					assert_eq!(
						project(&text, &edits),
						complete_mask(&text),
						"{text:?} split {cut}"
					);
					assert_eq!(mask.committed(), text.len() as u64);
				}
			}
		}
	}
}

#[test]
fn sin_temporary_end_and_true_completion_have_different_boundary_meanings() {
	for number in FORMS {
		for suffix in ["x", "0", "_", "\u{301}"] {
			let mut reject = FiniteCommitState::new(StreamingBuiltin::CaSin);
			assert!(!reject.append(number).unwrap());
			assert_eq!(reject.committed(), 0);
			assert!(!reject.append(suffix).unwrap());
			assert!(!reject.finish());
			let mut mask = FiniteCommitState::new(StreamingBuiltin::CaSin);
			assert!(mask.append_mask(number, 128, 16).unwrap().is_empty());
			assert!(mask.append_mask(suffix, 128, 16).unwrap().is_empty());
			assert!(mask.finish_mask(128, 16).unwrap().is_empty());
		}
		let mut reject = FiniteCommitState::new(StreamingBuiltin::CaSin);
		assert!(!reject.append(number).unwrap());
		assert!(reject.finish());
		let mut mask = FiniteCommitState::new(StreamingBuiltin::CaSin);
		assert!(mask.append_mask(number, 128, 16).unwrap().is_empty());
		let edits = mask.finish_mask(128, 16).unwrap();
		assert_eq!(edits.len(), 1);
		assert_eq!(edits[0], 0..number.len() as u64);
	}
}

#[test]
fn sin_frontier_retires_offsets_and_retains_actual_unicode_context() {
	let text = "safe Ж123-456-789; 123 456-789 😀 ".repeat(200);
	let mut mask = FiniteCommitState::new(StreamingBuiltin::CaSin);
	let mut edits = Vec::new();
	for scalar in text.chars() {
		let mut bytes = [0; 4];
		edits.extend(
			mask
				.append_mask(scalar.encode_utf8(&mut bytes), 128, 16)
				.unwrap(),
		);
		assert!(mask.retained_len() <= 32);
	}
	edits.extend(mask.finish_mask(128, 16).unwrap());
	assert_eq!(edits.len(), 200);
	assert_eq!(project(&text, &edits), complete_mask(&text));
	assert_eq!(mask.committed(), text.len() as u64);
}

#[test]
fn sin_is_selected_explicitly_and_honors_exact_candidate_quotas() {
	for (detector, text, expected) in [
		(StreamingBuiltin::CaSin, "123-456-789", true),
		(StreamingBuiltin::Ssn, "123-456-789", false),
		(StreamingBuiltin::CaSin, "123-45-6789", false),
		(StreamingBuiltin::Ssn, "123-45-6789", true),
	] {
		let mut state = FiniteCommitState::new(detector);
		assert!(!state.append(text).unwrap());
		assert_eq!(state.finish(), expected);
	}
	let text = "123-456-789 safe continuation ";
	assert_eq!(pii::CA_SIN.recognize(text).len(), 1);
	let mut exact = FiniteCommitState::new(StreamingBuiltin::CaSin);
	let edits = exact.append_mask(text, 128, 1).unwrap();
	assert_eq!(edits.len(), 1);
	assert_eq!(edits[0], 0..11);
	let mut short = FiniteCommitState::new(StreamingBuiltin::CaSin);
	assert!(
		short
			.append_mask(text, 128, 0)
			.unwrap_err()
			.to_string()
			.contains("candidate span limit")
	);
	assert_eq!(short.committed(), 0);
	let mut constrained = FiniteCommitState::new(StreamingBuiltin::CaSin);
	assert!(
		constrained
			.append_mask("123-456-789", 4, 16)
			.unwrap_err()
			.to_string()
			.contains("candidate text budget")
	);
}

#[test]
fn sin_overlapping_apparent_candidates_keep_complete_regex_nonoverlap_semantics() {
	for (suffix, masked) in [
		("123-456-789-012-345", "<CA_SIN>-012-345"),
		("123-456-789-012-345-678", "<CA_SIN>-<CA_SIN>"),
		("123 456 789 012 345", "<CA_SIN> 012 345"),
	] {
		assert_eq!(complete_mask(suffix), masked);
		for prefix in [String::new(), "safe 😀 ".repeat(20)] {
			let text = format!("{prefix}{suffix}");
			for cut in 0..=suffix.len() {
				let mut state = FiniteCommitState::new(StreamingBuiltin::CaSin);
				let mut edits = Vec::new();
				for part in [prefix.as_str(), &suffix[..cut], &suffix[cut..]] {
					edits.extend(state.append_mask(part, 128, 16).unwrap());
				}
				edits.extend(state.finish_mask(128, 16).unwrap());
				assert_eq!(
					project(&text, &edits),
					complete_mask(&text),
					"cut {cut}: {text:?}"
				);
			}
			for width in 1..=23 {
				let mut state = FiniteCommitState::new(StreamingBuiltin::CaSin);
				let mut edits = Vec::new();
				edits.extend(state.append_mask(&prefix, 128, 16).unwrap());
				for part in suffix.as_bytes().chunks(width) {
					edits.extend(
						state
							.append_mask(std::str::from_utf8(part).unwrap(), 128, 16)
							.unwrap(),
					);
				}
				edits.extend(state.finish_mask(128, 16).unwrap());
				assert_eq!(
					project(&text, &edits),
					complete_mask(&text),
					"width {width}: {text:?}"
				);
			}
		}
	}
}
