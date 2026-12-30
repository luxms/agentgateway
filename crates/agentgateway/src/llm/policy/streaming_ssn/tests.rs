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
					let mut state = SsnCommitState::default();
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
		let mut state = SsnCommitState::default();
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
			let mut state = SsnCommitState::default();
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
			let mut state = SsnCommitState::default();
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
	let mut state = SsnCommitState::default();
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
