//! The shared DP is resumable without changing the complete-recognizer contract.

use std::borrow::Cow;

use super::*;

fn assert_results(results: &[RecognizerResult], base: usize, expected: &[(usize, &str)]) {
	assert_eq!(results.len(), expected.len(), "{results:?}");
	for (result, &(offset, text)) in results.iter().zip(expected) {
		assert_eq!(result.entity_type, "PHONE_NUMBER");
		assert_eq!(result.start, base + offset);
		assert_eq!(result.end, base + offset + text.len());
		assert_eq!(result.matched, text);
		let digits = text.bytes().filter(u8::is_ascii_digit).count();
		assert_eq!(result.score, 0.6_f32 + digits.min(15) as f32 / 100.0);
	}
}

fn input(text: &str, owned: bool) -> Cow<'_, str> {
	if owned {
		Cow::Owned(text.to_string())
	} else {
		Cow::Borrowed(text)
	}
}

#[test]
fn phone_rows_zero_one_and_many_have_exact_completion_boundaries() {
	let recognizer = PhoneRecognizer::new();
	for (text, rows) in [
		("", 0),
		(" \t\u{3000}", 0),
		("212-555-0100", 1),
		("+1 212 555 0100 +44 20 7946 0958", 8),
	] {
		for owned in [false, true] {
			let mut state = PhoneCandidateEvaluation::new(input(text, owned), 7);
			assert_eq!(state.is_complete(), rows == 0);
			for row in 0..rows {
				assert!(!state.is_complete());
				assert_eq!(state.resume_row(&recognizer), row + 1 == rows);
				assert_eq!(state.is_complete(), row + 1 == rows);
			}
			assert!(state.is_complete());
			assert!(
				state.resume_row(&recognizer),
				"completed resume is idempotent"
			);
			assert!(state.resume_row(&recognizer));
			assert!(state.finish().is_some());
		}
	}
}

#[test]
fn phone_rows_do_not_expose_partial_decisions_before_completion() {
	let recognizer = PhoneRecognizer::new();
	let text = "+49 30 1234 5678";
	for owned in [false, true] {
		for completed_rows in 0..=4 {
			let mut state = PhoneCandidateEvaluation::new(input(text, owned), 19);
			for _ in 0..completed_rows {
				state.resume_row(&recognizer);
			}
			let result = state.finish();
			if completed_rows < 4 {
				assert!(
					result.is_none(),
					"unfinished DP cannot return an earlier valid prefix"
				);
			} else {
				assert_results(&result.unwrap(), 19, &[(0, "+49 30 1234 5678")]);
			}
		}
	}
}

#[test]
fn phone_rows_borrowed_owned_and_arbitrary_drain_grouping_keep_fixed_results() {
	let recognizer = PhoneRecognizer::new();
	let cases: &[(&str, &[(usize, &str)])] = &[
		("", &[]),
		("212-555-0100", &[(0, "212-555-0100")]),
		("0000000+212-555-0100", &[]),
		("212-555-0100123456", &[]),
		("+49 30 1234", &[(0, "+49 30 1234")]),
		("+49 30 1234 5678", &[(0, "+49 30 1234 5678")]),
		(
			"+1 212 555 0100 +44 20 7946 0958",
			&[(0, "+1 212 555 0100"), (16, "+44 20 7946 0958")],
		),
		(
			"(212) 555-0100 (646) 555-0199.",
			&[(0, "(212) 555-0100"), (15, "(646) 555-0199")],
		),
		(
			"212-555-0100\u{3000}646-555-0199",
			&[(0, "212-555-0100"), (15, "646-555-0199")],
		),
	];
	for &(text, expected) in cases {
		for base in [0, 4, 513] {
			for owned in [false, true] {
				for grouping in [1, 2, 7, 64] {
					let mut state = PhoneCandidateEvaluation::new(input(text, owned), base);
					let mut calls = 0;
					while !state.is_complete() {
						for _ in 0..grouping {
							calls += 1;
							assert!(calls <= 64, "bounded fixed fixture must make row progress");
							if state.resume_row(&recognizer) {
								break;
							}
						}
						// This boundary is where a caller may yield; no result is consumed
						// until all rows have completed, regardless of its batch size.
					}
					assert_results(&state.finish().unwrap(), base, expected);
				}
			}
		}
	}
}

#[test]
fn phone_rows_owned_candidate_outlives_provider_source_and_preserves_unicode_base() {
	let source = "😀212-555-0100\u{3000}646-555-0199".to_string();
	let capture = CANDIDATE_RE.captures(&source).unwrap().get(2).unwrap();
	let mut state =
		PhoneCandidateEvaluation::new(Cow::Owned(capture.as_str().to_string()), capture.start());
	drop(source);
	let recognizer = PhoneRecognizer::new();
	assert!(!state.resume_row(&recognizer));
	assert!(state.resume_row(&recognizer));
	assert_results(
		&state.finish().unwrap(),
		4,
		&[(0, "212-555-0100"), (15, "646-555-0199")],
	);
}
