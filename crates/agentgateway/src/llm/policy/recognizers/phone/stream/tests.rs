use std::ops::Range;

use super::*;
use crate::llm::policy::pii::{self, Recognizer};

const BUDGET: usize = 262_144;

fn complete(text: &str) -> Vec<Range<u64>> {
	pii::PHONE
		.recognize(text)
		.into_iter()
		.map(|hit| hit.start as u64..hit.end as u64)
		.collect()
}

fn drain(state: &mut PhoneCommitState, reject: bool, edits: &mut Vec<Range<u64>>) -> (bool, usize) {
	let mut rows = 0;
	let mut steps = 0;
	while state.has_pending() {
		steps += 1;
		assert!(
			steps < 10_000,
			"pending candidate must make bounded progress"
		);
		let progress = state.resume(reject, BUDGET, 256).unwrap();
		rows += usize::from(progress.evaluated_row);
		edits.extend(progress.edits);
		if progress.rejected {
			return (true, rows);
		}
	}
	(false, rows)
}

fn check(text: &str, chunks: &[&str], reject: bool) {
	assert_eq!(chunks.concat(), text);
	let expected = complete(text);
	let mut state = PhoneCommitState::new();
	let mut edits = Vec::new();
	let mut rejected = false;
	for chunk in chunks {
		if rejected {
			break;
		}
		let mut remaining = *chunk;
		while !remaining.is_empty() {
			let mut take = remaining.len().min(state.input_capacity(BUDGET));
			while !remaining.is_char_boundary(take) {
				take -= 1;
			}
			assert!(take > 0, "fixture must fit the retained source budget");
			state.begin(&remaining[..take], BUDGET).unwrap();
			rejected = drain(&mut state, reject, &mut edits).0;
			remaining = &remaining[take..];
			if rejected {
				break;
			}
		}
		if !rejected {
			if reject {
				if let Some(first) = expected.first() {
					assert!(state.committed() <= first.start);
				}
			} else {
				for byte in 0..state.committed() {
					assert_eq!(
						edits.iter().any(|r| r.contains(&byte)),
						expected.iter().any(|r| r.contains(&byte)),
						"committed privacy at {byte}: {text:?}"
					);
				}
			}
		}
		assert!(state.retained_len() <= BUDGET);
	}
	if !rejected {
		state.begin_finish(BUDGET).unwrap();
		rejected = drain(&mut state, reject, &mut edits).0;
	}
	if reject {
		assert_eq!(rejected, !expected.is_empty(), "{text:?}");
	} else {
		assert!(!rejected);
		assert_eq!(
			edits, expected,
			"original regex/whole-candidate oracle: {text:?}"
		);
		assert_eq!(state.observed(), text.len() as u64);
		assert_eq!(state.committed(), text.len() as u64);
		assert!(!state.has_pending());
		assert_eq!(
			state.source.capacity(),
			0,
			"terminal scanner must release source allocation"
		);
	}
}

#[test]
fn phone_scanner_complete_oracle_at_all_scalar_cuts_and_scalar_feeds() {
	for text in [
		"212-555-0100",
		"+1 212 555 0100 +44 20 7946 0958",
		"😀212-555-0100,646-555-0199",
		"212-555-0100\u{3000}646-555-0199",
		"(212) 555-0100\n646-555-0199",
		"+49 30 1234",
		"+49 30 1234 5678",
		"212-555-0100123456",
		"0000000+212-555-0100,646-555-0199",
		"92125550100",
		"123456",
		"no phone here",
	] {
		for cut in text
			.char_indices()
			.map(|(at, _)| at)
			.chain(std::iter::once(text.len()))
		{
			for reject in [false, true] {
				check(text, &[&text[..cut], &text[cut..]], reject);
			}
		}
		let scalars: Vec<_> = text
			.char_indices()
			.map(|(at, c)| &text[at..at + c.len_utf8()])
			.collect();
		for reject in [false, true] {
			check(text, &scalars, reject);
		}
	}
}

#[test]
fn phone_scanner_raw_771_byte_capture_and_character_limit_preserve_oracle() {
	for tail in [254, 255, 256] {
		let text = format!("😀+1{};212-555-0100", "\u{3000}".repeat(tail));
		let expected = complete(&text);
		assert_eq!(expected.len(), 1);
		assert_eq!(expected[0], (7 + 3 * tail) as u64..text.len() as u64);
		let cuts = [0, 4, 5, 6, 6 + 3 * tail.min(255), 6 + 3 * tail, text.len()];
		for cut in cuts {
			for reject in [false, true] {
				check(&text, &[&text[..cut], &text[cut..]], reject);
			}
		}
		let scalars: Vec<_> = text
			.char_indices()
			.map(|(at, c)| &text[at..at + c.len_utf8()])
			.collect();
		check(&text, &scalars, false);
	}
}

#[test]
fn phone_scanner_compaction_preserves_consumed_prefix_and_real_start_context() {
	for middle in [
		"92125550100",
		"0000000+212-555-0100",
		"😀212-555-0100,646-555-0199",
		"+49 30 1234 5678",
	] {
		let text = format!("{}{}!{}", "safe!".repeat(230), middle, "safe!".repeat(230));
		let mut cuts: Vec<_> = text
			.char_indices()
			.map(|(at, _)| at)
			.filter(|at| at % 97 == 0)
			.collect();
		cuts.insert(0, 0);
		cuts.push(text.len());
		cuts.sort_unstable();
		cuts.dedup();
		let chunks: Vec<_> = cuts.windows(2).map(|w| &text[w[0]..w[1]]).collect();
		for reject in [false, true] {
			check(&text, &chunks, reject);
		}
	}
}

#[test]
fn phone_scanner_requires_complete_candidate_rows_before_publishing_matches() {
	let mut state = PhoneCommitState::new();
	state.begin("+49 30 1234 5678", BUDGET).unwrap();
	let mut edits = Vec::new();
	assert_eq!(drain(&mut state, false, &mut edits), (false, 0));
	assert!(edits.is_empty());
	assert_eq!(state.committed(), 0);
	state.begin_finish(BUDGET).unwrap();
	let mut rows = 0;
	while state.has_pending() {
		let progress = state.resume(false, BUDGET, 256).unwrap();
		rows += usize::from(progress.evaluated_row);
		if rows < 4 {
			assert!(progress.edits.is_empty());
			assert_eq!(state.committed(), 0);
		}
		edits.extend(progress.edits);
	}
	assert_eq!(rows, 4);
	assert_eq!(edits.len(), 1);
	assert_eq!(edits[0], 0..16);
}

#[test]
fn phone_scanner_source_and_separate_workspace_caps_are_checked_and_retired() {
	let text = "+49 30 1234 5678";
	let budget = text.len();
	let mut state = PhoneCommitState::new();
	state.begin(text, budget).unwrap();
	let mut edits = Vec::new();
	drain(&mut state, false, &mut edits);
	assert_eq!(state.retained_len(), budget);
	assert_eq!(state.input_capacity(budget), 0);
	assert!(
		state
			.begin("!", budget)
			.unwrap_err()
			.to_string()
			.contains("source budget")
	);
	state.begin_finish(budget).unwrap();
	let prepared = state.resume(false, budget, 1).unwrap();
	assert!(!prepared.evaluated_row);
	assert!(prepared.edits.is_empty());
	let charged = state.work_charge();
	assert_eq!(
		charged,
		pii::PhoneCandidateEvaluation::owned_charge(text).unwrap()
	);
	assert!(
		charged > budget,
		"workspace is separately bounded, not hidden in the source quota"
	);
	assert!(charged <= pii::MAX_PHONE_WORK_BYTES);
	while state.has_pending() {
		let progress = state.resume(false, budget, 1).unwrap();
		edits.extend(progress.edits);
		assert!(state.work_charge() <= pii::MAX_PHONE_WORK_BYTES);
	}
	assert_eq!(edits.len(), 1);
	assert_eq!(edits[0], 0..16);
	assert_eq!(state.work_charge(), 0);
	assert_eq!(state.retained_len(), 0);
	assert_eq!(state.committed(), text.len() as u64);
	assert!(pii::PhoneCandidateEvaluation::owned_charge(&"1".repeat(258)).is_none());
	assert!(pii::PhoneCandidateEvaluation::owned_charge(&"😀".repeat(257)).is_none());
}

#[test]
fn phone_scanner_genuine_edit_quota_and_offset_errors_fail_explicitly() {
	let mut state = PhoneCommitState::new();
	state.observed = u64::MAX;
	assert!(
		state
			.begin("a", BUDGET)
			.unwrap_err()
			.to_string()
			.contains("offset overflow")
	);
	assert_eq!(state.retained_len(), 0);
	let mut state = PhoneCommitState::new();
	state.begin("212-555-0100", BUDGET).unwrap();
	let mut ignored = Vec::new();
	drain(&mut state, false, &mut ignored);
	state.begin_finish(BUDGET).unwrap();
	let mut attempts = 0;
	let error = loop {
		attempts += 1;
		assert!(attempts < 10, "quota failure must terminate promptly");
		match state.resume(false, BUDGET, 0) {
			Ok(progress) => assert!(progress.edits.is_empty()),
			Err(error) => break error,
		}
	};
	assert!(error.to_string().contains("candidate edit limit"));
	assert_eq!(state.committed(), 0);
	let mut state = PhoneCommitState::new();
	state.begin("212-555-0100", BUDGET).unwrap();
	drain(&mut state, false, &mut ignored);
	state.begin_finish(BUDGET).unwrap();
	state.resume(false, BUDGET, 1).unwrap();
	state.candidate.as_mut().unwrap().source_start = u64::MAX;
	let error = match state.resume(false, BUDGET, 1) {
		Err(error) => error,
		Ok(_) => panic!("absolute result arithmetic must be checked"),
	};
	assert!(error.to_string().contains("offset overflow"));
}

#[test]
fn phone_scanner_long_safe_and_invalid_runs_retire_context_without_restarting_raw_matches() {
	for chunk in ["safe!", "0000000+212-555-0100!"] {
		let text = chunk.repeat(600);
		assert!(complete(&text).is_empty());
		let mut state = PhoneCommitState::new();
		let mut edits = Vec::new();
		for part in text.as_bytes().chunks(256) {
			state
				.begin(std::str::from_utf8(part).unwrap(), 2048)
				.unwrap();
			while state.has_pending() {
				let progress = state.resume(false, 2048, 256).unwrap();
				assert!(!progress.rejected);
				edits.extend(progress.edits);
			}
			assert!(state.retained_len() <= 1030);
			assert_eq!(state.work_charge(), 0);
		}
		state.begin_finish(2048).unwrap();
		while state.has_pending() {
			edits.extend(state.resume(false, 2048, 256).unwrap().edits);
		}
		assert!(edits.is_empty());
		assert_eq!(state.committed(), text.len() as u64);
		assert_eq!(state.retained_len(), 0);
		assert_eq!(state.work_charge(), 0);
	}
}

#[test]
fn phone_scanner_two_result_quota_is_atomic_at_the_exact_limit() {
	let text = "212-555-0100 646-555-0199";
	let expected = complete(text);
	assert_eq!(expected.len(), 2);
	assert_eq!(expected[0], 0..12);
	assert_eq!(expected[1], 13..25);
	for limit in [1, 2] {
		let mut state = PhoneCommitState::new();
		state.begin(text, text.len()).unwrap();
		let mut edits = Vec::new();
		assert_eq!(drain(&mut state, false, &mut edits), (false, 0));
		assert!(edits.is_empty());
		state.begin_finish(text.len()).unwrap();
		let mut failed = false;
		let mut steps = 0;
		while state.has_pending() {
			steps += 1;
			assert!(steps < 10, "bounded two-row candidate must finish or fail");
			match state.resume(false, text.len(), limit) {
				Ok(progress) => {
					assert!(!progress.rejected);
					edits.extend(progress.edits);
				},
				Err(error) => {
					assert!(error.to_string().contains("candidate edit limit"));
					assert!(
						edits.is_empty(),
						"quota failure cannot publish the first of two matches"
					);
					assert_eq!(state.committed(), 0);
					failed = true;
					break;
				},
			}
		}
		assert_eq!(failed, limit == 1);
		if limit == 2 {
			assert_eq!(edits, expected);
			assert_eq!(state.committed(), text.len() as u64);
			assert_eq!(state.work_charge(), 0);
			assert_eq!(state.source.capacity(), 0);
		}
	}
}
