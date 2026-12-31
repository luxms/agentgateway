use super::*;
use crate::llm::policy::pii::{self, Recognizer};
use crate::llm::policy::{Builtin, Policy, RegexResult, RegexRules};
use crate::telemetry::metrics::GuardrailPhase;

fn state() -> FiniteCommitState {
	FiniteCommitState::new(StreamingBuiltin::CreditCard)
}
fn complete_mask(text: &str) -> String {
	let rules: RegexRules = serde_json::from_value(
		serde_json::json!({"action":"mask","rules":[{"builtin":Builtin::CreditCard}]}),
	)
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
		_ => panic!("unexpected Mask rule result"),
	}
}
fn components(edits: &[std::ops::Range<u64>]) -> Vec<std::ops::Range<u64>> {
	let mut sorted = edits.to_vec();
	sorted.sort_by_key(|range| (range.start, range.end));
	let mut result: Vec<std::ops::Range<u64>> = Vec::new();
	for range in sorted {
		if let Some(previous) = result.last_mut()
			&& range.start < previous.end
		{
			previous.end = previous.end.max(range.end);
		} else {
			result.push(range);
		}
	}
	result
}
fn project(text: &str, edits: &[std::ops::Range<u64>]) -> String {
	let mut output = String::new();
	let mut previous = 0;
	for edit in components(edits) {
		let (start, end) = (edit.start as usize, edit.end as usize);
		assert!(start >= previous && end > start && end <= text.len());
		output.push_str(&text[previous..start]);
		output.push_str("<CREDIT_CARD>");
		previous = end;
	}
	output.push_str(&text[previous..]);
	output
}
fn assert_chunks(text: &str, chunks: &[&str]) {
	assert_eq!(chunks.concat(), text);
	let complete = pii::CC.recognize(text);
	let first = complete.iter().map(|hit| hit.start as u64).min();
	let mut reject = state();
	let mut mask = state();
	let mut blocked = false;
	let mut edits = Vec::new();
	for chunk in chunks {
		if !blocked {
			if let Some(first) = first {
				assert!(
					reject.committed() <= first,
					"candidate prefix committed for {text:?}"
				);
			}
			blocked = reject.append_reject(chunk, 512, 128).unwrap();
		}

		let old_commit = mask.committed();
		let settled = mask.append_mask(chunk, 512, 128).unwrap();
		assert!(settled.iter().all(|range| range.start >= old_commit
			&& range.start < mask.committed()
			&& range.end <= mask.observed()));
		edits.extend(settled);
		// Coverage, rather than closed-match boundaries, is now final below the frontier.
		// Ends of immutable accepted matches may extend beyond that frontier.
		for byte in 0..mask.committed() {
			let expected = complete
				.iter()
				.any(|hit| (hit.start as u64) <= byte && byte < (hit.end as u64));
			let actual = edits.iter().any(|range| range.contains(&byte));
			assert_eq!(
				actual, expected,
				"wrong committed coverage at {byte} for {text:?}"
			);
		}
		assert!(mask.retained_len() <= 75);
	}
	if !blocked {
		blocked = reject.finish_reject(512, 128).unwrap();
	}
	edits.extend(mask.finish_mask(512, 128).unwrap());
	assert_eq!(
		blocked,
		!complete.is_empty(),
		"Reject differed for {text:?}"
	);
	assert_eq!(
		project(text, &edits),
		complete_mask(text),
		"Mask differed for {text:?}"
	);
	assert_eq!(mask.committed(), text.len() as u64);
}
fn valid_digits(prefix: &str, length: usize) -> String {
	let base = format!("{prefix}{}", "0".repeat(length - prefix.len() - 1));
	(b'0'..=b'9')
		.map(|last| format!("{base}{}", char::from(last)))
		.find(|candidate| !pii::CC.recognize(candidate).is_empty())
		.expect("actual pattern accepts one checksum digit")
}
fn formatted(digits: &str, a: usize, b: usize, separators: [&str; 3]) -> String {
	format!(
		"{}{}{}{}{}{}{}",
		&digits[..4],
		separators[0],
		&digits[4..4 + a],
		separators[1],
		&digits[4 + a..4 + a + b],
		separators[2],
		&digits[4 + a + b..]
	)
}

#[test]
fn card_all_actual_prefixes_group_widths_separators_and_delta_cuts_match_complete_oracle() {
	for prefix in ["4", "50", "55", "6", "3", "1"] {
		for a in 3..=4 {
			for b in 3..=4 {
				for c in if prefix == "1" { 4..=5 } else { 3..=5 } {
					let valid = valid_digits(prefix, 4 + a + b + c);
					let mut invalid = valid.clone();
					let last = invalid.pop().unwrap().to_digit(10).unwrap();
					invalid.push(char::from_digit((last + 1) % 10, 10).unwrap());
					for (digits, accepted) in [(&valid, true), (&invalid, false)] {
						for separators in [
							["", "", ""],
							["-", "-", "-"],
							[" ", " ", " "],
							["-", " ", "-"],
						] {
							let text = formatted(digits, a, b, separators);
							assert_eq!(!pii::CC.recognize(&text).is_empty(), accepted, "{text}");
							for cut in 0..=text.len() {
								assert_chunks(&text, &[&text[..cut], &text[cut..]]);
							}
						}
					}
				}
			}
		}
	}
}

#[test]
fn card_true_unicode_context_and_provisional_ends_preserve_complete_semantics() {
	for number in ["4111111111111111", "4222222222222", "4111-1111 1111-1111"] {
		for left in ["", "x", "9", "_", "Ж", "\u{301}", "\u{200d}", "😀"] {
			for right in ["", " ", "1", "x", "_", "\u{301}", "\u{200d}", "😀"] {
				let text = format!("{left}{number}{right}");
				for cut in number
					.char_indices()
					.map(|(at, _)| at)
					.chain(std::iter::once(number.len()))
				{
					assert_chunks(&text, &[left, &number[..cut], &number[cut..], right]);
				}
			}
		}
	}
	for (prefix, suffix) in [
		("4222222222222", "3"),
		("4111111111111111", "1"),
		("4000 000 000 1000", "0"),
	] {
		assert!(!pii::CC.recognize(prefix).is_empty());
		let full = format!("{prefix}{suffix}");
		assert!(pii::CC.recognize(&full).is_empty());
		let mut reject = state();
		assert!(!reject.append_reject(prefix, 512, 128).unwrap());
		assert_eq!(reject.committed(), 0);
		assert!(!reject.append_reject(suffix, 512, 128).unwrap());
		assert!(!reject.finish_reject(512, 128).unwrap());
		let mut mask = state();
		assert!(mask.append_mask(prefix, 512, 128).unwrap().is_empty());
		assert!(mask.append_mask(suffix, 512, 128).unwrap().is_empty());
		assert!(mask.finish_mask(512, 128).unwrap().is_empty());
	}
}

#[test]
fn card_invalid_raw_matches_suppress_overlapping_valid_candidates_through_compaction() {
	for (text, hidden_at) in [
		("4999-4111-1111-1111-1111", 5),
		("4000 4000 4000 4000 4008", 5),
		("4𝟙𝟙𝟙-4111-1111-1111-1111", 14),
	] {
		assert!(
			pii::CC.recognize(text).is_empty(),
			"invalid selected raw match suppresses inner candidate"
		);
		assert!(
			!pii::CC.recognize(&text[hidden_at..]).is_empty(),
			"fixture must contain a valid candidate hidden from full captures_iter"
		);
		for padding in [0, 19, 20, 21, 67, 68, 69] {
			let prefix = "a".repeat(padding) + " ";
			let suffix = " safe tail ".repeat(15);
			let full = format!("{prefix}{text}{suffix}");
			for cut in text
				.char_indices()
				.map(|(at, _)| at)
				.chain(std::iter::once(text.len()))
			{
				assert_chunks(&full, &[&prefix, &text[..cut], &text[cut..], &suffix]);
			}
			let scalar_chunks: Vec<_> = full
				.char_indices()
				.map(|(at, c)| &full[at..at + c.len_utf8()])
				.collect();
			assert_chunks(&full, &scalar_chunks);
		}
	}
}

#[test]
fn card_overlapping_accepted_patterns_coalesce_without_losing_source_offsets() {
	let text = "4001 5000 0000 0000 0009";
	let complete = pii::CC.recognize(text);
	assert_eq!(complete.len(), 2);
	assert_eq!((complete[0].start, complete[0].end), (0, 19));
	assert_eq!((complete[1].start, complete[1].end), (5, 24));
	assert_eq!(complete_mask(text), "<CREDIT_CARD>");
	for cut in 0..=text.len() {
		assert_chunks(text, &[&text[..cut], &text[cut..]]);
	}
	for width in 1..=24 {
		let full = format!("safe {text} {}4111111111111111", "safe tail ".repeat(20));
		let chunks: Vec<_> = full
			.as_bytes()
			.chunks(width)
			.map(|part| std::str::from_utf8(part).unwrap())
			.collect();
		assert_chunks(&full, &chunks);
	}
}

#[test]
fn card_four_byte_decimal_digits_need_the_raw_68_byte_bound_but_never_pass_ascii_checksum() {
	let raw = format!(
		"4{}-{}-{}-{}",
		"𝟙".repeat(3),
		"𝟙".repeat(4),
		"𝟙".repeat(4),
		"𝟙".repeat(5)
	);
	assert_eq!(raw.len(), 68);
	assert!(pii::CC.recognize(&raw).is_empty());
	let spans = pii::card_spans(&raw, 0, 1).unwrap();
	assert_eq!(spans.raw.len(), 1);
	assert_eq!(spans.raw[0], 0..68);
	assert!(spans.accepted.is_empty());
	let full = format!("{raw} | 4111-1111-1111-1111 | {}", "harmless ".repeat(15));
	for cut in raw
		.char_indices()
		.map(|(at, _)| at)
		.chain(std::iter::once(raw.len()))
	{
		assert_chunks(&full, &[&raw[..cut], &raw[cut..], &full[raw.len()..]]);
	}
	let chunks: Vec<_> = full
		.char_indices()
		.map(|(at, c)| &full[at..at + c.len_utf8()])
		.collect();
	assert_chunks(&full, &chunks);
}

#[test]
fn card_candidates_advance_progressively_and_resource_exhaustion_never_advances_original_prefix() {
	let mut state = state();
	let chunk = "4999-4111-1111-1111-1111 harmless ";
	let mut text = String::new();
	let mut edits = Vec::new();
	for _ in 0..400 {
		text.push_str(chunk);
		edits.extend(state.append_mask(chunk, 512, 128).unwrap());
		assert!(state.retained_len() <= 75);
	}
	edits.extend(state.finish_mask(512, 128).unwrap());
	assert!(edits.is_empty());
	assert_eq!(state.committed(), text.len() as u64);
	assert!(pii::CC.recognize(&text).is_empty());
	for mask in [false, true] {
		let mut constrained = FiniteCommitState::new(StreamingBuiltin::CreditCard);
		let error = if mask {
			constrained
				.append_mask("4111111111111111", 8, 128)
				.unwrap_err()
		} else {
			constrained
				.append_reject("4111111111111111", 8, 128)
				.unwrap_err()
		};
		assert!(
			error.to_string().contains("candidate text budget"),
			"{error}"
		);
		assert_eq!(constrained.committed(), 0);
	}
}

#[test]
fn card_invalid_raw_quota_is_charged_before_checksum_and_finish_remains_fallible() {
	let invalid = "4999-4111-1111-1111-1111";
	let exact = pii::card_spans(invalid, 0, 1).unwrap();
	assert_eq!(exact.raw.len(), 1);
	assert_eq!(exact.raw[0], 0..19);
	assert!(exact.accepted.is_empty());
	assert!(
		pii::card_spans(invalid, 0, 0)
			.err()
			.unwrap()
			.contains("candidate span limit")
	);
	for mask in [false, true] {
		let text = format!("{invalid} {}", "safe ".repeat(20));
		let mut exact = state();
		if mask {
			assert!(exact.append_mask(&text, 512, 1).unwrap().is_empty());
			assert!(exact.finish_mask(512, 1).unwrap().is_empty());
		} else {
			assert!(!exact.append_reject(&text, 512, 1).unwrap());
			assert!(!exact.finish_reject(512, 1).unwrap());
		}
		assert_eq!(exact.committed(), text.len() as u64);
		let mut missing = state();
		let error = if mask {
			missing.append_mask(&text, 512, 0).unwrap_err()
		} else {
			missing.append_reject(&text, 512, 0).unwrap_err()
		};
		assert!(error.to_string().contains("candidate span limit"));
		assert_eq!(missing.committed(), 0);
	}
	for (limit, candidates, diagnostic) in [
		(8, 128, "candidate text budget"),
		(512, 0, "candidate span limit"),
	] {
		let mut reject = state();
		assert!(!reject.append_reject("4111111111111111", 512, 128).unwrap());
		let error = reject.finish_reject(limit, candidates).unwrap_err();
		assert!(error.to_string().contains(diagnostic), "{error}");
		assert_eq!(reject.committed(), 0);
		let mut mask = state();
		assert!(
			mask
				.append_mask("4111111111111111", 512, 128)
				.unwrap()
				.is_empty()
		);
		let error = mask.finish_mask(limit, candidates).unwrap_err();
		assert!(error.to_string().contains(diagnostic), "{error}");
		assert_eq!(mask.committed(), 0);
	}
}

#[test]
fn card_cross_pattern_invalid_raw_overlap_chains_progress_with_bounded_text() {
	let text = "4000 5000 6000 3000 1000 ".repeat(400);
	assert!(pii::CC.recognize(&text).is_empty());
	let raw = pii::card_spans(&text, 0, 4096).unwrap().raw;
	assert!(raw.len() > 20);
	assert_eq!(raw[0].start, 0);
	let mut covered = raw[0].end;
	for span in &raw[1..] {
		assert!(span.start < covered);
		covered = covered.max(span.end);
	}
	assert!(
		covered > 512,
		"actual raw overlap chain exceeds the working budget"
	);
	for mask in [false, true] {
		let mut limited = state();
		for chunk in text.as_bytes().chunks(100) {
			if mask {
				assert!(
					limited
						.append_mask(std::str::from_utf8(chunk).unwrap(), 512, 128)
						.unwrap()
						.is_empty()
				);
			} else {
				assert!(
					!limited
						.append_reject(std::str::from_utf8(chunk).unwrap(), 512, 128)
						.unwrap()
				);
			}
			assert!(limited.retained_len() <= 75);
		}
		assert!(limited.committed() > text.len() as u64 - 76);
		if mask {
			assert!(limited.finish_mask(512, 128).unwrap().is_empty());
		} else {
			assert!(!limited.finish_reject(512, 128).unwrap());
		}
		assert_eq!(limited.committed(), text.len() as u64);
	}
}

#[test]
fn routine_card_list_rejects_early_and_mask_publishes_covered_prefixes_before_component_closes() {
	let text = "4111-1111-1111-1111 ".repeat(400);
	let complete = pii::CC.recognize(&text);
	assert!(complete.iter().any(|hit| hit.start == 0 && hit.end == 19));
	assert!(complete.iter().any(|hit| hit.start == 5 && hit.end == 24));
	assert_eq!(complete_mask(&text), "<CREDIT_CARD> ");
	let mut reject = state();
	assert!(!reject.append_reject(&text[..40], 512, 128).unwrap());
	assert!(reject.append_reject(&text[40..80], 512, 128).unwrap());
	let mut mask = state();
	let mut edits = Vec::new();
	let mut prefix_committed_inside_open = false;
	for chunk in text.as_bytes().chunks(40) {
		let before = mask.committed();
		let settled = mask
			.append_mask(std::str::from_utf8(chunk).unwrap(), 512, 128)
			.unwrap();
		assert!(settled.iter().all(|range| range.start >= before));
		edits.extend(settled);
		if mask.committed() > 0 {
			let current = components(&edits);
			assert_eq!(current.len(), 1);
			assert_eq!(current[0].start, 0);
			assert!(
				current[0].end >= mask.committed(),
				"every committed byte of the open list remains covered"
			);
			prefix_committed_inside_open |= current[0].end > mask.committed();
		}
		assert!(mask.retained_len() <= 75);
	}
	assert!(prefix_committed_inside_open);
	assert!(mask.committed() > text.len() as u64 - 76);
	edits.extend(mask.finish_mask(512, 128).unwrap());
	assert_eq!(project(&text, &edits), complete_mask(&text));
	assert_eq!(mask.committed(), text.len() as u64);
}

#[test]
fn card_scanner_keeps_invalid_match_cursor_beyond_compacted_frontier_and_checks_offsets() {
	let text = format!("4999-4111-1111-1111-1111 {}", "safe ".repeat(20));
	let mut scanner = pii::CardScanner::new();
	assert_eq!(scanner.cursors().len(), 5);
	assert!(scanner.scan(&text, 0, 0, 6, false, 1).unwrap().is_empty());
	assert_eq!(
		scanner.cursors()[0],
		19,
		"Visa cursor must skip the complete invalid raw match rather than restart inside it"
	);
	assert!(
		scanner
			.scan(&text[5..], 1, 6, text.len() as u64, true, 128)
			.unwrap()
			.is_empty()
	);
	assert!(
		scanner
			.cursors()
			.iter()
			.all(|offset| *offset >= text.len() as u64)
	);
	for extra in [false, true] {
		let mut scanner = pii::CardScanner::new();
		if extra {
			scanner.cursors_mut().push(0);
		} else {
			scanner.cursors_mut().pop();
		}
		assert_eq!(
			scanner.scan("safe", 0, 0, 4, true, 1).unwrap_err(),
			"card scanner pattern count mismatch"
		);
	}
	let mut scanner = pii::CardScanner::new();
	assert_eq!(
		scanner
			.scan("safe", 0, u64::MAX - 2, u64::MAX, true, 1)
			.unwrap_err(),
		"card scanner source offset overflow"
	);
	let mut scanner = pii::CardScanner::new();
	assert_eq!(
		scanner.scan("😀safe", 1, 0, 4, false, 1).unwrap_err(),
		"card scanner context offset invalid"
	);
	let mut scanner = pii::CardScanner::new();
	assert_eq!(
		scanner.scan("😀safe", 0, 0, 1, false, 1).unwrap_err(),
		"card scanner stable frontier invalid"
	);
	let mut scanner = pii::CardScanner::new();
	scanner.cursors_mut()[0] = 5;
	assert_eq!(
		scanner.scan("safe", 0, 0, 4, true, 1).unwrap_err(),
		"card scanner source cursor invalid"
	);
	let card = "4111111111111111";
	let base = u64::MAX - card.len() as u64;
	let mut scanner = pii::CardScanner::new();
	let spans = scanner.scan(card, 0, base, u64::MAX, true, 1).unwrap();
	assert_eq!(spans.len(), 1);
	assert_eq!(spans[0], base..u64::MAX);
}

#[test]
fn card_scanner_candidate_limit_counts_settled_raw_matches_before_filtering() {
	let text = "4999-4111-1111-1111-1111";
	let mut zero = pii::CardScanner::new();
	assert_eq!(
		zero
			.scan(text, 0, 0, text.len() as u64, true, 0)
			.unwrap_err(),
		"finite builtin candidate span limit exceeded"
	);
	let mut one = pii::CardScanner::new();
	assert!(
		one
			.scan(text, 0, 0, text.len() as u64, true, 1)
			.unwrap()
			.is_empty()
	);
	let mut provisional = pii::CardScanner::new();
	assert!(
		provisional
			.scan(text, 0, 0, 0, false, 0)
			.unwrap()
			.is_empty()
	);
	assert!(provisional.cursors().iter().all(|cursor| *cursor == 0));
}
