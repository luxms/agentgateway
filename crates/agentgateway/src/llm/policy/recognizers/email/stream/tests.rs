use std::ops::Range;

use super::*;
use crate::llm::policy::pii;

fn complete(text: &str) -> Vec<Range<u64>> {
	pii::EMAIL
		.recognize(text)
		.into_iter()
		.map(|hit| hit.start as u64..hit.end as u64)
		.collect()
}
fn components(edits: &[Range<u64>]) -> Vec<Range<u64>> {
	let mut sorted = edits.to_vec();
	sorted.sort_by_key(|range| (range.start, range.end));
	let mut result: Vec<Range<u64>> = Vec::new();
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
fn check(text: &str, chunks: &[&str], privacy: bool) {
	assert_eq!(chunks.concat(), text);
	let expected = complete(text);
	let first = expected.first().map(|range| range.start);
	let mut mask = EmailCommitState::new();
	let mut reject = EmailCommitState::new();
	let mut edits = Vec::new();
	let mut blocked = false;
	for chunk in chunks {
		if !blocked {
			if let Some(first) = first {
				assert!(
					reject.committed() <= first,
					"unresolved candidate escaped for {text:?}"
				);
			}
			blocked = reject.append_reject(chunk, 1024, 128).unwrap();
		}
		edits.extend(mask.append_mask(chunk, 1024, 128).unwrap());
		assert!(
			edits
				.iter()
				.all(|range| range.start < range.end && range.end <= mask.observed())
		);
		if privacy {
			for byte in 0..mask.committed() {
				assert_eq!(
					edits.iter().any(|range| range.contains(&byte)),
					expected.iter().any(|range| range.contains(&byte)),
					"incorrect committed coverage at {byte}: {text:?}"
				);
			}
		}
	}
	if !blocked {
		blocked = reject.finish_reject(1024, 128).unwrap();
	}
	edits.extend(mask.finish_mask(1024, 128).unwrap());
	assert_eq!(
		blocked,
		!expected.is_empty(),
		"Reject oracle differs: {text:?}"
	);
	assert_eq!(
		components(&edits),
		expected,
		"Mask intervals differ: {text:?}"
	);
	assert_eq!(mask.observed(), text.len() as u64);
	assert_eq!(mask.committed(), text.len() as u64);
	assert_eq!(mask.retained_len(), 0);
	assert_eq!(mask.open_component_start(), None);
}
fn all_cuts(text: &str) {
	for cut in text
		.char_indices()
		.map(|(at, _)| at)
		.chain(std::iter::once(text.len()))
	{
		check(text, &[&text[..cut], &text[cut..]], true);
	}
	let scalars: Vec<_> = text
		.char_indices()
		.map(|(at, c)| &text[at..at + c.len_utf8()])
		.collect();
	check(text, &scalars, true);
}

#[test]
fn email_exact_fallback_and_nonoverlap_examples_match_original_intervals() {
	for (text, expected) in [
		("a@b@c.d", vec![(2, 7)]),
		("a@b..c@d.e", vec![(2, 10)]),
		("a@b+c@d.e", vec![(2, 9)]),
		("a@@b.c", vec![]),
		("a@b.c@d.e", vec![(0, 5)]),
		("a@b.c+d@e.f", vec![(0, 5), (5, 11)]),
		("a@b.c..d@e.f", vec![(0, 5), (5, 12)]),
		("a@b.c.@d.e", vec![(0, 5), (5, 10)]),
		("a@b.c_d@e.f", vec![(0, 5), (5, 11)]),
		("._+-@-1.-2", vec![(0, 10)]),
		("a@b.c.", vec![(0, 5)]),
		("éa@b.cЖ", vec![(2, 7)]),
	] {
		let actual: Vec<_> = complete(text)
			.into_iter()
			.map(|range| (range.start, range.end))
			.collect();
		assert_eq!(actual, expected, "original recognizer fixture: {text:?}");
		all_cuts(text);
	}
}

#[test]
fn email_all_ascii_class_substitutions_and_unicode_delimiters_follow_regex_oracle() {
	for byte in 0..=127u8 {
		let scalar = char::from(byte);
		for text in [
			format!("a{scalar}x@b.c"),
			format!("a@b{scalar}c.d"),
			format!("a@b.{scalar}d"),
			format!("a@b.c{scalar}d@e.f"),
		] {
			all_cuts(&text);
		}
	}
	for scalar in ['é', 'Ж', '😀', '\u{301}', '\u{200d}'] {
		for text in [
			format!("a{scalar}x@b.c"),
			format!("a@b{scalar}c.d"),
			format!("a@b.{scalar}d"),
			format!("a@b.c{scalar}d@e.f"),
		] {
			all_cuts(&text);
		}
	}
}

#[test]
fn email_exhaustive_short_structural_language_matches_complete_regex() {
	fn visit(text: &mut String, depth: usize, count: &mut usize) {
		check(text, &[text.as_str()], false);
		*count += 1;
		if depth <= 5 {
			let scalars: Vec<_> = text
				.char_indices()
				.map(|(at, c)| &text[at..at + c.len_utf8()])
				.collect();
			check(text, &scalars, true);
		}
		if depth == 7 {
			return;
		}
		for scalar in ['a', '+', '.', '@', '!', 'é'] {
			let before = text.len();
			text.push(scalar);
			visit(text, depth + 1, count);
			text.truncate(before);
		}
	}
	let mut count = 0;
	visit(&mut String::new(), 0, &mut count);
	assert_eq!(count, 335923);
}

#[test]
fn email_open_domain_and_pending_dot_have_distinct_commitment_and_closure() {
	let mut state = EmailCommitState::new();
	let edits = state.append_mask("a@b.c", 16, 8).unwrap();
	assert_eq!(components(&edits), complete("a@b.c"));
	assert_eq!(state.committed(), 5);
	assert_eq!(state.open_component_start(), Some(0));
	assert!(state.append_mask(".", 16, 8).unwrap().is_empty());
	assert_eq!(state.observed(), 6);
	assert_eq!(state.committed(), 5);
	assert_eq!(state.retained_len(), 1);
	let extension = state.append_mask("d", 16, 8).unwrap();
	assert_eq!(extension.len(), 1);
	assert_eq!(extension[0], 0..7);
	assert_eq!(state.committed(), 7);
	assert_eq!(state.open_component_start(), Some(0));
	state.append_mask("!", 16, 8).unwrap();
	assert_eq!(state.committed(), 8);
	assert_eq!(state.open_component_start(), None);
	for suffix in [
		"",
		".",
		".@d.e",
		"+d@e.f",
		"..d@e.f",
		"_d@e.f",
		"@d.e",
		"😀d@e.f",
	] {
		all_cuts(&format!("a@b.c{suffix}"));
	}
	let mut reject = EmailCommitState::new();
	assert!(!reject.append_reject("a@b.", 16, 8).unwrap());
	assert_eq!(reject.committed(), 0);
	assert!(
		reject.append_reject("c", 16, 8).unwrap(),
		"a valid prefix rejects before a delimiter or EOF"
	);
}

#[test]
fn email_unresolved_source_is_bounded_while_long_valid_domains_keep_one_component() {
	for initial in ["aaaaaaaa", "a@bbbbbb"] {
		for mask in [false, true] {
			let mut state = EmailCommitState::new();
			if mask {
				assert!(state.append_mask(initial, 8, 8).unwrap().is_empty());
			} else {
				assert!(!state.append_reject(initial, 8, 8).unwrap());
			}
			assert_eq!(state.committed(), 0);
			assert_eq!(state.retained_len(), 8);
			let error = if mask {
				state.append_mask("a", 8, 8).unwrap_err()
			} else {
				state.append_reject("a", 8, 8).unwrap_err()
			};
			assert!(error.to_string().contains("budget"), "{error}");
			assert_eq!(state.committed(), 0);
		}
	}
	let mut state = EmailCommitState::new();
	let mut edits = state.append_mask("a@b.c", 16, 8).unwrap();
	for _ in 0..1000 {
		edits.extend(state.append_mask("om.example", 16, 8).unwrap());
		assert_eq!(state.retained_len(), 0);
		assert_eq!(state.open_component_start(), Some(0));
		assert_eq!(state.committed(), state.observed());
	}
	edits.extend(state.finish_mask(16, 8).unwrap());
	let merged = components(&edits);
	assert_eq!(merged.len(), 1);
	assert_eq!(merged[0], 0..10005);
	assert_eq!(state.open_component_start(), None);
}

#[test]
fn email_update_budget_charges_new_matches_but_not_domain_extension() {
	for mask in [false, true] {
		let mut state = EmailCommitState::new();
		if mask {
			assert!(state.append_mask("a@b.", 4, 1).unwrap().is_empty());
			let edits = state.append_mask("c", 4, 1).unwrap();
			assert_eq!(edits.len(), 1);
			assert_eq!(edits[0], 0..5);
		} else {
			assert!(!state.append_reject("a@b.", 4, 1).unwrap());
			assert!(state.append_reject("c", 4, 1).unwrap());
		}
		assert_eq!(
			state.committed(),
			5,
			"a first valid prefix resolves at the exact quota"
		);
		assert_eq!(state.retained_len(), 0);
		let mut state = EmailCommitState::new();
		let error = if mask {
			state.append_mask("aaaaa!", 4, 1).unwrap_err()
		} else {
			state.append_reject("aaaaa!", 4, 1).unwrap_err()
		};
		assert!(error.to_string().contains("budget"));
		assert_eq!(
			state.observed(),
			5,
			"do not skip an intermediate overflow to reach a delimiter"
		);
		assert_eq!(state.committed(), 0);
	}
	for reject in [false, true] {
		let mut state = EmailCommitState::new();
		let error = if reject {
			state.append_reject("a@b.c", 16, 0).unwrap_err()
		} else {
			state.append_mask("a@b.c", 16, 0).unwrap_err()
		};
		assert!(error.to_string().contains("component update limit"));
	}
	let mut state = EmailCommitState::new();
	let updates = state.append_mask("a@b.com.example", 16, 1).unwrap();
	assert_eq!(updates.len(), 1);
	assert_eq!(updates[0], 0..15);
	let mut state = EmailCommitState::new();
	assert!(
		state
			.append_mask("a@b.c+d@e.f", 32, 1)
			.unwrap_err()
			.to_string()
			.contains("component update limit")
	);
	let mut state = EmailCommitState::new();
	state.append_mask("aaaaaaaa", 8, 8).unwrap();
	assert!(state.append_mask("!", 8, 8).unwrap().is_empty());
	assert_eq!(
		state.committed(),
		9,
		"a delimiter resolves the candidate without extending its byte budget"
	);
}

#[test]
fn email_single_update_quantum_preserves_pending_dot_fallback_and_open_extension() {
	let mut state = EmailCommitState::new();
	let first = state.append_mask("a@b.c.", 32, 1).unwrap();
	assert_eq!(first.len(), 1);
	assert_eq!(first[0], 0..5);
	let second = state.append_mask("@d.e", 32, 1).unwrap();
	assert_eq!(second.len(), 1);
	assert_eq!(second[0], 5..10);
	assert_eq!(
		components(&[first, second].concat()).len(),
		2,
		"adjacent distinct emails must not coalesce"
	);
	let mut state = EmailCommitState::new();
	state.append_mask("a@b.c", 32, 1).unwrap();
	let extension = state.append_mask("o", 32, 1).unwrap();
	assert_eq!(extension.len(), 1);
	assert_eq!(extension[0], 0..6);
}
