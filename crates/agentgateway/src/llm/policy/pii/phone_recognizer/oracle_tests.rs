//! Fixed complete-recognizer contracts, independent of the extracted evaluator.

use super::*;

fn assert_numbers(recognizer: &PhoneRecognizer, text: &str, expected: &[(usize, &str)]) {
	let results = recognizer.recognize(text);
	assert_eq!(results.len(), expected.len(), "{text:?}: {results:?}");
	for (result, &(start, matched)) in results.iter().zip(expected) {
		assert_eq!(result.entity_type, "PHONE_NUMBER");
		assert_eq!(result.start, start, "{text:?}");
		assert_eq!(result.end, start + matched.len(), "{text:?}");
		assert_eq!(result.matched, matched, "{text:?}");
		assert_eq!(&text[result.start..result.end], matched);
		let digits = matched.bytes().filter(u8::is_ascii_digit).count();
		assert_eq!(result.score, 0.6_f32 + digits.min(15) as f32 / 100.0);
	}
}

#[test]
fn phone_consumed_raw_prefix_is_not_part_of_returned_number() {
	let recognizer = PhoneRecognizer::new();
	for prefix in ["", "!", "é", "😀"] {
		let text = format!("{prefix}212-555-0100");
		let captures = CANDIDATE_RE.captures(&text).unwrap();
		assert_eq!(captures.get(0).unwrap().range(), 0..text.len());
		assert_eq!(captures.get(1).unwrap().as_str(), prefix);
		assert_eq!(captures.get(2).unwrap().range(), prefix.len()..text.len());
		assert_numbers(&recognizer, &text, &[(prefix.len(), "212-555-0100")]);
	}
	let text = "😀212-555-0100,646-555-0199";
	let captures: Vec<_> = CANDIDATE_RE.captures_iter(text).collect();
	assert_eq!(captures.len(), 2);
	assert_eq!(captures[0].get(0).unwrap().range(), 0..16);
	assert_eq!(captures[1].get(0).unwrap().range(), 16..29);
	assert_eq!(captures[1].get(1).unwrap().as_str(), ",");
	assert_eq!(captures[1].get(2).unwrap().range(), 17..29);
	assert_numbers(
		&recognizer,
		text,
		&[(4, "212-555-0100"), (17, "646-555-0199")],
	);
}

#[test]
fn phone_true_start_is_not_recreated_by_a_search_offset() {
	let text = "92125550100";
	assert_eq!(
		CANDIDATE_RE.captures(text).unwrap().get(2).unwrap().range(),
		0..11
	);
	assert!(CANDIDATE_RE.captures_at(text, 1).is_none());
	// Slicing would incorrectly make ^ available at the second original digit.
	let sliced = &text[1..];
	assert_eq!(
		CANDIDATE_RE
			.captures(sliced)
			.unwrap()
			.get(2)
			.unwrap()
			.range(),
		0..10
	);
	assert_numbers(&PhoneRecognizer::new(), sliced, &[(0, "2125550100")]);
}

#[test]
fn phone_unicode_space_separators_keep_original_byte_offsets() {
	let recognizer = PhoneRecognizer::new();
	for separator in [
		' ', '\t', '\u{a0}', '\u{1680}', '\u{2000}', '\u{2001}', '\u{2002}', '\u{2003}', '\u{2004}',
		'\u{2005}', '\u{2006}', '\u{2007}', '\u{2008}', '\u{2009}', '\u{200a}', '\u{202f}', '\u{205f}',
		'\u{3000}',
	] {
		let text = format!("212-555-0100{separator}646-555-0199");
		let captures: Vec<_> = CANDIDATE_RE.captures_iter(&text).collect();
		assert_eq!(captures.len(), 1, "separator {separator:?}");
		assert_eq!(captures[0].get(2).unwrap().range(), 0..text.len());
		assert_numbers(
			&recognizer,
			&text,
			&[
				(0, "212-555-0100"),
				(12 + separator.len_utf8(), "646-555-0199"),
			],
		);
	}
	for separator in ['\n', '\r', '\u{2028}', '\u{2029}'] {
		let text = format!("212-555-0100{separator}646-555-0199");
		let captures: Vec<_> = CANDIDATE_RE.captures_iter(&text).collect();
		assert_eq!(captures.len(), 2, "line separator {separator:?}");
		assert_numbers(
			&recognizer,
			&text,
			&[
				(0, "212-555-0100"),
				(12 + separator.len_utf8(), "646-555-0199"),
			],
		);
	}
}

#[test]
fn phone_raw_width_771_and_tail_255_are_character_not_byte_bounds() {
	let recognizer = PhoneRecognizer::new();
	for tail in [254, 255, 256] {
		let text = format!("😀+1{};212-555-0100", "\u{3000}".repeat(tail));
		let captures: Vec<_> = CANDIDATE_RE.captures_iter(&text).collect();
		assert_eq!(captures.len(), 2);
		let end = 6 + 3 * tail.min(255);
		assert_eq!(captures[0].get(0).unwrap().range(), 0..end);
		assert_eq!(captures[0].get(2).unwrap().range(), 4..end);
		assert_eq!(
			captures[0].get(2).unwrap().as_str().chars().count(),
			2 + tail.min(255)
		);
		if tail == 255 {
			assert_eq!(end, 771);
			assert_eq!(captures[0].get(2).unwrap().len(), 767);
		}
		let second_start = 7 + 3 * tail;
		assert_eq!(
			captures[1].get(0).unwrap().range(),
			second_start - 1..text.len()
		);
		assert_numbers(&recognizer, &text, &[(second_start, "212-555-0100")]);
	}
	for tail in [255, 256] {
		let text = format!("+1{}", "2".repeat(tail));
		let captures: Vec<_> = CANDIDATE_RE.captures_iter(&text).collect();
		assert_eq!(captures.len(), 1);
		assert_eq!(captures[0].get(2).unwrap().range(), 0..257);
		assert_numbers(&recognizer, &text, &[]);
	}
}

#[test]
fn phone_invalid_raw_capture_consumes_valid_looking_inner_suffix() {
	let recognizer = PhoneRecognizer::new();
	let text = "0000000+212-555-0100,646-555-0199";
	let captures: Vec<_> = CANDIDATE_RE.captures_iter(text).collect();
	assert_eq!(captures.len(), 2);
	assert_eq!(captures[0].get(2).unwrap().as_str(), "0000000+212-555-0100");
	// One whitespace-free word has 17 digits, beyond the existing DP's 15-digit cap.
	// Its inner valid number must not be revisited after the raw iterator advances.
	assert_numbers(&recognizer, text, &[(21, "646-555-0199")]);
	assert_numbers(&recognizer, "212-555-0100", &[(0, "212-555-0100")]);
}

#[test]
fn phone_later_candidate_digits_can_invalidate_an_earlier_valid_number() {
	let recognizer = PhoneRecognizer::new();
	assert_numbers(&recognizer, "212-555-0100", &[(0, "212-555-0100")]);
	let extended = "212-555-0100123456";
	let captures: Vec<_> = CANDIDATE_RE.captures_iter(extended).collect();
	assert_eq!(captures.len(), 1);
	assert_eq!(captures[0].get(2).unwrap().as_str(), extended);
	assert_numbers(&recognizer, extended, &[]);
}

#[test]
fn phone_complete_candidate_preserves_adjacent_regional_numbers_and_trailing_trim() {
	let recognizer = PhoneRecognizer::new();
	assert_numbers(
		&recognizer,
		"+1 212 555 0100 +44 20 7946 0958",
		&[(0, "+1 212 555 0100"), (16, "+44 20 7946 0958")],
	);
	let text = "(212) 555-0100 (646) 555-0199.";
	assert_numbers(
		&recognizer,
		text,
		&[(0, "(212) 555-0100"), (15, "(646) 555-0199")],
	);
	let captures = CANDIDATE_RE.captures(text).unwrap();
	assert_eq!(captures.get(2).unwrap().as_str(), text);
}

#[test]
fn phone_later_word_changes_the_selected_match_within_one_raw_candidate() {
	let recognizer = PhoneRecognizer::new();
	let prefix = "+49 30 1234";
	let complete = "+49 30 1234 5678";
	for text in [prefix, complete] {
		let captures: Vec<_> = CANDIDATE_RE.captures_iter(text).collect();
		assert_eq!(captures.len(), 1);
		assert_eq!(captures[0].get(2).unwrap().range(), 0..text.len());
	}
	// Both are valid in the existing library. The later whitespace-delimited word
	// changes the DP's selected first number, not merely a following independent hit.
	assert_numbers(&recognizer, prefix, &[(0, "+49 30 1234")]);
	assert_numbers(&recognizer, complete, &[(0, "+49 30 1234 5678")]);
}
