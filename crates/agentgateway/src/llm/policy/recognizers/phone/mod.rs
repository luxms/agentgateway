use std::borrow::Cow;
use std::cmp::Reverse;
use std::ops::Range;

use once_cell::sync::Lazy;
use phonenumber::{country, parse};
use regex::Regex;

use super::recognizer::Recognizer;
use super::recognizer_result::RecognizerResult;

// Conservative capture-2 limits: optional ASCII prefix + ASCII first digit +
// 255 potentially four-byte tail scalars. At most ceil(257/2) words fit.
const MAX_CANDIDATE_BYTES: usize = 1022;
const MAX_CANDIDATE_SCALARS: usize = 257;
const MAX_CANDIDATE_WORDS: usize = 129;
const RESULT_STRINGS: usize = 32 + "PHONE_NUMBER".len();
pub(in crate::llm::policy) const MAX_PHONE_WORK_BYTES: usize = MAX_CANDIDATE_BYTES
	+ MAX_CANDIDATE_WORDS * std::mem::size_of::<Range<usize>>()
	+ (MAX_CANDIDATE_WORDS + 1) * std::mem::size_of::<(usize, Reverse<usize>)>()
	+ (MAX_CANDIDATE_WORDS + 1) * std::mem::size_of::<Option<(usize, RecognizerResult)>>()
	+ MAX_CANDIDATE_WORDS * RESULT_STRINGS
	+ 2 * (std::mem::size_of::<RecognizerResult>() + RESULT_STRINGS)
	+ MAX_CANDIDATE_WORDS
		* (std::mem::size_of::<RecognizerResult>() + std::mem::size_of::<Range<u64>>());

pub(in crate::llm::policy) static CANDIDATE_RE: Lazy<Regex> =
	Lazy::new(|| Regex::new(r"(?i)(^|[^0-9])([+()]?[0-9][0-9\t\p{Zs}().\-+]{6,255})").unwrap());
static WORD_RE: Lazy<Regex> = Lazy::new(|| Regex::new(r"\S+").unwrap());

#[cfg(test)]
thread_local! {
	static EVALUATED_ROWS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}
#[cfg(test)]
pub(in crate::llm::policy) fn evaluated_rows() -> usize {
	EVALUATED_ROWS.with(std::cell::Cell::get)
}

pub struct PhoneRecognizer {
	regions: Vec<&'static str>,
}

impl PhoneRecognizer {
	pub fn new() -> Self {
		// this is _PATTERN from libphonenumbers
		let _r: Regex = Regex::new(r#"(?:[(\[（［+＋][-x‐-―−ー－-／  \u{AD}\u{200B}\u{2060}　()（）［］.\[\]/~⁓∼～]{0,4}){0,2}\d{1,20}(?:[-x‐-―−ー－-／  \u{AD}\u{200B}\u{2060}　()（）［］.\[\]/~⁓∼～]{0,4}\d{1,20}){0,20}(?:;ext=(\d{1,20})|[  \t,]*(?:e?xt(?:ensi(?:ó?|ó))?n?|ｅ?ｘｔｎ?|доб|anexo)[:\.．]?[  \t,-]*(\d{1,20})#?|[  \t,]*(?:[xｘ#＃~～]|int|ｉｎｔ)[:\.．]?[  \t,-]*(\d{1,9})#?|[- ]+(\d{1,6})#)?"#).unwrap();

		// Default regions to check, can be extended
		let regions = vec!["US", "GB", "DE", "IL", "IN", "CA", "BR"];
		Self { regions }
	}

	/// Evaluate the complete regex-selected candidate; streaming callers must first
	/// establish that its greedy endpoint is final. This is the same whole-run DP
	/// and regional selection used by complete-response recognition.
	pub(super) fn evaluate_candidate(&self, run: regex::Match<'_>) -> Vec<RecognizerResult> {
		let mut evaluation = PhoneCandidateEvaluation::new(Cow::Borrowed(run.as_str()), run.start());
		while !evaluation.resume_row(self) {}
		evaluation.finish().expect("all candidate rows evaluated")
	}

	fn best_match(&self, span: &str, start: usize) -> Option<RecognizerResult> {
		// Map region strings once.
		fn to_country(code: &str) -> Option<country::Id> {
			match code {
				"US" => Some(country::US),
				"CA" => Some(country::CA),
				"GB" => Some(country::GB),
				"DE" => Some(country::DE),
				"IL" => Some(country::IL),
				"IN" => Some(country::IN),
				"BR" => Some(country::BR),
				_ => None,
			}
		}

		let candidate = span.trim_end_matches(|c: char| !c.is_ascii_digit());
		let mut best: Option<RecognizerResult> = None;

		for &region in &self.regions {
			let Some(country) = to_country(region) else {
				continue;
			};
			if let Ok(num) = parse(Some(country), candidate) {
				if !num.is_valid() {
					continue;
				}

				// prefer longer matches
				let digit_count = candidate.chars().filter(|c| c.is_ascii_digit()).count();
				let score = 0.6_f32 + (digit_count.min(15) as f32) / 100.0;

				let res = RecognizerResult {
					entity_type: "PHONE_NUMBER".to_string(),
					matched: candidate.to_string(),
					start,
					end: start + candidate.len(),
					score,
				};

				best = match best {
					Some(prev) => {
						let prev_digits = prev.matched.chars().filter(|c| c.is_ascii_digit()).count();
						if digit_count > prev_digits || (digit_count == prev_digits && score > prev.score) {
							Some(res)
						} else {
							Some(prev)
						}
					},
					None => Some(res),
				};
			}
		}

		best
	}
}

impl Recognizer for PhoneRecognizer {
	fn recognize(&self, text: &str) -> Vec<RecognizerResult> {
		let mut results = Vec::new();

		for caps in CANDIDATE_RE.captures_iter(text) {
			results.extend(self.evaluate_candidate(caps.get(2).unwrap()));
		}

		results.sort_by_key(|r| (r.start, r.end, r.matched.clone()));
		results.dedup_by(|a, b| a.start == b.start && a.end == b.end && a.matched == b.matched);
		results
	}

	fn name(&self) -> &str {
		"PHONE_NUMBER"
	}
}

/// Shared whole-candidate DP. One resume evaluates one original reverse word row;
/// no candidate result is available until every row has been evaluated.
pub(in crate::llm::policy) struct PhoneCandidateEvaluation<'a> {
	candidate: Cow<'a, str>,
	source_base: usize,
	words: Vec<Range<usize>>,
	score_from: Vec<(usize, Reverse<usize>)>,
	first_number_from: Vec<Option<(usize, RecognizerResult)>>,
	remaining_rows: usize,
}

impl<'a> PhoneCandidateEvaluation<'a> {
	/// Logical allocation allowance, checked before constructing owned streaming work.
	/// Includes candidate text, exact word/score/choice slots, retained per-word strings,
	/// two transient regional best matches, and final result/range vectors. Allocator
	/// capacity, parser internals and process RSS are not represented by this charge.
	pub(in crate::llm::policy) fn owned_charge(candidate: &str) -> Option<usize> {
		let words = WORD_RE.find_iter(candidate).count();
		if candidate.len() > MAX_CANDIDATE_BYTES
			|| candidate.chars().count() > MAX_CANDIDATE_SCALARS
			|| words > MAX_CANDIDATE_WORDS
		{
			return None;
		}
		let slots = words.checked_add(1)?;
		let result = std::mem::size_of::<RecognizerResult>();
		let strings = RESULT_STRINGS;
		candidate
			.len()
			.checked_add(words.checked_mul(std::mem::size_of::<Range<usize>>())?)?
			.checked_add(slots.checked_mul(std::mem::size_of::<(usize, Reverse<usize>)>())?)?
			.checked_add(slots.checked_mul(std::mem::size_of::<Option<(usize, RecognizerResult)>>())?)?
			.checked_add(words.checked_mul(strings)?)?
			.checked_add(2usize.checked_mul(result.checked_add(strings)?)?)?
			.checked_add(words.checked_mul(result.checked_add(std::mem::size_of::<Range<u64>>())?)?)
	}

	/// Count only the final DP path, without allocating the result vector.
	pub(in crate::llm::policy) fn result_count(&self) -> Option<usize> {
		if !self.is_complete() {
			return None;
		}
		let mut index = 0;
		let mut count = 0;
		while index < self.words.len() {
			match &self.first_number_from[index] {
				Some((next, _)) => {
					count += 1;
					index = *next;
				},
				None => index += 1,
			}
		}
		Some(count)
	}

	pub(in crate::llm::policy) fn new(candidate: Cow<'a, str>, source_base: usize) -> Self {
		let words: Vec<_> = WORD_RE
			.find_iter(&candidate)
			.map(|word| word.range())
			.collect();
		let remaining_rows = words.len();
		Self {
			candidate,
			source_base,
			score_from: vec![(0, Reverse(0)); remaining_rows + 1],
			first_number_from: vec![None; remaining_rows + 1],
			words,
			remaining_rows,
		}
	}

	pub(in crate::llm::policy) fn is_complete(&self) -> bool {
		self.remaining_rows == 0
	}

	/// At most six proposed spans, each using the unchanged regional parser loop.
	/// One parser invocation (including cold metadata initialization) is not preempted.
	pub(in crate::llm::policy) fn resume_row(&mut self, recognizer: &PhoneRecognizer) -> bool {
		const MAX_NUMBER_LEN: usize = 32;
		const MAX_NUMBER_WORDS: usize = 6;
		let Some(first) = self.remaining_rows.checked_sub(1) else {
			return true;
		};
		#[cfg(test)]
		EVALUATED_ROWS.with(|count| count.set(count.get() + 1));
		// Maximize digits covered, prefer fewer matches (implying longer matches).
		self.score_from[first] = self.score_from[first + 1];
		for last in first..self.words.len().min(first + MAX_NUMBER_WORDS) {
			let span = &self.candidate.as_ref()[self.words[first].start..self.words[last].end];
			if span.len() > MAX_NUMBER_LEN {
				break;
			}
			// skip parsing spans that cannot be valid phone numbers (E.164 allows at most 15 digits)
			let span_digits = span.chars().filter(|c| c.is_ascii_digit()).count();
			if span_digits > 15 {
				break;
			}
			if span_digits < 7 {
				continue;
			}
			let Some(number) = recognizer.best_match(span, self.source_base + self.words[first].start)
			else {
				continue;
			};
			let (rest_digits, Reverse(rest_count)) = self.score_from[last + 1];
			let digits = number
				.matched
				.chars()
				.filter(|c| c.is_ascii_digit())
				.count();
			let score = (rest_digits + digits, Reverse(rest_count + 1));
			if score > self.score_from[first] {
				self.score_from[first] = score;
				self.first_number_from[first] = Some((last + 1, number));
			}
		}
		self.remaining_rows = first;
		self.is_complete()
	}

	pub(in crate::llm::policy) fn finish(mut self) -> Option<Vec<RecognizerResult>> {
		if !self.is_complete() {
			return None;
		}
		let mut numbers = Vec::new();
		let mut i = 0;
		while i < self.words.len() {
			match self.first_number_from[i].take() {
				Some((next, number)) => {
					numbers.push(number);
					i = next;
				},
				None => i += 1,
			}
		}
		Some(numbers)
	}
}

#[cfg(test)]
mod cost_tests;

#[cfg(test)]
mod oracle_tests;

#[cfg(test)]
mod resume_tests;
