use crate::llm::policy::pii::pattern_recognizer::PatternRecognizer;
use crate::llm::policy::pii::recognizer::Recognizer;

pub struct CreditCardRecognizer {
	recognizer: PatternRecognizer,
}

/// Per-pattern raw iteration positions in original source bytes.
/// Invalid checksums still consume their pattern's selected raw match.
pub(in crate::llm::policy) struct CardScanner {
	cursors: Vec<u64>,
}

pub(in crate::llm::policy) struct CardDrain {
	pub edits: Vec<std::ops::Range<u64>>,
	pub stable_end: u64,
	pub complete: bool,
}

#[cfg(test)]
thread_local! {
	static DRAIN_COUNTERS: std::cell::Cell<(usize, usize, usize)> = const { std::cell::Cell::new((0, 0, 0)) };
}

impl CardScanner {
	#[cfg(test)]
	pub fn drain_counters() -> (usize, usize, usize) {
		DRAIN_COUNTERS.with(std::cell::Cell::get)
	}
	#[cfg(test)]
	pub fn reset_drain_counters() {
		DRAIN_COUNTERS.with(|counts| counts.set((0, 0, 0)));
	}
	pub fn new() -> Self {
		Self {
			cursors: vec![0; super::CC.recognizer.pattern_count()],
		}
	}

	/// Existing positive-width patterns consume at least 13 source bytes per raw match.
	/// Each pattern therefore adds at most ceil(frontier_advance / 13) candidates;
	/// allow three bytes for the UTF-8 floor moving between observations.
	pub fn input_quantum(candidate_limit: usize) -> Option<usize> {
		candidate_limit
			.checked_div(super::CC.recognizer.pattern_count())
			.map(|per_pattern| per_pattern.saturating_mul(13).saturating_sub(3))
			.filter(|bytes| *bytes > 0)
	}

	/// `source_base` is the original offset at `search_start` (after the context scalar).
	/// Return accepted source spans whose starts precede the proven stable frontier.
	#[cfg(test)]
	pub fn scan(
		&mut self,
		text: &str,
		search_start: usize,
		source_base: u64,
		stable_end: u64,
		terminal: bool,
		limit: usize,
	) -> Result<Vec<std::ops::Range<u64>>, &'static str> {
		let progress = self.drain_step(text, search_start, source_base, stable_end, terminal, limit)?;
		if !progress.complete {
			return Err("finite builtin candidate span limit exceeded");
		}
		Ok(progress.edits)
	}

	pub fn drain_step(
		&mut self,
		text: &str,
		search_start: usize,
		source_base: u64,
		stable_end: u64,
		terminal: bool,
		limit: usize,
	) -> Result<CardDrain, &'static str> {
		let patterns = &super::CC.recognizer;
		if self.cursors.len() != patterns.pattern_count() {
			return Err("card scanner pattern count mismatch");
		}
		if search_start > text.len() || !text.is_char_boundary(search_start) {
			return Err("card scanner context offset invalid");
		}
		let source_end = source_base
			.checked_add((text.len() - search_start) as u64)
			.ok_or("card scanner source offset overflow")?;
		if stable_end < source_base || stable_end > source_end || (terminal && stable_end != source_end)
		{
			return Err("card scanner stable frontier invalid");
		}
		let stable_at = usize::try_from(stable_end - source_base)
			.ok()
			.and_then(|n| n.checked_add(search_start))
			.ok_or("card scanner stable frontier invalid")?;
		if !text.is_char_boundary(stable_at) {
			return Err("card scanner stable frontier invalid");
		}
		#[cfg(test)]
		DRAIN_COUNTERS.with(|counts| {
			let (calls, raw, peak) = counts.get();
			counts.set((calls + 1, raw, peak));
		});
		// Build one bounded head per stored pattern, then only refill the consumed
		// pattern. Re-searching all patterns after every raw match is quadratic.
		let mut heads = (0..patterns.pattern_count())
			.map(|pattern| {
				self.next_raw(
					pattern,
					text,
					search_start,
					source_base,
					source_end,
					stable_end,
				)
			})
			.collect::<Result<Vec<_>, _>>()?;
		let mut accepted = Vec::new();
		let mut candidates = 0;
		loop {
			let next = heads
				.iter()
				.enumerate()
				.filter_map(|(pattern, head)| head.as_ref().map(|found| (pattern, found)))
				.min_by_key(|(_, found)| found.start);
			let Some((pattern, found)) = next else {
				break;
			};
			if candidates == limit {
				if limit == 0 {
					return Err("finite builtin candidate span limit exceeded");
				}
				break;
			}
			let found = found.clone();
			candidates += 1;
			#[cfg(test)]
			DRAIN_COUNTERS.with(|counts| {
				let (calls, raw, peak) = counts.get();
				counts.set((calls, raw + 1, peak.max(candidates)));
			});
			self.cursors[pattern] = source_base
				.checked_add((found.end - search_start) as u64)
				.ok_or("card scanner source offset overflow")?;
			if luhn_checksum_is_valid(&text[found.clone()]) {
				accepted.push(found);
			}
			heads[pattern] = self.next_raw(
				pattern,
				text,
				search_start,
				source_base,
				source_end,
				stable_end,
			)?;
		}
		let next = heads.iter().flatten().map(|found| found.start).min();
		let achieved = match next {
			Some(start) => source_base
				.checked_add((start - search_start) as u64)
				.ok_or("card scanner source offset overflow")?,
			None => stable_end,
		};
		for cursor in &mut self.cursors {
			*cursor = (*cursor).max(achieved);
		}
		let edits = super::pattern_recognizer::coalesce_spans(accepted)
			.into_iter()
			.map(|span| {
				let start = source_base
					.checked_add((span.start - search_start) as u64)
					.ok_or("card scanner source offset overflow")?;
				let end = source_base
					.checked_add((span.end - search_start) as u64)
					.ok_or("card scanner source offset overflow")?;
				Ok(start..end)
			})
			.collect::<Result<_, &'static str>>()?;
		Ok(CardDrain {
			edits,
			stable_end: achieved,
			complete: next.is_none(),
		})
	}

	/// Only finalized heads before target are considered; none survive this call.
	fn next_raw(
		&self,
		pattern: usize,
		text: &str,
		search_start: usize,
		source_base: u64,
		source_end: u64,
		target: u64,
	) -> Result<Option<std::ops::Range<usize>>, &'static str> {
		let absolute = self.cursors[pattern].max(source_base);
		if absolute > source_end {
			return Err("card scanner source cursor invalid");
		}
		let local = usize::try_from(absolute - source_base)
			.ok()
			.and_then(|at| at.checked_add(search_start))
			.ok_or("card scanner search offset overflow")?;
		let Some(found) = super::CC.recognizer.find_pattern_at(pattern, text, local)? else {
			return Ok(None);
		};
		let start = source_base
			.checked_add((found.start - search_start) as u64)
			.ok_or("card scanner source offset overflow")?;
		Ok((start < target).then_some(found))
	}

	#[cfg(test)]
	pub fn cursors(&self) -> &[u64] {
		&self.cursors
	}
	#[cfg(test)]
	pub fn cursors_mut(&mut self) -> &mut Vec<u64> {
		&mut self.cursors
	}
}

impl CreditCardRecognizer {
	#[cfg(test)]
	pub(super) fn streaming_spans(
		&self,
		text: &str,
		start: usize,
		limit: usize,
	) -> Result<super::CardSpans, &'static str> {
		// Do not discard invalid candidates before advancing the raw pattern iterator.
		let raw = self.recognizer.raw_spans_from(text, start, limit)?;
		let accepted = raw
			.iter()
			.filter(|span| luhn_checksum_is_valid(&text[(*span).clone()]))
			.cloned()
			.collect();
		Ok(super::CardSpans {
			raw,
			accepted: super::pattern_recognizer::coalesce_spans(accepted),
		})
	}

	pub fn new() -> Self {
		let mut recognizer = PatternRecognizer::new(
			"CREDIT_CARD",
			vec![
				"credit".to_string(),
				"card".to_string(),
				"visa".to_string(),
				"mastercard".to_string(),
				"cc".to_string(),
				"amex".to_string(),
				"discover".to_string(),
				"jcb".to_string(),
				"diners".to_string(),
				"maestro".to_string(),
				"instapayment".to_string(),
			],
		);

		recognizer.add_pattern(
			"visa",
			r"\b4\d{3}[- ]?(\d{3,4})[- ]?(\d{3,4})[- ]?(\d{3,5})\b",
			0.3,
		);
		recognizer.add_pattern(
			"mastercard",
			r"\b5[0-5]\d{2}[- ]?(\d{3,4})[- ]?(\d{3,4})[- ]?(\d{3,5})\b",
			0.3,
		);
		recognizer.add_pattern(
			"discover",
			r"\b6\d{3}[- ]?(\d{3,4})[- ]?(\d{3,4})[- ]?(\d{3,5})\b",
			0.3,
		);
		recognizer.add_pattern(
			"amex",
			r"\b3\d{3}[- ]?(\d{3,4})[- ]?(\d{3,4})[- ]?(\d{3,5})\b",
			0.3,
		);
		// For Diners Club (1xxx), we need to be more specific to avoid 13-digit matches
		recognizer.add_pattern(
			"diners",
			r"\b1\d{3}[- ]?(\d{3,4})[- ]?(\d{3,4})[- ]?(\d{4,5})\b",
			0.3,
		);

		Self { recognizer }
	}
}

impl Recognizer for CreditCardRecognizer {
	fn recognize(&self, text: &str) -> Vec<super::recognizer_result::RecognizerResult> {
		self
			.recognizer
			.recognize(text)
			.into_iter()
			.filter(|result| luhn_checksum_is_valid(&result.matched))
			.collect()
	}
	fn name(&self) -> &str {
		self.recognizer.name()
	}
}

// Luhn algorithm definition: https://www.pcisecuritystandards.org/faq/articles/Frequently_Asked_Question/how-can-i-validate-if-a-number-is-a-legitimate-credit-card-number/
fn luhn_checksum_is_valid(value: &str) -> bool {
	let mut checksum = 0;
	let mut double = false;
	let mut digits = 0;

	for byte in value.bytes().rev() {
		let mut digit = match byte {
			b'0'..=b'9' => u32::from(byte - b'0'),
			b'-' | b' ' => continue,
			_ => return false,
		};
		digits += 1;

		if double {
			digit *= 2;
			if digit > 9 {
				digit -= 9;
			}
		}

		checksum += digit;
		double = !double;
	}

	digits > 0 && checksum % 10 == 0
}
