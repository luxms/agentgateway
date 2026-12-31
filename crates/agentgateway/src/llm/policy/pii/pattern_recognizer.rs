use regex::Regex;

use super::recognizer::Recognizer;
use super::recognizer_result::RecognizerResult;

#[derive(Debug)]
pub struct Pattern {
	#[allow(dead_code)]
	pub name: String,
	pub regex: Regex,
	pub score: f32,
}

pub struct PatternRecognizer {
	patterns: Vec<Pattern>,
	#[allow(dead_code)]
	context: Vec<String>,
	entity_type: String,
	// validator: Option<&'a dyn PatternValidator>,
}

impl PatternRecognizer {
	pub fn new(entity_type: &str, context: Vec<String>) -> Self {
		Self {
			patterns: Vec::new(),
			context,
			entity_type: entity_type.to_string(),
			// validator: None,
		}
	}
	// pub fn with_validator(mut self, validator: &'a dyn PatternValidator) -> Self {
	//     self.validator = Some(validator);
	//     self
	// }

	pub fn add_pattern(&mut self, name: &str, regex: &str, score: f32) {
		let pattern = Pattern {
			name: name.to_string(),
			regex: Regex::new(regex).unwrap(),
			score,
		};
		self.patterns.push(pattern);
	}

	/// Reviewed finite built-ins' fixed-width, nonempty patterns can be searched after a retained context scalar.
	/// Unlike slicing `text`, find_at preserves the real Unicode word-boundary context.
	pub(super) fn has_final_match_from(&self, text: &str, start: usize, terminal: bool) -> bool {
		self.patterns.iter().any(|pattern| {
			pattern
				.regex
				.find_at(text, start)
				.is_some_and(|found| terminal || found.end() < text.len())
		})
	}

	/// SSN/SIN-only positive-width search; complete recognizers retain captures_iter semantics.
	pub(super) fn final_spans_from(
		&self,
		text: &str,
		start: usize,
		terminal: bool,
		limit: usize,
	) -> Result<Vec<std::ops::Range<usize>>, &'static str> {
		let mut spans = Vec::new();
		for pattern in &self.patterns {
			let mut cursor = start;
			while let Some(found) = pattern.regex.find_at(text, cursor) {
				if !terminal && found.end() == text.len() {
					break;
				}
				if spans.len() >= limit {
					return Err("finite builtin candidate span limit exceeded");
				}
				spans.push(found.range());
				cursor = found.end();
			}
		}
		Ok(coalesce_spans(spans))
	}

	pub(super) fn pattern_count(&self) -> usize {
		self.patterns.len()
	}

	/// Resume one of the reviewed card patterns with its real preceding context.
	pub(super) fn find_pattern_at(
		&self,
		pattern: usize,
		text: &str,
		start: usize,
	) -> Result<Option<std::ops::Range<usize>>, &'static str> {
		let pattern = self
			.patterns
			.get(pattern)
			.ok_or("card scanner pattern count mismatch")?;
		if start > text.len() || !text.is_char_boundary(start) {
			return Err("card scanner search offset invalid");
		}
		Ok(
			pattern
				.regex
				.find_at(text, start)
				.map(|found| found.range()),
		)
	}

	/// Card candidates preserve each pattern's raw nonoverlapping scan before validation.
	/// Temporary-end matches remain present as scanner barriers, not settled findings.
	#[cfg(test)]
	pub(super) fn raw_spans_from(
		&self,
		text: &str,
		start: usize,
		limit: usize,
	) -> Result<Vec<std::ops::Range<usize>>, &'static str> {
		let mut spans = Vec::new();
		for pattern in &self.patterns {
			let mut cursor = start;
			while let Some(found) = pattern.regex.find_at(text, cursor) {
				if spans.len() >= limit {
					return Err("finite builtin candidate span limit exceeded");
				}
				spans.push(found.range());
				cursor = found.end();
			}
		}
		spans.sort_unstable_by_key(|span| (span.start, span.end));
		Ok(spans)
	}
}

pub(super) fn coalesce_spans(
	mut spans: Vec<std::ops::Range<usize>>,
) -> Vec<std::ops::Range<usize>> {
	spans.sort_unstable_by_key(|span| (span.start, span.end));
	let mut merged: Vec<std::ops::Range<usize>> = Vec::new();
	for span in spans {
		if let Some(previous) = merged.last_mut()
			&& span.start < previous.end
		{
			previous.end = previous.end.max(span.end);
		} else {
			merged.push(span);
		}
	}
	merged
}

impl Recognizer for PatternRecognizer {
	fn recognize(&self, text: &str) -> Vec<RecognizerResult> {
		let mut results = Vec::new();
		for pattern in &self.patterns {
			for cap in pattern.regex.captures_iter(text) {
				if let Some(matched) = cap.get(0) {
					let candidate = matched.as_str();
					let score = pattern.score;
					let valid = true;
					// if let Some(validator) = self.validator {
					//     if let Some(false) = validator.validate(candidate) {
					//         valid = false;
					//         score = 0.0;
					//     }
					//     if let Some(true) = validator.invalidate(candidate) {
					//         valid = false;
					//         score = 0.0;
					//     }
					// }
					if valid {
						results.push(RecognizerResult {
							entity_type: self.entity_type.clone(),
							matched: candidate.to_string(),
							start: matched.start(),
							end: matched.end(),
							score,
						});
					}
				}
			}
		}
		results
	}
	fn name(&self) -> &str {
		&self.entity_type
	}
}

// Tests are now in the parent module's tests.rs file
