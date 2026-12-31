use super::pattern_recognizer::PatternRecognizer;
use super::recognizer::Recognizer;

// This exact pattern and these ASCII classes are the proof contract of streaming_email.
// Any change requires revalidating that state machine against captures_iter, not just examples.
pub(in crate::llm::policy) const EMAIL_PATTERN: &str =
	r"[a-zA-Z0-9_.+-]+@[a-zA-Z0-9-]+(?:\.[a-zA-Z0-9-]+)+";
pub(in crate::llm::policy) const EMAIL_MIN_MATCH_BYTES: usize = 5;

pub(in crate::llm::policy) fn email_local_char(c: char) -> bool {
	c.is_ascii_alphanumeric() || matches!(c, '_' | '.' | '+' | '-')
}

pub(in crate::llm::policy) fn email_domain_char(c: char) -> bool {
	c.is_ascii_alphanumeric() || c == '-'
}

pub struct EmailRecognizer {
	recognizer: PatternRecognizer,
}

impl EmailRecognizer {
	pub fn new() -> Self {
		let mut recognizer = PatternRecognizer::new(
			"EMAIL_ADDRESS",
			vec![
				"email".to_string(),
				"e-mail".to_string(),
				"mail".to_string(),
			],
		);
		recognizer.add_pattern("Standard Email", EMAIL_PATTERN, 0.85);
		Self { recognizer }
	}
}

impl Recognizer for EmailRecognizer {
	fn recognize(&self, text: &str) -> Vec<super::recognizer_result::RecognizerResult> {
		self.recognizer.recognize(text)
	}
	fn name(&self) -> &str {
		self.recognizer.name()
	}
}
