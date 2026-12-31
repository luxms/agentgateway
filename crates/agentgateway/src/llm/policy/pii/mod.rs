#![allow(dead_code)]

pub(super) use credit_card_recognizer::CardScanner;
pub(super) use email_recognizer::{EMAIL_MIN_MATCH_BYTES, email_domain_char, email_local_char};
use once_cell::sync::Lazy;
#[cfg(test)]
pub(super) use phone_recognizer::evaluated_rows as phone_evaluated_rows;
pub(super) use phone_recognizer::{
	CANDIDATE_RE as PHONE_CANDIDATE_RE, MAX_PHONE_WORK_BYTES, PhoneCandidateEvaluation,
};

use super::streaming_finite::FiniteBuiltin;
use crate::llm::policy::pii::email_recognizer::EmailRecognizer;
use crate::llm::policy::pii::phone_recognizer::PhoneRecognizer;
pub(super) use crate::llm::policy::pii::recognizer::Recognizer;

mod ca_sin_recognizer;
mod credit_card_recognizer;
mod email_recognizer;
mod pattern_recognizer;
mod phone_recognizer;
mod recognizer;
mod recognizer_result;
mod url_recognizer;
mod us_ssn_recognizer;

pub static EMAIL: Lazy<Box<dyn Recognizer + Sync + Send + 'static>> =
	Lazy::new(|| Box::new(EmailRecognizer::new()));

pub static PHONE: Lazy<PhoneRecognizer> = Lazy::new(PhoneRecognizer::new);

pub static CC: Lazy<credit_card_recognizer::CreditCardRecognizer> =
	Lazy::new(credit_card_recognizer::CreditCardRecognizer::new);

/// Independent complete-scan fixture access; production uses persistent CardScanner cursors.
#[cfg(test)]
pub(super) struct CardSpans {
	pub raw: Vec<std::ops::Range<usize>>,
	pub accepted: Vec<std::ops::Range<usize>>,
}

#[cfg(test)]
pub(super) fn card_spans(
	text: &str,
	start: usize,
	limit: usize,
) -> Result<CardSpans, &'static str> {
	CC.streaming_spans(text, start, limit)
}

pub static SSN: Lazy<us_ssn_recognizer::UsSsnRecognizer> =
	Lazy::new(us_ssn_recognizer::UsSsnRecognizer::new);

pub(super) fn finite_has_final_match(
	detector: FiniteBuiltin,
	text: &str,
	start: usize,
	terminal: bool,
) -> bool {
	match detector {
		FiniteBuiltin::Ssn => SSN.has_final_match_from(text, start, terminal),
		FiniteBuiltin::CaSin => CA_SIN.has_final_match_from(text, start, terminal),
		FiniteBuiltin::CreditCard => unreachable!("cards require raw scanner barriers"),
	}
}

pub(super) fn finite_final_spans(
	detector: FiniteBuiltin,
	text: &str,
	start: usize,
	terminal: bool,
	limit: usize,
) -> Result<Vec<std::ops::Range<usize>>, &'static str> {
	match detector {
		FiniteBuiltin::Ssn => SSN.final_spans_from(text, start, terminal, limit),
		FiniteBuiltin::CaSin => CA_SIN.final_spans_from(text, start, terminal, limit),
		FiniteBuiltin::CreditCard => unreachable!("cards require raw scanner barriers"),
	}
}

pub static CA_SIN: Lazy<ca_sin_recognizer::CaSinRecognizer> =
	Lazy::new(ca_sin_recognizer::CaSinRecognizer::new);

pub fn recognizer(r: &dyn Recognizer, text: &str) -> Vec<recognizer_result::RecognizerResult> {
	r.recognize(text)
}

#[cfg(test)]
#[path = "tests.rs"]
mod tests;
