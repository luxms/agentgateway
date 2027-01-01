#![allow(dead_code)]

#[cfg(feature = "recognizer-credit-card")]
pub(super) use credit_card_recognizer::CardScanner;
#[cfg(feature = "recognizer-email")]
pub(super) use email_recognizer::{EMAIL_MIN_MATCH_BYTES, email_domain_char, email_local_char};
#[cfg(any(
	feature = "recognizer-email",
	feature = "recognizer-phone",
	feature = "recognizer-credit-card",
	feature = "recognizer-ssn",
	feature = "recognizer-ca-sin"
))]
use once_cell::sync::Lazy;
#[cfg(all(test, feature = "recognizer-phone"))]
pub(super) use phone_recognizer::evaluated_rows as phone_evaluated_rows;
#[cfg(feature = "recognizer-phone")]
pub(super) use phone_recognizer::{
	CANDIDATE_RE as PHONE_CANDIDATE_RE, MAX_PHONE_WORK_BYTES, PhoneCandidateEvaluation,
};

use super::streaming_finite::FiniteBuiltin;
#[cfg(feature = "recognizer-email")]
use crate::llm::policy::pii::email_recognizer::EmailRecognizer;
#[cfg(feature = "recognizer-phone")]
use crate::llm::policy::pii::phone_recognizer::PhoneRecognizer;
pub(crate) use crate::llm::policy::pii::recognizer::Recognizer;
pub(crate) use crate::llm::policy::pii::recognizer_result::RecognizerResult;

#[cfg(feature = "recognizer-ca-sin")]
#[path = "../recognizers/ca_sin/mod.rs"]
mod ca_sin_recognizer;
#[cfg(feature = "recognizer-credit-card")]
#[path = "../recognizers/credit_card/mod.rs"]
mod credit_card_recognizer;
#[cfg(feature = "recognizer-email")]
#[path = "../recognizers/email/mod.rs"]
mod email_recognizer;
#[path = "../recognizers/common/pattern.rs"]
mod pattern_recognizer;
#[cfg(feature = "recognizer-phone")]
#[path = "../recognizers/phone/mod.rs"]
mod phone_recognizer;
#[path = "../recognizers/common/recognizer.rs"]
mod recognizer;
#[path = "../recognizers/common/result.rs"]
mod recognizer_result;
#[path = "../recognizers/url/mod.rs"]
mod url_recognizer;
#[cfg(feature = "recognizer-ssn")]
#[path = "../recognizers/us_ssn/mod.rs"]
mod us_ssn_recognizer;

#[cfg(feature = "recognizer-email")]
pub static EMAIL: Lazy<Box<dyn Recognizer + Sync + Send + 'static>> =
	Lazy::new(|| Box::new(EmailRecognizer::new()));

#[cfg(feature = "recognizer-phone")]
pub static PHONE: Lazy<PhoneRecognizer> = Lazy::new(PhoneRecognizer::new);

#[cfg(feature = "recognizer-credit-card")]
pub static CC: Lazy<credit_card_recognizer::CreditCardRecognizer> =
	Lazy::new(credit_card_recognizer::CreditCardRecognizer::new);

/// Independent complete-scan fixture access; production uses persistent CardScanner cursors.
#[cfg(test)]
pub(super) struct CardSpans {
	pub raw: Vec<std::ops::Range<usize>>,
	pub accepted: Vec<std::ops::Range<usize>>,
}

#[cfg(all(test, feature = "recognizer-credit-card"))]
pub(super) fn card_spans(
	text: &str,
	start: usize,
	limit: usize,
) -> Result<CardSpans, &'static str> {
	CC.streaming_spans(text, start, limit)
}

#[cfg(feature = "recognizer-ssn")]
pub static SSN: Lazy<us_ssn_recognizer::UsSsnRecognizer> =
	Lazy::new(us_ssn_recognizer::UsSsnRecognizer::new);

pub(super) fn finite_has_final_match(
	detector: FiniteBuiltin,
	text: &str,
	start: usize,
	terminal: bool,
) -> Result<bool, &'static str> {
	#[cfg(not(any(feature = "recognizer-ssn", feature = "recognizer-ca-sin")))]
	let _ = (text, start, terminal);
	match detector {
		#[cfg(feature = "recognizer-ssn")]
		FiniteBuiltin::Ssn => Ok(SSN.has_final_match_from(text, start, terminal)),
		#[cfg(feature = "recognizer-ca-sin")]
		FiniteBuiltin::CaSin => Ok(CA_SIN.has_final_match_from(text, start, terminal)),
		#[allow(unreachable_patterns)]
		FiniteBuiltin::Ssn | FiniteBuiltin::CaSin => Err("recognizer is not compiled into this gateway"),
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
	#[cfg(not(any(feature = "recognizer-ssn", feature = "recognizer-ca-sin")))]
	let _ = (text, start, terminal, limit);
	match detector {
		#[cfg(feature = "recognizer-ssn")]
		FiniteBuiltin::Ssn => SSN.final_spans_from(text, start, terminal, limit),
		#[cfg(feature = "recognizer-ca-sin")]
		FiniteBuiltin::CaSin => CA_SIN.final_spans_from(text, start, terminal, limit),
		#[allow(unreachable_patterns)]
		FiniteBuiltin::Ssn | FiniteBuiltin::CaSin => Err("recognizer is not compiled into this gateway"),
		FiniteBuiltin::CreditCard => unreachable!("cards require raw scanner barriers"),
	}
}

#[cfg(feature = "recognizer-ca-sin")]
pub static CA_SIN: Lazy<ca_sin_recognizer::CaSinRecognizer> =
	Lazy::new(ca_sin_recognizer::CaSinRecognizer::new);

pub fn recognizer(r: &dyn Recognizer, text: &str) -> Vec<recognizer_result::RecognizerResult> {
	r.recognize(text)
}

#[cfg(all(test, agw_all_builtin_recognizers))]
#[path = "../recognizers/tests.rs"]
mod tests;

// The common finite scheduler retains its type surface when cards are omitted.
// This adapter contains no recognition logic and always fails inspection.
#[cfg(not(feature = "recognizer-credit-card"))]
pub(super) struct CardScanner;
#[cfg(not(feature = "recognizer-credit-card"))]
pub(super) struct CardDrain {
	pub edits: Vec<std::ops::Range<u64>>,
	pub stable_end: u64,
	pub complete: bool,
}
#[cfg(not(feature = "recognizer-credit-card"))]
impl CardScanner {
	pub fn new() -> Self {
		Self
	}
	pub fn input_quantum(_: usize) -> Option<usize> {
		None
	}
	pub fn drain_step(
		&mut self,
		_: &str,
		_: usize,
		_: u64,
		_: u64,
		_: bool,
		_: usize,
	) -> Result<CardDrain, &'static str> {
		Err("credit-card recognizer is not compiled into this gateway")
	}
}

#[cfg(all(test, not(feature = "recognizer-phone")))]
pub(super) fn phone_evaluated_rows() -> usize {
	0
}
