//! Closed selection between reviewed finite, email and resumable phone recognizers.

use std::ops::Range;

use super::streaming_email::EmailCommitState;
use super::streaming_finite::{FiniteBuiltin, FiniteCommitState};
use super::streaming_phone::{PhoneCommitState, PhoneProgress};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum StreamingBuiltin {
	Ssn,
	CaSin,
	CreditCard,
	Email,
	Phone,
}

impl StreamingBuiltin {
	pub(super) fn marker(self) -> &'static str {
		match self {
			Self::Ssn => "<SSN>",
			Self::CaSin => "<CA_SIN>",
			Self::CreditCard => "<CREDIT_CARD>",
			Self::Email => "<EMAIL_ADDRESS>",
			Self::Phone => "<PHONE_NUMBER>",
		}
	}
	pub(super) fn extends_components(self) -> bool {
		matches!(self, Self::CreditCard | Self::Email)
	}
}

pub(super) enum ChannelState {
	Finite(FiniteCommitState),
	Email(EmailCommitState),
	Phone(Box<PhoneCommitState>),
}

impl ChannelState {
	pub(super) fn new(detector: StreamingBuiltin) -> Self {
		match detector {
			StreamingBuiltin::Ssn => Self::Finite(FiniteCommitState::new(FiniteBuiltin::Ssn)),
			StreamingBuiltin::CaSin => Self::Finite(FiniteCommitState::new(FiniteBuiltin::CaSin)),
			StreamingBuiltin::CreditCard => {
				Self::Finite(FiniteCommitState::new(FiniteBuiltin::CreditCard))
			},
			StreamingBuiltin::Email => Self::Email(EmailCommitState::new()),
			StreamingBuiltin::Phone => Self::Phone(Box::new(PhoneCommitState::new())),
		}
	}
	pub(super) fn observed(&self) -> u64 {
		match self {
			Self::Finite(s) => s.observed(),
			Self::Email(s) => s.observed(),
			Self::Phone(s) => s.observed(),
		}
	}
	pub(super) fn committed(&self) -> u64 {
		match self {
			Self::Finite(s) => s.committed(),
			Self::Email(s) => s.committed(),
			Self::Phone(s) => s.committed(),
		}
	}
	pub(super) fn retained_len(&self) -> usize {
		match self {
			Self::Finite(s) => s.retained_len(),
			Self::Email(s) => s.retained_len(),
			Self::Phone(s) => s.retained_len(),
		}
	}
	pub(super) fn scan_quantum(&self, limit: usize) -> usize {
		match self {
			Self::Finite(s) => s.scan_quantum(limit),
			Self::Email(s) => s.scan_quantum(limit),
			Self::Phone(s) => s.scan_quantum(),
		}
	}
	pub(super) fn open_component_start(&self) -> Option<u64> {
		match self {
			Self::Finite(_) | Self::Phone(_) => None,
			Self::Email(s) => s.open_component_start(),
		}
	}
	pub(super) fn append_reject(
		&mut self,
		text: &str,
		budget: usize,
		limit: usize,
	) -> Result<bool, crate::http::Error> {
		match self {
			Self::Finite(s) => s.append_reject(text, budget, limit),
			Self::Email(s) => s.append_reject(text, budget, limit),
			Self::Phone(s) => {
				s.begin(text, budget)?;
				Ok(false)
			},
		}
	}
	pub(super) fn append_mask(
		&mut self,
		text: &str,
		budget: usize,
		limit: usize,
	) -> Result<Vec<Range<u64>>, crate::http::Error> {
		match self {
			Self::Finite(s) => s.append_mask(text, budget, limit),
			Self::Email(s) => s.append_mask(text, budget, limit),
			Self::Phone(s) => {
				s.begin(text, budget)?;
				Ok(Vec::new())
			},
		}
	}
	pub(super) fn finish_reject(
		&mut self,
		budget: usize,
		limit: usize,
	) -> Result<bool, crate::http::Error> {
		match self {
			Self::Finite(s) => s.finish_reject(budget, limit),
			Self::Email(s) => s.finish_reject(budget, limit),
			Self::Phone(s) => {
				s.begin_finish(budget)?;
				Ok(false)
			},
		}
	}
	pub(super) fn finish_mask(
		&mut self,
		budget: usize,
		limit: usize,
	) -> Result<Vec<Range<u64>>, crate::http::Error> {
		match self {
			Self::Finite(s) => s.finish_mask(budget, limit),
			Self::Email(s) => s.finish_mask(budget, limit),
			Self::Phone(s) => {
				s.begin_finish(budget)?;
				Ok(Vec::new())
			},
		}
	}

	pub(super) fn phone_input_capacity(&self, budget: usize) -> Option<usize> {
		match self {
			Self::Phone(s) => Some(s.input_capacity(budget)),
			_ => None,
		}
	}

	pub(super) fn work_charge(&self) -> usize {
		match self {
			Self::Phone(s) => s.work_charge(),
			_ => 0,
		}
	}

	pub(super) fn has_pending_work(&self) -> bool {
		matches!(self, Self::Phone(state) if state.has_pending())
	}

	pub(super) fn resume_pending(
		&mut self,
		reject: bool,
		budget: usize,
		limit: usize,
	) -> Result<PhoneProgress, crate::http::Error> {
		let Self::Phone(state) = self else {
			unreachable!("only phone channels retain evaluator work");
		};
		state.resume(reject, budget, limit)
	}
}
