//! Closed selection between reviewed finite recognizers and the exact email state machine.

use std::ops::Range;

use super::streaming_email::EmailCommitState;
use super::streaming_finite::{FiniteBuiltin, FiniteCommitState};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum StreamingBuiltin {
	Ssn,
	CaSin,
	CreditCard,
	Email,
}

impl StreamingBuiltin {
	pub(super) fn marker(self) -> &'static str {
		match self {
			Self::Ssn => "<SSN>",
			Self::CaSin => "<CA_SIN>",
			Self::CreditCard => "<CREDIT_CARD>",
			Self::Email => "<EMAIL_ADDRESS>",
		}
	}
	pub(super) fn extends_components(self) -> bool {
		matches!(self, Self::CreditCard | Self::Email)
	}
}

pub(super) enum ChannelState {
	Finite(FiniteCommitState),
	Email(EmailCommitState),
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
		}
	}
	pub(super) fn observed(&self) -> u64 {
		match self {
			Self::Finite(s) => s.observed(),
			Self::Email(s) => s.observed(),
		}
	}
	pub(super) fn committed(&self) -> u64 {
		match self {
			Self::Finite(s) => s.committed(),
			Self::Email(s) => s.committed(),
		}
	}
	pub(super) fn retained_len(&self) -> usize {
		match self {
			Self::Finite(s) => s.retained_len(),
			Self::Email(s) => s.retained_len(),
		}
	}
	pub(super) fn scan_quantum(&self, limit: usize) -> usize {
		match self {
			Self::Finite(s) => s.scan_quantum(limit),
			Self::Email(s) => s.scan_quantum(limit),
		}
	}
	pub(super) fn open_component_start(&self) -> Option<u64> {
		match self {
			Self::Finite(_) => None,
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
		}
	}
}
