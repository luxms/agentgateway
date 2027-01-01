//! Closed selection between reviewed finite, email and resumable phone recognizers.

use std::ops::Range;

#[cfg(feature = "recognizer-email")]
use super::streaming_email::EmailCommitState;
use super::streaming_finite::{FiniteBuiltin, FiniteCommitState};
use super::streaming_mask_pipeline::MaskPipeline;
#[cfg(feature = "recognizer-phone")]
use super::streaming_phone::PhoneCommitState;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum StreamingBuiltin {
	Ssn,
	CaSin,
	CreditCard,
	Email,
	Phone,
}

/// Canonical deduplicated selection of the five reviewed built-in detectors.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct StreamingBuiltins(u8);

impl StreamingBuiltins {
	pub(crate) const fn empty() -> Self {
		Self(0)
	}
	pub(crate) fn insert(&mut self, detector: StreamingBuiltin) {
		self.0 |= 1 << detector as u8;
	}
	pub(crate) fn iter(self) -> impl Iterator<Item = StreamingBuiltin> {
		[
			StreamingBuiltin::Email,
			StreamingBuiltin::Ssn,
			StreamingBuiltin::CaSin,
			StreamingBuiltin::CreditCard,
			StreamingBuiltin::Phone,
		]
		.into_iter()
		.filter(move |detector| self.0 & (1 << *detector as u8) != 0)
	}
	pub(crate) fn len(self) -> usize {
		self.0.count_ones() as usize
	}
	pub(crate) fn single(self) -> Option<StreamingBuiltin> {
		if self.len() == 1 {
			self.iter().next()
		} else {
			None
		}
	}
}
impl From<StreamingBuiltin> for StreamingBuiltins {
	fn from(detector: StreamingBuiltin) -> Self {
		let mut result = Self::empty();
		result.insert(detector);
		result
	}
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

pub(super) struct PendingProgress {
	pub(super) edits: Vec<Range<u64>>,
	pub(super) rejected: bool,
	pub(super) evaluated_row: bool,
}

pub(super) enum ChannelState {
	// Invalid runtime construction fails inspection instead of silently skipping a guard.
	Unavailable,
	// A detector no longer needed after a definite lower-priority rejection.
	Inactive {
		observed: u64,
	},
	// Members are constructed only with new(singleton), never nested sets.
	RejectSet(Vec<ChannelState>),
	OrderedMask(Box<MaskPipeline>),
	Finite(FiniteCommitState),
	#[cfg(feature = "recognizer-email")]
	Email(EmailCommitState),
	#[cfg(feature = "recognizer-phone")]
	Phone(Box<PhoneCommitState>),
}

impl ChannelState {
	pub(super) fn ordered_mask(&self) -> Option<&MaskPipeline> {
		match self {
			Self::OrderedMask(state) => Some(state),
			_ => None,
		}
	}
	pub(super) fn ordered_mask_mut(&mut self) -> Option<&mut MaskPipeline> {
		match self {
			Self::OrderedMask(state) => Some(state),
			_ => None,
		}
	}
	pub(super) fn deactivate(&mut self, observed: u64) {
		*self = Self::Inactive { observed };
	}
	pub(super) fn from_set(detectors: StreamingBuiltins) -> Self {
		if let Some(detector) = detectors.single() {
			return Self::new(detector);
		}
		assert!(detectors.len() > 1, "admitted detector set is nonempty");
		Self::RejectSet(detectors.iter().map(Self::new).collect())
	}
	pub(super) fn member(&self, index: usize) -> &Self {
		match self {
			Self::RejectSet(states) => &states[index],
			_ => {
				assert_eq!(index, 0);
				self
			},
		}
	}
	pub(super) fn member_mut(&mut self, index: usize) -> &mut Self {
		match self {
			Self::RejectSet(states) => &mut states[index],
			_ => {
				assert_eq!(index, 0);
				self
			},
		}
	}
	/// Reserve all member growth plus the largest finite scan context/tail copies.
	/// A bulk round cannot skip a scalar whose resource check would fail. With no
	/// proven bulk allowance, advance exactly one scalar under actual member budgets.
	pub(super) fn reject_round_len(
		&self,
		text: &str,
		budget: usize,
		limit: usize,
		card: bool,
	) -> usize {
		let Self::RejectSet(states) = self else {
			unreachable!("set scheduling only");
		};
		let retained = self.retained_len();
		let finite = states
			.iter()
			.filter_map(|state| match state {
				Self::Finite(s) => Some(s.retained_len()),
				_ => None,
			})
			.max()
			.unwrap_or(0);
		let mut size = budget
			.saturating_sub(retained)
			.saturating_sub(finite.saturating_mul(2))
			/ (states.len() + 2);
		size = size.min(text.len()).min(self.scan_quantum(limit));
		if card && super::pii::CardScanner::input_quantum(limit).is_none() {
			size = 0;
		}
		while !text.is_char_boundary(size) {
			size -= 1;
		}
		if size == 0 {
			text.chars().next().map_or(0, char::len_utf8)
		} else {
			size
		}
	}
	pub(super) fn new(detector: StreamingBuiltin) -> Self {
		match detector {
			StreamingBuiltin::Ssn if cfg!(feature = "recognizer-ssn") => {
				Self::Finite(FiniteCommitState::new(FiniteBuiltin::Ssn))
			},
			StreamingBuiltin::CaSin if cfg!(feature = "recognizer-ca-sin") => {
				Self::Finite(FiniteCommitState::new(FiniteBuiltin::CaSin))
			},
			StreamingBuiltin::CreditCard if cfg!(feature = "recognizer-credit-card") => {
				Self::Finite(FiniteCommitState::new(FiniteBuiltin::CreditCard))
			},
			#[cfg(feature = "recognizer-email")]
			StreamingBuiltin::Email => Self::Email(EmailCommitState::new()),
			#[cfg(feature = "recognizer-phone")]
			StreamingBuiltin::Phone => Self::Phone(Box::new(PhoneCommitState::new())),
			#[allow(unreachable_patterns)]
			_ => Self::Unavailable,
		}
	}
	pub(super) fn observed(&self) -> u64 {
		match self {
			Self::Unavailable => 0,
			Self::Inactive { observed } => *observed,
			Self::RejectSet(states) => states[0].observed(),
			Self::Finite(s) => s.observed(),
			#[cfg(feature = "recognizer-email")]
			Self::Email(s) => s.observed(),
			#[cfg(feature = "recognizer-phone")]
			Self::Phone(s) => s.observed(),
			Self::OrderedMask(s) => s.observed(),
		}
	}
	pub(super) fn committed(&self) -> u64 {
		match self {
			Self::Unavailable => 0,
			Self::Inactive { observed } => *observed,
			Self::RejectSet(states) => states
				.iter()
				.map(Self::committed)
				.min()
				.expect("nonempty set"),
			Self::Finite(s) => s.committed(),
			#[cfg(feature = "recognizer-email")]
			Self::Email(s) => s.committed(),
			#[cfg(feature = "recognizer-phone")]
			Self::Phone(s) => s.committed(),
			Self::OrderedMask(s) => s.committed(),
		}
	}
	pub(super) fn retained_len(&self) -> usize {
		match self {
			Self::Unavailable => 0,
			Self::Inactive { .. } => 0,
			Self::RejectSet(states) => states.iter().fold(0usize, |total, state| {
				total.saturating_add(state.retained_len())
			}),
			Self::Finite(s) => s.retained_len(),
			#[cfg(feature = "recognizer-email")]
			Self::Email(s) => s.retained_len(),
			#[cfg(feature = "recognizer-phone")]
			Self::Phone(s) => s.retained_len(),
			Self::OrderedMask(s) => s.retained_len(),
		}
	}
	pub(super) fn scan_quantum(&self, limit: usize) -> usize {
		match self {
			Self::Unavailable => 4096,
			Self::Inactive { .. } => 4096,
			Self::RejectSet(states) => states
				.iter()
				.map(|s| s.scan_quantum(limit))
				.min()
				.expect("nonempty set"),
			Self::Finite(s) => s.scan_quantum(limit),
			#[cfg(feature = "recognizer-email")]
			Self::Email(s) => s.scan_quantum(limit),
			#[cfg(feature = "recognizer-phone")]
			Self::Phone(s) => s.scan_quantum(),
			Self::OrderedMask(_) => 4096,
		}
	}
	pub(super) fn open_component_start(&self) -> Option<u64> {
		match self {
			Self::Unavailable => None,
			Self::Inactive { .. } | Self::RejectSet(_) | Self::OrderedMask(_) => None,
			Self::Finite(_) => None,
			#[cfg(feature = "recognizer-phone")]
			Self::Phone(_) => None,
			#[cfg(feature = "recognizer-email")]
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
			Self::Unavailable => Err(unavailable()),
			Self::Inactive { observed } => {
				*observed = observed.checked_add(text.len() as u64).ok_or_else(|| {
					crate::http::Error::new(std::io::Error::other(
						"inactive detector source offset overflow",
					))
				})?;
				Ok(false)
			},
			Self::OrderedMask(_) => unreachable!("ordered Mask has no Reject operation"),
			Self::RejectSet(_) => unreachable!("scheduler selects one set member"),
			Self::Finite(s) => s.begin_reject(text, budget, limit),
			#[cfg(feature = "recognizer-email")]
			Self::Email(s) => s.append_reject(text, budget, limit),
			#[cfg(feature = "recognizer-phone")]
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
			Self::Unavailable => Err(unavailable()),
			Self::Inactive { .. } => unreachable!("inactive states belong to Reject guards"),
			Self::OrderedMask(s) => {
				s.append(text, budget)?;
				Ok(Vec::new())
			},
			Self::RejectSet(_) => unreachable!("scheduler selects one set member"),
			Self::Finite(s) => s.begin_mask(text, budget, limit),
			#[cfg(feature = "recognizer-email")]
			Self::Email(s) => s.append_mask(text, budget, limit),
			#[cfg(feature = "recognizer-phone")]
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
			Self::Unavailable => Err(unavailable()),
			Self::Inactive { .. } => Ok(false),
			Self::OrderedMask(_) => unreachable!("ordered Mask has no Reject operation"),
			Self::RejectSet(_) => unreachable!("scheduler selects one set member"),
			Self::Finite(s) => s.begin_finish_reject(budget, limit),
			#[cfg(feature = "recognizer-email")]
			Self::Email(s) => s.finish_reject(budget, limit),
			#[cfg(feature = "recognizer-phone")]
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
			Self::Unavailable => Err(unavailable()),
			Self::Inactive { .. } => unreachable!("inactive states belong to Reject guards"),
			Self::OrderedMask(s) => {
				s.finish()?;
				Ok(Vec::new())
			},
			Self::RejectSet(_) => unreachable!("scheduler selects one set member"),
			Self::Finite(s) => s.begin_finish_mask(budget, limit),
			#[cfg(feature = "recognizer-email")]
			Self::Email(s) => s.finish_mask(budget, limit),
			#[cfg(feature = "recognizer-phone")]
			Self::Phone(s) => {
				s.begin_finish(budget)?;
				Ok(Vec::new())
			},
		}
	}

	pub(super) fn phone_input_capacity(&self, budget: usize) -> Option<usize> {
		#[cfg(not(feature = "recognizer-phone"))]
		let _ = budget;
		match self {
			Self::RejectSet(_) => None,
			#[cfg(feature = "recognizer-phone")]
			Self::Phone(s) => Some(s.input_capacity(budget)),
			_ => None,
		}
	}

	pub(super) fn work_charge(&self) -> usize {
		match self {
			Self::Unavailable => 0,
			Self::RejectSet(states) => states.iter().map(Self::work_charge).sum(),
			#[cfg(feature = "recognizer-phone")]
			Self::Phone(s) => s.work_charge(),
			Self::OrderedMask(s) => s.work_charge(),
			_ => 0,
		}
	}

	#[cfg(all(test, agw_all_builtin_recognizers))]
	pub(super) fn pending_allocation_limit(&self) -> Option<usize> {
		match self {
			Self::Finite(state) => state.pending_allocation_limit(),
			_ => None,
		}
	}
	pub(super) fn has_pending_work(&self) -> bool {
		match self {
			Self::Unavailable => false,
			Self::RejectSet(states) => states.iter().any(Self::has_pending_work),
			#[cfg(feature = "recognizer-phone")]
			Self::Phone(state) => state.has_pending(),
			Self::Finite(state) => state.has_pending_work(),
			Self::OrderedMask(state) => state.has_work(),
			_ => false,
		}
	}

	pub(super) fn resume_pending(
		&mut self,
		reject: bool,
		budget: usize,
		limit: usize,
	) -> Result<PendingProgress, crate::http::Error> {
		match self {
			Self::Unavailable => Err(unavailable()),
			Self::OrderedMask(state) => state.step(budget, limit),
			Self::Finite(state) => {
				// Its immutable context was reserved at begin and is already counted in
				// retained source. Other channels cannot grow until this operation drains.
				let progress = state.resume_card(reject, limit)?;
				Ok(PendingProgress {
					edits: progress.edits,
					rejected: progress.rejected,
					evaluated_row: false,
				})
			},
			#[cfg(feature = "recognizer-phone")]
			Self::Phone(state) => {
				let progress = state.resume(reject, budget, limit)?;
				Ok(PendingProgress {
					edits: progress.edits,
					rejected: progress.rejected,
					evaluated_row: progress.evaluated_row,
				})
			},
			_ => unreachable!("scheduler selects a member with pending work"),
		}
	}
}

fn unavailable() -> crate::http::Error {
	crate::http::Error::new(std::io::Error::other(
		"recognizer is not compiled into this gateway",
	))
}
