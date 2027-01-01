//! Finite commitment frontier for the reviewed SSN, Canadian SIN and credit-card recognizers, not arbitrary regexes.

use std::ops::Range;

use super::pii;

pub(super) const SEMANTIC_QUANTUM: usize = 4096;
#[cfg(all(test, agw_all_builtin_recognizers))]
use allocation_observer::record_allocation;
#[cfg(all(test, agw_all_builtin_recognizers))]
pub(super) use allocation_observer::{
	FiniteAllocation, FiniteAllocationScope, set_allocation_scope, start_allocation_observation,
	take_allocation_observations,
};

/// The closed set whose raw match width, scanner and boundary behavior have been reviewed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum FiniteBuiltin {
	Ssn,
	CaSin,
	CreditCard,
}

impl FiniteBuiltin {
	fn reviewed_max_bytes(self) -> usize {
		// SSN/SIN bodies are ASCII. Cards match Unicode decimal digits before ASCII Luhn validation.
		match self {
			Self::Ssn | Self::CaSin => 11,
			Self::CreditCard => 68,
		}
	}
}

pub(super) struct ScanProgress {
	pub(super) edits: Vec<Range<u64>>,
	pub(super) rejected: bool,
}

struct CardDrainState {
	context: String,
	start: usize,
	base: u64,
	target: usize,
	terminal: bool,
	#[cfg(all(test, agw_all_builtin_recognizers))]
	allocation_limit: usize,
}

pub(super) struct FiniteCommitState {
	detector: FiniteBuiltin,
	card_scanner: Option<pii::CardScanner>,
	card_drain: Option<Box<CardDrainState>>,
	// `tail` starts at committed; `previous` is the actual scalar immediately before it.
	tail: String,
	previous: Option<char>,
	observed: u64,
	committed: u64,
}

impl FiniteCommitState {
	pub(super) fn new(detector: FiniteBuiltin) -> Self {
		Self {
			detector,
			card_scanner: (detector == FiniteBuiltin::CreditCard).then(pii::CardScanner::new),
			card_drain: None,
			tail: String::new(),
			previous: None,
			observed: 0,
			committed: 0,
		}
	}
	pub(super) fn observed(&self) -> u64 {
		self.observed
	}

	pub(super) fn committed(&self) -> u64 {
		self.committed
	}

	pub(super) fn retained_len(&self) -> usize {
		self.card_drain.as_ref().map_or_else(
			|| self.tail.len() + self.previous.map_or(0, char::len_utf8),
			|pending| pending.context.len(),
		)
	}

	pub(super) fn scan_quantum(&self, candidate_limit: usize) -> usize {
		if self.detector == FiniteBuiltin::CreditCard {
			pii::CardScanner::input_quantum(candidate_limit)
				.unwrap_or(SEMANTIC_QUANTUM)
				.min(SEMANTIC_QUANTUM)
		} else {
			SEMANTIC_QUANTUM
		}
	}

	#[cfg(all(test, agw_all_builtin_recognizers))]
	pub(super) fn pending_allocation_limit(&self) -> Option<usize> {
		self
			.card_drain
			.as_ref()
			.map(|pending| pending.allocation_limit)
	}
	pub(super) fn has_pending_work(&self) -> bool {
		self.card_drain.is_some()
	}

	/// Production callers pass one budgeted semantic portion and drain pending work
	/// before feeding more text. The convenience append methods below use the same drain.
	pub(super) fn begin_reject(
		&mut self,
		text: &str,
		budget: usize,
		limit: usize,
	) -> Result<bool, crate::http::Error> {
		if self.detector == FiniteBuiltin::CreditCard {
			self
				.scan_step(text, false, budget, limit)
				.map(|progress| progress.rejected)
		} else {
			self.append_fixed(text, budget)
		}
	}
	pub(super) fn begin_mask(
		&mut self,
		text: &str,
		budget: usize,
		limit: usize,
	) -> Result<Vec<Range<u64>>, crate::http::Error> {
		self
			.scan_step(text, false, budget, limit)
			.map(|progress| progress.edits)
	}

	pub(super) fn resume_card(
		&mut self,
		reject: bool,
		limit: usize,
	) -> Result<ScanProgress, crate::http::Error> {
		let pending = self
			.card_drain
			.take()
			.ok_or_else(|| failure("finite card drain missing"))?;
		let target = pending
			.base
			.checked_add((pending.target - pending.start) as u64)
			.ok_or_else(|| failure("finite builtin stream text offset overflow"))?;
		let progress = self
			.card_scanner
			.as_mut()
			.expect("card scanner")
			.drain_step(
				&pending.context,
				pending.start,
				pending.base,
				target,
				pending.terminal,
				limit,
			)
			.map_err(failure)?;
		if reject && !progress.edits.is_empty() {
			return Ok(ScanProgress {
				edits: Vec::new(),
				rejected: true,
			});
		}
		self.committed = progress.stable_end;
		if progress.complete {
			// The original context and replacement tail were reserved before retaining
			// this operation. Callers preserve replacement-tail headroom while it drains;
			// never re-charge its retained context against a newly reduced allowance.
			self.commit(&pending.context, pending.target);
			if pending.terminal {
				self.previous = None;
			}
		} else {
			self.card_drain = Some(pending);
		}
		Ok(ScanProgress {
			edits: progress.edits,
			rejected: false,
		})
	}

	/// Card rejection needs one settled accepted match; it need not close the entire overlap chain.
	/// SSN/SIN retain their proven fixed-width early rejection behavior.
	#[cfg(all(
		test,
		any(
			feature = "recognizer-credit-card",
			feature = "recognizer-ssn",
			feature = "recognizer-ca-sin"
		)
	))]
	pub(super) fn append_reject(
		&mut self,
		text: &str,
		working_limit: usize,
		max_candidates: usize,
	) -> Result<bool, crate::http::Error> {
		if self.detector == FiniteBuiltin::CreditCard {
			return self
				.append_progress(text, working_limit, max_candidates, true)
				.map(|progress| progress.rejected);
		}
		self.append_fixed(text, working_limit)
	}

	fn append_fixed(
		&mut self,
		mut text: &str,
		working_limit: usize,
	) -> Result<bool, crate::http::Error> {
		while !text.is_empty() {
			let mut size = text
				.len()
				.min(SEMANTIC_QUANTUM)
				.min(working_limit.saturating_sub(self.retained_len()));
			while !text.is_char_boundary(size) {
				size -= 1;
			}
			if size == 0 {
				return Err(failure("finite builtin candidate text budget exceeded"));
			}
			let (part, rest) = text.split_at(size);
			text = rest;
			let (context, start) = self.context(part, working_limit)?;
			self.observed = self
				.observed
				.checked_add(part.len() as u64)
				.ok_or_else(|| {
					crate::http::Error::new(std::io::Error::other(
						"finite builtin stream text offset overflow",
					))
				})?;
			if pii::finite_has_final_match(self.detector, &context, start, false).map_err(failure)? {
				return Ok(true);
			}
			// Any future match beginning strictly before N-11 already has its right boundary.
			let mut keep = context
				.len()
				.saturating_sub(self.detector.reviewed_max_bytes())
				.max(start);
			keep = keep.max(delimiter_end(&context, start));
			while !context.is_char_boundary(keep) {
				keep -= 1;
			}
			self.commit(&context, keep);
		}
		Ok(false)
	}

	fn context(&self, part: &str, limit: usize) -> Result<(String, usize), crate::http::Error> {
		let size = self
			.retained_len()
			.checked_add(part.len())
			.filter(|size| *size <= limit)
			.ok_or_else(|| failure("finite builtin candidate text budget exceeded"))?;
		let mut context = String::with_capacity(size);
		if let Some(previous) = self.previous {
			context.push(previous);
		}
		let start = context.len();
		context.push_str(&self.tail);
		context.push_str(part);
		#[cfg(all(test, agw_all_builtin_recognizers))]
		record_allocation(context.len(), 0, self.retained_len(), Some(limit));
		Ok((context, start))
	}

	fn commit(&mut self, context: &str, keep: usize) {
		#[cfg(all(test, agw_all_builtin_recognizers))]
		record_allocation(
			context.len(),
			context.len() - keep
				+ context[..keep]
					.chars()
					.next_back()
					.map_or(0, char::len_utf8),
			self.retained_len(),
			None,
		);
		self.previous = context[..keep].chars().next_back();
		self.tail.clear();
		self.tail.push_str(&context[keep..]);
		self.committed = self.observed - self.tail.len() as u64;
	}

	/// Cards publish settled accepted spans, which can extend beyond the committed source
	/// frontier and grow a previously returned component. Fixed detectors return closed edits.
	#[cfg(all(
		test,
		any(
			feature = "recognizer-credit-card",
			feature = "recognizer-ssn",
			feature = "recognizer-ca-sin"
		)
	))]
	pub(super) fn append_mask(
		&mut self,
		text: &str,
		working_limit: usize,
		max_edits: usize,
	) -> Result<Vec<Range<u64>>, crate::http::Error> {
		self
			.append_progress(text, working_limit, max_edits, false)
			.map(|progress| progress.edits)
	}

	#[cfg(all(
		test,
		any(
			feature = "recognizer-credit-card",
			feature = "recognizer-ssn",
			feature = "recognizer-ca-sin"
		)
	))]
	fn append_progress(
		&mut self,
		mut text: &str,
		working_limit: usize,
		max_edits: usize,
		reject_on_match: bool,
	) -> Result<ScanProgress, crate::http::Error> {
		let mut edits = Vec::new();
		while !text.is_empty() {
			let mut size = text
				.len()
				.min(self.scan_quantum(max_edits))
				.min(working_limit.saturating_sub(self.retained_len()));
			while !text.is_char_boundary(size) {
				size -= 1;
			}
			if size == 0 {
				return Err(failure("finite builtin candidate text budget exceeded"));
			}
			let (part, rest) = text.split_at(size);
			let mut progress = self.scan_step(
				part,
				false,
				working_limit,
				if self.detector == FiniteBuiltin::CreditCard {
					max_edits
				} else {
					max_edits.saturating_sub(edits.len())
				},
			)?;
			loop {
				if progress.rejected {
					return Ok(progress);
				}
				if self.detector == FiniteBuiltin::CreditCard {
					for edit in progress.edits {
						if extend_component(edits.last_mut(), &edit) {
							continue;
						}
						if edits.len() >= max_edits {
							return Err(failure("finite builtin edit result limit exceeded"));
						}
						edits.push(edit);
					}
				} else {
					edits.extend(progress.edits);
				}
				if !self.has_pending_work() {
					break;
				}
				progress = self.resume_card(reject_on_match, max_edits)?;
			}
			text = rest;
		}
		Ok(ScanProgress {
			edits,
			rejected: false,
		})
	}

	pub(super) fn begin_finish_mask(
		&mut self,
		working_limit: usize,
		max_edits: usize,
	) -> Result<Vec<Range<u64>>, crate::http::Error> {
		self
			.scan_step("", true, working_limit, max_edits)
			.map(|progress| progress.edits)
	}
	#[cfg(all(
		test,
		any(
			feature = "recognizer-credit-card",
			feature = "recognizer-ssn",
			feature = "recognizer-ca-sin"
		)
	))]
	pub(super) fn finish_mask(
		&mut self,
		working_limit: usize,
		max_edits: usize,
	) -> Result<Vec<Range<u64>>, crate::http::Error> {
		let mut edits = self.begin_finish_mask(working_limit, max_edits)?;
		while self.has_pending_work() {
			for edit in self.resume_card(false, max_edits)?.edits {
				if extend_component(edits.last_mut(), &edit) {
					continue;
				}
				if edits.len() >= max_edits {
					return Err(failure("finite builtin edit result limit exceeded"));
				}
				edits.push(edit);
			}
		}
		Ok(edits)
	}

	fn scan_step(
		&mut self,
		part: &str,
		terminal: bool,
		working_limit: usize,
		max_edits: usize,
	) -> Result<ScanProgress, crate::http::Error> {
		if self.has_pending_work() {
			return Err(failure("finite card drain still pending"));
		}
		let (context, start) = self.context(part, working_limit)?;
		let base = self.committed;
		self.observed = self
			.observed
			.checked_add(part.len() as u64)
			.ok_or_else(|| failure("finite builtin stream text offset overflow"))?;

		let mut keep = if terminal {
			context.len()
		} else {
			context
				.len()
				.saturating_sub(self.detector.reviewed_max_bytes())
				.max(start)
		};
		while !context.is_char_boundary(keep) {
			keep -= 1;
		}
		keep = keep.max(delimiter_end(&context, start));
		if self.detector == FiniteBuiltin::CreditCard {
			self.tail = String::new();
			self.previous = None;
			self.card_drain = Some(Box::new(CardDrainState {
				context,
				start,
				base,
				target: keep,
				terminal,
				#[cfg(all(test, agw_all_builtin_recognizers))]
				allocation_limit: working_limit,
			}));
			return Ok(ScanProgress {
				edits: Vec::new(),
				rejected: false,
			});
		}
		let spans = pii::finite_final_spans(self.detector, &context, start, terminal, max_edits)
			.map_err(failure)?;
		for span in spans.iter().rev() {
			if span.start < keep && keep < span.end {
				keep = span.start;
			}
		}

		let edits = spans
			.into_iter()
			.filter(|span| span.end <= keep)
			.map(|span| (base + (span.start - start) as u64)..(base + (span.end - start) as u64))
			.collect();
		self.commit(&context, keep);
		if terminal {
			self.previous = None;
		}
		Ok(ScanProgress {
			edits,
			rejected: false,
		})
	}

	/// Only genuine choice completion or DONE may supply the final right boundary.
	pub(super) fn begin_finish_reject(
		&mut self,
		working_limit: usize,
		max_candidates: usize,
	) -> Result<bool, crate::http::Error> {
		if self.detector == FiniteBuiltin::CreditCard {
			return self
				.scan_step("", true, working_limit, max_candidates)
				.map(|progress| progress.rejected);
		}
		self.finish_fixed(working_limit)
	}
	#[cfg(all(
		test,
		any(
			feature = "recognizer-credit-card",
			feature = "recognizer-ssn",
			feature = "recognizer-ca-sin"
		)
	))]
	pub(super) fn finish_reject(
		&mut self,
		working_limit: usize,
		max_candidates: usize,
	) -> Result<bool, crate::http::Error> {
		if self.begin_finish_reject(working_limit, max_candidates)? {
			return Ok(true);
		}
		while self.has_pending_work() {
			if self.resume_card(true, max_candidates)?.rejected {
				return Ok(true);
			}
		}
		Ok(false)
	}

	fn finish_fixed(&mut self, working_limit: usize) -> Result<bool, crate::http::Error> {
		let (context, start) = self.context("", working_limit)?;
		if pii::finite_has_final_match(self.detector, &context, start, true).map_err(failure)? {
			return Ok(true);
		}
		self.tail.clear();
		self.previous = None;
		self.committed = self.observed;
		Ok(false)
	}
	// Keep existing fixed-detector test fixtures concise; production always supplies budgets.
	#[cfg(all(test, any(feature = "recognizer-ssn", feature = "recognizer-ca-sin")))]
	pub(super) fn append(&mut self, text: &str) -> Result<bool, crate::http::Error> {
		self.append_reject(text, usize::MAX, usize::MAX)
	}

	#[cfg(all(test, any(feature = "recognizer-ssn", feature = "recognizer-ca-sin")))]
	pub(super) fn finish(&mut self) -> bool {
		self
			.finish_reject(usize::MAX, usize::MAX)
			.expect("test frontier completion")
	}
}

/// Extend only the last strictly overlapping component, preserving its first source byte.
/// Adjacent components keep distinct markers. Callers charge a slot only when this returns false.
pub(super) fn extend_component(last: Option<&mut Range<u64>>, next: &Range<u64>) -> bool {
	if let Some(last) = last
		&& next.start < last.end
	{
		debug_assert!(
			next.start >= last.start,
			"accepted starts are source-ordered"
		);
		last.end = last.end.max(next.end);
		true
	} else {
		false
	}
}

fn failure(reason: &'static str) -> crate::http::Error {
	crate::http::Error::new(std::io::Error::other(reason))
}

#[cfg(all(test, feature = "recognizer-ssn"))]
#[path = "finite/ssn_tests.rs"]
mod ssn_tests;

#[cfg(all(test, feature = "recognizer-ca-sin"))]
#[path = "finite/sin_tests.rs"]
mod sin_tests;

#[cfg(all(test, feature = "recognizer-credit-card"))]
#[path = "finite/card_tests.rs"]
mod card_tests;

/// Test-only logical-byte observations at the actual copy sites. These include
/// retained source, live context and replacement tail; they do not measure spare
/// String capacity, allocator bookkeeping or process RSS.
#[cfg(all(test, agw_all_builtin_recognizers))]
mod allocation_observer {
	#[derive(Clone, Copy, Debug)]
	pub(in crate::llm::policy) struct FiniteAllocationScope {
		pub(in crate::llm::policy) aggregate_retained: usize,
		pub(in crate::llm::policy) budget: usize,
		pub(in crate::llm::policy) working_limit: usize,
		pub(in crate::llm::policy) finishing: bool,
		pub(in crate::llm::policy) context_retained: bool,
	}
	#[derive(Clone, Copy, Debug)]
	pub(in crate::llm::policy) struct FiniteAllocation {
		pub(in crate::llm::policy) scope: Option<FiniteAllocationScope>,
		pub(in crate::llm::policy) context_bytes: usize,
		pub(in crate::llm::policy) replacement_bytes: usize,
		pub(in crate::llm::policy) retained_bytes: usize,
		pub(in crate::llm::policy) allocation_limit: usize,
	}
	thread_local! {
		static ALLOCATION_OBSERVER: std::cell::RefCell<Option<(Option<FiniteAllocationScope>, Vec<FiniteAllocation>)>> = const { std::cell::RefCell::new(None) };
	}
	pub(in crate::llm::policy) fn start_allocation_observation() {
		ALLOCATION_OBSERVER.with(|observer| *observer.borrow_mut() = Some((None, Vec::new())));
	}
	pub(in crate::llm::policy) fn take_allocation_observations() -> Vec<FiniteAllocation> {
		ALLOCATION_OBSERVER.with(|observer| {
			observer
				.borrow_mut()
				.take()
				.map_or_else(Vec::new, |(_, records)| records)
		})
	}
	pub(in crate::llm::policy) fn set_allocation_scope(scope: FiniteAllocationScope) {
		ALLOCATION_OBSERVER.with(|observer| {
			if let Some((current, _)) = observer.borrow_mut().as_mut() {
				*current = Some(scope);
			}
		});
	}
	pub(super) fn record_allocation(
		context_bytes: usize,
		replacement_bytes: usize,
		retained_bytes: usize,
		allocation_limit: Option<usize>,
	) {
		ALLOCATION_OBSERVER.with(|observer| {
			if let Some((scope, records)) = observer.borrow_mut().as_mut() {
				let allocation_limit = allocation_limit.unwrap_or_else(|| {
					if let Some(scope) = scope
						&& scope.context_retained
					{
						return scope.working_limit;
					}
					records
						.last()
						.expect("context observed before commit")
						.allocation_limit
				});
				records.push(FiniteAllocation {
					scope: *scope,
					context_bytes,
					replacement_bytes,
					retained_bytes,
					allocation_limit,
				});
			}
		});
	}
}

/// All reviewed finite patterns exclude actual `>` from their bodies. It also
/// supplies real right context; suffixes after it retain their ordinary proof.
fn delimiter_end(context: &str, start: usize) -> usize {
	context[start..]
		.rfind('>')
		.map_or(start, |at| start + at + 1)
}

#[cfg(all(test, agw_all_builtin_recognizers))]
#[path = "finite/finite_delimiter_tests.rs"]
mod finite_delimiter_tests;
