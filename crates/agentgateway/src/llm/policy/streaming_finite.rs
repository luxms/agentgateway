//! Finite commitment frontier for the reviewed SSN, Canadian SIN and credit-card recognizers, not arbitrary regexes.

use std::ops::Range;

use super::pii;

pub(super) const SEMANTIC_QUANTUM: usize = 4096;
#[cfg(test)]
use allocation_observer::record_allocation;
#[cfg(test)]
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

struct ScanProgress {
	edits: Vec<Range<u64>>,
	rejected: bool,
}

pub(super) struct FiniteCommitState {
	detector: FiniteBuiltin,
	card_scanner: Option<pii::CardScanner>,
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
		self.tail.len() + self.previous.map_or(0, char::len_utf8)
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

	/// Card rejection needs one settled accepted match; it need not close the entire overlap chain.
	/// SSN/SIN retain their proven fixed-width early rejection behavior.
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
			if pii::finite_has_final_match(self.detector, &context, start, false) {
				return Ok(true);
			}
			// Any future match beginning strictly before N-11 already has its right boundary.
			let mut keep = context
				.len()
				.saturating_sub(self.detector.reviewed_max_bytes())
				.max(start);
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
		#[cfg(test)]
		record_allocation(context.len(), 0, self.retained_len(), Some(limit));
		Ok((context, start))
	}

	fn commit(&mut self, context: &str, keep: usize) {
		#[cfg(test)]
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
			let progress = self.scan_step(
				part,
				false,
				working_limit,
				if self.detector == FiniteBuiltin::CreditCard {
					max_edits
				} else {
					max_edits.saturating_sub(edits.len())
				},
				reject_on_match,
			)?;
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
			text = rest;
		}
		Ok(ScanProgress {
			edits,
			rejected: false,
		})
	}

	pub(super) fn finish_mask(
		&mut self,
		working_limit: usize,
		max_edits: usize,
	) -> Result<Vec<Range<u64>>, crate::http::Error> {
		self
			.scan_step("", true, working_limit, max_edits, false)
			.map(|progress| progress.edits)
	}

	fn scan_step(
		&mut self,
		part: &str,
		terminal: bool,
		working_limit: usize,
		max_edits: usize,
		reject_on_match: bool,
	) -> Result<ScanProgress, crate::http::Error> {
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
		if self.detector == FiniteBuiltin::CreditCard {
			let stable_end = base
				.checked_add((keep - start) as u64)
				.ok_or_else(|| failure("finite builtin stream text offset overflow"))?;
			let edits = self
				.card_scanner
				.as_mut()
				.expect("card detector owns its scanner")
				.scan(&context, start, base, stable_end, terminal, max_edits)
				.map_err(failure)?;
			if reject_on_match && !edits.is_empty() {
				return Ok(ScanProgress {
					edits: Vec::new(),
					rejected: true,
				});
			}
			// Every pattern has consumed all starts before S; raw cursors preserve skipped
			// invalid matches even when S cuts through their source interval.
			self.commit(&context, keep);
			if terminal {
				self.previous = None;
			}
			return Ok(ScanProgress {
				edits,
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
	pub(super) fn finish_reject(
		&mut self,
		working_limit: usize,
		max_candidates: usize,
	) -> Result<bool, crate::http::Error> {
		if self.detector == FiniteBuiltin::CreditCard {
			return self
				.scan_step("", true, working_limit, max_candidates, true)
				.map(|progress| progress.rejected);
		}
		self.finish_fixed(working_limit)
	}

	fn finish_fixed(&mut self, working_limit: usize) -> Result<bool, crate::http::Error> {
		let (context, start) = self.context("", working_limit)?;
		if pii::finite_has_final_match(self.detector, &context, start, true) {
			return Ok(true);
		}
		self.tail.clear();
		self.previous = None;
		self.committed = self.observed;
		Ok(false)
	}
	// Keep existing fixed-detector test fixtures concise; production always supplies budgets.
	#[cfg(test)]
	pub(super) fn append(&mut self, text: &str) -> Result<bool, crate::http::Error> {
		self.append_reject(text, usize::MAX, usize::MAX)
	}

	#[cfg(test)]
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

#[cfg(test)]
mod ssn_tests;

#[cfg(test)]
mod sin_tests;

#[cfg(test)]
mod card_tests;

/// Test-only logical-byte observations at the actual copy sites. These include
/// retained source, live context and replacement tail; they do not measure spare
/// String capacity, allocator bookkeeping or process RSS.
#[cfg(test)]
mod allocation_observer {
	#[derive(Clone, Copy, Debug)]
	pub(in crate::llm::policy) struct FiniteAllocationScope {
		pub(in crate::llm::policy) aggregate_retained: usize,
		pub(in crate::llm::policy) budget: usize,
		pub(in crate::llm::policy) working_limit: usize,
		pub(in crate::llm::policy) finishing: bool,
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
