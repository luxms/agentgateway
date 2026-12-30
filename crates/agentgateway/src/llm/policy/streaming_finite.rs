//! Finite commitment frontier for the reviewed SSN and Canadian SIN recognizers, not arbitrary regexes.

use std::ops::Range;

use super::pii;

pub(super) const SEMANTIC_QUANTUM: usize = 4096;
/// The closed set whose ASCII width and Unicode boundary behavior have been reviewed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum StreamingBuiltin {
	Ssn,
	CaSin,
}

impl StreamingBuiltin {
	pub(super) fn marker(self) -> &'static str {
		match self {
			Self::Ssn => "<SSN>",
			Self::CaSin => "<CA_SIN>",
		}
	}

	fn reviewed_max_bytes(self) -> usize {
		// Both original recognizers use only ASCII digit bodies and separators.
		match self {
			Self::Ssn | Self::CaSin => 11,
		}
	}
}

pub(super) struct FiniteCommitState {
	detector: StreamingBuiltin,
	// `tail` starts at committed; `previous` is the actual scalar immediately before it.
	tail: String,
	previous: Option<char>,
	observed: u64,
	committed: u64,
}

impl FiniteCommitState {
	pub(super) fn new(detector: StreamingBuiltin) -> Self {
		Self {
			detector,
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

	/// True means a match has its real right boundary and must be rejected.
	pub(super) fn append(&mut self, mut text: &str) -> Result<bool, crate::http::Error> {
		while !text.is_empty() {
			let mut size = text.len().min(SEMANTIC_QUANTUM);
			while !text.is_char_boundary(size) {
				size -= 1;
			}
			let (part, rest) = text.split_at(size);
			text = rest;
			let (context, start) = self.context(part, usize::MAX)?;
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
		Ok((context, start))
	}

	fn commit(&mut self, context: &str, keep: usize) {
		self.previous = context[..keep].chars().next_back();
		self.tail.clear();
		self.tail.push_str(&context[keep..]);
		self.committed = self.observed - self.tail.len() as u64;
	}

	/// Emit only complete edits before a cut that no finalized overlap crosses.
	pub(super) fn append_mask(
		&mut self,
		mut text: &str,
		working_limit: usize,
		max_edits: usize,
	) -> Result<Vec<Range<u64>>, crate::http::Error> {
		let mut edits = Vec::new();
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
			edits.extend(self.mask_step(
				part,
				false,
				working_limit,
				max_edits.saturating_sub(edits.len()),
			)?);
			text = rest;
		}
		Ok(edits)
	}

	pub(super) fn finish_mask(
		&mut self,
		working_limit: usize,
		max_edits: usize,
	) -> Result<Vec<Range<u64>>, crate::http::Error> {
		self.mask_step("", true, working_limit, max_edits)
	}

	fn mask_step(
		&mut self,
		part: &str,
		terminal: bool,
		working_limit: usize,
		max_edits: usize,
	) -> Result<Vec<Range<u64>>, crate::http::Error> {
		let (context, start) = self.context(part, working_limit)?;
		let base = self.committed;
		self.observed = self
			.observed
			.checked_add(part.len() as u64)
			.ok_or_else(|| failure("finite builtin stream text offset overflow"))?;
		let spans = pii::finite_final_spans(self.detector, &context, start, terminal, max_edits)
			.map_err(failure)?;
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
		// Spans are sorted and coalesced; walk backwards so a retreat can never split an edit.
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
		Ok(edits)
	}

	/// Only genuine choice completion or DONE may supply the final right boundary.
	pub(super) fn finish(&mut self) -> bool {
		let mut context = String::with_capacity(self.retained_len());
		if let Some(previous) = self.previous {
			context.push(previous);
		}
		let start = context.len();
		context.push_str(&self.tail);
		if pii::finite_has_final_match(self.detector, &context, start, true) {
			return true;
		}
		self.tail.clear();
		self.previous = None;
		self.committed = self.observed;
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
