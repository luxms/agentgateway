//! Finite commitment frontier for the existing SSN recognizer, not arbitrary regexes.

use super::pii;

pub(super) const SEMANTIC_QUANTUM: usize = 4096;
const MAX_MATCH_BYTES: usize = 11;

#[derive(Default)]
pub(super) struct SsnCommitState {
	// `tail` starts at committed; `previous` is the actual scalar immediately before it.
	tail: String,
	previous: Option<char>,
	observed: u64,
	committed: u64,
}

impl SsnCommitState {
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
			let mut context = String::with_capacity(self.retained_len() + part.len());
			if let Some(previous) = self.previous {
				context.push(previous);
			}
			let start = context.len();
			context.push_str(&self.tail);
			context.push_str(part);
			self.observed = self
				.observed
				.checked_add(part.len() as u64)
				.ok_or_else(|| {
					crate::http::Error::new(std::io::Error::other("SSN stream text offset overflow"))
				})?;
			if pii::ssn_has_final_match(&context, start, false) {
				return Ok(true);
			}
			// Any future match beginning strictly before N-11 already has its right boundary.
			let mut keep = context.len().saturating_sub(MAX_MATCH_BYTES).max(start);
			while !context.is_char_boundary(keep) {
				keep -= 1;
			}
			self.previous = context[..keep].chars().next_back();
			self.tail.clear();
			self.tail.push_str(&context[keep..]);
			self.committed = self.observed - self.tail.len() as u64;
		}
		Ok(false)
	}

	/// Only genuine choice completion or DONE may supply the final right boundary.
	pub(super) fn finish(&mut self) -> bool {
		let mut context = String::with_capacity(self.retained_len());
		if let Some(previous) = self.previous {
			context.push(previous);
		}
		let start = context.len();
		context.push_str(&self.tail);
		if pii::ssn_has_final_match(&context, start, true) {
			return true;
		}
		self.tail.clear();
		self.previous = None;
		self.committed = self.observed;
		false
	}
}

#[cfg(test)]
mod tests;
