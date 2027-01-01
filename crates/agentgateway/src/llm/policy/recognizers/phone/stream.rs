//! One persistent raw phone iterator and one resumable whole-candidate evaluator.
//! Raw prefixes are consumed even when the shared regional/DP evaluator finds nothing.

use std::borrow::Cow;
use std::ops::Range;

use super::pii::{MAX_PHONE_WORK_BYTES, PHONE, PHONE_CANDIDATE_RE, PhoneCandidateEvaluation};

// 4-byte preceding scalar + optional ASCII prefix + first ASCII digit + 255
// possible four-byte tail scalars. Current Unicode Zs tables require fewer bytes.
const MAX_RAW_BYTES: usize = 1026;
const QUANTUM: usize = 4096;

/// A real `>` closes every earlier candidate, but may itself be the raw
/// prefix of a future candidate. Release can pass it while raw search retains it.
#[derive(Clone, Copy)]
struct Target {
	raw_start_cut: u64,
	privacy_end: u64,
}

struct Candidate {
	evaluation: PhoneCandidateEvaluation<'static>,
	source_start: u64,
	raw_end: u64,
	charge: usize,
}

pub(super) struct PhoneProgress {
	pub(super) edits: Vec<Range<u64>>,
	pub(super) rejected: bool,
	pub(super) evaluated_row: bool,
}
impl PhoneProgress {
	fn idle() -> Self {
		Self {
			edits: Vec::new(),
			rejected: false,
			evaluated_row: false,
		}
	}
}

pub(super) struct PhoneCommitState {
	// Includes the actual preceding scalar after compaction. `base` identifies byte0.
	source: String,
	base: u64,
	observed: u64,
	committed: u64,
	raw_cursor: u64,
	target: Option<Target>,
	terminal: bool,
	candidate: Option<Candidate>,
}

impl PhoneCommitState {
	pub(super) fn new() -> Self {
		Self {
			source: String::new(),
			base: 0,
			observed: 0,
			committed: 0,
			raw_cursor: 0,
			target: None,
			terminal: false,
			candidate: None,
		}
	}
	pub(super) fn observed(&self) -> u64 {
		self.observed
	}
	pub(super) fn committed(&self) -> u64 {
		self.committed
	}
	/// Source bytes share B across channels. One active operation has a separately
	/// derived workspace cap; the scheduler must drain it before switching channels.
	pub(super) fn retained_len(&self) -> usize {
		self.source.len()
	}
	pub(super) fn work_charge(&self) -> usize {
		self.candidate.as_ref().map_or(0, |c| c.charge)
	}
	pub(super) fn scan_quantum(&self) -> usize {
		QUANTUM
	}
	pub(super) fn input_capacity(&self, budget: usize) -> usize {
		QUANTUM.min(budget.saturating_sub(self.source.len()))
	}
	pub(super) fn has_pending(&self) -> bool {
		self.target.is_some()
	}

	pub(super) fn begin(&mut self, text: &str, budget: usize) -> Result<(), crate::http::Error> {
		if self.has_pending() || self.terminal {
			return Err(error("phone scanner operation already pending or finished"));
		}
		let next = self
			.observed
			.checked_add(text.len() as u64)
			.ok_or_else(|| error("phone source offset overflow"))?;
		if self
			.source
			.len()
			.checked_add(text.len())
			.is_none_or(|size| size > budget)
		{
			return Err(error("phone source budget exceeded"));
		}
		// In-place growth; no second context String or candidate copy is constructed here.
		self.source.push_str(text);
		self.observed = next;
		let threshold = self
			.observed
			.saturating_sub(MAX_RAW_BYTES as u64)
			.max(self.base);
		let mut at = self.local(threshold)?;
		while !self.source.is_char_boundary(at) {
			at -= 1;
		}
		let width_cut = self.base + at as u64;
		let mut target = Target {
			raw_start_cut: width_cut,
			privacy_end: width_cut.max(self.committed),
		};
		if let Some(delimiter) = self.source.rfind('>') {
			// Capture 2 cannot span `>`; a raw match beginning ON it is still
			// provisional. Never derive its settlement from the release frontier.
			let delimiter = self.base + delimiter as u64;
			target.raw_start_cut = target.raw_start_cut.max(delimiter);
			target.privacy_end = target.privacy_end.max(delimiter + 1);
		}
		self.target = Some(target);
		Ok(())
	}
	pub(super) fn begin_finish(&mut self, budget: usize) -> Result<(), crate::http::Error> {
		if self.has_pending() || self.terminal {
			return Err(error("phone scanner operation already pending or finished"));
		}
		self.check_budget(budget)?;
		self.terminal = true;
		self.target = Some(Target {
			raw_start_cut: self.observed,
			privacy_end: self.observed,
		});
		Ok(())
	}

	/// At most one actual DP row. Candidate preparation and no-match commitment
	/// are separate steps; genuine EOF drains any remaining raw matches the same way.
	pub(super) fn resume(
		&mut self,
		reject: bool,
		budget: usize,
		max_edits: usize,
	) -> Result<PhoneProgress, crate::http::Error> {
		let Some(target) = self.target else {
			return Ok(PhoneProgress::idle());
		};
		self.check_budget(budget)?;
		if let Some(candidate) = self.candidate.as_mut() {
			let evaluated_row = !candidate.evaluation.is_complete();
			if evaluated_row && !candidate.evaluation.resume_row(&PHONE) {
				return Ok(PhoneProgress {
					evaluated_row,
					..PhoneProgress::idle()
				});
			}
			let count = candidate
				.evaluation
				.result_count()
				.ok_or_else(|| error("phone evaluator incomplete"))?;
			if reject && count > 0 {
				return Ok(PhoneProgress {
					rejected: true,
					evaluated_row,
					..PhoneProgress::idle()
				});
			}
			if count > max_edits {
				return Err(error("phone candidate edit limit exceeded"));
			}
			let candidate = self.candidate.take().expect("active candidate");
			let results = candidate
				.evaluation
				.finish()
				.ok_or_else(|| error("phone evaluator incomplete"))?;
			let mut edits = Vec::with_capacity(count);
			for result in results {
				let start = candidate
					.source_start
					.checked_add(result.start as u64)
					.ok_or_else(|| error("phone result offset overflow"))?;
				let end = candidate
					.source_start
					.checked_add(result.end as u64)
					.ok_or_else(|| error("phone result offset overflow"))?;
				if start >= end || end > candidate.raw_end {
					return Err(error("phone result range invalid"));
				}
				edits.push(start..end);
			}
			self.commit(target.privacy_end.min(candidate.raw_end))?;
			return Ok(PhoneProgress {
				edits,
				rejected: false,
				evaluated_row,
			});
		}

		// The cursor can remain on a released `>`: that byte is still an
		// unconsumed prefix for capture 2 in the unchanged raw pattern.
		let at = self.local(self.raw_cursor)?;
		let Some(captures) = PHONE_CANDIDATE_RE.captures_at(&self.source, at) else {
			self.finish_target(target)?;
			return Ok(PhoneProgress::idle());
		};
		let raw = captures
			.get(0)
			.ok_or_else(|| error("phone raw capture missing"))?;
		let raw_start = self
			.base
			.checked_add(raw.start() as u64)
			.ok_or_else(|| error("phone source offset overflow"))?;
		if !self.terminal && raw_start >= target.raw_start_cut {
			self.finish_target(target)?;
			return Ok(PhoneProgress::idle());
		}
		let run = captures
			.get(2)
			.ok_or_else(|| error("phone candidate capture missing"))?;
		let raw_end = self
			.base
			.checked_add(raw.end() as u64)
			.ok_or_else(|| error("phone source offset overflow"))?;
		let source_start = self
			.base
			.checked_add(run.start() as u64)
			.ok_or_else(|| error("phone source offset overflow"))?;
		let charge = PhoneCandidateEvaluation::owned_charge(run.as_str())
			.ok_or_else(|| error("phone evaluator charge overflow"))?;
		if charge > MAX_PHONE_WORK_BYTES {
			return Err(error("phone evaluator workspace limit exceeded"));
		}
		let candidate = run.as_str().to_owned();
		self.raw_cursor = raw_end; // Before validation, exactly as captures_iter consumes it.
		self.candidate = Some(Candidate {
			evaluation: PhoneCandidateEvaluation::new(Cow::Owned(candidate), 0),
			source_start,
			raw_end,
			charge,
		});
		Ok(PhoneProgress::idle())
	}

	fn check_budget(&self, budget: usize) -> Result<(), crate::http::Error> {
		if self.retained_len() > budget {
			return Err(error("phone working budget exceeded"));
		}
		Ok(())
	}
	fn local(&self, position: u64) -> Result<usize, crate::http::Error> {
		position
			.checked_sub(self.base)
			.and_then(|at| usize::try_from(at).ok())
			.filter(|at| *at <= self.source.len())
			.ok_or_else(|| error("phone source cursor invalid"))
	}
	fn finish_target(&mut self, target: Target) -> Result<(), crate::http::Error> {
		self.raw_cursor = self.raw_cursor.max(target.raw_start_cut);
		self.commit(target.privacy_end)?;
		self.target = None;
		if self.terminal {
			self.source = String::new();
			self.base = self.observed;
		}
		Ok(())
	}
	fn commit(&mut self, target: u64) -> Result<(), crate::http::Error> {
		let at = self.local(target)?;
		if target < self.committed || !self.source.is_char_boundary(at) {
			return Err(error("phone commitment invalid"));
		}
		self.committed = target;
		// Keep the true predecessor. Ordinary raw cutoffs search after it;
		// only a released `>` may remain searchable at byte 0. It cannot start
		// capture 2 via the pattern's ^ alternative, so compaction cannot invent
		// an original start of input.
		let keep = self.source[..at]
			.char_indices()
			.next_back()
			.map_or(0, |(index, _)| index);
		self.source.drain(..keep);
		self.base = self
			.base
			.checked_add(keep as u64)
			.ok_or_else(|| error("phone source offset overflow"))?;
		Ok(())
	}
}

fn error(reason: &'static str) -> crate::http::Error {
	crate::http::Error::new(std::io::Error::other(reason))
}

#[cfg(test)]
#[path = "stream/tests.rs"]
mod tests;

#[cfg(test)]
#[path = "stream/phone_delimiter_tests.rs"]
mod phone_delimiter_tests;
