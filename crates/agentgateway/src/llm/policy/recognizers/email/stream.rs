//! Exact incremental interpretation of pii::email_recognizer::EMAIL_PATTERN.
//! Candidates are source offsets, not copied text or an invented address-length limit.

use std::ops::Range;

use super::pii::{EMAIL_MIN_MATCH_BYTES, email_domain_char, email_local_char};
use super::streaming_finite::SEMANTIC_QUANTUM;

#[derive(Clone, Copy)]
enum DomainPhase {
	Initial,
	FirstLabel,
	Dot,
	ValidLabel,
}

#[derive(Clone, Copy)]
struct Domain {
	start: u64,
	fallback: Option<u64>,
	phase: DomainPhase,
	valid_end: Option<u64>,
}

#[derive(Clone, Copy)]
enum State {
	Search(Option<u64>),
	Domain(Domain),
}

pub(super) struct EmailCommitState {
	state: State,
	observed: u64,
	committed: u64,
}

impl Default for EmailCommitState {
	fn default() -> Self {
		Self::new()
	}
}

impl EmailCommitState {
	pub(super) fn new() -> Self {
		Self {
			state: State::Search(None),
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
		usize::try_from(self.observed - self.committed).unwrap_or(usize::MAX)
	}
	pub(super) fn open_component_start(&self) -> Option<u64> {
		match self.state {
			State::Domain(d) if d.valid_end.is_some() => Some(d.start),
			_ => None,
		}
	}
	pub(super) fn scan_quantum(&self, limit: usize) -> usize {
		// An existing component can produce the first update after one byte; every new
		// match needs at least five. Four permits one complete non-ASCII delimiter at K=1.
		limit
			.saturating_mul(EMAIL_MIN_MATCH_BYTES)
			.saturating_sub(EMAIL_MIN_MATCH_BYTES - 1)
			.clamp(4, SEMANTIC_QUANTUM)
	}

	pub(super) fn append_reject(
		&mut self,
		text: &str,
		working_limit: usize,
		max_updates: usize,
	) -> Result<bool, crate::http::Error> {
		self
			.append(text, working_limit, max_updates, true)
			.map(|(_, rejected)| rejected)
	}
	pub(super) fn append_mask(
		&mut self,
		text: &str,
		working_limit: usize,
		max_updates: usize,
	) -> Result<Vec<Range<u64>>, crate::http::Error> {
		self
			.append(text, working_limit, max_updates, false)
			.map(|(edits, _)| edits)
	}

	fn append(
		&mut self,
		text: &str,
		working_limit: usize,
		max_updates: usize,
		reject: bool,
	) -> Result<(Vec<Range<u64>>, bool), crate::http::Error> {
		let mut edits: Vec<Range<u64>> = Vec::new();
		for scalar in text.chars() {
			let start = self.observed;
			let end = start
				.checked_add(scalar.len_utf8() as u64)
				.ok_or_else(|| failure("email stream source offset overflow"))?;
			let update = self.step(scalar, start, end);
			self.observed = end;
			self.committed = match self.state {
				State::Search(run) => run.unwrap_or(end),
				State::Domain(domain) => domain.valid_end.unwrap_or(domain.start),
			};
			if self.retained_len() > working_limit {
				return Err(failure("email unresolved source budget exceeded"));
			}
			if let Some(update) = update {
				if max_updates == 0 {
					return Err(failure("email component update limit exceeded"));
				}
				if reject {
					return Ok((Vec::new(), true));
				}
				if let Some(last) = edits.last_mut()
					&& last.start == update.start
				{
					last.end = update.end;
				} else {
					if edits.len() >= max_updates {
						return Err(failure("email component update limit exceeded"));
					}
					edits.push(update);
				}
			}
		}
		Ok((edits, false))
	}

	/// Each scalar is processed once, or once more after domain failure. The only
	/// prior scalar requiring reinterpretation is a pending dot, represented by its offset.
	fn step(&mut self, c: char, start: u64, end: u64) -> Option<Range<u64>> {
		if let State::Domain(mut domain) = self.state {
			match domain.phase {
				DomainPhase::Initial if email_domain_char(c) => {
					domain.fallback = Some(start);
					domain.phase = DomainPhase::FirstLabel;
					self.state = State::Domain(domain);
					return None;
				},
				DomainPhase::FirstLabel | DomainPhase::ValidLabel if email_domain_char(c) => {
					if domain.valid_end.is_some() {
						domain.valid_end = Some(end);
					}
					self.state = State::Domain(domain);
					return domain.valid_end.map(|end| domain.start..end);
				},
				DomainPhase::FirstLabel | DomainPhase::ValidLabel if c == '.' => {
					domain.phase = DomainPhase::Dot;
					self.state = State::Domain(domain);
					return None;
				},
				DomainPhase::Dot if email_domain_char(c) => {
					domain.phase = DomainPhase::ValidLabel;
					domain.valid_end = Some(end);
					self.state = State::Domain(domain);
					return Some(domain.start..end);
				},
				_ => {
					let run = match domain.valid_end {
						// Resume captures_iter at its real match end, never inside consumed domain.
						Some(valid_end) if matches!(domain.phase, DomainPhase::Dot) => Some(valid_end),
						Some(_) => None,
						None => domain.fallback,
					};
					self.state = State::Search(run);
				},
			}
		}
		let State::Search(mut run) = self.state else {
			unreachable!("domain handled above")
		};
		if email_local_char(c) {
			run.get_or_insert(start);
			self.state = State::Search(run);
		} else if c == '@' && run.is_some() {
			self.state = State::Domain(Domain {
				start: run.unwrap(),
				fallback: None,
				phase: DomainPhase::Initial,
				valid_end: None,
			});
		} else {
			self.state = State::Search(None);
		}
		None
	}

	pub(super) fn finish_reject(
		&mut self,
		_working_limit: usize,
		_max_updates: usize,
	) -> Result<bool, crate::http::Error> {
		let rejected = self.open_component_start().is_some();
		self.state = State::Search(None);
		self.committed = self.observed;
		Ok(rejected)
	}
	pub(super) fn finish_mask(
		&mut self,
		_working_limit: usize,
		_max_updates: usize,
	) -> Result<Vec<Range<u64>>, crate::http::Error> {
		self.state = State::Search(None);
		self.committed = self.observed;
		Ok(Vec::new())
	}
}

fn failure(reason: &'static str) -> crate::http::Error {
	crate::http::Error::new(std::io::Error::other(reason))
}

#[cfg(test)]
#[path = "stream/tests.rs"]
mod tests;
