//! Native GenerateContent destinations for the shared committed-stream scheduler.
//! Text stays in pending events; only bounded identities and metadata outlive them.

use std::collections::BTreeSet;
use std::ops::Range;

use serde_json::Value;

use super::generate_content_events::{Destination, GenerateContentEventState, Key};

type Error = crate::http::Error;
fn error(reason: &'static str) -> Error {
	Error::new(std::io::Error::other(reason))
}

pub(super) struct Field {
	pub key: Key,
	pub destination: Destination,
	pub source: Range<u64>,
}
pub(super) enum Work {
	Text(Field),
	Finish(Key),
}
pub(super) struct Observation {
	pub work: Vec<Work>,
}
pub(super) struct GenerateContentInspection {
	protocol: GenerateContentEventState,
	changed: BTreeSet<Key>,
}
impl GenerateContentInspection {
	pub(super) fn new(limit: usize) -> Self {
		Self {
			protocol: GenerateContentEventState::new_incremental(limit),
			changed: BTreeSet::new(),
		}
	}
	pub(super) fn observe(
		&mut self,
		value: &Value,
		event: u64,
		name: Option<&[u8]>,
	) -> Result<Observation, Error> {
		if name.is_some_and(|name| !matches!(name, b"" | b"message" | b"event")) {
			return Err(error("unsupported GenerateContent SSE event name"));
		}
		let event =
			usize::try_from(event).map_err(|_| error("GenerateContent event ordinal overflow"))?;
		self.protocol.observe(value, event)?;
		for key in &self.protocol.newly_immutable {
			if self.changed.contains(key) {
				return Err(error(
					"GenerateContent metadata forbids previously streamed text mutation",
				));
			}
		}
		let copies = self.protocol.take_copies();
		let count = copies.len();
		let mut finished = self.protocol.take_finished().into_iter().peekable();
		let mut work = Vec::new();
		for (ordinal, copy) in copies.into_iter().enumerate() {
			while finished
				.peek()
				.is_some_and(|(before, _)| *before == ordinal)
			{
				work.push(Work::Finish(finished.next().expect("peeked finish").1));
			}
			work.push(Work::Text(Field {
				key: copy.key,
				destination: copy.destination(),
				source: copy.source,
			}));
		}
		for (before, key) in finished {
			if before != count {
				return Err(error("GenerateContent run boundary is out of order"));
			}
			work.push(Work::Finish(key));
		}
		Ok(Observation { work })
	}
	pub(super) fn newly_immutable(&self) -> &[Key] {
		&self.protocol.newly_immutable
	}
	pub(super) fn immutable(&self, key: &Key) -> bool {
		self.protocol.runs.get(key).is_some_and(|run| run.immutable)
	}
	/// Actual transport EOF supplies completion; finishReason alone is not a barrier.
	/// The shared scheduler must still finish active detectors before reporting success.
	pub(super) fn validate_eof(&self) -> Result<(), Error> {
		self.protocol.validate_eof()
	}
	/// Called only for a changed projection, before its original event can be released.
	pub(super) fn record_projection(&mut self, key: Key) -> Result<(), Error> {
		let run = self
			.protocol
			.runs
			.get(&key)
			.ok_or_else(|| error("GenerateContent projection has no run"))?;
		if run.immutable {
			return Err(error(
				"GenerateContent cannot mutate signed or attributed text",
			));
		}
		self.changed.insert(key);
		Ok(())
	}
}
