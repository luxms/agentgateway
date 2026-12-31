//! Native Messages metadata and text destinations for the shared stream inspector.
//! Protected text remains in pending events; no complete source/history is retained.

use std::collections::BTreeSet;
use std::ops::Range;

use serde_json::Value;

use super::messages_events::{Destination, MessagesEventState};

type Error = crate::http::Error;
fn error(reason: &'static str) -> Error {
	Error::new(std::io::Error::other(reason))
}

pub(super) struct Field {
	pub index: u64,
	pub destination: Destination,
	pub source: Range<u64>,
}
pub(super) struct Observation {
	pub fields: Vec<Field>,
	pub finished: Vec<u64>,
	pub terminal: bool,
}
pub(super) struct MessagesInspection {
	protocol: MessagesEventState,
	// At most one flag per lifetime-bounded native block. No transformed text.
	changed: BTreeSet<u64>,
}
impl MessagesInspection {
	pub(super) fn new(limit: usize) -> Self {
		Self {
			protocol: MessagesEventState::new_incremental(limit),
			changed: BTreeSet::new(),
		}
	}
	pub(super) fn observe(
		&mut self,
		value: &Value,
		event: u64,
		name: Option<&[u8]>,
	) -> Result<Observation, Error> {
		if name
			.filter(|name| !name.is_empty() && *name != b"event")
			.is_some_and(|name| {
				value.get("type").and_then(Value::as_str).map(str::as_bytes) != Some(name)
			}) {
			return Err(error("Messages event name disagrees with JSON type"));
		}
		let event = usize::try_from(event).map_err(|_| error("Messages event ordinal overflow"))?;
		self.protocol.observe(value, event)?;
		let terminal = value["type"] == "message_stop";
		if terminal {
			self.protocol.validate_terminal()?;
		}
		for index in &self.protocol.newly_immutable {
			if self.changed.contains(index) {
				return Err(error(
					"Messages metadata forbids previously streamed text mutation",
				));
			}
		}
		let fields = self
			.protocol
			.take_copies()
			.into_iter()
			.map(|copy| Field {
				index: copy.index,
				destination: copy.destination(),
				source: copy.source,
			})
			.collect();
		let finished = self.protocol.take_finished();
		Ok(Observation {
			fields,
			finished,
			terminal,
		})
	}
	pub(super) fn newly_immutable(&self) -> &[u64] {
		&self.protocol.newly_immutable
	}
	pub(super) fn immutable(&self, index: u64) -> bool {
		self
			.protocol
			.blocks
			.get(&index)
			.is_some_and(|block| block.immutable)
	}
	pub(super) fn validate_eof(&self) -> Result<(), Error> {
		self.protocol.finish()
	}
	/// Called only for an actual changed projection after comparison with its original
	/// event string. The shared inspector validates serialized wire before release.
	pub(super) fn record_projection(&mut self, index: u64) -> Result<(), Error> {
		let block = self
			.protocol
			.blocks
			.get(&index)
			.ok_or_else(|| error("Messages projection has no block"))?;
		if block.kind.field().is_none() || block.immutable {
			return Err(error(
				"Messages cannot mutate signed, annotated or opaque content",
			));
		}
		self.changed.insert(index);
		Ok(())
	}
}
