//! Native complete-call jobs and replay ownership, using the sole Responses ledger.
//! No detector, event parser, or transport scheduler lives here.

use std::collections::{BTreeMap, BTreeSet};

use super::responses_events::{Copy, Destination, Key, Kind, ResponsesEventState};
use super::tool_arguments::{DecodeBudget, DecodedArguments};

fn error(reason: &'static str) -> crate::http::Error {
	crate::http::Error::new(std::io::Error::other(reason))
}
#[derive(Clone, Copy, Debug)]
pub(super) struct Position {
	pub event: u64,
	pub destination: Destination,
	pub append: bool,
	pub first: bool,
}
#[derive(Clone, Copy, Debug)]
pub(super) struct ToolJobInfo {
	pub key: Key,
	pub signed: bool,
	pub leaf_count: usize,
	pub first_event: u64,
}
pub(super) struct PreparedToolCall {
	pub key: Key,
	pub replacement: Option<String>,
	pub positions: Vec<Position>,
}
#[derive(Default)]
struct Record {
	positions: Vec<Position>,
	first_event: Option<u64>,
	original_event: Option<u64>,
	processed: bool,
	transformed: Option<String>,
	mask_guard: Option<usize>,
	promoted: Option<usize>,
}
enum Payload {
	Function(DecodedArguments),
	Custom { original: String, current: String },
}
struct Active {
	info: ToolJobInfo,
	payload: Option<Payload>,
}
pub(super) struct ResponsesToolsInspection {
	records: BTreeMap<Key, Record>,
	ready: BTreeSet<Key>,
	active: Option<Active>,
	observed_positions: Vec<Position>,
	promotions: Vec<(Key, usize)>,
	positions: usize,
	archive_bytes: usize,
	other_history_bytes: usize,
	original_bytes: usize,
	metadata_bytes: usize,
	suppressed: bool,
	cleanup: Option<Option<Key>>,
	limit: usize,
}
impl ResponsesToolsInspection {
	pub(super) fn new(limit: usize) -> Self {
		Self {
			records: BTreeMap::new(),
			ready: BTreeSet::new(),
			active: None,
			observed_positions: Vec::new(),
			promotions: Vec::new(),
			positions: 0,
			archive_bytes: 0,
			other_history_bytes: 0,
			original_bytes: 0,
			metadata_bytes: 0,
			suppressed: false,
			cleanup: None,
			limit,
		}
	}
	pub(super) fn set_other_history_bytes(&mut self, bytes: usize) {
		self.other_history_bytes = bytes;
	}
	pub(super) fn observe(
		&mut self,
		protocol: &ResponsesEventState,
		copies: &[Copy],
	) -> Result<(), crate::http::Error> {
		if self.has_work() || !self.observed_positions.is_empty() || !self.promotions.is_empty() {
			return Err(error(
				"Responses tool event admitted before pending work was drained",
			));
		}
		self.original_bytes = protocol.retained_source_bytes();
		self.metadata_bytes = protocol.retained_metadata_bytes();
		for copy in copies.iter().filter(|copy| !copy.key.kind.protected()) {
			if !self.records.contains_key(&copy.key) && self.records.len() >= (self.limit / 64).max(1) {
				return Err(error("Responses tool identity limit exceeded"));
			}
			let event =
				u64::try_from(copy.event).map_err(|_| error("Responses tool event offset overflow"))?;
			let record = self.records.entry(copy.key).or_default();
			record.original_event.get_or_insert(event);
			let first = record.first_event.is_none()
				&& (if copy.append {
					copy.source.end > copy.source.start
				} else {
					copy.source.end > 0
				} || protocol.channels[&copy.key].finalized);
			if first {
				record.first_event = Some(event);
			}
			if !self.suppressed {
				if self.positions >= (self.limit / 16).max(1) {
					return Err(error("Responses tool copy limit exceeded"));
				}
				let position = Position {
					event,
					destination: copy.destination(),
					append: copy.append,
					first,
				};
				record.positions.push(position);
				self.observed_positions.push(position);
				self.positions += 1;
			}
			if record.processed
				&& !self.suppressed
				&& (record.mask_guard.is_none() || protocol.is_terminal())
			{
				self.ready.insert(copy.key);
			}
		}
		for key in &protocol.newly_closed_tools {
			let record = self
				.records
				.get(key)
				.ok_or_else(|| error("closed Responses tool has no copy"))?;
			if !record.processed {
				self.ready.insert(*key);
			}
		}
		for key in &protocol.newly_immutable {
			if let Some(record) = self.records.get_mut(key)
				&& let Some(guard) = record.mask_guard
				&& record.promoted.is_none_or(|old| guard < old)
			{
				record.promoted = Some(guard);
				self.promotions.push((*key, guard));
			}
		}
		// Every terminal tool has a full snapshot above, so processed fenced calls
		// re-enter ready without a lifetime-map sweep or another detector invocation.
		Ok(())
	}
	pub(super) fn take_positions(&mut self) -> Vec<Position> {
		std::mem::take(&mut self.observed_positions)
	}
	pub(super) fn take_promotions(&mut self) -> Vec<(Key, usize)> {
		std::mem::take(&mut self.promotions)
	}
	pub(super) fn record_mask_hit(
		&mut self,
		key: Key,
		guard: usize,
	) -> Result<(), crate::http::Error> {
		let record = self
			.records
			.get_mut(&key)
			.ok_or_else(|| error("unknown Responses tool mask owner"))?;
		record.mask_guard = Some(record.mask_guard.map_or(guard, |old| old.min(guard)));
		Ok(())
	}
	pub(super) fn suppress(&mut self) {
		if !self.suppressed {
			self.suppressed = true;
			self.cleanup = Some(None);
		}
	}
	pub(super) fn has_work(&self) -> bool {
		self.active.is_some() || !self.ready.is_empty() || self.cleanup.is_some()
	}
	pub(super) fn active_job(&self) -> Option<ToolJobInfo> {
		self.active.as_ref().map(|active| active.info)
	}
	pub(super) fn begin_next(
		&mut self,
		protocol: &ResponsesEventState,
	) -> Result<Option<ToolJobInfo>, crate::http::Error> {
		if self.active.is_some() {
			return Err(error("Responses tool job already active"));
		}
		if let Some(after) = self.cleanup {
			let next = match after {
				Some(key) => self
					.records
					.range((std::ops::Bound::Excluded(key), std::ops::Bound::Unbounded))
					.next(),
				None => self.records.first_key_value(),
			}
			.map(|(key, _)| *key);
			if let Some(key) = next {
				self.drop_output(key)?;
				if self.records[&key].processed {
					self.ready.remove(&key);
				}
				self.cleanup = Some(Some(key));
			} else {
				self.cleanup = None;
			}
			return Ok(None);
		}
		let Some(key) = self.ready.pop_first() else {
			return Ok(None);
		};
		let (source, signed) = protocol.sealed_tool(key)?;
		let record = &self.records[&key];
		let payload = if record.processed {
			None
		} else {
			Some(match key.kind {
				Kind::Arguments => Payload::Function(DecodedArguments::parse(
					source.to_owned(),
					self.limit,
					&mut DecodeBudget::default(),
				)?),
				Kind::ToolInput => Payload::Custom {
					original: source.to_owned(),
					current: source.to_owned(),
				},
				_ => return Err(error("invalid Responses tool job kind")),
			})
		};
		let leaf_count = match &payload {
			Some(Payload::Function(args)) => args.leaf_count(),
			Some(Payload::Custom { .. }) => 1,
			None => 0,
		};
		let info = ToolJobInfo {
			key,
			signed,
			leaf_count,
			first_event: record
				.first_event
				.or(record.original_event)
				.ok_or_else(|| error("Responses tool has no original event"))?,
		};
		self.active = Some(Active { info, payload });
		Ok(self.active_job())
	}
	pub(super) fn leaf(&self, ordinal: usize) -> Result<&str, crate::http::Error> {
		match self
			.active
			.as_ref()
			.and_then(|active| active.payload.as_ref())
		{
			Some(Payload::Function(args)) => args.leaf(ordinal),
			Some(Payload::Custom { current, .. }) if ordinal == 0 => Ok(current),
			_ => Err(error("invalid Responses tool leaf")),
		}
	}
	pub(super) fn leaf_budget(&self, ordinal: usize) -> Result<usize, crate::http::Error> {
		match self
			.active
			.as_ref()
			.and_then(|active| active.payload.as_ref())
		{
			Some(Payload::Function(args)) => args.leaf_budget(ordinal, self.limit),
			Some(Payload::Custom { .. }) if ordinal == 0 => Ok(self.limit),
			_ => Err(error("invalid Responses tool leaf")),
		}
	}
	pub(super) fn replace_leaf(
		&mut self,
		ordinal: usize,
		text: String,
	) -> Result<(), crate::http::Error> {
		if self
			.active
			.as_ref()
			.is_some_and(|active| active.info.signed)
			&& self.leaf(ordinal)? != text
		{
			return Err(error("Responses cannot mutate signed tool input"));
		}
		match self
			.active
			.as_mut()
			.and_then(|active| active.payload.as_mut())
		{
			Some(Payload::Function(args)) => args.replace_leaf(ordinal, text, self.limit),
			Some(Payload::Custom { current, .. }) if ordinal == 0 && text.len() <= self.limit => {
				*current = text;
				Ok(())
			},
			_ => Err(error("Responses tool decoded text budget exceeded")),
		}
	}
	pub(super) fn prepare_call(
		&mut self,
		protocol: &ResponsesEventState,
	) -> Result<Option<PreparedToolCall>, crate::http::Error> {
		let active = self
			.active
			.as_ref()
			.ok_or_else(|| error("no active Responses tool job"))?;
		let key = active.info.key;
		if self.suppressed {
			return Err(error("suppressed Responses tool requires discard"));
		}
		let record = &self.records[&key];
		let old = record.transformed.as_ref().map_or(0, String::len);
		let allowance = self
			.limit
			.checked_sub(self.other_history_bytes)
			.and_then(|n| {
				self
					.archive_bytes
					.checked_sub(old)
					.and_then(|other| n.checked_sub(other))
			})
			.ok_or_else(|| error("Responses transformed history budget exceeded"))?;
		let replacement = match &active.payload {
			Some(Payload::Function(args)) => args.rewrite(allowance)?,
			Some(Payload::Custom { original, current }) if original != current => {
				if current.len() > allowance {
					return Err(error("Responses transformed history budget exceeded"));
				}
				Some(current.clone())
			},
			_ => None,
		};
		if active.info.signed && (replacement.is_some() || record.transformed.is_some()) {
			return Err(error("Responses cannot mutate signed tool input"));
		}
		let record = self.records.get_mut(&key).expect("active record");
		if active.payload.is_some() {
			self.archive_bytes = self.archive_bytes - old + replacement.as_ref().map_or(0, String::len);
			record.transformed = replacement;
			record.processed = true;
		}
		// Semantic effects, not only final byte inequality, depend on final carrier
		// association. Preserve no-op hits and their original configured guard index.
		let deferred =
			(record.mask_guard.is_some() || record.transformed.is_some()) && !protocol.is_terminal();
		self.active = None;
		if deferred {
			return Ok(None);
		}
		let replacement = record.transformed.take();
		self.archive_bytes -= replacement.as_ref().map_or(0, String::len);
		let positions = std::mem::take(&mut record.positions);
		self.positions = self
			.positions
			.checked_sub(positions.len())
			.ok_or_else(|| error("Responses tool copy accounting underflow"))?;
		Ok(Some(PreparedToolCall {
			key,
			replacement,
			positions,
		}))
	}
	pub(super) fn discard_call(&mut self) -> Result<(), crate::http::Error> {
		let key = self
			.active
			.as_ref()
			.ok_or_else(|| error("no active Responses tool job"))?
			.info
			.key;
		self.drop_output(key)?;
		self.records.get_mut(&key).expect("active record").processed = true;
		self.active = None;
		Ok(())
	}
	fn drop_output(&mut self, key: Key) -> Result<(), crate::http::Error> {
		let record = self
			.records
			.get_mut(&key)
			.ok_or_else(|| error("unknown Responses tool owner"))?;
		self.positions = self
			.positions
			.checked_sub(record.positions.len())
			.ok_or_else(|| error("Responses tool copy accounting underflow"))?;
		record.positions = Vec::new();
		self.archive_bytes = self
			.archive_bytes
			.checked_sub(record.transformed.as_ref().map_or(0, String::len))
			.ok_or_else(|| error("Responses tool archive accounting underflow"))?;
		record.transformed = None;
		Ok(())
	}
	pub(super) fn source_bytes(&self) -> usize {
		self.original_bytes
			+ self
				.active
				.as_ref()
				.map_or(0, |active| match &active.payload {
					Some(Payload::Function(args)) => args.source_bytes(),
					_ => 0,
				})
	}
	pub(super) fn decoded_bytes(&self) -> usize {
		self
			.active
			.as_ref()
			.map_or(0, |active| match &active.payload {
				Some(Payload::Function(args)) => args.decoded_bytes().expect("bounded decoded text"),
				Some(Payload::Custom { original, current }) => original.len() + current.len(),
				None => 0,
			})
	}
	pub(super) fn archive_bytes(&self) -> usize {
		self.archive_bytes
	}
	pub(super) fn metadata_bytes(&self) -> usize {
		self.metadata_bytes
	}
	pub(super) fn record_count(&self) -> usize {
		self.records.len()
			+ self.positions
			+ self.ready.len()
			+ self
				.active
				.as_ref()
				.map_or(0, |active| active.info.leaf_count)
	}
}

#[cfg(test)]
mod tests;
