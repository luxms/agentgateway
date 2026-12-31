//! Native Responses copy/history view for the shared committed-stream inspector.
//! Original and transformed histories each have an aggregate operation bound.

use std::collections::BTreeMap;
use std::ops::Range;

use serde_json::Value;

use super::responses_events::{Destination, Key, ResponsesEventState};
use super::streaming_responses_tools::{Position, ResponsesToolsInspection};

fn error(reason: &'static str) -> crate::http::Error {
	crate::http::Error::new(std::io::Error::other(reason))
}

pub(super) struct Field {
	pub key: Key,
	pub copy: Destination,
	pub fresh: Range<usize>,
	pub source: Range<u64>,
	pub finalized: bool,
	pub append: bool,
}
pub(super) struct CopyView<'a> {
	pub destination: Destination,
	pub source: &'a Range<u64>,
	pub fresh: &'a Range<usize>,
	pub append: bool,
}

struct History {
	source_end: u64,
	text: String,
	changed: bool,
}
pub(super) struct ResponsesInspection {
	protocol: ResponsesEventState,
	history: BTreeMap<Key, History>,
	transformed_bytes: usize,
	limit: usize,
	tools: Option<ResponsesToolsInspection>,
}
impl ResponsesInspection {
	pub(super) fn new(limit: usize) -> Self {
		Self {
			protocol: ResponsesEventState::new(limit),
			history: BTreeMap::new(),
			transformed_bytes: 0,
			limit,
			tools: None,
		}
	}
	pub(super) fn new_with_tools(limit: usize) -> Self {
		Self {
			protocol: ResponsesEventState::new_with_tools(limit),
			tools: Some(ResponsesToolsInspection::new(limit)),
			..Self::new(limit)
		}
	}
	pub(super) fn tool_ref(&self) -> Option<&ResponsesToolsInspection> {
		self.tools.as_ref()
	}
	pub(super) fn tool_parts(
		&mut self,
	) -> Option<(&ResponsesEventState, &mut ResponsesToolsInspection)> {
		let tools = self.tools.as_mut()?;
		tools.set_other_history_bytes(self.transformed_bytes);
		Some((&self.protocol, tools))
	}
	pub(super) fn take_tool_positions(&mut self) -> Vec<Position> {
		self
			.tools
			.as_mut()
			.map_or_else(Vec::new, ResponsesToolsInspection::take_positions)
	}
	pub(super) fn take_promotions(&mut self) -> Vec<(Key, usize)> {
		self
			.tools
			.as_mut()
			.map_or_else(Vec::new, ResponsesToolsInspection::take_promotions)
	}

	pub(super) fn observe(
		&mut self,
		value: &Value,
		event: u64,
		name: Option<&[u8]>,
	) -> Result<(Vec<Field>, bool), crate::http::Error> {
		if name
			.filter(|name| !name.is_empty() && *name != b"event")
			.is_some_and(|name| {
				value.get("type").and_then(Value::as_str).map(str::as_bytes) != Some(name)
			}) {
			return Err(error("Responses event name disagrees with JSON type"));
		}
		let event = usize::try_from(event).map_err(|_| error("Responses event ordinal overflow"))?;
		let terminal = if let Some(response) = self.protocol.observe(value, event)? {
			self.protocol.canonical(&response)?;
			true
		} else {
			false
		};
		for key in &self.protocol.newly_immutable {
			if self.history.get(key).is_some_and(|history| history.changed) {
				return Err(error(
					"Responses metadata forbids previously streamed text mutation",
				));
			}
		}
		let copies = self.protocol.take_copies();
		if let Some(tools) = &mut self.tools {
			tools.observe(&self.protocol, &copies)?;
		}
		let fields = copies
			.into_iter()
			.filter(|copy| copy.key.kind.protected())
			.map(|copy| Field {
				key: copy.key,
				copy: copy.destination(),
				fresh: copy.fresh,
				source: copy.source,
				append: copy.append,
				finalized: self.protocol.channels[&copy.key].finalized,
			})
			.collect();

		Ok((fields, terminal))
	}
	pub(super) fn newly_immutable(&self) -> &[Key] {
		&self.protocol.newly_immutable
	}
	pub(super) fn immutable(&self, key: Key) -> bool {
		self
			.protocol
			.channels
			.get(&key)
			.is_some_and(|channel| channel.immutable)
	}
	pub(super) fn next_sequence(&self) -> Option<u64> {
		self.protocol.next_sequence()
	}

	pub(super) fn observe_done(&mut self, name: Option<&[u8]>) -> Result<(), crate::http::Error> {
		if name.is_some_and(|name| !name.is_empty() && name != b"event") {
			return Err(error("Responses DONE has an incompatible event name"));
		}
		self.protocol.done()
	}
	pub(super) fn validate_eof(&self) -> Result<(), crate::http::Error> {
		self.protocol.finish()
	}
	/// Append a fresh projection once. Snapshots read the already transformed prefix;
	/// they do not create another pipeline field or another detector invocation.
	pub(super) fn project(
		&mut self,
		view: CopyView<'_>,
		value: &Value,
		fresh: Option<&str>,
		output_limit: usize,
	) -> Result<Option<String>, crate::http::Error> {
		let CopyView {
			destination: copy,
			source,
			fresh: fresh_range,
			append,
		} = view;
		let original = copy.text(value);
		let channel = &self.protocol.channels[&copy.key];
		if let Some(text) = fresh {
			let original_fresh = &original[fresh_range.clone()];
			let changed = text != original_fresh;
			if changed && channel.immutable {
				return Err(error("Responses cannot mutate signed or annotated text"));
			}
			let history = self.history.entry(copy.key).or_insert_with(|| History {
				source_end: 0,
				text: String::new(),
				changed: false,
			});
			if history.source_end != source.start {
				return Err(error("Responses transformed history is out of order"));
			}
			self.transformed_bytes = self
				.transformed_bytes
				.checked_add(text.len())
				.filter(|bytes| {
					bytes
						.checked_add(
							self
								.tools
								.as_ref()
								.map_or(0, ResponsesToolsInspection::archive_bytes),
						)
						.is_some_and(|total| total <= self.limit)
				})
				.ok_or_else(|| error("Responses transformed history budget exceeded"))?;
			history.text.push_str(text);
			history.source_end = source.end;
			history.changed |= changed;
		}
		let Some(history) = self.history.get(&copy.key) else {
			if original.is_empty() {
				return Ok(None);
			}
			return Err(error("Responses snapshot has no transformed history"));
		};
		if history.source_end != source.end {
			return Err(error(
				"Responses snapshot precedes its transformed frontier",
			));
		}
		if channel.immutable && history.changed {
			return Err(error(
				"Responses cannot replay mutated signed or annotated text",
			));
		}
		let replacement = if append {
			fresh.unwrap_or("")
		} else {
			&history.text
		};
		if replacement != original && replacement.len() > output_limit {
			return Err(error("Responses projected text budget exceeded"));
		}
		Ok((replacement != original).then(|| replacement.to_owned()))
	}
}
