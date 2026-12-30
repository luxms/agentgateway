//! Ordered original-wire commitments for the single built-in SSN Reject capability.
//! Transport decoding and raw bytes remain owned by GuardedSseBody.

use std::collections::{BTreeMap, VecDeque};
use std::ops::Bound::{Excluded, Unbounded};

use agent_llm::parse::sse_decoder::SseFrame;
use serde_json::Value;

use super::chat_events::{ChatEventState, FIELDS};
use super::streaming_ssn::{SEMANTIC_QUANTUM, SsnCommitState};

type Key = (u64, &'static str);

fn error(reason: &'static str) -> crate::http::Error {
	crate::http::Error::new(std::io::Error::other(reason))
}

#[derive(Default)]
struct Channel {
	text: SsnCommitState,
	waiters: VecDeque<(u64, u64)>, // original field end, retained event id
	finished: bool,
}

struct RetainedEvent {
	wire_end: u64,
	unresolved: usize,
	complete: bool,
	terminal: bool,
}

struct ActiveField {
	key: Key,
	choice_position: usize,
	offset: usize,
}

struct ActiveEvent {
	id: u64,
	value: Option<Value>,
	fields: VecDeque<ActiveField>,
	finished: VecDeque<u64>,
	finish_all: bool,
	last_finished: Option<Key>,
}

pub(super) struct CommittedChatInspection {
	protocol: ChatEventState,
	channels: BTreeMap<Key, Channel>,
	events: BTreeMap<u64, RetainedEvent>,
	active: Option<ActiveEvent>,
	next_event: u64,
	max_events: usize,
	max_channels: usize,
	max_fields: usize,
	max_choices: usize,
	associations: usize,
	pending_bytes: usize,
	eof_validated: bool,
	inspected_text: bool,
}

impl CommittedChatInspection {
	pub(super) fn new(limit: usize) -> Self {
		Self {
			protocol: ChatEventState::new(Some(limit)),
			channels: BTreeMap::new(),
			events: BTreeMap::new(),
			active: None,
			next_event: 0,
			// Nominal logical metadata charges; these are not allocator/RSS bounds.
			max_events: (limit / 64).max(1),
			max_channels: (limit / 96).max(1),
			max_fields: (limit / 64).max(1),
			max_choices: (limit / 64).max(1),
			associations: 0,
			pending_bytes: 0,
			eof_validated: false,
			inspected_text: false,
		}
	}

	pub(super) fn pending_bytes(&self) -> usize {
		self.pending_bytes
	}

	pub(super) fn is_complete(&self) -> bool {
		self.eof_validated && self.events.is_empty() && self.active.is_none()
	}

	pub(super) fn inspected_text(&self) -> bool {
		self.inspected_text
	}

	pub(super) fn has_active(&self) -> bool {
		self.active.is_some()
	}

	/// Admit exactly one decoder-confirmed unit. No later event is admitted while it is active.
	pub(super) fn on_unit(
		&mut self,
		frame: Option<SseFrame>,
		wire_end: u64,
		progress: bool,
		final_unit: bool,
	) -> Result<(), crate::http::Error> {
		debug_assert!(self.active.is_none());
		if final_unit {
			self.protocol.validate_eof()?;
			self.eof_validated = true;
		}
		if frame.is_none() && !progress {
			return Ok(());
		}
		if self.events.len() >= self.max_events {
			return Err(error("verified Chat pending event limit exceeded"));
		}
		let id = self.next_event;
		self.next_event = self
			.next_event
			.checked_add(1)
			.ok_or_else(|| error("verified Chat event offset overflow"))?;
		let mut fields = VecDeque::new();
		let mut finished = VecDeque::new();
		let mut terminal = false;
		let mut value = None;
		match frame {
			Some(SseFrame::TooLarge) => return Err(error("verified Chat SSE event exceeds its budget")),
			Some(SseFrame::Event(data)) if data.as_ref() == b"[DONE]" => {
				self.protocol.observe_done()?;
				terminal = true;
			},
			Some(SseFrame::Event(data)) => {
				let parsed = super::streaming_json::from_slice(&data)
					.map_err(|_| error("invalid verified Chat event JSON"))?;
				finished = self
					.protocol
					.observe_json(&parsed, self.max_choices, |text| {
						if text.text.is_empty() {
							return Ok(());
						}
						let key = (text.choice_index, text.field);
						if !self.channels.contains_key(&key) && self.channels.len() >= self.max_channels {
							return Err(error("verified Chat channel limit exceeded"));
						}
						if self.associations >= self.max_fields {
							return Err(error("verified Chat field association limit exceeded"));
						}
						let channel = self.channels.entry(key).or_default();
						let end = channel
							.text
							.observed()
							.checked_add(text.text.len() as u64)
							.ok_or_else(|| error("verified Chat field offset overflow"))?;
						channel.waiters.push_back((end, id));
						self.associations += 1;
						fields.push_back(ActiveField {
							key,
							choice_position: text.choice_position,
							offset: 0,
						});
						Ok(())
					})?
					.into();
				value = Some(parsed);
			},
			None => {},
		}
		let active = value.is_some() || terminal;
		self.events.insert(
			id,
			RetainedEvent {
				wire_end,
				unresolved: fields.len(),
				complete: !active,
				terminal,
			},
		);
		if active {
			self.active = Some(ActiveEvent {
				id,
				value,
				fields,
				finished,
				finish_all: terminal,
				last_finished: None,
			});
		}
		Ok(())
	}

	/// One bounded semantic step. True is a finalized finding, never a provisional suffix.
	pub(super) fn advance(&mut self) -> Result<bool, crate::http::Error> {
		let Some(mut active) = self.active.take() else {
			return Ok(false);
		};
		if let Some(field) = active.fields.front_mut() {
			let text =
				active.value.as_ref().expect("data event")["choices"][field.choice_position]["delta"]
					[field.key.1]
					.as_str()
					.expect("shared classifier checked field");
			let remaining = &text[field.offset..];
			let mut size = remaining.len().min(SEMANTIC_QUANTUM);
			while !remaining.is_char_boundary(size) {
				size -= 1;
			}
			let channel = self
				.channels
				.get_mut(&field.key)
				.expect("registered channel");
			let before = channel.text.retained_len();
			let blocked = channel.text.append(&remaining[..size])?;
			self.inspected_text = true;
			self.pending_bytes = self
				.pending_bytes
				.checked_sub(before)
				.and_then(|bytes| bytes.checked_add(channel.text.retained_len()))
				.ok_or_else(|| error("verified Chat pending text accounting overflow"))?;
			if blocked {
				return Ok(true);
			}
			self.resolve(field.key);
			field.offset += size;
			if field.offset == text.len() {
				active.fields.pop_front();
			}
		} else if let Some(choice) = active.finished.pop_front() {
			for field in FIELDS {
				if self.finish_channel((choice, field)) {
					return Ok(true);
				}
			}
		} else if active.finish_all {
			let next = match active.last_finished {
				Some(last) => self.channels.range((Excluded(last), Unbounded)).next(),
				None => self.channels.first_key_value(),
			}
			.map(|(key, _)| *key);
			if let Some(key) = next {
				if self.finish_channel(key) {
					return Ok(true);
				}
				active.last_finished = Some(key);
			} else {
				active.finish_all = false;
			}
		} else {
			self
				.events
				.get_mut(&active.id)
				.expect("active event")
				.complete = true;
			return Ok(false);
		}
		self.active = Some(active);
		Ok(false)
	}

	fn finish_channel(&mut self, key: Key) -> bool {
		let Some(channel) = self.channels.get_mut(&key) else {
			return false;
		};
		if channel.finished {
			return false;
		}
		let before = channel.text.retained_len();
		if channel.text.finish() {
			return true;
		}
		self.pending_bytes -= before;
		channel.finished = true;
		self.resolve(key);
		false
	}

	fn resolve(&mut self, key: Key) {
		let channel = self.channels.get_mut(&key).expect("registered channel");
		while channel
			.waiters
			.front()
			.is_some_and(|(end, _)| *end <= channel.text.committed())
		{
			let (_, id) = channel.waiters.pop_front().unwrap();
			self
				.events
				.get_mut(&id)
				.expect("retained waiter event")
				.unresolved -= 1;
			self.associations -= 1;
		}
	}

	/// Retire only consecutive ready records; neither controls nor another choice may overtake.
	pub(super) fn take_ready(&mut self) -> Option<u64> {
		let mut end = None;
		for _ in 0..32 {
			if !self.events.first_key_value().is_some_and(|(_, event)| {
				event.complete && event.unresolved == 0 && (!event.terminal || self.eof_validated)
			}) {
				break;
			}
			end = Some(self.events.pop_first().unwrap().1.wire_end);
		}
		end
	}
}
