//! Bounded native Messages assembly and lossless SSE replay for Buffered guards.

use std::collections::{BTreeMap, BTreeSet};

use agent_llm::parse::sse_decoder::{SseDecoder, SseFrame};
use agent_llm::types::messages;
use agent_llm::{ContentScope, LLMResponse, LogContentFields, ResponseText, ResponseType};
use bytes::{Bytes, BytesMut};
use serde_json::Value;
use tokio_util::codec::Decoder;

use super::buffered_sse::{Event, Replay, collect_wire, replay};
use super::messages_events::{Kind, MessagesEventState};
use super::streaming_replay::bounded_json;

type Error = crate::http::Error;
fn error(reason: &'static str) -> Error {
	Error::new(std::io::Error::other(reason))
}

pub(crate) struct BufferedMessages {
	pub response: messages::Response,
	original: Value,
	wire: Bytes,
	events: Vec<Event>,
	protocol: MessagesEventState,
	// Sparse wire indices map to sorted canonical slots, never to allocation sizes.
	slots: BTreeMap<u64, usize>,
	limit: usize,
	trailers: Option<::http::HeaderMap>,
}

pub(crate) async fn collect<B>(body: &mut B, limit: usize) -> Result<BufferedMessages, Error>
where
	B: http_body::Body<Data = Bytes, Error = Error> + Unpin,
{
	let (wire, trailers) = collect_wire(body, limit).await?;
	let mut input = BytesMut::from(wire.as_ref());
	let mut decoder = SseDecoder::new(limit).with_event_type();
	let mut events = Vec::new();
	let mut protocol = MessagesEventState::new(limit);
	loop {
		let start = wire.len() - input.len();
		let frame = decoder
			.decode_eof(&mut input)
			.map_err(|_| error("invalid or incomplete buffered Messages SSE framing"))?;
		let Some(frame) = frame else { break };
		let end = wire.len() - input.len();
		let data = match frame {
			SseFrame::Event(data) => data,
			SseFrame::TooLarge => return Err(error("buffered Messages SSE event exceeds budget")),
		};
		if events.len() >= (limit / 64).max(1) {
			return Err(error("buffered Messages event count exceeds budget"));
		}
		let value = super::streaming_json::from_slice(&data)
			.map_err(|_| error("invalid buffered Messages event JSON"))?;
		if decoder
			.event_type()
			.filter(|name| !name.is_empty() && *name != b"event")
			.is_some_and(|name| {
				value.get("type").and_then(Value::as_str).map(str::as_bytes) != Some(name)
			}) {
			return Err(error(
				"buffered Messages event name disagrees with JSON type",
			));
		}
		protocol.observe(&value, events.len())?;
		events.push(Event {
			wire: start..end,
			value,
		});
		if events.len() % 32 == 0 {
			tokio::task::yield_now().await;
		}
	}
	let (response, original) = protocol.canonical()?;
	let slots = protocol
		.blocks
		.keys()
		.enumerate()
		.map(|(slot, index)| (*index, slot))
		.collect();
	Ok(BufferedMessages {
		response,
		original,
		wire,
		events,
		protocol,
		slots,
		limit,
		trailers,
	})
}
impl BufferedMessages {
	pub(crate) fn guard_response(&mut self) -> BufferedMessagesGuardResponse<'_> {
		BufferedMessagesGuardResponse {
			response: &mut self.response,
			original: &self.original,
			protocol: &self.protocol,
			slots: &self.slots,
			limit: self.limit,
		}
	}
	pub(crate) fn replay(mut self) -> Result<Replay, Error> {
		let updated = serde_json::from_slice(&bounded_json(&self.response, self.limit)?)
			.map_err(|_| error("invalid buffered Messages mutation"))?;
		let changes = changed_fields(&self.original, &updated, &self.protocol, &self.slots)?;
		// There is one replacement owner per channel. Reserve all replacement text
		// before cloning into events; the final writer separately limits escaping.
		let mut replacement_bytes = 0usize;
		for text in changes.values() {
			replacement_bytes = replacement_bytes
				.checked_add(text.len())
				.filter(|n| *n <= self.limit)
				.ok_or_else(|| error("buffered Messages replacement text exceeds budget"))?;
		}
		let mut changed = BTreeSet::new();
		for (ordinal, copy) in self.protocol.copies.iter().enumerate() {
			let Some(text) = changes.get(&copy.index) else {
				continue;
			};
			let first = self.protocol.blocks[&copy.index]
				.first_copy
				.expect("protected block has original position");
			copy.set(
				&mut self.events[copy.event].value,
				if ordinal == first {
					text.clone()
				} else {
					String::new()
				},
			);
			changed.insert(copy.event);
		}
		let bytes = if changed.is_empty() {
			self.wire
		} else {
			replay(&self.wire, &self.events, &changed, self.limit)?
		};
		Ok(Replay {
			bytes,
			trailers: self.trailers,
		})
	}
}
fn changed_fields(
	original: &Value,
	updated: &Value,
	protocol: &MessagesEventState,
	slots: &BTreeMap<u64, usize>,
) -> Result<BTreeMap<u64, String>, Error> {
	let mut restored = updated.clone();
	let mut changes = BTreeMap::new();
	for (index, block) in &protocol.blocks {
		let Some(field) = block.kind.field() else {
			continue;
		};
		let slot = slots[index];
		let before = &original["content"][slot][field];
		let after = &updated["content"][slot][field];
		if before == after {
			continue;
		}
		if block.immutable {
			return Err(error(
				"buffered Messages cannot mutate signed or annotated text",
			));
		}
		let (Some(before), Some(after)) = (before.as_str(), after.as_str()) else {
			return Err(error("unrepresentable buffered Messages text mutation"));
		};
		if block.first_copy.is_none() {
			return Err(error("buffered Messages mutation has no original position"));
		}
		restored["content"][slot][field] = Value::String(before.to_owned());
		changes.insert(*index, after.to_owned());
	}
	if &restored != original {
		return Err(error("unrepresentable buffered Messages metadata mutation"));
	}
	Ok(changes)
}

pub(crate) struct BufferedMessagesGuardResponse<'a> {
	response: &'a mut messages::Response,
	original: &'a Value,
	protocol: &'a MessagesEventState,
	slots: &'a BTreeMap<u64, usize>,
	limit: usize,
}
impl ResponseType for BufferedMessagesGuardResponse<'_> {
	fn to_llm_response(&self, fields: LogContentFields) -> LLMResponse {
		self.response.to_llm_response(fields)
	}
	fn to_webhook_choices(&self) -> Vec<agent_llm::webhook::ResponseChoice> {
		self.response.to_webhook_choices()
	}
	fn set_webhook_choices(
		&mut self,
		choices: Vec<agent_llm::webhook::ResponseChoice>,
	) -> anyhow::Result<()> {
		let before = self.response.to_webhook_choices();
		anyhow::ensure!(
			choices.len() == before.len(),
			"buffered Messages webhook choice count changed"
		);
		let mut total = Some(0usize);
		self.visit_text_mut(&mut |_, text| total = total.and_then(|n| n.checked_add(text.len())));
		for (index, block) in &self.protocol.blocks {
			let slot = self.slots[index];
			let after = &choices[slot];
			anyhow::ensure!(
				after.message.role == before[slot].message.role,
				"buffered Messages webhook role changed"
			);
			if after.message.content == before[slot].message.content {
				continue;
			}
			anyhow::ensure!(
				block.kind == Kind::Text && !block.immutable,
				"buffered Messages webhook cannot mutate this block"
			);
			let old = self.response.content[slot]
				.text
				.as_ref()
				.ok_or_else(|| anyhow::anyhow!("buffered Messages text position disappeared"))?;
			total = total
				.and_then(|n| n.checked_sub(old.len()))
				.and_then(|n| n.checked_add(after.message.content.len()));
		}
		anyhow::ensure!(
			total.is_some_and(|n| n <= self.limit),
			"buffered Messages guard text limit exceeded"
		);
		for (index, block) in &self.protocol.blocks {
			let slot = self.slots[index];
			if block.kind == Kind::Text && choices[slot].message.content != before[slot].message.content {
				self.response.content[slot].text = Some(choices[slot].message.content.to_string());
			}
		}
		Ok(())
	}
	fn serialize(&self) -> serde_json::Result<Vec<u8>> {
		let bytes = bounded_json(self.response, self.limit).map_err(serde::ser::Error::custom)?;
		let updated = serde_json::from_slice(&bytes)?;
		changed_fields(self.original, &updated, self.protocol, self.slots)
			.map_err(serde::ser::Error::custom)?;
		Ok(bytes)
	}
	fn visit_text_mut(&mut self, visitor: &mut dyn FnMut(ResponseText, &mut String)) {
		// This adapter admits messages-only guards. Tool input remains opaque and
		// manifest-immutable; never reinterpret it as an assistant text choice.
		for (index, block) in &self.protocol.blocks {
			let content = &mut self.response.content[self.slots[index]];
			let text = match block.kind {
				Kind::Text => content.text.as_mut(),
				Kind::Thinking => content.rest.get_mut("thinking").and_then(|v| match v {
					Value::String(s) => Some(s),
					_ => None,
				}),
				_ => None,
			};
			if let Some(text) = text {
				visitor(
					ResponseText {
						scope: ContentScope::Messages,
						signed: block.immutable,
					},
					text,
				);
			}
		}
	}
}
