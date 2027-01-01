//! Buffered native GenerateContent inspection through derived semantic text runs.
//! Original Parts and all opaque metadata remain authoritative for wire replay.

use std::collections::{BTreeMap, BTreeSet};

use agent_llm::parse::sse_decoder::{SseDecoder, SseFrame};
use agent_llm::types::generate_content::typed::Part;
use agent_llm::types::generate_content::{self};
use agent_llm::{ContentScope, LLMResponse, LogContentFields, ResponseText, ResponseType};
use bytes::{Bytes, BytesMut};
use serde_json::Value;
use tokio_util::codec::Decoder;

use super::buffered_sse::{Event, Replay, collect_wire, replay};
use super::generate_content_events::{GenerateContentEventState, Key};
use super::streaming_replay::bounded_json;

type Error = crate::http::Error;
fn error(reason: &'static str) -> Error {
	Error::new(std::io::Error::other(reason))
}

pub(crate) struct BufferedGenerateContent {
	pub response: generate_content::Response,
	original: Value,
	protocol: GenerateContentEventState,
	slots: BTreeMap<u32, usize>,
	wire: Bytes,
	events: Vec<Event>,
	trailers: Option<::http::HeaderMap>,
	limit: usize,
}
pub(crate) async fn collect<B>(body: &mut B, limit: usize) -> Result<BufferedGenerateContent, Error>
where
	B: http_body::Body<Data = Bytes, Error = Error> + Unpin,
{
	let (wire, trailers) = collect_wire(body, limit).await?;
	let mut decoder = SseDecoder::new(limit).with_event_type();
	let mut input = BytesMut::from(wire.as_ref());
	let mut events = Vec::new();
	let mut protocol = GenerateContentEventState::new(limit);
	loop {
		let start = wire.len() - input.len();
		let frame = decoder
			.decode_eof(&mut input)
			.map_err(|_| error("invalid or incomplete buffered GenerateContent SSE framing"))?;
		let Some(frame) = frame else { break };
		let end = wire.len() - input.len();
		let data = match frame {
			SseFrame::Event(data) => data,
			SseFrame::TooLarge => return Err(error("buffered GenerateContent event exceeds budget")),
		};
		if decoder
			.event_type()
			.is_some_and(|name| !matches!(name, b"" | b"message" | b"event"))
		{
			return Err(error("unsupported buffered GenerateContent SSE event name"));
		}
		if events.len() >= (limit / 64).max(1) {
			return Err(error("buffered GenerateContent event count exceeds budget"));
		}
		let value = super::streaming_json::from_slice(&data)
			.map_err(|_| error("invalid buffered GenerateContent event JSON"))?;
		protocol.observe(&value, events.len())?;
		events.push(Event {
			wire: start..end,
			value,
		});
		if events.len() % 32 == 0 {
			tokio::task::yield_now().await;
		}
	}
	let (response, original, slots) = protocol.canonical()?;
	Ok(BufferedGenerateContent {
		response,
		original,
		protocol,
		slots,
		wire,
		events,
		trailers,
		limit,
	})
}
impl BufferedGenerateContent {
	pub(crate) fn guard_response(&mut self) -> BufferedGenerateContentGuardResponse<'_> {
		BufferedGenerateContentGuardResponse {
			response: &mut self.response,
			original: &self.original,
			protocol: &self.protocol,
			slots: &self.slots,
			limit: self.limit,
		}
	}
	pub(crate) fn replay(mut self) -> Result<Replay, Error> {
		let updated = serde_json::from_slice(&bounded_json(&self.response.0, self.limit)?)
			.map_err(|_| error("invalid buffered GenerateContent mutation"))?;
		let changes = changed_fields(&self.original, &updated, &self.protocol, &self.slots)?;
		let mut bytes = 0usize;
		for text in changes.values() {
			bytes = bytes
				.checked_add(text.len())
				.filter(|n| *n <= self.limit)
				.ok_or_else(|| error("buffered GenerateContent replacement text exceeds budget"))?;
		}
		let mut changed = BTreeSet::new();
		for (ordinal, copy) in self.protocol.copies.iter().enumerate() {
			let Some(text) = changes.get(&copy.key) else {
				continue;
			};
			let first = self.protocol.runs[&copy.key]
				.first_copy
				.ok_or_else(|| error("GenerateContent changed run has no original text position"))?;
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
	protocol: &GenerateContentEventState,
	slots: &BTreeMap<u32, usize>,
) -> Result<BTreeMap<Key, String>, Error> {
	let mut restored = updated.clone();
	let mut changes = BTreeMap::new();
	for (key, run) in &protocol.runs {
		let slot = slots[&key.candidate];
		let before = &original["candidates"][slot]["content"]["parts"][key.part]["text"];
		let after = &updated["candidates"][slot]["content"]["parts"][key.part]["text"];
		if before == after {
			continue;
		}
		if run.immutable {
			return Err(error(
				"buffered GenerateContent cannot mutate signed or attributed text",
			));
		}
		let (Some(before), Some(after)) = (before.as_str(), after.as_str()) else {
			return Err(error(
				"unrepresentable buffered GenerateContent text mutation",
			));
		};
		if run.first_copy.is_none() {
			return Err(error(
				"GenerateContent changed run has no original position",
			));
		}
		restored["candidates"][slot]["content"]["parts"][key.part]["text"] =
			Value::String(before.to_owned());
		changes.insert(*key, after.to_owned());
	}
	if &restored != original {
		return Err(error(
			"unrepresentable buffered GenerateContent metadata mutation",
		));
	}
	Ok(changes)
}
pub(crate) struct BufferedGenerateContentGuardResponse<'a> {
	response: &'a mut generate_content::Response,
	original: &'a Value,
	protocol: &'a GenerateContentEventState,
	slots: &'a BTreeMap<u32, usize>,
	limit: usize,
}
impl ResponseType for BufferedGenerateContentGuardResponse<'_> {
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
			"buffered GenerateContent webhook choice count changed"
		);
		let mut total = 0usize;
		for key in self.protocol.runs.keys() {
			let content = self.response.0.candidates[self.slots[&key.candidate]]
				.content
				.as_ref()
				.ok_or_else(|| anyhow::anyhow!("GenerateContent original content disappeared"))?;
			let Some(Part::Text(part)) = content.parts.get(key.part) else {
				anyhow::bail!("GenerateContent original text position disappeared")
			};
			total = total
				.checked_add(part.text.len())
				.ok_or_else(|| anyhow::anyhow!("GenerateContent guard text overflow"))?;
		}
		let mut replacements = Vec::new();
		for (candidate, slot) in self.slots {
			let choice = &choices[*slot];
			anyhow::ensure!(
				choice.message.role == before[*slot].message.role,
				"buffered GenerateContent webhook role changed"
			);
			if choice.message.content == before[*slot].message.content {
				continue;
			}
			let mut visible = self
				.protocol
				.runs
				.range(
					Key {
						candidate: *candidate,
						part: 0,
					}..=Key {
						candidate: *candidate,
						part: usize::MAX,
					},
				)
				.filter(|(_, run)| !run.thought);
			let Some((key, run)) = visible.next() else {
				anyhow::bail!("buffered GenerateContent webhook has no original visible text")
			};
			anyhow::ensure!(
				visible.next().is_none(),
				"buffered GenerateContent webhook multi-run mutation is ambiguous"
			);
			anyhow::ensure!(
				!run.immutable,
				"buffered GenerateContent cannot mutate signed or attributed text"
			);
			total = total
				.checked_sub(before[*slot].message.content.len())
				.and_then(|n| n.checked_add(choice.message.content.len()))
				.ok_or_else(|| anyhow::anyhow!("GenerateContent guard text overflow"))?;
			replacements.push((*slot, key.part));
		}
		anyhow::ensure!(
			total <= self.limit,
			"buffered GenerateContent guard text limit exceeded"
		);
		for (slot, part) in replacements {
			let Part::Text(text) = &mut self.response.0.candidates[slot]
				.content
				.as_mut()
				.expect("validated content")
				.parts[part]
			else {
				unreachable!("validated text")
			};
			text.text = choices[slot].message.content.to_string();
		}
		Ok(())
	}
	fn serialize(&self) -> serde_json::Result<Vec<u8>> {
		let bytes = bounded_json(&self.response.0, self.limit).map_err(serde::ser::Error::custom)?;
		let updated = serde_json::from_slice(&bytes)?;
		changed_fields(self.original, &updated, self.protocol, self.slots)
			.map_err(serde::ser::Error::custom)?;
		Ok(bytes)
	}
	fn visit_text_mut(&mut self, visitor: &mut dyn FnMut(ResponseText, &mut String)) {
		for (candidate, slot) in self.slots {
			// Preserve native thought/immutable-before-visible visitation while each
			// stream run remains a single string without invented separators.
			for special in [true, false] {
				for (key, run) in self.protocol.runs.range(
					Key {
						candidate: *candidate,
						part: 0,
					}..=Key {
						candidate: *candidate,
						part: usize::MAX,
					},
				) {
					if (run.thought || run.immutable) != special {
						continue;
					}
					let Some(content) = self.response.0.candidates[*slot].content.as_mut() else {
						continue;
					};
					if let Some(Part::Text(text)) = content.parts.get_mut(key.part) {
						visitor(
							ResponseText {
								scope: ContentScope::Messages,
								signed: run.immutable,
							},
							&mut text.text,
						);
					}
				}
			}
		}
	}
}
