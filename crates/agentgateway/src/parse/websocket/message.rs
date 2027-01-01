//! Bounded complete WebSocket messages, with no fragment or decoder-error passthrough.
use bytes::{Bytes, BytesMut};
use websocket_sans_io::{FrameInfo, Opcode, WebsocketFrameEvent};

#[derive(Debug)]
pub(super) struct FrameError(pub &'static str);
impl std::fmt::Display for FrameError {
	fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
		f.write_str(self.0)
	}
}
impl std::error::Error for FrameError {}

pub(super) struct WsFrameAccumulator {
	decoder: websocket_sans_io::WebsocketFrameDecoder,
	limit: usize,
	masked: Option<bool>,
	pending: BytesMut,
	frame_raw: BytesMut,
	frame_payload: BytesMut,
	current: Option<FrameInfo>,
	message_kind: Option<Opcode>,
	message_raw: BytesMut,
	message_payload: BytesMut,
	message_size: usize,
}

#[derive(Debug)]
pub(super) enum WsCompletedFrame {
	Text { raw: Bytes, payload: Bytes },
	Other { raw: Bytes },
}

impl WsFrameAccumulator {
	pub(super) fn new(limit: usize) -> Self {
		Self {
			decoder: websocket_sans_io::WebsocketFrameDecoder::new(),
			limit,
			masked: None,
			pending: BytesMut::new(),
			frame_raw: BytesMut::new(),
			frame_payload: BytesMut::new(),
			current: None,
			message_kind: None,
			message_raw: BytesMut::new(),
			message_payload: BytesMut::new(),
			message_size: 0,
		}
	}
	pub(super) fn guarded(limit: usize, masked: bool) -> Self {
		Self {
			masked: Some(masked),
			..Self::new(limit)
		}
	}
	pub(super) fn push(&mut self, bytes: &[u8]) {
		self.pending.extend_from_slice(bytes);
	}
	pub(super) fn finish(&self) -> Result<(), FrameError> {
		if !self.pending.is_empty()
			|| !self.frame_raw.is_empty()
			|| self.current.is_some()
			|| self.message_kind.is_some()
			|| !self.decoder.eof_valid()
		{
			return Err(FrameError("incomplete WebSocket message"));
		}
		Ok(())
	}
	// Raw headers must be bounded too: arbitrarily many empty continuations cannot
	// consume unlimited memory while staying under the semantic payload limit.
	fn raw_limit(&self) -> usize {
		self.limit.saturating_mul(8).saturating_add(14)
	}
	fn start(&mut self, info: FrameInfo) -> Result<(), FrameError> {
		if !info.is_reasonable() || self.masked.is_some_and(|m| m != info.mask.is_some()) {
			return Err(FrameError("invalid WebSocket frame header"));
		}
		let size =
			usize::try_from(info.payload_length).map_err(|_| FrameError("WebSocket length overflow"))?;
		if size > self.limit {
			return Err(FrameError("WebSocket frame limit exceeded"));
		}
		if info.opcode.is_control() {
			if size > 125 {
				return Err(FrameError("oversized WebSocket control frame"));
			}
		} else {
			match info.opcode {
				Opcode::Text | Opcode::Binary if self.message_kind.is_none() => {
					self.message_kind = Some(info.opcode);
				},
				Opcode::Continuation if self.message_kind.is_some() => {},
				_ => return Err(FrameError("invalid WebSocket fragment sequence")),
			}
			self.message_size = self
				.message_size
				.checked_add(size)
				.filter(|size| *size <= self.limit)
				.ok_or(FrameError("WebSocket message limit exceeded"))?;
		}
		self.current = Some(info);
		Ok(())
	}
	pub(super) fn drain_frames(&mut self) -> Result<Vec<WsCompletedFrame>, FrameError> {
		let mut frames = Vec::new();
		// The decoder unmasks in place; keep original wire for unchanged messages.
		let mut copy = self.pending.to_vec();
		let mut remaining = copy.as_mut_slice();
		loop {
			let decoded = self
				.decoder
				.add_data(remaining)
				.map_err(|_| FrameError("invalid WebSocket frame"))?;
			if decoded.consumed_bytes == 0
				&& matches!(
					&decoded.event,
					None | Some(WebsocketFrameEvent::PayloadChunk { .. })
				) {
				break;
			}
			if let Some(WebsocketFrameEvent::Start { frame_info, .. }) = &decoded.event {
				self.start(*frame_info)?;
			}
			let raw = self.pending.split_to(decoded.consumed_bytes);
			if self
				.frame_raw
				.len()
				.checked_add(raw.len())
				.is_none_or(|n| n > self.limit.saturating_add(14))
			{
				return Err(FrameError("WebSocket retained frame limit exceeded"));
			}
			self.frame_raw.extend_from_slice(&raw);
			if matches!(
				&decoded.event,
				Some(WebsocketFrameEvent::PayloadChunk { .. })
			) {
				self
					.frame_payload
					.extend_from_slice(&remaining[..decoded.consumed_bytes]);
			}
			if let Some(WebsocketFrameEvent::End { frame_info, .. }) = decoded.event {
				self.current = None;
				if frame_info.opcode.is_control() {
					if frame_info.opcode == Opcode::ConnectionClose {
						let payload = &self.frame_payload;
						if payload.len() == 1
							|| (payload.len() > 2 && std::str::from_utf8(&payload[2..]).is_err())
						{
							return Err(FrameError("invalid WebSocket close payload"));
						}
					}
					frames.push(WsCompletedFrame::Other {
						raw: self.frame_raw.split().freeze(),
					});
					self.frame_payload.clear();
				} else {
					if self
						.message_raw
						.len()
						.checked_add(self.frame_raw.len())
						.is_none_or(|n| n > self.raw_limit())
					{
						return Err(FrameError("WebSocket retained message limit exceeded"));
					}
					self.message_raw.extend_from_slice(&self.frame_raw.split());
					if self.message_kind == Some(Opcode::Text) {
						self.message_payload.extend_from_slice(&self.frame_payload);
					}
					self.frame_payload.clear();
					if frame_info.fin {
						let raw = self.message_raw.split().freeze();
						if self.message_kind.take() == Some(Opcode::Text) {
							let payload = self.message_payload.split().freeze();
							std::str::from_utf8(&payload)
								.map_err(|_| FrameError("invalid WebSocket text UTF-8"))?;
							frames.push(WsCompletedFrame::Text { raw, payload });
						} else {
							frames.push(WsCompletedFrame::Other { raw });
						}
						self.message_size = 0;
					}
				}
			}
			remaining = &mut remaining[decoded.consumed_bytes..];
		}
		Ok(frames)
	}
}

#[cfg(test)]
mod tests {
	use websocket_sans_io::WebsocketFrameEncoder;

	use super::*;

	fn frame(opcode: Opcode, fin: bool, payload: &[u8], masked: bool) -> Bytes {
		let mut encoder = WebsocketFrameEncoder::new();
		let header = encoder.start_frame(&FrameInfo {
			opcode,
			fin,
			payload_length: payload.len() as u64,
			mask: masked.then_some([1, 2, 3, 4]),
			reserved: 0,
		});
		let mut wire = header.to_vec();
		let mut data = payload.to_vec();
		encoder.transform_frame_payload(&mut data);
		wire.extend_from_slice(&data);
		wire.into()
	}
	#[test]
	fn realtime_messages_every_transport_cut_and_mid_payload_progress() {
		let text = "{\"text\":\"привет@example.com\"}".as_bytes();
		for masked in [false, true] {
			let wire = frame(Opcode::Text, true, text, masked);
			for cut in 0..=wire.len() {
				let mut decoder = WsFrameAccumulator::guarded(text.len(), masked);
				decoder.push(&wire[..cut]);
				let mut got = decoder.drain_frames().unwrap();
				decoder.push(&wire[cut..]);
				got.extend(decoder.drain_frames().unwrap());
				decoder.finish().unwrap();
				assert!(
					matches!(got.as_slice(), [WsCompletedFrame::Text {raw,payload}] if raw==&wire && payload.as_ref()==text)
				);
			}
		}
	}
	#[test]
	fn realtime_messages_fragmented_utf8_control_and_raw_ownership() {
		let text = "aé@example.com".as_bytes();
		for masked in [false, true] {
			let first = frame(Opcode::Text, false, &text[..2], masked);
			let ping = frame(Opcode::Ping, true, b"p", masked);
			let last = frame(Opcode::Continuation, true, &text[2..], masked);
			let mut decoder = WsFrameAccumulator::guarded(text.len(), masked);
			let mut got = Vec::new();
			for part in [&first, &ping, &last] {
				for byte in part.iter() {
					decoder.push(&[*byte]);
					got.extend(decoder.drain_frames().unwrap());
				}
			}
			decoder.finish().unwrap();
			let mut expected = first.to_vec();
			expected.extend_from_slice(&last);
			assert!(
				matches!(got.as_slice(), [WsCompletedFrame::Other{raw:control}, WsCompletedFrame::Text{raw,payload}]
				if control==&ping && raw.as_ref()==expected && payload.as_ref()==text)
			);
		}
	}
	#[test]
	fn realtime_messages_invalid_sequences_utf8_and_truncation_are_errors() {
		for wire in [
			frame(Opcode::Continuation, true, b"x", true),
			frame(Opcode::Ping, false, b"x", true),
			frame(Opcode::Text, true, b"x", false),
			frame(Opcode::Text, true, &[0xff], true),
		] {
			let mut decoder = WsFrameAccumulator::guarded(128, true);
			decoder.push(&wire);
			assert!(decoder.drain_frames().is_err());
		}
		let wire = frame(Opcode::Text, true, b"abc", true);
		for end in 1..wire.len() {
			let mut decoder = WsFrameAccumulator::guarded(128, true);
			decoder.push(&wire[..end]);
			assert!(decoder.drain_frames().unwrap().is_empty());
			assert!(decoder.finish().is_err());
		}
	}
	#[test]
	fn realtime_messages_empty_fragments_are_bounded_by_retained_wire() {
		let mut decoder = WsFrameAccumulator::guarded(16, true);
		decoder.push(&frame(Opcode::Text, false, b"", true));
		assert!(decoder.drain_frames().unwrap().is_empty());
		for _ in 0..128 {
			decoder.push(&frame(Opcode::Continuation, false, b"", true));
			if decoder.drain_frames().is_err() {
				return;
			}
		}
		panic!("empty fragments must exhaust bounded retained headers");
	}
}
