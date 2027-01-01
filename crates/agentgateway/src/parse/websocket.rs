use std::io::{Error, IoSlice};
use std::pin::Pin;
use std::task::{Context, Poll, ready};

use async_openai::types::realtime::RealtimeResponseUsage;
use bytes::{Bytes, BytesMut};
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, ReadBuf};
use websocket_sans_io::{FrameInfo, Opcode, WebsocketFrameEncoder};

mod message;
use message::{WsCompletedFrame, WsFrameAccumulator};
#[cfg(test)]
mod realtime_incremental_tests;
mod realtime_response;
#[cfg(test)]
mod realtime_tests;

use crate::llm::policy::{PromptGuard, StreamingGuardrailOutcome};
use crate::llm::{LLMInfo, LLMResponse};
use crate::proxy::httpproxy::PolicyClient;
use crate::telemetry::log::AsyncLog;

#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct ResponseDoneEvent {
	/// The response resource.
	pub response: ResponseResource,
}

#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct ResponseResource {
	/// Usage statistics for the response.
	pub usage: Option<RealtimeResponseUsage>,
}

struct Parser<IO> {
	inner: IO,
	frames: Option<WsFrameAccumulator>,
	log: AsyncLog<LLMInfo>,
}

fn record_usage(log: &AsyncLog<LLMInfo>, usage: RealtimeResponseUsage) {
	log.non_atomic_mutate(|info| {
		info.response = LLMResponse {
			input_tokens: Some(usage.input_tokens as u64),
			output_tokens: Some(usage.output_tokens as u64),
			total_tokens: Some(usage.total_tokens as u64),
			cached_input_tokens: usage
				.input_token_details
				.as_ref()
				.and_then(|details| details.cached_tokens)
				.map(|n| n as u64),
			..Default::default()
		};
	});
}
impl<IO> Parser<IO> {
	fn emit(&self, data: Bytes) {
		if let Ok(value) = serde_json::from_slice::<serde_json::Value>(&data)
			&& value["type"] == "response.done"
			&& let Ok(done) = serde_json::from_value::<ResponseDoneEvent>(value)
			&& let Some(usage) = done.response.usage
		{
			record_usage(&self.log, usage);
		}
	}
}

impl<IO: AsyncWrite + Unpin + 'static> AsyncWrite for Parser<IO> {
	fn poll_write(
		mut self: Pin<&mut Self>,
		cx: &mut Context<'_>,
		buf: &[u8],
	) -> Poll<Result<usize, Error>> {
		Pin::new(&mut self.inner).poll_write(cx, buf)
	}

	fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Error>> {
		Pin::new(&mut self.inner).poll_flush(cx)
	}

	fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Error>> {
		Pin::new(&mut self.inner).poll_shutdown(cx)
	}

	fn poll_write_vectored(
		mut self: Pin<&mut Self>,
		cx: &mut Context<'_>,
		bufs: &[IoSlice<'_>],
	) -> Poll<Result<usize, Error>> {
		Pin::new(&mut self.inner).poll_write_vectored(cx, bufs)
	}

	fn is_write_vectored(&self) -> bool {
		self.inner.is_write_vectored()
	}
}
impl<IO: AsyncRead + Unpin + 'static> AsyncRead for Parser<IO> {
	fn poll_read(
		mut self: Pin<&mut Self>,
		cx: &mut Context<'_>,
		buf: &mut ReadBuf<'_>,
	) -> Poll<std::io::Result<()>> {
		let orig = buf.filled().len();
		ready!(Pin::new(&mut self.inner).poll_read(cx, buf)?);
		if buf.filled().len() - orig == 0 {
			// EOF
			return Poll::Ready(Ok(()));
		}
		let Some(frames) = &mut self.frames else {
			return Poll::Ready(Ok(()));
		};
		frames.push(&buf.filled()[orig..]);
		let Ok(completed) = frames.drain_frames() else {
			self.frames = None;
			return Poll::Ready(Ok(()));
		};
		for frame in completed {
			if let WsCompletedFrame::Text { payload, .. } = frame {
				self.emit(payload);
			}
		}
		Poll::Ready(Ok(()))
	}
}

pub async fn parser<IO>(
	body: IO,
	log: AsyncLog<LLMInfo>,
	frame_limit: usize,
) -> impl AsyncRead + AsyncWrite + Unpin + 'static
where
	IO: AsyncRead + AsyncWrite + Unpin + 'static,
{
	Parser {
		inner: body,
		frames: Some(WsFrameAccumulator::new(frame_limit)),
		log,
	}
}

// ---------------------------------------------------------------------------
// Guarded WebSocket realtime proxy
// ---------------------------------------------------------------------------

/// Encode a WebSocket text frame (server-side, unmasked) containing `payload`.
fn encode_ws_text_frame(payload: &[u8]) -> Bytes {
	let mut encoder = WebsocketFrameEncoder::new();
	let frame_info = FrameInfo {
		opcode: Opcode::Text,
		payload_length: payload.len() as u64,
		mask: None,
		fin: true,
		reserved: 0,
	};
	let header = encoder.start_frame(&frame_info);
	let mut out = BytesMut::with_capacity(header.len() + payload.len());
	out.extend_from_slice(&header);
	out.extend_from_slice(payload);
	out.freeze()
}

/// Encode a WebSocket text frame with `mask` (client-side, masked).
fn encode_ws_text_frame_masked(payload: &[u8], mask: [u8; 4]) -> Bytes {
	let mut encoder = WebsocketFrameEncoder::new();
	let frame_info = FrameInfo {
		opcode: Opcode::Text,
		payload_length: payload.len() as u64,
		mask: Some(mask),
		fin: true,
		reserved: 0,
	};
	let header = encoder.start_frame(&frame_info);
	let mut out = BytesMut::with_capacity(header.len() + payload.len());
	out.extend_from_slice(&header);
	let mut payload_copy = payload.to_vec();
	encoder.transform_frame_payload(&mut payload_copy);
	out.extend_from_slice(&payload_copy);
	out.freeze()
}

/// Synthetic WebSocket error event sent when a guardrail blocks content.
fn guardrail_blocked_ws_event_bytes(blocked: StreamingGuardrailOutcome) -> Bytes {
	let mut event = blocked.into_event();
	event.insert("type".to_string(), "error".into());
	encode_ws_text_frame(serde_json::Value::Object(event).to_string().as_bytes())
}

/// Target the response which actually failed, using a fresh client-side frame mask.
fn response_cancel_event_bytes(response_id: &str) -> Bytes {
	let value = serde_json::json!({"type":"response.cancel","response_id":response_id});
	encode_ws_text_frame_masked(value.to_string().as_bytes(), rand::random())
}
fn inspection_error_frame(request: bool) -> Bytes {
	let code = if request {
		"request_inspection_failed"
	} else {
		"response_inspection_failed"
	};
	encode_ws_text_frame(
		serde_json::json!({"type":"error","error":{
			"type":"invalid_request_error","code":code,"message":"Realtime guard inspection failed"
		}})
		.to_string()
		.as_bytes(),
	)
}
// ---------------------------------------------------------------------------
// WebSocket frame accumulator
// ---------------------------------------------------------------------------

// ---------------------------------------------------------------------------
// Guarded realtime proxy
// ---------------------------------------------------------------------------

/// Inspect complete request messages and contain response findings through terminal copies.
/// Response evaluation remains windowed; this does not certify safe prefix release.
#[allow(clippy::too_many_arguments)]
pub async fn guarded_realtime_proxy<C, S>(
	client: C,
	server: S,
	frame_limit: usize,
	guard: PromptGuard,
	policy_client: PolicyClient,
	log: AsyncLog<LLMInfo>,
	req_headers: ::http::HeaderMap,
	original: Option<std::sync::Arc<crate::cel::RequestSnapshot>>,
	guardrail_log: crate::telemetry::log::GuardrailLog,
) where
	C: AsyncRead + AsyncWrite + Unpin + Send + 'static,
	S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
	use realtime_response::{Directive, RealtimeResponses};

	use crate::llm::policy::realtime_request::{RequestDecision, parse_event};
	let (mut client_reader, mut client_writer) = tokio::io::split(client);
	let (mut server_reader, mut server_writer) = tokio::io::split(server);
	// Backpressure is in complete bounded messages, not an unbounded task list.
	let (client_tx, mut client_rx) = tokio::sync::mpsc::channel::<Bytes>(2);
	let (server_tx, mut server_rx) = tokio::sync::mpsc::channel::<Bytes>(2);
	let mut responses = RealtimeResponses::new(
		&guard,
		&policy_client,
		&req_headers,
		original.clone(),
		guardrail_log.clone(),
		frame_limit,
	);
	let response_guards = !guard.response.is_empty();
	let client_to_server = {
		let server_tx = server_tx.clone();
		let client_tx = client_tx.clone();
		async move {
			let result: anyhow::Result<()> = async {
				let mut frames = WsFrameAccumulator::guarded(frame_limit, true);
				let mut read = [0u8; 4096];
				loop {
					let n = client_reader.read(&mut read).await?;
					if n == 0 {
						frames.finish()?;
						break;
					}
					frames.push(&read[..n]);
					for frame in frames.drain_frames()? {
						let wire = match frame {
							WsCompletedFrame::Text { raw, payload } => {
								match guard
									.inspect_realtime_request(
										&payload,
										frame_limit,
										&policy_client,
										&req_headers,
										original.as_deref(),
										Some(&guardrail_log),
									)
									.await?
								{
									RequestDecision::Forward(Some(changed)) => {
										encode_ws_text_frame_masked(&changed, rand::random())
									},
									RequestDecision::Forward(None) => raw,
									RequestDecision::Blocked(blocked) => {
										client_tx
											.send(guardrail_blocked_ws_event_bytes(blocked))
											.await?;
										continue;
									},
								}
							},
							WsCompletedFrame::Other { raw } => raw,
						};
						server_tx.send(wire).await?;
					}
				}
				Ok(())
			}
			.await;
			if let Err(error) = &result {
				tracing::warn!(%error, "Realtime request inspection ended");
				let _ = tokio::time::timeout(
					std::time::Duration::from_secs(5),
					client_tx.send(inspection_error_frame(true)),
				)
				.await;
			}
			result
		}
	};
	let server_to_client = async move {
		let result: anyhow::Result<()> = async {
			let mut frames = WsFrameAccumulator::guarded(frame_limit, false);
			let mut read = [0u8; 4096];
			loop {
				let n = server_reader.read(&mut read).await?;
				if n == 0 {
					frames.finish()?;
					responses.finish()?;
					break;
				}
				frames.push(&read[..n]);
				for frame in frames.drain_frames()? {
					match frame {
						WsCompletedFrame::Text { raw, payload } => {
							// Telemetry is independent of whether a terminal copy is suppressed.
							if let Ok(value) = serde_json::from_slice::<serde_json::Value>(&payload)
								&& value["type"] == "response.done"
								&& let Ok(done) = serde_json::from_value::<ResponseDoneEvent>(value)
								&& let Some(usage) = done.response.usage
							{
								record_usage(&log, usage);
							}
							if !response_guards {
								client_tx.send(raw).await?;
								continue;
							}
							let value = parse_event(&payload, frame_limit)?;
							for directive in responses.process(&value, raw).await? {
								match directive {
									Directive::Forward(wire) => client_tx.send(wire).await?,
									Directive::Intervene {
										response_id,
										outcome,
									} => {
										client_tx
											.send(guardrail_blocked_ws_event_bytes(outcome))
											.await?;
										if let Some(id) = response_id {
											server_tx.send(response_cancel_event_bytes(&id)).await?;
										}
									},
									Directive::Cancel { response_id } => {
										server_tx
											.send(response_cancel_event_bytes(&response_id))
											.await?
									},
								}
							}
						},
						WsCompletedFrame::Other { raw } => client_tx.send(raw).await?,
					}
				}
			}
			Ok(())
		}
		.await;
		if let Err(error) = &result {
			tracing::warn!(%error, "Realtime response inspection ended");
			let _ = tokio::time::timeout(
				std::time::Duration::from_secs(5),
				client_tx.send(inspection_error_frame(false)),
			)
			.await;
		}
		result
	};
	let mut readers = Box::pin(async move {
		tokio::select! { result = client_to_server => result, result = server_to_client => result }
	});
	let mut writers = Box::pin(async move {
		tokio::try_join!(
			async {
				while let Some(bytes) = client_rx.recv().await {
					client_writer.write_all(&bytes).await?;
				}
				client_writer.shutdown().await
			},
			async {
				while let Some(bytes) = server_rx.recv().await {
					server_writer.write_all(&bytes).await?;
				}
				server_writer.shutdown().await
			}
		)
	});
	// These futures are scoped to the connection: cancellation never detaches writers.
	tokio::select! {
		_ = &mut readers => {
			drop(readers);
			let _ = tokio::time::timeout(std::time::Duration::from_secs(5), &mut writers).await;
		},
		_ = &mut writers => {},
	}
}

#[cfg(test)]
mod tests {
	use serde_json::json;

	use super::*;

	#[rstest::rstest]
	#[case::overrides_type(
		StreamingGuardrailOutcome::Blocked(r#"{"type":"other","error":{"code":"blocked"}}"#.into()),
		json!({"type": "error", "error": {"code": "blocked"}})
	)]
	#[case::bare_error(
		StreamingGuardrailOutcome::Blocked(r#"{"type":"permission_error"}"#.into()),
		json!({"type": "error", "error": {"type": "permission_error"}})
	)]
	#[case::plain_text(
		StreamingGuardrailOutcome::Blocked("no".into()),
		json!({"type": "error", "error": {
			"type": "guardrail_blocked", "code": "guardrail_intervention", "message": "no"
		}})
	)]
	fn realtime_rejection_event(
		#[case] blocked: StreamingGuardrailOutcome,
		#[case] expected: serde_json::Value,
	) {
		let mut frames = WsFrameAccumulator::new(1024);
		frames.push(&guardrail_blocked_ws_event_bytes(blocked));
		let completed = frames.drain_frames().ok().unwrap();
		let [WsCompletedFrame::Text { payload, .. }] = completed.as_slice() else {
			panic!("expected one text frame");
		};
		assert_eq!(
			serde_json::from_slice::<serde_json::Value>(payload).unwrap(),
			expected
		);
	}

	#[test]
	fn checks_frame_limit_before_payload() {
		let mut frames = WsFrameAccumulator::new(4);
		let valid = encode_ws_text_frame_masked(b"test", [1, 2, 3, 4]);
		frames.push(&valid);
		let Ok(completed) = frames.drain_frames() else {
			panic!("frame at the limit should be accepted");
		};
		assert!(matches!(
			completed.as_slice(),
			[WsCompletedFrame::Text { raw, payload }]
				if raw == &valid && payload.as_ref() == b"test"
		));

		let header = WebsocketFrameEncoder::new().start_frame(&FrameInfo {
			opcode: Opcode::Text,
			payload_length: 5,
			mask: Some([1, 2, 3, 4]),
			fin: true,
			reserved: 0,
		});
		frames.push(&header);
		assert!(frames.drain_frames().is_err());
	}
}
