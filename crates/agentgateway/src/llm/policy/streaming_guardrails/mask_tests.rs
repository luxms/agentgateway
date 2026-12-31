use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use http_body_util::BodyExt as _;
use serde_json::{Value, json};

use super::*;
use crate::llm::policy::{
	ResponseGuardKind, StreamingBuiltin, VerifiedAction, VerifiedBuiltinGuard, buffered_chat,
};
use crate::telemetry::metrics::GuardrailLabels;

fn guard() -> ResponseGuard {
	serde_json::from_value(json!({"regex":{"action":"mask","rules":[{"builtin":"ssn"}]}})).unwrap()
}
fn event(choices: Value) -> Bytes {
	Bytes::from(format!(
		"data: {}\n\n",
		json!({"choices":choices,"vendor":{"keep":true}})
	))
}
fn delta(index: u64, field: &str, text: &str) -> Bytes {
	let mut fields = serde_json::Map::new();
	fields.insert(field.into(), json!(text));
	event(json!([{"index":index,"delta":fields}]))
}
fn done() -> Bytes {
	Bytes::from_static(b"data: [DONE]\n\n")
}
fn input(chunks: Vec<Bytes>) -> agent_http::RawBody {
	agent_http::RawBody::from_stream(futures_util::stream::iter(
		chunks.into_iter().map(Ok::<_, std::io::Error>),
	))
}
fn wrap(chunks: Vec<Bytes>, client: &PolicyClient, limit: usize) -> agent_http::RawBody {
	GuardedSseBody::verified_builtin(
		input(chunks),
		guard(),
		VerifiedBuiltinGuard {
			ordered_mask: None,
			detectors: StreamingBuiltin::Ssn.into(),
			action: VerifiedAction::Mask,
		},
		client.clone(),
		GuardrailLog::default(),
		None,
		None,
		limit,
		None,
	)
}
fn partitions(wire: &Bytes) -> Vec<Vec<Bytes>> {
	let mut result: Vec<_> = (0..=wire.len())
		.map(|at| vec![wire.slice(..at), wire.slice(at..)])
		.collect();
	result.push((0..wire.len()).map(|at| wire.slice(at..at + 1)).collect());
	result
}
fn events(wire: &Bytes) -> Vec<Value> {
	let mut decoder = SseDecoder::new(wire.len().max(1));
	let mut input = bytes::BytesMut::from(wire.as_ref());
	let mut result = Vec::new();
	while let Some(frame) = decoder.decode_eof(&mut input).unwrap() {
		match frame {
			SseFrame::Event(data) if data.as_ref() == b"[DONE]" => {},
			SseFrame::Event(data) => result.push(serde_json::from_slice(&data).unwrap()),
			SseFrame::TooLarge => panic!("replayed event larger than total wire"),
		}
	}
	result
}
fn fields(wire: &Bytes) -> BTreeMap<(u64, String), String> {
	let mut fields = BTreeMap::new();
	for event in events(wire) {
		assert!(
			event.get("error").is_none(),
			"unexpected guard error: {event}"
		);
		if let Some(choices) = event["choices"].as_array() {
			for choice in choices {
				for field in ["content", "refusal", "reasoning", "reasoning_content"] {
					if let Some(text) = choice["delta"][field].as_str() {
						fields
							.entry((choice["index"].as_u64().unwrap(), field.to_owned()))
							.or_insert_with(String::new)
							.push_str(text);
					}
				}
			}
		}
	}
	fields
}
async fn oracle(wire: Bytes) -> BTreeMap<(u64, String), String> {
	let limit = wire.len().saturating_mul(2).max(65536);
	let mut body = input(vec![wire]);
	let mut collected = buffered_chat::collect(&mut body, limit).await.unwrap();
	let guard = guard();
	let ResponseGuardKind::Regex(rules) = guard.kind else {
		unreachable!()
	};
	Policy::apply_regex_response(
		&mut collected.response,
		&rules,
		&guard.rejection,
		&guard.scope,
	)
	.unwrap();
	fields(&collected.replay().unwrap().bytes)
}
fn checks(client: &PolicyClient, action: GuardrailAction) -> u64 {
	client
		.inputs
		.metrics
		.guardrail_checks
		.get_or_create(&GuardrailLabels {
			phase: GuardrailPhase::Response,
			action,
		})
		.get()
}

#[tokio::test]
async fn ssn_mask_all_forms_and_cross_delta_transport_cuts_match_buffered() {
	let client = crate::test_helpers::policy_client();
	for number in [
		"123456789",
		"12345-6789",
		"123-456789",
		"123-45-6789",
		"123 45.6789",
	] {
		for at in 0..=number.len() {
			let wire = Bytes::from(
				[
					delta(0, "content", &number[..at]),
					delta(0, "content", &number[at..]),
					done(),
				]
				.concat(),
			);
			let expected = oracle(wire.clone()).await;
			assert_eq!(expected[&(0, "content".into())], "<SSN>");
			for chunks in partitions(&wire) {
				let output = wrap(chunks, &client, 4096)
					.collect()
					.await
					.unwrap()
					.to_bytes();
				assert_eq!(fields(&output), expected);
				assert_eq!(String::from_utf8_lossy(&output).matches("<SSN>").count(), 1);
				let content = fields(&output).remove(&(0, "content".into())).unwrap();
				assert!(!content.bytes().any(|byte| byte.is_ascii_digit()));
			}
		}
	}
}

#[tokio::test]
async fn mask_projection_uses_original_offsets_and_keeps_marker_in_first_nonempty_span() {
	let client = crate::test_helpers::policy_client();
	let chunks = vec![
		delta(0, "content", ""),
		delta(0, "content", "前\\\"\n "),
		event(
			json!([{"index":0,"delta":{"content":"123","refusal":"no 987"}},{"index":1,"delta":{"content":"unrelated"}}]),
		),
		event(
			json!([{"index":1,"delta":{"content":" safe"}},{"index":0,"delta":{"content":"-45","refusal":"-65-"}}]),
		),
		delta(0, "content", "-6789 後"),
		delta(0, "refusal", "4321 thanks"),
		done(),
	];
	let wire = Bytes::from(chunks.concat());
	let expected = oracle(wire.clone()).await;
	for chunks in [
		chunks,
		vec![wire.clone()],
		(0..wire.len()).map(|at| wire.slice(at..at + 1)).collect(),
	] {
		let output = wrap(chunks, &client, 8192)
			.collect()
			.await
			.unwrap()
			.to_bytes();
		assert_eq!(fields(&output), expected);
		let result = events(&output);
		assert_eq!(result[0]["choices"][0]["delta"]["content"], "");
		assert_eq!(result[1]["choices"][0]["delta"]["content"], "前\\\"\n ");
		assert_eq!(result[2]["choices"][0]["delta"]["content"], "<SSN>");
		assert_eq!(result[3]["choices"][1]["delta"]["content"], "");
		assert_eq!(result[4]["choices"][0]["delta"]["content"], " 後");
		assert_eq!(result[2]["choices"][0]["delta"]["refusal"], "no <SSN>");
		assert_eq!(result[3]["choices"][1]["delta"]["refusal"], "");
		assert_eq!(result[5]["choices"][0]["delta"]["refusal"], " thanks");
	}
}

#[tokio::test]
async fn multiple_and_overlapping_recognizer_hits_emit_only_complete_mask_edits() {
	let client = crate::test_helpers::policy_client();
	let source = "123-45-6789 / 987-65-4321 / 123456789";
	let wire = Bytes::from([delta(0, "content", source), done()].concat());
	let expected = oracle(wire.clone()).await;
	for chunks in partitions(&wire) {
		let output = wrap(chunks, &client, 4096)
			.collect()
			.await
			.unwrap()
			.to_bytes();
		assert_eq!(fields(&output), expected);
		assert_eq!(
			fields(&output)[&(0, "content".into())],
			"<SSN> / <SSN> / <SSN>"
		);
	}
}

#[tokio::test]
async fn mask_keeps_real_unicode_context_and_provisional_word_continuations() {
	let client = crate::test_helpers::policy_client();
	for left in ["", "x", "_", "Ж", "\u{301}", "\u{200d}", "😀"] {
		for right in ["", "x", "0", "_", "\u{301}", "\u{200d}", " ", "😀"] {
			let wire = Bytes::from(
				[
					delta(0, "content", left),
					delta(0, "content", "123-45-6789"),
					delta(0, "content", right),
					done(),
				]
				.concat(),
			);
			let expected = oracle(wire.clone()).await;
			for chunks in [
				vec![wire.clone()],
				(0..wire.len()).map(|at| wire.slice(at..at + 1)).collect(),
			] {
				let output = wrap(chunks, &client, 4096)
					.collect()
					.await
					.unwrap()
					.to_bytes();
				assert_eq!(fields(&output), expected);
				if !expected[&(0, "content".into())].contains("<SSN>") {
					assert_eq!(output, wire, "unmodified events must remain byte-identical");
				}
			}
		}
	}
}

#[tokio::test]
async fn changed_sse_preserves_bom_controls_multiline_json_and_line_endings() {
	let client = crate::test_helpers::policy_client();
	for ending in ["\n", "\r", "\r\n"] {
		let wire = Bytes::from(format!(
			"\u{feff}: prefix{e}{e}event: chunk{e}id: 7{e}retry: 1{e}data: {{\"choices\":[{{\"index\":0,{e}data: \"delta\":{{\"content\":\"123-45-6789\"}},\"finish_reason\":\"stop\"}}]}}{e}{e}data: [DONE]{e}{e}: tail{e}",
			e = ending
		));
		let expected = oracle(wire.clone()).await;
		for chunks in partitions(&wire) {
			let output = wrap(chunks, &client, 4096)
				.collect()
				.await
				.unwrap()
				.to_bytes();
			assert_eq!(fields(&output), expected);
			assert!(output.starts_with(b"\xef\xbb\xbf"));
			let text = std::str::from_utf8(&output).unwrap();
			for keep in [": prefix", "event: chunk", "id: 7", "retry: 1", ": tail"] {
				assert!(text.contains(keep));
			}
			assert!(!text.contains("123-45-6789"));
		}
	}
}

#[tokio::test]
async fn reasoning_is_never_mask_eligible_even_before_a_later_signature() {
	let client = crate::test_helpers::policy_client();
	for field in ["reasoning", "reasoning_content"] {
		for signature in ["before", "same", "after"] {
			let signed = event(json!([{"index":0,"delta":{"signature":"opaque"}}]));
			let mut reasoning = serde_json::Map::new();
			reasoning.insert(field.into(), json!("123-45-6789"));
			if signature == "same" {
				reasoning.insert("signature".into(), json!("opaque"));
			}
			let mut chunks = Vec::new();
			if signature == "before" {
				chunks.push(signed.clone());
			}
			chunks.push(event(json!([{"index":0,"delta":reasoning}])));
			if signature == "after" {
				chunks.push(signed);
			}
			chunks.push(done());
			let mut body = wrap(chunks, &client, 4096);
			let mut output = Vec::new();
			let error = loop {
				match body.frame().await.expect("reasoning must fail") {
					Ok(frame) => output.extend_from_slice(&frame.into_data().unwrap()),
					Err(error) => break error,
				}
			};
			assert!(error.to_string().contains("reasoning"));
			assert!(!String::from_utf8_lossy(&output).contains("123-45-6789"));
			assert!(!String::from_utf8_lossy(&output).contains("<SSN>"));
			assert!(body.frame().await.is_none());
		}
	}
	assert_eq!(checks(&client, GuardrailAction::Mask), 0);
	assert_eq!(checks(&client, GuardrailAction::Reject), 0);
}

#[tokio::test]
async fn long_mask_stream_retires_edits_with_bounded_working_state_and_one_verdict() {
	let client = crate::test_helpers::policy_client();
	let limit = 4096;
	let mut chunks: Vec<_> = (0..500)
		.map(|_| delta(0, "content", "123-45-6789 "))
		.collect();
	chunks.push(done());
	let wire = Bytes::from(chunks.concat());
	assert!(wire.len() > 10 * limit);
	let expected = oracle(wire.clone()).await;
	for input_chunks in [vec![wire.clone()], chunks] {
		let before = checks(&client, GuardrailAction::Mask);
		let log = GuardrailLog::default();
		let stats = Arc::new(Mutex::new(RetentionStats::default()));
		let mut body = GuardedSseBody::configured_verified_builtin(
			input(input_chunks),
			guard(),
			VerifiedBuiltinGuard {
				ordered_mask: None,
				detectors: StreamingBuiltin::Ssn.into(),
				action: VerifiedAction::Mask,
			},
			client.clone(),
			log.clone(),
			None,
			None,
			limit,
			None,
		);
		body.retention.stats = Some(stats.clone());
		let output = agent_http::RawBody::new(body)
			.collect()
			.await
			.unwrap()
			.to_bytes();
		assert_eq!(fields(&output), expected);
		assert_eq!(checks(&client, GuardrailAction::Mask), before + 1);
		let entries = log.load_clone().unwrap();
		assert_eq!(entries.len(), 1);
		assert_eq!(entries[0].action, GuardrailAction::Mask);
		let stats = stats.lock().unwrap();
		assert!(stats.fed_high_water <= 4 * limit + 8);
		assert!(stats.decoder_high_water <= 4 * limit + 8);
		assert!(stats.pending_high_water <= limit);
	}
	assert_eq!(checks(&client, GuardrailAction::Allow), 0);
	assert_eq!(checks(&client, GuardrailAction::Reject), 0);
}

#[tokio::test]
async fn rewritten_json_budget_failure_never_replays_original_or_records_mask() {
	let client = crate::test_helpers::policy_client();
	let log = GuardrailLog::default();
	let numeric = serde_json::from_str::<Value>("1e9").unwrap();
	assert!(
		serde_json::to_vec(&numeric).unwrap().len() > 3,
		"fixture relies on legal numeric lexical expansion"
	);
	let numbers = std::iter::repeat_n("1e9", 80).collect::<Vec<_>>().join(",");
	let wire = Bytes::from(format!(
		"data: {{\"choices\":[{{\"index\":0,\"delta\":{{\"content\":\"123456789\"}},\"finish_reason\":\"stop\"}}],\"vendor\":[{numbers}]}}\n\ndata: [DONE]\n\n"
	));
	assert!(
		wire.len() < 512,
		"original wire fits; normalized changed JSON must be the failing resource"
	);
	let mut body = GuardedSseBody::verified_builtin(
		input(vec![wire]),
		guard(),
		VerifiedBuiltinGuard {
			ordered_mask: None,
			detectors: StreamingBuiltin::Ssn.into(),
			action: VerifiedAction::Mask,
		},
		client.clone(),
		log.clone(),
		None,
		None,
		512,
		None,
	);
	let error = body
		.frame()
		.await
		.unwrap()
		.expect_err("projection budget must reject before original or replacement release");
	assert!(
		error.to_string().contains("serialized") && error.to_string().contains("budget"),
		"{error}"
	);
	assert!(body.frame().await.is_none());
	drop(body);
	assert!(log.load_clone().unwrap_or_default().is_empty());
	assert_eq!(checks(&client, GuardrailAction::Mask), 0);
	assert_eq!(checks(&client, GuardrailAction::Reject), 0);
	assert_eq!(checks(&client, GuardrailAction::Allow), 0);
}

#[tokio::test]
async fn successful_no_match_empty_stream_and_late_error_record_truthful_actions() {
	let client = crate::test_helpers::policy_client();
	for (chunks, action) in [
		(vec![done()], None),
		(
			vec![delta(0, "content", "safe"), done()],
			Some(GuardrailAction::Allow),
		),
	] {
		let log = GuardrailLog::default();
		let wire = Bytes::from(chunks.concat());
		let body = GuardedSseBody::verified_builtin(
			input(chunks),
			guard(),
			VerifiedBuiltinGuard {
				ordered_mask: None,
				detectors: StreamingBuiltin::Ssn.into(),
				action: VerifiedAction::Mask,
			},
			client.clone(),
			log.clone(),
			None,
			None,
			4096,
			None,
		);
		assert_eq!(body.collect().await.unwrap().to_bytes(), wire);
		let entries = log.load_clone().unwrap_or_default();
		assert_eq!(entries.len(), usize::from(action.is_some()));
		if let Some(action) = action {
			assert_eq!(entries[0].action, action);
		}
	}
	let log = GuardrailLog::default();
	let chunks = vec![
		delta(0, "content", "123-45-6789 "),
		delta(0, "content", "safe continuation "),
		delta(0, "reasoning", "late unsupported thinking"),
		done(),
	];
	let mut body = GuardedSseBody::verified_builtin(
		input(chunks),
		guard(),
		VerifiedBuiltinGuard {
			ordered_mask: None,
			detectors: StreamingBuiltin::Ssn.into(),
			action: VerifiedAction::Mask,
		},
		client.clone(),
		log.clone(),
		None,
		None,
		4096,
		None,
	);
	let mut output = Vec::new();
	while let Ok(frame) = body.frame().await.expect("late reasoning must fail") {
		output.extend_from_slice(&frame.into_data().unwrap());
	}
	assert!(String::from_utf8_lossy(&output).contains("<SSN>"));
	assert!(!String::from_utf8_lossy(&output).contains("123-45-6789"));
	assert!(!String::from_utf8_lossy(&output).contains("late unsupported thinking"));
	assert!(body.frame().await.is_none());
	drop(body);
	assert_eq!(checks(&client, GuardrailAction::Mask), 1);
	assert_eq!(checks(&client, GuardrailAction::Allow), 1);
	assert_eq!(checks(&client, GuardrailAction::Reject), 0);
	let entries = log.load_clone().unwrap();
	assert_eq!(entries.len(), 1);
	assert_eq!(entries[0].action, GuardrailAction::Mask);
}

struct HeldMaskInput {
	chunks: VecDeque<Bytes>,
	dropped: Arc<std::sync::atomic::AtomicUsize>,
}
impl http_body::Body for HeldMaskInput {
	type Data = Bytes;
	type Error = crate::http::Error;
	fn poll_frame(
		mut self: Pin<&mut Self>,
		_cx: &mut Context<'_>,
	) -> Poll<Option<Result<Frame<Bytes>, Self::Error>>> {
		match self.chunks.pop_front() {
			Some(bytes) => Poll::Ready(Some(Ok(Frame::data(bytes)))),
			None => Poll::Pending,
		}
	}
}
impl Drop for HeldMaskInput {
	fn drop(&mut self) {
		self
			.dropped
			.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
	}
}

#[tokio::test]
async fn mask_cancellation_preserves_only_already_released_verdict_and_drops_owner() {
	use std::sync::atomic::{AtomicUsize, Ordering};

	use http_body::Body as _;
	for released in [false, true] {
		let client = crate::test_helpers::policy_client();
		let log = GuardrailLog::default();
		let dropped = Arc::new(AtomicUsize::new(0));
		let chunks = if released {
			vec![
				delta(0, "content", "123-45-6789 "),
				delta(0, "content", "safe continuation "),
			]
		} else {
			vec![delta(0, "content", "123-45-")]
		};
		let upstream = agent_http::RawBody::new(HeldMaskInput {
			chunks: chunks.into(),
			dropped: dropped.clone(),
		});
		let mut body = GuardedSseBody::verified_builtin(
			upstream,
			guard(),
			VerifiedBuiltinGuard {
				ordered_mask: None,
				detectors: StreamingBuiltin::Ssn.into(),
				action: VerifiedAction::Mask,
			},
			client.clone(),
			log.clone(),
			None,
			None,
			4096,
			None,
		);
		if released {
			let output = body.frame().await.unwrap().unwrap().into_data().unwrap();
			assert!(String::from_utf8_lossy(&output).contains("<SSN>"));
		} else {
			let mut cx = Context::from_waker(futures_util::task::noop_waker_ref());
			assert!(Pin::new(&mut body).poll_frame(&mut cx).is_pending());
		}
		assert_eq!(dropped.load(Ordering::Relaxed), 0);
		drop(body);
		assert_eq!(dropped.load(Ordering::Relaxed), 1);
		assert_eq!(checks(&client, GuardrailAction::Mask), u64::from(released));
		assert_eq!(checks(&client, GuardrailAction::Allow), 0);
		assert_eq!(checks(&client, GuardrailAction::Reject), 0);
		assert_eq!(
			log.load_clone().unwrap_or_default().len(),
			usize::from(released)
		);
	}
}

#[tokio::test]
async fn masked_head_of_line_backlog_drains_multiple_batches_before_trailers() {
	let client = crate::test_helpers::policy_client();
	let mut chunks = vec![delta(0, "content", "prefix 123")];
	for _ in 0..80 {
		chunks.push(delta(1, "content", "123-45-6789 safe "));
	}
	chunks.push(event(
		json!([{"index":0,"delta":{"content":"-45-6789 suffix"},"finish_reason":"stop"}]),
	));
	chunks.push(event(
		json!([{"index":1,"delta":{},"finish_reason":"stop"}]),
	));
	chunks.push(done());
	let wire = Bytes::from(chunks.concat());
	let expected = oracle(wire.clone()).await;
	let trailers = HeaderMap::from_iter([(
		::http::HeaderName::from_static("x-mask-test"),
		::http::HeaderValue::from_static("last"),
	)]);
	for chunks in [vec![wire.clone()], chunks] {
		let mut frames: Vec<_> = chunks
			.into_iter()
			.map(|bytes| Ok::<_, crate::http::Error>(Frame::data(bytes)))
			.collect();
		frames.push(Ok(Frame::trailers(trailers.clone())));
		let upstream = agent_http::RawBody::new(http_body_util::StreamBody::new(
			futures_util::stream::iter(frames),
		));
		let mut body = GuardedSseBody::verified_builtin(
			upstream,
			guard(),
			VerifiedBuiltinGuard {
				ordered_mask: None,
				detectors: StreamingBuiltin::Ssn.into(),
				action: VerifiedAction::Mask,
			},
			client.clone(),
			GuardrailLog::default(),
			None,
			None,
			32768,
			None,
		);
		let mut output = Vec::new();
		let mut received_trailers = None;
		while let Some(frame) = body.frame().await {
			match frame.unwrap().into_data() {
				Ok(data) => {
					assert!(received_trailers.is_none());
					output.extend_from_slice(&data);
				},
				Err(frame) => {
					assert!(received_trailers.is_none());
					received_trailers = Some(frame.into_trailers().unwrap());
				},
			}
		}
		let output = Bytes::from(output);
		assert_eq!(fields(&output), expected);
		assert_eq!(received_trailers, Some(trailers.clone()));
		assert!(!String::from_utf8_lossy(&output).contains("123-45-6789"));
		let before = events(&wire);
		let after = events(&output);
		assert_eq!(before.len(), after.len());
		for (before, after) in before.iter().zip(&after) {
			assert_eq!(before["vendor"], after["vendor"]);
			assert_eq!(before["choices"][0]["index"], after["choices"][0]["index"]);
			assert_eq!(
				before["choices"][0]["finish_reason"],
				after["choices"][0]["finish_reason"]
			);
		}
	}
	assert_eq!(checks(&client, GuardrailAction::Mask), 2);
	assert_eq!(checks(&client, GuardrailAction::Allow), 0);
	assert_eq!(checks(&client, GuardrailAction::Reject), 0);
}

#[tokio::test]
async fn masked_prefix_survives_terminal_failure_without_releasing_done_or_originals() {
	for tail in 0..3 {
		let client = crate::test_helpers::policy_client();
		let log = GuardrailLog::default();
		let first = event(
			json!([{"index":0,"delta":{"content":"prefix 123-45-6789 suffix"},"finish_reason":"stop"}]),
		);
		let mut frames = vec![Ok(Frame::data(first)), Ok(Frame::data(done()))];
		frames.push(match tail {
			0 => Ok(Frame::data(Bytes::from_static(
				b"data: {\"private\":\"must-not-escape\"",
			))),
			1 => Ok(Frame::data(Bytes::from_static(
				b"data: {\"private\":\"must-not-escape\",\"private\":\"safe\"}\n\n",
			))),
			_ => Err(crate::http::Error::new(std::io::Error::other(
				"provider body failure",
			))),
		});
		let upstream = agent_http::RawBody::new(http_body_util::StreamBody::new(
			futures_util::stream::iter(frames),
		));
		let mut body = GuardedSseBody::verified_builtin(
			upstream,
			guard(),
			VerifiedBuiltinGuard {
				ordered_mask: None,
				detectors: StreamingBuiltin::Ssn.into(),
				action: VerifiedAction::Mask,
			},
			client.clone(),
			log.clone(),
			None,
			None,
			4096,
			None,
		);
		let mut output = Vec::new();
		let mut failed = false;
		while let Some(frame) = body.frame().await {
			match frame {
				Ok(frame) => output.extend_from_slice(&frame.into_data().unwrap()),
				Err(_) => {
					failed = true;
					break;
				},
			}
		}
		assert!(failed);
		let output = Bytes::from(output);
		assert_eq!(
			fields(&output).get(&(0, "content".into())).unwrap(),
			"prefix <SSN> suffix"
		);
		let output_text = String::from_utf8_lossy(&output);
		for forbidden in ["123-45-6789", "[DONE]", "must-not-escape"] {
			assert!(!output_text.contains(forbidden));
		}
		assert!(body.frame().await.is_none());
		assert!(body.frame().await.is_none());
		drop(body);
		let entries = log.load_clone().unwrap_or_default();
		assert_eq!(entries.len(), 1);
		assert_eq!(entries[0].action, GuardrailAction::Mask);
		assert_eq!(checks(&client, GuardrailAction::Mask), 1);
		assert_eq!(checks(&client, GuardrailAction::Allow), 0);
		assert_eq!(checks(&client, GuardrailAction::Reject), 0);
	}
}

struct MaskWakeCount(std::sync::atomic::AtomicUsize);
impl futures_util::task::ArcWake for MaskWakeCount {
	fn wake_by_ref(this: &Arc<Self>) {
		this.0.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
	}
}

#[tokio::test]
async fn giant_mask_event_yields_during_semantic_work_and_replays_only_complete_rewrite() {
	use std::sync::atomic::{AtomicUsize, Ordering};

	use http_body::Body as _;
	let client = crate::test_helpers::policy_client();
	let text = format!("123-45-6789 {} 987-65-4321", "safe ".repeat(80_000));
	let wire = Bytes::from(
		[
			event(json!([{"index":0,"delta":{"content":text},"finish_reason":"stop"}])),
			done(),
		]
		.concat(),
	);
	let expected = oracle(wire.clone()).await;
	let mut body = GuardedSseBody::configured_verified_builtin(
		input(vec![wire]),
		guard(),
		VerifiedBuiltinGuard {
			ordered_mask: None,
			detectors: StreamingBuiltin::Ssn.into(),
			action: VerifiedAction::Mask,
		},
		client.clone(),
		GuardrailLog::default(),
		None,
		None,
		1024 * 1024,
		None,
	);
	let wakes = Arc::new(MaskWakeCount(AtomicUsize::new(0)));
	let waker = futures_util::task::waker(wakes.clone());
	let mut cx = Context::from_waker(&waker);
	let mut output = Vec::new();
	let mut active_yield = false;
	let mut complete = false;
	for _ in 0..1000 {
		let before = wakes.0.load(Ordering::Relaxed);
		match Pin::new(&mut body).poll_frame(&mut cx) {
			Poll::Pending => {
				assert!(
					wakes.0.load(Ordering::Relaxed) > before,
					"ready source needs a registered resume wakeup"
				);
				if matches!(&body.engine, InspectionEngine::Chat(chat) if chat.inspection.has_active()) {
					active_yield = true;
					assert!(
						output.is_empty(),
						"the original event cannot escape during partial projection"
					);
				}
			},
			Poll::Ready(Some(Ok(frame))) => output.extend_from_slice(&frame.into_data().unwrap()),
			Poll::Ready(Some(Err(error))) => panic!("valid large Mask event failed: {error}"),
			Poll::Ready(None) => {
				complete = true;
				break;
			},
		}
	}
	assert!(
		active_yield,
		"exercise semantic work rather than transport feeding alone"
	);
	assert!(complete);
	let output = Bytes::from(output);
	assert_eq!(fields(&output), expected);
	let rendered = String::from_utf8_lossy(&output);
	assert_eq!(rendered.matches("<SSN>").count(), 2);
	assert!(!rendered.contains("123-45-6789"));
	assert!(!rendered.contains("987-65-4321"));
	assert_eq!(checks(&client, GuardrailAction::Mask), 1);
	assert_eq!(checks(&client, GuardrailAction::Allow), 0);
	assert_eq!(checks(&client, GuardrailAction::Reject), 0);
}

#[tokio::test]
async fn rewritten_json_limit_is_exact_and_failure_has_no_partial_output() {
	let numbers = std::iter::repeat_n("1e9", 80).collect::<Vec<_>>().join(",");
	let raw = format!(
		"{{\"choices\":[{{\"index\":0,\"delta\":{{\"content\":\"123456789\"}},\"finish_reason\":\"stop\"}}],\"vendor\":[{numbers}]}}"
	);
	let mut projected: Value = serde_json::from_str(&raw).unwrap();
	projected["choices"][0]["delta"]["content"] = json!("<SSN>");
	let serialized = serde_json::to_vec(&projected).unwrap();
	assert!(
		serialized.len() > raw.len() + 1,
		"input fits both limits; changed JSON alone crosses the boundary"
	);
	let wire = Bytes::from(format!("data: {raw}\n\ndata: [DONE]\n\n"));
	for limit in [serialized.len() - 1, serialized.len()] {
		let client = crate::test_helpers::policy_client();
		let log = GuardrailLog::default();
		let mut body = GuardedSseBody::verified_builtin(
			input(vec![wire.clone()]),
			guard(),
			VerifiedBuiltinGuard {
				ordered_mask: None,
				detectors: StreamingBuiltin::Ssn.into(),
				action: VerifiedAction::Mask,
			},
			client.clone(),
			log.clone(),
			None,
			None,
			limit,
			None,
		);
		if limit == serialized.len() {
			let output = body.collect().await.unwrap().to_bytes();
			assert_eq!(events(&output), vec![projected.clone()]);
			assert_eq!(checks(&client, GuardrailAction::Mask), 1);
		} else {
			let error = body
				.frame()
				.await
				.unwrap()
				.expect_err("one byte below required JSON size must fail before release");
			assert!(
				error
					.to_string()
					.contains("serialized content budget exceeded"),
				"{error}"
			);
			assert!(body.frame().await.is_none());
			drop(body);
			assert!(log.load_clone().unwrap_or_default().is_empty());
			assert_eq!(checks(&client, GuardrailAction::Mask), 0);
		}
		assert_eq!(checks(&client, GuardrailAction::Allow), 0);
		assert_eq!(checks(&client, GuardrailAction::Reject), 0);
	}
}
