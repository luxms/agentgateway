use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};

use http_body::Body as _;
use http_body_util::BodyExt as _;
use serde_json::{Value, json};

use super::*;
use crate::llm::policy::{
	ResponseGuardKind, StreamingBuiltin, VerifiedAction, VerifiedBuiltinGuard, buffered_chat,
};
use crate::telemetry::metrics::GuardrailLabels;

fn guard() -> ResponseGuard {
	serde_json::from_value(json!({"regex":{"action":"reject","rules":[{"builtin":"ssn"}]}})).unwrap()
}
fn event(index: u64, field: &str, text: &str, finish: bool) -> Bytes {
	let mut delta = serde_json::Map::new();
	delta.insert(field.into(), json!(text));
	Bytes::from(format!(
		"data: {}\n\n",
		json!({"choices":[{"index":index,"delta":delta,"finish_reason":if finish {json!("stop")} else {Value::Null}}]})
	))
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
			action: VerifiedAction::Reject,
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
async fn buffered_rejects(wire: Bytes) -> bool {
	let mut body = input(vec![wire]);
	let mut buffered = buffered_chat::collect(&mut body, 65536).await.unwrap();
	let g = guard();
	let ResponseGuardKind::Regex(rules) = g.kind else {
		unreachable!()
	};
	Policy::apply_regex_response(&mut buffered.response, &rules, &g.rejection, &g.scope).unwrap()
		== GuardrailAction::Reject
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
async fn verified_ssn_matches_buffered_for_all_forms_delta_cuts_and_transport_partitions() {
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
					event(0, "content", &number[..at], false),
					event(0, "content", &number[at..], true),
					Bytes::from_static(b"data: [DONE]\n\n"),
				]
				.concat(),
			);
			assert!(buffered_rejects(wire.clone()).await);
			for chunks in partitions(&wire) {
				let output = wrap(chunks, &client, 4096)
					.collect()
					.await
					.unwrap()
					.to_bytes();
				let text = std::str::from_utf8(&output).unwrap();
				assert!(text.contains("guardrail_blocked"));
				// Empty deltas may pass, but no content-bearing candidate event may pass.
				for payload in text.lines().filter_map(|line| line.strip_prefix("data: ")) {
					if let Ok(value) = serde_json::from_str::<Value>(payload)
						&& let Some(choices) = value["choices"].as_array()
					{
						for choice in choices {
							assert!(
								choice["delta"]["content"].as_str().unwrap_or("").is_empty(),
								"candidate bytes released: {text}"
							);
						}
					}
				}
			}
		}
	}
}

#[tokio::test]
async fn provisional_right_boundaries_and_unicode_left_context_match_buffered() {
	let client = crate::test_helpers::policy_client();
	for left in ["", "x", "_", "Ж", "\u{301}", "\u{200d}", "😀"] {
		for right in ["x", "0", "_", "\u{301}", "\u{200d}", " ", "😀"] {
			let wire = Bytes::from(
				[
					event(0, "content", left, false),
					event(0, "content", "123-45-6789", false),
					event(0, "content", right, true),
					Bytes::from_static(b"data: [DONE]\n\n"),
				]
				.concat(),
			);
			let blocked = buffered_rejects(wire.clone()).await;
			for chunks in [
				vec![wire.clone()],
				(0..wire.len()).map(|at| wire.slice(at..at + 1)).collect(),
			] {
				let output = wrap(chunks, &client, 4096)
					.collect()
					.await
					.unwrap()
					.to_bytes();
				if blocked {
					assert!(String::from_utf8_lossy(&output).contains("guardrail_blocked"));
					assert!(!String::from_utf8_lossy(&output).contains("123-45-6789"));
				} else {
					assert_eq!(output, wire);
				}
			}
		}
	}
}

#[tokio::test]
async fn choice_and_field_identity_prevent_synthetic_numbers_and_allow_interleaved_continuation() {
	let client = crate::test_helpers::policy_client();
	for field in ["content", "refusal", "reasoning", "reasoning_content"] {
		for same_choice in [false, true] {
			let wire = Bytes::from(
				[
					event(7, field, "123-45-", false),
					event(2, field, "harmless", false),
					event(if same_choice { 7 } else { 2 }, field, "6789", false),
					Bytes::from_static(b"data: [DONE]\n\n"),
				]
				.concat(),
			);
			let blocked = buffered_rejects(wire.clone()).await;
			assert_eq!(blocked, same_choice);
			let output = wrap(vec![wire.clone()], &client, 4096)
				.collect()
				.await
				.unwrap()
				.to_bytes();
			if blocked {
				assert!(!String::from_utf8_lossy(&output).contains("123-45-"));
				assert!(String::from_utf8_lossy(&output).contains("guardrail_blocked"));
			} else {
				assert_eq!(output, wire);
			}
		}
	}
	let wire = Bytes::from(
		[
			event(0, "content", "123-45-", false),
			event(0, "reasoning", "6789", true),
			Bytes::from_static(b"data: [DONE]\n\n"),
		]
		.concat(),
	);
	assert!(!buffered_rejects(wire.clone()).await);
	assert_eq!(
		wrap(vec![wire.clone()], &client, 4096)
			.collect()
			.await
			.unwrap()
			.to_bytes(),
		wire
	);
}

#[tokio::test]
async fn long_safe_stream_retires_events_and_keeps_working_buffers_bounded() {
	let client = crate::test_helpers::policy_client();
	let limit = 512;
	let mut chunks: Vec<_> = (0..1000)
		.map(|_| event(0, "content", "safe text 世界 ", false))
		.collect();
	chunks.push(event(0, "content", "", true));
	chunks.push(Bytes::from_static(b"data: [DONE]\n\n"));
	let wire = Bytes::from(chunks.concat());
	assert!(wire.len() > 100 * limit);
	for input_chunks in [vec![wire.clone()], chunks] {
		let stats = Arc::new(Mutex::new(RetentionStats::default()));
		let mut body = GuardedSseBody::configured_verified_builtin(
			input(input_chunks),
			guard(),
			VerifiedBuiltinGuard {
				ordered_mask: None,
				detectors: StreamingBuiltin::Ssn.into(),
				action: VerifiedAction::Reject,
			},
			client.clone(),
			GuardrailLog::default(),
			None,
			None,
			limit,
			None,
		);
		body.retention.stats = Some(stats.clone());
		assert_eq!(
			agent_http::RawBody::new(body)
				.collect()
				.await
				.unwrap()
				.to_bytes(),
			wire
		);
		let stats = stats.lock().unwrap();
		assert!(stats.fed_high_water <= 4 * limit + 8);
		assert!(stats.decoder_high_water <= 4 * limit + 8);
		assert!(stats.pending_high_water <= 18);
	}
	// An idle first channel holds over 32 already-committed later events. Completing it
	// must drain the entire ready backlog, including the terminal marker and trailers.
	let mut backlog = vec![event(0, "content", "held", false)];
	backlog.extend((0..80).map(|_| event(1, "content", "safe text 世界 ", false)));
	backlog.push(Bytes::from(format!(
		"data: {}\n\n",
		json!({"choices":[
			{"index":0,"finish_reason":"stop"}, {"index":1,"finish_reason":"stop"}
		]})
	)));
	backlog.push(Bytes::from_static(b"data: [DONE]\n\n"));
	let wire = Bytes::from(backlog.concat());
	let trailers = HeaderMap::from_iter([(
		::http::HeaderName::from_static("x-queue-drained"),
		::http::HeaderValue::from_static("complete"),
	)]);
	let source = agent_http::RawBody::new(http_body_util::StreamBody::new(
		futures_util::stream::iter(vec![
			Ok::<_, crate::http::Error>(Frame::data(wire.clone())),
			Ok(Frame::trailers(trailers.clone())),
		]),
	));
	let body = GuardedSseBody::verified_builtin(
		source,
		guard(),
		VerifiedBuiltinGuard {
			ordered_mask: None,
			detectors: StreamingBuiltin::Ssn.into(),
			action: VerifiedAction::Reject,
		},
		client.clone(),
		GuardrailLog::default(),
		None,
		None,
		16 * 1024,
		None,
	);
	let collected = body.collect().await.unwrap();
	assert_eq!(collected.trailers(), Some(&trailers));
	assert_eq!(collected.to_bytes(), wire);
}

#[tokio::test]
async fn metadata_controls_and_line_endings_remain_byte_exact() {
	let client = crate::test_helpers::policy_client();
	for ending in ["\n", "\r", "\r\n"] {
		let wire = Bytes::from(format!(
			"\u{feff}: prefix{e}{e}event: message{e}id: 7{e}retry: 1{e}data: {{\"id\":{{\"vendor\":1}},\"created\":[],\"system_fingerprint\":false,{e}data: \"choices\":[{{\"index\":0,\"delta\":{{\"content\":\"safe 世界\",\"signature\":\"signed\"}},\"finish_reason\":\"stop\"}}]}}{e}{e}: trailing{e}{e}data: [DONE]",
			e = ending
		));
		for chunks in partitions(&wire) {
			assert_eq!(
				wrap(chunks, &client, 4096)
					.collect()
					.await
					.unwrap()
					.to_bytes(),
				wire
			);
		}
	}
}

#[tokio::test]
async fn abrupt_eof_or_unsupported_metadata_does_not_supply_a_safe_termination() {
	let client = crate::test_helpers::policy_client();
	for wire in [
		event(0,"content","123-45-6789",false),
		Bytes::from_static(b"data: {\"model\":42,\"choices\":[]}\n\ndata: [DONE]\n\n"),
		Bytes::from_static(b"data: {\"choices\":[{\"index\":0,\"delta\":{\"role\":false}}]}\n\ndata: [DONE]\n\n"),
		Bytes::from_static(b"data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"private\",\"content\":\"safe\"}}]}\n\ndata: [DONE]\n\n"),
		Bytes::from_static(b"data: {\"choices\":[{\"index\":0,\"delta\":{\"reasoning_details\":[]}}]}\n\ndata: [DONE]\n\n"),
	] {
		let mut body=wrap(vec![wire],&client,4096);
		assert!(body.frame().await.unwrap().is_err());assert!(body.frame().await.is_none());
	}
	assert_eq!(checks(&client, GuardrailAction::Allow), 0);
	assert_eq!(checks(&client, GuardrailAction::Reject), 0);
}

#[tokio::test]
async fn no_verdict_for_uninspected_success_or_failed_inspection() {
	let client = crate::test_helpers::policy_client();
	for wire in [
		Bytes::from_static(b"data: [DONE]\n\n"),
		Bytes::from_static(b"data: {\"choices\":[],\"model\":\"test\"}\n\ndata: [DONE]\n\n"),
		Bytes::from(
			[
				event(0, "content", "", true),
				Bytes::from_static(b"data: [DONE]\n\n"),
			]
			.concat(),
		),
	] {
		let log = GuardrailLog::default();
		let body = GuardedSseBody::verified_builtin(
			input(vec![wire.clone()]),
			guard(),
			VerifiedBuiltinGuard {
				ordered_mask: None,
				detectors: StreamingBuiltin::Ssn.into(),
				action: VerifiedAction::Reject,
			},
			client.clone(),
			log.clone(),
			None,
			None,
			4096,
			None,
		);
		assert_eq!(body.collect().await.unwrap().to_bytes(), wire);
		assert!(log.load_clone().unwrap_or_default().is_empty());
	}
	let failing = agent_http::RawBody::from_stream(futures_util::stream::iter(vec![
		Ok(event(0, "content", "held safe", false)),
		Err(std::io::Error::other("upstream failed")),
	]));
	let log = GuardrailLog::default();
	let mut body = GuardedSseBody::verified_builtin(
		failing,
		guard(),
		VerifiedBuiltinGuard {
			ordered_mask: None,
			detectors: StreamingBuiltin::Ssn.into(),
			action: VerifiedAction::Reject,
		},
		client.clone(),
		log.clone(),
		None,
		None,
		4096,
		None,
	);
	assert!(body.frame().await.unwrap().is_err());
	assert!(body.frame().await.is_none());
	drop(body);
	assert!(log.load_clone().unwrap_or_default().is_empty());
	let mut body = wrap(
		vec![event(0, "content", &"a".repeat(5000), true)],
		&client,
		512,
	);
	assert!(body.frame().await.unwrap().is_err());
	assert!(body.frame().await.is_none());
	drop(body);
	assert_eq!(checks(&client, GuardrailAction::Allow), 0);
	assert_eq!(checks(&client, GuardrailAction::Reject), 0);
	for (text, expected) in [
		("safe", GuardrailAction::Allow),
		("123-45-6789", GuardrailAction::Reject),
	] {
		let log = GuardrailLog::default();
		let wire = Bytes::from(
			[
				event(0, "content", text, true),
				Bytes::from_static(b"data: [DONE]\n\n"),
			]
			.concat(),
		);
		let body = GuardedSseBody::verified_builtin(
			input(vec![wire]),
			guard(),
			VerifiedBuiltinGuard {
				ordered_mask: None,
				detectors: StreamingBuiltin::Ssn.into(),
				action: VerifiedAction::Reject,
			},
			client.clone(),
			log.clone(),
			None,
			None,
			4096,
			None,
		);
		body.collect().await.unwrap();
		assert_eq!(checks(&client, expected), 1);
		let entries = log.load_clone().unwrap();
		assert_eq!(entries.len(), 1);
		assert_eq!(entries[0].action, expected);
	}
}

#[tokio::test]
async fn an_idle_first_channel_cannot_be_overtaken_and_retention_failure_releases_nothing() {
	let client = crate::test_helpers::policy_client();
	let mut chunks = vec![event(0, "content", "held", false)];
	chunks.extend((0..100).map(|_| event(1, "content", &"safe ".repeat(10), false)));
	let wire = Bytes::from(chunks.concat());
	for chunks in [chunks, vec![wire]] {
		let mut body = wrap(chunks, &client, 512);
		assert!(body.frame().await.unwrap().is_err());
		assert!(body.frame().await.is_none());
	}
	assert_eq!(checks(&client, GuardrailAction::Allow), 0);
	assert_eq!(checks(&client, GuardrailAction::Reject), 0);
}

struct PendingInput {
	first: Option<Bytes>,
	dropped: Arc<AtomicUsize>,
}
impl http_body::Body for PendingInput {
	type Data = Bytes;
	type Error = crate::http::Error;
	fn poll_frame(
		mut self: Pin<&mut Self>,
		_cx: &mut Context<'_>,
	) -> Poll<Option<Result<Frame<Bytes>, Self::Error>>> {
		match self.first.take() {
			Some(first) => Poll::Ready(Some(Ok(Frame::data(first)))),
			None => Poll::Pending,
		}
	}
}
impl Drop for PendingInput {
	fn drop(&mut self) {
		self.dropped.fetch_add(1, Ordering::Relaxed);
	}
}

#[tokio::test]
async fn cancellation_drops_pending_candidate_owner_without_a_guard_verdict() {
	let client = crate::test_helpers::policy_client();
	let dropped = Arc::new(AtomicUsize::new(0));
	let log = GuardrailLog::default();
	let upstream = agent_http::RawBody::new(PendingInput {
		first: Some(event(0, "content", "123-45-", false)),
		dropped: dropped.clone(),
	});
	let mut body = GuardedSseBody::verified_builtin(
		upstream,
		guard(),
		VerifiedBuiltinGuard {
			ordered_mask: None,
			detectors: StreamingBuiltin::Ssn.into(),
			action: VerifiedAction::Reject,
		},
		client.clone(),
		log.clone(),
		None,
		None,
		4096,
		None,
	);
	let mut cx = Context::from_waker(futures_util::task::noop_waker_ref());
	assert!(Pin::new(&mut body).poll_frame(&mut cx).is_pending());
	assert_eq!(dropped.load(Ordering::Relaxed), 0);
	drop(body);
	assert_eq!(dropped.load(Ordering::Relaxed), 1);
	assert!(log.load_clone().unwrap_or_default().is_empty());
	assert_eq!(checks(&client, GuardrailAction::Allow), 0);
	assert_eq!(checks(&client, GuardrailAction::Reject), 0);
}

#[tokio::test]
async fn trailers_follow_completed_wire_and_cannot_finish_an_unresolved_choice() {
	let client = crate::test_helpers::policy_client();
	let trailers = HeaderMap::from_iter([(
		::http::HeaderName::from_static("x-test"),
		::http::HeaderValue::from_static("last"),
	)]);
	for finished in [false, true] {
		let wire = if finished {
			Bytes::from(
				[
					event(0, "content", "safe", true),
					Bytes::from_static(b"data: [DONE]\n\n"),
				]
				.concat(),
			)
		} else {
			event(0, "content", "123-45-6789", false)
		};
		let upstream = agent_http::RawBody::new(http_body_util::StreamBody::new(
			futures_util::stream::iter(vec![
				Ok::<_, crate::http::Error>(Frame::data(wire.clone())),
				Ok(Frame::trailers(trailers.clone())),
			]),
		));
		let mut body = GuardedSseBody::verified_builtin(
			upstream,
			guard(),
			VerifiedBuiltinGuard {
				ordered_mask: None,
				detectors: StreamingBuiltin::Ssn.into(),
				action: VerifiedAction::Reject,
			},
			client.clone(),
			GuardrailLog::default(),
			None,
			None,
			4096,
			None,
		);
		if finished {
			let mut output = Vec::new();
			let mut received = None;
			while let Some(frame) = body.frame().await {
				match frame.unwrap().into_data() {
					Ok(data) => {
						assert!(received.is_none());
						output.extend_from_slice(&data);
					},
					Err(frame) => received = Some(frame.into_trailers().unwrap()),
				}
			}
			assert_eq!(output, wire);
			assert_eq!(received, Some(trailers.clone()));
		} else {
			assert!(body.frame().await.unwrap().is_err());
			assert!(body.frame().await.is_none());
		}
	}
}

#[tokio::test]
async fn terminal_marker_waits_for_validated_eof_even_after_safe_prefix_release() {
	for malformed_tail in [false, true] {
		let client = crate::test_helpers::policy_client();
		let log = GuardrailLog::default();
		let first = event(0, "content", "safe prefix", true);
		let last = if malformed_tail {
			Ok(Frame::data(Bytes::from_static(
				b"data: [DONE]\n\ndata: {\"unfinished\":",
			)))
		} else {
			Ok(Frame::data(Bytes::from_static(
				b"data: [DONE]\n\n: pending tail\n\n",
			)))
		};
		let mut frames = vec![Ok(Frame::data(first.clone())), last];
		if !malformed_tail {
			frames.push(Err(crate::http::Error::new(std::io::Error::other(
				"upstream failed after DONE",
			))));
		}
		let upstream = agent_http::RawBody::new(http_body_util::StreamBody::new(
			futures_util::stream::iter(frames),
		));
		let mut body = GuardedSseBody::verified_builtin(
			upstream,
			guard(),
			VerifiedBuiltinGuard {
				ordered_mask: None,
				detectors: StreamingBuiltin::Ssn.into(),
				action: VerifiedAction::Reject,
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
		assert_eq!(
			output, first,
			"DONE and its trailing bytes must remain held on an inspection error"
		);
		assert!(body.frame().await.is_none());
		assert!(body.frame().await.is_none());
		drop(body);
		assert!(log.load_clone().unwrap_or_default().is_empty());
		assert_eq!(checks(&client, GuardrailAction::Allow), 0);
		assert_eq!(checks(&client, GuardrailAction::Reject), 0);
	}
	let client = crate::test_helpers::policy_client();
	let wire = Bytes::from(
		[
			event(0, "content", "safe", true),
			Bytes::from_static(b"data: [DONE]\n\n: valid tail\r\n\r\n"),
		]
		.concat(),
	);
	assert_eq!(
		wrap(vec![wire.clone()], &client, 4096)
			.collect()
			.await
			.unwrap()
			.to_bytes(),
		wire
	);
	assert_eq!(checks(&client, GuardrailAction::Allow), 1);
}

struct CommittedWakeCount(AtomicUsize);
impl futures_util::task::ArcWake for CommittedWakeCount {
	fn wake_by_ref(this: &Arc<Self>) {
		this.0.fetch_add(1, Ordering::Relaxed);
	}
}

#[tokio::test]
async fn giant_active_event_yields_and_resumes_semantic_work_without_partial_release() {
	let client = crate::test_helpers::policy_client();
	let wire = Bytes::from(
		[
			event(0, "content", &"safe ".repeat(80_000), true),
			Bytes::from_static(b"data: [DONE]\n\n"),
		]
		.concat(),
	);
	let mut body = GuardedSseBody::configured_verified_builtin(
		input(vec![wire.clone()]),
		guard(),
		VerifiedBuiltinGuard {
			ordered_mask: None,
			detectors: StreamingBuiltin::Ssn.into(),
			action: VerifiedAction::Reject,
		},
		client.clone(),
		GuardrailLog::default(),
		None,
		None,
		1024 * 1024,
		None,
	);
	let wakes = Arc::new(CommittedWakeCount(AtomicUsize::new(0)));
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
					"an entirely Ready source needs an explicit resume wakeup"
				);
				if matches!(&body.engine,InspectionEngine::Chat(chat) if chat.inspection.has_active()) {
					active_yield = true;
					assert!(
						output.is_empty(),
						"an incompletely inspected event cannot be partially released"
					);
				}
			},
			Poll::Ready(Some(Ok(frame))) => output.extend_from_slice(&frame.into_data().unwrap()),
			Poll::Ready(Some(Err(error))) => panic!("valid giant event failed: {error}"),
			Poll::Ready(None) => {
				complete = true;
				break;
			},
		}
	}
	assert!(
		active_yield,
		"test must exercise semantic resumption, not just transport feeding"
	);
	assert!(complete);
	assert_eq!(output, wire);
	assert_eq!(checks(&client, GuardrailAction::Allow), 1);
	assert!(Pin::new(&mut body).poll_frame(&mut cx).is_ready());
}

#[tokio::test]
async fn exact_retained_caps_fail_closed_and_retired_associations_are_reusable() {
	const LIMIT: usize = 512;
	let client = crate::test_helpers::policy_client();
	// These two individually small events retain exactly 512 encoded metadata bytes:
	// model = 7-byte quoted key + 242-byte quoted value +2; id =4+255+2.
	let model = Bytes::from(format!("data: {}\n\n", json!({"model":"x".repeat(240)})));
	let id = Bytes::from(format!("data: {}\n\n", json!({"id":"y".repeat(253)})));
	let metadata = Bytes::from([model.clone(), id.clone(), model.clone()].concat());
	let exact = Bytes::from([metadata.clone(), Bytes::from_static(b"data: [DONE]\n\n")].concat());
	assert_eq!(
		wrap(vec![exact.clone()], &client, LIMIT)
			.collect()
			.await
			.unwrap()
			.to_bytes(),
		exact
	);
	let overflow = Bytes::from(
		[
			metadata.clone(),
			Bytes::from_static(b"data: {\"usage\":{}}\n\ndata: [DONE]\n\n"),
		]
		.concat(),
	);
	let mut body = wrap(vec![overflow], &client, LIMIT);
	let mut output = Vec::new();
	let error = loop {
		match body
			.frame()
			.await
			.expect("metadata overflow must be terminal")
		{
			Ok(frame) => output.extend_from_slice(&frame.into_data().unwrap()),
			Err(error) => break error,
		}
	};
	assert_eq!(error.to_string(), "Chat retained metadata budget exceeded");
	assert_eq!(output, metadata);
	assert!(body.frame().await.is_none());

	// Empty finished choices isolate the lifetime identity limit from text/channel limits.
	let choices: Vec<_> = (0..8)
		.map(|index| {
			Bytes::from(format!(
				"data: {}\n\n",
				json!({"choices":[{"index":index,"finish_reason":""}]})
			))
		})
		.collect();
	let allowed = Bytes::from(
		[
			Bytes::from(choices.concat()),
			Bytes::from_static(b"data: [DONE]\n\n"),
		]
		.concat(),
	);
	assert_eq!(
		wrap(vec![allowed.clone()], &client, LIMIT)
			.collect()
			.await
			.unwrap()
			.to_bytes(),
		allowed
	);
	let prefix = Bytes::from(choices.concat());
	let extra = Bytes::from_static(
		b"data: {\"choices\":[{\"index\":8,\"finish_reason\":\"\"}]}\n\ndata: [DONE]\n\n",
	);
	let mut body = wrap(vec![prefix.clone(), extra], &client, LIMIT);
	let mut output = Vec::new();
	let error = loop {
		match body
			.frame()
			.await
			.expect("choice identity overflow must fail")
		{
			Ok(frame) => output.extend_from_slice(&frame.into_data().unwrap()),
			Err(error) => break error,
		}
	};
	assert_eq!(error.to_string(), "Chat stream choice count limit exceeded");
	assert_eq!(output, prefix);
	assert!(body.frame().await.is_none());

	// Four two-field events fill eight live associations without reaching the event cap.
	// Finishing the first choice retires those associations, allowing another such batch.
	let batch = |index: u64| -> Vec<Bytes> {
		(0..4)
			.map(|_| {
				Bytes::from(format!(
					"data: {}\n\n",
					json!({"choices":[{"index":index,"delta":{"content":"x","refusal":"y"}}]})
				))
			})
			.collect()
	};
	let finish = |index: u64| {
		Bytes::from(format!(
			"data: {}\n\n",
			json!({"choices":[{"index":index,"finish_reason":"stop"}]})
		))
	};
	let mut chunks = batch(0);
	chunks.push(finish(0));
	chunks.extend(batch(1));
	chunks.push(finish(1));
	chunks.push(Bytes::from_static(b"data: [DONE]\n\n"));
	let expected = Bytes::from(chunks.concat());
	assert_eq!(
		wrap(chunks, &client, LIMIT)
			.collect()
			.await
			.unwrap()
			.to_bytes(),
		expected
	);
	let mut chunks = batch(0);
	chunks.push(event(0, "content", "z", false));
	chunks.push(finish(0));
	let mut body = wrap(chunks, &client, LIMIT);
	let error = body.frame().await.unwrap().unwrap_err();
	assert_eq!(
		error.to_string(),
		"verified Chat field association limit exceeded"
	);
	assert!(body.frame().await.is_none());
}
