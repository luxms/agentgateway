use std::collections::BTreeMap;
use std::sync::atomic::{AtomicUsize, Ordering};

use http_body_util::BodyExt as _;
use serde_json::{Value, json};

use super::*;
use crate::llm::policy::{
	Builtin, ResponseGuardKind, StreamingBuiltin, VerifiedAction, VerifiedBuiltinGuard, buffered_chat,
};
use crate::telemetry::metrics::GuardrailLabels;

pub(super) fn guard(detector: StreamingBuiltin, action: VerifiedAction) -> ResponseGuard {
	let builtin = match detector {
		StreamingBuiltin::Ssn => Builtin::Ssn,
		StreamingBuiltin::CaSin => Builtin::CaSin,
		StreamingBuiltin::CreditCard => Builtin::CreditCard,
		StreamingBuiltin::Email => Builtin::Email,
		StreamingBuiltin::Phone => Builtin::PhoneNumber,
	};
	let action = match action {
		VerifiedAction::Reject => "reject",
		VerifiedAction::Mask => "mask",
	};
	serde_json::from_value(json!({"regex":{"action":action,"rules":[{"builtin":builtin}]}})).unwrap()
}
pub(super) fn event(choices: Value) -> Bytes {
	Bytes::from(format!(
		"data: {}\n\n",
		json!({"choices":choices,"vendor":"preserved"})
	))
}
pub(super) fn delta(index: u64, field: &str, text: &str) -> Bytes {
	let mut value = serde_json::Map::new();
	value.insert(field.into(), json!(text));
	event(json!([{"index":index,"delta":value}]))
}
pub(super) fn done() -> Bytes {
	Bytes::from_static(b"data: [DONE]\n\n")
}
pub(super) fn input(chunks: Vec<Bytes>) -> agent_http::RawBody {
	agent_http::RawBody::from_stream(futures_util::stream::iter(
		chunks.into_iter().map(Ok::<_, std::io::Error>),
	))
}
pub(super) fn wrap(
	inner: agent_http::RawBody,
	detector: StreamingBuiltin,
	action: VerifiedAction,
	client: &PolicyClient,
	log: GuardrailLog,
	limit: usize,
) -> agent_http::RawBody {
	GuardedSseBody::verified_builtin(
		inner,
		guard(detector, action),
		VerifiedBuiltinGuard {
			ordered_mask: None,
			detectors: detector.into(),
			action,
		},
		client.clone(),
		log,
		None,
		None,
		limit,
		None,
	)
}
pub(super) fn partitions(wire: &Bytes) -> Vec<Vec<Bytes>> {
	let mut all: Vec<_> = (0..=wire.len())
		.map(|at| vec![wire.slice(..at), wire.slice(at..)])
		.collect();
	all.push((0..wire.len()).map(|at| wire.slice(at..at + 1)).collect());
	all
}
pub(super) fn events(wire: &Bytes) -> Vec<Value> {
	let mut decoder = SseDecoder::new(wire.len().max(1));
	let mut bytes = bytes::BytesMut::from(wire.as_ref());
	let mut events = Vec::new();
	while let Some(frame) = decoder.decode_eof(&mut bytes).unwrap() {
		match frame {
			SseFrame::Event(data) if data.as_ref() == b"[DONE]" => {},
			SseFrame::Event(data) => events.push(serde_json::from_slice(&data).unwrap()),
			SseFrame::TooLarge => panic!("event larger than full wire"),
		}
	}
	events
}
pub(super) fn fields(wire: &Bytes) -> BTreeMap<(u64, String), String> {
	let mut result = BTreeMap::new();
	for value in events(wire) {
		if let Some(choices) = value["choices"].as_array() {
			for choice in choices {
				for field in ["content", "refusal", "reasoning", "reasoning_content"] {
					if let Some(text) = choice["delta"][field].as_str() {
						result
							.entry((choice["index"].as_u64().unwrap(), field.to_owned()))
							.or_insert_with(String::new)
							.push_str(text);
					}
				}
			}
		}
	}
	result
}
pub(super) async fn oracle(
	wire: Bytes,
	detector: StreamingBuiltin,
	action: VerifiedAction,
) -> (GuardrailAction, Option<BTreeMap<(u64, String), String>>) {
	let limit = wire.len().saturating_mul(2).max(65536);
	let mut body = input(vec![wire]);
	let mut collected = buffered_chat::collect(&mut body, limit).await.unwrap();
	let guard = guard(detector, action);
	let ResponseGuardKind::Regex(rules) = guard.kind else {
		unreachable!()
	};
	let result = Policy::apply_regex_response(
		&mut collected.response,
		&rules,
		&guard.rejection,
		&guard.scope,
	)
	.unwrap();
	let output = if result == GuardrailAction::Reject {
		None
	} else {
		Some(fields(&collected.replay().unwrap().bytes))
	};
	(result, output)
}
pub(super) fn checks(client: &PolicyClient, action: GuardrailAction) -> u64 {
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
async fn sin_all_formats_delta_cuts_and_http_byte_partitions_match_buffered() {
	let client = crate::test_helpers::policy_client();
	for number in [
		"123456789",
		"123-456-789",
		"123 456 789",
		"123-456 789",
		"123 456-789",
		"000000000",
	] {
		for cut in 0..=number.len() {
			let wire = Bytes::from(
				[
					delta(0, "content", &number[..cut]),
					delta(0, "content", &number[cut..]),
					done(),
				]
				.concat(),
			);
			for action in [VerifiedAction::Reject, VerifiedAction::Mask] {
				let (expected, expected_fields) =
					oracle(wire.clone(), StreamingBuiltin::CaSin, action).await;
				assert_eq!(
					expected,
					if action == VerifiedAction::Mask {
						GuardrailAction::Mask
					} else {
						GuardrailAction::Reject
					}
				);
				for chunks in partitions(&wire) {
					let output = wrap(
						input(chunks),
						StreamingBuiltin::CaSin,
						action,
						&client,
						GuardrailLog::default(),
						4096,
					)
					.collect()
					.await
					.unwrap()
					.to_bytes();
					if action == VerifiedAction::Reject {
						assert!(String::from_utf8_lossy(&output).contains("guardrail_blocked"));
						assert!(
							fields(&output).values().all(String::is_empty),
							"candidate prefix must remain held"
						);
					} else {
						assert_eq!(fields(&output), *expected_fields.as_ref().unwrap());
						assert_eq!(
							fields(&output).get(&(0, "content".into())).unwrap(),
							"<CA_SIN>"
						);
						assert_eq!(
							String::from_utf8_lossy(&output).matches("<CA_SIN>").count(),
							1
						);
					}
				}
			}
		}
	}
}

#[tokio::test]
async fn sin_real_unicode_neighbors_and_provisional_end_match_complete_pipeline() {
	let client = crate::test_helpers::policy_client();
	for left in ["", "x", "_", "Ж", "\u{301}", "\u{200d}", "😀"] {
		for right in ["", "x", "0", "_", "\u{301}", "\u{200d}", " "] {
			let wire = Bytes::from(
				[
					delta(0, "content", &format!("{left}123-456-")),
					delta(0, "content", "789"),
					delta(0, "content", right),
					done(),
				]
				.concat(),
			);
			for action in [VerifiedAction::Reject, VerifiedAction::Mask] {
				let (expected, expected_fields) =
					oracle(wire.clone(), StreamingBuiltin::CaSin, action).await;
				for chunks in [
					vec![wire.clone()],
					(0..wire.len()).map(|at| wire.slice(at..at + 1)).collect(),
				] {
					let output = wrap(
						input(chunks),
						StreamingBuiltin::CaSin,
						action,
						&client,
						GuardrailLog::default(),
						4096,
					)
					.collect()
					.await
					.unwrap()
					.to_bytes();
					assert_eq!(
						String::from_utf8_lossy(&output).contains("guardrail_blocked"),
						expected == GuardrailAction::Reject
					);
					if let Some(expected) = &expected_fields {
						assert_eq!(&fields(&output), expected);
					}
					if expected == GuardrailAction::Allow {
						assert_eq!(output, wire);
					}
				}
			}
		}
	}
}

#[tokio::test]
async fn sin_selection_and_source_projection_preserve_independent_choices_and_fields() {
	let client = crate::test_helpers::policy_client();
	let chunks = vec![
		event(
			json!([{"index":0,"delta":{"content":"123-","refusal":"no 123 "}},{"index":1,"delta":{"content":"123-"}},{"index":2,"delta":{"content":"456-789"}}]),
		),
		event(
			json!([{"index":2,"delta":{"refusal":"123-"}},{"index":0,"delta":{"content":"456-","refusal":"456-"}},{"index":1,"delta":{"content":"not a continuation"}}]),
		),
		event(
			json!([{"index":0,"delta":{"content":"789","refusal":"789"}},{"index":2,"delta":{"content":"suffix"}}]),
		),
		done(),
	];
	let wire = Bytes::from(chunks.concat());
	let (_, expected) = oracle(wire.clone(), StreamingBuiltin::CaSin, VerifiedAction::Mask).await;
	for chunks in [vec![wire], chunks] {
		let output = wrap(
			input(chunks),
			StreamingBuiltin::CaSin,
			VerifiedAction::Mask,
			&client,
			GuardrailLog::default(),
			8192,
		)
		.collect()
		.await
		.unwrap()
		.to_bytes();
		assert_eq!(fields(&output), *expected.as_ref().unwrap());
		assert_eq!(
			fields(&output).get(&(0, "content".into())).unwrap(),
			"<CA_SIN>"
		);
		assert_eq!(
			fields(&output).get(&(0, "refusal".into())).unwrap(),
			"no <CA_SIN>"
		);
		let parsed = events(&output);
		assert_eq!(parsed[0]["choices"][0]["delta"]["content"], "<CA_SIN>");
		assert_eq!(parsed[1]["choices"][1]["delta"]["content"], "");
		assert_eq!(parsed[2]["choices"][0]["delta"]["content"], "");
	}
	let wire = Bytes::from(
		[
			delta(0, "content", "123-456-789 / 123-45-6789 / 123456789"),
			done(),
		]
		.concat(),
	);
	for (detector, expected) in [
		(StreamingBuiltin::CaSin, "<CA_SIN> / 123-45-6789 / <CA_SIN>"),
		(StreamingBuiltin::Ssn, "123-456-789 / <SSN> / <SSN>"),
	] {
		let output = wrap(
			input(vec![wire.clone()]),
			detector,
			VerifiedAction::Mask,
			&client,
			GuardrailLog::default(),
			4096,
		)
		.collect()
		.await
		.unwrap()
		.to_bytes();
		assert_eq!(
			fields(&output).get(&(0, "content".into())).unwrap(),
			expected
		);
	}
}

#[tokio::test]
async fn sin_reject_supports_reasoning_but_mask_refuses_it_before_signature_or_release() {
	let client = crate::test_helpers::policy_client();
	for field in ["reasoning", "reasoning_content"] {
		let wire = Bytes::from(
			[
				delta(0, field, "123-456-789"),
				event(json!([{"index":0,"delta":{"signature":"late"}}])),
				done(),
			]
			.concat(),
		);
		let rejected = wrap(
			input(vec![wire.clone()]),
			StreamingBuiltin::CaSin,
			VerifiedAction::Reject,
			&client,
			GuardrailLog::default(),
			4096,
		)
		.collect()
		.await
		.unwrap()
		.to_bytes();
		assert!(String::from_utf8_lossy(&rejected).contains("guardrail_blocked"));
		assert!(fields(&rejected).values().all(String::is_empty));
		let log = GuardrailLog::default();
		let mut body = wrap(
			input(vec![wire]),
			StreamingBuiltin::CaSin,
			VerifiedAction::Mask,
			&client,
			log.clone(),
			4096,
		);
		assert!(
			body
				.frame()
				.await
				.unwrap()
				.unwrap_err()
				.to_string()
				.contains("reasoning")
		);
		assert!(body.frame().await.is_none());
		drop(body);
		assert!(log.load_clone().unwrap_or_default().is_empty());
	}
	assert_eq!(checks(&client, GuardrailAction::Reject), 2);
	assert_eq!(checks(&client, GuardrailAction::Mask), 0);
	assert_eq!(checks(&client, GuardrailAction::Allow), 0);
}

#[tokio::test]
async fn sin_mask_many_edits_preserve_controls_and_trailers_with_one_verdict() {
	let client = crate::test_helpers::policy_client();
	let log = GuardrailLog::default();
	let mut chunks = vec![Bytes::from_static(b"\xef\xbb\xbf: start\r\n\r\n")];
	for _ in 0..400 {
		chunks.push(delta(0, "content", "123 456-789 "));
	}
	chunks.push(done());
	let wire = Bytes::from(chunks.concat());
	let trailers = HeaderMap::from_iter([(
		::http::HeaderName::from_static("x-sin"),
		::http::HeaderValue::from_static("last"),
	)]);
	let mut frames: Vec<_> = chunks
		.into_iter()
		.map(|bytes| Ok::<_, crate::http::Error>(Frame::data(bytes)))
		.collect();
	frames.push(Ok(Frame::trailers(trailers.clone())));
	let upstream = agent_http::RawBody::new(http_body_util::StreamBody::new(
		futures_util::stream::iter(frames),
	));
	let collected = wrap(
		upstream,
		StreamingBuiltin::CaSin,
		VerifiedAction::Mask,
		&client,
		log.clone(),
		4096,
	)
	.collect()
	.await
	.unwrap();
	assert_eq!(collected.trailers(), Some(&trailers));
	let output = collected.to_bytes();
	assert!(output.starts_with(b"\xef\xbb\xbf: start\r\n\r\n"));
	assert_eq!(
		fields(&output),
		oracle(wire, StreamingBuiltin::CaSin, VerifiedAction::Mask)
			.await
			.1
			.unwrap()
	);
	assert_eq!(
		fields(&output).get(&(0, "content".into())).unwrap(),
		&"<CA_SIN> ".repeat(400)
	);
	assert_eq!(checks(&client, GuardrailAction::Mask), 1);
	assert_eq!(checks(&client, GuardrailAction::Allow), 0);
	assert_eq!(log.load_clone().unwrap().len(), 1);
}

struct PendingInput {
	chunks: VecDeque<Bytes>,
	dropped: Arc<AtomicUsize>,
}
impl http_body::Body for PendingInput {
	type Data = Bytes;
	type Error = crate::http::Error;
	fn poll_frame(
		mut self: Pin<&mut Self>,
		_: &mut Context<'_>,
	) -> Poll<Option<Result<Frame<Bytes>, Self::Error>>> {
		match self.chunks.pop_front() {
			Some(data) => Poll::Ready(Some(Ok(Frame::data(data)))),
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
async fn sin_cancelled_candidates_empty_completion_and_budget_errors_have_no_fabricated_verdict() {
	use http_body::Body as _;
	let client = crate::test_helpers::policy_client();
	for action in [VerifiedAction::Reject, VerifiedAction::Mask] {
		let log = GuardrailLog::default();
		let dropped = Arc::new(AtomicUsize::new(0));
		let upstream = agent_http::RawBody::new(PendingInput {
			chunks: vec![delta(0, "content", "123-456-")].into(),
			dropped: dropped.clone(),
		});
		let mut body = wrap(
			upstream,
			StreamingBuiltin::CaSin,
			action,
			&client,
			log.clone(),
			4096,
		);
		let mut cx = Context::from_waker(futures_util::task::noop_waker_ref());
		assert!(Pin::new(&mut body).poll_frame(&mut cx).is_pending());
		assert_eq!(dropped.load(Ordering::Relaxed), 0);
		drop(body);
		assert_eq!(dropped.load(Ordering::Relaxed), 1);
		assert!(log.load_clone().unwrap_or_default().is_empty());
		let empty_log = GuardrailLog::default();
		assert_eq!(
			wrap(
				input(vec![done()]),
				StreamingBuiltin::CaSin,
				action,
				&client,
				empty_log.clone(),
				4096
			)
			.collect()
			.await
			.unwrap()
			.to_bytes(),
			done()
		);
		assert!(empty_log.load_clone().unwrap_or_default().is_empty());
		let failed_log = GuardrailLog::default();
		let mut oversized = wrap(
			input(vec![delta(0, "content", "123-456-789"), done()]),
			StreamingBuiltin::CaSin,
			action,
			&client,
			failed_log.clone(),
			32,
		);
		assert!(oversized.frame().await.unwrap().is_err());
		assert!(oversized.frame().await.is_none());
		drop(oversized);
		assert!(failed_log.load_clone().unwrap_or_default().is_empty());
	}
	for action in [
		GuardrailAction::Allow,
		GuardrailAction::Reject,
		GuardrailAction::Mask,
	] {
		assert_eq!(checks(&client, action), 0);
	}
}

#[tokio::test]
async fn sin_longer_marker_obeys_exact_serialized_output_budget() {
	let numbers = std::iter::repeat_n("1e9", 80).collect::<Vec<_>>().join(",");
	let raw = format!(
		"{{\"choices\":[{{\"index\":0,\"delta\":{{\"content\":\"123456789\"}},\"finish_reason\":\"stop\"}}],\"vendor\":[{numbers}]}}"
	);
	let mut expected: Value = serde_json::from_str(&raw).unwrap();
	expected["choices"][0]["delta"]["content"] = json!("<CA_SIN>");
	let required = serde_json::to_vec(&expected).unwrap().len();
	assert!(required > raw.len() + 1);
	let wire = Bytes::from(format!("data: {raw}\n\ndata: [DONE]\n\n"));
	for limit in [required - 1, required] {
		let client = crate::test_helpers::policy_client();
		let log = GuardrailLog::default();
		let mut body = wrap(
			input(vec![wire.clone()]),
			StreamingBuiltin::CaSin,
			VerifiedAction::Mask,
			&client,
			log.clone(),
			limit,
		);
		if limit == required {
			let output = body.collect().await.unwrap().to_bytes();
			assert_eq!(events(&output), vec![expected.clone()]);
			assert_eq!(checks(&client, GuardrailAction::Mask), 1);
		} else {
			assert!(
				body
					.frame()
					.await
					.unwrap()
					.unwrap_err()
					.to_string()
					.contains("serialized content budget exceeded")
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

#[tokio::test]
async fn overlapping_sin_candidates_match_buffered_nonoverlap_selection_across_events() {
	let client = crate::test_helpers::policy_client();
	for number in [
		"123-456-789-012-345",
		"123-456-789-012-345-678",
		"123 456 789 012 345",
	] {
		for cut in 0..=number.len() {
			let wire = Bytes::from(
				[
					delta(0, "content", &number[..cut]),
					delta(0, "content", &number[cut..]),
					done(),
				]
				.concat(),
			);
			let (_, expected) = oracle(wire.clone(), StreamingBuiltin::CaSin, VerifiedAction::Mask).await;
			for chunks in [
				vec![wire.clone()],
				(0..wire.len()).map(|at| wire.slice(at..at + 1)).collect(),
			] {
				let output = wrap(
					input(chunks),
					StreamingBuiltin::CaSin,
					VerifiedAction::Mask,
					&client,
					GuardrailLog::default(),
					4096,
				)
				.collect()
				.await
				.unwrap()
				.to_bytes();
				assert_eq!(
					fields(&output),
					*expected.as_ref().unwrap(),
					"delta split {cut}: {number}"
				);
			}
		}
	}
}
