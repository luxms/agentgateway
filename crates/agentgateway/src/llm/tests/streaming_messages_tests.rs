//! Native incremental Messages tests use the complete evaluator and M1 collector as oracles.
use std::sync::{Arc, Mutex};

use futures_util::StreamExt;
use tokio::sync::oneshot;

use super::buffered_messages_tests::{
	B, appended, bytewise, collect, input, opaque_transcript, oracle, parsed, transcript, wire,
};
use super::buffered_responses_tests::{actions, rule};
use super::*;
use crate::llm::policy::{ResponseGuard, StreamingResponseGuardPlan, VerifiedBuiltinSequence};
use crate::proxy::httpproxy::PolicyClient;
use crate::store::LLMResponsePolicies;
use crate::telemetry::log::GuardrailLog;
use crate::telemetry::metrics::GuardrailAction;

const DETECTORS: [(&str, &str, &str); 5] = [
	("email", "alice@example.com", "<EMAIL_ADDRESS>"),
	("ssn", "123-45-6789", "<SSN>"),
	("caSin", "123-456-789", "<CA_SIN>"),
	("creditCard", "4111-1111-1111-1111", "<CREDIT_CARD>"),
	("phoneNumber", "212-555-0100", "<PHONE_NUMBER>"),
];
#[derive(Clone, Default)]
struct Errors(Arc<Mutex<Vec<&'static str>>>, Arc<Mutex<Vec<String>>>);
struct ErrorObserver(Errors);
impl agent_http::BodyObserver for ErrorObserver {
	fn on_error(&mut self, error: &crate::http::Error) {
		self.0.0.lock().unwrap().push("error");
		self.0.1.lock().unwrap().push(error.to_string());
	}
	fn on_frame(&mut self, frame: &http_body::Frame<Bytes>) {
		if frame
			.data_ref()
			.is_some_and(|data| String::from_utf8_lossy(data).contains("\"api_error\""))
		{
			self.0.0.lock().unwrap().push("error_frame");
		}
	}
}
impl Drop for ErrorObserver {
	fn drop(&mut self) {
		self.0.0.lock().unwrap().push("drop");
	}
}
struct Owner {
	log: GuardrailLog,
	seen: Arc<Mutex<Vec<Vec<GuardrailAction>>>>,
}
impl Drop for Owner {
	fn drop(&mut self) {
		self.seen.lock().unwrap().push(actions(&self.log));
	}
}
async fn run(
	client: &PolicyClient,
	guards: Vec<ResponseGuard>,
	source: crate::http::RawBody,
	limit: usize,
	log: GuardrailLog,
	seen: Arc<Mutex<Vec<Vec<GuardrailAction>>>>,
) -> Response {
	let plan = StreamingResponseGuardPlan::VerifiedMessagesBuiltinSequence(
		VerifiedBuiltinSequence::from_guards(&guards).unwrap(),
	);
	run_mode(client, guards, source, limit, log, seen, plan)
		.await
		.unwrap()
}
async fn run_mode(
	client: &PolicyClient,
	guards: Vec<ResponseGuard>,
	source: crate::http::RawBody,
	limit: usize,
	log: GuardrailLog,
	seen: Arc<Mutex<Vec<Vec<GuardrailAction>>>>,
	plan: StreamingResponseGuardPlan,
) -> Result<Response, AIError> {
	let errors = Errors::default();
	let mut response = ::http::Response::builder()
		.header(::http::header::CONTENT_TYPE, "text/event-stream")
		.body(
			Body::new(source)
				.with_observer(ErrorObserver(errors.clone()))
				.with_drop_guard(Owner {
					log: log.clone(),
					seen,
				}),
		)
		.unwrap();
	response
		.extensions_mut()
		.insert(crate::http::BufferLimit::new(limit));
	let mut request = llm_request_with_tokens(Some(2));
	request.input_format = InputFormat::Messages;
	custom_provider(custom::ProviderFormat::Messages)
		.process_streaming(
			client.clone(),
			request,
			LLMResponsePolicies {
				prompt_guard: guards,
				streaming_prompt_guard: plan,
				..Default::default()
			},
			None,
			LLMLogging {
				guardrails: log,
				..Default::default()
			},
			None,
			response,
		)
		.await
		.map(|mut response| {
			response.extensions_mut().insert(errors);
			response
		})
}
fn error(output: &Bytes, expected_type: &str) -> Value {
	let events = parsed(output);
	let failures: Vec<_> = events
		.iter()
		.filter(|event| event["type"] == "error")
		.collect();
	assert_eq!(failures.len(), 1, "{events:?}");
	assert_eq!(failures[0]["error"]["type"], expected_type);
	assert_eq!(events.last().unwrap()["type"], "error");
	assert!(!events.iter().any(|event| event["type"] == "message_stop"));
	assert!(!String::from_utf8_lossy(output).contains("[DONE]"));
	assert!(failures[0].get("sequence_number").is_none());
	failures[0]["error"].clone()
}
async fn output(
	client: &PolicyClient,
	guards: Vec<ResponseGuard>,
	parts: Vec<Bytes>,
	limit: usize,
) -> (Bytes, Vec<GuardrailAction>) {
	let log = GuardrailLog::default();
	let seen = Arc::new(Mutex::new(vec![]));
	let response = run(
		client,
		guards,
		input(parts),
		limit,
		log.clone(),
		seen.clone(),
	)
	.await;
	assert_eq!(response.status(), 200);
	let errors = response.extensions().get::<Errors>().unwrap().clone();
	let bytes = response
		.into_body()
		.collect()
		.await
		.expect("native error payload must finish with clean HTTP EOF")
		.to_bytes();
	let failed = parsed(&bytes)
		.iter()
		.any(|event| event["error"]["type"] == "api_error");
	assert_eq!(
		*errors.0.lock().unwrap(),
		if failed {
			vec!["error", "error_frame", "drop"]
		} else {
			vec!["drop"]
		}
	);
	let outcomes = actions(&log);
	assert_eq!(
		seen.lock().unwrap().as_slice(),
		std::slice::from_ref(&outcomes)
	);
	(bytes, outcomes)
}
fn tail(events: &[Value]) -> Bytes {
	let bytes = wire(events, "typed");
	bytes.slice(wire(&[], "typed").len()..)
}
fn gated(before: Bytes, after: Bytes) -> (crate::http::RawBody, oneshot::Sender<()>) {
	let (send, receive) = oneshot::channel();
	let stream = futures_util::stream::iter([Ok::<_, std::io::Error>(before)]).chain(
		futures_util::stream::once(async move {
			receive.await.unwrap();
			Ok(after)
		}),
	);
	(crate::http::RawBody::from_stream(stream), send)
}
async fn read_until(body: &mut Body, kind: &str, needle: &str, bytes: &mut Vec<u8>) {
	tokio::time::timeout(Duration::from_secs(5), async {
		while !appended(&Bytes::copy_from_slice(bytes), kind, 0).contains(needle) {
			bytes.extend_from_slice(
				&body
					.frame()
					.await
					.expect("native stream must progress")
					.unwrap()
					.into_data()
					.unwrap(),
			);
		}
	})
	.await
	.expect("committed native content must arrive while provider is paused");
}

#[tokio::test]
async fn streaming_messages_all_detectors_actions_and_delta_boundaries_match_complete_oracle() {
	let client = crate::test_helpers::policy_client();
	for kind in ["text", "thinking"] {
		for (builtin, secret, _) in DETECTORS {
			for action in ["mask", "reject", "audit"] {
				let guards = vec![rule(action, builtin)];
				let (_, canonical) = transcript(kind, secret, 0, false);
				let (expected, wanted, rejection) = oracle(&guards, canonical).await;
				for cut in 0..=secret.len() {
					let (values, _) = transcript(kind, secret, cut, cut % 2 == 0);
					let source = wire(&values, "typed");
					let parts = if cut % 2 == 0 {
						vec![source.clone()]
					} else {
						bytewise(&source)
					};
					let (actual, outcomes) = output(&client, guards.clone(), parts, B).await;
					assert_eq!(outcomes, wanted, "{kind}/{builtin}/{action}/{cut}");
					if rejection.is_some() {
						assert_eq!(
							error(&actual, "invalid_request_error")["message"],
							"native blocked"
						);
						assert_eq!(appended(&actual, kind, 0), "");
					} else {
						let got = collect(vec![actual.clone()], B).await.unwrap();
						assert_eq!(serde_json::to_value(got.response).unwrap(), expected);
						if action == "audit" {
							assert_eq!(actual, source);
						}
					}
				}
			}
		}
	}
}

#[tokio::test]
async fn streaming_messages_ordered_masks_and_sparse_block_isolation_match_buffered() {
	let client = crate::test_helpers::policy_client();
	for rules in [["ssn", "email"], ["email", "ssn"]] {
		let guards = vec![
			rule("mask", rules[0]),
			rule("mask", rules[1]),
			rule("audit", "email"),
		];
		let (values, canonical) = transcript("text", "123456789@example.com", 9, false);
		let (expected, wanted, _) = oracle(&guards, canonical).await;
		let (actual, outcomes) = output(&client, guards, bytewise(&wire(&values, "generic")), B).await;
		assert_eq!(
			serde_json::to_value(collect(vec![actual], B).await.unwrap().response).unwrap(),
			expected
		);
		assert_eq!(outcomes, wanted);
	}
	let (mut values, _) = transcript("text", "alice@", 3, false);
	values[1]["index"] = json!(4);
	values[2]["index"] = json!(4);
	values[3]["index"] = json!(4);
	values[4]["index"] = json!(4);
	values.insert(2,json!({"type":"content_block_start","index":9,"content_block":{"type":"text","text":"example.com"}}));
	values.insert(5, json!({"type":"content_block_stop","index":9}));
	let source = wire(&values, "typed");
	let (actual, outcomes) = output(&client, vec![rule("mask", "email")], bytewise(&source), B).await;
	assert_eq!(actual, source);
	assert_eq!(outcomes, [GuardrailAction::Allow]);
	assert_eq!(appended(&actual, "text", 4), "alice@");
	assert_eq!(appended(&actual, "text", 9), "example.com");
}

#[tokio::test]
async fn streaming_messages_unicode_transport_cuts_and_opaque_blocks_preserve_wire() {
	let client = crate::test_helpers::policy_client();
	let (values, _) = transcript("text", "Привет 😀 safe!", 13, false);
	let source = wire(&values, "typed");
	for cut in 0..=source.len() {
		let (actual, outcomes) = output(
			&client,
			vec![rule("audit", "email")],
			vec![source.slice(..cut), source.slice(cut..)],
			B,
		)
		.await;
		assert_eq!(actual, source);
		assert_eq!(outcomes, [GuardrailAction::Allow]);
	}
	let values = opaque_transcript();
	let original = wire(&values, "typed");
	let (actual, outcomes) =
		output(&client, vec![rule("mask", "email")], bytewise(&original), B).await;
	assert_eq!(&parsed(&actual)[..6], &values[..6]);
	assert_eq!(appended(&actual, "text", 2), "<EMAIL_ADDRESS>");
	assert_eq!(outcomes, [GuardrailAction::Mask]);
}

#[tokio::test]
async fn streaming_messages_block_stop_flushes_candidates_without_message_completion() {
	let client = crate::test_helpers::policy_client();
	for (builtin, secret, marker) in DETECTORS {
		let (values, _) = transcript("text", secret, secret.len() / 2, false);
		let (source, release) = gated(wire(&values[..5], "typed"), tail(&values[5..]));
		let log = GuardrailLog::default();
		let seen = Arc::new(Mutex::new(vec![]));
		let response = run(
			&client,
			vec![rule("mask", builtin)],
			source,
			B,
			log.clone(),
			seen.clone(),
		)
		.await;
		let mut body = response.into_body();
		let mut bytes = vec![];
		read_until(&mut body, "text", marker, &mut bytes).await;
		assert!(!String::from_utf8_lossy(&bytes).contains(secret));
		assert!(!String::from_utf8_lossy(&bytes).contains("message_stop"));
		assert!(seen.lock().unwrap().is_empty());
		release.send(()).unwrap();
		bytes.extend_from_slice(&body.collect().await.unwrap().to_bytes());
		assert_eq!(appended(&Bytes::from(bytes), "text", 0), marker);
		assert_eq!(actions(&log), [GuardrailAction::Mask]);
	}
}

#[tokio::test]
async fn streaming_messages_late_immutable_metadata_errors_only_after_real_prepared_mutation() {
	let client = crate::test_helpers::policy_client();
	for signed in [false, true] {
		for matches in [false, true] {
			let kind = if signed { "thinking" } else { "text" };
			let text = if matches {
				"alice@example.com>"
			} else {
				"safe prose>"
			};
			let (mut values, _) = transcript(kind, text, text.len() / 2, false);
			let metadata = if signed {
				json!({"type":"content_block_delta","index":0,"delta":{"type":"signature_delta","signature":"late-opaque-signature"}})
			} else {
				json!({"type":"content_block_delta","index":0,"delta":{"type":"citations_delta","citation":{"type":"char_location","document_index":0,"start_char_index":0,"end_char_index":4,"cited_text":"safe","document_title":"source"}}})
			};
			values.insert(4, metadata);
			let (source, release) = gated(wire(&values[..4], "typed"), tail(&values[4..]));
			let log = GuardrailLog::default();
			let seen = Arc::new(Mutex::new(vec![]));
			let response = run(
				&client,
				vec![rule("mask", "email")],
				source,
				B,
				log.clone(),
				seen.clone(),
			)
			.await;
			let errors = response.extensions().get::<Errors>().unwrap().clone();
			let mut body = response.into_body();
			let mut bytes = vec![];
			read_until(
				&mut body,
				kind,
				if matches {
					"<EMAIL_ADDRESS>"
				} else {
					"safe prose"
				},
				&mut bytes,
			)
			.await;
			release.send(()).unwrap();
			bytes.extend_from_slice(&body.collect().await.unwrap().to_bytes());
			let output = Bytes::from(bytes);
			if matches {
				error(&output, "api_error");
				assert!(!String::from_utf8_lossy(&output).contains("late-opaque-signature"));
				assert!(
					!parsed(&output)
						.iter()
						.any(|event| event["delta"]["type"] == "citations_delta")
				);
				assert_eq!(actions(&log), [GuardrailAction::Mask]);
				assert_eq!(*errors.0.lock().unwrap(), ["error", "error_frame", "drop"]);
			} else {
				assert_eq!(output, wire(&values, "typed"));
				assert_eq!(actions(&log), [GuardrailAction::Allow]);
			}
		}
	}
}

#[tokio::test]
async fn streaming_messages_prior_mask_waits_for_later_signed_item_before_rejection_selection() {
	let client = crate::test_helpers::policy_client();
	let (mut values, _) = transcript("text", "123-45-6789>", 6, false);
	let end = values
		.iter()
		.position(|v| v["type"] == "message_delta")
		.unwrap();
	values.splice(end..end,[
		json!({"type":"content_block_start","index":1,"content_block":{"type":"text","text":"alice@example.com>"}}),
		json!({"type":"content_block_stop","index":1}),
		json!({"type":"content_block_start","index":2,"content_block":{"type":"thinking","thinking":"123-45-6789","signature":"opaque"}}),
		json!({"type":"content_block_stop","index":2}),
	]);
	let mut first = rule("mask", "ssn");
	first.rejection.body = Bytes::from_static(b"earlier signed rejection");
	let guards = vec![first, rule("reject", "email")];
	let (source, release) = gated(wire(&values[..end + 2], "typed"), tail(&values[end + 2..]));
	let log = GuardrailLog::default();
	let seen = Arc::new(Mutex::new(vec![]));
	let response = run(&client, guards, source, B, log.clone(), seen).await;
	let mut body = response.into_body();
	let mut bytes = vec![];
	read_until(&mut body, "text", "<SSN>", &mut bytes).await;
	assert!(
		tokio::time::timeout(Duration::from_millis(30), async {
			while let Some(frame) = body.frame().await {
				bytes.extend_from_slice(&frame.unwrap().into_data().unwrap());
			}
		})
		.await
		.is_err()
	);
	assert!(
		!parsed(&Bytes::copy_from_slice(&bytes))
			.iter()
			.any(|v| v["type"] == "error")
	);
	release.send(()).unwrap();
	bytes.extend_from_slice(&body.collect().await.unwrap().to_bytes());
	assert_eq!(
		error(&Bytes::from(bytes), "invalid_request_error")["message"],
		"earlier signed rejection"
	);
	assert_eq!(actions(&log), [GuardrailAction::Reject]);
}

#[tokio::test]
async fn streaming_messages_released_text_exceeds_pending_budget_without_lifetime_archive() {
	let client = crate::test_helpers::policy_client();
	for mask in [false, true] {
		let (mut values, _) = transcript("text", "", 0, false);
		values.truncate(2);
		let segment = if mask {
			"a@b.c> ".repeat(10)
		} else {
			"safe words! ".repeat(10)
		};
		for _ in 0..160 {
			values.push(
				json!({"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":segment}}),
			);
		}
		let count = values.len();
		values.extend([
			json!({"type":"content_block_stop","index":0}),
			json!({"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":5}}),
			json!({"type":"message_stop"}),
		]);
		let source = wire(&values, "typed");
		assert!(source.len() > 4096 * 5);
		let (source_body, release) = gated(wire(&values[..count], "typed"), tail(&values[count..]));
		let log = GuardrailLog::default();
		let response = run(
			&client,
			vec![rule(if mask { "mask" } else { "audit" }, "email")],
			source_body,
			4096,
			log.clone(),
			Arc::new(Mutex::new(vec![])),
		)
		.await;
		let mut body = response.into_body();
		let mut bytes = vec![];
		tokio::time::timeout(Duration::from_secs(5), async {
			while appended(&Bytes::copy_from_slice(&bytes), "text", 0).len() < 4096 * 2 {
				bytes.extend_from_slice(&body.frame().await.unwrap().unwrap().into_data().unwrap());
			}
		})
		.await
		.unwrap();
		assert!(!String::from_utf8_lossy(&bytes).contains("message_stop"));
		release.send(()).unwrap();
		bytes.extend_from_slice(&body.collect().await.unwrap().to_bytes());
		let output = Bytes::from(bytes);
		if mask {
			assert_eq!(
				appended(&output, "text", 0),
				"<EMAIL_ADDRESS>> ".repeat(1600)
			);
			assert!(!String::from_utf8_lossy(&output).contains("a@b.c"));
			assert_eq!(actions(&log), [GuardrailAction::Mask]);
		} else {
			assert_eq!(output, source);
			assert_eq!(actions(&log), [GuardrailAction::Allow]);
		}
	}
}

#[tokio::test]
async fn streaming_messages_cancel_and_terminal_tail_failures_preserve_factual_outcomes() {
	let client = crate::test_helpers::policy_client();
	for prepared in [false, true] {
		let text = if prepared {
			"alice@example.com>"
		} else {
			"alice@"
		};
		let (values, _) = transcript("text", text, 3, false);
		let stream = futures_util::stream::iter([Ok::<_, std::io::Error>(wire(&values[..4], "typed"))])
			.chain(futures_util::stream::pending());
		let log = GuardrailLog::default();
		let seen = Arc::new(Mutex::new(vec![]));
		let response = run(
			&client,
			vec![rule("mask", "email")],
			crate::http::RawBody::from_stream(stream),
			B,
			log.clone(),
			seen.clone(),
		)
		.await;
		let mut body = response.into_body();
		let mut bytes = vec![];
		if prepared {
			read_until(&mut body, "text", "<EMAIL_ADDRESS>", &mut bytes).await;
		} else {
			assert!(
				tokio::time::timeout(Duration::from_millis(30), async {
					while let Some(frame) = body.frame().await {
						bytes.extend_from_slice(&frame.unwrap().into_data().unwrap());
					}
				})
				.await
				.is_err()
			);
			assert_eq!(appended(&Bytes::copy_from_slice(&bytes), "text", 0), "");
		}
		assert!(seen.lock().unwrap().is_empty());
		drop(body);
		let expected = if prepared {
			vec![GuardrailAction::Mask]
		} else {
			vec![]
		};
		assert_eq!(actions(&log), expected);
		assert_eq!(*seen.lock().unwrap(), [expected]);
	}
	for mode in ["truncated", "error", "late_data"] {
		let (values, _) = transcript("text", "safe!", 2, false);
		let mut parts = vec![Ok::<_, std::io::Error>(wire(
			if mode == "truncated" {
				&values[..values.len() - 1]
			} else {
				&values
			},
			"typed",
		))];
		if mode == "error" {
			parts.push(Err(std::io::Error::other("source failed")));
		}
		if mode == "late_data" {
			parts.push(Ok(tail(&[json!({"type":"ping"})])));
		}
		let log = GuardrailLog::default();
		let seen = Arc::new(Mutex::new(vec![]));
		let response = run(
			&client,
			vec![rule("audit", "email")],
			crate::http::RawBody::from_stream(futures_util::stream::iter(parts)),
			B,
			log.clone(),
			seen.clone(),
		)
		.await;
		let errors = response.extensions().get::<Errors>().unwrap().clone();
		let output = response.into_body().collect().await.unwrap().to_bytes();
		error(&output, "api_error");
		assert!(actions(&log).is_empty());
		assert_eq!(*seen.lock().unwrap(), [vec![]]);
		assert_eq!(*errors.0.lock().unwrap(), ["error", "error_frame", "drop"]);
	}
}

#[tokio::test]
async fn streaming_messages_terminal_typed_metadata_failure_follows_delivered_safe_prefix() {
	let (mut values, _) = transcript("text", "safe prose>", 5, false);
	values[5]["usage"]["service_tier"] = json!({"invalid":"tier"});
	let (source, release) = gated(wire(&values[..4], "typed"), tail(&values[4..]));
	let log = GuardrailLog::default();
	let seen = Arc::new(Mutex::new(vec![]));
	let response = run(
		&crate::test_helpers::policy_client(),
		vec![rule("audit", "email")],
		source,
		B,
		log.clone(),
		seen.clone(),
	)
	.await;
	let errors = response.extensions().get::<Errors>().unwrap().clone();
	let mut body = response.into_body();
	let mut bytes = vec![];
	read_until(&mut body, "text", "safe prose", &mut bytes).await;
	release.send(()).unwrap();
	bytes.extend_from_slice(&body.collect().await.unwrap().to_bytes());
	error(&Bytes::from(bytes), "api_error");
	assert!(actions(&log).is_empty());
	assert_eq!(*seen.lock().unwrap(), [vec![]]);
	assert_eq!(*errors.0.lock().unwrap(), ["error", "error_frame", "drop"]);
	assert!(errors.1.lock().unwrap()[0].contains("invalid canonical Messages response"));
}

#[tokio::test]
async fn streaming_messages_nonmatching_immutable_block_preserves_unrelated_mask() {
	let client = crate::test_helpers::policy_client();
	for signed in [false, true] {
		let kind = if signed { "thinking" } else { "text" };
		let (mut values, _) = transcript(kind, "immutable prose", 9, true);
		if signed {
			values[1]["content_block"]["signature"] = json!("opaque-signature");
		} else {
			values[1]["content_block"]["citations"] = json!([{"type":"char_location","cited_text":"immutable","document_index":0,"document_title":"source","start_char_index":0,"end_char_index":9}]);
		}
		let end = values
			.iter()
			.position(|value| value["type"] == "message_delta")
			.unwrap();
		values.splice(end..end,[
			json!({"type":"content_block_start","index":4,"content_block":{"type":"text","text":"alice@"}}),
			json!({"type":"content_block_delta","index":4,"delta":{"type":"text_delta","text":"example.com"}}),
			json!({"type":"content_block_stop","index":4}),
		]);
		let source = wire(&values, "typed");
		let immutable_events: Vec<_> = values.iter().filter(|v| v["index"] == 0).cloned().collect();
		let (original, _) = output(
			&client,
			vec![rule("audit", "email")],
			vec![source.clone()],
			B,
		)
		.await;
		assert_eq!(original, source);
		let (actual, actions) =
			output(&client, vec![rule("mask", "email")], bytewise(&source), B).await;
		assert_eq!(appended(&actual, kind, 0), "immutable prose");
		assert_eq!(appended(&actual, "text", 4), "<EMAIL_ADDRESS>");
		assert_eq!(
			parsed(&actual)
				.into_iter()
				.filter(|v| v["index"] == 0)
				.collect::<Vec<_>>(),
			immutable_events
		);
		assert_eq!(actions, [GuardrailAction::Mask]);
		assert_eq!(parsed(&actual).last().unwrap()["type"], "message_stop");
	}
}

#[tokio::test]
async fn streaming_messages_bedrock_binary_conversion_preserves_native_guard_view() {
	use super::buffered_messages_tests::bedrock_messages_response;

	let baseline = bedrock_messages_response(
		vec![],
		StreamingResponseGuardPlan::Disabled,
		GuardrailLog::default(),
	)
	.await
	.into_body()
	.collect()
	.await
	.unwrap()
	.to_bytes();
	let baseline = collect(vec![baseline], B).await.unwrap();
	let original = serde_json::to_value(&baseline.response).unwrap();
	// These values belong to basic.bin, not the different basic.json fixture.
	assert_eq!(original["usage"]["input_tokens"], 15);
	assert_eq!(original["usage"]["output_tokens"], 142);
	assert_eq!(original["usage"]["cache_creation_input_tokens"], 300);
	assert_eq!(original["usage"]["cache_read_input_tokens"], 1200);
	assert_eq!(original["stop_reason"], "end_turn");
	assert!(
		original["content"][0]["text"]
			.as_str()
			.unwrap()
			.contains("Jack")
	);

	let guards = vec![
		rule("audit", "email"),
		rule("mask", "ssn"),
		rule("reject", "caSin"),
	];
	let plan = StreamingResponseGuardPlan::VerifiedMessagesBuiltinSequence(
		VerifiedBuiltinSequence::from_guards(&guards).unwrap(),
	);
	let log = GuardrailLog::default();
	let response = bedrock_messages_response(guards.clone(), plan, log.clone()).await;
	assert_eq!(response.status(), 200);
	let bytes = response.into_body().collect().await.unwrap().to_bytes();
	let events = parsed(&bytes);
	assert_eq!(events.last().unwrap()["type"], "message_stop");
	assert!(!events.iter().any(|event| event["type"] == "error"));
	let start_id = events
		.iter()
		.find(|event| event["type"] == "message_start")
		.unwrap()["message"]["id"]
		.clone();
	assert!(start_id.as_str().is_some_and(|id| !id.is_empty()));
	let collected = collect(vec![bytes.clone()], B).await.unwrap();
	let actual = serde_json::to_value(&collected.response).unwrap();
	assert_eq!(actual["id"], start_id);
	assert_eq!(collected.replay().unwrap().bytes, bytes);

	let (mut expected, wanted, rejection) = oracle(&guards, original).await;
	assert!(rejection.is_none());
	// Independent actual Bedrock conversions generate distinct message IDs.
	// Normalize only that exchange identity; compare every other canonical field.
	expected["id"] = start_id;
	assert_eq!(actual, expected);
	assert_eq!(actions(&log), wanted);
	assert_eq!(wanted, [GuardrailAction::Allow; 3]);
}
