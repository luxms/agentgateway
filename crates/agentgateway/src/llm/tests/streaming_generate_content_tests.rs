//! Native incremental GenerateContent uses independently authored runs and the complete evaluator.
use std::sync::{Arc, Mutex};

use futures_util::StreamExt;
use tokio::sync::oneshot;

use super::buffered_generate_content_tests::{
	B, candidate, canonical, chunk, collect, oracle, parsed, part, text, transcript, wire,
};
use super::buffered_messages_tests::{bytewise, input};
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
struct Observer(Errors);
impl agent_http::BodyObserver for Observer {
	fn on_error(&mut self, error: &crate::http::Error) {
		self.0.0.lock().unwrap().push("error");
		self.0.1.lock().unwrap().push(error.to_string());
	}
	fn on_frame(&mut self, frame: &http_body::Frame<Bytes>) {
		if frame
			.data_ref()
			.is_some_and(|data| String::from_utf8_lossy(data).contains("\"error\""))
		{
			self.0.0.lock().unwrap().push("error_frame");
		}
	}
}
impl Drop for Observer {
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
	let errors = Errors::default();
	let mut response = ::http::Response::builder()
		.header(::http::header::CONTENT_TYPE, "text/event-stream")
		.body(
			Body::new(source)
				.with_observer(Observer(errors.clone()))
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
	request.input_format = InputFormat::GenerateContent;
	request.request_model = "gemini-test".into();
	let capability = VerifiedBuiltinSequence::from_guards(&guards).unwrap();
	let mut response = custom_provider(custom::ProviderFormat::GenerateContent)
		.process_streaming(
			client.clone(),
			request,
			LLMResponsePolicies {
				prompt_guard: guards,
				streaming_prompt_guard: StreamingResponseGuardPlan::VerifiedGenerateContentBuiltinSequence(
					capability,
				),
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
		.unwrap();
	response.extensions_mut().insert(errors);
	response
}
fn error(bytes: &Bytes, code: u16) -> Value {
	let events = parsed(bytes);
	let errors: Vec<_> = events.iter().filter(|v| v.get("error").is_some()).collect();
	assert_eq!(errors.len(), 1, "{events:?}");
	assert_eq!(events.last().unwrap(), errors[0]);
	assert_eq!(errors[0]["error"]["code"], code);
	assert!(!String::from_utf8_lossy(bytes).contains("[DONE]"));
	errors[0]["error"].clone()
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
		.expect("native errors must survive clean HTTP EOF")
		.to_bytes();
	let failed = parsed(&bytes).iter().any(|v| v["error"]["code"] == 500);
	let rejected = parsed(&bytes).iter().any(|v| v["error"]["code"] == 400);
	assert_eq!(
		*errors.0.lock().unwrap(),
		if failed {
			vec!["error", "error_frame", "drop"]
		} else if rejected {
			vec!["error_frame", "drop"]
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
fn tail(values: &[Value]) -> Bytes {
	let bytes = wire(values);
	bytes.slice(wire(&[]).len()..)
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
async fn read_until(body: &mut Body, needle: &str, thought: bool, bytes: &mut Vec<u8>) {
	tokio::time::timeout(Duration::from_secs(5), async {
		while !text(&Bytes::copy_from_slice(bytes), 0, thought).contains(needle) {
			bytes.extend_from_slice(
				&body
					.frame()
					.await
					.expect("native progress")
					.unwrap()
					.into_data()
					.unwrap(),
			);
		}
	})
	.await
	.expect("committed text must arrive before provider resumes");
}

#[tokio::test]
async fn streaming_generate_content_all_detectors_actions_same_event_parts_and_delta_cuts_match_oracle()
 {
	let client = crate::test_helpers::policy_client();
	for thought in [false, true] {
		for (builtin, secret, _) in DETECTORS {
			for action in ["mask", "reject", "audit"] {
				let guards = vec![rule(action, builtin)];
				let (expected, wanted, rejected) =
					oracle(&guards, canonical(vec![part(secret, thought)])).await;
				for cut in 0..=secret.len() {
					for same_event in [false, true] {
						let (events, _) = transcript(secret, cut, thought, same_event);
						let source = wire(&events);
						let (actual, outcomes) = output(
							&client,
							guards.clone(),
							if cut % 2 == 0 {
								vec![source.clone()]
							} else {
								bytewise(&source)
							},
							B,
						)
						.await;
						assert_eq!(
							outcomes, wanted,
							"{builtin}/{action}/{thought}/{cut}/{same_event}"
						);
						if rejected.is_some() {
							assert_eq!(error(&actual, 400)["message"], "native blocked");
							assert_eq!(text(&actual, 0, thought), "");
						} else {
							let got = collect(vec![actual.clone()], B).await.unwrap();
							assert_eq!(serde_json::to_value(got.response.0).unwrap(), expected);
							if action == "audit" {
								assert_eq!(actual, source);
							}
						}
					}
				}
			}
		}
	}
}

#[tokio::test]
async fn streaming_generate_content_ordered_masks_and_mixed_guards_match_buffered() {
	let client = crate::test_helpers::policy_client();
	for guards in [
		vec![
			rule("mask", "ssn"),
			rule("mask", "email"),
			rule("audit", "email"),
		],
		vec![
			rule("mask", "email"),
			rule("mask", "ssn"),
			rule("audit", "email"),
		],
		vec![
			rule("audit", "email"),
			rule("mask", "email"),
			rule("reject", "email"),
		],
		vec![rule("mask", "ssn"), rule("reject", "email")],
	] {
		let (events, canonical) = transcript("123456789@example.com", 9, false, true);
		let (expected, wanted, rejected) = oracle(&guards, canonical).await;
		let source = wire(&events);
		let (actual, outcomes) = output(&client, guards.clone(), bytewise(&source), B).await;
		assert_eq!(outcomes, wanted);
		let buffered = super::buffered_generate_content_tests::run(
			&client,
			guards,
			input(vec![source]),
			B,
			GuardrailLog::default(),
			Arc::new(Mutex::new(vec![])),
		)
		.await
		.unwrap();
		if rejected.is_some() {
			error(&actual, 400);
			assert_eq!(buffered.status(), 451);
		} else {
			let buffered = buffered.into_body().collect().await.unwrap().to_bytes();
			assert_eq!(text(&actual, 0, false), text(&buffered, 0, false));
			assert_eq!(
				serde_json::to_value(collect(vec![actual], B).await.unwrap().response.0).unwrap(),
				expected
			);
		}
	}
}

#[tokio::test]
async fn streaming_generate_content_candidate_and_kind_boundaries_do_not_join_unrelated_text() {
	let client = crate::test_helpers::policy_client();
	for events in [
		vec![
			chunk(vec![
				candidate(7, vec![part("alice@", false)], None),
				candidate(0, vec![part("example.com", false)], None),
			]),
			chunk(vec![
				candidate(0, vec![], Some("STOP")),
				candidate(7, vec![], Some("STOP")),
			]),
		],
		vec![chunk(vec![candidate(
			0,
			vec![part("alice@", true), part("example.com", false)],
			Some("STOP"),
		)])],
		vec![chunk(vec![candidate(
			0,
			vec![
				part("alice@", false),
				json!({"functionCall":{"name":"opaque","args":{"email":"tool@example.com"}}}),
				part("example.com", false),
			],
			Some("STOP"),
		)])],
	] {
		let source = wire(&events);
		let (actual, outcomes) =
			output(&client, vec![rule("mask", "email")], bytewise(&source), B).await;
		assert_eq!(actual, source);
		assert_eq!(outcomes, [GuardrailAction::Allow]);
	}
	let events = vec![
		chunk(vec![
			candidate(7, vec![part("alice@", false)], None),
			candidate(0, vec![part("bob@", false)], None),
		]),
		chunk(vec![
			candidate(0, vec![part("example.net", false)], Some("STOP")),
			candidate(7, vec![part("example.com", false)], Some("STOP")),
		]),
	];
	let (actual, outcomes) = output(
		&client,
		vec![rule("mask", "email")],
		bytewise(&wire(&events)),
		B,
	)
	.await;
	assert_eq!(text(&actual, 0, false), "<EMAIL_ADDRESS>");
	assert_eq!(text(&actual, 7, false), "<EMAIL_ADDRESS>");
	assert_eq!(outcomes, [GuardrailAction::Mask]);
	let (events, _) = transcript("Привет 😀 safe!", 13, false, true);
	let source = wire(&events);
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
}

#[tokio::test]
async fn streaming_generate_content_finish_reason_is_not_a_text_boundary_and_true_eof_flushes() {
	let client = crate::test_helpers::policy_client();
	for (builtin, prefix, suffix) in [
		("email", "alice@", "example.com"),
		("ssn", "123-45-6789", "x"),
		("creditCard", "4111111111111111", "1"),
	] {
		let events = [
			chunk(vec![candidate(0, vec![part(prefix, false)], Some("STOP"))]),
			chunk(vec![candidate(0, vec![part(suffix, false)], None)]),
		];
		let (source, release) = gated(wire(&events[..1]), tail(&events[1..]));
		let log = GuardrailLog::default();
		let response = run(
			&client,
			vec![rule("mask", builtin)],
			source,
			B,
			log.clone(),
			Arc::new(Mutex::new(vec![])),
		)
		.await;
		let mut body = response.into_body();
		let mut bytes = vec![];
		assert!(
			tokio::time::timeout(Duration::from_millis(25), async {
				while let Some(frame) = body.frame().await {
					bytes.extend_from_slice(&frame.unwrap().into_data().unwrap());
				}
			})
			.await
			.is_err()
		);
		assert_eq!(text(&Bytes::copy_from_slice(&bytes), 0, false), "");
		assert!(actions(&log).is_empty());
		release.send(()).unwrap();
		bytes.extend_from_slice(&body.collect().await.unwrap().to_bytes());
		let combined = format!("{prefix}{suffix}");
		let (_, wanted, _) = oracle(
			&[rule("mask", builtin)],
			canonical(vec![part(&combined, false)]),
		)
		.await;
		assert_eq!(actions(&log), wanted);
		assert_eq!(
			text(&Bytes::from(bytes), 0, false),
			if builtin == "email" {
				"<EMAIL_ADDRESS>"
			} else {
				&combined
			}
		);
	}
}

#[tokio::test]
async fn streaming_generate_content_released_masked_run_exceeds_pending_budget_without_archive() {
	let client = crate::test_helpers::policy_client();
	for mask in [false, true] {
		let segment = if mask {
			"a@b.c> ".repeat(10)
		} else {
			"safe words! ".repeat(10)
		};
		let mut events = vec![];
		for _ in 0..160 {
			events.push(chunk(vec![candidate(0, vec![part(&segment, false)], None)]));
		}
		let end = events.len();
		events.push(chunk(vec![candidate(0, vec![], Some("STOP"))]));
		let source = wire(&events);
		assert!(source.len() > 4096 * 5);
		let (input, release) = gated(wire(&events[..end]), tail(&events[end..]));
		let log = GuardrailLog::default();
		let response = run(
			&client,
			vec![rule(if mask { "mask" } else { "audit" }, "email")],
			input,
			4096,
			log.clone(),
			Arc::new(Mutex::new(vec![])),
		)
		.await;
		let mut body = response.into_body();
		let mut bytes = vec![];
		tokio::time::timeout(Duration::from_secs(5), async {
			while text(&Bytes::copy_from_slice(&bytes), 0, false).len() < 8192 {
				bytes.extend_from_slice(&body.frame().await.unwrap().unwrap().into_data().unwrap());
			}
		})
		.await
		.expect("same-run retired projections must progress beyond B before finishReason");
		assert!(!String::from_utf8_lossy(&bytes).contains("finishReason"));
		release.send(()).unwrap();
		bytes.extend_from_slice(&body.collect().await.unwrap().to_bytes());
		let output = Bytes::from(bytes);
		if mask {
			assert_eq!(text(&output, 0, false), "<EMAIL_ADDRESS>> ".repeat(1600));
			assert_eq!(actions(&log), [GuardrailAction::Mask]);
			assert!(!String::from_utf8_lossy(&output).contains("a@b.c"));
		} else {
			assert_eq!(output, source);
			assert_eq!(actions(&log), [GuardrailAction::Allow]);
		}
	}
}

#[tokio::test]
async fn streaming_generate_content_known_signatures_do_not_split_matches_or_block_other_candidates()
 {
	let client = crate::test_helpers::policy_client();
	for thought in [false, true] {
		for position in ["first", "suffix", "empty_opposite"] {
			let mut parts = vec![part("alice@", thought), part("example.com", thought)];
			match position {
				"first" => parts[0]["thoughtSignature"] = json!("opaque"),
				"suffix" => parts[1]["thoughtSignature"] = json!("opaque"),
				_ => parts.push(json!({"text":"","thought":!thought,"thoughtSignature":"opaque"})),
			}
			let values = vec![chunk(vec![candidate(0, parts, Some("STOP"))])];
			let (actual, outcomes) =
				output(&client, vec![rule("mask", "email")], vec![wire(&values)], B).await;
			assert_eq!(error(&actual, 400)["message"], "native blocked");
			assert_eq!(outcomes, [GuardrailAction::Reject]);
			assert!(!String::from_utf8_lossy(&actual).contains("alice@"));
		}
	}
	for field in [
		"thoughtSignature",
		"groundingMetadata",
		"citationMetadata",
		"logprobsResult",
	] {
		let mut first = candidate(0, vec![part("safe prose>", true)], Some("STOP"));
		if field == "thoughtSignature" {
			first["content"]["parts"][0][field] = json!("opaque");
		} else {
			first[field] = json!({"source":"immutable"});
		}
		let source = wire(&[chunk(vec![
			first.clone(),
			candidate(7, vec![part("bob@example.com", false)], Some("STOP")),
		])]);
		let (actual, outcomes) = output(&client, vec![rule("mask", "email")], vec![source], B).await;
		assert_eq!(text(&actual, 7, false), "<EMAIL_ADDRESS>");
		assert_eq!(parsed(&actual)[0]["candidates"][0], first);
		assert_eq!(outcomes, [GuardrailAction::Mask]);
	}
}

#[tokio::test]
async fn streaming_generate_content_late_signature_and_attribution_follow_prepared_mask_with_error()
{
	let client = crate::test_helpers::policy_client();
	for metadata in [
		"signature",
		"groundingMetadata",
		"citationMetadata",
		"logprobsResult",
	] {
		for matches in [false, true] {
			let thought = metadata == "signature";
			let secret = if matches {
				"alice@example.com>"
			} else {
				"safe prose>"
			};
			let first = chunk(vec![candidate(0, vec![part(secret, thought)], None)]);
			let mut last = candidate(0, vec![], Some("STOP"));
			if thought {
				last["content"]["parts"] =
					json!([{"text":"","thought":false,"thoughtSignature":"late-opaque-secret"}]);
			} else {
				last[metadata] = json!({"source":"late-opaque-secret"});
			}
			let values = vec![first, chunk(vec![last])];
			let (input, release) = gated(wire(&values[..1]), tail(&values[1..]));
			let log = GuardrailLog::default();
			let seen = Arc::new(Mutex::new(vec![]));
			let response = run(
				&client,
				vec![rule("mask", "email")],
				input,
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
				if matches {
					"<EMAIL_ADDRESS>"
				} else {
					"safe prose"
				},
				thought,
				&mut bytes,
			)
			.await;
			release.send(()).unwrap();
			bytes.extend_from_slice(&body.collect().await.unwrap().to_bytes());
			let bytes = Bytes::from(bytes);
			if matches {
				assert_eq!(error(&bytes, 500)["message"], "Response inspection failed");
				assert!(!String::from_utf8_lossy(&bytes).contains("late-opaque-secret"));
				assert!(!String::from_utf8_lossy(&bytes).contains("alice@"));
				assert_eq!(actions(&log), [GuardrailAction::Mask]);
				assert_eq!(*errors.0.lock().unwrap(), ["error", "error_frame", "drop"]);
			} else {
				assert_eq!(bytes, wire(&values));
				assert_eq!(actions(&log), [GuardrailAction::Allow]);
				assert_eq!(*errors.0.lock().unwrap(), ["drop"]);
			}
			assert_eq!(
				seen.lock().unwrap().as_slice(),
				std::slice::from_ref(&actions(&log))
			);
		}
	}
}

#[tokio::test]
async fn streaming_generate_content_earlier_mask_waits_for_future_immutable_candidate() {
	let client = crate::test_helpers::policy_client();
	let before = vec![
		chunk(vec![candidate(
			0,
			vec![part("123-45-6789>", false)],
			Some("STOP"),
		)]),
		chunk(vec![candidate(
			1,
			vec![part("alice@example.com>", false)],
			Some("STOP"),
		)]),
	];
	let after = vec![chunk(vec![candidate(
		2,
		vec![json!({"text":"123-45-6789","thought":true,"thoughtSignature":"opaque"})],
		Some("STOP"),
	)])];
	let mut first = rule("mask", "ssn");
	first.rejection.body = Bytes::from_static(b"earlier immutable rejection");
	let guards = vec![first, rule("reject", "email")];
	let (input, release) = gated(wire(&before), tail(&after));
	let log = GuardrailLog::default();
	let response = run(
		&client,
		guards,
		input,
		B,
		log.clone(),
		Arc::new(Mutex::new(vec![])),
	)
	.await;
	let mut body = response.into_body();
	let mut bytes = vec![];
	read_until(&mut body, "<SSN>", false, &mut bytes).await;
	assert!(
		tokio::time::timeout(Duration::from_millis(25), async {
			while let Some(frame) = body.frame().await {
				bytes.extend_from_slice(&frame.unwrap().into_data().unwrap());
			}
		})
		.await
		.is_err()
	);
	assert!(
		parsed(&Bytes::copy_from_slice(&bytes))
			.iter()
			.all(|v| v.get("error").is_none())
	);
	release.send(()).unwrap();
	bytes.extend_from_slice(&body.collect().await.unwrap().to_bytes());
	assert_eq!(
		error(&Bytes::from(bytes), 400)["message"],
		"earlier immutable rejection"
	);
	assert_eq!(actions(&log), [GuardrailAction::Reject]);
}

#[tokio::test]
async fn streaming_generate_content_cancel_and_invalid_tail_preserve_only_factual_outcomes() {
	let client = crate::test_helpers::policy_client();
	for prepared in [false, true] {
		let secret = if prepared {
			"alice@example.com>"
		} else {
			"alice@"
		};
		let source = crate::http::RawBody::from_stream(
			futures_util::stream::iter([Ok::<_, std::io::Error>(wire(&[chunk(vec![candidate(
				0,
				vec![part(secret, false)],
				None,
			)])]))])
			.chain(futures_util::stream::pending()),
		);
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
		let mut body = response.into_body();
		let mut bytes = vec![];
		if prepared {
			read_until(&mut body, "<EMAIL_ADDRESS>", false, &mut bytes).await;
		} else {
			assert!(
				tokio::time::timeout(Duration::from_millis(25), async {
					while let Some(frame) = body.frame().await {
						bytes.extend_from_slice(&frame.unwrap().into_data().unwrap());
					}
				})
				.await
				.is_err()
			);
			assert_eq!(text(&Bytes::copy_from_slice(&bytes), 0, false), "");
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
	for kind in ["missing_finish", "malformed", "overflow", "bad_role"] {
		let first = chunk(vec![candidate(0, vec![part("safe prose>", false)], None)]);
		let mut last = chunk(vec![candidate(0, vec![], Some("STOP"))]);
		match kind {
			"missing_finish" => last["candidates"][0]
				.as_object_mut()
				.unwrap()
				.remove("finishReason"),
			"overflow" => {
				last["usageMetadata"] = json!({"promptTokenCount":u64::MAX,"candidatesTokenCount":1});
				None
			},
			"bad_role" => {
				last["candidates"][0]["content"]["role"] = json!("user");
				None
			},
			_ => None,
		};
		let after = if kind == "malformed" {
			Bytes::from_static(b"data: {bad\n\n")
		} else {
			tail(&[last])
		};
		let (input, release) = gated(wire(&[first]), after);
		let log = GuardrailLog::default();
		let response = run(
			&client,
			vec![rule("audit", "email")],
			input,
			B,
			log.clone(),
			Arc::new(Mutex::new(vec![])),
		)
		.await;
		let errors = response.extensions().get::<Errors>().unwrap().clone();
		let mut body = response.into_body();
		let mut bytes = vec![];
		read_until(&mut body, "safe prose", false, &mut bytes).await;
		release.send(()).unwrap();
		bytes.extend_from_slice(&body.collect().await.unwrap().to_bytes());
		error(&Bytes::from(bytes), 500);
		assert!(actions(&log).is_empty());
		assert_eq!(*errors.0.lock().unwrap(), ["error", "error_frame", "drop"]);
	}
}

#[tokio::test]
async fn streaming_generate_content_within_event_boundaries_release_prior_run_before_next_run_budget()
 {
	let client = crate::test_helpers::policy_client();
	// Each unresolved local-part occupies source and scanner storage. Keeping both
	// unresolved needs about 3200 bytes; finishing A leaves its 800-byte output plus
	// B's 1600-byte source/scanner storage, below the 3072-byte budget. The original
	// JSON event also fits its separate wire budget.
	let a = "a".repeat(800);
	let b = "b".repeat(800);
	for boundary in [
		json!({"functionCall":{"name":"opaque","args":{}}}),
		part("safe thought!", true),
	] {
		let together = vec![chunk(vec![candidate(
			0,
			vec![part(&a, false), boundary.clone(), part(&b, false)],
			Some("STOP"),
		)])];
		let separate = [
			chunk(vec![candidate(0, vec![part(&a, false)], None)]),
			chunk(vec![candidate(0, vec![boundary], None)]),
			chunk(vec![candidate(0, vec![part(&b, false)], Some("STOP"))]),
		];
		let budget = 3072;
		assert!(wire(&together).len() < budget);
		let (joined, joined_actions) = output(
			&client,
			vec![rule("mask", "email")],
			vec![wire(&together)],
			budget,
		)
		.await;
		let (split, split_actions) = output(
			&client,
			vec![rule("mask", "email")],
			separate
				.iter()
				.map(|value| tail(std::slice::from_ref(value)))
				.collect(),
			budget,
		)
		.await;
		assert!(parsed(&joined).iter().all(|v| v.get("error").is_none()));
		assert_eq!(joined, wire(&together));
		assert_eq!(text(&joined, 0, false), format!("{a}{b}"));
		assert_eq!(text(&split, 0, false), text(&joined, 0, false));
		assert_eq!(joined_actions, [GuardrailAction::Allow]);
		assert_eq!(split_actions, joined_actions);
	}
}
