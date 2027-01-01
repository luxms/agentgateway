//! Authored native GenerateContent runs are checked against the complete guard evaluator.
use std::sync::{Arc, Mutex};

use agent_llm::types::generate_content;
use futures_util::StreamExt;
use wiremock::matchers::method;
use wiremock::{Mock, MockServer, ResponseTemplate};

use super::buffered_messages_tests::{bytewise, input};
use super::buffered_responses_tests::{actions, rule};
use super::*;
use crate::llm::policy::{
	Policy, ResponseGuard, StreamingResponseGuardPlan, buffered_generate_content,
};
use crate::proxy::httpproxy::PolicyClient;
use crate::store::LLMResponsePolicies;
use crate::telemetry::log::GuardrailLog;
use crate::telemetry::metrics::GuardrailAction;

pub(super) const B: usize = 65_536;
pub(super) fn part(text: &str, thought: bool) -> Value {
	if thought {
		json!({"text":text,"thought":true})
	} else {
		json!({"text":text})
	}
}
pub(super) fn candidate(index: u32, parts: Vec<Value>, finish: Option<&str>) -> Value {
	let mut value = json!({"index":index,"content":{"role":"model","parts":parts}});
	if let Some(finish) = finish {
		value["finishReason"] = json!(finish);
	}
	value
}
pub(super) fn chunk(candidates: Vec<Value>) -> Value {
	json!({"responseId":"gen-test","modelVersion":"gemini-served","candidates":candidates})
}
pub(super) fn canonical(parts: Vec<Value>) -> Value {
	let mut value = chunk(vec![candidate(0, parts, Some("STOP"))]);
	value["usageMetadata"] =
		json!({"promptTokenCount":2,"candidatesTokenCount":5,"totalTokenCount":7});
	value
}
pub(super) fn transcript(
	text: &str,
	cut: usize,
	thought: bool,
	same_chunk: bool,
) -> (Vec<Value>, Value) {
	let fragments = vec![part(&text[..cut], thought), part(&text[cut..], thought)];
	let mut events = if same_chunk {
		vec![chunk(vec![candidate(0, fragments, Some("STOP"))])]
	} else {
		vec![
			chunk(vec![candidate(0, vec![fragments[0].clone()], None)]),
			chunk(vec![candidate(0, vec![fragments[1].clone()], Some("STOP"))]),
		]
	};
	events.push(
		json!({"usageMetadata":{"promptTokenCount":2,"candidatesTokenCount":5,"totalTokenCount":7}}),
	);
	(events, canonical(vec![part(text, thought)]))
}
pub(super) fn wire(events: &[Value]) -> Bytes {
	let mut value = String::from("\u{feff}: keep envelope\r\n\r\n");
	for event in events {
		value.push_str(&format!("data: {event}\r\n\r\n"));
	}
	Bytes::from(value)
}
pub(super) fn parsed(bytes: &Bytes) -> Vec<Value> {
	std::str::from_utf8(bytes)
		.unwrap()
		.lines()
		.filter_map(|line| line.strip_prefix("data: "))
		.map(|line| serde_json::from_str(line).unwrap())
		.collect()
}
pub(super) fn text(bytes: &Bytes, index: u64, thought: bool) -> String {
	parsed(bytes)
		.iter()
		.flat_map(|event| event["candidates"].as_array().into_iter().flatten())
		.filter(|c| c["index"].as_u64().unwrap_or(0) == index)
		.flat_map(|c| c["content"]["parts"].as_array().into_iter().flatten())
		.filter(|p| p["thought"].as_bool().unwrap_or(false) == thought)
		.filter_map(|p| p["text"].as_str())
		.collect()
}
pub(super) async fn collect(
	parts: Vec<Bytes>,
	limit: usize,
) -> Result<buffered_generate_content::BufferedGenerateContent, crate::http::Error> {
	buffered_generate_content::collect(&mut input(parts), limit).await
}
pub(super) async fn oracle(
	guards: &[ResponseGuard],
	value: Value,
) -> (Value, Vec<GuardrailAction>, Option<u16>) {
	let guards = guards.to_vec();
	let mut response: generate_content::Response = serde_json::from_value(value).unwrap();
	let log = GuardrailLog::default();
	let context = crate::cel::LLMContext::from_llm_info(
		agent_llm::LLMInfo::new(
			llm_request_with_tokens(Some(2)),
			response.to_llm_response(Default::default()),
		),
		None,
	);
	let rejection = Policy::apply_response_prompt_guard(
		&crate::test_helpers::policy_client(),
		&mut response,
		&HeaderMap::new(),
		&guards,
		None,
		&context,
		Some(&log),
		Some(B),
		None,
	)
	.await
	.unwrap();
	(
		serde_json::to_value(response.0).unwrap(),
		actions(&log),
		rejection.map(|r| r.status().as_u16()),
	)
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
pub(super) async fn run(
	client: &PolicyClient,
	guards: Vec<ResponseGuard>,
	source: crate::http::RawBody,
	limit: usize,
	log: GuardrailLog,
	seen: Arc<Mutex<Vec<Vec<GuardrailAction>>>>,
) -> Result<Response, AIError> {
	let mut response = ::http::Response::builder()
		.header(::http::header::CONTENT_TYPE, "text/event-stream")
		.body(Body::new(source).with_drop_guard(Owner {
			log: log.clone(),
			seen,
		}))
		.unwrap();
	response
		.extensions_mut()
		.insert(crate::http::BufferLimit::new(limit));
	let mut request = llm_request_with_tokens(Some(2));
	request.input_format = InputFormat::GenerateContent;
	request.request_model = "gemini-test".into();
	custom_provider(custom::ProviderFormat::GenerateContent)
		.process_streaming(
			client.clone(),
			request,
			LLMResponsePolicies {
				prompt_guard: guards,
				streaming_prompt_guard: StreamingResponseGuardPlan::Buffered {
					deadline: tokio::time::Instant::now() + Duration::from_secs(5),
				},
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
}

#[tokio::test]
async fn buffered_generate_content_all_detectors_actions_and_parts_match_authored_run_oracle() {
	let client = crate::test_helpers::policy_client();
	for thought in [false, true] {
		for (builtin, secret) in [
			("email", "alice@example.com"),
			("ssn", "123-45-6789"),
			("caSin", "123-456-789"),
			("creditCard", "4111-1111-1111-1111"),
			("phoneNumber", "212-555-0100"),
		] {
			for action in ["mask", "reject", "audit"] {
				let guards = vec![rule(action, builtin)];
				let (expected, wanted, reject) =
					oracle(&guards, canonical(vec![part(secret, thought)])).await;
				for cut in 0..=secret.len() {
					let (events, _) = transcript(secret, cut, thought, cut % 2 == 0);
					let source = wire(&events);
					let log = GuardrailLog::default();
					let seen = Arc::new(Mutex::new(vec![]));
					let response = run(
						&client,
						guards.clone(),
						input(if cut % 2 == 0 {
							vec![source.clone()]
						} else {
							bytewise(&source)
						}),
						B,
						log.clone(),
						seen.clone(),
					)
					.await
					.unwrap();
					if reject.is_some() {
						assert_eq!(response.status(), 451);
						assert_eq!(
							response
								.into_body()
								.collect()
								.await
								.unwrap()
								.to_bytes()
								.as_ref(),
							b"native blocked"
						);
					} else {
						let bytes = response.into_body().collect().await.unwrap().to_bytes();
						let got = collect(vec![bytes.clone()], B).await.unwrap();
						assert_eq!(
							serde_json::to_value(got.response.0).unwrap(),
							expected,
							"{builtin}/{action}/{thought}/{cut}"
						);
						if action == "audit" {
							assert_eq!(bytes, source);
						} else {
							assert!(!String::from_utf8_lossy(&bytes).contains(secret));
						}
					}
					assert_eq!(actions(&log), wanted);
					assert_eq!(
						seen.lock().unwrap().as_slice(),
						std::slice::from_ref(&wanted)
					);
				}
			}
		}
	}
}

#[tokio::test]
async fn buffered_generate_content_unicode_every_transport_cut_and_ordered_masks() {
	let client = crate::test_helpers::policy_client();
	let (events, expected) = transcript("Привет 😀 safe", 13, false, false);
	let source = wire(&events);
	let expected: generate_content::Response = serde_json::from_value(expected).unwrap();
	for cut in 0..=source.len() {
		let got = collect(vec![source.slice(..cut), source.slice(cut..)], B)
			.await
			.unwrap();
		assert_eq!(
			serde_json::to_value(&got.response.0).unwrap(),
			serde_json::to_value(&expected.0).unwrap()
		);
		assert_eq!(got.replay().unwrap().bytes, source);
	}
	for rules in [["ssn", "email"], ["email", "ssn"]] {
		let guards = vec![
			rule("mask", rules[0]),
			rule("mask", rules[1]),
			rule("audit", "email"),
		];
		let (events, canonical) = transcript("123456789@example.com", 9, false, false);
		let (expected, wanted, _) = oracle(&guards, canonical).await;
		let log = GuardrailLog::default();
		let response = run(
			&client,
			guards,
			input(bytewise(&wire(&events))),
			B,
			log.clone(),
			Arc::new(Mutex::new(vec![])),
		)
		.await
		.unwrap();
		let bytes = response.into_body().collect().await.unwrap().to_bytes();
		let got = collect(vec![bytes], B).await.unwrap();
		assert_eq!(serde_json::to_value(got.response.0).unwrap(), expected);
		assert_eq!(actions(&log), wanted);
	}
}

#[tokio::test]
async fn buffered_generate_content_candidate_identity_is_not_array_position_and_omission_is_zero() {
	let client = crate::test_helpers::policy_client();
	for same_candidate in [false, true] {
		let mut zero = candidate(0, vec![part("alice@", false)], None);
		zero.as_object_mut().unwrap().remove("index");
		let events = vec![
			chunk(vec![candidate(7, vec![part("safe ", false)], None), zero]),
			chunk(vec![
				candidate(
					0,
					vec![part(
						if same_candidate {
							"example.com"
						} else {
							"safe"
						},
						false,
					)],
					Some("STOP"),
				),
				candidate(
					7,
					vec![part(
						if same_candidate {
							"more"
						} else {
							"example.com"
						},
						false,
					)],
					Some("STOP"),
				),
			]),
		];
		let log = GuardrailLog::default();
		let source = wire(&events);
		let response = run(
			&client,
			vec![rule("mask", "email")],
			input(bytewise(&source)),
			B,
			log.clone(),
			Arc::new(Mutex::new(vec![])),
		)
		.await
		.unwrap();
		let output = response.into_body().collect().await.unwrap().to_bytes();
		assert_eq!(
			text(&output, 0, false),
			if same_candidate {
				"<EMAIL_ADDRESS>"
			} else {
				"alice@safe"
			}
		);
		assert_eq!(
			text(&output, 7, false),
			if same_candidate {
				"safe more"
			} else {
				"safe example.com"
			}
		);
		assert_eq!(
			actions(&log),
			[if same_candidate {
				GuardrailAction::Mask
			} else {
				GuardrailAction::Allow
			}]
		);
		let emitted = parsed(&output);
		assert_eq!(emitted[0]["candidates"][0]["index"], 7);
		assert!(emitted[0]["candidates"][1].get("index").is_none());
	}
	// Proto-default empty/omitted role does not split text or erase a bound model role.
	let mut omitted = candidate(0, vec![part("safe ", false)], None);
	omitted["content"].as_object_mut().unwrap().remove("role");
	let mut blank = candidate(0, vec![part("suffix", false)], Some("STOP"));
	blank["content"]["role"] = json!("");
	let roles = wire(&[
		chunk(vec![omitted]),
		chunk(vec![candidate(0, vec![part("model ", false)], None)]),
		chunk(vec![blank]),
	]);
	let assembled = collect(bytewise(&roles), B).await.unwrap();
	let value = serde_json::to_value(&assembled.response.0).unwrap();
	assert_eq!(value["candidates"][0]["content"]["role"], "model");
	assert_eq!(
		value["candidates"][0]["content"]["parts"][0]["text"],
		"safe model suffix"
	);
	assert_eq!(assembled.replay().unwrap().bytes, roles);
	let mut null_zero = candidate(0, vec![part("null zero", false)], Some("STOP"));
	null_zero["index"] = Value::Null;
	let null_wire = wire(&[chunk(vec![
		null_zero.clone(),
		candidate(7, vec![part("seven", false)], Some("STOP")),
	])]);
	let null_result = collect(bytewise(&null_wire), B).await.unwrap();
	let null_canonical = serde_json::to_value(&null_result.response.0).unwrap();
	assert_eq!(null_canonical["candidates"][0]["index"], 0);
	assert_eq!(
		null_canonical["candidates"][0]["content"]["parts"][0]["text"],
		"null zero"
	);
	assert_eq!(null_result.replay().unwrap().bytes, null_wire);
	let null_duplicate = chunk(vec![
		null_zero,
		candidate(0, vec![part("duplicate", false)], Some("STOP")),
	]);
	assert!(collect(vec![wire(&[null_duplicate])], B).await.is_err());
	let duplicate = chunk(vec![
		candidate(0, vec![part("safe", false)], Some("STOP")),
		json!({"content":{"parts":[{"text":"secret"}]},"finishReason":"STOP"}),
	]);
	assert!(collect(vec![wire(&[duplicate])], B).await.is_err());
}

#[tokio::test]
async fn buffered_generate_content_thought_and_opaque_boundaries_prevent_false_cross_run_matches() {
	let client = crate::test_helpers::policy_client();
	for opaque in [false, true] {
		let mut parts = vec![part("alice@", !opaque)];
		if opaque {
			parts.push(json!({"functionCall":{"name":"lookup","args":{"email":"tool@example.com"}}}));
		}
		parts.push(part("example.com", false));
		let source = wire(&[chunk(vec![candidate(0, parts, Some("STOP"))])]);
		let log = GuardrailLog::default();
		let response = run(
			&client,
			vec![rule("mask", "email")],
			input(bytewise(&source)),
			B,
			log.clone(),
			Arc::new(Mutex::new(vec![])),
		)
		.await
		.unwrap();
		assert_eq!(
			response.into_body().collect().await.unwrap().to_bytes(),
			source
		);
		assert_eq!(actions(&log), [GuardrailAction::Allow]);
	}
}

#[tokio::test]
async fn buffered_generate_content_signature_does_not_split_semantic_match_and_raw_parts_remain() {
	let client = crate::test_helpers::policy_client();
	for thought in [false, true] {
		for mode in [
			"signed_first",
			"signed_suffix",
			"late_empty",
			"late_empty_opposite",
			"late_empty_omitted",
		] {
			for together in [false, true] {
				let mut first = part("alice@", thought);
				let mut second = part("example.com", thought);
				if mode == "signed_first" {
					first["thoughtSignature"] = json!("first-opaque");
				}
				if mode == "signed_suffix" {
					second["thoughtSignature"] = json!("suffix-opaque");
				}
				let mut fragments = vec![first, second];
				if mode.starts_with("late_empty") {
					let mut empty = part("", thought);
					if mode == "late_empty_opposite" {
						empty["thought"] = json!(!thought);
					}
					if mode == "late_empty_omitted" {
						empty.as_object_mut().unwrap().remove("thought");
					}
					empty["thoughtSignature"] = json!("late-opaque");
					fragments.push(empty);
				}
				let mut events = if together {
					vec![chunk(vec![candidate(0, fragments, Some("STOP"))])]
				} else {
					fragments
						.into_iter()
						.map(|part| chunk(vec![candidate(0, vec![part], None)]))
						.collect::<Vec<_>>()
				};
				if !together {
					events.last_mut().unwrap()["candidates"][0]["finishReason"] = json!("STOP");
				}
				let source = wire(&events);
				for action in ["audit", "mask"] {
					let log = GuardrailLog::default();
					let response = run(
						&client,
						vec![rule(action, "email")],
						input(bytewise(&source)),
						B,
						log.clone(),
						Arc::new(Mutex::new(vec![])),
					)
					.await
					.unwrap();
					if action == "audit" {
						assert_eq!(
							response.into_body().collect().await.unwrap().to_bytes(),
							source
						);
						assert_eq!(actions(&log), [GuardrailAction::Audit]);
					} else {
						assert_eq!(response.status(), 451);
						assert_eq!(
							response
								.into_body()
								.collect()
								.await
								.unwrap()
								.to_bytes()
								.as_ref(),
							b"native blocked"
						);
						assert_eq!(actions(&log), [GuardrailAction::Reject]);
					}
				}
			}
		}
	}
}

#[tokio::test]
async fn buffered_generate_content_grounding_and_signed_nonmatch_leave_other_candidate_mutable() {
	let client = crate::test_helpers::policy_client();
	for field in ["groundingMetadata", "citationMetadata", "logprobsResult"] {
		for matches in [false, true] {
			let mut immutable = candidate(
				0,
				vec![part(
					if matches {
						"alice@example.com"
					} else {
						"immutable prose"
					},
					false,
				)],
				Some("STOP"),
			);
			immutable[field] = match field {
				"groundingMetadata" => {
					json!({"groundingSupports":[{"segment":{"text":"source","startIndex":0,"endIndex":6},"groundingChunkIndices":[0]}],"groundingChunks":[{"web":{"uri":"https://example.invalid","title":"source"}}]})
				},
				"citationMetadata" => {
					json!({"citationSources":[{"startIndex":0,"endIndex":6,"uri":"https://example.invalid"}]})
				},
				_ => json!({"chosenCandidates":[{"token":"source","logProbability":-1.0}]}),
			};
			let events = vec![chunk(vec![
				immutable.clone(),
				candidate(1, vec![part("bob@example.com", false)], Some("STOP")),
			])];
			let source = wire(&events);
			let log = GuardrailLog::default();
			let response = run(
				&client,
				vec![rule("mask", "email")],
				input(bytewise(&source)),
				B,
				log.clone(),
				Arc::new(Mutex::new(vec![])),
			)
			.await
			.unwrap();
			if matches {
				assert_eq!(response.status(), 451);
				assert_eq!(actions(&log), [GuardrailAction::Reject]);
			} else {
				let bytes = response.into_body().collect().await.unwrap().to_bytes();
				assert_eq!(parsed(&bytes)[0]["candidates"][0], immutable);
				assert_eq!(text(&bytes, 1, false), "<EMAIL_ADDRESS>");
				assert_eq!(actions(&log), [GuardrailAction::Mask]);
			}
		}
	}
}

#[tokio::test]
async fn buffered_generate_content_post_finish_content_usage_and_provider_outcomes_are_preserved() {
	for finish in ["STOP", "MAX_TOKENS", "SAFETY", "FUTURE_REASON"] {
		let events = vec![
			chunk(vec![candidate(0, vec![part("safe ", false)], Some(finish))]),
			json!({"candidates":[{"index":0,"content":{"parts":[{"text":"suffix"}]}}],"usageMetadata":{"promptTokenCount":9,"candidatesTokenCount":3,"totalTokenCount":12}}),
			json!({"usageMetadata":{"promptTokenCount":0,"candidatesTokenCount":5,"totalTokenCount":5}}),
		];
		let source = wire(&events);
		let got = collect(bytewise(&source), B).await.unwrap();
		let value = serde_json::to_value(&got.response.0).unwrap();
		assert_eq!(
			value["candidates"][0]["content"]["parts"][0]["text"],
			"safe suffix"
		);
		assert_eq!(value["candidates"][0]["finishReason"], finish);
		assert_eq!(value["usageMetadata"]["promptTokenCount"], 0);
		assert_eq!(value["usageMetadata"]["candidatesTokenCount"], 5);
		assert_eq!(got.replay().unwrap().bytes, source);
	}
	for media in [
		json!({"inlineData":{"mimeType":"image/png","data":"opaque"}}),
		json!({"fileData":{"mimeType":"image/png","fileUri":"gs://test-local/image"}}),
	] {
		let source = wire(&[chunk(vec![candidate(
			0,
			vec![part("safe", false), media, part("other", false)],
			Some("STOP"),
		)])]);
		assert_eq!(
			collect(vec![source.clone()], B)
				.await
				.unwrap()
				.replay()
				.unwrap()
				.bytes,
			source
		);
	}
	let source = wire(&[
		json!({"promptFeedback":{"blockReason":"SAFETY","safetyRatings":[{"category":"HARM_CATEGORY_DANGEROUS_CONTENT","probability":"HIGH"}]},"usageMetadata":{"promptTokenCount":2,"totalTokenCount":2}}),
	]);
	assert_eq!(
		collect(bytewise(&source), B)
			.await
			.unwrap()
			.replay()
			.unwrap()
			.bytes,
		source
	);
}

#[tokio::test]
async fn buffered_generate_content_invalid_identity_shapes_and_completion_never_log_allow() {
	let (base, _) = transcript("secret@example.com", 7, false, false);
	let mut cases = vec![
		vec![json!({})],
		vec![json!({"candidates":[]})],
		vec![json!({"error":{"code":500,"message":"provider private"}})],
	];
	for mutate in 0..13 {
		let mut events = base.clone();
		match mutate {
			0 => {
				events[1]["candidates"][0]
					.as_object_mut()
					.unwrap()
					.remove("finishReason");
			},
			1 => events[1]["candidates"][0]["finishReason"] = json!("FINISH_REASON_UNSPECIFIED"),
			2 => events[1]["responseId"] = json!("different"),
			3 => events[1]["modelVersion"] = json!("different"),
			4 => events[1]["candidates"][0]["content"]["role"] = json!("user"),
			5 => events[0]["candidates"][0]["index"] = json!(2147483648u64),
			6 => {
				events[0]["candidates"][0]["content"]["parts"][0]["functionCall"] =
					json!({"name":"hidden","args":{}})
			},
			7 => {
				events[0]["candidates"][0]["content"]["parts"][0] = json!({"inlineData":{"mimeType":"text/plain","data":"opaque"},"audioTranscription":{"text":"uninspected@example.com"}})
			},
			8 => events[2]["usageMetadata"]["promptTokenCount"] = json!(u64::MAX),
			9 => events[1]["candidates"][0]["finishReason"] = json!("CONTINUATION"),
			10 => events[1]["candidates"][0]["continuationToken"] = json!("opaque-token"),
			11 => events[1]["candidates"][0]["continuation_token"] = json!("opaque-token"),
			_ => {
				events[2]["usageMetadata"]["promptTokenCount"] = json!(0);
				events[2]["usageMetadata"]["candidatesTokenCount"] = json!(u64::MAX);
				events[2]["usageMetadata"]["thoughtsTokenCount"] = json!(1);
			},
		}
		cases.push(events);
	}
	let client = crate::test_helpers::policy_client();
	for (case, events) in cases.into_iter().enumerate() {
		let log = GuardrailLog::default();
		let seen = Arc::new(Mutex::new(vec![]));
		assert!(
			run(
				&client,
				vec![rule("audit", "email")],
				input(bytewise(&wire(&events))),
				B,
				log.clone(),
				seen.clone()
			)
			.await
			.is_err(),
			"invalid case {case}"
		);
		assert!(actions(&log).is_empty());
		assert_eq!(*seen.lock().unwrap(), [vec![]]);
	}
	for bytes in [
		Bytes::from_static(b"data: {\"candidates\":[],\"candidates\":[]}\n\n"),
		Bytes::from_static(b"data: [DONE]\n\n"),
	] {
		assert!(collect(vec![bytes], B).await.is_err());
	}
}

#[tokio::test]
async fn buffered_generate_content_webhook_mapping_is_atomic_and_never_invents_visible_text() {
	for mode in [
		"one_run",
		"multiple_runs",
		"thought_only",
		"tool_only",
		"signed",
	] {
		let parts = match mode {
			"one_run" => vec![part("alice@", false), part("example.com", false)],
			"multiple_runs" => vec![
				part("first", false),
				part("thought", true),
				part("second", false),
			],
			"thought_only" => vec![part("hidden@example.com", true)],
			"tool_only" => {
				vec![json!({"functionCall":{"name":"lookup","args":{"secret":"tool@example.com"}}})]
			},
			_ => vec![json!({"text":"alice@example.com","thoughtSignature":"opaque"})],
		};
		let source = wire(&[chunk(vec![candidate(0, parts, Some("STOP"))])]);
		let mut got = collect(vec![source.clone()], B).await.unwrap();
		let original = serde_json::to_value(&got.response.0).unwrap();
		let mut choices = got.guard_response().to_webhook_choices();
		if matches!(mode, "thought_only" | "tool_only") {
			assert_eq!(choices[0].message.content.as_str(), "");
		}
		got
			.guard_response()
			.set_webhook_choices(choices.clone())
			.unwrap();
		assert_eq!(serde_json::to_value(&got.response.0).unwrap(), original);
		choices[0].message.content = "<REMOTE>".into();
		let result = got.guard_response().set_webhook_choices(choices);
		if mode == "one_run" {
			result.unwrap();
			assert_eq!(text(&got.replay().unwrap().bytes, 0, false), "<REMOTE>");
		} else {
			assert!(result.is_err(), "{mode}");
			assert_eq!(serde_json::to_value(&got.response.0).unwrap(), original);
			assert_eq!(got.replay().unwrap().bytes, source);
		}
	}
	let server = MockServer::start().await;
	let next = MockServer::start().await;
	Mock::given(method("POST"))
		.respond_with(ResponseTemplate::new(200).set_body_json(
			json!({"action":{"body":{"choices":[{"message":{"role":"assistant","content":"<REMOTE>"}}]}}}),
		))
		.expect(1)
		.mount(&server)
		.await;
	Mock::given(method("POST"))
		.respond_with(ResponseTemplate::new(200).set_body_json(json!({"action":{}})))
		.expect(0)
		.mount(&next)
		.await;
	let guards = [&server, &next]
		.iter()
		.map(|server| {
			serde_json::from_value(
				json!({"webhook":{"target":{"host":server.address().to_string()},"failureMode":"failOpen"}}),
			)
			.unwrap()
		})
		.collect();
	let source = wire(&[chunk(vec![candidate(
		0,
		vec![json!({"text":"alice@example.com","thoughtSignature":"opaque"})],
		Some("STOP"),
	)])]);
	let log = GuardrailLog::default();
	assert!(
		run(
			&crate::test_helpers::policy_client(),
			guards,
			input(vec![source]),
			B,
			log.clone(),
			Arc::new(Mutex::new(vec![]))
		)
		.await
		.is_err()
	);
	assert!(actions(&log).is_empty());
}

#[tokio::test]
async fn buffered_generate_content_exact_wire_budget_true_eof_and_cancellation() {
	let (events, _) = transcript("safe", 2, false, false);
	let source = wire(&events);
	assert_eq!(
		collect(vec![source.clone()], source.len())
			.await
			.unwrap()
			.replay()
			.unwrap()
			.bytes,
		source
	);
	assert!(
		collect(vec![source.clone()], source.len() - 1)
			.await
			.is_err()
	);
	let client = crate::test_helpers::policy_client();
	let log = GuardrailLog::default();
	let seen = Arc::new(Mutex::new(vec![]));
	{
		let stream = futures_util::stream::iter([Ok::<_, std::io::Error>(source.clone())])
			.chain(futures_util::stream::pending());
		let future = run(
			&client,
			vec![rule("audit", "email")],
			crate::http::RawBody::from_stream(stream),
			B,
			log.clone(),
			seen.clone(),
		);
		tokio::pin!(future);
		assert!(
			tokio::time::timeout(Duration::from_millis(30), &mut future)
				.await
				.is_err()
		);
		assert!(seen.lock().unwrap().is_empty());
		assert!(actions(&log).is_empty());
	}
	assert_eq!(*seen.lock().unwrap(), [Vec::<GuardrailAction>::new()]);
	for late_error in [false, true] {
		let mut trailers = HeaderMap::new();
		trailers.insert("x-end", "yes".parse().unwrap());
		let mut frames = vec![
			Ok::<_, crate::http::Error>(http_body::Frame::data(source.clone())),
			Ok(http_body::Frame::trailers(trailers.clone())),
		];
		if late_error {
			frames.push(Err(crate::http::Error::new(std::io::Error::other(
				"late source error",
			))));
		}
		let mut body = crate::http::RawBody::new(http_body_util::StreamBody::new(
			futures_util::stream::iter(frames),
		));
		let result = buffered_generate_content::collect(&mut body, B).await;
		if late_error {
			assert!(result.is_err());
		} else {
			let replay = result.unwrap().replay().unwrap();
			assert_eq!(replay.bytes, source);
			assert_eq!(replay.trailers, Some(trailers));
		}
	}
}

#[tokio::test]
async fn buffered_generate_content_attribution_aliases_never_bypass_immutable_protection() {
	let client = crate::test_helpers::policy_client();
	for field in ["grounding_metadata", "citation_metadata", "logprobs_result"] {
		let mut candidate = candidate(0, vec![part("alice@example.com", false)], Some("STOP"));
		candidate[field] = json!({"copied_text":"alice@example.com"});
		let log = GuardrailLog::default();
		let result = run(
			&client,
			vec![rule("mask", "email")],
			input(vec![wire(&[chunk(vec![candidate])])]),
			B,
			log.clone(),
			Arc::new(Mutex::new(vec![])),
		)
		.await;
		match result {
			Ok(response) => {
				assert_eq!(
					response.status(),
					451,
					"alias {field} cannot retain copied originals after Mask"
				);
				assert_eq!(actions(&log), [GuardrailAction::Reject]);
			},
			Err(_) => assert!(actions(&log).is_empty()),
		}
	}
}

#[tokio::test]
async fn buffered_generate_content_remote_mutation_reaches_next_guard_and_preserves_opaque_parts() {
	let replacement = "masked \"value\"\\\n☃";
	let thought = part("private thought", true);
	let tool = json!({"functionCall":{"name":"lookup","args":{"email":"tool@example.com"}}});
	let source = wire(&[chunk(vec![candidate(
		0,
		vec![
			thought.clone(),
			part("alice@", false),
			part("example.com", false),
			tool.clone(),
		],
		Some("STOP"),
	)])]);
	let first = MockServer::start().await;
	let second = MockServer::start().await;
	Mock::given(method("POST"))
		.respond_with(
			ResponseTemplate::new(200).set_body_json(json!({"action":{"body":{
				"choices":[{"message":{"role":"assistant","content":replacement}}]
			}}})),
		)
		.expect(1)
		.mount(&first)
		.await;
	Mock::given(method("POST"))
		.respond_with(
			ResponseTemplate::new(200)
				.set_body_json(json!({"action":{"reason":"accepted transformed choice"}})),
		)
		.expect(1)
		.mount(&second)
		.await;
	let guards = [&first, &second]
		.iter()
		.map(|server| {
			serde_json::from_value(json!({"webhook":{"target":{"host":server.address().to_string()}}}))
				.unwrap()
		})
		.collect();
	let log = GuardrailLog::default();
	let seen = Arc::new(Mutex::new(vec![]));
	let response = run(
		&crate::test_helpers::policy_client(),
		guards,
		input(bytewise(&source)),
		B,
		log.clone(),
		seen.clone(),
	)
	.await
	.unwrap();
	assert_eq!(response.status(), 200);
	let output = response.into_body().collect().await.unwrap().to_bytes();
	assert_eq!(text(&output, 0, false), replacement);
	assert_eq!(text(&output, 0, true), "private thought");
	let values = parsed(&output);
	assert_eq!(
		values[0]["candidates"][0]["content"]["parts"],
		json!([
			thought, {"text":replacement}, {"text":""}, tool
		])
	);
	for (server, expected) in [(&first, "alice@example.com"), (&second, replacement)] {
		let requests = server.received_requests().await.unwrap();
		assert_eq!(requests.len(), 1);
		let body: Value = serde_json::from_slice(&requests[0].body).unwrap();
		assert_eq!(
			body["body"]["choices"],
			json!([{"message":{"role":"assistant","content":expected}}])
		);
	}
	assert_eq!(
		actions(&log),
		[GuardrailAction::Mask, GuardrailAction::Allow]
	);
	assert_eq!(
		*seen.lock().unwrap(),
		[vec![GuardrailAction::Mask, GuardrailAction::Allow]]
	);
}

#[tokio::test]
async fn buffered_generate_content_escaped_rewrite_checks_final_wire_budget_separately() {
	let (events, _) = transcript("a", 0, false, false);
	let source = wire(&events);
	let replacement = "\\\"\n".repeat(16);
	let limit = source.len();
	for output_limit in [limit, limit * 2] {
		let mut collected = collect(vec![source.clone()], output_limit).await.unwrap();
		let mut choices = collected.guard_response().to_webhook_choices();
		choices[0].message.content = replacement.clone().into();
		collected
			.guard_response()
			.set_webhook_choices(choices)
			.unwrap();
		let canonical = collected.guard_response().serialize().unwrap();
		assert!(
			canonical.len() <= limit,
			"fixture must fit canonical budget even at smaller limit"
		);
		let replay = collected.replay();
		if output_limit == limit {
			let error = replay
				.err()
				.expect("preserved wire overhead plus escaped replacement must exceed B");
			assert!(
				error.to_string().contains("replay exceeds output budget"),
				"{error}"
			);
		} else {
			let bytes = replay.unwrap().bytes;
			assert!(bytes.len() > limit && bytes.len() <= output_limit);
			assert_eq!(text(&bytes, 0, false), replacement);
			let values = parsed(&bytes);
			assert_eq!(
				values[0]["candidates"][0]["content"]["parts"][0]["text"],
				replacement
			);
			assert_eq!(
				values[1]["candidates"][0]["content"]["parts"][0]["text"],
				""
			);
			assert_eq!(values[2], events[2]);
		}
	}
}
