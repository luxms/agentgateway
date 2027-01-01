//! Independently authored Anthropic Messages transcripts and complete-response oracles.
use std::sync::{Arc, Mutex};

use agent_llm::types::messages;
use futures_util::StreamExt;
use wiremock::matchers::method;
use wiremock::{Mock, MockServer, ResponseTemplate};

use super::buffered_responses_tests::{actions, rule};
use super::*;
use crate::llm::policy::{Policy, ResponseGuard, StreamingResponseGuardPlan, buffered_messages};
use crate::proxy::httpproxy::PolicyClient;
use crate::store::LLMResponsePolicies;
use crate::telemetry::log::GuardrailLog;
use crate::telemetry::metrics::GuardrailAction;

pub(super) const B: usize = 65_536;
pub(super) fn message(content: Vec<Value>) -> Value {
	json!({"id":"msg_test","type":"message","role":"assistant","model":"test-model","content":content,"stop_reason":"end_turn","stop_sequence":null,"usage":{"input_tokens":2,"output_tokens":5},"vendor":{"kept":true}})
}
pub(super) fn block(kind: &str, text: &str) -> Value {
	json!({"type":kind,kind:text})
}
pub(super) fn transcript(kind: &str, text: &str, cut: usize, added: bool) -> (Vec<Value>, Value) {
	let canonical = message(vec![block(kind, text)]);
	let mut start = message(vec![]);
	start["stop_reason"] = Value::Null;
	start["usage"]["output_tokens"] = json!(0);
	let mut values = vec![
		json!({"type":"message_start","message":start}),
		json!({"type":"content_block_start","index":0,"content_block":block(kind,if added {&text[..cut]}else{""})}),
	];
	let parts = if added {
		vec![&text[cut..]]
	} else {
		vec![&text[..cut], &text[cut..]]
	};
	for text in parts {
		values.push(json!({"type":"content_block_delta","index":0,"delta":{"type":format!("{kind}_delta"),kind:text}}));
	}
	values.push(json!({"type":"content_block_stop","index":0}));
	values.push(json!({"type":"message_delta","delta":{"stop_reason":"end_turn","stop_sequence":null},"usage":{"output_tokens":5}}));
	values.push(json!({"type":"message_stop"}));
	(values, canonical)
}
pub(super) fn wire(values: &[Value], name: &str) -> Bytes {
	let mut bytes = String::from("\u{feff}: preserved\r\n\r\n");
	for value in values {
		if name == "typed" {
			bytes.push_str(&format!("event: {}\r\n", value["type"].as_str().unwrap()));
		} else if name == "generic" {
			bytes.push_str("event: event\r\n");
		}
		bytes.push_str(&format!("data: {value}\r\n\r\n"));
	}
	Bytes::from(bytes)
}
pub(super) fn input(parts: Vec<Bytes>) -> crate::http::RawBody {
	crate::http::RawBody::from_stream(futures_util::stream::iter(
		parts.into_iter().map(Ok::<_, std::io::Error>),
	))
}
pub(super) async fn collect(
	parts: Vec<Bytes>,
	limit: usize,
) -> Result<buffered_messages::BufferedMessages, crate::http::Error> {
	buffered_messages::collect(&mut input(parts), limit).await
}
pub(super) fn bytewise(bytes: &Bytes) -> Vec<Bytes> {
	(0..bytes.len()).map(|i| bytes.slice(i..i + 1)).collect()
}
pub(super) fn parsed(bytes: &Bytes) -> Vec<Value> {
	std::str::from_utf8(bytes)
		.unwrap()
		.lines()
		.filter_map(|line| line.strip_prefix("data: "))
		.map(|line| serde_json::from_str(line).unwrap())
		.collect()
}
pub(super) fn appended(bytes: &Bytes, kind: &str, index: u64) -> String {
	let mut text = String::new();
	for value in parsed(bytes) {
		if value["index"] != index {
			continue;
		}
		if value["type"] == "content_block_start" {
			text.push_str(value["content_block"][kind].as_str().unwrap_or(""));
		}
		if value["type"] == "content_block_delta" {
			text.push_str(value["delta"][kind].as_str().unwrap_or(""));
		}
	}
	text
}
pub(super) async fn oracle(
	guards: &[ResponseGuard],
	canonical: Value,
) -> (Value, Vec<GuardrailAction>, Option<u16>) {
	let guards = guards.to_vec();
	let mut response: messages::Response = serde_json::from_value(canonical).unwrap();
	let log = GuardrailLog::default();
	let context = crate::cel::LLMContext::from_llm_info(
		agent_llm::LLMInfo::new(
			llm_request_with_tokens(Some(2)),
			response.to_llm_response(Default::default()),
		),
		None,
	);
	let reject = Policy::apply_response_prompt_guard(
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
		serde_json::to_value(response).unwrap(),
		actions(&log),
		reject.map(|r| r.status().as_u16()),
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
	request.input_format = InputFormat::Messages;
	custom_provider(custom::ProviderFormat::Messages)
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
async fn buffered_messages_text_thinking_all_detectors_and_actions_match_complete_oracle() {
	let client = crate::test_helpers::policy_client();
	for kind in ["text", "thinking"] {
		for (name, text) in [
			("email", "alice@example.com"),
			("ssn", "123-45-6789"),
			("caSin", "123-456-789"),
			("creditCard", "4111-1111-1111-1111"),
			("phoneNumber", "212-555-0100"),
		] {
			for action in ["mask", "reject", "audit"] {
				let (values, canonical) = transcript(kind, text, text.len() / 2, false);
				let source = wire(&values, "typed");
				let guards = vec![rule(action, name), rule("audit", name)];
				let (expected, expected_actions, reject) = oracle(&guards, canonical).await;
				let log = GuardrailLog::default();
				let seen = Arc::new(Mutex::new(vec![]));
				let response = run(
					&client,
					guards,
					input(bytewise(&source)),
					B,
					log.clone(),
					seen.clone(),
				)
				.await
				.unwrap();
				assert_eq!(response.status().as_u16(), reject.unwrap_or(200));
				let bytes = response.into_body().collect().await.unwrap().to_bytes();
				assert_eq!(actions(&log), expected_actions);
				assert_eq!(*seen.lock().unwrap(), [expected_actions]);
				if reject.is_some() {
					assert_eq!(bytes.as_ref(), b"native blocked");
				} else {
					let actual = collect(vec![bytes.clone()], B).await.unwrap();
					assert_eq!(serde_json::to_value(actual.response).unwrap(), expected);
					if action == "audit" {
						assert_eq!(bytes, source);
					} else {
						assert!(!String::from_utf8_lossy(&bytes).contains(&text[..text.len() / 2]));
					}
				}
			}
		}
	}
}

#[tokio::test]
async fn buffered_messages_ordered_rules_added_prefix_and_actual_delta_boundaries() {
	let client = crate::test_helpers::policy_client();
	let text = "123456789@example.com";
	for kind in ["text", "thinking"] {
		for added in [false, true] {
			for cut in 0..=text.len() {
				let (values, canonical) = transcript(kind, text, cut, added);
				for order in [["ssn", "email"], ["email", "ssn"]] {
					let guards = order
						.iter()
						.map(|name| rule("mask", name))
						.collect::<Vec<_>>();
					let (expected, wanted, _) = oracle(&guards, canonical.clone()).await;
					let log = GuardrailLog::default();
					let response = run(
						&client,
						guards,
						input(vec![wire(&values, "generic")]),
						B,
						log.clone(),
						Arc::new(Mutex::new(vec![])),
					)
					.await
					.unwrap();
					let bytes = response.into_body().collect().await.unwrap().to_bytes();
					assert_eq!(
						appended(&bytes, kind, 0),
						expected["content"][0][kind].as_str().unwrap()
					);
					assert_eq!(actions(&log), wanted);
				}
			}
		}
	}
}

#[tokio::test]
async fn buffered_messages_every_transport_cut_preserves_canonical_and_exact_wire() {
	let (values, canonical) = transcript("text", "Привет 😀 safe", 13, true);
	let bytes = wire(&values, "typed");
	let expected: messages::Response = serde_json::from_value(canonical).unwrap();
	for cut in 0..=bytes.len() {
		let collected = collect(vec![bytes.slice(..cut), bytes.slice(cut..)], B)
			.await
			.unwrap();
		assert_eq!(
			serde_json::to_value(&collected.response).unwrap(),
			serde_json::to_value(&expected).unwrap()
		);
		assert_eq!(collected.replay().unwrap().bytes, bytes);
	}
}

#[tokio::test]
async fn buffered_messages_separate_blocks_do_not_create_email_matches_and_interleaved_indices_stay_bound()
 {
	let client = crate::test_helpers::policy_client();
	for same in [false, true] {
		let (mut values, _) = transcript("text", "", 0, false);
		values.truncate(1);
		values.extend([json!({"type":"content_block_start","index":1,"content_block":block("text","")}),json!({"type":"content_block_start","index":0,"content_block":block("text","")}),json!({"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"alice@"}}),json!({"type":"content_block_delta","index":if same {0}else{1},"delta":{"type":"text_delta","text":"example.com"}}),json!({"type":"content_block_stop","index":1}),json!({"type":"content_block_stop","index":0}),json!({"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":5}}),json!({"type":"message_stop"})]);
		let complete = message(vec![
			block("text", if same { "alice@example.com" } else { "alice@" }),
			block("text", if same { "" } else { "example.com" }),
		]);
		let guards = vec![rule("mask", "email")];
		let (expected, wanted, _) = oracle(&guards, complete).await;
		let log = GuardrailLog::default();
		let response = run(
			&client,
			guards,
			input(bytewise(&wire(&values, "typed"))),
			B,
			log.clone(),
			Arc::new(Mutex::new(vec![])),
		)
		.await
		.unwrap();
		let bytes = response.into_body().collect().await.unwrap().to_bytes();
		let actual = collect(vec![bytes], B).await.unwrap();
		assert_eq!(serde_json::to_value(actual.response).unwrap(), expected);
		assert_eq!(actions(&log), wanted);
	}
}

#[tokio::test]
async fn buffered_messages_invalid_lifecycle_never_releases_or_logs_success() {
	let client = crate::test_helpers::policy_client();
	let (base, _) = transcript("text", "secret@example.com", 7, false);
	let mut cases = Vec::new();
	let mut x = base.clone();
	x.pop();
	cases.push(x);
	let mut x = base.clone();
	x.remove(0);
	cases.push(x);
	let mut x = base.clone();
	x.insert(1, x[0].clone());
	cases.push(x);
	let mut x = base.clone();
	x[2]["index"] = json!(7);
	cases.push(x);
	let mut x = base.clone();
	x[2]["delta"] = json!({"type":"thinking_delta","thinking":"secret"});
	cases.push(x);
	let mut x = base.clone();
	x.insert(5, x[2].clone());
	cases.push(x);
	let mut x = base.clone();
	x.remove(4);
	cases.push(x);
	let mut x = base.clone();
	x.push(json!({"type":"ping"}));
	cases.push(x);
	let mut x = base.clone();
	x[4]["incomplete"] = json!(true);
	cases.push(x);
	let mut x = base.clone();
	x[5]["delta"]["stop_reason"] = Value::Null;
	cases.push(x);
	let mut x = base.clone();
	x[5]["delta"]["stop_details"] = json!({"resumption":{"token":"opaque"}});
	cases.push(x);
	let mut x = base.clone();
	x[1]["content_block"] = json!({"type":"future_block","text":"private"});
	cases.push(x);
	let mut x = base.clone();
	x[5] = json!({"type":"error","error":{"type":"overloaded_error","message":"private provider details"}});
	cases.push(x);
	for (case, values) in cases.into_iter().enumerate() {
		let log = GuardrailLog::default();
		let seen = Arc::new(Mutex::new(vec![]));
		let result = run(
			&client,
			vec![rule("audit", "email")],
			input(bytewise(&wire(&values, "typed"))),
			B,
			log.clone(),
			seen.clone(),
		)
		.await;
		assert!(result.is_err(), "invalid lifecycle {case}");
		assert!(actions(&log).is_empty());
		assert_eq!(*seen.lock().unwrap(), [Vec::<GuardrailAction>::new()]);
	}
}

#[tokio::test]
async fn buffered_messages_strict_json_event_names_and_input_output_budgets() {
	let (values, _) = transcript("text", "safe", 2, false);
	let source = wire(&values, "typed");
	let body = collect(vec![source.clone()], source.len()).await.unwrap();
	assert_eq!(body.replay().unwrap().bytes, source);
	assert!(
		collect(vec![source.clone()], source.len() - 1)
			.await
			.is_err()
	);
	for bytes in [
		Bytes::from_static(b"data: {\"type\":\"message_start\",\"type\":\"ping\"}\n\n"),
		Bytes::from(String::from_utf8(source.to_vec()).unwrap().replacen(
			"event: message_start",
			"event: message_stop",
			1,
		)),
	] {
		assert!(collect(vec![bytes], B).await.is_err());
	}
	let mut body = collect(vec![source.clone()], source.len()).await.unwrap();
	body
		.response
		.visit_text_mut(&mut |_, text| *text = "\\\"😀".repeat(source.len()));
	assert!(body.replay().is_err());
}

#[tokio::test]
async fn buffered_messages_sparse_raw_indices_preserve_wire_and_map_canonical_slots() {
	let (mut values, _) = transcript("text", "", 0, false);
	values.truncate(1);
	values.extend([
		json!({"type":"content_block_start","index":9,"content_block":block("text","second")}),
		json!({"type":"content_block_start","index":2,"content_block":block("text","first")}),
		json!({"type":"content_block_stop","index":9}),
		json!({"type":"content_block_stop","index":2}),
		json!({"type":"message_delta","delta":{"stop_reason":"pause_turn"},"usage":{"output_tokens":5}}),
		json!({"type":"message_stop"}),
	]);
	let source = wire(&values, "typed");
	let collected = collect(bytewise(&source), B).await.unwrap();
	assert_eq!(collected.response.content[0].text.as_deref(), Some("first"));
	assert_eq!(
		collected.response.content[1].text.as_deref(),
		Some("second")
	);
	assert_eq!(
		collected.response.stop_reason.as_deref(),
		Some("pause_turn")
	);
	assert_eq!(collected.replay().unwrap().bytes, source);
}

#[tokio::test]
async fn buffered_messages_known_and_late_signatures_and_citations_are_immutable() {
	let client = crate::test_helpers::policy_client();
	for signed in [false, true] {
		for late in [false, true] {
			let kind = if signed { "thinking" } else { "text" };
			let (mut values, _) = transcript(kind, "alice@example.com", 6, !late);
			if signed {
				if late {
					values.insert(4,json!({"type":"content_block_delta","index":0,"delta":{"type":"signature_delta","signature":"part-b"}}));
					values.insert(4,json!({"type":"content_block_delta","index":0,"delta":{"type":"signature_delta","signature":"part-a"}}));
				} else {
					values[1]["content_block"]["signature"] = json!("known-signature");
				}
			} else {
				let citation = json!({"type":"char_location","cited_text":"alice","document_index":0,"document_title":"source","start_char_index":0,"end_char_index":5});
				if late {
					values.insert(4,json!({"type":"content_block_delta","index":0,"delta":{"type":"citations_delta","citation":citation}}));
				} else {
					values[1]["content_block"]["citations"] = json!([citation]);
				}
			}
			let source = wire(&values, "typed");
			let collected = collect(bytewise(&source), B).await.unwrap();
			let canonical = serde_json::to_value(&collected.response).unwrap();
			if signed {
				assert_eq!(
					canonical["content"][0]["signature"],
					if late {
						"part-apart-b"
					} else {
						"known-signature"
					}
				);
			} else {
				assert_eq!(
					canonical["content"][0]["citations"]
						.as_array()
						.unwrap()
						.len(),
					1
				);
			}
			let log = GuardrailLog::default();
			let response = run(
				&client,
				vec![rule("audit", "email")],
				input(vec![source.clone()]),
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
			assert_eq!(actions(&log), [GuardrailAction::Audit]);
			let log = GuardrailLog::default();
			let result = run(
				&client,
				vec![rule("mask", "email")],
				input(vec![source]),
				B,
				log.clone(),
				Arc::new(Mutex::new(vec![])),
			)
			.await;
			let response = result.unwrap();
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

pub(super) fn opaque_transcript() -> Vec<Value> {
	let (mut values, _) = transcript("text", "", 0, false);
	values.truncate(1);
	values.extend([
		json!({"type":"content_block_start","index":0,"content_block":{"type":"tool_use","id":"tool1","name":"lookup","input":{}}}),
		json!({"type":"content_block_delta","index":0,"delta":{"type":"input_json_delta","partial_json":"{\"email\":\"tool@example.com\"}"}}),
		json!({"type":"content_block_stop","index":0}),
		json!({"type":"content_block_start","index":1,"content_block":{"type":"redacted_thinking","data":"opaque@example.com"}}),
		json!({"type":"content_block_stop","index":1}),
		json!({"type":"content_block_start","index":2,"content_block":block("text","")}),
		json!({"type":"content_block_delta","index":2,"delta":{"type":"text_delta","text":"alice@example.com"}}),
		json!({"type":"content_block_stop","index":2}),
		json!({"type":"message_delta","delta":{"stop_reason":"tool_use"},"usage":{"output_tokens":5}}),json!({"type":"message_stop"})]);
	values
}
#[tokio::test]
async fn buffered_messages_tool_and_redacted_payloads_are_preserved_messages_exclusions() {
	let values = opaque_transcript();
	let client = crate::test_helpers::policy_client();
	let log = GuardrailLog::default();
	let response = run(
		&client,
		vec![rule("mask", "email")],
		input(bytewise(&wire(&values, "typed"))),
		B,
		log.clone(),
		Arc::new(Mutex::new(vec![])),
	)
	.await
	.unwrap();
	let bytes = response.into_body().collect().await.unwrap().to_bytes();
	let actual = parsed(&bytes);
	assert_eq!(&actual[..6], &values[..6]);
	assert_eq!(appended(&bytes, "text", 2), "<EMAIL_ADDRESS>");
	assert_eq!(actions(&log), [GuardrailAction::Mask]);
	let collected = collect(vec![bytes], B).await.unwrap();
	let canonical = serde_json::to_value(collected.response).unwrap();
	assert_eq!(
		canonical["content"][0]["input"],
		json!({"email":"tool@example.com"})
	);
	assert_eq!(canonical["content"][1]["data"], "opaque@example.com");
}

#[tokio::test]
async fn buffered_messages_webhook_cannot_manufacture_text_in_opaque_blocks() {
	for injection in [false, true] {
		let server = MockServer::start().await;
		let next = MockServer::start().await;
		let replacement = json!({"action":{"body":{"choices":[
			{"message":{"role":"assistant","content":if injection {"manufactured"}else{""}}},
			{"message":{"role":"assistant","content":""}},
			{"message":{"role":"assistant","content":"<REMOTE>"}}
		]}}});
		Mock::given(method("POST"))
			.respond_with(ResponseTemplate::new(200).set_body_json(replacement))
			.expect(1)
			.mount(&server)
			.await;
		Mock::given(method("POST"))
			.respond_with(ResponseTemplate::new(200).set_body_json(json!({"action":{}})))
			.expect(if injection { 0 } else { 1 })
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
		let log = GuardrailLog::default();
		let result = run(
			&crate::test_helpers::policy_client(),
			guards,
			input(vec![wire(&opaque_transcript(), "typed")]),
			B,
			log.clone(),
			Arc::new(Mutex::new(vec![])),
		)
		.await;
		if injection {
			assert!(result.is_err());
			assert!(actions(&log).is_empty());
		} else {
			let bytes = result
				.unwrap()
				.into_body()
				.collect()
				.await
				.unwrap()
				.to_bytes();
			assert_eq!(appended(&bytes, "text", 2), "<REMOTE>");
			assert_eq!(
				actions(&log),
				[GuardrailAction::Mask, GuardrailAction::Allow]
			);
			let collected = collect(vec![bytes], B).await.unwrap();
			assert!(collected.response.content[0].text.is_none());
			assert!(collected.response.content[1].text.is_none());
		}
	}
}

#[tokio::test]
async fn buffered_messages_usage_is_cumulative_and_terminal_reasons_are_preserved() {
	for reason in [
		"end_turn",
		"max_tokens",
		"refusal",
		"pause_turn",
		"future_nonempty_reason",
	] {
		let (mut values, _) = transcript("text", "safe", 2, false);
		values[0]["message"]["usage"]["cache_creation"] =
			json!({"ephemeral_5m_input_tokens":3,"ephemeral_1h_input_tokens":4});
		values.insert(5,json!({"type":"message_delta","delta":{},"usage":{"input_tokens":9,"output_tokens":4,"cache_creation":{"ephemeral_5m_input_tokens":8}}}));
		values[6]["delta"]["stop_reason"] = json!(reason);
		values[6]["usage"]["input_tokens"] = json!(0);
		values.insert(
			7,
			json!({"type":"message_delta","delta":{},"usage":{"input_tokens":null,"output_tokens":null}}),
		);
		let source = wire(&values, "typed");
		let result = collect(bytewise(&source), B).await.unwrap();
		let canonical = serde_json::to_value(&result.response).unwrap();
		assert_eq!(canonical["usage"]["input_tokens"], 0);
		assert_eq!(canonical["usage"]["output_tokens"], 5);
		assert_eq!(
			canonical["usage"]["cache_creation"]["ephemeral_5m_input_tokens"],
			8
		);
		assert_eq!(
			canonical["usage"]["cache_creation"]["ephemeral_1h_input_tokens"],
			4
		);
		assert_eq!(canonical["stop_reason"], reason);
		assert_eq!(result.replay().unwrap().bytes, source);
	}
}

#[tokio::test]
async fn buffered_messages_cancellation_while_terminal_is_pending_retains_owner_without_verdict() {
	let (values, _) = transcript("text", "alice@example.com", 6, false);
	let prefix = wire(&values[..values.len() - 1], "typed");
	let source = crate::http::RawBody::from_stream(
		futures_util::stream::iter([Ok::<_, std::io::Error>(prefix)])
			.chain(futures_util::stream::pending()),
	);
	let log = GuardrailLog::default();
	let seen = Arc::new(Mutex::new(vec![]));
	let client = crate::test_helpers::policy_client();
	let mut future = Box::pin(run(
		&client,
		vec![rule("mask", "email")],
		source,
		B,
		log.clone(),
		seen.clone(),
	));
	assert!(
		tokio::time::timeout(Duration::from_millis(30), &mut future)
			.await
			.is_err()
	);
	assert!(seen.lock().unwrap().is_empty());
	assert!(actions(&log).is_empty());
	drop(future);
	assert_eq!(*seen.lock().unwrap(), [Vec::<GuardrailAction>::new()]);
}

#[tokio::test]
async fn buffered_messages_trailers_do_not_hide_late_data_or_source_errors() {
	use http_body::Frame;
	let (values, _) = transcript("text", "safe", 2, false);
	let bytes = wire(&values, "typed");
	let trailers = HeaderMap::from_iter([(
		::http::HeaderName::from_static("x-check"),
		::http::HeaderValue::from_static("ok"),
	)]);
	for late in 0..3 {
		let mut frames = vec![
			Ok(Frame::data(bytes.clone())),
			Ok(Frame::trailers(trailers.clone())),
		];
		match late {
			1 => frames.push(Ok(Frame::data(Bytes::new()))),
			2 => frames.push(Err(crate::http::Error::new(std::io::Error::other(
				"late upstream error",
			)))),
			_ => {},
		}
		let mut source = crate::http::RawBody::new(http_body_util::StreamBody::new(
			futures_util::stream::iter(frames),
		));
		let result = buffered_messages::collect(&mut source, B).await;
		if late == 0 {
			let replay = result.unwrap().replay().unwrap();
			assert_eq!(replay.bytes, bytes);
			assert_eq!(replay.trailers, Some(trailers.clone()));
		} else {
			assert!(result.is_err());
		}
	}
}

#[tokio::test]
async fn buffered_messages_empty_original_strings_keep_zero_width_semantics_and_allow_real_webhook_text()
 {
	let client = crate::test_helpers::policy_client();
	for kind in ["text", "thinking"] {
		let (values, canonical) = transcript(kind, "", 0, false);
		let source = wire(&values, "typed");
		let empty_rule: ResponseGuard =
			serde_json::from_value(json!({"regex":{"action":"mask","rules":[{"pattern":"^$"}]}}))
				.unwrap();
		let (_, wanted, _) = oracle(std::slice::from_ref(&empty_rule), canonical).await;
		assert_eq!(wanted, [GuardrailAction::Allow]);
		let log = GuardrailLog::default();
		let response = run(
			&client,
			vec![empty_rule],
			input(vec![source.clone()]),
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
		assert_eq!(actions(&log), wanted);
		let server = MockServer::start().await;
		Mock::given(method("POST"))
			.respond_with(ResponseTemplate::new(200).set_body_json(
				json!({"action":{"body":{"choices":[{"message":{"role":"assistant","content":"<REMOTE>"}}]}}}),
			))
			.expect(1)
			.mount(&server)
			.await;
		let remote: ResponseGuard =
			serde_json::from_value(json!({"webhook":{"target":{"host":server.address().to_string()}}}))
				.unwrap();
		let log = GuardrailLog::default();
		let result = run(
			&client,
			vec![remote],
			input(vec![source]),
			B,
			log.clone(),
			Arc::new(Mutex::new(vec![])),
		)
		.await;
		if kind == "text" {
			let bytes = result
				.unwrap()
				.into_body()
				.collect()
				.await
				.unwrap()
				.to_bytes();
			assert_eq!(appended(&bytes, "text", 0), "<REMOTE>");
			assert_eq!(parsed(&bytes)[1]["content_block"]["text"], "<REMOTE>");
			assert_eq!(actions(&log), [GuardrailAction::Mask]);
		} else {
			assert!(result.is_err());
			assert!(actions(&log).is_empty());
		}
	}
}

#[tokio::test]
async fn buffered_messages_tool_json_uses_strict_object_and_initial_payload_validation() {
	for case in 0..4 {
		let mut values = opaque_transcript();
		match case {
			0 => values[2]["delta"]["partial_json"] = json!("{\"email\":\"secret\",\"email\":\"safe\"}"),
			1 => values[2]["delta"]["partial_json"] = json!("[1,2]"),
			2 => values[2]["delta"]["partial_json"] = json!("{\"unfinished\":"),
			_ => values[1]["content_block"]["input"] = json!({"already":"populated"}),
		}
		assert!(
			collect(vec![wire(&values, "typed")], B).await.is_err(),
			"tool payload case {case}"
		);
	}
}

pub(super) async fn bedrock_messages_response(
	guards: Vec<ResponseGuard>,
	plan: StreamingResponseGuardPlan,
	log: GuardrailLog,
) -> Response {
	let provider = AIProvider::bedrock(bedrock::Provider {
		model_override: Some(strng::new("openai.gpt-oss-120b-1:0")),
		region: strng::new("us-east-1"),
		guardrail_identifier: None,
		guardrail_version: None,
		endpoint_preference: Default::default(),
	});
	let binary = fs::read(fixture_path("response/bedrock/basic.bin")).unwrap();
	let mut response = Response::new(Body::from(binary));
	response.headers_mut().insert(
		::http::header::CONTENT_TYPE,
		"application/vnd.amazon.eventstream".parse().unwrap(),
	);
	response
		.extensions_mut()
		.insert(crate::http::BufferLimit::new(B));
	provider
		.process_streaming(
			crate::test_helpers::policy_client(),
			LLMRequest {
				input_format: InputFormat::Messages,
				request_model: "input-model".into(),
				streaming: true,
				..Default::default()
			},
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
		.unwrap()
}

#[tokio::test]
async fn buffered_messages_bedrock_binary_conversion_passes_same_native_collector_and_guards() {
	let mut baseline = None;
	for protected in [false, true] {
		let log = GuardrailLog::default();
		let guards = if protected {
			vec![rule("audit", "email")]
		} else {
			vec![]
		};
		let plan = if protected {
			StreamingResponseGuardPlan::Buffered {
				deadline: tokio::time::Instant::now() + Duration::from_secs(5),
			}
		} else {
			StreamingResponseGuardPlan::Disabled
		};
		let response = bedrock_messages_response(guards.clone(), plan, log.clone()).await;
		let bytes = response.into_body().collect().await.unwrap().to_bytes();
		let start_id = parsed(&bytes)
			.into_iter()
			.find(|event| event["type"] == "message_start")
			.unwrap()["message"]["id"]
			.clone();
		assert!(start_id.as_str().is_some_and(|id| !id.is_empty()));
		let collected = collect(vec![bytes.clone()], B).await.unwrap();
		let canonical = serde_json::to_value(&collected.response).unwrap();
		assert_eq!(canonical["id"], start_id);
		assert_eq!(collected.replay().unwrap().bytes, bytes);
		if protected {
			let (mut expected, wanted, _) = oracle(&guards, baseline.clone().unwrap()).await;
			// Preserve the generated ID within each independent conversion.
			expected["id"] = start_id;
			assert_eq!(canonical, expected);
			assert_eq!(actions(&log), wanted);
		} else {
			baseline = Some(canonical);
		}
	}
}

#[tokio::test]
async fn buffered_messages_webhook_immutable_text_mutation_is_atomic_and_stops_next_guard() {
	for signed in [false, true] {
		let (mut values, _) = transcript("text", "alice@example.com", 6, false);
		if signed {
			values[1]["content_block"]["signature"] = json!("opaque-signature");
		} else {
			values[1]["content_block"]["citations"] = json!([{
				"type":"char_location", "cited_text":"alice", "document_index":0,
				"document_title":"source", "start_char_index":0, "end_char_index":5
			}]);
		}
		for value in &mut values {
			if value.get("index").is_some() {
				value["index"] = json!(1);
			}
		}
		values.insert(
			1,
			json!({"type":"content_block_start","index":0,
			"content_block":{"type":"text","text":"mutable@example.com"}}),
		);
		values.insert(2, json!({"type":"content_block_stop","index":0}));
		let source = wire(&values, "typed");
		let mut collected = collect(vec![source.clone()], B).await.unwrap();
		let original = serde_json::to_value(&collected.response).unwrap();
		let mut choices = collected.guard_response().to_webhook_choices();
		assert_eq!(choices[0].message.content.as_str(), "mutable@example.com");
		assert_eq!(choices[1].message.content.as_str(), "alice@example.com");
		choices[0].message.content = "<FIRST>".into();
		choices[1].message.content = "<REMOTE>".into();
		assert!(
			collected
				.guard_response()
				.set_webhook_choices(choices)
				.is_err()
		);
		assert_eq!(serde_json::to_value(&collected.response).unwrap(), original);
		assert_eq!(collected.replay().unwrap().bytes, source);

		let server = MockServer::start().await;
		let next = MockServer::start().await;
		Mock::given(method("POST"))
			.respond_with(
				ResponseTemplate::new(200).set_body_json(json!({"action":{"body":{
					"choices":[
						{"message":{"role":"assistant","content":"<FIRST>"}},
						{"message":{"role":"assistant","content":"<REMOTE>"}}
					]
				}}})),
			)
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
				serde_json::from_value(json!({"webhook":{
					"target":{"host":server.address().to_string()},"failureMode":"failOpen"
				}}))
				.unwrap()
			})
			.collect();
		let log = GuardrailLog::default();
		let seen = Arc::new(Mutex::new(vec![]));
		assert!(
			run(
				&crate::test_helpers::policy_client(),
				guards,
				input(vec![source]),
				B,
				log.clone(),
				seen.clone()
			)
			.await
			.is_err()
		);
		assert!(actions(&log).is_empty());
		assert_eq!(*seen.lock().unwrap(), [Vec::<GuardrailAction>::new()]);
	}
}

#[tokio::test]
async fn buffered_messages_webhook_signed_thinking_empty_view_preserves_remote_reject_verdict() {
	// The webhook receives an empty positional choice for thinking; this proves
	// transport verdict handling, not remote inspection of that hidden content.
	let (mut values, _) = transcript("thinking", "alice@example.com", 6, false);
	values[1]["content_block"]["signature"] = json!("opaque-signature");
	let server = MockServer::start().await;
	Mock::given(method("POST"))
		.respond_with(ResponseTemplate::new(200).set_body_json(json!({"action":{
			"status_code":451,"body":"remote signed-view refusal","reason":"policy decision"
		}})))
		.expect(1)
		.mount(&server)
		.await;
	let guard = serde_json::from_value(json!({"webhook":{
		"target":{"host":server.address().to_string()}
	}}))
	.unwrap();
	let log = GuardrailLog::default();
	let response = run(
		&crate::test_helpers::policy_client(),
		vec![guard],
		input(vec![wire(&values, "typed")]),
		B,
		log.clone(),
		Arc::new(Mutex::new(vec![])),
	)
	.await
	.unwrap();
	assert_eq!(response.status(), 451);
	assert_eq!(
		response
			.into_body()
			.collect()
			.await
			.unwrap()
			.to_bytes()
			.as_ref(),
		b"remote signed-view refusal"
	);
	assert_eq!(actions(&log), [GuardrailAction::Reject]);
	let requests = server.received_requests().await.unwrap();
	assert_eq!(requests.len(), 1);
	let request: Value = serde_json::from_slice(&requests[0].body).unwrap();
	assert_eq!(
		request["body"]["choices"],
		json!([{"message":{"role":"assistant","content":""}}])
	);
	assert!(!String::from_utf8_lossy(&requests[0].body).contains("alice@"));
}

#[tokio::test]
async fn buffered_messages_nonmatching_immutable_block_allows_unrelated_text_mask() {
	let client = crate::test_helpers::policy_client();
	for signed in [false, true] {
		let kind = if signed { "thinking" } else { "text" };
		let (mut values, _) = transcript(kind, "immutable prose", 9, true);
		if signed {
			values[1]["content_block"]["signature"] = json!("opaque-signature");
		} else {
			values[1]["content_block"]["citations"] = json!([{
				"type":"char_location", "cited_text":"immutable", "document_index":0,
				"document_title":"source", "start_char_index":0, "end_char_index":9
			}]);
		}
		let end = values
			.iter()
			.position(|value| value["type"] == "message_delta")
			.unwrap();
		values.splice(end..end, [
			json!({"type":"content_block_start","index":4,"content_block":{"type":"text","text":"alice@"}}),
			json!({"type":"content_block_delta","index":4,"delta":{"type":"text_delta","text":"example.com"}}),
			json!({"type":"content_block_stop","index":4}),
		]);
		let source = wire(&values, "typed");
		let original = collect(vec![source.clone()], B).await.unwrap();
		let immutable = serde_json::to_value(&original.response).unwrap()["content"][0].clone();
		let immutable_events: Vec<_> = values
			.iter()
			.filter(|value| value["index"] == 0)
			.cloned()
			.collect();
		let log = GuardrailLog::default();
		let seen = Arc::new(Mutex::new(vec![]));
		let response = run(
			&client,
			vec![rule("mask", "email")],
			input(bytewise(&source)),
			B,
			log.clone(),
			seen.clone(),
		)
		.await
		.unwrap();
		assert_eq!(response.status(), 200);
		let output = response.into_body().collect().await.unwrap().to_bytes();
		assert_eq!(appended(&output, kind, 0), "immutable prose");
		assert_eq!(appended(&output, "text", 4), "<EMAIL_ADDRESS>");
		assert_eq!(
			parsed(&output)
				.into_iter()
				.filter(|value| value["index"] == 0)
				.collect::<Vec<_>>(),
			immutable_events
		);
		let canonical = collect(vec![output], B).await.unwrap();
		assert_eq!(
			serde_json::to_value(&canonical.response).unwrap()["content"][0],
			immutable
		);
		assert_eq!(actions(&log), [GuardrailAction::Mask]);
		assert_eq!(*seen.lock().unwrap(), [vec![GuardrailAction::Mask]]);
	}
}
