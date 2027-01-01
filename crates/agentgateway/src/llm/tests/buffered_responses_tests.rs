//! Native Responses fixtures are authored independently of the protected collector.
//! Complete native response evaluation supplies semantic expectations; every SSE copy is checked.
use std::sync::{Arc, Mutex};

use agent_llm::types::responses;
use wiremock::matchers::method;
use wiremock::{Mock, MockServer, ResponseTemplate};

use super::*;
use crate::llm::policy::{Policy, ResponseGuard, StreamingResponseGuardPlan, buffered_responses};
use crate::proxy::httpproxy::PolicyClient;
use crate::store::LLMResponsePolicies;
use crate::telemetry::log::GuardrailLog;
use crate::telemetry::metrics::GuardrailAction;

pub(super) const B: usize = 65_536;
pub(super) fn rule(action: &str, builtin: &str) -> ResponseGuard {
	serde_json::from_value(json!({"regex":{"action":action,"rules":[{"builtin":builtin}]},"rejection":{"status":451,"body":"native blocked"}})).unwrap()
}
pub(super) fn terminal(output: Vec<Value>, incomplete: bool) -> Value {
	json!({"id":"resp_native","object":"response","created_at":1,"model":"test-model","status":if incomplete {"incomplete"}else{"completed"},"output":output,"incomplete_details":if incomplete {json!({"reason":"max_output_tokens"})}else{Value::Null},"usage":{"input_tokens":2,"output_tokens":3,"total_tokens":5}})
}
pub(super) fn item(kind: &str, text: &str) -> Value {
	match kind {
		"output_text" => {
			json!({"type":"message","id":"item0","role":"assistant","status":"completed","content":[{"type":"output_text","text":text,"annotations":[],"logprobs":null}]})
		},
		"refusal" => {
			json!({"type":"message","id":"item0","role":"assistant","status":"completed","content":[{"type":"refusal","refusal":text}]})
		},
		"reasoning_text" => {
			json!({"type":"reasoning","id":"item0","status":"completed","summary":[],"content":[{"type":"reasoning_text","text":text}]})
		},
		"reasoning_summary_text" => {
			json!({"type":"reasoning","id":"item0","status":"completed","summary":[{"type":"summary_text","text":text}]})
		},
		_ => unreachable!(),
	}
}
pub(super) fn events(
	kind: &str,
	text: &str,
	cut: usize,
	mode: &str,
	incomplete: bool,
) -> (Vec<Value>, Value) {
	let complete = terminal(vec![item(kind, text)], incomplete);
	let mut created = terminal(vec![], false);
	created["status"] = json!("in_progress");
	created.as_object_mut().unwrap().remove("usage");
	let mut events = vec![json!({"type":"response.created","response":created})];
	if mode != "final_only" {
		let mut added = item(kind, if mode == "added" { &text[..cut] } else { "" });
		added["status"] = json!("in_progress");
		events.push(json!({"type":"response.output_item.added","output_index":0,"item":added}));
		let index = if kind == "reasoning_summary_text" {
			"summary_index"
		} else {
			"content_index"
		};
		let chunks = if mode == "added" {
			vec![&text[cut..]]
		} else {
			vec![&text[..cut], &text[cut..]]
		};
		for chunk in chunks {
			events.push(json!({"type":format!("response.{kind}.delta"),"output_index":0,"item_id":"item0",index:0,"delta":chunk}));
		}
		let textkey = if kind == "refusal" { "refusal" } else { "text" };
		events.push(json!({"type":format!("response.{kind}.done"),"output_index":0,"item_id":"item0",index:0,textkey:text}));
		if kind != "reasoning_text" {
			let part = if kind == "reasoning_summary_text" {
				complete["output"][0]["summary"][0].clone()
			} else {
				complete["output"][0]["content"][0].clone()
			};
			events.push(json!({"type":if kind=="reasoning_summary_text" {"response.reasoning_summary_part.done"}else{"response.content_part.done"},"output_index":0,"item_id":"item0",index:0,"part":part}));
		}
		events.push(
			json!({"type":"response.output_item.done","output_index":0,"item":complete["output"][0]}),
		);
	}
	events.push(json!({"type":if incomplete {"response.incomplete"}else{"response.completed"},"response":complete}));
	for (i, event) in events.iter_mut().enumerate() {
		event["sequence_number"] = json!(i * 2 + 1);
	}
	(events, complete)
}
pub(super) fn wire(events: &[Value], name: &str) -> Bytes {
	let mut s = String::from("\u{feff}: native control\r\n\r\n");
	for event in events {
		if name == "typed" {
			s.push_str(&format!("event: {}\r\n", event["type"].as_str().unwrap()));
		} else if name == "generic" {
			s.push_str("event: event\r\n");
		}
		s.push_str(&format!("data: {event}\r\n\r\n"));
	}
	Bytes::from(s)
}
pub(super) fn chunks(wire: &Bytes, one_byte: bool) -> Vec<Bytes> {
	if one_byte {
		(0..wire.len()).map(|i| wire.slice(i..i + 1)).collect()
	} else {
		vec![wire.clone()]
	}
}
async fn collect(
	parts: Vec<Bytes>,
	limit: usize,
) -> Result<buffered_responses::BufferedResponses, crate::http::Error> {
	let mut body = crate::http::RawBody::from_stream(futures_util::stream::iter(
		parts.into_iter().map(Ok::<_, std::io::Error>),
	));
	buffered_responses::collect(&mut body, limit).await
}
pub(super) fn actions(log: &GuardrailLog) -> Vec<GuardrailAction> {
	log
		.load_clone()
		.unwrap_or_default()
		.into_iter()
		.map(|e| e.action)
		.collect()
}
pub(super) struct Owner {
	pub(super) log: GuardrailLog,
	pub(super) seen: Arc<Mutex<Vec<Vec<GuardrailAction>>>>,
}
impl Drop for Owner {
	fn drop(&mut self) {
		self.seen.lock().unwrap().push(actions(&self.log));
	}
}
pub(super) async fn run(
	client: &PolicyClient,
	guards: Vec<ResponseGuard>,
	parts: Vec<Bytes>,
	limit: usize,
	log: GuardrailLog,
	seen: Arc<Mutex<Vec<Vec<GuardrailAction>>>>,
) -> Result<Response, AIError> {
	let body = Body::new(crate::http::RawBody::from_stream(
		futures_util::stream::iter(parts.into_iter().map(Ok::<_, std::io::Error>)),
	))
	.with_drop_guard(Owner {
		log: log.clone(),
		seen,
	});
	let mut response = ::http::Response::builder()
		.header(::http::header::CONTENT_TYPE, "text/event-stream")
		.body(body)
		.unwrap();
	response
		.extensions_mut()
		.insert(crate::http::BufferLimit::new(limit));
	let mut request = llm_request_with_tokens(Some(2));
	request.input_format = InputFormat::Responses;
	custom_provider(custom::ProviderFormat::Responses)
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
pub(super) async fn oracle(
	guards: &[ResponseGuard],
	canonical: Value,
) -> (Value, Vec<GuardrailAction>, Option<u16>) {
	let guards = guards.to_vec();
	let mut response: responses::Response = serde_json::from_value(canonical).unwrap();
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
		&::http::HeaderMap::new(),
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
pub(super) fn output_events(bytes: &Bytes) -> Vec<Value> {
	std::str::from_utf8(bytes)
		.unwrap()
		.lines()
		.filter_map(|line| line.strip_prefix("data: "))
		.filter(|payload| *payload != "[DONE]")
		.map(|payload| serde_json::from_str(payload).unwrap())
		.collect()
}

#[tokio::test]
async fn buffered_responses_each_text_kind_and_copy_matches_complete_guard_oracle() {
	let client = crate::test_helpers::policy_client();
	for kind in [
		"output_text",
		"refusal",
		"reasoning_text",
		"reasoning_summary_text",
	] {
		for mode in ["deltas", "added", "final_only"] {
			for incomplete in [false, true] {
				let (events, canonical) = events(kind, "alice@example.com", 6, mode, incomplete);
				let source = wire(&events, "typed");
				let guards = vec![rule("mask", "email"), rule("audit", "email")];
				let (expected, expected_actions, _) = oracle(&guards, canonical).await;
				let log = GuardrailLog::default();
				let seen = Arc::new(Mutex::new(vec![]));
				let mut response = run(
					&client,
					guards,
					chunks(&source, true),
					B,
					log.clone(),
					seen.clone(),
				)
				.await
				.unwrap();
				assert_eq!(response.status(), 200);
				assert!(seen.lock().unwrap().is_empty());
				let bytes = response.body_mut().collect().await.unwrap().to_bytes();
				assert_eq!(actions(&log), expected_actions);
				let parsed = output_events(&bytes);
				let final_response: responses::Response =
					serde_json::from_value(parsed.last().unwrap()["response"].clone()).unwrap();
				assert_eq!(
					serde_json::to_value(final_response).unwrap(),
					expected,
					"{kind}/{mode}/{incomplete}"
				);
				let raw = std::str::from_utf8(&bytes).unwrap();
				assert!(
					!raw.contains("alice"),
					"original copy leaked: {kind}/{mode}"
				);
				assert!(!raw.contains("example.com"));
				assert_eq!(
					parsed.last().unwrap()["type"],
					if incomplete {
						"response.incomplete"
					} else {
						"response.completed"
					}
				);
				// Deltas and a nonempty added prefix are append positions. Their combined
				// text must emit exactly one replacement; all subsequent snapshots repeat it.
				let mut emitted = String::new();
				for event in &parsed {
					if let Some(delta) = event["delta"].as_str() {
						emitted.push_str(delta);
					}
					if mode == "added" && event["type"] == "response.output_item.added" {
						let mut native: responses::Response =
							serde_json::from_value(terminal(vec![event["item"].clone()], false)).unwrap();
						native.visit_text_mut(&mut |_, text| emitted.push_str(text));
					}
				}
				if mode != "final_only" {
					assert_eq!(emitted, "<EMAIL_ADDRESS>", "{kind}/{mode}");
				}
				drop(response);
				assert_eq!(*seen.lock().unwrap(), vec![expected_actions]);
			}
		}
	}
}

#[tokio::test]
async fn buffered_responses_noop_wire_is_invariant_at_every_http_split() {
	let (events, canonical) = events("output_text", "safe 😀 text", 5, "deltas", false);
	let source = wire(&events, "generic");
	for cut in 0..=source.len() {
		let body = collect(vec![source.slice(..cut), source.slice(cut..)], B)
			.await
			.unwrap();
		let expected: responses::Response = serde_json::from_value(canonical.clone()).unwrap();
		assert_eq!(
			serde_json::to_value(&body.response).unwrap(),
			serde_json::to_value(expected).unwrap()
		);
		assert_eq!(body.replay().unwrap().bytes, source);
	}
}

#[tokio::test]
async fn buffered_responses_all_builtin_and_guard_order_semantics_use_native_oracle() {
	let client = crate::test_helpers::policy_client();
	for (builtin, text) in [
		("email", "alice@example.com"),
		("ssn", "000-00-0000"),
		("caSin", "123-456-789"),
		("creditCard", "4111111111111111"),
		("phoneNumber", "212-555-0100"),
	] {
		for action in ["mask", "reject", "audit"] {
			let (events, canonical) = events("output_text", text, text.len() / 2, "deltas", false);
			let source = wire(&events, "");
			let guards = vec![rule(action, builtin), rule("audit", builtin)];
			let (_, want_actions, rejection) = oracle(&guards, canonical).await;
			let log = GuardrailLog::default();
			let mut response = run(
				&client,
				guards,
				chunks(&source, false),
				B,
				log.clone(),
				Arc::new(Mutex::new(vec![])),
			)
			.await
			.unwrap();
			assert_eq!(response.status().as_u16(), rejection.unwrap_or(200));
			assert_eq!(actions(&log), want_actions);
			let bytes = response.body_mut().collect().await.unwrap().to_bytes();
			if action == "reject" {
				assert_eq!(bytes.as_ref(), b"native blocked");
			} else if action == "audit" {
				assert_eq!(bytes, source);
			} else {
				assert!(!std::str::from_utf8(&bytes).unwrap().contains(text));
			}
		}
	}
}

#[tokio::test]
async fn buffered_responses_invalid_lifecycles_never_log_allow_or_replay() {
	let client = crate::test_helpers::policy_client();
	let (base, _) = events("output_text", "secret@example.com", 7, "deltas", false);
	let mut cases = vec![];
	let mut x = base.clone();
	x.last_mut().unwrap()["response"]["output"] = json!([]);
	cases.push(x);
	let mut x = base.clone();
	x[2]["item_id"] = json!("wrong");
	cases.push(x);
	let mut x = base.clone();
	x[4]["text"] = json!("contradiction");
	cases.push(x);
	let mut x = base.clone();
	x.pop();
	cases.push(x);
	let mut x = base.clone();
	x[3]["sequence_number"] = x[2]["sequence_number"].clone();
	cases.push(x);
	let mut x = base.clone();
	x.push(json!({"type":"response.output_text.delta","output_index":0,"content_index":0,"item_id":"item0","delta":"late","sequence_number":999}));
	cases.push(x);
	for kind in ["response.failed", "error"] {
		let mut x = base.clone();
		*x.last_mut().unwrap() = json!({"type":kind,"response":{"status":"failed"},"error":{"message":"failed"},"sequence_number":999});
		cases.push(x);
	}
	let mut x = base.clone();
	x.last_mut().unwrap()["response"]["output"][0]["status"] = json!("in_progress");
	cases.push(x);
	let mut x = base.clone();
	x.last_mut().unwrap()["response"]["error"] = json!({"code":"server_error","message":"failed"});
	cases.push(x);
	let mut x = base.clone();
	x[6]["item"]["status"] = json!("in_progress");
	cases.push(x);
	let mut x = base.clone();
	let mut late = x[4].clone();
	late["sequence_number"] = json!(14);
	x.insert(7, late);
	x.last_mut().unwrap()["sequence_number"] = json!(15);
	cases.push(x);
	for events in cases {
		let log = GuardrailLog::default();
		let seen = Arc::new(Mutex::new(vec![]));
		assert!(
			run(
				&client,
				vec![rule("audit", "email")],
				chunks(&wire(&events, "typed"), false),
				B,
				log.clone(),
				seen.clone()
			)
			.await
			.is_err()
		);
		assert!(actions(&log).is_empty());
		assert_eq!(*seen.lock().unwrap(), vec![Vec::<GuardrailAction>::new()]);
	}
	let log = GuardrailLog::default();
	assert!(
		run(
			&client,
			vec![rule("audit", "email")],
			vec![Bytes::from_static(b"data: [DONE]\n\n")],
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
async fn buffered_responses_interleaved_items_and_part_namespaces_remain_distinct() {
	let (message, canonical0) = events("output_text", "alice@example.com", 6, "deltas", false);
	let (mut reasoning, canonical1) = events(
		"reasoning_summary_text",
		"bob@example.net",
		4,
		"deltas",
		false,
	);
	for event in &mut reasoning {
		if event.get("output_index").is_some() {
			event["output_index"] = json!(1);
		}
		if event.get("item_id").is_some() {
			event["item_id"] = json!("item1");
		}
		if let Some(item) = event.get_mut("item") {
			item["id"] = json!("item1");
		}
	}
	let mut output1 = canonical1["output"][0].clone();
	output1["id"] = json!("item1");
	let canonical = terminal(vec![canonical0["output"][0].clone(), output1], false);
	let mut mixed = vec![message[0].clone()];
	let left = &message[1..message.len() - 1];
	let right = &reasoning[1..reasoning.len() - 1];
	for i in 0..left.len().max(right.len()) {
		if let Some(event) = right.get(i) {
			mixed.push(event.clone());
		}
		if let Some(event) = left.get(i) {
			mixed.push(event.clone());
		}
	}
	mixed.push(json!({"type":"response.completed","response":canonical}));
	for (i, event) in mixed.iter_mut().enumerate() {
		event["sequence_number"] = json!(i + 1);
	}
	let guards = vec![rule("mask", "email")];
	let (expected, _, _) = oracle(&guards, canonical).await;
	let mut response = run(
		&crate::test_helpers::policy_client(),
		guards,
		chunks(&wire(&mixed, "generic"), true),
		B,
		GuardrailLog::default(),
		Arc::new(Mutex::new(vec![])),
	)
	.await
	.unwrap();
	let bytes = response.body_mut().collect().await.unwrap().to_bytes();
	let actual: responses::Response =
		serde_json::from_value(output_events(&bytes).last().unwrap()["response"].clone()).unwrap();
	assert_eq!(serde_json::to_value(actual).unwrap(), expected);
	// The same index0 within content and summary has two different native meanings.
	let mut reasoning = item("reasoning_text", "alice@example.com");
	reasoning["summary"] = json!([{"type":"summary_text","text":"safe summary"}]);
	let final_only = vec![
		json!({"type":"response.completed","response":terminal(vec![reasoning],false),"sequence_number":1}),
	];
	let mut response = run(
		&crate::test_helpers::policy_client(),
		vec![rule("mask", "email")],
		chunks(&wire(&final_only, "typed"), false),
		B,
		GuardrailLog::default(),
		Arc::new(Mutex::new(vec![])),
	)
	.await
	.unwrap();
	let bytes = response.body_mut().collect().await.unwrap().to_bytes();
	let end = &output_events(&bytes)[0]["response"]["output"][0];
	assert_eq!(end["content"][0]["text"], "<EMAIL_ADDRESS>");
	assert_eq!(end["summary"][0]["text"], "safe summary");
}

#[tokio::test]
async fn buffered_responses_wire_budget_and_expanding_replay_are_bounded() {
	let (events, _) = events("output_text", "safe", 2, "deltas", false);
	let source = wire(&events, "typed");
	let limit = source.len();
	let body = collect(chunks(&source, true), limit).await.unwrap();
	assert_eq!(body.replay().unwrap().bytes, source);
	assert!(collect(chunks(&source, false), limit - 1).await.is_err());
	let mut body = collect(chunks(&source, false), limit).await.unwrap();
	body
		.response
		.visit_text_mut(&mut |_, text| *text = "\"\\😀".repeat(limit));
	assert!(body.replay().is_err());
	let duplicate = Bytes::from_static(
		b"data: {\"type\":\"response.completed\",\"type\":\"response.created\"}\n\n",
	);
	assert!(collect(vec![duplicate], B).await.is_err());
	let badname = Bytes::from(String::from_utf8(source.to_vec()).unwrap().replacen(
		"event: response.created",
		"event: response.completed",
		1,
	));
	assert!(collect(vec![badname], B).await.is_err());
}

#[tokio::test]
async fn buffered_responses_encryption_and_annotations_are_not_silently_removed() {
	let client = crate::test_helpers::policy_client();
	for kind in ["reasoning_text", "reasoning_summary_text", "output_text"] {
		let (mut ev, _) = events(
			kind,
			"alice@example.com",
			6,
			if kind == "output_text" {
				"final_only"
			} else {
				"deltas"
			},
			false,
		);
		if kind == "output_text" {
			ev.last_mut().unwrap()["response"]["output"][0]["content"][0]["annotations"] = json!([{"type":"url_citation","start_index":0,"end_index":5,"url":"https://example.org","title":"source"}]);
		} else {
			for event in &mut ev {
				let is_added = event["type"] == "response.output_item.added";
				if let Some(item) = event.get_mut("item") {
					item["encrypted_content"] = json!(if is_added { "opaque-a" } else { "opaque-b" });
				}
				if let Some(item) = event
					.get_mut("response")
					.and_then(|r| r.get_mut("output"))
					.and_then(Value::as_array_mut)
					.and_then(|items| items.first_mut())
				{
					item["encrypted_content"] = json!("opaque-c");
				}
			}
		}
		let source = wire(&ev, "typed");
		let audit_log = GuardrailLog::default();
		let mut audit = run(
			&client,
			vec![rule("audit", "email")],
			chunks(&source, false),
			B,
			audit_log.clone(),
			Arc::new(Mutex::new(vec![])),
		)
		.await
		.unwrap();
		assert_eq!(audit.status(), 200);
		assert_eq!(audit.body_mut().collect().await.unwrap().to_bytes(), source);
		assert_eq!(actions(&audit_log), vec![GuardrailAction::Audit]);
		let log = GuardrailLog::default();
		let result = run(
			&client,
			vec![rule("mask", "email")],
			chunks(&source, false),
			B,
			log.clone(),
			Arc::new(Mutex::new(vec![])),
		)
		.await;
		if let Ok(mut response) = result {
			assert!(!response.status().is_success());
			let bytes = response.body_mut().collect().await.unwrap().to_bytes();
			assert!(!String::from_utf8_lossy(&bytes).contains("alice@"));
		}
		assert!(!actions(&log).contains(&GuardrailAction::Mask));
	}
	// Encryption on a different untouched item must not disable safe message masking.
	let mut encrypted = item("reasoning_summary_text", "safe reasoning");
	encrypted["id"] = json!("encrypted");
	encrypted["encrypted_content"] = json!("opaque-cipher");
	let ev = vec![
		json!({"type":"response.completed","sequence_number":1,"response":terminal(vec![item("output_text","alice@example.com"),encrypted],false)}),
	];
	let mut response = run(
		&client,
		vec![rule("mask", "email")],
		chunks(&wire(&ev, "typed"), false),
		B,
		GuardrailLog::default(),
		Arc::new(Mutex::new(vec![])),
	)
	.await
	.unwrap();
	let bytes = response.body_mut().collect().await.unwrap().to_bytes();
	let end = &output_events(&bytes)[0]["response"];
	assert_eq!(end["output"][0]["content"][0]["text"], "<EMAIL_ADDRESS>");
	assert_eq!(end["output"][1]["encrypted_content"], "opaque-cipher");
}

#[rstest::rstest]
#[case::multipart_noop(true, false)]
#[case::multipart_change(true, true)]
#[case::single_text_refusal(false, true)]
#[tokio::test]
async fn buffered_responses_remote_mapping_preserves_native_parts(
	#[case] multipart: bool,
	#[case] change: bool,
) {
	let server = MockServer::start().await;
	let next = MockServer::start().await;
	let joined = if multipart { "first\nsecond" } else { "first" };
	let replacement = if change { "changed" } else { joined };
	Mock::given(method("POST"))
		.respond_with(ResponseTemplate::new(200).set_body_json(
			json!({"action":{"body":{"choices":[{"message":{"role":"assistant","content":replacement}}]}}}),
		))
		.expect(1)
		.mount(&server)
		.await;
	Mock::given(method("POST"))
		.respond_with(ResponseTemplate::new(200).set_body_json(json!({"action":{}})))
		.expect(if multipart && change { 0 } else { 1 })
		.mount(&next)
		.await;
	let mut message = item("output_text", "first");
	if multipart {
		message["content"]
			.as_array_mut()
			.unwrap()
			.push(json!({"type":"output_text","text":"second","annotations":[]}));
	}
	message["content"]
		.as_array_mut()
		.unwrap()
		.push(json!({"type":"refusal","refusal":"unchanged refusal"}));
	let ev = vec![
		json!({"type":"response.completed","sequence_number":1,"response":terminal(vec![message],false)}),
	];
	let source = wire(&ev, "typed");
	let guards = [&server, &next]
		.into_iter()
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
		chunks(&source, false),
		B,
		log.clone(),
		Arc::new(Mutex::new(vec![])),
	)
	.await;
	if multipart && change {
		assert!(result.is_err());
		assert!(actions(&log).is_empty());
	} else {
		let mut response = result.unwrap();
		let bytes = response.body_mut().collect().await.unwrap().to_bytes();
		if !change {
			assert_eq!(bytes, source);
		} else {
			let content = &output_events(&bytes)[0]["response"]["output"][0]["content"];
			assert_eq!(content[0]["text"], "changed");
			assert_eq!(content[1]["refusal"], "unchanged refusal");
		}
	}
	let request = server.received_requests().await.unwrap()[0]
		.body_json::<Value>()
		.unwrap();
	assert_eq!(request["body"]["choices"][0]["message"]["content"], joined);
}

#[tokio::test]
async fn buffered_responses_logical_unicode_cuts_do_not_change_masked_fields() {
	let client = crate::test_helpers::policy_client();
	let text = "😀 alice@example.com";
	for kind in [
		"output_text",
		"refusal",
		"reasoning_text",
		"reasoning_summary_text",
	] {
		for cut in text.char_indices().map(|(i, _)| i).chain([text.len()]) {
			let (ev, _) = events(kind, text, cut, "deltas", false);
			let mut result = run(
				&client,
				vec![rule("mask", "email")],
				chunks(&wire(&ev, "typed"), false),
				B,
				GuardrailLog::default(),
				Arc::new(Mutex::new(vec![])),
			)
			.await
			.unwrap();
			let bytes = result.body_mut().collect().await.unwrap().to_bytes();
			let last = output_events(&bytes).pop().unwrap();
			let mut canonical: responses::Response =
				serde_json::from_value(last["response"].clone()).unwrap();
			let mut fields = vec![];
			canonical.visit_text_mut(&mut |_, text| fields.push(text.clone()));
			assert_eq!(fields, vec!["😀 <EMAIL_ADDRESS>"], "{kind} split {cut}");
			assert!(!String::from_utf8_lossy(&bytes).contains("example.com"));
		}
	}
}

#[tokio::test]
async fn buffered_responses_trailers_and_optional_done_preserve_valid_terminal() {
	let (ev, _) = events("output_text", "safe", 2, "deltas", false);
	let source = wire(&ev, "generic");
	let source = Bytes::from([source.as_ref(), b"data: [DONE]\r\n\r\n"].concat());
	let mut trailers = ::http::HeaderMap::new();
	trailers.insert("x-native-end", ::http::HeaderValue::from_static("yes"));
	let stream = futures_util::stream::iter([
		Ok::<_, crate::http::Error>(http_body::Frame::data(source.clone())),
		Ok(http_body::Frame::trailers(trailers.clone())),
	]);
	let mut body = crate::http::RawBody::new(http_body_util::StreamBody::new(stream));
	let collected = buffered_responses::collect(&mut body, B).await.unwrap();
	let replay = collected.replay().unwrap();
	assert_eq!(replay.bytes, source);
	assert_eq!(replay.trailers, Some(trailers));
}

#[tokio::test]
async fn buffered_responses_cancel_before_terminal_drops_owner_without_guard_verdict() {
	use futures_util::StreamExt as _;
	let (mut ev, _) = events("output_text", "alice@example.com", 6, "deltas", false);
	ev.pop();
	let source = wire(&ev, "typed");
	let (started, waiting) = tokio::sync::oneshot::channel();
	let chunks = futures_util::stream::once(async move { Ok::<_, std::io::Error>(source) }).chain(
		futures_util::stream::once(async move {
			let _ = started.send(());
			std::future::pending::<Result<Bytes, std::io::Error>>().await
		}),
	);
	let log = GuardrailLog::default();
	let seen = Arc::new(Mutex::new(vec![]));
	let body = Body::new(crate::http::RawBody::from_stream(chunks)).with_drop_guard(Owner {
		log: log.clone(),
		seen: seen.clone(),
	});
	let response = ::http::Response::builder()
		.header(::http::header::CONTENT_TYPE, "text/event-stream")
		.body(body)
		.unwrap();
	let provider = custom_provider(custom::ProviderFormat::Responses);
	let mut request = llm_request_with_tokens(Some(2));
	request.input_format = InputFormat::Responses;
	let mut pending = Box::pin(provider.process_streaming(
		crate::test_helpers::policy_client(),
		request,
		LLMResponsePolicies {
			prompt_guard: vec![rule("mask", "email")],
			streaming_prompt_guard: StreamingResponseGuardPlan::Buffered {
				deadline: tokio::time::Instant::now() + Duration::from_secs(10),
			},
			..Default::default()
		},
		None,
		LLMLogging {
			guardrails: log.clone(),
			..Default::default()
		},
		None,
		response,
	));
	tokio::time::timeout(Duration::from_secs(3),async{tokio::select!{_=waiting=>{},_=&mut pending=>panic!("field completion must not release before terminal response")}}).await.unwrap();
	assert!(seen.lock().unwrap().is_empty());
	assert!(actions(&log).is_empty());
	drop(pending);
	assert_eq!(*seen.lock().unwrap(), vec![Vec::<GuardrailAction>::new()]);
	assert!(actions(&log).is_empty());
}

#[tokio::test]
async fn buffered_responses_snapshot_only_and_prefix_suffixes_are_inspected_once() {
	let client = crate::test_helpers::policy_client();
	for kind in [
		"output_text",
		"refusal",
		"reasoning_text",
		"reasoning_summary_text",
	] {
		for mode in ["done_only", "done_suffix", "item_only", "terminal_suffix"] {
			let (mut ev, _) = events(kind, "alice@example.com", 6, "deltas", false);
			match mode {
				"done_only" => ev.retain(|event| !event["type"].as_str().unwrap().ends_with(".delta")),
				"done_suffix" => {
					ev.remove(3);
				},
				"item_only" => ev.retain(|event| {
					matches!(
						event["type"].as_str().unwrap(),
						"response.created"
							| "response.output_item.added"
							| "response.output_item.done"
							| "response.completed"
					)
				}),
				"terminal_suffix" => {
					ev = vec![
						ev[0].clone(),
						ev[1].clone(),
						ev[2].clone(),
						ev.last().unwrap().clone(),
					];
				},
				_ => unreachable!(),
			}
			let log = GuardrailLog::default();
			let mut result = run(
				&client,
				vec![rule("mask", "email")],
				chunks(&wire(&ev, "typed"), false),
				B,
				log.clone(),
				Arc::new(Mutex::new(vec![])),
			)
			.await
			.unwrap();
			let bytes = result.body_mut().collect().await.unwrap().to_bytes();
			assert_eq!(actions(&log), vec![GuardrailAction::Mask]);
			assert!(
				!String::from_utf8_lossy(&bytes).contains("alice"),
				"{kind}/{mode}"
			);
			assert!(!String::from_utf8_lossy(&bytes).contains("example.com"));
			let mut native: responses::Response =
				serde_json::from_value(output_events(&bytes).last().unwrap()["response"].clone()).unwrap();
			let mut fields = vec![];
			native.visit_text_mut(&mut |_, text| fields.push(text.clone()));
			assert_eq!(fields, vec!["<EMAIL_ADDRESS>"]);
		}
	}
}

#[tokio::test]
async fn buffered_responses_scalar_logprobs_cannot_hide_original_tokens() {
	let (mut ev, _) = events("output_text", "safe", 2, "deltas", false);
	ev[2]["logprobs"] = json!([{"token":"alice@example.com","logprob":-0.1,"top_logprobs":[]}]);
	let log = GuardrailLog::default();
	let result = run(
		&crate::test_helpers::policy_client(),
		vec![rule("audit", "email")],
		chunks(&wire(&ev, "typed"), false),
		B,
		log.clone(),
		Arc::new(Mutex::new(vec![])),
	)
	.await;
	assert!(result.is_err());
	assert!(actions(&log).is_empty());
}

#[rstest::rstest]
#[case::upstream_error(true)]
#[case::data_after_trailers(false)]
#[tokio::test]
async fn buffered_responses_trailers_require_real_eof_before_guard_verdict(
	#[case] upstream_error: bool,
) {
	use futures_util::StreamExt as _;
	let (ev, _) = events("output_text", "safe", 2, "deltas", false);
	let source = wire(&ev, "typed");
	let mut trailers = ::http::HeaderMap::new();
	trailers.insert("x-end", ::http::HeaderValue::from_static("yes"));
	let (started, waiting) = tokio::sync::oneshot::channel();
	let (release, resume) = tokio::sync::oneshot::channel();
	let frames = futures_util::stream::iter([
		Ok::<_, crate::http::Error>(http_body::Frame::data(source)),
		Ok(http_body::Frame::trailers(trailers)),
	])
	.chain(futures_util::stream::once(async move {
		let _ = started.send(());
		let _ = resume.await;
		if upstream_error {
			Err(crate::http::Error::new(std::io::Error::other(
				"late source failure",
			)))
		} else {
			Ok(http_body::Frame::data(Bytes::from_static(
				b": late data\n\n",
			)))
		}
	}));
	let log = GuardrailLog::default();
	let seen = Arc::new(Mutex::new(vec![]));
	let body = Body::new(crate::http::RawBody::new(http_body_util::StreamBody::new(
		frames,
	)))
	.with_drop_guard(Owner {
		log: log.clone(),
		seen: seen.clone(),
	});
	let response = ::http::Response::builder()
		.header(::http::header::CONTENT_TYPE, "text/event-stream")
		.body(body)
		.unwrap();
	let provider = custom_provider(custom::ProviderFormat::Responses);
	let mut request = llm_request_with_tokens(Some(2));
	request.input_format = InputFormat::Responses;
	let mut pending = Box::pin(provider.process_streaming(
		crate::test_helpers::policy_client(),
		request,
		LLMResponsePolicies {
			prompt_guard: vec![rule("audit", "email")],
			streaming_prompt_guard: StreamingResponseGuardPlan::Buffered {
				deadline: tokio::time::Instant::now() + Duration::from_secs(10),
			},
			..Default::default()
		},
		None,
		LLMLogging {
			guardrails: log.clone(),
			..Default::default()
		},
		None,
		response,
	));
	tokio::time::timeout(Duration::from_secs(3),async{tokio::select!{ready=waiting=>ready.unwrap(),_=&mut pending=>panic!("trailers must not bypass the remaining upstream body")}}).await.unwrap();
	assert!(seen.lock().unwrap().is_empty());
	assert!(actions(&log).is_empty());
	release.send(()).unwrap();
	assert!(pending.await.is_err());
	assert!(actions(&log).is_empty());
	assert_eq!(*seen.lock().unwrap(), vec![Vec::<GuardrailAction>::new()]);
}

#[tokio::test]
async fn buffered_responses_empty_field_noop_and_remote_emission_follow_distinct_contracts() {
	let (ev, canonical) = events("output_text", "", 0, "deltas", false);
	let source = wire(&ev, "typed");
	let guard: ResponseGuard =
		serde_json::from_value(json!({"regex":{"action":"mask","rules":[{"pattern":"^$"}]}})).unwrap();
	let (expected, want, _) = oracle(std::slice::from_ref(&guard), canonical).await;
	assert_eq!(want, vec![GuardrailAction::Allow]);
	assert_eq!(expected["output"][0]["content"][0]["text"], "");
	let mut result = run(
		&crate::test_helpers::policy_client(),
		vec![guard],
		chunks(&source, false),
		B,
		GuardrailLog::default(),
		Arc::new(Mutex::new(vec![])),
	)
	.await
	.unwrap();
	assert_eq!(
		result.body_mut().collect().await.unwrap().to_bytes(),
		source
	);
	let server = MockServer::start().await;
	Mock::given(method("POST"))
		.respond_with(ResponseTemplate::new(200).set_body_json(
			json!({"action":{"body":{"choices":[{"message":{"role":"assistant","content":"<REMOTE>"}}]}}}),
		))
		.expect(1)
		.mount(&server)
		.await;
	let guard: ResponseGuard =
		serde_json::from_value(json!({"webhook":{"target":{"host":server.address().to_string()}}}))
			.unwrap();
	let log = GuardrailLog::default();
	let mut result = run(
		&crate::test_helpers::policy_client(),
		vec![guard],
		chunks(&source, true),
		B,
		log.clone(),
		Arc::new(Mutex::new(vec![])),
	)
	.await
	.unwrap();
	let bytes = result.body_mut().collect().await.unwrap().to_bytes();
	let actual = output_events(&bytes);
	assert_eq!(actions(&log), vec![GuardrailAction::Mask]);
	assert_eq!(actual[1]["item"]["content"][0]["text"], "");
	assert_eq!(actual[2]["delta"], "");
	assert_eq!(actual[3]["delta"], "");
	assert_eq!(actual[4]["text"], "<REMOTE>");
	assert_eq!(actual[5]["part"]["text"], "<REMOTE>");
	assert_eq!(actual[6]["item"]["content"][0]["text"], "<REMOTE>");
	assert_eq!(
		actual[7]["response"]["output"][0]["content"][0]["text"],
		"<REMOTE>"
	);
}

#[tokio::test]
async fn buffered_responses_incomplete_open_item_is_inspected_without_claiming_completion() {
	let (mut ev, mut canonical) = events("output_text", "alice@example.com", 6, "deltas", true);
	ev.retain(|event| !event["type"].as_str().unwrap().ends_with(".done"));
	canonical["output"][0]["status"] = json!("in_progress");
	ev.last_mut().unwrap()["response"] = canonical.clone();
	let guards = vec![rule("mask", "email")];
	let (expected, want, _) = oracle(&guards, canonical).await;
	let log = GuardrailLog::default();
	let mut result = run(
		&crate::test_helpers::policy_client(),
		guards,
		chunks(&wire(&ev, "typed"), false),
		B,
		log.clone(),
		Arc::new(Mutex::new(vec![])),
	)
	.await
	.unwrap();
	let bytes = result.body_mut().collect().await.unwrap().to_bytes();
	let last = output_events(&bytes).pop().unwrap();
	let native: responses::Response = serde_json::from_value(last["response"].clone()).unwrap();
	assert_eq!(serde_json::to_value(native).unwrap(), expected);
	assert_eq!(actions(&log), want);
	assert_eq!(last["type"], "response.incomplete");
	assert_eq!(last["response"]["output"][0]["status"], "in_progress");
	assert!(!String::from_utf8_lossy(&bytes).contains("alice@"));
}

#[tokio::test]
async fn buffered_responses_annotation_in_added_copy_survives_audit_and_refuses_mask() {
	let (mut ev, _) = events("output_text", "alice@example.com", 6, "added", false);
	ev[1]["item"]["content"][0]["annotations"] = json!([{"type":"url_citation","start_index":0,"end_index":5,"url":"https://example.org","title":"copied annotation"}]);
	let source = wire(&ev, "typed");
	let client = crate::test_helpers::policy_client();
	let log = GuardrailLog::default();
	let mut audited = run(
		&client,
		vec![rule("audit", "email")],
		chunks(&source, false),
		B,
		log.clone(),
		Arc::new(Mutex::new(vec![])),
	)
	.await
	.unwrap();
	assert_eq!(
		audited.body_mut().collect().await.unwrap().to_bytes(),
		source
	);
	assert_eq!(actions(&log), vec![GuardrailAction::Audit]);
	let log = GuardrailLog::default();
	let result = run(
		&client,
		vec![rule("mask", "email")],
		chunks(&source, false),
		B,
		log.clone(),
		Arc::new(Mutex::new(vec![])),
	)
	.await;
	if let Ok(mut response) = result {
		assert!(!response.status().is_success());
		assert!(
			!String::from_utf8_lossy(&response.body_mut().collect().await.unwrap().to_bytes())
				.contains("alice@")
		);
	}
	assert!(!actions(&log).contains(&GuardrailAction::Mask));
}

#[tokio::test]
async fn buffered_responses_repeated_snapshot_expansion_is_rejected_before_copying() {
	let (ev, _) = events("output_text", "x", 1, "deltas", false);
	let source = wire(&ev, "typed");
	let limit = source.len();
	let mut collected = collect(chunks(&source, false), limit).await.unwrap();
	let replacement = "z".repeat(limit / 2);
	// This fixture has one append owner plus text.done, part.done, item.done,
	// and response.completed snapshots. Canonical text fits, repeated copies do not.
	assert!(replacement.len() * 4 > limit);
	{
		let mut adapter = collected.guard_response();
		adapter.visit_text_mut(&mut |_, text| text.clone_from(&replacement));
		let canonical = adapter
			.serialize()
			.expect("single canonical replacement must fit the operation budget");
		assert!(canonical.len() <= limit);
	}
	match collected.replay() {
		Err(error) => assert!(
			error
				.to_string()
				.contains("replacement copies exceed output budget"),
			"wrong failure: {error}"
		),
		Ok(_) => panic!("aggregate repeated snapshot expansion must be refused"),
	}
	// The diagnostic identifies the preallocation check. Allocation ordering is
	// independently source-reviewed; this is not an allocator/RSS measurement.
}

fn tool_transcript(kind: &str) -> Vec<Value> {
	let (field, prefix) = if kind == "function_call" {
		("arguments", "response.function_call_arguments")
	} else {
		("input", "response.custom_tool_call_input")
	};
	let tool = json!({"type":kind,"id":"tool0","call_id":"call0","name":"lookup","status":"completed",field:"tools@example.org"});
	let mut added = tool.clone();
	added["status"] = json!("in_progress");
	added[field] = json!("");
	let mut initial = terminal(vec![], false);
	initial["status"] = json!("in_progress");
	let mut progress = terminal(vec![tool.clone()], false);
	progress["status"] = json!("in_progress");
	let mut ev = vec![
		json!({"type":"response.created","response":initial}),
		json!({"type":"response.output_item.added","output_index":0,"item":added}),
		json!({"type":format!("{prefix}.delta"),"output_index":0,"item_id":"tool0","delta":"tools@"}),
		json!({"type":format!("{prefix}.delta"),"output_index":0,"item_id":"tool0","delta":"example.org"}),
		json!({"type":format!("{prefix}.done"),"output_index":0,"item_id":"tool0",field:"tools@example.org"}),
		json!({"type":"response.in_progress","response":progress}),
		json!({"type":"response.output_item.done","output_index":0,"item":tool}),
	];
	let (message, mut canonical) = events("output_text", "alice@example.com", 6, "deltas", false);
	for mut event in message
		.into_iter()
		.skip(1)
		.filter(|event| event["type"] != "response.completed")
	{
		event["output_index"] = json!(1);
		if event.get("item_id").is_some() {
			event["item_id"] = json!("message1");
		}
		if let Some(item) = event.get_mut("item") {
			item["id"] = json!("message1");
		}
		ev.push(event);
	}
	canonical["output"][0]["id"] = json!("message1");
	canonical["output"].as_array_mut().unwrap().insert(0, tool);
	ev.push(json!({"type":"response.completed","response":canonical}));
	for (i, event) in ev.iter_mut().enumerate() {
		event["sequence_number"] = json!(i + 1);
	}
	ev
}

#[rstest::rstest]
#[case::function("function_call")]
#[case::custom("custom_tool_call")]
#[tokio::test]
async fn buffered_responses_tools_are_excluded_while_message_masks_preserve_progress(
	#[case] kind: &str,
) {
	let ev = tool_transcript(kind);
	let canonical = ev.last().unwrap()["response"].clone();
	let guards = vec![rule("mask", "email")];
	let (expected, want, _) = oracle(&guards, canonical).await;
	let log = GuardrailLog::default();
	let mut response = run(
		&crate::test_helpers::policy_client(),
		guards,
		chunks(&wire(&ev, "typed"), true),
		B,
		log.clone(),
		Arc::new(Mutex::new(vec![])),
	)
	.await
	.unwrap();
	let bytes = response.body_mut().collect().await.unwrap().to_bytes();
	let actual = output_events(&bytes);
	assert_eq!(actual.len(), ev.len());
	for index in 0..=6 {
		assert_eq!(
			actual[index], ev[index],
			"tool/progress event {index} must remain unchanged"
		);
	}
	let native: responses::Response =
		serde_json::from_value(actual.last().unwrap()["response"].clone()).unwrap();
	assert_eq!(serde_json::to_value(native).unwrap(), expected);
	assert_eq!(actions(&log), want);
	assert_eq!(
		actual.last().unwrap()["response"]["output"][0],
		ev.last().unwrap()["response"]["output"][0]
	);
	let text = String::from_utf8_lossy(&bytes);
	assert!(text.contains("tools@example.org"));
	assert!(!text.contains("alice@"));
	assert!(!text.contains("example.com"));
}

#[rstest::rstest]
#[case::function("function_call")]
#[case::custom("custom_tool_call")]
#[tokio::test]
async fn buffered_responses_tool_identity_or_completed_lifecycle_cannot_change(#[case] kind: &str) {
	let client = crate::test_helpers::policy_client();
	let base = tool_transcript(kind);
	let mut cases = vec![];
	for field in ["name", "call_id"] {
		let mut ev = base.clone();
		ev.last_mut().unwrap()["response"]["output"][0][field] = json!("changed");
		cases.push(ev);
		let mut ev = base.clone();
		ev.last_mut().unwrap()["response"]["output"][0]
			.as_object_mut()
			.unwrap()
			.remove(field);
		cases.push(ev);
	}
	let mut ev = base.clone();
	ev.last_mut().unwrap()["response"]["output"][0]
		.as_object_mut()
		.unwrap()
		.remove("id");
	cases.push(ev);
	let mut ev = base.clone();
	let mut reopened = ev[5].clone();
	reopened["response"]["output"][0]["status"] = json!("in_progress");
	ev.insert(6, reopened);
	cases.push(ev);
	let mut ev = base.clone();
	let mut reopened = ev[2].clone();
	reopened["delta"] = json!("late");
	ev.insert(6, reopened);
	cases.push(ev);
	let mut ev = base.clone();
	let duplicate = ev[6].clone();
	ev.insert(7, duplicate);
	cases.push(ev);
	for ev in &mut cases {
		for (i, event) in ev.iter_mut().enumerate() {
			event["sequence_number"] = json!(i + 1);
		}
	}
	for (case, ev) in cases.into_iter().enumerate() {
		let log = GuardrailLog::default();
		let result = run(
			&client,
			vec![rule("audit", "email")],
			chunks(&wire(&ev, "typed"), false),
			B,
			log.clone(),
			Arc::new(Mutex::new(vec![])),
		)
		.await;
		assert!(
			result.is_err(),
			"{kind} invalid case {case} must not replay"
		);
		assert!(actions(&log).is_empty());
	}
}
