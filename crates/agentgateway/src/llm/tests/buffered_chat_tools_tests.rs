//! Decoded function arguments have an independently authored structured-leaf oracle.
//! Ordinary complete Chat still treats string-encoded arguments as opaque text.
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use agent_llm::types::{ContentScope, completions};
use futures_util::StreamExt;
use wiremock::matchers::method;
use wiremock::{Mock, MockServer, ResponseTemplate};

use super::buffered_messages_tests::{bytewise, input};
use super::buffered_responses_tests::{actions, rule};
use super::*;
use crate::llm::policy::{Policy, ResponseGuard, StreamingResponseGuardPlan};
use crate::proxy::httpproxy::PolicyClient;
use crate::store::LLMResponsePolicies;
use crate::telemetry::log::GuardrailLog;
use crate::telemetry::metrics::GuardrailAction;

pub(super) const B: usize = 65536;
pub(super) fn tool(action: &str, builtin: &str) -> ResponseGuard {
	let mut guard = rule(action, builtin);
	guard.scope = vec![ContentScope::ToolInput];
	guard
}
pub(super) fn call(index: u32, arguments: &str, initial: bool) -> Value {
	if initial {
		json!({"index":index,"id":format!("call-{index}"),"type":"function","function":{"name":format!("lookup_{index}"),"arguments":arguments}})
	} else {
		json!({"index":index,"function":{"arguments":arguments}})
	}
}
pub(super) fn choice(index: u32, calls: Vec<Value>, finish: bool) -> Value {
	json!({"index":index,"delta":{"role":"assistant","tool_calls":calls},"finish_reason":if finish {json!("tool_calls")}else{Value::Null}})
}
pub(super) fn event(choices: Vec<Value>) -> Value {
	json!({"id":"chat-tools","model":"tool-model","object":"chat.completion.chunk","created":1,"choices":choices})
}
pub(super) fn transcript(arguments: &str, cut: usize) -> Vec<Value> {
	vec![
		event(vec![choice(
			0,
			vec![call(0, &arguments[..cut], true)],
			false,
		)]),
		event(vec![choice(
			0,
			vec![call(0, &arguments[cut..], false)],
			true,
		)]),
	]
}
pub(super) fn wire(events: &[Value]) -> Bytes {
	let mut bytes = String::from("\u{feff}: tool envelope\r\n\r\n");
	for event in events {
		bytes.push_str(&format!("data: {event}\r\n\r\n"));
	}
	bytes.push_str("data: [DONE]\r\n\r\n");
	Bytes::from(bytes)
}
pub(super) fn parsed(bytes: &Bytes) -> Vec<Value> {
	std::str::from_utf8(bytes)
		.unwrap()
		.lines()
		.filter_map(|line| line.strip_prefix("data: "))
		.filter(|data| *data != "[DONE]")
		.map(|data| serde_json::from_str(data).unwrap())
		.collect()
}
pub(super) fn arguments(bytes: &Bytes) -> BTreeMap<(u64, u64), String> {
	let mut result = BTreeMap::<(u64, u64), String>::new();
	for event in parsed(bytes) {
		for choice in event["choices"].as_array().into_iter().flatten() {
			for call in choice["delta"]["tool_calls"]
				.as_array()
				.into_iter()
				.flatten()
			{
				if let Some(value) = call["function"]["arguments"].as_str() {
					result
						.entry((
							choice["index"].as_u64().unwrap(),
							call["index"].as_u64().unwrap(),
						))
						.or_default()
						.push_str(value);
				}
			}
		}
	}
	result
}
pub(super) fn canonical(arguments: Value, content: Option<&str>) -> Value {
	let mut message = json!({"role":"assistant","tool_calls":[{"id":"call-0","type":"function","function":{"name":"lookup_0","arguments":arguments}}]});
	if let Some(content) = content {
		message["content"] = json!(content);
	}
	json!({"id":"chat-tools","model":"tool-model","object":"chat.completion","created":1,"choices":[{"index":0,"message":message,"finish_reason":"tool_calls"}]})
}
pub(super) async fn oracle(
	guards: &[ResponseGuard],
	canonical: Value,
) -> (Value, Vec<GuardrailAction>, Option<u16>) {
	// The old complete visitor already traverses genuine JSON values. Supplying an
	// authored tree is intentional; it does not parse an encoded argument string.
	let mut response: completions::Response = serde_json::from_value(canonical).unwrap();
	let guards = guards.to_vec();
	let log = GuardrailLog::default();
	let context = crate::cel::LLMContext::from_llm_info(
		agent_llm::LLMInfo::new(llm_request_with_tokens(Some(2)), Default::default()),
		None,
	);
	let rejected = Policy::apply_response_prompt_guard(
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
		rejected.map(|r| r.status().as_u16()),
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
	custom_provider(custom::ProviderFormat::Completions)
		.process_streaming(
			client.clone(),
			llm_request_with_tokens(Some(2)),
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
async fn output(
	client: &PolicyClient,
	guards: Vec<ResponseGuard>,
	parts: Vec<Bytes>,
) -> (u16, Bytes, Vec<GuardrailAction>) {
	let log = GuardrailLog::default();
	let seen = Arc::new(Mutex::new(vec![]));
	let response = run(client, guards, input(parts), B, log.clone(), seen.clone())
		.await
		.unwrap();
	assert!(seen.lock().unwrap().is_empty());
	let status = response.status().as_u16();
	let bytes = response.into_body().collect().await.unwrap().to_bytes();
	let outcomes = actions(&log);
	assert_eq!(
		seen.lock().unwrap().as_slice(),
		std::slice::from_ref(&outcomes)
	);
	(status, bytes, outcomes)
}
pub(super) fn without_arguments(mut events: Vec<Value>) -> Vec<Value> {
	for event in &mut events {
		for choice in event["choices"].as_array_mut().into_iter().flatten() {
			for call in choice["delta"]["tool_calls"]
				.as_array_mut()
				.into_iter()
				.flatten()
			{
				if call["function"].get("arguments").is_some() {
					call["function"]["arguments"] = Value::Null;
				}
			}
		}
	}
	events
}

#[tokio::test]
async fn buffered_chat_tools_all_detectors_actions_and_argument_cuts_match_decoded_leaf_oracle() {
	let client = crate::test_helpers::policy_client();
	for (builtin, secret) in [
		("email", "alice@example.com"),
		("ssn", "123-45-6789"),
		("caSin", "123-456-789"),
		("creditCard", "4111-1111-1111-1111"),
		("phoneNumber", "212-555-0100"),
	] {
		let tree = json!({"nested":[{"value":secret}],"count":2,"enabled":true,"nothing":null});
		let encoded = serde_json::to_string(&tree).unwrap();
		for action in ["mask", "reject", "audit"] {
			let guards = vec![tool(action, builtin)];
			let (expected, wanted, rejected) = oracle(&guards, canonical(tree.clone(), None)).await;
			for cut in 0..=encoded.len() {
				let values = transcript(&encoded, cut);
				let source = wire(&values);
				let (status, actual, outcomes) = output(
					&client,
					guards.clone(),
					if cut % 2 == 0 {
						vec![source.clone()]
					} else {
						bytewise(&source)
					},
				)
				.await;
				assert_eq!(outcomes, wanted, "{builtin}/{action}/{cut}");
				if rejected.is_some() {
					assert_eq!(status, 451);
					assert_eq!(actual.as_ref(), b"native blocked");
				} else {
					assert_eq!(status, 200);
					let decoded: Value = serde_json::from_str(&arguments(&actual)[&(0, 0)]).unwrap();
					assert_eq!(
						decoded,
						expected["choices"][0]["message"]["tool_calls"][0]["function"]["arguments"]
					);
					assert_eq!(
						without_arguments(parsed(&actual)),
						without_arguments(values)
					);
					if action == "audit" {
						assert_eq!(actual, source);
					}
				}
			}
		}
	}
}

#[tokio::test]
async fn buffered_chat_tools_escaped_unicode_and_custom_regex_decode_once_and_keep_valid_json() {
	let client = crate::test_helpers::policy_client();
	let encoded = r#"{"email":"alice\u0040example.com","unicode":"\ud83d\ude00 café","nested_json":"{\"city\":\"Paris\"}"}"#;
	let tree: Value = serde_json::from_str(encoded).unwrap();
	let guards = vec![
		tool("mask", "email"),
		serde_json::from_value(
			json!({"scope":["toolInput"],"regex":{"action":"mask","rules":[{"pattern":"😀|café|Paris"}]}}),
		)
		.unwrap(),
	];
	let (expected, wanted, _) = oracle(&guards, canonical(tree, None)).await;
	for cut in (0..=encoded.len()).filter(|cut| encoded.is_char_boundary(*cut)) {
		let source = wire(&transcript(encoded, cut));
		let (_, actual, outcomes) = output(&client, guards.clone(), bytewise(&source)).await;
		assert_eq!(outcomes, wanted);
		assert_eq!(
			serde_json::from_str::<Value>(&arguments(&actual)[&(0, 0)]).unwrap(),
			expected["choices"][0]["message"]["tool_calls"][0]["function"]["arguments"]
		);
	}
	let (_, legacy_outcomes, _) =
		oracle(&[tool("mask", "email")], canonical(json!(encoded), None)).await;
	assert_eq!(
		legacy_outcomes,
		[GuardrailAction::Allow],
		"ordinary opaque Chat argument strings are intentionally not decoded by the legacy visitor"
	);
	let source = wire(&transcript(r#"{"text":"😀 safe"}"#, 9));
	for cut in 0..=source.len() {
		let (_, actual, outcomes) = output(
			&client,
			vec![tool("audit", "email")],
			vec![source.slice(..cut), source.slice(cut..)],
		)
		.await;
		assert_eq!(actual, source);
		assert_eq!(outcomes, [GuardrailAction::Allow]);
	}
}

#[tokio::test]
async fn buffered_chat_tools_keys_numbers_sibling_leaves_and_other_scopes_are_not_joined() {
	let client = crate::test_helpers::policy_client();
	for tree in [
		json!({"alice@example.com":"safe","card":4111111111111111u64,"halves":["alice@","example.com"],"empty":"","json_looking":r#"{"email":"alice\u0040example.com"}"#}),
		json!(["alice@", "example.com"]),
		json!({}),
		json!([]),
		json!(7),
		json!(false),
		Value::Null,
		json!("safe"),
		json!(""),
	] {
		let encoded = serde_json::to_string(&tree).unwrap();
		let mut values = transcript(&encoded, encoded.len() / 2);
		values[0]["choices"][0]["delta"]["content"] = json!("message@example.com");
		let source = wire(&values);
		let (_, actual, outcomes) = output(
			&client,
			vec![tool("mask", "email"), tool("mask", "creditCard")],
			bytewise(&source),
		)
		.await;
		assert_eq!(actual, source);
		assert_eq!(outcomes, [GuardrailAction::Allow, GuardrailAction::Allow]);
	}
	let encoded = r#"{"email":"alice@example.com"}"#;
	let source = wire(&transcript(encoded, 8));
	let (_, actual, outcomes) =
		output(&client, vec![rule("mask", "email")], vec![source.clone()]).await;
	assert_eq!(actual, source);
	assert_eq!(
		outcomes,
		[GuardrailAction::Allow],
		"messages-only never opts into decoded tools"
	);
}

#[tokio::test]
async fn buffered_chat_tools_sparse_interleaved_calls_and_choices_keep_identity() {
	let client = crate::test_helpers::policy_client();
	let values = vec![
		event(vec![
			choice(
				4,
				vec![
					call(9, r#"{"email":"alice@"#, true),
					call(2, r#"{"first":"alice@"#, true),
				],
				false,
			),
			choice(0, vec![call(9, r#"{"email":"bob@"#, true)], false),
		]),
		event(vec![
			choice(0, vec![call(9, r#"example.net"}"#, false)], true),
			choice(
				4,
				vec![
					call(2, r#"","second":"example.com"}"#, false),
					call(9, r#"example.com"}"#, false),
				],
				true,
			),
		]),
	];
	let source = wire(&values);
	let (_, actual, outcomes) = output(&client, vec![tool("mask", "email")], bytewise(&source)).await;
	let args = arguments(&actual);
	assert_eq!(
		serde_json::from_str::<Value>(&args[&(4, 9)]).unwrap(),
		json!({"email":"<EMAIL_ADDRESS>"})
	);
	assert_eq!(
		serde_json::from_str::<Value>(&args[&(0, 9)]).unwrap(),
		json!({"email":"<EMAIL_ADDRESS>"})
	);
	assert_eq!(
		serde_json::from_str::<Value>(&args[&(4, 2)]).unwrap(),
		json!({"first":"alice@","second":"example.com"})
	);
	assert_eq!(
		without_arguments(parsed(&actual)),
		without_arguments(values)
	);
	assert_eq!(outcomes, [GuardrailAction::Mask]);
}

#[tokio::test]
async fn buffered_chat_tools_ordered_scopes_share_one_guard_loop_and_configured_winner() {
	let client = crate::test_helpers::policy_client();
	let tree = json!({"contact":"123456789@example.com"});
	let encoded = serde_json::to_string(&tree).unwrap();
	let mut values = transcript(&encoded, 11);
	values[0]["choices"][0]["delta"]["content"] = json!("message@example.net");
	for guards in [
		vec![
			tool("mask", "ssn"),
			tool("mask", "email"),
			rule("audit", "email"),
		],
		vec![
			tool("mask", "email"),
			tool("reject", "email"),
			rule("mask", "email"),
		],
		vec![tool("reject", "ssn"), rule("reject", "email")],
		vec![rule("reject", "email"), tool("reject", "ssn")],
		{
			let mut guard = tool("mask", "email");
			guard.scope.push(ContentScope::Messages);
			vec![guard, tool("audit", "email")]
		},
	] {
		let (expected, wanted, rejected) = oracle(
			&guards,
			canonical(tree.clone(), Some("message@example.net")),
		)
		.await;
		let (status, actual, outcomes) = output(&client, guards, bytewise(&wire(&values))).await;
		assert_eq!(outcomes, wanted);
		if rejected.is_some() {
			assert_eq!(status, 451);
		} else {
			assert_eq!(
				serde_json::from_str::<Value>(&arguments(&actual)[&(0, 0)]).unwrap(),
				expected["choices"][0]["message"]["tool_calls"][0]["function"]["arguments"]
			);
			let message: String = parsed(&actual)
				.iter()
				.filter_map(|v| v["choices"][0]["delta"]["content"].as_str())
				.collect();
			assert_eq!(
				message,
				expected["choices"][0]["message"]["content"]
					.as_str()
					.unwrap()
			);
		}
	}
	let mut first = tool("reject", "ssn");
	first.rejection.body = Bytes::from_static(b"earlier tool winner");
	let (status, bytes, outcomes) = output(
		&client,
		vec![first, rule("reject", "email")],
		bytewise(&wire(&values)),
	)
	.await;
	assert_eq!(status, 451);
	assert_eq!(bytes.as_ref(), b"earlier tool winner");
	assert_eq!(outcomes, [GuardrailAction::Reject]);
}

#[tokio::test]
async fn buffered_chat_tools_signed_calls_reject_mask_without_changing_identity_or_signature() {
	let client = crate::test_helpers::policy_client();
	let encoded = r#"{"email":"alice@example.com"}"#;
	for placement in ["call", "function", "nested", "encoded_id", "late_nested"] {
		let mut values = transcript(encoded, 12);
		let event_index = usize::from(placement == "late_nested");
		let target = &mut values[event_index]["choices"][0]["delta"]["tool_calls"][0];
		match placement {
			"call" => target["thought_signature"] = json!("opaque-signature"),
			"function" => target["function"]["signature"] = json!("opaque-signature"),
			"encoded_id" => target["id"] = json!("call-0__thought__opaque-signature"),
			_ => target["extra_content"] = json!({"google":{"thought_signature":"opaque-signature"}}),
		}
		for action in ["mask", "audit"] {
			let source = wire(&values);
			let (status, actual, outcomes) =
				output(&client, vec![tool(action, "email")], bytewise(&source)).await;
			if action == "mask" {
				assert_eq!(status, 451);
				assert_eq!(actual.as_ref(), b"native blocked");
				assert_eq!(outcomes, [GuardrailAction::Reject]);
			} else {
				assert_eq!(status, 200);
				assert_eq!(actual, source);
				assert_eq!(outcomes, [GuardrailAction::Audit]);
			}
		}
	}
	let mut safe = call(0, r#"{"value":"safe"}"#, true);
	safe["extra_content"] = json!({"google":{"thought_signature":"opaque"}});
	let values = vec![event(vec![choice(
		0,
		vec![safe.clone(), call(7, encoded, true)],
		true,
	)])];
	let (_, actual, outcomes) =
		output(&client, vec![tool("mask", "email")], vec![wire(&values)]).await;
	assert_eq!(
		parsed(&actual)[0]["choices"][0]["delta"]["tool_calls"][0],
		safe
	);
	assert_eq!(
		serde_json::from_str::<Value>(&arguments(&actual)[&(0, 7)]).unwrap(),
		json!({"email":"<EMAIL_ADDRESS>"})
	);
	assert_eq!(outcomes, [GuardrailAction::Mask]);
}

#[tokio::test]
async fn buffered_chat_tools_malformed_arguments_and_identity_fail_before_any_guard_outcome() {
	let client = crate::test_helpers::policy_client();
	let mut fixtures: Vec<Vec<Value>> = vec![];
	for args in [
		"",
		r#"{"email":"alice@example.com""#,
		r#"{"a":1,"a":2}"#,
		r#"{"a":1,"\u0061":2}"#,
		r#"{"x":"\ud800"}"#,
		r#"{"x":"\q"}"#,
		"{} []",
		"NaN",
	] {
		fixtures.push(transcript(args, args.len() / 2));
	}
	let deep = format!("{}0{}", "[".repeat(130), "]".repeat(130));
	fixtures.push(transcript(&deep, 1));
	for mode in [
		"missing_id",
		"missing_name",
		"missing_type",
		"missing_arguments",
		"conflicting_id",
		"conflicting_name",
		"wrong_type",
		"duplicate_index",
		"missing_index",
		"after_finish",
		"custom",
	] {
		let mut values = transcript(r#"{"email":"alice@example.com"}"#, 12);
		let initial = &mut values[0]["choices"][0]["delta"]["tool_calls"][0];
		match mode {
			"missing_id" => {
				initial.as_object_mut().unwrap().remove("id");
			},
			"missing_name" => {
				initial["function"].as_object_mut().unwrap().remove("name");
			},
			"missing_type" => {
				initial.as_object_mut().unwrap().remove("type");
			},
			"missing_arguments" => {
				for value in &mut values {
					value["choices"][0]["delta"]["tool_calls"][0]["function"]
						.as_object_mut()
						.unwrap()
						.remove("arguments");
				}
			},
			"conflicting_id" => {
				values[1]["choices"][0]["delta"]["tool_calls"][0]["id"] = json!("different")
			},
			"conflicting_name" => {
				values[1]["choices"][0]["delta"]["tool_calls"][0]["function"]["name"] = json!("different")
			},
			"wrong_type" => initial["type"] = json!("unknown"),
			"duplicate_index" => {
				let duplicate = initial.clone();
				values[0]["choices"][0]["delta"]["tool_calls"]
					.as_array_mut()
					.unwrap()
					.push(duplicate);
			},
			"missing_index" => {
				initial.as_object_mut().unwrap().remove("index");
			},
			"after_finish" => values[0]["choices"][0]["finish_reason"] = json!("tool_calls"),
			"custom" => {
				*initial = json!({"index":0,"id":"custom","type":"custom","custom":{"name":"run","input":"alice@example.com"}});
			},
			_ => unreachable!(),
		}
		fixtures.push(values);
	}
	for (index, values) in fixtures.into_iter().enumerate() {
		let log = GuardrailLog::default();
		let seen = Arc::new(Mutex::new(vec![]));
		let result = run(
			&client,
			vec![tool("audit", "email")],
			input(bytewise(&wire(&values))),
			B,
			log.clone(),
			seen.clone(),
		)
		.await;
		assert!(result.is_err(), "invalid fixture {index} was admitted");
		assert!(actions(&log).is_empty());
		assert_eq!(*seen.lock().unwrap(), [vec![]]);
	}
	// A complete JSON prefix does not seal an argument: the later second root must fail.
	let values = vec![
		event(vec![choice(0, vec![call(0, "{}", true)], false)]),
		event(vec![choice(0, vec![call(0, "[]", false)], true)]),
	];
	let result = run(
		&client,
		vec![tool("audit", "email")],
		input(vec![wire(&values)]),
		B,
		GuardrailLog::default(),
		Arc::new(Mutex::new(vec![])),
	)
	.await;
	assert!(result.is_err());
}

#[tokio::test]
async fn buffered_chat_tools_noop_wire_null_identity_continuation_and_done_sealing_are_exact() {
	let client = crate::test_helpers::policy_client();
	let encoded = " { \"email\" : \"safe\", \"n\" : 1.00 } ";
	let mut values = transcript(encoded, 13);
	let call = &mut values[1]["choices"][0]["delta"]["tool_calls"][0];
	call["id"] = Value::Null;
	call["type"] = Value::Null;
	call["function"]["name"] = Value::Null;
	for finish in [true, false] {
		let mut values = values.clone();
		if !finish {
			values[1]["choices"][0]["finish_reason"] = Value::Null;
		}
		let source = wire(&values);
		let (_, actual, outcomes) =
			output(&client, vec![tool("mask", "email")], bytewise(&source)).await;
		assert_eq!(actual, source);
		assert_eq!(arguments(&actual)[&(0, 0)], encoded);
		assert_eq!(outcomes, [GuardrailAction::Allow]);
	}
	let source = wire(&transcript(encoded, 13));
	let cutoff = source.len() - b"data: [DONE]\r\n\r\n".len();
	let (_, actual, outcomes) = output(
		&client,
		vec![tool("audit", "email")],
		vec![source.slice(..cutoff)],
	)
	.await;
	assert_eq!(actual, source.slice(..cutoff));
	assert_eq!(outcomes, [GuardrailAction::Allow]);
}

#[tokio::test]
async fn buffered_chat_tools_messages_remote_mutation_then_local_tools_preserves_scope() {
	let client = crate::test_helpers::policy_client();
	let mock = MockServer::start().await;
	Mock::given(method("POST")).respond_with(ResponseTemplate::new(200).set_body_json(json!({"action":{"body":{"choices":[{"message":{"role":"assistant","content":"remote sanitized"}}]}}}))).expect(1).mount(&mock).await;
	let remote: ResponseGuard =
		serde_json::from_value(json!({"webhook":{"target":{"host":mock.address().to_string()}}}))
			.unwrap();
	let mut values = transcript(r#"{"email":"tool@example.com"}"#, 9);
	values[0]["choices"][0]["delta"]["content"] = json!("message@example.com");
	let (status, actual, outcomes) = output(
		&client,
		vec![remote, tool("mask", "email")],
		bytewise(&wire(&values)),
	)
	.await;
	assert_eq!(status, 200);
	assert_eq!(outcomes, [GuardrailAction::Mask, GuardrailAction::Mask]);
	assert_eq!(
		serde_json::from_str::<Value>(&arguments(&actual)[&(0, 0)]).unwrap(),
		json!({"email":"<EMAIL_ADDRESS>"})
	);
	let messages: String = parsed(&actual)
		.iter()
		.filter_map(|v| v["choices"][0]["delta"]["content"].as_str())
		.collect();
	assert_eq!(messages, "remote sanitized");
	let requests = mock.received_requests().await.unwrap();
	let body: Value = serde_json::from_slice(&requests[0].body).unwrap();
	assert_eq!(
		body["body"]["choices"][0]["message"]["content"],
		"message@example.com"
	);
	assert!(!String::from_utf8_lossy(&requests[0].body).contains("tool@example.com"));
}

#[tokio::test]
async fn buffered_chat_tools_wire_and_growth_budgets_fail_atomically_and_cancellation_drops_owner()
{
	let client = crate::test_helpers::policy_client();
	let encoded = r#"{"email":"safe"}"#;
	let source = wire(&transcript(encoded, 7));
	let log = GuardrailLog::default();
	let exact = run(
		&client,
		vec![tool("audit", "email")],
		input(vec![source.clone()]),
		source.len(),
		log.clone(),
		Arc::new(Mutex::new(vec![])),
	)
	.await
	.unwrap();
	assert_eq!(
		exact.into_body().collect().await.unwrap().to_bytes(),
		source
	);
	assert_eq!(actions(&log), [GuardrailAction::Allow]);
	let log = GuardrailLog::default();
	assert!(
		run(
			&client,
			vec![tool("audit", "email")],
			input(vec![source.clone()]),
			source.len() - 1,
			log.clone(),
			Arc::new(Mutex::new(vec![]))
		)
		.await
		.is_err()
	);
	assert!(actions(&log).is_empty());
	let long = serde_json::to_string(&json!({"x":"x".repeat(256)})).unwrap();
	let source = wire(&transcript(&long, 2));
	let expand: ResponseGuard = serde_json::from_value(
		json!({"scope":["toolInput"],"regex":{"action":"mask","rules":[{"pattern":"x"}]}}),
	)
	.unwrap();
	let log = GuardrailLog::default();
	assert!(
		run(
			&client,
			vec![expand],
			input(vec![source.clone()]),
			source.len(),
			log.clone(),
			Arc::new(Mutex::new(vec![]))
		)
		.await
		.is_err()
	);
	assert!(!actions(&log).contains(&GuardrailAction::Allow));
	let values = transcript(r#"{"email":"alice@example.com"}"#, 12);
	let source = wire(&values);
	let prefix = source.slice(..source.len() - b"data: [DONE]\r\n\r\n".len());
	let log = GuardrailLog::default();
	let seen = Arc::new(Mutex::new(vec![]));
	{
		let source = crate::http::RawBody::from_stream(
			futures_util::stream::iter([Ok::<_, std::io::Error>(prefix)])
				.chain(futures_util::stream::pending()),
		);
		let pending = run(
			&client,
			vec![tool("mask", "email")],
			source,
			B,
			log.clone(),
			seen.clone(),
		);
		tokio::pin!(pending);
		assert!(
			tokio::time::timeout(Duration::from_millis(25), &mut pending)
				.await
				.is_err()
		);
		assert!(actions(&log).is_empty());
		assert!(seen.lock().unwrap().is_empty());
	}
	assert_eq!(*seen.lock().unwrap(), [Vec::<GuardrailAction>::new()]);
}

#[tokio::test]
async fn buffered_chat_tools_mask_preserves_raw_numeric_tokens_keys_and_whitespace() {
	let client = crate::test_helpers::policy_client();
	let encoded = r#" {
  "18446744073709551617" : 18446744073709551617,
  "decimal" : 0.123456789012345678901234567890,
  "exponent" : 1.2345678901234567890123456789e+120,
  "negative_zero" : -0,
  "scaled_zero" : -0.000e-12,
  "alice@example.com" : "key remains unchanged",
  "email" : "alice@example.com"
} "#;
	let expected = encoded.replace(
		r#""email" : "alice@example.com""#,
		r#""email" : "<EMAIL_ADDRESS>""#,
	);
	for cut in [0, 25, encoded.len()] {
		let values = transcript(encoded, cut);
		let (status, actual, outcomes) = output(
			&client,
			vec![tool("mask", "email")],
			bytewise(&wire(&values)),
		)
		.await;
		assert_eq!(status, 200);
		// Comparing parsed Values would round both the original and result and miss
		// corruption. Every untouched argument byte, including numeric spelling, is fixed.
		assert_eq!(arguments(&actual)[&(0, 0)], expected);
		assert_eq!(
			without_arguments(parsed(&actual)),
			without_arguments(values)
		);
		assert_eq!(outcomes, [GuardrailAction::Mask]);
	}
}

#[tokio::test]
async fn buffered_chat_tools_prior_shrink_allows_later_message_growth_within_final_budget() {
	const LIMIT: usize = 2800;
	let client = crate::test_helpers::policy_client();
	let email = format!("{}@example.com", "a".repeat(1500));
	let encoded = serde_json::to_string(&json!({"email":email})).unwrap();
	let mut values = transcript(&encoded, 700);
	values[0]["choices"][0]["delta"]["content"] = json!("x".repeat(250));
	let source = wire(&values);
	assert!(source.len() <= LIMIT);
	let collected =
		crate::llm::policy::buffered_chat::collect_with_tools(&mut input(vec![source.clone()]), LIMIT)
			.await
			.unwrap();
	let original = serde_json::to_value(&collected.response).unwrap();
	assert!(serde_json::to_vec(&original).unwrap().len() <= LIMIT);
	let mut stale = original;
	let masked_message = "<masked>".repeat(250);
	stale["choices"][0]["message"]["content"] = json!(masked_message);
	assert!(
		serde_json::to_vec(&stale).unwrap().len() > LIMIT,
		"fixture must exceed B only when original tool arguments remain in the temporary typed view"
	);
	let grow: ResponseGuard =
		serde_json::from_value(json!({"regex":{"action":"mask","rules":[{"pattern":"x"}]}})).unwrap();
	let log = GuardrailLog::default();
	let seen = Arc::new(Mutex::new(vec![]));
	let response = run(
		&client,
		vec![tool("mask", "email"), grow],
		input(bytewise(&source)),
		LIMIT,
		log.clone(),
		seen.clone(),
	)
	.await
	.unwrap();
	assert_eq!(response.status(), 200);
	let actual = response.into_body().collect().await.unwrap().to_bytes();
	assert!(
		actual.len() <= LIMIT,
		"temporary staging must not relax final wire B"
	);
	assert_eq!(
		serde_json::from_str::<Value>(&arguments(&actual)[&(0, 0)]).unwrap(),
		json!({"email":"<EMAIL_ADDRESS>"})
	);
	let message: String = parsed(&actual)
		.iter()
		.filter_map(|v| v["choices"][0]["delta"]["content"].as_str())
		.collect();
	assert_eq!(message, masked_message);
	let final_response =
		crate::llm::policy::buffered_chat::collect_with_tools(&mut input(vec![actual]), LIMIT)
			.await
			.unwrap();
	assert!(serde_json::to_vec(&final_response.response).unwrap().len() <= LIMIT);
	assert_eq!(
		actions(&log),
		[GuardrailAction::Mask, GuardrailAction::Mask]
	);
	assert_eq!(
		*seen.lock().unwrap(),
		[vec![GuardrailAction::Mask, GuardrailAction::Mask]]
	);
}
