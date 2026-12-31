//! Buffered tool-input protection reaches real native and converted Chat routes.
use agentgateway::llm::custom;

use super::llm_streaming_ssn::provider;
use crate::common::prelude::*;

pub(super) fn request() -> Vec<u8> {
	serde_json::to_vec(&json!({"model":"test-model","stream":true,"messages":[{"role":"user","content":"look up contact"}]})).unwrap()
}
pub(super) fn event(value: Value) -> bytes::Bytes {
	bytes::Bytes::from(format!("data: {value}\n\n"))
}
pub(super) fn chat(arguments: &str, initial: bool, finish: bool) -> bytes::Bytes {
	let call = if initial {
		json!({"index":0,"id":"call-http","type":"function","function":{"name":"lookup","arguments":arguments}})
	} else {
		json!({"index":0,"function":{"arguments":arguments}})
	};
	event(
		json!({"id":"chat-tools-http","object":"chat.completion.chunk","created":1,"model":"served-tools","choices":[{"index":0,"delta":{"role":"assistant","tool_calls":[call]},"finish_reason":if finish {json!("tool_calls")}else{Value::Null}}]}),
	)
}
pub(super) fn guard(action: &str) -> Value {
	json!({"scope":["toolInput"],"regex":{"action":action,"rules":[{"builtin":"email"}]},"rejection":{"status":451,"body":"tool blocked"}})
}
pub(super) fn native() -> (Vec<bytes::Bytes>, bytes::Bytes) {
	(
		vec![chat(r#"{"email":"alice\u0040"#, true, false)],
		bytes::Bytes::from(
			[
				chat(r#"example.com"}"#, false, true),
				bytes::Bytes::from_static(b"data: [DONE]\n\n"),
			]
			.concat(),
		),
	)
}
pub(super) fn messages() -> (Vec<bytes::Bytes>, bytes::Bytes) {
	use super::llm_buffered_messages::event as message;
	let before = vec![
		message(
			json!({"type":"message_start","message":{"id":"msg-tools","type":"message","role":"assistant","model":"served-tools","content":[],"stop_reason":null,"stop_sequence":null,"usage":{"input_tokens":2,"output_tokens":0}}}),
		),
		message(
			json!({"type":"content_block_start","index":0,"content_block":{"type":"tool_use","id":"call-http","name":"lookup","input":{}}}),
		),
		message(
			json!({"type":"content_block_delta","index":0,"delta":{"type":"input_json_delta","partial_json":"{\"email\":\"alice\\u0040"}}),
		),
	];
	let after=bytes::Bytes::from([
        message(json!({"type":"content_block_delta","index":0,"delta":{"type":"input_json_delta","partial_json":"example.com\"}"}})),
        message(json!({"type":"content_block_stop","index":0})),
        message(json!({"type":"message_delta","delta":{"stop_reason":"tool_use"},"usage":{"output_tokens":5}})),
        message(json!({"type":"message_stop"})),
    ].concat());
	(before, after)
}
pub(super) fn args(bytes: &[u8]) -> (String, Vec<Value>) {
	let events: Vec<Value> = std::str::from_utf8(bytes)
		.unwrap()
		.lines()
		.filter_map(|line| line.strip_prefix("data: "))
		.filter(|data| *data != "[DONE]")
		.map(|data| serde_json::from_str(data).unwrap())
		.collect();
	let calls: Vec<Value> = events
		.iter()
		.flat_map(|v| v["choices"].as_array().into_iter().flatten())
		.flat_map(|c| c["delta"]["tool_calls"].as_array().into_iter().flatten())
		.cloned()
		.collect();
	let arguments = calls
		.iter()
		.filter_map(|v| v["function"]["arguments"].as_str())
		.collect();
	(arguments, calls)
}
async fn gateway(
	addr: std::net::SocketAddr,
	format: custom::ProviderFormat,
	guards: Value,
	mode: &str,
	timeout: Option<&str>,
) -> (TestBind, MemoryClient) {
	let mut bind = setup_proxy_test("{}")
		.unwrap()
		.with_bind(simple_bind())
		.with_raw_backend(custom_llm_backend(
			"buffered-tools",
			SimpleBackendReference::InlineBackend(Target::Address(addr)),
			vec![format],
		))
		.with_route(basic_named_route("/buffered-tools".into()));
	let mut policy = json!({"ai":{"routes":{"/v1/chat/completions":"completions"},"promptGuard":{"streaming":mode,"response":guards}}});
	if let Some(timeout) = timeout {
		policy["timeout"] = json!({"requestTimeout":timeout});
	}
	bind.attach_route_policy(policy).await;
	let io = bind.serve_http(BIND_KEY);
	(bind, io)
}

#[rstest::rstest]
#[case::native_mask(false, "mask")]
#[case::native_reject(false, "reject")]
#[case::native_audit(false, "audit")]
#[case::converted_mask(true, "mask")]
#[case::converted_reject(true, "reject")]
#[case::converted_audit(true, "audit")]
#[tokio::test]
async fn buffered_chat_tools_http_native_and_converted_arguments_wait_for_valid_completion(
	#[case] converted: bool,
	#[case] action: &str,
) {
	let (before, after) = if converted { messages() } else { native() };
	let original = [before.concat(), after.to_vec()].concat();
	let (addr, release, started, server) = provider(before, after).await;
	let (_bind, io) = gateway(
		addr,
		if converted {
			custom::ProviderFormat::Messages
		} else {
			custom::ProviderFormat::Completions
		},
		json!([guard(action)]),
		"Buffered",
		Some("10s"),
	)
	.await;
	let result = tokio::time::timeout(Duration::from_secs(15), async {
		let response = RequestBuilder::new(Method::POST, "http://lo/v1/chat/completions")
			.body(request())
			.send(io);
		tokio::pin!(response);
		tokio::select! {
				_ = started => {},
				_ = &mut response => panic!("headers escaped before complete argument JSON"),
		}
		assert!(
			tokio::time::timeout(Duration::from_millis(40), &mut response)
				.await
				.is_err()
		);
		release.send(()).unwrap();
		let response = response.await.unwrap();
		let status = response.status();
		let bytes = read_body_raw(response.into_body()).await;
		(status, bytes)
	})
	.await;
	server.abort();
	let _ = server.await;
	let (status, bytes) = result.expect("Buffered tools must finish after source resumes");
	if action == "reject" {
		assert_eq!(status, 451);
		assert_eq!(bytes.as_ref(), b"tool blocked");
	} else {
		assert_eq!(status, 200);
		let (arguments, calls) = args(&bytes);
		let value: Value = serde_json::from_str(&arguments).unwrap();
		assert_eq!(
			value,
			json!({"email":if action=="mask" {"<EMAIL_ADDRESS>"}else{"alice@example.com"}})
		);
		assert!(calls.iter().any(|call| call["id"] == "call-http"));
		assert!(
			calls
				.iter()
				.any(|call| call["function"]["name"] == "lookup")
		);
		if action == "audit" && !converted {
			assert_eq!(bytes.as_ref(), original);
		}
		if action == "mask" {
			assert!(!String::from_utf8_lossy(&bytes).contains("alice"));
		}
		assert!(String::from_utf8_lossy(&bytes).contains("data: [DONE]"));
	}
}

#[tokio::test]
async fn buffered_chat_tools_http_rejection_cel_keeps_original_context_and_guard_identity() {
	let mock = MockServer::start().await;
	let (before, after) = native();
	Mock::given(wiremock::matchers::method("POST"))
		.respond_with(ResponseTemplate::new(200).set_body_raw(
			[before.concat(), after.to_vec()].concat(),
			"text/event-stream",
		))
		.expect(1)
		.mount(&mock)
		.await;
	let mut guard = guard("reject");
	guard["rejection"] = json!({"status":451,"bodyExpression":"request.headers['x-tenant'] + ':' + llm.requestModel + ':' + llm.responseModel + ':' + guardrails[0].guard"});
	let (_bind, io) = gateway(
		*mock.address(),
		custom::ProviderFormat::Completions,
		json!([guard]),
		"Buffered",
		Some("10s"),
	)
	.await;
	let response = RequestBuilder::new(Method::POST, "http://lo/v1/chat/completions")
		.header("x-tenant", "tenant")
		.body(request())
		.send(io)
		.await
		.unwrap();
	assert_eq!(response.status(), 451);
	assert_eq!(
		read_body_raw(response.into_body()).await.as_ref(),
		b"tenant:test-model:served-tools:regex"
	);
}

#[tokio::test]
async fn buffered_chat_tools_http_absolute_deadline_does_not_release_partial_argument() {
	let (before, after) = native();
	let (addr, release, _started, server) = provider(before, after).await;
	let (_bind, io) = gateway(
		addr,
		custom::ProviderFormat::Completions,
		json!([guard("mask")]),
		"Buffered",
		Some("100ms"),
	)
	.await;
	let response = tokio::time::timeout(
		Duration::from_secs(5),
		RequestBuilder::new(Method::POST, "http://lo/v1/chat/completions")
			.body(request())
			.send(io),
	)
	.await
	.unwrap()
	.unwrap();
	assert_eq!(response.status(), 504);
	let bytes = read_body_raw(response.into_body()).await;
	assert!(!String::from_utf8_lossy(&bytes).contains("alice"));
	drop(release);
	server.abort();
	let _ = server.await;
}

#[tokio::test]
async fn buffered_chat_tools_http_missing_deadline_rejects_before_provider() {
	let mock = MockServer::start().await;
	Mock::given(wiremock::matchers::method("POST"))
		.respond_with(ResponseTemplate::new(200))
		.expect(0)
		.mount(&mock)
		.await;
	let (_bind, io) = gateway(
		*mock.address(),
		custom::ProviderFormat::Completions,
		json!([guard("mask")]),
		"Buffered",
		None,
	)
	.await;
	let response = RequestBuilder::new(Method::POST, "http://lo/v1/chat/completions")
		.body(request())
		.send(io)
		.await
		.unwrap();
	assert_eq!(response.status(), 400);
	assert!(String::from_utf8_lossy(&read_body_raw(response.into_body()).await).contains("timeout"));
	assert!(mock.received_requests().await.unwrap().is_empty());
}

#[tokio::test]
async fn buffered_chat_tools_http_parseable_prefix_with_late_second_value_fails_atomically() {
	let before = vec![chat("{}", true, false)];
	let after = bytes::Bytes::from(
		[
			chat("[]", false, true),
			bytes::Bytes::from_static(b"data: [DONE]\n\n"),
		]
		.concat(),
	);
	let (addr, release, started, server) = provider(before, after).await;
	let (_bind, io) = gateway(
		addr,
		custom::ProviderFormat::Completions,
		json!([guard("audit")]),
		"Buffered",
		Some("10s"),
	)
	.await;
	let result = tokio::time::timeout(Duration::from_secs(15), async {
		let response = RequestBuilder::new(Method::POST, "http://lo/v1/chat/completions")
			.body(request())
			.send(io);
		tokio::pin!(response);
		tokio::select! {
				_ = started => {},
				_ = &mut response => panic!("parseable prefix is not a completed tool value"),
		}
		assert!(
			tokio::time::timeout(Duration::from_millis(40), &mut response)
				.await
				.is_err()
		);
		release.send(()).unwrap();
		response.await.unwrap()
	})
	.await;
	server.abort();
	let _ = server.await;
	let response = result.unwrap();
	assert_eq!(response.status(), 502);
	let bytes = read_body_raw(response.into_body()).await;
	assert!(!String::from_utf8_lossy(&bytes).contains("call-http"));
}

#[tokio::test]
async fn buffered_chat_tools_http_disabled_keeps_original_opaque_stream() {
	let mock = MockServer::start().await;
	let (before, after) = native();
	let original = [before.concat(), after.to_vec()].concat();
	Mock::given(wiremock::matchers::method("POST"))
		.respond_with(ResponseTemplate::new(200).set_body_raw(original.clone(), "text/event-stream"))
		.expect(1)
		.mount(&mock)
		.await;
	let (_bind, io) = gateway(
		*mock.address(),
		custom::ProviderFormat::Completions,
		json!([guard("mask")]),
		"Disabled",
		None,
	)
	.await;
	let response = RequestBuilder::new(Method::POST, "http://lo/v1/chat/completions")
		.body(request())
		.send(io)
		.await
		.unwrap();
	assert_eq!(response.status(), 200);
	assert_eq!(read_body_raw(response.into_body()).await.as_ref(), original);
}

#[rstest::rstest]
#[case::messages("messages")]
#[case::generate_content("generateContent")]
#[tokio::test]
async fn buffered_chat_tools_http_native_formats_reject_tool_scope_before_provider(
	#[case] format: &str,
) {
	let mock = MockServer::start().await;
	Mock::given(wiremock::matchers::method("POST"))
		.respond_with(ResponseTemplate::new(200))
		.expect(0)
		.mount(&mock)
		.await;
	let mut bind = setup_proxy_test("{}")
		.unwrap()
		.with_bind(simple_bind())
		.with_raw_backend(custom_llm_backend(
			"tool-native-preflight",
			SimpleBackendReference::InlineBackend(Target::Address(*mock.address())),
			vec![
				custom::ProviderFormat::Responses,
				custom::ProviderFormat::Messages,
				custom::ProviderFormat::GenerateContent,
			],
		))
		.with_route(basic_named_route("/tool-native-preflight".into()));
	bind.attach_route_policy(json!({"timeout":{"requestTimeout":"10s"},"ai":{"routes":{"/v1/responses":"responses","/v1/messages":"messages","/v1beta/models/test-model:streamGenerateContent":"generateContent"},"promptGuard":{"streaming":"Buffered","response":[guard("mask")]}}})).await;
	let io = bind.serve_http(BIND_KEY);
	let (path, body) = match format {
		"responses" => (
			"/v1/responses",
			json!({"model":"test-model","stream":true,"input":"hello"}),
		),
		"messages" => (
			"/v1/messages",
			json!({"model":"test-model","stream":true,"max_tokens":32,"messages":[{"role":"user","content":"hello"}]}),
		),
		_ => (
			"/v1beta/models/test-model:streamGenerateContent?alt=sse",
			json!({"contents":[{"role":"user","parts":[{"text":"hello"}]}]}),
		),
	};
	let response = RequestBuilder::new(Method::POST, &format!("http://lo{path}"))
		.body(serde_json::to_vec(&body).unwrap())
		.send(io)
		.await
		.unwrap();
	assert_eq!(response.status(), 400);
	let bytes = read_body_raw(response.into_body()).await;
	assert!(
		String::from_utf8_lossy(&bytes)
			.contains("Chat Completions and Responses function/custom tool input only")
	);
	assert!(mock.received_requests().await.unwrap().is_empty());
}
