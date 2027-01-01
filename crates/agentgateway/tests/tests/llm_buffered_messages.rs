//! Public Messages Buffered routes: gates prove headers wait for inspection.
use agentgateway::llm::{AIProvider, anthropic, custom, vertex};

use super::llm_streaming_ssn::{event as chat_event, provider};
use crate::common::prelude::*;

pub(super) fn request() -> Vec<u8> {
	serde_json::to_vec(&json!({"model":"claude-test","stream":true,"max_tokens":256,"messages":[{"role":"user","content":"contact"}]})).unwrap()
}
pub(super) fn event(value: Value) -> bytes::Bytes {
	bytes::Bytes::from(format!(
		"event: {}\ndata: {value}\n\n",
		value["type"].as_str().unwrap()
	))
}
pub(super) fn transcript() -> (Vec<bytes::Bytes>, bytes::Bytes) {
	let before = vec![
		event(
			json!({"type":"message_start","message":{"id":"msg_http","type":"message","role":"assistant","model":"served-model","content":[],"stop_reason":null,"stop_sequence":null,"usage":{"input_tokens":2,"output_tokens":0}}}),
		),
		event(
			json!({"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}),
		),
		event(
			json!({"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"alice@"}}),
		),
	];
	let after = bytes::Bytes::from([
		event(json!({"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"example.com"}})),
		event(json!({"type":"content_block_stop","index":0})),
		event(json!({"type":"message_delta","delta":{"stop_reason":"end_turn","stop_sequence":null},"usage":{"output_tokens":5}})),
		event(json!({"type":"message_stop"}))
	].concat());
	(before, after)
}
fn guard(action: &str, name: &str) -> Value {
	json!({"regex":{"action":action,"rules":[{"builtin":name}]},"rejection":{"status":451,"body":"blocked Messages"}})
}
async fn gateway(
	addr: std::net::SocketAddr,
	format: custom::ProviderFormat,
	guards: Value,
	timeout: &str,
) -> (TestBind, MemoryClient) {
	let mut bind = setup_proxy_test("{}")
		.unwrap()
		.with_bind(simple_bind())
		.with_raw_backend(custom_llm_backend(
			"buffered-messages",
			SimpleBackendReference::InlineBackend(Target::Address(addr)),
			vec![format],
		))
		.with_route(basic_named_route("/buffered-messages".into()));
	bind.attach_route_policy(json!({"timeout":{"requestTimeout":timeout},"ai":{"routes":{"/v1/messages":"messages"},"promptGuard":{"streaming":"Buffered","response":guards}}})).await;
	let io = bind.serve_http(BIND_KEY);
	(bind, io)
}
pub(super) fn parsed(bytes: &[u8]) -> Vec<Value> {
	std::str::from_utf8(bytes)
		.unwrap()
		.lines()
		.filter_map(|line| line.strip_prefix("data: "))
		.map(|line| serde_json::from_str(line).unwrap())
		.collect()
}
fn text(bytes: &[u8]) -> String {
	let mut text = String::new();
	for value in parsed(bytes) {
		if value["type"] == "content_block_start" {
			text.push_str(value["content_block"]["text"].as_str().unwrap_or(""));
		}
		if value["type"] == "content_block_delta" {
			text.push_str(value["delta"]["text"].as_str().unwrap_or(""));
		}
	}
	text
}

#[rstest::rstest]
#[case::mask("mask")]
#[case::reject("reject")]
#[case::audit("audit")]
#[tokio::test]
async fn buffered_messages_http_delays_headers_until_terminal_guard_decision(#[case] action: &str) {
	let (before, after) = transcript();
	let expected = bytes::Bytes::from([before.concat(), after.to_vec()].concat());
	let (addr, release, started, server) = provider(before, after).await;
	let (_bind, io) = gateway(
		addr,
		custom::ProviderFormat::Messages,
		json!([guard(action, "email"), guard("audit", "email")]),
		"10s",
	)
	.await;
	let result = tokio::time::timeout(Duration::from_secs(15), async {
		let body = request();
		let response = send_request_body(io, Method::POST, "http://lo/v1/messages", &body);
		tokio::pin!(response);
		tokio::select! {
			ready = started => ready.unwrap(),
			_ = &mut response => panic!("Buffered Messages headers escaped before terminal"),
		};
		assert!(
			tokio::time::timeout(Duration::from_millis(40), &mut response)
				.await
				.is_err()
		);
		release.send(()).unwrap();
		let response = response.await;
		(response.status(), read_body_raw(response.into_body()).await)
	})
	.await;
	server.abort();
	let _ = server.await;
	let (status, bytes) = result.unwrap();
	if action == "reject" {
		assert_eq!(status, 451);
		assert_eq!(bytes.as_ref(), b"blocked Messages");
	} else {
		assert_eq!(status, 200);
		assert_eq!(
			text(&bytes),
			if action == "mask" {
				"<EMAIL_ADDRESS>"
			} else {
				"alice@example.com"
			}
		);
		assert_eq!(parsed(&bytes).last().unwrap()["type"], "message_stop");
		if action == "audit" {
			assert_eq!(bytes, expected);
		} else {
			assert!(!String::from_utf8_lossy(&bytes).contains("alice@"));
		}
	}
}

#[rstest::rstest]
#[case::chat(custom::ProviderFormat::Completions)]
#[case::responses(custom::ProviderFormat::Responses)]
#[tokio::test]
async fn buffered_messages_http_provider_translation_is_inspected_in_client_format(
	#[case] format: custom::ProviderFormat,
) {
	let (before, after) = if matches!(format, custom::ProviderFormat::Completions) {
		(
			vec![chat_event("alice@", false)],
			bytes::Bytes::from(
				[
					chat_event("example.com", true),
					bytes::Bytes::from_static(b"data: [DONE]\n\n"),
				]
				.concat(),
			),
		)
	} else {
		let (before, after) = super::llm_buffered_responses::native(None);
		// The conversion reader uses this typed schema, unlike native passthrough.
		// Fail the fixture directly rather than silently dropping malformed events.
		for value in parsed(&[before.concat(), after.to_vec()].concat()) {
			serde_json::from_value::<agent_llm::types::responses::typed::ResponseStreamEvent>(value)
				.expect("Responses fixture must be accepted by the actual conversion reader");
		}
		(before, after)
	};
	let (addr, release, started, server) = provider(before, after).await;
	let (_bind, io) = gateway(addr, format, json!([guard("mask", "email")]), "10s").await;
	let result = tokio::time::timeout(Duration::from_secs(15), async {
		let body = request();
		let response = send_request_body(io, Method::POST, "http://lo/v1/messages", &body);
		tokio::pin!(response);
		tokio::select! {
			ready = started => ready.unwrap(),
			_ = &mut response => panic!("translated body escaped Buffered"),
		};
		release.send(()).unwrap();
		let response = response.await;
		assert_eq!(response.status(), 200);
		read_body_raw(response.into_body()).await
	})
	.await;
	server.abort();
	let _ = server.await;
	let bytes = result.unwrap();
	assert_eq!(text(&bytes), "<EMAIL_ADDRESS>");
	assert_eq!(parsed(&bytes).first().unwrap()["type"], "message_start");
	assert_eq!(parsed(&bytes).last().unwrap()["type"], "message_stop");
	assert!(!String::from_utf8_lossy(&bytes).contains("alice@"));
}

#[rstest::rstest]
#[case::anthropic(false)]
#[case::vertex(true)]
#[tokio::test]
async fn buffered_messages_http_native_anthropic_and_vertex_paths_preserve_configured_rejection_context(
	#[case] use_vertex: bool,
) {
	let (before, after) = transcript();
	let wire = bytes::Bytes::from([before.concat(), after.to_vec()].concat());
	let mock = MockServer::start().await;
	Mock::given(wiremock::matchers::method("POST"))
		.respond_with(ResponseTemplate::new(200).set_body_raw(wire, "text/event-stream"))
		.expect(1)
		.mount(&mock)
		.await;
	let provider = if use_vertex {
		AIProvider::Vertex(vertex::Provider {
			project_id: strng::new("local-project"),
			model_override: None,
			region: None,
		})
	} else {
		AIProvider::Anthropic(anthropic::Provider {
			model_override: None,
		})
	};
	let mut provider = llm_named_provider(&mock, provider, false);
	if use_vertex {
		// Keep the local host override but opt into the provider's canonical path.
		provider.path_prefix = Some("".into());
	}
	let (mock, mut bind, io) = setup_llm_named_provider_mock(mock, provider, "{}");
	let mut policy = guard("reject", "email");
	policy["rejection"] = json!({"status":451,"bodyExpression":"request.headers['x-tenant'] + ':' + llm.requestModel + ':' + llm.responseModel"});
	bind.attach_route_policy(json!({"timeout":{"requestTimeout":"10s"},"ai":{"routes":{"/v1/messages":"messages"},"promptGuard":{"streaming":"Buffered","response":[policy]}}})).await;
	let response = RequestBuilder::new(Method::POST, "http://lo/v1/messages")
		.header("x-tenant", "tenant-a")
		.header("authorization", "Bearer local-test-token")
		.body(request())
		.send(io)
		.await
		.unwrap();
	assert_eq!(response.status(), 451);
	assert_eq!(
		read_body_raw(response.into_body()).await.as_ref(),
		b"tenant-a:claude-test:served-model"
	);
	let requests = mock.received_requests().await.unwrap();
	assert_eq!(requests.len(), 1);
	assert_eq!(
		requests[0].url.path(),
		if use_vertex {
			"/v1/projects/local-project/locations/global/publishers/anthropic/models/claude-test:streamRawPredict"
		} else {
			"/v1/messages"
		}
	);
}

#[rstest::rstest]
#[case::missing_stop(false)]
#[case::absolute_deadline(true)]
#[tokio::test]
async fn buffered_messages_http_incomplete_transport_and_deadline_fail_before_headers(
	#[case] deadline: bool,
) {
	let (before, _) = transcript();
	let (addr, release, started, server) = provider(before, bytes::Bytes::new()).await;
	let (_bind, io) = gateway(
		addr,
		custom::ProviderFormat::Messages,
		json!([guard("mask", "email")]),
		if deadline { "100ms" } else { "10s" },
	)
	.await;
	let result = tokio::time::timeout(Duration::from_secs(5), async {
		let body = request();
		let response = send_request_body(io, Method::POST, "http://lo/v1/messages", &body);
		tokio::pin!(response);
		tokio::select! {
			ready = started => ready.unwrap(),
			_ = &mut response => panic!("unexpected early response"),
		};
		if !deadline {
			release.send(()).unwrap();
		}
		let response = response.await;
		(response.status(), read_body_raw(response.into_body()).await)
	})
	.await;
	server.abort();
	let _ = server.await;
	let (status, bytes) = result.unwrap();
	assert_eq!(
		status,
		if deadline {
			StatusCode::GATEWAY_TIMEOUT
		} else {
			StatusCode::BAD_GATEWAY
		}
	);
	assert!(!String::from_utf8_lossy(&bytes).contains("alice@"));
}
