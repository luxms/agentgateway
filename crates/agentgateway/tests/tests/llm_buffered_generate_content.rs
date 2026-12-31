//! Native Gemini/Vertex wire contracts and delayed headers under explicit Buffered guards.
use agentgateway::llm::{AIProvider, custom, gemini, vertex};

use super::llm_streaming_ssn::provider;
use crate::common::prelude::*;

pub(super) const PATH: &str = "/v1beta/models/gemini-test:streamGenerateContent";
pub(super) fn request() -> Vec<u8> {
	serde_json::to_vec(&json!({"contents":[{"role":"user","parts":[{"text":"contact"}]}]})).unwrap()
}
pub(super) fn event(value: Value) -> bytes::Bytes {
	bytes::Bytes::from(format!("data: {value}\n\n"))
}
pub(super) fn native() -> (Vec<bytes::Bytes>, bytes::Bytes) {
	let before = vec![event(json!({
		"responseId": "gem-http",
		"modelVersion": "gemini-served",
		"candidates": [{"index": 0, "content": {"role": "model", "parts": [{"text": "alice@"}]}}]
	}))];
	let after = bytes::Bytes::from([
		event(json!({
			"responseId": "gem-http",
			"candidates": [{
				"index": 0,
				"content": {"role": "model", "parts": [{"text": "example.com"}]},
				"finishReason": "STOP"
			}]
		})),
		event(json!({"usageMetadata": {"promptTokenCount": 2, "candidatesTokenCount": 5, "totalTokenCount": 7}}))
	].concat());
	(before, after)
}
pub(super) fn parsed(bytes: &[u8], array: bool) -> Vec<Value> {
	if array {
		serde_json::from_slice(bytes).unwrap()
	} else {
		std::str::from_utf8(bytes)
			.unwrap()
			.lines()
			.filter_map(|line| line.strip_prefix("data: "))
			.map(|line| serde_json::from_str(line).unwrap())
			.collect()
	}
}
pub(super) fn text(events: &[Value]) -> String {
	events
		.iter()
		.flat_map(|v| v["candidates"].as_array().into_iter().flatten())
		.flat_map(|c| c["content"]["parts"].as_array().into_iter().flatten())
		.filter_map(|p| p["text"].as_str())
		.collect()
}
fn guard(action: &str) -> Value {
	json!({"regex":{"action":action,"rules":[{"builtin":"email"}]},"rejection":{"status":451,"body":"Gemini blocked"}})
}
async fn gateway(
	addr: std::net::SocketAddr,
	guard: Value,
	timeout: Option<&str>,
) -> (TestBind, MemoryClient) {
	let mut bind = setup_proxy_test("{}")
		.unwrap()
		.with_bind(simple_bind())
		.with_raw_backend(custom_llm_backend(
			"buffered-generate",
			SimpleBackendReference::InlineBackend(Target::Address(addr)),
			vec![custom::ProviderFormat::GenerateContent],
		))
		.with_route(basic_named_route("/buffered-generate".into()));
	let mut policy = json!({"ai":{"routes":{PATH:"generateContent"},"promptGuard":{"streaming":"Buffered","response":[guard]}}});
	if let Some(timeout) = timeout {
		policy["timeout"] = json!({"requestTimeout":timeout});
	}
	bind.attach_route_policy(policy).await;
	let io = bind.serve_http(BIND_KEY);
	(bind, io)
}

#[rstest::rstest]
#[case::sse_mask(false, "mask")]
#[case::sse_reject(false, "reject")]
#[case::sse_audit(false, "audit")]
#[case::array_mask(true, "mask")]
#[case::array_reject(true, "reject")]
#[case::array_audit(true, "audit")]
#[tokio::test]
async fn buffered_generate_content_http_delays_headers_and_preserves_client_wire_format(
	#[case] array: bool,
	#[case] action: &str,
) {
	let (before, after) = native();
	let original = [before.concat(), after.to_vec()].concat();
	let (addr, release, started, server) = provider(before, after).await;
	let (_bind, io) = gateway(addr, guard(action), Some("10s")).await;
	let result = tokio::time::timeout(Duration::from_secs(15), async {
		let uri = format!("http://lo{PATH}{}", if array { "" } else { "?alt=sse" });
		let bytes = request();
		let response = send_request_body(io, Method::POST, &uri, &bytes);
		tokio::pin!(response);
		tokio::select! {
			ready = started => ready.unwrap(),
			_ = &mut response => panic!("headers escaped before complete inspection"),
		};
		assert!(
			tokio::time::timeout(Duration::from_millis(40), &mut response)
				.await
				.is_err()
		);
		release.send(()).unwrap();
		let response = response.await;
		let status = response.status();
		let content_type = response.headers().get(header::CONTENT_TYPE).cloned();
		(
			status,
			content_type,
			read_body_raw(response.into_body()).await,
		)
	})
	.await;
	server.abort();
	let _ = server.await;
	let (status, content_type, bytes) = result.unwrap();
	if action == "reject" {
		assert_eq!(status, 451);
		assert_eq!(bytes.as_ref(), b"Gemini blocked");
	} else {
		assert_eq!(status, 200);
		let events = parsed(&bytes, array);
		assert_eq!(
			text(&events),
			if action == "mask" {
				"<EMAIL_ADDRESS>"
			} else {
				"alice@example.com"
			}
		);
		assert_eq!(
			events.last().unwrap()["usageMetadata"]["totalTokenCount"],
			7
		);
		if array {
			assert!(
				content_type
					.unwrap()
					.to_str()
					.unwrap()
					.starts_with("application/json")
			);
		}
		if action == "audit" {
			if array {
				assert_eq!(events, parsed(&original, false));
			} else {
				assert_eq!(bytes.as_ref(), original.as_slice());
			}
		} else {
			assert!(!String::from_utf8_lossy(&bytes).contains("alice@"));
		}
	}
}

#[rstest::rstest]
#[case::gemini_sse(false, false)]
#[case::gemini_array(false, true)]
#[case::vertex_sse(true, false)]
#[case::vertex_array(true, true)]
#[tokio::test]
async fn buffered_generate_content_http_native_routes_keep_model_query_and_cel_rejection(
	#[case] use_vertex: bool,
	#[case] array: bool,
) {
	let (before, after) = native();
	let mock = MockServer::start().await;
	Mock::given(wiremock::matchers::method("POST"))
		.respond_with(ResponseTemplate::new(200).set_body_raw(
			[before.concat(), after.to_vec()].concat(),
			"text/event-stream",
		))
		.expect(1)
		.mount(&mock)
		.await;
	let provider = if use_vertex {
		AIProvider::Vertex(vertex::Provider {
			project_id: strng::new("local-project"),
			region: None,
			model_override: None,
		})
	} else {
		AIProvider::Gemini(gemini::Provider {
			model_override: None,
		})
	};
	let mut provider = llm_named_provider(&mock, provider, false);
	provider.path_prefix = Some("".into());
	let (mock, mut bind, io) = setup_llm_named_provider_mock(mock, provider, "{}");
	let mut reject = guard("reject");
	reject["rejection"] = json!({"status":451,"bodyExpression":"request.headers['x-tenant'] + ':' + llm.requestModel + ':' + llm.responseModel"});
	bind.attach_route_policy(json!({"timeout":{"requestTimeout":"10s"},"ai":{"routes":{PATH:"generateContent"},"promptGuard":{"streaming":"Buffered","response":[reject]}}})).await;
	let uri = format!("http://lo{PATH}{}", if array { "" } else { "?alt=sse" });
	let response = RequestBuilder::new(Method::POST, &uri)
		.header("authorization", "Bearer local-test-token")
		.header("x-tenant", "tenant")
		.body(request())
		.send(io)
		.await
		.unwrap();
	assert_eq!(response.status(), 451);
	assert_eq!(
		read_body_raw(response.into_body()).await.as_ref(),
		b"tenant:gemini-test:gemini-served"
	);
	let requests = mock.received_requests().await.unwrap();
	assert_eq!(requests.len(), 1);
	assert_eq!(
		requests[0].url.path(),
		if use_vertex {
			"/v1/projects/local-project/locations/global/publishers/google/models/gemini-test:streamGenerateContent"
		} else {
			PATH
		}
	);
	assert!(
		requests[0]
			.url
			.query_pairs()
			.any(|(key, value)| key == "alt" && value == "sse")
	);
}

#[rstest::rstest]
#[case::sse(false)]
#[case::array(true)]
#[tokio::test]
async fn buffered_generate_content_http_missing_timeout_rejects_before_provider(
	#[case] array: bool,
) {
	let mock = MockServer::start().await;
	Mock::given(wiremock::matchers::method("POST"))
		.respond_with(ResponseTemplate::new(200))
		.expect(0)
		.mount(&mock)
		.await;
	let (_bind, io) = gateway(*mock.address(), guard("mask"), None).await;
	let uri = format!("http://lo{PATH}{}", if array { "" } else { "?alt=sse" });
	let response = send_request_body(io, Method::POST, &uri, &request()).await;
	assert_eq!(response.status(), StatusCode::BAD_REQUEST);
	let body = read_body_raw(response.into_body()).await;
	assert!(String::from_utf8_lossy(&body).contains("timeout"));
	assert!(mock.received_requests().await.unwrap().is_empty());
}

#[rstest::rstest]
#[case::sse(false)]
#[case::array(true)]
#[tokio::test]
async fn buffered_generate_content_http_absolute_deadline_before_eof_is_not_an_array(
	#[case] array: bool,
) {
	let (before, _) = native();
	let (addr, _release, started, server) = provider(before, bytes::Bytes::new()).await;
	let (_bind, io) = gateway(addr, guard("mask"), Some("100ms")).await;
	let result = tokio::time::timeout(Duration::from_secs(5), async {
		let uri = format!("http://lo{PATH}{}", if array { "" } else { "?alt=sse" });
		let body = request();
		let response = send_request_body(io, Method::POST, &uri, &body);
		tokio::pin!(response);
		tokio::select! {
			ready = started => ready.unwrap(),
			_ = &mut response => panic!("unexpected pre-provider response"),
		};
		let response = response.await;
		(response.status(), read_body_raw(response.into_body()).await)
	})
	.await;
	server.abort();
	let _ = server.await;
	let (status, bytes) = result.unwrap();
	assert_eq!(status, StatusCode::GATEWAY_TIMEOUT);
	assert!(!String::from_utf8_lossy(&bytes).contains("alice@"));
}
