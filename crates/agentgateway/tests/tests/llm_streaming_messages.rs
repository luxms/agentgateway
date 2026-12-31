//! Public Messages streaming: actual client progress controls the local provider gate.
use agentgateway::llm::{AIProvider, anthropic, custom, vertex};

use super::llm_buffered_messages::{event, parsed, request, transcript};
use super::llm_streaming_ssn::provider;
use crate::common::prelude::*;

async fn gateway(
	addr: std::net::SocketAddr,
	guards: Value,
	format: custom::ProviderFormat,
	http2: bool,
) -> (TestBind, MemoryClient) {
	let mut bind = setup_proxy_test("{}")
		.unwrap()
		.with_bind(simple_bind())
		.with_raw_backend(custom_llm_backend(
			"streaming-messages",
			SimpleBackendReference::InlineBackend(Target::Address(addr)),
			vec![format],
		))
		.with_route(basic_named_route("/streaming-messages".into()));
	bind.attach_route_policy(json!({"ai":{"routes":{"/v1/messages":"messages"},"promptGuard":{"streaming":"Enabled","response":guards}}})).await;
	bind
		.attach_frontend_policy(json!({"http":{"maxBufferSize":65536}}))
		.await;
	let io = if http2 {
		bind.serve_http2(BIND_KEY)
	} else {
		bind.serve_http(BIND_KEY)
	};
	(bind, io)
}
fn guard(action: &str, builtin: &str) -> Value {
	json!({"regex":{"action":action,"rules":[{"builtin":builtin}]},"rejection":{"status":451,"body":"native Messages blocked"}})
}
fn native(kind: &str, secret: &str, stop_before_gate: bool) -> (Vec<bytes::Bytes>, Vec<Value>) {
	let (before, after) = transcript();
	let mut values = parsed(&[before.concat(), after.to_vec()].concat());
	values[1]["content_block"] = json!({"type":kind,kind:""});
	values[2]["delta"] = json!({"type":format!("{kind}_delta"),kind:&secret[..secret.len()/2]});
	values[3]["delta"] = json!({"type":format!("{kind}_delta"),kind:&secret[secret.len()/2..]});
	let split = if stop_before_gate { 5 } else { 4 };
	(
		values[..split].iter().cloned().map(event).collect(),
		values[split..].to_vec(),
	)
}
fn appended(bytes: &[u8], kind: &str) -> String {
	std::str::from_utf8(bytes)
		.unwrap()
		.split_inclusive('\n')
		.filter(|line| line.ends_with('\n'))
		.filter_map(|line| line.strip_prefix("data: "))
		.filter_map(|line| serde_json::from_str::<Value>(line.trim_end()).ok())
		.filter_map(|value| match value["type"].as_str() {
			Some("content_block_start") => value["content_block"][kind].as_str().map(str::to_owned),
			Some("content_block_delta") => value["delta"][kind].as_str().map(str::to_owned),
			_ => None,
		})
		.collect()
}
fn assert_error(bytes: &[u8], kind: &str) {
	let values = parsed(bytes);
	let errors: Vec<_> = values.iter().filter(|v| v["type"] == "error").collect();
	assert_eq!(errors.len(), 1);
	assert_eq!(errors[0]["error"]["type"], kind);
	assert_eq!(values.last().unwrap()["type"], "error");
	assert!(!values.iter().any(|v| v["type"] == "message_stop"));
	assert!(!String::from_utf8_lossy(bytes).contains("[DONE]"));
}

#[rstest::rstest]
#[case::email("email", "alice@example.com>", "<EMAIL_ADDRESS>", "text", false)]
#[case::ssn("ssn", "123-45-6789>", "<SSN>", "text", false)]
#[case::sin("caSin", "123-456-789>", "<CA_SIN>", "text", false)]
#[case::card("creditCard", "4111-1111-1111-1111>", "<CREDIT_CARD>", "text", false)]
#[case::phone("phoneNumber", "212-555-0100>", "<PHONE_NUMBER>", "text", false)]
#[case::thinking("email", "alice@example.com>", "<EMAIL_ADDRESS>", "thinking", false)]
#[case::block_stop("email", "alice@example.com", "<EMAIL_ADDRESS>", "text", true)]
#[tokio::test]
async fn streaming_messages_http_masks_before_provider_terminal(
	#[case] builtin: &str,
	#[case] secret: &str,
	#[case] marker: &str,
	#[case] kind: &str,
	#[case] stop: bool,
) {
	let (before, after) = native(kind, secret, stop);
	let (addr, release, _started, server) = provider(
		before,
		bytes::Bytes::from(after.into_iter().map(event).collect::<Vec<_>>().concat()),
	)
	.await;
	let (_bind, io) = gateway(
		addr,
		json!([guard("mask", builtin)]),
		custom::ProviderFormat::Messages,
		false,
	)
	.await;
	let result = tokio::time::timeout(Duration::from_secs(15), async {
		let response = RequestBuilder::new(Method::POST, "http://lo/v1/messages")
			.body(request())
			.send(io)
			.await
			.unwrap();
		assert_eq!(response.status(), 200);
		let mut body = response.into_body();
		let mut bytes = vec![];
		while !appended(&bytes, kind).contains(marker) {
			bytes.extend_from_slice(&body.frame().await.unwrap().unwrap().into_data().unwrap());
		}
		assert!(!String::from_utf8_lossy(&bytes).contains(&secret[..secret.len() / 2]));
		assert!(!String::from_utf8_lossy(&bytes).contains("message_stop"));
		release.send(()).unwrap();
		bytes.extend_from_slice(&body.collect().await.unwrap().to_bytes());
		bytes
	})
	.await;
	server.abort();
	let _ = server.await;
	let bytes = result.expect("sanitized native content must be received before provider finishes");
	assert_eq!(
		appended(&bytes, kind),
		format!("{marker}{}", if secret.ends_with('>') { ">" } else { "" })
	);
	assert_eq!(parsed(&bytes).last().unwrap()["type"], "message_stop");
}

#[rstest::rstest]
#[case::citation_http1(false, false)]
#[case::citation_http2(false, true)]
#[case::signature_http1(true, false)]
#[case::signature_http2(true, true)]
#[tokio::test]
async fn streaming_messages_http_late_immutable_metadata_delivers_error_after_mask(
	#[case] signed: bool,
	#[case] http2: bool,
) {
	let kind = if signed { "thinking" } else { "text" };
	let (before, mut after) = native(kind, "alice@example.com>", false);
	let metadata = if signed {
		json!({"type":"content_block_delta","index":0,"delta":{"type":"signature_delta","signature":"late-secret-signature"}})
	} else {
		json!({"type":"content_block_delta","index":0,"delta":{"type":"citations_delta","citation":{"type":"char_location","document_index":0,"start_char_index":0,"end_char_index":5,"cited_text":"alice","document_title":"late-secret-citation"}}})
	};
	after.insert(0, metadata);
	let (addr, release, _started, server) = provider(
		before,
		bytes::Bytes::from(after.into_iter().map(event).collect::<Vec<_>>().concat()),
	)
	.await;
	let (_bind, io) = gateway(
		addr,
		json!([guard("mask", "email")]),
		custom::ProviderFormat::Messages,
		http2,
	)
	.await;
	let result = tokio::time::timeout(Duration::from_secs(15), async {
		let response = RequestBuilder::new(Method::POST, "http://lo/v1/messages")
			.body(request())
			.send(io)
			.await
			.unwrap();
		assert_eq!(response.status(), 200);
		assert_eq!(
			response.version(),
			if http2 {
				::http::Version::HTTP_2
			} else {
				::http::Version::HTTP_11
			}
		);
		let mut body = response.into_body();
		let mut bytes = vec![];
		while !appended(&bytes, kind).contains("<EMAIL_ADDRESS>") {
			bytes.extend_from_slice(&body.frame().await.unwrap().unwrap().into_data().unwrap());
		}
		release.send(()).unwrap();
		while let Some(frame) = body.frame().await {
			bytes.extend_from_slice(
				&frame
					.expect("native error must survive HTTP transport")
					.into_data()
					.unwrap(),
			);
		}
		bytes
	})
	.await;
	server.abort();
	let _ = server.await;
	let bytes = result.expect("late failure must arrive after committed mask");
	assert_error(&bytes, "api_error");
	assert!(!String::from_utf8_lossy(&bytes).contains("late-secret"));
	assert!(!String::from_utf8_lossy(&bytes).contains("alice@"));
}

#[rstest::rstest]
#[case::chat(false)]
#[case::responses(true)]
#[tokio::test]
async fn streaming_messages_http_translated_provider_still_makes_guarded_progress(
	#[case] responses: bool,
) {
	let (before, after, format) = if responses {
		let (before, after) = super::llm_buffered_responses::native(None);
		let mut values = parsed(&[before.concat(), after.to_vec()].concat());
		let last = values.pop().unwrap();
		(
			values.into_iter().map(event).collect(),
			event(last),
			custom::ProviderFormat::Responses,
		)
	} else {
		(
			vec![super::llm_streaming_ssn::event("alice@example.com>", false)],
			bytes::Bytes::from(
				[
					super::llm_streaming_ssn::event("", true),
					bytes::Bytes::from_static(b"data: [DONE]\n\n"),
				]
				.concat(),
			),
			custom::ProviderFormat::Completions,
		)
	};
	let (addr, release, _started, server) = provider(before, after).await;
	let (_bind, io) = gateway(addr, json!([guard("mask", "email")]), format, false).await;
	let result = tokio::time::timeout(Duration::from_secs(15), async {
		let response = RequestBuilder::new(Method::POST, "http://lo/v1/messages")
			.body(request())
			.send(io)
			.await
			.unwrap();
		assert_eq!(response.status(), 200);
		let mut body = response.into_body();
		let mut bytes = vec![];
		while !appended(&bytes, "text").contains("<EMAIL_ADDRESS>") {
			bytes.extend_from_slice(&body.frame().await.unwrap().unwrap().into_data().unwrap());
		}
		assert!(!String::from_utf8_lossy(&bytes).contains("message_stop"));
		release.send(()).unwrap();
		bytes.extend_from_slice(&body.collect().await.unwrap().to_bytes());
		bytes
	})
	.await;
	server.abort();
	let _ = server.await;
	let bytes = result.unwrap();
	assert_eq!(
		appended(&bytes, "text"),
		if responses {
			"<EMAIL_ADDRESS>"
		} else {
			"<EMAIL_ADDRESS>>"
		}
	);
	assert_eq!(parsed(&bytes).last().unwrap()["type"], "message_stop");
}

#[rstest::rstest]
#[case::anthropic(false)]
#[case::vertex(true)]
#[tokio::test]
async fn streaming_messages_http_native_provider_routes_retain_configured_reject(
	#[case] use_vertex: bool,
) {
	let (before, after) = transcript();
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
		provider.path_prefix = Some("".into());
	}
	let (mock, mut bind, io) = setup_llm_named_provider_mock(mock, provider, "{}");
	bind.attach_route_policy(json!({"ai":{"routes":{"/v1/messages":"messages"},"promptGuard":{"streaming":"Enabled","response":[guard("reject","email")]}}})).await;
	let response = RequestBuilder::new(Method::POST, "http://lo/v1/messages")
		.header("authorization", "Bearer local-test-token")
		.body(request())
		.send(io)
		.await
		.unwrap();
	assert_eq!(response.status(), 200);
	let bytes = read_body_raw(response.into_body()).await;
	assert_error(&bytes, "invalid_request_error");
	assert_eq!(
		parsed(&bytes).last().unwrap()["error"]["message"],
		"native Messages blocked"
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
