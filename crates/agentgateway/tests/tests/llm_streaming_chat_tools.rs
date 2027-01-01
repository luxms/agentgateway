//! Real client gates distinguish Enabled tool-value buffering from whole-response buffering.
use agentgateway::llm::custom;

use super::llm_buffered_chat_tools::{args, chat, event, guard, request};
use super::llm_streaming_ssn::provider;
use crate::common::prelude::*;

fn safe() -> bytes::Bytes {
	event(
		json!({"id":"chat-tools-http","object":"chat.completion.chunk","created":1,"model":"served-tools","choices":[{"index":0,"delta":{"role":"assistant","content":"safe prefix"},"finish_reason":null}]}),
	)
}
pub(super) async fn gateway(
	addr: std::net::SocketAddr,
	format: custom::ProviderFormat,
	guards: Value,
	http2: bool,
) -> (TestBind, MemoryClient) {
	let mut bind = setup_proxy_test("{}")
		.unwrap()
		.with_bind(simple_bind())
		.with_raw_backend(custom_llm_backend(
			"enabled-tools",
			SimpleBackendReference::InlineBackend(Target::Address(addr)),
			vec![format],
		))
		.with_route(basic_named_route("/enabled-tools".into()));
	bind.attach_route_policy(json!({"ai":{"routes":{"/v1/chat/completions":"completions"},"promptGuard":{"streaming":"Enabled","response":guards}}})).await;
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
pub(super) fn failures(bytes: &[u8]) -> Vec<Value> {
	std::str::from_utf8(bytes)
		.unwrap()
		.lines()
		.filter_map(|line| line.strip_prefix("data: "))
		.filter_map(|data| serde_json::from_str::<Value>(data).ok())
		.filter_map(|value| value.get("error").cloned())
		.collect()
}
pub(super) fn converted(secret: &str) -> (Vec<bytes::Bytes>, bytes::Bytes) {
	use super::llm_buffered_messages::event as m;
	let before = vec![
		m(
			json!({"type":"message_start","message":{"id":"msg-enabled-tool","type":"message","role":"assistant","model":"served-tools","content":[],"stop_reason":null,"stop_sequence":null,"usage":{"input_tokens":2,"output_tokens":0}}}),
		),
		m(json!({"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}})),
		m(
			json!({"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"safe prefix"}}),
		),
		m(json!({"type":"content_block_stop","index":0})),
		m(
			json!({"type":"content_block_start","index":1,"content_block":{"type":"tool_use","id":"call-http","name":"lookup","input":{}}}),
		),
		m(
			json!({"type":"content_block_delta","index":1,"delta":{"type":"input_json_delta","partial_json":serde_json::to_string(&json!({"value":secret})).unwrap()}}),
		),
	];
	let after = bytes::Bytes::from(
		[
			m(json!({"type":"content_block_stop","index":1})),
			m(
				json!({"type":"message_delta","delta":{"stop_reason":"tool_use"},"usage":{"output_tokens":5}}),
			),
			m(json!({"type":"message_stop"})),
		]
		.concat(),
	);
	(before, after)
}

#[rstest::rstest]
#[case::email("email", "alice@example.com", "<EMAIL_ADDRESS>", false)]
#[case::ssn("ssn", "123-45-6789", "<SSN>", false)]
#[case::sin("caSin", "123-456-789", "<CA_SIN>", false)]
#[case::card("creditCard", "4111-1111-1111-1111", "<CREDIT_CARD>", false)]
#[case::phone("phoneNumber", "212-555-0100", "<PHONE_NUMBER>", false)]
#[case::converted("email", "alice@example.com", "<EMAIL_ADDRESS>", true)]
#[tokio::test]
async fn streaming_chat_tools_http_prefix_progresses_and_arguments_wait_for_choice_finish(
	#[case] builtin: &str,
	#[case] secret: &str,
	#[case] marker: &str,
	#[case] is_converted: bool,
) {
	let encoded = serde_json::to_string(&json!({"value":secret})).unwrap();
	let (before, after) = if is_converted {
		converted(secret)
	} else {
		(
			vec![safe(), chat(&encoded, true, false)],
			bytes::Bytes::from(
				[
					chat("", false, true),
					bytes::Bytes::from_static(b"data: [DONE]\n\n"),
				]
				.concat(),
			),
		)
	};
	let (addr, release, _started, server) = provider(before, after).await;
	let mut policy = guard("mask");
	policy["regex"]["rules"] = json!([{"builtin":builtin}]);
	let (_bind, io) = gateway(
		addr,
		if is_converted {
			custom::ProviderFormat::Messages
		} else {
			custom::ProviderFormat::Completions
		},
		json!([policy]),
		false,
	)
	.await;
	let result = tokio::time::timeout(Duration::from_secs(15), async {
		let response = RequestBuilder::new(Method::POST, "http://lo/v1/chat/completions")
			.body(request())
			.send(io)
			.await
			.unwrap();
		assert_eq!(response.status(), 200);
		let mut body = response.into_body();
		let mut bytes = vec![];
		while !String::from_utf8_lossy(&bytes).contains("safe prefix") {
			bytes.extend_from_slice(&body.frame().await.unwrap().unwrap().into_data().unwrap());
		}
		assert!(
			tokio::time::timeout(Duration::from_millis(40), async {
				while let Some(frame) = body.frame().await {
					bytes.extend_from_slice(&frame.unwrap().into_data().unwrap());
				}
			})
			.await
			.is_err()
		);
		// Conversion may publish a tool identity before any argument bytes exist.
		// The argument value, including a complete JSON prefix, remains held until closure.
		let (before_arguments, before_calls) = args(&bytes);
		assert!(before_arguments.is_empty());
		for call in before_calls {
			if let Some(argument) = call["function"].get("arguments") {
				assert_eq!(argument.as_str(), Some(""));
			}
		}
		assert!(!String::from_utf8_lossy(&bytes).contains(secret));
		release.send(()).unwrap();
		bytes.extend_from_slice(&body.collect().await.unwrap().to_bytes());
		bytes
	})
	.await;
	server.abort();
	let _ = server.await;
	let bytes = result.expect("safe message prefix must progress before the tool choice is closed");
	let (encoded, calls) = args(&bytes);
	assert_eq!(
		serde_json::from_str::<Value>(&encoded).unwrap(),
		json!({"value":marker})
	);
	assert!(calls.iter().any(|v| v["id"] == "call-http"));
	assert!(calls.iter().any(|v| v["function"]["name"] == "lookup"));
	assert!(!String::from_utf8_lossy(&bytes).contains(secret));
	assert!(String::from_utf8_lossy(&bytes).contains("[DONE]"));
}

#[rstest::rstest]
#[case::http1(false)]
#[case::http2(true)]
#[tokio::test]
async fn streaming_chat_tools_http_malformed_late_value_delivers_error_after_safe_prefix(
	#[case] http2: bool,
) {
	let before = vec![safe(), chat("{}", true, false)];
	let after = bytes::Bytes::from(
		[
			chat("[]", false, true),
			bytes::Bytes::from_static(b"data: [DONE]\n\n"),
		]
		.concat(),
	);
	let (addr, release, _started, server) = provider(before, after).await;
	let (_bind, io) = gateway(
		addr,
		custom::ProviderFormat::Completions,
		json!([guard("audit")]),
		http2,
	)
	.await;
	let result = tokio::time::timeout(Duration::from_secs(15), async {
		let response = RequestBuilder::new(Method::POST, "http://lo/v1/chat/completions")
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
		while !String::from_utf8_lossy(&bytes).contains("safe prefix") {
			bytes.extend_from_slice(&body.frame().await.unwrap().unwrap().into_data().unwrap());
		}
		release.send(()).unwrap();
		while let Some(frame) = body.frame().await {
			bytes.extend_from_slice(
				&frame
					.expect("native error must survive transport")
					.into_data()
					.unwrap(),
			);
		}
		bytes
	})
	.await;
	server.abort();
	let _ = server.await;
	let bytes = result.unwrap();
	let errors = failures(&bytes);
	assert_eq!(errors.len(), 1);
	assert_eq!(errors[0]["code"], "response_inspection_failed");
	assert!(!String::from_utf8_lossy(&bytes).contains("call-http"));
	assert!(!String::from_utf8_lossy(&bytes).contains("[DONE]"));
}

#[rstest::rstest]
#[case::reject("reject")]
#[case::audit("audit")]
#[tokio::test]
async fn streaming_chat_tools_http_readonly_verdict_and_configured_cel_preserve_request_context(
	#[case] action: &str,
) {
	let mock = MockServer::start().await;
	let original = [
		safe(),
		chat(r#"{"email":"alice@example.com"}"#, true, true),
		bytes::Bytes::from_static(b"data: [DONE]\n\n"),
	]
	.concat();
	Mock::given(wiremock::matchers::method("POST"))
		.respond_with(ResponseTemplate::new(200).set_body_raw(original.clone(), "text/event-stream"))
		.expect(1)
		.mount(&mock)
		.await;
	let mut policy = guard(action);
	policy["rejection"] = json!({"status":451,"bodyExpression":"request.headers['x-tenant'] + ':' + llm.requestModel + ':' + guardrails[0].guard"});
	let (_bind, io) = gateway(
		*mock.address(),
		custom::ProviderFormat::Completions,
		json!([policy]),
		false,
	)
	.await;
	let response = RequestBuilder::new(Method::POST, "http://lo/v1/chat/completions")
		.header("x-tenant", "tenant")
		.body(request())
		.send(io)
		.await
		.unwrap();
	assert_eq!(response.status(), 200);
	let bytes = read_body_raw(response.into_body()).await;
	if action == "reject" {
		let errors = failures(&bytes);
		assert_eq!(errors.len(), 1);
		assert_eq!(errors[0]["code"], "guardrail_intervention");
		assert_eq!(errors[0]["message"], "tenant:test-model:regex");
		assert!(!String::from_utf8_lossy(&bytes).contains("alice"));
		assert!(!String::from_utf8_lossy(&bytes).contains("[DONE]"));
	} else {
		assert_eq!(bytes.as_ref(), original);
	}
}
