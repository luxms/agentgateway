use agentgateway::llm::custom;

use super::llm_streaming_ssn::{collected_content, event, provider, request};
use crate::common::prelude::*;

const BUFFER: usize = 4096;

async fn gateway(addr: std::net::SocketAddr, names: &[&str]) -> (TestBind, MemoryClient) {
	let mut bind = setup_proxy_test("{}")
		.unwrap()
		.with_bind(simple_bind())
		.with_raw_backend(custom_llm_backend(
			"mask-guards-http",
			SimpleBackendReference::InlineBackend(Target::Address(addr)),
			vec![custom::ProviderFormat::Completions],
		))
		.with_route(basic_named_route("/mask-guards-http".into()));
	let guards: Vec<_> = names
		.iter()
		.map(|name| json!({"regex":{"rules":[{"builtin":name}]}}))
		.collect();
	bind.attach_route_policy(json!({"ai":{"routes":{"/v1/chat/completions":"completions"},"promptGuard":{"streaming":"Enabled","response":guards}}})).await;
	bind
		.attach_frontend_policy(json!({"http":{"maxBufferSize":BUFFER}}))
		.await;
	let io = bind.serve_http(BIND_KEY);
	(bind, io)
}

#[rstest::rstest]
#[case::ssn_email(&["ssn", "email"], "<SSN>@example.com>")]
#[case::email_ssn(&["email", "ssn"], "<EMAIL_ADDRESS>>")]
#[case::duplicate_ssn(&["ssn", "ssn", "email"], "<SSN>@example.com>")]
#[case::duplicate_email(&["email", "email", "ssn"], "<EMAIL_ADDRESS>>")]
#[case::ssn_email_phone(&["ssn", "email", "phoneNumber"], "<SSN>@example.com>")]
#[case::email_ssn_card(&["email", "ssn", "creditCard"], "<EMAIL_ADDRESS>>")]
#[tokio::test]
async fn mask_guards_http_preserves_raw_rule_order_before_provider_completion(
	#[case] names: &[&str],
	#[case] expected: &str,
) {
	let after = bytes::Bytes::from(
		[
			event("", true),
			bytes::Bytes::from_static(b"data: [DONE]\n\n"),
		]
		.concat(),
	);
	let (addr, release, _started, server) = provider(
		vec![event("1234", false), event("56789@example.com>", false)],
		after,
	)
	.await;
	let (_bind, io) = gateway(addr, names).await;
	let result = tokio::time::timeout(Duration::from_secs(10), async {
		let response = RequestBuilder::new(Method::POST, "http://lo/v1/chat/completions")
			.body(request())
			.send(io)
			.await
			.unwrap();
		assert_eq!(response.status(), StatusCode::OK);
		let mut body = response.into_body();
		let mut output = Vec::new();
		while collected_content(&output) != expected {
			output.extend_from_slice(&body.frame().await.unwrap().unwrap().into_data().unwrap());
		}
		assert!(!String::from_utf8_lossy(&output).contains("1234"));
		assert!(!String::from_utf8_lossy(&output).contains("[DONE]"));
		release.send(()).unwrap();
		output.extend_from_slice(&body.collect().await.unwrap().to_bytes());
		output
	})
	.await;
	server.abort();
	let _ = server.await;
	let output =
		result.expect("ordered guard transformations must reach the client while provider is paused");
	assert_eq!(collected_content(&output), expected);
	assert!(String::from_utf8_lossy(&output).contains("[DONE]"));
}

#[rstest::rstest]
#[case::ssn("ssn")]
#[case::sin("caSin")]
#[case::card("creditCard")]
#[case::email("email")]
#[case::phone("phoneNumber")]
#[tokio::test]
async fn mask_guards_http_open_component_progresses_through_every_following_detector(
	#[case] downstream: &str,
	#[values("email", "creditCard")] upstream: &str,
) {
	let (before, continuation, count, marker, expected, sensitive) = if upstream == "email" {
		(
			vec![event("a@b.c", false)],
			"om.example",
			800,
			"<EMAIL_ADDRESS>",
			"<EMAIL_ADDRESS>",
			"a@b.c",
		)
	} else {
		(
			vec![event("4111-1111-1111-1111 ", false); 5],
			"4111-1111-1111-1111 ",
			600,
			"<CREDIT_CARD>",
			"<CREDIT_CARD> ",
			"4111",
		)
	};
	let mut remaining = vec![event(continuation, false); count];
	remaining.push(event("", true));
	remaining.push(bytes::Bytes::from_static(b"data: [DONE]\n\n"));
	let after = bytes::Bytes::from(remaining.concat());
	assert!(continuation.len() * count > BUFFER);
	assert!(after.len() > BUFFER * 10);
	let (addr, release, _started, server) = provider(before, after).await;
	let (_bind, io) = gateway(addr, &[upstream, downstream]).await;
	let result = tokio::time::timeout(Duration::from_secs(10), async {
		let response = RequestBuilder::new(Method::POST, "http://lo/v1/chat/completions")
			.body(request())
			.send(io)
			.await
			.unwrap();
		assert_eq!(response.status(), StatusCode::OK);
		let mut body = response.into_body();
		let mut output = Vec::new();
		while !collected_content(&output).contains(marker) {
			output.extend_from_slice(&body.frame().await.unwrap().unwrap().into_data().unwrap());
		}
		assert!(!String::from_utf8_lossy(&output).contains(sensitive));
		// The upstream component is still open; no artificial separator or finish
		// is supplied to help later stages commit the actual replacement marker.
		release.send(()).unwrap();
		output.extend_from_slice(&body.collect().await.unwrap().to_bytes());
		output
	})
	.await;
	server.abort();
	let _ = server.await;
	let output = result.expect(
		"one marker must pass the full guard sequence before provider extends its open component",
	);
	let text = String::from_utf8_lossy(&output);
	assert_eq!(collected_content(&output), expected);
	assert_eq!(text.matches(marker).count(), 1);
	assert!(!text.contains(sensitive));
	assert!(text.contains("[DONE]"));
}
