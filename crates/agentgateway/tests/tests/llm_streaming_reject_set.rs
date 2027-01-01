use agentgateway::llm::custom;

use super::llm_streaming_ssn::{collected_content, event, provider, request};
use crate::common::prelude::*;

const NAMES: [&str; 5] = ["ssn", "caSin", "creditCard", "email", "phoneNumber"];
const BUFFER: usize = 65_536;

async fn gateway(addr: std::net::SocketAddr, duplicate: bool) -> (TestBind, MemoryClient) {
	let mut bind = setup_proxy_test("{}")
		.unwrap()
		.with_bind(simple_bind())
		.with_raw_backend(custom_llm_backend(
			"reject-set-http",
			SimpleBackendReference::InlineBackend(Target::Address(addr)),
			vec![custom::ProviderFormat::Completions],
		))
		.with_route(basic_named_route("/reject-set-http".into()));
	let names: Vec<_> = if duplicate {
		NAMES.iter().chain(NAMES.iter()).copied().collect()
	} else {
		NAMES.to_vec()
	};
	let rules: Vec<_> = names
		.into_iter()
		.map(|name| json!({"builtin":name}))
		.collect();
	bind.attach_route_policy(json!({"ai":{"routes":{"/v1/chat/completions":"completions"},"promptGuard":{"streaming":"Enabled","response":[{"regex":{"action":"reject","rules":rules},"rejection":{"status":451,"bodyExpression":"'classified by ' + guardrails[0].guard"}}]}}})).await;
	bind
		.attach_frontend_policy(json!({"http":{"maxBufferSize":BUFFER}}))
		.await;
	let io = bind.serve_http(BIND_KEY);
	(bind, io)
}
fn assert_single_error(output: &[u8]) {
	let text = std::str::from_utf8(output).unwrap();
	let payloads: Vec<_> = text
		.lines()
		.filter_map(|line| line.strip_prefix("data: "))
		.collect();
	assert_eq!(
		payloads.len(),
		1,
		"Reject set must produce one guard error and no protected deltas"
	);
	assert_eq!(
		serde_json::from_str::<Value>(payloads[0]).unwrap(),
		json!({"error":{"type":"guardrail_blocked","code":"guardrail_intervention","message":"classified by regex"}})
	);
	assert!(!text.contains("[DONE]"));
}

#[rstest::rstest]
#[case::ssn("000-00-0000")]
#[case::sin("000-000-000")]
#[case::card("4111111111111111")]
#[case::email("a@b.c")]
#[case::phone("212-555-0100")]
#[tokio::test]
async fn verified_reject_set_each_detector_blocks_split_output_once_with_custom_cel(
	#[case] text: &str,
) {
	let cut = text.len() / 2;
	let after = bytes::Bytes::from(
		[
			event(&text[cut..], true),
			bytes::Bytes::from_static(b"data: [DONE]\n\n"),
		]
		.concat(),
	);
	let (addr, release, started, server) = provider(vec![event(&text[..cut], false)], after).await;
	let (_bind, io) = gateway(addr, true).await;
	let result = tokio::time::timeout(Duration::from_secs(10), async {
		let response = RequestBuilder::new(Method::POST, "http://lo/v1/chat/completions")
			.body(request())
			.send(io)
			.await
			.unwrap();
		assert_eq!(response.status(), StatusCode::OK);
		let mut body = response.into_body();
		started.await.unwrap();
		assert!(
			tokio::time::timeout(Duration::from_millis(50), body.frame())
				.await
				.is_err(),
			"held prefix must not escape while provider is paused"
		);
		release.send(()).unwrap();
		body.collect().await.unwrap().to_bytes()
	})
	.await;
	server.abort();
	let _ = server.await;
	let output = result.expect("composed guard must settle after continuation");
	assert_single_error(&output);
}

#[tokio::test]
async fn verified_reject_set_email_frontier_holds_prefix_beyond_other_detector_bounds() {
	let prefix = "x".repeat(2048);
	let after = bytes::Bytes::from(
		[
			event("@b.c", true),
			bytes::Bytes::from_static(b"data: [DONE]\n\n"),
		]
		.concat(),
	);
	let (addr, release, started, server) = provider(vec![event(&prefix, false)], after).await;
	let (_bind, io) = gateway(addr, false).await;
	let result = tokio::time::timeout(Duration::from_secs(10), async {
		let response = RequestBuilder::new(Method::POST, "http://lo/v1/chat/completions")
			.body(request())
			.send(io)
			.await
			.unwrap();
		assert_eq!(response.status(), StatusCode::OK);
		let mut body = response.into_body();
		started.await.unwrap();
		assert!(
			tokio::time::timeout(Duration::from_millis(50), body.frame())
				.await
				.is_err(),
			"faster finite/phone frontiers must not release an unresolved email local part"
		);
		release.send(()).unwrap();
		body.collect().await.unwrap().to_bytes()
	})
	.await;
	server.abort();
	let _ = server.await;
	assert_single_error(&result.expect("email must control the minimum release frontier"));
}

#[tokio::test]
async fn verified_reject_set_releases_safe_prefix_before_provider_finishes() {
	let safe = "safe! ".repeat(20);
	let padding = "safe! ".repeat(220);
	let after = bytes::Bytes::from(
		[
			event("212-555-0100", true),
			bytes::Bytes::from_static(b"data: [DONE]\n\n"),
		]
		.concat(),
	);
	let (addr, release, _started, server) =
		provider(vec![event(&safe, false), event(&padding, false)], after).await;
	let (_bind, io) = gateway(addr, false).await;
	let result = tokio::time::timeout(Duration::from_secs(10), async {
		let response = RequestBuilder::new(Method::POST, "http://lo/v1/chat/completions")
			.body(request())
			.send(io)
			.await
			.unwrap();
		assert_eq!(response.status(), StatusCode::OK);
		let mut body = response.into_body();
		let first = body.frame().await.unwrap().unwrap().into_data().unwrap();
		assert_eq!(collected_content(&first), safe);
		release.send(()).unwrap();
		let rest = body.collect().await.unwrap().to_bytes();
		[first, rest].concat()
	})
	.await;
	server.abort();
	let _ = server.await;
	let output = result.expect("safe text must reach the client before provider completion");
	let text = String::from_utf8_lossy(&output);
	assert!(text.contains("guardrail_blocked"));
	assert!(text.contains("classified by regex"));
	assert!(!text.contains("212-555-0100"));
	assert!(!text.contains("[DONE]"));
}
