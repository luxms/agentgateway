use agentgateway::llm::custom;

use super::llm_streaming_ssn::{collected_content, event, provider, request};
use crate::common::prelude::*;

const BUFFER: usize = 4096;

async fn gateway(addr: std::net::SocketAddr) -> (TestBind, MemoryClient) {
	let mut bind = setup_proxy_test("{}")
		.unwrap()
		.with_bind(simple_bind())
		.with_raw_backend(custom_llm_backend(
			"multi-reject-http",
			SimpleBackendReference::InlineBackend(Target::Address(addr)),
			vec![custom::ProviderFormat::Completions],
		))
		.with_route(basic_named_route("/multi-reject-http".into()));
	let guards: Vec<_> = [("ssn", "earlier"), ("email", "later")].into_iter().map(|(name,label)|json!({"regex":{"action":"reject","rules":[{"builtin":name}]},"rejection":{"status":451,"bodyExpression":format!("'{label}:' + guardrails[0].guard + ':' + string(size(guardrails))")}})).collect();
	bind.attach_route_policy(json!({"ai":{"routes":{"/v1/chat/completions":"completions"},"promptGuard":{"streaming":"Enabled","response":guards}}})).await;
	bind
		.attach_frontend_policy(json!({"http":{"maxBufferSize":BUFFER}}))
		.await;
	let io = bind.serve_http(BIND_KEY);
	(bind, io)
}

fn assert_output(output: &[u8], safe: &str, winner: &str) {
	let text = std::str::from_utf8(output).unwrap();
	let payloads: Vec<Value> = text
		.lines()
		.filter_map(|line| line.strip_prefix("data: "))
		.map(|line| serde_json::from_str(line).unwrap())
		.collect();
	let errors: Vec<_> = payloads
		.iter()
		.filter(|value| value.get("error").is_some())
		.collect();
	assert_eq!(
		errors,
		vec![
			&json!({"error":{"type":"guardrail_blocked","code":"guardrail_intervention","message":format!("{winner}:regex:1")}})
		]
	);
	assert_eq!(payloads.last(), errors.first().copied());
	let content: String = payloads
		.iter()
		.flat_map(|value| value["choices"].as_array().into_iter().flatten())
		.filter_map(|choice| choice["delta"]["content"].as_str())
		.collect();
	assert_eq!(content, safe);
	assert!(!text.contains("a@b.c"));
	assert!(!text.contains("000-00-0000"));
	assert!(!text.contains("[DONE]"));
}

#[rstest::rstest]
#[case::earlier_wins(true, false)]
#[case::later_after_eof(false, false)]
#[case::earlier_after_long_drain(true, true)]
#[case::later_after_long_drain(false, true)]
#[tokio::test]
async fn multi_reject_http_waits_for_configured_winner_and_uses_its_cel(
	#[case] earlier: bool,
	#[case] long: bool,
) {
	let mut remainder = if long {
		vec![event(&"safe! ".repeat(20), false); 600]
	} else {
		Vec::new()
	};
	remainder.push(event(if earlier { "000-00-0000>" } else { "safe!" }, true));
	remainder.push(bytes::Bytes::from_static(b"data: [DONE]\n\n"));
	let after = bytes::Bytes::from(remainder.concat());
	if long {
		assert!(after.len() > BUFFER * 16);
	}
	let (addr, release, started, server) = provider(vec![event("a@b.c>", false)], after).await;
	let (_bind, io) = gateway(addr).await;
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
			"later candidate must not publish a rejection or original data while earlier guard is undecided"
		);
		release.send(()).unwrap();
		body.collect().await.unwrap().to_bytes()
	})
	.await;
	server.abort();
	let _ = server.await;
	let output = result.expect("guard precedence must settle after provider continuation");
	assert_output(&output, "", if earlier { "earlier" } else { "later" });
}

#[tokio::test]
async fn multi_reject_http_releases_safe_prefix_before_provider_completion() {
	let safe = "safe! >";
	let after = bytes::Bytes::from(
		[
			event("a@b.c>", false),
			event("000-00-0000>", true),
			bytes::Bytes::from_static(b"data: [DONE]\n\n"),
		]
		.concat(),
	);
	let (addr, release, _started, server) = provider(vec![event(safe, false)], after).await;
	let (_bind, io) = gateway(addr).await;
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
		[first, body.collect().await.unwrap().to_bytes()].concat()
	})
	.await;
	server.abort();
	let _ = server.await;
	assert_output(
		&result.expect("safe prefix must be delivered while provider is paused"),
		safe,
		"earlier",
	);
}
