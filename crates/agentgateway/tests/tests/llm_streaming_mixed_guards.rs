use agentgateway::llm::custom;

use super::llm_streaming_ssn::{collected_content, event, provider, request};
use crate::common::prelude::*;

fn guard(action: &str, name: &str, label: &str) -> Value {
	json!({"regex":{"action":action,"rules":[{"builtin":name}]},"rejection":{"status":451,"bodyExpression":format!("'{label}:' + guardrails[0].guard + ':' + string(size(guardrails))")}})
}
async fn gateway(addr: std::net::SocketAddr, guards: Value) -> (TestBind, MemoryClient) {
	let mut bind = setup_proxy_test("{}")
		.unwrap()
		.with_bind(simple_bind())
		.with_raw_backend(custom_llm_backend(
			"mixed-guards-http",
			SimpleBackendReference::InlineBackend(Target::Address(addr)),
			vec![custom::ProviderFormat::Completions],
		))
		.with_route(basic_named_route("/mixed-guards-http".into()));
	bind.attach_route_policy(json!({"ai":{"routes":{"/v1/chat/completions":"completions"},"promptGuard":{"streaming":"Enabled","response":guards}}})).await;
	bind
		.attach_frontend_policy(json!({"http":{"maxBufferSize":4096}}))
		.await;
	let io = bind.serve_http(BIND_KEY);
	(bind, io)
}
fn assert_error(output: &[u8], winner: &str, safe: &str) {
	let text = std::str::from_utf8(output).unwrap();
	let values: Vec<Value> = text
		.lines()
		.filter_map(|line| line.strip_prefix("data: "))
		.map(|line| serde_json::from_str(line).unwrap())
		.collect();
	let errors: Vec<_> = values
		.iter()
		.filter(|value| value.get("error").is_some())
		.collect();
	assert_eq!(
		errors,
		vec![
			&json!({"error":{"type":"guardrail_blocked","code":"guardrail_intervention","message":format!("{winner}:regex:1")}})
		]
	);
	assert_eq!(values.last(), errors.first().copied());
	let content: String = values
		.iter()
		.flat_map(|value| value["choices"].as_array().into_iter().flatten())
		.filter_map(|choice| choice["delta"]["content"].as_str())
		.collect();
	assert_eq!(content, safe);
	assert!(!text.contains("000-00-0000"));
	assert!(!text.contains("[DONE]"));
}

#[rstest::rstest]
#[case::ssn("ssn", "000-00-0000", "<SSN>")]
#[case::sin("caSin", "000-000-000", "<CA_SIN>")]
#[case::card("creditCard", "4111111111111111", "<CREDIT_CARD>")]
#[case::email("email", "a@b.c", "<EMAIL_ADDRESS>")]
#[case::phone("phoneNumber", "212-555-0100", "<PHONE_NUMBER>")]
#[tokio::test]
async fn mixed_guards_http_all_detectors_mask_before_later_reject_and_audit(
	#[case] name: &str,
	#[case] text: &str,
	#[case] marker: &str,
	#[values(false, true)] audit_first: bool,
) {
	let specs = if audit_first {
		json!([
			guard("audit", name, "audit"),
			guard("mask", name, "mask"),
			guard("reject", name, "reject")
		])
	} else {
		json!([
			guard("mask", name, "mask"),
			guard("audit", name, "audit"),
			guard("reject", name, "reject")
		])
	};
	let cut = text.len() / 2;
	let (addr, release, _started, server) = provider(
		vec![
			event(&text[..cut], false),
			event(&format!("{}>", &text[cut..]), false),
		],
		bytes::Bytes::from(
			[
				event("", true),
				bytes::Bytes::from_static(b"data: [DONE]\n\n"),
			]
			.concat(),
		),
	)
	.await;
	let (_bind, io) = gateway(addr, specs).await;
	let result = tokio::time::timeout(Duration::from_secs(10), async {
		let response = RequestBuilder::new(Method::POST, "http://lo/v1/chat/completions")
			.body(request())
			.send(io)
			.await
			.unwrap();
		assert_eq!(response.status(), StatusCode::OK);
		let mut body = response.into_body();
		let mut output = Vec::new();
		while collected_content(&output) != format!("{marker}>") {
			output.extend_from_slice(&body.frame().await.unwrap().unwrap().into_data().unwrap());
		}
		assert!(!String::from_utf8_lossy(&output).contains(text));
		release.send(()).unwrap();
		output.extend_from_slice(&body.collect().await.unwrap().to_bytes());
		output
	})
	.await;
	server.abort();
	let _ = server.await;
	let output =
		result.expect("transformed output must cross mixed guards before provider completion");
	assert_eq!(collected_content(&output), format!("{marker}>"));
	assert!(String::from_utf8_lossy(&output).contains("[DONE]"));
}

#[rstest::rstest]
#[tokio::test]
async fn mixed_guards_http_later_reject_waits_for_prior_mask_audit_outcomes_during_long_drain(
	#[values("mask", "audit")] prior: &str,
	#[values(false, true)] late_hit: bool,
) {
	let specs = json!([
		guard(prior, "ssn", "prior"),
		guard("reject", "email", "winner"),
		guard("mask", "phoneNumber", "skipped")
	]);
	let mut after = vec![event(&"safe! ".repeat(20), false); 600];
	after.push(event(if late_hit { "000-00-0000>" } else { "safe!" }, true));
	after.push(bytes::Bytes::from_static(b"data: [DONE]\n\n"));
	let after = bytes::Bytes::from(after.concat());
	assert!(after.len() > 4096 * 16);
	let (addr, release, started, server) = provider(vec![event("a@b.c>", false)], after).await;
	let (_bind, io) = gateway(addr, specs).await;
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
			"winner body is fixed but visited prior outcome is not"
		);
		release.send(()).unwrap();
		body.collect().await.unwrap().to_bytes()
	})
	.await;
	server.abort();
	let _ = server.await;
	assert_error(
		&result.expect("bounded drain must settle earlier outcome"),
		"winner",
		"",
	);
}

#[rstest::rstest]
#[tokio::test]
async fn mixed_guards_http_late_earlier_reject_stops_after_safe_transformed_progress(
	#[values("mask", "audit")] after: &str,
) {
	let specs = json!([
		guard("reject", "ssn", "first"),
		guard(after, "email", "downstream")
	]);
	let tail = bytes::Bytes::from(
		[
			event("000-00-0000>", true),
			bytes::Bytes::from_static(b"data: [DONE]\n\n"),
		]
		.concat(),
	);
	let (addr, release, _started, server) = provider(vec![event("a@b.c>", false)], tail).await;
	let (_bind, io) = gateway(addr, specs).await;
	let safe = if after == "mask" {
		"<EMAIL_ADDRESS>>"
	} else {
		"a@b.c>"
	};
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
	assert_error(
		&result.expect("safe prefix must progress before later earlier-guard match"),
		"first",
		safe,
	);
}

#[rstest::rstest]
#[tokio::test]
async fn mixed_guards_http_known_prior_positive_and_rejection_finish_before_eof(
	#[values("mask", "audit")] prior: &str,
) {
	let specs = json!([
		guard(prior, "ssn", "prior"),
		guard("reject", "email", "winner")
	]);
	let (addr, _release, _started, server) = provider(
		vec![event("000-00-0000> a@b.c>", false)],
		bytes::Bytes::from_static(b"data: [DONE]\n\n"),
	)
	.await;
	let (_bind, io) = gateway(addr, specs).await;
	let result = tokio::time::timeout(Duration::from_secs(10), async {
		let response = RequestBuilder::new(Method::POST, "http://lo/v1/chat/completions")
			.body(request())
			.send(io)
			.await
			.unwrap();
		assert_eq!(response.status(), StatusCode::OK);
		response.into_body().collect().await.unwrap().to_bytes()
	})
	.await;
	server.abort();
	let _ = server.await;
	assert_error(
		&result.expect("all visited outcomes are known before EOF"),
		"winner",
		"",
	);
}
