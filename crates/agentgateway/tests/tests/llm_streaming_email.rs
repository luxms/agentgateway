use super::llm_streaming_ssn::{collected_content, event, gateway_builtin, provider, request};
use crate::common::prelude::*;

#[tokio::test]
async fn verified_email_rejects_on_first_valid_prefix_before_provider_completion() {
	let before = vec![event("a@b.", false), event("c", false)];
	let after = bytes::Bytes::from(
		[
			event("om", true),
			bytes::Bytes::from_static(b"data: [DONE]\n\n"),
		]
		.concat(),
	);
	let (addr, release, _started, server) = provider(before, after).await;
	let (_bind, io) = gateway_builtin(addr, "reject", "email").await;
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
	drop(release);
	let output = result.expect("valid email prefix must reject before provider finishes");
	let text = String::from_utf8_lossy(&output);
	assert!(text.contains("guardrail_blocked"));
	assert!(text.contains("classified by regex"));
	assert!(!text.contains("a@b."));
	assert!(!text.contains("[DONE]"));
}

#[tokio::test]
async fn verified_email_mask_releases_once_then_accepts_domain_growth_beyond_buffer() {
	const BUFFER: usize = 4096;
	let before = vec![event("a@b.c", false)];
	let mut remaining = vec![event("om.example", false); 800];
	remaining.push(event("", true));
	remaining.push(bytes::Bytes::from_static(b"data: [DONE]\n\n"));
	let after = bytes::Bytes::from(remaining.concat());
	assert!(after.len() > BUFFER * 10);
	let (addr, release, _started, server) = provider(before, after).await;
	let (mut bind, _initial_io) = gateway_builtin(addr, "mask", "email").await;
	bind
		.attach_frontend_policy(json!({"http":{"maxBufferSize":BUFFER}}))
		.await;
	let io = bind.serve_http(BIND_KEY);
	let result = tokio::time::timeout(Duration::from_secs(10), async {
		let response = RequestBuilder::new(Method::POST, "http://lo/v1/chat/completions")
			.body(request())
			.send(io)
			.await
			.unwrap();
		assert_eq!(response.status(), StatusCode::OK);
		let mut body = response.into_body();
		let mut output = Vec::new();
		while !String::from_utf8_lossy(&output).contains("<EMAIL_ADDRESS>") {
			output.extend_from_slice(&body.frame().await.unwrap().unwrap().into_data().unwrap());
		}
		assert!(!String::from_utf8_lossy(&output).contains("a@b.c"));
		release.send(()).unwrap();
		output.extend_from_slice(&body.collect().await.unwrap().to_bytes());
		output
	})
	.await;
	server.abort();
	let _ = server.await;
	let output = result.expect("email marker must reach client before domain continuation");
	assert_eq!(collected_content(&output), "<EMAIL_ADDRESS>");
	assert_eq!(
		String::from_utf8_lossy(&output)
			.matches("<EMAIL_ADDRESS>")
			.count(),
		1
	);
}

#[tokio::test]
async fn verified_email_pending_dot_stays_held_then_becomes_next_nonoverlapping_match() {
	let before = vec![event("a@b.c", false), event(".", false)];
	let after = bytes::Bytes::from(
		[
			event("@d.e", true),
			bytes::Bytes::from_static(b"data: [DONE]\n\n"),
		]
		.concat(),
	);
	let (addr, release, _started, server) = provider(before, after).await;
	let (_bind, io) = gateway_builtin(addr, "mask", "email").await;
	let result = tokio::time::timeout(Duration::from_secs(10), async {
		let response = RequestBuilder::new(Method::POST, "http://lo/v1/chat/completions")
			.body(request())
			.send(io)
			.await
			.unwrap();
		assert_eq!(response.status(), StatusCode::OK);
		let mut body = response.into_body();
		let mut output = Vec::new();
		while !String::from_utf8_lossy(&output).contains("<EMAIL_ADDRESS>") {
			output.extend_from_slice(&body.frame().await.unwrap().unwrap().into_data().unwrap());
		}
		assert_eq!(collected_content(&output), "<EMAIL_ADDRESS>");
		assert!(
			tokio::time::timeout(Duration::from_millis(50), body.frame())
				.await
				.is_err(),
			"pending dot cannot escape before its interpretation is known"
		);
		release.send(()).unwrap();
		output.extend_from_slice(&body.collect().await.unwrap().to_bytes());
		output
	})
	.await;
	server.abort();
	let _ = server.await;
	let output = result.expect("pending dot must become the next local part");
	assert_eq!(collected_content(&output), "<EMAIL_ADDRESS><EMAIL_ADDRESS>");
}

#[rstest::rstest]
#[case::reject("reject")]
#[case::mask("mask")]
#[tokio::test]
async fn verified_email_holds_legacy_window_sized_local_part_until_domain_arrives(
	#[case] action: &str,
) {
	const BUFFER: usize = 4096;
	let local = "x".repeat(1024);
	let after = bytes::Bytes::from(
		[
			event("@b.c", true),
			bytes::Bytes::from_static(b"data: [DONE]\n\n"),
		]
		.concat(),
	);
	let (addr, release, started, server) = provider(vec![event(&local, false)], after).await;
	let (mut bind, _initial_io) = gateway_builtin(addr, action, "email").await;
	bind
		.attach_frontend_policy(json!({"http":{"maxBufferSize":BUFFER}}))
		.await;
	let io = bind.serve_http(BIND_KEY);
	let result = tokio::time::timeout(Duration::from_secs(10), async {
		let response = RequestBuilder::new(Method::POST, "http://lo/v1/chat/completions")
			.body(request())
			.send(io)
			.await
			.unwrap();
		assert_eq!(
			response.status(),
			StatusCode::OK,
			"incremental headers must arrive while the provider is still paused"
		);
		let mut body = response.into_body();
		started.await.unwrap();
		assert!(
			tokio::time::timeout(Duration::from_millis(50), body.frame())
				.await
				.is_err(),
			"the legacy 1024-byte threshold cannot release an unfinished email local part"
		);
		release.send(()).unwrap();
		body.collect().await.unwrap().to_bytes()
	})
	.await;
	server.abort();
	let _ = server.await;
	let output =
		result.expect("stream must settle after the withheld local part receives its domain");
	let text = String::from_utf8_lossy(&output);
	assert!(!text.contains(&local));
	assert!(!text.contains("@b.c"));
	if action == "reject" {
		let events: Vec<_> = text
			.lines()
			.filter_map(|line| line.strip_prefix("data: "))
			.collect();
		assert_eq!(events.len(), 1, "no content deltas may precede rejection");
		assert_eq!(
			serde_json::from_str::<serde_json::Value>(events[0]).unwrap(),
			json!({"error": {
				"type": "guardrail_blocked",
				"code": "guardrail_intervention",
				"message": "classified by regex"
			}})
		);
		assert!(text.contains("guardrail_blocked"));
		assert!(text.contains("classified by regex"));
		assert!(!text.contains("[DONE]"));
	} else {
		assert_eq!(collected_content(&output), "<EMAIL_ADDRESS>");
		assert_eq!(text.matches("<EMAIL_ADDRESS>").count(), 1);
		assert!(!text.contains("guardrail_blocked"));
		assert!(text.contains("[DONE]"));
	}
}
