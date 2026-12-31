use super::llm_streaming_ssn::{collected_content, event, gateway_builtin, provider, request};
use crate::common::prelude::*;

const BUFFER: usize = 65_536;

#[rstest::rstest]
#[case::mask_later_word("mask", "+49 30 1234", " 5678", true)]
#[case::reject_later_word("reject", "+49 30 1234", " 5678", true)]
#[case::mask_later_digits_invalidate("mask", "212-555-0100", "123456", false)]
#[case::reject_later_digits_invalidate("reject", "212-555-0100", "123456", false)]
#[tokio::test]
async fn verified_phone_holds_whole_candidate_until_later_words_or_digits_arrive(
	#[case] action: &str,
	#[case] prefix: &str,
	#[case] suffix: &str,
	#[case] matched: bool,
) {
	let after = bytes::Bytes::from(
		[
			event(suffix, true),
			bytes::Bytes::from_static(b"data: [DONE]\n\n"),
		]
		.concat(),
	);
	let (addr, release, started, server) = provider(vec![event(prefix, false)], after).await;
	let (mut bind, _initial_io) = gateway_builtin(addr, action, "phoneNumber").await;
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
			"incremental headers precede the provider's completion"
		);
		let mut body = response.into_body();
		started.await.unwrap();
		assert!(
			tokio::time::timeout(Duration::from_millis(50), body.frame())
				.await
				.is_err(),
			"an earlier valid prefix must not escape before the whole phone candidate is immutable"
		);
		release.send(()).unwrap();
		body.collect().await.unwrap().to_bytes()
	})
	.await;
	server.abort();
	let _ = server.await;
	let output = result.expect("phone verdict must finish after real candidate completion");
	let text = String::from_utf8_lossy(&output);
	if matched && action == "reject" {
		let data: Vec<_> = text
			.lines()
			.filter_map(|line| line.strip_prefix("data: "))
			.collect();
		assert_eq!(data.len(), 1);
		assert_eq!(
			serde_json::from_str::<Value>(data[0]).unwrap(),
			json!({"error":{"type":"guardrail_blocked","code":"guardrail_intervention","message":"classified by regex"}})
		);
		assert!(!text.contains(prefix));
		assert!(!text.contains("[DONE]"));
	} else if matched {
		assert_eq!(collected_content(&output), "<PHONE_NUMBER>");
		assert_eq!(text.matches("<PHONE_NUMBER>").count(), 1);
		assert!(!text.contains(prefix));
	} else {
		assert_eq!(collected_content(&output), format!("{prefix}{suffix}"));
		assert!(!text.contains("guardrail_blocked"));
		assert!(!text.contains("<PHONE_NUMBER>"));
	}
}

#[tokio::test]
async fn verified_phone_mask_releases_before_provider_finish_and_streams_beyond_buffer() {
	let safe = "safe!".repeat(250);
	let before = vec![event("212-555-0100!", false), event(&safe, false)];
	let tail = "safe!".repeat(200);
	let mut later = vec![event(&tail, false); 100];
	later.push(event("", true));
	later.push(bytes::Bytes::from_static(b"data: [DONE]\n\n"));
	let after = bytes::Bytes::from(later.concat());
	assert!(after.len() > BUFFER);
	let (addr, release, _started, server) = provider(before, after).await;
	let (mut bind, _initial_io) = gateway_builtin(addr, "mask", "phoneNumber").await;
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
		while !String::from_utf8_lossy(&output).contains("<PHONE_NUMBER>") {
			output.extend_from_slice(&body.frame().await.unwrap().unwrap().into_data().unwrap());
		}
		assert!(!String::from_utf8_lossy(&output).contains("212-555-0100"));
		release.send(()).unwrap();
		output.extend_from_slice(&body.collect().await.unwrap().to_bytes());
		output
	})
	.await;
	server.abort();
	let _ = server.await;
	let output = result.expect("committed phone marker must arrive before provider completion");
	assert_eq!(
		collected_content(&output),
		format!("<PHONE_NUMBER>!{safe}{}", tail.repeat(100))
	);
	assert_eq!(
		String::from_utf8_lossy(&output)
			.matches("<PHONE_NUMBER>")
			.count(),
		1
	);
}

#[tokio::test]
async fn verified_phone_rejects_a_settled_candidate_before_provider_completion() {
	let before = vec![event(
		&format!("212-555-0100!{}", "safe!".repeat(250)),
		false,
	)];
	let (addr, release, _started, server) = provider(before, event("", true)).await;
	let (mut bind, _initial_io) = gateway_builtin(addr, "reject", "phoneNumber").await;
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
		response.into_body().collect().await.unwrap().to_bytes()
	})
	.await;
	server.abort();
	let _ = server.await;
	drop(release);
	let output = result.expect("stable candidate must reject while provider remains paused");
	let text = String::from_utf8_lossy(&output);
	assert!(text.contains("guardrail_blocked"));
	assert!(text.contains("classified by regex"));
	assert!(!text.contains("212-555-0100"));
	assert!(!text.contains("[DONE]"));
}
