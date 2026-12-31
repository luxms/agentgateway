use super::llm_streaming_ssn::{collected_content, event, gateway_builtin, provider, request};
use crate::common::prelude::*;

const MARKER: &str = "<EMAIL_ADDRESS>";

#[rstest::rstest]
#[case::ssn("ssn", "000-00-0000", "<SSN>")]
#[case::sin("caSin", "000-000-000", "<CA_SIN>")]
#[case::card("creditCard", "4111111111111111", "<CREDIT_CARD>")]
#[case::email("email", "a@b.c", "<EMAIL_ADDRESS>")]
#[case::phone("phoneNumber", "212-555-0100", "<PHONE_NUMBER>")]
#[tokio::test]
async fn verified_builtin_delimiter_progress_preserves_following_detection(
	#[case] builtin: &str,
	#[case] sensitive: &str,
	#[case] replacement: &str,
	#[values("reject", "mask")] action: &str,
) {
	let cut = sensitive.len() / 2;
	let after = bytes::Bytes::from(
		[
			event(&sensitive[..cut], false),
			event(&sensitive[cut..], true),
			bytes::Bytes::from_static(b"data: [DONE]\n\n"),
		]
		.concat(),
	);
	let (addr, release, started, server) = provider(vec![event(MARKER, false)], after).await;
	let (mut bind, _initial_io) = gateway_builtin(addr, action, builtin).await;
	bind
		.attach_frontend_policy(json!({"http":{"maxBufferSize":4096}}))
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
		started.await.unwrap();
		let mut output = Vec::new();
		while collected_content(&output) != MARKER {
			output.extend_from_slice(&body.frame().await.unwrap().unwrap().into_data().unwrap());
		}
		assert!(
			tokio::time::timeout(Duration::from_millis(25), body.frame())
				.await
				.is_err(),
			"marker progress must happen while the provider is still open and paused"
		);
		release.send(()).unwrap();
		output.extend_from_slice(&body.collect().await.unwrap().to_bytes());
		output
	})
	.await;
	server.abort();
	let _ = server.await;
	let output = result.expect("actual marker must arrive before provider continuation is released");
	let text = String::from_utf8_lossy(&output);
	if action == "reject" {
		let data: Vec<Value> = text
			.lines()
			.filter_map(|line| line.strip_prefix("data: "))
			.map(|payload| serde_json::from_str(payload).unwrap())
			.collect();
		assert_eq!(
			data.len(),
			2,
			"only the marker and configured rejection may escape"
		);
		assert_eq!(data[0]["choices"][0]["delta"]["content"], MARKER);
		assert_eq!(
			data[1],
			json!({"error":{"type":"guardrail_blocked","code":"guardrail_intervention","message":"classified by regex"}})
		);
		assert!(!text.contains("[DONE]"));
	} else {
		assert_eq!(collected_content(&output), format!("{MARKER}{replacement}"));
		assert!(!text.contains("guardrail_blocked"));
		assert!(text.contains("[DONE]"));
	}
	assert!(!text.contains(sensitive));
}
