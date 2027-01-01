use super::llm_streaming_ssn::{collected_content, event, gateway_builtin, provider, request};
use crate::common::prelude::*;

#[tokio::test]
async fn verified_sin_reject_allows_safe_progress_then_blocks_selected_detector_without_timeout() {
	// A formatted SSN is not a SIN; selecting SIN must leave it alone.
	let first = event("123-45-6789 is safe for this selected detector ", false);
	let next = event("more safety ", false);
	let last = bytes::Bytes::from(
		[
			event("123-456-", false),
			event("789", true),
			bytes::Bytes::from_static(b"data: [DONE]\n\n"),
		]
		.concat(),
	);
	let (addr, release, _started, server) = provider(vec![first.clone(), next], last).await;
	let (_bind, io) = gateway_builtin(addr, "reject", "caSin").await;
	let result = tokio::time::timeout(Duration::from_secs(10), async {
		let response = RequestBuilder::new(Method::POST, "http://lo/v1/chat/completions")
			.body(request())
			.send(io)
			.await
			.unwrap();
		assert_eq!(response.status(), StatusCode::OK);
		let mut body = response.into_body();
		let mut output = Vec::new();
		while output.len() < first.len() {
			output.extend_from_slice(&body.frame().await.unwrap().unwrap().into_data().unwrap());
		}
		assert_eq!(
			output, first,
			"provider waits until harmless committed output reaches client"
		);
		release.send(()).unwrap();
		output.extend_from_slice(&body.collect().await.unwrap().to_bytes());
		output
	})
	.await;
	server.abort();
	let _ = server.await;
	let output = result.expect("SIN Reject must progress before provider completion");
	let text = String::from_utf8_lossy(&output);
	assert!(text.contains("123-45-6789"));
	assert!(text.contains("guardrail_blocked"));
	assert!(text.contains("classified by regex"));
	assert!(!text.contains("123-456-"));
	assert!(!text.contains("\"content\":\"789\""));
	assert!(!text.contains("[DONE]"));
}

#[tokio::test]
async fn verified_sin_mask_releases_single_marker_before_provider_completion() {
	let before = vec![
		event("prefix 123-", false),
		event("456-789 suffix ", false),
		event("more safety ", false),
	];
	let after = bytes::Bytes::from(
		[
			event("", true),
			bytes::Bytes::from_static(b"data: [DONE]\n\n"),
		]
		.concat(),
	);
	let (addr, release, _started, server) = provider(before, after).await;
	let (_bind, io) = gateway_builtin(addr, "mask", "caSin").await;
	let result = tokio::time::timeout(Duration::from_secs(10), async {
		let response = RequestBuilder::new(Method::POST, "http://lo/v1/chat/completions")
			.body(request())
			.send(io)
			.await
			.unwrap();
		assert_eq!(response.status(), StatusCode::OK);
		let mut body = response.into_body();
		let mut output = Vec::new();
		while !String::from_utf8_lossy(&output).contains("<CA_SIN>") {
			output.extend_from_slice(&body.frame().await.unwrap().unwrap().into_data().unwrap());
		}
		let text = String::from_utf8_lossy(&output);
		for fragment in ["123-", "456-", "789"] {
			assert!(
				!text.contains(fragment),
				"original candidate fragment escaped: {text}"
			);
		}
		release.send(()).unwrap();
		output.extend_from_slice(&body.collect().await.unwrap().to_bytes());
		output
	})
	.await;
	server.abort();
	let _ = server.await;
	let output = result.expect("SIN Mask marker must reach client before provider completes");
	assert_eq!(
		collected_content(&output),
		"prefix <CA_SIN> suffix more safety "
	);
	assert_eq!(
		String::from_utf8_lossy(&output).matches("<CA_SIN>").count(),
		1
	);
	assert!(!String::from_utf8_lossy(&output).contains("<SSN>"));
}
