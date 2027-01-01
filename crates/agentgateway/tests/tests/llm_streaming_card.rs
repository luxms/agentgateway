use super::llm_streaming_ssn::{collected_content, event, gateway_builtin, provider, request};
use crate::common::prelude::*;

#[tokio::test]
async fn verified_card_reject_progresses_then_blocks_without_provider_completion_or_buffered_timeout()
 {
	let first = event(
		"SSN 123-45-6789 and SIN 123-456-789 are outside the selected card detector ",
		false,
	);
	let next = event(&"more harmless text ".repeat(6), false);
	let last = bytes::Bytes::from(
		[
			event("4111-1111-", false),
			event("1111-1111", true),
			bytes::Bytes::from_static(b"data: [DONE]\n\n"),
		]
		.concat(),
	);
	let (addr, release, _started, server) = provider(vec![first.clone(), next], last).await;
	let (_bind, io) = gateway_builtin(addr, "reject", "creditCard").await;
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
			"harmless committed output must arrive while provider waits"
		);
		release.send(()).unwrap();
		output.extend_from_slice(&body.collect().await.unwrap().to_bytes());
		output
	})
	.await;
	server.abort();
	let _ = server.await;
	let output = result.expect("verified card Reject must make progress before provider completion");
	let text = String::from_utf8_lossy(&output);
	assert!(text.contains("123-45-6789"));
	assert!(text.contains("123-456-789"));
	assert!(text.contains("guardrail_blocked"));
	assert!(text.contains("classified by regex"));
	assert!(!text.contains("4111-1111-"));
	assert!(!text.contains("1111-1111\""));
	assert!(!text.contains("[DONE]"));
}

#[tokio::test]
async fn verified_card_mask_releases_one_spanning_marker_before_provider_completion() {
	let before = vec![
		event("prefix 4111-", false),
		event("1111-1111-1111 suffix ", false),
		event(&"safe ".repeat(20), false),
	];
	let after = bytes::Bytes::from(
		[
			event("", true),
			bytes::Bytes::from_static(b"data: [DONE]\n\n"),
		]
		.concat(),
	);
	let (addr, release, _started, server) = provider(before, after).await;
	let (_bind, io) = gateway_builtin(addr, "mask", "creditCard").await;
	let result = tokio::time::timeout(Duration::from_secs(10), async {
		let response = RequestBuilder::new(Method::POST, "http://lo/v1/chat/completions")
			.body(request())
			.send(io)
			.await
			.unwrap();
		assert_eq!(response.status(), StatusCode::OK);
		let mut body = response.into_body();
		let mut output = Vec::new();
		while !String::from_utf8_lossy(&output).contains("<CREDIT_CARD>") {
			output.extend_from_slice(&body.frame().await.unwrap().unwrap().into_data().unwrap());
		}
		for original in ["4111-", "1111-"] {
			assert!(!String::from_utf8_lossy(&output).contains(original));
		}
		release.send(()).unwrap();
		output.extend_from_slice(&body.collect().await.unwrap().to_bytes());
		output
	})
	.await;
	server.abort();
	let _ = server.await;
	let output = result.expect("card replacement must reach client before provider completes");
	assert_eq!(
		collected_content(&output),
		format!("prefix <CREDIT_CARD> suffix {}", "safe ".repeat(20))
	);
	assert_eq!(
		String::from_utf8_lossy(&output)
			.matches("<CREDIT_CARD>")
			.count(),
		1
	);
}

#[rstest::rstest]
#[case::reject("reject")]
#[case::mask("mask")]
#[tokio::test]
async fn verified_card_waits_for_extension_of_checksum_valid_temporary_prefix(
	#[case] action: &str,
) {
	let first = event("4111111111111111", false);
	let after = bytes::Bytes::from(
		[
			event("1", true),
			bytes::Bytes::from_static(b"data: [DONE]\n\n"),
		]
		.concat(),
	);
	let expected = bytes::Bytes::from([first.clone(), after.clone()].concat());
	let (addr, release, started, server) = provider(vec![first], after).await;
	let (_bind, io) = gateway_builtin(addr, action, "creditCard").await;
	let received = Arc::new(StdMutex::new(Vec::new()));
	let observed = received.clone();
	let result=tokio::time::timeout(Duration::from_secs(10),async {
        let read=async move {
            let response=RequestBuilder::new(Method::POST,"http://lo/v1/chat/completions").body(request()).send(io).await.unwrap();
            assert_eq!(response.status(),StatusCode::OK);let mut body=response.into_body();
            while let Some(frame)=body.frame().await {if let Ok(data)=frame.unwrap().into_data(){observed.lock().unwrap().extend_from_slice(&data);}}
        };
        tokio::pin!(read);
        tokio::select! {_=started=>{},_=&mut read=>panic!("provider has not supplied final candidate context")}
        assert!(tokio::time::timeout(Duration::from_millis(50),&mut read).await.is_err());
        assert!(received.lock().unwrap().is_empty(),"temporary valid prefix must neither escape nor cause an early verdict");
        release.send(()).unwrap();read.await;
    }).await;
	server.abort();
	let _ = server.await;
	result.expect("invalid extended candidate must complete normally");
	assert_eq!(received.lock().unwrap().as_slice(), expected.as_ref());
}

#[tokio::test]
async fn verified_card_reject_settles_routine_list_before_provider_completion() {
	let before = vec![event("4111-1111-1111-1111 ", false); 4];
	let after = bytes::Bytes::from(
		[
			event("", true),
			bytes::Bytes::from_static(b"data: [DONE]\n\n"),
		]
		.concat(),
	);
	let (addr, release, _started, server) = provider(before, after).await;
	let (_bind, io) = gateway_builtin(addr, "reject", "creditCard").await;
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
	// The provider never received permission to send its final event or finish the body.
	server.abort();
	let _ = server.await;
	drop(release);
	let output = result.expect(
		"stable card finding must reject before provider completion despite connected overlaps",
	);
	let text = String::from_utf8_lossy(&output);
	assert!(text.contains("guardrail_blocked"));
	assert!(text.contains("classified by regex"));
	assert!(!text.contains("4111"));
	assert!(!text.contains("1111"));
	assert!(!text.contains("[DONE]"));
}

#[tokio::test]
async fn verified_open_card_component_masks_beyond_buffer_after_client_observes_first_marker() {
	const BUFFER: usize = 4096;
	let before = vec![event("4111-1111-1111-1111 ", false); 5];
	let mut remaining = vec![event("4111-1111-1111-1111 ", false); 600];
	remaining.push(event("", true));
	remaining.push(bytes::Bytes::from_static(b"data: [DONE]\n\n"));
	let after = bytes::Bytes::from(remaining.concat());
	assert!(after.len() > BUFFER * 10);
	let (addr, release, _started, server) = provider(before, after).await;
	let (mut bind, _initial_io) = gateway_builtin(addr, "mask", "creditCard").await;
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
		while !String::from_utf8_lossy(&output).contains("<CREDIT_CARD>") {
			output.extend_from_slice(&body.frame().await.unwrap().unwrap().into_data().unwrap());
		}
		assert!(!String::from_utf8_lossy(&output).contains("4111"));
		assert!(!String::from_utf8_lossy(&output).contains("1111"));
		// Only this client observation lets the provider extend the still-open component.
		release.send(()).unwrap();
		output.extend_from_slice(&body.collect().await.unwrap().to_bytes());
		output
	})
	.await;
	server.abort();
	let _ = server.await;
	let output = result.expect("one marker must progress before long provider continuation");
	assert_eq!(collected_content(&output), "<CREDIT_CARD> ");
	assert_eq!(
		String::from_utf8_lossy(&output)
			.matches("<CREDIT_CARD>")
			.count(),
		1
	);
	assert!(!String::from_utf8_lossy(&output).contains("4111"));
}
