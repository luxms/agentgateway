//! Actual client gates exercise shared message/tool scope ordering after translation.
use agentgateway::llm::custom;

use super::llm_buffered_chat_tools::{args, chat, event, request};
use super::llm_streaming_chat_tools::{converted, failures, gateway};
use super::llm_streaming_ssn::provider;
use crate::common::prelude::*;

fn guard(action: &str, builtin: &str, scope: Value, body: &str) -> Value {
	json!({"scope":scope,"regex":{"action":action,"rules":[{"builtin":builtin}]},"rejection":{"body":body,"status":451}})
}
fn text(value: &str) -> bytes::Bytes {
	event(
		json!({"id":"chat-tools-http","object":"chat.completion.chunk","created":1,"model":"served-tools","choices":[{"index":0,"delta":{"role":"assistant","content":value},"finish_reason":null}]}),
	)
}
fn content(bytes: &[u8]) -> String {
	std::str::from_utf8(bytes)
		.unwrap()
		.lines()
		.filter_map(|line| line.strip_prefix("data: "))
		.filter_map(|data| serde_json::from_str::<Value>(data).ok())
		.flat_map(|value| value["choices"].as_array().cloned().unwrap_or_default())
		.filter_map(|choice| choice["delta"]["content"].as_str().map(str::to_owned))
		.collect()
}

#[rstest::rstest]
#[case::native_http1(false, false)]
#[case::native_http2(false, true)]
#[case::translated_http1(true, false)]
#[case::translated_http2(true, true)]
#[tokio::test]
async fn streaming_scoped_chat_http_masked_message_progresses_before_tool_barrier(
	#[case] translate: bool,
	#[case] http2: bool,
) {
	let (before, after) = if translate {
		let (before, after) = converted("bob@example.com");
		(
			before
				.into_iter()
				.map(|bytes| {
					bytes::Bytes::from(
						std::str::from_utf8(&bytes)
							.unwrap()
							.replace("safe prefix", "alice@example.net>"),
					)
				})
				.collect(),
			after,
		)
	} else {
		(
			vec![
				text("alice@example.net>"),
				chat(r#"{"value":"bob@example.com"}"#, true, false),
			],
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
	let (_bind, io) = gateway(
		addr,
		if translate {
			custom::ProviderFormat::Messages
		} else {
			custom::ProviderFormat::Completions
		},
		json!([guard(
			"mask",
			"email",
			json!(["messages", "toolInput"]),
			"scoped blocked"
		)]),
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
		while !content(&bytes).contains("<EMAIL_ADDRESS>") {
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
		let (arguments, calls) = args(&bytes);
		assert!(arguments.is_empty());
		assert!(calls.iter().all(|call| {
			call["function"]["arguments"]
				.as_str()
				.is_none_or(str::is_empty)
		}));
		assert!(!String::from_utf8_lossy(&bytes).contains("alice"));
		assert!(!String::from_utf8_lossy(&bytes).contains("bob"));
		release.send(()).unwrap();
		bytes.extend_from_slice(&body.collect().await.unwrap().to_bytes());
		bytes
	})
	.await;
	server.abort();
	let _ = server.await;
	let bytes =
		result.expect("client must see a sanitized message while provider waits before tool closure");
	assert_eq!(content(&bytes), "<EMAIL_ADDRESS>>");
	assert_eq!(
		serde_json::from_str::<Value>(&args(&bytes).0).unwrap(),
		json!({"value":"<EMAIL_ADDRESS>"})
	);
	assert!(failures(&bytes).is_empty());
	assert!(String::from_utf8_lossy(&bytes).contains("[DONE]"));
}

#[rstest::rstest]
#[case::http1(false)]
#[case::http2(true)]
#[tokio::test]
async fn streaming_scoped_chat_http_late_invalid_tool_delivers_error_after_message_mask(
	#[case] http2: bool,
) {
	let (addr, release, _started, server) = provider(
		vec![text("alice@example.net>"), chat("{}", true, false)],
		bytes::Bytes::from(
			[
				chat("[]", false, true),
				bytes::Bytes::from_static(b"data: [DONE]\n\n"),
			]
			.concat(),
		),
	)
	.await;
	let (_bind, io) = gateway(
		addr,
		custom::ProviderFormat::Completions,
		json!([
			guard("mask", "email", json!(["messages"]), "message"),
			guard("audit", "email", json!(["toolInput"]), "tool")
		]),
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
		while !content(&bytes).contains("<EMAIL_ADDRESS>") {
			bytes.extend_from_slice(&body.frame().await.unwrap().unwrap().into_data().unwrap());
		}
		release.send(()).unwrap();
		while let Some(frame) = body.frame().await {
			bytes.extend_from_slice(
				&frame
					.expect("error event must arrive with clean HTTP EOF")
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
	assert_eq!(content(&bytes), "<EMAIL_ADDRESS>>");
	assert!(args(&bytes).0.is_empty());
	assert!(!String::from_utf8_lossy(&bytes).contains("alice"));
	assert!(!String::from_utf8_lossy(&bytes).contains("[DONE]"));
}

#[rstest::rstest]
#[case::earlier_hit(true)]
#[case::earlier_absent(false)]
#[tokio::test]
async fn streaming_scoped_chat_http_configured_scope_order_waits_for_later_tool(#[case] hit: bool) {
	let after = bytes::Bytes::from(
		[
			chat(
				&serde_json::to_string(&json!({"value":if hit{"123-45-6789"}else{"harmless"}})).unwrap(),
				true,
				true,
			),
			bytes::Bytes::from_static(b"data: [DONE]\n\n"),
		]
		.concat(),
	);
	let (addr, release, _started, server) =
		provider(vec![text("safe prose>"), text("alice@example.net>")], after).await;
	let (_bind, io) = gateway(
		addr,
		custom::ProviderFormat::Completions,
		json!([
			guard("reject", "ssn", json!(["toolInput"]), "earlier tool"),
			guard("reject", "email", json!(["messages"]), "later message")
		]),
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
		while !content(&bytes).contains("safe prose>") {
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
		assert!(failures(&bytes).is_empty());
		release.send(()).unwrap();
		bytes.extend_from_slice(&body.collect().await.unwrap().to_bytes());
		bytes
	})
	.await;
	server.abort();
	let _ = server.await;
	let bytes = result.unwrap();
	let errors = failures(&bytes);
	assert_eq!(errors.len(), 1);
	assert_eq!(errors[0]["code"], "guardrail_intervention");
	assert_eq!(
		errors[0]["message"],
		if hit { "earlier tool" } else { "later message" }
	);
	assert_eq!(content(&bytes), "safe prose>");
	assert!(args(&bytes).0.is_empty());
	assert!(!String::from_utf8_lossy(&bytes).contains("[DONE]"));
}
