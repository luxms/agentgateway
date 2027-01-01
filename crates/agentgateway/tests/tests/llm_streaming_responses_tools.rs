//! Native tool fences are observed by real HTTP clients, including translated output.
use agentgateway::llm::custom;

use super::llm_buffered_chat_tools::chat;
use super::llm_buffered_responses::{event, request};
use super::llm_buffered_responses_tools::{events, native};
use super::llm_streaming_responses::gateway_with_protocol;
use super::llm_streaming_ssn::provider;
use crate::common::prelude::*;

fn guard(action: &str) -> Value {
	json!({"scope":["toolInput"],"regex":{"action":action,"rules":[{"builtin":"email"}]},"rejection":{"status":451,"body":"native tools blocked"}})
}
fn appended(bytes: &[u8]) -> String {
	let mut text = String::new();
	for event in events(bytes) {
		if event["type"] == "response.output_item.added" {
			for field in ["arguments", "input"] {
				if let Some(value) = event["item"][field].as_str() {
					text.push_str(value);
				}
			}
		} else if matches!(
			event["type"].as_str(),
			Some("response.function_call_arguments.delta" | "response.custom_tool_call_input.delta")
		) {
			text.push_str(event["delta"].as_str().unwrap());
		}
	}
	text
}
fn failure(bytes: &[u8], code: &str) {
	let values = events(bytes);
	let errors: Vec<_> = values
		.iter()
		.filter(|event| event["type"] == "error")
		.collect();
	assert_eq!(errors.len(), 1);
	assert_eq!(errors[0]["code"], code);
	assert!(!values.iter().any(|event| matches!(
		event["type"].as_str(),
		Some("response.completed" | "response.incomplete")
	)));
}

#[rstest::rstest]
#[case::function_audit_h1("function_call", "audit", false)]
#[case::function_audit_h2("function_call", "audit", true)]
#[case::custom_audit_h1("custom_tool_call", "audit", false)]
#[case::custom_audit_h2("custom_tool_call", "audit", true)]
#[case::function_mask_h1("function_call", "mask", false)]
#[case::function_mask_h2("function_call", "mask", true)]
#[case::custom_mask_h1("custom_tool_call", "mask", false)]
#[case::custom_mask_h2("custom_tool_call", "mask", true)]
#[tokio::test]
async fn streaming_responses_tools_http_unchanged_seal_progress_and_changed_terminal_fence(
	#[case] kind: &str,
	#[case] action: &str,
	#[case] http2: bool,
) {
	let (before, after) = native(kind, false);
	let (addr, release, _started, server) = provider(before, after).await;
	let (_bind, io) = gateway_with_protocol(
		addr,
		json!([guard(action)]),
		custom::ProviderFormat::Responses,
		http2,
	)
	.await;
	let result = tokio::time::timeout(Duration::from_secs(15), async {
		let response = RequestBuilder::new(Method::POST, "http://lo/v1/responses")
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
		if action == "audit" {
			while appended(&bytes).is_empty() {
				bytes.extend_from_slice(&body.frame().await.unwrap().unwrap().into_data().unwrap());
			}
			assert!(appended(&bytes).contains("alice"));
		} else {
			assert!(
				tokio::time::timeout(Duration::from_millis(40), async {
					while let Some(frame) = body.frame().await {
						bytes.extend_from_slice(&frame.unwrap().into_data().unwrap());
					}
				})
				.await
				.is_err()
			);
			assert!(appended(&bytes).is_empty());
			assert!(!String::from_utf8_lossy(&bytes).contains("alice"));
		}
		assert!(
			!events(&bytes)
				.iter()
				.any(|event| event["type"] == "response.completed")
		);
		release.send(()).unwrap();
		bytes.extend_from_slice(&body.collect().await.unwrap().to_bytes());
		bytes
	})
	.await;
	server.abort();
	let _ = server.await;
	let bytes = result.expect("native tool release fence must be visible before provider terminal");
	let values = events(&bytes);
	assert_eq!(values.last().unwrap()["type"], "response.completed");
	let field = if kind == "function_call" {
		"arguments"
	} else {
		"input"
	};
	let final_text = values.last().unwrap()["response"]["output"][0][field]
		.as_str()
		.unwrap();
	assert_eq!(appended(&bytes), final_text);
	if action == "mask" {
		assert!(!String::from_utf8_lossy(&bytes).contains("alice"));
		assert!(final_text.contains("<EMAIL_ADDRESS>"));
	}
	for value in &values {
		if value["type"] == "response.output_item.done" {
			assert_eq!(value["item"][field], final_text);
		}
		if value.get(field).is_some() {
			assert_eq!(value[field], final_text);
		}
	}
}

#[rstest::rstest]
#[case::http1(false)]
#[case::http2(true)]
#[tokio::test]
async fn streaming_responses_tools_http_reject_delivers_native_event_and_clean_eof(
	#[case] http2: bool,
) {
	let (before, after) = native("function_call", false);
	let (addr, _release, _started, server) = provider(before, after).await;
	let (_bind, io) = gateway_with_protocol(
		addr,
		json!([guard("reject")]),
		custom::ProviderFormat::Responses,
		http2,
	)
	.await;
	let result = tokio::time::timeout(Duration::from_secs(10), async {
		let response = RequestBuilder::new(Method::POST, "http://lo/v1/responses")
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
		read_body_raw(response.into_body()).await
	})
	.await;
	server.abort();
	let _ = server.await;
	let bytes = result.unwrap();
	failure(&bytes, "guardrail_intervention");
	assert_eq!(
		events(&bytes).last().unwrap()["message"],
		"native tools blocked"
	);
	assert!(appended(&bytes).is_empty());
	assert!(!String::from_utf8_lossy(&bytes).contains("alice"));
}

#[rstest::rstest]
#[case::http1(false)]
#[case::http2(true)]
#[tokio::test]
async fn streaming_responses_tools_http_late_carrier_converts_held_mask_to_rejection(
	#[case] http2: bool,
) {
	let (before, after) = native("function_call", false);
	let mut terminal = events(&after).pop().unwrap();
	let carrier = json!({"type":"reasoning","id":"carrier-late","status":"completed","summary":[],"encrypted_content":agent_llm::conversion::ToolCallSignatureCarrier::encode("call-http","opaque")});
	terminal["response"]["output"]
		.as_array_mut()
		.unwrap()
		.push(carrier);
	let (addr, release, _started, server) = provider(before, event(terminal)).await;
	let (_bind, io) = gateway_with_protocol(
		addr,
		json!([guard("mask")]),
		custom::ProviderFormat::Responses,
		http2,
	)
	.await;
	let result = tokio::time::timeout(Duration::from_secs(15), async {
		let response = RequestBuilder::new(Method::POST, "http://lo/v1/responses")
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
		assert!(
			tokio::time::timeout(Duration::from_millis(40), async {
				while let Some(frame) = body.frame().await {
					bytes.extend_from_slice(&frame.unwrap().into_data().unwrap());
				}
			})
			.await
			.is_err()
		);
		assert!(appended(&bytes).is_empty());
		release.send(()).unwrap();
		bytes.extend_from_slice(&body.collect().await.unwrap().to_bytes());
		bytes
	})
	.await;
	server.abort();
	let _ = server.await;
	let bytes = result.unwrap();
	failure(&bytes, "guardrail_intervention");
	assert_eq!(
		events(&bytes).last().unwrap()["message"],
		"native tools blocked"
	);
	assert!(appended(&bytes).is_empty());
	assert!(!String::from_utf8_lossy(&bytes).contains("alice"));
}

#[rstest::rstest]
#[case::http1(false)]
#[case::http2(true)]
#[tokio::test]
async fn streaming_responses_tools_http_invalid_completed_value_is_inspection_failure(
	#[case] http2: bool,
) {
	let (before, after) = native("function_call", false);
	let change = |bytes: bytes::Bytes| {
		let mut values = events(&bytes);
		for value in &mut values {
			if value.get("delta").is_some() {
				value["delta"] = json!("{");
			}
			if value.get("arguments").is_some() {
				value["arguments"] = json!("{");
			}
			if value["item"]["arguments"]
				.as_str()
				.is_some_and(|text| !text.is_empty())
			{
				value["item"]["arguments"] = json!("{");
			}
			if let Some(output) = value["response"]
				.get_mut("output")
				.and_then(Value::as_array_mut)
				.and_then(|output| output.first_mut())
			{
				output["arguments"] = json!("{");
			}
		}
		bytes::Bytes::from(values.into_iter().map(event).collect::<Vec<_>>().concat())
	};
	let source = before.into_iter().map(change).collect();
	let (addr, _release, _started, server) = provider(source, change(after)).await;
	let (_bind, io) = gateway_with_protocol(
		addr,
		json!([guard("audit")]),
		custom::ProviderFormat::Responses,
		http2,
	)
	.await;
	let result = tokio::time::timeout(Duration::from_secs(10), async {
		let response = RequestBuilder::new(Method::POST, "http://lo/v1/responses")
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
		read_body_raw(response.into_body()).await
	})
	.await;
	server.abort();
	let _ = server.await;
	let bytes = result.unwrap();
	failure(&bytes, "response_inspection_failed");
	assert!(appended(&bytes).is_empty());
}

#[rstest::rstest]
#[case::mask("mask")]
#[case::audit("audit")]
#[tokio::test]
async fn streaming_responses_tools_http_real_chat_conversion_preserves_native_identity(
	#[case] action: &str,
) {
	let before = vec![chat(r#"{"email":"alice\u0040"#, true, false)];
	let after = bytes::Bytes::from(
		[
			chat(r#"example.com"}"#, false, true),
			bytes::Bytes::from_static(b"data: [DONE]\n\n"),
		]
		.concat(),
	);
	let (addr, release, _started, server) = provider(before, after).await;
	let (_bind, io) = gateway_with_protocol(
		addr,
		json!([guard(action)]),
		custom::ProviderFormat::Completions,
		false,
	)
	.await;
	let result = tokio::time::timeout(Duration::from_secs(15), async {
		let response = RequestBuilder::new(Method::POST, "http://lo/v1/responses")
			.body(request())
			.send(io)
			.await
			.unwrap();
		assert_eq!(response.status(), 200);
		let mut body = response.into_body();
		let mut bytes = vec![];
		assert!(
			tokio::time::timeout(Duration::from_millis(40), async {
				while let Some(frame) = body.frame().await {
					bytes.extend_from_slice(&frame.unwrap().into_data().unwrap());
				}
			})
			.await
			.is_err()
		);
		assert!(appended(&bytes).is_empty());
		release.send(()).unwrap();
		bytes.extend_from_slice(&body.collect().await.unwrap().to_bytes());
		bytes
	})
	.await;
	server.abort();
	let _ = server.await;
	let bytes = result.unwrap();
	assert!(String::from_utf8_lossy(&bytes).contains("event: event"));
	let values = events(&bytes);
	let terminal = values.last().unwrap();
	assert_eq!(terminal["type"], "response.completed");
	let calls: Vec<_> = terminal["response"]["output"]
		.as_array()
		.unwrap()
		.iter()
		.filter(|item| item["type"] == "function_call")
		.collect();
	assert_eq!(calls.len(), 1);
	let call = calls[0];
	assert_eq!(call["name"], "lookup");
	assert!(!call["call_id"].as_str().unwrap().is_empty());
	assert_eq!(appended(&bytes), call["arguments"].as_str().unwrap());
	if action == "mask" {
		assert_eq!(call["arguments"], r#"{"email":"<EMAIL_ADDRESS>"}"#);
		assert!(!String::from_utf8_lossy(&bytes).contains("alice"));
	}
	for value in &values {
		if value["type"] == "response.output_item.done" && value["item"]["type"] == "function_call" {
			assert_eq!(value["item"], *call);
		}
	}
}
