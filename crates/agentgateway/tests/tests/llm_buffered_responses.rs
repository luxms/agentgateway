//! Public native and translated Responses routes under explicit Buffered protection.
use agentgateway::llm::custom;

use super::llm_streaming_ssn::provider;
use crate::common::prelude::*;

pub(super) fn request() -> Vec<u8> {
	serde_json::to_vec(&json!({
			"model": "replaceme",
			"stream": true,
			"input": "contact"
	}))
	.unwrap()
}
pub(super) fn response(text: &str, reason: Option<&str>) -> Value {
	json!({
			"id": "resp_http",
			"object": "response",
			"created_at": 1,
			"model": "replaceme",
			"status": if reason.is_some() { "incomplete" } else { "completed" },
			"incomplete_details": reason.map(|reason| json!({"reason": reason})),
			"output": [{
					"type": "message",
					"id": "msg_http",
					"role": "assistant",
					"status": "completed",
					"content": [{
							"type": "output_text",
							"text": text,
							"annotations": [],
							"logprobs": null
					}]
			}]
	})
}
pub(super) fn event(value: Value) -> bytes::Bytes {
	bytes::Bytes::from(format!(
		"event: {}\ndata: {value}\n\n",
		value["type"].as_str().unwrap()
	))
}
pub(super) fn native(reason: Option<&str>) -> (Vec<bytes::Bytes>, bytes::Bytes) {
	let mut started = response("", None);
	started["status"] = json!("in_progress");
	started["output"] = json!([]);
	let before = vec![
		event(json!({
				"type": "response.created",
				"sequence_number": 1,
				"response": started
		})),
		event(json!({
				"type": "response.output_item.added",
				"sequence_number": 2,
				"output_index": 0,
				"item": {
						"type": "message",
						"id": "msg_http",
						"role": "assistant",
						"status": "in_progress",
						"content": []
				}
		})),
		event(json!({
				"type": "response.output_text.delta",
				"sequence_number": 3,
				"output_index": 0,
				"content_index": 0,
				"item_id": "msg_http",
				"delta": "alice@"
		})),
	];
	let final_response = response("alice@example.com", reason);
	let after = [
		event(json!({
				"type": "response.output_text.delta",
				"sequence_number": 4,
				"output_index": 0,
				"content_index": 0,
				"item_id": "msg_http",
				"delta": "example.com"
		})),
		event(json!({
				"type": "response.output_text.done",
				"sequence_number": 5,
				"output_index": 0,
				"content_index": 0,
				"item_id": "msg_http",
				"text": "alice@example.com"
		})),
		event(json!({
				"type": "response.content_part.done",
				"sequence_number": 6,
				"output_index": 0,
				"content_index": 0,
				"item_id": "msg_http",
				"part": final_response["output"][0]["content"][0]
		})),
		event(json!({
				"type": "response.output_item.done",
				"sequence_number": 7,
				"output_index": 0,
				"item": final_response["output"][0]
		})),
		event(json!({
				"type": if reason.is_some() { "response.incomplete" } else { "response.completed" },
				"sequence_number": 8,
				"response": final_response
		})),
	]
	.concat();
	(before, bytes::Bytes::from(after))
}
async fn gateway(
	addr: std::net::SocketAddr,
	format: custom::ProviderFormat,
	action: &str,
	timeout: &str,
) -> (TestBind, MemoryClient) {
	let mut bind = setup_proxy_test("{}")
		.unwrap()
		.with_bind(simple_bind())
		.with_raw_backend(custom_llm_backend(
			"buffered-responses",
			SimpleBackendReference::InlineBackend(Target::Address(addr)),
			vec![format],
		))
		.with_route(basic_named_route("/buffered-responses".into()));
	bind
		.attach_route_policy(json!({
				"timeout": {"requestTimeout": timeout},
				"ai": {
						"routes": {"/v1/responses": "responses"},
						"promptGuard": {
								"streaming": "Buffered",
								"response": [{
										"regex": {"action": action, "rules": [{"builtin": "email"}]},
										"rejection": {"status": 451, "body": "native blocked"}
								}]
						}
				}
		}))
		.await;
	let io = bind.serve_http(BIND_KEY);
	(bind, io)
}
#[rstest::rstest]
#[case::completed_mask("mask", None)]
#[case::incomplete_tokens_mask("mask", Some("max_output_tokens"))]
#[case::incomplete_filter_mask("mask", Some("content_filter"))]
#[case::completed_reject("reject", None)]
#[case::incomplete_reject("reject", Some("max_output_tokens"))]
#[tokio::test]
async fn buffered_responses_http_withholds_until_terminal_and_rewrites_every_copy(
	#[case] action: &str,
	#[case] reason: Option<&str>,
) {
	let (before, after) = native(reason);
	let (addr, release, started, server) = provider(before, after).await;
	let (_bind, io) = gateway(addr, custom::ProviderFormat::Responses, action, "10s").await;
	let check = tokio::time::timeout(Duration::from_secs(15), async {
		let req = request();
		let response = send_request_body(io, Method::POST, "http://lo/v1/responses", &req);
		tokio::pin!(response);
		tokio::select! {
			ready = started => ready.unwrap(),
			_ = &mut response => panic!("native response headers escaped before terminal snapshot")
		};
		assert!(
			tokio::time::timeout(Duration::from_millis(50), &mut response)
				.await
				.is_err()
		);
		release.send(()).unwrap();
		let response = response.await;
		let status = response.status();
		(status, read_body_raw(response.into_body()).await)
	})
	.await;
	server.abort();
	let _ = server.await;
	let (status, bytes) = check.unwrap();
	let text = std::str::from_utf8(&bytes).unwrap();
	assert!(!text.contains("alice@"));
	assert!(!text.contains("example.com"));
	if action == "reject" {
		assert_eq!(status, 451);
		assert_eq!(text, "native blocked");
		return;
	}
	assert_eq!(status, 200);
	let events: Vec<Value> = text
		.lines()
		.filter_map(|line| line.strip_prefix("data: "))
		.map(|line| serde_json::from_str(line).unwrap())
		.collect();
	assert_eq!(events[3]["delta"], "");
	assert_eq!(events[2]["delta"], "<EMAIL_ADDRESS>");
	assert_eq!(events[4]["text"], "<EMAIL_ADDRESS>");
	assert_eq!(events[5]["part"]["text"], "<EMAIL_ADDRESS>");
	assert_eq!(events[6]["item"]["content"][0]["text"], "<EMAIL_ADDRESS>");
	assert_eq!(
		events[7]["response"]["output"][0]["content"][0]["text"],
		"<EMAIL_ADDRESS>"
	);
	assert_eq!(
		events[7]["response"]["status"],
		if reason.is_some() {
			"incomplete"
		} else {
			"completed"
		}
	);
	if let Some(reason) = reason {
		assert_eq!(
			events[7]["response"]["incomplete_details"]["reason"],
			reason
		);
	}
}

#[tokio::test]
async fn buffered_responses_http_translated_chat_writer_is_an_admitted_native_stream() {
	let mock = MockServer::start().await;
	let mut wire = String::new();
	for (text, finish) in [("alice@", false), ("example.com", true)] {
		wire.push_str(&format!(
			"data: {}\n\n",
			json!({
					"id": "chat",
					"object": "chat.completion.chunk",
					"created": 1,
					"model": "replaceme",
					"choices": [{
							"index": 0,
							"delta": {"content": text},
							"finish_reason": if finish { json!("stop") } else { Value::Null }
					}]
			})
		));
	}
	wire.push_str("data: [DONE]\n\n");
	Mock::given(wiremock::matchers::method("POST"))
		.respond_with(ResponseTemplate::new(200).set_body_raw(wire, "text/event-stream"))
		.expect(1)
		.mount(&mock)
		.await;
	let (_bind, io) = gateway(
		*mock.address(),
		custom::ProviderFormat::Completions,
		"mask",
		"10s",
	)
	.await;
	let response = send_request_body(io, Method::POST, "http://lo/v1/responses", &request()).await;
	assert_eq!(response.status(), 200);
	let bytes = read_body_raw(response.into_body()).await;
	let text = std::str::from_utf8(&bytes).unwrap();
	assert!(text.contains("event: event"));
	assert!(!text.contains("alice@"));
	assert!(!text.contains("example.com"));
	let events: Vec<Value> = text
		.lines()
		.filter_map(|line| line.strip_prefix("data: "))
		.map(|line| serde_json::from_str(line).unwrap())
		.collect();
	let end = events.last().unwrap();
	assert_eq!(end["type"], "response.completed");
	assert_eq!(
		end["response"]["output"][0]["content"][0]["text"],
		"<EMAIL_ADDRESS>"
	);
	assert!(end["response"]["id"].as_str().unwrap().starts_with("resp_"));
}

#[rstest::rstest]
#[case::missing_terminal(false)]
#[case::deadline(true)]
#[tokio::test]
async fn buffered_responses_http_missing_terminal_or_deadline_never_replays_partial_text(
	#[case] deadline: bool,
) {
	let (before, _) = native(None);
	let (addr, release, started, server) = provider(before, bytes::Bytes::new()).await;
	let (_bind, io) = gateway(
		addr,
		custom::ProviderFormat::Responses,
		"audit",
		if deadline { "300ms" } else { "10s" },
	)
	.await;
	let check = tokio::time::timeout(Duration::from_secs(5), async {
		let req = request();
		let response = send_request_body(io, Method::POST, "http://lo/v1/responses", &req);
		tokio::pin!(response);
		tokio::select! {
			ready = started => ready.unwrap(),
			_ = &mut response => panic!("headers before upstream gate")
		};
		if !deadline {
			release.send(()).unwrap();
		}
		let response = response.await;
		let status = response.status();
		(status, read_body_raw(response.into_body()).await)
	})
	.await;
	server.abort();
	let _ = server.await;
	let (status, body) = check.unwrap();
	assert_eq!(status, if deadline { 504 } else { 502 });
	let text = String::from_utf8_lossy(&body);
	assert!(!text.contains("data:"));
	assert!(!text.contains("alice@"));
}
