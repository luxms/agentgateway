//! Native verified streaming must deliver guarded client data before provider completion.
use agentgateway::llm::custom;

use super::llm_buffered_responses::{event, request, response};
use super::llm_streaming_ssn::provider;
use crate::common::prelude::*;

async fn gateway(
	addr: std::net::SocketAddr,
	guards: Value,
	format: custom::ProviderFormat,
) -> (TestBind, MemoryClient) {
	gateway_with_protocol(addr, guards, format, false).await
}
pub(super) async fn gateway_with_protocol(
	addr: std::net::SocketAddr,
	guards: Value,
	format: custom::ProviderFormat,
	http2: bool,
) -> (TestBind, MemoryClient) {
	let mut bind = setup_proxy_test("{}")
		.unwrap()
		.with_bind(simple_bind())
		.with_raw_backend(custom_llm_backend(
			"incremental-responses",
			SimpleBackendReference::InlineBackend(Target::Address(addr)),
			vec![format],
		))
		.with_route(basic_named_route("/incremental-responses".into()));
	bind.attach_route_policy(json!({"ai":{"routes":{"/v1/responses":"responses"},"promptGuard":{"streaming":"Enabled","response":guards}}})).await;
	bind
		.attach_frontend_policy(json!({"http":{"maxBufferSize":65536}}))
		.await;
	let io = if http2 {
		bind.serve_http2(BIND_KEY)
	} else {
		bind.serve_http(BIND_KEY)
	};
	(bind, io)
}
fn guard(action: &str, builtin: &str, body: &str) -> Value {
	json!({"regex":{"action":action,"rules":[{"builtin":builtin}]},"rejection":{"status":451,"body":body}})
}
fn transcript(text: &str, refusal: bool, incomplete: bool) -> (Vec<bytes::Bytes>, Vec<Value>) {
	let mut complete = response(
		text,
		if incomplete {
			Some("max_output_tokens")
		} else {
			None
		},
	);
	if refusal {
		complete["output"][0]["content"][0] = json!({"type":"refusal","refusal":text});
	}
	let mut created = response("", None);
	created["status"] = json!("in_progress");
	created["output"] = json!([]);
	let kind = if refusal { "refusal" } else { "output_text" };
	let before = vec![
		event(json!({"type":"response.created","sequence_number":1,"response":created})),
		event(
			json!({"type":"response.output_item.added","sequence_number":2,"output_index":0,"item":{"type":"message","id":"msg_http","role":"assistant","status":"in_progress","content":[]}}),
		),
		event(
			json!({"type":format!("response.{kind}.delta"),"sequence_number":3,"output_index":0,"content_index":0,"item_id":"msg_http","delta":&text[..text.len()/2]}),
		),
		event(
			json!({"type":format!("response.{kind}.delta"),"sequence_number":4,"output_index":0,"content_index":0,"item_id":"msg_http","delta":&text[text.len()/2..]}),
		),
	];
	let after = vec![
		json!({"type":format!("response.{kind}.done"),"sequence_number":5,"output_index":0,"content_index":0,"item_id":"msg_http",if refusal {"refusal"}else{"text"}:text}),
		json!({"type":"response.content_part.done","sequence_number":6,"output_index":0,"content_index":0,"item_id":"msg_http","part":complete["output"][0]["content"][0]}),
		json!({"type":"response.output_item.done","sequence_number":7,"output_index":0,"item":complete["output"][0]}),
		json!({"type":if incomplete {"response.incomplete"}else{"response.completed"},"sequence_number":8,"response":complete}),
	];
	(before, after)
}
fn parsed(bytes: &[u8]) -> Vec<Value> {
	std::str::from_utf8(bytes)
		.unwrap()
		.lines()
		.filter_map(|line| line.strip_prefix("data: "))
		.filter(|line| *line != "[DONE]")
		.map(|line| serde_json::from_str(line).unwrap())
		.collect()
}

fn appended_text(bytes: &[u8]) -> String {
	// These authored fixtures use one JSON data line per record. A network
	// frame may end midway through that line; inspect only complete lines.
	std::str::from_utf8(bytes)
		.unwrap()
		.split_inclusive('\n')
		.filter(|line| line.ends_with('\n'))
		.filter_map(|line| line.strip_prefix("data: "))
		.filter_map(|line| serde_json::from_str::<Value>(line.trim_end()).ok())
		.filter(|value| {
			matches!(
				value["type"].as_str(),
				Some("response.output_text.delta" | "response.refusal.delta")
			)
		})
		.filter_map(|value| value["delta"].as_str().map(str::to_owned))
		.collect()
}

#[rstest::rstest]
#[case::email("email", "alice@example.com>", "<EMAIL_ADDRESS>>", false, false)]
#[case::ssn("ssn", "123-45-6789>", "<SSN>>", false, false)]
#[case::sin("caSin", "123-456-789>", "<CA_SIN>>", false, false)]
#[case::card("creditCard", "4111-1111-1111-1111>", "<CREDIT_CARD>>", false, false)]
#[case::phone("phoneNumber", "212-555-0100>", "<PHONE_NUMBER>>", false, false)]
#[case::refusal("email", "alice@example.com>", "<EMAIL_ADDRESS>>", true, false)]
#[case::incomplete("email", "alice@example.com>", "<EMAIL_ADDRESS>>", false, true)]
#[tokio::test]
async fn incremental_responses_http_masks_before_provider_terminal_and_reconciles_all_copies(
	#[case] builtin: &str,
	#[case] secret: &str,
	#[case] expected: &str,
	#[case] refusal: bool,
	#[case] incomplete: bool,
) {
	let (before, after) = transcript(secret, refusal, incomplete);
	let (addr, release, _started, server) = provider(
		before,
		bytes::Bytes::from(after.into_iter().map(event).collect::<Vec<_>>().concat()),
	)
	.await;
	let (_bind, io) = gateway(
		addr,
		json!([
			guard("mask", builtin, "blocked"),
			guard("audit", builtin, "audit")
		]),
		custom::ProviderFormat::Responses,
	)
	.await;
	let result = tokio::time::timeout(Duration::from_secs(15), async {
		let response = RequestBuilder::new(Method::POST, "http://lo/v1/responses")
			.body(request())
			.send(io)
			.await
			.unwrap();
		assert_eq!(response.status(), StatusCode::OK);
		let mut body = response.into_body();
		let mut bytes = Vec::new();
		let marker = expected.strip_suffix('>').unwrap();
		while !appended_text(&bytes).contains(marker) {
			bytes.extend_from_slice(&body.frame().await.unwrap().unwrap().into_data().unwrap());
		}
		let committed = appended_text(&bytes);
		assert!(
			committed == marker || committed == expected,
			"unexpected committed native text: {committed}"
		);
		assert!(!String::from_utf8_lossy(&bytes).contains(&secret[..secret.len() / 2]));
		assert!(!String::from_utf8_lossy(&bytes).contains("response.completed"));
		assert!(!String::from_utf8_lossy(&bytes).contains("response.incomplete"));
		release.send(()).unwrap();
		bytes.extend_from_slice(&body.collect().await.unwrap().to_bytes());
		bytes
	})
	.await;
	server.abort();
	let _ = server.await;
	let bytes = result.expect("client must receive sanitized native deltas while provider is paused");
	let events = parsed(&bytes);
	let kind = if refusal { "refusal" } else { "output_text" };
	let textkey = if refusal { "refusal" } else { "text" };
	let deltas: String = events
		.iter()
		.filter(|v| v["type"] == format!("response.{kind}.delta"))
		.map(|v| v["delta"].as_str().unwrap())
		.collect();
	assert_eq!(deltas, expected);
	for event in &events {
		if event["type"] == format!("response.{kind}.done") {
			assert_eq!(event[textkey], expected);
		}
		if event["type"] == "response.content_part.done" {
			assert_eq!(event["part"][textkey], expected);
		}
		if event["type"] == "response.output_item.done" {
			assert_eq!(event["item"]["content"][0][textkey], expected);
		}
	}
	let final_event = events.last().unwrap();
	assert_eq!(
		final_event["type"],
		if incomplete {
			"response.incomplete"
		} else {
			"response.completed"
		}
	);
	assert_eq!(
		final_event["response"]["output"][0]["content"][0][textkey],
		expected
	);
	assert!(!String::from_utf8_lossy(&bytes).contains(secret));
}

#[rstest::rstest]
#[case::http1(false)]
#[case::http2(true)]
#[tokio::test]
async fn incremental_responses_http_late_annotation_errors_after_sanitized_prefix_without_metadata_leak(
	#[case] http2: bool,
) {
	let (before, mut after) = transcript("alice@example.com>", false, false);
	let annotation = json!({"type":"url_citation","start_index":0,"end_index":5,"url":"https://example.invalid","title":"late-sensitive-metadata"});
	after[1]["part"]["annotations"] = json!([annotation.clone()]);
	after[2]["item"]["content"][0]["annotations"] = json!([annotation.clone()]);
	after[3]["response"]["output"][0]["content"][0]["annotations"] = json!([annotation]);
	let (addr, release, _started, server) = provider(
		before,
		bytes::Bytes::from(after.into_iter().map(event).collect::<Vec<_>>().concat()),
	)
	.await;
	let (_bind, io) = gateway_with_protocol(
		addr,
		json!([guard("mask", "email", "blocked")]),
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
		assert_eq!(response.status(), StatusCode::OK);
		assert_eq!(
			response.version(),
			if http2 {
				::http::Version::HTTP_2
			} else {
				::http::Version::HTTP_11
			}
		);
		let mut body = response.into_body();
		let mut bytes = Vec::new();
		while !String::from_utf8_lossy(&bytes).contains("<EMAIL_ADDRESS>") {
			bytes.extend_from_slice(&body.frame().await.unwrap().unwrap().into_data().unwrap());
		}
		release.send(()).unwrap();
		let mut failed = false;
		while let Some(frame) = body.frame().await {
			match frame {
				Ok(frame) => {
					if let Ok(data) = frame.into_data() {
						bytes.extend_from_slice(&data);
					}
				},
				Err(_) => {
					failed = true;
					break;
				},
			}
		}
		(bytes, failed)
	})
	.await;
	server.abort();
	let _ = server.await;
	let (bytes, failed) = result.unwrap();
	let events = parsed(&bytes);
	assert!(
		events
			.iter()
			.any(|v| v["type"] == "error" && v["code"] == "response_inspection_failed")
	);
	assert!(
		!failed,
		"native error must be delivered before clean HTTP EOF, without losing it to a reset"
	);
	assert!(!events.iter().any(|v| v["type"] == "response.completed"));
	let text = String::from_utf8_lossy(&bytes);
	assert!(!text.contains("url_citation"));
	assert!(!text.contains("late-sensitive-metadata"));
	assert!(!text.contains("alice@"));
}

#[rstest::rstest]
#[case::earlier_present(true)]
#[case::earlier_absent(false)]
#[tokio::test]
async fn incremental_responses_http_final_only_earlier_guard_controls_rejection_body(
	#[case] earlier: bool,
) {
	let (before, mut after) = transcript("alice@example.com>", false, false);
	let final_event = after.last_mut().unwrap();
	final_event["response"]["output"].as_array_mut().unwrap().push(json!({"type":"message","id":"msg_final","status":"completed","role":"assistant","content":[{"type":"refusal","refusal":if earlier {"123-45-6789"}else{"safe"}}]}));
	let (addr, release, started, server) = provider(
		before,
		bytes::Bytes::from(after.into_iter().map(event).collect::<Vec<_>>().concat()),
	)
	.await;
	let (_bind, io) = gateway(
		addr,
		json!([
			guard("reject", "ssn", "earlier configured"),
			guard("reject", "email", "later configured")
		]),
		custom::ProviderFormat::Responses,
	)
	.await;
	let result = tokio::time::timeout(Duration::from_secs(15), async {
		let response = RequestBuilder::new(Method::POST, "http://lo/v1/responses")
			.body(request())
			.send(io)
			.await
			.unwrap();
		let collected = response.into_body().collect();
		tokio::pin!(collected);
		tokio::select! {
			ready = started => ready.unwrap(),
			_ = &mut collected => panic!("later rejection settled before future earlier-guard content"),
		}
		// Earlier policy remains unresolved; already safe metadata may be visible.
		release.send(()).unwrap();
		collected.await.unwrap().to_bytes()
	})
	.await;
	server.abort();
	let _ = server.await;
	let bytes = result.unwrap();
	let events = parsed(&bytes);
	let error = events.iter().find(|v| v["type"] == "error").unwrap();
	assert_eq!(error["code"], "guardrail_intervention");
	assert_eq!(
		error["message"],
		if earlier {
			"earlier configured"
		} else {
			"later configured"
		}
	);
	assert!(!String::from_utf8_lossy(&bytes).contains("alice@"));
	assert!(!String::from_utf8_lossy(&bytes).contains("123-45-6789"));
	assert!(!events.iter().any(|v| v["type"] == "response.completed"));
}

#[tokio::test]
async fn incremental_responses_http_translated_chat_uses_native_guard_and_generic_event_writer() {
	use super::llm_streaming_ssn::event as chat_event;
	let before = vec![
		chat_event("alice@", false),
		chat_event("example.com>", false),
	];
	let after = bytes::Bytes::from(
		[
			chat_event("", true),
			bytes::Bytes::from_static(b"data: [DONE]\n\n"),
		]
		.concat(),
	);
	let (addr, release, _started, server) = provider(before, after).await;
	let (_bind, io) = gateway(
		addr,
		json!([guard("mask", "email", "blocked")]),
		custom::ProviderFormat::Completions,
	)
	.await;
	let result = tokio::time::timeout(Duration::from_secs(15), async {
		let response = RequestBuilder::new(Method::POST, "http://lo/v1/responses")
			.body(request())
			.send(io)
			.await
			.unwrap();
		assert_eq!(response.status(), StatusCode::OK);
		let mut body = response.into_body();
		let mut bytes = Vec::new();
		while !String::from_utf8_lossy(&bytes).contains("<EMAIL_ADDRESS>") {
			bytes.extend_from_slice(&body.frame().await.unwrap().unwrap().into_data().unwrap());
		}
		assert!(!String::from_utf8_lossy(&bytes).contains("response.completed"));
		release.send(()).unwrap();
		bytes.extend_from_slice(&body.collect().await.unwrap().to_bytes());
		bytes
	})
	.await;
	server.abort();
	let _ = server.await;
	let bytes = result.expect("translated Responses must progress through native protection");
	let events = parsed(&bytes);
	assert_eq!(events.last().unwrap()["type"], "response.completed");
	assert_eq!(
		events.last().unwrap()["response"]["output"][0]["content"][0]["text"],
		"<EMAIL_ADDRESS>>"
	);
	assert!(!String::from_utf8_lossy(&bytes).contains("alice@"));
	assert!(String::from_utf8_lossy(&bytes).contains("event: event"));
}

#[tokio::test]
async fn incremental_responses_http_released_copies_progress_beyond_wire_buffer_budget() {
	let (before, mut after) = transcript("alice@example.com>", false, false);
	let terminal = after.pop().unwrap();
	let mut progress = terminal["response"].clone();
	progress["status"] = json!("in_progress");
	for _ in 0..300 {
		after.push(json!({"type":"response.in_progress","response":progress}));
	}
	after.push(terminal);
	for event in &mut after {
		event.as_object_mut().unwrap().remove("sequence_number");
	}
	let after = bytes::Bytes::from(after.into_iter().map(event).collect::<Vec<_>>().concat());
	assert!(after.len() > 65536);
	let (addr, release, _started, server) = provider(before, after).await;
	let (_bind, io) = gateway(
		addr,
		json!([guard("mask", "email", "blocked")]),
		custom::ProviderFormat::Responses,
	)
	.await;
	let result = tokio::time::timeout(Duration::from_secs(15), async {
		let response = RequestBuilder::new(Method::POST, "http://lo/v1/responses")
			.body(request())
			.send(io)
			.await
			.unwrap();
		let mut body = response.into_body();
		let mut bytes = Vec::new();
		while !String::from_utf8_lossy(&bytes).contains("<EMAIL_ADDRESS>") {
			bytes.extend_from_slice(&body.frame().await.unwrap().unwrap().into_data().unwrap());
		}
		release.send(()).unwrap();
		bytes.extend_from_slice(&body.collect().await.unwrap().to_bytes());
		bytes
	})
	.await;
	server.abort();
	let _ = server.await;
	let bytes = result.unwrap();
	let events = parsed(&bytes);
	assert_eq!(
		events
			.iter()
			.filter(|v| v["type"] == "response.in_progress")
			.count(),
		300
	);
	for event in events.iter().filter(|v| {
		v["response"]["output"]
			.as_array()
			.is_some_and(|v| !v.is_empty())
	}) {
		assert_eq!(
			event["response"]["output"][0]["content"][0]["text"],
			"<EMAIL_ADDRESS>>"
		);
	}
	assert_eq!(events.last().unwrap()["type"], "response.completed");
	assert!(!String::from_utf8_lossy(&bytes).contains("alice@"));
}
