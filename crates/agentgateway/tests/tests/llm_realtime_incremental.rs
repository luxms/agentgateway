//! Verified response output observed through a real gateway HTTP 101 connection.
use super::llm_realtime::{connect, created, receive, send, terminal};
use crate::common::prelude::*;

fn rule(action: &str, builtin: &str, label: &str) -> Value {
	json!({"scope":["messages"],"regex":{"action":action,"rules":[{"builtin":builtin}]},"rejection":{"status":451,"body":label}})
}
fn delta(id: &str, text: &str) -> Value {
	json!({"type":"response.output_text.delta","event_id":"delta","response_id":id,"item_id":format!("item-{id}"),"output_index":0,"content_index":0,"delta":text})
}
fn emitted(value: &Value) -> &str {
	if value["type"] == "response.output_text.delta" {
		value["delta"].as_str().unwrap()
	} else {
		""
	}
}

#[rstest::rstest]
#[case::email("email", "alice@example.com", "<EMAIL_ADDRESS>")]
#[case::ssn("ssn", "123-45-6789", "<SSN>")]
#[case::sin("caSin", "123-456-789", "<CA_SIN>")]
#[case::card("creditCard", "4111-1111-1111-1111", "<CREDIT_CARD>")]
#[case::phone("phoneNumber", "212-555-0100", "<PHONE_NUMBER>")]
#[tokio::test]
async fn realtime_incremental_http101_mask_progress_precedes_provider_completion(
	#[case] builtin: &str,
	#[case] original: &str,
	#[case] marker: &str,
) {
	let mut io = connect(
		"Enabled",
		json!([]),
		json!([rule("mask", builtin, "blocked")]),
	)
	.await;
	send(&mut io.provider, &created("r"), false).await;
	send(
		&mut io.provider,
		&delta("r", &format!("safe> {original}>")),
		false,
	)
	.await;
	let mut text = String::new();
	// The provider cannot finish until the client has received the actual mask.
	while !text.contains(marker) {
		let value = receive(&mut io.client, false).await;
		assert_ne!(value["type"], "error");
		assert_ne!(value["type"], "response.done");
		text.push_str(emitted(&value));
		assert!(format!("safe> {marker}>").starts_with(&text));
	}
	assert!(!text.contains(original));
	send(
		&mut io.provider,
		&terminal("r", &format!("safe> {original}>")),
		false,
	)
	.await;
	loop {
		let value = receive(&mut io.client, false).await;
		assert_ne!(value["type"], "error");
		assert!(!value.to_string().contains(original));
		text.push_str(emitted(&value));
		if value["type"] == "response.done" {
			assert_eq!(
				value["response"]["output"][0]["content"][0]["text"],
				format!("safe> {marker}>")
			);
			break;
		}
	}
	assert_eq!(text, format!("safe> {marker}>"));
}

#[rstest::rstest]
#[case::earlier_appears(true)]
#[case::earlier_absent(false)]
#[tokio::test]
async fn realtime_incremental_http101_later_finding_waits_for_configured_priority(
	#[case] earlier: bool,
) {
	let mut io = connect(
		"Enabled",
		json!([]),
		json!([
			rule("reject", "ssn", "earlier wins"),
			rule("reject", "email", "later wins")
		]),
	)
	.await;
	send(&mut io.provider, &created("r"), false).await;
	assert_eq!(
		receive(&mut io.client, false).await["type"],
		"response.created"
	);
	send(&mut io.provider, &delta("r", "alice@example.com>"), false).await;
	// A provider-side read is cancellation-safe and observes the actual upstream channel.
	let mut byte = [0];
	assert!(
		tokio::time::timeout(Duration::from_millis(60), io.provider.read_exact(&mut byte))
			.await
			.is_err(),
		"later finding cancelled response before earlier guard could settle"
	);
	let suffix = if earlier { "123-45-6789>" } else { "harmless>" };
	send(&mut io.provider, &delta("r", suffix), false).await;
	send(
		&mut io.provider,
		&terminal("r", &format!("alice@example.com>{suffix}")),
		false,
	)
	.await;
	loop {
		let value = receive(&mut io.client, false).await;
		assert!(
			emitted(&value).is_empty(),
			"tentative rejected text must stay suppressed"
		);
		assert_ne!(value["type"], "response.done");
		if value["type"] == "error" {
			assert!(value.to_string().contains(if earlier {
				"earlier wins"
			} else {
				"later wins"
			}));
			break;
		}
	}
	if earlier {
		let cancel = receive(&mut io.provider, true).await;
		assert_eq!(cancel["type"], "response.cancel");
		assert_eq!(cancel["response_id"], "r");
	}
	let control = json!({"type":"input_audio_buffer.clear","event_id":"settled-barrier"});
	send(&mut io.client, &control, true).await;
	assert_eq!(receive(&mut io.provider, true).await, control);
}

#[tokio::test]
async fn realtime_incremental_http101_final_only_and_retrieval_copies_are_masked() {
	let mut io = connect(
		"Enabled",
		json!([]),
		json!([rule("mask", "email", "blocked")]),
	)
	.await;
	send(&mut io.provider, &created("r"), false).await;
	send(&mut io.provider, &terminal("r", "alice@example.com"), false).await;
	loop {
		let value = receive(&mut io.client, false).await;
		assert!(!value.to_string().contains("alice@example.com"));
		if value["type"] == "response.done" {
			assert_eq!(
				value["response"]["output"][0]["content"][0]["text"],
				"<EMAIL_ADDRESS>"
			);
			break;
		}
	}
	let original = terminal("r", "alice@example.com");
	let retrieved = json!({"type":"conversation.item.retrieved","event_id":"retrieved","item":original["response"]["output"][0]});
	send(&mut io.provider, &retrieved, false).await;
	let value = receive(&mut io.client, false).await;
	assert_eq!(value["item"]["id"], "item-r");
	assert_eq!(value["item"]["content"][0]["text"], "<EMAIL_ADDRESS>");
	send(&mut io.provider, &original, false).await;
	let value = receive(&mut io.client, false).await;
	assert_eq!(
		value["response"]["output"][0]["content"][0]["text"],
		"<EMAIL_ADDRESS>"
	);
}

#[tokio::test]
async fn realtime_incremental_http101_transcript_text_mask_preserves_audio_payload() {
	let mut io = connect(
		"Enabled",
		json!([]),
		json!([rule("mask", "email", "blocked")]),
	)
	.await;
	send(&mut io.provider, &created("r"), false).await;
	let transcript = json!({"type":"response.output_audio_transcript.delta","event_id":"transcript","response_id":"r","item_id":"item-r","output_index":0,"content_index":0,"delta":"alice@example.com>"});
	let audio = json!({"type":"response.output_audio.delta","event_id":"audio","response_id":"r","item_id":"item-r","output_index":0,"content_index":0,"delta":"YWJj"});
	send(&mut io.provider, &transcript, false).await;
	send(&mut io.provider, &audio, false).await;
	let mut text = String::new();
	let mut got_audio = false;
	while !text.contains("<EMAIL_ADDRESS>") || !got_audio {
		let value = receive(&mut io.client, false).await;
		assert_ne!(value["type"], "error");
		if value["type"] == "response.output_audio_transcript.delta" {
			text.push_str(value["delta"].as_str().unwrap());
		}
		if value["type"] == "response.output_audio.delta" {
			assert_eq!(value, audio);
			got_audio = true;
		}
	}
	let mut end = terminal("r", "");
	end["response"]["output"][0]["content"][0] =
		json!({"type":"audio","transcript":"alice@example.com>"});
	send(&mut io.provider, &end, false).await;
	loop {
		let value = receive(&mut io.client, false).await;
		assert!(!value.to_string().contains("alice@example.com"));
		if value["type"] == "response.done" {
			assert_eq!(
				value["response"]["output"][0]["content"][0]["transcript"],
				"<EMAIL_ADDRESS>>"
			);
			break;
		}
	}
}

#[tokio::test]
async fn realtime_incremental_http101_disabled_response_mask_remains_passthrough() {
	let mut io = connect(
		"Disabled",
		json!([]),
		json!([rule("mask", "email", "blocked")]),
	)
	.await;
	for value in [
		created("r"),
		delta("r", "alice@example.com"),
		terminal("r", "alice@example.com"),
	] {
		send(&mut io.provider, &value, false).await;
		assert_eq!(receive(&mut io.client, false).await, value);
	}
}

#[rstest::rstest]
#[case::backend_only_mask(false, "mask")]
#[case::backend_only_reject(false, "reject")]
#[case::backend_mask_replaces_route_reject(true, "mask")]
#[case::backend_reject_replaces_route_mask(true, "reject")]
#[tokio::test]
async fn realtime_incremental_http101_uses_exact_admitted_backend_response_policy(
	#[case] conflicting_route: bool,
	#[case] backend_action: &str,
) {
	let route = if conflicting_route {
		json!([rule(
			if backend_action == "mask" {
				"reject"
			} else {
				"mask"
			},
			"email",
			"wrong route"
		)])
	} else {
		json!([])
	};
	let backend = json!({"ai":{"promptGuard":{"streaming":"Enabled","response":[rule(backend_action,"email","backend selected")]}}});
	let mut io =
		super::llm_realtime::connect_with_backend("Enabled", json!([]), route, Some(backend), true)
			.await;
	assert!(!io.upstream_headers.contains_key("sec-websocket-extensions"));
	send(&mut io.provider, &created("r"), false).await;
	send(&mut io.provider, &terminal("r", "alice@example.com"), false).await;
	loop {
		let value = receive(&mut io.client, false).await;
		assert!(!value.to_string().contains("alice@example.com"));
		if value["type"] == "error" {
			assert_eq!(backend_action, "reject");
			assert!(value.to_string().contains("backend selected"));
			let control =
				json!({"type":"input_audio_buffer.clear","event_id":"terminal-backend-barrier"});
			send(&mut io.client, &control, true).await;
			assert_eq!(
				receive(&mut io.provider, true).await,
				control,
				"final-only rejection must not cancel an already finished response"
			);
			break;
		}
		if value["type"] == "response.done" {
			assert_eq!(backend_action, "mask");
			assert_eq!(
				value["response"]["output"][0]["content"][0]["text"],
				"<EMAIL_ADDRESS>"
			);
			break;
		}
	}
}

#[tokio::test]
async fn realtime_incremental_http101_backend_only_request_mask_reaches_provider() {
	let backend = json!({"ai":{"promptGuard":{"streaming":"Enabled","request":[rule("mask","email","blocked")]}}});
	let mut io =
		super::llm_realtime::connect_with_backend("Enabled", json!([]), json!([]), Some(backend), true)
			.await;
	assert!(!io.upstream_headers.contains_key("sec-websocket-extensions"));
	let original = json!({"type":"conversation.item.create","event_id":"request","item":{"id":"u","type":"message","role":"user","content":[{"type":"input_text","text":"alice@example.com"}]}});
	send(&mut io.client, &original, true).await;
	let mut expected = original;
	expected["item"]["content"][0]["text"] = json!("<EMAIL_ADDRESS>");
	assert_eq!(receive(&mut io.provider, true).await, expected);
}

#[rstest::rstest]
#[case::disabled("Disabled", true)]
#[case::empty("Enabled", false)]
#[tokio::test]
async fn realtime_incremental_http101_backend_override_can_disable_route_protection(
	#[case] mode: &str,
	#[case] has_guard: bool,
) {
	let backend_guards = if has_guard {
		json!([rule("reject", "email", "disabled")])
	} else {
		json!([])
	};
	let backend = json!({"ai":{"promptGuard":{"streaming":mode,"response":backend_guards}}});
	let mut io = super::llm_realtime::connect_with_backend(
		"Enabled",
		json!([]),
		json!([rule("reject", "email", "route")]),
		Some(backend),
		true,
	)
	.await;
	assert_eq!(
		io.upstream_headers["sec-websocket-extensions"],
		"permessage-deflate"
	);
	for value in [created("r"), terminal("r", "alice@example.com")] {
		send(&mut io.provider, &value, false).await;
		assert_eq!(receive(&mut io.client, false).await, value);
	}
}

#[tokio::test]
async fn realtime_incremental_http101_backend_only_guard_rejects_unsolicited_extension() {
	let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
	let addr = listener.local_addr().unwrap();
	let (sent, observed) = oneshot::channel();
	let sent = Arc::new(StdMutex::new(Some(sent)));
	let server = tokio::spawn(async move {
		let (socket, _) = listener.accept().await.unwrap();
		let service = service_fn(move |request: hyper::Request<hyper::body::Incoming>| {
			let sent = sent.lock().unwrap().take().unwrap();
			async move {
				sent.send(request.headers().clone()).unwrap();
				Ok::<_, Infallible>(
					::http::Response::builder()
						.status(StatusCode::SWITCHING_PROTOCOLS)
						.header(header::CONNECTION, "Upgrade")
						.header(header::UPGRADE, "websocket")
						.header("sec-websocket-accept", "s3pPLMBiTxaQ9kYGzzhZRbK+xOo=")
						.header("sec-websocket-extensions", "permessage-deflate")
						.body(Body::empty())
						.unwrap(),
				)
			}
		});
		let _ = hyper::server::conn::http1::Builder::new()
			.serve_connection(TokioIo::new(socket), service)
			.with_upgrades()
			.await;
	});
	let backend = json!({"ai":{"promptGuard":{"streaming":"Enabled","response":[rule("mask","email","blocked")]}}});
	let (bind, io) =
		super::llm_realtime::gateway_with_backend(addr, "Enabled", json!([]), json!([]), Some(backend))
			.await;
	let response = tokio::time::timeout(
		Duration::from_secs(5),
		RequestBuilder::new(Method::GET, "http://lo/v1/realtime?model=realtime-test")
			.header(header::CONNECTION, "Upgrade")
			.header(header::UPGRADE, "websocket")
			.header("sec-websocket-version", "13")
			.header("sec-websocket-key", "dGhlIHNhbXBsZSBub25jZQ==")
			.header("sec-websocket-extensions", "permessage-deflate")
			.send(io),
	)
	.await
	.unwrap()
	.unwrap();
	assert!(response.status().is_client_error() || response.status().is_server_error());
	assert!(
		!observed
			.await
			.unwrap()
			.contains_key("sec-websocket-extensions")
	);
	assert!(response.headers().get("sec-websocket-extensions").is_none());
	let text = read_body_raw(response.into_body()).await;
	assert!(!String::from_utf8_lossy(&text).contains("guardrail_intervention"));
	for action in [
		agentgateway::telemetry::metrics::GuardrailAction::Allow,
		agentgateway::telemetry::metrics::GuardrailAction::Mask,
		agentgateway::telemetry::metrics::GuardrailAction::Reject,
	] {
		assert_eq!(
			bind
				.pi
				.metrics
				.guardrail_checks
				.get_or_create(&agentgateway::telemetry::metrics::GuardrailLabels {
					phase: agentgateway::telemetry::metrics::GuardrailPhase::Response,
					action
				})
				.get(),
			0
		);
	}
	server.abort();
}

#[tokio::test]
async fn realtime_incremental_http101_terminal_and_retired_rejections_do_not_cancel_other_response()
{
	for retired in [false, true] {
		let mut io = connect(
			"Enabled",
			json!([]),
			json!([rule("reject", "email", "completed-copy blocked")]),
		)
		.await;
		for id in ["finished", "other"] {
			let value = created(id);
			send(&mut io.provider, &value, false).await;
			assert_eq!(receive(&mut io.client, false).await, value);
		}
		if retired {
			let safe = terminal("finished", "harmless");
			send(&mut io.provider, &safe, false).await;
			assert_eq!(receive(&mut io.client, false).await, safe);
		}
		let bad = terminal("finished", "alice@example.com");
		let copy = if retired {
			json!({"type":"conversation.item.retrieved","event_id":"late-copy","item":bad["response"]["output"][0]})
		} else {
			bad.clone()
		};
		send(&mut io.provider, &copy, false).await;
		let error = receive(&mut io.client, false).await;
		assert_eq!(error["type"], "error");
		assert!(error.to_string().contains("completed-copy blocked"));
		assert!(!error.to_string().contains("alice@example.com"));
		let control = json!({"type":"input_audio_buffer.clear","event_id":"no-finished-cancel"});
		send(&mut io.client, &control, true).await;
		assert_eq!(
			receive(&mut io.provider, true).await,
			control,
			"no cancel may precede the actual upstream barrier"
		);
		// Tombstones still suppress a later full copy, while a different active
		// response is allowed to produce text and finish on this same socket.
		send(&mut io.provider, &bad, false).await;
		send(&mut io.provider, &delta("other", "still safe>"), false).await;
		let good = terminal("other", "still safe>");
		send(&mut io.provider, &good, false).await;
		loop {
			let value = receive(&mut io.client, false).await;
			assert_ne!(
				value["type"], "error",
				"one completed-copy intervention only"
			);
			assert!(!value.to_string().contains("alice@example.com"));
			assert!(!(value["type"] == "response.done" && value["response"]["id"] == "finished"));
			if value["type"] == "response.done" {
				assert_eq!(value, good);
				break;
			}
		}
		send(&mut io.client, &control, true).await;
		assert_eq!(receive(&mut io.provider, true).await, control);
	}
}
