use agentgateway::llm::{AIProvider, custom, openai};
use futures_util::StreamExt as _;

use crate::common::prelude::*;

fn chat_request(stream: bool) -> Vec<u8> {
	serde_json::to_vec(&json!({
		"model":"replaceme", "stream":stream,
		"messages":[{"role":"user","content":"Give a contact"}]
	}))
	.unwrap()
}

fn chat_event(content: &str, finish: bool) -> bytes::Bytes {
	bytes::Bytes::from(format!(
		"data: {}\n\n",
		json!({
			"id":"chat-buffered-http", "object":"chat.completion.chunk",
			"created":123, "model":"replaceme",
			"choices":[{"index":0,"delta":{"content":content},"finish_reason":if finish {json!("stop")} else {Value::Null}}]
		})
	))
}

fn guard(action: &str) -> Value {
	json!({"streaming":"Buffered","response":[{
		"regex":{"action":action,"rules":[{"builtin":"email"}]},
		"rejection":{"status":451,"body":"blocked by buffered guard"}
	}]})
}

#[rstest::rstest]
#[case::mask("mask")]
#[case::reject("reject")]
#[tokio::test]
async fn buffered_chat_withholds_headers_until_split_email_verdict(#[case] action: &str) {
	let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
	let addr = listener.local_addr().unwrap();
	let (release, wait_for_release) = oneshot::channel();
	let (started, wait_for_started) = oneshot::channel();
	let gates = Arc::new(StdMutex::new(Some((started, wait_for_release))));
	let server = tokio::spawn(async move {
		let (stream, _) = listener.accept().await.unwrap();
		let service = service_fn(move |request: hyper::Request<hyper::body::Incoming>| {
			let (started, wait_for_release) = gates.lock().unwrap().take().unwrap();
			async move {
				request.into_body().collect().await.unwrap();
				let frames = futures_util::stream::once(async {
					Ok::<_, Infallible>(Frame::data(chat_event("alice@", false)))
				})
				.chain(futures_util::stream::once(async move {
					// The HTTP server has consumed the first frame and is ready for the second.
					started.send(()).unwrap();
					wait_for_release.await.unwrap();
					Ok::<_, Infallible>(Frame::data(bytes::Bytes::from(
						[
							chat_event("example.com", true),
							bytes::Bytes::from_static(b"data: [DONE]\n\n"),
						]
						.concat(),
					)))
				}));
				Ok::<_, Infallible>(
					::http::Response::builder()
						.header(header::CONTENT_TYPE, "text/event-stream")
						.body(StreamBody::new(frames))
						.unwrap(),
				)
			}
		});
		let _ = hyper::server::conn::http1::Builder::new()
			.serve_connection(TokioIo::new(stream), service)
			.await;
	});
	let mut bind = setup_proxy_test("{}")
		.unwrap()
		.with_bind(simple_bind())
		.with_raw_backend(custom_llm_backend(
			"buffered-http",
			SimpleBackendReference::InlineBackend(Target::Address(addr)),
			vec![custom::ProviderFormat::Completions],
		))
		.with_route(basic_named_route("/buffered-http".into()));
	bind
		.attach_route_policy(json!({
			"timeout":{"requestTimeout":"10s"},
			"ai":{"routes":{"/v1/chat/completions":"completions"},"promptGuard":guard(action)}
		}))
		.await;
	let io = bind.serve_http(BIND_KEY);
	let check = tokio::time::timeout(Duration::from_secs(15), async {
		let request = chat_request(true);
		let response = send_request_body(io, Method::POST, "http://lo/v1/chat/completions", &request);
		tokio::pin!(response);
		tokio::select! {
			_ = wait_for_started => {},
			_ = &mut response => panic!("response headers escaped before provider reached its final gate"),
		}
		// Give the gateway time to process the admitted first frame. While the provider is
		// explicitly held, a successful HTTP response must remain unavailable to the client.
		assert!(
			tokio::time::timeout(Duration::from_millis(100), &mut response)
				.await
				.is_err()
		);
		release.send(()).unwrap();
		let response = response.await;
		let status = response.status();
		let output = read_body_raw(response.into_body()).await;
		(status, output)
	})
	.await;
	server.abort();
	let _ = server.await;
	let (status, output) = check.expect("buffered request should terminate after provider release");
	let text = std::str::from_utf8(&output).unwrap();
	assert!(!text.contains("alice@"), "original prefix escaped: {text}");
	assert!(
		!text.contains("example.com"),
		"original suffix escaped: {text}"
	);
	if action == "reject" {
		assert_eq!(status, 451);
		assert_eq!(text, "blocked by buffered guard");
	} else {
		assert_eq!(status, StatusCode::OK);
		let mut reconstructed = String::new();
		for payload in text.lines().filter_map(|line| line.strip_prefix("data: ")) {
			if payload == "[DONE]" {
				continue;
			}
			let event: Value = serde_json::from_str(payload).unwrap();
			for choice in event["choices"].as_array().unwrap() {
				if let Some(content) = choice["delta"]["content"].as_str() {
					reconstructed.push_str(content);
				}
			}
		}
		assert_eq!(reconstructed, "<EMAIL_ADDRESS>");
		assert!(text.contains("data: [DONE]"));
	}
}

#[rstest::rstest]
#[case::missing_chat_deadline("chat", false)]
#[case::missing_responses_deadline("responses", false)]
#[case::unsupported_messages("messages", true)]
#[tokio::test]
async fn buffered_admission_rejects_before_contacting_provider(
	#[case] format: &str,
	#[case] with_deadline: bool,
) {
	let mock = MockServer::start().await;
	Mock::given(wiremock::matchers::path_regex("/.*"))
		.respond_with(ResponseTemplate::new(200).set_body_string("must not be requested"))
		.expect(0)
		.mount(&mock)
		.await;
	let (mock, mut bind, io) = setup_llm_mock(
		mock,
		AIProvider::OpenAI(openai::Provider {
			model_override: None,
			moderation: None,
		}),
		false,
		"{}",
	);
	let mut policy = json!({"ai":{
		"routes":{"/v1/chat/completions":"completions","/v1/responses":"responses","/v1/messages":"messages"},
		"promptGuard":guard("reject")
	}});
	if with_deadline {
		policy["timeout"] = json!({"requestTimeout":"10s"});
	}
	bind.attach_route_policy(policy).await;
	let (path, request) = match format {
		"responses" => ("http://lo/v1/responses",serde_json::to_vec(&json!({"model":"replaceme","stream":true,"input":"hello"})).unwrap()),
		"messages" => ("http://lo/v1/messages",serde_json::to_vec(&json!({"model":"replaceme","stream":true,"max_tokens":10,"messages":[{"role":"user","content":"hello"}]})).unwrap()),
		_ => ("http://lo/v1/chat/completions",chat_request(true)),
	};
	let response = send_request_body(io, Method::POST, path, &request).await;
	assert_eq!(response.status(), StatusCode::BAD_REQUEST);
	let text = String::from_utf8(read_body_raw(response.into_body()).await.to_vec()).unwrap();
	assert!(
		text.contains(if with_deadline {
			"Chat Completions"
		} else {
			"explicit request timeout"
		}),
		"{text}"
	);
	assert!(mock.received_requests().await.unwrap().is_empty());
}

#[tokio::test]
async fn buffered_mode_preserves_nonstreaming_guard_behavior_without_deadline() {
	let body = json!({"id":"chat-nonstream","object":"chat.completion","created":123,"model":"replaceme",
		"choices":[{"index":0,"message":{"role":"assistant","content":"alice@example.com"},"finish_reason":"stop"}],
		"usage":{"prompt_tokens":1,"completion_tokens":1,"total_tokens":2}
	});
	let mock = MockServer::start().await;
	Mock::given(wiremock::matchers::path_regex("/.*"))
		.respond_with(ResponseTemplate::new(200).set_body_json(body))
		.expect(1)
		.mount(&mock)
		.await;
	let (_mock, mut bind, io) = setup_llm_mock(
		mock,
		AIProvider::OpenAI(openai::Provider {
			model_override: None,
			moderation: None,
		}),
		false,
		"{}",
	);
	bind
		.attach_route_policy(json!({"ai":{"promptGuard":guard("mask")}}))
		.await;
	let response = send_request_body(
		io,
		Method::POST,
		"http://lo/v1/chat/completions",
		&chat_request(false),
	)
	.await;
	assert_eq!(response.status(), StatusCode::OK);
	let actual: Value = serde_json::from_slice(&read_body_raw(response.into_body()).await).unwrap();
	assert_eq!(
		actual["choices"][0]["message"]["content"],
		"<EMAIL_ADDRESS>"
	);
	assert_eq!(actual["choices"][0]["finish_reason"], "stop");
}

struct DropSignal(Option<oneshot::Sender<()>>);
impl Drop for DropSignal {
	fn drop(&mut self) {
		if let Some(signal) = self.0.take() {
			let _ = signal.send(());
		}
	}
}

#[tokio::test]
async fn buffered_absolute_deadline_stops_an_active_trickle_before_headers() {
	let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
	let addr = listener.local_addr().unwrap();
	let (started, wait_for_started) = oneshot::channel();
	let (dropped, wait_for_dropped) = oneshot::channel();
	let state = Arc::new(StdMutex::new(Some((started, DropSignal(Some(dropped))))));
	let frames = Arc::new(AtomicUsize::new(0));
	let observed_frames = frames.clone();
	let server = tokio::spawn(async move {
		let (stream, _) = listener.accept().await.unwrap();
		let service = service_fn(move |request: hyper::Request<hyper::body::Incoming>| {
			let (started, owner) = state.lock().unwrap().take().unwrap();
			let frames = frames.clone();
			async move {
				request.into_body().collect().await.unwrap();
				let stream = futures_util::stream::unfold(
					(owner, Some(started), frames),
					|(owner, started, frames)| async move {
						let bytes = if let Some(started) = started {
							let _ = started.send(());
							chat_event("alice@", false)
						} else {
							tokio::time::sleep(Duration::from_millis(10)).await;
							bytes::Bytes::from_static(b": provider still active\n\n")
						};
						frames.fetch_add(1, Ordering::Relaxed);
						Some((
							Ok::<_, Infallible>(Frame::data(bytes)),
							(owner, None, frames),
						))
					},
				);
				Ok::<_, Infallible>(
					::http::Response::builder()
						.header(header::CONTENT_TYPE, "text/event-stream")
						.body(StreamBody::new(stream))
						.unwrap(),
				)
			}
		});
		let _ = hyper::server::conn::http1::Builder::new()
			.serve_connection(TokioIo::new(stream), service)
			.await;
	});
	let mut bind = setup_proxy_test("{}")
		.unwrap()
		.with_bind(simple_bind())
		.with_raw_backend(custom_llm_backend(
			"buffered-deadline",
			SimpleBackendReference::InlineBackend(Target::Address(addr)),
			vec![custom::ProviderFormat::Completions],
		))
		.with_route(basic_named_route("/buffered-deadline".into()));
	bind
		.attach_route_policy(json!({
			"timeout":{"requestTimeout":"300ms","responseIdleTimeout":"100ms"},
			"ai":{"routes":{"/v1/chat/completions":"completions"},"promptGuard":guard("mask")}
		}))
		.await;
	let io = bind.serve_http(BIND_KEY);
	let check = tokio::time::timeout(Duration::from_secs(5), async {
		let request = chat_request(true);
		let response = send_request_body(io, Method::POST, "http://lo/v1/chat/completions", &request);
		tokio::pin!(response);
		tokio::select! {
			_ = wait_for_started => {},
			_ = &mut response => panic!("response returned before the streaming provider started"),
		}
		assert!(
			tokio::time::timeout(Duration::from_millis(50), &mut response)
				.await
				.is_err()
		);
		let response = response.await;
		let status = response.status();
		let output = read_body_raw(response.into_body()).await;
		// This observes the local fixture's body being dropped after cancellation;
		// it makes no claim about stopping inference in a remote provider process.
		let dropped = tokio::time::timeout(Duration::from_secs(1), wait_for_dropped).await;
		(status, output, dropped)
	})
	.await;
	server.abort();
	let _ = server.await;
	let (status, output, dropped) =
		check.expect("absolute deadline must terminate the active stream");
	assert_eq!(status, StatusCode::GATEWAY_TIMEOUT);
	assert!(!String::from_utf8_lossy(&output).contains("alice@"));
	assert!(
		observed_frames.load(Ordering::Relaxed) > 2,
		"provider must remain active across several frames"
	);
	assert!(
		matches!(dropped, Ok(Ok(()))),
		"local provider body was not cancelled"
	);
}

#[tokio::test]
async fn buffered_realtime_request_only_guards_reject_before_upgrade_or_provider_call() {
	let mock = MockServer::start().await;
	Mock::given(wiremock::matchers::path_regex("/.*"))
		.respond_with(ResponseTemplate::new(200))
		.expect(0)
		.mount(&mock)
		.await;
	let (mock, mut bind, io) = setup_llm_mock(
		mock,
		AIProvider::OpenAI(openai::Provider {
			model_override: None,
			moderation: None,
		}),
		false,
		"{}",
	);
	bind
		.attach_route_policy(json!({"ai":{
			"routes":{"/v1/realtime":"realtime"},
			"promptGuard":{"streaming":"Buffered","request":[{
				"regex":{"action":"reject","rules":[{"builtin":"email"}]}
			}]}
		}}))
		.await;
	let response = RequestBuilder::new(Method::GET, "http://lo/v1/realtime?model=replaceme")
		.header(header::CONNECTION, "Upgrade")
		.header(header::UPGRADE, "websocket")
		.header("sec-websocket-version", "13")
		.header("sec-websocket-key", "dGhlIHNhbXBsZSBub25jZQ==")
		.send(io)
		.await
		.unwrap();
	assert_eq!(response.status(), StatusCode::BAD_REQUEST);
	let text = String::from_utf8(read_body_raw(response.into_body()).await.to_vec()).unwrap();
	assert!(text.contains("Chat Completions"), "{text}");
	assert!(mock.received_requests().await.unwrap().is_empty());
}

#[rstest::rstest]
#[case::last_value_looks_safe("private@example.com", "safe")]
#[case::last_value_would_be_masked("safe", "private@example.com")]
#[tokio::test]
async fn buffered_duplicate_content_fails_before_success_headers_or_original_replay(
	#[case] first: &str,
	#[case] last: &str,
) {
	// Raw duplicate keys must reach the gateway unchanged. A Value fixture would silently
	// collapse the ambiguity before the collector has a chance to reject it.
	let wire = format!(
		"data: {{\"id\":\"chat-duplicate\",\"object\":\"chat.completion.chunk\",\"model\":\"replaceme\",\"created\":123,\"choices\":[{{\"index\":0,\"delta\":{{\"content\":\"{first}\",\"content\":\"{last}\"}},\"finish_reason\":\"stop\"}}]}}\n\ndata: [DONE]\n\n"
	);
	let mock = MockServer::start().await;
	Mock::given(wiremock::matchers::path_regex("/.*"))
		.respond_with(ResponseTemplate::new(200).set_body_raw(wire, "text/event-stream"))
		.expect(1)
		.mount(&mock)
		.await;
	let (_mock, mut bind, io) = setup_llm_mock(
		mock,
		AIProvider::OpenAI(openai::Provider {
			model_override: None,
			moderation: None,
		}),
		false,
		"{}",
	);
	bind
		.attach_route_policy(json!({
			"timeout":{"requestTimeout":"10s"},
			"ai":{"promptGuard":guard("mask")}
		}))
		.await;
	let response = send_request_body(
		io,
		Method::POST,
		"http://lo/v1/chat/completions",
		&chat_request(true),
	)
	.await;
	assert_eq!(response.status(), StatusCode::BAD_GATEWAY);
	let output = String::from_utf8(read_body_raw(response.into_body()).await.to_vec()).unwrap();
	assert!(
		!output.contains("private@example.com"),
		"ambiguous original content escaped: {output}"
	);
	assert!(
		!output.contains("data:"),
		"provider SSE escaped before inspection error: {output}"
	);
	assert!(
		!output.contains("<EMAIL_ADDRESS>"),
		"ambiguity must reject rather than silently mask one interpretation: {output}"
	);
}
