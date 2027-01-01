use agentgateway::llm::custom;
use futures_util::StreamExt as _;

use super::llm_streaming_ssn::event;
use crate::common::prelude::*;

const ORIGINAL: &str = "Привет alice@example.org 世界";
const EMAIL: &str = "alice@example.org";
const DONE: &[u8] = b"data: [DONE]\n\n";

fn request() -> Body {
	Body::from(
		serde_json::to_vec(&json!({
			"model":"test-model", "stream":true,
			"messages":[{"role":"user","content":ORIGINAL}]
		}))
		.unwrap(),
	)
}

fn rule(action: &str) -> Value {
	json!({"regex":{"action":action,"rules":[{"builtin":"email"}]},
		"rejection":{"status":451,"body":"email policy blocked"}})
}

fn guards(mode: &str) -> Value {
	json!({"tokenization":{"email":true},"streaming":mode,"response":[rule("reject")]})
}

async fn gateway(addr: std::net::SocketAddr, guard: Value) -> (TestBind, MemoryClient) {
	gateway_limit(addr, guard, 65536).await
}

async fn gateway_limit(
	addr: std::net::SocketAddr,
	guard: Value,
	limit: usize,
) -> (TestBind, MemoryClient) {
	let mut bind = setup_proxy_test("{}")
		.unwrap()
		.with_bind(simple_bind())
		.with_raw_backend(custom_llm_backend(
			"token-safeguards",
			SimpleBackendReference::InlineBackend(Target::Address(addr)),
			vec![custom::ProviderFormat::Completions],
		))
		.with_route(basic_named_route("/token-safeguards".into()));
	bind
		.attach_route_policy(json!({
			"timeout":{"requestTimeout":"10s"},
			"ai":{"routes":{"/v1/chat/completions":"completions"},"promptGuard":guard}
		}))
		.await;
	bind
		.attach_frontend_policy(json!({"http":{"maxBufferSize":limit}}))
		.await;
	let io = bind.serve_http(BIND_KEY);
	(bind, io)
}

fn issued_token(body: &[u8]) -> String {
	let value: Value = serde_json::from_slice(body).unwrap();
	let text = value["messages"][0]["content"].as_str().unwrap();
	assert!(
		!text.contains(EMAIL),
		"provider received the original address"
	);
	let token = text
		.strip_prefix("Привет ")
		.unwrap()
		.strip_suffix(" 世界")
		.unwrap();
	assert!(
		token.starts_with("<AGW_TOKEN_EMAIL_") && token.ends_with("_0>"),
		"{token}"
	);
	assert_eq!(
		token.len(),
		"<AGW_TOKEN_EMAIL_00000000000000000000000000000000_0>".len()
	);
	token.to_owned()
}

fn content(wire: &[u8]) -> String {
	// HTTP frame boundaries need not coincide with UTF-8 or SSE boundaries.
	// Inspect only complete events while a gated response is still arriving.
	let mut text = String::new();
	let mut start = 0;
	while let Some(end) = wire[start..].windows(2).position(|bytes| bytes == b"\n\n") {
		let record = std::str::from_utf8(&wire[start..start + end]).unwrap();
		for payload in record
			.lines()
			.filter_map(|line| line.strip_prefix("data: "))
		{
			if payload != "[DONE]" {
				let value: Value = serde_json::from_str(payload).unwrap();
				if let Some(fragment) = value["choices"][0]["delta"]["content"].as_str() {
					text.push_str(fragment);
				}
			}
		}
		start += end + 2;
	}
	text
}

async fn collect(mut body: Body) -> (Vec<u8>, bool) {
	let mut bytes = Vec::new();
	while let Some(frame) = body.frame().await {
		match frame {
			Ok(frame) => {
				if let Ok(data) = frame.into_data() {
					bytes.extend_from_slice(&data);
				}
			},
			Err(_) => return (bytes, true),
		}
	}
	(bytes, false)
}

#[rstest::rstest]
#[case::enabled("Enabled")]
#[case::buffered("Buffered")]
#[tokio::test]
async fn tokenization_safeguards_restore_real_issued_token_at_every_marker_split(
	#[case] mode: &str,
) {
	let mock = MockServer::start().await;
	let split = Arc::new(AtomicUsize::new(0));
	let observed = split.clone();
	Mock::given(wiremock::matchers::any())
		.respond_with(move |req: &wiremock::Request| {
			let token = issued_token(&req.body);
			let cut = observed.load(Ordering::SeqCst);
			let wire = [
				event(&format!("Привет {}", &token[..cut]), false),
				event(&format!("{} 世界", &token[cut..]), true),
				bytes::Bytes::from_static(DONE),
			]
			.concat();
			ResponseTemplate::new(200)
				.insert_header("content-type", "text/event-stream")
				.set_body_bytes(wire)
		})
		.mount(&mock)
		.await;
	let (_bind, io) = gateway(*mock.address(), guards(mode)).await;
	let marker_len = "<AGW_TOKEN_EMAIL_00000000000000000000000000000000_0>".len();
	for cut in 0..=marker_len {
		split.store(cut, Ordering::SeqCst);
		let response = RequestBuilder::new(Method::POST, "http://lo/v1/chat/completions")
			.body(request())
			.send(io.clone())
			.await
			.unwrap();
		assert_eq!(
			response.status(),
			StatusCode::OK,
			"{mode}, marker cut {cut}"
		);
		let (wire, failed) = collect(response.into_body()).await;
		assert!(!failed, "{mode}, marker cut {cut}");
		assert_eq!(content(&wire), ORIGINAL, "{mode}, marker cut {cut}");
		assert!(!String::from_utf8_lossy(&wire).contains("AGW_TOKEN_EMAIL"));
		assert!(wire.ends_with(DONE));
	}
	assert_eq!(
		mock.received_requests().await.unwrap().len(),
		marker_len + 1
	);
}

#[rstest::rstest]
#[case::enabled("Enabled")]
#[case::buffered("Buffered")]
#[tokio::test]
async fn tokenization_safeguards_reject_provider_invented_email_before_restoration(
	#[case] mode: &str,
) {
	let mock = MockServer::start().await;
	Mock::given(wiremock::matchers::any())
		.respond_with(|req: &wiremock::Request| {
			let token = issued_token(&req.body);
			ResponseTemplate::new(200)
				.insert_header("content-type", "text/event-stream")
				.set_body_bytes(
					[
						event(&format!("{token} invented@elsewhere.net"), true),
						bytes::Bytes::from_static(DONE),
					]
					.concat(),
				)
		})
		.mount(&mock)
		.await;
	let (_bind, io) = gateway(*mock.address(), guards(mode)).await;
	let response = RequestBuilder::new(Method::POST, "http://lo/v1/chat/completions")
		.body(request())
		.send(io)
		.await
		.unwrap();
	assert_eq!(
		response.status(),
		if mode == "Buffered" {
			StatusCode::from_u16(451).unwrap()
		} else {
			StatusCode::OK
		}
	);
	let (wire, _) = collect(response.into_body()).await;
	let text = String::from_utf8(wire).unwrap();
	assert!(text.contains("email policy blocked"), "{text}");
	assert!(!text.contains("invented@") && !text.contains(EMAIL));
	assert!(!text.contains("[DONE]"));
}

#[rstest::rstest]
#[case::reject("reject")]
#[case::mask("mask")]
#[tokio::test]
async fn tokenization_safeguards_request_guards_see_original_before_tokens(#[case] action: &str) {
	let mock = MockServer::start().await;
	Mock::given(wiremock::matchers::any())
		.respond_with(|req: &wiremock::Request| {
			let value: Value = serde_json::from_slice(&req.body).unwrap();
			let text = value["messages"][0]["content"].as_str().unwrap();
			assert_eq!(text, "Привет <EMAIL_ADDRESS> 世界");
			ResponseTemplate::new(200)
				.insert_header("content-type", "text/event-stream")
				.set_body_bytes([event(text, true), bytes::Bytes::from_static(DONE)].concat())
		})
		.mount(&mock)
		.await;
	let mut policy = guards("Enabled");
	policy["request"] = json!([rule(action)]);
	let (_bind, io) = gateway(*mock.address(), policy).await;
	let response = RequestBuilder::new(Method::POST, "http://lo/v1/chat/completions")
		.body(request())
		.send(io)
		.await
		.unwrap();
	if action == "reject" {
		assert_eq!(response.status(), 451);
		assert_eq!(
			read_body_raw(response.into_body()).await,
			"email policy blocked"
		);
		assert!(mock.received_requests().await.unwrap().is_empty());
	} else {
		assert_eq!(response.status(), StatusCode::OK);
		let (wire, failed) = collect(response.into_body()).await;
		assert!(!failed);
		assert_eq!(content(&wire), "Привет <EMAIL_ADDRESS> 世界");
		assert_eq!(mock.received_requests().await.unwrap().len(), 1);
	}
}

struct SourceDrop(Option<oneshot::Sender<()>>);
impl Drop for SourceDrop {
	fn drop(&mut self) {
		if let Some(done) = self.0.take() {
			let _ = done.send(());
		}
	}
}

// The actual outgoing request supplies the token; no fixture guesses a namespace.
async fn gated_provider() -> (
	std::net::SocketAddr,
	oneshot::Sender<()>,
	oneshot::Receiver<()>,
	oneshot::Receiver<()>,
	tokio::task::JoinHandle<()>,
) {
	let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
	let addr = listener.local_addr().unwrap();
	let (release, wait) = oneshot::channel();
	let (ready, started) = oneshot::channel();
	let (dropped, drop_seen) = oneshot::channel();
	let gates = Arc::new(StdMutex::new(Some((
		wait,
		ready,
		SourceDrop(Some(dropped)),
	))));
	let server = tokio::spawn(async move {
		let (socket, _) = listener.accept().await.unwrap();
		let service = service_fn(move |request: hyper::Request<hyper::body::Incoming>| {
			let (wait, ready, owner) = gates.lock().unwrap().take().unwrap();
			async move {
				let body = request.into_body().collect().await.unwrap().to_bytes();
				let token = issued_token(&body);
				let cut = token.len() / 2;
				let before = [event("Привет ", false), event(&token[..cut], false)];
				let after = [
					event(&format!("{} 世界", &token[cut..]), true),
					bytes::Bytes::from_static(DONE),
				]
				.concat();
				let stream = futures_util::stream::iter(
					before
						.into_iter()
						.map(|b| Ok::<_, Infallible>(Frame::data(b))),
				)
				.chain(futures_util::stream::once(async move {
					let _owner = owner;
					let _ = ready.send(());
					let _ = wait.await;
					Ok::<_, Infallible>(Frame::data(bytes::Bytes::from(after)))
				}));
				Ok::<_, Infallible>(
					::http::Response::builder()
						.header(header::CONTENT_TYPE, "text/event-stream")
						.body(StreamBody::new(stream))
						.unwrap(),
				)
			}
		});
		let _ = hyper_util::server::conn::auto::Builder::new(TokioExecutor::new())
			.serve_connection(TokioIo::new(socket), service)
			.await;
	});
	(addr, release, started, drop_seen, server)
}

#[rstest::rstest]
#[case::enabled("Enabled")]
#[case::buffered("Buffered")]
#[tokio::test]
async fn tokenization_safeguards_progress_matches_selected_execution_mode(#[case] mode: &str) {
	let (addr, release, started, _dropped, server) = gated_provider().await;
	let (_bind, io) = gateway(addr, guards(mode)).await;
	let result = tokio::time::timeout(Duration::from_secs(10), async {
		let response = RequestBuilder::new(Method::POST, "http://lo/v1/chat/completions")
			.body(request())
			.send(io);
		tokio::pin!(response);
		if mode == "Buffered" {
			tokio::select! {
				_ = started => {},
				_ = &mut response => panic!("Buffered headers escaped the provider gate"),
			}
			assert!(
				tokio::time::timeout(Duration::from_millis(50), &mut response)
					.await
					.is_err()
			);
			release.send(()).unwrap();
			let response = response.await.unwrap();
			assert_eq!(response.status(), StatusCode::OK);
			let (wire, failed) = collect(response.into_body()).await;
			assert!(!failed);
			assert_eq!(content(&wire), ORIGINAL);
		} else {
			let response = response.await.unwrap();
			assert_eq!(response.status(), StatusCode::OK);
			let mut body = response.into_body();
			let mut wire = Vec::new();
			while content(&wire).is_empty() {
				wire.extend_from_slice(&body.frame().await.unwrap().unwrap().into_data().unwrap());
			}
			assert_eq!(content(&wire), "Привет ");
			assert!(!String::from_utf8_lossy(&wire).contains("AGW_TOKEN_EMAIL"));
			started.await.unwrap();
			release.send(()).unwrap(); // Client receipt, not a timer, opens the provider.
			let (rest, failed) = collect(body).await;
			assert!(!failed);
			wire.extend_from_slice(&rest);
			assert_eq!(content(&wire), ORIGINAL);
		}
	})
	.await;
	server.abort();
	let _ = server.await;
	result.expect("selected mode must finish once its provider gate opens");
}

#[tokio::test]
async fn tokenization_safeguards_client_cancel_drops_pending_restoration_source() {
	let (addr, release, started, dropped, server) = gated_provider().await;
	let (_bind, io) = gateway(addr, guards("Enabled")).await;
	let result = tokio::time::timeout(Duration::from_secs(10), async {
		let response = RequestBuilder::new(Method::POST, "http://lo/v1/chat/completions")
			.body(request())
			.send(io)
			.await
			.unwrap();
		let mut body = response.into_body();
		let mut first = Vec::new();
		while content(&first).is_empty() {
			first.extend_from_slice(&body.frame().await.unwrap().unwrap().into_data().unwrap());
		}
		assert_eq!(content(&first), "Привет ");
		started.await.unwrap();
		drop(body);
		dropped
			.await
			.expect("upstream owner must drop while its release gate remains closed");
		drop(release);
	})
	.await;
	server.abort();
	let _ = server.await;
	result.expect("client cancellation must cancel the held upstream body");
}

#[rstest::rstest]
#[case::enabled("Enabled")]
#[case::buffered("Buffered")]
#[tokio::test]
async fn tokenization_safeguards_messages_only_guard_restores_all_existing_channels(
	#[case] mode: &str,
) {
	let mock = MockServer::start().await;
	Mock::given(wiremock::matchers::any()).respond_with(|req: &wiremock::Request| {
		let token = issued_token(&req.body);
		let cut = token.len() / 2;
		let mut wire = String::new();
		for (part, finish) in [(&token[..cut], false), (&token[cut..], true)] {
			wire.push_str(&format!("data: {}\n\n", json!({
				"id":"chat-token-channels","object":"chat.completion.chunk","created":1,"model":"test-model",
				"choices":[
					{"index":0,"delta":{"content":part,"refusal":part,"reasoning_content":part,"reasoning":part,
						"tool_calls":[
							{"index":2,"id":"function-call","type":"function","function":{"name":"lookup","arguments":part}},
							{"index":3,"id":"custom-call","type":"custom","custom":{"name":"plain","input":part}}
						]},"finish_reason":if finish {json!("tool_calls")} else {Value::Null}},
					{"index":1,"delta":{"function_call":{"name":"legacy","arguments":part}},
						"finish_reason":if finish {json!("function_call")} else {Value::Null}}
				]
			})));
		}
		wire.push_str("data: [DONE]\n\n");
		ResponseTemplate::new(200).insert_header("content-type", "text/event-stream").set_body_string(wire)
	}).mount(&mock).await;
	// Default response scope is Messages. Arguments deliberately are plain text,
	// so enabling strict ToolInput parsing would change the contract under test.
	let (_bind, io) = gateway(*mock.address(), guards(mode)).await;
	let response = RequestBuilder::new(Method::POST, "http://lo/v1/chat/completions")
		.body(request())
		.send(io)
		.await
		.unwrap();
	assert_eq!(response.status(), StatusCode::OK);
	let (wire, failed) = collect(response.into_body()).await;
	assert!(!failed, "{mode}: {}", String::from_utf8_lossy(&wire));
	let mut restored = std::collections::BTreeMap::<String, String>::new();
	for payload in std::str::from_utf8(&wire)
		.unwrap()
		.lines()
		.filter_map(|line| line.strip_prefix("data: "))
	{
		if payload == "[DONE]" {
			continue;
		}
		let value: Value = serde_json::from_str(payload).unwrap();
		for choice in value["choices"].as_array().unwrap() {
			let delta = &choice["delta"];
			for field in ["content", "refusal", "reasoning_content", "reasoning"] {
				if let Some(text) = delta[field].as_str() {
					restored.entry(field.to_owned()).or_default().push_str(text);
				}
			}
			if let Some(calls) = delta["tool_calls"].as_array() {
				for call in calls {
					for (kind, field) in [("function", "arguments"), ("custom", "input")] {
						if let Some(text) = call[kind][field].as_str() {
							restored.entry(kind.to_owned()).or_default().push_str(text);
						}
					}
				}
			}
			if let Some(text) = delta["function_call"]["arguments"].as_str() {
				restored
					.entry("legacy".to_owned())
					.or_default()
					.push_str(text);
			}
		}
	}
	assert_eq!(restored.len(), 7, "{restored:?}");
	for (field, value) in restored {
		assert_eq!(value, EMAIL, "{mode}, {field}");
	}
	assert!(!String::from_utf8_lossy(&wire).contains("AGW_TOKEN_EMAIL"));
}

#[rstest::rstest]
#[case::enabled("Enabled")]
#[case::buffered("Buffered")]
#[tokio::test]
async fn tokenization_safeguards_explicit_choice_finish_flushes_literal_partial_marker(
	#[case] mode: &str,
) {
	let mock = MockServer::start().await;
	let partial = Arc::new(StdMutex::new(String::new()));
	let observed = partial.clone();
	Mock::given(wiremock::matchers::any())
		.respond_with(move |req: &wiremock::Request| {
			let token = issued_token(&req.body);
			let prefix = &token[..token.len() / 2];
			*observed.lock().unwrap() = prefix.to_owned();
			ResponseTemplate::new(200)
				.insert_header("content-type", "text/event-stream")
				.set_body_bytes(
					[
						event(prefix, false),
						event("", true),
						bytes::Bytes::from_static(DONE),
					]
					.concat(),
				)
		})
		.mount(&mock)
		.await;
	let (_bind, io) = gateway(*mock.address(), guards(mode)).await;
	let response = RequestBuilder::new(Method::POST, "http://lo/v1/chat/completions")
		.body(request())
		.send(io)
		.await
		.unwrap();
	assert_eq!(response.status(), StatusCode::OK);
	let (wire, failed) = collect(response.into_body()).await;
	assert!(!failed);
	assert_eq!(content(&wire), *partial.lock().unwrap());
	assert!(!String::from_utf8_lossy(&wire).contains(EMAIL));
	assert!(wire.ends_with(DONE));
}

#[rstest::rstest]
#[case::fits(2, true)]
#[case::restored_output_exceeds_budget(6, false)]
#[tokio::test]
async fn tokenization_safeguards_buffered_restoration_obeys_existing_output_budget(
	#[case] repetitions: usize,
	#[case] fits: bool,
) {
	let limit = 4096;
	let email = format!("{}@example.org", "x".repeat(1000));
	let expected = vec![email.as_str(); repetitions].join(" ");
	let restored_wire = [event(&expected, true), bytes::Bytes::from_static(DONE)].concat();
	assert_eq!(restored_wire.len() <= limit, fits);
	let mock = MockServer::start().await;
	Mock::given(wiremock::matchers::any())
		.respond_with(move |req: &wiremock::Request| {
			let value: Value = serde_json::from_slice(&req.body).unwrap();
			let token = value["messages"][0]["content"].as_str().unwrap();
			assert!(token.starts_with("<AGW_TOKEN_EMAIL_") && token.ends_with("_0>"));
			assert!(!token.contains('@'));
			let text = vec![token; repetitions].join(" ");
			let wire = [event(&text, true), bytes::Bytes::from_static(DONE)].concat();
			assert!(
				wire.len() < limit,
				"provider wire fits; only restoration grows it"
			);
			ResponseTemplate::new(200)
				.insert_header("content-type", "text/event-stream")
				.set_body_bytes(wire)
		})
		.mount(&mock)
		.await;
	let (_bind, io) = gateway_limit(*mock.address(), guards("Buffered"), limit).await;
	let input = serde_json::to_vec(
		&json!({"model":"test-model","stream":true,"messages":[{"role":"user","content":email}]}),
	)
	.unwrap();
	assert!(input.len() < limit);
	let response = RequestBuilder::new(Method::POST, "http://lo/v1/chat/completions")
		.body(Body::from(input))
		.send(io)
		.await
		.unwrap();
	if fits {
		assert_eq!(response.status(), StatusCode::OK);
		let (wire, failed) = collect(response.into_body()).await;
		assert!(!failed);
		assert_eq!(content(&wire), expected);
	} else {
		assert!(
			response.status().is_server_error(),
			"restored output must fail before success headers"
		);
		let (wire, _) = collect(response.into_body()).await;
		let text = String::from_utf8_lossy(&wire);
		assert!(
			!text.contains(&email) && !text.contains("AGW_TOKEN_EMAIL") && !text.contains("[DONE]")
		);
	}
}
