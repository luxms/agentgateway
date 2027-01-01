//! Real provider and remote-guard boundaries for Buffered Chat.
use agentgateway::llm::custom;

use crate::common::prelude::*;

fn wire() -> String {
	let mut output = String::new();
	for (content, finish) in [("alice@", false), ("example.com", true)] {
		output.push_str(&format!("data: {}\n\n",json!({"id":"remote-http","object":"chat.completion.chunk","model":"replaceme","created":1,"choices":[{"index":0,"delta":{"role":"assistant","content":content},"finish_reason":if finish {json!("stop")}else{Value::Null}}]})));
	}
	output.push_str("data: [DONE]\n\n");
	output
}
fn request(stream: bool) -> Vec<u8> {
	serde_json::to_vec(
		&json!({"model":"replaceme","stream":stream,"messages":[{"role":"user","content":"contact"}]}),
	)
	.unwrap()
}
fn remote(addr: std::net::SocketAddr) -> Value {
	json!({"webhook":{"target":{"host":addr.to_string()},"failureMode":"failOpen"}})
}

#[rstest::rstest]
#[case::mask(false, false)]
#[case::reject(true, false)]
#[case::deadline(false, true)]
#[tokio::test]
async fn buffered_remote_verdict_withholds_headers_and_shares_absolute_deadline(
	#[case] reject: bool,
	#[case] expire: bool,
) {
	let provider = MockServer::start().await;
	Mock::given(wiremock::matchers::method("POST"))
		.respond_with(
			ResponseTemplate::new(200)
				.insert_header("content-type", "text/event-stream")
				.set_body_string(wire()),
		)
		.expect(1)
		.mount(&provider)
		.await;
	let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
	let address = listener.local_addr().unwrap();
	let (started, waiting) = oneshot::channel();
	let (release, resume) = oneshot::channel();
	let gates = Arc::new(StdMutex::new(Some((started, resume))));
	let server = tokio::spawn(async move {
		let (stream, _) = listener.accept().await.unwrap();
		let service = service_fn(move |request: hyper::Request<hyper::body::Incoming>| {
			let (started, resume) = gates.lock().unwrap().take().unwrap();
			async move {
				assert_eq!(request.uri().path(), "/response");
				let bytes = request.into_body().collect().await.unwrap().to_bytes();
				let input: Value = serde_json::from_slice(&bytes).unwrap();
				started.send(input).unwrap();
				let _ = resume.await;
				let reply = if reject {
					json!({"action":{"body":"remote denied","status_code":451}})
				} else {
					json!({"action":{"body":{"choices":[{"message":{"role":"assistant","content":"<REMOTE>"}}]}}})
				};
				Ok::<_, Infallible>(
					::http::Response::builder()
						.header(header::CONTENT_TYPE, "application/json")
						.body(http_body_util::Full::new(bytes::Bytes::from(
							serde_json::to_vec(&reply).unwrap(),
						)))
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
			"buffered-remote",
			SimpleBackendReference::InlineBackend(Target::Address(*provider.address())),
			vec![custom::ProviderFormat::Completions],
		))
		.with_route(basic_named_route("/buffered-remote".into()));
	bind.attach_route_policy(json!({"timeout":{"requestTimeout":if expire {"1s"}else{"10s"}},"ai":{"routes":{"/v1/chat/completions":"completions"},"promptGuard":{"streaming":"Buffered","response":[remote(address)]}}})).await;
	let io = bind.serve_http(BIND_KEY);
	let check=tokio::time::timeout(Duration::from_secs(15),async {
  let bytes=request(true);let response=send_request_body(io,Method::POST,"http://lo/v1/chat/completions",&bytes);tokio::pin!(response);
  let input=tokio::select! {input=waiting=>input.unwrap(),_=&mut response=>panic!("headers preceded remote service verdict")};
  assert_eq!(input["body"]["choices"][0]["message"]["content"],"alice@example.com");
  assert!(tokio::time::timeout(Duration::from_millis(100),&mut response).await.is_err());
  if expire {
   let response=response.await;let status=response.status();let body=read_body_raw(response.into_body()).await;drop(release);(status,body)
  }else{
   release.send(()).unwrap();let response=response.await;let status=response.status();(status,read_body_raw(response.into_body()).await)
  }
 }).await;
	server.abort();
	let _ = server.await;
	let (status, body) = check.expect("remote guard must complete within test deadline");
	let text = String::from_utf8(body.to_vec()).unwrap();
	assert!(!text.contains("alice@"));
	assert!(!text.contains("example.com"));
	if expire {
		assert_eq!(status, 504);
		assert!(!text.contains("data:"));
	} else if reject {
		assert_eq!(status, 451);
		assert_eq!(text, "remote denied");
	} else {
		assert_eq!(status, 200);
		let mut content = String::new();
		for line in text.lines().filter_map(|line| line.strip_prefix("data: ")) {
			if line != "[DONE]" {
				let event: Value = serde_json::from_str(line).unwrap();
				for c in event["choices"].as_array().unwrap() {
					if let Some(s) = c["delta"]["content"].as_str() {
						content.push_str(s);
					}
				}
			}
		}
		assert_eq!(content, "<REMOTE>");
		assert!(text.contains("data: [DONE]"));
	}
}

#[rstest::rstest]
#[case::malformed("not JSON")]
#[case::duplicate(r#"{"action":{},"action":{"body":"denied","status_code":451}}"#)]
#[case::role_change(
	r#"{"action":{"body":{"choices":[{"message":{"role":"user","content":"safe"}}]}}}"#
)]
#[tokio::test]
async fn buffered_remote_invalid_reply_is_preheader_failure_even_fail_open(#[case] reply: &str) {
	let provider = MockServer::start().await;
	let guard = MockServer::start().await;
	Mock::given(wiremock::matchers::method("POST"))
		.respond_with(
			ResponseTemplate::new(200)
				.insert_header("content-type", "text/event-stream")
				.set_body_string(wire()),
		)
		.expect(1)
		.mount(&provider)
		.await;
	Mock::given(wiremock::matchers::path("/response"))
		.respond_with(ResponseTemplate::new(200).set_body_string(reply))
		.expect(1)
		.mount(&guard)
		.await;
	let mut bind = setup_proxy_test("{}")
		.unwrap()
		.with_bind(simple_bind())
		.with_raw_backend(custom_llm_backend(
			"buffered-remote",
			SimpleBackendReference::InlineBackend(Target::Address(*provider.address())),
			vec![custom::ProviderFormat::Completions],
		))
		.with_route(basic_named_route("/buffered-remote".into()));
	bind.attach_route_policy(json!({"timeout":{"requestTimeout":"10s"},"ai":{"routes":{"/v1/chat/completions":"completions"},"promptGuard":{"streaming":"Buffered","response":[remote(*guard.address())]}}})).await;
	let response = send_request_body(
		bind.serve_http(BIND_KEY),
		Method::POST,
		"http://lo/v1/chat/completions",
		&request(true),
	)
	.await;
	assert_eq!(response.status(), 502);
	let body = read_body_raw(response.into_body()).await;
	let text = String::from_utf8_lossy(&body);
	assert!(!text.contains("data:"));
	assert!(!text.contains("alice@"));
	assert!(!text.contains("example.com"));
}
#[tokio::test]
async fn buffered_remote_calls_share_the_original_http_deadline() {
	let provider = MockServer::start().await;
	let first = MockServer::start().await;
	let second = MockServer::start().await;
	Mock::given(wiremock::matchers::method("POST"))
		.respond_with(
			ResponseTemplate::new(200)
				.insert_header("content-type", "text/event-stream")
				.set_body_string(wire()),
		)
		.expect(1)
		.mount(&provider)
		.await;
	Mock::given(wiremock::matchers::path("/response"))
		.respond_with(
			ResponseTemplate::new(200)
				.set_delay(Duration::from_millis(1200))
				.set_body_json(json!({"action":{}})),
		)
		.expect(1)
		.mount(&first)
		.await;
	let (started, waiting) = oneshot::channel();
	let started = Arc::new(StdMutex::new(Some(started)));
	Mock::given(wiremock::matchers::path("/response"))
		.respond_with(move |_: &wiremock::Request| {
			let _ = started.lock().unwrap().take().unwrap().send(());
			ResponseTemplate::new(200)
				.set_delay(Duration::from_secs(3))
				.set_body_json(json!({"action":{}}))
		})
		.expect(1)
		.mount(&second)
		.await;
	let mut bind = setup_proxy_test("{}")
		.unwrap()
		.with_bind(simple_bind())
		.with_raw_backend(custom_llm_backend(
			"buffered-remote",
			SimpleBackendReference::InlineBackend(Target::Address(*provider.address())),
			vec![custom::ProviderFormat::Completions],
		))
		.with_route(basic_named_route("/buffered-remote".into()));
	bind.attach_route_policy(json!({"timeout":{"requestTimeout":"2s"},"ai":{"routes":{"/v1/chat/completions":"completions"},"promptGuard":{"streaming":"Buffered","response":[remote(*first.address()),remote(*second.address())]}}})).await;
	let io = bind.serve_http(BIND_KEY);
	let bytes = request(true);
	let response = send_request_body(io, Method::POST, "http://lo/v1/chat/completions", &bytes);
	tokio::pin!(response);
	tokio::time::timeout(Duration::from_secs(4),async {tokio::select! {ready=waiting=>ready.unwrap(),_=&mut response=>panic!("second remote must be reached before request completes")}}).await.unwrap();
	// First remote already consumed 1.2 s of the original 2 s. A new two-second
	// budget for remote two would violate this bound; the remaining budget does not.
	let response = tokio::time::timeout(Duration::from_millis(1400), &mut response)
		.await
		.expect("second guard must consume the original remaining deadline");
	assert_eq!(response.status(), 504);
	let output = read_body_raw(response.into_body()).await;
	let text = String::from_utf8_lossy(&output);
	assert!(!text.contains("data:"));
	assert!(!text.contains("alice@"));
	assert!(!text.contains("example.com"));
}

#[tokio::test]
async fn buffered_remote_rejection_cel_retains_original_request_and_assembled_model() {
	let provider = MockServer::start().await;
	let guard = MockServer::start().await;
	Mock::given(wiremock::matchers::method("POST"))
		.respond_with(
			ResponseTemplate::new(200)
				.insert_header("content-type", "text/event-stream")
				.set_body_string(wire().replace("\"model\":\"replaceme\"", "\"model\":\"served-model\"")),
		)
		.expect(1)
		.mount(&provider)
		.await;
	Mock::given(wiremock::matchers::path("/response"))
		.respond_with(
			ResponseTemplate::new(200)
				.set_body_json(json!({"action":{"body":"fallback","status_code":451,"reason":"pii"}})),
		)
		.expect(1)
		.mount(&guard)
		.await;
	let mut remote = remote(*guard.address());
	remote["rejection"] = json!({"bodyExpression":"request.headers['x-tenant'] + ':' + llm.requestModel + ':' + llm.responseModel + ':' + guardrails[0].actionReason"});
	let mut bind = setup_proxy_test("{}")
		.unwrap()
		.with_bind(simple_bind())
		.with_raw_backend(custom_llm_backend(
			"buffered-remote",
			SimpleBackendReference::InlineBackend(Target::Address(*provider.address())),
			vec![custom::ProviderFormat::Completions],
		))
		.with_route(basic_named_route("/buffered-remote".into()));
	bind.attach_route_policy(json!({"timeout":{"requestTimeout":"10s"},"ai":{"routes":{"/v1/chat/completions":"completions"},"promptGuard":{"streaming":"Buffered","response":[remote]}}})).await;
	let response = RequestBuilder::new(Method::POST, "http://lo/v1/chat/completions")
		.header("x-tenant", "tenant-a")
		.body(request(true))
		.send(bind.serve_http(BIND_KEY))
		.await
		.unwrap();
	assert_eq!(response.status(), 451);
	let output = read_body_raw(response.into_body()).await;
	assert_eq!(output.as_ref(), b"tenant-a:replaceme:served-model:pii");
}
