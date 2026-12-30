use agentgateway::llm::custom;
use futures_util::StreamExt as _;

use crate::common::prelude::*;

fn event(text: &str, finish: bool) -> bytes::Bytes {
	bytes::Bytes::from(format!(
		"data: {}\n\n",
		json!({"id":"chat-ssn","model":"test-model","object":"chat.completion.chunk","created":1,
		"choices":[{"index":0,"delta":{"content":text},"finish_reason":if finish {json!("stop")} else {Value::Null}}]})
	))
}
fn request() -> Body {
	Body::from(
		serde_json::to_vec(
			&json!({"model":"test-model","stream":true,"messages":[{"role":"user","content":"test"}]}),
		)
		.unwrap(),
	)
}
async fn provider(
	before: Vec<bytes::Bytes>,
	after: bytes::Bytes,
) -> (
	std::net::SocketAddr,
	oneshot::Sender<()>,
	oneshot::Receiver<()>,
	tokio::task::JoinHandle<()>,
) {
	let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
	let addr = listener.local_addr().unwrap();
	let (release, wait) = oneshot::channel();
	let (ready, started) = oneshot::channel();
	let state = Arc::new(StdMutex::new(Some((before, after, wait, ready))));
	let server = tokio::spawn(async move {
		let (socket, _) = listener.accept().await.unwrap();
		let service = service_fn(move |request: hyper::Request<hyper::body::Incoming>| {
			let (before, after, wait, ready) = state.lock().unwrap().take().unwrap();
			async move {
				request.into_body().collect().await.unwrap();
				let stream = futures_util::stream::iter(
					before
						.into_iter()
						.map(|bytes| Ok::<_, Infallible>(Frame::data(bytes))),
				)
				.chain(futures_util::stream::once(async move {
					let _ = ready.send(());
					let _ = wait.await;
					Ok::<_, Infallible>(Frame::data(after))
				}));
				Ok::<_, Infallible>(
					::http::Response::builder()
						.header(header::CONTENT_TYPE, "text/event-stream")
						.body(StreamBody::new(stream))
						.unwrap(),
				)
			}
		});
		let _ = hyper::server::conn::http1::Builder::new()
			.serve_connection(TokioIo::new(socket), service)
			.await;
	});
	(addr, release, started, server)
}
async fn gateway(addr: std::net::SocketAddr) -> (TestBind, MemoryClient) {
	let mut bind = setup_proxy_test("{}")
		.unwrap()
		.with_bind(simple_bind())
		.with_raw_backend(custom_llm_backend(
			"ssn-http",
			SimpleBackendReference::InlineBackend(Target::Address(addr)),
			vec![custom::ProviderFormat::Completions],
		))
		.with_route(basic_named_route("/ssn-http".into()));
	bind
		.attach_route_policy(
			json!({"ai":{"routes":{"/v1/chat/completions":"completions"},"promptGuard":{
				"streaming":"Enabled","response":[{"regex":{"action":"reject","rules":[{"builtin":"ssn"}]},
					"rejection":{"status":451,"bodyExpression":"'classified by ' + guardrails[0].guard"}}]
			}}}),
		)
		.await;
	let io = bind.serve_http(BIND_KEY);
	(bind, io)
}

#[tokio::test]
async fn verified_ssn_releases_safe_output_before_provider_completion_without_timeout_setting() {
	let first = event(&"safe ".repeat(12), false); // Below the legacy 1024-byte window threshold.
	let next = event("more safety ", false); // Eleven unresolved bytes no longer block the first event.
	let last = bytes::Bytes::from(
		[
			event("", true),
			bytes::Bytes::from_static(b"data: [DONE]\n\n"),
		]
		.concat(),
	);
	let expected = bytes::Bytes::from([first.clone(), next.clone(), last.clone()].concat());
	let (addr, release, _started, server) = provider(vec![first.clone(), next], last).await;
	let (_bind, io) = gateway(addr).await;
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
			"only the committed first event should be available before completion"
		);
		release.send(()).unwrap();
		output.extend_from_slice(&body.collect().await.unwrap().to_bytes());
		output
	})
	.await;
	server.abort();
	let _ = server.await;
	assert_eq!(
		result.expect("safe event must be released while provider waits for client receipt"),
		expected
	);
}

#[rstest::rstest]
#[case::real_right_boundary("6789 ", true)]
#[case::word_continuation("6789x", false)]
#[tokio::test]
async fn verified_ssn_holds_candidate_prefix_and_renders_configured_cel_rejection(
	#[case] suffix: &str,
	#[case] blocked: bool,
) {
	let first = event("123-45-", false);
	let rest = bytes::Bytes::from(
		[
			event(suffix, true),
			bytes::Bytes::from_static(b"data: [DONE]\n\n"),
		]
		.concat(),
	);
	let expected = bytes::Bytes::from([first.clone(), rest.clone()].concat());
	let (addr, release, started, server) = provider(vec![first], rest).await;
	let (_bind, io) = gateway(addr).await;
	let received = Arc::new(StdMutex::new(Vec::new()));
	let observed = received.clone();
	let result=tokio::time::timeout(Duration::from_secs(10),async {
		let read=async move {
			let response=RequestBuilder::new(Method::POST,"http://lo/v1/chat/completions").body(request()).send(io).await.unwrap();
			assert_eq!(response.status(),StatusCode::OK,"incremental rejection uses the stream after headers");
			let mut body=response.into_body();
			while let Some(frame)=body.frame().await { if let Ok(bytes)=frame.unwrap().into_data() { observed.lock().unwrap().extend_from_slice(&bytes); } }
		};
		tokio::pin!(read);
		tokio::select! { _=started=>{}, _=&mut read=>panic!("provider has not supplied semantic completion") }
		assert!(tokio::time::timeout(Duration::from_millis(50),&mut read).await.is_err());
		assert!(received.lock().unwrap().is_empty(),"an unresolved SSN prefix must not escape");
		release.send(()).unwrap();read.await;
	}).await;
	server.abort();
	let _ = server.await;
	result.expect("stream must settle once provider supplies real context/completion");
	let output = received.lock().unwrap();
	if blocked {
		let text = std::str::from_utf8(&output).unwrap();
		assert!(text.contains("guardrail_blocked"));
		assert!(text.contains("classified by regex"), "{text}");
		assert!(!text.contains("123-45-"));
		assert!(!text.contains("6789"));
		assert!(!text.contains("\"delta\""));
	} else {
		assert_eq!(output.as_slice(), expected.as_ref());
	}
}
