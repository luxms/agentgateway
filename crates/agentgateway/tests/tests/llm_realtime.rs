//! A genuine HTTP 101 exchange followed by peer-observed WebSocket frames.
use agentgateway::llm::custom;
use tokio::io::{AsyncRead, AsyncWrite};

use crate::common::prelude::*;

type Socket = TokioIo<hyper::upgrade::Upgraded>;

fn wire(value: &Value, masked: bool) -> Vec<u8> {
	let payload = serde_json::to_vec(value).unwrap();
	let mut out = vec![0x81];
	let flag = if masked { 128 } else { 0 };
	if payload.len() <= 125 {
		out.push(flag | payload.len() as u8);
	} else {
		out.push(flag | 126);
		out.extend_from_slice(&(payload.len() as u16).to_be_bytes());
	}
	let mask = [3, 7, 11, 19];
	if masked {
		out.extend_from_slice(&mask);
	}
	out.extend(
		payload
			.iter()
			.enumerate()
			.map(|(i, b)| if masked { b ^ mask[i % 4] } else { *b }),
	);
	out
}
pub(super) async fn send(io: &mut (impl AsyncWrite + Unpin), value: &Value, masked: bool) {
	io.write_all(&wire(value, masked)).await.unwrap();
}
pub(super) async fn receive(io: &mut (impl AsyncRead + Unpin), masked: bool) -> Value {
	tokio::time::timeout(Duration::from_secs(5), async {
		let mut header = [0; 2];
		io.read_exact(&mut header).await.unwrap();
		assert_eq!(header[0], 0x81);
		assert_eq!(header[1] & 128 != 0, masked);
		let length = match header[1] & 127 {
			126 => io.read_u16().await.unwrap() as usize,
			127 => usize::try_from(io.read_u64().await.unwrap()).unwrap(),
			n => n as usize,
		};
		assert!(length <= 65536);
		let mut key = [0; 4];
		if masked {
			io.read_exact(&mut key).await.unwrap();
		}
		let mut payload = vec![0; length];
		io.read_exact(&mut payload).await.unwrap();
		if masked {
			for (i, b) in payload.iter_mut().enumerate() {
				*b ^= key[i % 4];
			}
		}
		serde_json::from_slice(&payload).unwrap()
	})
	.await
	.expect("upgraded peer received no frame")
}
pub(super) struct Exchange {
	_bind: TestBind,
	pub(super) client: Socket,
	pub(super) provider: Socket,
	pub(super) upstream_headers: ::http::HeaderMap,
	server: tokio::task::JoinHandle<()>,
}
impl Drop for Exchange {
	fn drop(&mut self) {
		self.server.abort();
	}
}
async fn gateway(
	addr: std::net::SocketAddr,
	mode: &str,
	request: Value,
	response: Value,
) -> (TestBind, MemoryClient) {
	gateway_with_backend(addr, mode, request, response, None).await
}
pub(super) async fn gateway_with_backend(
	addr: std::net::SocketAddr,
	mode: &str,
	request: Value,
	response: Value,
	backend_policy: Option<Value>,
) -> (TestBind, MemoryClient) {
	let name = if backend_policy.is_some() {
		addr.to_string()
	} else {
		"realtime".to_owned()
	};
	let mut bind = setup_proxy_test("{}")
		.unwrap()
		.with_bind(simple_bind())
		.with_raw_backend(custom_llm_backend(
			&name,
			SimpleBackendReference::InlineBackend(Target::Address(addr)),
			vec![custom::ProviderFormat::Realtime],
		))
		.with_route(basic_named_route(format!("/{name}").into()));
	bind.attach_route_policy(json!({"ai":{"routes":{"/v1/realtime":"realtime"},"promptGuard":{"streaming":mode,"request":request,"response":response}}})).await;
	bind
		.attach_frontend_policy(json!({"http":{"maxBufferSize":65536}}))
		.await;
	if let Some(policy) = backend_policy {
		bind.attached_backend_policy(&addr, policy).await;
	}
	let io = bind.serve_http(BIND_KEY);
	(bind, io)
}
pub(super) async fn connect(mode: &str, request: Value, response: Value) -> Exchange {
	connect_with_backend(mode, request, response, None, false).await
}
pub(super) async fn connect_with_backend(
	mode: &str,
	request: Value,
	response: Value,
	backend_policy: Option<Value>,
	offer: bool,
) -> Exchange {
	let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
	let addr = listener.local_addr().unwrap();
	let (ready, upgraded) = oneshot::channel();
	let ready = Arc::new(StdMutex::new(Some(ready)));
	let server = tokio::spawn(async move {
		let (socket, _) = listener.accept().await.unwrap();
		let service = service_fn(move |mut req: hyper::Request<hyper::body::Incoming>| {
			let ready = ready.lock().unwrap().take().unwrap();
			async move {
				let uri = req.uri().clone();
				let headers = req.headers().clone();
				assert_eq!(req.headers()[header::UPGRADE], "websocket");
				let upgrade = hyper::upgrade::on(&mut req);
				tokio::spawn(async move {
					let upgraded = upgrade.await.unwrap();
					let _ = ready.send((TokioIo::new(upgraded), uri, headers));
				});
				Ok::<_, Infallible>(
					::http::Response::builder()
						.status(StatusCode::SWITCHING_PROTOCOLS)
						.header(header::CONNECTION, "Upgrade")
						.header(header::UPGRADE, "websocket")
						.header("sec-websocket-accept", "s3pPLMBiTxaQ9kYGzzhZRbK+xOo=")
						.body(Body::empty())
						.unwrap(),
				)
			}
		});
		hyper::server::conn::http1::Builder::new()
			.serve_connection(TokioIo::new(socket), service)
			.with_upgrades()
			.await
			.unwrap();
	});
	let (bind, io) = gateway_with_backend(addr, mode, request, response, backend_policy).await;
	let request = RequestBuilder::new(Method::GET, "http://lo/v1/realtime?model=realtime-test")
		.header(header::CONNECTION, "Upgrade")
		.header(header::UPGRADE, "websocket")
		.header("x-realtime-tenant", "tenant42")
		.header("x-not-forwarded", "private-metadata")
		.header("sec-websocket-version", "13")
		.header("sec-websocket-key", "dGhlIHNhbXBsZSBub25jZQ==");
	let request = if offer {
		request.header("sec-websocket-extensions", "permessage-deflate")
	} else {
		request
	};
	let mut response = request.send(io).await.unwrap();
	assert_eq!(response.status(), StatusCode::SWITCHING_PROTOCOLS);
	let client = TokioIo::new(hyper::upgrade::on(&mut response).await.unwrap());
	let (provider, uri, upstream_headers) = upgraded.await.unwrap();
	assert_eq!(uri.path(), "/v1/realtime");
	assert!(uri.query().unwrap().contains("model=realtime-test"));
	Exchange {
		_bind: bind,
		client,
		provider,
		upstream_headers,
		server,
	}
}
fn guard(action: &str) -> Value {
	json!({"regex":{"action":action,"rules":[{"builtin":"email"}]},"rejection":{"status":451,"body":"realtime route blocked"}})
}
fn user(text: &str) -> Value {
	json!({"type":"conversation.item.create","event_id":"client-1","previous_item_id":"previous","item":{"id":"user-1","type":"message","role":"user","content":[{"type":"input_text","text":text}],"metadata":{"trace":"keep"}}})
}
pub(super) fn created(id: &str) -> Value {
	json!({"type":"response.created","event_id":format!("create-{id}"),"response":{"id":id,"object":"realtime.response","status":"in_progress","output":[],"output_modalities":["text"],"max_output_tokens":"inf"}})
}
pub(super) fn terminal(id: &str, text: &str) -> Value {
	json!({"type":"response.done","event_id":format!("done-{id}"),"response":{"id":id,"object":"realtime.response","status":"completed","output_modalities":["text"],"max_output_tokens":"inf","output":[{"id":format!("item-{id}"),"type":"message","role":"assistant","status":"completed","content":[{"type":"text","text":text}]}]}})
}

#[rstest::rstest]
#[case::mask("Enabled", "mask")]
#[case::audit("Enabled", "audit")]
#[case::reject("Enabled", "reject")]
#[case::disabled("Disabled", "mask")]
#[tokio::test]
async fn realtime_http101_request_guard_changes_actual_provider_frame(
	#[case] mode: &str,
	#[case] action: &str,
) {
	let mut h = connect(mode, json!([guard(action)]), json!([])).await;
	let original = user("alice@example.com");
	send(&mut h.client, &original, true).await;
	if mode == "Enabled" && action == "reject" {
		let error = receive(&mut h.client, false).await;
		assert_eq!(error["type"], "error");
		assert!(error.to_string().contains("realtime route blocked"));
		// An unrelated later event is a forwarding barrier: the rejected item
		// must not precede it at the real provider's upgraded socket.
		let control = json!({"type":"input_audio_buffer.clear","event_id":"barrier"});
		send(&mut h.client, &control, true).await;
		assert_eq!(receive(&mut h.provider, true).await, control);
	} else {
		let mut expected = original;
		if mode == "Enabled" && action == "mask" {
			expected["item"]["content"][0]["text"] = json!("<EMAIL_ADDRESS>");
		}
		assert_eq!(receive(&mut h.provider, true).await, expected);
	}
}

#[tokio::test]
async fn realtime_http101_response_cancel_is_targeted_and_terminal_copies_do_not_leak() {
	let mut h = connect("Enabled", json!([]), json!([guard("reject")])).await;
	for id in ["blocked", "safe"] {
		send(&mut h.provider, &created(id), false).await;
	}
	let bad = terminal("blocked", "alice@example.com");
	// This response is still active when its text channel closes.
	send(&mut h.provider,&json!({"type":"response.output_text.delta","event_id":"active-delta","response_id":"blocked","item_id":"item-blocked","output_index":0,"content_index":0,"delta":"alice@example.com"}),false).await;
	send(&mut h.provider,&json!({"type":"response.output_text.done","event_id":"active-text-done","response_id":"blocked","item_id":"item-blocked","output_index":0,"content_index":0,"text":"alice@example.com"}),false).await;
	let cancel = receive(&mut h.provider, true).await;
	assert_eq!(cancel["type"], "response.cancel");
	assert_eq!(cancel["response_id"], "blocked");
	// Even repeated final snapshots cannot revive the blocked response.
	send(&mut h.provider, &bad, false).await;
	send(&mut h.provider, &bad, false).await;
	let good = terminal("safe", "harmless");
	send(&mut h.provider, &good, false).await;
	let mut errors = 0;
	loop {
		let received = receive(&mut h.client, false).await;
		assert!(!received.to_string().contains("alice@example.com"));
		assert!(!(received["type"] == "response.done" && received["response"]["id"] == "blocked"));
		if received["type"] == "error" {
			errors += 1;
			assert!(received.to_string().contains("realtime route blocked"));
		}
		if received == good {
			break;
		}
	}
	assert_eq!(errors, 1);
}

#[tokio::test]
async fn realtime_http101_webhook_receives_selected_upgrade_headers_and_rewrites_upstream_frame() {
	let mock = MockServer::start().await;
	Mock::given(wiremock::matchers::method("POST"))
        .and(wiremock::matchers::header("x-realtime-tenant","tenant42"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"action":{"body":{"messages":[{"role":"user","content":"<EMAIL_ADDRESS>"}]},"reason":"mask"}})))
        .expect(1).mount(&mock).await;
	let remote = json!({"webhook":{"target":{"host":mock.address().to_string()},"forwardHeaderMatches":[{"name":"x-realtime-tenant","value":{"exact":"tenant42"}}]}});
	let mut h = connect("Enabled", json!([remote]), json!([])).await;
	let original = user("alice@example.com");
	send(&mut h.client, &original, true).await;
	let mut expected = original;
	expected["item"]["content"][0]["text"] = json!("<EMAIL_ADDRESS>");
	assert_eq!(receive(&mut h.provider, true).await, expected);
	let requests = mock.received_requests().await.unwrap();
	assert_eq!(requests.len(), 1);
	assert!(!requests[0].headers.contains_key("x-not-forwarded"));
	let body: Value = serde_json::from_slice(&requests[0].body).unwrap();
	assert_eq!(
		body["body"]["messages"],
		json!([{"role":"user","content":"alice@example.com"}])
	);
}

#[rstest::rstest]
#[case::enabled_strips_offer("Enabled", true, false, false)]
#[case::disabled_preserves_offer("Disabled", true, true, true)]
#[case::unguarded_preserves_offer("Enabled", false, true, true)]
#[case::unsolicited_extension_rejected("Enabled", true, true, false)]
#[tokio::test]
async fn realtime_http101_protected_extensions_are_not_negotiated(
	#[case] mode: &str,
	#[case] guarded: bool,
	#[case] negotiate: bool,
	#[case] forwarded_offer: bool,
) {
	let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
	let addr = listener.local_addr().unwrap();
	let (observed, headers) = oneshot::channel();
	let observed = Arc::new(StdMutex::new(Some(observed)));
	let server = tokio::spawn(async move {
		let (socket, _) = listener.accept().await.unwrap();
		let service = service_fn(move |mut request: hyper::Request<hyper::body::Incoming>| {
			let observed = observed.lock().unwrap().take().unwrap();
			async move {
				let request_headers = request.headers().clone();
				let upgrade = hyper::upgrade::on(&mut request);
				let _ = observed.send((request_headers, upgrade));
				let mut response = ::http::Response::builder()
					.status(StatusCode::SWITCHING_PROTOCOLS)
					.header(header::CONNECTION, "Upgrade")
					.header(header::UPGRADE, "websocket")
					.header("sec-websocket-accept", "s3pPLMBiTxaQ9kYGzzhZRbK+xOo=");
				if negotiate {
					response = response.header("sec-websocket-extensions", "permessage-deflate");
				}
				Ok::<_, Infallible>(response.body(Body::empty()).unwrap())
			}
		});
		hyper::server::conn::http1::Builder::new()
			.serve_connection(TokioIo::new(socket), service)
			.with_upgrades()
			.await
			.unwrap();
	});
	let request_guards = if guarded {
		json!([guard("reject")])
	} else {
		json!([])
	};
	let (bind, io) = gateway(addr, mode, request_guards, json!([])).await;
	let mut response = tokio::time::timeout(
		Duration::from_secs(5),
		RequestBuilder::new(Method::GET, "http://lo/v1/realtime?model=realtime-test")
			.header(header::CONNECTION, "Upgrade")
			.header(header::UPGRADE, "websocket")
			.header("sec-websocket-version", "13")
			.header("sec-websocket-key", "dGhlIHNhbXBsZSBub25jZQ==")
			.header(
				"sec-websocket-extensions",
				"permessage-deflate; client_max_window_bits",
			)
			.send(io),
	)
	.await
	.unwrap()
	.unwrap();
	let (headers, upstream_upgrade) = headers.await.unwrap();
	assert_eq!(
		headers
			.get("sec-websocket-extensions")
			.map(|value| value.to_str().unwrap()),
		forwarded_offer.then_some("permessage-deflate; client_max_window_bits")
	);
	if mode == "Enabled" && guarded && negotiate {
		assert!(response.status().is_client_error() || response.status().is_server_error());
		assert!(response.headers().get("sec-websocket-extensions").is_none());
		let body = read_body_raw(response.into_body()).await;
		assert!(!String::from_utf8_lossy(&body).contains("guardrail_intervention"));
		drop(upstream_upgrade);
	} else {
		assert_eq!(response.status(), StatusCode::SWITCHING_PROTOCOLS);
		assert_eq!(
			response.headers().get("sec-websocket-extensions").is_some(),
			negotiate
		);
		let downstream = hyper::upgrade::on(&mut response).await.unwrap();
		let upstream = upstream_upgrade.await.unwrap();
		drop(downstream);
		drop(upstream);
	}
	for phase in [
		agentgateway::telemetry::metrics::GuardrailPhase::Request,
		agentgateway::telemetry::metrics::GuardrailPhase::Response,
	] {
		for action in [
			agentgateway::telemetry::metrics::GuardrailAction::Allow,
			agentgateway::telemetry::metrics::GuardrailAction::Reject,
			agentgateway::telemetry::metrics::GuardrailAction::Mask,
		] {
			assert_eq!(
				bind
					.pi
					.metrics
					.guardrail_checks
					.get_or_create(&agentgateway::telemetry::metrics::GuardrailLabels { phase, action })
					.get(),
				0,
				"handshake negotiation must not invent a guard verdict"
			);
		}
	}
	server.abort();
	let _ = server.await;
}
