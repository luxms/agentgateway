//! Incremental native Gemini wire delivery, including the downstream JSON-array wrapper.
use agentgateway::llm::{AIProvider, custom, gemini, vertex};

use super::llm_buffered_generate_content::{PATH, event, parsed, request, text};
use super::llm_streaming_ssn::provider;
use crate::common::prelude::*;

fn candidate(parts: Value, finish: bool) -> Value {
	let mut value = json!({"index":0,"content":{"role":"model","parts":parts}});
	if finish {
		value["finishReason"] = json!("STOP");
	}
	value
}
fn chunk(candidate: Value) -> Value {
	json!({"responseId":"g2-http","modelVersion":"gemini-served","candidates":[candidate]})
}
fn guard(action: &str, builtin: &str) -> Value {
	json!({"regex":{"action":action,"rules":[{"builtin":builtin}]},"rejection":{"status":451,"body":"Gemini blocked"}})
}
async fn gateway(
	addr: std::net::SocketAddr,
	guards: Value,
	http2: bool,
	chat: bool,
) -> (TestBind, MemoryClient) {
	let mut bind = setup_proxy_test("{}")
		.unwrap()
		.with_bind(simple_bind())
		.with_raw_backend(custom_llm_backend(
			"streaming-generate",
			SimpleBackendReference::InlineBackend(Target::Address(addr)),
			vec![custom::ProviderFormat::GenerateContent],
		))
		.with_route(basic_named_route("/streaming-generate".into()));
	let routes = if chat {
		json!({"/v1/chat/completions":"completions"})
	} else {
		json!({PATH:"generateContent"})
	};
	bind
		.attach_route_policy(
			json!({"ai":{"routes":routes,"promptGuard":{"streaming":"Enabled","response":guards}}}),
		)
		.await;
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
fn assert_error(bytes: &[u8], array: bool, code: u16) -> Value {
	let events = parsed(bytes, array);
	let errors: Vec<_> = events.iter().filter(|v| v.get("error").is_some()).collect();
	assert_eq!(errors.len(), 1, "{events:?}");
	assert_eq!(events.last().unwrap(), errors[0]);
	assert_eq!(errors[0]["error"]["code"], code);
	assert!(!String::from_utf8_lossy(bytes).contains("[DONE]"));
	errors[0]["error"].clone()
}

#[rstest::rstest]
#[case::email("email", "alice@example.com>", "<EMAIL_ADDRESS>", false, false)]
#[case::ssn("ssn", "123-45-6789>", "<SSN>", false, false)]
#[case::sin("caSin", "123-456-789>", "<CA_SIN>", false, false)]
#[case::card("creditCard", "4111-1111-1111-1111>", "<CREDIT_CARD>", false, false)]
#[case::phone("phoneNumber", "212-555-0100>", "<PHONE_NUMBER>", false, false)]
#[case::thought("email", "alice@example.com>", "<EMAIL_ADDRESS>", true, false)]
#[case::array("email", "alice@example.com>", "<EMAIL_ADDRESS>", false, true)]
#[tokio::test]
async fn streaming_generate_content_http_mask_progresses_before_finish_and_eof(
	#[case] builtin: &str,
	#[case] secret: &str,
	#[case] marker: &str,
	#[case] thought: bool,
	#[case] array: bool,
) {
	let cut = secret.len() / 2;
	let before = vec![event(chunk(candidate(
		json!([
				{"text":&secret[..cut],"thought":thought},
				{"text":&secret[cut..],"thought":thought},
		]),
		false,
	)))];
	let after = event(chunk(candidate(json!([]), true)));
	let (addr, release, _started, server) = provider(before, after).await;
	let (_bind, io) = gateway(addr, json!([guard("mask", builtin)]), false, false).await;
	let result = tokio::time::timeout(Duration::from_secs(15), async {
		let uri = format!("http://lo{PATH}{}", if array { "" } else { "?alt=sse" });
		let response = RequestBuilder::new(Method::POST, &uri)
			.body(request())
			.send(io)
			.await
			.unwrap();
		assert_eq!(response.status(), 200);
		let mut body = response.into_body();
		let mut bytes = vec![];
		while !String::from_utf8_lossy(&bytes).contains(marker) {
			bytes.extend_from_slice(&body.frame().await.unwrap().unwrap().into_data().unwrap());
		}
		assert!(!String::from_utf8_lossy(&bytes).contains("finishReason"));
		assert!(!String::from_utf8_lossy(&bytes).contains(&secret[..cut]));
		release.send(()).unwrap();
		bytes.extend_from_slice(&body.collect().await.unwrap().to_bytes());
		bytes
	})
	.await;
	server.abort();
	let _ = server.await;
	let bytes = result.expect("sanitized native content must release the provider gate");
	let events = parsed(&bytes, array);
	assert_eq!(text(&events), format!("{marker}>"));
	assert_eq!(
		events.last().unwrap()["candidates"][0]["finishReason"],
		"STOP"
	);
}

#[rstest::rstest]
#[case::signature_sse_h1(true, false, false)]
#[case::signature_sse_h2(true, false, true)]
#[case::signature_array_h1(true, true, false)]
#[case::signature_array_h2(true, true, true)]
#[case::attribution_sse_h1(false, false, false)]
#[case::attribution_sse_h2(false, false, true)]
#[case::attribution_array_h1(false, true, false)]
#[case::attribution_array_h2(false, true, true)]
#[tokio::test]
async fn streaming_generate_content_http_late_metadata_error_survives_native_transport(
	#[case] signature: bool,
	#[case] array: bool,
	#[case] http2: bool,
) {
	let before = vec![event(chunk(candidate(
		json!([{"text":"alice@example.com>","thought":signature}]),
		false,
	)))];
	let mut last = candidate(json!([]), true);
	if signature {
		last["content"]["parts"] =
			json!([{"text":"","thought":false,"thoughtSignature":"late-secret-signature"}]);
	} else {
		last["groundingMetadata"] = json!({"source":"late-secret-attribution"});
	}
	let (addr, release, _started, server) = provider(before, event(chunk(last))).await;
	let (_bind, io) = gateway(addr, json!([guard("mask", "email")]), http2, false).await;
	let result = tokio::time::timeout(Duration::from_secs(15), async {
		let uri = format!("http://lo{PATH}{}", if array { "" } else { "?alt=sse" });
		let response = RequestBuilder::new(Method::POST, &uri)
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
		while !String::from_utf8_lossy(&bytes).contains("<EMAIL_ADDRESS>") {
			bytes.extend_from_slice(&body.frame().await.unwrap().unwrap().into_data().unwrap());
		}
		release.send(()).unwrap();
		while let Some(frame) = body.frame().await {
			bytes.extend_from_slice(
				&frame
					.expect("native error must arrive with clean transport EOF")
					.into_data()
					.unwrap(),
			);
		}
		bytes
	})
	.await;
	server.abort();
	let _ = server.await;
	let bytes = result.expect("late error must reach native client after a prepared Mask");
	let error = assert_error(&bytes, array, 500);
	assert_eq!(error["status"], "INTERNAL");
	assert_eq!(error["message"], "Response inspection failed");
	assert!(!String::from_utf8_lossy(&bytes).contains("alice@"));
	assert!(!String::from_utf8_lossy(&bytes).contains("late-secret"));
	assert!(!String::from_utf8_lossy(&bytes).contains("finishReason"));
}

#[rstest::rstest]
#[case::gemini_sse(false, false)]
#[case::gemini_array(false, true)]
#[case::vertex_sse(true, false)]
#[case::vertex_array(true, true)]
#[tokio::test]
async fn streaming_generate_content_http_native_routes_and_configured_cel_rejection(
	#[case] use_vertex: bool,
	#[case] array: bool,
) {
	let mock = MockServer::start().await;
	Mock::given(wiremock::matchers::method("POST"))
		.respond_with(ResponseTemplate::new(200).set_body_raw(
			event(chunk(candidate(
				json!([{"text":"alice@example.com"}]),
				true,
			))),
			"text/event-stream",
		))
		.expect(1)
		.mount(&mock)
		.await;
	let provider = if use_vertex {
		AIProvider::Vertex(vertex::Provider {
			project_id: strng::new("local-project"),
			region: None,
			model_override: None,
		})
	} else {
		AIProvider::Gemini(gemini::Provider {
			model_override: None,
		})
	};
	let mut provider = llm_named_provider(&mock, provider, false);
	provider.path_prefix = Some("".into());
	let (mock, mut bind, io) = setup_llm_named_provider_mock(mock, provider, "{}");
	let mut reject = guard("reject", "email");
	// Incremental CEL uses the initial streaming context; Buffered has completed response metadata.
	reject["rejection"] = json!({"status":451,"bodyExpression":"request.headers['x-tenant'] + ':' + llm.requestModel + ':' + guardrails[0].guard + ':' + (has(llm.responseModel) ? llm.responseModel : 'pending')"});
	bind.attach_route_policy(json!({"ai":{"routes":{PATH:"generateContent"},"promptGuard":{"streaming":"Enabled","response":[reject]}}})).await;
	let uri = format!("http://lo{PATH}{}", if array { "" } else { "?alt=sse" });
	let response = RequestBuilder::new(Method::POST, &uri)
		.header("authorization", "Bearer local-test-token")
		.header("x-tenant", "tenant")
		.body(request())
		.send(io)
		.await
		.unwrap();
	assert_eq!(response.status(), 200);
	let bytes = read_body_raw(response.into_body()).await;
	let error = assert_error(&bytes, array, 400);
	assert_eq!(error["status"], "INVALID_ARGUMENT");
	assert_eq!(error["message"], "tenant:gemini-test:regex:pending");
	let requests = mock.received_requests().await.unwrap();
	assert_eq!(requests.len(), 1);
	assert_eq!(
		requests[0].url.path(),
		if use_vertex {
			"/v1/projects/local-project/locations/global/publishers/google/models/gemini-test:streamGenerateContent"
		} else {
			PATH
		}
	);
	assert!(
		requests[0]
			.url
			.query_pairs()
			.any(|(k, v)| k == "alt" && v == "sse")
	);
}

#[tokio::test]
async fn streaming_generate_content_http_existing_provider_to_chat_translation_stays_guarded() {
	let before = vec![event(chunk(candidate(
		json!([{"text":"alice@example.com>"}]),
		false,
	)))];
	let (addr, release, _started, server) =
		provider(before, event(chunk(candidate(json!([]), true)))).await;
	let (_bind, io) = gateway(addr, json!([guard("mask", "email")]), false, true).await;
	let result = tokio::time::timeout(Duration::from_secs(15), async {
		let response = RequestBuilder::new(Method::POST, "http://lo/v1/chat/completions")
			.body(
				serde_json::to_vec(
					&json!({"model":"gemini-test","stream":true,"messages":[{"role":"user","content":"contact"}]}),
				)
				.unwrap(),
			)
			.send(io)
			.await
			.unwrap();
		assert_eq!(response.status(), 200);
		let mut body = response.into_body();
		let mut bytes = vec![];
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
	let bytes = result.expect("GenerateContent provider to Chat translation must still progress");
	let wire = String::from_utf8(bytes).unwrap();
	assert!(!wire.contains("alice@"));
	assert!(wire.contains("data: [DONE]"));
	let content: String = wire
		.lines()
		.filter_map(|line| line.strip_prefix("data: "))
		.filter_map(|line| serde_json::from_str::<Value>(line).ok())
		.filter_map(|v| {
			v["choices"][0]["delta"]["content"]
				.as_str()
				.map(str::to_owned)
		})
		.collect();
	assert_eq!(content, "<EMAIL_ADDRESS>>");
}
