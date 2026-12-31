//! Buffered native tool protection is verified through real local provider/client HTTP.
use agentgateway::llm::custom;

use super::llm_buffered_chat_tools::chat;
use super::llm_buffered_responses::{event, request, response};
use super::llm_streaming_ssn::provider;
use crate::common::prelude::*;

fn policy(action: &str) -> Value {
	json!({"scope":["toolInput"],"regex":{"action":action,"rules":[{"builtin":"email"}]},"rejection":{"status":451,"body":"native tool blocked"}})
}
pub(super) fn native(kind: &str, incomplete: bool) -> (Vec<bytes::Bytes>, bytes::Bytes) {
	let (field, prefix, value) = if kind == "function_call" {
		(
			"arguments",
			"response.function_call_arguments",
			r#"{"email":"alice\u0040example.com","n":18446744073709551617}"#,
		)
	} else {
		(
			"input",
			"response.custom_tool_call_input",
			"alice@example.com",
		)
	};
	let tool = json!({"type":kind,"id":"tool-http","call_id":"call-http","name":"lookup","status":"completed",field:value});
	let mut initial = response("", None);
	initial["output"] = json!([]);
	initial["status"] = json!("in_progress");
	let mut added = tool.clone();
	added["status"] = json!("in_progress");
	added[field] = json!("");
	let before = vec![
		event(json!({"type":"response.created","sequence_number":1,"response":initial})),
		event(
			json!({"type":"response.output_item.added","sequence_number":2,"output_index":0,"item":added}),
		),
		event(
			json!({"type":format!("{prefix}.delta"),"sequence_number":3,"output_index":0,"item_id":"tool-http","delta":value}),
		),
		event(
			json!({"type":format!("{prefix}.done"),"sequence_number":4,"output_index":0,"item_id":"tool-http",field:value}),
		),
		event(
			json!({"type":"response.output_item.done","sequence_number":5,"output_index":0,"item":tool}),
		),
	];
	let mut terminal = response(
		"",
		if incomplete {
			Some("max_output_tokens")
		} else {
			None
		},
	);
	terminal["output"] = json!([tool]);
	(
		before,
		event(
			json!({"type":if incomplete{"response.incomplete"}else{"response.completed"},"sequence_number":6,"response":terminal}),
		),
	)
}
async fn gateway(
	addr: std::net::SocketAddr,
	format: custom::ProviderFormat,
	guards: Value,
	http2: bool,
	timeout: Option<&str>,
) -> (TestBind, MemoryClient) {
	let mut bind = setup_proxy_test("{}")
		.unwrap()
		.with_bind(simple_bind())
		.with_raw_backend(custom_llm_backend(
			"buffered-native-tools",
			SimpleBackendReference::InlineBackend(Target::Address(addr)),
			vec![format],
		))
		.with_route(basic_named_route("/buffered-native-tools".into()));
	let mut config = json!({"ai":{"routes":{"/v1/responses":"responses"},"promptGuard":{"streaming":"Buffered","response":guards}}});
	if let Some(timeout) = timeout {
		config["timeout"] = json!({"requestTimeout":timeout});
	}
	bind.attach_route_policy(config).await;
	let io = if http2 {
		bind.serve_http2(BIND_KEY)
	} else {
		bind.serve_http(BIND_KEY)
	};
	(bind, io)
}
pub(super) fn events(bytes: &[u8]) -> Vec<Value> {
	std::str::from_utf8(bytes)
		.unwrap()
		.lines()
		.filter_map(|line| line.strip_prefix("data: "))
		.filter_map(|data| serde_json::from_str(data).ok())
		.collect()
}

#[rstest::rstest]
#[case::function_mask_h1("function_call", "mask", false, false)]
#[case::function_mask_h2("function_call", "mask", true, false)]
#[case::function_reject_h1("function_call", "reject", false, false)]
#[case::function_reject_h2("function_call", "reject", true, false)]
#[case::custom_mask_h1("custom_tool_call", "mask", false, false)]
#[case::custom_mask_h2("custom_tool_call", "mask", true, false)]
#[case::custom_reject_h1("custom_tool_call", "reject", false, false)]
#[case::custom_reject_h2("custom_tool_call", "reject", true, false)]
#[case::function_audit("function_call", "audit", false, false)]
#[case::incomplete_mask("function_call", "mask", false, true)]
#[tokio::test]
async fn buffered_responses_tools_http_native_withholds_headers_and_sanitizes_all_copies(
	#[case] kind: &str,
	#[case] action: &str,
	#[case] http2: bool,
	#[case] incomplete: bool,
) {
	let (before, after) = native(kind, incomplete);
	let original = bytes::Bytes::from([before.concat(), after.to_vec()].concat());
	let (addr, release, started, server) = provider(before, after).await;
	let (_bind, io) = gateway(
		addr,
		custom::ProviderFormat::Responses,
		json!([policy(action)]),
		http2,
		Some("10s"),
	)
	.await;
	let result=tokio::time::timeout(Duration::from_secs(15),async {
        let pending=RequestBuilder::new(Method::POST,"http://lo/v1/responses").body(request()).send(io);tokio::pin!(pending);
        tokio::select!{ready=started=>ready.unwrap(),_=&mut pending=>panic!("tool done must not release Buffered headers")}
        assert!(tokio::time::timeout(Duration::from_millis(40),&mut pending).await.is_err());release.send(()).unwrap();
        let response=pending.await.unwrap();assert_eq!(response.version(),if http2{::http::Version::HTTP_2}else{::http::Version::HTTP_11});
        let status=response.status();let bytes=read_body_raw(response.into_body()).await;(status,bytes)
    }).await;
	server.abort();
	let _ = server.await;
	let (status, bytes) = result.unwrap();
	if action == "reject" {
		assert_eq!(status, 451);
		assert_eq!(bytes.as_ref(), b"native tool blocked");
		return;
	}
	assert_eq!(status, 200);
	if action == "audit" {
		assert_eq!(bytes, original);
		return;
	}
	assert!(!String::from_utf8_lossy(&bytes).contains("alice"));
	let field = if kind == "function_call" {
		"arguments"
	} else {
		"input"
	};
	let expected = if kind == "function_call" {
		r#"{"email":"<EMAIL_ADDRESS>","n":18446744073709551617}"#
	} else {
		"<EMAIL_ADDRESS>"
	};
	let values = events(&bytes);
	let mut append = String::new();
	for value in &values {
		if value["type"] == "response.output_item.added" {
			append.push_str(value["item"][field].as_str().unwrap());
		}
		if value["type"].as_str().unwrap().ends_with(".delta") {
			append.push_str(value["delta"].as_str().unwrap());
		}
		if value["type"] == "response.output_item.done" {
			assert_eq!(value["item"][field], expected);
		}
		if value.get(field).is_some() {
			assert_eq!(value[field], expected);
		}
	}
	assert_eq!(append, expected);
	let terminal = values.last().unwrap();
	assert_eq!(terminal["response"]["output"][0][field], expected);
	assert_eq!(
		terminal["response"]["status"],
		if incomplete {
			"incomplete"
		} else {
			"completed"
		}
	);
}

#[rstest::rstest]
#[case::mask("mask")]
#[case::reject("reject")]
#[tokio::test]
async fn buffered_responses_tools_http_chat_conversion_uses_real_responses_copies(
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
	let (addr, release, started, server) = provider(before, after).await;
	let (_bind, io) = gateway(
		addr,
		custom::ProviderFormat::Completions,
		json!([policy(action)]),
		false,
		Some("10s"),
	)
	.await;
	let result=tokio::time::timeout(Duration::from_secs(15),async {
        let pending=RequestBuilder::new(Method::POST,"http://lo/v1/responses").body(request()).send(io);tokio::pin!(pending);
        tokio::select!{ready=started=>ready.unwrap(),_=&mut pending=>panic!("conversion released a partial tool")}
        assert!(tokio::time::timeout(Duration::from_millis(40),&mut pending).await.is_err());release.send(()).unwrap();let response=pending.await.unwrap();(response.status(),read_body_raw(response.into_body()).await)
    }).await;
	server.abort();
	let _ = server.await;
	let (status, bytes) = result.unwrap();
	if action == "reject" {
		assert_eq!(status, 451);
		assert_eq!(bytes.as_ref(), b"native tool blocked");
		return;
	}
	assert_eq!(status, 200);
	assert!(String::from_utf8_lossy(&bytes).contains("event: event"));
	assert!(!String::from_utf8_lossy(&bytes).contains("alice"));
	let values = events(&bytes);
	let terminal = values.last().unwrap();
	// The real Responses writer opens an empty assistant message before tools and
	// assigns a native call ID. Check that ID across this stream, not across calls.
	let added: Vec<_> = values
		.iter()
		.filter(|value| {
			value["type"] == "response.output_item.added" && value["item"]["type"] == "function_call"
		})
		.collect();
	assert_eq!(added.len(), 1);
	let call_id = added[0]["item"]["call_id"].as_str().unwrap();
	let item_id = added[0]["item"]["id"].as_str().unwrap();
	let output_index = added[0]["output_index"].as_u64().unwrap();
	assert!(!call_id.is_empty());
	let output = terminal["response"]["output"].as_array().unwrap();
	let tools: Vec<_> = output
		.iter()
		.filter(|item| item["type"] == "function_call")
		.collect();
	assert_eq!(tools.len(), 1);
	let tool = tools[0];
	assert_eq!(tool["call_id"], call_id);
	assert_eq!(tool["id"], item_id);
	assert_eq!(tool["name"], "lookup");
	let expected = r#"{"email":"<EMAIL_ADDRESS>"}"#;
	assert_eq!(tool["arguments"], expected);
	let messages: Vec<_> = output
		.iter()
		.filter(|item| item["type"] == "message")
		.collect();
	assert_eq!(messages.len(), 1);
	assert_eq!(messages[0]["role"], "assistant");
	assert_eq!(messages[0]["content"], json!([]));
	assert_eq!(messages[0]["status"], "completed");
	let message_id = messages[0]["id"].as_str().unwrap();
	assert!(
		values
			.iter()
			.any(|value| value["type"] == "response.output_item.added"
				&& value["item"]["id"] == message_id
				&& value["item"]["content"] == json!([]))
	);
	let mut append = added[0]["item"]["arguments"].as_str().unwrap().to_owned();
	let mut scalar_done = 0;
	let mut item_done = 0;
	for value in &values {
		if value["type"] == "response.function_call_arguments.delta"
			|| value["type"] == "response.function_call_arguments.done"
		{
			assert_eq!(value["item_id"], item_id);
			assert_eq!(value["output_index"], output_index);
			if value["type"] == "response.function_call_arguments.delta" {
				append.push_str(value["delta"].as_str().unwrap());
			} else {
				assert_eq!(value["arguments"], expected);
				scalar_done += 1;
			}
		}
		if value["type"] == "response.output_item.done" && value["item"]["type"] == "function_call" {
			assert_eq!(value["output_index"], output_index);
			assert_eq!(value["item"], *tool);
			item_done += 1;
		}
	}
	assert_eq!((scalar_done, item_done), (1, 1));
	assert_eq!(append, expected);
}

#[tokio::test]
async fn buffered_responses_tools_http_missing_deadline_is_rejected_before_provider() {
	let mock = MockServer::start().await;
	Mock::given(wiremock::matchers::method("POST"))
		.respond_with(ResponseTemplate::new(200))
		.expect(0)
		.mount(&mock)
		.await;
	let (_bind, io) = gateway(
		*mock.address(),
		custom::ProviderFormat::Responses,
		json!([policy("mask")]),
		false,
		None,
	)
	.await;
	let response = RequestBuilder::new(Method::POST, "http://lo/v1/responses")
		.body(request())
		.send(io)
		.await
		.unwrap();
	assert_eq!(response.status(), 400);
	assert!(String::from_utf8_lossy(&read_body_raw(response.into_body()).await).contains("timeout"));
	assert!(mock.received_requests().await.unwrap().is_empty());
}

#[tokio::test]
async fn buffered_responses_tools_http_absolute_deadline_never_releases_completed_call_prefix() {
	let (before, after) = native("function_call", false);
	let (addr, _release, _started, server) = provider(before, after).await;
	let (_bind, io) = gateway(
		addr,
		custom::ProviderFormat::Responses,
		json!([policy("mask")]),
		false,
		Some("300ms"),
	)
	.await;
	let result = tokio::time::timeout(
		Duration::from_secs(5),
		RequestBuilder::new(Method::POST, "http://lo/v1/responses")
			.body(request())
			.send(io),
	)
	.await;
	server.abort();
	let _ = server.await;
	let response = result.unwrap().unwrap();
	assert_eq!(response.status(), 504);
	let bytes = read_body_raw(response.into_body()).await;
	assert!(!String::from_utf8_lossy(&bytes).contains("alice"));
	assert!(!String::from_utf8_lossy(&bytes).contains("response.completed"));
}
#[tokio::test]
async fn buffered_responses_tools_http_rejection_cel_has_original_request_and_native_context() {
	let (before, after) = native("function_call", false);
	let mock = MockServer::start().await;
	Mock::given(wiremock::matchers::method("POST"))
		.respond_with(ResponseTemplate::new(200).set_body_raw(
			[before.concat(), after.to_vec()].concat(),
			"text/event-stream",
		))
		.expect(1)
		.mount(&mock)
		.await;
	let mut guard = policy("reject");
	guard["rejection"] = json!({"status":451,"bodyExpression":"request.headers['x-tenant'] + ':' + llm.requestModel + ':' + llm.responseModel + ':' + guardrails[0].guard"});
	let (_bind, io) = gateway(
		*mock.address(),
		custom::ProviderFormat::Responses,
		json!([guard]),
		false,
		Some("10s"),
	)
	.await;
	let response = RequestBuilder::new(Method::POST, "http://lo/v1/responses")
		.header("x-tenant", "tenant")
		.body(request())
		.send(io)
		.await
		.unwrap();
	assert_eq!(response.status(), 451);
	assert_eq!(
		read_body_raw(response.into_body()).await.as_ref(),
		b"tenant:replaceme:replaceme:regex"
	);
}
