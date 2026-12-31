//! Actual Buffered provider processing with a separately served response guard.
use std::sync::{Arc, Mutex};

use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

use super::*;
use crate::llm::policy::{
	FailureMode, RejectAuditAction, ResponseGuard, ResponseGuardKind, StreamingResponseGuardPlan,
	Webhook, default_response_scope,
};
use crate::store::LLMResponsePolicies;
use crate::telemetry::log::GuardrailLog;
use crate::telemetry::metrics::GuardrailAction;
use crate::types::agent::{SimpleBackendReference, SimpleBackendReferenceWithPolicies, Target};

fn webhook(server: &MockServer, audit: bool, open: bool) -> ResponseGuard {
	ResponseGuard {
		rejection: Default::default(),
		scope: default_response_scope(),
		kind: ResponseGuardKind::Webhook(Webhook {
			target: SimpleBackendReferenceWithPolicies {
				target: Arc::new(SimpleBackendReference::InlineBackend(Target::Address(
					*server.address(),
				))),
				policies: vec![],
			}
			.into(),
			headers: Default::default(),
			forward_header_matches: vec![],
			failure_mode: if open {
				FailureMode::FailOpen
			} else {
				FailureMode::FailClosed
			},
			action: if audit {
				RejectAuditAction::Audit
			} else {
				RejectAuditAction::Reject
			},
		}),
	}
}
fn local(action: &str) -> ResponseGuard {
	serde_json::from_value(json!({"regex":{"action":action,"rules":[{"builtin":"email"}]},"rejection":{"status":451,"body":"local block"}})).unwrap()
}
fn wire(delta: Value) -> String {
	format!(
		"data: {}\n\ndata: [DONE]\n\n",
		json!({"id":"remote-buffered","model":"test-model","object":"chat.completion.chunk","created":1,"choices":[{"index":0,"delta":delta,"finish_reason":"stop"}]})
	)
}
fn mask(text: &str) -> Value {
	json!({"action":{"body":{"choices":[{"message":{"role":"assistant","content":text}}]},"reason":"remote mask"}})
}
fn actions(log: &GuardrailLog) -> Vec<GuardrailAction> {
	log
		.load_clone()
		.unwrap_or_default()
		.into_iter()
		.map(|entry| entry.action)
		.collect()
}
struct Owner {
	log: GuardrailLog,
	seen: Arc<Mutex<Vec<Vec<GuardrailAction>>>>,
}
impl Drop for Owner {
	fn drop(&mut self) {
		self.seen.lock().unwrap().push(actions(&self.log));
	}
}
async fn run(
	guards: Vec<ResponseGuard>,
	source: String,
	log: GuardrailLog,
	seen: Arc<Mutex<Vec<Vec<GuardrailAction>>>>,
) -> Result<Response, AIError> {
	run_limited(guards, source, log, seen, 4096).await
}
async fn run_limited(
	guards: Vec<ResponseGuard>,
	source: String,
	log: GuardrailLog,
	seen: Arc<Mutex<Vec<Vec<GuardrailAction>>>>,
	limit: usize,
) -> Result<Response, AIError> {
	let provider = AIProvider::OpenAI(openai::Provider {
		model_override: None,
		moderation: None,
	});
	let mut response = ::http::Response::builder()
		.header(::http::header::CONTENT_TYPE, "text/event-stream")
		.body(Body::from(source).with_drop_guard(Owner {
			log: log.clone(),
			seen,
		}))
		.unwrap();
	response
		.extensions_mut()
		.insert(crate::http::BufferLimit::new(limit));
	provider
		.process_streaming(
			crate::test_helpers::policy_client(),
			llm_request_with_tokens(Some(1)),
			LLMResponsePolicies {
				prompt_guard: guards,
				streaming_prompt_guard: StreamingResponseGuardPlan::Buffered {
					deadline: tokio::time::Instant::now() + Duration::from_secs(5),
				},
				..Default::default()
			},
			None,
			LLMLogging {
				guardrails: log,
				..Default::default()
			},
			None,
			response,
		)
		.await
}
async fn mock(server: &MockServer, template: ResponseTemplate) {
	Mock::given(method("POST"))
		.and(path("/response"))
		.respond_with(template)
		.expect(1)
		.mount(server)
		.await;
}

#[tokio::test]
async fn buffered_remote_ordered_mutations_use_current_content_and_preserve_owner() {
	let first = MockServer::start().await;
	let second = MockServer::start().await;
	mock(
		&first,
		ResponseTemplate::new(200).set_body_json(mask("bob@example.net")),
	)
	.await;
	mock(
		&second,
		ResponseTemplate::new(200).set_body_json(json!({"action":{}})),
	)
	.await;
	let log = GuardrailLog::default();
	let seen = Arc::new(Mutex::new(vec![]));
	let mut response = run(
		vec![
			local("mask"),
			webhook(&first, false, false),
			webhook(&second, false, false),
			local("reject"),
		],
		wire(json!({"role":"assistant","content":"alice@example.com"})),
		log.clone(),
		seen.clone(),
	)
	.await
	.unwrap();
	assert_eq!(response.status(), 451);
	assert_eq!(
		actions(&log),
		vec![
			GuardrailAction::Mask,
			GuardrailAction::Mask,
			GuardrailAction::Allow,
			GuardrailAction::Reject
		]
	);
	assert!(seen.lock().unwrap().is_empty());
	let output = response.body_mut().collect().await.unwrap().to_bytes();
	assert_eq!(output.as_ref(), b"local block");
	let first_request = first.received_requests().await.unwrap();
	let second_request = second.received_requests().await.unwrap();
	assert_eq!(
		first_request[0].body_json::<Value>().unwrap()["body"]["choices"][0]["message"]["content"],
		"<EMAIL_ADDRESS>"
	);
	assert_eq!(
		second_request[0].body_json::<Value>().unwrap()["body"]["choices"][0]["message"]["content"],
		"bob@example.net"
	);
	drop(response);
	assert_eq!(*seen.lock().unwrap(), vec![actions(&log)]);
}

#[rstest::rstest]
#[case::pass(false, false)]
#[case::audit_mask(true, false)]
#[case::audit_reject(true, true)]
#[tokio::test]
async fn buffered_remote_readonly_verdicts_preserve_original_wire(
	#[case] audit: bool,
	#[case] reject: bool,
) {
	let server = MockServer::start().await;
	let reply = if reject {
		json!({"action":{"body":"remote block","status_code":451,"reason":"policy"}})
	} else if audit {
		mask("changed")
	} else {
		json!({"action":{}})
	};
	mock(&server, ResponseTemplate::new(200).set_body_json(reply)).await;
	let source = wire(
		json!({"role":"assistant","content":"hello","refusal":"not visible to webhook","reasoning":"private reasoning"}),
	);
	let log = GuardrailLog::default();
	let mut response = run(
		vec![webhook(&server, audit, false)],
		source.clone(),
		log.clone(),
		Arc::new(Mutex::new(vec![])),
	)
	.await
	.unwrap();
	assert_eq!(
		response
			.body_mut()
			.collect()
			.await
			.unwrap()
			.to_bytes()
			.as_ref(),
		source.as_bytes()
	);
	assert_eq!(
		actions(&log),
		vec![if audit {
			GuardrailAction::Audit
		} else {
			GuardrailAction::Allow
		}]
	);
	let request = server.received_requests().await.unwrap()[0]
		.body_json::<Value>()
		.unwrap();
	assert_eq!(
		request["body"]["choices"][0]["message"],
		json!({"role":"assistant","content":"hello"})
	);
}

#[rstest::rstest]
#[case::wrong_count(json!({"action":{"body":{"choices":[]}}}),false)]
#[case::wrong_role(json!({"action":{"body":{"choices":[{"message":{"role":"user","content":"safe"}}]}}}),false)]
#[case::missing_position(mask("new content"), true)]
#[tokio::test]
async fn buffered_remote_invalid_mutation_stops_before_log_and_next_guard(
	#[case] reply: Value,
	#[case] absent: bool,
) {
	let first = MockServer::start().await;
	let next = MockServer::start().await;
	mock(&first, ResponseTemplate::new(200).set_body_json(reply)).await;
	Mock::given(method("POST"))
		.respond_with(ResponseTemplate::new(200).set_body_json(json!({"action":{}})))
		.expect(0)
		.mount(&next)
		.await;
	let delta = if absent {
		json!({"role":"assistant","refusal":"cannot comply"})
	} else {
		json!({"role":"assistant","content":"alice@example.com"})
	};
	let log = GuardrailLog::default();
	let seen = Arc::new(Mutex::new(vec![]));
	assert!(
		run(
			vec![webhook(&first, false, true), webhook(&next, false, false)],
			wire(delta),
			log.clone(),
			seen.clone()
		)
		.await
		.is_err()
	);
	assert!(actions(&log).is_empty());
	assert_eq!(*seen.lock().unwrap(), vec![Vec::<GuardrailAction>::new()]);
}

#[rstest::rstest]
#[case::non_success(503, "unavailable", true)]
#[case::malformed(200, "not json", false)]
#[case::schema(200, "{}", false)]
#[case::duplicate(
	200,
	r#"{"action":{},"action":{"body":"denied","status_code":451}}"#,
	false
)]
#[tokio::test]
async fn buffered_remote_fail_open_is_limited_to_provider_failures(
	#[case] status: u16,
	#[case] payload: &str,
	#[case] allowed: bool,
) {
	let server = MockServer::start().await;
	mock(
		&server,
		ResponseTemplate::new(status).set_body_string(payload),
	)
	.await;
	let log = GuardrailLog::default();
	let source = wire(json!({"role":"assistant","content":"original"}));
	let result = run(
		vec![webhook(&server, false, true)],
		source.clone(),
		log.clone(),
		Arc::new(Mutex::new(vec![])),
	)
	.await;
	if allowed {
		let mut response = result.unwrap();
		assert_eq!(
			response
				.body_mut()
				.collect()
				.await
				.unwrap()
				.to_bytes()
				.as_ref(),
			source.as_bytes()
		);
		assert_eq!(actions(&log), vec![GuardrailAction::FailOpen]);
	} else {
		assert!(result.is_err());
		assert!(actions(&log).is_empty());
	}
}

#[tokio::test]
async fn buffered_remote_reject_short_circuits_without_original_replay() {
	let first = MockServer::start().await;
	let next = MockServer::start().await;
	mock(
		&first,
		ResponseTemplate::new(200).set_body_json(
			json!({"action":{"body":"remote denied","status_code":451,"reason":"remote policy"}}),
		),
	)
	.await;
	Mock::given(method("POST"))
		.respond_with(ResponseTemplate::new(200).set_body_json(mask("irrelevant")))
		.expect(0)
		.mount(&next)
		.await;
	let log = GuardrailLog::default();
	let mut response = run(
		vec![webhook(&first, false, false), webhook(&next, false, false)],
		wire(json!({"role":"assistant","content":"secret"})),
		log.clone(),
		Arc::new(Mutex::new(vec![])),
	)
	.await
	.unwrap();
	assert_eq!(response.status(), 451);
	assert_eq!(
		response
			.body_mut()
			.collect()
			.await
			.unwrap()
			.to_bytes()
			.as_ref(),
		b"remote denied"
	);
	assert_eq!(actions(&log), vec![GuardrailAction::Reject]);
}

#[rstest::rstest]
#[case::absent(json!({"role":"assistant","refusal":"no"}),"")]
#[case::present_empty(json!({"role":"assistant","content":""}),"new")]
#[tokio::test]
async fn buffered_remote_distinguishes_missing_and_present_empty_content(
	#[case] delta: Value,
	#[case] replacement: &str,
) {
	let server = MockServer::start().await;
	mock(
		&server,
		ResponseTemplate::new(200).set_body_json(mask(replacement)),
	)
	.await;
	let absent = delta.get("content").is_none();
	let source = wire(delta);
	let mut response = run(
		vec![webhook(&server, false, false)],
		source.clone(),
		GuardrailLog::default(),
		Arc::new(Mutex::new(vec![])),
	)
	.await
	.unwrap();
	let bytes = response.body_mut().collect().await.unwrap().to_bytes();
	if absent {
		assert_eq!(bytes.as_ref(), source.as_bytes());
	} else {
		assert!(
			std::str::from_utf8(&bytes)
				.unwrap()
				.contains("\"content\":\"new\"")
		);
	}
}

// TLS forwarding reuses the real cloud client's authentication/backend-policy path;
// only its destination is redirected to an isolated HTTP mock service.
async fn cloud_target(server: &MockServer) -> (Value, tokio::task::JoinHandle<()>) {
	use rustls_pki_types::pem::PemObject;
	let certs = rustls_pki_types::CertificateDer::pem_slice_iter(include_bytes!(
		"../../../../../examples/mcp-tls/certs/cert.pem"
	))
	.collect::<Result<Vec<_>, _>>()
	.unwrap();
	let key = rustls_pki_types::PrivateKeyDer::from_pem_slice(include_bytes!(
		"../../../../../examples/mcp-tls/certs/key.pem"
	))
	.unwrap();
	let config = rustls::ServerConfig::builder_with_provider(crate::transport::tls::provider())
		.with_safe_default_protocol_versions()
		.unwrap()
		.with_no_client_auth()
		.with_single_cert(certs, key)
		.unwrap();
	let acceptor = tokio_rustls::TlsAcceptor::from(Arc::new(config));
	let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
	let addr = listener.local_addr().unwrap();
	let upstream = *server.address();
	let task = tokio::spawn(async move {
		while let Ok((socket, _)) = listener.accept().await {
			let acceptor = acceptor.clone();
			tokio::spawn(async move {
				let mut tls = acceptor.accept(socket).await.unwrap();
				let mut plain = tokio::net::TcpStream::connect(upstream).await.unwrap();
				let _ = tokio::io::copy_bidirectional(&mut tls, &mut plain).await;
			});
		}
	});
	(
		json!({"backendTLS":{"insecure":true},"backendAuth":{"key":"test-only"},"transformations":{"request":{"set":{":authority":format!("'{addr}'")}}}}),
		task,
	)
}

#[rstest::rstest]
#[case::bedrock_mask("bedrock", false)]
#[case::bedrock_audit("bedrock", true)]
#[case::armor_reject("armor", false)]
#[case::armor_audit("armor", true)]
#[case::azure_reject("azure", false)]
#[case::azure_audit("azure", true)]
#[tokio::test]
async fn buffered_remote_cloud_guards_use_actual_service_contracts(
	#[case] kind: &str,
	#[case] audit: bool,
) {
	let server = MockServer::start().await;
	let (policies, bridge) = cloud_target(&server).await;
	let reply = match kind {
		"bedrock" => {
			json!({"action":"GUARDRAIL_INTERVENED","outputs":[{"text":"<CLOUD>"}],"assessments":[{"sensitiveInformationPolicy":{"piiEntities":[{"action":"ANONYMIZED"}]}}]})
		},
		"armor" => {
			json!({"sanitizationResult":{"filterMatchState":"MATCH_FOUND","filterResults":{"rai":{"raiFilterResult":{"matchState":"MATCH_FOUND"}}}}})
		},
		"azure" => json!({"categoriesAnalysis":[{"category":"Hate","severity":6}]}),
		_ => unreachable!(),
	};
	Mock::given(method("POST"))
		.respond_with(ResponseTemplate::new(200).set_body_json(reply))
		.expect(1)
		.mount(&server)
		.await;
	let action = if audit { "audit" } else { "reject" };
	let config = match kind {
		"bedrock" => {
			json!({"bedrockGuardrails":{"guardrailIdentifier":"test","guardrailVersion":"1","region":"us-east-1","action":action,"policies":policies}})
		},
		"armor" => {
			json!({"googleModelArmor":{"templateId":"test","projectId":"test","action":action,"policies":policies}})
		},
		"azure" => {
			json!({"azureContentSafety":{"endpoint":"example.invalid","analyzeText":{},"action":action,"policies":policies}})
		},
		_ => unreachable!(),
	};
	let guard: ResponseGuard = serde_json::from_value(config).unwrap();
	let log = GuardrailLog::default();
	let source = wire(json!({"role":"assistant","content":"alice@example.com"}));
	let result = tokio::time::timeout(
		Duration::from_secs(10),
		run(
			vec![guard],
			source.clone(),
			log.clone(),
			Arc::new(Mutex::new(vec![])),
		),
	)
	.await;
	bridge.abort();
	let _ = bridge.await;
	let mut response = result.unwrap().unwrap();
	let bytes = response.body_mut().collect().await.unwrap().to_bytes();
	if audit {
		assert_eq!(bytes.as_ref(), source.as_bytes());
		assert_eq!(actions(&log), vec![GuardrailAction::Audit]);
	} else if kind == "bedrock" {
		assert!(std::str::from_utf8(&bytes).unwrap().contains("<CLOUD>"));
		assert!(!std::str::from_utf8(&bytes).unwrap().contains("alice@"));
		assert_eq!(actions(&log), vec![GuardrailAction::Mask]);
	} else {
		assert!(!response.status().is_success());
		assert!(!std::str::from_utf8(&bytes).unwrap().contains("alice@"));
		assert_eq!(actions(&log), vec![GuardrailAction::Reject]);
	}
	let requests = server.received_requests().await.unwrap();
	let input = requests[0].body_json::<Value>().unwrap();
	let sent = match kind {
		"bedrock" => input["content"][0]["text"]["text"].as_str(),
		"armor" => input["model_response_data"]["text"].as_str(),
		"azure" => input["text"].as_str(),
		_ => None,
	};
	assert_eq!(sent, Some("alice@example.com"));
}

#[rstest::rstest]
#[case::canonical_expansion(false)]
#[case::reply_budget(true)]
#[tokio::test]
async fn buffered_remote_limits_fail_before_next_guard_or_mask_outcome(
	#[case] oversized_reply: bool,
) {
	let server = MockServer::start().await;
	let next = MockServer::start().await;
	// Reply itself fits 1024 in the first case, but canonical JSON plus immutable
	// metadata does not. A later local mask could shrink it and must not hide the error.
	let replacement = if oversized_reply {
		"x".repeat(2048)
	} else {
		"a@b.c ".repeat(145)
	};
	let reply = serde_json::to_vec(&mask(&replacement)).unwrap();
	if !oversized_reply {
		assert!(reply.len() < 1024);
	}
	mock(&server, ResponseTemplate::new(200).set_body_bytes(reply)).await;
	Mock::given(method("POST"))
		.respond_with(ResponseTemplate::new(200).set_body_json(json!({"action":{}})))
		.expect(0)
		.mount(&next)
		.await;
	let log = GuardrailLog::default();
	let result = run_limited(
		vec![
			webhook(&server, false, true),
			local("mask"),
			webhook(&next, false, false),
		],
		wire(json!({"role":"assistant","content":"original"})),
		log.clone(),
		Arc::new(Mutex::new(vec![])),
		1024,
	)
	.await;
	assert!(result.is_err());
	assert!(actions(&log).is_empty());
}

#[rstest::rstest]
#[case::fail_open(true)]
#[case::fail_closed(false)]
#[tokio::test]
async fn buffered_remote_backend_timeout_is_distinct_from_absolute_deadline(#[case] open: bool) {
	let server = MockServer::start().await;
	mock(
		&server,
		ResponseTemplate::new(200)
			.set_delay(Duration::from_millis(500))
			.set_body_json(json!({"action":{}})),
	)
	.await;
	let guard:ResponseGuard=serde_json::from_value(json!({"webhook":{"target":{"host":server.address().to_string(),"policies":{"http":{"requestTimeout":"50ms"}}},"failureMode":if open {"failOpen"}else{"failClosed"}}})).unwrap();
	let source = wire(json!({"role":"assistant","content":"original"}));
	let log = GuardrailLog::default();
	let result = run(
		vec![guard],
		source.clone(),
		log.clone(),
		Arc::new(Mutex::new(vec![])),
	)
	.await;
	if open {
		let mut response = result.unwrap();
		assert_eq!(
			response
				.body_mut()
				.collect()
				.await
				.unwrap()
				.to_bytes()
				.as_ref(),
			source.as_bytes()
		);
		assert_eq!(actions(&log), vec![GuardrailAction::FailOpen]);
	} else {
		assert!(result.is_err());
		assert!(actions(&log).is_empty());
	}
}

#[rstest::rstest]
#[case::fail_open(true)]
#[case::fail_closed(false)]
#[tokio::test]
async fn buffered_remote_body_deadline_after_headers_obeys_service_failure_mode(
	#[case] open: bool,
) {
	use std::convert::Infallible;

	use futures_util::StreamExt as _;
	let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
	let addr = listener.local_addr().unwrap();
	let (started, waiting) = tokio::sync::oneshot::channel();
	let started = Arc::new(Mutex::new(Some(started)));
	let server = tokio::spawn(async move {
		let (socket, _) = listener.accept().await.unwrap();
		let service =
			hyper::service::service_fn(move |request: hyper::Request<hyper::body::Incoming>| {
				let started = started.lock().unwrap().take().unwrap();
				async move {
					request.into_body().collect().await.unwrap();
					let frames = futures_util::stream::once(async {
						Ok::<_, Infallible>(http_body::Frame::data(Bytes::from_static(b"{\"action\":")))
					})
					.chain(futures_util::stream::once(async move {
						// The server already supplied HTTP200 and the first JSON fragment. The
						// actual remote response body is now stalled, not the response headers.
						let _ = started.send(());
						std::future::pending::<Result<http_body::Frame<Bytes>, Infallible>>().await
					}));
					Ok::<_, Infallible>(
						::http::Response::builder()
							.header(::http::header::CONTENT_TYPE, "application/json")
							.body(http_body_util::StreamBody::new(frames))
							.unwrap(),
					)
				}
			});
		let _ = hyper::server::conn::http1::Builder::new()
			.serve_connection(hyper_util::rt::TokioIo::new(socket), service)
			.await;
	});
	let guard:ResponseGuard=serde_json::from_value(json!({"webhook":{"target":{"host":addr.to_string(),"policies":{"http":{"requestTimeout":"250ms"}}},"failureMode":if open {"failOpen"}else{"failClosed"}}})).unwrap();
	let source = wire(json!({"role":"assistant","content":"original"}));
	let log = GuardrailLog::default();
	let seen = Arc::new(Mutex::new(vec![]));
	let check=tokio::time::timeout(Duration::from_secs(2),async {
  let result=run(vec![guard],source.clone(),log.clone(),seen.clone());tokio::pin!(result);
  tokio::select! {ready=waiting=>ready.unwrap(),_=&mut result=>panic!("guard ended before remote response body was stalled")};
  result.await
 }).await;
	server.abort();
	let _ = server.await;
	let result = check
		.expect("per-hop body deadline must finish before the outer five-second Buffered deadline");
	if open {
		let mut response = result.unwrap();
		assert_eq!(
			response
				.body_mut()
				.collect()
				.await
				.unwrap()
				.to_bytes()
				.as_ref(),
			source.as_bytes()
		);
		assert_eq!(actions(&log), vec![GuardrailAction::FailOpen]);
		assert!(seen.lock().unwrap().is_empty());
		drop(response);
		assert_eq!(*seen.lock().unwrap(), vec![vec![GuardrailAction::FailOpen]]);
	} else {
		assert!(result.is_err());
		assert!(actions(&log).is_empty());
		assert_eq!(*seen.lock().unwrap(), vec![Vec::<GuardrailAction>::new()]);
	}
}

#[rstest::rstest]
#[case::csam_reject("csam", false, Some(GuardrailAction::Reject))]
#[case::csam_audit("csam", true, Some(GuardrailAction::Audit))]
#[case::csam_negative("csam_negative", false, Some(GuardrailAction::Allow))]
#[case::positive_skipped_peer("positive_skipped", false, Some(GuardrailAction::Reject))]
#[case::positive_skipped_peer_audit("positive_skipped", true, Some(GuardrailAction::Audit))]
#[case::negative_skipped_peer("negative_skipped", false, None)]
#[case::aggregate_match_empty("aggregate_empty", false, None)]
#[case::failure_empty("failure_empty", false, None)]
#[case::azure_blocklist_reject("azure_blocklist", false, Some(GuardrailAction::Reject))]
#[case::azure_blocklist_audit("azure_blocklist", true, Some(GuardrailAction::Audit))]
#[case::azure_empty("azure_empty", false, None)]
#[case::azure_missing_requested("azure_missing", false, None)]
#[case::azure_complete_requested("azure_complete", false, Some(GuardrailAction::Allow))]
#[tokio::test]
async fn buffered_remote_cloud_partial_results_cannot_become_false_allow(
	#[case] fixture: &str,
	#[case] audit: bool,
	#[case] expected: Option<GuardrailAction>,
) {
	let server = MockServer::start().await;
	let (policies, bridge) = cloud_target(&server).await;
	let reply = match fixture {
		"csam" | "csam_negative" => {
			let state = if fixture == "csam" {
				"MATCH_FOUND"
			} else {
				"NO_MATCH_FOUND"
			};
			json!({"sanitizationResult":{"filterMatchState":state,"invocationResult":"SUCCESS","filterResults":{"csam":{"csamFilterFilterResult":{"matchState":state,"executionState":"EXECUTION_SUCCESS"}}}}})
		},
		"positive_skipped" | "negative_skipped" => {
			let state = if fixture == "positive_skipped" {
				"MATCH_FOUND"
			} else {
				"NO_MATCH_FOUND"
			};
			json!({"sanitizationResult":{"filterMatchState":state,"invocationResult":"PARTIAL","filterResults":{"rai":{"raiFilterResult":{"executionState":"EXECUTION_SUCCESS","matchState":state}},"pi_and_jailbreak":{"piAndJailbreakFilterResult":{"executionState":"EXECUTION_SKIPPED","messageItems":[{"messageType":"WARNING","message":"skipped"}]}}}}})
		},
		"aggregate_empty" => {
			json!({"sanitizationResult":{"filterMatchState":"MATCH_FOUND","invocationResult":"SUCCESS","filterResults":{}}})
		},
		"failure_empty" => {
			json!({"sanitizationResult":{"filterMatchState":"NO_MATCH_FOUND","invocationResult":"FAILURE","filterResults":{}}})
		},
		"azure_blocklist" => {
			json!({"blocklistsMatch":[{"blocklistName":"test","blocklistItemId":"1","blocklistItemText":"blocked"}]})
		},
		"azure_empty" => json!({"categoriesAnalysis":[]}),
		"azure_missing" => json!({"categoriesAnalysis":[{"category":"Hate","severity":0}]}),
		"azure_complete" => {
			json!({"categoriesAnalysis":[{"category":"Hate","severity":0},{"category":"Violence","severity":0}]})
		},
		_ => unreachable!(),
	};
	Mock::given(method("POST"))
		.respond_with(ResponseTemplate::new(200).set_body_json(reply))
		.expect(1)
		.mount(&server)
		.await;
	let action = if audit { "audit" } else { "reject" };
	let config = if fixture.starts_with("azure") {
		json!({"azureContentSafety":{"endpoint":"example.invalid","failureMode":"failOpen","action":action,"analyzeText":{"categoryThresholds":{"hate":2,"violence":2},"blocklistNames":["test"],"haltOnBlocklistHit":true},"policies":policies}})
	} else {
		json!({"googleModelArmor":{"templateId":"test","projectId":"test","failureMode":"failOpen","action":action,"policies":policies}})
	};
	let guard: ResponseGuard = serde_json::from_value(config).unwrap();
	let source = wire(json!({"role":"assistant","content":"original"}));
	let log = GuardrailLog::default();
	let result = tokio::time::timeout(
		Duration::from_secs(10),
		run(
			vec![guard],
			source.clone(),
			log.clone(),
			Arc::new(Mutex::new(vec![])),
		),
	)
	.await;
	bridge.abort();
	let _ = bridge.await;
	let result = result.expect("local cloud fixture must terminate");
	if let Some(expected) = expected {
		let mut response = result.unwrap();
		let bytes = response.body_mut().collect().await.unwrap().to_bytes();
		assert_eq!(actions(&log), vec![expected]);
		if expected == GuardrailAction::Reject {
			assert!(!response.status().is_success());
			assert!(!String::from_utf8_lossy(&bytes).contains("original"));
		} else {
			assert!(response.status().is_success());
			assert_eq!(bytes.as_ref(), source.as_bytes());
		}
	} else {
		assert!(result.is_err(), "indeterminate result must not fail open");
		assert!(actions(&log).is_empty());
	}
	let requests = server.received_requests().await.unwrap();
	assert_eq!(requests.len(), 1);
	if fixture.starts_with("azure") {
		assert_eq!(
			requests[0].body_json::<Value>().unwrap()["categories"],
			json!(["Hate", "Violence"])
		);
	}
}

#[tokio::test]
async fn buffered_remote_cancel_during_later_call_retains_only_validated_prefix() {
	use crate::telemetry::metrics::{GuardrailLabels, GuardrailPhase};
	let first = MockServer::start().await;
	let second = MockServer::start().await;
	mock(
		&first,
		ResponseTemplate::new(200).set_body_json(mask("<FIRST>")),
	)
	.await;
	let (started, waiting) = tokio::sync::oneshot::channel();
	let started = Arc::new(Mutex::new(Some(started)));
	Mock::given(method("POST"))
		.respond_with(move |_: &wiremock::Request| {
			let _ = started.lock().unwrap().take().unwrap().send(());
			ResponseTemplate::new(200)
				.set_delay(Duration::from_secs(60))
				.set_body_json(mask("never applied"))
		})
		.expect(1)
		.mount(&second)
		.await;
	let log = GuardrailLog::default();
	let seen = Arc::new(Mutex::new(vec![]));
	let client = crate::test_helpers::policy_client();
	let response = ::http::Response::builder()
		.header(::http::header::CONTENT_TYPE, "text/event-stream")
		.body(
			Body::from(wire(json!({"role":"assistant","content":"secret"}))).with_drop_guard(Owner {
				log: log.clone(),
				seen: seen.clone(),
			}),
		)
		.unwrap();
	let provider = AIProvider::OpenAI(openai::Provider {
		model_override: None,
		moderation: None,
	});
	let mut pending = Box::pin(provider.process_streaming(
		client.clone(),
		llm_request_with_tokens(Some(1)),
		LLMResponsePolicies {
			prompt_guard: vec![
				webhook(&first, false, false),
				webhook(&second, false, false),
			],
			streaming_prompt_guard: StreamingResponseGuardPlan::Buffered {
				deadline: tokio::time::Instant::now() + Duration::from_secs(10),
			},
			..Default::default()
		},
		None,
		LLMLogging {
			guardrails: log.clone(),
			..Default::default()
		},
		None,
		response,
	));
	tokio::time::timeout(Duration::from_secs(5),async {tokio::select! {_=waiting=>{},_=&mut pending=>panic!("second guard must still be awaiting its remote verdict")}}).await.unwrap();
	assert_eq!(actions(&log), vec![GuardrailAction::Mask]);
	assert!(seen.lock().unwrap().is_empty());
	drop(pending);
	assert_eq!(*seen.lock().unwrap(), vec![vec![GuardrailAction::Mask]]);
	for action in [
		GuardrailAction::Mask,
		GuardrailAction::Allow,
		GuardrailAction::Reject,
		GuardrailAction::Audit,
		GuardrailAction::FailOpen,
	] {
		assert_eq!(
			client
				.inputs
				.metrics
				.guardrail_checks
				.get_or_create(&GuardrailLabels {
					phase: GuardrailPhase::Response,
					action
				})
				.get(),
			u64::from(action == GuardrailAction::Mask)
		);
	}
}

#[tokio::test]
async fn buffered_remote_positional_choices_replay_noncontiguous_original_indices() {
	let server = MockServer::start().await;
	mock(&server,ResponseTemplate::new(200).set_body_json(json!({"action":{"body":{"choices":[{"message":{"role":"assistant","content":"two"}},{"message":{"role":"assistant","content":"nine"}}]}}}))).await;
	let mut source = String::from(": before\n\n");
	for choices in [
		json!([{"index":9,"delta":{"role":"assistant","content":"alice@"},"finish_reason":null}]),
		json!([{"index":2,"delta":{"role":"assistant","content":"bob@example.net"},"finish_reason":"stop"},{"index":9,"delta":{"content":"example.com"},"finish_reason":"stop"}]),
	] {
		source.push_str(&format!("data: {}\n\n",json!({"id":"choices","model":"test-model","object":"chat.completion.chunk","created":1,"choices":choices})));
	}
	source.push_str("data: [DONE]\n\n");
	let mut response = run(
		vec![webhook(&server, false, false)],
		source,
		GuardrailLog::default(),
		Arc::new(Mutex::new(vec![])),
	)
	.await
	.unwrap();
	let bytes = response.body_mut().collect().await.unwrap().to_bytes();
	let text = std::str::from_utf8(&bytes).unwrap();
	assert!(text.starts_with(": before\n\n"));
	let mut fields = std::collections::BTreeMap::<u64, String>::new();
	let mut positions = vec![];
	for payload in text
		.lines()
		.filter_map(|line| line.strip_prefix("data: "))
		.filter(|line| *line != "[DONE]")
	{
		let event: Value = serde_json::from_str(payload).unwrap();
		let choices = event["choices"].as_array().unwrap();
		positions.push(
			choices
				.iter()
				.map(|choice| choice["index"].as_u64().unwrap())
				.collect::<Vec<_>>(),
		);
		for choice in choices {
			if let Some(content) = choice["delta"]["content"].as_str() {
				fields
					.entry(choice["index"].as_u64().unwrap())
					.or_default()
					.push_str(content);
			}
		}
	}
	assert_eq!(positions, vec![vec![9], vec![2, 9]]);
	assert_eq!(
		fields,
		std::collections::BTreeMap::from([(2, "two".into()), (9, "nine".into())])
	);
	assert!(!text.contains("alice@"));
	assert!(!text.contains("example.com"));
	assert!(!text.contains("bob@"));
	let input = server.received_requests().await.unwrap()[0]
		.body_json::<Value>()
		.unwrap();
	assert_eq!(
		input["body"]["choices"],
		json!([{"message":{"role":"assistant","content":"bob@example.net"}},{"message":{"role":"assistant","content":"alice@example.com"}}])
	);
}
