use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use ::http::StatusCode;

use super::*;
use crate::llm::policy::{ResponseGuard, StreamingResponseGuardPlan};
use crate::proxy::httpproxy::PolicyClient;
use crate::store::LLMResponsePolicies;
use crate::telemetry::log::GuardrailLog;
use crate::telemetry::metrics::{GuardrailAction, GuardrailLabels, GuardrailPhase};

struct ObserveDrop {
	count: Arc<AtomicUsize>,
	guard_log: GuardrailLog,
	observed: Arc<Mutex<Vec<Vec<GuardrailAction>>>>,
}
impl Drop for ObserveDrop {
	fn drop(&mut self) {
		self.count.fetch_add(1, Ordering::Relaxed);
		self.observed.lock().unwrap().push(
			self
				.guard_log
				.load_clone()
				.unwrap_or_default()
				.into_iter()
				.map(|entry| entry.action)
				.collect(),
		);
	}
}

fn guard(action: &str) -> ResponseGuard {
	serde_json::from_value(json!({
		"regex":{"action":action,"rules":[{"builtin":"email"}]},
		"rejection":{"status":451,"body":"blocked by buffered guard"}
	}))
	.unwrap()
}

fn checks(client: &PolicyClient, action: GuardrailAction) -> u64 {
	client
		.inputs
		.metrics
		.guardrail_checks
		.get_or_create(&GuardrailLabels {
			phase: GuardrailPhase::Response,
			action,
		})
		.get()
}

fn response(body: Body) -> Response {
	::http::Response::builder()
		.header(::http::header::CONTENT_TYPE, "text/event-stream")
		.body(body)
		.unwrap()
}

fn wire() -> String {
	let mut wire = String::new();
	for content in ["alice@", "example.com"] {
		wire.push_str(&format!(
			"data: {}\n\n",
			json!({
				"id":"chat-owner","model":"test-model","object":"chat.completion.chunk","created":1,
				"choices":[{"index":0,"delta":{"content":content},"finish_reason":null}]
			})
		));
	}
	wire.push_str(&format!(
		"data: {}\n\ndata: [DONE]\n\n",
		json!({
			"id":"chat-owner","model":"test-model","object":"chat.completion.chunk","created":1,
			"choices":[{"index":0,"delta":{},"finish_reason":"stop"}],
			"usage":{"prompt_tokens":5,"completion_tokens":7,"total_tokens":12}
		})
	));
	wire
}

#[rstest::rstest]
#[case::mask("mask", GuardrailAction::Mask)]
#[case::reject("reject", GuardrailAction::Reject)]
#[tokio::test]
async fn buffered_owner_survives_verdict_and_logs_exactly_one_guard_result(
	#[case] action: &str,
	#[case] expected: GuardrailAction,
) {
	let client = crate::test_helpers::policy_client();
	let guard_log = GuardrailLog::default();
	let usage_log = AsyncLog::default();
	let drops = Arc::new(AtomicUsize::new(0));
	let observed = Arc::new(Mutex::new(Vec::new()));
	let body = Body::from(wire()).with_drop_guard(ObserveDrop {
		count: drops.clone(),
		guard_log: guard_log.clone(),
		observed: observed.clone(),
	});
	let provider = AIProvider::OpenAI(openai::Provider {
		model_override: None,
		moderation: None,
	});
	let mut result = provider
		.process_streaming(
			client.clone(),
			llm_request_with_tokens(Some(5)),
			LLMResponsePolicies {
				prompt_guard: vec![guard(action)],
				streaming_prompt_guard: StreamingResponseGuardPlan::Buffered {
					deadline: tokio::time::Instant::now() + Duration::from_secs(5),
				},
				..Default::default()
			},
			None,
			LLMLogging {
				response: usage_log.clone(),
				guardrails: guard_log.clone(),
				content: agent_llm::LogContentFields {
					completion: true,
					..Default::default()
				},
			},
			None,
			response(body),
		)
		.await
		.unwrap();
	assert_eq!(
		result.status(),
		if action == "mask" {
			StatusCode::OK
		} else {
			StatusCode::UNAVAILABLE_FOR_LEGAL_REASONS
		}
	);
	assert_eq!(
		drops.load(Ordering::Relaxed),
		0,
		"body owner must survive content replacement"
	);
	assert_eq!(checks(&client, expected), 1);
	assert_eq!(checks(&client, GuardrailAction::Allow), 0);
	let entries = guard_log.load_clone().unwrap();
	assert_eq!(entries.len(), 1);
	assert_eq!(entries[0].action, expected);
	// Provider usage may already have been reported by the translator's usage event.
	// This is provider accounting, independent from the sanitized/rejected client output.
	assert_eq!(
		usage_log.load_clone().unwrap().response.output_tokens,
		Some(7)
	);
	let bytes = result.body_mut().collect().await.unwrap().to_bytes();
	assert!(!String::from_utf8_lossy(&bytes).contains("alice@"));
	assert!(!String::from_utf8_lossy(&bytes).contains("example.com"));
	assert_eq!(
		drops.load(Ordering::Relaxed),
		0,
		"reading EOF must not consume the borrowed owner"
	);
	drop(result);
	assert_eq!(drops.load(Ordering::Relaxed), 1);
	assert_eq!(*observed.lock().unwrap(), vec![vec![expected]]);
	assert_eq!(
		checks(&client, expected),
		1,
		"replay drop must not rerun or double-count the guard"
	);
	assert_eq!(guard_log.load_clone().unwrap().len(), 1);
}

#[rstest::rstest]
#[case::plan_deadline(false)]
#[case::earlier_body_deadline(true)]
#[tokio::test]
async fn buffered_expired_deadline_is_typed_and_does_not_record_allow(#[case] earlier_body: bool) {
	let client = crate::test_helpers::policy_client();
	let guard_log = GuardrailLog::default();
	let mut body = Body::from(wire());
	let now = tokio::time::Instant::now();
	if earlier_body {
		body.set_deadline(now - Duration::from_secs(1));
	}
	let result = AIProvider::OpenAI(openai::Provider {
		model_override: None,
		moderation: None,
	})
	.process_streaming(
		client.clone(),
		llm_request_with_tokens(Some(5)),
		LLMResponsePolicies {
			prompt_guard: vec![guard("mask")],
			streaming_prompt_guard: StreamingResponseGuardPlan::Buffered {
				deadline: if earlier_body {
					now + Duration::from_secs(5)
				} else {
					now - Duration::from_secs(1)
				},
			},
			..Default::default()
		},
		None,
		LLMLogging {
			guardrails: guard_log.clone(),
			..Default::default()
		},
		None,
		response(body),
	)
	.await;
	let AIError::ResponseDecoding(error) =
		result.expect_err("expired request must not return a response")
	else {
		panic!("expected typed buffered deadline error");
	};
	assert!(
		std::error::Error::source(&error)
			.is_some_and(|source| source.is::<policy::BufferedGuardDeadlineExceeded>())
	);
	assert_eq!(checks(&client, GuardrailAction::Allow), 0);
	assert_eq!(checks(&client, GuardrailAction::Mask), 0);
	assert!(guard_log.load_clone().unwrap_or_default().is_empty());
}

#[rstest::rstest]
#[case::source_error(false)]
#[case::late_data(true)]
#[tokio::test]
async fn buffered_chat_trailers_do_not_hide_a_failed_transport_tail(#[case] late_data: bool) {
	let client = crate::test_helpers::policy_client();
	let guard_log = GuardrailLog::default();
	let drops = Arc::new(AtomicUsize::new(0));
	let observed = Arc::new(Mutex::new(Vec::new()));
	let tail = if late_data {
		Ok(http_body::Frame::data(Bytes::from_static(
			b"late original content",
		)))
	} else {
		Err(std::io::Error::other("source failed after trailers"))
	};
	let body = Body::new(crate::http::RawBody::new(http_body_util::StreamBody::new(
		futures_util::stream::iter([
			Ok(http_body::Frame::data(Bytes::from(wire()))),
			Ok(http_body::Frame::trailers(::http::HeaderMap::new())),
			tail,
		]),
	)))
	.with_drop_guard(ObserveDrop {
		count: drops.clone(),
		guard_log: guard_log.clone(),
		observed: observed.clone(),
	});
	let result = AIProvider::OpenAI(openai::Provider {
		model_override: None,
		moderation: None,
	})
	.process_streaming(
		client.clone(),
		llm_request_with_tokens(Some(5)),
		LLMResponsePolicies {
			prompt_guard: vec![guard("mask")],
			streaming_prompt_guard: StreamingResponseGuardPlan::Buffered {
				deadline: tokio::time::Instant::now() + Duration::from_secs(5),
			},
			..Default::default()
		},
		None,
		LLMLogging {
			guardrails: guard_log.clone(),
			..Default::default()
		},
		None,
		response(body),
	)
	.await;
	assert!(
		result.is_err(),
		"no response headers or replay before the real transport completion"
	);
	assert_eq!(drops.load(Ordering::Relaxed), 1);
	assert_eq!(
		*observed.lock().unwrap(),
		vec![Vec::<GuardrailAction>::new()]
	);
	assert_eq!(checks(&client, GuardrailAction::Allow), 0);
	assert_eq!(checks(&client, GuardrailAction::Mask), 0);
}
