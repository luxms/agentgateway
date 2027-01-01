//! Verified native streaming is compared with the independently authored Buffered fixtures.
use std::sync::{Arc, Mutex};

use agent_llm::types::responses;
use futures_util::StreamExt;
use tokio::sync::oneshot;

use super::buffered_responses_tests::{
	B, actions, chunks, events, item, oracle, output_events, rule, terminal, wire,
};
use super::*;
use crate::llm::policy::{ResponseGuard, StreamingResponseGuardPlan, VerifiedBuiltinSequence};
use crate::proxy::httpproxy::PolicyClient;
use crate::store::LLMResponsePolicies;
use crate::telemetry::log::GuardrailLog;
use crate::telemetry::metrics::GuardrailAction;

#[derive(Clone, Default)]
pub(super) struct ErrorEvents(
	pub(super) Arc<Mutex<Vec<&'static str>>>,
	pub(super) Arc<Mutex<Vec<String>>>,
);
struct ErrorWitness(ErrorEvents);
impl agent_http::BodyObserver for ErrorWitness {
	fn on_error(&mut self, error: &crate::http::Error) {
		self.0.0.lock().unwrap().push("error");
		self.0.1.lock().unwrap().push(error.to_string());
	}
	fn on_frame(&mut self, frame: &http_body::Frame<Bytes>) {
		if frame
			.data_ref()
			.is_some_and(|data| String::from_utf8_lossy(data).contains("response_inspection_failed"))
		{
			self.0.0.lock().unwrap().push("error_frame");
		}
	}
}
impl Drop for ErrorWitness {
	fn drop(&mut self) {
		self.0.0.lock().unwrap().push("drop");
	}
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
fn input(parts: Vec<Bytes>) -> crate::http::RawBody {
	crate::http::RawBody::from_stream(futures_util::stream::iter(
		parts.into_iter().map(Ok::<_, std::io::Error>),
	))
}
async fn run(
	client: &PolicyClient,
	guards: Vec<ResponseGuard>,
	source: crate::http::RawBody,
	limit: usize,
	log: GuardrailLog,
	seen: Arc<Mutex<Vec<Vec<GuardrailAction>>>>,
) -> Response {
	let capability = VerifiedBuiltinSequence::from_guards(&guards).unwrap();
	run_with_mode(
		client,
		guards,
		source,
		limit,
		log,
		seen,
		(
			StreamingResponseGuardPlan::VerifiedResponsesBuiltinSequence(capability),
			InputFormat::Responses,
		),
	)
	.await
	.unwrap()
}
pub(super) async fn run_with_mode(
	client: &PolicyClient,
	guards: Vec<ResponseGuard>,
	source: crate::http::RawBody,
	limit: usize,
	log: GuardrailLog,
	seen: Arc<Mutex<Vec<Vec<GuardrailAction>>>>,
	mode: (StreamingResponseGuardPlan, InputFormat),
) -> Result<Response, AIError> {
	let errors = ErrorEvents::default();
	let body = Body::new(source)
		.with_observer(ErrorWitness(errors.clone()))
		.with_drop_guard(Owner {
			log: log.clone(),
			seen,
		});
	let mut response = ::http::Response::builder()
		.header(::http::header::CONTENT_TYPE, "text/event-stream")
		.body(body)
		.unwrap();
	response
		.extensions_mut()
		.insert(crate::http::BufferLimit::new(limit));
	let mut request = llm_request_with_tokens(Some(2));
	request.input_format = mode.1;
	custom_provider(custom::ProviderFormat::Responses)
		.process_streaming(
			client.clone(),
			request,
			LLMResponsePolicies {
				prompt_guard: guards,
				streaming_prompt_guard: mode.0,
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
		.map(|mut response| {
			response.extensions_mut().insert(errors);
			response
		})
}
fn canonical(output: &Bytes) -> Value {
	let parsed = output_events(output);
	let terminal = parsed.last().expect("native terminal is required");
	assert!(
		matches!(
			terminal["type"].as_str(),
			Some("response.completed" | "response.incomplete")
		),
		"{parsed:?}"
	);
	let response: responses::Response = serde_json::from_value(terminal["response"].clone()).unwrap();
	serde_json::to_value(response).unwrap()
}
fn only_text<'a>(value: &'a Value, kind: &str) -> &'a str {
	match kind {
		"refusal" => value["content"][0]["refusal"].as_str().unwrap(),
		"reasoning_summary_text" => value["summary"][0]["text"].as_str().unwrap(),
		_ => value["content"][0]["text"].as_str().unwrap(),
	}
}
fn assert_single_copies(bytes: &Bytes, kind: &str, expected: &str, emits: bool) {
	let mut appended = String::new();
	for event in output_events(bytes) {
		let event_type = event["type"].as_str().unwrap();
		if event_type == format!("response.{kind}.delta") {
			appended.push_str(event["delta"].as_str().unwrap());
		} else if event_type == "response.output_item.added" {
			appended.push_str(only_text(&event["item"], kind));
		} else if event_type == format!("response.{kind}.done") {
			assert_eq!(
				event[if kind == "refusal" { "refusal" } else { "text" }],
				expected
			);
		} else if event_type == "response.content_part.done"
			|| event_type == "response.reasoning_summary_part.done"
		{
			assert_eq!(
				event["part"][if kind == "refusal" { "refusal" } else { "text" }],
				expected
			);
		} else if event_type == "response.output_item.done" {
			assert_eq!(only_text(&event["item"], kind), expected);
		}
	}
	if emits {
		assert_eq!(
			appended, expected,
			"added prefix plus deltas must emit transformed text exactly once"
		);
	}
}
pub(super) fn assert_error(output: &Bytes) {
	let parsed = output_events(output);
	assert!(
		parsed.iter().any(|v| v["type"] == "error"),
		"native error missing: {parsed:?}"
	);
	assert!(
		!parsed
			.iter()
			.any(|v| v["type"] == "response.completed" || v["type"] == "response.incomplete")
	);
	assert!(!String::from_utf8_lossy(output).contains("[DONE]"));
}
async fn drain(body: &mut Body, bytes: &mut Vec<u8>) -> bool {
	while let Some(frame) = body.frame().await {
		match frame {
			Ok(frame) => {
				if let Ok(data) = frame.into_data() {
					bytes.extend_from_slice(&data);
				}
			},
			Err(_) => {
				assert!(body.frame().await.is_none());
				return true;
			},
		}
	}
	false
}
async fn output(
	client: &PolicyClient,
	guards: Vec<ResponseGuard>,
	parts: Vec<Bytes>,
	limit: usize,
) -> (Bytes, Vec<GuardrailAction>) {
	let log = GuardrailLog::default();
	let seen = Arc::new(Mutex::new(vec![]));
	let response = run(
		client,
		guards,
		input(parts),
		limit,
		log.clone(),
		seen.clone(),
	)
	.await;
	assert_eq!(response.status(), 200);
	let errors = response.extensions().get::<ErrorEvents>().unwrap().clone();
	let mut body = response.into_body();
	let mut bytes = Vec::new();
	let failed = drain(&mut body, &mut bytes).await;
	let bytes = Bytes::from(bytes);
	assert!(
		!failed,
		"admitted native inspection errors must reach the client as SSE then normal EOF"
	);
	let semantic_failure = output_events(&bytes)
		.iter()
		.any(|v| v["code"] == "response_inspection_failed");
	drop(body);
	assert_eq!(
		*errors.0.lock().unwrap(),
		if semantic_failure {
			vec!["error", "error_frame", "drop"]
		} else {
			vec!["drop"]
		}
	);
	let observed = actions(&log);
	assert_eq!(
		seen.lock().unwrap().as_slice(),
		std::slice::from_ref(&observed)
	);
	(bytes, observed)
}

#[tokio::test]
async fn incremental_responses_all_fields_detectors_and_actions_match_complete_oracle() {
	let client = crate::test_helpers::policy_client();
	for kind in [
		"output_text",
		"refusal",
		"reasoning_text",
		"reasoning_summary_text",
	] {
		for (builtin, secret) in [
			("email", "alice@example.com"),
			("ssn", "123-45-6789"),
			("caSin", "123-456-789"),
			("creditCard", "4111-1111-1111-1111"),
			("phoneNumber", "212-555-0100"),
		] {
			for action in ["mask", "reject", "audit"] {
				let (source, complete) = events(kind, secret, secret.len() / 2, "deltas", false);
				let guards = vec![rule(action, builtin)];
				let (expected, expected_actions, reject) = oracle(&guards, complete).await;
				let (actual, observed) =
					output(&client, guards, chunks(&wire(&source, "typed"), true), B).await;
				assert_eq!(observed, expected_actions, "{kind}/{builtin}/{action}");
				if reject.is_some() {
					assert_error(&actual);
				} else {
					assert_eq!(canonical(&actual), expected, "{kind}/{builtin}/{action}");
					assert_single_copies(&actual, kind, only_text(&expected["output"][0], kind), true);
				}
				if action != "audit" {
					assert!(!String::from_utf8_lossy(&actual).contains(&secret[..secret.len() / 2]));
					assert!(
						!String::from_utf8_lossy(&actual).contains(secret),
						"unprotected copy: {kind}/{builtin}/{action}"
					);
				}
			}
		}
	}
}

#[tokio::test]
async fn incremental_responses_added_final_only_and_incomplete_copies_apply_rules_once() {
	let client = crate::test_helpers::policy_client();
	for kind in [
		"output_text",
		"refusal",
		"reasoning_text",
		"reasoning_summary_text",
	] {
		for mode in ["added", "final_only", "deltas"] {
			for incomplete in [false, true] {
				let (source, complete) = events(kind, "123456789@example.com", 9, mode, incomplete);
				for rules in [["ssn", "email"], ["email", "ssn"]] {
					let guards = rules
						.iter()
						.map(|name| rule("mask", name))
						.chain([rule("audit", "email")])
						.collect::<Vec<_>>();
					let (expected, expected_actions, _) = oracle(&guards, complete.clone()).await;
					let reference_log = GuardrailLog::default();
					let reference = super::buffered_responses_tests::run(
						&client,
						guards.clone(),
						vec![wire(&source, "generic")],
						B,
						reference_log.clone(),
						Arc::new(Mutex::new(vec![])),
					)
					.await
					.unwrap();
					let reference_bytes = reference.into_body().collect().await.unwrap().to_bytes();
					assert_eq!(canonical(&reference_bytes), expected);
					assert_eq!(actions(&reference_log), expected_actions);
					let (actual, observed) = output(&client, guards, vec![wire(&source, "generic")], B).await;
					assert_eq!(canonical(&actual), expected);
					assert_eq!(observed, expected_actions);
					assert!(!String::from_utf8_lossy(&actual).contains("123456789"));
				}
			}
		}
	}
}

#[tokio::test]
async fn incremental_responses_semantic_and_transport_cuts_preserve_native_output() {
	let client = crate::test_helpers::policy_client();
	let text = "Привет alice@example.com>世界";
	let guards = vec![rule("mask", "email")];
	let (_, complete) = events("output_text", text, 0, "deltas", false);
	let (expected, expected_actions, _) = oracle(&guards, complete).await;
	for cut in text.char_indices().map(|(i, _)| i).chain([text.len()]) {
		let (source, _) = events("output_text", text, cut, "deltas", false);
		let (actual, observed) = output(&client, guards.clone(), vec![wire(&source, "")], B).await;
		assert_eq!(canonical(&actual), expected);
		assert_eq!(observed, expected_actions);
	}
	let (source, _) = events("output_text", text, "Привет alice@".len(), "deltas", false);
	let bytes = wire(&source, "typed");
	for at in 0..=bytes.len() {
		let (actual, observed) = output(
			&client,
			guards.clone(),
			vec![bytes.slice(..at), bytes.slice(at..)],
			B,
		)
		.await;
		assert_eq!(canonical(&actual), expected);
		assert_eq!(observed, expected_actions);
	}
}

#[tokio::test]
async fn incremental_responses_late_snapshot_suffix_is_fresh_input_equal_copies_are_not() {
	let client = crate::test_helpers::policy_client();
	for kind in [
		"output_text",
		"refusal",
		"reasoning_text",
		"reasoning_summary_text",
	] {
		let (mut source, _) = events(kind, "alice@example.com", 6, "deltas", false);
		// Keep only prefix delta. The final response supplies the unseen suffix;
		// intermediate done copies are removed rather than made contradictory.
		source.drain(3..source.len() - 1);
		for event in &mut source {
			event.as_object_mut().unwrap().remove("sequence_number");
		}
		let guards = vec![rule("mask", "email"), rule("audit", "email")];
		let (expected, expected_actions, _) =
			oracle(&guards, source.last().unwrap()["response"].clone()).await;
		let (actual, observed) = output(&client, guards, chunks(&wire(&source, ""), true), B).await;
		assert_eq!(canonical(&actual), expected);
		assert_eq!(observed, expected_actions);
		assert!(!String::from_utf8_lossy(&actual).contains("alice@"));
	}
}

pub(super) fn tail_wire(events: &[Value]) -> Bytes {
	let bytes = wire(events, "typed");
	bytes.slice(wire(&[], "typed").len()..)
}
pub(super) fn gated(before: Bytes, after: Bytes) -> (crate::http::RawBody, oneshot::Sender<()>) {
	let (send, receive) = oneshot::channel();
	let stream = futures_util::stream::iter([Ok::<_, std::io::Error>(before)]).chain(
		futures_util::stream::once(async move {
			receive.await.unwrap();
			Ok(after)
		}),
	);
	(crate::http::RawBody::from_stream(stream), send)
}
pub(super) async fn read_until(body: &mut Body, needle: &str, bytes: &mut Vec<u8>) {
	tokio::time::timeout(Duration::from_secs(5), async {
		while !String::from_utf8_lossy(bytes).contains(needle) {
			bytes.extend_from_slice(
				&body
					.frame()
					.await
					.expect("stream must progress")
					.unwrap()
					.into_data()
					.unwrap(),
			);
		}
	})
	.await
	.expect("safe transformed content must arrive before provider completion");
}

#[tokio::test]
async fn incremental_responses_progressive_mask_and_late_annotation_failure_preserve_prefix_evidence()
 {
	let client = crate::test_helpers::policy_client();
	for late_annotation in [false, true] {
		let (mut source, _) = events("output_text", "alice@example.com>", 18, "deltas", false);
		if late_annotation {
			let annotation = json!({"type":"url_citation","url":"https://example.invalid/","title":"citation","start_index":0,"end_index":5});
			for event in &mut source {
				if let Some(part) = event.get_mut("part") {
					part["annotations"] = json!([annotation.clone()]);
				}
				if let Some(item) = event.get_mut("item")
					&& item["status"] == "completed"
				{
					item["content"][0]["annotations"] = json!([annotation.clone()]);
				}
				if let Some(response) = event.get_mut("response")
					&& response["status"] == "completed"
				{
					response["output"][0]["content"][0]["annotations"] = json!([annotation.clone()]);
				}
			}
		}
		let (source_body, release) = gated(wire(&source[..4], "typed"), tail_wire(&source[4..]));
		let log = GuardrailLog::default();
		let seen = Arc::new(Mutex::new(vec![]));
		let response = run(
			&client,
			vec![rule("mask", "email"), rule("audit", "email")],
			source_body,
			B,
			log.clone(),
			seen.clone(),
		)
		.await;
		let errors = response.extensions().get::<ErrorEvents>().unwrap().clone();
		let mut body = response.into_body();
		let mut bytes = Vec::new();
		read_until(&mut body, "<EMAIL_ADDRESS>", &mut bytes).await;
		assert!(!String::from_utf8_lossy(&bytes).contains("alice@"));
		assert!(seen.lock().unwrap().is_empty());
		release.send(()).unwrap();
		let failed = drain(&mut body, &mut bytes).await;
		assert!(
			!failed,
			"native semantic errors must be delivered without resetting the HTTP body"
		);
		drop(body);
		assert_eq!(
			*errors.0.lock().unwrap(),
			if late_annotation {
				vec!["error", "error_frame", "drop"]
			} else {
				vec!["drop"]
			}
		);
		let bytes = Bytes::from(bytes);
		if late_annotation {
			assert_error(&bytes);
			assert!(!String::from_utf8_lossy(&bytes).contains("url_citation"));
			assert_eq!(actions(&log), [GuardrailAction::Mask]);
		} else {
			assert_eq!(
				canonical(&bytes)["output"][0]["content"][0]["text"],
				"<EMAIL_ADDRESS>>"
			);
			assert_eq!(
				actions(&log),
				[GuardrailAction::Mask, GuardrailAction::Allow]
			);
		}
		assert_eq!(*seen.lock().unwrap(), [actions(&log)]);
	}
}

#[tokio::test]
async fn incremental_responses_cancellation_keeps_only_prepared_mask_and_owner_order() {
	let client = crate::test_helpers::policy_client();
	let (source, _) = events("output_text", "alice@example.com>", 18, "deltas", false);
	let (source_body, release) = gated(wire(&source[..4], "typed"), tail_wire(&source[4..]));
	let log = GuardrailLog::default();
	let seen = Arc::new(Mutex::new(vec![]));
	let response = run(
		&client,
		vec![rule("mask", "email"), rule("audit", "phoneNumber")],
		source_body,
		B,
		log.clone(),
		seen.clone(),
	)
	.await;
	let mut body = response.into_body();
	let mut bytes = Vec::new();
	read_until(&mut body, "<EMAIL_ADDRESS>", &mut bytes).await;
	drop(body);
	assert!(release.send(()).is_err());
	assert_eq!(actions(&log), [GuardrailAction::Mask]);
	assert_eq!(*seen.lock().unwrap(), [vec![GuardrailAction::Mask]]);
}

#[tokio::test]
async fn incremental_responses_known_immutable_mask_uses_configured_rejection() {
	let client = crate::test_helpers::policy_client();
	for kind in ["output_text", "reasoning_text", "reasoning_summary_text"] {
		let (mut source, _) = events(
			kind,
			"alice@example.com",
			6,
			if kind == "output_text" {
				"added"
			} else {
				"deltas"
			},
			false,
		);
		for event in &mut source {
			if kind == "output_text" {
				let annotations = json!([{"type":"url_citation","start_index":0,"end_index":5,"url":"https://example.invalid/","title":"source"}]);
				if let Some(item) = event.get_mut("item") {
					item["content"][0]["annotations"] = annotations.clone();
				}
				if let Some(part) = event.get_mut("part") {
					part["annotations"] = annotations.clone();
				}
				if event["type"] == "response.completed" {
					event["response"]["output"][0]["content"][0]["annotations"] = annotations;
				}
			} else {
				if let Some(item) = event.get_mut("item") {
					item["encrypted_content"] = json!("opaque");
				}
				if event["type"] == "response.completed" {
					event["response"]["output"][0]["encrypted_content"] = json!("opaque");
				}
			}
		}
		let bytes = wire(&source, "typed");
		let (audit, audit_actions) = output(
			&client,
			vec![rule("audit", "email")],
			vec![bytes.clone()],
			B,
		)
		.await;
		assert_eq!(audit, bytes);
		assert_eq!(audit_actions, [GuardrailAction::Audit]);
		let (masked, observed) = output(
			&client,
			vec![rule("mask", "email"), rule("audit", "email")],
			chunks(&bytes, true),
			B,
		)
		.await;
		assert_error(&masked);
		assert!(String::from_utf8_lossy(&masked).contains("native blocked"));
		assert!(!String::from_utf8_lossy(&masked).contains("alice@"));
		assert_eq!(observed, [GuardrailAction::Reject]);
	}
}

#[tokio::test]
async fn incremental_responses_configured_reject_precedes_earlier_observed_hit_in_final_only_field()
{
	let client = crate::test_helpers::policy_client();
	for earlier_exists in [false, true] {
		let (mut source, _) = events("output_text", "alice@example.com>", 6, "deltas", false);
		let mut final_only = item(
			"refusal",
			if earlier_exists {
				"123-45-6789"
			} else {
				"safe"
			},
		);
		final_only["id"] = json!("item1");
		source.last_mut().unwrap()["response"]["output"]
			.as_array_mut()
			.unwrap()
			.push(final_only);
		let mut earlier = rule("reject", "ssn");
		earlier.rejection =
			serde_json::from_value(json!({"status":451,"body":"earlier configured guard"})).unwrap();
		let guards = vec![earlier, rule("reject", "email"), rule("audit", "email")];
		let (_, expected_actions, _) =
			oracle(&guards, source.last().unwrap()["response"].clone()).await;
		let (actual, observed) =
			output(&client, guards, chunks(&wire(&source, "typed"), true), B).await;
		assert_error(&actual);
		assert_eq!(observed, expected_actions);
		let text = String::from_utf8_lossy(&actual);
		assert!(text.contains(if earlier_exists {
			"earlier configured guard"
		} else {
			"native blocked"
		}));
		assert!(!text.contains("alice@"));
		assert!(!text.contains("123-45-6789"));
	}
}

#[tokio::test]
async fn incremental_responses_interleaved_native_channels_do_not_join_unrelated_halves() {
	let client = crate::test_helpers::policy_client();
	for matching in [false, true] {
		let a_text = if matching {
			"alice@example.com"
		} else {
			"alice@"
		};
		let mut b = item(
			"reasoning_summary_text",
			if matching { "harmless" } else { "example.com" },
		);
		b["id"] = json!("item1");
		let complete = terminal(vec![item("output_text", a_text), b.clone()], false);
		let mut empty_a = item("output_text", "");
		empty_a["status"] = json!("in_progress");
		let mut empty_b = item("reasoning_summary_text", "");
		empty_b["id"] = json!("item1");
		empty_b["status"] = json!("in_progress");
		let (base, _) = events("output_text", "", 0, "final_only", false);
		let mut source = vec![
			base[0].clone(),
			json!({"type":"response.output_item.added","output_index":1,"item":empty_b}),
			json!({"type":"response.output_item.added","output_index":0,"item":empty_a}),
			json!({"type":"response.output_text.delta","output_index":0,"content_index":0,"item_id":"item0","delta":"alice@"}),
			json!({"type":"response.reasoning_summary_text.delta","output_index":1,"summary_index":0,"item_id":"item1","delta":if matching {"harmless"}else{"example.com"}}),
		];
		if matching {
			source.push(json!({"type":"response.output_text.delta","output_index":0,"content_index":0,"item_id":"item0","delta":"example.com"}));
		}
		source.push(json!({"type":"response.completed","response":complete}));
		for event in &mut source {
			event.as_object_mut().unwrap().remove("sequence_number");
		}
		let guards = vec![rule("mask", "email"), rule("audit", "email")];
		let (expected, expected_actions, _) = oracle(&guards, complete).await;
		let (actual, observed) =
			output(&client, guards, chunks(&wire(&source, "generic"), true), B).await;
		assert_eq!(canonical(&actual), expected);
		assert_eq!(observed, expected_actions);
	}
}

#[tokio::test]
async fn incremental_responses_invalid_lifecycle_has_no_success_outcomes() {
	let client = crate::test_helpers::policy_client();
	for case in 0..6 {
		let (mut source, _) = events("output_text", "unresolved", 3, "deltas", false);
		match case {
			0 => {
				source.pop();
			},
			1 => source.last_mut().unwrap()["response"]["output"] = json!([]),
			2 => source.last_mut().unwrap()["response"]["output"][0]["id"] = json!("wrong"),
			3 => {
				source.last_mut().unwrap()["response"]["output"][0]["content"][0]["text"] =
					json!("contradiction")
			},
			4 => source[2]["logprobs"] = json!([{"token":"private@example.com","logprob":-1}]),
			5 => {
				source.push(json!({"type":"response.output_text.delta","output_index":0,"content_index":0,"item_id":"item0","delta":"late"}));
			},
			_ => {},
		}
		let (actual, observed) = output(
			&client,
			vec![rule("audit", "email")],
			chunks(&wire(&source, "typed"), true),
			B,
		)
		.await;
		assert_error(&actual);
		assert!(observed.is_empty(), "case {case}: {observed:?}");
		assert!(!String::from_utf8_lossy(&actual).contains("private@example.com"));
	}
}

#[tokio::test]
async fn incremental_responses_runtime_rejects_stale_capability_and_wrong_client_format() {
	let client = crate::test_helpers::policy_client();
	let original = vec![rule("mask", "email"), rule("audit", "ssn")];
	let capability = VerifiedBuiltinSequence::from_guards(&original).unwrap();
	for case in 0..3 {
		let mut guards = original.clone();
		let format = if case == 2 {
			InputFormat::Completions
		} else {
			InputFormat::Responses
		};
		if case == 0 {
			guards.reverse();
		}
		if case == 1 {
			guards[0] = rule("reject", "email");
		}
		let log = GuardrailLog::default();
		let seen = Arc::new(Mutex::new(vec![]));
		let (source, _) = events("output_text", "alice@example.com", 6, "deltas", false);
		let result = run_with_mode(
			&client,
			guards,
			input(vec![wire(&source, "")]),
			B,
			log.clone(),
			seen.clone(),
			(
				StreamingResponseGuardPlan::VerifiedResponsesBuiltinSequence(capability.clone()),
				format,
			),
		)
		.await;
		assert!(matches!(result, Err(AIError::UnsupportedConversion(_))));
		assert!(actions(&log).is_empty());
		assert_eq!(*seen.lock().unwrap(), [Vec::<GuardrailAction>::new()]);
	}
}

#[tokio::test]
async fn incremental_responses_disabled_and_unguarded_native_passthrough_remain_exact() {
	let client = crate::test_helpers::policy_client();
	for guarded in [false, true] {
		// This deliberately unsupported protected event still belongs to ordinary
		// passthrough; Disabled must not silently run the native inspection ledger.
		let source=Bytes::from_static(b"event: future.provider.event\ndata: {\"type\":\"future.provider.event\",\"text\":\"alice@example.com\"}\n\n");
		let log = GuardrailLog::default();
		let seen = Arc::new(Mutex::new(vec![]));
		let response = run_with_mode(
			&client,
			if guarded {
				vec![rule("mask", "email")]
			} else {
				vec![]
			},
			input(vec![source.clone()]),
			B,
			log.clone(),
			seen.clone(),
			(StreamingResponseGuardPlan::Disabled, InputFormat::Responses),
		)
		.await
		.unwrap();
		assert_eq!(
			response.into_body().collect().await.unwrap().to_bytes(),
			source
		);
		assert!(actions(&log).is_empty());
		assert_eq!(*seen.lock().unwrap(), [Vec::<GuardrailAction>::new()]);
	}
}

#[tokio::test]
async fn incremental_responses_released_snapshot_descriptors_do_not_accumulate_for_lifetime() {
	let client = crate::test_helpers::policy_client();
	let (mut source, complete) = events("output_text", "safe>", 2, "deltas", false);
	let end = source.pop().unwrap();
	let mut progress = complete.clone();
	progress["status"] = json!("in_progress");
	for _ in 0..300 {
		source.push(json!({"type":"response.in_progress","response":progress}));
	}
	source.push(end);
	for event in &mut source {
		event.as_object_mut().unwrap().remove("sequence_number");
	}
	let bytes = wire(&source, "");
	assert!(bytes.len() > 8192 * 10);
	let (actual, observed) = output(
		&client,
		vec![rule("audit", "email")],
		vec![bytes.clone()],
		8192,
	)
	.await;
	assert_eq!(actual, bytes);
	assert_eq!(observed, [GuardrailAction::Allow]);
}

#[tokio::test]
async fn incremental_responses_terminal_native_schema_and_sequence_overflow_cannot_fake_success() {
	let client = crate::test_helpers::policy_client();
	let (mut source, _) = events("output_text", "safe>", 2, "deltas", false);
	source.last_mut().unwrap()["response"]["usage"]["input_tokens"] = json!("invalid token count");
	let (actual, observed) = output(
		&client,
		vec![rule("audit", "email")],
		vec![wire(&source, "")],
		B,
	)
	.await;
	assert_error(&actual);
	assert!(observed.is_empty());
	let (mut source, _) = events("output_text", "safe>", 2, "deltas", false);
	for event in &mut source {
		event.as_object_mut().unwrap().remove("sequence_number");
	}
	source.truncate(1);
	source[0]["sequence_number"] = json!(u64::MAX);
	source.push(json!({"type":"unsupported.provider.event"}));
	let log = GuardrailLog::default();
	let seen = Arc::new(Mutex::new(vec![]));
	let response = run(
		&client,
		vec![rule("audit", "email")],
		input(vec![wire(&source, "")]),
		B,
		log.clone(),
		seen.clone(),
	)
	.await;
	let mut body = response.into_body();
	let mut bytes = Vec::new();
	assert!(
		drain(&mut body, &mut bytes).await,
		"overflow must preserve a transport failure"
	);
	assert!(!output_events(&Bytes::from(bytes)).iter().any(|v| matches!(
		v["type"].as_str(),
		Some("error" | "response.completed" | "response.incomplete")
	)));
	drop(body);
	assert!(actions(&log).is_empty());
	assert_eq!(*seen.lock().unwrap(), [Vec::<GuardrailAction>::new()]);
}

#[tokio::test]
async fn incremental_responses_prior_mask_cannot_settle_before_late_immutable_item() {
	let client = crate::test_helpers::policy_client();
	let (mut source, first) = events("output_text", "123-45-6789>", 4, "deltas", false);
	source.pop();
	let (mut second, second_complete) =
		events("output_text", "alice@example.com>", 6, "deltas", false);
	for event in &mut second {
		if event.get("output_index").is_some() {
			event["output_index"] = json!(1);
		}
		if event.get("item_id").is_some() {
			event["item_id"] = json!("item1");
		}
		if let Some(item) = event.get_mut("item") {
			item["id"] = json!("item1");
		}
	}
	source.extend_from_slice(&second[1..second.len() - 1]);
	for event in &mut source {
		event.as_object_mut().unwrap().remove("sequence_number");
	}
	let mut second_item = second_complete["output"][0].clone();
	second_item["id"] = json!("item1");
	let mut encrypted = item("reasoning_text", "123-45-6789");
	encrypted["id"] = json!("item2");
	encrypted["encrypted_content"] = json!("opaque-final");
	let complete = terminal(
		vec![first["output"][0].clone(), second_item, encrypted],
		false,
	);
	let terminal_event = json!({"type":"response.completed","response":complete});
	let mut later = rule("reject", "email");
	later.rejection =
		serde_json::from_value(json!({"status":451,"body":"later email guard"})).unwrap();
	let guards = vec![rule("mask", "ssn"), later];
	let (_, expected_actions, rejected) = oracle(&guards, complete).await;
	assert_eq!(rejected, Some(451));
	assert_eq!(expected_actions, [GuardrailAction::Reject]);
	let (body, release) = gated(wire(&source, "typed"), tail_wire(&[terminal_event]));
	let log = GuardrailLog::default();
	let seen = Arc::new(Mutex::new(vec![]));
	let response = run(&client, guards, body, B, log.clone(), seen.clone()).await;
	let mut body = response.into_body();
	let mut bytes = Vec::new();
	read_until(&mut body, "<SSN>", &mut bytes).await;
	assert!(
		tokio::time::timeout(Duration::from_millis(50), drain(&mut body, &mut bytes))
			.await
			.is_err(),
		"later rejection cannot settle while preceding Mask may still reject immutable text"
	);
	assert!(
		!output_events(&Bytes::copy_from_slice(&bytes))
			.iter()
			.any(|v| v["type"] == "error")
	);
	release.send(()).unwrap();
	assert!(!drain(&mut body, &mut bytes).await);
	drop(body);
	let bytes = Bytes::from(bytes);
	assert_error(&bytes);
	let error = output_events(&bytes)
		.into_iter()
		.find(|v| v["type"] == "error")
		.unwrap();
	assert_eq!(error["message"], "native blocked");
	assert_eq!(actions(&log), expected_actions);
	assert_eq!(*seen.lock().unwrap(), [expected_actions]);
}

#[tokio::test]
async fn incremental_responses_unadmittable_metadata_budget_has_only_pre_frame_failure() {
	let client = crate::test_helpers::policy_client();
	let (source, _) = events("output_text", "unresolved", 3, "deltas", false);
	let log = GuardrailLog::default();
	let seen = Arc::new(Mutex::new(vec![]));
	let response = run(
		&client,
		vec![rule("audit", "email")],
		input(vec![wire(&source, "typed")]),
		128,
		log.clone(),
		seen.clone(),
	)
	.await;
	let mut body = response.into_body();
	let error = body
		.frame()
		.await
		.expect("factory budget failure must be observable")
		.expect_err("no native engine was admitted, so no event or original bytes may be emitted");
	assert!(error.to_string().contains("metadata budget exceeded"));
	assert!(body.frame().await.is_none());
	drop(body);
	assert!(actions(&log).is_empty());
	assert_eq!(*seen.lock().unwrap(), [Vec::<GuardrailAction>::new()]);
}

#[tokio::test]
async fn incremental_responses_late_annotation_event_and_encrypted_reasoning_check_prepared_mutations()
 {
	let client = crate::test_helpers::policy_client();
	for kind in ["output_text", "reasoning_text", "reasoning_summary_text"] {
		for matching in [false, true] {
			let text = if matching {
				"alice@example.com>"
			} else {
				"ordinary prose>"
			};
			let (mut source, _) = events(kind, text, text.len(), "deltas", false);
			for event in &mut source {
				event.as_object_mut().unwrap().remove("sequence_number");
			}
			let late = if kind == "output_text" {
				let annotation = json!({"type":"url_citation","start_index":0,"end_index":5,"url":"https://example.invalid/","title":"late annotation"});
				for event in &mut source[4..] {
					if let Some(part) = event.get_mut("part") {
						part["annotations"] = json!([annotation.clone()]);
					}
					if let Some(item) = event.get_mut("item") {
						item["content"][0]["annotations"] = json!([annotation.clone()]);
					}
					if event["type"] == "response.completed" {
						event["response"]["output"][0]["content"][0]["annotations"] =
							json!([annotation.clone()]);
					}
				}
				json!({"type":"response.output_text.annotation.added","output_index":0,"content_index":0,"item_id":"item0","annotation_index":0,"annotation":annotation})
			} else {
				let mut snapshot = item(kind, text);
				snapshot["status"] = json!("in_progress");
				snapshot["encrypted_content"] = json!("late-opaque-progress");
				let mut progress = terminal(vec![snapshot], false);
				progress["status"] = json!("in_progress");
				for event in &mut source[4..] {
					if let Some(item) = event.get_mut("item") {
						item["encrypted_content"] = json!("late-opaque-item");
					}
					if event["type"] == "response.completed" {
						event["response"]["output"][0]["encrypted_content"] = json!("late-opaque-final");
					}
				}
				json!({"type":"response.in_progress","response":progress})
			};
			source.insert(4, late);
			let expected = wire(&source, "typed");
			let (source_body, release) = gated(wire(&source[..4], "typed"), tail_wire(&source[4..]));
			let log = GuardrailLog::default();
			let seen = Arc::new(Mutex::new(vec![]));
			let response = run(
				&client,
				vec![rule("mask", "email")],
				source_body,
				B,
				log.clone(),
				seen.clone(),
			)
			.await;
			let errors = response.extensions().get::<ErrorEvents>().unwrap().clone();
			let mut body = response.into_body();
			let mut bytes = Vec::new();
			read_until(
				&mut body,
				if matching { "<EMAIL_ADDRESS>" } else { text },
				&mut bytes,
			)
			.await;
			assert!(!String::from_utf8_lossy(&bytes).contains("encrypted_content"));
			assert!(!String::from_utf8_lossy(&bytes).contains("annotation.added"));
			assert!(seen.lock().unwrap().is_empty());
			release.send(()).unwrap();
			assert!(!drain(&mut body, &mut bytes).await);
			drop(body);
			let bytes = Bytes::from(bytes);
			if matching {
				assert_error(&bytes);
				let wire = String::from_utf8_lossy(&bytes);
				assert!(!wire.contains("alice@"));
				assert!(!wire.contains("encrypted_content"));
				assert!(!wire.contains("annotation.added"));
				assert!(!wire.contains("late-opaque"));
				assert_eq!(actions(&log), [GuardrailAction::Mask]);
				assert_eq!(*errors.0.lock().unwrap(), ["error", "error_frame", "drop"]);
				assert_eq!(
					*errors.1.lock().unwrap(),
					["Responses metadata forbids previously streamed text mutation"]
				);
			} else {
				assert_eq!(
					bytes, expected,
					"unchanged visible text must preserve late annotation/ciphertext copies: {kind}"
				);
				assert_eq!(actions(&log), [GuardrailAction::Allow]);
				assert_eq!(*errors.0.lock().unwrap(), ["drop"]);
				assert!(errors.1.lock().unwrap().is_empty());
			}
			assert_eq!(*seen.lock().unwrap(), [actions(&log)]);
		}
	}
}

#[tokio::test]
async fn incremental_responses_original_and_transformed_archives_fail_at_their_own_bounds_after_progress()
 {
	const LIMIT: usize = 4096;
	let client = crate::test_helpers::policy_client();
	for transformed in [false, true] {
		let text = if transformed { "a@b.c>" } else { "safe>" };
		let count = if transformed {
			300
		} else {
			LIMIT / text.len() + 1
		};
		if transformed {
			assert!(
				text.len() * count < LIMIT,
				"original history must still fit when transformed history overflows"
			);
			assert!("<EMAIL_ADDRESS>>".len() * count > LIMIT);
		} else {
			assert!(text.len() * count > LIMIT);
		}
		let (mut source, _) = events("output_text", text, text.len(), "deltas", false);
		source.truncate(3);
		for event in &mut source {
			event.as_object_mut().unwrap().remove("sequence_number");
		}
		let delta = source[2].clone();
		assert!(tail_wire(std::slice::from_ref(&delta)).len() < LIMIT);
		let continuation = tail_wire(&vec![delta; count - 1]);
		let (source_body, release) = gated(wire(&source, "typed"), continuation);
		let log = GuardrailLog::default();
		let seen = Arc::new(Mutex::new(vec![]));
		let response = run(
			&client,
			vec![rule(if transformed { "mask" } else { "audit" }, "email")],
			source_body,
			LIMIT,
			log.clone(),
			seen.clone(),
		)
		.await;
		let errors = response.extensions().get::<ErrorEvents>().unwrap().clone();
		let mut body = response.into_body();
		let mut bytes = Vec::new();
		read_until(
			&mut body,
			if transformed { "<EMAIL_ADDRESS>" } else { text },
			&mut bytes,
		)
		.await;
		assert!(seen.lock().unwrap().is_empty());
		release.send(()).unwrap();
		assert!(!drain(&mut body, &mut bytes).await);
		drop(body);
		assert_error(&Bytes::from(bytes));
		assert_eq!(*errors.0.lock().unwrap(), ["error", "error_frame", "drop"]);
		assert_eq!(
			*errors.1.lock().unwrap(),
			[if transformed {
				"Responses transformed history budget exceeded"
			} else {
				"buffered Responses semantic text budget exceeded"
			}]
		);
		let expected = if transformed {
			vec![GuardrailAction::Mask]
		} else {
			vec![]
		};
		assert_eq!(actions(&log), expected);
		assert_eq!(*seen.lock().unwrap(), [expected]);
	}
}
