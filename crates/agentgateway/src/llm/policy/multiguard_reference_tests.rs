//! Complete-response and explicit Buffered reference semantics only.
//! These tests do not admit or certify Enabled multi-guard streaming.

use agent_llm::types::completions;
use serde_json::{Value, json};

use super::*;
use crate::telemetry::metrics::GuardrailLabels;

struct Outcome {
	response: Value,
	rejection: Option<(u16, HeaderMap, Bytes)>,
	actions: Vec<GuardrailAction>,
}
fn builtin(action: &str, name: &str, label: &str, status: u16) -> Value {
	json!({"regex":{"action":action,"rules":[{"builtin":name}]},
        "rejection":{"status":status,"body":label,"headers":{"set":{"x-selected-guard":label}}}})
}
fn choice(index: u64, content: &str) -> Value {
	json!({"index":index,"message":{"role":"assistant","content":content},"finish_reason":"stop"})
}
fn stream_choices(choices: &[Value]) -> Vec<Value> {
	choices
		.iter()
		.map(
			|choice| json!([{"index":choice["index"],"delta":choice["message"],"finish_reason":"stop"}]),
		)
		.collect()
}
async fn run(guards: Value, choices: Vec<Value>, deltas: Vec<Value>, buffered: bool) -> Outcome {
	let mut response: completions::Response =
		serde_json::from_value(json!({"model":"reference-response","choices":choices})).unwrap();
	if buffered {
		let mut wire = String::new();
		for choices in deltas {
			wire.push_str(&format!(
				"data: {}\n\n",
				json!({"model":"reference-response","choices":choices})
			));
		}
		wire.push_str("data: [DONE]\n\n");
		let mut body =
			crate::http::RawBody::from_stream(futures_util::stream::iter([Ok::<_, std::io::Error>(
				Bytes::from(wire),
			)]));
		response = buffered_chat::collect(&mut body, 65_536)
			.await
			.unwrap()
			.response;
	}
	let guards: Vec<ResponseGuard> = serde_json::from_value(guards).unwrap();
	let client = crate::test_helpers::policy_client();
	let log = GuardrailLog::default();
	record_guardrail(
		Some(&log),
		GuardrailPhase::Request,
		"regex",
		GuardrailAction::Allow,
		None,
	);
	let mut context = crate::cel::LLMContext::from_llm_info(
		agent_llm::LLMInfo::new(
			Default::default(),
			response.to_llm_response(agent_llm::LogContentFields::default()),
		),
		None,
	);
	context.request_model = strng::new("reference-request");
	let rejected = Policy::apply_response_prompt_guard(
		&client,
		&mut response,
		&HeaderMap::new(),
		&guards,
		None,
		&context,
		Some(&log),
		buffered.then_some(65_536),
		None,
	)
	.await
	.unwrap();
	let rejection = if let Some(rejected) = rejected {
		let (parts, body) = rejected.into_parts();
		Some((
			parts.status.as_u16(),
			parts.headers,
			body.collect().await.unwrap().to_bytes(),
		))
	} else {
		None
	};
	let entries = log.load_clone().unwrap();
	assert_eq!(
		entries[0].phase, "request",
		"response evaluation preserves request log history"
	);
	let actions: Vec<_> = entries
		.iter()
		.skip(1)
		.map(|entry| {
			assert_eq!(entry.phase, "response");
			assert_eq!(
				entry.guard, "regex",
				"separate configured Regex guards retain separate entries"
			);
			entry.action
		})
		.collect();
	for action in [
		GuardrailAction::Allow,
		GuardrailAction::Mask,
		GuardrailAction::Audit,
		GuardrailAction::Reject,
		GuardrailAction::FailOpen,
	] {
		let count = client
			.inputs
			.metrics
			.guardrail_checks
			.get_or_create(&GuardrailLabels {
				phase: GuardrailPhase::Response,
				action,
			})
			.get();
		assert_eq!(
			count,
			actions.iter().filter(|&&seen| seen == action).count() as u64
		);
	}
	Outcome {
		response: serde_json::to_value(response).unwrap(),
		rejection,
		actions,
	}
}
fn message(outcome: &Outcome, index: u64) -> &Value {
	&outcome.response["choices"]
		.as_array()
		.unwrap()
		.iter()
		.find(|choice| choice["index"] == index)
		.unwrap()["message"]
}
fn assert_rejection(outcome: &Outcome, status: u16, body: &str) {
	let (actual, headers, bytes) = outcome
		.rejection
		.as_ref()
		.expect("reference guard must reject");
	assert_eq!(*actual, status);
	assert_eq!(headers["x-selected-guard"], body);
	assert_eq!(bytes.as_ref(), body.as_bytes());
}

#[tokio::test]
async fn multiguard_reference_configured_reject_precedence_beats_text_choice_and_arrival_order() {
	for buffered in [false, true] {
		for split_choices in [false, true] {
			let choices = if split_choices {
				vec![choice(0, "a@b.c"), choice(7, "000-00-0000")]
			} else {
				vec![choice(0, "a@b.c | 000-00-0000")]
			};
			let deltas = if split_choices {
				stream_choices(&choices)
			} else {
				vec![
					json!([{"index":0,"delta":{"content":"a@b.c | "}}]),
					json!([{"index":0,"delta":{"content":"000-00-0000"},"finish_reason":"stop"}]),
				]
			};
			let outcome = run(
				json!([
					builtin("reject", "ssn", "first-ssn", 451),
					builtin("reject", "email", "later-email", 452)
				]),
				choices.clone(),
				deltas.clone(),
				buffered,
			)
			.await;
			assert_rejection(&outcome, 451, "first-ssn");
			assert_eq!(outcome.actions, [GuardrailAction::Reject]);
			let outcome = run(
				json!([
					builtin("reject", "email", "first-email", 452),
					builtin("reject", "ssn", "later-ssn", 451)
				]),
				choices,
				deltas,
				buffered,
			)
			.await;
			assert_rejection(&outcome, 452, "first-email");
			assert_eq!(outcome.actions, [GuardrailAction::Reject]);
		}
		let choices = vec![choice(0, "a@b.c")];
		let outcome = run(
			json!([
				builtin("reject", "ssn", "absent-ssn", 451),
				builtin("reject", "email", "later-email", 452),
				builtin("mask", "email", "unused", 453)
			]),
			choices.clone(),
			stream_choices(&choices),
			buffered,
		)
		.await;
		assert_rejection(&outcome, 452, "later-email");
		assert_eq!(
			outcome.actions,
			[GuardrailAction::Allow, GuardrailAction::Reject]
		);
		assert_eq!(
			message(&outcome, 0)["content"],
			"a@b.c",
			"later Mask is not evaluated"
		);
	}
}

#[tokio::test]
async fn multiguard_reference_masks_mutate_later_input_and_rejection_keeps_prior_mutations() {
	for buffered in [false, true] {
		for (first, text, expected) in [
			("email", "a@b.c", "<EMAIL_ADDRESS>"),
			("ssn", "123456789@example.com", "<SSN>@example.com"),
		] {
			let choices = vec![choice(0, text)];
			let outcome = run(
				json!([
					builtin("mask", first, "mask", 450),
					builtin("reject", "email", "email-reject", 451)
				]),
				choices.clone(),
				stream_choices(&choices),
				buffered,
			)
			.await;
			assert!(outcome.rejection.is_none());
			assert_eq!(message(&outcome, 0)["content"], expected);
			assert_eq!(
				outcome.actions,
				[GuardrailAction::Mask, GuardrailAction::Allow]
			);
		}
		let choices = vec![choice(0, "000-00-0000 | a@b.c | 4111111111111111")];
		let outcome = run(
			json!([
				builtin("mask", "ssn", "mask", 450),
				builtin("reject", "email", "email-reject", 451),
				builtin("mask", "creditCard", "never", 452)
			]),
			choices.clone(),
			stream_choices(&choices),
			buffered,
		)
		.await;
		assert_rejection(&outcome, 451, "email-reject");
		assert_eq!(
			outcome.actions,
			[GuardrailAction::Mask, GuardrailAction::Reject]
		);
		assert_eq!(
			message(&outcome, 0)["content"],
			"<SSN> | a@b.c | 4111111111111111",
			"mutation is applied before later rejection; no subsequent mutation"
		);
	}
}

#[tokio::test]
async fn multiguard_reference_audit_continues_and_duplicate_guards_keep_individual_outcomes() {
	for buffered in [false, true] {
		for (guards, actions, expected) in [
			(
				json!([
					builtin("audit", "email", "audit", 450),
					builtin("mask", "ssn", "mask", 451),
					builtin("reject", "email", "reject", 452)
				]),
				vec![
					GuardrailAction::Audit,
					GuardrailAction::Mask,
					GuardrailAction::Reject,
				],
				"a@b.c | <SSN>",
			),
			(
				json!([
					builtin("mask", "email", "one", 450),
					builtin("mask", "email", "two", 451)
				]),
				vec![GuardrailAction::Mask, GuardrailAction::Allow],
				"<EMAIL_ADDRESS> | 000-00-0000",
			),
			(
				json!([
					builtin("audit", "email", "one", 450),
					builtin("audit", "email", "two", 451)
				]),
				vec![GuardrailAction::Audit, GuardrailAction::Audit],
				"a@b.c | 000-00-0000",
			),
			(
				json!([
					builtin("reject", "creditCard", "one", 450),
					builtin("reject", "creditCard", "two", 451)
				]),
				vec![GuardrailAction::Allow, GuardrailAction::Allow],
				"a@b.c | 000-00-0000",
			),
		] {
			let choices = vec![choice(0, "a@b.c | 000-00-0000")];
			let outcome = run(guards, choices.clone(), stream_choices(&choices), buffered).await;
			assert_eq!(outcome.actions, actions);
			assert_eq!(message(&outcome, 0)["content"], expected);
			assert_eq!(
				outcome.rejection.is_some(),
				actions.last() == Some(&GuardrailAction::Reject)
			);
		}
	}
}

#[tokio::test]
async fn multiguard_reference_keeps_field_boundaries_and_complete_response_scope() {
	for buffered in [false, true] {
		let choices = vec![
			json!({"index":0,"message":{"role":"assistant","content":"alice@","refusal":"example.com"},"finish_reason":"stop"}),
			choice(1, "example.com"),
		];
		let outcome = run(
			json!([
				builtin("reject", "email", "email", 451),
				builtin("reject", "ssn", "ssn", 452)
			]),
			choices.clone(),
			stream_choices(&choices),
			buffered,
		)
		.await;
		assert!(outcome.rejection.is_none());
		assert_eq!(
			outcome.actions,
			[GuardrailAction::Allow, GuardrailAction::Allow]
		);
		let choices = vec![
			choice(0, "a@b.c"),
			json!({"index":1,"message":{"role":"assistant","content":"safe","refusal":"000-00-0000"},"finish_reason":"stop"}),
		];
		let outcome = run(
			json!([
				builtin("reject", "ssn", "ssn-refusal", 451),
				builtin("reject", "email", "email-content", 452)
			]),
			choices.clone(),
			stream_choices(&choices),
			buffered,
		)
		.await;
		assert_rejection(&outcome, 451, "ssn-refusal");
		assert_eq!(outcome.actions, [GuardrailAction::Reject]);
	}
	// Tool scope is a complete-response reference only. Buffered's advertised
	// Chat cell does not include tool inputs; this does not expand that scope.
	let choices = vec![
		json!({"index":0,"message":{"role":"assistant","content":"000-00-0000","tool_calls":[{"id":"tool1","type":"function","function":{"name":"lookup","arguments":"{\"email\":\"a@b.c\"}"}}]},"finish_reason":"tool_calls"}),
	];
	let mut tool = builtin("reject", "email", "tool-email", 452);
	tool["scope"] = json!(["toolInput"]);
	let outcome = run(
		json!([
			builtin("mask", "ssn", "message-mask", 450),
			builtin("reject", "email", "messages-only", 451),
			tool
		]),
		choices,
		vec![],
		false,
	)
	.await;
	assert_rejection(&outcome, 452, "tool-email");
	assert_eq!(
		outcome.actions,
		[
			GuardrailAction::Mask,
			GuardrailAction::Allow,
			GuardrailAction::Reject
		]
	);
	assert_eq!(message(&outcome, 0)["content"], "<SSN>");
	assert_eq!(
		message(&outcome, 0)["tool_calls"][0]["function"]["arguments"],
		"{\"email\":\"a@b.c\"}"
	);
}

#[tokio::test]
async fn multiguard_reference_cel_describes_only_selected_guard_not_log_history() {
	for buffered in [false, true] {
		for (text, label, status, actions) in [
			(
				"a@b.c | 000-00-0000 | 4111111111111111",
				"ssn",
				451,
				vec![GuardrailAction::Mask, GuardrailAction::Reject],
			),
			(
				"a@b.c | 4111111111111111",
				"card",
				452,
				vec![
					GuardrailAction::Mask,
					GuardrailAction::Allow,
					GuardrailAction::Reject,
				],
			),
		] {
			let cel = |name: &str, builtin: &str, status: u16| json!({"regex":{"action":"reject","rules":[{"builtin":builtin}]},"rejection":{"status":status,"headers":{"set":{"x-selected-guard":name,"content-type":"application/json"}},"bodyExpression":format!(r#"{{"selected":"{name}","guard":guardrails[0].guard,"phase":guardrails[0].phase,"count":size(guardrails),"model":llm.requestModel}}"#)}});
			let choices = vec![choice(0, text)];
			let outcome = run(
				json!([
					builtin("mask", "email", "mask", 450),
					cel("ssn", "ssn", 451),
					cel("card", "creditCard", 452)
				]),
				choices.clone(),
				stream_choices(&choices),
				buffered,
			)
			.await;
			assert_eq!(outcome.actions, actions);
			let (actual_status, headers, body) = outcome.rejection.unwrap();
			assert_eq!(actual_status, status);
			assert_eq!(headers["x-selected-guard"], label);
			assert_eq!(headers["content-type"], "application/json");
			assert_eq!(
				serde_json::from_slice::<Value>(&body).unwrap(),
				json!({"selected":label,"guard":"regex","phase":"response","count":1,"model":"reference-request"})
			);
		}
	}
}

mod mixed_guard_reference_tests;
