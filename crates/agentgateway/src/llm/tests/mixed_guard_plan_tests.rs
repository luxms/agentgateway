use super::*;
use crate::llm::policy::{ResponseGuard, StreamingResponseGuardPlan, VerifiedBuiltinSequence};
use crate::store::LLMResponsePolicies;
use crate::telemetry::log::GuardrailLog;

#[tokio::test]
async fn mixed_guard_runtime_rejects_changed_boundaries_order_membership_and_action() {
	let guards: Vec<ResponseGuard> = serde_json::from_value(json!([
		{"regex":{"action":"mask","rules":[{"builtin":"email"}]}},
		{"regex":{"action":"audit","rules":[{"builtin":"ssn"},{"builtin":"email"}]}}
	]))
	.unwrap();
	let capability = VerifiedBuiltinSequence::from_guards(&guards).unwrap();
	let moved_boundary: Vec<ResponseGuard> = serde_json::from_value(json!([
		{"regex":{"action":"mask","rules":[{"builtin":"email"},{"builtin":"ssn"}]}},
		{"regex":{"action":"audit","rules":[{"builtin":"email"}]}}
	]))
	.unwrap();
	let mut reversed = guards.clone();
	reversed.reverse();
	let mut changed_action = guards.clone();
	let policy::ResponseGuardKind::Regex(rules) = &mut changed_action[0].kind else {
		unreachable!()
	};
	rules.action = policy::Action::Audit;
	for supplied in [
		reversed,
		vec![guards[0].clone()],
		changed_action,
		moved_boundary,
	] {
		let client = crate::test_helpers::policy_client();
		let log = GuardrailLog::default();
		let provider = AIProvider::OpenAI(openai::Provider {
			model_override: None,
			moderation: None,
		});
		let result = provider
			.process_streaming(
				client,
				llm_request_with_tokens(None),
				LLMResponsePolicies {
					prompt_guard: supplied,
					streaming_prompt_guard: StreamingResponseGuardPlan::VerifiedChatBuiltinSequence(
						capability.clone(),
					),
					..Default::default()
				},
				None,
				LLMLogging {
					response: AsyncLog::default(),
					guardrails: log.clone(),
					content: Default::default(),
				},
				None,
				::http::Response::builder()
					.header(::http::header::CONTENT_TYPE, "text/event-stream")
					.body(Body::from("invalid unread provider tail"))
					.unwrap(),
			)
			.await;
		let Err(AIError::UnsupportedConversion(message)) = result else {
			panic!("inconsistent plan must not fall back to windows")
		};
		assert_eq!(
			message.as_str(),
			"invalid admitted incremental built-in guard policy"
		);
		assert!(log.load_clone().unwrap_or_default().is_empty());
	}
}
