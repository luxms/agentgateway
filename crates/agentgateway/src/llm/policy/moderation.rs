use agent_core::strng;

use crate::http::jwt::Claims;
use crate::json;
use crate::llm::policy::{Moderation, prepare_guardrail_request, remote_guard};
use crate::proxy::httpproxy::PolicyClient;
use crate::telemetry::metrics::{OutboundCallKind, OutboundCallSubtype};
use crate::types::agent::{Backend, BackendTrafficPolicy, ResourceName};

pub async fn send_request(
	content: Vec<String>,
	claims: Option<Claims>,
	client: &PolicyClient,
	moderation: &Moderation,
	limit: Option<usize>,
) -> anyhow::Result<async_openai::types::moderations::CreateModerationResponse> {
	let expected_results = content.len();
	let model = moderation
		.model
		.clone()
		.unwrap_or(strng::literal!("omni-moderation-latest"));
	let pols = moderation.policies.map_policies(|user| {
		std::iter::once(BackendTrafficPolicy::BackendTLS(
			crate::http::backendtls::SYSTEM_TRUST.clone(),
		))
		.chain(user)
		.collect()
	});
	// let auth = BackendAuth::from(moderation.auth.clone());
	let mut rb = ::http::Request::builder()
		.uri("https://api.openai.com/v1/moderations")
		.method(::http::Method::POST)
		.header(::http::header::CONTENT_TYPE, "application/json");
	if let Some(claims) = claims {
		rb = rb.extension(claims);
	}
	let req = rb.body(remote_guard::serialize(
		&serde_json::json!({
			"input": content,
			"model": model,
		}),
		limit,
	)?)?;
	let mock_be = Backend::Dynamic(
		ResourceName::new(strng::literal!("_openai-moderation"), strng::literal!("")),
		None,
	);
	let resp = pols
		.call(
			&client.with_outbound(OutboundCallKind::Policy, OutboundCallSubtype::Guardrail),
			mock_be,
			prepare_guardrail_request(client, req),
		)
		.await
		.map_err(|error| remote_guard::call_error(error, limit))?;
	if let Some(limit) = limit {
		let value = remote_guard::read_json(resp, limit).await?;
		return decode_bounded(value, expected_results);
	}
	if !resp.status().is_success() {
		anyhow::bail!("OpenAI moderation API error: status={}", resp.status());
	}
	let resp: async_openai::types::moderations::CreateModerationResponse =
		json::from_response_body(resp).await?;
	Ok(resp)
}

fn decode_bounded(
	value: serde_json::Value,
	expected: usize,
) -> anyhow::Result<async_openai::types::moderations::CreateModerationResponse> {
	let parsed: async_openai::types::moderations::CreateModerationResponse =
		remote_guard::decode(value)?;
	anyhow::ensure!(
		expected != 0 && parsed.results.len() == expected,
		"incomplete bounded moderation verdict"
	);
	Ok(parsed)
}

#[cfg(test)]
mod tests {
	use super::*;
	#[test]
	fn bounded_moderation_requires_verdict_for_every_submitted_field() {
		let categories = [
			"hate",
			"hate/threatening",
			"harassment",
			"harassment/threatening",
			"illicit",
			"illicit/violent",
			"self-harm",
			"self-harm/intent",
			"self-harm/instructions",
			"sexual",
			"sexual/minors",
			"violence",
			"violence/graphic",
		];
		let fields = |value: serde_json::Value| -> serde_json::Value {
			categories
				.iter()
				.map(|name| (name.to_string(), value.clone()))
				.collect()
		};
		let result = serde_json::json!({"flagged":false,"categories":fields(false.into()),"category_scores":fields(0.0.into()),"category_applied_input_types":fields(serde_json::json!(["text"]))});
		for count in 0..=3 {
			let response =
				serde_json::json!({"id":"test","model":"test","results":vec![result.clone(); count]});
			assert_eq!(decode_bounded(response, 2).is_ok(), count == 2);
		}
	}
}
