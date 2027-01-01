use agentgateway::llm::{AIProvider, openai};

use crate::common::prelude::*;

#[rstest::rstest]
#[case::enabled_safe_last("Enabled", true, false)]
#[case::enabled_secret_last("Enabled", true, true)]
#[case::enabled_unique_safe("Enabled", false, false)]
#[case::disabled_duplicate_unchanged("Disabled", true, false)]
#[tokio::test]
async fn protected_stream_rejects_duplicate_content_without_releasing_originals(
	#[case] mode: &str,
	#[case] duplicate: bool,
	#[case] secret_last: bool,
) {
	// Raw text is essential: Value construction would silently erase duplicate members.
	let fields = if duplicate {
		if secret_last {
			r#""content":"safe","content":"private@example.com""#
		} else {
			r#""content":"private@example.com","content":"safe""#
		}
	} else {
		r#""content":"safe""#
	};
	let wire = format!(
		"data: {{\"id\":\"chat-json\",\"model\":\"replaceme\",\"created\":123,\"object\":\"chat.completion.chunk\",\"choices\":[{{\"index\":0,\"delta\":{{{fields}}},\"finish_reason\":\"stop\"}}]}}\n\ndata: [DONE]\n\n"
	);
	let mock = MockServer::start().await;
	Mock::given(wiremock::matchers::path_regex("/.*"))
		.respond_with(ResponseTemplate::new(200).set_body_raw(wire.clone(), "text/event-stream"))
		.expect(1)
		.mount(&mock)
		.await;
	let (mock, mut bind, io) = setup_llm_mock(
		mock,
		AIProvider::OpenAI(openai::Provider {
			model_override: None,
			moderation: None,
		}),
		false,
		"{}",
	);
	bind
		.attach_route_policy(json!({"ai":{"promptGuard":{
			"streaming":mode,"response":[{"regex":{"action":"reject","rules":[{"builtin":"email"}]}}]
		}}}))
		.await;
	let response = RequestBuilder::new(Method::POST, "http://lo/v1/chat/completions")
		.header(header::CONTENT_TYPE, "application/json")
		.body(Body::from(
			serde_json::to_vec(
				&json!({"model":"replaceme","stream":true,"messages":[{"role":"user","content":"hello"}]}),
			)
			.unwrap(),
		))
		.send(io)
		.await;
	assert_eq!(mock.received_requests().await.unwrap().len(), 1);
	if duplicate && mode == "Enabled" {
		// Enabled already returned a streaming Response internally. Depending on when
		// HTTP polls the body, its terminal inspection error can abort before headers
		// or arrive through the client body. Neither path may release original data.
		if let Ok(response) = response {
			assert_eq!(response.status(), StatusCode::OK);
			let mut body = response.into_body();
			let mut leaked = Vec::new();
			let mut errored = false;
			while let Some(frame) = body.frame().await {
				match frame {
					Ok(frame) => {
						if let Ok(data) = frame.into_data() {
							leaked.extend_from_slice(&data);
						}
					},
					Err(_) => {
						errored = true;
						break;
					},
				}
			}
			assert!(errored, "ambiguous JSON must terminate the stream");
			assert!(
				leaked.is_empty(),
				"held provider bytes escaped: {}",
				String::from_utf8_lossy(&leaked)
			);
		}
	} else {
		let response = response.expect("valid inspected JSON and disabled inspection must still work");
		assert_eq!(response.status(), StatusCode::OK);
		assert_eq!(
			read_body_raw(response.into_body()).await.as_ref(),
			wire.as_bytes()
		);
	}
}
