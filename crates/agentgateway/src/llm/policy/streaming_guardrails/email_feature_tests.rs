//! End-to-end scanner smoke coverage that also runs with only recognizer-email.

use http_body_util::BodyExt as _;
use serde_json::{Value, json};

use super::*;

fn delta(text: &str) -> Bytes {
	Bytes::from(format!(
		"data: {}\n\n",
		json!({"choices":[{"index":0,"delta":{"content":text}}]})
	))
}

async fn inspect(chunks: Vec<Bytes>, action: &str) -> (String, bool) {
	let policy: PromptGuard = serde_json::from_value(json!({
		"streaming":"Enabled",
		"response":[{"regex":{"action":action,"rules":[{"builtin":"email"}]}}]
	}))
	.unwrap();
	policy.validate().unwrap();
	let capability = policy.verified_builtin().unwrap();
	let input = agent_http::RawBody::from_stream(futures_util::stream::iter(
		chunks.into_iter().map(Ok::<_, std::io::Error>),
	));
	let output = GuardedSseBody::verified_builtin(
		input,
		policy.response.into_iter().next().unwrap(),
		capability,
		crate::test_helpers::policy_client(),
		GuardrailLog::default(),
		None,
		None,
		4096,
		None,
	)
	.collect()
	.await
	.unwrap()
	.to_bytes();
	let mut decoder = SseDecoder::new(output.len().max(1));
	let mut input = bytes::BytesMut::from(output.as_ref());
	let mut text = String::new();
	let mut blocked = false;
	while let Some(frame) = decoder.decode_eof(&mut input).unwrap() {
		match frame {
			SseFrame::Event(data) if data.as_ref() == b"[DONE]" => {},
			SseFrame::Event(data) => {
				let event: Value = serde_json::from_slice(&data).unwrap();
				if event.get("error").is_some() {
					assert!(String::from_utf8_lossy(&data).contains("guardrail_blocked"));
					blocked = true;
				}
				if let Some(content) = event["choices"][0]["delta"]["content"].as_str() {
					text.push_str(content);
				}
			},
			SseFrame::TooLarge => panic!("event larger than the complete output"),
		}
	}
	(text, blocked)
}

#[tokio::test]
async fn email_feature_mask_and_reject_hold_matches_across_delta_and_transport_boundaries() {
	let text = "é hello alice@example.com tail";
	for split in text.char_indices().map(|(at, _)| at).chain([text.len()]) {
		let wire = Bytes::from(
			[
				delta(&text[..split]),
				delta(&text[split..]),
				Bytes::from_static(b"data: [DONE]\n\n"),
			]
			.concat(),
		);
		for chunks in [
			vec![wire.clone()],
			(0..wire.len()).map(|at| wire.slice(at..at + 1)).collect(),
		] {
			let (masked, blocked) = inspect(chunks.clone(), "mask").await;
			assert!(!blocked, "Mask at delta split {split}");
			assert_eq!(masked, "é hello <EMAIL_ADDRESS> tail", "split {split}");
			let (released, blocked) = inspect(chunks, "reject").await;
			assert!(blocked, "Reject at delta split {split}");
			assert!(
				"é hello ".starts_with(&released),
				"unresolved email escaped at split {split}: {released:?}"
			);
		}
	}
}

#[tokio::test]
async fn email_feature_leaves_nonmatching_utf8_content_unchanged() {
	let text = "Привет — alice@localhost!";
	let wire = Bytes::from([delta(text), Bytes::from_static(b"data: [DONE]\n\n")].concat());
	for action in ["mask", "reject"] {
		let chunks = (0..wire.len()).map(|at| wire.slice(at..at + 1)).collect();
		assert_eq!(inspect(chunks, action).await, (text.to_owned(), false));
	}
}
