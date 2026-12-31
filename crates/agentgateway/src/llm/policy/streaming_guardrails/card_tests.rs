use std::sync::atomic::{AtomicUsize, Ordering};

use http_body_util::BodyExt as _;
use serde_json::{Value, json};

use super::sin_tests::{
	checks, delta, done, event, events, fields, input, oracle, partitions, wrap,
};
use super::*;
use crate::llm::policy::{StreamingBuiltin, VerifiedAction};

const CARD: StreamingBuiltin = StreamingBuiltin::CreditCard;

#[tokio::test]
async fn card_all_patterns_delta_cuts_and_http_byte_partitions_match_buffered() {
	let client = crate::test_helpers::policy_client();
	for number in [
		"4111-1111-1111-1111",
		"5555 5555 5555 4444",
		"6011-1111 1111-1117",
		"3782 8224 6310 005",
		"1000-000 000-0008",
	] {
		for cut in 0..=number.len() {
			let wire = Bytes::from(
				[
					delta(0, "content", &number[..cut]),
					delta(0, "content", &number[cut..]),
					done(),
				]
				.concat(),
			);
			for action in [VerifiedAction::Reject, VerifiedAction::Mask] {
				let (expected, expected_fields) = oracle(wire.clone(), CARD, action).await;
				assert_eq!(
					expected,
					if action == VerifiedAction::Mask {
						GuardrailAction::Mask
					} else {
						GuardrailAction::Reject
					},
					"fixture {number}"
				);
				for chunks in partitions(&wire) {
					let output = wrap(
						input(chunks),
						CARD,
						action,
						&client,
						GuardrailLog::default(),
						4096,
					)
					.collect()
					.await
					.unwrap()
					.to_bytes();
					if action == VerifiedAction::Reject {
						assert!(String::from_utf8_lossy(&output).contains("guardrail_blocked"));
						assert!(
							fields(&output).values().all(String::is_empty),
							"candidate prefix escaped"
						);
					} else {
						assert_eq!(fields(&output), *expected_fields.as_ref().unwrap());
						assert_eq!(
							fields(&output).get(&(0, "content".into())).unwrap(),
							"<CREDIT_CARD>"
						);
						assert_eq!(
							String::from_utf8_lossy(&output)
								.matches("<CREDIT_CARD>")
								.count(),
							1
						);
					}
				}
			}
		}
	}
}

#[tokio::test]
async fn card_raw_suppression_greediness_unicode_and_overlap_match_buffered_at_all_delta_cuts() {
	let client = crate::test_helpers::policy_client();
	let max_raw = format!(
		"4{}-{}-{}-{}",
		"𝟙".repeat(3),
		"𝟙".repeat(4),
		"𝟙".repeat(4),
		"𝟙".repeat(5)
	);
	for text in [
		"4999-4111-1111-1111-1111",
		"4000 4000 4000 4000 4008",
		"4𝟙𝟙𝟙-4111-1111-1111-1111",
		"4001 5000 0000 0000 0009",
		"41111111111111111",
		"42222222222223",
		&max_raw,
	] {
		for cut in text
			.char_indices()
			.map(|(at, _)| at)
			.chain(std::iter::once(text.len()))
		{
			let wire = Bytes::from(
				[
					delta(0, "content", &text[..cut]),
					delta(0, "content", &text[cut..]),
					delta(0, "content", &"safe ".repeat(20)),
					done(),
				]
				.concat(),
			);
			for action in [VerifiedAction::Reject, VerifiedAction::Mask] {
				let (expected, expected_fields) = oracle(wire.clone(), CARD, action).await;
				for chunks in [
					vec![wire.clone()],
					(0..wire.len()).map(|at| wire.slice(at..at + 1)).collect(),
				] {
					let output = wrap(
						input(chunks),
						CARD,
						action,
						&client,
						GuardrailLog::default(),
						8192,
					)
					.collect()
					.await
					.unwrap()
					.to_bytes();
					assert_eq!(
						String::from_utf8_lossy(&output).contains("guardrail_blocked"),
						expected == GuardrailAction::Reject
					);
					if let Some(expected) = &expected_fields {
						assert_eq!(&fields(&output), expected);
					}
					if expected == GuardrailAction::Allow {
						assert_eq!(output, wire, "invalid raw candidate must remain byte-exact");
					}
				}
			}
		}
	}
}

#[tokio::test]
async fn card_unicode_word_neighbors_do_not_gain_artificial_stream_boundaries() {
	let client = crate::test_helpers::policy_client();
	for left in ["", "x", "_", "Ж", "\u{301}", "\u{200d}", "😀"] {
		for right in ["", " ", "x", "1", "_", "\u{301}", "\u{200d}", "😀"] {
			let wire = Bytes::from(
				[
					delta(0, "content", left),
					delta(0, "content", "4111111111111111"),
					delta(0, "content", right),
					done(),
				]
				.concat(),
			);
			for action in [VerifiedAction::Reject, VerifiedAction::Mask] {
				let (expected, expected_fields) = oracle(wire.clone(), CARD, action).await;
				let chunks = (0..wire.len()).map(|at| wire.slice(at..at + 1)).collect();
				let output = wrap(
					input(chunks),
					CARD,
					action,
					&client,
					GuardrailLog::default(),
					4096,
				)
				.collect()
				.await
				.unwrap()
				.to_bytes();
				assert_eq!(
					String::from_utf8_lossy(&output).contains("guardrail_blocked"),
					expected == GuardrailAction::Reject
				);
				if let Some(expected) = expected_fields {
					assert_eq!(fields(&output), expected);
				}
				if expected == GuardrailAction::Allow {
					assert_eq!(output, wire);
				}
			}
		}
	}
}

#[tokio::test]
async fn card_markers_span_source_events_once_and_do_not_join_other_choices_or_fields() {
	let client = crate::test_helpers::policy_client();
	let wire=Bytes::from([
        event(json!([{"index":0,"delta":{"content":"4111-","refusal":"no 5555 "}},{"index":1,"delta":{"content":"4111-"}},{"index":2,"delta":{"content":"1111-1111-1111"}}])),
        event(json!([{"index":1,"delta":{"refusal":"1111-1111-1111"}},{"index":0,"delta":{"content":"1111-1111-","refusal":"5555 5555 "}}])),
        event(json!([{"index":0,"delta":{"content":"1111","refusal":"4444"}}])),done()
    ].concat());
	let expected = oracle(wire.clone(), CARD, VerifiedAction::Mask)
		.await
		.1
		.unwrap();
	let output = wrap(
		input(vec![wire]),
		CARD,
		VerifiedAction::Mask,
		&client,
		GuardrailLog::default(),
		8192,
	)
	.collect()
	.await
	.unwrap()
	.to_bytes();
	assert_eq!(fields(&output), expected);
	assert_eq!(
		fields(&output).get(&(0, "content".into())).unwrap(),
		"<CREDIT_CARD>"
	);
	assert_eq!(
		fields(&output).get(&(0, "refusal".into())).unwrap(),
		"no <CREDIT_CARD>"
	);
	let parsed = events(&output);
	assert_eq!(parsed[0]["choices"][0]["delta"]["content"], "<CREDIT_CARD>");
	assert_eq!(parsed[1]["choices"][1]["delta"]["content"], "");
	assert_eq!(parsed[2]["choices"][0]["delta"]["content"], "");
	let separated = Bytes::from(
		[
			delta(0, "content", "4111-"),
			delta(1, "content", "1111-1111-1111"),
			delta(0, "refusal", "1111-1111-1111"),
			done(),
		]
		.concat(),
	);
	for action in [VerifiedAction::Reject, VerifiedAction::Mask] {
		assert_eq!(
			wrap(
				input(vec![separated.clone()]),
				CARD,
				action,
				&client,
				GuardrailLog::default(),
				4096
			)
			.collect()
			.await
			.unwrap()
			.to_bytes(),
			separated
		);
	}
	let selected = Bytes::from(
		[
			delta(0, "content", "123-45-6789 / 123-456-789 / 4111111111111111"),
			done(),
		]
		.concat(),
	);
	let output = wrap(
		input(vec![selected]),
		CARD,
		VerifiedAction::Mask,
		&client,
		GuardrailLog::default(),
		4096,
	)
	.collect()
	.await
	.unwrap()
	.to_bytes();
	assert_eq!(
		fields(&output).get(&(0, "content".into())).unwrap(),
		"123-45-6789 / 123-456-789 / <CREDIT_CARD>"
	);
}

#[tokio::test]
async fn card_mask_retires_long_output_preserves_controls_and_trailers_and_records_once() {
	let client = crate::test_helpers::policy_client();
	let log = GuardrailLog::default();
	let mut chunks = vec![Bytes::from_static(b"\xef\xbb\xbf: start\r\n\r\n")];
	for _ in 0..400 {
		chunks.push(delta(0, "content", "4111-1111-1111-1111 | "));
	}
	chunks.push(done());
	let wire = Bytes::from(chunks.concat());
	let trailers = HeaderMap::from_iter([(
		::http::HeaderName::from_static("x-card"),
		::http::HeaderValue::from_static("last"),
	)]);
	let mut frames: Vec<_> = chunks
		.into_iter()
		.map(|data| Ok::<_, crate::http::Error>(Frame::data(data)))
		.collect();
	frames.push(Ok(Frame::trailers(trailers.clone())));
	let input = agent_http::RawBody::new(http_body_util::StreamBody::new(
		futures_util::stream::iter(frames),
	));
	let collected = wrap(
		input,
		CARD,
		VerifiedAction::Mask,
		&client,
		log.clone(),
		4096,
	)
	.collect()
	.await
	.unwrap();
	assert_eq!(collected.trailers(), Some(&trailers));
	let output = collected.to_bytes();
	assert!(output.starts_with(b"\xef\xbb\xbf: start\r\n\r\n"));
	assert_eq!(
		fields(&output),
		oracle(wire, CARD, VerifiedAction::Mask).await.1.unwrap()
	);
	assert_eq!(
		fields(&output).get(&(0, "content".into())).unwrap(),
		&"<CREDIT_CARD> | ".repeat(400)
	);
	assert_eq!(checks(&client, GuardrailAction::Mask), 1);
	assert_eq!(checks(&client, GuardrailAction::Allow), 0);
	assert_eq!(checks(&client, GuardrailAction::Reject), 0);
	let entries = log.load_clone().unwrap();
	assert_eq!(entries.len(), 1);
	assert_eq!(entries[0].action, GuardrailAction::Mask);
}

struct PendingCard {
	dropped: Arc<AtomicUsize>,
	bytes: Option<Bytes>,
}
impl http_body::Body for PendingCard {
	type Data = Bytes;
	type Error = crate::http::Error;
	fn poll_frame(
		mut self: Pin<&mut Self>,
		_: &mut Context<'_>,
	) -> Poll<Option<Result<Frame<Bytes>, Self::Error>>> {
		match self.bytes.take() {
			Some(data) => Poll::Ready(Some(Ok(Frame::data(data)))),
			None => Poll::Pending,
		}
	}
}
impl Drop for PendingCard {
	fn drop(&mut self) {
		self.dropped.fetch_add(1, Ordering::Relaxed);
	}
}

#[tokio::test]
async fn card_cancelled_candidates_have_no_verdict_and_dense_invalid_lists_are_allowed() {
	use http_body::Body as _;
	let client = crate::test_helpers::policy_client();
	for action in [VerifiedAction::Reject, VerifiedAction::Mask] {
		let dropped = Arc::new(AtomicUsize::new(0));
		let log = GuardrailLog::default();
		let upstream = agent_http::RawBody::new(PendingCard {
			dropped: dropped.clone(),
			bytes: Some(delta(0, "content", "4111111111111111")),
		});
		let mut body = wrap(upstream, CARD, action, &client, log.clone(), 4096);
		let mut cx = Context::from_waker(futures_util::task::noop_waker_ref());
		assert!(Pin::new(&mut body).poll_frame(&mut cx).is_pending());
		assert_eq!(dropped.load(Ordering::Relaxed), 0);
		drop(body);
		assert_eq!(dropped.load(Ordering::Relaxed), 1);
		assert!(log.load_clone().unwrap_or_default().is_empty());
		let log = GuardrailLog::default();
		assert_eq!(
			wrap(
				input(vec![done()]),
				CARD,
				action,
				&client,
				log.clone(),
				4096
			)
			.collect()
			.await
			.unwrap()
			.to_bytes(),
			done()
		);
		assert!(log.load_clone().unwrap_or_default().is_empty());

		let log = GuardrailLog::default();
		let source = delta(0, "content", &"4111111111111112 ".repeat(40));
		assert!(source.len() < 1024);
		let expected = Bytes::from([source.clone(), done()].concat());
		let output = wrap(
			input(vec![source, done()]),
			CARD,
			action,
			&client,
			log.clone(),
			1024,
		)
		.collect()
		.await
		.unwrap()
		.to_bytes();
		assert_eq!(output, expected);
		let entries = log.load_clone().unwrap();
		assert_eq!(entries.len(), 1);
		assert_eq!(entries[0].action, GuardrailAction::Allow);
	}
	assert_eq!(checks(&client, GuardrailAction::Allow), 2);
	assert_eq!(checks(&client, GuardrailAction::Mask), 0);
	assert_eq!(checks(&client, GuardrailAction::Reject), 0);
}

#[tokio::test]
async fn card_invalid_checksum_records_allow_and_reasoning_mask_error_never_synthesizes_a_verdict()
{
	let client = crate::test_helpers::policy_client();
	for action in [VerifiedAction::Reject, VerifiedAction::Mask] {
		let log = GuardrailLog::default();
		let wire = Bytes::from([delta(0, "content", "4111111111111112"), done()].concat());
		assert_eq!(
			wrap(
				input(vec![wire.clone()]),
				CARD,
				action,
				&client,
				log.clone(),
				4096
			)
			.collect()
			.await
			.unwrap()
			.to_bytes(),
			wire
		);
		let entries = log.load_clone().unwrap();
		assert_eq!(entries.len(), 1);
		assert_eq!(entries[0].action, GuardrailAction::Allow);
	}
	for field in ["reasoning", "reasoning_content"] {
		let log = GuardrailLog::default();
		let mut body = wrap(
			input(vec![delta(0, field, "4111111111111111"), done()]),
			CARD,
			VerifiedAction::Mask,
			&client,
			log.clone(),
			4096,
		);
		assert!(
			body
				.frame()
				.await
				.unwrap()
				.unwrap_err()
				.to_string()
				.contains("reasoning")
		);
		assert!(body.frame().await.is_none());
		drop(body);
		assert!(log.load_clone().unwrap_or_default().is_empty());
		let wire = Bytes::from([delta(0, field, "4111111111111111"), done()].concat());
		let output = wrap(
			input(vec![wire]),
			CARD,
			VerifiedAction::Reject,
			&client,
			GuardrailLog::default(),
			4096,
		)
		.collect()
		.await
		.unwrap()
		.to_bytes();
		assert!(String::from_utf8_lossy(&output).contains("guardrail_blocked"));
		assert!(fields(&output).values().all(String::is_empty));
	}
	assert_eq!(checks(&client, GuardrailAction::Allow), 2);
	assert_eq!(checks(&client, GuardrailAction::Reject), 2);
	assert_eq!(checks(&client, GuardrailAction::Mask), 0);
}

#[tokio::test]
async fn card_marker_serialization_budget_is_exact_and_never_replays_original_on_failure() {
	let numbers = std::iter::repeat_n("1e9", 80).collect::<Vec<_>>().join(",");
	let raw = format!(
		"{{\"choices\":[{{\"index\":0,\"delta\":{{\"content\":\"4111111111111111\"}},\"finish_reason\":\"stop\"}}],\"vendor\":[{numbers}]}}"
	);
	let mut expected: Value = serde_json::from_str(&raw).unwrap();
	expected["choices"][0]["delta"]["content"] = json!("<CREDIT_CARD>");
	let needed = serde_json::to_vec(&expected).unwrap().len();
	assert!(needed > raw.len() + 1);
	let wire = Bytes::from(format!("data: {raw}\n\ndata: [DONE]\n\n"));
	for limit in [needed - 1, needed] {
		let client = crate::test_helpers::policy_client();
		let log = GuardrailLog::default();
		let mut body = wrap(
			input(vec![wire.clone()]),
			CARD,
			VerifiedAction::Mask,
			&client,
			log.clone(),
			limit,
		);
		if limit == needed {
			let output = body.collect().await.unwrap().to_bytes();
			assert_eq!(events(&output), vec![expected.clone()]);
			assert_eq!(checks(&client, GuardrailAction::Mask), 1);
		} else {
			let error = body.frame().await.unwrap().unwrap_err();
			assert!(
				error
					.to_string()
					.contains("serialized content budget exceeded"),
				"{error}"
			);
			assert!(body.frame().await.is_none());
			drop(body);
			assert!(log.load_clone().unwrap_or_default().is_empty());
			assert_eq!(checks(&client, GuardrailAction::Mask), 0);
		}
		assert_eq!(checks(&client, GuardrailAction::Allow), 0);
		assert_eq!(checks(&client, GuardrailAction::Reject), 0);
	}
}

#[tokio::test]
async fn routine_card_list_masks_identically_in_small_medium_and_one_allowed_large_delta() {
	let client = crate::test_helpers::policy_client();
	let text = "4111-1111-1111-1111 ".repeat(100);
	let full = Bytes::from([delta(0, "content", &text), done()].concat());
	let expected = oracle(full, CARD, VerifiedAction::Mask).await.1.unwrap();
	assert_eq!(
		expected.get(&(0, "content".into())).unwrap(),
		"<CREDIT_CARD> "
	);
	for cards_per_delta in [1, 20, 100] {
		let mut chunks: Vec<_> = text
			.as_bytes()
			.chunks(cards_per_delta * 20)
			.map(|part| delta(0, "content", std::str::from_utf8(part).unwrap()))
			.collect();
		chunks.push(done());
		assert!(chunks.iter().all(|chunk| chunk.len() < 4096));
		let log = GuardrailLog::default();
		let output = wrap(
			input(chunks),
			CARD,
			VerifiedAction::Mask,
			&client,
			log.clone(),
			4096,
		)
		.collect()
		.await
		.unwrap()
		.to_bytes();
		assert_eq!(fields(&output), expected);
		assert_eq!(
			String::from_utf8_lossy(&output)
				.matches("<CREDIT_CARD>")
				.count(),
			1
		);
		let entries = log.load_clone().unwrap();
		assert_eq!(entries.len(), 1);
		assert_eq!(entries[0].action, GuardrailAction::Mask);
	}
	assert_eq!(checks(&client, GuardrailAction::Mask), 3);
	assert_eq!(checks(&client, GuardrailAction::Allow), 0);
	assert_eq!(checks(&client, GuardrailAction::Reject), 0);
}

#[tokio::test]
async fn open_card_component_extends_after_release_and_closes_before_another_card() {
	let client = crate::test_helpers::policy_client();
	let mut chunks = vec![Bytes::from_static(b"\xef\xbb\xbf: controls\r\n\r\n")];
	for _ in 0..600 {
		chunks.push(delta(0, "content", "4111-1111-1111-1111 "));
	}
	chunks.push(delta(0, "content", &format!("| {}", "safe ".repeat(20))));
	chunks.push(delta(0, "content", "5555 5555 5555 4444"));
	chunks.push(done());
	let wire = Bytes::from(chunks.concat());
	assert!(wire.len() > 4096 * 10);
	let expected = oracle(wire.clone(), CARD, VerifiedAction::Mask)
		.await
		.1
		.unwrap();
	let expected_text = format!("<CREDIT_CARD> | {}<CREDIT_CARD>", "safe ".repeat(20));
	assert_eq!(
		expected.get(&(0, "content".into())).unwrap(),
		&expected_text
	);
	for transport in [
		chunks,
		vec![wire.clone()],
		(0..wire.len()).map(|at| wire.slice(at..at + 1)).collect(),
	] {
		let log = GuardrailLog::default();
		let output = wrap(
			input(transport),
			CARD,
			VerifiedAction::Mask,
			&client,
			log.clone(),
			4096,
		)
		.collect()
		.await
		.unwrap()
		.to_bytes();
		assert_eq!(fields(&output), expected);
		assert!(output.starts_with(b"\xef\xbb\xbf: controls\r\n\r\n"));
		assert_eq!(
			String::from_utf8_lossy(&output)
				.matches("<CREDIT_CARD>")
				.count(),
			2
		);
		assert!(!String::from_utf8_lossy(&output).contains("4111"));
		assert_eq!(log.load_clone().unwrap().len(), 1);
	}
	assert_eq!(checks(&client, GuardrailAction::Mask), 3);
}

#[tokio::test]
async fn long_invalid_raw_overlap_chain_streams_unchanged_across_compaction() {
	let client = crate::test_helpers::policy_client();
	let logical = "4000 5000 6000 3000 1000 ".repeat(600);
	let mut chunks: Vec<_> = logical
		.as_bytes()
		.chunks(25)
		.map(|part| delta(0, "content", std::str::from_utf8(part).unwrap()))
		.collect();
	chunks.push(done());
	let wire = Bytes::from(chunks.concat());
	assert!(wire.len() > 4096 * 10);
	for action in [VerifiedAction::Reject, VerifiedAction::Mask] {
		assert_eq!(
			oracle(wire.clone(), CARD, action).await.0,
			GuardrailAction::Allow
		);
		for transport in [chunks.clone(), vec![wire.clone()]] {
			let log = GuardrailLog::default();
			let output = wrap(input(transport), CARD, action, &client, log.clone(), 4096)
				.collect()
				.await
				.unwrap()
				.to_bytes();
			assert_eq!(output, wire);
			let entries = log.load_clone().unwrap();
			assert_eq!(entries.len(), 1);
			assert_eq!(entries[0].action, GuardrailAction::Allow);
		}
	}
	assert_eq!(checks(&client, GuardrailAction::Allow), 4);
	assert_eq!(checks(&client, GuardrailAction::Mask), 0);
	assert_eq!(checks(&client, GuardrailAction::Reject), 0);
}

#[tokio::test]
async fn full_component_budget_allows_extension_but_rejects_a_new_disjoint_component() {
	for extra in [false, true] {
		let client = crate::test_helpers::policy_client();
		let log = GuardrailLog::default();
		let mut chunks = vec![
			delta(0, "content", "hold"),
			delta(
				1,
				"content",
				&format!("{}{}", "4111111111111111 | ".repeat(15), "safe ".repeat(20)),
			),
			delta(1, "content", &"4111-1111-1111-1111 ".repeat(4)),
			delta(1, "content", &"4111-1111-1111-1111 ".repeat(4)),
		];
		if extra {
			chunks.push(delta(
				1,
				"content",
				&format!(
					"| {}4111111111111111 | {}",
					"safe ".repeat(20),
					"safe ".repeat(20)
				),
			));
		}
		chunks.push(event(json!([{"index":0,"delta":{},"finish_reason":"stop"},{"index":1,"delta":{},"finish_reason":"stop"}])));
		chunks.push(done());
		let wire = Bytes::from(chunks.concat());
		let mut body = wrap(
			input(chunks),
			CARD,
			VerifiedAction::Mask,
			&client,
			log.clone(),
			1024,
		);
		if extra {
			let error = body.frame().await.unwrap().unwrap_err();
			assert!(error.to_string().contains("retained edit limit"), "{error}");
			assert!(body.frame().await.is_none());
			drop(body);
			assert!(log.load_clone().unwrap_or_default().is_empty());
			assert_eq!(checks(&client, GuardrailAction::Mask), 0);
		} else {
			let expected = oracle(wire, CARD, VerifiedAction::Mask).await.1.unwrap();
			let output = body.collect().await.unwrap().to_bytes();
			assert_eq!(fields(&output), expected);
			assert_eq!(
				String::from_utf8_lossy(&output)
					.matches("<CREDIT_CARD>")
					.count(),
				16
			);
			assert_eq!(checks(&client, GuardrailAction::Mask), 1);
		}
		assert_eq!(checks(&client, GuardrailAction::Allow), 0);
		assert_eq!(checks(&client, GuardrailAction::Reject), 0);
	}
}
