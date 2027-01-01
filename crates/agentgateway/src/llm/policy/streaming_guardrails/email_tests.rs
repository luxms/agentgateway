use std::sync::atomic::{AtomicUsize, Ordering};

use http_body_util::BodyExt as _;
use serde_json::json;

use super::sin_tests::{checks, delta, done, event, fields, input, oracle, partitions, wrap};
use super::*;
use crate::llm::policy::{StreamingBuiltin, VerifiedAction, pii};
const EMAIL: StreamingBuiltin = StreamingBuiltin::Email;

#[tokio::test]
async fn email_fallback_nonoverlap_and_unusual_forms_match_buffered_at_every_delta_and_http_cut() {
	let client = crate::test_helpers::policy_client();
	for text in [
		"a@b.c",
		"._+-@-1.-2",
		"a@b@c.d",
		"a@b..c@d.e",
		"a@b+c@d.e",
		"a@@b.c",
		"a@b.c@d.e",
		"a@b.c+d@e.f",
		"a@b.c..d@e.f",
		"a@b.c.@d.e",
		"a@b.c.",
		"éa@b.cЖ",
	] {
		let first = pii::EMAIL.recognize(text).first().map(|hit| hit.start);
		for cut in text
			.char_indices()
			.map(|(at, _)| at)
			.chain(std::iter::once(text.len()))
		{
			let wire = Bytes::from(
				[
					delta(0, "content", &text[..cut]),
					delta(0, "content", &text[cut..]),
					done(),
				]
				.concat(),
			);
			for action in [VerifiedAction::Reject, VerifiedAction::Mask] {
				let (expected, expected_fields) = oracle(wire.clone(), EMAIL, action).await;
				for chunks in partitions(&wire) {
					let output = wrap(
						input(chunks),
						EMAIL,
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
					if let Some(expected) = &expected_fields {
						assert_eq!(&fields(&output), expected);
					}
					if expected == GuardrailAction::Allow {
						assert_eq!(output, wire);
					}
					if expected == GuardrailAction::Reject {
						let emitted = fields(&output)
							.remove(&(0, "content".into()))
							.unwrap_or_default();
						assert!(
							text[..first.unwrap()].starts_with(&emitted),
							"matched prefix escaped: {text:?} -> {emitted:?}"
						);
					}
				}
			}
		}
	}
}

#[tokio::test]
async fn email_open_domains_extend_far_beyond_buffer_and_close_into_adjacent_matches() {
	let client = crate::test_helpers::policy_client();
	let mut chunks = vec![
		Bytes::from_static(b"\xef\xbb\xbf: email stream\r\n\r\n"),
		delta(0, "content", "a@b.c"),
	];
	for _ in 0..700 {
		chunks.push(delta(0, "content", "om.example"));
	}
	chunks.push(delta(0, "content", "."));
	chunks.push(delta(0, "content", "@d.e"));
	chunks.push(done());
	let wire = Bytes::from(chunks.concat());
	assert!(wire.len() > 4096 * 10);
	let expected = oracle(wire.clone(), EMAIL, VerifiedAction::Mask)
		.await
		.1
		.unwrap();
	assert_eq!(
		expected.get(&(0, "content".into())).unwrap(),
		"<EMAIL_ADDRESS><EMAIL_ADDRESS>"
	);
	for transport in [
		chunks,
		vec![wire.clone()],
		(0..wire.len()).map(|at| wire.slice(at..at + 1)).collect(),
	] {
		let log = GuardrailLog::default();
		let output = wrap(
			input(transport),
			EMAIL,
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
		assert!(output.starts_with(b"\xef\xbb\xbf: email stream\r\n\r\n"));
		assert_eq!(
			String::from_utf8_lossy(&output)
				.matches("<EMAIL_ADDRESS>")
				.count(),
			2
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
async fn email_pending_dot_at_true_completion_stays_original_and_precedes_trailers() {
	let client = crate::test_helpers::policy_client();
	let wire = Bytes::from(
		[
			delta(0, "content", "a@b.c"),
			delta(0, "content", "."),
			done(),
		]
		.concat(),
	);
	let trailers = HeaderMap::from_iter([(
		::http::HeaderName::from_static("x-email"),
		::http::HeaderValue::from_static("last"),
	)]);
	let frames = vec![
		Ok::<_, crate::http::Error>(Frame::data(wire)),
		Ok(Frame::trailers(trailers.clone())),
	];
	let upstream = agent_http::RawBody::new(http_body_util::StreamBody::new(
		futures_util::stream::iter(frames),
	));
	let collected = wrap(
		upstream,
		EMAIL,
		VerifiedAction::Mask,
		&client,
		GuardrailLog::default(),
		4096,
	)
	.collect()
	.await
	.unwrap();
	assert_eq!(collected.trailers(), Some(&trailers));
	assert_eq!(
		fields(&collected.to_bytes())
			.get(&(0, "content".into()))
			.unwrap(),
		"<EMAIL_ADDRESS>."
	);
}

#[tokio::test]
async fn email_choices_and_fields_never_form_cross_channel_matches() {
	let client = crate::test_helpers::policy_client();
	let wire=Bytes::from([
        event(json!([{"index":0,"delta":{"content":"a@","refusal":"x@"}},{"index":1,"delta":{"content":"a@"}},{"index":2,"delta":{"content":"b.c"}}])),
        event(json!([{"index":2,"delta":{"refusal":"a@"}},{"index":0,"delta":{"content":"b.c","refusal":"y.z"}},{"index":1,"delta":{"refusal":"b.c"}}])),
        delta(0,"content","om"),done()
    ].concat());
	let expected = oracle(wire.clone(), EMAIL, VerifiedAction::Mask)
		.await
		.1
		.unwrap();
	let output = wrap(
		input(vec![wire]),
		EMAIL,
		VerifiedAction::Mask,
		&client,
		GuardrailLog::default(),
		4096,
	)
	.collect()
	.await
	.unwrap()
	.to_bytes();
	assert_eq!(fields(&output), expected);
	assert_eq!(
		fields(&output).get(&(0, "content".into())).unwrap(),
		"<EMAIL_ADDRESS>"
	);
	assert_eq!(
		fields(&output).get(&(0, "refusal".into())).unwrap(),
		"<EMAIL_ADDRESS>"
	);
	let separated = Bytes::from(
		[
			delta(0, "content", "a@"),
			delta(1, "content", "b.c"),
			delta(0, "refusal", "b.c"),
			done(),
		]
		.concat(),
	);
	for action in [VerifiedAction::Reject, VerifiedAction::Mask] {
		assert_eq!(
			wrap(
				input(vec![separated.clone()]),
				EMAIL,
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
	for field in ["reasoning", "reasoning_content"] {
		let text = delta(0, field, "a@b.c");
		let rejected = wrap(
			input(vec![text.clone(), done()]),
			EMAIL,
			VerifiedAction::Reject,
			&client,
			GuardrailLog::default(),
			4096,
		)
		.collect()
		.await
		.unwrap()
		.to_bytes();
		assert!(String::from_utf8_lossy(&rejected).contains("guardrail_blocked"));
		let mut body = wrap(
			input(vec![text, done()]),
			EMAIL,
			VerifiedAction::Mask,
			&client,
			GuardrailLog::default(),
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
	}
}

#[tokio::test]
async fn email_unresolved_prefixes_fail_with_no_original_release_or_fabricated_verdict() {
	for prefix in ["", "a@"] {
		for action in [VerifiedAction::Reject, VerifiedAction::Mask] {
			let client = crate::test_helpers::policy_client();
			let log = GuardrailLog::default();
			let mut chunks = Vec::new();
			if !prefix.is_empty() {
				chunks.push(delta(0, "content", prefix));
			}
			for _ in 0..100 {
				chunks.push(delta(0, "content", "abcdefghijklmnopqrst"));
			}
			chunks.push(done());
			let mut body = wrap(input(chunks), EMAIL, action, &client, log.clone(), 1024);
			let error = body.frame().await.unwrap().unwrap_err();
			assert!(
				error.to_string().contains("budget") || error.to_string().contains("limit"),
				"{error}"
			);
			assert!(body.frame().await.is_none());
			drop(body);
			assert!(log.load_clone().unwrap_or_default().is_empty());
			for action in [
				GuardrailAction::Allow,
				GuardrailAction::Reject,
				GuardrailAction::Mask,
			] {
				assert_eq!(checks(&client, action), 0);
			}
		}
	}
}

struct PendingEmail {
	data: Option<Bytes>,
	dropped: Arc<AtomicUsize>,
}
impl http_body::Body for PendingEmail {
	type Data = Bytes;
	type Error = crate::http::Error;
	fn poll_frame(
		mut self: Pin<&mut Self>,
		_: &mut Context<'_>,
	) -> Poll<Option<Result<Frame<Bytes>, Self::Error>>> {
		match self.data.take() {
			Some(data) => Poll::Ready(Some(Ok(Frame::data(data)))),
			None => Poll::Pending,
		}
	}
}
impl Drop for PendingEmail {
	fn drop(&mut self) {
		self.dropped.fetch_add(1, Ordering::Relaxed);
	}
}

#[tokio::test]
async fn email_cancelled_open_components_keep_only_the_verdict_already_released() {
	use http_body::Body as _;
	for valid in [false, true] {
		let client = crate::test_helpers::policy_client();
		let log = GuardrailLog::default();
		let dropped = Arc::new(AtomicUsize::new(0));
		let upstream = agent_http::RawBody::new(PendingEmail {
			data: Some(delta(0, "content", if valid { "a@b.c" } else { "a@b." })),
			dropped: dropped.clone(),
		});
		let mut body = wrap(
			upstream,
			EMAIL,
			VerifiedAction::Mask,
			&client,
			log.clone(),
			4096,
		);
		if valid {
			let frame = body.frame().await.unwrap().unwrap().into_data().unwrap();
			assert_eq!(
				fields(&frame).get(&(0, "content".into())).unwrap(),
				"<EMAIL_ADDRESS>"
			);
		} else {
			let mut cx = Context::from_waker(futures_util::task::noop_waker_ref());
			assert!(Pin::new(&mut body).poll_frame(&mut cx).is_pending());
		}
		assert_eq!(dropped.load(Ordering::Relaxed), 0);
		drop(body);
		assert_eq!(dropped.load(Ordering::Relaxed), 1);
		assert_eq!(checks(&client, GuardrailAction::Mask), u64::from(valid));
		assert_eq!(checks(&client, GuardrailAction::Allow), 0);
		assert_eq!(checks(&client, GuardrailAction::Reject), 0);
		assert_eq!(
			log.load_clone().unwrap_or_default().len(),
			usize::from(valid)
		);
	}
}

#[tokio::test]
async fn email_dense_deltas_and_many_closed_components_match_buffered_with_truthful_metrics() {
	let client = crate::test_helpers::policy_client();
	let text = "a@b.c!".repeat(100);
	for per_delta in [1, 20, 100] {
		let mut chunks: Vec<_> = text
			.as_bytes()
			.chunks(per_delta * 6)
			.map(|part| delta(0, "content", std::str::from_utf8(part).unwrap()))
			.collect();
		chunks.push(done());
		let wire = Bytes::from(chunks.concat());
		let expected = oracle(wire, EMAIL, VerifiedAction::Mask).await.1.unwrap();
		let log = GuardrailLog::default();
		let output = wrap(
			input(chunks),
			EMAIL,
			VerifiedAction::Mask,
			&client,
			log.clone(),
			8192,
		)
		.collect()
		.await
		.unwrap()
		.to_bytes();
		assert_eq!(fields(&output), expected);
		assert_eq!(
			String::from_utf8_lossy(&output)
				.matches("<EMAIL_ADDRESS>")
				.count(),
			100
		);
		assert_eq!(log.load_clone().unwrap().len(), 1);
	}
	assert_eq!(checks(&client, GuardrailAction::Mask), 3);
	for (source, expected_action) in [
		(done(), None),
		(
			Bytes::from([delta(0, "content", "not an address"), done()].concat()),
			Some(GuardrailAction::Allow),
		),
	] {
		let log = GuardrailLog::default();
		assert_eq!(
			wrap(
				input(vec![source.clone()]),
				EMAIL,
				VerifiedAction::Mask,
				&client,
				log.clone(),
				4096
			)
			.collect()
			.await
			.unwrap()
			.to_bytes(),
			source
		);
		let entries = log.load_clone().unwrap_or_default();
		assert_eq!(entries.len(), usize::from(expected_action.is_some()));
		if let Some(action) = expected_action {
			assert_eq!(entries[0].action, action);
		}
	}
}

#[tokio::test]
async fn email_parser_failure_after_early_marker_discards_pending_dot_and_originals() {
	let client = crate::test_helpers::policy_client();
	let log = GuardrailLog::default();
	let mut body = wrap(
		input(vec![
			delta(0, "content", "a@b.c"),
			delta(0, "content", "."),
			Bytes::from_static(b"data: {\"secret\":\"do-not-emit\"\n\n"),
		]),
		EMAIL,
		VerifiedAction::Mask,
		&client,
		log.clone(),
		4096,
	);
	let first = body.frame().await.unwrap().unwrap().into_data().unwrap();
	assert_eq!(
		fields(&first).get(&(0, "content".into())).unwrap(),
		"<EMAIL_ADDRESS>"
	);
	assert!(body.frame().await.unwrap().is_err());
	assert!(body.frame().await.is_none());
	drop(body);
	assert_eq!(checks(&client, GuardrailAction::Mask), 1);
	assert_eq!(checks(&client, GuardrailAction::Allow), 0);
	assert_eq!(checks(&client, GuardrailAction::Reject), 0);
	assert_eq!(log.load_clone().unwrap().len(), 1);
}
