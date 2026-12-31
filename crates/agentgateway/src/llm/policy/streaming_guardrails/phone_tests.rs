use http_body_util::BodyExt as _;
use serde_json::json;

use super::sin_tests::{checks, delta, done, event, fields, input, oracle, partitions, wrap};
use super::*;
use crate::llm::policy::pii::Recognizer;
use crate::llm::policy::{StreamingBuiltin, VerifiedAction, pii};

const PHONE: StreamingBuiltin = StreamingBuiltin::Phone;
const BUFFER: usize = 65_536;

async fn assert_parity(
	wire: Bytes,
	transports: Vec<Vec<Bytes>>,
	action: VerifiedAction,
	client: &PolicyClient,
) {
	let (expected, expected_fields) = oracle(wire.clone(), PHONE, action).await;
	let original_fields = fields(&wire);
	for chunks in transports {
		let output = wrap(
			input(chunks),
			PHONE,
			action,
			client,
			GuardrailLog::default(),
			BUFFER,
		)
		.collect()
		.await
		.unwrap()
		.to_bytes();
		assert_eq!(
			String::from_utf8_lossy(&output).contains("guardrail_blocked"),
			expected == GuardrailAction::Reject
		);
		if let Some(expected_fields) = &expected_fields {
			assert_eq!(&fields(&output), expected_fields);
		}
		if expected == GuardrailAction::Allow {
			assert_eq!(output, wire);
		}
		if expected == GuardrailAction::Reject {
			// A complete invalid raw candidate may be released before a later valid one.
			// Every channel must still stop before the first byte of its first oracle match.
			for (channel, emitted) in fields(&output) {
				let original = original_fields
					.get(&channel)
					.expect("output channel must exist in original input");
				let safe_end = pii::PHONE
					.recognize(original)
					.first()
					.map_or(original.len(), |hit| hit.start);
				assert!(
					emitted.len() <= safe_end && original[..safe_end].starts_with(&emitted),
					"phone prefix escaped: channel={channel:?}, original={original:?}, emitted={emitted:?}, first_match_start={safe_end}, wire={:?}",
					String::from_utf8_lossy(&wire),
				);
			}
		}
	}
}

#[tokio::test]
async fn phone_actual_body_matches_buffered_for_all_logical_delta_cuts() {
	let client = crate::test_helpers::policy_client();
	for text in [
		"212-555-0100",
		"+49 30 1234 5678",
		"212-555-0100123456",
		"0000000+212-555-0100,646-555-0199",
		"😀212-555-0100\u{3000}646-555-0199",
	] {
		for cut in text
			.char_indices()
			.map(|(at, _)| at)
			.chain(std::iter::once(text.len()))
		{
			let events = vec![
				delta(0, "content", &text[..cut]),
				delta(0, "content", &text[cut..]),
				done(),
			];
			let wire = Bytes::from(events.concat());
			let transports = vec![
				events,
				vec![wire.clone()],
				(0..wire.len()).map(|at| wire.slice(at..at + 1)).collect(),
			];
			for action in [VerifiedAction::Reject, VerifiedAction::Mask] {
				assert_parity(wire.clone(), transports.clone(), action, &client).await;
			}
		}
	}
}

#[tokio::test]
async fn phone_actual_body_matches_buffered_for_every_http_byte_cut() {
	let client = crate::test_helpers::policy_client();
	for (text, cut) in [("😀212-555-0100", 7), ("+49 30 1234 5678", 11)] {
		let wire = Bytes::from(
			[
				delta(0, "content", &text[..cut]),
				delta(0, "content", &text[cut..]),
				done(),
			]
			.concat(),
		);
		for action in [VerifiedAction::Reject, VerifiedAction::Mask] {
			assert_parity(wire.clone(), partitions(&wire), action, &client).await;
		}
	}
}

#[tokio::test]
async fn phone_channels_remain_independent_and_finish_without_text_flushes_all_masks() {
	let client = crate::test_helpers::policy_client();
	let wire = Bytes::from([
		event(json!([{"index":0,"delta":{"content":"212-555-","refusal":"+49 30 1234"}},{"index":1,"delta":{"content":"646-555-"}}])),
		event(json!([{"index":1,"delta":{"content":"0199"}},{"index":0,"delta":{"content":"0100","refusal":" 5678"}}])),
		event(json!([{"index":0,"delta":{},"finish_reason":"stop"},{"index":1,"delta":{},"finish_reason":"stop"}])), done(),
	].concat());
	let log = GuardrailLog::default();
	let expected = oracle(wire.clone(), PHONE, VerifiedAction::Mask)
		.await
		.1
		.unwrap();
	let output = wrap(
		input(vec![wire]),
		PHONE,
		VerifiedAction::Mask,
		&client,
		log.clone(),
		BUFFER,
	)
	.collect()
	.await
	.unwrap()
	.to_bytes();
	assert_eq!(fields(&output), expected);
	assert_eq!(
		String::from_utf8_lossy(&output)
			.matches("<PHONE_NUMBER>")
			.count(),
		3
	);
	assert_eq!(log.load_clone().unwrap().len(), 1);
	assert_eq!(checks(&client, GuardrailAction::Mask), 1);
	assert_eq!(checks(&client, GuardrailAction::Allow), 0);
	for action in [VerifiedAction::Reject, VerifiedAction::Mask] {
		let isolated = Bytes::from(
			[
				delta(0, "content", "212-"),
				delta(1, "content", "555-0100"),
				done(),
			]
			.concat(),
		);
		assert_parity(isolated.clone(), vec![vec![isolated]], action, &client).await;
	}
}

#[tokio::test]
async fn phone_maximum_raw_capture_keeps_exact_wire_and_trailers_for_invalid_candidate() {
	let client = crate::test_helpers::policy_client();
	let text = format!("😀+1{}", "\u{3000}".repeat(255));
	assert!(pii::PHONE.recognize(&text).is_empty());
	let wire = Bytes::from(
		[
			Bytes::from_static(b"\xef\xbb\xbf: phone\r\n\r\n"),
			delta(0, "content", &text),
			done(),
		]
		.concat(),
	);
	let trailers = HeaderMap::from_iter([(
		::http::HeaderName::from_static("x-phone"),
		::http::HeaderValue::from_static("complete"),
	)]);
	let upstream = agent_http::RawBody::new(http_body_util::StreamBody::new(
		futures_util::stream::iter(vec![
			Ok::<_, crate::http::Error>(Frame::data(wire.clone())),
			Ok(Frame::trailers(trailers.clone())),
		]),
	));
	let log = GuardrailLog::default();
	let output = wrap(
		upstream,
		PHONE,
		VerifiedAction::Mask,
		&client,
		log.clone(),
		BUFFER,
	)
	.collect()
	.await
	.unwrap();
	assert_eq!(output.trailers(), Some(&trailers));
	assert_eq!(output.to_bytes(), wire);
	assert_eq!(checks(&client, GuardrailAction::Allow), 1);
	assert_eq!(checks(&client, GuardrailAction::Mask), 0);
}

#[derive(Default)]
struct PhoneWake(std::sync::atomic::AtomicUsize);
impl std::task::Wake for PhoneWake {
	fn wake(self: Arc<Self>) {
		self.0.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
	}
	fn wake_by_ref(self: &Arc<Self>) {
		self.0.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
	}
}

#[tokio::test]
async fn phone_actual_rows_yield_once_per_poll_through_finish_done_and_multiple_candidates() {
	use http_body::Body as _;
	for termination in [
		"finish",
		"done",
		"four_fields",
		"four_fields_finish",
		"multiple_raw",
	] {
		let (mut chunks, action, expected_rows) = if termination.starts_with("four_fields") {
			(
				vec![event(json!([
					{"index":0,"delta":{"content":"1 1 1 1","refusal":"1 1 1 1","reasoning":"1 1 1 1","reasoning_content":"1 1 1 1"}},
					{"index":1,"delta":{"content":"1 1 1 1","refusal":"1 1 1 1","reasoning":"1 1 1 1","reasoning_content":"1 1 1 1"}}
				]))],
				VerifiedAction::Reject,
				32,
			)
		} else if termination == "multiple_raw" {
			(
				vec![delta(0, "content", "212-555-0100,+49 30 1234 5678")],
				VerifiedAction::Mask,
				5,
			)
		} else {
			(
				vec![event(json!([
					{"index":0,"delta":{"content":"+49 30 1234 5678","refusal":"+49 30 1234 5678"}},
					{"index":1,"delta":{"content":"+49 30 1234 5678","refusal":"+49 30 1234 5678"}}
				]))],
				VerifiedAction::Mask,
				16,
			)
		};
		if matches!(termination, "finish" | "four_fields_finish") {
			chunks.push(event(json!([{"index":0,"delta":{},"finish_reason":"stop"},{"index":1,"delta":{},"finish_reason":"stop"}])));
		} else {
			chunks.push(done());
		}
		let wire = Bytes::from(chunks.concat());
		let expected = oracle(wire.clone(), PHONE, action).await.1.unwrap();
		let client = crate::test_helpers::policy_client();
		let mut body = wrap(
			input(vec![wire]),
			PHONE,
			action,
			&client,
			GuardrailLog::default(),
			BUFFER,
		);
		let wake = Arc::new(PhoneWake::default());
		let waker = std::task::Waker::from(wake.clone());
		let mut cx = Context::from_waker(&waker);
		let mut output = Vec::new();
		let mut rows = 0;
		let mut polls = 0;
		loop {
			polls += 1;
			assert!(polls < 1000, "terminal state must advance");
			let before = pii::phone_evaluated_rows();
			let wake_before = wake.0.load(std::sync::atomic::Ordering::Relaxed);
			let result = Pin::new(&mut body).poll_frame(&mut cx);
			let evaluated = pii::phone_evaluated_rows() - before;
			assert!(
				evaluated <= 1,
				"{termination}: {evaluated} actual evaluator rows ran in one body poll"
			);
			rows += evaluated;
			if evaluated == 1 {
				assert!(result.is_pending(), "a real row must cooperatively yield");
			}
			match result {
				Poll::Pending => assert!(
					wake.0.load(std::sync::atomic::Ordering::Relaxed) > wake_before,
					"ready in-memory input needs a registered wake to resume"
				),
				Poll::Ready(Some(frame)) => output.extend_from_slice(&frame.unwrap().into_data().unwrap()),
				Poll::Ready(None) => break,
			}
		}
		assert_eq!(rows, expected_rows, "{termination}");
		assert_eq!(fields(&Bytes::from(output)), expected);
	}
}

struct HeldPhone {
	data: Option<Bytes>,
	dropped: Arc<std::sync::atomic::AtomicUsize>,
}
impl http_body::Body for HeldPhone {
	type Data = Bytes;
	type Error = crate::http::Error;
	fn poll_frame(
		mut self: Pin<&mut Self>,
		_: &mut Context<'_>,
	) -> Poll<Option<Result<Frame<Bytes>, Self::Error>>> {
		self.data.take().map_or(Poll::Pending, |bytes| {
			Poll::Ready(Some(Ok(Frame::data(bytes))))
		})
	}
}
impl Drop for HeldPhone {
	fn drop(&mut self) {
		self
			.dropped
			.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
	}
}

#[tokio::test]
async fn phone_cancellation_during_actual_row_drops_owner_without_partial_output_or_verdict() {
	use http_body::Body as _;
	for action in [VerifiedAction::Reject, VerifiedAction::Mask] {
		let dropped = Arc::new(std::sync::atomic::AtomicUsize::new(0));
		let upstream = agent_http::RawBody::new(HeldPhone {
			data: Some(Bytes::from(
				[delta(0, "content", "+49 30 1234 5678"), done()].concat(),
			)),
			dropped: dropped.clone(),
		});
		let client = crate::test_helpers::policy_client();
		let log = GuardrailLog::default();
		let mut body = wrap(upstream, PHONE, action, &client, log.clone(), BUFFER);
		let mut cx = Context::from_waker(futures_util::task::noop_waker_ref());
		let initial = pii::phone_evaluated_rows();
		for attempt in 0..20 {
			assert!(
				Pin::new(&mut body).poll_frame(&mut cx).is_pending(),
				"no output before whole-candidate completion"
			);
			if pii::phone_evaluated_rows() > initial {
				break;
			}
			assert!(attempt < 19, "actual evaluation must start");
		}
		assert_eq!(pii::phone_evaluated_rows() - initial, 1);
		assert_eq!(dropped.load(std::sync::atomic::Ordering::Relaxed), 0);
		drop(body);
		assert_eq!(dropped.load(std::sync::atomic::Ordering::Relaxed), 1);
		assert!(log.load_clone().unwrap_or_default().is_empty());
		for outcome in [
			GuardrailAction::Allow,
			GuardrailAction::Mask,
			GuardrailAction::Reject,
		] {
			assert_eq!(checks(&client, outcome), 0);
		}
	}
}

#[tokio::test]
async fn phone_errors_discard_candidates_and_metadata_only_stream_has_no_verdict() {
	for bad in [
		Bytes::from_static(b"data: {broken}\n\n"),
		Bytes::from_static(
			b"data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"a\",\"content\":\"b\"}}]}\n\n",
		),
	] {
		let client = crate::test_helpers::policy_client();
		let log = GuardrailLog::default();
		let mut body = wrap(
			input(vec![delta(0, "content", "+49 30 1234"), bad]),
			PHONE,
			VerifiedAction::Mask,
			&client,
			log.clone(),
			BUFFER,
		);
		assert!(body.frame().await.unwrap().is_err());
		assert!(body.frame().await.is_none());
		assert!(log.load_clone().unwrap_or_default().is_empty());
		for outcome in [
			GuardrailAction::Allow,
			GuardrailAction::Mask,
			GuardrailAction::Reject,
		] {
			assert_eq!(checks(&client, outcome), 0);
		}
	}
	let client = crate::test_helpers::policy_client();
	let log = GuardrailLog::default();
	let wire = Bytes::from(
		[
			event(json!([{"index":0,"delta":{"role":"assistant"},"finish_reason":"stop"}])),
			done(),
		]
		.concat(),
	);
	assert_eq!(
		wrap(
			input(vec![wire.clone()]),
			PHONE,
			VerifiedAction::Mask,
			&client,
			log.clone(),
			BUFFER
		)
		.collect()
		.await
		.unwrap()
		.to_bytes(),
		wire
	);
	assert!(log.load_clone().unwrap_or_default().is_empty());
	assert_eq!(checks(&client, GuardrailAction::Allow), 0);
}

#[tokio::test]
async fn phone_dense_candidate_at_small_source_budget_is_independent_of_delta_grouping() {
	const SMALL_BUFFER: usize = 4096;
	let dense = "20 ".repeat(85);
	assert_eq!(
		pii::PHONE.recognize(&dense).len(),
		15,
		"established actual-library cost fixture"
	);
	let first = format!("{dense}{}", "safe!".repeat(500));
	let continuation = "safe!".repeat(220);
	let canonical = Bytes::from(
		[
			delta(0, "content", &first),
			delta(0, "content", &continuation),
			done(),
		]
		.concat(),
	);
	let expected = oracle(canonical, PHONE, VerifiedAction::Mask)
		.await
		.1
		.unwrap();
	let client = crate::test_helpers::policy_client();
	for grouped in [false, true] {
		let mut events = if grouped {
			vec![delta(0, "content", &first)]
		} else {
			first
				.as_bytes()
				.chunks(350)
				.map(|chunk| delta(0, "content", std::str::from_utf8(chunk).unwrap()))
				.collect()
		};
		events.push(delta(0, "content", &continuation));
		events.push(done());
		assert!(events.iter().all(|event| event.len() < SMALL_BUFFER));
		let wire = Bytes::from(events.concat());
		for transport in [events, vec![wire]] {
			let log = GuardrailLog::default();
			let output = wrap(
				input(transport),
				PHONE,
				VerifiedAction::Mask,
				&client,
				log.clone(),
				SMALL_BUFFER,
			)
			.collect()
			.await
			.unwrap()
			.to_bytes();
			assert_eq!(fields(&output), expected);
			assert_eq!(
				String::from_utf8_lossy(&output)
					.matches("<PHONE_NUMBER>")
					.count(),
				15
			);
			let entries = log.load_clone().unwrap();
			assert_eq!(entries.len(), 1);
			assert_eq!(entries[0].action, GuardrailAction::Mask);
		}
	}
	assert_eq!(checks(&client, GuardrailAction::Mask), 4);
	assert_eq!(checks(&client, GuardrailAction::Allow), 0);
	assert_eq!(checks(&client, GuardrailAction::Reject), 0);
}
