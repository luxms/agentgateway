use futures_util::StreamExt as _;
use http_body_util::BodyExt as _;
use serde_json::json;

use super::sin_tests::{checks, delta, done, event, events, fields, input, wrap};
use super::*;
use crate::llm::policy::pii::Recognizer;
use crate::llm::policy::{StreamingBuiltin, VerifiedAction, pii, streaming_finite};

const BUFFER: usize = 65_536;
const CELLS: [(StreamingBuiltin, &str, &str); 5] = [
	(StreamingBuiltin::Ssn, "<SSN>", "000-00-0000"),
	(StreamingBuiltin::CaSin, "<CA_SIN>", "000-000-000"),
	(
		StreamingBuiltin::CreditCard,
		"<CREDIT_CARD>",
		"4111111111111111",
	),
	(StreamingBuiltin::Email, "<EMAIL_ADDRESS>", "a@b.c"),
	(StreamingBuiltin::Phone, "<PHONE_NUMBER>", "212-555-0100"),
];
fn gated(before: Vec<Bytes>) -> (agent_http::RawBody, tokio::sync::oneshot::Sender<Bytes>) {
	let (release, wait) = tokio::sync::oneshot::channel();
	let stream = futures_util::stream::iter(before.into_iter().map(Ok::<_, std::io::Error>)).chain(
		futures_util::stream::once(async move { Ok::<_, std::io::Error>(wait.await.unwrap()) }),
	);
	(agent_http::RawBody::from_stream(stream), release)
}
fn content(wire: &Bytes) -> String {
	fields(wire)
		.remove(&(0, "content".to_owned()))
		.unwrap_or_default()
}

#[tokio::test]
async fn delimiter_actual_body_releases_each_real_marker_without_waiting_for_eof() {
	for (detector, _, _) in CELLS {
		let client = crate::test_helpers::policy_client();
		for (_, marker, _) in CELLS {
			for action in [VerifiedAction::Reject, VerifiedAction::Mask] {
				let (upstream, release) = gated(vec![delta(0, "content", marker)]);
				let mut body = wrap(
					upstream,
					detector,
					action,
					&client,
					GuardrailLog::default(),
					BUFFER,
				);
				let first = tokio::time::timeout(std::time::Duration::from_secs(5), body.frame())
					.await
					.expect("actual marker must be committed while provider is paused")
					.unwrap()
					.unwrap()
					.into_data()
					.unwrap();
				assert_eq!(content(&first), marker, "{detector:?} {action:?}");
				release.send(done()).unwrap();
				let rest = body.collect().await.unwrap().to_bytes();
				assert_eq!(content(&Bytes::from([first, rest].concat())), marker);
			}
		}
	}
}

#[tokio::test]
async fn delimiter_body_does_not_treat_unfinished_marker_delta_as_completion() {
	for (detector, marker, _) in CELLS {
		let client = crate::test_helpers::policy_client();
		let (upstream, release) = gated(vec![delta(0, "content", &marker[..marker.len() - 1])]);
		let mut body = wrap(
			upstream,
			detector,
			VerifiedAction::Reject,
			&client,
			GuardrailLog::default(),
			BUFFER,
		);
		assert!(
			tokio::time::timeout(std::time::Duration::from_millis(50), body.frame())
				.await
				.is_err(),
			"a delta end without actual > cannot settle the marker for {detector:?}"
		);
		release
			.send(Bytes::from([delta(0, "content", ">"), done()].concat()))
			.unwrap();
		let output = body.collect().await.unwrap().to_bytes();
		assert_eq!(content(&output), marker);
	}
}

#[tokio::test]
async fn delimiter_body_releases_safe_marker_but_holds_next_sensitive_prefix() {
	for (detector, marker, number) in CELLS {
		for action in [VerifiedAction::Reject, VerifiedAction::Mask] {
			let client = crate::test_helpers::policy_client();
			let log = GuardrailLog::default();
			let cut = number.len() / 2;
			let (upstream, release) = gated(vec![
				delta(0, "content", marker),
				delta(0, "content", &number[..cut]),
			]);
			let mut body = wrap(upstream, detector, action, &client, log.clone(), BUFFER);
			let first = tokio::time::timeout(std::time::Duration::from_secs(5), body.frame())
				.await
				.expect("safe marker must progress independently of later candidate")
				.unwrap()
				.unwrap()
				.into_data()
				.unwrap();
			assert_eq!(content(&first), marker);
			assert!(
				tokio::time::timeout(std::time::Duration::from_millis(50), body.frame())
					.await
					.is_err(),
				"candidate prefix after marker must remain held"
			);
			release
				.send(Bytes::from(
					[delta(0, "content", &format!("{}>", &number[cut..])), done()].concat(),
				))
				.unwrap();
			let rest = body.collect().await.unwrap().to_bytes();
			let output = Bytes::from([first, rest].concat());
			let text = String::from_utf8_lossy(&output);
			assert!(!text.contains(number));
			if action == VerifiedAction::Reject {
				assert_eq!(content(&output), marker);
				assert!(text.contains("guardrail_blocked"));
				assert_eq!(checks(&client, GuardrailAction::Reject), 1);
			} else {
				assert_eq!(content(&output), format!("{marker}{marker}>"));
				assert_eq!(checks(&client, GuardrailAction::Mask), 1);
			}
			assert_eq!(checks(&client, GuardrailAction::Allow), 0);
			assert_eq!(log.load_clone().unwrap().len(), 1);
		}
	}
}

#[tokio::test]
async fn delimiter_body_finalizes_number_before_greater_than_while_provider_remains_open() {
	for (detector, marker, number) in CELLS {
		for action in [VerifiedAction::Reject, VerifiedAction::Mask] {
			let client = crate::test_helpers::policy_client();
			let (upstream, release) = gated(vec![delta(0, "content", &format!("{number}>"))]);
			let mut body = wrap(
				upstream,
				detector,
				action,
				&client,
				GuardrailLog::default(),
				BUFFER,
			);
			let first = tokio::time::timeout(std::time::Duration::from_secs(5), body.frame())
				.await
				.expect("actual > must finalize existing number without EOF")
				.unwrap()
				.unwrap()
				.into_data()
				.unwrap();
			if action == VerifiedAction::Reject {
				assert!(String::from_utf8_lossy(&first).contains("guardrail_blocked"));
				assert!(content(&first).is_empty());
				assert!(body.frame().await.is_none());
				drop(release);
			} else {
				assert_eq!(content(&first), format!("{marker}>"));
				release.send(done()).unwrap();
				let rest = body.collect().await.unwrap().to_bytes();
				assert_eq!(
					content(&Bytes::from([first, rest].concat())),
					format!("{marker}>")
				);
			}
		}
	}
}

// B384 gives a real six-candidate drain quota and two Card+Phone channels.
// Two 50-byte sources retain 200 bytes across both detectors; another 50-byte
// immutable Card context and its replacement allowance still fit the same B.
const SET_BUFFER: usize = 384;
fn raw_card_chain() -> String {
	let text = "4000-5000-6000-3000-1000-".repeat(2);
	let raw = pii::card_spans(&text, 0, usize::MAX).unwrap();
	assert!(raw.raw.len() > SET_BUFFER / 64);
	assert!(raw.accepted.is_empty());
	assert!(pii::CC.recognize(&text).is_empty());
	assert!(pii::PHONE.recognize(&text).is_empty());
	assert!(
		text.len() < 68,
		"no ordinary Card width frontier before finish"
	);
	text
}
fn card_phone_body(
	inner: agent_http::RawBody,
	client: &PolicyClient,
	log: GuardrailLog,
) -> agent_http::RawBody {
	let guard: ResponseGuard = serde_json::from_value(json!({"regex":{
			"action":"reject", "rules":[{"builtin":"creditCard"},{"builtin":"phoneNumber"}]
	}}))
	.unwrap();
	let capability = guard.verified_builtin().unwrap();
	GuardedSseBody::verified_builtin(
		inner,
		guard,
		capability,
		client.clone(),
		log,
		None,
		None,
		SET_BUFFER,
		None,
	)
}
#[derive(Default)]
struct DrainWake(std::sync::atomic::AtomicUsize);
impl std::task::Wake for DrainWake {
	fn wake(self: Arc<Self>) {
		self.wake_by_ref();
	}
	fn wake_by_ref(self: &Arc<Self>) {
		self.0.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
	}
}
fn drain_card_phone(
	mut body: agent_http::RawBody,
	expected_rows: usize,
	first_raw: usize,
) -> Bytes {
	use http_body::Body as _;
	let wake = Arc::new(DrainWake::default());
	let waker = std::task::Waker::from(wake.clone());
	let mut cx = Context::from_waker(&waker);
	let mut output = Vec::new();
	let mut rows = 0;
	let mut finished = false;
	let mut terminal_rejection = false;
	for _ in 0..2000 {
		let before = pii::phone_evaluated_rows();
		let wakes = wake.0.load(std::sync::atomic::Ordering::Relaxed);
		let result = Pin::new(&mut body).poll_frame(&mut cx);
		if terminal_rejection {
			assert!(
				matches!(&result, Poll::Ready(None)),
				"rejection must be terminal"
			);
		}
		let ran = pii::phone_evaluated_rows() - before;
		assert!(
			ran <= 1,
			"Card completion must not batch multiple Phone rows"
		);
		if ran != 0 {
			if rows == 0 {
				let (calls, raw, peak) = pii::CardScanner::drain_counters();
				assert!(
					raw >= first_raw && calls >= 2,
					"Phone ran before bounded Card drain completed"
				);
				assert!(peak <= SET_BUFFER / 64);
			}
			rows += ran;
			if !result.is_pending() {
				let Poll::Ready(Some(Ok(frame))) = &result else {
					panic!("a Phone row may return only Pending or an explicit terminal rejection");
				};
				let data = frame.data_ref().expect("rejection is an SSE data frame");
				let values = events(data);
				assert_eq!(values.len(), 1);
				let value = &values[0];
				assert_eq!(value.as_object().unwrap().len(), 1);
				assert_eq!(value["error"]["type"], "guardrail_blocked");
				assert_eq!(value["error"]["code"], "guardrail_intervention");
				assert!(!String::from_utf8_lossy(data).contains("[DONE]"));
				terminal_rejection = true;
			}
		}
		match result {
			Poll::Pending => assert!(wake.0.load(std::sync::atomic::Ordering::Relaxed) > wakes),
			Poll::Ready(Some(frame)) => output.extend_from_slice(&frame.unwrap().into_data().unwrap()),
			Poll::Ready(None) => {
				finished = true;
				break;
			},
		}
	}
	assert!(finished, "all pending terminal members must drain");
	assert_eq!(rows, expected_rows);
	Bytes::from(output)
}
fn assert_card_allocation_budget() {
	let points = streaming_finite::take_allocation_observations();
	let mut terminal_resumed = false;
	for point in points {
		let scope = point.scope.expect("actual body supplied aggregate scope");
		assert_eq!(scope.budget, SET_BUFFER);
		assert!(point.retained_bytes <= scope.aggregate_retained);
		assert!(point.context_bytes <= point.allocation_limit);
		let extra_context = if scope.context_retained {
			terminal_resumed |= scope.finishing;
			assert!(point.context_bytes <= scope.aggregate_retained);
			0
		} else {
			point.context_bytes
		};
		assert!(
			scope.aggregate_retained + extra_context + point.replacement_bytes <= SET_BUFFER,
			"live source/context/replacement exceeds B: {point:?}"
		);
	}
	assert!(
		terminal_resumed,
		"fixture must observe a genuine terminal retained-context commit after a pending Card batch"
	);
}

#[tokio::test]
async fn delimiter_card_phone_terminal_drains_all_members_fields_and_choices_with_one_allow() {
	let text = raw_card_chain();
	let raw_count = pii::card_spans(&text, 0, usize::MAX).unwrap().raw.len();
	for separate_choices in [false, true] {
		for finish_choice in [false, true] {
			let choices = if separate_choices {
				json!([{"index":0,"delta":{"content":text}}, {"index":1,"delta":{"content":text}}])
			} else {
				json!([{"index":0,"delta":{"content":text,"refusal":text}}])
			};
			let mut frames = vec![event(choices)];
			if finish_choice {
				frames.push(event(
					json!([{"index":0,"delta":{},"finish_reason":"stop"}]),
				));
				if separate_choices {
					frames.push(event(
						json!([{"index":1,"delta":{},"finish_reason":"stop"}]),
					));
				}
			}
			frames.push(done());
			let wire = Bytes::from(frames.concat());
			let client = crate::test_helpers::policy_client();
			let log = GuardrailLog::default();
			pii::CardScanner::reset_drain_counters();
			streaming_finite::start_allocation_observation();
			let output = drain_card_phone(
				card_phone_body(input(frames), &client, log.clone()),
				2,
				raw_count,
			);
			assert_eq!(output, wire);
			let (_, consumed, peak) = pii::CardScanner::drain_counters();
			assert_eq!(
				consumed,
				raw_count * 2,
				"each pattern raw match consumed once across resumptions"
			);
			assert_eq!(peak, SET_BUFFER / 64, "exercise real full-quota batch");
			assert_card_allocation_budget();
			assert_eq!(checks(&client, GuardrailAction::Allow), 1);
			assert_eq!(checks(&client, GuardrailAction::Reject), 0);
			assert_eq!(log.load_clone().unwrap().len(), 1);
		}
	}
}

#[tokio::test]
async fn delimiter_card_pending_terminal_continues_to_later_phone_rejection() {
	let chain = raw_card_chain();
	let text = format!("{chain},212-555-0100");
	assert!(text.len() < 68);
	assert!(pii::CC.recognize(&text).is_empty());
	let phone = pii::PHONE.recognize(&text);
	assert_eq!(phone.len(), 1);
	assert_eq!(phone[0].matched, "212-555-0100");
	let raw_count = pii::card_spans(&text, 0, usize::MAX).unwrap().raw.len();
	assert!(raw_count > SET_BUFFER / 64);
	for finish_choice in [false, true] {
		let client = crate::test_helpers::policy_client();
		let log = GuardrailLog::default();
		let mut frames = vec![delta(0, "content", &text)];
		if finish_choice {
			frames.push(event(
				json!([{"index":0,"delta":{},"finish_reason":"stop"}]),
			));
		}
		frames.push(done());
		pii::CardScanner::reset_drain_counters();
		let output = drain_card_phone(
			card_phone_body(input(frames), &client, log.clone()),
			2,
			raw_count,
		);
		assert!(content(&output).is_empty());
		assert!(!String::from_utf8_lossy(&output).contains("212-555-0100"));
		assert!(String::from_utf8_lossy(&output).contains("guardrail_blocked"));
		assert!(!String::from_utf8_lossy(&output).contains("[DONE]"));
		assert_eq!(checks(&client, GuardrailAction::Reject), 1);
		assert_eq!(checks(&client, GuardrailAction::Allow), 0);
		assert_eq!(log.load_clone().unwrap().len(), 1);
	}
}

struct HeldDrain {
	data: Option<Bytes>,
	dropped: Arc<std::sync::atomic::AtomicUsize>,
}
impl http_body::Body for HeldDrain {
	type Data = Bytes;
	type Error = crate::http::Error;
	fn poll_frame(
		mut self: Pin<&mut Self>,
		_: &mut Context<'_>,
	) -> Poll<Option<Result<Frame<Bytes>, Self::Error>>> {
		self.data.take().map_or(Poll::Pending, |data| {
			Poll::Ready(Some(Ok(Frame::data(data))))
		})
	}
}
impl Drop for HeldDrain {
	fn drop(&mut self) {
		self
			.dropped
			.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
	}
}
#[tokio::test]
async fn delimiter_card_to_phone_pending_cancel_releases_owner_without_guard_outcome() {
	use http_body::Body as _;
	let text = raw_card_chain();
	let raw_count = pii::card_spans(&text, 0, usize::MAX).unwrap().raw.len();
	let client = crate::test_helpers::policy_client();
	let log = GuardrailLog::default();
	let dropped = Arc::new(std::sync::atomic::AtomicUsize::new(0));
	let upstream = agent_http::RawBody::new(HeldDrain {
		data: Some(Bytes::from([delta(0, "content", &text), done()].concat())),
		dropped: dropped.clone(),
	});
	let mut body = card_phone_body(upstream, &client, log.clone());
	pii::CardScanner::reset_drain_counters();
	let before = pii::phone_evaluated_rows();
	let mut cx = Context::from_waker(futures_util::task::noop_waker_ref());
	let mut saw_row = false;
	for _ in 0..2000 {
		assert!(Pin::new(&mut body).poll_frame(&mut cx).is_pending());
		if pii::phone_evaluated_rows() != before {
			saw_row = true;
			break;
		}
	}
	assert!(saw_row);
	assert_eq!(pii::phone_evaluated_rows() - before, 1);
	let (calls, raw, peak) = pii::CardScanner::drain_counters();
	assert!(calls >= 2);
	assert_eq!(raw, raw_count);
	assert_eq!(peak, SET_BUFFER / 64);
	assert_eq!(dropped.load(std::sync::atomic::Ordering::Relaxed), 0);
	drop(body);
	assert_eq!(dropped.load(std::sync::atomic::Ordering::Relaxed), 1);
	assert!(log.load_clone().unwrap_or_default().is_empty());
	assert_eq!(checks(&client, GuardrailAction::Allow), 0);
	assert_eq!(checks(&client, GuardrailAction::Reject), 0);
}
