use std::collections::BTreeMap;

use http_body_util::BodyExt as _;
use serde_json::json;

use super::sin_tests::{checks, delta, done, event, events, fields, input, partitions};
use super::*;
use crate::llm::policy::{ResponseGuardKind, buffered_chat};

const NAMES: [&str; 5] = ["ssn", "caSin", "creditCard", "email", "phoneNumber"];
const BUFFER: usize = 65_536;
type TextFields = BTreeMap<(u64, String), String>;

fn guard(names: &[&str]) -> ResponseGuard {
	let rules: Vec<_> = names.iter().map(|name| json!({"builtin":name})).collect();
	serde_json::from_value(json!({"regex":{"action":"mask","rules":rules}})).unwrap()
}
fn configured_chain(
	inner: agent_http::RawBody,
	names: &[&str],
	client: &PolicyClient,
	log: GuardrailLog,
	limit: usize,
) -> GuardedSseBody {
	let guard = guard(names);
	let capability = guard
		.verified_builtin()
		.expect("ordered built-in Mask guard must use real admitted integration");
	GuardedSseBody::configured_verified_builtin(
		inner,
		guard,
		capability,
		client.clone(),
		log,
		None,
		None,
		limit,
		None,
	)
}
fn wrap_chain(
	inner: agent_http::RawBody,
	names: &[&str],
	client: &PolicyClient,
	log: GuardrailLog,
	limit: usize,
) -> agent_http::RawBody {
	agent_http::RawBody::new(configured_chain(inner, names, client, log, limit))
}

async fn oracle(wire: Bytes, names: &[&str]) -> (GuardrailAction, TextFields) {
	// This is the existing full-response pipeline and its actual replay, not a
	// union of recognizers over the original text or a second streaming engine.
	let mut body = input(vec![wire.clone()]);
	let mut collected = buffered_chat::collect(&mut body, wire.len().saturating_mul(4).max(BUFFER))
		.await
		.unwrap();
	let guard = guard(names);
	let ResponseGuardKind::Regex(rules) = guard.kind else {
		unreachable!()
	};
	let action = Policy::apply_regex_response(
		&mut collected.response,
		&rules,
		&guard.rejection,
		&guard.scope,
	)
	.unwrap();
	(action, fields(&collected.replay().unwrap().bytes))
}
async fn assert_transport(
	wire: &Bytes,
	chunks: Vec<Bytes>,
	names: &[&str],
	expected: &(GuardrailAction, TextFields),
	client: &PolicyClient,
	limit: usize,
) -> Bytes {
	let log = GuardrailLog::default();
	let before = checks(client, expected.0);
	let output = wrap_chain(input(chunks), names, client, log.clone(), limit)
		.collect()
		.await
		.unwrap()
		.to_bytes();
	for value in events(&output) {
		assert!(
			value.get("error").is_none(),
			"unexpected guard error for {names:?}: {value}"
		);
	}
	assert_eq!(
		fields(&output),
		expected.1,
		"ordered rules {names:?}; original {:?}",
		String::from_utf8_lossy(wire)
	);
	if expected.0 == GuardrailAction::Allow {
		assert_eq!(&output, wire);
	}
	let entries = log.load_clone().unwrap();
	assert_eq!(
		entries.len(),
		1,
		"one complete guard, not one result per stage"
	);
	assert_eq!(entries[0].action, expected.0);
	assert_eq!(checks(client, expected.0), before + 1);
	output
}

#[tokio::test]
async fn ordered_mask_all_25_pairs_match_buffered_sequential_semantics() {
	let client = crate::test_helpers::policy_client();
	for first in NAMES {
		for second in NAMES {
			let names = [first, second];
			for text in [
				"000-00-0000",
				"000-000-000",
				"4111111111111111",
				"a@b.c",
				"212-555-0100",
				"123456789@example.com",
				"😀000-00-0000 | 000-000-000 | 4111111111111111 | a@b.c | 212-555-0100!",
				"unrelated words! <SSN><CA_SIN><CREDIT_CARD><EMAIL_ADDRESS><PHONE_NUMBER>",
			] {
				let chunks = vec![delta(0, "content", text), done()];
				let wire = Bytes::from(chunks.concat());
				let expected = oracle(wire.clone(), &names).await;
				assert_transport(&wire, chunks, &names, &expected, &client, BUFFER).await;
				assert_transport(
					&wire,
					vec![wire.clone()],
					&names,
					&expected,
					&client,
					BUFFER,
				)
				.await;
			}
		}
	}
}

#[tokio::test]
async fn ordered_mask_order_duplicates_and_three_stages_keep_anchored_results() {
	let client = crate::test_helpers::policy_client();
	for (names, wanted) in [
		(vec!["ssn", "email"], "<SSN>@example.com"),
		(vec!["email", "ssn"], "<EMAIL_ADDRESS>"),
		(vec!["ssn", "email", "ssn"], "<SSN>@example.com"),
		(vec!["email", "ssn", "email"], "<EMAIL_ADDRESS>"),
		(vec!["caSin", "email", "ssn"], "<CA_SIN>@example.com"),
		(vec!["email", "email", "email"], "<EMAIL_ADDRESS>"),
		(vec!["ssn", "ssn", "ssn"], "<SSN>@example.com"),
	] {
		let text = "123456789@example.com";
		let wire = Bytes::from([delta(0, "content", text), done()].concat());
		let expected = oracle(wire.clone(), &names).await;
		assert_eq!(expected.0, GuardrailAction::Mask);
		assert_eq!(expected.1[&(0, "content".to_owned())], wanted);
		for cut in 0..=text.len() {
			let chunks = vec![
				delta(0, "content", &text[..cut]),
				delta(0, "content", &text[cut..]),
				done(),
			];
			let wire = Bytes::from(chunks.concat());
			assert_transport(&wire, chunks, &names, &expected, &client, BUFFER).await;
		}
	}
}

#[tokio::test]
async fn ordered_mask_pairs_preserve_scalar_delta_and_http_partitions_independently() {
	let client = crate::test_helpers::policy_client();
	for first in NAMES {
		for second in NAMES {
			let names = [first, second];
			let text = "😀123456789@example.comЖ";
			let original = Bytes::from([delta(0, "content", text), done()].concat());
			let expected = oracle(original.clone(), &names).await;
			for cut in text
				.char_indices()
				.map(|(at, _)| at)
				.chain(std::iter::once(text.len()))
			{
				let chunks = vec![
					delta(0, "content", &text[..cut]),
					delta(0, "content", &text[cut..]),
					done(),
				];
				let wire = Bytes::from(chunks.concat());
				assert_transport(&wire, chunks, &names, &expected, &client, BUFFER).await;
			}
			let mut scalar_chunks: Vec<_> = text
				.char_indices()
				.map(|(at, c)| delta(0, "content", &text[at..at + c.len_utf8()]))
				.collect();
			scalar_chunks.push(done());
			let wire = Bytes::from(scalar_chunks.concat());
			assert_transport(&wire, scalar_chunks, &names, &expected, &client, BUFFER).await;
			// Orthogonal to logical delta cuts: every two-part HTTP byte cut and
			// the complete bytewise transport, without a redundant Cartesian product.
			for chunks in partitions(&original) {
				assert_transport(&original, chunks, &names, &expected, &client, BUFFER).await;
			}
		}
	}
}

#[tokio::test]
async fn ordered_mask_preserves_empty_and_covered_field_barriers_without_cross_channel_matches() {
	let client = crate::test_helpers::policy_client();
	for names in [
		vec!["email", "ssn"],
		vec!["ssn", "email"],
		vec!["email", "phoneNumber", "creditCard"],
	] {
		let chunks = vec![
			event(
				json!([{"index":0,"delta":{"content":"","refusal":"a@b."}}, {"index":1,"delta":{"content":"alice@"}}]),
			),
			event(
				json!([{"index":1,"delta":{"content":""}}, {"index":0,"delta":{"content":"a@b.","refusal":"c"}}]),
			),
			// The stage-one email marker belongs to the first covered content
			// event; later fully covered fields become empty but still carry
			// event order, choice identity and completion barriers.
			delta(0, "content", "c"),
			delta(0, "content", "om"),
			delta(0, "content", ""),
			delta(1, "refusal", "example.com"),
			event(json!([{"index":0,"delta":{"content":"!"},"finish_reason":"stop"}])),
			event(json!([{"index":1,"delta":{},"finish_reason":"stop"}])),
			done(),
		];
		let wire = Bytes::from(chunks.concat());
		let expected = oracle(wire.clone(), &names).await;
		assert_eq!(expected.1[&(0, "content".to_owned())], "<EMAIL_ADDRESS>!");
		assert_eq!(expected.1[&(0, "refusal".to_owned())], "<EMAIL_ADDRESS>");
		assert_eq!(expected.1[&(1, "content".to_owned())], "alice@");
		assert_eq!(expected.1[&(1, "refusal".to_owned())], "example.com");
		let output = assert_transport(&wire, chunks, &names, &expected, &client, BUFFER).await;
		let values = events(&output);
		assert_eq!(
			values.len(),
			events(&wire).len(),
			"empty projected fields do not erase wire events"
		);
		assert_eq!(values[0]["choices"][0]["delta"]["content"], "");
		assert_eq!(
			values[1]["choices"][1]["delta"]["content"],
			"<EMAIL_ADDRESS>"
		);
		assert_eq!(values[2]["choices"][0]["delta"]["content"], "");
		assert_eq!(values[3]["choices"][0]["delta"]["content"], "");
		assert_eq!(values[4]["choices"][0]["delta"]["content"], "");
		assert!(values.iter().all(|value| value["vendor"] == "preserved"));
	}
}

#[tokio::test]
async fn ordered_mask_long_open_email_and_card_components_progress_through_every_downstream_detector()
 {
	use futures_util::StreamExt as _;
	for first in ["email", "creditCard"] {
		for second in NAMES {
			let names = [first, second];
			let (before, mut after, marker) = if first == "email" {
				(
					vec![delta(0, "content", "a@b.c")],
					(0..600)
						.map(|_| delta(0, "content", ".example"))
						.collect::<Vec<_>>(),
					"<EMAIL_ADDRESS>",
				)
			} else {
				(
					(0..8)
						.map(|_| delta(0, "content", "4111-1111-1111-1111 "))
						.collect::<Vec<_>>(),
					(0..400)
						.map(|_| delta(0, "content", "4111-1111-1111-1111 "))
						.collect::<Vec<_>>(),
					"<CREDIT_CARD>",
				)
			};
			after.push(delta(0, "content", "!"));
			after.push(done());
			let wire = Bytes::from([before.concat(), after.concat()].concat());
			assert!(fields(&wire)[&(0, "content".to_owned())].len() > 4096);
			let expected = oracle(wire.clone(), &names).await;
			assert_eq!(expected.0, GuardrailAction::Mask);
			assert_eq!(
				expected.1[&(0, "content".to_owned())]
					.matches(marker)
					.count(),
				1
			);
			let client = crate::test_helpers::policy_client();
			let log = GuardrailLog::default();
			let (release, wait) = tokio::sync::oneshot::channel::<Vec<Bytes>>();
			let stream = futures_util::stream::iter(before.into_iter().map(Ok::<_, std::io::Error>))
				.chain(futures_util::stream::once(async move {
					Ok::<_, std::io::Error>(Bytes::from(wait.await.unwrap().concat()))
				}));
			let mut body = wrap_chain(
				agent_http::RawBody::from_stream(stream),
				&names,
				&client,
				log.clone(),
				4096,
			);
			let first_output = tokio::time::timeout(std::time::Duration::from_secs(5), body.frame())
				.await
				.expect("real marker must traverse downstream stage while upstream component remains open")
				.unwrap()
				.unwrap()
				.into_data()
				.unwrap();
			assert_eq!(fields(&first_output)[&(0, "content".to_owned())], marker);
			// Remaining source is many times B and arrives only after useful
			// output, so whole-response retention cannot satisfy this gate.
			release.send(after).unwrap();
			let rest = body.collect().await.unwrap().to_bytes();
			let output = Bytes::from([first_output, rest].concat());
			assert_eq!(fields(&output), expected.1, "ordered chain {names:?}");
			assert_eq!(String::from_utf8_lossy(&output).matches(marker).count(), 1);
			assert_eq!(checks(&client, GuardrailAction::Mask), 1);
			assert_eq!(checks(&client, GuardrailAction::Allow), 0);
			assert_eq!(log.load_clone().unwrap().len(), 1);
		}
	}
}

#[derive(Default)]
struct ChainWake(std::sync::atomic::AtomicUsize);
impl std::task::Wake for ChainWake {
	fn wake(self: Arc<Self>) {
		self.wake_by_ref();
	}
	fn wake_by_ref(self: &Arc<Self>) {
		self.0.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
	}
}
#[tokio::test]
async fn ordered_mask_duplicate_phone_stages_yield_one_actual_row_through_all_channel_finishes() {
	use http_body::Body as _;

	use crate::llm::policy::pii;
	let names = ["phoneNumber", "creditCard", "phoneNumber"];
	for per_choice_finish in [false, true] {
		let mut chunks = vec![event(json!([
				{"index":0,"delta":{"content":"1 1 1 1","refusal":"1 1 1 1"}},
				{"index":1,"delta":{"content":"1 1 1 1","refusal":"1 1 1 1"}}
		]))];
		if per_choice_finish {
			chunks.push(event(json!([{"index":0,"delta":{},"finish_reason":"stop"},{"index":1,"delta":{},"finish_reason":"stop"}])));
		}
		chunks.push(done());
		let wire = Bytes::from(chunks.concat());
		let expected = oracle(wire.clone(), &names).await;
		assert_eq!(expected.0, GuardrailAction::Allow);
		let client = crate::test_helpers::policy_client();
		let log = GuardrailLog::default();
		let mut body = wrap_chain(input(chunks), &names, &client, log.clone(), BUFFER);
		let wake = Arc::new(ChainWake::default());
		let waker = std::task::Waker::from(wake.clone());
		let mut cx = Context::from_waker(&waker);
		let mut rows = 0;
		let mut output = Vec::new();
		let mut finished = false;
		for _ in 0..5000 {
			let before = pii::phone_evaluated_rows();
			let wakes = wake.0.load(std::sync::atomic::Ordering::Relaxed);
			let result = Pin::new(&mut body).poll_frame(&mut cx);
			let ran = pii::phone_evaluated_rows() - before;
			assert!(
				ran <= 1,
				"different stages or channels must not batch actual Phone rows"
			);
			rows += ran;
			if ran != 0 {
				assert!(result.is_pending());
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
		assert!(finished);
		assert_eq!(
			rows, 32,
			"both ordered Phone occurrences inspect each unchanged four-word field"
		);
		assert_eq!(output, wire);
		assert_eq!(checks(&client, GuardrailAction::Allow), 1);
		assert_eq!(checks(&client, GuardrailAction::Mask), 0);
		assert_eq!(log.load_clone().unwrap().len(), 1);
	}
}

#[tokio::test]
async fn ordered_mask_errors_discard_held_source_and_trailers_follow_all_sanitized_output() {
	let names = ["email", "ssn", "phoneNumber"];
	for invalid in [
		Bytes::from_static(b"data: {broken}\n\n"),
		Bytes::from_static(b"data: {\"choices\":[],\"choices\":[]}\n\n"),
		delta(0, "reasoning", "a@b.c"),
	] {
		let client = crate::test_helpers::policy_client();
		let log = GuardrailLog::default();
		let mut body = wrap_chain(
			input(vec![delta(0, "content", "private@"), invalid]),
			&names,
			&client,
			log.clone(),
			4096,
		);
		let error = body.frame().await.unwrap().unwrap_err();
		assert!(!error.to_string().contains("private@"));
		assert!(body.frame().await.is_none());
		assert!(log.load_clone().unwrap_or_default().is_empty());
		assert_eq!(checks(&client, GuardrailAction::Allow), 0);
		assert_eq!(checks(&client, GuardrailAction::Mask), 0);
		assert_eq!(checks(&client, GuardrailAction::Reject), 0);
	}
	let chunks = vec![
		Bytes::from_static(b"\xef\xbb\xbf: keep\r\n\r\n"),
		delta(0, "content", "a@b."),
		delta(0, "content", "c"),
		done(),
	];
	let wire = Bytes::from(chunks.concat());
	let expected = oracle(wire.clone(), &names).await;
	let trailers = HeaderMap::from_iter([(
		::http::HeaderName::from_static("x-ordered"),
		::http::HeaderValue::from_static("last"),
	)]);
	let mut frames: Vec<_> = chunks
		.into_iter()
		.map(|data| Ok::<_, crate::http::Error>(Frame::data(data)))
		.collect();
	frames.push(Ok(Frame::trailers(trailers.clone())));
	let source = agent_http::RawBody::new(http_body_util::StreamBody::new(
		futures_util::stream::iter(frames),
	));
	let client = crate::test_helpers::policy_client();
	let log = GuardrailLog::default();
	let mut body = wrap_chain(source, &names, &client, log.clone(), 4096);
	let mut output = Vec::new();
	let mut saw_trailers = false;
	while let Some(frame) = body.frame().await {
		let frame = frame.unwrap();
		if let Some(data) = frame.data_ref() {
			assert!(!saw_trailers);
			output.extend_from_slice(data);
		} else {
			assert!(!saw_trailers);
			assert_eq!(frame.trailers_ref(), Some(&trailers));
			assert_eq!(fields(&Bytes::copy_from_slice(&output)), expected.1);
			assert!(String::from_utf8_lossy(&output).contains("[DONE]"));
			saw_trailers = true;
		}
	}
	assert!(saw_trailers);
	assert!(output.starts_with(b"\xef\xbb\xbf: keep\r\n\r\n"));
	assert_eq!(checks(&client, GuardrailAction::Mask), 1);
	assert_eq!(log.load_clone().unwrap().len(), 1);
}

struct PausedChain {
	frames: std::collections::VecDeque<Bytes>,
	dropped: Arc<std::sync::atomic::AtomicUsize>,
}
impl http_body::Body for PausedChain {
	type Data = Bytes;
	type Error = crate::http::Error;
	fn poll_frame(
		mut self: Pin<&mut Self>,
		_: &mut Context<'_>,
	) -> Poll<Option<Result<Frame<Bytes>, Self::Error>>> {
		self.frames.pop_front().map_or(Poll::Pending, |data| {
			Poll::Ready(Some(Ok(Frame::data(data))))
		})
	}
}
impl Drop for PausedChain {
	fn drop(&mut self) {
		self
			.dropped
			.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
	}
}
#[tokio::test]
async fn ordered_mask_cancel_during_observed_owned_card_drain_releases_source_without_verdict() {
	use http_body::Body as _;

	use crate::llm::policy::pii::{self, Recognizer};
	const LIMIT: usize = 384;
	let text = "4000-5000-6000-3000-1000-".repeat(2);
	let raw = pii::card_spans(&text, 0, usize::MAX).unwrap();
	assert!(raw.raw.len() > LIMIT / 64);
	assert!(pii::CC.recognize(&text).is_empty());
	assert!(pii::PHONE.recognize(&text).is_empty());
	let data = Bytes::from([delta(0, "content", &text), done()].concat());
	let mut exercised = false;
	// Empty upstream DATA frames change only alignment with the real fixed poll
	// budget. They neither change semantic input nor force an artificial yield.
	for padding in 0..MAX_POLL_STEPS {
		let dropped = Arc::new(std::sync::atomic::AtomicUsize::new(0));
		let mut frames = std::collections::VecDeque::from(vec![Bytes::new(); padding]);
		frames.push_back(data.clone());
		let source = agent_http::RawBody::new(PausedChain {
			frames,
			dropped: dropped.clone(),
		});
		let client = crate::test_helpers::policy_client();
		let log = GuardrailLog::default();
		let mut body = configured_chain(
			source,
			&["creditCard", "phoneNumber"],
			&client,
			log.clone(),
			LIMIT,
		);
		let mut cx = Context::from_waker(futures_util::task::noop_waker_ref());
		let before = pii::phone_evaluated_rows();
		for _ in 0..200 {
			let result = Pin::new(&mut body).poll_frame(&mut cx);
			let InspectionEngine::Chat(chat) = &body.engine else {
				panic!("actual Chat engine required")
			};
			if chat.inspection.has_pending_card() {
				assert!(
					result.is_pending(),
					"drop at a genuine cooperative body yield"
				);
				assert_eq!(
					pii::phone_evaluated_rows(),
					before,
					"Card must still own the only pending work"
				);
				exercised = true;
				break;
			}
			match result {
				Poll::Pending if pii::phone_evaluated_rows() != before => break,
				Poll::Pending => {},
				Poll::Ready(Some(frame)) => panic!(
					"unexpected release before cancellation target: {:?}",
					frame.unwrap()
				),
				Poll::Ready(None) => panic!("source remains paused"),
			}
		}
		assert_eq!(dropped.load(std::sync::atomic::Ordering::Relaxed), 0);
		drop(body);
		assert_eq!(dropped.load(std::sync::atomic::Ordering::Relaxed), 1);
		assert!(log.load_clone().unwrap_or_default().is_empty());
		for action in [
			GuardrailAction::Allow,
			GuardrailAction::Mask,
			GuardrailAction::Reject,
		] {
			assert_eq!(checks(&client, action), 0);
		}
		if exercised {
			break;
		}
	}
	assert!(
		exercised,
		"alignment search must reach an actually owned pending Card drain"
	);
}

fn assert_ordered_accounting(
	points: &[crate::llm::policy::streaming_committed_chat::OrderedSnapshot],
	limit: usize,
) {
	assert!(
		!points.is_empty(),
		"actual ownership transitions must be observed"
	);
	for point in points {
		assert_eq!(point.budget, limit);
		assert!(
			point.scanner_bytes + point.queued_bytes + point.final_output_bytes <= limit,
			"shared text budget: {point:?}"
		);
		assert!(
			point.records <= point.record_limit,
			"shared record budget: {point:?}"
		);
		assert!(
			point.edits <= point.edit_limit,
			"shared edit budget: {point:?}"
		);
		assert!(
			point.pending_cards + point.pending_phones <= 1,
			"one pending scanner operation: {point:?}"
		);
		assert_eq!(
			point.reported_work_bytes, point.actual_work_bytes,
			"actual workspace ownership: {point:?}"
		);
	}
}
fn assert_ordered_copies(
	points: &[crate::llm::policy::streaming_finite::FiniteAllocation],
	limit: usize,
) {
	assert!(!points.is_empty());
	for point in points {
		let scope = point
			.scope
			.expect("actual inner finite allocation must have global accounting scope");
		assert_eq!(scope.budget, limit);
		assert!(point.context_bytes <= point.allocation_limit);
		assert!(point.retained_bytes <= scope.aggregate_retained);
		let extra = if scope.context_retained {
			0
		} else {
			point.context_bytes
		};
		assert!(
			scope.aggregate_retained + extra + point.replacement_bytes <= limit,
			"actual copy peak: {point:?}"
		);
	}
}
#[tokio::test]
async fn ordered_mask_shared_text_records_and_actual_copy_peaks_cover_all_channels_and_retire() {
	use crate::llm::policy::{streaming_committed_chat as observed, streaming_finite};
	let first = format!("{}000-00-0000 a@b.c 212-555-0100!", "safe! ".repeat(48));
	let second = format!("{}4111-1111-1111-1111!", "safe! ".repeat(40));
	for names in [
		vec!["ssn", "email", "phoneNumber"],
		vec!["creditCard", "phoneNumber", "email"],
	] {
		for split in [false, true] {
			let mut chunks = Vec::new();
			for (index, text) in [(0, &first), (1, &second)] {
				for part in text.as_bytes().chunks(if split { 100 } else { text.len() }) {
					chunks.push(delta(index, "content", std::str::from_utf8(part).unwrap()));
				}
			}
			chunks.push(done());
			let wire = Bytes::from(chunks.concat());
			let expected = oracle(wire.clone(), &names).await;
			let client = crate::test_helpers::policy_client();
			observed::start_ordered_observation();
			streaming_finite::start_allocation_observation();
			assert_transport(&wire, chunks, &names, &expected, &client, 4096).await;
			let copies = streaming_finite::take_allocation_observations();
			let points = observed::take_ordered_observation();
			assert_ordered_accounting(&points, 4096);
			assert_ordered_copies(&copies, 4096);
			assert!(points.iter().any(|p| p.scanner_bytes > 0));
			assert!(points.iter().any(|p| p.queued_bytes > 0));
			assert!(points.iter().any(|p| p.final_output_bytes > 0));
			assert!(
				points.iter().any(|p| p.actual_work_bytes > 0),
				"real Phone workspace included"
			);
			let last = points.last().unwrap();
			assert_eq!(
				(
					last.scanner_bytes,
					last.queued_bytes,
					last.final_output_bytes,
					last.records,
					last.edits,
					last.actual_work_bytes
				),
				(0, 0, 0, 0, 0, 0),
				"terminal retirement"
			);
		}
	}
}

#[tokio::test]
async fn ordered_mask_resource_errors_distinguish_shared_source_records_and_serialized_output() {
	use crate::llm::policy::streaming_committed_chat as observed;
	let names = ["email", "email"];
	// One unresolved local part fits, but independent channels cannot each use
	// a full B for both their scanner and queued source. All SSE events fit B.
	let text = "x".repeat(1800);
	let wire = Bytes::from([delta(0, "content", &text), done()].concat());
	let expected = oracle(wire.clone(), &names).await;
	let client = crate::test_helpers::policy_client();
	assert_transport(&wire, vec![wire.clone()], &names, &expected, &client, 4096).await;
	let log = GuardrailLog::default();
	observed::start_ordered_observation();
	let mut body = wrap_chain(
		input(vec![
			delta(0, "content", &text),
			delta(1, "content", &text),
			done(),
		]),
		&names,
		&client,
		log.clone(),
		4096,
	);
	assert_eq!(
		body.frame().await.unwrap().unwrap_err().to_string(),
		"ordered Mask input budget exceeded"
	);
	assert!(body.frame().await.is_none());
	let points = observed::take_ordered_observation();
	assert_ordered_accounting(&points, 4096);
	assert!(points.iter().all(|p| p.records < p.record_limit));
	assert!(log.load_clone().unwrap_or_default().is_empty());

	// Two unresolved fields use six owner/text/barrier records; the third needs
	// nine against B512's eight-record allowance, with only three source bytes.
	let names = ["email", "ssn"];
	let chunks = vec![delta(0, "content", "x"), delta(0, "content", "x"), done()];
	let wire = Bytes::from(chunks.concat());
	let expected = oracle(wire.clone(), &names).await;
	assert_transport(&wire, chunks, &names, &expected, &client, 512).await;
	let log = GuardrailLog::default();
	observed::start_ordered_observation();
	let mut body = wrap_chain(
		input(vec![
			delta(0, "content", "x"),
			delta(0, "content", "x"),
			delta(0, "content", "x"),
			done(),
		]),
		&names,
		&client,
		log.clone(),
		512,
	);
	assert_eq!(
		body.frame().await.unwrap().unwrap_err().to_string(),
		"ordered Mask piece limit exceeded"
	);
	assert!(body.frame().await.is_none());
	let points = observed::take_ordered_observation();
	assert_ordered_accounting(&points, 512);
	assert!(
		points
			.iter()
			.all(|p| p.scanner_bytes + p.queued_bytes + p.final_output_bytes < 16)
	);
	assert!(log.load_clone().unwrap_or_default().is_empty());

	// Preserved metadata spends wire space without increasing text/match counts.
	// Three real email markers expand final JSON beyond B512 after inspection.
	let names = ["email", "email"];
	let mut value =
		json!({"choices":[{"index":0,"delta":{"content":"a@b.c a@b.c a@b.c"}}],"vendor":""});
	let base = serde_json::to_vec(&value).unwrap().len();
	value["vendor"] = json!("x".repeat(500 - base));
	assert_eq!(serde_json::to_vec(&value).unwrap().len(), 500);
	let data = Bytes::from(format!("data: {value}\n\n"));
	assert!(data.len() < 512);
	let wire = Bytes::from([data.clone(), done()].concat());
	let expected = oracle(wire, &names).await;
	assert_eq!(
		expected.1[&(0, "content".to_owned())],
		"<EMAIL_ADDRESS> <EMAIL_ADDRESS> <EMAIL_ADDRESS>"
	);
	let log = GuardrailLog::default();
	let mut body = wrap_chain(input(vec![data, done()]), &names, &client, log.clone(), 512);
	assert_eq!(
		body.frame().await.unwrap().unwrap_err().to_string(),
		"Chat stream serialized content budget exceeded"
	);
	assert!(body.frame().await.is_none());
	assert!(log.load_clone().unwrap_or_default().is_empty());
}

#[tokio::test]
async fn ordered_mask_pending_targets_and_live_phone_workspace_stay_distinct_during_other_owner_release()
 {
	use crate::llm::policy::streaming_committed_chat as observed;
	let names = ["ssn", "phoneNumber"];
	let chunks = vec![
		delta(0, "content", "+49 30 1234"),
		event(json!([{"index":1,"delta":{"content":"safe!"},"finish_reason":"stop"}])),
		delta(0, "content", " 5678>,212-555-0100>"),
		event(json!([{"index":0,"delta":{},"finish_reason":"stop"}])),
		done(),
	];
	let wire = Bytes::from(chunks.concat());
	let expected = oracle(wire.clone(), &names).await;
	let client = crate::test_helpers::policy_client();
	observed::start_ordered_observation();
	assert_transport(&wire, chunks, &names, &expected, &client, BUFFER).await;
	let points = observed::take_ordered_observation();
	assert_ordered_accounting(&points, BUFFER);
	assert!(
		points
			.iter()
			.any(|p| p.pending_phones > 0 && p.actual_work_bytes > 0)
	);
	assert!(
		points
			.iter()
			.any(|p| p.pending_phones > 0 && p.actual_work_bytes == 0),
		"pending target is not necessarily a live DP workspace"
	);
	assert_eq!(points.last().unwrap().actual_work_bytes, 0);
}
