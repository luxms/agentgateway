use http_body_util::BodyExt as _;
use serde_json::json;

use super::sin_tests::{checks, delta, done, event, fields, input, partitions};
use super::*;
use crate::llm::policy::pii::Recognizer;
use crate::llm::policy::{ResponseGuardKind, buffered_chat, pii};

const NAMES: [&str; 5] = ["ssn", "caSin", "creditCard", "email", "phoneNumber"];
const FIXTURES: [&str; 5] = [
	"000-00-0000",
	"000-000-000",
	"4111111111111111",
	"a@b.c",
	"212-555-0100",
];
const BUFFER: usize = 65_536;

fn guard(names: &[&str]) -> ResponseGuard {
	let rules: Vec<_> = names.iter().map(|name| json!({"builtin":name})).collect();
	serde_json::from_value(json!({"regex":{"action":"reject","rules":rules}})).unwrap()
}
fn wrap_set(
	inner: agent_http::RawBody,
	names: &[&str],
	client: &PolicyClient,
	log: GuardrailLog,
	limit: usize,
) -> agent_http::RawBody {
	let guard = guard(names);
	let capability = guard
		.verified_builtin()
		.expect("reviewed Reject set must be admitted");
	GuardedSseBody::verified_builtin(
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
async fn full_guard_oracle(wire: Bytes, names: &[&str]) -> GuardrailAction {
	let limit = wire.len().saturating_mul(2).max(BUFFER);
	let mut body = input(vec![wire]);
	let mut collected = buffered_chat::collect(&mut body, limit).await.unwrap();
	let guard = guard(names);
	let ResponseGuardKind::Regex(rules) = guard.kind else {
		unreachable!()
	};
	Policy::apply_regex_response(
		&mut collected.response,
		&rules,
		&guard.rejection,
		&guard.scope,
	)
	.unwrap()
}
fn first_match(name: &str, text: &str) -> Option<usize> {
	let hits = match name {
		"ssn" => pii::SSN.recognize(text),
		"caSin" => pii::CA_SIN.recognize(text),
		"creditCard" => pii::CC.recognize(text),
		"email" => pii::EMAIL.recognize(text),
		"phoneNumber" => pii::PHONE.recognize(text),
		_ => unreachable!(),
	};
	hits.into_iter().map(|hit| hit.start).min()
}
fn assert_private_prefix(wire: &Bytes, output: &Bytes, names: &[&str]) {
	let original = fields(wire);
	for (channel, emitted) in fields(output) {
		let source = original
			.get(&channel)
			.expect("output channel must exist in original");
		let first = names
			.iter()
			.filter_map(|name| first_match(name, source))
			.min()
			.unwrap_or(source.len());
		assert!(
			emitted.len() <= first && source[..first].starts_with(&emitted),
			"released protected prefix: channel={channel:?} source={source:?} output={emitted:?} first={first}"
		);
	}
}
async fn assert_wire(
	wire: Bytes,
	names: &[&str],
	transports: Vec<Vec<Bytes>>,
	client: &PolicyClient,
	limit: usize,
) {
	let expected = full_guard_oracle(wire.clone(), names).await;
	for transport in transports {
		let log = GuardrailLog::default();
		let output = wrap_set(input(transport), names, client, log.clone(), limit)
			.collect()
			.await
			.unwrap()
			.to_bytes();
		assert_eq!(
			String::from_utf8_lossy(&output).contains("guardrail_blocked"),
			expected == GuardrailAction::Reject,
			"names={names:?} wire={:?}",
			String::from_utf8_lossy(&wire)
		);
		if expected == GuardrailAction::Allow {
			assert_eq!(output, wire);
		} else {
			assert_private_prefix(&wire, &output, names);
		}
		let entries = log.load_clone().unwrap();
		assert_eq!(entries.len(), 1, "one outcome for the complete Regex guard");
		assert_eq!(entries[0].action, expected);
	}
}

#[tokio::test]
async fn reject_set_all_31_subsets_match_one_complete_guard_with_isolated_witnesses() {
	for (owner, text) in FIXTURES.iter().enumerate() {
		for (index, name) in NAMES.iter().enumerate() {
			assert_eq!(
				first_match(name, text).is_some(),
				index == owner,
				"isolated fixture {text:?} unexpectedly selected by {name}"
			);
		}
	}
	let client = crate::test_helpers::policy_client();
	for bits in 1u8..32 {
		let names: Vec<_> = NAMES
			.iter()
			.enumerate()
			.filter_map(|(index, name)| ((bits & (1 << index)) != 0).then_some(*name))
			.collect();
		for text in FIXTURES.into_iter().chain(["safe words! no identifiers!"]) {
			let events = vec![delta(0, "content", text), done()];
			let wire = Bytes::from(events.concat());
			assert_wire(
				wire.clone(),
				&names,
				vec![events, vec![wire]],
				&client,
				BUFFER,
			)
			.await;
		}
	}
}

#[tokio::test]
async fn reject_set_rule_order_and_duplicates_keep_one_outcome_and_phone_work_count() {
	let mut reversed = NAMES.to_vec();
	reversed.reverse();
	let repeated: Vec<_> = NAMES.iter().rev().chain(NAMES.iter()).copied().collect();
	for text in FIXTURES.into_iter().chain(["safe words!"]) {
		let client = crate::test_helpers::policy_client();
		let wire = Bytes::from([delta(0, "content", text), done()].concat());
		for names in [&NAMES[..], reversed.as_slice(), repeated.as_slice()] {
			assert_wire(
				wire.clone(),
				names,
				vec![vec![wire.clone()]],
				&client,
				BUFFER,
			)
			.await;
		}
		assert_eq!(
			checks(&client, GuardrailAction::Reject),
			if text == "safe words!" { 0 } else { 3 }
		);
		assert_eq!(
			checks(&client, GuardrailAction::Allow),
			if text == "safe words!" { 3 } else { 0 }
		);
	}
	let mut counts = Vec::new();
	for names in [&NAMES[..], repeated.as_slice()] {
		let client = crate::test_helpers::policy_client();
		let wire = Bytes::from([delta(0, "content", "+49 30 1234 5678"), done()].concat());
		let before = pii::phone_evaluated_rows();
		let output = wrap_set(
			input(vec![wire]),
			names,
			&client,
			GuardrailLog::default(),
			BUFFER,
		)
		.collect()
		.await
		.unwrap()
		.to_bytes();
		counts.push(pii::phone_evaluated_rows() - before);
		assert!(String::from_utf8_lossy(&output).contains("guardrail_blocked"));
	}
	assert_eq!(
		counts,
		[4, 4],
		"duplicate phone rule must not execute another DP"
	);
}

#[tokio::test]
async fn reject_set_logical_cuts_and_transport_boundaries_preserve_minimum_frontier() {
	let client = crate::test_helpers::policy_client();
	for text in FIXTURES
		.into_iter()
		.chain(["😀a@b.c", "0000000+212-555-0100,646-555-0199"])
	{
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
			assert_wire(
				wire.clone(),
				&NAMES,
				vec![
					events,
					vec![wire.clone()],
					(0..wire.len()).map(|at| wire.slice(at..at + 1)).collect(),
				],
				&client,
				BUFFER,
			)
			.await;
		}
	}
	for text in ["😀a@b.c", "+49 30 1234 5678"] {
		let wire = Bytes::from([delta(0, "content", text), done()].concat());
		assert_wire(wire.clone(), &NAMES, partitions(&wire), &client, BUFFER).await;
	}
}

#[derive(Default)]
struct SetWake(std::sync::atomic::AtomicUsize);
impl std::task::Wake for SetWake {
	fn wake(self: Arc<Self>) {
		self.0.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
	}
	fn wake_by_ref(self: &Arc<Self>) {
		self.0.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
	}
}

#[tokio::test]
async fn reject_set_phone_rows_yield_across_other_detectors_and_every_field_finish() {
	use http_body::Body as _;
	for finish in [false, true] {
		let mut events = vec![event(json!([
			{"index":0,"delta":{"content":"1 1 1 1","refusal":"1 1 1 1","reasoning":"1 1 1 1","reasoning_content":"1 1 1 1"}},
			{"index":1,"delta":{"content":"1 1 1 1","refusal":"1 1 1 1","reasoning":"1 1 1 1","reasoning_content":"1 1 1 1"}}
		]))];
		if finish {
			events.push(event(json!([{"index":0,"delta":{},"finish_reason":"stop"},{"index":1,"delta":{},"finish_reason":"stop"}])));
		} else {
			events.push(done());
		}
		let wire = Bytes::from(events.concat());
		assert_eq!(
			full_guard_oracle(wire.clone(), &NAMES).await,
			GuardrailAction::Allow
		);
		let client = crate::test_helpers::policy_client();
		let log = GuardrailLog::default();
		let mut body = wrap_set(
			input(vec![wire.clone()]),
			&NAMES,
			&client,
			log.clone(),
			BUFFER,
		);
		let wake = Arc::new(SetWake::default());
		let waker = std::task::Waker::from(wake.clone());
		let mut cx = Context::from_waker(&waker);
		let mut output = Vec::new();
		let mut rows = 0;
		let mut polls = 0;
		loop {
			polls += 1;
			assert!(polls < 2000, "composed finish must terminate");
			let before = pii::phone_evaluated_rows();
			let wakes = wake.0.load(std::sync::atomic::Ordering::Relaxed);
			let result = Pin::new(&mut body).poll_frame(&mut cx);
			let ran = pii::phone_evaluated_rows() - before;
			assert!(
				ran <= 1,
				"multiple actual phone rows ran in one composed body poll"
			);
			rows += ran;
			if ran == 1 {
				assert!(result.is_pending());
			}
			match result {
				Poll::Pending => assert!(wake.0.load(std::sync::atomic::Ordering::Relaxed) > wakes),
				Poll::Ready(Some(frame)) => output.extend_from_slice(&frame.unwrap().into_data().unwrap()),
				Poll::Ready(None) => break,
			}
		}
		assert_eq!(rows, 32);
		assert_eq!(output, wire);
		assert_eq!(checks(&client, GuardrailAction::Allow), 1);
		assert_eq!(checks(&client, GuardrailAction::Reject), 0);
		assert_eq!(log.load_clone().unwrap().len(), 1);
	}
}

#[tokio::test]
async fn reject_set_small_aggregate_budget_preserves_grouping_and_dedup_without_per_detector_budgets()
 {
	let client = crate::test_helpers::policy_client();
	let first = "safe! ".repeat(450);
	let continuation = "safe! ".repeat(220);
	for grouped in [false, true] {
		let mut events = if grouped {
			vec![delta(0, "content", &first)]
		} else {
			first
				.as_bytes()
				.chunks(300)
				.map(|part| delta(0, "content", std::str::from_utf8(part).unwrap()))
				.collect()
		};
		events.push(delta(0, "content", &continuation));
		events.push(done());
		let wire = Bytes::from(events.concat());
		assert_wire(
			wire.clone(),
			&NAMES,
			vec![events, vec![wire]],
			&client,
			4096,
		)
		.await;
	}
	// Synchronized members retain both the unfinished email and phone source.
	// After channel0: 561 phone + (12 SSN +12 SIN +69 card) =654 bytes.
	// While channel1 reaches x560: at most654+560+560+93=1867 retained;
	// two70-byte finite scratch allowances still fit B2048. x600 would not.
	// A third channel cannot reach its delimiter within that aggregate allowance.
	let safe = format!("{}!", "x".repeat(560));
	let repeated: Vec<_> = NAMES.iter().chain(NAMES.iter()).copied().collect();
	for names in [&NAMES[..], repeated.as_slice()] {
		let wire = Bytes::from(
			[
				delta(0, "content", &safe),
				delta(1, "content", &safe),
				done(),
			]
			.concat(),
		);
		assert_wire(wire.clone(), names, vec![vec![wire]], &client, 2048).await;
		let log = GuardrailLog::default();
		let mut body = wrap_set(
			input(vec![
				delta(0, "content", &safe),
				delta(1, "content", &safe),
				delta(2, "content", &safe),
				done(),
			]),
			names,
			&client,
			log.clone(),
			2048,
		);
		let error = body.frame().await.unwrap().unwrap_err();
		assert!(
			error.to_string().contains("budget"),
			"expected aggregate unresolved-source cap, got {error}"
		);
		assert!(body.frame().await.is_none());
		assert!(log.load_clone().unwrap_or_default().is_empty());
	}
}

struct HeldSet {
	data: Option<Bytes>,
	dropped: Arc<std::sync::atomic::AtomicUsize>,
}
impl http_body::Body for HeldSet {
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
impl Drop for HeldSet {
	fn drop(&mut self) {
		self
			.dropped
			.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
	}
}

#[tokio::test]
async fn reject_set_cancellation_and_parser_errors_never_fabricate_guard_verdicts() {
	use http_body::Body as _;
	let client = crate::test_helpers::policy_client();
	let dropped = Arc::new(std::sync::atomic::AtomicUsize::new(0));
	let upstream = agent_http::RawBody::new(HeldSet {
		data: Some(Bytes::from(
			[delta(0, "content", "+49 30 1234 5678"), done()].concat(),
		)),
		dropped: dropped.clone(),
	});
	let log = GuardrailLog::default();
	let mut body = wrap_set(upstream, &NAMES, &client, log.clone(), BUFFER);
	let mut cx = Context::from_waker(futures_util::task::noop_waker_ref());
	let before = pii::phone_evaluated_rows();
	let mut polls = 0;
	while pii::phone_evaluated_rows() == before {
		polls += 1;
		assert!(polls < 100);
		assert!(Pin::new(&mut body).poll_frame(&mut cx).is_pending());
	}
	assert_eq!(pii::phone_evaluated_rows() - before, 1);
	assert_eq!(dropped.load(std::sync::atomic::Ordering::Relaxed), 0);
	drop(body);
	assert_eq!(dropped.load(std::sync::atomic::Ordering::Relaxed), 1);
	assert!(log.load_clone().unwrap_or_default().is_empty());
	for invalid in [
		b"data: {broken}\n\n".as_slice(),
		b"data: {\"choices\":[],\"choices\":[]}\n\n".as_slice(),
	] {
		let log = GuardrailLog::default();
		let mut body = wrap_set(
			input(vec![
				delta(0, "content", "+49 30 1234"),
				Bytes::copy_from_slice(invalid),
			]),
			&NAMES,
			&client,
			log.clone(),
			BUFFER,
		);
		assert!(body.frame().await.unwrap().is_err());
		assert!(body.frame().await.is_none());
		assert!(log.load_clone().unwrap_or_default().is_empty());
	}
	assert_eq!(checks(&client, GuardrailAction::Allow), 0);
	assert_eq!(checks(&client, GuardrailAction::Reject), 0);
}

#[tokio::test]
async fn reject_set_scalar_fallback_and_choice_finish_respect_other_channel_tail_budget() {
	use futures_util::StreamExt as _;
	const LIMIT: usize = 512;
	let names = ["email", "ssn"];
	let prefix = Bytes::from(
		[
			delta(0, "content", &"😀".repeat(10)),
			delta(1, "content", &"x".repeat(229)),
			delta(1, "content", &"x".repeat(229)),
		]
		.concat(),
	);
	let finish_zero = event(json!([{"index":0,"delta":{},"finish_reason":"stop"}]));
	let finish_one = event(json!([{"index":1,"delta":{},"finish_reason":"stop"}]));
	// Choice0 retains a 12-byte UTF-8-aligned SSN tail plus its 4-byte predecessor.
	// Choice1 retains 458 unresolved email bytes and 12 SSN bytes. Its final scalar
	// fits the 13-byte finite working allowance; finishing choice0 would need16.
	let (release, wait) = tokio::sync::oneshot::channel::<Bytes>();
	let upstream = agent_http::RawBody::from_stream(
		futures_util::stream::iter(vec![Ok::<_, std::io::Error>(prefix.clone())]).chain(
			futures_util::stream::once(async move { Ok::<_, std::io::Error>(wait.await.unwrap()) }),
		),
	);
	let client = crate::test_helpers::policy_client();
	let log = GuardrailLog::default();
	let mut body = wrap_set(upstream, &names, &client, log.clone(), LIMIT);
	assert!(
		tokio::time::timeout(std::time::Duration::from_millis(50), body.frame())
			.await
			.is_err(),
		"all three text events must fit and remain held before choice finish"
	);
	release.send(finish_zero.clone()).unwrap();
	let error = body.frame().await.unwrap().unwrap_err();
	assert_eq!(error.to_string(), "built-in candidate text budget exceeded");
	assert!(body.frame().await.is_none());
	assert!(log.load_clone().unwrap_or_default().is_empty());
	assert_eq!(checks(&client, GuardrailAction::Allow), 0);
	assert_eq!(checks(&client, GuardrailAction::Reject), 0);
	// Closing the email-holding choice first frees its state. The same text and
	// source quota must then complete unchanged, proving the append boundary fits.
	let wire = Bytes::from([prefix, finish_one, finish_zero, done()].concat());
	assert_wire(wire.clone(), &names, vec![vec![wire]], &client, LIMIT).await;
}
