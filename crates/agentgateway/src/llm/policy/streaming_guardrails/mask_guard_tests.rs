use std::collections::{BTreeMap, VecDeque};
use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};

use http_body_util::BodyExt as _;
use serde_json::json;

use super::sin_tests::{checks, delta, done, event, events, fields, input, partitions};
use super::*;
use crate::llm::policy::{VerifiedBuiltinMaskGuards, buffered_chat, pii};

const BUFFER: usize = 65_536;
const NAMES: [&str; 5] = ["ssn", "caSin", "creditCard", "email", "phoneNumber"];
type Specs = Vec<Vec<&'static str>>;
type TextFields = BTreeMap<(u64, String), String>;

fn guards(specs: &Specs) -> Vec<ResponseGuard> {
	specs
		.iter()
		.enumerate()
		.map(|(index, names)| {
			let rules: Vec<_> = names.iter().map(|name| json!({"builtin":name})).collect();
			let mut value = json!({"regex":{"rules":rules}});
			// Both omitted/default Mask and explicit Mask must have identical admission.
			if index % 2 == 1 {
				value["regex"]["action"] = json!("mask");
			}
			serde_json::from_value(value).unwrap()
		})
		.collect()
}
fn configured(
	inner: agent_http::RawBody,
	specs: &Specs,
	client: &PolicyClient,
	log: GuardrailLog,
	limit: usize,
) -> GuardedSseBody {
	let guards = guards(specs);
	let capability = VerifiedBuiltinMaskGuards::from_guards(&guards).unwrap();
	GuardedSseBody::configured_verified_builtin_masks(
		inner,
		guards,
		capability,
		client.clone(),
		log,
		None,
		None,
		limit,
		None,
	)
}
fn wrap(
	inner: agent_http::RawBody,
	specs: &Specs,
	client: &PolicyClient,
	log: GuardrailLog,
	limit: usize,
) -> agent_http::RawBody {
	agent_http::RawBody::new(configured(inner, specs, client, log, limit))
}
fn actions(log: &GuardrailLog) -> Vec<GuardrailAction> {
	let entries = log.load_clone().unwrap_or_default();
	assert!(
		entries
			.iter()
			.all(|entry| entry.guard == "regex" && entry.phase == "response")
	);
	entries.into_iter().map(|entry| entry.action).collect()
}
fn assert_counts(client: &PolicyClient, expected: &[GuardrailAction]) {
	for action in [
		GuardrailAction::Allow,
		GuardrailAction::Mask,
		GuardrailAction::Reject,
		GuardrailAction::Audit,
		GuardrailAction::FailOpen,
	] {
		assert_eq!(
			checks(client, action),
			expected.iter().filter(|&&found| found == action).count() as u64
		);
	}
}
async fn oracle(wire: Bytes, specs: &Specs) -> (TextFields, Vec<GuardrailAction>) {
	let limit = wire.len().saturating_mul(4).max(BUFFER);
	let mut source = input(vec![wire]);
	let mut collected = buffered_chat::collect(&mut source, limit).await.unwrap();
	let context = crate::cel::LLMContext::from_llm_info(
		agent_llm::LLMInfo::new(Default::default(), Default::default()),
		None,
	);
	let log = GuardrailLog::default();
	let rejection = Policy::apply_response_prompt_guard(
		&crate::test_helpers::policy_client(),
		&mut collected.response,
		&HeaderMap::new(),
		&guards(specs),
		None,
		&context,
		Some(&log),
		Some(limit),
		None,
	)
	.await
	.unwrap();
	assert!(rejection.is_none());
	(fields(&collected.replay().unwrap().bytes), actions(&log))
}
async fn assert_transport(
	wire: &Bytes,
	chunks: Vec<Bytes>,
	specs: &Specs,
	expected: &(TextFields, Vec<GuardrailAction>),
	client: &PolicyClient,
	limit: usize,
) -> Bytes {
	let log = GuardrailLog::default();
	let before = [
		checks(client, GuardrailAction::Allow),
		checks(client, GuardrailAction::Mask),
	];
	let output = wrap(input(chunks), specs, client, log.clone(), limit)
		.collect()
		.await
		.unwrap()
		.to_bytes();
	assert!(
		events(&output)
			.iter()
			.all(|value| value.get("error").is_none())
	);
	assert_eq!(fields(&output), expected.0, "configured guards {specs:?}");
	assert_eq!(actions(&log), expected.1);
	for (index, action) in [GuardrailAction::Allow, GuardrailAction::Mask]
		.into_iter()
		.enumerate()
	{
		assert_eq!(
			checks(client, action) - before[index],
			expected.1.iter().filter(|&&found| found == action).count() as u64
		);
	}
	assert_eq!(checks(client, GuardrailAction::Reject), 0);
	if expected
		.1
		.iter()
		.all(|&action| action == GuardrailAction::Allow)
	{
		assert_eq!(&output, wire);
	}
	output
}

#[tokio::test]
async fn mask_guards_all_25_pairs_match_complete_ordered_guard_outcomes() {
	let client = crate::test_helpers::policy_client();
	for first in NAMES {
		for second in NAMES {
			let specs = vec![vec![first], vec![second]];
			for text in [
				"000-00-0000",
				"000-000-000",
				"4111111111111111",
				"a@b.c",
				"212-555-0100",
				"123456789@example.com",
				"😀000-00-0000 | 000-000-000 | 4111111111111111 | a@b.c | 212-555-0100!",
				"unrelated! <SSN><CA_SIN><CREDIT_CARD><EMAIL_ADDRESS><PHONE_NUMBER>",
			] {
				let chunks = vec![delta(0, "content", text), done()];
				let wire = Bytes::from(chunks.concat());
				let expected = oracle(wire.clone(), &specs).await;
				assert_transport(&wire, chunks, &specs, &expected, &client, BUFFER).await;
				assert_transport(
					&wire,
					vec![wire.clone()],
					&specs,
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
async fn mask_guards_duplicates_multirules_and_three_guards_preserve_anchored_semantics() {
	let client = crate::test_helpers::policy_client();
	for (specs, text, expected_text, expected_actions) in [
		(
			vec![vec!["ssn"], vec!["email"]],
			"123456789@example.com",
			"<SSN>@example.com",
			vec![GuardrailAction::Mask, GuardrailAction::Allow],
		),
		(
			vec![vec!["email"], vec!["ssn"]],
			"123456789@example.com",
			"<EMAIL_ADDRESS>",
			vec![GuardrailAction::Mask, GuardrailAction::Allow],
		),
		(
			vec![vec!["email"], vec!["email"], vec!["ssn"]],
			"123456789@example.com",
			"<EMAIL_ADDRESS>",
			vec![
				GuardrailAction::Mask,
				GuardrailAction::Allow,
				GuardrailAction::Allow,
			],
		),
		(
			vec![vec!["ssn", "email"], vec!["creditCard"]],
			"000-00-0000 | a@b.c | 4111111111111111",
			"<SSN> | <EMAIL_ADDRESS> | <CREDIT_CARD>",
			vec![GuardrailAction::Mask, GuardrailAction::Mask],
		),
		(
			vec![
				vec!["email", "ssn", "email"],
				vec!["caSin"],
				vec!["phoneNumber"],
			],
			"a@b.c | 000-000-000 | 212-555-0100",
			"<EMAIL_ADDRESS> | <CA_SIN> | <PHONE_NUMBER>",
			vec![
				GuardrailAction::Mask,
				GuardrailAction::Mask,
				GuardrailAction::Mask,
			],
		),
	] {
		let wire = Bytes::from([delta(0, "content", text), done()].concat());
		let expected = oracle(wire.clone(), &specs).await;
		assert_eq!(expected.0[&(0, "content".into())], expected_text);
		assert_eq!(expected.1, expected_actions);
		assert_transport(
			&wire,
			vec![wire.clone()],
			&specs,
			&expected,
			&client,
			BUFFER,
		)
		.await;
	}
}

#[tokio::test]
async fn mask_guards_semantic_and_transport_boundaries_remain_independent() {
	let client = crate::test_helpers::policy_client();
	let text = "😀123456789@example.comЖ";
	for first in NAMES {
		for second in NAMES {
			let specs = vec![vec![first], vec![second]];
			let original = Bytes::from([delta(0, "content", text), done()].concat());
			let expected = oracle(original.clone(), &specs).await;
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
				assert_transport(&wire, chunks, &specs, &expected, &client, BUFFER).await;
			}
			for transport in partitions(&original) {
				assert_transport(&original, transport, &specs, &expected, &client, BUFFER).await;
			}
		}
	}
}

#[tokio::test]
async fn mask_guards_field_barriers_and_interleaved_choice_identity_match_buffered() {
	let client = crate::test_helpers::policy_client();
	for specs in [
		vec![vec!["email"], vec!["ssn"]],
		vec![vec!["ssn"], vec!["email"], vec!["phoneNumber"]],
	] {
		let chunks = vec![
			delta(0, "content", ""),
			event(
				json!([{"index":1,"delta":{"content":"alice@","refusal":"example.com"}},{"index":0,"delta":{"content":"a@b.","refusal":"c@d.e>"}}]),
			),
			delta(0, "content", "c"),
			delta(0, "content", "om"),
			delta(0, "content", ""),
			event(json!([{"index":0,"delta":{"content":"!"},"finish_reason":"stop"}])),
			event(json!([{"index":1,"delta":{},"finish_reason":"stop"}])),
			done(),
		];
		let wire = Bytes::from(chunks.concat());
		let expected = oracle(wire.clone(), &specs).await;
		assert_eq!(expected.0[&(0, "content".into())], "<EMAIL_ADDRESS>!");
		assert_eq!(expected.0[&(1, "content".into())], "alice@");
		assert_eq!(expected.0[&(1, "refusal".into())], "example.com");
		let output = assert_transport(&wire, chunks, &specs, &expected, &client, BUFFER).await;
		let values = events(&output);
		assert_eq!(values.len(), events(&wire).len());
		assert_eq!(values[0]["choices"][0]["delta"]["content"], "");
		assert_eq!(values[3]["choices"][0]["delta"]["content"], "");
		assert_eq!(values[4]["choices"][0]["delta"]["content"], "");
		assert!(values.iter().all(|value| value["vendor"] == "preserved"));
	}
}

struct ObservedSource {
	frames: VecDeque<Result<Frame<Bytes>, crate::http::Error>>,
	finish: bool,
	wait: Option<tokio::sync::oneshot::Receiver<Result<Frame<Bytes>, crate::http::Error>>>,
	log: GuardrailLog,
	drops: Arc<Mutex<Vec<Vec<GuardrailAction>>>>,
}
impl http_body::Body for ObservedSource {
	type Data = Bytes;
	type Error = crate::http::Error;
	fn poll_frame(
		mut self: Pin<&mut Self>,
		cx: &mut Context<'_>,
	) -> Poll<Option<Result<Frame<Bytes>, Self::Error>>> {
		if let Some(frame) = self.frames.pop_front() {
			return Poll::Ready(Some(frame));
		}
		if let Some(wait) = &mut self.wait {
			return match Pin::new(wait).poll(cx) {
				Poll::Pending => Poll::Pending,
				Poll::Ready(result) => {
					self.wait = None;
					self.finish = true;
					Poll::Ready(Some(result.unwrap()))
				},
			};
		}
		if self.finish {
			Poll::Ready(None)
		} else {
			Poll::Pending
		}
	}
}
impl Drop for ObservedSource {
	fn drop(&mut self) {
		self.drops.lock().unwrap().push(actions(&self.log));
	}
}
fn observed_source(
	chunks: Vec<Bytes>,
	finish: bool,
	log: GuardrailLog,
	drops: Arc<Mutex<Vec<Vec<GuardrailAction>>>>,
) -> agent_http::RawBody {
	agent_http::RawBody::new(ObservedSource {
		frames: chunks
			.into_iter()
			.map(|data| Ok(Frame::data(data)))
			.collect(),
		finish,
		wait: None,
		log,
		drops,
	})
}

struct OuterLogObserver {
	log: GuardrailLog,
	drops: Arc<Mutex<Vec<Vec<GuardrailAction>>>>,
}
impl agent_http::BodyObserver for OuterLogObserver {}
impl Drop for OuterLogObserver {
	fn drop(&mut self) {
		self.drops.lock().unwrap().push(actions(&self.log));
	}
}

#[tokio::test]
async fn mask_guards_partial_prepared_masks_flush_before_owner_drop_without_unknown_allows() {
	let specs = vec![vec!["ssn"], vec!["email"]];
	for failure in ["cancel", "parse", "read"] {
		let client = crate::test_helpers::policy_client();
		let log = GuardrailLog::default();
		let drops = Arc::new(Mutex::new(Vec::new()));
		let (release, wait) =
			tokio::sync::oneshot::channel::<Result<Frame<Bytes>, crate::http::Error>>();
		let source = agent_http::RawBody::new(ObservedSource {
			frames: VecDeque::from([Ok(Frame::data(delta(0, "content", "a@b.c>")))]),
			finish: false,
			wait: Some(wait),
			log: log.clone(),
			drops: drops.clone(),
		});
		let outer_drops = Arc::new(Mutex::new(Vec::new()));
		let mut body = agent_http::Body::new(wrap(source, &specs, &client, log.clone(), 4096))
			.with_observer(OuterLogObserver {
				log: log.clone(),
				drops: outer_drops.clone(),
			});
		let first = tokio::time::timeout(std::time::Duration::from_secs(5), body.frame())
			.await
			.unwrap()
			.unwrap()
			.unwrap()
			.into_data()
			.unwrap();
		assert_eq!(fields(&first)[&(0, "content".into())], "<EMAIL_ADDRESS>>");
		assert!(
			actions(&log).is_empty(),
			"pure Mask guards flush in configured order at termination"
		);
		if failure == "cancel" {
			drop(body);
			drop(release);
		} else {
			let tail = if failure == "parse" {
				Ok(Frame::data(Bytes::from_static(b"data: {bad}\n\n")))
			} else {
				Err(crate::http::Error::new(std::io::Error::other(
					"upstream failed",
				)))
			};
			release.send(tail).unwrap();
			assert!(body.frame().await.unwrap().is_err());
			assert!(body.frame().await.is_none());
			drop(body);
		}
		assert_eq!(actions(&log), [GuardrailAction::Mask]);
		assert_counts(&client, &[GuardrailAction::Mask]);
		assert_eq!(
			*outer_drops.lock().unwrap(),
			vec![vec![GuardrailAction::Mask]],
			"outer managed-body observer must see flushed ledger"
		);
		assert_eq!(
			*drops.lock().unwrap(),
			vec![vec![GuardrailAction::Mask]],
			"owner must see flushed factual Mask, not an unknown earlier Allow"
		);
	}
}

#[tokio::test]
async fn mask_guards_held_semantic_changes_do_not_create_prepared_outcomes() {
	let specs = vec![vec!["ssn"], vec!["email"]];
	let client = crate::test_helpers::policy_client();
	let log = GuardrailLog::default();
	let drops = Arc::new(Mutex::new(Vec::new()));
	// Content is already semantically masked, but the same original event's
	// unfinished refusal keeps the entire event out of the prepared prefix.
	let source = observed_source(
		vec![event(
			json!([{"index":0,"delta":{"content":"a@b.c>","refusal":"private@"}}]),
		)],
		false,
		log.clone(),
		drops.clone(),
	);
	let mut body = wrap(source, &specs, &client, log.clone(), 4096);
	assert!(
		tokio::time::timeout(std::time::Duration::from_millis(50), body.frame())
			.await
			.is_err()
	);
	assert!(actions(&log).is_empty());
	drop(body);
	assert!(actions(&log).is_empty());
	assert_counts(&client, &[]);
	assert_eq!(*drops.lock().unwrap(), vec![Vec::<GuardrailAction>::new()]);
}

#[tokio::test]
async fn mask_guards_prepared_witness_uses_earliest_original_event_not_discovery_order() {
	let specs = vec![vec!["ssn"], vec!["email"]];
	let client = crate::test_helpers::policy_client();
	let log = GuardrailLog::default();
	let drops = Arc::new(Mutex::new(Vec::new()));
	// The Email effect on event1 is discovered first, but event1 stays held by
	// refusal. Later input reveals an effect belonging to event0, which can
	// prepare by itself. Only taking the first-discovered event loses this Mask.
	let chunks = vec![
		delta(0, "content", "a@"),
		event(json!([{"index":1,"delta":{"content":"b@c.d>","refusal":"unresolved@"}}])),
		delta(0, "content", "b.c>"),
	];
	let source = observed_source(chunks, false, log.clone(), drops.clone());
	let mut body = wrap(source, &specs, &client, log.clone(), 4096);
	let first = tokio::time::timeout(std::time::Duration::from_secs(5), body.frame())
		.await
		.unwrap()
		.unwrap()
		.unwrap()
		.into_data()
		.unwrap();
	assert_eq!(
		fields(&first),
		BTreeMap::from([((0, "content".into()), "<EMAIL_ADDRESS>".into())])
	);
	assert_eq!(
		events(&first).len(),
		1,
		"later original event must remain held"
	);
	assert!(actions(&log).is_empty());
	drop(body);
	assert_eq!(actions(&log), [GuardrailAction::Mask]);
	assert_counts(&client, &[GuardrailAction::Mask]);
	assert_eq!(*drops.lock().unwrap(), vec![vec![GuardrailAction::Mask]]);
}

#[tokio::test]
async fn mask_guards_success_and_empty_outcomes_flush_before_owner_finalization() {
	let specs = vec![vec!["ssn"], vec!["email"], vec!["email"]];
	for chunks in [
		vec![done()],
		vec![event(json!([])), done()],
		vec![delta(0, "content", "a@b.c>"), done()],
	] {
		let wire = Bytes::from(chunks.concat());
		let expected = oracle(wire.clone(), &specs).await;
		let client = crate::test_helpers::policy_client();
		let log = GuardrailLog::default();
		let drops = Arc::new(Mutex::new(Vec::new()));
		let source = observed_source(chunks, true, log.clone(), drops.clone());
		let output = wrap(source, &specs, &client, log.clone(), 4096)
			.collect()
			.await
			.unwrap()
			.to_bytes();
		assert_eq!(fields(&output), expected.0);
		assert_eq!(actions(&log), expected.1);
		assert_counts(&client, &expected.1);
		assert_eq!(*drops.lock().unwrap(), vec![expected.1]);
	}
}

#[derive(Default)]
struct MaskWake(AtomicUsize);
impl std::task::Wake for MaskWake {
	fn wake(self: Arc<Self>) {
		self.wake_by_ref();
	}
	fn wake_by_ref(self: &Arc<Self>) {
		self.0.fetch_add(1, Ordering::Relaxed);
	}
}
#[tokio::test]
async fn mask_guards_duplicate_phone_work_is_ordered_and_yields_per_actual_row() {
	use http_body::Body as _;
	let specs = vec![vec!["phoneNumber"], vec!["creditCard", "phoneNumber"]];
	for finish_choices in [false, true] {
		let mut chunks = vec![event(
			json!([{"index":0,"delta":{"content":"1 1 1 1","refusal":"1 1 1 1"}},{"index":1,"delta":{"content":"1 1 1 1","refusal":"1 1 1 1"}}]),
		)];
		if finish_choices {
			chunks.push(event(json!([{"index":0,"delta":{},"finish_reason":"stop"},{"index":1,"delta":{},"finish_reason":"stop"}])));
		}
		chunks.push(done());
		let wire = Bytes::from(chunks.concat());
		let client = crate::test_helpers::policy_client();
		let log = GuardrailLog::default();
		let mut body = wrap(input(chunks), &specs, &client, log.clone(), BUFFER);
		let wake = Arc::new(MaskWake::default());
		let waker = std::task::Waker::from(wake.clone());
		let mut cx = Context::from_waker(&waker);
		let mut output = Vec::new();
		let mut rows = 0;
		let mut finished = false;
		for _ in 0..5000 {
			let before = pii::phone_evaluated_rows();
			let wakes = wake.0.load(Ordering::Relaxed);
			let result = Pin::new(&mut body).poll_frame(&mut cx);
			let ran = pii::phone_evaluated_rows() - before;
			assert!(ran <= 1);
			rows += ran;
			if ran > 0 {
				assert!(result.is_pending());
			}
			match result {
				Poll::Pending => assert!(wake.0.load(Ordering::Relaxed) > wakes),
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
			"Mask stage duplicates cannot be deduplicated across guards"
		);
		assert_eq!(output, wire);
		assert_eq!(
			actions(&log),
			[GuardrailAction::Allow, GuardrailAction::Allow]
		);
		assert_counts(&client, &[GuardrailAction::Allow, GuardrailAction::Allow]);
	}
}

#[tokio::test]
async fn mask_guards_cancel_during_observed_pending_card_releases_without_speculative_masks() {
	use http_body::Body as _;

	use crate::llm::policy::pii::Recognizer;
	const LIMIT: usize = 768;
	let text = "4000-5000-6000-3000-1000-".repeat(4);
	assert!(pii::card_spans(&text, 0, usize::MAX).unwrap().raw.len() > LIMIT / 64);
	assert!(pii::CC.recognize(&text).is_empty());
	let data = Bytes::from([delta(0, "content", &text), done()].concat());
	let specs = vec![vec!["creditCard"], vec!["phoneNumber"]];
	let mut exercised = false;
	for padding in 0..MAX_POLL_STEPS {
		let client = crate::test_helpers::policy_client();
		let log = GuardrailLog::default();
		let drops = Arc::new(Mutex::new(Vec::new()));
		let mut chunks = vec![Bytes::new(); padding];
		chunks.push(data.clone());
		let mut body = configured(
			observed_source(chunks, false, log.clone(), drops.clone()),
			&specs,
			&client,
			log.clone(),
			LIMIT,
		);
		let mut cx = Context::from_waker(futures_util::task::noop_waker_ref());
		let before = pii::phone_evaluated_rows();
		for _ in 0..300 {
			let result = Pin::new(&mut body).poll_frame(&mut cx);
			let InspectionEngine::Chat(chat) = &body.engine else {
				panic!("actual Chat engine required")
			};
			if chat.inspection.has_pending_card() {
				assert!(result.is_pending());
				assert_eq!(pii::phone_evaluated_rows(), before);
				exercised = true;
				break;
			}
			match result {
				Poll::Pending if pii::phone_evaluated_rows() != before => break,
				Poll::Pending => {},
				other => panic!("unexpected release before pending Card cancellation: {other:?}"),
			}
		}
		drop(body);
		assert!(actions(&log).is_empty());
		assert_counts(&client, &[]);
		assert_eq!(*drops.lock().unwrap(), vec![Vec::<GuardrailAction>::new()]);
		if exercised {
			break;
		}
	}
	assert!(
		exercised,
		"test must observe real retained Card work before dropping"
	);
}

#[tokio::test]
async fn mask_guards_combined_raw_metadata_budget_is_checked_even_without_text() {
	for (specs, exact) in [
		(vec![vec!["email"], vec!["ssn"]], 384),
		(vec![vec!["email", "email"], vec!["ssn"]], 480),
	] {
		for limit in [exact - 1, exact] {
			let client = crate::test_helpers::policy_client();
			let log = GuardrailLog::default();
			let mut body = wrap(input(vec![done()]), &specs, &client, log.clone(), limit);
			if limit < exact {
				assert_eq!(
					body.frame().await.unwrap().unwrap_err().to_string(),
					"verified Chat mask metadata budget exceeded"
				);
				assert!(body.frame().await.is_none());
				assert!(actions(&log).is_empty());
				assert_counts(&client, &[]);
			} else {
				assert_eq!(body.collect().await.unwrap().to_bytes(), done());
				assert_eq!(
					actions(&log),
					[GuardrailAction::Allow, GuardrailAction::Allow]
				);
				assert_counts(&client, &[GuardrailAction::Allow, GuardrailAction::Allow]);
			}
		}
	}
}

#[tokio::test]
async fn mask_guards_share_source_and_serialization_budgets_without_unreleased_outcomes() {
	let specs = vec![vec!["email"], vec!["email"]];
	let text = "x".repeat(1800);
	let wire = Bytes::from([delta(0, "content", &text), done()].concat());
	let expected = oracle(wire.clone(), &specs).await;
	let client = crate::test_helpers::policy_client();
	assert_transport(&wire, vec![wire.clone()], &specs, &expected, &client, 4096).await;
	let client = crate::test_helpers::policy_client();
	let log = GuardrailLog::default();
	let mut body = wrap(
		input(vec![
			delta(0, "content", &text),
			delta(1, "content", &text),
			done(),
		]),
		&specs,
		&client,
		log.clone(),
		4096,
	);
	assert_eq!(
		body.frame().await.unwrap().unwrap_err().to_string(),
		"ordered Mask input budget exceeded"
	);
	assert!(body.frame().await.is_none());
	assert!(actions(&log).is_empty());
	assert_counts(&client, &[]);

	let mut value =
		json!({"choices":[{"index":0,"delta":{"content":"a@b.c a@b.c a@b.c"}}],"vendor":""});
	let base = serde_json::to_vec(&value).unwrap().len();
	value["vendor"] = json!("x".repeat(500 - base));
	assert_eq!(serde_json::to_vec(&value).unwrap().len(), 500);
	let data = Bytes::from(format!("data: {value}\n\n"));
	assert!(data.len() < 512);
	let expected = oracle(Bytes::from([data.clone(), done()].concat()), &specs).await;
	assert_eq!(expected.1, [GuardrailAction::Mask, GuardrailAction::Allow]);
	let client = crate::test_helpers::policy_client();
	let log = GuardrailLog::default();
	let mut body = wrap(input(vec![data, done()]), &specs, &client, log.clone(), 512);
	assert_eq!(
		body.frame().await.unwrap().unwrap_err().to_string(),
		"Chat stream serialized content budget exceeded"
	);
	assert!(body.frame().await.is_none());
	assert!(actions(&log).is_empty());
	assert_counts(&client, &[]);
}

#[tokio::test]
async fn mask_guards_protocol_failures_hold_originals_and_success_preserves_trailers() {
	let specs = vec![vec!["email"], vec!["phoneNumber"]];
	for invalid in [
		Bytes::from_static(b"data: {bad}\n\n"),
		Bytes::from_static(b"data: {\"choices\":[],\"choices\":[]}\n\n"),
		delta(0, "reasoning", "a@b.c"),
	] {
		let client = crate::test_helpers::policy_client();
		let log = GuardrailLog::default();
		let mut body = wrap(
			input(vec![delta(0, "content", "private@"), invalid]),
			&specs,
			&client,
			log.clone(),
			4096,
		);
		let error = body.frame().await.unwrap().unwrap_err();
		assert!(!error.to_string().contains("private@"));
		assert!(body.frame().await.is_none());
		assert!(actions(&log).is_empty());
		assert_counts(&client, &[]);
	}
	let chunks = vec![
		Bytes::from_static(b"\xef\xbb\xbf: preserved\r\n\r\n"),
		delta(0, "content", "a@b."),
		delta(0, "content", "c>"),
		done(),
	];
	let wire = Bytes::from(chunks.concat());
	let expected = oracle(wire, &specs).await;
	let trailers = HeaderMap::from_iter([(
		::http::HeaderName::from_static("x-mask-guards"),
		::http::HeaderValue::from_static("last"),
	)]);
	let mut frames: Vec<_> = chunks
		.into_iter()
		.map(|data| Ok::<_, crate::http::Error>(Frame::data(data)))
		.collect();
	frames.push(Ok(Frame::trailers(trailers.clone())));
	let client = crate::test_helpers::policy_client();
	let log = GuardrailLog::default();
	let mut body = wrap(
		agent_http::RawBody::new(http_body_util::StreamBody::new(futures_util::stream::iter(
			frames,
		))),
		&specs,
		&client,
		log.clone(),
		4096,
	);
	let mut output = Vec::new();
	let mut saw_trailers = false;
	while let Some(frame) = body.frame().await {
		let frame = frame.unwrap();
		if let Some(data) = frame.data_ref() {
			assert!(!saw_trailers);
			output.extend_from_slice(data);
		} else {
			assert_eq!(frame.trailers_ref(), Some(&trailers));
			assert!(!saw_trailers);
			saw_trailers = true;
			assert_eq!(fields(&Bytes::copy_from_slice(&output)), expected.0);
			assert!(String::from_utf8_lossy(&output).contains("[DONE]"));
		}
	}
	assert!(saw_trailers);
	assert!(output.starts_with(b"\xef\xbb\xbf: preserved\r\n\r\n"));
	assert_eq!(actions(&log), expected.1);
	assert_counts(&client, &expected.1);
}

#[tokio::test]
async fn mask_guards_cancel_during_actual_phone_row_preserves_prior_prepared_email_only() {
	use http_body::Body as _;
	let specs = vec![vec!["email"], vec!["phoneNumber"]];
	let client = crate::test_helpers::policy_client();
	let log = GuardrailLog::default();
	let drops = Arc::new(Mutex::new(Vec::new()));
	let outer_drops = Arc::new(Mutex::new(Vec::new()));
	let (release, wait) = tokio::sync::oneshot::channel();
	let source = agent_http::RawBody::new(ObservedSource {
		frames: VecDeque::from([Ok(Frame::data(delta(0, "content", "a@b.c")))]),
		finish: false,
		wait: Some(wait),
		log: log.clone(),
		drops: drops.clone(),
	});
	let mut body = agent_http::Body::new(wrap(source, &specs, &client, log.clone(), 4096))
		.with_observer(OuterLogObserver {
			log: log.clone(),
			drops: outer_drops.clone(),
		});
	let first = tokio::time::timeout(std::time::Duration::from_secs(5), body.frame())
		.await
		.unwrap()
		.unwrap()
		.unwrap()
		.into_data()
		.unwrap();
	assert_eq!(fields(&first)[&(0, "content".into())], "<EMAIL_ADDRESS>");
	assert!(actions(&log).is_empty());
	// The next candidate contains four words; cancel after one actual reverse
	// DP row, before its whole-candidate result or successful EOF can settle.
	release
		.send(Ok(Frame::data(delta(0, "content", " 1 1 1 1>"))))
		.unwrap();
	let wake = Arc::new(MaskWake::default());
	let waker = std::task::Waker::from(wake);
	let mut cx = Context::from_waker(&waker);
	let mut observed_row = false;
	for _ in 0..1000 {
		let before = pii::phone_evaluated_rows();
		let result = Pin::new(&mut body).poll_frame(&mut cx);
		let rows = pii::phone_evaluated_rows() - before;
		assert!(rows <= 1);
		assert!(
			result.is_pending(),
			"unfinished Phone candidate must stay held"
		);
		if rows == 1 {
			observed_row = true;
			break;
		}
	}
	assert!(
		observed_row,
		"cancellation must interrupt actual Phone evaluation"
	);
	assert!(drops.lock().unwrap().is_empty());
	assert!(outer_drops.lock().unwrap().is_empty());
	assert!(actions(&log).is_empty());
	drop(body);
	assert_eq!(actions(&log), [GuardrailAction::Mask]);
	assert_counts(&client, &[GuardrailAction::Mask]);
	assert_eq!(*drops.lock().unwrap(), vec![vec![GuardrailAction::Mask]]);
	assert_eq!(
		*outer_drops.lock().unwrap(),
		vec![vec![GuardrailAction::Mask]]
	);
}
