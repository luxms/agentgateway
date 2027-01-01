use std::collections::{BTreeMap, VecDeque};
use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};

use futures_util::StreamExt as _;
use http_body_util::BodyExt as _;
use serde_json::{Value, json};

use super::sin_tests::{checks, delta, done, event, events, fields, input, partitions};
use super::*;
use crate::llm::policy::{VerifiedBuiltinSequence, buffered_chat, pii};

const BUFFER: usize = 65_536;
const FIXTURES: [(&str, &str); 5] = [
	("ssn", "000-00-0000"),
	("caSin", "000-000-000"),
	("creditCard", "4111111111111111"),
	("email", "a@b.c"),
	("phoneNumber", "212-555-0100"),
];
type TextFields = BTreeMap<(u64, String), String>;
fn spec(action: &str, names: &[&str], label: &str) -> Value {
	let rules: Vec<_> = names.iter().map(|name| json!({"builtin":name})).collect();
	json!({"regex":{"action":action,"rules":rules},"rejection":{"status":451,"body":label}})
}
fn configured(
	source: agent_http::RawBody,
	specs: &Value,
	client: &PolicyClient,
	log: GuardrailLog,
	limit: usize,
) -> GuardedSseBody {
	let guards: Vec<ResponseGuard> = serde_json::from_value(specs.clone()).unwrap();
	let capability =
		VerifiedBuiltinSequence::from_guards(&guards).expect("reviewed builtin sequence must compile");
	GuardedSseBody::configured_verified_builtin_sequence(
		source,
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
	source: agent_http::RawBody,
	specs: &Value,
	client: &PolicyClient,
	log: GuardrailLog,
	limit: usize,
) -> agent_http::RawBody {
	agent_http::RawBody::new(configured(source, specs, client, log, limit))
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
		GuardrailAction::Audit,
		GuardrailAction::Reject,
		GuardrailAction::FailOpen,
	] {
		assert_eq!(
			checks(client, action),
			expected.iter().filter(|&&entry| entry == action).count() as u64
		);
	}
}
struct Expected {
	text: TextFields,
	actions: Vec<GuardrailAction>,
	rejection: Option<String>,
}
async fn oracle(wire: Bytes, specs: &Value) -> Expected {
	let limit = wire.len().saturating_mul(4).max(BUFFER);
	let mut source = input(vec![wire]);
	let mut collected = buffered_chat::collect(&mut source, limit).await.unwrap();
	let context = crate::cel::LLMContext::from_llm_info(
		agent_llm::LLMInfo::new(Default::default(), Default::default()),
		None,
	);
	let log = GuardrailLog::default();
	let guards: Vec<ResponseGuard> = serde_json::from_value(specs.clone()).unwrap();
	let rejection = Policy::apply_response_prompt_guard(
		&crate::test_helpers::policy_client(),
		&mut collected.response,
		&HeaderMap::new(),
		&guards,
		None,
		&context,
		Some(&log),
		Some(limit),
		None,
	)
	.await
	.unwrap();
	let rejection = if let Some(rejection) = rejection {
		Some(
			String::from_utf8(
				rejection
					.into_body()
					.collect()
					.await
					.unwrap()
					.to_bytes()
					.to_vec(),
			)
			.unwrap(),
		)
	} else {
		None
	};
	Expected {
		text: fields(&collected.replay().unwrap().bytes),
		actions: actions(&log),
		rejection,
	}
}
fn assert_error(output: &Bytes, label: &str) {
	let values = events(output);
	let errors: Vec<_> = values
		.iter()
		.filter(|value| value.get("error").is_some())
		.collect();
	assert_eq!(
		errors,
		vec![
			&json!({"error":{"type":"guardrail_blocked","code":"guardrail_intervention","message":label}})
		]
	);
	assert_eq!(values.last(), errors.first().copied());
	assert!(!String::from_utf8_lossy(output).contains("[DONE]"));
}
async fn assert_transport(
	wire: &Bytes,
	chunks: Vec<Bytes>,
	specs: &Value,
	expected: &Expected,
	client: &PolicyClient,
	limit: usize,
) -> Bytes {
	let log = GuardrailLog::default();
	let kinds = [
		GuardrailAction::Allow,
		GuardrailAction::Mask,
		GuardrailAction::Audit,
		GuardrailAction::Reject,
	];
	let before = kinds.map(|action| checks(client, action));
	let output = wrap(input(chunks), specs, client, log.clone(), limit)
		.collect()
		.await
		.unwrap()
		.to_bytes();
	if let Some(label) = &expected.rejection {
		assert_error(&output, label);
		assert!(
			fields(&output).values().all(String::is_empty),
			"held rejection fixtures start at the first protected scalar"
		);
	} else {
		assert!(
			events(&output)
				.iter()
				.all(|value| value.get("error").is_none())
		);
		assert_eq!(fields(&output), expected.text, "sequence {specs}");
		if !expected.actions.contains(&GuardrailAction::Mask) {
			assert_eq!(&output, wire);
		}
	}
	assert_eq!(actions(&log), expected.actions, "sequence {specs}");
	for (index, action) in kinds.into_iter().enumerate() {
		assert_eq!(
			checks(client, action) - before[index],
			expected
				.actions
				.iter()
				.filter(|&&entry| entry == action)
				.count() as u64
		);
	}
	output
}

#[tokio::test]
async fn mixed_guards_all_ordered_detector_pairs_and_action_boundaries_match_full_guard_loop() {
	let client = crate::test_helpers::policy_client();
	for (first, first_text) in FIXTURES {
		for (second, second_text) in FIXTURES {
			for (a, b) in [
				("mask", "reject"),
				("reject", "mask"),
				("mask", "audit"),
				("audit", "mask"),
				("reject", "audit"),
				("audit", "reject"),
				("audit", "audit"),
			] {
				let specs = json!([spec(a, &[first], "first"), spec(b, &[second], "second")]);
				for text in [first_text, second_text, "123456789@example.com"] {
					let chunks = vec![delta(0, "content", text), done()];
					let wire = Bytes::from(chunks.concat());
					let expected = oracle(wire.clone(), &specs).await;
					let output = assert_transport(&wire, chunks, &specs, &expected, &client, BUFFER).await;
					if expected.rejection.is_some() {
						assert!(
							fields(&output).values().all(String::is_empty),
							"single held event cannot expose its rejected text"
						);
					}
				}
			}
		}
	}
}

#[tokio::test]
async fn mixed_guards_transformed_views_and_logical_transport_boundaries_preserve_anchored_results()
{
	let client = crate::test_helpers::policy_client();
	for (specs, text, expected_text, expected_actions, expected_rejection) in [
		(
			json!([
				spec("mask", &["email"], "mask"),
				spec("reject", &["email"], "reject")
			]),
			"a@b.c",
			"<EMAIL_ADDRESS>",
			vec![GuardrailAction::Mask, GuardrailAction::Allow],
			None,
		),
		(
			json!([
				spec("mask", &["ssn"], "mask"),
				spec("audit", &["email"], "audit"),
				spec("reject", &["creditCard"], "reject")
			]),
			"123456789@example.com",
			"<SSN>@example.com",
			vec![
				GuardrailAction::Mask,
				GuardrailAction::Allow,
				GuardrailAction::Allow,
			],
			None,
		),
		(
			json!([
				spec("audit", &["email", "email"], "audit"),
				spec("mask", &["email"], "mask"),
				spec("audit", &["email"], "after")
			]),
			"a@b.c",
			"<EMAIL_ADDRESS>",
			vec![
				GuardrailAction::Audit,
				GuardrailAction::Mask,
				GuardrailAction::Allow,
			],
			None,
		),
		(
			json!([
				spec("reject", &["email"], "first"),
				spec("mask", &["email"], "skip")
			]),
			"a@b.c",
			"a@b.c",
			vec![GuardrailAction::Reject],
			Some("first"),
		),
	] {
		let original = Bytes::from([delta(0, "content", text), done()].concat());
		let expected = oracle(original.clone(), &specs).await;
		assert_eq!(expected.text[&(0, "content".into())], expected_text);
		assert_eq!(expected.actions, expected_actions);
		assert_eq!(expected.rejection.as_deref(), expected_rejection);
		for cut in 0..=text.len() {
			let chunks = vec![
				delta(0, "content", &text[..cut]),
				delta(0, "content", &text[cut..]),
				done(),
			];
			let wire = Bytes::from(chunks.concat());
			assert_transport(&wire, chunks, &specs, &expected, &client, BUFFER).await;
		}
		for chunks in partitions(&original) {
			assert_transport(&original, chunks, &specs, &expected, &client, BUFFER).await;
		}
	}
}

fn gated(
	before: Vec<Bytes>,
) -> (
	agent_http::RawBody,
	tokio::sync::oneshot::Sender<Vec<Bytes>>,
) {
	let (release, wait) = tokio::sync::oneshot::channel::<Vec<Bytes>>();
	let frames = futures_util::stream::iter(before.into_iter().map(Ok::<_, std::io::Error>)).chain(
		futures_util::stream::once(async move {
			Ok::<_, std::io::Error>(Bytes::from(wait.await.unwrap().concat()))
		}),
	);
	(agent_http::RawBody::from_stream(frames), release)
}

#[tokio::test]
async fn mixed_guards_later_rejection_waits_for_late_earlier_mask_audit_and_configured_reject() {
	for prior in ["mask", "audit", "reject"] {
		for hit in [false, true] {
			let specs = json!([
				spec(prior, &["ssn"], "earlier"),
				spec("reject", &["email"], "later"),
				spec("mask", &["creditCard"], "skip")
			]);
			let before = vec![delta(0, "content", "a@b.c>")];
			let after = vec![
				delta(1, "refusal", if hit { "000-00-0000>" } else { "safe!" }),
				done(),
			];
			let wire = Bytes::from([before.concat(), after.concat()].concat());
			let expected = oracle(wire, &specs).await;
			let client = crate::test_helpers::policy_client();
			let log = GuardrailLog::default();
			let (source, release) = gated(before);
			let mut body = wrap(source, &specs, &client, log.clone(), 4096);
			assert!(
				tokio::time::timeout(std::time::Duration::from_millis(50), body.frame())
					.await
					.is_err(),
				"fixed rejection body is not enough while earlier outcome remains unknown"
			);
			assert!(actions(&log).is_empty());
			release.send(after).unwrap();
			let output = body.collect().await.unwrap().to_bytes();
			assert_error(&output, expected.rejection.as_deref().unwrap());
			assert!(fields(&output).values().all(String::is_empty));
			assert_eq!(actions(&log), expected.actions);
			assert_counts(&client, &expected.actions);
		}
	}
}

#[tokio::test]
async fn mixed_guards_fully_known_prior_positive_outcomes_allow_rejection_without_provider_eof() {
	for prior in ["mask", "audit"] {
		let specs = json!([
			spec(prior, &["ssn"], "prior"),
			spec("reject", &["email"], "winner")
		]);
		let (source, release) = gated(vec![delta(0, "content", "000-00-0000> a@b.c>")]);
		let client = crate::test_helpers::policy_client();
		let log = GuardrailLog::default();
		let mut body = wrap(source, &specs, &client, log.clone(), 4096);
		let frame = tokio::time::timeout(std::time::Duration::from_secs(5), body.frame())
			.await
			.expect("all visited outcomes are already final")
			.unwrap()
			.unwrap()
			.into_data()
			.unwrap();
		assert_error(&frame, "winner");
		assert!(fields(&frame).values().all(String::is_empty));
		assert!(body.frame().await.is_none());
		let expected = [
			if prior == "mask" {
				GuardrailAction::Mask
			} else {
				GuardrailAction::Audit
			},
			GuardrailAction::Reject,
		];
		assert_eq!(actions(&log), expected);
		assert_counts(&client, &expected);
		assert!(
			release.send(vec![done()]).is_err(),
			"decisive rejection drops provider owner"
		);
	}
}

#[tokio::test]
async fn mixed_guards_late_earlier_reject_discards_prepared_downstream_semantic_outcomes() {
	for after in ["mask", "audit"] {
		let specs = json!([
			spec("reject", &["ssn"], "first"),
			spec(after, &["email"], "downstream")
		]);
		let (source, release) = gated(vec![delta(0, "content", "a@b.c>")]);
		let client = crate::test_helpers::policy_client();
		let log = GuardrailLog::default();
		let mut body = wrap(source, &specs, &client, log.clone(), 4096);
		let first = tokio::time::timeout(std::time::Duration::from_secs(5), body.frame())
			.await
			.unwrap()
			.unwrap()
			.unwrap()
			.into_data()
			.unwrap();
		assert_eq!(
			fields(&first)[&(0, "content".into())],
			if after == "mask" {
				"<EMAIL_ADDRESS>>"
			} else {
				"a@b.c>"
			}
		);
		assert!(actions(&log).is_empty());
		release
			.send(vec![delta(1, "content", "000-00-0000>"), done()])
			.unwrap();
		let rest = body.collect().await.unwrap().to_bytes();
		assert_error(&rest, "first");
		assert_eq!(actions(&log), [GuardrailAction::Reject]);
		assert_counts(&client, &[GuardrailAction::Reject]);
	}
}

struct Observed {
	frames: VecDeque<Result<Frame<Bytes>, crate::http::Error>>,
	wait: Option<tokio::sync::oneshot::Receiver<Result<Frame<Bytes>, crate::http::Error>>>,
	finish: bool,
	log: GuardrailLog,
	drops: Arc<Mutex<Vec<Vec<GuardrailAction>>>>,
}
impl http_body::Body for Observed {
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
impl Drop for Observed {
	fn drop(&mut self) {
		self.drops.lock().unwrap().push(actions(&self.log));
	}
}

#[tokio::test]
async fn mixed_guards_abort_publishes_only_reachable_audit_and_prepared_mask_evidence() {
	for (specs, expected, masked) in [
		(
			json!([
				spec("reject", &["ssn"], "prior"),
				spec("mask", &["email"], "later")
			]),
			vec![],
			true,
		),
		(
			json!([
				spec("audit", &["ssn"], "prior"),
				spec("mask", &["email"], "later")
			]),
			vec![GuardrailAction::Mask],
			true,
		),
		(
			json!([
				spec("mask", &["email"], "prior"),
				spec("reject", &["ssn"], "later")
			]),
			vec![GuardrailAction::Mask],
			true,
		),
		(
			json!([
				spec("reject", &["ssn"], "prior"),
				spec("audit", &["email"], "later")
			]),
			vec![],
			false,
		),
		(
			json!([
				spec("audit", &["email"], "prior"),
				spec("reject", &["ssn"], "later")
			]),
			vec![GuardrailAction::Audit],
			false,
		),
		(
			json!([spec("audit", &["email"], "only")]),
			vec![GuardrailAction::Audit],
			false,
		),
	] {
		for failure in ["cancel", "read", "parse"] {
			let client = crate::test_helpers::policy_client();
			let log = GuardrailLog::default();
			let drops = Arc::new(Mutex::new(Vec::new()));
			let (release, wait) = tokio::sync::oneshot::channel();
			let source = agent_http::RawBody::new(Observed {
				frames: VecDeque::from([Ok(Frame::data(delta(0, "content", "a@b.c>")))]),
				wait: Some(wait),
				finish: false,
				log: log.clone(),
				drops: drops.clone(),
			});
			let mut body = wrap(source, &specs, &client, log.clone(), 4096);
			let first = tokio::time::timeout(std::time::Duration::from_secs(5), body.frame())
				.await
				.unwrap()
				.unwrap()
				.unwrap()
				.into_data()
				.unwrap();
			assert_eq!(
				fields(&first)[&(0, "content".into())],
				if masked { "<EMAIL_ADDRESS>>" } else { "a@b.c>" }
			);
			assert!(
				actions(&log).is_empty(),
				"new sequence ledger publishes once at termination"
			);
			if failure == "cancel" {
				drop(body);
				drop(release);
			} else {
				let tail = if failure == "read" {
					Err(crate::http::Error::new(std::io::Error::other(
						"provider failed",
					)))
				} else {
					Ok(Frame::data(Bytes::from_static(b"data: {bad}\n\n")))
				};
				release.send(tail).unwrap();
				assert!(body.frame().await.unwrap().is_err());
				assert!(body.frame().await.is_none());
			}
			assert_eq!(
				actions(&log),
				expected,
				"sequence {specs}, ending {failure}"
			);
			assert_counts(&client, &expected);
			assert_eq!(*drops.lock().unwrap(), vec![expected.clone()]);
		}
	}
}

#[tokio::test]
async fn mixed_guards_audit_observation_needs_no_prepared_wire_but_masks_do() {
	for (first, second, expected) in [
		("audit", "mask", vec![GuardrailAction::Audit]),
		("mask", "audit", vec![]),
	] {
		let specs = json!([
			spec(first, &["email"], "first"),
			spec(second, &["ssn"], "second")
		]);
		let client = crate::test_helpers::policy_client();
		let log = GuardrailLog::default();
		let drops = Arc::new(Mutex::new(Vec::new()));
		let source = agent_http::RawBody::new(Observed {
			frames: VecDeque::from([Ok(Frame::data(event(
				json!([{"index":0,"delta":{"content":"a@b.c>","refusal":"private@"}}]),
			)))]),
			wait: None,
			finish: false,
			log: log.clone(),
			drops: drops.clone(),
		});
		let mut body = wrap(source, &specs, &client, log.clone(), 4096);
		assert!(
			tokio::time::timeout(std::time::Duration::from_millis(50), body.frame())
				.await
				.is_err()
		);
		drop(body);
		assert_eq!(actions(&log), expected);
		assert_counts(&client, &expected);
		assert_eq!(*drops.lock().unwrap(), vec![expected]);
	}
}

#[tokio::test]
async fn mixed_guards_global_audit_hit_releases_other_channels_before_shared_budget_exhaustion() {
	let specs = json!([
		spec("audit", &["email"], "audit"),
		spec("mask", &["ssn"], "mask")
	]);
	let text = "x".repeat(1200);
	let chunks = vec![
		delta(0, "content", &text),
		delta(1, "content", "a@b.c>"),
		delta(2, "content", &text),
		done(),
	];
	let wire = Bytes::from(chunks.concat());
	let expected = oracle(wire.clone(), &specs).await;
	assert_eq!(
		expected.actions,
		[GuardrailAction::Audit, GuardrailAction::Allow]
	);
	let client = crate::test_helpers::policy_client();
	for transport in [chunks, vec![wire.clone()]] {
		assert_transport(&wire, transport, &specs, &expected, &client, 4096).await;
	}
}

#[derive(Default)]
struct SequenceWake(AtomicUsize);
impl std::task::Wake for SequenceWake {
	fn wake(self: Arc<Self>) {
		self.wake_by_ref();
	}
	fn wake_by_ref(self: &Arc<Self>) {
		self.0.fetch_add(1, Ordering::Relaxed);
	}
}

#[tokio::test]
async fn mixed_guards_global_phone_audit_saturation_stops_only_its_own_guard_work() {
	use http_body::Body as _;
	for independent_guard in [false, true] {
		let specs = if independent_guard {
			json!([
				spec("audit", &["phoneNumber"], "audit"),
				spec("mask", &["phoneNumber"], "mask")
			])
		} else {
			json!([
				spec("audit", &["phoneNumber"], "audit"),
				spec("audit", &["ssn"], "other")
			])
		};
		let mut chunks = vec![delta(0, "content", "212-555-0100>")];
		chunks.extend((1..=4).map(|index| delta(index, "content", "1 1 1 1>")));
		chunks.push(done());
		let wire = Bytes::from(chunks.concat());
		let expected = oracle(wire.clone(), &specs).await;
		let client = crate::test_helpers::policy_client();
		let log = GuardrailLog::default();
		let mut body = wrap(input(chunks), &specs, &client, log.clone(), BUFFER);
		let wake = Arc::new(SequenceWake::default());
		let waker = std::task::Waker::from(wake.clone());
		let mut cx = Context::from_waker(&waker);
		let mut output = Vec::new();
		let mut rows = 0;
		let mut finished = false;
		for _ in 0..10000 {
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
			rows,
			if independent_guard { 18 } else { 1 },
			"Audit saturates globally; independent Mask still inspects its transformed view"
		);
		assert_eq!(fields(&Bytes::from(output)), expected.text);
		assert_eq!(actions(&log), expected.actions);
		assert_counts(&client, &expected.actions);
	}
}

#[tokio::test]
async fn mixed_guards_single_pure_audit_and_readonly_reasoning_keep_wire_and_separate_outcomes() {
	let client = crate::test_helpers::policy_client();
	for (name, text) in FIXTURES {
		for count in [1, 2] {
			let specs = Value::Array(
				(0..count)
					.map(|_| spec("audit", &[name], "audit"))
					.collect(),
			);
			for chunks in [
				vec![done()],
				vec![delta(0, "content", "safe!"), done()],
				vec![
					event(
						json!([{"index":0,"delta":{"reasoning":text,"reasoning_content":text,"content":"safe!","refusal":"safe!"}}]),
					),
					done(),
				],
			] {
				let wire = Bytes::from(chunks.concat());
				let expected = oracle(wire.clone(), &specs).await;
				assert_transport(&wire, chunks, &specs, &expected, &client, BUFFER).await;
			}
		}
	}
	let specs = json!([
		spec("audit", &["email"], "audit"),
		spec("mask", &["ssn"], "mask")
	]);
	let client = crate::test_helpers::policy_client();
	let log = GuardrailLog::default();
	let mut body = wrap(
		input(vec![delta(0, "reasoning", "a@b.c"), done()]),
		&specs,
		&client,
		log.clone(),
		4096,
	);
	let error = body.frame().await.unwrap().unwrap_err();
	assert!(error.to_string().contains("reasoning"));
	assert!(body.frame().await.is_none());
	assert!(actions(&log).is_empty());
	assert_counts(&client, &[]);
}

#[tokio::test]
async fn mixed_guards_tentative_reject_discards_dead_output_across_long_drain_and_validates_eof() {
	let specs = json!([
		spec("audit", &["ssn"], "earlier"),
		spec("reject", &["email"], "winner"),
		spec("mask", &["phoneNumber"], "dead")
	]);
	let mut chunks = vec![delta(0, "content", "a@b.c>")];
	chunks.extend((0..600).map(|_| delta(0, "content", &"safe! ".repeat(20))));
	chunks.push(done());
	let wire = Bytes::from(chunks.concat());
	assert!(wire.len() > 4096 * 16);
	let expected = oracle(wire.clone(), &specs).await;
	let client = crate::test_helpers::policy_client();
	let output = assert_transport(&wire, chunks, &specs, &expected, &client, 4096).await;
	assert!(fields(&output).values().all(String::is_empty));
	for bad_tail in [false, true] {
		let (source, release) = gated(vec![delta(0, "content", "a@b.c>"), done()]);
		let client = crate::test_helpers::policy_client();
		let log = GuardrailLog::default();
		let mut body = wrap(source, &specs, &client, log.clone(), 4096);
		assert!(
			tokio::time::timeout(std::time::Duration::from_millis(50), body.frame())
				.await
				.is_err()
		);
		assert!(actions(&log).is_empty());
		release
			.send(if bad_tail {
				vec![Bytes::from_static(b"data: {bad}\n\n")]
			} else {
				vec![]
			})
			.unwrap();
		if bad_tail {
			assert!(body.frame().await.unwrap().is_err());
			assert!(body.frame().await.is_none());
			assert!(actions(&log).is_empty());
			assert_counts(&client, &[]);
		} else {
			let output = body.collect().await.unwrap().to_bytes();
			assert_error(&output, "winner");
			assert_eq!(
				actions(&log),
				[GuardrailAction::Allow, GuardrailAction::Reject]
			);
			assert_counts(&client, &[GuardrailAction::Allow, GuardrailAction::Reject]);
		}
	}
}

#[tokio::test]
async fn mixed_guards_combined_metadata_and_held_source_errors_do_not_publish_false_verdicts() {
	let specs = json!([
		spec("audit", &["email"], "audit"),
		spec("mask", &["ssn"], "mask")
	]);
	for limit in [383, 384] {
		let client = crate::test_helpers::policy_client();
		let log = GuardrailLog::default();
		let mut body = wrap(input(vec![done()]), &specs, &client, log.clone(), limit);
		if limit == 383 {
			assert_eq!(
				body.frame().await.unwrap().unwrap_err().to_string(),
				"verified Chat sequence metadata budget exceeded"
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
	let client = crate::test_helpers::policy_client();
	let log = GuardrailLog::default();
	let text = "x".repeat(1800);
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
	let error = body.frame().await.unwrap().unwrap_err();
	assert!(error.to_string().contains("budget"));
	assert!(body.frame().await.is_none());
	assert!(actions(&log).is_empty());
	assert_counts(&client, &[]);
}

#[tokio::test]
async fn mixed_guards_cancel_during_observed_pending_card_drops_without_speculative_outcomes() {
	use http_body::Body as _;

	use crate::llm::policy::pii::Recognizer;
	const LIMIT: usize = 768;
	let specs = json!([
		spec("mask", &["creditCard"], "mask"),
		spec("audit", &["phoneNumber"], "audit")
	]);
	let text = "4000-5000-6000-3000-1000-".repeat(4);
	assert!(pii::card_spans(&text, 0, usize::MAX).unwrap().raw.len() > LIMIT / 64);
	assert!(pii::CC.recognize(&text).is_empty());
	assert!(pii::PHONE.recognize(&text).is_empty());
	let data = Bytes::from([delta(0, "content", &text), done()].concat());
	let mut exercised = false;
	for padding in 0..MAX_POLL_STEPS {
		let client = crate::test_helpers::policy_client();
		let log = GuardrailLog::default();
		let drops = Arc::new(Mutex::new(Vec::new()));
		let mut frames: VecDeque<_> = (0..padding)
			.map(|_| Ok(Frame::data(Bytes::new())))
			.collect();
		frames.push_back(Ok(Frame::data(data.clone())));
		let source = agent_http::RawBody::new(Observed {
			frames,
			wait: None,
			finish: false,
			log: log.clone(),
			drops: drops.clone(),
		});
		let mut body = configured(source, &specs, &client, log.clone(), LIMIT);
		let mut cx = Context::from_waker(futures_util::task::noop_waker_ref());
		let before = pii::phone_evaluated_rows();
		for _ in 0..300 {
			let result = Pin::new(&mut body).poll_frame(&mut cx);
			let InspectionEngine::Chat(chat) = &body.engine else {
				panic!("actual sequence Chat engine required")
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
				other => panic!("unexpected release before Card cancellation target: {other:?}"),
			}
		}
		assert!(drops.lock().unwrap().is_empty());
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
		"must observe actual pending Card drain before cancellation"
	);
}

struct FinalLogObserver {
	log: GuardrailLog,
	drops: Arc<Mutex<Vec<Vec<GuardrailAction>>>>,
}
impl agent_http::BodyObserver for FinalLogObserver {}
impl Drop for FinalLogObserver {
	fn drop(&mut self) {
		self.drops.lock().unwrap().push(actions(&self.log));
	}
}

#[tokio::test]
async fn mixed_guards_cancel_during_actual_phone_row_keeps_prior_prepared_mask_before_owners_drop()
{
	use http_body::Body as _;
	let specs = json!([
		spec("mask", &["email"], "mask"),
		spec("audit", &["phoneNumber"], "audit")
	]);
	let client = crate::test_helpers::policy_client();
	let log = GuardrailLog::default();
	let drops = Arc::new(Mutex::new(Vec::new()));
	let outer_drops = Arc::new(Mutex::new(Vec::new()));
	let (release, wait) = tokio::sync::oneshot::channel();
	let source = agent_http::RawBody::new(Observed {
		frames: VecDeque::from([Ok(Frame::data(delta(0, "content", "a@b.c")))]),
		wait: Some(wait),
		finish: false,
		log: log.clone(),
		drops: drops.clone(),
	});
	let mut body = agent_http::Body::new(wrap(source, &specs, &client, log.clone(), 4096))
		.with_observer(FinalLogObserver {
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
	release
		.send(Ok(Frame::data(delta(0, "content", " 1 1 1 1>"))))
		.unwrap();
	let wake = Arc::new(SequenceWake::default());
	let waker = std::task::Waker::from(wake);
	let mut cx = Context::from_waker(&waker);
	let mut ran_row = false;
	for _ in 0..1000 {
		let before = pii::phone_evaluated_rows();
		let result = Pin::new(&mut body).poll_frame(&mut cx);
		let rows = pii::phone_evaluated_rows() - before;
		assert!(rows <= 1);
		assert!(
			result.is_pending(),
			"unfinished four-word candidate remains held"
		);
		if rows == 1 {
			ran_row = true;
			break;
		}
	}
	assert!(ran_row, "cancellation interrupts actual Phone DP work");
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
