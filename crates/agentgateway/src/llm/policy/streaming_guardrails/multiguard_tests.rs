use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};

use futures_util::StreamExt as _;
use http_body_util::BodyExt as _;
use serde_json::json;

use super::sin_tests::{checks, delta, done, event, events, fields, input, partitions};
use super::*;
use crate::llm::policy::{VerifiedBuiltinRejectGuards, buffered_chat, pii};

const LIMIT: usize = 4096;
fn guards(names: &[(&str, &str)]) -> Vec<ResponseGuard> {
	names.iter().map(|(name,label)|serde_json::from_value(json!({"regex":{"action":"reject","rules":[{"builtin":name}]},"rejection":{"status":451,"body":label}})).unwrap()).collect()
}
fn configured(
	inner: agent_http::RawBody,
	names: &[(&str, &str)],
	client: &PolicyClient,
	log: GuardrailLog,
	limit: usize,
) -> GuardedSseBody {
	let guards = guards(names);
	let capability = VerifiedBuiltinRejectGuards::from_guards(&guards).unwrap();
	GuardedSseBody::configured_verified_builtin_rejects(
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
	names: &[(&str, &str)],
	client: &PolicyClient,
	log: GuardrailLog,
) -> agent_http::RawBody {
	agent_http::RawBody::new(configured(inner, names, client, log, LIMIT))
}
async fn oracle(wire: Bytes, names: &[(&str, &str)]) -> (Option<String>, Vec<GuardrailAction>) {
	let mut source = input(vec![wire]);
	let mut response = buffered_chat::collect(&mut source, 1_048_576)
		.await
		.unwrap()
		.response;
	let context = crate::cel::LLMContext::from_llm_info(
		agent_llm::LLMInfo::new(Default::default(), Default::default()),
		None,
	);
	let log = GuardrailLog::default();
	let rejection = Policy::apply_response_prompt_guard(
		&crate::test_helpers::policy_client(),
		&mut response,
		&HeaderMap::new(),
		&guards(names),
		None,
		&context,
		Some(&log),
		Some(1_048_576),
		None,
	)
	.await
	.unwrap();
	let body = if let Some(rejection) = rejection {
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
	(
		body,
		log
			.load_clone()
			.unwrap()
			.iter()
			.map(|entry| entry.action)
			.collect(),
	)
}
fn assert_winner(output: &Bytes, expected: &str) {
	let values = events(output);
	assert_eq!(
		values.len(),
		1,
		"no original data may accompany a held winner"
	);
	assert_eq!(
		values[0],
		json!({"error":{"type":"guardrail_blocked","code":"guardrail_intervention","message":expected}})
	);
	assert!(!String::from_utf8_lossy(output).contains("[DONE]"));
	assert!(fields(output).is_empty());
}
fn assert_actions(log: &GuardrailLog, expected: &[GuardrailAction]) {
	let entries = log.load_clone().unwrap_or_default();
	assert_eq!(
		entries.iter().map(|entry| entry.action).collect::<Vec<_>>(),
		expected
	);
	assert!(
		entries
			.iter()
			.all(|entry| entry.phase == "response" && entry.guard == "regex")
	);
}
fn gated(before: Vec<Bytes>) -> (agent_http::RawBody, tokio::sync::oneshot::Sender<Bytes>) {
	let (release, wait) = tokio::sync::oneshot::channel::<Bytes>();
	let stream = futures_util::stream::iter(before.into_iter().map(Ok::<_, std::io::Error>)).chain(
		futures_util::stream::once(async move { Ok::<_, std::io::Error>(wait.await.unwrap()) }),
	);
	(agent_http::RawBody::from_stream(stream), release)
}

#[tokio::test]
async fn multi_reject_later_finding_waits_for_earlier_guard_and_valid_completion() {
	let names = [("ssn", "first-ssn"), ("email", "later-email")];
	for earlier_matches in [false, true] {
		let client = crate::test_helpers::policy_client();
		let log = GuardrailLog::default();
		let (source, release) = gated(vec![delta(0, "content", "a@b.c>")]);
		let mut body = wrap(source, &names, &client, log.clone());
		assert!(
			tokio::time::timeout(std::time::Duration::from_millis(50), body.frame())
				.await
				.is_err(),
			"later finding cannot choose its body before earlier guard settles"
		);
		assert_actions(&log, &[]);
		assert_eq!(checks(&client, GuardrailAction::Reject), 0);
		release
			.send(Bytes::from(
				[
					delta(
						0,
						"content",
						if earlier_matches {
							"000-00-0000>"
						} else {
							"safe!"
						},
					),
					done(),
				]
				.concat(),
			))
			.unwrap();
		let output = body.collect().await.unwrap().to_bytes();
		assert_winner(
			&output,
			if earlier_matches {
				"first-ssn"
			} else {
				"later-email"
			},
		);
		assert_actions(
			&log,
			if earlier_matches {
				&[GuardrailAction::Reject]
			} else {
				&[GuardrailAction::Allow, GuardrailAction::Reject]
			},
		);
		assert_eq!(checks(&client, GuardrailAction::Reject), 1);
		assert_eq!(
			checks(&client, GuardrailAction::Allow),
			u64::from(!earlier_matches)
		);
	}
}

#[tokio::test]
async fn multi_reject_interleaved_choices_fields_and_transport_splits_match_complete_guard_order() {
	let names = [
		("ssn", "first-ssn"),
		("email", "second-email"),
		("creditCard", "third-card"),
	];
	let client = crate::test_helpers::policy_client();
	for same_channel in [false, true] {
		for cut in 0..="000-00-0000".len() {
			let chunks = vec![
				delta(0, "content", &"000-00-0000"[..cut]),
				delta(1, "content", "a@b.c>"),
				delta(
					if same_channel { 0 } else { 2 },
					"content",
					&"000-00-0000"[cut..],
				),
				done(),
			];
			let wire = Bytes::from(chunks.concat());
			let expected = oracle(wire.clone(), &names).await;
			for transport in [chunks, vec![wire.clone()]] {
				let log = GuardrailLog::default();
				let output = wrap(input(transport), &names, &client, log.clone())
					.collect()
					.await
					.unwrap()
					.to_bytes();
				assert_rejection_without_text(&output, expected.0.as_deref().unwrap());
				assert_actions(&log, &expected.1);
			}
		}
	}
	let wire=Bytes::from([
        event(json!([{"index":0,"delta":{"content":"000-","refusal":"a@b."}},{"index":1,"delta":{"content":"a@b.c>"}}])),
        event(json!([{"index":1,"delta":{"content":"safe!"}},{"index":0,"delta":{"content":"00-0000>","refusal":"c"}}])),done()
    ].concat());
	let expected = oracle(wire.clone(), &names).await;
	for transport in partitions(&wire) {
		let log = GuardrailLog::default();
		let output = wrap(input(transport), &names, &client, log.clone())
			.collect()
			.await
			.unwrap()
			.to_bytes();
		assert_rejection_without_text(&output, expected.0.as_deref().unwrap());
		assert_actions(&log, &expected.1);
	}
}

#[tokio::test]
async fn multi_reject_tentative_winner_drains_beyond_buffer_without_retaining_original_wire() {
	let names = [("ssn", "earlier"), ("email", "later")];
	let mut chunks = vec![delta(0, "content", "a@b.c>")];
	chunks.extend((0..600).map(|_| delta(0, "content", &"safe! ".repeat(20))));
	chunks.push(done());
	let wire = Bytes::from(chunks.concat());
	assert!(wire.len() > 16 * LIMIT);
	let expected = oracle(wire.clone(), &names).await;
	for transport in [chunks, vec![wire]] {
		let client = crate::test_helpers::policy_client();
		let log = GuardrailLog::default();
		let stats = Arc::new(Mutex::new(RetentionStats::default()));
		let mut body = configured(input(transport), &names, &client, log.clone(), LIMIT);
		body.retention.stats = Some(stats.clone());
		let output = body.collect().await.unwrap().to_bytes();
		assert_winner(&output, "later");
		assert_actions(&log, &expected.1);
		let stats = stats.lock().unwrap();
		assert!(stats.fed_high_water <= 4 * LIMIT + 8);
		assert!(stats.decoder_high_water <= LIMIT + 2);
		assert!(stats.pending_high_water <= LIMIT);
	}
}

struct HeldTentative {
	bytes: Option<Bytes>,
	dropped: Arc<AtomicUsize>,
}
impl http_body::Body for HeldTentative {
	type Data = Bytes;
	type Error = crate::http::Error;
	fn poll_frame(
		mut self: Pin<&mut Self>,
		_: &mut Context<'_>,
	) -> Poll<Option<Result<Frame<Bytes>, Self::Error>>> {
		self.bytes.take().map_or(Poll::Pending, |bytes| {
			Poll::Ready(Some(Ok(Frame::data(bytes))))
		})
	}
}
impl Drop for HeldTentative {
	fn drop(&mut self) {
		self.dropped.fetch_add(1, Ordering::Relaxed);
	}
}
#[tokio::test]
async fn multi_reject_tentative_finding_is_not_a_verdict_on_error_or_cancellation() {
	let names = [("ssn", "earlier"), ("email", "later")];
	for source_error in [false, true] {
		let client = crate::test_helpers::policy_client();
		let log = GuardrailLog::default();
		let tail = if source_error {
			Err(crate::http::Error::new(std::io::Error::other(
				"upstream failed",
			)))
		} else {
			Ok(Frame::data(Bytes::from_static(b"data: {bad}\n\n")))
		};
		let source = agent_http::RawBody::new(http_body_util::StreamBody::new(
			futures_util::stream::iter([Ok(Frame::data(delta(0, "content", "a@b.c>"))), tail]),
		));
		let mut body = wrap(source, &names, &client, log.clone());
		assert!(body.frame().await.unwrap().is_err());
		assert!(body.frame().await.is_none());
		assert_actions(&log, &[]);
		assert_eq!(checks(&client, GuardrailAction::Allow), 0);
		assert_eq!(checks(&client, GuardrailAction::Reject), 0);
	}
	let client = crate::test_helpers::policy_client();
	let log = GuardrailLog::default();
	let dropped = Arc::new(AtomicUsize::new(0));
	let source = agent_http::RawBody::new(HeldTentative {
		bytes: Some(delta(0, "content", "a@b.c>")),
		dropped: dropped.clone(),
	});
	let mut body = wrap(source, &names, &client, log.clone());
	assert!(
		tokio::time::timeout(std::time::Duration::from_millis(50), body.frame())
			.await
			.is_err()
	);
	assert_eq!(dropped.load(Ordering::Relaxed), 0);
	drop(body);
	assert_eq!(dropped.load(Ordering::Relaxed), 1);
	assert_actions(&log, &[]);
	assert_eq!(checks(&client, GuardrailAction::Allow), 0);
	assert_eq!(checks(&client, GuardrailAction::Reject), 0);
}

#[derive(Default)]
struct MultiWake(AtomicUsize);
impl std::task::Wake for MultiWake {
	fn wake(self: Arc<Self>) {
		self.wake_by_ref();
	}
	fn wake_by_ref(self: &Arc<Self>) {
		self.0.fetch_add(1, Ordering::Relaxed);
	}
}
#[tokio::test]
async fn multi_reject_duplicate_guard_membership_deduplicates_scanners_but_not_logs() {
	use http_body::Body as _;
	for duplicated in [false, true] {
		let names = if duplicated {
			vec![
				("phoneNumber", "first"),
				("phoneNumber", "second"),
				("ssn", "third"),
			]
		} else {
			vec![("phoneNumber", "first"), ("ssn", "second")]
		};
		let wire=Bytes::from([event(json!([{"index":0,"delta":{"content":"1 1 1 1","refusal":"1 1 1 1"}},{"index":1,"delta":{"content":"1 1 1 1","refusal":"1 1 1 1"}}])),done()].concat());
		let client = crate::test_helpers::policy_client();
		let log = GuardrailLog::default();
		let mut body = wrap(input(vec![wire.clone()]), &names, &client, log.clone());
		let wake = Arc::new(MultiWake::default());
		let waker = std::task::Waker::from(wake.clone());
		let mut cx = Context::from_waker(&waker);
		let mut rows = 0;
		let mut output = Vec::new();
		let mut finished = false;
		for _ in 0..2000 {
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
			rows, 16,
			"Phone scanner runs once per channel, not once per configured guard"
		);
		assert_eq!(output, wire);
		assert_actions(&log, &vec![GuardrailAction::Allow; names.len()]);
		assert_eq!(checks(&client, GuardrailAction::Allow), names.len() as u64);
	}
	let names = [("ssn", "first"), ("ssn", "second")];
	let client = crate::test_helpers::policy_client();
	let log = GuardrailLog::default();
	let output = wrap(
		input(vec![delta(0, "content", "000-00-0000>"), done()]),
		&names,
		&client,
		log.clone(),
	)
	.collect()
	.await
	.unwrap()
	.to_bytes();
	assert_winner(&output, "first");
	assert_actions(&log, &[GuardrailAction::Reject]);
}

#[tokio::test]
async fn multi_reject_empty_response_checks_raw_guard_budget_and_logs_each_guard() {
	// Each configured guard retains its own rejection and membership metadata,
	// even though repeated detectors share one scanner.
	let names = [("ssn", "first"), ("ssn", "second")];
	for limit in [191, 192] {
		let client = crate::test_helpers::policy_client();
		let log = GuardrailLog::default();
		let mut body = agent_http::RawBody::new(configured(
			input(vec![done()]),
			&names,
			&client,
			log.clone(),
			limit,
		));
		if limit == 191 {
			let error = body.frame().await.unwrap().unwrap_err();
			assert!(
				error
					.to_string()
					.contains("verified Chat guard metadata budget exceeded")
			);
			assert!(body.frame().await.is_none());
			assert_actions(&log, &[]);
			assert_eq!(checks(&client, GuardrailAction::Allow), 0);
		} else {
			assert_eq!(body.collect().await.unwrap().to_bytes(), done());
			assert_actions(&log, &[GuardrailAction::Allow, GuardrailAction::Allow]);
			assert_eq!(checks(&client, GuardrailAction::Allow), 2);
		}
		assert_eq!(checks(&client, GuardrailAction::Reject), 0);
	}
}

fn assert_rejection_without_text(output: &Bytes, expected: &str) {
	let values = events(output);
	let errors: Vec<_> = values
		.iter()
		.filter(|value| value.get("error").is_some())
		.collect();
	assert_eq!(
		errors,
		vec![
			&json!({"error":{"type":"guardrail_blocked","code":"guardrail_intervention","message":expected}})
		]
	);
	assert_eq!(values.last(), errors.first().copied());
	// An empty delta may precede the first sensitive scalar. It is valid wire
	// metadata, but no nonempty prefix of any selected detector may escape.
	assert!(fields(output).values().all(String::is_empty));
	assert!(!String::from_utf8_lossy(output).contains("[DONE]"));
}

#[tokio::test]
async fn multi_reject_all_five_positive_members_preserve_order_duplicates_and_split_privacy() {
	let names = ["ssn", "caSin", "creditCard", "email", "phoneNumber"];
	let fixtures = [
		"000-00-0000",
		"000-000-000",
		"4111111111111111",
		"a@b.c",
		"212-555-0100",
	];
	let client = crate::test_helpers::policy_client();
	for (owner, text) in fixtures.iter().enumerate() {
		for rotation in 0..names.len() {
			let mut selected: Vec<_> = (0..names.len())
				.map(|offset| {
					let name = names[(offset + rotation) % names.len()];
					(name, name)
				})
				.collect();
			// A later duplicate has an independent outcome if visited, but must
			// neither steal priority nor create another detector job.
			selected.push((names[owner], "duplicate"));
			for cut in 0..=text.len() {
				let chunks = vec![
					delta(0, "content", &text[..cut]),
					delta(0, "content", &text[cut..]),
					done(),
				];
				let wire = Bytes::from(chunks.concat());
				let expected = oracle(wire.clone(), &selected).await;
				assert_eq!(
					expected.0.as_deref(),
					Some(names[owner]),
					"isolated fixture must be owned by one detector"
				);
				let transports = if rotation == 0 && cut == text.len() / 2 {
					partitions(&wire)
				} else {
					vec![chunks, vec![wire]]
				};
				for transport in transports {
					let log = GuardrailLog::default();
					let output = wrap(input(transport), &selected, &client, log.clone())
						.collect()
						.await
						.unwrap()
						.to_bytes();
					assert_rejection_without_text(&output, expected.0.as_deref().unwrap());
					assert_actions(&log, &expected.1);
				}
			}
		}
	}
}

#[tokio::test]
async fn multi_reject_tentative_pruning_preserves_earlier_tail_and_pending_phone_cancellation() {
	// Later Email is found while an earlier Phone candidate is still provisional.
	// Its prefix was fed before pruning and its suffix must still be evaluated.
	let names = [("phoneNumber", "earlier-phone"), ("email", "later-email")];
	let wire = Bytes::from(
		[
			delta(0, "content", "212-555-"),
			delta(1, "content", "a@b.c>"),
			delta(0, "content", "0100>"),
			done(),
		]
		.concat(),
	);
	let expected = oracle(wire.clone(), &names).await;
	assert_eq!(expected.0.as_deref(), Some("earlier-phone"));
	let client = crate::test_helpers::policy_client();
	for transport in partitions(&wire) {
		let log = GuardrailLog::default();
		let output = wrap(input(transport), &names, &client, log.clone())
			.collect()
			.await
			.unwrap()
			.to_bytes();
		assert_rejection_without_text(&output, "earlier-phone");
		assert_actions(&log, &expected.1);
	}

	use http_body::Body as _;
	let client = crate::test_helpers::policy_client();
	let log = GuardrailLog::default();
	let dropped = Arc::new(AtomicUsize::new(0));
	let source = agent_http::RawBody::new(HeldTentative {
		bytes: Some(Bytes::from(
			[
				delta(1, "content", "a@b.c>"),
				delta(0, "content", "1 1 1 1>"),
			]
			.concat(),
		)),
		dropped: dropped.clone(),
	});
	let mut body = wrap(source, &names, &client, log.clone());
	let wake = Arc::new(MultiWake::default());
	let waker = std::task::Waker::from(wake);
	let mut cx = Context::from_waker(&waker);
	let mut stopped_in_phone = false;
	for _ in 0..1000 {
		let before = pii::phone_evaluated_rows();
		let result = Pin::new(&mut body).poll_frame(&mut cx);
		let rows = pii::phone_evaluated_rows() - before;
		assert!(rows <= 1);
		assert!(
			result.is_pending(),
			"tentative later finding cannot emit original data or win during earlier Phone work"
		);
		if rows == 1 {
			stopped_in_phone = true;
			break;
		}
	}
	assert!(
		stopped_in_phone,
		"cancellation must interrupt actual Phone row work"
	);
	assert_actions(&log, &[]);
	drop(body);
	assert_eq!(dropped.load(Ordering::Relaxed), 1);
	assert_eq!(checks(&client, GuardrailAction::Allow), 0);
	assert_eq!(checks(&client, GuardrailAction::Reject), 0);
}

#[tokio::test]
async fn multi_reject_done_does_not_settle_tentative_winner_before_valid_eof() {
	let names = [("ssn", "earlier"), ("email", "later")];
	// DONE finalizes protected text, but does not validate the remaining framing
	// or source. The held later candidate cannot win on this marker alone.
	for ending in ["eof", "read-error", "malformed", "trailers"] {
		let client = crate::test_helpers::policy_client();
		let log = GuardrailLog::default();
		let (release, wait) =
			tokio::sync::oneshot::channel::<Vec<Result<Frame<Bytes>, crate::http::Error>>>();
		let (waiting, reached_wait) = tokio::sync::oneshot::channel();
		let before = Bytes::from([delta(0, "content", "a@b.c>"), done()].concat());
		let frames = futures_util::stream::iter([Ok(Frame::data(before))]).chain(
			futures_util::stream::once(async move {
				waiting.send(()).unwrap();
				wait.await.unwrap()
			})
			.flat_map(futures_util::stream::iter),
		);
		let source = agent_http::RawBody::new(http_body_util::StreamBody::new(frames));
		let mut body = wrap(source, &names, &client, log.clone());
		assert!(
			tokio::time::timeout(std::time::Duration::from_millis(50), body.frame())
				.await
				.is_err(),
			"DONE must not publish a tentative rejection before source completion"
		);
		reached_wait.await.unwrap();
		assert_actions(&log, &[]);
		assert_eq!(checks(&client, GuardrailAction::Allow), 0);
		assert_eq!(checks(&client, GuardrailAction::Reject), 0);
		let tail = match ending {
			"eof" => vec![],
			"read-error" => vec![Err(crate::http::Error::new(std::io::Error::other(
				"source failed after DONE",
			)))],
			"malformed" => vec![Ok(Frame::data(Bytes::from_static(b"data: {bad}\n\n")))],
			"trailers" => {
				let mut trailers = HeaderMap::new();
				trailers.insert("x-provider-tail", "not-client-visible".parse().unwrap());
				vec![Ok(Frame::trailers(trailers))]
			},
			_ => unreachable!(),
		};
		release.send(tail).unwrap();
		if matches!(ending, "read-error" | "malformed") {
			assert!(body.frame().await.unwrap().is_err());
			assert!(body.frame().await.is_none());
			assert_actions(&log, &[]);
			assert_eq!(checks(&client, GuardrailAction::Allow), 0);
			assert_eq!(checks(&client, GuardrailAction::Reject), 0);
		} else {
			let frame = body.frame().await.unwrap().unwrap();
			assert_winner(
				&frame.into_data().expect("only selected rejection data"),
				"later",
			);
			assert!(
				body.frame().await.is_none(),
				"rejection must discard provider trailers"
			);
			assert_actions(&log, &[GuardrailAction::Allow, GuardrailAction::Reject]);
			assert_eq!(checks(&client, GuardrailAction::Allow), 1);
			assert_eq!(checks(&client, GuardrailAction::Reject), 1);
		}
	}
}
