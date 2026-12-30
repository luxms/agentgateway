use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use http_body_util::BodyExt as _;

use super::*;
use crate::telemetry::metrics::GuardrailLabels;

struct FailingOpen(Arc<AtomicUsize>);
impl StreamingEvaluator for FailingOpen {
	fn failure_mode(&self) -> FailureMode {
		FailureMode::FailOpen
	}
	fn evaluate<'a>(
		&'a mut self,
		_text: &'a str,
	) -> BoxFuture<'a, anyhow::Result<Option<StreamingGuardrailOutcome>>> {
		self.0.fetch_add(1, Ordering::Relaxed);
		Box::pin(async { anyhow::bail!("controlled evaluator failure") })
	}
}

struct Input {
	chunks: VecDeque<Bytes>,
	polls: Arc<AtomicUsize>,
	dropped: Arc<AtomicBool>,
}
impl http_body::Body for Input {
	type Data = Bytes;
	type Error = crate::http::Error;
	fn poll_frame(
		mut self: Pin<&mut Self>,
		_cx: &mut Context<'_>,
	) -> Poll<Option<Result<Frame<Bytes>, Self::Error>>> {
		self.polls.fetch_add(1, Ordering::Relaxed);
		Poll::Ready(self.chunks.pop_front().map(|bytes| Ok(Frame::data(bytes))))
	}
}
impl Drop for Input {
	fn drop(&mut self) {
		self.dropped.store(true, Ordering::Relaxed);
	}
}

fn input(chunks: Vec<Bytes>) -> (agent_http::RawBody, Arc<AtomicUsize>, Arc<AtomicBool>) {
	let polls = Arc::new(AtomicUsize::new(0));
	let dropped = Arc::new(AtomicBool::new(false));
	(
		agent_http::RawBody::new(Input {
			chunks: chunks.into(),
			polls: polls.clone(),
			dropped: dropped.clone(),
		}),
		polls,
		dropped,
	)
}
fn partitions(wire: &Bytes) -> Vec<Vec<Bytes>> {
	let mut result: Vec<_> = (0..=wire.len())
		.map(|cut| vec![wire.slice(..cut), wire.slice(cut..)])
		.collect();
	result.push((0..wire.len()).map(|at| wire.slice(at..at + 1)).collect());
	result
}
fn evaluator(client: &PolicyClient, log: GuardrailLog) -> Box<dyn StreamingEvaluator> {
	let guard: ResponseGuard =
		serde_json::from_str(r#"{"regex":{"action":"reject","rules":[{"builtin":"email"}]}}"#).unwrap();
	make_evaluator(&guard, client.clone(), HeaderMap::new(), None, None, log)
}
fn count(client: &PolicyClient, action: GuardrailAction) -> u64 {
	client
		.inputs
		.metrics
		.guardrail_checks
		.get_or_create(&GuardrailLabels {
			phase: GuardrailPhase::Response,
			action,
		})
		.get()
}

#[tokio::test]
async fn duplicates_are_terminal_before_evaluation_even_with_fail_open() {
	let client = crate::test_helpers::policy_client();
	let cases = [
		r#"{"choices":[{"index":0,"delta":{"content":"private@example.com","content":"safe"}}]}"#,
		r#"{"choices":[{"index":0,"delta":{"content":"safe","content":"private@example.com"}}]}"#,
		r#"{"choices":[{"index":0,"delta":{"content":"private@example.com"},"delta":{"content":"safe"}}]}"#,
		r#"{"choices":[{"index":0,"index":1,"delta":{"content":"safe"}}]}"#,
		r#"{"choices":[{"index":0,"delta":{"content":"private@example.com","cont\u0065nt":"safe"}}]}"#,
		r#"{"choices":[{"index":0,"delta":{"content":"safe"}}],"vendor":[{"private_metadata_key":"private@example.com","private_metadata_key":"safe"}]}"#,
		r#"{"choices":[{"index":0,"delta":{"content":"safe"}}],"vendor":{"\ud83d\ude00":"private@example.com","😀":"safe"}}"#,
	];
	for chat in [false, true] {
		for json in cases {
			let wire = Bytes::from(format!(
				"data: {{\"choices\":[{{\"index\":0,\"delta\":{{\"content\":\"held safe prefix\"}}}}]}}\n\ndata: {json}\n\ndata: {{\"choices\":[{{\"index\":0,\"delta\":{{\"content\":\"must not be released\"}}}}]}}\n\ndata: [DONE]\n\n"
			));
			for chunks in partitions(&wire) {
				let (body, polls, dropped) = input(chunks);
				let calls = Arc::new(AtomicUsize::new(0));
				let log = GuardrailLog::default();
				let mut guarded = GuardedSseBody::with_options(
					body,
					vec![
						Box::new(FailingOpen(calls.clone())),
						evaluator(&client, log.clone()),
					],
					4096,
					None,
					DEFAULT_EVAL_THRESHOLD,
					chat,
				);
				let error = guarded
					.frame()
					.await
					.expect("ambiguous event must terminate with an error")
					.expect_err("held originals must not be returned before the error");
				let diagnostic = error.to_string();
				assert!(
					diagnostic.contains("duplicate JSON object key"),
					"{diagnostic}"
				);
				for secret in ["private@example.com", "private_metadata_key", "😀"] {
					assert!(!diagnostic.contains(secret));
				}
				assert!(dropped.load(Ordering::Relaxed));
				let stopped_at = polls.load(Ordering::Relaxed);
				assert!(guarded.frame().await.is_none());
				assert!(guarded.frame().await.is_none());
				assert_eq!(polls.load(Ordering::Relaxed), stopped_at);
				assert_eq!(
					calls.load(Ordering::Relaxed),
					0,
					"parser failure must not invoke a service evaluator"
				);
				assert!(log.load_clone().unwrap_or_default().is_empty());
				assert_eq!(
					count(&client, GuardrailAction::Allow),
					0,
					"an unevaluated response is not an Allow verdict"
				);
				assert_eq!(
					count(&client, GuardrailAction::Reject),
					0,
					"parser error is not a detector rejection"
				);
			}
		}
	}
}

#[tokio::test]
async fn unique_metadata_numeric_values_and_independent_object_keys_preserve_exact_wire() {
	let client = crate::test_helpers::policy_client();
	let wire=Bytes::from_static(br#"data: {"choices":[{"index":0,"delta":{"content":"safe"}}],"vendor":{"max":18446744073709551615,"min":-9223372036854775808,"fraction":1.25e-30,"zero":-0.0,"yes":true,"no":false,"null":null,"text":"\u4e16\u754c","children":[{"key":1},{"key":2}]}}

data: [DONE]

"#);
	for chat in [false, true] {
		for chunks in partitions(&wire) {
			let before = count(&client, GuardrailAction::Allow);
			let (body, _, _) = input(chunks);
			let guarded = GuardedSseBody::with_options(
				body,
				vec![evaluator(&client, GuardrailLog::default())],
				4096,
				None,
				DEFAULT_EVAL_THRESHOLD,
				chat,
			);
			assert_eq!(guarded.collect().await.unwrap().to_bytes(), wire);
			assert_eq!(count(&client, GuardrailAction::Allow), before + 1);
		}
	}
}

#[tokio::test]
async fn fail_open_control_still_permits_valid_json_when_the_evaluator_fails() {
	let wire = Bytes::from_static(
		b"data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"safe\"}}]}\n\ndata: [DONE]\n\n",
	);
	let calls = Arc::new(AtomicUsize::new(0));
	let (body, _, _) = input(vec![wire.clone()]);
	let guarded =
		GuardedSseBody::chat_completions(body, vec![Box::new(FailingOpen(calls.clone()))], 4096, None);
	assert_eq!(guarded.collect().await.unwrap().to_bytes(), wire);
	assert_eq!(calls.load(Ordering::Relaxed), 1);
}
