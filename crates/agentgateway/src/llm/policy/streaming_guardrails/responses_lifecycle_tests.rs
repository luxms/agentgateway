//! Native dispatch must preserve real resumable work and owner outcome ordering.
use std::sync::Mutex;

use http_body::Body as _;
use http_body_util::BodyExt as _;
use serde_json::{Value, json};
use tokio::sync::oneshot;

use super::*;
use crate::llm::policy::pii::{self, Recognizer};

pub(super) fn event(value: Value) -> Bytes {
	Bytes::from(format!(
		"event: {}\ndata: {value}\n\n",
		value["type"].as_str().unwrap()
	))
}
fn start() -> Vec<Bytes> {
	vec![
		event(
			json!({"type":"response.created","response":{"id":"native_lifecycle","object":"response","created_at":1,"model":"test-model","status":"in_progress","output":[]}}),
		),
		event(
			json!({"type":"response.output_item.added","output_index":0,"item":{"type":"message","id":"item0","role":"assistant","status":"in_progress","content":[]}}),
		),
	]
}
fn delta(text: &str) -> Bytes {
	event(
		json!({"type":"response.output_text.delta","output_index":0,"content_index":0,"item_id":"item0","delta":text}),
	)
}
fn actions(log: &GuardrailLog) -> Vec<GuardrailAction> {
	log
		.load_clone()
		.unwrap_or_default()
		.iter()
		.map(|entry| entry.action)
		.collect()
}
pub(super) struct Source {
	pub(super) frames: VecDeque<Bytes>,
	pub(super) wait: Option<oneshot::Receiver<Bytes>>,
	pub(super) log: GuardrailLog,
	pub(super) drops: Arc<Mutex<Vec<Vec<GuardrailAction>>>>,
}
impl http_body::Body for Source {
	type Data = Bytes;
	type Error = crate::http::Error;
	fn poll_frame(
		mut self: Pin<&mut Self>,
		cx: &mut Context<'_>,
	) -> Poll<Option<Result<Frame<Bytes>, Self::Error>>> {
		if let Some(bytes) = self.frames.pop_front() {
			return Poll::Ready(Some(Ok(Frame::data(bytes))));
		}
		if let Some(wait) = &mut self.wait {
			match Pin::new(wait).poll(cx) {
				Poll::Ready(Ok(bytes)) => {
					self.wait = None;
					return Poll::Ready(Some(Ok(Frame::data(bytes))));
				},
				Poll::Ready(Err(_)) => {
					self.wait = None;
				},
				Poll::Pending => return Poll::Pending,
			}
		}
		Poll::Pending
	}
}
impl Drop for Source {
	fn drop(&mut self) {
		self.drops.lock().unwrap().push(actions(&self.log));
	}
}
fn configured(
	source: agent_http::RawBody,
	names: &[&str],
	client: &PolicyClient,
	log: GuardrailLog,
	budget: usize,
) -> GuardedSseBody {
	let guards: Vec<ResponseGuard> = names
		.iter()
		.map(|name| {
			serde_json::from_value(json!({"regex":{"action":"mask","rules":[{"builtin":name}]}})).unwrap()
		})
		.collect();
	let capability = VerifiedBuiltinSequence::from_guards(&guards).unwrap();
	GuardedSseBody::configured_builtin_sequence(
		source,
		guards,
		capability,
		client.clone(),
		log,
		None,
		None,
		budget,
		None,
		Some(super::NativeStreamFormat::Responses),
	)
}

#[tokio::test]
async fn incremental_responses_cancel_during_real_pending_card_releases_owned_context_without_verdict()
 {
	const BUDGET: usize = 768;
	let text = format!("{}>", "4000-5000-6000-3000-1000-".repeat(4));
	assert!(pii::card_spans(&text, 0, usize::MAX).unwrap().raw.len() > BUDGET / 64);
	assert!(pii::CC.recognize(&text).is_empty());
	let mut exercised = false;
	for padding in 0..MAX_POLL_STEPS {
		let client = crate::test_helpers::policy_client();
		let log = GuardrailLog::default();
		let drops = Arc::new(Mutex::new(vec![]));
		let mut frames = start();
		frames.extend(vec![Bytes::new(); padding]);
		frames.push(delta(&text));
		let source = agent_http::RawBody::new(Source {
			frames: frames.into(),
			wait: None,
			log: log.clone(),
			drops: drops.clone(),
		});
		let mut body = configured(
			source,
			&["creditCard", "email"],
			&client,
			log.clone(),
			BUDGET,
		);
		let mut cx = Context::from_waker(futures_util::task::noop_waker_ref());
		let mut emitted = Vec::new();
		for _ in 0..300 {
			let result = Pin::new(&mut body).poll_frame(&mut cx);
			if let InspectionEngine::Chat(chat) = &body.engine
				&& chat.inspection.has_pending_card()
			{
				assert!(!String::from_utf8_lossy(&emitted).contains("4000"));
				assert!(drops.lock().unwrap().is_empty());
				exercised = true;
				break;
			}
			match result {
				Poll::Ready(Some(Ok(frame))) => emitted.extend_from_slice(&frame.into_data().unwrap()),
				Poll::Pending => {},
				other => panic!("native fixture failed before Card observation: {other:?}"),
			}
		}
		drop(body);
		assert!(actions(&log).is_empty());
		assert_eq!(*drops.lock().unwrap(), [Vec::<GuardrailAction>::new()]);
		if exercised {
			break;
		}
	}
	assert!(
		exercised,
		"must actually cancel a retained native CardDrain, not infer it from source length"
	);
}

#[tokio::test]
async fn incremental_responses_one_actual_phone_row_per_poll_and_cancel_preserves_prior_mask() {
	let client = crate::test_helpers::policy_client();
	let log = GuardrailLog::default();
	let drops = Arc::new(Mutex::new(vec![]));
	let (release, wait) = oneshot::channel();
	let mut frames = start();
	frames.push(delta("a@b.c"));
	let source = agent_http::RawBody::new(Source {
		frames: frames.into(),
		wait: Some(wait),
		log: log.clone(),
		drops: drops.clone(),
	});
	let mut body = configured(
		source,
		&["email", "phoneNumber"],
		&client,
		log.clone(),
		4096,
	);
	let mut bytes = Vec::new();
	tokio::time::timeout(std::time::Duration::from_secs(5), async {
		while !String::from_utf8_lossy(&bytes).contains("<EMAIL_ADDRESS>") {
			bytes.extend_from_slice(&body.frame().await.unwrap().unwrap().into_data().unwrap());
		}
	})
	.await
	.expect("native prepared Email must progress before pending Phone input");
	assert!(actions(&log).is_empty());
	release.send(delta(" 1 1 1 1>")).unwrap();
	let mut cx = Context::from_waker(futures_util::task::noop_waker_ref());
	let mut observed = false;
	for _ in 0..1000 {
		let before = pii::phone_evaluated_rows();
		let result = Pin::new(&mut body).poll_frame(&mut cx);
		let pending = result.is_pending();
		let rows = pii::phone_evaluated_rows() - before;
		assert!(
			rows <= 1,
			"one native poll must not drain several reverse-DP rows"
		);
		match result {
			Poll::Pending => {},
			Poll::Ready(Some(Ok(frame))) => {
				let data = frame.into_data().unwrap();
				assert!(!String::from_utf8_lossy(&data).contains("1 1 1 1"));
			},
			other => panic!("unexpected native completion while Phone pending: {other:?}"),
		}
		if rows == 1 {
			assert!(pending);
			observed = true;
			break;
		}
	}
	assert!(observed, "must interrupt an actual Phone row");
	assert!(drops.lock().unwrap().is_empty());
	drop(body);
	assert_eq!(actions(&log), [GuardrailAction::Mask]);
	assert_eq!(*drops.lock().unwrap(), [vec![GuardrailAction::Mask]]);
}
