use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};

use http_body::Body as _;
use http_body_util::BodyExt as _;
use tokio::sync::oneshot;

use super::sin_tests::{delta, guard};
use super::*;
use crate::llm::policy::{StreamingBuiltin, VerifiedAction};
use crate::telemetry::metrics::GuardrailLabels;

fn actions(log: &GuardrailLog) -> Vec<GuardrailAction> {
	log
		.load_clone()
		.unwrap_or_default()
		.iter()
		.map(|entry| entry.action)
		.collect()
}

struct Source {
	before: VecDeque<Result<Frame<Bytes>, crate::http::Error>>,
	gate: Option<oneshot::Receiver<()>>,
	after: VecDeque<Result<Frame<Bytes>, crate::http::Error>>,
	polls: Arc<AtomicUsize>,
	log: GuardrailLog,
	drops: Arc<Mutex<Vec<Vec<GuardrailAction>>>>,
}
impl http_body::Body for Source {
	type Data = Bytes;
	type Error = crate::http::Error;

	fn poll_frame(
		mut self: Pin<&mut Self>,
		cx: &mut Context<'_>,
	) -> Poll<Option<Result<Frame<Bytes>, Self::Error>>> {
		self.polls.fetch_add(1, Ordering::Relaxed);
		if let Some(frame) = self.before.pop_front() {
			return Poll::Ready(Some(frame));
		}
		if let Some(gate) = &mut self.gate {
			if Pin::new(gate).poll(cx).is_pending() {
				return Poll::Pending;
			}
			self.gate = None;
		}
		Poll::Ready(self.after.pop_front())
	}
}
impl Drop for Source {
	fn drop(&mut self) {
		self.drops.lock().unwrap().push(actions(&self.log));
	}
}

struct Fixture {
	body: agent_http::RawBody,
	release: Option<oneshot::Sender<()>>,
	polls: Arc<AtomicUsize>,
	drops: Arc<Mutex<Vec<Vec<GuardrailAction>>>>,
	log: GuardrailLog,
	client: PolicyClient,
}
fn fixture(
	verified: bool,
	before: Vec<Result<Frame<Bytes>, crate::http::Error>>,
	after: Vec<Result<Frame<Bytes>, crate::http::Error>>,
	threshold: usize,
) -> Fixture {
	let client = crate::test_helpers::policy_client();
	let log = GuardrailLog::default();
	let polls = Arc::new(AtomicUsize::new(0));
	let drops = Arc::new(Mutex::new(Vec::new()));
	let (release, gate) = oneshot::channel();
	let source = agent_http::RawBody::new(Source {
		before: before.into(),
		gate: Some(gate),
		after: after.into(),
		polls: polls.clone(),
		log: log.clone(),
		drops: drops.clone(),
	});
	let response_guard = guard(StreamingBuiltin::Email, VerifiedAction::Reject);
	let body = if verified {
		GuardedSseBody::verified_builtin(
			source,
			response_guard.clone(),
			response_guard.verified_builtin().unwrap(),
			client.clone(),
			log.clone(),
			None,
			None,
			4096,
			None,
		)
	} else {
		GuardedSseBody::with_threshold(
			source,
			vec![make_evaluator(
				&response_guard,
				client.clone(),
				HeaderMap::new(),
				None,
				None,
				log.clone(),
			)],
			4096,
			None,
			threshold,
		)
	};
	Fixture {
		body,
		release: Some(release),
		polls,
		drops,
		log,
		client,
	}
}
fn trailers() -> HeaderMap {
	HeaderMap::from_iter([(
		::http::HeaderName::from_static("x-checksum"),
		::http::HeaderValue::from_static("verified"),
	)])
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
fn assert_no_verdict(f: &Fixture) {
	assert!(actions(&f.log).is_empty());
	for action in [
		GuardrailAction::Allow,
		GuardrailAction::Reject,
		GuardrailAction::Mask,
	] {
		assert_eq!(count(&f.client, action), 0);
	}
}
fn assert_waiting(f: &mut Fixture, minimum_polls: usize) {
	let waker = futures_util::task::noop_waker();
	let mut cx = Context::from_waker(&waker);
	assert!(Pin::new(&mut f.body).poll_frame(&mut cx).is_pending());
	assert!(f.polls.load(Ordering::Relaxed) >= minimum_polls);
	assert!(f.drops.lock().unwrap().is_empty());
	assert_no_verdict(f);
}

#[tokio::test]
async fn transport_eof_trailers_wait_for_real_eof_before_final_inspection_and_release() {
	for verified in [false, true] {
		let data = delta(0, "content", "unresolved");
		let done = Bytes::from_static(b"data: [DONE]\n\n");
		let mut f = fixture(
			verified,
			vec![
				Ok(Frame::data(data.clone())),
				Ok(Frame::data(done.clone())),
				Ok(Frame::trailers(trailers())),
			],
			vec![],
			1024,
		);
		let mut observed = Vec::new();
		let waker = futures_util::task::noop_waker();
		let mut cx = Context::from_waker(&waker);
		loop {
			match Pin::new(&mut f.body).poll_frame(&mut cx) {
				Poll::Pending => break,
				Poll::Ready(Some(Ok(frame))) => {
					observed.extend_from_slice(&frame.into_data().expect("trailers must wait for real EOF"))
				},
				other => panic!("unexpected completion before EOF: {other:?}"),
			}
		}
		assert!(!String::from_utf8_lossy(&observed).contains("[DONE]"));
		assert!(observed.is_empty() || observed == data);
		assert!(f.polls.load(Ordering::Relaxed) >= 4);
		assert!(f.drops.lock().unwrap().is_empty());
		assert_no_verdict(&f);
		f.release.take().unwrap().send(()).unwrap();
		let mut received_trailers = None;
		while let Some(frame) = f.body.frame().await {
			let frame = frame.unwrap();
			match frame.into_data() {
				Ok(bytes) => {
					assert!(received_trailers.is_none());
					observed.extend_from_slice(&bytes);
				},
				Err(frame) => {
					assert!(received_trailers.is_none());
					received_trailers = Some(frame.into_trailers().unwrap());
				},
			}
		}
		assert_eq!(observed, [data, done].concat());
		assert_eq!(received_trailers, Some(trailers()));
		assert_eq!(actions(&f.log), [GuardrailAction::Allow]);
		assert_eq!(*f.drops.lock().unwrap(), [vec![GuardrailAction::Allow]]);
		assert_eq!(count(&f.client, GuardrailAction::Allow), 1);
		assert_eq!(f.polls.load(Ordering::Relaxed), 5);
	}
}

#[tokio::test]
async fn transport_eof_invalid_trailer_tails_drop_held_originals_without_verdict() {
	for verified in [false, true] {
		for tail in 0..4 {
			let invalid = match tail {
				0 => Err(crate::http::Error::new(std::io::Error::other(
					"controlled upstream tail failure",
				))),
				1 => Ok(Frame::data(delta(0, "content", "must not escape"))),
				2 => Ok(Frame::trailers(trailers())),
				_ => Ok(Frame::data(Bytes::new())),
			};
			let mut f = fixture(
				verified,
				vec![
					Ok(Frame::data(delta(0, "content", "unresolved"))),
					Ok(Frame::trailers(trailers())),
				],
				vec![invalid],
				1024,
			);
			assert_waiting(&mut f, 3);
			f.release.take().unwrap().send(()).unwrap();
			let error = f
				.body
				.frame()
				.await
				.unwrap()
				.expect_err("held data and trailers must not precede a tail failure");
			let diagnostic = error.to_string();
			assert!(!diagnostic.contains("unresolved"));
			assert!(!diagnostic.contains("must not escape"));
			if tail == 0 {
				assert!(diagnostic.contains("controlled upstream tail failure"));
			}
			assert_no_verdict(&f);
			assert_eq!(*f.drops.lock().unwrap(), [Vec::<GuardrailAction>::new()]);
			let stopped = f.polls.load(Ordering::Relaxed);
			assert_eq!(stopped, 4);
			assert!(f.body.frame().await.is_none());
			assert!(f.body.frame().await.is_none());
			assert_eq!(f.polls.load(Ordering::Relaxed), stopped);
		}
	}
}

#[tokio::test]
async fn transport_eof_cancel_while_waiting_after_trailers_drops_owner_without_success() {
	for verified in [false, true] {
		let mut f = fixture(
			verified,
			vec![
				Ok(Frame::data(delta(0, "content", "unresolved"))),
				Ok(Frame::trailers(trailers())),
			],
			vec![],
			1024,
		);
		assert_waiting(&mut f, 3);
		let Fixture {
			body,
			release,
			polls,
			drops,
			log,
			client,
		} = f;
		drop(body);
		assert!(release.unwrap().send(()).is_err());
		assert_eq!(polls.load(Ordering::Relaxed), 3);
		assert_eq!(*drops.lock().unwrap(), [Vec::<GuardrailAction>::new()]);
		assert!(actions(&log).is_empty());
		assert_eq!(count(&client, GuardrailAction::Allow), 0);
	}
}

#[tokio::test]
async fn transport_eof_earlier_safe_prefix_is_not_retracted_but_late_failure_is_not_success() {
	for verified in [false, true] {
		let safe = delta(0, "content", "safe>");
		let mut f = fixture(
			verified,
			vec![
				Ok(Frame::data(safe.clone())),
				Ok(Frame::trailers(trailers())),
			],
			vec![Err(crate::http::Error::new(std::io::Error::other(
				"late source error",
			)))],
			1,
		);
		assert_eq!(
			f.body.frame().await.unwrap().unwrap().into_data().unwrap(),
			safe
		);
		let waker = futures_util::task::noop_waker();
		let mut cx = Context::from_waker(&waker);
		assert!(Pin::new(&mut f.body).poll_frame(&mut cx).is_pending());
		assert!(f.drops.lock().unwrap().is_empty());
		if verified {
			assert_no_verdict(&f);
		}
		f.release.take().unwrap().send(()).unwrap();
		assert!(f.body.frame().await.unwrap().is_err());
		assert!(f.body.frame().await.is_none());
		let expected = if verified {
			vec![]
		} else {
			vec![GuardrailAction::Allow]
		};
		// Legacy records the earlier evaluated window. Verified Allow requires EOF.
		assert_eq!(actions(&f.log), expected);
		assert_eq!(*f.drops.lock().unwrap(), [expected]);
	}
}
