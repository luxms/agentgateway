use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use http_body::Body as _;
use http_body_util::BodyExt as _;

use super::*;

struct RecordWindows(Arc<Mutex<Vec<String>>>);

impl StreamingEvaluator for RecordWindows {
	fn evaluate<'a>(
		&'a mut self,
		text: &'a str,
	) -> BoxFuture<'a, anyhow::Result<Option<StreamingGuardrailOutcome>>> {
		Box::pin(async move {
			self.0.lock().unwrap().push(text.to_owned());
			Ok(None)
		})
	}
}

fn event(text: &str) -> Bytes {
	Bytes::from(format!(
		"data: {}\n\n",
		serde_json::json!({"choices": [{"index": 0, "delta": {"content": text}}]})
	))
}

fn input(chunks: Vec<Bytes>) -> agent_http::RawBody {
	agent_http::RawBody::from_stream(futures_util::stream::iter(
		chunks.into_iter().map(Ok::<_, std::io::Error>),
	))
}

fn partitions(wire: &Bytes) -> Vec<Vec<Bytes>> {
	let mut result: Vec<_> = (0..=wire.len())
		.map(|cut| vec![wire.slice(..cut), wire.slice(cut..)])
		.collect();
	result.push((0..wire.len()).map(|i| wire.slice(i..i + 1)).collect());
	result
}

async fn record(chunks: Vec<Bytes>, limit: usize, threshold: usize) -> (Bytes, Vec<String>) {
	let windows = Arc::new(Mutex::new(Vec::new()));
	let body = GuardedSseBody::with_threshold(
		input(chunks),
		vec![Box::new(RecordWindows(windows.clone()))],
		limit,
		None,
		threshold,
	);
	let wire = body.collect().await.unwrap().to_bytes();
	let seen = windows.lock().unwrap().clone();
	(wire, seen)
}

#[tokio::test]
async fn event_thresholds_are_independent_of_transport_partitions() {
	// This asserts deterministic legacy windows, not safe candidate commitment.
	// The known 1,024-byte email-prefix disclosure remains an S4 requirement.
	for size in [1023, 1024, 1025] {
		let first_text = format!("{}alice@", " ".repeat(size - "alice@".len()));
		let events = vec![event(&first_text), event("example.com")];
		let wire = Bytes::from(events.concat());
		let expected = record(events.clone(), 4096, 1024).await;
		assert_eq!(expected.0, wire);
		assert_eq!(expected.1.len(), if size < 1024 { 1 } else { 2 });
		if size < 1024 {
			assert_eq!(expected.1[0], format!("{first_text}example.com"));
		} else {
			assert_eq!(expected.1[0], first_text);
			assert_eq!(
				expected.1[1],
				format!("{}example.com", tail_chars(&first_text, 256))
			);
		}
		for chunks in partitions(&wire) {
			assert_eq!(record(chunks, 4096, 1024).await, expected);
		}
	}
}

#[tokio::test]
async fn consumed_wire_trigger_ignores_unparsed_later_transport_bytes() {
	let limit = 96;
	let line = format!(
		"data: {}",
		serde_json::json!({"choices": [{"delta": {"content": "a"}}]})
	);
	// Exactly `limit` counted line bytes but more raw CRLF wire bytes.
	let first = Bytes::from(format!(
		"{}{line}\r\n\r\n",
		":\r\n".repeat(limit - line.len())
	));
	let second = event("b");
	let wire = Bytes::from([first.clone(), second.clone()].concat());
	let expected = (wire.clone(), vec!["a".to_owned(), "ab".to_owned()]);
	assert_eq!(record(vec![first, second], limit, 1024).await, expected);
	for chunks in partitions(&wire) {
		assert_eq!(record(chunks, limit, 1024).await, expected);
	}
}

#[tokio::test]
async fn control_only_prefixes_trigger_identically_before_later_data() {
	let first = event("a");
	let controls = Bytes::from(":\r\n\r\n".repeat(60));
	let last = event("b");
	let wire = Bytes::from([first.clone(), controls.clone(), last.clone()].concat());
	let expected = (wire.clone(), vec!["a".to_owned(), "ab".to_owned()]);
	assert_eq!(
		record(vec![first, controls, last], 96, 1024).await,
		expected
	);
	for chunks in partitions(&wire) {
		assert_eq!(record(chunks, 96, 1024).await, expected);
	}
}

#[tokio::test]
async fn exact_wire_survives_control_prefixes_multiline_and_crlf_splits() {
	for ending in ["\n", "\r", "\r\n"] {
		let wire = Bytes::from(format!(
			"\u{feff}: before{e}{e}event: message{e}id: 7{e}retry: 1{e}data: {{\"choices\": [{{{e}data: \"index\":0,\"delta\":{{\"content\":\"Привет 世界\"}}}}]}}{e}{e}: after{e}{e}data: [DONE]",
			e = ending,
		));
		for chunks in partitions(&wire) {
			let (actual, windows) = record(chunks, 4096, 1024).await;
			assert_eq!(actual, wire);
			assert_eq!(windows, ["Привет 世界"]);
		}
	}
}

#[tokio::test]
async fn counted_event_limit_allows_worst_case_crlf_overhead() {
	let data = "data: {}";
	let limit = 96;
	let wire = Bytes::from(format!(
		"\u{feff}{}{data}\r\n\r\n",
		":\r\n".repeat(limit - data.len())
	));
	assert!(wire.len() > 2 * limit);
	for chunks in partitions(&wire) {
		let (actual, windows) = record(chunks, limit, 1024).await;
		assert_eq!(actual, wire);
		assert!(windows.is_empty());
	}
	let excessive = Bytes::from(format!(
		"\u{feff}{}{data}\r\n\r\n",
		":\r\n".repeat(limit - data.len() + 1)
	));
	for chunks in partitions(&excessive) {
		let mut body = GuardedSseBody::with_threshold(input(chunks), vec![], limit, None, 1024);
		let mut emitted = Vec::new();
		while let Ok(frame) = body.frame().await.expect("oversized event must fail") {
			emitted.extend_from_slice(&frame.into_data().unwrap());
		}
		assert!(emitted.is_empty() || emitted == b"\xef\xbb\xbf");
		assert!(body.frame().await.is_none());
	}
}

#[tokio::test]
async fn large_single_frame_bounds_working_buffers_without_rejecting_valid_events() {
	let limit = 512;
	let threshold = 64;
	let wire = Bytes::from(event("harmless text").repeat(10_000));
	assert!(wire.len() > 100 * limit);
	let stats = Arc::new(Mutex::new(RetentionStats::default()));
	let mut body = GuardedSseBody::configured(
		input(vec![wire.clone()]),
		vec![],
		limit,
		None,
		threshold,
		false,
	);
	body.retention.stats = Some(stats.clone());
	let output = agent_http::RawBody::new(body)
		.collect()
		.await
		.unwrap()
		.to_bytes();
	assert_eq!(output, wire);
	let stats = stats.lock().unwrap();
	assert!(stats.input_high_water >= wire.len());
	assert!(stats.fed_high_water > 0);
	assert!(stats.fed_high_water <= 4 * limit + 8);
	assert!(stats.decoder_high_water <= 4 * limit + 8);
	assert!(stats.pending_high_water <= threshold + limit);
}

struct WakeCount(AtomicUsize);
impl futures_util::task::ArcWake for WakeCount {
	fn wake_by_ref(this: &Arc<Self>) {
		this.0.fetch_add(1, Ordering::Relaxed);
	}
}

#[test]
fn empty_ready_frames_yield_cooperatively_and_register_a_wakeup() {
	let polls = Arc::new(AtomicUsize::new(0));
	let stream = futures_util::stream::poll_fn({
		let polls = polls.clone();
		move |_| {
			let count = polls.fetch_add(1, Ordering::Relaxed);
			Poll::Ready((count < 10_000).then_some(Ok::<_, std::io::Error>(Bytes::new())))
		}
	});
	let mut body = GuardedSseBody::with_threshold(
		agent_http::RawBody::from_stream(stream),
		vec![],
		512,
		None,
		1024,
	);
	let wakes = Arc::new(WakeCount(AtomicUsize::new(0)));
	let waker = futures_util::task::waker(wakes.clone());
	let mut cx = Context::from_waker(&waker);
	assert!(Pin::new(&mut body).poll_frame(&mut cx).is_pending());
	assert!(polls.load(Ordering::Relaxed) > 0);
	assert!(polls.load(Ordering::Relaxed) < 10_000);
	assert!(wakes.0.load(Ordering::Relaxed) > 0);
	let mut complete = false;
	for _ in 0..1000 {
		match Pin::new(&mut body).poll_frame(&mut cx) {
			Poll::Pending => {},
			Poll::Ready(None) => {
				complete = true;
				break;
			},
			_ => panic!("empty upstream frames must not create response data"),
		}
	}
	assert!(complete, "cooperative resumption must reach EOF");
	assert_eq!(polls.load(Ordering::Relaxed), 10_001);
	assert!(matches!(
		Pin::new(&mut body).poll_frame(&mut cx),
		Poll::Ready(None)
	));
	assert_eq!(polls.load(Ordering::Relaxed), 10_001);
}

#[test]
fn many_tiny_events_do_not_drain_a_large_frame_in_one_poll() {
	let wire = Bytes::from("data: {}\n\n".repeat(10_000));
	let mut body =
		GuardedSseBody::with_threshold(input(vec![wire.clone()]), vec![], 1024 * 1024, None, 1024);
	let wakes = Arc::new(WakeCount(AtomicUsize::new(0)));
	let waker = futures_util::task::waker(wakes.clone());
	let mut cx = Context::from_waker(&waker);
	match Pin::new(&mut body).poll_frame(&mut cx) {
		Poll::Pending => assert!(wakes.0.load(Ordering::Relaxed) > 0),
		Poll::Ready(Some(Ok(frame))) => {
			let emitted = frame.into_data().unwrap();
			assert!(!emitted.is_empty());
			assert!(emitted.len() < wire.len());
			assert_eq!(&wire[..emitted.len()], emitted.as_ref());
		},
		_ => panic!("a bounded poll must leave work for subsequent polls"),
	}
}

struct OwnedSlab {
	bytes: Vec<u8>,
	dropped: Arc<AtomicBool>,
}
impl AsRef<[u8]> for OwnedSlab {
	fn as_ref(&self) -> &[u8] {
		&self.bytes
	}
}
impl Drop for OwnedSlab {
	fn drop(&mut self) {
		self.dropped.store(true, Ordering::Relaxed);
	}
}

struct PendingCheck {
	dropped: Arc<AtomicBool>,
	polled: Arc<AtomicBool>,
}
impl Future for PendingCheck {
	type Output = anyhow::Result<Option<StreamingGuardrailOutcome>>;
	fn poll(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Self::Output> {
		self.polled.store(true, Ordering::Relaxed);
		Poll::Pending
	}
}
impl Drop for PendingCheck {
	fn drop(&mut self) {
		self.dropped.store(true, Ordering::Relaxed);
	}
}
struct PendingGuard {
	dropped: Arc<AtomicBool>,
	polled: Arc<AtomicBool>,
}
impl StreamingEvaluator for PendingGuard {
	fn evaluate<'a>(
		&'a mut self,
		_text: &'a str,
	) -> BoxFuture<'a, anyhow::Result<Option<StreamingGuardrailOutcome>>> {
		Box::pin(PendingCheck {
			dropped: self.dropped.clone(),
			polled: self.polled.clone(),
		})
	}
}

#[test]
fn cancellation_drops_pending_evaluator_and_unread_input_slab() {
	let slab_dropped = Arc::new(AtomicBool::new(false));
	let evaluator_dropped = Arc::new(AtomicBool::new(false));
	let evaluator_polled = Arc::new(AtomicBool::new(false));
	let wire = Bytes::from_owner(OwnedSlab {
		bytes: event("held text").repeat(10_000),
		dropped: slab_dropped.clone(),
	});
	let stats = Arc::new(Mutex::new(RetentionStats::default()));
	let mut body = GuardedSseBody::configured(
		input(vec![wire]),
		vec![Box::new(PendingGuard {
			dropped: evaluator_dropped.clone(),
			polled: evaluator_polled.clone(),
		})],
		512,
		None,
		1,
		false,
	);
	body.retention.stats = Some(stats.clone());
	let mut body = agent_http::RawBody::new(body);
	let wakes = Arc::new(WakeCount(AtomicUsize::new(0)));
	let waker = futures_util::task::waker(wakes);
	let mut cx = Context::from_waker(&waker);
	// Cooperative admission may yield before reaching the first complete event.
	for _ in 0..100 {
		assert!(Pin::new(&mut body).poll_frame(&mut cx).is_pending());
		if evaluator_polled.load(Ordering::Relaxed) {
			break;
		}
	}
	assert!(evaluator_polled.load(Ordering::Relaxed));
	assert!(!slab_dropped.load(Ordering::Relaxed));
	assert!(!evaluator_dropped.load(Ordering::Relaxed));
	assert!(stats.lock().unwrap().input_high_water > 512);
	drop(body);
	assert!(slab_dropped.load(Ordering::Relaxed));
	assert!(evaluator_dropped.load(Ordering::Relaxed));
}

struct ObservedEofBody {
	data: Option<Bytes>,
	polls: Arc<AtomicUsize>,
	dropped: Arc<AtomicBool>,
}

impl http_body::Body for ObservedEofBody {
	type Data = Bytes;
	type Error = crate::http::Error;

	fn poll_frame(
		mut self: Pin<&mut Self>,
		_cx: &mut Context<'_>,
	) -> Poll<Option<Result<Frame<Bytes>, Self::Error>>> {
		self.polls.fetch_add(1, Ordering::Relaxed);
		Poll::Ready(self.data.take().map(|data| Ok(Frame::data(data))))
	}
}

impl Drop for ObservedEofBody {
	fn drop(&mut self) {
		self.dropped.store(true, Ordering::Relaxed);
	}
}

struct GatedEvaluator {
	ready: Arc<AtomicBool>,
	waker: Arc<Mutex<Option<std::task::Waker>>>,
}

impl StreamingEvaluator for GatedEvaluator {
	fn evaluate<'a>(
		&'a mut self,
		_text: &'a str,
	) -> BoxFuture<'a, anyhow::Result<Option<StreamingGuardrailOutcome>>> {
		Box::pin(futures_util::future::poll_fn(move |cx| {
			if self.ready.load(Ordering::Relaxed) {
				Poll::Ready(Ok(None))
			} else {
				*self.waker.lock().unwrap() = Some(cx.waker().clone());
				Poll::Pending
			}
		}))
	}
}

#[test]
fn final_eof_evaluation_keeps_upstream_alive_until_completion_or_cancellation() {
	for complete in [false, true] {
		let data = event("held final text");
		let polls = Arc::new(AtomicUsize::new(0));
		let dropped = Arc::new(AtomicBool::new(false));
		let ready = Arc::new(AtomicBool::new(false));
		let saved_waker = Arc::new(Mutex::new(None));
		let upstream = agent_http::RawBody::new(ObservedEofBody {
			data: Some(data.clone()),
			polls: polls.clone(),
			dropped: dropped.clone(),
		});
		let mut body = GuardedSseBody::with_threshold(
			upstream,
			vec![Box::new(GatedEvaluator {
				ready: ready.clone(),
				waker: saved_waker.clone(),
			})],
			4096,
			None,
			4096,
		);
		let wakes = Arc::new(WakeCount(AtomicUsize::new(0)));
		let waker = futures_util::task::waker(wakes.clone());
		let mut cx = Context::from_waker(&waker);
		for _ in 0..100 {
			assert!(Pin::new(&mut body).poll_frame(&mut cx).is_pending());
			if saved_waker.lock().unwrap().is_some() {
				break;
			}
		}
		assert!(saved_waker.lock().unwrap().is_some());
		assert_eq!(polls.load(Ordering::Relaxed), 2);
		assert!(!dropped.load(Ordering::Relaxed));
		assert!(Pin::new(&mut body).poll_frame(&mut cx).is_pending());
		assert_eq!(polls.load(Ordering::Relaxed), 2);
		assert!(!dropped.load(Ordering::Relaxed));
		if complete {
			ready.store(true, Ordering::Relaxed);
			saved_waker.lock().unwrap().take().unwrap().wake();
			assert!(wakes.0.load(Ordering::Relaxed) > 0);
			let Poll::Ready(Some(Ok(frame))) = Pin::new(&mut body).poll_frame(&mut cx) else {
				panic!("final inspected data must be released")
			};
			assert_eq!(frame.into_data().unwrap(), data);
			assert!(matches!(
				Pin::new(&mut body).poll_frame(&mut cx),
				Poll::Ready(None)
			));
			assert!(dropped.load(Ordering::Relaxed));
		}
		drop(body);
		assert!(dropped.load(Ordering::Relaxed));
		assert_eq!(polls.load(Ordering::Relaxed), 2);
	}
}

#[tokio::test]
async fn zero_event_budget_terminates_empty_and_blank_control_streams() {
	for wire in [Bytes::new(), Bytes::from_static(b"\r\n\r\n")] {
		let (actual, windows) = record(vec![wire.clone()], 0, 1024).await;
		assert_eq!(actual, wire);
		assert!(windows.is_empty());
	}
	let mut body =
		GuardedSseBody::with_threshold(input(vec![event("private")]), vec![], 0, None, 1024);
	assert!(body.frame().await.unwrap().is_err());
	assert!(body.frame().await.is_none());
}

#[test]
fn retention_budget_overflow_fails_before_reading_upstream() {
	let polls = Arc::new(AtomicUsize::new(0));
	let dropped = Arc::new(AtomicBool::new(false));
	let upstream = agent_http::RawBody::new(ObservedEofBody {
		data: Some(event("never read")),
		polls: polls.clone(),
		dropped: dropped.clone(),
	});
	let mut body = GuardedSseBody::with_threshold(upstream, vec![], usize::MAX, None, 1024);
	let wakes = Arc::new(WakeCount(AtomicUsize::new(0)));
	let waker = futures_util::task::waker(wakes);
	let mut cx = Context::from_waker(&waker);
	let Poll::Ready(Some(Err(error))) = Pin::new(&mut body).poll_frame(&mut cx) else {
		panic!("unrepresentable retention budget must fail immediately")
	};
	assert!(error.to_string().contains("retention budget overflow"));
	assert_eq!(polls.load(Ordering::Relaxed), 0);
	assert!(dropped.load(Ordering::Relaxed));
	assert!(matches!(
		Pin::new(&mut body).poll_frame(&mut cx),
		Poll::Ready(None)
	));
}
