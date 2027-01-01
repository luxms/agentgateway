//! Streaming guardrail infrastructure: `GuardedSseBody` and per-guardrail evaluators.
//!
//! `GuardedSseBody` shares transport scheduling between legacy windowed inspection
//! and the explicitly selected built-in Reject and ordered Mask Chat capabilities.
//!
//! Legacy **windowed guardrail evaluation**:
//!
//! 1. Original SSE bytes are retained while text deltas accumulate into a pending
//!    batch. Bounded feeds use the existing decoder; evaluation triggers follow
//!    decoded events/control records rather than upstream frame grouping.
//! 2. When the batch reaches `eval_threshold` bytes of text (or the stream ends),
//!    all `StreamingEvaluator`s are run against a window consisting of an
//!    *overlap tail* from previously evaluated text plus the pending batch. The
//!    overlap can expose some cross-window matches, but cannot recover released
//!    prefixes or preserve arbitrary lexical context.
//! 3. **Pass** → the held frames are flushed to the client up to the last evaluated event, and
//!    buffering resumes. An event split across frames stays held until it is evaluated.
//!    **Block** → the held (never-forwarded) frames are discarded and a synthetic
//!    SSE error event is emitted. Content flushed by earlier passing windows
//!    cannot be retracted. This is a known limitation pending per-channel safe release.
//!
//! The legacy path remains windowed inspection, not a guarantee of safe incremental masking
//! or rejection. Context-dependent matches, artificial window boundaries, and
//! independent channels need the staged repair in architecture/streaming-safeguards.md.
//!
//! The verified built-in engine instead advances real per-channel commitment frontiers,
//! withholding every original event that intersects unresolved text. It never falls
//! back to windows. Mask additionally projects committed source edits, initially only
//! for content/refusal; other Enabled combinations remain outside these guarantees.

use std::collections::{BTreeMap, VecDeque};
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use ::http::HeaderMap;
use agent_llm::parse::sse_decoder::{SseDecoder, SseFrame};
use bytes::Bytes;
use futures_util::future::BoxFuture;
use http_body::Frame;
use pin_project_lite::pin_project;
use tokio_util::codec::Decoder;
use tracing::warn;

use super::streaming_chat::{self, ChatTextField};
use super::streaming_committed_chat::{Advance, CommittedChatInspection, PreparedRelease};
use super::{
	FailureMode, ResponseGuard, StreamingEvaluator, StreamingGuardrailOutcome, VerifiedBuiltinGuard,
	VerifiedBuiltinMaskGuards, VerifiedBuiltinRejectGuards, VerifiedBuiltinSequence,
};
use crate::cel::{LLMContext, RequestSnapshot};
use crate::llm::policy::{Policy, PromptGuard};
use crate::proxy::httpproxy::PolicyClient;
use crate::telemetry::log::GuardrailLog;
use crate::telemetry::metrics::{GuardrailAction, GuardrailPhase};

/// Text bytes accumulated before triggering a guardrail evaluation.
/// Larger values reduce guardrail API calls but increase time-to-first-byte
/// and the amount of content discarded on a mid-stream block.
pub const DEFAULT_EVAL_THRESHOLD: usize = 1024;

/// Tail bytes of previously evaluated text prepended to each new window so
/// patterns spanning a batch boundary are still seen contiguously.
pub const OVERLAP_BYTES: usize = 256;

const FEED_QUANTUM: usize = 4096;
const MAX_POLL_STEPS: usize = 32;
const MAX_POLL_FEED_BYTES: usize = 64 * 1024;

#[cfg(test)]
#[derive(Default)]
struct RetentionStats {
	fed_high_water: usize,
	decoder_high_water: usize,
	pending_high_water: usize,
	input_high_water: usize,
}

#[derive(Default)]
struct RetentionObserver {
	#[cfg(test)]
	stats: Option<Arc<std::sync::Mutex<RetentionStats>>>,
}

impl RetentionObserver {
	#[inline]
	fn observe(&self, fed: usize, decoder: usize, pending: usize, input: usize) {
		#[cfg(test)]
		if let Some(stats) = &self.stats {
			let mut stats = stats.lock().unwrap();
			stats.fed_high_water = stats.fed_high_water.max(fed);
			stats.decoder_high_water = stats.decoder_high_water.max(decoder);
			stats.pending_high_water = stats.pending_high_water.max(pending);
			stats.input_high_water = stats.input_high_water.max(input);
		}
		#[cfg(not(test))]
		let _ = (fed, decoder, pending, input);
	}
}

/// Return the last `max_bytes` of `s`, respecting UTF-8 char boundaries.
pub fn tail_chars(s: &str, max_bytes: usize) -> &str {
	if s.len() <= max_bytes {
		return s;
	}
	let mut start = s.len() - max_bytes;
	while !s.is_char_boundary(start) {
		start += 1;
	}
	&s[start..]
}

/// Run all evaluators against a window. Returns the block if any evaluator blocked.
pub async fn evaluate_window(
	evaluators: &mut [Box<dyn StreamingEvaluator>],
	window: &str,
) -> Option<StreamingGuardrailOutcome> {
	for ev in evaluators.iter_mut() {
		match ev.evaluate(window).await {
			Ok(Some(blocked)) => {
				tracing::debug!("streaming guardrail blocked response window");
				return Some(blocked);
			},
			Ok(None) => {},
			Err(e) => match ev.failure_mode() {
				FailureMode::FailClosed => {
					warn!("streaming guardrail error, failing closed: {e}");
					return Some(StreamingGuardrailOutcome::Blocked(Bytes::from_static(
						b"Content blocked by guardrail policy",
					)));
				},
				FailureMode::FailOpen => {
					warn!("streaming guardrail error, failing open: {e}");
				},
			},
		}
	}
	None
}

/// Evaluate windows until one blocks
async fn evaluate_windows(
	mut evaluators: Vec<Box<dyn StreamingEvaluator>>,
	windows: Vec<String>,
) -> (
	Vec<Box<dyn StreamingEvaluator>>,
	Option<StreamingGuardrailOutcome>,
) {
	for window in windows {
		if let Some(blocked) = evaluate_window(&mut evaluators, &window).await {
			return (evaluators, Some(blocked));
		}
	}
	(evaluators, None)
}

// ---------------------------------------------------------------------------
// Factory
// ---------------------------------------------------------------------------

/// Construct a boxed `StreamingEvaluator` for the given `ResponseGuard`.
pub fn make_evaluator(
	guard: &ResponseGuard,
	client: PolicyClient,
	http_headers: HeaderMap,
	original: Option<Arc<RequestSnapshot>>,
	llm: Option<Arc<LLMContext>>,
	guardrail_log: GuardrailLog,
) -> Box<dyn StreamingEvaluator> {
	Box::new(ResponseGuardEvaluator {
		guard: guard.clone(),
		metric: StreamGuardMetric {
			client,
			worst_action: None,
		},
		http_headers,
		original,
		llm,
		guardrail_log,
	})
}

struct ResponseGuardEvaluator {
	guard: ResponseGuard,
	metric: StreamGuardMetric,
	http_headers: HeaderMap,
	original: Option<Arc<RequestSnapshot>>,
	llm: Option<Arc<LLMContext>>,
	guardrail_log: GuardrailLog,
}

struct StreamGuardMetric {
	client: PolicyClient,
	// Fold actual inspection results into one metric for the stream.
	worst_action: Option<GuardrailAction>,
}

impl StreamGuardMetric {
	fn observe_action(&mut self, action: GuardrailAction) {
		self.worst_action = Some(
			self
				.worst_action
				.map_or(action, |previous| previous.max(action)),
		);
	}
}

impl Drop for StreamGuardMetric {
	fn drop(&mut self) {
		if let Some(action) = self.worst_action {
			Policy::record_guardrail_trip(&self.client, GuardrailPhase::Response, action);
		}
	}
}

impl StreamingEvaluator for ResponseGuardEvaluator {
	fn failure_mode(&self) -> FailureMode {
		self.guard.failure_mode()
	}

	fn evaluate<'a>(
		&'a mut self,
		window: &'a str,
	) -> BoxFuture<'a, anyhow::Result<Option<StreamingGuardrailOutcome>>> {
		Box::pin(async move {
			// Realtime reuses one evaluator for every response on a connection, so each window is
			// folded into the log as the most severe action per guard.
			let window_log = GuardrailLog::default();
			let result = match PromptGuard::evaluate_streaming_response_window(
				&self.guard,
				window,
				&self.metric.client,
				&self.http_headers,
				self.original.as_deref(),
				self.llm.as_deref(),
				Some(&window_log),
			)
			.await
			{
				Ok((outcome, action)) => {
					self.metric.observe_action(action);
					Ok(outcome)
				},
				Err(e) => {
					let action = match self.failure_mode() {
						FailureMode::FailClosed => GuardrailAction::Reject,
						FailureMode::FailOpen => GuardrailAction::FailOpen,
					};
					super::record_guardrail(
						Some(&window_log),
						GuardrailPhase::Response,
						self.guard.kind.name(),
						action,
						None,
					);
					self.metric.observe_action(action);
					Err(e)
				},
			};
			super::merge_most_severe_guardrails(&self.guardrail_log, window_log);
			result
		})
	}
}

// ---------------------------------------------------------------------------
// GuardedSseBody
// ---------------------------------------------------------------------------

/// Synthetic SSE error event sent to the client when a guardrail blocks content.
///
/// Encoded as a single `data: {...}\n\n` SSE frame.
fn guardrail_blocked_sse_bytes(blocked: StreamingGuardrailOutcome) -> Bytes {
	let event = serde_json::Value::Object(blocked.into_event());
	let name = if event["type"] == "error" {
		"event: error\n"
	} else {
		""
	};
	Bytes::from(format!("{name}data: {event}\n\n"))
}

#[derive(Clone, Copy)]
pub(crate) enum NativeStreamFormat {
	ChatTools,
	Responses,
	Messages,
	GenerateContent,
}
impl NativeStreamFormat {
	fn error_sse(self, sequence: Option<u64>, code: &str, message: &str) -> Option<Bytes> {
		let event = match self {
			Self::ChatTools => {
				serde_json::json!({"error":{"type":"invalid_request_error","code":code,"message":message}})
			},
			Self::Responses => {
				serde_json::json!({"type":"error", "sequence_number":sequence?, "code":code, "message":message, "param":null})
			},
			Self::Messages => serde_json::json!({"type":"error", "error": {
					"type": if code == "guardrail_intervention" { "invalid_request_error" } else { "api_error" },
					"message":message
			}}),
			Self::GenerateContent => serde_json::json!({"error": {
				"code": if code == "guardrail_intervention" { 400 } else { 500 },
				"status": if code == "guardrail_intervention" { "INVALID_ARGUMENT" } else { "INTERNAL" },
				"message":message
			}}),
		};
		Some(Bytes::from(format!("event: error\ndata: {event}\n\n")))
	}
}

type EvalFuture = Pin<
	Box<
		dyn Future<
				Output = (
					Vec<Box<dyn StreamingEvaluator>>,
					Option<StreamingGuardrailOutcome>,
				),
			> + Send
			+ 'static,
	>,
>;

/// Internal state machine for `GuardedSseBody`.
enum GuardedBodyState {
	/// Reading from upstream, holding frames until the eval threshold is reached.
	Buffering,
	/// Evaluating the current window asynchronously. `eof` records whether the
	/// upstream is already exhausted (this is the final evaluation).
	Evaluating { fut: EvalFuture, eof: bool },
	/// Yield held frames in order, then return to `Buffering` (or `Done` if `eof`).
	Flushing { queue: VecDeque<Bytes>, eof: bool },
	/// Send the synthetic error event then close.
	Blocked(StreamingGuardrailOutcome),
	/// Inspection or upstream failure; discard held data before returning the error.
	Failed(crate::http::Error),
	/// Done – no more frames.
	Done,
}

#[derive(Default)]
struct ResponseDelta {
	text: String,
	reasoning: String,
}

impl ResponseDelta {
	fn len(&self) -> usize {
		self.text.len() + self.reasoning.len()
	}

	fn append(&mut self, delta: Self) {
		self.text.push_str(&delta.text);
		self.reasoning.push_str(&delta.reasoning);
	}

	fn take_windows(&mut self, overlap: &mut Self) -> Vec<String> {
		let mut windows = Vec::new();
		for (pending, tail) in [
			(&mut self.reasoning, &mut overlap.reasoning),
			(&mut self.text, &mut overlap.text),
		] {
			if pending.is_empty() {
				continue;
			}
			let window = format!("{tail}{}", std::mem::take(pending));
			*tail = tail_chars(&window, OVERLAP_BYTES).to_string();
			windows.push(window);
		}
		windows
	}
}

#[derive(Default)]
struct ChannelText {
	pending: String,
	tail: String,
}

struct ChatPending {
	channels: BTreeMap<(u64, ChatTextField), ChannelText>,
	max_channels: usize,
	pending_bytes: usize,
}

impl ChatPending {
	fn append(&mut self, event: &serde_json::Value) -> Result<(), crate::http::Error> {
		let Some(choices) = streaming_chat::choices(event) else {
			return Ok(());
		};
		for choice in choices {
			for (field, text) in choice.text_fields().chain(
				choice
					.reasoning_details()
					.map(|text| (ChatTextField::LegacyReasoningDetails, text)),
			) {
				if text.is_empty() {
					continue;
				}
				let index = choice.index().ok_or_else(|| {
					crate::http::Error::new(std::io::Error::other(
						"streaming Chat Completions text requires an unsigned choice index",
					))
				})?;
				let key = (index, field);
				if !self.channels.contains_key(&key) && self.channels.len() >= self.max_channels {
					return Err(crate::http::Error::new(std::io::Error::other(
						"streaming guardrail channel limit exceeded",
					)));
				}
				self.pending_bytes = self.pending_bytes.checked_add(text.len()).ok_or_else(|| {
					crate::http::Error::new(std::io::Error::other(
						"streaming guardrail pending byte count overflow",
					))
				})?;
				self.channels.entry(key).or_default().pending.push_str(text);
			}
		}
		Ok(())
	}
}

enum PendingText {
	Legacy {
		pending: ResponseDelta,
		tail: ResponseDelta,
	},
	Chat(ChatPending),
}

impl PendingText {
	fn new(chat: bool, buffer_limit: usize) -> Self {
		if chat {
			// Bound retained identities and overlap tails, not allocator RSS or raw wire bytes.
			// Reserve 64 nominal metadata bytes alongside each OVERLAP_BYTES tail.
			Self::Chat(ChatPending {
				channels: BTreeMap::new(),
				pending_bytes: 0,
				max_channels: (buffer_limit / (OVERLAP_BYTES + 64)).max(1),
			})
		} else {
			Self::Legacy {
				pending: ResponseDelta::default(),
				tail: ResponseDelta::default(),
			}
		}
	}

	fn len(&self) -> usize {
		match self {
			Self::Legacy { pending, .. } => pending.len(),
			Self::Chat(state) => state.pending_bytes,
		}
	}

	fn is_empty(&self) -> bool {
		self.len() == 0
	}

	fn append(&mut self, event: &serde_json::Value) -> Result<(), crate::http::Error> {
		match self {
			Self::Legacy { pending, .. } => {
				if let Some(delta) = GuardedSseBody::extract_text_delta(event) {
					pending.append(delta);
				}
				Ok(())
			},
			Self::Chat(state) => state.append(event),
		}
	}

	fn take_windows(&mut self) -> Vec<String> {
		match self {
			Self::Legacy { pending, tail } => pending.take_windows(tail),
			Self::Chat(state) => {
				state.pending_bytes = 0;
				state
					.channels
					.values_mut()
					.filter_map(|text| {
						if text.pending.is_empty() {
							return None;
						}
						let window = format!("{}{}", text.tail, std::mem::take(&mut text.pending));
						text.tail = tail_chars(&window, OVERLAP_BYTES).to_owned();
						Some(window)
					})
					.collect()
			},
		}
	}
}

struct WindowInspection {
	pending: PendingText,
	evaluators: Vec<Box<dyn StreamingEvaluator>>,
	threshold: usize,
}

/// Keep singleton accounting unchanged; multiple Reject guards settle together in raw order.
enum VerifiedGuardRecords {
	Single {
		guard: Box<ResponseGuard>,
		metric: StreamGuardMetric,
	},
	Rejects {
		guards: Vec<ResponseGuard>,
		client: PolicyClient,
		recorded: bool,
	},
	Masks {
		guards: Vec<ResponseGuard>,
		client: PolicyClient,
		recorded: bool,
	},
	Sequence {
		guards: Vec<ResponseGuard>,
		client: PolicyClient,
		recorded: bool,
	},
}

struct VerifiedChat {
	inspection: CommittedChatInspection,
	records: VerifiedGuardRecords,
	guardrail_log: GuardrailLog,
	original: Option<Arc<RequestSnapshot>>,
	llm: Option<Arc<LLMContext>>,
}

impl VerifiedChat {
	fn record(&mut self, action: GuardrailAction) {
		match &mut self.records {
			VerifiedGuardRecords::Single { guard, metric } => {
				if metric.worst_action.is_none() {
					super::record_guardrail(
						Some(&self.guardrail_log),
						GuardrailPhase::Response,
						guard.kind.name(),
						action,
						None,
					);
					metric.observe_action(action);
				}
			},
			VerifiedGuardRecords::Rejects { .. } => {
				debug_assert_eq!(action, GuardrailAction::Allow);
				self.settle_reject_guards(None);
			},
			// Grouped outcomes wait for settlement or known partial effects.
			VerifiedGuardRecords::Masks { .. } | VerifiedGuardRecords::Sequence { .. } => {},
		}
	}
	fn settle_reject_guards(&mut self, winner: Option<usize>) {
		let VerifiedGuardRecords::Rejects {
			guards,
			client,
			recorded,
		} = &mut self.records
		else {
			return;
		};
		if *recorded {
			return;
		}
		for (index, guard) in guards
			.iter()
			.enumerate()
			.take(winner.map_or(guards.len(), |index| index + 1))
		{
			let action = if winner == Some(index) {
				GuardrailAction::Reject
			} else {
				GuardrailAction::Allow
			};
			super::record_guardrail(
				Some(&self.guardrail_log),
				GuardrailPhase::Response,
				guard.kind.name(),
				action,
				None,
			);
			Policy::record_guardrail_trip(client, GuardrailPhase::Response, action);
		}
		*recorded = true;
	}
	fn flush_guard_outcomes(&mut self, completed: bool) {
		let (guards, client, recorded, sequence) = match &mut self.records {
			VerifiedGuardRecords::Masks {
				guards,
				client,
				recorded,
			} => (guards, client, recorded, false),
			VerifiedGuardRecords::Sequence {
				guards,
				client,
				recorded,
			} => (guards, client, recorded, true),
			_ => return,
		};
		if *recorded {
			return;
		}
		for (index, guard) in guards.iter().enumerate() {
			let action = if sequence {
				self.inspection.sequence_outcome(index, completed)
			} else if completed {
				Some(if self.inspection.mask_guard_has_match(index) {
					GuardrailAction::Mask
				} else {
					GuardrailAction::Allow
				})
			} else {
				self
					.inspection
					.mask_guard_was_prepared(index)
					.then_some(GuardrailAction::Mask)
			};
			let Some(action) = action else {
				continue;
			};
			super::record_guardrail(
				Some(&self.guardrail_log),
				GuardrailPhase::Response,
				guard.kind.name(),
				action,
				None,
			);
			Policy::record_guardrail_trip(client, GuardrailPhase::Response, action);
		}
		*recorded = true;
	}

	fn record_empty_completion(&self) -> bool {
		matches!(self.records, VerifiedGuardRecords::Rejects { .. })
	}
	fn blocked(&mut self) -> StreamingGuardrailOutcome {
		let winner = self.inspection.rejection_winner();
		if matches!(self.records, VerifiedGuardRecords::Rejects { .. }) {
			self.settle_reject_guards(Some(winner.expect("settled ordered rejection")));
		} else if matches!(self.records, VerifiedGuardRecords::Sequence { .. }) {
			self.flush_guard_outcomes(true);
		} else {
			self.record(GuardrailAction::Reject);
		}
		let guard = match &self.records {
			VerifiedGuardRecords::Single { guard, .. } => guard.as_ref(),
			VerifiedGuardRecords::Rejects { guards, .. }
			| VerifiedGuardRecords::Sequence { guards, .. } => {
				&guards[winner.expect("settled ordered rejection")]
			},
			VerifiedGuardRecords::Masks { .. } => unreachable!("pure Mask engine cannot reject"),
		};
		let body = guard
			.rejection
			.render_body(
				GuardrailPhase::Response,
				guard.kind.name(),
				None,
				super::webhook::EvaluationContext::response(self.original.as_deref(), self.llm.as_deref()),
			)
			.unwrap_or_else(|| guard.rejection.body.clone());
		StreamingGuardrailOutcome::Blocked(body)
	}
}

enum InspectionEngine {
	Windows(WindowInspection),
	Chat(Box<VerifiedChat>),
}

impl InspectionEngine {
	fn pending_bytes(&self) -> usize {
		match self {
			Self::Windows(window) => window.pending.len(),
			Self::Chat(chat) => chat.inspection.pending_bytes(),
		}
	}

	fn flush_aborted_guards(&mut self) {
		if let Self::Chat(chat) = self {
			chat.flush_guard_outcomes(false);
		}
	}

	fn clear(&mut self) {
		*self = Self::Windows(WindowInspection {
			pending: PendingText::new(false, 0),
			evaluators: Vec::new(),
			threshold: 0,
		});
	}
}

pin_project! {
	// One transport scheduler for windowed and verified per-channel inspection.
	pub struct GuardedSseBody {
		#[pin]
		inner: Option<agent_http::RawBody>,
		engine: InspectionEngine,
		buffer_limit: usize,
		held_wire: bytes::BytesMut,
		consumed_bytes: usize,
		wire_base: u64,
		retention_limit: usize,
		input: Option<Bytes>,
		upstream_eof: bool,
		native_format: Option<NativeStreamFormat>,
		semantic_error_reporter: Option<agent_http::SemanticErrorReporter>,
		retention: RetentionObserver,
		sse_decoder: SseDecoder,
		decode_buffer: bytes::BytesMut,
		trailers: Option<HeaderMap>,
		state: GuardedBodyState,
		// Owns the rate-limit logger; dropped only when this body is fully consumed,
		// so telemetry is recorded at the correct time.
		logger: Option<crate::llm::AmendOnDrop>,
	}
	impl PinnedDrop for GuardedSseBody {
		fn drop(this: Pin<&mut Self>) {
			// Publish known partial outcomes before the upstream body and logging owners
			// are dropped, including cancellation without a final poll.
			this.project().engine.flush_aborted_guards();
		}
	}
}

impl GuardedSseBody {
	/// Create a new `GuardedSseBody` with the default evaluation threshold.
	///
	/// * `inner` – the upstream SSE body.
	/// * `evaluators` – one evaluator per configured response guard.
	/// * `buffer_limit` – event line-byte limit and consumed-wire evaluation trigger;
	///   the retained raw-wire budget is derived as `4 * buffer_limit + 8`.
	/// * `logger` – rate-limit logger that must outlive the streaming response.
	// We do actually return Self; just wrapped in an http_body::Body. The annotation silences a false positive from clippy about that.
	#[allow(clippy::new_ret_no_self)]
	pub fn new(
		inner: agent_http::RawBody,
		evaluators: Vec<Box<dyn StreamingEvaluator>>,
		buffer_limit: usize,
		logger: Option<crate::llm::AmendOnDrop>,
	) -> agent_http::RawBody {
		Self::with_threshold(
			inner,
			evaluators,
			buffer_limit,
			logger,
			DEFAULT_EVAL_THRESHOLD,
		)
	}

	/// Like [`GuardedSseBody::new`] but with an explicit evaluation threshold.
	pub fn with_threshold(
		inner: agent_http::RawBody,
		evaluators: Vec<Box<dyn StreamingEvaluator>>,
		buffer_limit: usize,
		logger: Option<crate::llm::AmendOnDrop>,
		eval_threshold: usize,
	) -> agent_http::RawBody {
		Self::with_options(
			inner,
			evaluators,
			buffer_limit,
			logger,
			eval_threshold,
			false,
		)
	}

	/// Keep Chat Completions choices and inspected field kinds in separate windows.
	pub fn chat_completions(
		inner: agent_http::RawBody,
		evaluators: Vec<Box<dyn StreamingEvaluator>>,
		buffer_limit: usize,
		logger: Option<crate::llm::AmendOnDrop>,
	) -> agent_http::RawBody {
		Self::with_options(
			inner,
			evaluators,
			buffer_limit,
			logger,
			DEFAULT_EVAL_THRESHOLD,
			true,
		)
	}

	/// Verified built-in plan for one guard, selected before provider dispatch.
	#[allow(clippy::too_many_arguments)]
	pub fn verified_builtin(
		inner: agent_http::RawBody,
		guard: ResponseGuard,
		capability: VerifiedBuiltinGuard,
		client: PolicyClient,
		guardrail_log: GuardrailLog,
		original: Option<Arc<RequestSnapshot>>,
		llm: Option<Arc<LLMContext>>,
		buffer_limit: usize,
		logger: Option<crate::llm::AmendOnDrop>,
	) -> agent_http::RawBody {
		agent_http::RawBody::new(Self::configured_verified_builtin(
			inner,
			guard,
			capability,
			client,
			guardrail_log,
			original,
			llm,
			buffer_limit,
			logger,
		))
	}

	#[allow(clippy::too_many_arguments)]
	fn configured_verified_builtin(
		inner: agent_http::RawBody,
		guard: ResponseGuard,
		capability: VerifiedBuiltinGuard,
		client: PolicyClient,
		guardrail_log: GuardrailLog,
		original: Option<Arc<RequestSnapshot>>,
		llm: Option<Arc<LLMContext>>,
		buffer_limit: usize,
		logger: Option<crate::llm::AmendOnDrop>,
	) -> Self {
		let mut body = Self::configured(inner, Vec::new(), buffer_limit, logger, 0, true);
		body.engine = InspectionEngine::Chat(Box::new(VerifiedChat {
			inspection: match capability.ordered_mask {
				Some(order) => CommittedChatInspection::new_ordered_mask(buffer_limit, order),
				None => CommittedChatInspection::new(buffer_limit, capability.detectors, capability.action),
			},
			records: VerifiedGuardRecords::Single {
				guard: Box::new(guard),
				metric: StreamGuardMetric {
					client,
					worst_action: None,
				},
			},
			guardrail_log,
			original,
			llm,
		}));
		body
	}

	/// Ordered pure Reject guards share detector work and settle the first configured match.
	#[allow(clippy::too_many_arguments)]
	pub fn verified_builtin_rejects(
		inner: agent_http::RawBody,
		guards: Vec<ResponseGuard>,
		capability: VerifiedBuiltinRejectGuards,
		client: PolicyClient,
		guardrail_log: GuardrailLog,
		original: Option<Arc<RequestSnapshot>>,
		llm: Option<Arc<LLMContext>>,
		buffer_limit: usize,
		logger: Option<crate::llm::AmendOnDrop>,
	) -> agent_http::RawBody {
		agent_http::RawBody::new(Self::configured_verified_builtin_rejects(
			inner,
			guards,
			capability,
			client,
			guardrail_log,
			original,
			llm,
			buffer_limit,
			logger,
		))
	}
	#[allow(clippy::too_many_arguments)]
	fn configured_verified_builtin_rejects(
		inner: agent_http::RawBody,
		guards: Vec<ResponseGuard>,
		capability: VerifiedBuiltinRejectGuards,
		client: PolicyClient,
		guardrail_log: GuardrailLog,
		original: Option<Arc<RequestSnapshot>>,
		llm: Option<Arc<LLMContext>>,
		buffer_limit: usize,
		logger: Option<crate::llm::AmendOnDrop>,
	) -> Self {
		let mut body = Self::configured(inner, Vec::new(), buffer_limit, logger, 0, true);
		// Raw guard count includes duplicate groups: deduplicating scanner work must not
		// evade the guard ledger/log metadata bound. Check before new runtime allocation.
		if guards.len() != capability.guards.len()
			|| guards.len() < 2
			|| guards
				.len()
				.checked_mul(96)
				.is_none_or(|charge| charge > buffer_limit)
		{
			body.state = GuardedBodyState::Failed(inspection_error(
				"verified Chat guard metadata budget exceeded",
			));
			return body;
		}
		let inspection = match CommittedChatInspection::new_reject_guards(buffer_limit, capability) {
			Ok(inspection) => inspection,
			Err(error) => {
				body.state = GuardedBodyState::Failed(error);
				return body;
			},
		};
		body.engine = InspectionEngine::Chat(Box::new(VerifiedChat {
			inspection,
			records: VerifiedGuardRecords::Rejects {
				guards,
				client,
				recorded: false,
			},
			guardrail_log,
			original,
			llm,
		}));
		body
	}

	#[allow(clippy::too_many_arguments)]
	pub fn verified_builtin_masks(
		inner: agent_http::RawBody,
		guards: Vec<ResponseGuard>,
		capability: VerifiedBuiltinMaskGuards,
		client: PolicyClient,
		guardrail_log: GuardrailLog,
		original: Option<Arc<RequestSnapshot>>,
		llm: Option<Arc<LLMContext>>,
		buffer_limit: usize,
		logger: Option<crate::llm::AmendOnDrop>,
	) -> agent_http::RawBody {
		agent_http::RawBody::new(Self::configured_verified_builtin_masks(
			inner,
			guards,
			capability,
			client,
			guardrail_log,
			original,
			llm,
			buffer_limit,
			logger,
		))
	}
	#[allow(clippy::too_many_arguments)]
	fn configured_verified_builtin_masks(
		inner: agent_http::RawBody,
		guards: Vec<ResponseGuard>,
		capability: VerifiedBuiltinMaskGuards,
		client: PolicyClient,
		guardrail_log: GuardrailLog,
		original: Option<Arc<RequestSnapshot>>,
		llm: Option<Arc<LLMContext>>,
		buffer_limit: usize,
		logger: Option<crate::llm::AmendOnDrop>,
	) -> Self {
		let mut body = Self::configured(inner, Vec::new(), buffer_limit, logger, 0, true);
		if guards.len() != capability.guard_count {
			body.state =
				GuardedBodyState::Failed(inspection_error("verified Chat mask guard count invalid"));
			return body;
		}
		let inspection = match CommittedChatInspection::new_mask_guards(buffer_limit, capability) {
			Ok(inspection) => inspection,
			Err(error) => {
				body.state = GuardedBodyState::Failed(error);
				return body;
			},
		};
		body.engine = InspectionEngine::Chat(Box::new(VerifiedChat {
			inspection,
			records: VerifiedGuardRecords::Masks {
				guards,
				client,
				recorded: false,
			},
			guardrail_log,
			original,
			llm,
		}));
		body
	}

	#[allow(clippy::too_many_arguments)]
	pub fn verified_builtin_sequence(
		inner: agent_http::RawBody,
		guards: Vec<ResponseGuard>,
		capability: VerifiedBuiltinSequence,
		client: PolicyClient,
		guardrail_log: GuardrailLog,
		original: Option<Arc<RequestSnapshot>>,
		llm: Option<Arc<LLMContext>>,
		buffer_limit: usize,
		logger: Option<crate::llm::AmendOnDrop>,
	) -> agent_http::RawBody {
		agent_http::RawBody::new(Self::configured_verified_builtin_sequence(
			inner,
			guards,
			capability,
			client,
			guardrail_log,
			original,
			llm,
			buffer_limit,
			logger,
		))
	}
	#[allow(clippy::too_many_arguments)]
	fn configured_verified_builtin_sequence(
		inner: agent_http::RawBody,
		guards: Vec<ResponseGuard>,
		capability: VerifiedBuiltinSequence,
		client: PolicyClient,
		guardrail_log: GuardrailLog,
		original: Option<Arc<RequestSnapshot>>,
		llm: Option<Arc<LLMContext>>,
		buffer_limit: usize,
		logger: Option<crate::llm::AmendOnDrop>,
	) -> Self {
		Self::configured_builtin_sequence(
			inner,
			guards,
			capability,
			client,
			guardrail_log,
			original,
			llm,
			buffer_limit,
			logger,
			None,
		)
	}

	#[cfg(all(test, agw_all_builtin_recognizers))]
	#[allow(clippy::too_many_arguments)]
	fn configured_chat_tool_sequence(
		inner: agent_http::RawBody,
		guards: Vec<ResponseGuard>,
		capability: VerifiedBuiltinSequence,
		client: PolicyClient,
		guardrail_log: GuardrailLog,
		original: Option<Arc<RequestSnapshot>>,
		llm: Option<Arc<LLMContext>>,
		buffer_limit: usize,
		logger: Option<crate::llm::AmendOnDrop>,
	) -> Self {
		Self::configured_builtin_sequence(
			inner,
			guards,
			capability,
			client,
			guardrail_log,
			original,
			llm,
			buffer_limit,
			logger,
			Some(NativeStreamFormat::ChatTools),
		)
	}

	#[allow(clippy::too_many_arguments)]
	pub(crate) fn verified_native_sequence(
		inner: agent_http::RawBody,
		guards: Vec<ResponseGuard>,
		capability: VerifiedBuiltinSequence,
		client: PolicyClient,
		guardrail_log: GuardrailLog,
		original: Option<Arc<RequestSnapshot>>,
		llm: Option<Arc<LLMContext>>,
		buffer_limit: usize,
		logger: Option<crate::llm::AmendOnDrop>,
		error_reporter: agent_http::SemanticErrorReporter,
		native_format: NativeStreamFormat,
	) -> agent_http::RawBody {
		let mut body = Self::configured_builtin_sequence(
			inner,
			guards,
			capability,
			client,
			guardrail_log,
			original,
			llm,
			buffer_limit,
			logger,
			Some(native_format),
		);
		body.semantic_error_reporter = Some(error_reporter);
		agent_http::RawBody::new(body)
	}

	#[allow(clippy::too_many_arguments)]
	fn configured_builtin_sequence(
		inner: agent_http::RawBody,
		guards: Vec<ResponseGuard>,
		capability: VerifiedBuiltinSequence,
		client: PolicyClient,
		guardrail_log: GuardrailLog,
		original: Option<Arc<RequestSnapshot>>,
		llm: Option<Arc<LLMContext>>,
		buffer_limit: usize,
		logger: Option<crate::llm::AmendOnDrop>,
		native_format: Option<NativeStreamFormat>,
	) -> Self {
		let mut body = Self::configured(inner, Vec::new(), buffer_limit, logger, 0, true);
		if guards.len() != capability.actions.len() {
			body.state = GuardedBodyState::Failed(inspection_error(
				"verified Chat sequence guard count invalid",
			));
			return body;
		}
		body.native_format = native_format;
		if native_format.is_some() {
			body.sse_decoder = SseDecoder::new(buffer_limit).with_event_type();
		}
		let inspection = match match native_format {
			Some(NativeStreamFormat::ChatTools) => {
				CommittedChatInspection::new_chat_tools_sequence(buffer_limit, capability)
			},
			Some(NativeStreamFormat::Responses) => {
				CommittedChatInspection::new_responses_sequence(buffer_limit, capability)
			},
			Some(NativeStreamFormat::Messages) => {
				CommittedChatInspection::new_messages_sequence(buffer_limit, capability)
			},
			Some(NativeStreamFormat::GenerateContent) => {
				CommittedChatInspection::new_generate_content_sequence(buffer_limit, capability)
			},
			None => CommittedChatInspection::new_sequence(buffer_limit, capability),
		} {
			Ok(inspection) => inspection,
			Err(error) => {
				body.state = GuardedBodyState::Failed(error);
				return body;
			},
		};
		body.engine = InspectionEngine::Chat(Box::new(VerifiedChat {
			inspection,
			records: VerifiedGuardRecords::Sequence {
				guards,
				client,
				recorded: false,
			},
			guardrail_log,
			original,
			llm,
		}));
		body
	}

	fn with_options(
		inner: agent_http::RawBody,
		evaluators: Vec<Box<dyn StreamingEvaluator>>,
		buffer_limit: usize,
		logger: Option<crate::llm::AmendOnDrop>,
		eval_threshold: usize,
		chat: bool,
	) -> agent_http::RawBody {
		agent_http::RawBody::new(Self::configured(
			inner,
			evaluators,
			buffer_limit,
			logger,
			eval_threshold,
			chat,
		))
	}

	fn configured(
		inner: agent_http::RawBody,
		evaluators: Vec<Box<dyn StreamingEvaluator>>,
		buffer_limit: usize,
		logger: Option<crate::llm::AmendOnDrop>,
		eval_threshold: usize,
		chat: bool,
	) -> Self {
		// B counts event line bytes. CR/LF overhead, a BOM, one excess byte,
		// and a prior consumed prefix below B fit within this derived wire bound.
		let limit = buffer_limit
			.checked_mul(4)
			.and_then(|bytes| bytes.checked_add(8));
		Self {
			inner: Some(inner),
			engine: InspectionEngine::Windows(WindowInspection {
				pending: PendingText::new(chat, buffer_limit),
				evaluators,
				threshold: eval_threshold,
			}),
			buffer_limit,
			held_wire: bytes::BytesMut::new(),
			consumed_bytes: 0,
			wire_base: 0,
			retention_limit: limit.unwrap_or(0),
			input: None,
			upstream_eof: false,
			native_format: None,
			semantic_error_reporter: None,
			retention: RetentionObserver::default(),
			sse_decoder: SseDecoder::new(buffer_limit),
			decode_buffer: bytes::BytesMut::new(),
			trailers: None,
			state: if limit.is_some() {
				GuardedBodyState::Buffering
			} else {
				GuardedBodyState::Failed(inspection_error(
					"streaming guardrail retention budget overflow",
				))
			},
			logger,
		}
	}

	/// Extract text and reasoning deltas from an SSE event's data if present.
	fn extract_text_delta(v: &serde_json::Value) -> Option<ResponseDelta> {
		let str_at = |v: &serde_json::Value, key: &str| v.get(key)?.as_str().map(str::to_string);
		let mut out = ResponseDelta::default();
		// OpenAI Responses
		match v.get("type").and_then(|t| t.as_str()) {
			Some("response.output_text.delta") => {
				out.text = str_at(v, "delta")?;
				return Some(out);
			},
			Some("response.reasoning_text.delta" | "response.reasoning_summary_text.delta") => {
				out.reasoning = str_at(v, "delta")?;
				return Some(out);
			},
			_ => {},
		}
		// OpenAI completions.
		if let Some(choices) = streaming_chat::choices(v) {
			for choice in choices {
				for (field, text) in choice.text_fields() {
					match field {
						ChatTextField::Content => out.text.push_str(text),
						ChatTextField::Reasoning
						| ChatTextField::ReasoningContent
						| ChatTextField::LegacyReasoningDetails => out.reasoning.push_str(text),
					}
				}
				for text in choice.reasoning_details() {
					out.reasoning.push_str(text);
				}
			}
			return Some(out);
		}
		// Anthropic messages
		if let Some(delta) = v.get("delta").or_else(|| v.get("content_block")) {
			if let Some(text) = str_at(delta, "text") {
				out.text = text;
				return Some(out);
			}
			if let Some(thinking) = str_at(delta, "thinking") {
				out.reasoning = thinking;
				return Some(out);
			}
		}
		// Gemini
		if let Some(candidates) = v.get("candidates").and_then(|c| c.as_array()) {
			for part in candidates
				.iter()
				.filter_map(|c| c.get("content")?.get("parts")?.as_array())
				.flatten()
			{
				let Some(text) = part.get("text").and_then(|t| t.as_str()) else {
					continue;
				};
				if part.get("thought").and_then(|t| t.as_bool()) == Some(true) {
					out.reasoning.push_str(text);
				} else {
					out.text.push_str(text);
				}
			}
			return Some(out);
		}
		None
	}
}

impl http_body::Body for GuardedSseBody {
	type Data = Bytes;
	type Error = crate::http::Error;

	fn poll_frame(
		self: Pin<&mut Self>,
		cx: &mut Context<'_>,
	) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
		let mut this = self.project();

		let mut steps = 0;
		let mut fed = 0;
		loop {
			this.retention.observe(
				this.held_wire.len(),
				this.decode_buffer.len(),
				this.engine.pending_bytes(),
				this.input.as_ref().map_or(0, Bytes::len),
			);
			// Terminal states clean up immediately, even after exhausting the work budget.
			if matches!(this.state, GuardedBodyState::Buffering)
				&& (steps >= MAX_POLL_STEPS || fed >= MAX_POLL_FEED_BYTES)
			{
				cx.waker().wake_by_ref();
				return Poll::Pending;
			}
			match this.state {
				// -----------------------------------------------------------------
				// Flushing: yield held frames one at a time.
				// -----------------------------------------------------------------
				GuardedBodyState::Flushing { queue, eof } => {
					if let Some(frame) = queue.pop_front() {
						return Poll::Ready(Some(Ok(Frame::data(frame))));
					} else if *eof {
						*this.state = GuardedBodyState::Done;
						if let Some(trailers) = this.trailers.take() {
							return Poll::Ready(Some(Ok(Frame::trailers(trailers))));
						}
					} else {
						*this.state = GuardedBodyState::Buffering;
					}
				},
				// -----------------------------------------------------------------
				// Terminal states never retain or release pending upstream content.
				// -----------------------------------------------------------------
				GuardedBodyState::Blocked(_) | GuardedBodyState::Failed(_) | GuardedBodyState::Done => {
					let result = match std::mem::replace(this.state, GuardedBodyState::Done) {
						GuardedBodyState::Blocked(blocked) => {
							if let Some(format) = *this.native_format {
								let sequence = match this.engine {
									InspectionEngine::Chat(chat) => chat.inspection.native_error_sequence(),
									_ => None,
								};
								let StreamingGuardrailOutcome::Blocked(body) = blocked;
								Some(
									format
										.error_sse(
											sequence,
											"guardrail_intervention",
											&String::from_utf8_lossy(&body),
										)
										.map(Frame::data)
										.ok_or_else(|| inspection_error("native error sequence overflow")),
								)
							} else {
								Some(Ok(Frame::data(guardrail_blocked_sse_bytes(blocked))))
							}
						},
						GuardedBodyState::Failed(error) if this.native_format.is_some() => {
							let sequence = match this.engine {
								InspectionEngine::Chat(chat) => chat.inspection.native_error_sequence(),
								_ => None,
							};
							let payload = this.native_format.expect("native format").error_sse(
								sequence,
								"response_inspection_failed",
								"Response inspection failed",
							);
							Some(if let Some(payload) = payload {
								// An immediate transport error could discard this native error frame.
								// Report inspection failure to the managed owner, then finish HTTP normally.
								if let Some(reporter) = this.semantic_error_reporter.as_ref() {
									reporter.report(error);
								}
								Ok(Frame::data(payload))
							} else {
								Err(error)
							})
						},
						GuardedBodyState::Failed(error) => Some(Err(error)),
						GuardedBodyState::Done => None,
						_ => unreachable!(),
					};
					this.engine.flush_aborted_guards();
					this.inner.set(None);
					this.held_wire.clear();
					*this.consumed_bytes = 0;
					this.input.take();
					this.engine.clear();
					this.decode_buffer.clear();
					*this.sse_decoder = SseDecoder::new(*this.buffer_limit);
					this.trailers.take();
					this.logger.take();
					return Poll::Ready(result);
				},
				// -----------------------------------------------------------------
				// Evaluating: poll the guardrail future for the current window.
				// -----------------------------------------------------------------
				GuardedBodyState::Evaluating { fut, eof } => match fut.as_mut().poll(cx) {
					Poll::Pending => return Poll::Pending,
					Poll::Ready((evaluators, blocked_body)) => {
						let InspectionEngine::Windows(window) = this.engine else {
							unreachable!()
						};
						window.evaluators = evaluators;
						if let Some(body) = blocked_body {
							*this.state = GuardedBodyState::Blocked(body);
						} else {
							let release = if *eof {
								this.held_wire.len()
							} else {
								*this.consumed_bytes
							};
							let queue =
								release_decoded(this.held_wire, this.consumed_bytes, this.wire_base, release);
							*this.state = GuardedBodyState::Flushing { queue, eof: *eof };
						}
					},
				},
				// -----------------------------------------------------------------
				// Buffering: read from upstream, holding frames until threshold.
				// -----------------------------------------------------------------
				GuardedBodyState::Buffering => {
					steps += 1;
					if let InspectionEngine::Chat(chat) = this.engine {
						let ready = match chat
							.inspection
							.prepare_ready(*this.wire_base, this.held_wire)
						{
							Ok(ready) => ready,
							Err(error) => {
								*this.state = GuardedBodyState::Failed(error);
								continue;
							},
						};
						if chat.inspection.suppressing() {
							// The parsed active event owns its bounded semantic value. Original
							// consumed wire is no longer deliverable after any definite reject.
							let discard = *this.consumed_bytes;
							let Some(end) = this
								.wire_base
								.checked_add(discard as u64)
								.filter(|_| discard <= this.held_wire.len())
							else {
								*this.state = GuardedBodyState::Failed(inspection_error(
									"verified Chat discard offset invalid",
								));
								continue;
							};
							let _ = this.held_wire.split_to(discard);
							*this.wire_base = end;
							*this.consumed_bytes = 0;
							if chat.inspection.rejection_winner().is_some() {
								*this.state = GuardedBodyState::Blocked(chat.blocked());
								continue;
							}
						}
						let complete = chat.inspection.is_complete();
						if ready.is_some() || complete {
							if ready.as_ref().is_some_and(|ready| ready.masked) {
								chat.record(GuardrailAction::Mask);
							}
							if complete && (chat.inspection.inspected_text() || chat.record_empty_completion()) {
								chat.record(GuardrailAction::Allow);
							}
							let queue = match ready {
								Some(ready) => {
									let through_event = ready.through_event;
									match release_prepared(this.held_wire, this.consumed_bytes, this.wire_base, ready)
									{
										Ok(queue) => {
											chat.inspection.mark_prepared(through_event);
											queue
										},
										Err(error) => {
											*this.state = GuardedBodyState::Failed(error);
											continue;
										},
									}
								},
								None => VecDeque::new(),
							};
							if complete {
								chat.flush_guard_outcomes(true);
							}
							*this.state = GuardedBodyState::Flushing {
								queue,
								eof: complete,
							};
							continue;
						}
						if chat.inspection.has_active() {
							match chat.inspection.advance() {
								Err(error) => *this.state = GuardedBodyState::Failed(error),
								Ok(Advance::Rejected) => *this.state = GuardedBodyState::Blocked(chat.blocked()),
								Ok(Advance::Continue) => {},
								Ok(Advance::WorkYield) => {
									cx.waker().wake_by_ref();
									return Poll::Pending;
								},
							}
							continue;
						}
					}

					let eof = *this.upstream_eof && this.input.is_none();
					let unit = match decode_one(this.sse_decoder, this.decode_buffer, eof) {
						Ok(unit) => unit,
						Err(error) => {
							*this.state = GuardedBodyState::Failed(error);
							continue;
						},
					};
					let has_event = unit.frame.is_some();
					let final_unit = eof && !has_event;
					*this.consumed_bytes += unit.consumed_wire;
					match this.engine {
						InspectionEngine::Windows(window) => {
							if let Some(frame) = unit.frame
								&& let Err(error) = take_text_delta(frame, &mut window.pending)
							{
								*this.state = GuardedBodyState::Failed(error);
								continue;
							}
							this.retention.observe(
								this.held_wire.len(),
								this.decode_buffer.len(),
								window.pending.len(),
								this.input.as_ref().map_or(0, Bytes::len),
							);
							let reached_trigger = window.pending.len() >= window.threshold
								|| *this.consumed_bytes >= *this.buffer_limit;
							if final_unit
								|| (reached_trigger && (has_event || unit.consumed_wire > 0))
								|| (window.pending.is_empty() && *this.consumed_bytes > 0)
							{
								if window.pending.is_empty() {
									let release = if final_unit {
										this.held_wire.len()
									} else {
										*this.consumed_bytes
									};
									let queue =
										release_decoded(this.held_wire, this.consumed_bytes, this.wire_base, release);
									*this.state = GuardedBodyState::Flushing {
										queue,
										eof: final_unit,
									};
								} else {
									let windows = window.pending.take_windows();
									let evaluators = std::mem::take(&mut window.evaluators);
									*this.state = GuardedBodyState::Evaluating {
										fut: Box::pin(evaluate_windows(evaluators, windows)),
										eof: final_unit,
									};
								}
								continue;
							}
						},
						InspectionEngine::Chat(chat) => {
							// A successful EOF can leave a final LF/comment residue in the decoder.
							let previous_end = *this.consumed_bytes - unit.consumed_wire;
							if final_unit {
								*this.consumed_bytes = this.held_wire.len();
							}
							let end = *this.wire_base + *this.consumed_bytes as u64;
							if let Err(error) = chat.inspection.on_typed_unit(
								unit.frame,
								end,
								*this.consumed_bytes > previous_end,
								final_unit,
								this.sse_decoder.event_type(),
							) {
								*this.state = GuardedBodyState::Failed(error);
								continue;
							}
							if final_unit || chat.inspection.has_active() {
								continue;
							}
						},
					}
					if has_event || unit.consumed_wire > 0 {
						continue;
					}

					if let Some(input) = this.input.as_mut() {
						let available = this.retention_limit.saturating_sub(this.held_wire.len());
						let size = input
							.len()
							.min(FEED_QUANTUM)
							.min(available)
							.min(MAX_POLL_FEED_BYTES - fed);
						if size == 0 {
							*this.state = GuardedBodyState::Failed(inspection_error(
								"streaming guardrail retained wire limit exceeded",
							));
							continue;
						}
						// End each feed at the first CR or LF. Only the existing decoder
						// interprets lines; this keeps control-record scheduling independent
						// of upstream frame boundaries, including split CRLF delimiters.
						let size = input[..size]
							.iter()
							.position(|byte| matches!(byte, b'\r' | b'\n'))
							.map_or(size, |at| at + 1);
						if this
							.wire_base
							.checked_add(this.held_wire.len() as u64)
							.and_then(|end| end.checked_add(size as u64))
							.is_none()
						{
							*this.state =
								GuardedBodyState::Failed(inspection_error("streaming wire offset overflow"));
							continue;
						}
						let data = input.split_to(size);
						fed += size;
						this.decode_buffer.extend_from_slice(&data);
						this.held_wire.extend_from_slice(&data);
						if input.is_empty() {
							this.input.take();
						}
						continue;
					}

					let upstream = this
						.inner
						.as_mut()
						.as_pin_mut()
						.expect("EOF handled before polling")
						.poll_frame(cx);
					match upstream {
						Poll::Pending => return Poll::Pending,
						Poll::Ready(Some(Err(error))) => *this.state = GuardedBodyState::Failed(error),
						Poll::Ready(Some(Ok(frame))) => match frame.into_data() {
							Ok(data) => {
								if this.trailers.is_some() {
									*this.state =
										GuardedBodyState::Failed(inspection_error("stream data follows trailers"));
									continue;
								}
								if !data.is_empty() {
									*this.input = Some(data);
								}
							},
							Err(frame) => {
								if this.trailers.is_some() {
									*this.state =
										GuardedBodyState::Failed(inspection_error("duplicate stream trailers"));
									continue;
								}
								*this.trailers = Some(frame.into_trailers().expect("non-data frame is trailers"));
								// Trailers are retained, but only a subsequent None establishes EOF.
							},
						},
						Poll::Ready(None) => *this.upstream_eof = true,
					}
				},
			}
		}
	}
}

/// Consume original offsets once; replacement lengths never change later source coordinates.
fn release_prepared(
	wire: &mut bytes::BytesMut,
	consumed_bytes: &mut usize,
	wire_base: &mut u64,
	prepared: PreparedRelease,
) -> Result<VecDeque<Bytes>, crate::http::Error> {
	let length = prepared
		.through_wire
		.checked_sub(*wire_base)
		.and_then(|n| usize::try_from(n).ok())
		.filter(|n| *n <= wire.len())
		.ok_or_else(|| inspection_error("verified Chat release prefix invalid"))?;
	let mut previous = *wire_base;
	for (range, _) in &prepared.replacements {
		if range.start < previous || range.end < range.start || range.end > prepared.through_wire {
			return Err(inspection_error("verified Chat replacement range invalid"));
		}
		previous = range.end;
	}
	let original = wire.split_to(length).freeze();
	let base = *wire_base;
	*wire_base = prepared.through_wire;
	*consumed_bytes = consumed_bytes.saturating_sub(length);
	let mut queue = VecDeque::new();
	let mut cursor = 0;
	for (range, bytes) in prepared.replacements {
		let start = (range.start - base) as usize;
		let end = (range.end - base) as usize;
		if start > cursor {
			queue.push_back(original.slice(cursor..start));
		}
		queue.push_back(bytes);
		cursor = end;
	}
	if cursor < length {
		queue.push_back(original.slice(cursor..));
	}
	Ok(queue)
}

/// Release only the original-wire prefix whose decoded events have passed inspection.
fn release_decoded(
	wire: &mut bytes::BytesMut,
	consumed_bytes: &mut usize,
	wire_base: &mut u64,
	consumed: usize,
) -> VecDeque<Bytes> {
	// EOF may include decoder-validated trailing controls not counted by decode().
	*consumed_bytes = consumed_bytes.saturating_sub(consumed);
	*wire_base += consumed as u64;
	take_decoded(wire, consumed)
}

fn take_decoded(wire: &mut bytes::BytesMut, consumed: usize) -> VecDeque<Bytes> {
	if consumed == 0 {
		VecDeque::new()
	} else {
		[wire.split_to(consumed).freeze()].into()
	}
}

struct DecodedUnit {
	consumed_wire: usize,
	frame: Option<SseFrame>,
}

fn decode_one(
	decoder: &mut SseDecoder,
	buffer: &mut bytes::BytesMut,
	eof: bool,
) -> Result<DecodedUnit, crate::http::Error> {
	let before = buffer.len();
	let frame = if eof {
		decoder.decode_eof(buffer)
	} else {
		decoder.decode(buffer)
	}
	.map_err(crate::http::Error::new)?;
	Ok(DecodedUnit {
		consumed_wire: before - buffer.len(),
		frame,
	})
}

fn inspection_error(reason: &'static str) -> crate::http::Error {
	crate::http::Error::new(std::io::Error::other(reason))
}

/// Parse protected events before their original wire bytes become eligible for release.
fn take_text_delta(
	frame: SseFrame,
	pending_text: &mut PendingText,
) -> Result<(), crate::http::Error> {
	match frame {
		SseFrame::Event(data) if data.as_ref() == b"[DONE]" => {},
		SseFrame::Event(data) => {
			let value = super::streaming_json::from_slice(&data).map_err(crate::http::Error::new)?;
			pending_text.append(&value)?;
		},
		SseFrame::TooLarge => {
			return Err(crate::http::Error::new(std::io::Error::other(
				"SSE event exceeds the streaming guardrail buffer limit",
			)));
		},
	}
	Ok(())
}

#[cfg(all(test, feature = "recognizer-email"))]
mod email_feature_tests;

#[cfg(all(test, agw_all_builtin_recognizers))]
mod sin_tests;

#[cfg(all(test, agw_all_builtin_recognizers))]
mod card_tests;

#[cfg(all(test, agw_all_builtin_recognizers))]
mod email_tests;

#[cfg(all(test, agw_all_builtin_recognizers))]
mod mask_tests;

#[cfg(all(test, agw_all_builtin_recognizers))]
mod committed_tests;

#[cfg(all(test, agw_all_builtin_recognizers))]
mod duplicate_tests;

#[cfg(all(test, agw_all_builtin_recognizers))]
mod retention_tests;

#[cfg(all(test, agw_all_builtin_recognizers))]
mod tests {
	use http_body_util::BodyExt as _;

	use super::*;

	struct PassEvaluator;

	impl StreamingEvaluator for PassEvaluator {
		fn evaluate<'a>(
			&'a mut self,
			_window: &'a str,
		) -> BoxFuture<'a, anyhow::Result<Option<StreamingGuardrailOutcome>>> {
			Box::pin(async move { Ok(None) })
		}
	}

	struct BlockEvaluator;

	impl StreamingEvaluator for BlockEvaluator {
		fn evaluate<'a>(
			&'a mut self,
			_window: &'a str,
		) -> BoxFuture<'a, anyhow::Result<Option<StreamingGuardrailOutcome>>> {
			Box::pin(async move {
				Ok(Some(StreamingGuardrailOutcome::Blocked(
					Bytes::from_static(b"blocked"),
				)))
			})
		}
	}

	struct PatternEvaluator {
		pattern: regex::Regex,
	}

	impl StreamingEvaluator for PatternEvaluator {
		fn evaluate<'a>(
			&'a mut self,
			window: &'a str,
		) -> BoxFuture<'a, anyhow::Result<Option<StreamingGuardrailOutcome>>> {
			Box::pin(async move {
				if self.pattern.is_match(window) {
					return Ok(Some(StreamingGuardrailOutcome::Blocked(
						Bytes::from_static(b"blocked"),
					)));
				}
				Ok(None)
			})
		}
	}

	struct ErrorEvaluator {
		mode: crate::llm::policy::FailureMode,
	}

	impl StreamingEvaluator for ErrorEvaluator {
		fn failure_mode(&self) -> crate::llm::policy::FailureMode {
			self.mode
		}

		fn evaluate<'a>(
			&'a mut self,
			_window: &'a str,
		) -> BoxFuture<'a, anyhow::Result<Option<StreamingGuardrailOutcome>>> {
			Box::pin(async move { Err(anyhow::anyhow!("simulated evaluator error")) })
		}
	}

	#[rstest::rstest]
	#[case::anthropic(
		r#"{"type":"error","error":{"message":"no"}}"#,
		"event: error\ndata: {\"type\":\"error\",\"error\":{\"message\":\"no\"}}\n\n"
	)]
	#[case::openai(
		"{\n\"error\": {\"message\": \"no\"}\n}",
		"data: {\"error\":{\"message\":\"no\"}}\n\n"
	)]
	#[case::responses(
		r#"{"type":"error","code":"blocked","message":"no"}"#,
		"event: error\ndata: {\"type\":\"error\",\"code\":\"blocked\",\"message\":\"no\"}\n\n"
	)]
	#[case::bare_error(
		r#"{"type":"permission_error","message":"no"}"#,
		"data: {\"error\":{\"type\":\"permission_error\",\"message\":\"no\"}}\n\n"
	)]
	#[case::plain_text(
		"no",
		"data: {\"error\":{\"type\":\"guardrail_blocked\",\"code\":\"guardrail_intervention\",\"message\":\"no\"}}\n\n"
	)]
	fn rejection_stream_event(#[case] body: &'static str, #[case] expected: &str) {
		let event = guardrail_blocked_sse_bytes(StreamingGuardrailOutcome::Blocked(body.into()));
		assert_eq!(event, expected);
	}

	fn sse_bytes(content: &str) -> Bytes {
		Bytes::from(format!("data: {}\n\n", content))
	}

	fn delta_bytes(text: &str) -> Bytes {
		sse_bytes(&format!(
			"{{\"choices\":[{{\"delta\":{{\"content\":\"{}\"}}}}]}}",
			text
		))
	}

	fn make_body(chunks: Vec<Bytes>) -> agent_http::RawBody {
		use std::convert::Infallible;

		use futures_util::stream;
		let stream = stream::iter(chunks.into_iter().map(Ok::<Bytes, Infallible>));
		agent_http::RawBody::from_stream(stream)
	}

	fn contains(haystack: &[u8], needle: &[u8]) -> bool {
		haystack.windows(needle.len()).any(|w| w == needle)
	}

	#[tokio::test]
	async fn test_pass_through() {
		let chunk = delta_bytes("hello");
		let done = sse_bytes("[DONE]");
		let body = make_body(vec![chunk.clone(), done.clone()]);

		let guarded = GuardedSseBody::new(body, vec![Box::new(PassEvaluator)], 1024 * 1024, None);

		let bytes = guarded.collect().await.unwrap().to_bytes();
		assert!(bytes.starts_with(&chunk));
	}

	#[tokio::test]
	async fn test_block() {
		let chunk = delta_bytes("bad content");
		let done = sse_bytes("[DONE]");
		let body = make_body(vec![chunk, done]);

		let guarded = GuardedSseBody::new(body, vec![Box::new(BlockEvaluator)], 1024 * 1024, None);

		let bytes = guarded.collect().await.unwrap().to_bytes();
		assert!(contains(&bytes, b"guardrail_blocked"));
		assert!(!contains(&bytes, b"bad content"));
	}

	fn pattern_evaluator(pattern: &str) -> PatternEvaluator {
		PatternEvaluator {
			pattern: regex::Regex::new(pattern).unwrap(),
		}
	}

	#[tokio::test]
	async fn test_regex_blocks_matching_response() {
		let chunk = delta_bytes("my SSN is 123-45-6789");
		let done = sse_bytes("[DONE]");
		let body = make_body(vec![chunk, done]);

		let guarded = GuardedSseBody::new(
			body,
			vec![Box::new(pattern_evaluator("SSN"))],
			1024 * 1024,
			None,
		);

		let bytes = guarded.collect().await.unwrap().to_bytes();
		assert!(contains(&bytes, b"guardrail_blocked"));
		assert!(!contains(&bytes, b"SSN"));
	}

	fn gemini_delta_bytes(text: &str, thought: &str) -> Bytes {
		sse_bytes(&format!(
			"{{\"candidates\":[{{\"content\":{{\"role\":\"model\",\"parts\":[{{\"text\":\"{}\",\"thought\":true}},{{\"text\":\"{}\"}}]}}}}]}}",
			thought, text
		))
	}

	#[tokio::test]
	async fn test_gemini_sse_text_is_evaluated() {
		let chunk1 = gemini_delta_bytes("my SSN", "planning the answer");
		let chunk2 = gemini_delta_bytes(" is 123-45-6789", "still planning");
		let body = make_body(vec![chunk1, chunk2]);

		let guarded = GuardedSseBody::new(
			body,
			vec![Box::new(pattern_evaluator("SSN is"))],
			1024 * 1024,
			None,
		);

		let bytes = guarded.collect().await.unwrap().to_bytes();
		assert!(contains(&bytes, b"guardrail_blocked"));
		assert!(!contains(&bytes, b"123-45-6789"));
	}

	#[tokio::test]
	async fn test_crlf_split_between_reads_is_evaluated() {
		let crlf = |chunk: Bytes| {
			String::from_utf8(chunk.to_vec())
				.unwrap()
				.replace('\n', "\r\n")
		};
		let input = crlf(gemini_delta_bytes("my SSN", "")) + &crlf(gemini_delta_bytes(" is 1", ""));
		let split = input.find("\r\n\r\n").unwrap() + 3;
		let body = make_body(vec![
			Bytes::from(input[..split].to_string()),
			Bytes::from(input[split..].to_string()),
		]);

		let guarded = GuardedSseBody::new(
			body,
			vec![Box::new(pattern_evaluator("SSN is"))],
			1024 * 1024,
			None,
		);

		let bytes = guarded.collect().await.unwrap().to_bytes();
		assert!(contains(&bytes, b"guardrail_blocked"));
		assert!(!contains(&bytes, b"SSN"));
	}

	#[tokio::test]
	async fn oversized_event_fails_before_later_content_is_evaluated() {
		let mut chunk = delta_bytes(&"x".repeat(300)).to_vec();
		chunk.extend_from_slice(&delta_bytes("my SSN is 1"));
		let body = make_body(vec![Bytes::from(chunk)]);

		let guarded = GuardedSseBody::new(body, vec![Box::new(pattern_evaluator("SSN is"))], 256, None);

		assert!(guarded.collect().await.is_err());
	}

	fn gemini_candidates_bytes(candidates: serde_json::Value) -> Bytes {
		sse_bytes(&serde_json::json!({ "candidates": candidates }).to_string())
	}

	#[tokio::test]
	async fn test_gemini_sse_evaluates_every_candidate() {
		// candidateCount is client-controlled: the guard-relevant text sits in candidates[1]
		// behind a candidates[0] that only carries a thought part.
		let chunk = gemini_candidates_bytes(serde_json::json!([
			{ "content": { "role": "model", "parts": [{ "text": "planning", "thought": true }] } },
			{ "content": { "role": "model", "parts": [{ "text": "my SSN is 123-45-6789" }] } }
		]));
		let body = make_body(vec![chunk]);

		let guarded = GuardedSseBody::new(
			body,
			vec![Box::new(pattern_evaluator("SSN"))],
			1024 * 1024,
			None,
		);

		let bytes = guarded.collect().await.unwrap().to_bytes();
		assert!(contains(&bytes, b"guardrail_blocked"));
		assert!(!contains(&bytes, b"123-45-6789"));
	}

	#[tokio::test]
	async fn test_gemini_sse_scans_past_a_candidate_without_content() {
		// A candidate can carry only a finishReason; that must not end the scan.
		let chunk = gemini_candidates_bytes(serde_json::json!([
			{ "finishReason": "STOP" },
			{ "content": { "role": "model", "parts": [{ "text": "forbidden words" }] } }
		]));
		let body = make_body(vec![chunk]);

		let guarded = GuardedSseBody::new(
			body,
			vec![Box::new(pattern_evaluator("forbidden"))],
			1024 * 1024,
			None,
		);

		let bytes = guarded.collect().await.unwrap().to_bytes();
		assert!(contains(&bytes, b"guardrail_blocked"));
		assert!(!contains(&bytes, b"forbidden"));
	}

	fn text_delta(chunk: serde_json::Value) -> Option<Vec<String>> {
		GuardedSseBody::extract_text_delta(&chunk)
			.map(|mut delta| delta.take_windows(&mut ResponseDelta::default()))
	}

	#[test]
	fn test_extract_text_delta_matches_one_arm_per_chunk_shape() {
		assert_eq!(
			text_delta(serde_json::json!({ "type": "response.output_text.delta", "delta": "a" })),
			Some(vec!["a".to_string()])
		);
		assert_eq!(
			text_delta(serde_json::json!({ "choices": [{ "delta": { "content": "b" } }] })),
			Some(vec!["b".to_string()])
		);
		assert_eq!(
			text_delta(serde_json::json!({ "type": "content_block_delta", "delta": { "text": "c" } })),
			Some(vec!["c".to_string()])
		);
		assert_eq!(
			text_delta(serde_json::json!({
				"candidates": [
					{ "content": { "parts": [{ "text": "d" }] } },
					{ "content": { "parts": [{ "text": "e" }, { "text": "skip", "thought": true }] } }
				]
			})),
			Some(vec!["skip".to_string(), "de".to_string()])
		);
		assert_eq!(text_delta(serde_json::json!({ "usageMetadata": {} })), None);
	}

	#[test]
	fn chat_field_view_preserves_legacy_reasoning_details_order() {
		assert_eq!(
			text_delta(serde_json::json!({"choices": [
				{"index": 9, "delta": {"content": "a", "reasoning": "b", "reasoning_content": "c", "reasoning_details": [
					{"type": "reasoning.text", "text": "d"}, {"type": "reasoning.summary", "summary": "e"},
					{"type": "reasoning.encrypted", "data": "excluded"}
				], "refusal": "excluded", "tool_calls": [{"function": {"arguments": "excluded"}}]}},
				{"index": 1, "delta": {"content": "f", "reasoning": "g", "reasoning_content": "h", "reasoning_details": [
					{"type": "reasoning.text", "text": "i"}
				]}},
				{"delta": {"content": "j", "reasoning": null}}, {"delta": null}
			]})),
			Some(vec!["bcdeghi".into(), "afj".into()])
		);
	}

	#[tokio::test]
	async fn test_gemini_sse_evaluates_thought_parts() {
		let chunk = gemini_delta_bytes("all good", "forbidden");
		let body = make_body(vec![chunk.clone()]);

		let guarded = GuardedSseBody::new(
			body,
			vec![Box::new(pattern_evaluator("forbidden"))],
			1024 * 1024,
			None,
		);

		let bytes = guarded.collect().await.unwrap().to_bytes();
		assert!(!contains(&bytes, b"forbidden"));
		assert!(contains(&bytes, b"guardrail_blocked"));
	}

	#[rstest::rstest]
	#[case::responses(serde_json::json!({"type": "response.reasoning_text.delta", "delta": "forbidden"}))]
	#[case::responses_summary(serde_json::json!({"type": "response.reasoning_summary_text.delta", "delta": "forbidden"}))]
	#[case::completions(serde_json::json!({"choices": [{"delta": {"reasoning": "forbidden", "content": "fine"}}]}))]
	#[case::completions_reasoning_content(serde_json::json!({"choices": [{"delta": {"reasoning_content": "forbidden", "content": null}}]}))]
	#[case::completions_details(serde_json::json!({"choices": [{"delta": {"reasoning_details": [{"type": "reasoning.text", "text": "forbidden"}]}}]}))]
	#[case::completions_summary(serde_json::json!({"choices": [{"delta": {"reasoning_details": [{"type": "reasoning.summary", "summary": "forbidden"}]}}]}))]
	#[case::second_choice(serde_json::json!({"choices": [{"delta": {"content": "fine"}}, {"delta": {"reasoning_content": "forbidden"}}]}))]
	#[case::anthropic(serde_json::json!({"type": "content_block_delta", "delta": {"type": "thinking_delta", "thinking": "forbidden"}}))]
	#[case::anthropic_start(serde_json::json!({"type": "content_block_start", "content_block": {"type": "thinking", "thinking": "forbidden", "signature": "opaque"}}))]
	#[tokio::test]
	async fn reasoning_delta_is_blocked_before_forwarding(#[case] chunk: serde_json::Value) {
		let chunk = sse_bytes(&chunk.to_string());
		// Exercise partial SSE frames as well as reasoning-only responses at EOF.
		let split = chunk.len() / 2;
		let body = make_body(vec![chunk.slice(..split), chunk.slice(split..)]);
		let guarded = GuardedSseBody::new(
			body,
			vec![Box::new(pattern_evaluator("forbidden"))],
			1024 * 1024,
			None,
		);
		let bytes = guarded.collect().await.unwrap().to_bytes();
		assert!(contains(&bytes, b"guardrail_blocked"));
		assert!(!contains(&bytes, b"forbidden"));
	}

	#[rstest::rstest]
	#[case::reasoning(false)]
	#[case::answer(true)]
	#[tokio::test]
	async fn interleaved_reasoning_preserves_overlap(#[case] match_answer: bool) {
		let chunks: Vec<_> = [("credit", "fine"), (" card", "also fine")]
			.into_iter()
			.map(|(a, r)| {
				if match_answer {
					gemini_delta_bytes(a, r)
				} else {
					gemini_delta_bytes(r, a)
				}
			})
			.collect();
		// Check both a single window at EOF and a match spanning evaluation windows.
		for threshold in [4, DEFAULT_EVAL_THRESHOLD] {
			let guarded = GuardedSseBody::with_threshold(
				make_body(chunks.clone()),
				vec![Box::new(pattern_evaluator("credit card"))],
				1024 * 1024,
				None,
				threshold,
			);
			let bytes = guarded.collect().await.unwrap().to_bytes();
			assert!(contains(&bytes, b"guardrail_blocked"));
			assert!(!contains(&bytes, b" card"));
		}
	}

	#[tokio::test]
	async fn reasoning_and_answer_do_not_match_across_streams() {
		let guarded = GuardedSseBody::new(
			make_body(vec![gemini_delta_bytes("card", "credit")]),
			vec![Box::new(pattern_evaluator(r"credit\s*card"))],
			1024 * 1024,
			None,
		);
		let bytes = guarded.collect().await.unwrap().to_bytes();
		assert!(!contains(&bytes, b"guardrail_blocked"));
	}

	#[tokio::test]
	async fn opaque_reasoning_is_not_scanned() {
		let chunks = vec![
			sse_bytes(
				r#"{"type":"content_block_delta","delta":{"type":"signature_delta","signature":"forbidden"}}"#,
			),
			sse_bytes(
				r#"{"type":"content_block_start","content_block":{"type":"redacted_thinking","data":"forbidden"}}"#,
			),
			sse_bytes(
				r#"{"choices":[{"delta":{"reasoning_details":[{"type":"reasoning.encrypted","data":"forbidden"}]}}]}"#,
			),
		];
		let expected: Vec<u8> = chunks.iter().flat_map(|c| c.iter().copied()).collect();
		let guarded = GuardedSseBody::new(
			make_body(chunks),
			vec![Box::new(pattern_evaluator("forbidden"))],
			1024 * 1024,
			None,
		);
		assert_eq!(
			guarded.collect().await.unwrap().to_bytes().as_ref(),
			expected
		);
	}

	#[tokio::test]
	async fn test_regex_passes_non_matching_response() {
		let chunk = delta_bytes("hello world");
		let done = sse_bytes("[DONE]");
		let body = make_body(vec![chunk.clone(), done]);

		let guarded = GuardedSseBody::new(
			body,
			vec![Box::new(pattern_evaluator("SSN"))],
			1024 * 1024,
			None,
		);

		let bytes = guarded.collect().await.unwrap().to_bytes();
		assert!(bytes.starts_with(&chunk));
		assert!(!contains(&bytes, b"guardrail_blocked"));
	}

	#[tokio::test]
	async fn test_regex_accumulates_within_batch() {
		let chunk1 = delta_bytes("my credit");
		let chunk2 = delta_bytes(" card");
		let done = sse_bytes("[DONE]");
		let body = make_body(vec![chunk1, chunk2, done]);

		let guarded = GuardedSseBody::new(
			body,
			vec![Box::new(pattern_evaluator("credit card"))],
			1024 * 1024,
			None,
		);

		let bytes = guarded.collect().await.unwrap().to_bytes();
		assert!(contains(&bytes, b"guardrail_blocked"));
		assert!(!contains(&bytes, b"credit"));
	}

	#[tokio::test]
	async fn test_windowed_incremental_flush_then_block() {
		let chunk1 = delta_bytes("this part is fine");
		let chunk2 = delta_bytes("forbidden words here");
		let done = sse_bytes("[DONE]");
		let body = make_body(vec![chunk1.clone(), chunk2, done]);

		let guarded = GuardedSseBody::with_threshold(
			body,
			vec![Box::new(pattern_evaluator("forbidden"))],
			1024 * 1024,
			None,
			4,
		);

		let bytes = guarded.collect().await.unwrap().to_bytes();
		assert!(contains(&bytes, b"this part is fine"));
		assert!(!contains(&bytes, b"forbidden"));
		assert!(contains(&bytes, b"guardrail_blocked"));
	}

	#[test]
	fn releasing_consumed_wire_preserves_the_undecoded_suffix() {
		let mut wire = bytes::BytesMut::from(b"approvedpending".as_slice());
		assert_eq!(
			take_decoded(&mut wire, 8),
			VecDeque::from([Bytes::from_static(b"approved")])
		);
		assert_eq!(wire.as_ref(), b"pending");
		assert!(take_decoded(&mut wire, 0).is_empty());
		assert_eq!(wire.as_ref(), b"pending");
	}

	#[tokio::test]
	async fn test_event_split_across_frames_is_held_until_evaluated() {
		let fine = delta_bytes("this part is fine");
		let blocked = delta_bytes("forbidden words here");
		let split = blocked.windows(5).position(|w| w == b"words").unwrap();
		let first = [fine.as_ref(), &blocked[..split]].concat();
		let body = make_body(vec![
			Bytes::from(first),
			blocked.slice(split..),
			sse_bytes("[DONE]"),
		]);

		let guarded = GuardedSseBody::with_threshold(
			body,
			vec![Box::new(pattern_evaluator("forbidden"))],
			1024 * 1024,
			None,
			4,
		);

		let bytes = guarded.collect().await.unwrap().to_bytes();
		let expected = [
			fine,
			guardrail_blocked_sse_bytes(StreamingGuardrailOutcome::Blocked("blocked".into())),
		]
		.concat();
		assert_eq!(bytes, expected);
	}

	#[tokio::test]
	async fn test_overlap_catches_boundary_spanning_pattern() {
		let chunk1 = delta_bytes("my credit");
		let chunk2 = delta_bytes(" card number");
		let done = sse_bytes("[DONE]");
		let body = make_body(vec![chunk1, chunk2, done]);

		let guarded = GuardedSseBody::with_threshold(
			body,
			vec![Box::new(pattern_evaluator("credit card"))],
			1024 * 1024,
			None,
			4,
		);

		let bytes = guarded.collect().await.unwrap().to_bytes();
		assert!(contains(&bytes, b"guardrail_blocked"));
		assert!(!contains(&bytes, b"card number"));
	}

	fn all_partitions(input: &Bytes) -> Vec<Vec<Bytes>> {
		let mut partitions: Vec<_> = (0..=input.len())
			.map(|split| vec![input.slice(..split), input.slice(split..)])
			.collect();
		partitions.push((0..input.len()).map(|i| input.slice(i..i + 1)).collect());
		partitions
	}

	#[tokio::test]
	async fn event_limit_is_enforced_at_every_transport_split() {
		let json = r#"{"choices":[{"delta":{"content":"private"}}]}"#;
		for newline in ["\n", "\r\n"] {
			for lines in [
				vec![format!("data: {json}")],
				vec![format!("\u{feff}data: {json}")],
				vec![": comment".into(), format!("data: {json}")],
				vec!["ignored: field".into(), format!("data: {json}")],
				vec!["data: {".into(), format!("data: {}", &json[1..])],
				vec![
					"\u{feff}: comment".into(),
					"event: message".into(),
					"ignored: field".into(),
					"data: {".into(),
					format!("data: {}", &json[1..]),
				],
			] {
				// Comments and ignored fields count; the initial BOM and CR/LF do not.
				let event_bytes: usize = lines
					.iter()
					.enumerate()
					.map(|(i, line)| {
						if i == 0 {
							line.trim_start_matches('\u{feff}').len()
						} else {
							line.len()
						}
					})
					.sum();
				let event = Bytes::from(format!("{}{newline}{newline}", lines.join(newline)));
				for limit in [event_bytes - 1, event_bytes, event_bytes + 1] {
					for chunks in all_partitions(&event) {
						let mut guarded = GuardedSseBody::new(
							make_body(chunks),
							vec![Box::new(PassEvaluator)],
							limit,
							None,
						);
						if limit < event_bytes {
							let mut emitted = Vec::new();
							while let Ok(frame) = guarded.frame().await.expect("oversized event must fail") {
								emitted.extend_from_slice(&frame.into_data().unwrap());
							}
							// The decoder may release the initial BOM before the event ends.
							// No event fields or protected data may escape inspection.
							assert!(
								emitted.is_empty()
									|| (event.starts_with(b"\xef\xbb\xbf") && emitted == b"\xef\xbb\xbf")
							);
							assert!(guarded.frame().await.is_none());
						} else {
							assert_eq!(guarded.collect().await.unwrap().to_bytes(), event);
						}
					}
				}
			}
		}
	}

	#[tokio::test]
	async fn malformed_and_truncated_events_do_not_release_held_content() {
		for invalid in [
			b"data: {invalid}\n\n".as_slice(),
			b"data: {\"choices\":[{\"delta\":{\"content\":\"private\"}}]}\n",
			b"data: {\"choices\":[{\"delta\":{\"content\":\"private",
			b"\xef\xbb",
		] {
			for chunks in all_partitions(&Bytes::copy_from_slice(invalid)) {
				let mut guarded = GuardedSseBody::new(
					make_body(chunks),
					vec![Box::new(PassEvaluator)],
					1024 * 1024,
					None,
				);
				assert!(guarded.frame().await.unwrap().is_err());
				assert!(guarded.frame().await.is_none());
			}
		}

		let mut guarded = GuardedSseBody::new(
			make_body(vec![delta_bytes("held content"), sse_bytes("{invalid}")]),
			vec![Box::new(PassEvaluator)],
			1024 * 1024,
			None,
		);
		assert!(guarded.frame().await.unwrap().is_err());
		assert!(guarded.frame().await.is_none());
	}

	#[tokio::test]
	async fn metadata_and_unterminated_done_are_preserved() {
		let input = Bytes::from_static(
			b": heartbeat\r\n\r\ndata: {\"usage\":{\"total_tokens\":1}}\r\n\r\ndata: [DONE]",
		);
		for chunks in all_partitions(&input) {
			let guarded = GuardedSseBody::new(
				make_body(chunks),
				vec![Box::new(BlockEvaluator)],
				1024 * 1024,
				None,
			);
			assert_eq!(guarded.collect().await.unwrap().to_bytes(), input);
		}
	}

	struct ObservedBody {
		frames: VecDeque<Result<Frame<Bytes>, crate::http::Error>>,
		polls: Arc<std::sync::atomic::AtomicUsize>,
		dropped: Arc<std::sync::atomic::AtomicBool>,
	}

	impl http_body::Body for ObservedBody {
		type Data = Bytes;
		type Error = crate::http::Error;

		fn poll_frame(
			mut self: Pin<&mut Self>,
			_cx: &mut Context<'_>,
		) -> Poll<Option<Result<Frame<Bytes>, Self::Error>>> {
			self
				.polls
				.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
			Poll::Ready(self.frames.pop_front())
		}
	}

	impl Drop for ObservedBody {
		fn drop(&mut self) {
			self
				.dropped
				.store(true, std::sync::atomic::Ordering::Relaxed);
		}
	}

	fn observed_body(
		frames: Vec<Result<Frame<Bytes>, crate::http::Error>>,
	) -> (
		agent_http::RawBody,
		Arc<std::sync::atomic::AtomicUsize>,
		Arc<std::sync::atomic::AtomicBool>,
	) {
		let polls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
		let dropped = Arc::new(std::sync::atomic::AtomicBool::new(false));
		let body = agent_http::RawBody::new(ObservedBody {
			frames: frames.into(),
			polls: polls.clone(),
			dropped: dropped.clone(),
		});
		(body, polls, dropped)
	}

	#[tokio::test]
	async fn upstream_error_discards_pending_data_and_stops_polling() {
		let (body, polls, dropped) = observed_body(vec![
			Ok(Frame::data(delta_bytes("held content"))),
			Err(crate::http::Error::new(std::io::Error::other(
				"upstream failed",
			))),
			Ok(Frame::data(delta_bytes("must not be polled"))),
		]);
		let mut guarded = GuardedSseBody::new(body, vec![Box::new(PassEvaluator)], 1024 * 1024, None);
		let error = guarded.frame().await.unwrap().unwrap_err();
		assert_eq!(error.to_string(), "upstream failed");
		assert!(dropped.load(std::sync::atomic::Ordering::Relaxed));
		assert!(guarded.frame().await.is_none());
		assert!(guarded.frame().await.is_none());
		assert_eq!(polls.load(std::sync::atomic::Ordering::Relaxed), 2);
	}

	#[tokio::test]
	async fn rejection_and_closed_evaluator_error_drop_upstream_immediately() {
		let evaluators: Vec<Box<dyn StreamingEvaluator>> = vec![
			Box::new(BlockEvaluator),
			Box::new(ErrorEvaluator {
				mode: FailureMode::FailClosed,
			}),
		];
		for evaluator in evaluators {
			let (body, polls, dropped) = observed_body(vec![
				Ok(Frame::data(delta_bytes("private content"))),
				Ok(Frame::data(delta_bytes("must not be polled"))),
			]);
			let mut guarded = GuardedSseBody::with_threshold(body, vec![evaluator], 1024 * 1024, None, 1);
			let frame = guarded.frame().await.unwrap().unwrap().into_data().unwrap();
			assert!(contains(&frame, b"guardrail_blocked"));
			assert!(!contains(&frame, b"private content"));
			assert!(dropped.load(std::sync::atomic::Ordering::Relaxed));
			assert!(guarded.frame().await.is_none());
			assert_eq!(polls.load(std::sync::atomic::Ordering::Relaxed), 1);
		}
	}

	#[tokio::test]
	async fn trailers_wait_for_held_data_and_are_discarded_on_rejection() {
		for blocked in [false, true] {
			let data = delta_bytes("held content");
			let trailers = HeaderMap::from_iter([(
				::http::HeaderName::from_static("x-checksum"),
				::http::HeaderValue::from_static("verified"),
			)]);
			let (body, polls, dropped) = observed_body(vec![
				Ok(Frame::data(data.clone())),
				Ok(Frame::trailers(trailers.clone())),
			]);
			let evaluator: Box<dyn StreamingEvaluator> = if blocked {
				Box::new(BlockEvaluator)
			} else {
				Box::new(PassEvaluator)
			};
			let mut guarded = GuardedSseBody::new(body, vec![evaluator], 1024 * 1024, None);
			let first = guarded.frame().await.unwrap().unwrap().into_data().unwrap();
			if blocked {
				assert!(contains(&first, b"guardrail_blocked"));
				assert!(!contains(&first, b"held content"));
			} else {
				assert_eq!(first, data);
				let second = guarded
					.frame()
					.await
					.unwrap()
					.unwrap()
					.into_trailers()
					.unwrap();
				assert_eq!(second, trailers);
			}
			assert!(guarded.frame().await.is_none());
			assert!(dropped.load(std::sync::atomic::Ordering::Relaxed));
			assert_eq!(polls.load(std::sync::atomic::Ordering::Relaxed), 3);
		}
	}

	#[tokio::test]
	async fn trailers_only_pass_but_cannot_finish_a_truncated_event() {
		let trailers = HeaderMap::from_iter([(
			::http::HeaderName::from_static("x-checksum"),
			::http::HeaderValue::from_static("verified"),
		)]);
		let (body, _, _) = observed_body(vec![Ok(Frame::trailers(trailers.clone()))]);
		let mut guarded = GuardedSseBody::new(body, vec![Box::new(BlockEvaluator)], 1024, None);
		assert_eq!(
			guarded
				.frame()
				.await
				.unwrap()
				.unwrap()
				.into_trailers()
				.unwrap(),
			trailers
		);
		assert!(guarded.frame().await.is_none());

		let (body, _, _) = observed_body(vec![
			Ok(Frame::data(Bytes::from_static(b"data: {\"private\":"))),
			Ok(Frame::trailers(trailers)),
		]);
		let mut guarded = GuardedSseBody::new(body, vec![Box::new(PassEvaluator)], 1024, None);
		assert!(guarded.frame().await.unwrap().is_err());
		assert!(guarded.frame().await.is_none());
	}

	#[tokio::test]
	async fn uninspected_stream_errors_do_not_record_allow() {
		use crate::llm::policy::{
			Action, RegexRule, RegexRules, ResponseGuardKind, default_response_scope,
		};
		use crate::telemetry::metrics::GuardrailLabels;

		let guard = ResponseGuard {
			rejection: Default::default(),
			scope: default_response_scope(),
			kind: ResponseGuardKind::Regex(RegexRules {
				action: Action::Reject,
				rules: vec![RegexRule::Regex {
					pattern: regex::Regex::new("private").unwrap(),
				}]
				.into(),
			}),
		};
		for (input, limit) in [
			(sse_bytes("{invalid}"), 1024),
			(delta_bytes(&"private".repeat(300)), 256),
			(Bytes::from_static(b"data: {\"private\":"), 1024),
		] {
			let client = crate::test_helpers::policy_client();
			let log = GuardrailLog::default();
			let evaluator = make_evaluator(
				&guard,
				client.clone(),
				HeaderMap::new(),
				None,
				None,
				log.clone(),
			);
			let mut guarded = GuardedSseBody::new(make_body(vec![input]), vec![evaluator], limit, None);
			assert!(guarded.frame().await.unwrap().is_err());
			assert!(guarded.frame().await.is_none());
			assert!(log.take().is_none());
			let allow = client
				.inputs
				.metrics
				.guardrail_checks
				.get_or_create(&GuardrailLabels {
					phase: GuardrailPhase::Response,
					action: GuardrailAction::Allow,
				})
				.clone();
			assert_eq!(allow.get(), 0);

			let evaluator = make_evaluator(
				&guard,
				client.clone(),
				HeaderMap::new(),
				None,
				None,
				GuardrailLog::default(),
			);
			let clean = delta_bytes("clean");
			let guarded =
				GuardedSseBody::new(make_body(vec![clean.clone()]), vec![evaluator], 1024, None);
			assert_eq!(guarded.collect().await.unwrap().to_bytes(), clean);
			assert_eq!(allow.get(), 1);
		}
	}

	struct PendingEvaluator {
		calls: Arc<std::sync::atomic::AtomicUsize>,
		ready: Arc<std::sync::atomic::AtomicBool>,
		polls: Arc<std::sync::atomic::AtomicUsize>,
		waker: Arc<std::sync::Mutex<Option<std::task::Waker>>>,
	}

	impl StreamingEvaluator for PendingEvaluator {
		fn evaluate<'a>(
			&'a mut self,
			_window: &'a str,
		) -> BoxFuture<'a, anyhow::Result<Option<StreamingGuardrailOutcome>>> {
			self
				.calls
				.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
			Box::pin(futures_util::future::poll_fn(move |cx| {
				self
					.polls
					.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
				if self.ready.load(std::sync::atomic::Ordering::Relaxed) {
					Poll::Ready(Ok(None))
				} else {
					*self.waker.lock().unwrap() = Some(cx.waker().clone());
					Poll::Pending
				}
			}))
		}
	}

	#[test]
	fn pending_upstream_and_evaluator_hold_data_and_resume_without_extra_reads() {
		use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

		use http_body::Body as _;

		struct WakeCount(AtomicUsize);
		impl futures_util::task::ArcWake for WakeCount {
			fn wake_by_ref(this: &Arc<Self>) {
				this.0.fetch_add(1, Ordering::Relaxed);
			}
		}
		let wakes = Arc::new(WakeCount(AtomicUsize::new(0)));
		let upstream_waker = Arc::new(std::sync::Mutex::new(None));
		let evaluator_waker = Arc::new(std::sync::Mutex::new(None));
		let upstream_ready = Arc::new(AtomicBool::new(false));
		let upstream_polls = Arc::new(AtomicUsize::new(0));
		let evaluator_ready = Arc::new(AtomicBool::new(false));
		let evaluator_polls = Arc::new(AtomicUsize::new(0));
		let evaluator_calls = Arc::new(AtomicUsize::new(0));
		let data = delta_bytes("held content");
		let mut input = Some(data.clone());
		let stream = futures_util::stream::poll_fn({
			let ready = upstream_ready.clone();
			let polls = upstream_polls.clone();
			let waker = upstream_waker.clone();
			move |cx| {
				polls.fetch_add(1, Ordering::Relaxed);
				if ready.load(Ordering::Relaxed) {
					Poll::Ready(input.take().map(Ok::<_, std::io::Error>))
				} else {
					*waker.lock().unwrap() = Some(cx.waker().clone());
					Poll::Pending
				}
			}
		});
		let evaluator = PendingEvaluator {
			calls: evaluator_calls.clone(),
			ready: evaluator_ready.clone(),
			polls: evaluator_polls.clone(),
			waker: evaluator_waker.clone(),
		};
		let mut guarded = GuardedSseBody::with_threshold(
			agent_http::RawBody::from_stream(stream),
			vec![Box::new(evaluator)],
			1024,
			None,
			1,
		);
		let waker = futures_util::task::waker(wakes.clone());
		let mut cx = Context::from_waker(&waker);
		assert!(Pin::new(&mut guarded).poll_frame(&mut cx).is_pending());
		assert_eq!(upstream_polls.load(Ordering::Relaxed), 1);
		assert_eq!(evaluator_polls.load(Ordering::Relaxed), 0);
		assert_eq!(evaluator_calls.load(Ordering::Relaxed), 0);
		upstream_ready.store(true, Ordering::Relaxed);
		upstream_waker.lock().unwrap().take().unwrap().wake();
		assert_eq!(wakes.0.load(Ordering::Relaxed), 1);
		for expected in [1, 2] {
			assert!(Pin::new(&mut guarded).poll_frame(&mut cx).is_pending());
			assert_eq!(upstream_polls.load(Ordering::Relaxed), 2);
			assert_eq!(evaluator_polls.load(Ordering::Relaxed), expected);
			assert_eq!(evaluator_calls.load(Ordering::Relaxed), 1);
		}
		evaluator_ready.store(true, Ordering::Relaxed);
		evaluator_waker.lock().unwrap().take().unwrap().wake();
		assert_eq!(wakes.0.load(Ordering::Relaxed), 2);
		let Poll::Ready(Some(Ok(frame))) = Pin::new(&mut guarded).poll_frame(&mut cx) else {
			panic!("inspected data must resume")
		};
		assert_eq!(frame.into_data().unwrap(), data);
		assert_eq!(upstream_polls.load(Ordering::Relaxed), 2);
		assert_eq!(evaluator_polls.load(Ordering::Relaxed), 3);
		assert_eq!(evaluator_calls.load(Ordering::Relaxed), 1);
		assert!(matches!(
			Pin::new(&mut guarded).poll_frame(&mut cx),
			Poll::Ready(None)
		));
		assert_eq!(upstream_polls.load(Ordering::Relaxed), 3);
		assert_eq!(evaluator_polls.load(Ordering::Relaxed), 3);
		assert_eq!(evaluator_calls.load(Ordering::Relaxed), 1);
	}

	#[tokio::test]
	async fn fail_open_guard_cannot_override_strict_rejection_in_either_order() {
		for strict_first in [false, true] {
			let mut evaluators: Vec<Box<dyn StreamingEvaluator>> = vec![
				Box::new(ErrorEvaluator {
					mode: FailureMode::FailOpen,
				}),
				Box::new(BlockEvaluator),
			];
			if strict_first {
				evaluators.reverse();
			}
			let (body, polls, dropped) = observed_body(vec![
				Ok(Frame::data(delta_bytes("private content"))),
				Ok(Frame::data(delta_bytes("unread"))),
			]);
			let mut guarded = GuardedSseBody::with_threshold(body, evaluators, 1024, None, 1);
			let frame = guarded.frame().await.unwrap().unwrap().into_data().unwrap();
			assert!(contains(&frame, b"guardrail_blocked"));
			assert!(!contains(&frame, b"private content"));
			assert!(guarded.frame().await.is_none());
			assert!(guarded.frame().await.is_none());
			assert_eq!(polls.load(std::sync::atomic::Ordering::Relaxed), 1);
			assert!(dropped.load(std::sync::atomic::Ordering::Relaxed));
		}
	}

	#[tokio::test]
	async fn oversize_after_released_content_is_terminal_even_without_line_ending() {
		for complete in [false, true] {
			let safe = delta_bytes("safe content");
			let oversized = if complete {
				delta_bytes(&"private".repeat(100))
			} else {
				Bytes::from(format!("data: {{\"private\":\"{}", "private".repeat(100)))
			};
			let (body, polls, dropped) = observed_body(vec![
				Ok(Frame::data(safe.clone())),
				Ok(Frame::data(oversized)),
				Ok(Frame::data(delta_bytes("unread"))),
			]);
			let mut guarded =
				GuardedSseBody::with_threshold(body, vec![Box::new(PassEvaluator)], 128, None, 1);
			assert_eq!(
				guarded.frame().await.unwrap().unwrap().into_data().unwrap(),
				safe
			);
			assert_eq!(polls.load(std::sync::atomic::Ordering::Relaxed), 1);
			assert!(guarded.frame().await.unwrap().is_err());
			assert!(guarded.frame().await.is_none());
			assert!(guarded.frame().await.is_none());
			assert_eq!(polls.load(std::sync::atomic::Ordering::Relaxed), 2);
			assert!(dropped.load(std::sync::atomic::Ordering::Relaxed));
		}
	}

	fn email_evaluator(client: &PolicyClient) -> Box<dyn StreamingEvaluator> {
		use crate::llm::policy::{
			Action, Builtin, RegexRule, RegexRules, ResponseGuardKind, default_response_scope,
		};
		make_evaluator(
			&ResponseGuard {
				rejection: Default::default(),
				scope: default_response_scope(),
				kind: ResponseGuardKind::Regex(RegexRules {
					action: Action::Reject,
					rules: vec![RegexRule::Builtin {
						builtin: Builtin::Email,
					}]
					.into(),
				}),
			},
			client.clone(),
			HeaderMap::new(),
			None,
			None,
			GuardrailLog::default(),
		)
	}

	#[tokio::test]
	async fn chat_email_detection_is_independent_of_other_choices_and_fields() {
		use serde_json::json;

		let client = crate::test_helpers::policy_client();
		for reverse in [false, true] {
			for (first, second, blocked) in [
				(
					json!({"index": 0, "delta": {"reasoning": "alice@"}}),
					json!({"index": 0, "delta": {"reasoning": "example.com"}}),
					true,
				),
				(
					json!({"index": 0, "delta": {"reasoning_content": "alice@"}}),
					json!({"index": 0, "delta": {"reasoning_content": "example.com"}}),
					true,
				),
				(
					json!({"index": 0, "delta": {"reasoning_details": [{"type": "reasoning.text", "text": "alice@"}]}}),
					json!({"index": 0, "delta": {"reasoning_details": [{"type": "reasoning.text", "text": "example.com"}]}}),
					true,
				),
				(
					json!({"index": 0, "delta": {"reasoning_details": [{"type": "reasoning.text", "text": "alice@"}]}}),
					json!({"index": 1, "delta": {"reasoning_details": [{"type": "reasoning.text", "text": "example.com"}]}}),
					false,
				),
				(
					json!({"index": 0, "delta": {"content": "alice@"}}),
					json!({"index": 0, "delta": {"content": "example.com"}}),
					true,
				),
				(
					json!({"index": 0, "delta": {"content": "alice@"}}),
					json!({"index": 1, "delta": {"content": "example.com"}}),
					false,
				),
				(
					json!({"index": 0, "delta": {"content": "alice@"}}),
					json!({"index": 0, "delta": {"reasoning": "example.com"}}),
					false,
				),
				(
					json!({"index": 0, "delta": {"reasoning": "alice@"}}),
					json!({"index": 0, "delta": {"reasoning_content": "example.com"}}),
					false,
				),
				(
					json!({"index": 0, "delta": {"reasoning": "alice@"}}),
					json!({"index": 0, "delta": {"reasoning_details": [{"type": "reasoning.text", "text": "example.com"}]}}),
					false,
				),
			] {
				let first_choices = vec![first, json!({"index": 2, "delta": {"content": "other"}})];
				let mut second_choices = vec![second, json!({"index": 2, "delta": {"content": " text"}})];
				if reverse {
					second_choices.reverse();
				}
				let events = vec![
					sse_bytes(&json!({"choices": first_choices}).to_string()),
					sse_bytes(&json!({"choices": second_choices}).to_string()),
					sse_bytes("[DONE]"),
				];
				let wire = Bytes::from(events.concat());
				let mut partitions = all_partitions(&wire);
				partitions.push(events);
				for chunks in partitions {
					let guarded = GuardedSseBody::chat_completions(
						make_body(chunks),
						vec![email_evaluator(&client)],
						1024 * 1024,
						None,
					);
					let output = guarded.collect().await.unwrap().to_bytes();
					if blocked {
						assert!(contains(&output, b"error"));
						assert!(!contains(&output, b"alice@"));
						assert!(!contains(&output, b"example.com"));
					} else {
						assert_eq!(output, wire);
					}
				}
			}
		}
	}

	#[tokio::test]
	async fn chat_requires_explicit_indices_only_for_nonempty_inspected_text() {
		use serde_json::json;
		for index in [
			None,
			Some(json!(null)),
			Some(json!(-1)),
			Some(json!("0")),
			Some(json!(0.5)),
		] {
			for delta in [
				json!({"content": "private"}),
				json!({"reasoning": "private"}),
				json!({"reasoning_details": [{"type": "reasoning.summary", "summary": "private"}]}),
			] {
				let mut choice = json!({"delta": delta});
				if let Some(index) = &index {
					choice["index"] = index.clone();
				}
				let wire = sse_bytes(&json!({"choices": [choice]}).to_string());
				let mut guarded = GuardedSseBody::chat_completions(
					make_body(vec![wire]),
					vec![Box::new(PassEvaluator)],
					1024,
					None,
				);
				assert!(guarded.frame().await.unwrap().is_err());
				assert!(guarded.frame().await.is_none());
			}
		}
		let wire = sse_bytes(&json!({"choices": [{"delta": {"role": "assistant", "content": "", "reasoning": null}}, {"finish_reason": "stop"}], "usage": {}}).to_string());
		let guarded = GuardedSseBody::chat_completions(
			make_body(vec![wire.clone()]),
			vec![Box::new(BlockEvaluator)],
			1024,
			None,
		);
		assert_eq!(guarded.collect().await.unwrap().to_bytes(), wire);
	}

	#[tokio::test]
	async fn chat_channel_limit_counts_retained_identities_across_windows() {
		use serde_json::json;
		let event = |index, field: &str| {
			sse_bytes(&json!({"choices": [{"index": index, "delta": {(field): "safe"}}]}).to_string())
		};
		for same_choice in [false, true] {
			let first = event(0, "content");
			let second = event(
				if same_choice { 0 } else { 1 },
				if same_choice { "reasoning" } else { "content" },
			);
			let third = event(
				if same_choice { 0 } else { 2 },
				if same_choice {
					"reasoning_content"
				} else {
					"content"
				},
			);
			let (body, polls, dropped) = observed_body(vec![
				Ok(Frame::data(first.clone())),
				Ok(Frame::data(second.clone())),
				Ok(Frame::data(third)),
				Ok(Frame::data(sse_bytes("[DONE]"))),
			]);
			let mut guarded = GuardedSseBody::with_options(
				body,
				vec![Box::new(PassEvaluator)],
				2 * (OVERLAP_BYTES + 64),
				None,
				1,
				true,
			);
			assert_eq!(
				guarded.frame().await.unwrap().unwrap().into_data().unwrap(),
				first
			);
			assert_eq!(
				guarded.frame().await.unwrap().unwrap().into_data().unwrap(),
				second
			);
			assert!(guarded.frame().await.unwrap().is_err());
			assert!(guarded.frame().await.is_none());
			assert_eq!(polls.load(std::sync::atomic::Ordering::Relaxed), 3);
			assert!(dropped.load(std::sync::atomic::Ordering::Relaxed));
		}
	}

	#[tokio::test]
	async fn chat_windows_share_evaluators_without_mixing_channel_text() {
		struct RecordingEvaluator(Arc<std::sync::Mutex<Vec<String>>>);
		impl StreamingEvaluator for RecordingEvaluator {
			fn evaluate<'a>(
				&'a mut self,
				window: &'a str,
			) -> BoxFuture<'a, anyhow::Result<Option<StreamingGuardrailOutcome>>> {
				Box::pin(async move {
					self.0.lock().unwrap().push(window.to_owned());
					Ok(None)
				})
			}
		}
		let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
		let chunk = |suffix: &str| {
			sse_bytes(
				&serde_json::json!({"choices": [
					{"index": 3, "delta": {"content": format!("c{suffix}"), "reasoning": format!("r{suffix}")}},
					{"index": 1, "delta": {"content": format!("o{suffix}")}}
				]})
				.to_string(),
			)
		};
		let first = chunk("1");
		let second = chunk("2");
		let guarded = GuardedSseBody::with_options(
			make_body(vec![first.clone(), second.clone()]),
			vec![Box::new(RecordingEvaluator(seen.clone()))],
			4096,
			None,
			1,
			true,
		);
		assert_eq!(
			guarded.collect().await.unwrap().to_bytes(),
			[first, second].concat()
		);
		assert_eq!(
			*seen.lock().unwrap(),
			["o1", "c1", "r1", "o1o2", "c1c2", "r1r2"]
		);
	}

	#[test]
	fn test_tail_chars_respects_utf8_boundaries() {
		let s = "héllo wörld";
		let t = tail_chars(s, 4);
		assert!(t.len() <= 4);
		assert!(s.ends_with(t));
		let s2 = "aé";
		assert_eq!(tail_chars(s2, 1), "");
		assert_eq!(tail_chars(s2, 2), "é");
	}

	#[tokio::test]
	async fn evaluate_window_fail_closed_blocks_on_error() {
		use crate::llm::policy::FailureMode;
		let mut evs: Vec<Box<dyn StreamingEvaluator>> = vec![Box::new(ErrorEvaluator {
			mode: FailureMode::FailClosed,
		})];
		assert_eq!(
			evaluate_window(&mut evs, "some text")
				.await
				.map(|StreamingGuardrailOutcome::Blocked(body)| body)
				.as_deref(),
			Some(&b"Content blocked by guardrail policy"[..])
		);
	}

	#[tokio::test]
	async fn evaluate_window_fail_open_passes_on_error() {
		use crate::llm::policy::FailureMode;
		let mut evs: Vec<Box<dyn StreamingEvaluator>> = vec![Box::new(ErrorEvaluator {
			mode: FailureMode::FailOpen,
		})];
		assert!(evaluate_window(&mut evs, "some text").await.is_none());
	}
}

#[cfg(all(test, agw_all_builtin_recognizers))]
mod phone_tests;

#[cfg(all(test, agw_all_builtin_recognizers))]
mod reject_set_tests;

#[cfg(all(test, agw_all_builtin_recognizers))]
mod finite_budget_tests;

#[cfg(all(test, agw_all_builtin_recognizers))]
mod delimiter_tests;

#[cfg(all(test, agw_all_builtin_recognizers))]
mod ordered_mask_tests;

#[cfg(all(test, agw_all_builtin_recognizers))]
mod multiguard_tests;

#[cfg(all(test, agw_all_builtin_recognizers))]
mod mask_guard_tests;

#[cfg(all(test, agw_all_builtin_recognizers))]
mod mixed_guard_tests;

#[cfg(all(test, agw_all_builtin_recognizers))]
mod generate_content_lifecycle_tests;
#[cfg(all(test, agw_all_builtin_recognizers))]
mod messages_lifecycle_tests;
#[cfg(all(test, agw_all_builtin_recognizers))]
mod responses_lifecycle_tests;
#[cfg(all(test, agw_all_builtin_recognizers))]
mod responses_tool_lifecycle_tests;
#[cfg(all(test, agw_all_builtin_recognizers))]
mod transport_eof_tests;

#[cfg(all(test, agw_all_builtin_recognizers))]
mod chat_tool_tests;
