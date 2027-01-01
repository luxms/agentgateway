//! Tool dispatch must preserve real resumable work and owner outcome ordering.
use std::sync::Mutex;

use http_body::Body as _;
use http_body_util::BodyExt as _;
use serde_json::json;
use tokio::sync::oneshot;

use super::*;
use crate::llm::policy::pii::{self, Recognizer};

fn tool_event(choice: u64, text: &str) -> Bytes {
	Bytes::from(format!(
		"data: {}\n\n",
		json!({"id":"tool-lifecycle","object":"chat.completion.chunk","created":1,"model":"test-model","choices":[{"index":choice,"delta":{"role":"assistant","tool_calls":[{"index":0,"id":format!("call-{choice}"),"type":"function","function":{"name":"lookup","arguments":serde_json::to_string(&json!({"value":text})).unwrap()}}]},"finish_reason":"tool_calls"}]})
	))
}
fn start() -> Vec<Bytes> {
	vec![]
}

fn actions(log: &GuardrailLog) -> Vec<GuardrailAction> {
	log
		.load_clone()
		.unwrap_or_default()
		.iter()
		.map(|entry| entry.action)
		.collect()
}
struct Source {
	frames: VecDeque<Bytes>,
	wait: Option<oneshot::Receiver<Bytes>>,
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
			serde_json::from_value(
				json!({"scope":["toolInput"],"regex":{"action":"mask","rules":[{"builtin":name}]}}),
			)
			.unwrap()
		})
		.collect();
	let capability = VerifiedBuiltinSequence::from_tool_guards(&guards).unwrap();
	GuardedSseBody::configured_chat_tool_sequence(
		source,
		guards,
		capability,
		client.clone(),
		log,
		None,
		None,
		budget,
		None,
	)
}

#[tokio::test]
async fn streaming_chat_tools_cancel_during_real_pending_card_releases_owned_context_without_verdict()
 {
	const BUDGET: usize = 65536;
	let text = format!("{}>", "4000-5000-6000-3000-1000-".repeat(4));
	assert!(pii::card_spans(&text, 0, usize::MAX).unwrap().raw.len() > 1);
	assert!(pii::CC.recognize(&text).is_empty());
	let mut exercised = false;
	for padding in 0..MAX_POLL_STEPS {
		let client = crate::test_helpers::policy_client();
		let log = GuardrailLog::default();
		let drops = Arc::new(Mutex::new(vec![]));
		let mut frames = start();
		frames.extend(vec![Bytes::new(); padding]);
		frames.push(tool_event(0, &text));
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
				other => panic!("tool fixture failed before Card observation: {other:?}"),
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
		"must actually cancel a retained tool CardDrain, not infer it from source length"
	);
}

#[tokio::test]
async fn streaming_chat_tools_one_actual_phone_row_per_poll_and_cancel_preserves_prior_mask() {
	let client = crate::test_helpers::policy_client();
	let log = GuardrailLog::default();
	let drops = Arc::new(Mutex::new(vec![]));
	let (release, wait) = oneshot::channel();
	let mut frames = start();
	frames.push(tool_event(0, "a@b.c>"));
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
	.expect("tool prepared Email must progress before pending Phone input");
	assert!(actions(&log).is_empty());
	release.send(tool_event(1, " 1 1 1 1>")).unwrap();
	let mut cx = Context::from_waker(futures_util::task::noop_waker_ref());
	let mut observed = false;
	for _ in 0..1000 {
		let before = pii::phone_evaluated_rows();
		let result = Pin::new(&mut body).poll_frame(&mut cx);
		let pending = result.is_pending();
		let rows = pii::phone_evaluated_rows() - before;
		assert!(
			rows <= 1,
			"one tool poll must not drain several reverse-DP rows"
		);
		match result {
			Poll::Pending => {},
			Poll::Ready(Some(Ok(frame))) => {
				let data = frame.into_data().unwrap();
				assert!(!String::from_utf8_lossy(&data).contains("1 1 1 1"));
			},
			other => panic!("unexpected tool completion while Phone pending: {other:?}"),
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

#[tokio::test]
async fn streaming_scoped_chat_actual_pending_tools_cancel_or_resume_to_cross_scope_priority() {
	use crate::llm::policy::streaming_committed_chat as observed;
	const BUDGET: usize = 65536;
	let client = crate::test_helpers::policy_client();
	for (detector, prefix) in [
		(
			"creditCard",
			format!("{}>", "4000-5000-6000-3000-1000-".repeat(4)),
		),
		("phoneNumber", " 1 1 1 1>".to_owned()),
	] {
		for cancel in [false, true] {
			let text = format!("{prefix} alice@example.com>");
			let mut exercised = false;
			for padding in 0..MAX_POLL_STEPS {
				let log = GuardrailLog::default();
				let drops = Arc::new(Mutex::new(vec![]));
				let (release, wait) = oneshot::channel();
				let mut frames = vec![Bytes::new(); padding];
				frames.push(tool_event(0, &text));
				let source = agent_http::RawBody::new(Source {
					frames: frames.into(),
					wait: Some(wait),
					log: log.clone(),
					drops: drops.clone(),
				});
				let guards: Vec<ResponseGuard> = [
                    json!({"scope":["messages"],"regex":{"action":"reject","rules":[{"builtin":"ssn"}]},"rejection":{"body":"earlier message wins"}}),
                    json!({"scope":["toolInput"],"regex":{"action":"mask","rules":[{"builtin":detector}]}}),
                    json!({"scope":["toolInput"],"regex":{"action":"reject","rules":[{"builtin":"email"}]},"rejection":{"body":"later tool"}}),
                ].into_iter().map(|value|serde_json::from_value(value).unwrap()).collect();
				let capability = VerifiedBuiltinSequence::from_tool_guards(&guards).unwrap();
				let mut body = GuardedSseBody::configured_chat_tool_sequence(
					source,
					guards,
					capability,
					client.clone(),
					log.clone(),
					None,
					None,
					BUDGET,
					None,
				);
				observed::start_ordered_observation();
				let mut cx = Context::from_waker(futures_util::task::noop_waker_ref());
				let mut emitted = vec![];
				for _ in 0..300 {
					let rows_before = pii::phone_evaluated_rows();
					let result = Pin::new(&mut body).poll_frame(&mut cx);
					let rows = pii::phone_evaluated_rows() - rows_before;
					assert!(rows <= 1);
					let target = if detector == "creditCard" {
						matches!(&body.engine,InspectionEngine::Chat(chat) if chat.inspection.has_pending_card())
					} else {
						rows == 1
					};
					match result {
						Poll::Pending => {},
						Poll::Ready(Some(Ok(frame))) => emitted.extend_from_slice(&frame.into_data().unwrap()),
						other => panic!("unexpected terminal before pending scoped work: {other:?}"),
					}
					if target {
						exercised = true;
						break;
					}
				}
				assert!(actions(&log).is_empty());
				assert!(drops.lock().unwrap().is_empty());
				if exercised && !cancel {
					// The scheduler completes its one pending scanner before it can
					// discover G2. Only then can the global cutoff prune tool stages.
					let mut later_found = false;
					for _ in 0..1000 {
						let rows_before = pii::phone_evaluated_rows();
						let result = Pin::new(&mut body).poll_frame(&mut cx);
						assert!(pii::phone_evaluated_rows() - rows_before <= 1);
						match result {
							Poll::Pending => {},
							Poll::Ready(Some(Ok(frame))) => {
								emitted.extend_from_slice(&frame.into_data().unwrap())
							},
							other => panic!("later tool cannot win while earlier message unresolved: {other:?}"),
						}
						if matches!(&body.engine,InspectionEngine::Chat(chat) if chat.inspection.sequence_outcome(2,true)==Some(GuardrailAction::Reject))
						{
							later_found = true;
							break;
						}
					}
					assert!(
						later_found,
						"must actually discover the later configured rejection"
					);
					assert!(actions(&log).is_empty());
					release.send(Bytes::from(format!("data: {}\n\n",json!({"id":"tool-lifecycle","object":"chat.completion.chunk","created":1,"model":"test-model","choices":[{"index":1,"delta":{"role":"assistant","content":"123-45-6789>"},"finish_reason":"stop"}]})))).unwrap();
					let collected = tokio::time::timeout(std::time::Duration::from_secs(5), body.collect())
						.await
						.unwrap()
						.unwrap()
						.to_bytes();
					emitted.extend_from_slice(&collected);
					assert_eq!(actions(&log), [GuardrailAction::Reject]);
					assert!(String::from_utf8_lossy(&emitted).contains("earlier message wins"));
					assert_eq!(*drops.lock().unwrap(), [vec![GuardrailAction::Reject]]);
				} else {
					drop(body);
					assert!(actions(&log).is_empty());
					assert_eq!(*drops.lock().unwrap(), [Vec::<GuardrailAction>::new()]);
				}
				let points = observed::take_ordered_observation();
				assert!(points.iter().all(|point| point.scanner_bytes
					+ point.queued_bytes
					+ point.final_output_bytes
					<= point.budget));
				assert!(
					points
						.iter()
						.all(|point| point.reported_work_bytes == point.actual_work_bytes)
				);
				assert!(!String::from_utf8_lossy(&emitted).contains("alice@example.com"));
				assert!(!String::from_utf8_lossy(&emitted).contains("123-45-6789"));
				if exercised {
					break;
				}
			}
			assert!(
				exercised,
				"must observe actual {detector} pending work before cancel/resume"
			);
		}
	}
}
