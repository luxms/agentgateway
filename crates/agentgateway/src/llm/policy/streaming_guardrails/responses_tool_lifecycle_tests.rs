//! Native tool jobs must own real resumable state until completion or cancellation.
use std::sync::Mutex;

use http_body::Body as _;
use serde_json::json;

use super::responses_lifecycle_tests::{Source, event};
use super::*;
use crate::llm::policy::pii::{self, Recognizer};

fn frames(text: &str) -> Vec<Bytes> {
	let arguments = serde_json::to_string(&json!({"value":text})).unwrap();
	let item = json!({"type":"function_call","id":"tool0","call_id":"call0","name":"lookup","status":"completed","arguments":arguments});
	let mut added = item.clone();
	added["status"] = json!("in_progress");
	vec![
		event(
			json!({"type":"response.created","sequence_number":1,"response":{"id":"tool-lifecycle","object":"response","created_at":1,"model":"test-model","status":"in_progress","output":[]}}),
		),
		event(
			json!({"type":"response.output_item.added","sequence_number":2,"output_index":0,"item":added}),
		),
		event(
			json!({"type":"response.output_item.done","sequence_number":3,"output_index":0,"item":item}),
		),
	]
}
fn actions(log: &GuardrailLog) -> Vec<GuardrailAction> {
	log
		.load_clone()
		.unwrap_or_default()
		.iter()
		.map(|entry| entry.action)
		.collect()
}

#[tokio::test]
async fn streaming_responses_tools_cancel_actual_pending_card_and_phone_without_speculative_mask() {
	let client = crate::test_helpers::policy_client();
	for detector in ["creditCard", "phoneNumber"] {
		let text = if detector == "creditCard" {
			format!("{}>", "4000-5000-6000-3000-1000-".repeat(4))
		} else {
			" 1 1 1 1>".to_owned()
		};
		let budget = if detector == "creditCard" { 768 } else { 65536 };
		if detector == "creditCard" {
			assert!(pii::card_spans(&text, 0, usize::MAX).unwrap().raw.len() > budget / 64);
			assert!(pii::CC.recognize(&text).is_empty());
		}
		let mut observed = false;
		for padding in 0..MAX_POLL_STEPS {
			let log = GuardrailLog::default();
			let drops = Arc::new(Mutex::new(vec![]));
			let mut input = frames(&text);
			let done = input.pop().unwrap();
			input.extend(vec![Bytes::new(); padding]);
			input.push(done);
			let guards: Vec<ResponseGuard> = vec![
				serde_json::from_value(
					json!({"scope":["toolInput"],"regex":{"action":"mask","rules":[{"builtin":detector}]}}),
				)
				.unwrap(),
			];
			let capability = VerifiedBuiltinSequence::from_tool_guards(&guards).unwrap();
			let source = agent_http::RawBody::new(Source {
				frames: input.into(),
				wait: None,
				log: log.clone(),
				drops: drops.clone(),
			});
			let mut body = GuardedSseBody::configured_builtin_sequence(
				source,
				guards,
				capability,
				client.clone(),
				log.clone(),
				None,
				None,
				budget,
				None,
				Some(super::NativeStreamFormat::Responses),
			);
			let mut cx = Context::from_waker(futures_util::task::noop_waker_ref());
			let mut bytes = vec![];
			for _ in 0..300 {
				let before = pii::phone_evaluated_rows();
				let result = Pin::new(&mut body).poll_frame(&mut cx);
				let rows = pii::phone_evaluated_rows() - before;
				assert!(rows <= 1);
				let target = if detector == "creditCard" {
					matches!(&body.engine,InspectionEngine::Chat(chat) if chat.inspection.has_pending_card())
				} else {
					rows == 1
				};
				match result {
					Poll::Pending => {},
					Poll::Ready(Some(Ok(frame))) => bytes.extend_from_slice(&frame.into_data().unwrap()),
					other => {
						panic!("native tool unexpectedly completed before pending observation: {other:?}")
					},
				}
				if target {
					observed = true;
					break;
				}
			}
			assert!(drops.lock().unwrap().is_empty());
			if observed {
				assert!(!String::from_utf8_lossy(&bytes).contains(&text));
			}
			drop(body);
			assert!(actions(&log).is_empty());
			assert_eq!(*drops.lock().unwrap(), [Vec::<GuardrailAction>::new()]);
			if observed {
				break;
			}
		}
		assert!(
			observed,
			"must cancel an actual {detector} job, not infer pending from input length"
		);
	}
}
