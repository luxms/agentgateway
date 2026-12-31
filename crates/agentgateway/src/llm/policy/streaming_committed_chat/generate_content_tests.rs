use super::*;

#[test]
fn streaming_generate_content_eof_finishes_with_pending_event_quota_full() {
	let guard: crate::llm::policy::ResponseGuard = serde_json::from_value(serde_json::json!({
		"regex":{"action":"mask","rules":[{"builtin":"email"}]}
	}))
	.unwrap();
	let capability = VerifiedBuiltinSequence::from_guards(&[guard]).unwrap();
	let mut inspection =
		CommittedChatInspection::new_generate_content_sequence(4096, capability).unwrap();
	inspection.max_events = 1;
	let data = serde_json::to_vec(&serde_json::json!({
		"candidates":[{"index":0,"content":{"parts":[{"text":"alice"}]},"finishReason":"STOP"}]
	}))
	.unwrap();
	let wire = format!("data: {}\n\n", std::str::from_utf8(&data).unwrap()).into_bytes();
	inspection
		.on_typed_unit(
			Some(SseFrame::Event(Bytes::from(data))),
			wire.len() as u64,
			true,
			false,
			None,
		)
		.unwrap();
	for _ in 0..4096 {
		if !inspection.has_active() {
			break;
		}
		assert_ne!(inspection.advance().unwrap(), Advance::Rejected);
	}
	assert!(!inspection.has_active());
	assert!(inspection.prepare_ready(0, &wire).unwrap().is_none());
	assert_eq!(inspection.events.len(), inspection.max_events);
	let next_event = inspection.next_event;
	inspection
		.on_typed_unit(None, wire.len() as u64, false, true, None)
		.unwrap();
	assert!(inspection.active.as_ref().unwrap().id.is_none());
	assert_eq!(
		inspection.next_event, next_event,
		"EOF work must not consume an event identity"
	);
	assert!(!inspection.is_complete());
	for _ in 0..4096 {
		if !inspection.has_active() {
			break;
		}
		assert_ne!(inspection.advance().unwrap(), Advance::Rejected);
	}
	assert!(!inspection.has_active());
	let released = inspection.prepare_ready(0, &wire).unwrap().unwrap();
	assert_eq!(released.through_wire, wire.len() as u64);
	assert!(
		released.replacements.is_empty(),
		"an unfinished local-part is ordinary text at EOF"
	);
	assert!(inspection.is_complete());
}
