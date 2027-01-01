use serde_json::json;

use super::*;

#[test]
fn streaming_responses_tools_eof_needs_no_extra_event_slot_after_terminal_fence() {
	let guard = serde_json::from_value(
		json!({"scope":["toolInput"],"regex":{"action":"mask","rules":[{"builtin":"email"}]}}),
	)
	.unwrap();
	let capability = VerifiedBuiltinSequence::from_tool_guards(&[guard]).unwrap();
	let mut inspection = CommittedChatInspection::new_responses_sequence(8192, capability).unwrap();
	inspection.max_events = 3;
	let call = json!({"type":"function_call","id":"tool0","call_id":"call0","name":"lookup","status":"completed","arguments":"{\"email\":\"alice@example.com\"}"});
	let mut added = call.clone();
	added["status"] = json!("in_progress");
	let values = [
		json!({"type":"response.output_item.added","output_index":0,"item":added}),
		json!({"type":"response.output_item.done","output_index":0,"item":call}),
		json!({"type":"response.completed","response":{"id":"response0","object":"response","created_at":1,"model":"test","status":"completed","output":[call]}}),
	];
	let mut wire = Vec::new();
	for (index, value) in values.iter().enumerate() {
		let data = serde_json::to_vec(value).unwrap();
		wire.extend_from_slice(b"data: ");
		wire.extend_from_slice(&data);
		wire.extend_from_slice(b"\n\n");
		inspection
			.on_unit(
				Some(SseFrame::Event(Bytes::from(data))),
				wire.len() as u64,
				true,
				false,
			)
			.unwrap();
		for _ in 0..8192 {
			if !inspection.has_active() {
				break;
			}
			assert_ne!(inspection.advance().unwrap(), Advance::Rejected);
		}
		assert!(!inspection.has_active());
		if index < 2 {
			assert!(inspection.prepare_ready(0, &wire).unwrap().is_none());
		}
	}
	assert_eq!(inspection.events.len(), inspection.max_events);
	let next = inspection.next_event;
	inspection
		.on_unit(None, wire.len() as u64, false, true)
		.unwrap();
	assert_eq!(inspection.next_event, next);
	assert!(!inspection.has_active());
	let release = inspection.prepare_ready(0, &wire).unwrap().unwrap();
	assert_eq!(release.through_wire, wire.len() as u64);
	assert_eq!(release.replacements.len(), 3);
	for (_, bytes) in release.replacements {
		let value = std::str::from_utf8(&bytes).unwrap();
		assert!(value.contains("<EMAIL_ADDRESS>"));
		assert!(!value.contains("alice@example.com"));
	}
	assert!(inspection.is_complete());
}
