use super::*;

#[test]
fn streaming_chat_tools_eof_finishes_without_consuming_a_pending_event_slot() {
	let guard = serde_json::from_value(serde_json::json!({
		"scope":["toolInput"],"regex":{"action":"mask","rules":[{"builtin":"email"}]}
	}))
	.unwrap();
	let capability = VerifiedBuiltinSequence::from_tool_guards(&[guard]).unwrap();
	let mut inspection = CommittedChatInspection::new_chat_tools_sequence(4096, capability).unwrap();
	inspection.max_events = 2;
	let data = serde_json::to_vec(&serde_json::json!({
		"id":"tools","object":"chat.completion.chunk","model":"test","created":1,
		"choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"id":"lookup","type":"function","function":{"name":"lookup","arguments":"{\"email\":\"alice@example.com\"}"}}]}}]
	})).unwrap();
	let mut wire = format!("data: {}\n\n", std::str::from_utf8(&data).unwrap()).into_bytes();
	inspection
		.on_unit(
			Some(SseFrame::Event(Bytes::from(data))),
			wire.len() as u64,
			true,
			false,
		)
		.unwrap();
	for _ in 0..4096 {
		if !inspection.has_active() {
			break;
		}
		assert_ne!(inspection.advance().unwrap(), Advance::Rejected);
	}
	assert!(inspection.prepare_ready(0, &wire).unwrap().is_none());
	wire.extend_from_slice(b"data: [DONE]\n\n");
	inspection
		.on_unit(
			Some(SseFrame::Event(Bytes::from_static(b"[DONE]"))),
			wire.len() as u64,
			true,
			false,
		)
		.unwrap();
	for _ in 0..4096 {
		if !inspection.has_active() {
			break;
		}
		assert_ne!(inspection.advance().unwrap(), Advance::Rejected);
	}
	assert_eq!(inspection.events.len(), inspection.max_events);
	assert!(inspection.prepare_ready(0, &wire).unwrap().is_none());
	let next = inspection.next_event;
	inspection
		.on_unit(None, wire.len() as u64, false, true)
		.unwrap();
	assert!(inspection.active.as_ref().unwrap().id.is_none());
	assert_eq!(inspection.next_event, next);
	for _ in 0..4096 {
		if !inspection.has_active() {
			break;
		}
		assert_ne!(inspection.advance().unwrap(), Advance::Rejected);
	}
	assert!(!inspection.has_active());
	let release = inspection.prepare_ready(0, &wire).unwrap().unwrap();
	assert_eq!(release.through_wire, wire.len() as u64);
	assert_eq!(release.replacements.len(), 1);
	let rewritten = std::str::from_utf8(&release.replacements[0].1).unwrap();
	assert!(rewritten.contains("<EMAIL_ADDRESS>"));
	assert!(!rewritten.contains("alice@example.com"));
	assert!(inspection.is_complete());
}
