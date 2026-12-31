use serde_json::json;

use super::super::streaming_chat_tools::PreparedToolCall;
use super::*;

// These tests exercise the production projector with real admitted argument
// destinations and adapter-produced reconstruction. The constrained wire quota
// and corrupted dependency are private invariant seams, not external scenarios.
fn prepared_call(changed: bool) -> (CommittedChatInspection, ActiveEvent, PreparedToolCall) {
	let guard: crate::llm::policy::ResponseGuard = serde_json::from_value(json!({
		"scope":["toolInput"],
		"regex":{"action":"mask","rules":[{"builtin":"email"}]}
	}))
	.unwrap();
	let capability = VerifiedBuiltinSequence::from_tool_guards(&[guard]).unwrap();
	let mut inspection = CommittedChatInspection::new_chat_tools_sequence(4096, capability).unwrap();
	let values = [
		json!({"choices":[{"index":0,"delta":{"tool_calls":[{
			"index":3,"id":"call","type":"function",
			"function":{"name":"lookup","arguments":"\"a"}
		}]}}]}),
		json!({"choices":[{"index":0,"delta":{"tool_calls":[{
			"index":3,"function":{"arguments":"lice@example.com\""}
		}]},"finish_reason":"tool_calls"}]}),
	];
	let mut wire_end = 0;
	for (index, value) in values.into_iter().enumerate() {
		let bytes = serde_json::to_vec(&value).unwrap();
		wire_end += bytes.len() as u64 + 8;
		inspection
			.on_unit(
				Some(SseFrame::Event(Bytes::from(bytes))),
				wire_end,
				true,
				false,
			)
			.unwrap();
		if index == 0 {
			for _ in 0..32 {
				if !inspection.has_active() {
					break;
				}
				assert_ne!(inspection.advance().unwrap(), Advance::Rejected);
			}
			assert!(!inspection.has_active());
		}
	}
	let mut active = inspection.active.take().unwrap();
	assert_eq!(active.id, Some(1));
	let Protocol::ChatTools { tools, .. } = &mut inspection.protocol else {
		unreachable!()
	};
	let info = tools.begin_next().unwrap().unwrap();
	assert_eq!(info.first_event, 0);
	assert_eq!(info.leaf_count, 1);
	if changed {
		tools.replace_leaf(0, "<EMAIL>".into()).unwrap();
	}
	let prepared = tools.prepare_call().unwrap();
	assert_eq!(prepared.positions.len(), 2);
	active.tool = Some(ActiveTool {
		info: info.into(),
		next_leaf: info.leaf_count,
	});
	(inspection, active, prepared)
}

fn snapshot(inspection: &CommittedChatInspection, active: &ActiveEvent) -> Value {
	json!({
		"total":inspection.json_bytes,
		"active":active.value,
		"events":inspection.events.iter().map(|(id,event)| {
			let mask=event.mask.as_ref().unwrap();
			json!({"id":id,"value":mask.value,"charge":mask.json_charge,
				"unresolved":event.unresolved,"changed":mask.tool_changed})
		}).collect::<Vec<_>>()
	})
}

#[test]
fn streaming_tool_projection_uses_final_aggregate_not_first_fragment_peak() {
	let (mut inspection, mut active, prepared) = prepared_call(true);
	let original_total = inspection.json_bytes;
	let original_first = inspection.events[&0]
		.mask
		.as_ref()
		.unwrap()
		.value
		.as_ref()
		.unwrap()["choices"][0]["delta"]["tool_calls"][0]["function"]["arguments"]
		.as_str()
		.unwrap();
	let old_size = serde_json::to_vec(original_first).unwrap().len();
	let new_size = serde_json::to_vec(prepared.arguments.as_ref().unwrap())
		.unwrap()
		.len();
	assert!(new_size > old_size);
	// A first-grow check would reject here. Later removals belong to the same
	// atomic call projection, and the actual final retained representation fits.
	inspection.wire_limit = original_total;
	assert!(original_total - old_size + new_size > inspection.wire_limit);
	inspection.apply_tool_call(&mut active, prepared).unwrap();
	assert!(inspection.json_bytes < original_total);
	let mut actual_total = 0;
	for (id, event) in &inspection.events {
		let mask = event.mask.as_ref().unwrap();
		let value = if active.id == Some(*id) {
			active.value.as_ref().unwrap()
		} else {
			mask.value.as_ref().unwrap()
		};
		let actual = serde_json::to_vec(value).unwrap().len();
		assert_eq!(mask.json_charge, actual);
		assert_eq!(event.unresolved, 0);
		assert!(mask.tool_changed);
		actual_total += actual;
	}
	assert_eq!(inspection.json_bytes, actual_total);
	assert_eq!(
		inspection.events[&0]
			.mask
			.as_ref()
			.unwrap()
			.value
			.as_ref()
			.unwrap()["choices"][0]["delta"]["tool_calls"][0]["function"]["arguments"],
		"\"<EMAIL>\""
	);
	assert_eq!(
		active.value.as_ref().unwrap()["choices"][0]["delta"]["tool_calls"][0]["function"]["arguments"],
		""
	);
}

#[test]
fn streaming_tool_projection_dependency_failure_is_atomic_for_changed_and_noop_calls() {
	for changed in [false, true] {
		let (mut inspection, mut active, prepared) = prepared_call(changed);
		// The second destination fails, after the first would have been changed by
		// a projector that validates and mutates in one pass.
		inspection.events.get_mut(&1).unwrap().unresolved = 0;
		let before = snapshot(&inspection, &active);
		let error = inspection
			.apply_tool_call(&mut active, prepared)
			.unwrap_err();
		assert_eq!(
			error.to_string(),
			"streamed tool dependency accounting invalid"
		);
		assert_eq!(snapshot(&inspection, &active), before, "changed={changed}");
	}
}
