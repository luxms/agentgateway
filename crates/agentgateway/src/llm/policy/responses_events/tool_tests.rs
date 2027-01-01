use agent_llm::conversion::ToolCallSignatureCarrier;
use serde_json::json;

use super::*;

fn call(id: &str, call_id: &str, custom: bool) -> Value {
	if custom {
		json!({"id":id,"type":"custom_tool_call","call_id":call_id,"name":"lookup","input":"alice@example.com","status":"completed"})
	} else {
		json!({"id":id,"type":"function_call","call_id":call_id,"name":"lookup","arguments":"{\"email\":\"alice@example.com\"}","status":"completed"})
	}
}
fn carrier(id: &str, call_id: &str, signature: &str) -> Value {
	json!({"id":id,"type":"reasoning","summary":[],"encrypted_content":ToolCallSignatureCarrier::encode(call_id, signature)})
}
fn terminal(output: Vec<Value>) -> Value {
	json!({"type":"response.completed","response":{"id":"r","model":"m","status":"completed","output":output}})
}
fn immutable(state: &ResponsesEventState, output: usize, custom: bool) -> bool {
	state.channels[&Key {
		output,
		part: 0,
		kind: if custom {
			Kind::ToolInput
		} else {
			Kind::Arguments
		},
	}]
		.immutable
}

#[test]
fn responses_tools_carriers_bind_before_or_after_target_and_custom_input() {
	for custom in [false, true] {
		for before in [false, true] {
			let tool = call("f", "shared", custom);
			let signed = carrier("s", "shared", "opaque");
			let output = if before {
				vec![signed, tool]
			} else {
				vec![tool, signed]
			};
			let mut state = ResponsesEventState::new_with_tools(8192);
			state.observe(&terminal(output), 0).unwrap();
			state.finish().unwrap();
			assert!(immutable(&state, usize::from(before), custom));
			assert!(
				state
					.newly_immutable
					.iter()
					.any(|k| k.output == usize::from(before))
			);
		}
	}
}

#[test]
fn responses_tools_duplicate_ids_follow_adjacency_then_fifo() {
	// Detached s0 must not steal the target immediately following s1. Remaining
	// target f0 receives s0 in the second pass, just like attach_turn_signatures.
	let output = vec![
		carrier("s0", "c", "one"),
		json!({"id":"reason","type":"reasoning","summary":[]}),
		call("f0", "c", false),
		carrier("s1", "c", "two"),
		call("f1", "c", true),
		call("f2", "c", false),
	];
	let mut state = ResponsesEventState::new_with_tools(8192);
	state.observe(&terminal(output), 0).unwrap();
	assert!(immutable(&state, 2, false));
	assert!(immutable(&state, 4, true));
	assert!(!immutable(&state, 5, false));
	let mut unsigned = ResponsesEventState::new_with_tools(8192);
	unsigned
		.observe(
			&terminal(vec![call("f0", "c", false), call("f1", "c", false)]),
			0,
		)
		.unwrap();
	assert!(!immutable(&unsigned, 0, false));
	assert!(!immutable(&unsigned, 1, false));
}

#[test]
fn responses_tools_carrier_failures_are_opt_in() {
	let good = carrier("s", "c", "sig");
	let mut malformed = good.clone();
	malformed["encrypted_content"] = json!(format!(
		"{}broken",
		ToolCallSignatureCarrier::encode("c", "sig")
	));
	for output in [
		vec![malformed],
		vec![good.clone()],
		vec![
			good.clone(),
			carrier("s2", "c", "sig2"),
			call("f", "c", false),
		],
	] {
		let mut state = ResponsesEventState::new_with_tools(8192);
		assert!(state.observe(&terminal(output.clone()), 0).is_err());
		let mut ordinary = ResponsesEventState::new(8192);
		ordinary.observe(&terminal(output), 0).unwrap();
		ordinary.finish().unwrap();
	}
	let mut unknown = carrier("s", "c", "sig");
	unknown["encrypted_content"] = json!("opaque-provider-encryption");
	let mut state = ResponsesEventState::new_with_tools(8192);
	state
		.observe(&terminal(vec![unknown, call("f", "c", false)]), 0)
		.unwrap();
	assert!(!immutable(&state, 1, false));
}

#[test]
fn responses_tools_carrier_snapshots_bind_once_and_preserve_identity() {
	let original = carrier("s", "c", "signature");
	let mut state = ResponsesEventState::new_with_tools(8192);
	state
		.item(0, &original, 0, Location::Item, SnapshotKind::Added)
		.unwrap();
	let charged = state.metadata_bytes;
	state
		.item(0, &original, 1, Location::Item, SnapshotKind::Done)
		.unwrap();
	assert_eq!(state.metadata_bytes, charged);
	state
		.observe(&terminal(vec![original.clone(), call("f", "c", false)]), 2)
		.unwrap();
	assert!(immutable(&state, 1, false));
	for replacement in [
		carrier("s", "c", "other"),
		carrier("s", "different", "signature"),
		json!({"id":"s","type":"reasoning","summary":[]}),
	] {
		let mut state = ResponsesEventState::new_with_tools(8192);
		state
			.item(0, &original, 0, Location::Item, SnapshotKind::Added)
			.unwrap();
		assert!(
			state
				.item(0, &replacement, 1, Location::Item, SnapshotKind::Done)
				.is_err()
		);
	}
}

#[test]
fn responses_tools_signature_aliases_encoded_ids_and_payload_exclusion() {
	for custom in [false, true] {
		for alias in super::super::chat_events::SIGNATURES {
			let mut tool = call("f", "c", custom);
			tool[alias] = json!("signed");
			let mut state = ResponsesEventState::new_with_tools(8192);
			state.observe(&terminal(vec![tool]), 0).unwrap();
			assert!(immutable(&state, 0, custom));
		}
		let mut tool = call("f", "c", custom);
		tool["extra_content"] = json!({"google":{"thought_signature":"signed"}});
		let mut state = ResponsesEventState::new_with_tools(8192);
		state.observe(&terminal(vec![tool]), 0).unwrap();
		assert!(immutable(&state, 0, custom));
		let tool = call("f", "c__thought__opaque", custom);
		let mut state = ResponsesEventState::new_with_tools(8192);
		state.observe(&terminal(vec![tool]), 0).unwrap();
		assert!(immutable(&state, 0, custom));
	}
	let mut tool = call("f", "c", false);
	tool["arguments"] =
		json!("{\"signature\":\"ordinary user data\",\"nested\":{\"thoughtSignature\":\"also data\"}}");
	let mut state = ResponsesEventState::new_with_tools(8192);
	state.observe(&terminal(vec![tool.clone()]), 0).unwrap();
	assert!(!immutable(&state, 0, false));
	tool["metadata"] = json!({"nested":{"thought_signature":"signed"}});
	let mut state = ResponsesEventState::new_with_tools(8192);
	assert!(state.observe(&terminal(vec![tool.clone()]), 0).is_err());
	ResponsesEventState::new(8192)
		.observe(&terminal(vec![tool]), 0)
		.unwrap();
}

#[test]
fn responses_tools_require_final_names_and_call_ids_only_when_enabled() {
	for custom in [false, true] {
		for field in ["name", "call_id"] {
			for value in [None, Some(json!(""))] {
				let mut tool = call("f", "c", custom);
				if let Some(value) = value {
					tool[field] = value;
				} else {
					tool.as_object_mut().unwrap().remove(field);
				}
				assert!(
					ResponsesEventState::new_with_tools(8192)
						.observe(&terminal(vec![tool.clone()]), 0)
						.is_err()
				);
				ResponsesEventState::new(8192)
					.observe(&terminal(vec![tool]), 0)
					.unwrap();
			}
		}
	}
}

#[test]
fn responses_tools_carrier_metadata_is_aggregate_bounded() {
	let mut state = ResponsesEventState::new_with_tools(256);
	let first = carrier("s0", "call", "x".repeat(120).as_str());
	state
		.item(0, &first, 0, Location::Item, SnapshotKind::Added)
		.unwrap();
	let second = carrier("s1", "call", "y".repeat(140).as_str());
	assert!(
		state
			.item(1, &second, 1, Location::Item, SnapshotKind::Added)
			.is_err()
	);
	assert!(state.metadata_bytes <= 256);
	assert!(state.items[&1].replay.is_empty());
}

#[test]
fn responses_tools_carrier_adjacency_uses_replay_visible_reasoning() {
	use agent_llm::conversion::ReasoningCarrier;
	let empty = json!({"id":"r","type":"reasoning","summary":[{"type":"summary_text","text":"summary is not replay content"}]});
	let mut empty_blocks = empty.clone();
	empty_blocks["encrypted_content"] = json!("[]");
	let mut content = empty.clone();
	content["content"] = json!([{"type":"reasoning_text","text":""}]);
	let mut thinking = empty.clone();
	thinking["encrypted_content"] = json!(
		ReasoningCarrier::Thinking {
			thinking: "",
			signature: ""
		}
		.encode()
	);
	for (reason, visible) in [
		(empty, false),
		(empty_blocks, false),
		(content, true),
		(thinking, true),
	] {
		let mut state = ResponsesEventState::new_with_tools(8192);
		state
			.observe(
				&terminal(vec![
					call("f0", "c", false),
					carrier("s", "c", ""),
					reason,
					call("f1", "c", false),
				]),
				0,
			)
			.unwrap();
		assert_eq!(immutable(&state, 0, false), visible);
		assert_eq!(immutable(&state, 3, false), !visible);
	}
}

#[test]
fn responses_tools_nested_carriers_flatten_each_block_before_adjacency_and_fifo() {
	use agent_llm::conversion::ReasoningCarrier;
	let first = ToolCallSignatureCarrier::encode("c", "first");
	let second = ToolCallSignatureCarrier::encode("c", "second");
	let blocks = vec![
		ReasoningCarrier::Thinking {
			thinking: "",
			signature: first.as_str(),
		},
		ReasoningCarrier::RedactedThinking { data: "opaque" },
		ReasoningCarrier::Thinking {
			thinking: "",
			signature: second.as_str(),
		},
	];
	let reasoning = json!({"id":"r","type":"reasoning","summary":[],"encrypted_content":serde_json::to_string(&blocks).unwrap()});
	let event = terminal(vec![
		call("f0", "c", false),
		reasoning,
		call("f1", "c", true),
		call("f2", "c", false),
	]);
	let mut state = ResponsesEventState::new_with_tools(8192);
	state.observe(&event, 0).unwrap();
	assert!(immutable(&state, 0, false));
	assert!(immutable(&state, 2, true));
	assert!(!immutable(&state, 3, false));
	assert_eq!(state.items[&1].replay.len(), 3);
	ResponsesEventState::new(8192).observe(&event, 0).unwrap();
}

#[test]
fn responses_tools_carrier_assignment_is_separate_from_direct_immutability() {
	let mut signed = call("f0", "c", false);
	signed["signature"] = json!("direct");
	let mut state = ResponsesEventState::new_with_tools(8192);
	state
		.observe(
			&terminal(vec![
				signed,
				carrier("s", "c", "linked"),
				json!({"id":"m","type":"message","role":"assistant","content":[]}),
				call("f1", "c", false),
			]),
			0,
		)
		.unwrap();
	// Direct signedness must not remove f0 from FIFO carrier targets; replay IR
	// does not seed thought_signature from these extra metadata aliases.
	assert!(immutable(&state, 0, false));
	assert!(!immutable(&state, 3, false));
}

#[test]
fn responses_tools_replay_descriptors_are_aggregate_bounded_across_items() {
	use agent_llm::conversion::ReasoningCarrier;
	let blocks = (0..20)
		.map(|_| ReasoningCarrier::Thinking {
			thinking: "",
			signature: "",
		})
		.collect::<Vec<_>>();
	let encoded = serde_json::to_string(&blocks).unwrap();
	assert!(encoded.len() <= 1024);
	let mut state = ResponsesEventState::new_with_tools(1024);
	for output in 0..3 {
		let item = json!({"id":format!("r{output}"),"type":"reasoning","summary":[],"encrypted_content":encoded});
		state
			.item(output, &item, output, Location::Item, SnapshotKind::Added)
			.unwrap();
	}
	assert_eq!(state.replay_entries, 60);
	let extra = json!({"id":"r3","type":"reasoning","summary":[],"encrypted_content":encoded});
	assert!(
		state
			.item(3, &extra, 3, Location::Item, SnapshotKind::Added)
			.is_err()
	);
	assert_eq!(state.replay_entries, 60);
	assert!(state.items[&3].replay.is_empty());
}

#[test]
fn responses_tools_frozen_carrier_payload_allows_ordinary_replay_barrier_changes() {
	use agent_llm::conversion::ReasoningCarrier;
	let signature = ToolCallSignatureCarrier::encode("c", "sig");
	let encode = |barrier: bool| {
		let mut blocks = vec![ReasoningCarrier::Thinking {
			thinking: "",
			signature: signature.as_str(),
		}];
		if barrier {
			blocks.push(ReasoningCarrier::Thinking {
				thinking: "",
				signature: "",
			});
		}
		serde_json::to_string(&blocks).unwrap()
	};
	let first = json!({"id":"r","type":"reasoning","summary":[],"encrypted_content":encode(false)});
	let last = json!({"id":"r","type":"reasoning","summary":[],"encrypted_content":encode(true)});
	let mut state = ResponsesEventState::new_with_tools(8192);
	state
		.item(1, &first, 0, Location::Item, SnapshotKind::Added)
		.unwrap();
	state
		.observe(
			&terminal(vec![call("f0", "c", false), last, call("f1", "c", false)]),
			1,
		)
		.unwrap();
	assert!(immutable(&state, 0, false));
	assert!(!immutable(&state, 2, false));
}
