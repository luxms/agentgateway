use agent_llm::conversion::ToolCallSignatureCarrier;
use serde_json::{Value, json};

use super::super::streaming_responses::ResponsesInspection;
use super::*;

fn tool(id: &str, custom: bool, text: &str, status: &str) -> Value {
	if custom {
		json!({"id":id,"type":"custom_tool_call","name":"lookup","call_id":id,"input":text,"status":status})
	} else {
		json!({"id":id,"type":"function_call","name":"lookup","call_id":id,"arguments":text,"status":status})
	}
}
fn item_event(output: usize, item: Value, done: bool) -> Value {
	json!({"type":if done {"response.output_item.done"}else{"response.output_item.added"},"output_index":output,"item":item})
}
fn terminal(output: Vec<Value>) -> Value {
	json!({"type":"response.completed","response":{"id":"r","model":"m","created_at":1,"object":"response","status":"completed","output":output,"incomplete_details":null,"usage":{"input_tokens":2,"output_tokens":3,"total_tokens":5}}})
}
fn observe(native: &mut ResponsesInspection, event: &Value, ordinal: u64) -> Vec<Position> {
	native.observe(event, ordinal, None).unwrap();
	native.take_tool_positions()
}
fn begin(native: &mut ResponsesInspection) -> ToolJobInfo {
	let (protocol, tools) = native.tool_parts().unwrap();
	tools.begin_next(protocol).unwrap().unwrap()
}
fn prepare(native: &mut ResponsesInspection) -> Option<PreparedToolCall> {
	let (protocol, tools) = native.tool_parts().unwrap();
	tools.prepare_call(protocol).unwrap()
}

#[test]
fn native_tool_jobs_wait_for_item_close_not_argument_done() {
	let mut native = ResponsesInspection::new_with_tools(8192);
	observe(
		&mut native,
		&item_event(0, tool("f", false, "", "in_progress"), false),
		0,
	);
	observe(
		&mut native,
		&json!({"type":"response.function_call_arguments.done","output_index":0,"item_id":"f","arguments":"{\"x\":\"safe\"}"}),
		1,
	);
	assert!(!native.tool_ref().unwrap().has_work());
	let final_item = tool("f", false, "{\"x\":\"safe\"}", "completed");
	observe(&mut native, &item_event(0, final_item.clone(), true), 2);
	assert_eq!(begin(&mut native).leaf_count, 1);
	let prepared = prepare(&mut native).unwrap();
	assert!(prepared.replacement.is_none());
	assert_eq!(prepared.positions.len(), 3);
	assert!(!prepared.positions[0].first);
	assert!(prepared.positions[1].first);
	assert!(!native.tool_ref().unwrap().has_work());
	observe(&mut native, &terminal(vec![final_item]), 3);
	assert_eq!(begin(&mut native).leaf_count, 0);
	assert_eq!(prepare(&mut native).unwrap().positions.len(), 1);
}

#[test]
fn native_changed_tools_hold_all_copies_until_terminal_and_preserve_numeric_tokens() {
	let original = r#" {"n":18446744073709551617,"x":"alice@example.com"} "#;
	let mut native = ResponsesInspection::new_with_tools(8192);
	let final_item = tool("f", false, original, "completed");
	observe(&mut native, &item_event(0, final_item.clone(), true), 0);
	let job = begin(&mut native);
	let (_, tools) = native.tool_parts().unwrap();
	tools.record_mask_hit(job.key, 2).unwrap();
	tools.replace_leaf(0, "<EMAIL_ADDRESS>".into()).unwrap();
	assert!(prepare(&mut native).is_none());
	assert!(!native.tool_ref().unwrap().has_work());
	assert!(native.tool_ref().unwrap().archive_bytes() > 0);
	observe(&mut native, &terminal(vec![final_item]), 1);
	assert_eq!(begin(&mut native).leaf_count, 0);
	let prepared = prepare(&mut native).unwrap();
	assert_eq!(
		prepared.replacement.unwrap(),
		original.replace("alice@example.com", "<EMAIL_ADDRESS>")
	);
	assert_eq!(prepared.positions.len(), 2);
	assert_eq!(native.tool_ref().unwrap().archive_bytes(), 0);
}

#[test]
fn native_semantic_mask_noop_stays_fenced_and_late_carrier_promotes_first_guard() {
	let mut native = ResponsesInspection::new_with_tools(8192);
	let final_item = tool("f", true, "alice@example.com", "completed");
	observe(&mut native, &item_event(0, final_item.clone(), true), 0);
	let job = begin(&mut native);
	let (_, tools) = native.tool_parts().unwrap();
	tools.record_mask_hit(job.key, 4).unwrap();
	tools.record_mask_hit(job.key, 1).unwrap();
	tools.replace_leaf(0, "changed".into()).unwrap();
	tools.replace_leaf(0, "alice@example.com".into()).unwrap();
	assert!(prepare(&mut native).is_none());
	assert_eq!(native.tool_ref().unwrap().archive_bytes(), 0);
	let carrier = json!({"id":"rs","type":"reasoning","summary":[],"encrypted_content":ToolCallSignatureCarrier::encode("f","sig")});
	observe(&mut native, &terminal(vec![final_item, carrier]), 1);
	assert_eq!(native.take_promotions(), vec![(job.key, 1)]);
	assert_eq!(begin(&mut native).leaf_count, 0);
	let result = prepare(&mut native).unwrap();
	assert!(result.replacement.is_none());
	assert_eq!(result.positions.len(), 2);
}

#[test]
fn native_suppression_retires_output_cooperatively_but_preserves_mask_tombstones() {
	let mut native = ResponsesInspection::new_with_tools(8192);
	let first = tool("a", true, "alice@example.com", "completed");
	observe(&mut native, &item_event(0, first.clone(), true), 0);
	let job = begin(&mut native);
	let (_, tools) = native.tool_parts().unwrap();
	tools.record_mask_hit(job.key, 2).unwrap();
	tools.replace_leaf(0, "<EMAIL_ADDRESS>".into()).unwrap();
	assert!(prepare(&mut native).is_none());
	let (_, tools) = native.tool_parts().unwrap();
	tools.suppress();
	assert!(native.tool_ref().unwrap().has_work());
	let (protocol, tools) = native.tool_parts().unwrap();
	assert!(tools.begin_next(protocol).unwrap().is_none());
	assert_eq!(tools.archive_bytes(), 0);
	assert_eq!(tools.positions, 0);
	assert!(tools.begin_next(protocol).unwrap().is_none());
	assert!(!tools.has_work());
	let carrier = json!({"id":"rs","type":"reasoning","summary":[],"encrypted_content":ToolCallSignatureCarrier::encode("a","sig")});
	assert!(observe(&mut native, &terminal(vec![first, carrier]), 1).is_empty());
	assert_eq!(native.take_promotions(), vec![(job.key, 2)]);
	assert!(!native.tool_ref().unwrap().has_work());
}

#[test]
fn native_custom_plain_string_and_function_json_have_distinct_leaf_contracts() {
	for custom in [false, true] {
		let source = r#"{"x":"alice@example.com","signature":"ordinary data"}"#;
		let mut native = ResponsesInspection::new_with_tools(8192);
		observe(
			&mut native,
			&item_event(0, tool("f", custom, source, "completed"), true),
			0,
		);
		let job = begin(&mut native);
		let (_, tools) = native.tool_parts().unwrap();
		if custom {
			assert_eq!(job.leaf_count, 1);
			assert_eq!(tools.leaf(0).unwrap(), source);
		} else {
			assert_eq!(job.leaf_count, 2);
			assert_eq!(tools.leaf(0).unwrap(), "alice@example.com");
		}
		assert!(!job.signed);
		tools.discard_call().unwrap();
		assert_eq!(tools.decoded_bytes(), 0);
	}
	let mut native = ResponsesInspection::new_with_tools(8192);
	observe(
		&mut native,
		&item_event(0, tool("f", false, "{", "completed"), true),
		0,
	);
	let (protocol, tools) = native.tool_parts().unwrap();
	assert!(tools.begin_next(protocol).is_err());
}

#[test]
fn native_known_signed_call_uses_immutable_job_and_rejects_direct_mutation() {
	let mut native = ResponsesInspection::new_with_tools(8192);
	let mut item = tool("f", false, "\"alice@example.com\"", "completed");
	item["thoughtSignature"] = json!("sig");
	observe(&mut native, &item_event(0, item, true), 0);
	let job = begin(&mut native);
	assert!(job.signed);
	let (_, tools) = native.tool_parts().unwrap();
	assert!(tools.replace_leaf(0, "changed".into()).is_err());
	tools.discard_call().unwrap();
}

#[test]
fn native_tool_archive_shares_owner_history_allowance_and_copy_quota() {
	let mut native = ResponsesInspection::new_with_tools(1024);
	observe(
		&mut native,
		&item_event(0, tool("f", true, "safe", "completed"), true),
		0,
	);
	let job = begin(&mut native);
	let (protocol, tools) = native.tool_parts().unwrap();
	tools.record_mask_hit(job.key, 0).unwrap();
	tools.replace_leaf(0, "x".repeat(600)).unwrap();
	tools.set_other_history_bytes(500);
	assert!(tools.prepare_call(protocol).is_err());
	tools.set_other_history_bytes(424);
	assert!(tools.prepare_call(protocol).unwrap().is_none());
	assert_eq!(tools.archive_bytes(), 600);
	// Repeated same-key snapshots consume retained destinations, not new leaves.
	for event in 1..64 {
		let snapshot = json!({"type":"response.in_progress","response":{"id":"r","model":"m","status":"in_progress","output":[tool("f",true,"safe","completed")]}});
		observe(&mut native, &snapshot, event);
		assert!(!native.tool_ref().unwrap().has_work());
	}
	let snapshot = json!({"type":"response.in_progress","response":{"id":"r","model":"m","status":"in_progress","output":[tool("f",true,"safe","completed")]}});
	assert!(native.observe(&snapshot, 64, None).is_err());
	assert_eq!(native.tool_ref().unwrap().positions, 64);
}
