//! Native tool semantics use authored complete-leaf oracles, independent of the SSE collector.
use std::sync::{Arc, Mutex};

use agent_llm::ContentScope;
use agent_llm::conversion::ToolCallSignatureCarrier;
use wiremock::matchers::method;
use wiremock::{Mock, MockServer, ResponseTemplate};

use super::buffered_chat_tools_tests::{canonical as chat_canonical, oracle as leaf_oracle, tool};
use super::buffered_messages_tests::bytewise;
use super::buffered_responses_tests::{
	B, actions, item, oracle as native_oracle, output_events, run, terminal, wire,
};
use super::*;
use crate::llm::policy::ResponseGuard;
use crate::telemetry::log::GuardrailLog;
use crate::telemetry::metrics::GuardrailAction;

pub(super) fn tool_item(kind: &str, value: &str) -> Value {
	json!({"type":kind,"id":"tool0","call_id":"call0","name":"lookup","status":"completed",field(kind):value})
}
pub(super) fn field(kind: &str) -> &'static str {
	if kind == "function_call" {
		"arguments"
	} else {
		"input"
	}
}
fn prefix(kind: &str) -> &'static str {
	if kind == "function_call" {
		"response.function_call_arguments"
	} else {
		"response.custom_tool_call_input"
	}
}
pub(super) fn sequence(events: &mut [Value]) {
	for (index, event) in events.iter_mut().enumerate() {
		event["sequence_number"] = json!(index + 1);
	}
}
pub(super) fn transcript(
	kind: &str,
	value: &str,
	cut: usize,
	added_prefix: bool,
	incomplete: bool,
) -> Vec<Value> {
	let complete = tool_item(kind, value);
	let mut initial = terminal(vec![], false);
	initial["status"] = json!("in_progress");
	let mut added = complete.clone();
	added["status"] = json!("in_progress");
	added[field(kind)] = json!(if added_prefix { &value[..cut] } else { "" });
	let mut events = vec![
		json!({"type":"response.created","response":initial}),
		json!({"type":"response.output_item.added","output_index":0,"item":added}),
	];
	let fragments = if added_prefix {
		vec![&value[cut..]]
	} else {
		vec![&value[..cut], &value[cut..]]
	};
	for fragment in fragments {
		events.push(json!({"type":format!("{}.delta",prefix(kind)),"item_id":"tool0","output_index":0,"delta":fragment}));
	}
	events.push(json!({"type":format!("{}.done",prefix(kind)),"item_id":"tool0","output_index":0,field(kind):value}));
	let mut progress = terminal(vec![complete.clone()], false);
	progress["status"] = json!("in_progress");
	events.push(json!({"type":"response.in_progress","response":progress}));
	events.push(json!({"type":"response.output_item.done","output_index":0,"item":complete}));
	events.push(json!({"type":if incomplete{"response.incomplete"}else{"response.completed"},"response":terminal(vec![complete],incomplete)}));
	sequence(&mut events);
	events
}
pub(super) fn all_copies(bytes: &Bytes, kind: &str, expected: &str) {
	let events = output_events(bytes);
	let mut appended = String::new();
	let mut snapshots = 0;
	for event in &events {
		match event["type"].as_str().unwrap() {
			"response.output_item.added" => {
				if let Some(text) = event["item"][field(kind)].as_str() {
					appended.push_str(text);
				}
			},
			"response.output_item.done" => {
				assert_eq!(event["item"][field(kind)], expected);
				snapshots += 1;
			},
			"response.in_progress" | "response.completed" | "response.incomplete" => {
				for value in event["response"]["output"].as_array().unwrap() {
					if value["type"] == kind {
						assert_eq!(value[field(kind)], expected);
						snapshots += 1;
					}
				}
			},
			name if name == format!("{}.delta", prefix(kind)) => {
				appended.push_str(event["delta"].as_str().unwrap())
			},
			name if name == format!("{}.done", prefix(kind)) => {
				assert_eq!(event[field(kind)], expected);
				snapshots += 1;
			},
			_ => {},
		}
	}
	assert_eq!(appended, expected);
	assert!(snapshots >= 4);
}
async fn execute(
	client: &crate::proxy::httpproxy::PolicyClient,
	guards: Vec<ResponseGuard>,
	source: Bytes,
	one_byte: bool,
) -> (u16, Bytes, Vec<GuardrailAction>) {
	let log = GuardrailLog::default();
	let seen = Arc::new(Mutex::new(vec![]));
	let response = run(
		client,
		guards,
		if one_byte {
			bytewise(&source)
		} else {
			vec![source]
		},
		B,
		log.clone(),
		seen.clone(),
	)
	.await
	.unwrap();
	let status = response.status().as_u16();
	let bytes = response.into_body().collect().await.unwrap().to_bytes();
	let outcomes = actions(&log);
	assert_eq!(
		seen.lock().unwrap().as_slice(),
		std::slice::from_ref(&outcomes)
	);
	(status, bytes, outcomes)
}

#[tokio::test]
async fn buffered_responses_tools_all_detectors_actions_and_copy_destinations_match_complete_oracles()
 {
	let client = crate::test_helpers::policy_client();
	for (builtin, secret) in [
		("email", "alice@example.com"),
		("ssn", "123-45-6789"),
		("caSin", "123-456-789"),
		("creditCard", "4111-1111-1111-1111"),
		("phoneNumber", "212-555-0100"),
	] {
		for kind in ["function_call", "custom_tool_call"] {
			for action in ["mask", "reject", "audit"] {
				let tree = json!({"value":secret});
				let encoded = if kind == "function_call" {
					serde_json::to_string(&tree).unwrap()
				} else {
					secret.to_owned()
				};
				let guards = vec![tool(action, builtin)];
				let (expected, wanted, rejection) = if kind == "function_call" {
					let (expected, wanted, rejection) =
						leaf_oracle(&guards, chat_canonical(tree, None)).await;
					(
						serde_json::to_string(
							&expected["choices"][0]["message"]["tool_calls"][0]["function"]["arguments"],
						)
						.unwrap(),
						wanted,
						rejection,
					)
				} else {
					let (expected, wanted, rejection) =
						native_oracle(&guards, terminal(vec![tool_item(kind, &encoded)], false)).await;
					(
						expected["output"][0]["input"].as_str().unwrap().to_owned(),
						wanted,
						rejection,
					)
				};
				for (cut, added) in [
					(0, false),
					(encoded.len() / 2, true),
					(encoded.len(), false),
				] {
					let events = transcript(kind, &encoded, cut, added, false);
					let source = wire(&events, "typed");
					let (status, actual, outcomes) =
						execute(&client, guards.clone(), source.clone(), true).await;
					assert_eq!(outcomes, wanted, "{kind}/{builtin}/{action}");
					if rejection.is_some() {
						assert_eq!(status, 451);
						assert_eq!(actual.as_ref(), b"native blocked");
					} else {
						assert_eq!(status, 200);
						all_copies(&actual, kind, &expected);
						if action == "audit" {
							assert_eq!(actual, source);
						}
					}
				}
			}
		}
	}
}

#[tokio::test]
async fn buffered_responses_tools_escaped_leaves_every_cut_preserve_exact_other_lexemes() {
	let client = crate::test_helpers::policy_client();
	let encoded = r#"{ "n":18446744073709551617, "decimal":1.234567890123456789e-42, "zero":-0, "alice@example.com":"alice\u0040example.com", "unicode":"😀" }"#;
	let expected = encoded.replace(r#""alice\u0040example.com""#, r#""<EMAIL_ADDRESS>""#);
	for cut in (0..=encoded.len()).filter(|&cut| encoded.is_char_boundary(cut)) {
		let source = wire(
			&transcript("function_call", encoded, cut, true, false),
			"generic",
		);
		let (status, actual, outcomes) =
			execute(&client, vec![tool("mask", "email")], source, false).await;
		assert_eq!(status, 200);
		assert_eq!(outcomes, [GuardrailAction::Mask]);
		all_copies(&actual, "function_call", &expected);
	}
	let encoded = r#"{"left":"alice@","right":"example.com","alice@example.com":42,"nested":"{\"value\":\"alice\\u0040example.com\"}"}"#;
	let source = wire(
		&transcript("function_call", encoded, 8, false, false),
		"typed",
	);
	let (status, actual, outcomes) =
		execute(&client, vec![tool("mask", "email")], source.clone(), true).await;
	assert_eq!(status, 200);
	assert_eq!(actual, source);
	assert_eq!(outcomes, [GuardrailAction::Allow]);
	// Custom input remains one ordinary string: no decoded JSON leaf contract is applied.
	let custom = r#"{"email":"alice\u0040example.com"}"#;
	let source = wire(
		&transcript("custom_tool_call", custom, 5, false, false),
		"typed",
	);
	let (_, actual, outcomes) =
		execute(&client, vec![tool("mask", "email")], source.clone(), false).await;
	assert_eq!(actual, source);
	assert_eq!(outcomes, [GuardrailAction::Allow]);
}

#[tokio::test]
async fn buffered_responses_tools_root_values_noops_and_incomplete_are_preserved() {
	let client = crate::test_helpers::policy_client();
	for encoded in [
		"null",
		"true",
		"18446744073709551617",
		"{}",
		"[]",
		r#""""#,
		r#"["safe",false,123]"#,
	] {
		for incomplete in [false, true] {
			let source = wire(
				&transcript(
					"function_call",
					encoded,
					encoded.len() / 2,
					false,
					incomplete,
				),
				"generic",
			);
			let (_, actual, outcomes) =
				execute(&client, vec![tool("mask", "email")], source.clone(), true).await;
			assert_eq!(actual, source);
			assert_eq!(outcomes, [GuardrailAction::Allow]);
		}
	}
	let source = wire(&transcript("custom_tool_call", "", 0, false, true), "typed");
	let (_, actual, outcomes) =
		execute(&client, vec![tool("mask", "email")], source.clone(), true).await;
	assert_eq!(actual, source);
	assert_eq!(outcomes, [GuardrailAction::Allow]);
}

#[tokio::test]
async fn buffered_responses_tools_invalid_json_and_lifecycle_have_no_verdict_or_release() {
	let client = crate::test_helpers::policy_client();
	let mut cases = vec![];
	for encoded in [
		"",
		"{",
		"{}[]",
		r#"{"x":"safe","x":"alice@example.com"}"#,
		r#"{"x":"safe","\u0078":"alice@example.com"}"#,
	] {
		cases.push(transcript("function_call", encoded, 0, false, false));
		cases.push(transcript("function_call", encoded, 0, false, true));
	}
	let base = transcript("function_call", r#"{"value":"safe"}"#, 3, false, false);
	let mut wrong = base.clone();
	wrong.last_mut().unwrap()["response"]["output"][0]["arguments"] = json!(r#"{"value":"changed"}"#);
	cases.push(wrong);
	for name in ["name", "call_id", "id"] {
		let mut wrong = base.clone();
		wrong.last_mut().unwrap()["response"]["output"][0]
			.as_object_mut()
			.unwrap()
			.remove(name);
		cases.push(wrong);
	}
	let mut missing = base.clone();
	missing.pop();
	cases.push(missing);
	for events in cases {
		let log = GuardrailLog::default();
		let seen = Arc::new(Mutex::new(vec![]));
		assert!(
			run(
				&client,
				vec![tool("audit", "email")],
				bytewise(&wire(&events, "typed")),
				B,
				log.clone(),
				seen.clone()
			)
			.await
			.is_err()
		);
		assert!(actions(&log).is_empty());
		assert_eq!(*seen.lock().unwrap(), [Vec::<GuardrailAction>::new()]);
	}
}

#[tokio::test]
async fn buffered_responses_tools_final_only_suffix_and_custom_arbitrary_regex_are_inspected() {
	let client = crate::test_helpers::policy_client();
	for kind in ["function_call", "custom_tool_call"] {
		let value = if kind == "function_call" {
			r#"{"email":"alice@example.com"}"#
		} else {
			"alice@example.com"
		};
		let mut events = transcript(kind, value, 6, true, false);
		events.truncate(2);
		events.push(
			json!({"type":"response.completed","response":terminal(vec![tool_item(kind,value)],false)}),
		);
		sequence(&mut events);
		let (_, actual, outcomes) = execute(
			&client,
			vec![tool("mask", "email")],
			wire(&events, "typed"),
			true,
		)
		.await;
		assert_eq!(outcomes, [GuardrailAction::Mask]);
		let events = output_events(&actual);
		assert_eq!(
			events.last().unwrap()["response"]["output"][0][field(kind)],
			if kind == "function_call" {
				r#"{"email":"<EMAIL_ADDRESS>"}"#
			} else {
				"<EMAIL_ADDRESS>"
			}
		);
		assert!(!String::from_utf8_lossy(&actual).contains("alice"));
	}
	let guard: ResponseGuard = serde_json::from_value(
		json!({"scope":["toolInput"],"regex":{"action":"mask","rules":[{"pattern":"abc"}]}}),
	)
	.unwrap();
	let source = wire(
		&transcript("custom_tool_call", "x abc y", 2, false, false),
		"typed",
	);
	let (expected, wanted, _) = native_oracle(
		std::slice::from_ref(&guard),
		terminal(vec![tool_item("custom_tool_call", "x abc y")], false),
	)
	.await;
	let (_, actual, outcomes) = execute(&client, vec![guard], source, true).await;
	assert_eq!(outcomes, wanted);
	all_copies(
		&actual,
		"custom_tool_call",
		expected["output"][0]["input"].as_str().unwrap(),
	);
}

pub(super) fn final_only(output: Vec<Value>) -> Vec<Value> {
	let mut initial = terminal(vec![], false);
	initial["status"] = json!("in_progress");
	vec![
		json!({"type":"response.created","sequence_number":1,"response":initial}),
		json!({"type":"response.completed","sequence_number":2,"response":terminal(output,false)}),
	]
}
pub(super) fn carrier(call_id: &str) -> Value {
	json!({"type":"reasoning","id":"signature0","status":"completed","summary":[],"encrypted_content":ToolCallSignatureCarrier::encode(call_id,"opaque-signature")})
}

#[tokio::test]
async fn buffered_responses_tools_interleaved_views_keep_guard_order_and_message_immutability() {
	let client = crate::test_helpers::policy_client();
	let function = tool_item("function_call", r#"{"value":"123456789@example.com"}"#);
	let mut immutable = item("output_text", "public");
	immutable["id"] = json!("message1");
	immutable["content"][0]["annotations"] = json!([{"type":"url_citation","start_index":0,"end_index":6,"url":"https://example.org","title":"public"}]);
	let mut custom = tool_item("custom_tool_call", "alice@example.net");
	custom["id"] = json!("custom2");
	custom["call_id"] = json!("custom-call2");
	let mut message = item("output_text", "123456789@example.org");
	message["id"] = json!("message3");
	let source = wire(
		&final_only(vec![function, immutable.clone(), custom, message]),
		"generic",
	);
	let mut first = tool("mask", "ssn");
	first.scope = vec![ContentScope::Messages, ContentScope::ToolInput];
	let mut second = tool("mask", "email");
	second.scope = vec![ContentScope::Messages, ContentScope::ToolInput];
	let (_, actual, outcomes) = execute(&client, vec![first, second], source, true).await;
	assert_eq!(outcomes, [GuardrailAction::Mask, GuardrailAction::Mask]);
	let events = output_events(&actual);
	let output = &events.last().unwrap()["response"]["output"];
	assert_eq!(output[0]["arguments"], r#"{"value":"<SSN>@example.com"}"#);
	assert_eq!(output[1], immutable);
	assert_eq!(output[2]["input"], "<EMAIL_ADDRESS>");
	assert_eq!(output[3]["content"][0]["text"], "<SSN>@example.org");
}

#[tokio::test]
async fn buffered_responses_tools_carriers_bind_across_arrival_orders_and_nonmatch_is_not_blanket_rejection()
 {
	let client = crate::test_helpers::policy_client();
	for carrier_first in [false, true] {
		for hit in [false, true] {
			for action in ["mask", "audit"] {
				let encoded = if hit {
					r#"{"email":"alice@example.com"}"#
				} else {
					r#"{"email":"public"}"#
				};
				let tool = tool_item("function_call", encoded);
				let signed = carrier("call0");
				let output = if carrier_first {
					vec![signed.clone(), tool.clone()]
				} else {
					vec![tool.clone(), signed.clone()]
				};
				let tool_index = usize::from(carrier_first);
				let carrier_index = 1 - tool_index;
				let mut events = final_only(output.clone());
				let terminal = events.pop().unwrap();
				for index in [0, 1] {
					let mut added = output[index].clone();
					added["status"] = json!("in_progress");
					events
						.push(json!({"type":"response.output_item.added","output_index":index,"item":added}));
					events.push(
						json!({"type":"response.output_item.done","output_index":index,"item":output[index]}),
					);
				}
				events.push(terminal);
				sequence(&mut events);
				let source = wire(&events, "typed");
				let (status, actual, outcomes) = execute(
					&client,
					vec![super::buffered_chat_tools_tests::tool(action, "email")],
					source.clone(),
					true,
				)
				.await;
				if hit && action == "mask" {
					assert_eq!(status, 451);
					assert_eq!(actual.as_ref(), b"native blocked");
					assert_eq!(outcomes, [GuardrailAction::Reject]);
				} else {
					assert_eq!(status, 200);
					assert_eq!(actual, source);
					assert_eq!(
						outcomes,
						[if hit {
							GuardrailAction::Audit
						} else {
							GuardrailAction::Allow
						}]
					);
					let released = output_events(&actual);
					assert_eq!(
						released.last().unwrap()["response"]["output"][carrier_index],
						signed
					);
				}
			}
		}
	}
	let mut mutable = tool_item("function_call", r#"{"email":"alice@example.com"}"#);
	mutable["id"] = json!("mutable1");
	mutable["call_id"] = json!("mutable-call1");
	let source = wire(
		&final_only(vec![
			carrier("call0"),
			tool_item("function_call", r#"{"email":"public"}"#),
			mutable,
		]),
		"typed",
	);
	let (_, actual, outcomes) = execute(&client, vec![tool("mask", "email")], source, true).await;
	assert_eq!(outcomes, [GuardrailAction::Mask]);
	let values = output_events(&actual);
	let output = &values.last().unwrap()["response"]["output"];
	assert_eq!(output[1]["arguments"], r#"{"email":"public"}"#);
	assert_eq!(output[2]["arguments"], r#"{"email":"<EMAIL_ADDRESS>"}"#);
}

#[tokio::test]
async fn buffered_responses_tools_signature_aliases_and_carrier_failures_cannot_become_unsigned() {
	let client = crate::test_helpers::policy_client();
	for kind in ["function_call", "custom_tool_call"] {
		for signature in ["signature", "thought_signature", "thoughtSignature"] {
			let value = if kind == "function_call" {
				r#"{"email":"alice@example.com"}"#
			} else {
				"alice@example.com"
			};
			let mut signed = tool_item(kind, value);
			signed[signature] = json!("opaque");
			let (status, actual, outcomes) = execute(
				&client,
				vec![tool("mask", "email")],
				wire(&final_only(vec![signed]), "typed"),
				true,
			)
			.await;
			assert_eq!(status, 451);
			assert_eq!(actual.as_ref(), b"native blocked");
			assert_eq!(outcomes, [GuardrailAction::Reject]);
		}
	}
	let normal = tool_item("function_call", r#"{"email":"alice@example.com"}"#);
	let mut malformed = carrier("call0");
	let mut encoded = malformed["encrypted_content"].as_str().unwrap().to_owned();
	encoded.pop();
	malformed["encrypted_content"] = json!(encoded);
	let mut other = carrier("call0");
	other["id"] = json!("excess-carrier");
	for output in [
		vec![normal.clone(), carrier("missing")],
		vec![normal.clone(), malformed],
		vec![normal.clone(), other, carrier("call0")],
	] {
		let log = GuardrailLog::default();
		let result = run(
			&client,
			vec![tool("mask", "email")],
			vec![wire(&final_only(output), "typed")],
			B,
			log.clone(),
			Arc::new(Mutex::new(vec![])),
		)
		.await;
		assert!(result.is_err());
		assert!(actions(&log).is_empty());
	}
}

#[tokio::test]
async fn buffered_responses_tools_message_remote_follows_tool_shrink_with_final_canonical_budget() {
	let client = crate::test_helpers::policy_client();
	let mock = MockServer::start().await;
	let replacement = "z".repeat(5000);
	Mock::given(method("POST"))
		.respond_with(ResponseTemplate::new(200).set_body_json(
			json!({"action":{"body":{"choices":[{"message":{"role":"assistant","content":replacement}}]}}}),
		))
		.expect(1)
		.mount(&mock)
		.await;
	let remote: ResponseGuard =
		serde_json::from_value(json!({"webhook":{"target":{"host":mock.address().to_string()}}}))
			.unwrap();
	let original_args =
		serde_json::to_string(&json!({"email":format!("a@b.{}","x".repeat(4000))})).unwrap();
	let original = terminal(
		vec![
			tool_item("function_call", &original_args),
			item("output_text", "short"),
		],
		false,
	);
	let mut stale = original.clone();
	stale["output"][1]["content"][0]["text"] = json!(replacement);
	assert!(serde_json::to_vec(&stale).unwrap().len() > 8192);
	stale["output"][0]["arguments"] = json!(r#"{"email":"<EMAIL_ADDRESS>"}"#);
	assert!(serde_json::to_vec(&stale).unwrap().len() < 8192);
	let source = wire(
		&final_only(original["output"].as_array().unwrap().clone()),
		"typed",
	);
	assert!(source.len() < 8192);
	let log = GuardrailLog::default();
	let seen = Arc::new(Mutex::new(vec![]));
	let response = run(
		&client,
		vec![tool("mask", "email"), remote],
		bytewise(&source),
		8192,
		log.clone(),
		seen.clone(),
	)
	.await
	.unwrap();
	let actual = response.into_body().collect().await.unwrap().to_bytes();
	let values = output_events(&actual);
	let output = &values.last().unwrap()["response"]["output"];
	assert_eq!(output[0]["arguments"], r#"{"email":"<EMAIL_ADDRESS>"}"#);
	assert_eq!(output[1]["content"][0]["text"], replacement);
	assert!(actual.len() <= 8192);
	assert_eq!(
		actions(&log),
		[GuardrailAction::Mask, GuardrailAction::Mask]
	);
	assert_eq!(
		*seen.lock().unwrap(),
		[vec![GuardrailAction::Mask, GuardrailAction::Mask]]
	);
	let requests = mock.received_requests().await.unwrap();
	let request: Value = serde_json::from_slice(&requests[0].body).unwrap();
	assert_eq!(request["body"]["choices"][0]["message"]["content"], "short");
	assert!(!String::from_utf8_lossy(&requests[0].body).contains("a@b."));
}

#[tokio::test]
async fn buffered_responses_tools_carrier_adjacency_chooses_actual_duplicate_call_id_target() {
	let client = crate::test_helpers::policy_client();
	let mut first = tool_item("function_call", r#"{"email":"alice@example.com"}"#);
	first["id"] = json!("first");
	let mut second = tool_item("function_call", r#"{"email":"public"}"#);
	second["id"] = json!("second");
	// Same call_id is allowed by the existing carrier convention. The adjacent
	// second call is immutable; the earlier independent call remains mutable.
	let source = wire(&final_only(vec![first, carrier("call0"), second]), "typed");
	let (_, actual, outcomes) = execute(&client, vec![tool("mask", "email")], source, true).await;
	assert_eq!(outcomes, [GuardrailAction::Mask]);
	let events = output_events(&actual);
	let output = &events.last().unwrap()["response"]["output"];
	assert_eq!(output[0]["arguments"], r#"{"email":"<EMAIL_ADDRESS>"}"#);
	assert_eq!(output[2]["arguments"], r#"{"email":"public"}"#);
}

#[tokio::test]
async fn buffered_responses_tools_wire_and_repeated_copy_budgets_are_distinct() {
	use crate::llm::policy::buffered_responses;
	let client = crate::test_helpers::policy_client();
	let source = wire(
		&transcript("function_call", r#"{"value":"safe"}"#, 5, false, false),
		"typed",
	);
	let log = GuardrailLog::default();
	let response = run(
		&client,
		vec![tool("audit", "email")],
		vec![source.clone()],
		source.len(),
		log.clone(),
		Arc::new(Mutex::new(vec![])),
	)
	.await
	.unwrap();
	assert_eq!(
		response.into_body().collect().await.unwrap().to_bytes(),
		source
	);
	assert_eq!(actions(&log), [GuardrailAction::Allow]);
	let log = GuardrailLog::default();
	assert!(
		run(
			&client,
			vec![tool("audit", "email")],
			vec![source.clone()],
			source.len() - 1,
			log.clone(),
			Arc::new(Mutex::new(vec![]))
		)
		.await
		.is_err()
	);
	assert!(actions(&log).is_empty());
	let mut input = super::buffered_messages_tests::input(vec![source]);
	let mut collected = buffered_responses::collect_with_tools(&mut input, 8192)
		.await
		.unwrap();
	let mut adapter = collected.guard_response();
	adapter.visit_text_mut(&mut |kind, text| {
		if kind.scope == ContentScope::ToolInput {
			*text = "x".repeat(3000)
		}
	});
	assert!(adapter.serialize().unwrap().len() < 8192);
	match collected.replay() {
		Ok(_) => panic!("every full snapshot replacement must be charged"),
		Err(error) => assert!(
			error
				.to_string()
				.contains("replacement copies exceed output budget"),
			"wrong limit: {error}"
		),
	}
	// The specific diagnostic proves the pre-copy charge branch, not an allocator/RSS measurement.
}

#[tokio::test]
async fn buffered_responses_tools_cancel_while_awaiting_terminal_drops_owner_without_outcomes() {
	use futures_util::StreamExt as _;

	use super::buffered_responses_tests::Owner;
	use crate::llm::policy::StreamingResponseGuardPlan;
	use crate::store::LLMResponsePolicies;
	let mut events = transcript(
		"function_call",
		r#"{"email":"alice@example.com"}"#,
		10,
		false,
		false,
	);
	events.pop();
	let (started, waiting) = tokio::sync::oneshot::channel();
	let stream =
		futures_util::stream::once(async move { Ok::<_, std::io::Error>(wire(&events, "typed")) })
			.chain(futures_util::stream::once(async move {
				let _ = started.send(());
				std::future::pending::<Result<Bytes, std::io::Error>>().await
			}));
	let log = GuardrailLog::default();
	let seen = Arc::new(Mutex::new(vec![]));
	let body = Body::new(crate::http::RawBody::from_stream(stream)).with_drop_guard(Owner {
		log: log.clone(),
		seen: seen.clone(),
	});
	let response = ::http::Response::builder()
		.header(::http::header::CONTENT_TYPE, "text/event-stream")
		.body(body)
		.unwrap();
	let provider = custom_provider(custom::ProviderFormat::Responses);
	let mut request = llm_request_with_tokens(Some(2));
	request.input_format = InputFormat::Responses;
	let mut pending = Box::pin(provider.process_streaming(
		crate::test_helpers::policy_client(),
		request,
		LLMResponsePolicies {
			prompt_guard: vec![tool("mask", "email")],
			streaming_prompt_guard: StreamingResponseGuardPlan::Buffered {
				deadline: tokio::time::Instant::now() + Duration::from_secs(5),
			},
			..Default::default()
		},
		None,
		LLMLogging {
			guardrails: log.clone(),
			..Default::default()
		},
		None,
		response,
	));
	tokio::time::timeout(Duration::from_secs(3),async {
        tokio::select!{ready=waiting=>ready.unwrap(),_=&mut pending=>panic!("tool done is not a terminal response")}
    }).await.unwrap();
	assert!(actions(&log).is_empty());
	assert!(seen.lock().unwrap().is_empty());
	drop(pending);
	assert_eq!(*seen.lock().unwrap(), [Vec::<GuardrailAction>::new()]);
	assert!(actions(&log).is_empty());
}
#[tokio::test]
async fn buffered_responses_tools_carrier_adjacency_skips_reasoning_discarded_by_request_parser() {
	let client = crate::test_helpers::policy_client();
	let mut safe = tool_item("function_call", r#"{"email":"public"}"#);
	safe["id"] = json!("safe-first");
	let mut sensitive = tool_item("function_call", r#"{"email":"alice@example.com"}"#);
	sensitive["id"] = json!("sensitive-last");
	let empty = json!({"type":"reasoning","id":"empty-reasoning","status":"completed","summary":[]});
	let output = vec![safe, carrier("call0"), empty, sensitive];
	for repeated_progress in [false, true] {
		let mut values = final_only(output.clone());
		if repeated_progress {
			let mut progress = terminal(output.clone(), false);
			progress["status"] = json!("in_progress");
			values.insert(
				1,
				json!({"type":"response.in_progress","response":progress}),
			);
			sequence(&mut values);
		}
		let (status, actual, outcomes) = execute(
			&client,
			vec![tool("mask", "email")],
			wire(&values, "typed"),
			true,
		)
		.await;
		assert_eq!(status, 451);
		assert_eq!(actual.as_ref(), b"native blocked");
		assert_eq!(outcomes, [GuardrailAction::Reject]);
	}
}

fn replayed_function_signatures(output: &[Value]) -> Vec<Option<String>> {
	let request: agent_llm::types::responses::Request =
		serde_json::from_value(json!({"model":"gemini-test","input":output})).unwrap();
	let (bytes, _) =
		agent_llm::conversion::generate_content::from_responses::translate(&request).unwrap();
	let value: Value = serde_json::from_slice(&bytes).unwrap();
	value["contents"]
		.as_array()
		.unwrap()
		.iter()
		.flat_map(|content| content["parts"].as_array().unwrap())
		.filter(|part| part.get("functionCall").is_some())
		.map(|part| part["thoughtSignature"].as_str().map(str::to_owned))
		.collect()
}

#[tokio::test]
async fn buffered_responses_tools_nested_carriers_follow_actual_expanded_replay_adjacency_and_fifo()
{
	use agent_llm::conversion::ReasoningCarrier;
	let client = crate::test_helpers::policy_client();
	for shape in 0..4 {
		let signed = || ReasoningCarrier::Thinking {
			thinking: String::new(),
			signature: ToolCallSignatureCarrier::encode("call0", "nested-signature"),
		};
		let redacted = || ReasoningCarrier::RedactedThinking {
			data: "opaque-redacted".to_owned(),
		};
		let blocks = match shape {
			0 | 3 => vec![signed(), redacted()],
			1 => vec![redacted(), signed()],
			_ => vec![
				signed(),
				ReasoningCarrier::Thinking {
					thinking: String::new(),
					signature: ToolCallSignatureCarrier::encode("call0", "adjacent-signature"),
				},
			],
		};
		let nested = json!({"type":"reasoning","id":"nested-carrier","status":"completed","summary":[],"encrypted_content":serde_json::to_string(&blocks).unwrap()});
		let mut first = tool_item("function_call", r#"{"email":"public"}"#);
		first["id"] = json!("first-call");
		if shape == 3 {
			// A direct guard signature does not change the request parser's unsigned-call queue.
			first["thought_signature"] = json!("direct-guard-signature");
		}
		let mut second = tool_item("function_call", r#"{"email":"alice@example.com"}"#);
		second["id"] = json!("second-call");
		let output = vec![first, nested.clone(), second];
		let expected = match shape {
			0 | 3 => vec![Some("nested-signature".to_owned()), None],
			1 => vec![None, Some("nested-signature".to_owned())],
			_ => vec![
				Some("nested-signature".to_owned()),
				Some("adjacent-signature".to_owned()),
			],
		};
		// This invokes the actual Responses request reader and Gemini renderer;
		// the expected targets above are independently fixed, not ledger-derived.
		assert_eq!(replayed_function_signatures(&output), expected);
		let (status, actual, outcomes) = execute(
			&client,
			vec![tool("mask", "email")],
			wire(&final_only(output), "typed"),
			true,
		)
		.await;
		if shape == 0 || shape == 3 {
			assert_eq!(status, 200);
			assert_eq!(outcomes, [GuardrailAction::Mask]);
			let events = output_events(&actual);
			let output = &events.last().unwrap()["response"]["output"];
			assert_eq!(output[1], nested);
			assert_eq!(output[2]["arguments"], r#"{"email":"<EMAIL_ADDRESS>"}"#);
		} else {
			assert_eq!(status, 451);
			assert_eq!(actual.as_ref(), b"native blocked");
			assert_eq!(outcomes, [GuardrailAction::Reject]);
		}
	}
}

#[tokio::test]
async fn buffered_responses_tools_true_eof_after_trailers_is_required_before_guard_outcome() {
	use futures_util::StreamExt as _;

	use super::buffered_responses_tests::Owner;
	use crate::llm::policy::StreamingResponseGuardPlan;
	use crate::store::LLMResponsePolicies;
	let client = crate::test_helpers::policy_client();
	for tail in ["eof", "data", "error"] {
		let source = wire(
			&transcript(
				"function_call",
				r#"{"email":"alice@example.com"}"#,
				5,
				false,
				false,
			),
			"typed",
		);
		let mut trailers = HeaderMap::new();
		trailers.insert(
			"x-native-tool-end",
			::http::HeaderValue::from_static("true"),
		);
		let (release, waiting) = tokio::sync::oneshot::channel();
		let frames = futures_util::stream::iter([
			Ok(http_body::Frame::data(source)),
			Ok(http_body::Frame::trailers(trailers.clone())),
		])
		.chain(
			futures_util::stream::once(async move {
				waiting.await.unwrap();
				match tail {
					"eof" => None,
					"data" => Some(Ok(http_body::Frame::data(Bytes::from_static(
						b": late wire\n\n",
					)))),
					_ => Some(Err(crate::http::Error::new(std::io::Error::other(
						"late tool source error",
					)))),
				}
			})
			.filter_map(futures_util::future::ready),
		);
		let log = GuardrailLog::default();
		let seen = Arc::new(Mutex::new(vec![]));
		let body = Body::new(crate::http::RawBody::new(http_body_util::StreamBody::new(
			frames,
		)))
		.with_drop_guard(Owner {
			log: log.clone(),
			seen: seen.clone(),
		});
		let response = ::http::Response::builder()
			.header(::http::header::CONTENT_TYPE, "text/event-stream")
			.body(body)
			.unwrap();
		let provider = custom_provider(custom::ProviderFormat::Responses);
		let mut request = llm_request_with_tokens(Some(2));
		request.input_format = InputFormat::Responses;
		let mut pending = Box::pin(provider.process_streaming(
			client.clone(),
			request,
			LLMResponsePolicies {
				prompt_guard: vec![tool("mask", "email")],
				streaming_prompt_guard: StreamingResponseGuardPlan::Buffered {
					deadline: tokio::time::Instant::now() + Duration::from_secs(5),
				},
				..Default::default()
			},
			None,
			LLMLogging {
				guardrails: log.clone(),
				..Default::default()
			},
			None,
			response,
		));
		assert!(
			tokio::time::timeout(Duration::from_millis(25), &mut pending)
				.await
				.is_err()
		);
		assert!(actions(&log).is_empty());
		assert!(seen.lock().unwrap().is_empty());
		release.send(()).unwrap();
		let result = pending.await;
		if tail == "eof" {
			let response = result.unwrap();
			let collected = response.into_body().collect().await.unwrap();
			assert_eq!(collected.trailers(), Some(&trailers));
			all_copies(
				&collected.to_bytes(),
				"function_call",
				r#"{"email":"<EMAIL_ADDRESS>"}"#,
			);
			assert_eq!(actions(&log), [GuardrailAction::Mask]);
		} else {
			assert!(result.is_err());
			assert!(actions(&log).is_empty());
		}
		assert_eq!(
			seen.lock().unwrap().as_slice(),
			std::slice::from_ref(&actions(&log))
		);
	}
}
