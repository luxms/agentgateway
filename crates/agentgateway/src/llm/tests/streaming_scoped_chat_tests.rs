//! Shared configured guard order spans message channels and decoded tool leaves.
use std::sync::{Arc, Mutex};

use agent_llm::ContentScope;
use futures_util::StreamExt;
use tokio::sync::oneshot;

use super::buffered_chat_tools_tests::{
	B, arguments, call, canonical, choice, event, oracle, parsed, transcript, wire,
};
use super::buffered_messages_tests::{bytewise, input};
use super::buffered_responses_tests::{actions, rule};
use super::streaming_chat_tools_tests::{
	Errors, content, inspection_error, output, raw, read_until, rejected, run, tail,
};
use super::*;
use crate::llm::policy::ResponseGuard;
use crate::telemetry::log::GuardrailLog;
use crate::telemetry::metrics::GuardrailAction;

fn scoped(action: &str, builtin: &str, messages: bool, tools: bool) -> ResponseGuard {
	let mut guard = rule(action, builtin);
	guard.scope = vec![];
	if messages {
		guard.scope.push(ContentScope::Messages);
	}
	if tools {
		guard.scope.push(ContentScope::ToolInput);
	}
	guard
}
fn message(index: u32, text: &str, finish: bool) -> Value {
	event(vec![
		json!({"index":index,"delta":{"role":"assistant","content":text},"finish_reason":if finish{json!("stop")}else{Value::Null}}),
	])
}
fn together(message: &str, tree: &Value, cut: usize) -> Vec<Value> {
	let encoded = serde_json::to_string(tree).unwrap();
	let mut values = transcript(&encoded, cut.min(encoded.len()));
	values[0]["choices"][0]["delta"]["content"] = json!(message);
	values
}

#[tokio::test]
async fn streaming_scoped_chat_both_scopes_all_detectors_actions_match_authored_complete_oracle() {
	let client = crate::test_helpers::policy_client();
	for (builtin, secret) in [
		("email", "alice@example.com"),
		("ssn", "123-45-6789"),
		("caSin", "123-456-789"),
		("creditCard", "4111-1111-1111-1111"),
		("phoneNumber", "212-555-0100"),
	] {
		let tree = json!({"value":secret});
		for action in ["mask", "reject", "audit"] {
			let guards = vec![scoped(action, builtin, true, true)];
			let (expected, wanted, reject) = oracle(&guards, canonical(tree.clone(), Some(secret))).await;
			for cut in [0, 6, serde_json::to_string(&tree).unwrap().len()] {
				let values = together(secret, &tree, cut);
				let source = wire(&values);
				let (actual, outcomes) = output(&client, guards.clone(), bytewise(&source), B).await;
				assert_eq!(outcomes, wanted, "{builtin}/{action}/{cut}");
				if reject.is_some() {
					assert_eq!(rejected(&actual)["message"], "native blocked");
					assert!(arguments(&actual).is_empty());
					assert_eq!(content(&actual), "");
				} else {
					assert_eq!(
						content(&actual),
						expected["choices"][0]["message"]["content"]
							.as_str()
							.unwrap()
					);
					assert_eq!(
						serde_json::from_str::<Value>(&arguments(&actual)[&(0, 0)]).unwrap(),
						expected["choices"][0]["message"]["tool_calls"][0]["function"]["arguments"]
					);
					if action == "audit" {
						assert_eq!(actual, source);
					}
				}
			}
		}
	}
}

#[tokio::test]
async fn streaming_scoped_chat_filtering_preserves_guard_holes_rules_duplicates_and_buffered_order()
{
	let client = crate::test_helpers::policy_client();
	let tree = json!({"value":"123456789@example.com"});
	let message = "123456789@example.net";
	let values = together(message, &tree, 12);
	let source = wire(&values);
	let duplicate:ResponseGuard=serde_json::from_value(json!({"scope":["messages","toolInput","messages"],"regex":{"action":"mask","rules":[{"builtin":"ssn"},{"builtin":"ssn"},{"builtin":"email"}]}})).unwrap();
	for guards in [
		vec![
			scoped("mask", "ssn", true, false),
			scoped("mask", "email", false, true),
			scoped("audit", "email", true, false),
		],
		vec![
			scoped("audit", "email", true, true),
			scoped("mask", "email", false, true),
			scoped("mask", "ssn", true, false),
		],
		vec![
			scoped("mask", "email", true, false),
			scoped("reject", "ssn", false, true),
			scoped("reject", "email", true, false),
		],
		vec![duplicate, scoped("audit", "email", true, true)],
	] {
		let (expected, wanted, reject) = oracle(&guards, canonical(tree.clone(), Some(message))).await;
		let (actual, outcomes) = output(&client, guards.clone(), bytewise(&source), B).await;
		assert_eq!(outcomes, wanted);
		let buffered = super::buffered_chat_tools_tests::run(
			&client,
			guards,
			input(vec![source.clone()]),
			B,
			GuardrailLog::default(),
			Arc::new(Mutex::new(vec![])),
		)
		.await
		.unwrap();
		if reject.is_some() {
			rejected(&actual);
			assert_eq!(buffered.status(), 451);
		} else {
			let reference = buffered.into_body().collect().await.unwrap().to_bytes();
			assert_eq!(arguments(&actual), arguments(&reference));
			assert_eq!(content(&actual), content(&reference));
			assert_eq!(
				content(&actual),
				expected["choices"][0]["message"]["content"]
					.as_str()
					.unwrap()
			);
		}
	}
}

#[tokio::test]
async fn streaming_scoped_chat_out_of_scope_fields_do_not_trigger_other_guard() {
	let client = crate::test_helpers::policy_client();
	for (message, tree, guards) in [
		(
			"alice@example.com",
			json!({"value":"123-45-6789"}),
			vec![
				scoped("mask", "ssn", true, false),
				scoped("mask", "email", false, true),
			],
		),
		(
			"123-45-6789",
			json!({"value":"alice@example.com"}),
			vec![
				scoped("mask", "email", true, false),
				scoped("mask", "ssn", false, true),
			],
		),
	] {
		let source = wire(&together(message, &tree, 4));
		let (actual, outcomes) = output(&client, guards, bytewise(&source), B).await;
		assert_eq!(actual, source);
		assert_eq!(outcomes, [GuardrailAction::Allow, GuardrailAction::Allow]);
	}
}

#[tokio::test]
async fn streaming_scoped_chat_cutoff_can_empty_either_scope_without_changing_rejection_priority() {
	let client = crate::test_helpers::policy_client();
	for earlier_tool in [false, true] {
		for earlier_hit in [false, true] {
			let first_text = if earlier_hit {
				"123-45-6789>"
			} else {
				"safe prose>"
			};
			let values = if earlier_tool {
				vec![
					message(0, "alice@example.com>", false),
					message(0, &"more harmless text ".repeat(50), false),
					event(vec![choice(
						1,
						vec![call(
							0,
							&serde_json::to_string(&json!({"value":first_text})).unwrap(),
							true,
						)],
						true,
					)]),
					message(0, "finished", true),
				]
			} else {
				vec![
					event(vec![choice(
						0,
						vec![call(
							0,
							&serde_json::to_string(
								&json!({"a":"alice@example.com","z":"more harmless text ".repeat(50)}),
							)
							.unwrap(),
							true,
						)],
						true,
					)]),
					message(1, first_text, true),
				]
			};
			let mut earlier = scoped("reject", "ssn", !earlier_tool, earlier_tool);
			earlier.rejection.body = Bytes::from_static(b"earlier configured guard");
			let mut later = scoped("reject", "email", earlier_tool, !earlier_tool);
			later.rejection.body = Bytes::from_static(b"later configured guard");
			let (actual, outcomes) =
				output(&client, vec![earlier, later], bytewise(&wire(&values)), B).await;
			assert_eq!(
				rejected(&actual)["message"],
				if earlier_hit {
					"earlier configured guard"
				} else {
					"later configured guard"
				}
			);
			assert_eq!(
				outcomes,
				if earlier_hit {
					vec![GuardrailAction::Reject]
				} else {
					vec![GuardrailAction::Allow, GuardrailAction::Reject]
				}
			);
			assert!(arguments(&actual).is_empty());
			assert!(!String::from_utf8_lossy(&actual).contains("alice"));
		}
	}
}

#[tokio::test]
async fn streaming_scoped_chat_reasoning_restriction_depends_on_message_mask_not_tool_mask() {
	let client = crate::test_helpers::policy_client();
	for field in ["reasoning", "reasoning_content"] {
		for action in ["audit", "reject"] {
			for hit in [false, true] {
				let mut values = transcript(r#"{"email":"alice@example.com"}"#, 8);
				values[0]["choices"][0]["delta"][field] =
					json!(if hit { "123-45-6789" } else { "safe thought" });
				let (actual, outcomes) = output(
					&client,
					vec![
						scoped(action, "ssn", true, false),
						scoped("mask", "email", false, true),
					],
					bytewise(&wire(&values)),
					B,
				)
				.await;
				if action == "reject" && hit {
					rejected(&actual);
					assert_eq!(outcomes, [GuardrailAction::Reject]);
				} else {
					assert_eq!(
						serde_json::from_str::<Value>(&arguments(&actual)[&(0, 0)]).unwrap(),
						json!({"email":"<EMAIL_ADDRESS>"})
					);
					assert_eq!(
						outcomes,
						[
							if hit {
								GuardrailAction::Audit
							} else {
								GuardrailAction::Allow
							},
							GuardrailAction::Mask
						]
					);
					let reasoning: String = parsed(&actual)
						.iter()
						.filter_map(|v| v["choices"][0]["delta"][field].as_str())
						.collect();
					assert_eq!(reasoning, if hit { "123-45-6789" } else { "safe thought" });
				}
			}
		}
	}
	let mut values = transcript(r#"{"email":"alice@example.com"}"#, 8);
	values[0]["choices"][0]["delta"]["reasoning_content"] = json!("nonempty reasoning");
	let (actual, outcomes) = output(
		&client,
		vec![
			scoped("mask", "ssn", true, false),
			scoped("mask", "email", false, true),
		],
		vec![wire(&values)],
		B,
	)
	.await;
	inspection_error(&actual);
	assert!(outcomes.is_empty());
}

#[tokio::test]
async fn streaming_scoped_chat_same_event_message_and_tool_dependencies_hold_all_mutations() {
	let client = crate::test_helpers::policy_client();
	for invalid in [false, true] {
		let first = event(vec![choice(
			0,
			vec![call(0, r#"{"email":"bob@"#, true)],
			false,
		)]);
		let mut first = first;
		first["choices"][0]["delta"]["content"] = json!("alice@example.com>");
		let last = event(vec![choice(
			0,
			vec![call(
				0,
				if invalid {
					"unfinished"
				} else {
					r#"example.net"}"#
				},
				false,
			)],
			true,
		)]);
		let (release, wait) = oneshot::channel();
		let stream = futures_util::stream::iter([Ok::<_, std::io::Error>(raw(&[first]))]).chain(
			futures_util::stream::once(async move {
				wait.await.unwrap();
				Ok(Bytes::from(
					[tail(&[last]), Bytes::from_static(b"data: [DONE]\n\n")].concat(),
				))
			}),
		);
		let log = GuardrailLog::default();
		let seen = Arc::new(Mutex::new(vec![]));
		let response = run(
			&client,
			vec![scoped("mask", "email", true, true)],
			crate::http::RawBody::from_stream(stream),
			B,
			log.clone(),
			seen.clone(),
		)
		.await;
		let errors = response.extensions().get::<Errors>().unwrap().clone();
		let mut body = response.into_body();
		let mut bytes = vec![];
		assert!(
			tokio::time::timeout(Duration::from_millis(25), async {
				while let Some(frame) = body.frame().await {
					bytes.extend_from_slice(&frame.unwrap().into_data().unwrap());
				}
			})
			.await
			.is_err()
		);
		assert_eq!(content(&Bytes::copy_from_slice(&bytes)), "");
		assert!(arguments(&Bytes::copy_from_slice(&bytes)).is_empty());
		release.send(()).unwrap();
		bytes.extend_from_slice(&body.collect().await.unwrap().to_bytes());
		let actual = Bytes::from(bytes);
		if invalid {
			inspection_error(&actual);
			assert!(actions(&log).is_empty());
			assert_eq!(*errors.0.lock().unwrap(), ["error", "error_frame", "drop"]);
		} else {
			assert_eq!(content(&actual), "<EMAIL_ADDRESS>>");
			assert_eq!(
				serde_json::from_str::<Value>(&arguments(&actual)[&(0, 0)]).unwrap(),
				json!({"email":"<EMAIL_ADDRESS>"})
			);
			assert_eq!(actions(&log), [GuardrailAction::Mask]);
		}
		assert_eq!(
			seen.lock().unwrap().as_slice(),
			std::slice::from_ref(&actions(&log))
		);
	}
}

#[tokio::test]
async fn streaming_scoped_chat_message_mask_then_late_signed_tool_can_override_later_rejection() {
	let client = crate::test_helpers::policy_client();
	let before = vec![
		message(0, "123-45-6789>", true),
		message(1, "alice@example.com>", true),
	];
	let mut signed = call(0, r#"{"value":"123-45-6789"}"#, true);
	signed["extra_content"] = json!({"google":{"thought_signature":"opaque"}});
	let after = vec![event(vec![choice(2, vec![signed], true)])];
	let (release, wait) = oneshot::channel();
	let source = futures_util::stream::iter([Ok::<_, std::io::Error>(raw(&before))]).chain(
		futures_util::stream::once(async move {
			wait.await.unwrap();
			Ok(Bytes::from(
				[tail(&after), Bytes::from_static(b"data: [DONE]\n\n")].concat(),
			))
		}),
	);
	let mut first = scoped("mask", "ssn", true, true);
	first.rejection.body = Bytes::from_static(b"earlier signed tool wins");
	let log = GuardrailLog::default();
	let seen = Arc::new(Mutex::new(vec![]));
	let response = run(
		&client,
		vec![first, scoped("reject", "email", true, false)],
		crate::http::RawBody::from_stream(source),
		B,
		log.clone(),
		seen.clone(),
	)
	.await;
	let mut body = response.into_body();
	let mut bytes = vec![];
	read_until(&mut body, &mut bytes, "<SSN>").await;
	assert!(
		tokio::time::timeout(Duration::from_millis(25), async {
			while let Some(frame) = body.frame().await {
				bytes.extend_from_slice(&frame.unwrap().into_data().unwrap());
			}
		})
		.await
		.is_err()
	);
	assert!(
		parsed(&Bytes::copy_from_slice(&bytes))
			.iter()
			.all(|v| v.get("error").is_none())
	);
	assert!(actions(&log).is_empty());
	release.send(()).unwrap();
	bytes.extend_from_slice(&body.collect().await.unwrap().to_bytes());
	let actual = Bytes::from(bytes);
	assert_eq!(rejected(&actual)["message"], "earlier signed tool wins");
	assert_eq!(actions(&log), [GuardrailAction::Reject]);
	assert_eq!(*seen.lock().unwrap(), [vec![GuardrailAction::Reject]]);
	assert!(!String::from_utf8_lossy(&actual).contains("123-45-6789"));
	assert!(arguments(&actual).is_empty());
}

#[tokio::test]
async fn streaming_scoped_chat_cancellation_only_keeps_prepared_reachable_scope_outcomes() {
	let client = crate::test_helpers::policy_client();
	for earlier_audit in [false, true] {
		let guards = vec![
			scoped(
				if earlier_audit { "audit" } else { "reject" },
				"ssn",
				false,
				true,
			),
			scoped("mask", "email", true, false),
		];
		let source = futures_util::stream::iter([Ok::<_, std::io::Error>(raw(&[message(
			0,
			"alice@example.com>",
			false,
		)]))])
		.chain(futures_util::stream::pending());
		let log = GuardrailLog::default();
		let seen = Arc::new(Mutex::new(vec![]));
		let response = run(
			&client,
			guards,
			crate::http::RawBody::from_stream(source),
			B,
			log.clone(),
			seen.clone(),
		)
		.await;
		let mut body = response.into_body();
		let mut bytes = vec![];
		read_until(&mut body, &mut bytes, "<EMAIL_ADDRESS>").await;
		assert!(actions(&log).is_empty());
		drop(body);
		let expected = if earlier_audit {
			vec![GuardrailAction::Mask]
		} else {
			vec![]
		};
		assert_eq!(actions(&log), expected);
		assert_eq!(
			seen.lock().unwrap().as_slice(),
			std::slice::from_ref(&expected)
		);
	}
}

#[tokio::test]
async fn streaming_scoped_chat_overlay_budget_uses_both_final_projections() {
	let client = crate::test_helpers::policy_client();
	let limit = 2048;
	let message_text = format!("a@b.{}>", "x".repeat(1300));
	let tree = json!({"email":"bob@example.com", "safe":"z".repeat(900)});
	let values = together(&message_text, &tree, 10);
	assert!(
		values
			.iter()
			.all(|value| serde_json::to_vec(value).unwrap().len() < limit)
	);
	let sanitized =
		serde_json::to_string(&json!({"email":"<EMAIL_ADDRESS>","safe":"z".repeat(900)})).unwrap();
	let mut stale = values[0].clone();
	stale["choices"][0]["delta"]["tool_calls"][0]["function"]["arguments"] = json!(sanitized);
	assert!(serde_json::to_vec(&stale).unwrap().len() > limit);
	stale["choices"][0]["delta"]["content"] = json!("<EMAIL_ADDRESS>>");
	assert!(serde_json::to_vec(&stale).unwrap().len() < limit);
	let (actual, outcomes) = output(
		&client,
		vec![scoped("mask", "email", true, true)],
		bytewise(&wire(&values)),
		limit,
	)
	.await;
	assert_eq!(outcomes, [GuardrailAction::Mask]);
	assert_eq!(content(&actual), "<EMAIL_ADDRESS>>");
	assert_eq!(arguments(&actual)[&(0, 0)], sanitized);
	assert!(
		parsed(&actual)
			.iter()
			.all(|value| serde_json::to_vec(value).unwrap().len() <= limit)
	);
}

#[tokio::test]
async fn streaming_scoped_chat_choice_finish_retires_message_tail_before_tool_leaf_work() {
	let client = crate::test_helpers::policy_client();
	let text = "x".repeat(600);
	let tree = json!({"value":"y".repeat(500)});
	let values = together(&text, &tree, 1);
	let source = wire(&values);
	// The closed message's output remains owned by its event, but its unresolved
	// Email scanner no longer competes with the following decoded leaf scanner.
	for chunks in [vec![source.clone()], bytewise(&source)] {
		let (actual, outcomes) = output(
			&client,
			vec![scoped("mask", "email", true, true)],
			chunks,
			2048,
		)
		.await;
		assert_eq!(actual, source);
		assert_eq!(outcomes, [GuardrailAction::Allow]);
	}
}

#[tokio::test]
async fn streaming_scoped_chat_shared_events_preserve_sparse_calls_and_opposite_choice_finish() {
	let client = crate::test_helpers::policy_client();
	let a = json!({"email":"alice@example.com","ssn":"123-45-6789"});
	let b = json!({"value":"123-45-6789"});
	let c = json!({"ssn":"123-45-6789","numeric":99});
	let guards = vec![
		scoped("mask", "email", true, false),
		scoped("mask", "ssn", false, true),
		scoped("audit", "email", true, true),
	];
	let mut reference = canonical(a.clone(), None);
	reference["choices"] = json!([
			{"index":7,"finish_reason":"tool_calls","message":{"role":"assistant","content":"message@example.com>","tool_calls":[
					{"id":"call-4","type":"function","function":{"name":"lookup_4","arguments":a}},
					{"id":"call-1","type":"function","function":{"name":"lookup_1","arguments":b}}
			]}},
			{"index":2,"finish_reason":"tool_calls","message":{"role":"assistant","content":"123-45-6789>","tool_calls":[
					{"id":"call-9","type":"function","function":{"name":"lookup_9","arguments":c}}
			]}}
	]);
	let (expected, wanted, rejection) = oracle(&guards, reference).await;
	assert!(rejection.is_none());
	assert_eq!(
		wanted,
		[
			GuardrailAction::Mask,
			GuardrailAction::Mask,
			GuardrailAction::Audit
		]
	);
	let encoded = [
		serde_json::to_string(&a).unwrap(),
		serde_json::to_string(&b).unwrap(),
		serde_json::to_string(&c).unwrap(),
	];
	for split in [0, 8, usize::MAX] {
		let cuts = encoded.each_ref().map(|value| split.min(value.len()));
		let mut first = event(vec![
			choice(
				7,
				vec![
					call(4, &encoded[0][..cuts[0]], true),
					call(1, &encoded[1][..cuts[1]], true),
				],
				false,
			),
			choice(2, vec![call(9, &encoded[2][..cuts[2]], true)], false),
		]);
		first["choices"][0]["delta"]["content"] = json!("message@example.com>");
		first["choices"][1]["delta"]["content"] = json!("123-45-6789>");
		let events = vec![
			first,
			event(vec![choice(
				2,
				vec![call(9, &encoded[2][cuts[2]..], false)],
				true,
			)]),
			event(vec![choice(
				7,
				vec![
					call(1, &encoded[1][cuts[1]..], false),
					call(4, &encoded[0][cuts[0]..], false),
				],
				true,
			)]),
		];
		let source = wire(&events);
		for chunks in [vec![source.clone()], bytewise(&source)] {
			let (actual, outcomes) = output(&client, guards.clone(), chunks, B).await;
			assert_eq!(outcomes, wanted);
			let result = arguments(&actual);
			assert_eq!(result.len(), 3);
			for (key, choice_position, call_position) in [((7, 4), 0, 0), ((7, 1), 0, 1), ((2, 9), 1, 0)]
			{
				assert_eq!(
					serde_json::from_str::<Value>(&result[&key]).unwrap(),
					expected["choices"][choice_position]["message"]["tool_calls"][call_position]["function"]
						["arguments"]
				);
			}
			assert_eq!(content(&actual), "<EMAIL_ADDRESS>>123-45-6789>");
			let events = parsed(&actual);
			let finishes: Vec<_> = events
				.iter()
				.flat_map(|event| event["choices"].as_array().into_iter().flatten())
				.filter(|choice| choice["finish_reason"].as_str().is_some())
				.map(|choice| choice["index"].as_u64().unwrap())
				.collect();
			assert_eq!(finishes, [2, 7]);
		}
	}
}

#[tokio::test]
async fn streaming_scoped_chat_tool_only_five_rules_keep_existing_small_budget_cell() {
	let client = crate::test_helpers::policy_client();
	let guard:ResponseGuard=serde_json::from_value(json!({"scope":["toolInput"],"regex":{"action":"mask","rules":[{"builtin":"email"},{"builtin":"ssn"},{"builtin":"caSin"},{"builtin":"creditCard"},{"builtin":"phoneNumber"}]}})).unwrap();
	let values = together("uninspected@example.com", &json!({"value":"safe!"}), 5);
	let source = wire(&values);
	assert!(
		values
			.iter()
			.all(|value| serde_json::to_vec(value).unwrap().len() < 1024)
	);
	for chunks in [vec![source.clone()], bytewise(&source)] {
		let (actual, outcomes) = output(&client, vec![guard.clone()], chunks, 1024).await;
		assert_eq!(actual, source);
		assert_eq!(outcomes, [GuardrailAction::Allow]);
	}
}
