//! Incremental native tools retain the Buffered semantic/copy reference.
use std::sync::{Arc, Mutex};

use agent_llm::ContentScope;
use futures_util::StreamExt;
use tokio::sync::oneshot;

use super::buffered_chat_tools_tests::{canonical as leaf_canonical, oracle as leaf_oracle, tool};
use super::buffered_messages_tests::{bytewise, input};
use super::buffered_responses_tests::{
	B, actions, item, oracle as native_oracle, output_events, rule, run as buffered, terminal, wire,
};
use super::buffered_responses_tools_tests::{
	all_copies, carrier, final_only, sequence, tool_item, transcript,
};
use super::incremental_responses_tests::{
	ErrorEvents, assert_error, gated, run_with_mode, tail_wire,
};
use super::*;
use crate::llm::policy::{ResponseGuard, StreamingResponseGuardPlan, VerifiedBuiltinSequence};
use crate::telemetry::log::GuardrailLog;
use crate::telemetry::metrics::GuardrailAction;

async fn run(
	client: &crate::proxy::httpproxy::PolicyClient,
	guards: Vec<ResponseGuard>,
	source: crate::http::RawBody,
	limit: usize,
	log: GuardrailLog,
	seen: Arc<Mutex<Vec<Vec<GuardrailAction>>>>,
) -> Response {
	let capability = VerifiedBuiltinSequence::from_tool_guards(&guards).unwrap();
	run_with_mode(
		client,
		guards,
		source,
		limit,
		log,
		seen,
		(
			StreamingResponseGuardPlan::VerifiedResponsesBuiltinSequence(capability),
			InputFormat::Responses,
		),
	)
	.await
	.unwrap()
}
async fn output(
	client: &crate::proxy::httpproxy::PolicyClient,
	guards: Vec<ResponseGuard>,
	parts: Vec<Bytes>,
	limit: usize,
) -> (Bytes, Vec<GuardrailAction>) {
	let log = GuardrailLog::default();
	let seen = Arc::new(Mutex::new(vec![]));
	let response = run(
		client,
		guards,
		input(parts),
		limit,
		log.clone(),
		seen.clone(),
	)
	.await;
	assert_eq!(response.status(), 200);
	let errors = response.extensions().get::<ErrorEvents>().unwrap().clone();
	let bytes = response
		.into_body()
		.collect()
		.await
		.expect("native failure is an SSE event and clean EOF")
		.to_bytes();
	let error = output_events(&bytes)
		.iter()
		.any(|event| event["code"] == "response_inspection_failed");
	assert_eq!(
		*errors.0.lock().unwrap(),
		if error {
			vec!["error", "error_frame", "drop"]
		} else {
			vec!["drop"]
		}
	);
	let outcomes = actions(&log);
	assert_eq!(
		seen.lock().unwrap().as_slice(),
		std::slice::from_ref(&outcomes)
	);
	(bytes, outcomes)
}
fn rejection(bytes: &Bytes) -> Value {
	assert_error(bytes);
	let values = output_events(bytes);
	let errors: Vec<_> = values
		.iter()
		.filter(|event| event["type"] == "error")
		.collect();
	assert_eq!(errors.len(), 1);
	assert_eq!(errors[0]["code"], "guardrail_intervention");
	errors[0].clone()
}
fn tool_text(bytes: &Bytes) -> String {
	let mut text = String::new();
	for event in output_events(bytes) {
		if event["type"] == "response.output_item.added" {
			for field in ["arguments", "input"] {
				if let Some(value) = event["item"][field].as_str() {
					text.push_str(value);
				}
			}
		} else if matches!(
			event["type"].as_str(),
			Some("response.function_call_arguments.delta" | "response.custom_tool_call_input.delta")
		) {
			text.push_str(event["delta"].as_str().unwrap());
		}
	}
	text
}

#[tokio::test]
async fn streaming_responses_tools_all_detectors_actions_match_leaf_and_buffered_oracles() {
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
				let (expected, wanted, reject) = if kind == "function_call" {
					let (expected, wanted, reject) = leaf_oracle(&guards, leaf_canonical(tree, None)).await;
					(
						serde_json::to_string(
							&expected["choices"][0]["message"]["tool_calls"][0]["function"]["arguments"],
						)
						.unwrap(),
						wanted,
						reject,
					)
				} else {
					let (expected, wanted, reject) =
						native_oracle(&guards, terminal(vec![tool_item(kind, &encoded)], false)).await;
					(
						expected["output"][0]["input"].as_str().unwrap().to_owned(),
						wanted,
						reject,
					)
				};
				for cut in [0, encoded.len() / 2, encoded.len()] {
					let source = wire(&transcript(kind, &encoded, cut, true, false), "typed");
					let (actual, outcomes) = output(&client, guards.clone(), bytewise(&source), B).await;
					assert_eq!(outcomes, wanted, "{kind}/{builtin}/{action}/{cut}");
					if reject.is_some() {
						assert_eq!(rejection(&actual)["message"], "native blocked");
						assert!(tool_text(&actual).is_empty());
					} else {
						all_copies(&actual, kind, &expected);
						let reference = buffered(
							&client,
							guards.clone(),
							vec![source.clone()],
							B,
							GuardrailLog::default(),
							Arc::new(Mutex::new(vec![])),
						)
						.await
						.unwrap()
						.into_body()
						.collect()
						.await
						.unwrap()
						.to_bytes();
						assert_eq!(actual, reference);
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
async fn streaming_responses_tools_sealed_unchanged_calls_progress_but_changes_wait_for_terminal() {
	let client = crate::test_helpers::policy_client();
	for kind in ["function_call", "custom_tool_call"] {
		for (action, hit) in [("mask", false), ("audit", true), ("mask", true)] {
			let secret = if hit { "alice@example.com" } else { "public" };
			let encoded = if kind == "function_call" {
				serde_json::to_string(&json!({"value":secret})).unwrap()
			} else {
				secret.to_owned()
			};
			let events = transcript(kind, &encoded, 3, false, false);
			let done = events
				.iter()
				.position(|event| event["type"].as_str().unwrap().ends_with(".done"))
				.unwrap();
			let (seal, seal_wait) = oneshot::channel();
			let (finish, finish_wait) = oneshot::channel();
			let first = wire(&events[..=done], "typed");
			let second = tail_wire(&events[done + 1..events.len() - 1]);
			let last = tail_wire(&events[events.len() - 1..]);
			let stream = futures_util::stream::iter([Ok::<_, std::io::Error>(first)])
				.chain(futures_util::stream::once(async move {
					seal_wait.await.unwrap();
					Ok(second)
				}))
				.chain(futures_util::stream::once(async move {
					finish_wait.await.unwrap();
					Ok(last)
				}));
			let log = GuardrailLog::default();
			let seen = Arc::new(Mutex::new(vec![]));
			let response = run(
				&client,
				vec![tool(action, "email")],
				crate::http::RawBody::from_stream(stream),
				B,
				log.clone(),
				seen.clone(),
			)
			.await;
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
			assert!(tool_text(&Bytes::copy_from_slice(&bytes)).is_empty());
			assert!(actions(&log).is_empty());
			seal.send(()).unwrap();
			let changed = action == "mask" && hit;
			if changed {
				assert!(
					tokio::time::timeout(Duration::from_millis(25), async {
						while let Some(frame) = body.frame().await {
							bytes.extend_from_slice(&frame.unwrap().into_data().unwrap());
						}
					})
					.await
					.is_err()
				);
				assert!(tool_text(&Bytes::copy_from_slice(&bytes)).is_empty());
			} else {
				tokio::time::timeout(Duration::from_secs(5), async {
					while tool_text(&Bytes::copy_from_slice(&bytes)) != encoded {
						bytes.extend_from_slice(&body.frame().await.unwrap().unwrap().into_data().unwrap());
					}
				})
				.await
				.expect("unchanged sealed tool must progress before terminal");
			}
			assert!(!String::from_utf8_lossy(&bytes).contains("response.completed"));
			assert!(actions(&log).is_empty());
			finish.send(()).unwrap();
			bytes.extend_from_slice(&body.collect().await.unwrap().to_bytes());
			let actual = Bytes::from(bytes);
			let expected = if changed {
				if kind == "function_call" {
					r#"{"value":"<EMAIL_ADDRESS>"}"#
				} else {
					"<EMAIL_ADDRESS>"
				}
			} else {
				&encoded
			};
			all_copies(&actual, kind, expected);
			assert_eq!(
				actions(&log),
				[if changed {
					GuardrailAction::Mask
				} else if hit {
					GuardrailAction::Audit
				} else {
					GuardrailAction::Allow
				}]
			);
			assert_eq!(
				seen.lock().unwrap().as_slice(),
				std::slice::from_ref(&actions(&log))
			);
		}
	}
}

#[tokio::test]
async fn streaming_responses_tools_numeric_bytes_and_noop_roots_survive_every_logical_cut() {
	let client = crate::test_helpers::policy_client();
	let encoded = r#"{ "n":18446744073709551617, "zero":-0, "decimal":1.234567890123456789e-20, "email":"alice\u0040example.com", "unicode":"😀" }"#;
	let expected = encoded.replace(r#""alice\u0040example.com""#, r#""<EMAIL_ADDRESS>""#);
	for cut in (0..=encoded.len()).filter(|&cut| encoded.is_char_boundary(cut)) {
		let (actual, outcomes) = output(
			&client,
			vec![tool("mask", "email")],
			vec![wire(
				&transcript("function_call", encoded, cut, true, false),
				"generic",
			)],
			B,
		)
		.await;
		assert_eq!(outcomes, [GuardrailAction::Mask]);
		all_copies(&actual, "function_call", &expected);
	}
	for value in [
		"null",
		"true",
		"18446744073709551617",
		"{}",
		"[]",
		r#""""#,
		r#"{"a":"alice@","b":"example.com","alice@example.com":1}"#,
	] {
		let source = wire(
			&transcript("function_call", value, value.len() / 2, false, true),
			"typed",
		);
		let (actual, outcomes) =
			output(&client, vec![tool("mask", "email")], bytewise(&source), B).await;
		assert_eq!(actual, source);
		assert_eq!(outcomes, [GuardrailAction::Allow]);
	}
}

#[tokio::test]
async fn streaming_responses_tools_late_carriers_preserve_configured_earlier_mask_rejection() {
	use agent_llm::conversion::{ReasoningCarrier, ToolCallSignatureCarrier};
	let client = crate::test_helpers::policy_client();
	for nested in [false, true] {
		let encoded = r#"{"value":"123-45-6789"}"#;
		let mut events = transcript("function_call", encoded, 4, false, false);
		events.pop();
		let mut message = item("output_text", "alice@example.com>");
		message["id"] = json!("message1");
		let mut added_message = message.clone();
		added_message["status"] = json!("in_progress");
		events.push(json!({"type":"response.output_item.added","output_index":1,"item":added_message}));
		events.push(json!({"type":"response.output_item.done","output_index":1,"item":message}));
		sequence(&mut events);
		let mut signed = carrier("call0");
		signed["id"] = json!("carrier2");
		if nested {
			signed["encrypted_content"] = json!(
				ReasoningCarrier::Thinking {
					thinking: String::new(),
					signature: ToolCallSignatureCarrier::encode("call0", "opaque")
				}
				.encode()
			);
		}
		let mut added_carrier = signed.clone();
		added_carrier["status"] = json!("in_progress");
		let mut after = vec![
			json!({"type":"response.output_item.added","output_index":2,"item":added_carrier}),
			json!({"type":"response.completed","response":terminal(vec![tool_item("function_call",encoded),message,signed],false)}),
		];
		for (index, event) in after.iter_mut().enumerate() {
			event["sequence_number"] = json!(events.len() + index + 1);
		}
		let (source, release) = gated(wire(&events, "typed"), tail_wire(&after));
		let mut first = tool("mask", "ssn");
		first.rejection.body = Bytes::from_static(b"earlier signed tool wins");
		let mut second = rule("reject", "email");
		second.rejection.body = Bytes::from_static(b"later message loses");
		let log = GuardrailLog::default();
		let response = run(
			&client,
			vec![first, second],
			source,
			B,
			log.clone(),
			Arc::new(Mutex::new(vec![])),
		)
		.await;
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
		assert!(tool_text(&Bytes::copy_from_slice(&bytes)).is_empty());
		assert!(
			output_events(&Bytes::copy_from_slice(&bytes))
				.iter()
				.all(|event| event["type"] != "error")
		);
		assert!(actions(&log).is_empty());
		release.send(()).unwrap();
		bytes.extend_from_slice(&body.collect().await.unwrap().to_bytes());
		let actual = Bytes::from(bytes);
		assert_eq!(rejection(&actual)["message"], "earlier signed tool wins");
		assert_eq!(actions(&log), [GuardrailAction::Reject]);
		assert!(!String::from_utf8_lossy(&actual).contains("123-45-6789"));
		let reference = buffered(
			&client,
			vec![
				{
					let mut guard = tool("mask", "ssn");
					guard.rejection.body = Bytes::from_static(b"earlier signed tool wins");
					guard
				},
				rule("reject", "email"),
			],
			vec![wire(&[events, after].concat(), "typed")],
			B,
			GuardrailLog::default(),
			Arc::new(Mutex::new(vec![])),
		)
		.await
		.unwrap();
		assert_eq!(reference.status(), 451);
		assert_eq!(
			reference
				.into_body()
				.collect()
				.await
				.unwrap()
				.to_bytes()
				.as_ref(),
			b"earlier signed tool wins"
		);
	}
}

#[tokio::test]
async fn streaming_responses_tools_late_direct_signature_or_duplicate_id_carrier_is_never_unsigned()
{
	let client = crate::test_helpers::policy_client();
	for direct in [false, true] {
		let encoded = r#"{"email":"alice@example.com"}"#;
		let mut values = transcript("function_call", encoded, 8, false, false);
		if direct {
			values.last_mut().unwrap()["response"]["output"][0]["thought_signature"] =
				json!("late-opaque");
		} else {
			let mut other = tool_item("function_call", r#"{"email":"public"}"#);
			other["id"] = json!("other-tool");
			values.last_mut().unwrap()["response"]["output"] =
				json!([other, carrier("call0"), tool_item("function_call", encoded)]);
			// Build this final-only case separately: output indices are semantic identities.
			values = final_only(
				values.last().unwrap()["response"]["output"]
					.as_array()
					.unwrap()
					.clone(),
			);
		}
		let (actual, outcomes) = output(
			&client,
			vec![tool("mask", "email")],
			bytewise(&wire(&values, "typed")),
			B,
		)
		.await;
		assert_eq!(rejection(&actual)["message"], "native blocked");
		assert_eq!(outcomes, [GuardrailAction::Reject]);
	}
}

#[tokio::test]
async fn streaming_responses_tools_mixed_scopes_duplicates_and_scope_holes_match_buffered() {
	let client = crate::test_helpers::policy_client();
	let function = tool_item("function_call", r#"{"value":"123456789@example.com"}"#);
	let mut custom = tool_item("custom_tool_call", "alice@example.net");
	custom["id"] = json!("custom1");
	custom["call_id"] = json!("custom1");
	let message = item("output_text", "123456789@example.org");
	let events = final_only(vec![function, custom, message]);
	let source = wire(&events, "typed");
	let mut both = tool("mask", "ssn");
	both.scope = vec![
		ContentScope::Messages,
		ContentScope::ToolInput,
		ContentScope::Messages,
	];
	let duplicate:ResponseGuard=serde_json::from_value(json!({"scope":["toolInput"],"regex":{"action":"mask","rules":[{"builtin":"ssn"},{"builtin":"ssn"},{"builtin":"email"}]}})).unwrap();
	for guards in [
		vec![both, tool("mask", "email"), rule("audit", "email")],
		vec![rule("mask", "email"), duplicate, rule("reject", "ssn")],
		vec![tool("reject", "ssn"), rule("reject", "email")],
	] {
		let log = GuardrailLog::default();
		let reference = buffered(
			&client,
			guards.clone(),
			vec![source.clone()],
			B,
			log.clone(),
			Arc::new(Mutex::new(vec![])),
		)
		.await
		.unwrap();
		let status = reference.status();
		let reference = reference.into_body().collect().await.unwrap().to_bytes();
		let (actual, outcomes) = output(&client, guards, bytewise(&source), B).await;
		assert_eq!(outcomes, actions(&log));
		if status == 451 {
			assert_eq!(
				rejection(&actual)["message"],
				std::str::from_utf8(&reference).unwrap()
			);
		} else {
			assert_eq!(actual, reference);
		}
	}
}

#[tokio::test]
async fn streaming_responses_tools_invalid_values_and_held_changes_fail_without_false_outcomes() {
	let client = crate::test_helpers::policy_client();
	let mut cases = vec![];
	for value in ["", "{", "{}[]", r#"{"x":"public","x":"alice@example.com"}"#] {
		cases.push(transcript("function_call", value, 0, false, true));
	}
	let mut inconsistent = transcript(
		"function_call",
		r#"{"value":"alice@example.com"}"#,
		8,
		false,
		false,
	);
	inconsistent.last_mut().unwrap()["response"]["output"][0]["arguments"] =
		json!(r#"{"value":"contradiction"}"#);
	cases.push(inconsistent);
	for events in cases {
		let (actual, outcomes) = output(
			&client,
			vec![tool("mask", "email")],
			bytewise(&wire(&events, "typed")),
			B,
		)
		.await;
		assert_error(&actual);
		assert_eq!(
			output_events(&actual).last().unwrap()["code"],
			"response_inspection_failed"
		);
		assert!(outcomes.is_empty());
		assert!(tool_text(&actual).is_empty());
	}
	let mut events = transcript(
		"function_call",
		r#"{"value":"alice@example.com"}"#,
		6,
		false,
		false,
	);
	events.pop();
	let source = crate::http::RawBody::from_stream(
		futures_util::stream::iter([Ok::<_, std::io::Error>(wire(&events, "typed"))])
			.chain(futures_util::stream::pending()),
	);
	let log = GuardrailLog::default();
	let seen = Arc::new(Mutex::new(vec![]));
	let response = run(
		&client,
		vec![tool("mask", "email")],
		source,
		B,
		log.clone(),
		seen.clone(),
	)
	.await;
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
	assert!(tool_text(&Bytes::copy_from_slice(&bytes)).is_empty());
	drop(body);
	assert!(actions(&log).is_empty());
	assert_eq!(*seen.lock().unwrap(), [Vec::<GuardrailAction>::new()]);
}

#[tokio::test]
async fn streaming_responses_tools_transformed_history_budget_is_shared_with_messages_in_both_orders()
 {
	let client = crate::test_helpers::policy_client();
	const LIMIT: usize = 4096;
	let safe = "!".repeat(2000);
	let message_text = format!("{safe}{}", "a@b.c ".repeat(20));
	let arguments = serde_json::to_string(&vec!["a@b.c"; 100]).unwrap();
	assert!(message_text.len() + arguments.len() < LIMIT);
	let transformed_tool = serde_json::to_string(&vec!["<EMAIL_ADDRESS>"; 100]).unwrap();
	let transformed_message = format!("{safe}{}", "<EMAIL_ADDRESS> ".repeat(20));
	assert!(transformed_message.len() + transformed_tool.len() > LIMIT);
	// Twenty matches leave room for safe slabs and barriers within B/64 pieces.
	for message_history_first in [false, true] {
		let final_message_text = if message_history_first {
			message_text.clone()
		} else {
			format!("{message_text}a ")
		};
		let mut message = item("output_text", &final_message_text);
		message["id"] = json!("message-history");
		let function = tool_item("function_call", &arguments);
		let items = vec![message.clone(), function.clone()];
		let mut events = final_only(items);
		let complete = events.pop().unwrap();
		let mut added_message = message.clone();
		added_message["status"] = json!("in_progress");
		if !message_history_first {
			// Hold this earlier event on an unfinished Email local part. The tool
			// finishes and owns its transformed archive before the space releases it.
			added_message["content"][0]["text"] = json!(format!("{message_text}a"));
		}
		events.push(json!({"type":"response.output_item.added","output_index":0,"item":added_message}));
		if message_history_first {
			events.push(json!({"type":"response.output_item.done","output_index":0,"item":message}));
		}
		let mut added_function = function.clone();
		added_function["status"] = json!("in_progress");
		events
			.push(json!({"type":"response.output_item.added","output_index":1,"item":added_function}));
		events.push(json!({"type":"response.output_item.done","output_index":1,"item":function}));
		if !message_history_first {
			events.push(json!({"type":"response.output_text.delta","output_index":0,"item_id":"message-history","content_index":0,"delta":" "}));
			events.push(json!({"type":"response.output_item.done","output_index":0,"item":message}));
		}
		events.push(complete);
		sequence(&mut events);
		assert!(
			events
				.iter()
				.all(|event| serde_json::to_vec(event).unwrap().len() < LIMIT)
		);
		let mut guard = tool("mask", "email");
		guard.scope = vec![ContentScope::Messages, ContentScope::ToolInput];
		let (positive, positive_outcomes) = output(
			&client,
			vec![guard.clone()],
			vec![wire(&events, "typed")],
			B,
		)
		.await;
		assert_eq!(positive_outcomes, [GuardrailAction::Mask]);
		let positive_events = output_events(&positive);
		let positive_output = &positive_events.last().unwrap()["response"]["output"];
		let expected_message = format!(
			"{}{}",
			transformed_message,
			if message_history_first { "" } else { "a " }
		);
		assert_eq!(positive_output[0]["content"][0]["text"], expected_message);
		assert_eq!(positive_output[1]["arguments"], transformed_tool);
		assert!(!String::from_utf8_lossy(&positive).contains("a@b.c"));
		let log = GuardrailLog::default();
		let seen = Arc::new(Mutex::new(vec![]));
		let response = run(
			&client,
			vec![guard],
			input(vec![wire(&events, "typed")]),
			LIMIT,
			log.clone(),
			seen.clone(),
		)
		.await;
		let errors = response.extensions().get::<ErrorEvents>().unwrap().clone();
		let actual = response.into_body().collect().await.unwrap().to_bytes();
		let outcomes = actions(&log);
		assert_eq!(*errors.0.lock().unwrap(), ["error", "error_frame", "drop"]);
		let diagnostics = errors.1.lock().unwrap().clone();
		let expected_diagnostic = if message_history_first {
			// The native owner passes the remaining shared allowance into the
			// common function-argument writer, which reports its own budget error.
			"Chat tool transformed arguments exceed budget"
		} else {
			"Responses transformed history budget exceeded"
		};
		assert!(
			diagnostics
				.iter()
				.any(|message| message.contains(expected_diagnostic)),
			"wrong failure: {diagnostics:?}"
		);
		assert_eq!(
			seen.lock().unwrap().as_slice(),
			std::slice::from_ref(&outcomes)
		);
		assert_error(&actual);
		assert_eq!(
			output_events(&actual).last().unwrap()["code"],
			"response_inspection_failed"
		);
		assert_eq!(
			outcomes,
			if message_history_first {
				vec![GuardrailAction::Mask]
			} else {
				vec![]
			}
		);
		assert!(tool_text(&actual).is_empty());
		assert!(!String::from_utf8_lossy(&actual).contains("a@b.c"));
	}
}

#[tokio::test]
async fn streaming_responses_tools_terminal_and_trailers_wait_for_true_eof_or_error() {
	let client = crate::test_helpers::policy_client();
	for tail in ["eof", "error"] {
		let source = wire(
			&transcript(
				"function_call",
				r#"{"email":"alice@example.com"}"#,
				6,
				false,
				false,
			),
			"typed",
		);
		let mut trailers = HeaderMap::new();
		trailers.insert("x-tool-end", ::http::HeaderValue::from_static("true"));
		let (release, waiting) = oneshot::channel();
		let stream = futures_util::stream::iter([
			Ok(http_body::Frame::data(source)),
			Ok(http_body::Frame::trailers(trailers.clone())),
		])
		.chain(
			futures_util::stream::once(async move {
				waiting.await.unwrap();
				if tail == "eof" {
					None
				} else {
					Some(Err(crate::http::Error::new(std::io::Error::other(
						"late native tool error",
					))))
				}
			})
			.filter_map(futures_util::future::ready),
		);
		let log = GuardrailLog::default();
		let seen = Arc::new(Mutex::new(vec![]));
		let response = run(
			&client,
			vec![tool("mask", "email")],
			crate::http::RawBody::new(http_body_util::StreamBody::new(stream)),
			B,
			log.clone(),
			seen.clone(),
		)
		.await;
		let errors = response.extensions().get::<ErrorEvents>().unwrap().clone();
		let mut body = response.into_body();
		let mut bytes = vec![];
		assert!(
			tokio::time::timeout(Duration::from_millis(25), async {
				while let Some(frame) = body.frame().await {
					let frame = frame.unwrap();
					assert!(frame.trailers_ref().is_none());
					bytes.extend_from_slice(&frame.into_data().unwrap());
				}
			})
			.await
			.is_err()
		);
		assert!(!String::from_utf8_lossy(&bytes).contains("response.completed"));
		assert!(actions(&log).is_empty());
		release.send(()).unwrap();
		let collected = body.collect().await.unwrap();
		let seen_trailers = collected.trailers().cloned();
		bytes.extend_from_slice(&collected.to_bytes());
		let actual = Bytes::from(bytes);
		if tail == "eof" {
			all_copies(&actual, "function_call", r#"{"email":"<EMAIL_ADDRESS>"}"#);
			assert_eq!(seen_trailers, Some(trailers));
			assert_eq!(actions(&log), [GuardrailAction::Mask]);
			assert_eq!(*errors.0.lock().unwrap(), ["drop"]);
		} else {
			assert_error(&actual);
			assert_eq!(*errors.0.lock().unwrap(), ["error", "error_frame", "drop"]);
			assert!(seen_trailers.is_none());
			assert!(!actions(&log).contains(&GuardrailAction::Allow));
		}
		assert_eq!(
			seen.lock().unwrap().as_slice(),
			std::slice::from_ref(&actions(&log))
		);
	}
}

#[tokio::test]
async fn streaming_responses_tools_shared_terminal_growth_then_shrink_uses_final_event_budget() {
	let client = crate::test_helpers::policy_client();
	let safe = "!".repeat(1000);
	let growing = tool_item("custom_tool_call", &format!("{safe}{}", "a@b.c ".repeat(8)));
	let mut shrinking = tool_item("custom_tool_call", &format!("{}@b.c", "x".repeat(600)));
	shrinking["id"] = json!("shrinking-tool");
	shrinking["call_id"] = json!("shrinking-call");
	for reversed in [false, true] {
		let items = if reversed {
			vec![shrinking.clone(), growing.clone()]
		} else {
			vec![growing.clone(), shrinking.clone()]
		};
		let original =
			json!({"type":"response.completed","sequence_number":1,"response":terminal(items, false)});
		let source = wire(std::slice::from_ref(&original), "typed");
		let limit = source.len() + 1;
		assert!(2 * 8 + 16 < limit / 64, "fixture must leave piece headroom");
		assert!(serde_json::to_vec(&original).unwrap().len() < limit);
		let grow_index = usize::from(reversed);
		let shrink_index = 1 - grow_index;
		let mut intermediate = original.clone();
		intermediate["response"]["output"][grow_index]["input"] =
			json!(format!("{safe}{}", "<EMAIL_ADDRESS> ".repeat(8)));
		assert!(
			serde_json::to_vec(&intermediate).unwrap().len() > limit,
			"growth beside the unmodified sibling must exceed final-event B"
		);
		let mut final_event = intermediate;
		final_event["response"]["output"][shrink_index]["input"] = json!("<EMAIL_ADDRESS>");
		assert!(serde_json::to_vec(&final_event).unwrap().len() < limit);
		assert!(wire(std::slice::from_ref(&final_event), "typed").len() < limit);
		let guard = tool("mask", "email");
		let reference = buffered(
			&client,
			vec![guard.clone()],
			vec![source.clone()],
			limit,
			GuardrailLog::default(),
			Arc::new(Mutex::new(vec![])),
		)
		.await
		.unwrap();
		assert_eq!(reference.status(), 200);
		let reference = reference.into_body().collect().await.unwrap().to_bytes();
		assert_eq!(output_events(&reference), vec![final_event]);
		for chunks in [vec![source.clone()], bytewise(&source)] {
			let log = GuardrailLog::default();
			let seen = Arc::new(Mutex::new(vec![]));
			let response = run(
				&client,
				vec![guard.clone()],
				input(chunks),
				limit,
				log.clone(),
				seen.clone(),
			)
			.await;
			assert_eq!(response.status(), 200);
			let errors = response.extensions().get::<ErrorEvents>().unwrap().clone();
			let actual = response.into_body().collect().await.unwrap().to_bytes();
			let diagnostics = errors.1.lock().unwrap().clone();
			assert!(
				diagnostics.is_empty(),
				"unexpected inspection failure: {diagnostics:?}"
			);
			assert_eq!(*errors.0.lock().unwrap(), ["drop"]);
			let outcomes = actions(&log);
			assert_eq!(outcomes, [GuardrailAction::Mask]);
			assert_eq!(
				seen.lock().unwrap().as_slice(),
				std::slice::from_ref(&outcomes)
			);
			assert_eq!(actual, reference);
		}
	}
}
