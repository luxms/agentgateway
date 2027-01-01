//! Peer-observed RT2 output against independently authored complete response fields.
use agent_llm::types::completions;
use http_body_util::BodyExt;
use serde_json::{Value, json};
use tokio::io::AsyncWriteExt;

use super::realtime_tests::{
	Harness, created, delta, done, encoded, event, frame, guard, item, next, send, text_done,
	through_ping,
};
use crate::llm::ResponseType;
use crate::llm::policy::{Policy, ResponseGuard};
use crate::telemetry::log::GuardrailLog;
use crate::telemetry::metrics::{GuardrailAction, GuardrailLabels, GuardrailPhase};

const B: usize = 65_536;
const CASES: [(&str, &str, &str); 5] = [
	("email", "alice@example.com", "<EMAIL_ADDRESS>"),
	("ssn", "123-45-6789", "<SSN>"),
	("caSin", "123-456-789", "<CA_SIN>"),
	("creditCard", "4111-1111-1111-1111", "<CREDIT_CARD>"),
	("phoneNumber", "212-555-0100", "<PHONE_NUMBER>"),
];
fn wire_value(value: &Value) -> bytes::Bytes {
	bytes::Bytes::from(encoded(&serde_json::to_vec(value).unwrap(), 1, true, false))
}
async fn decode_forward(raw: &[u8]) -> Value {
	let mut input = raw;
	let decoded = frame(&mut input).await.unwrap();
	assert_eq!(decoded.opcode, 1);
	assert!(!decoded.masked);
	assert!(input.is_empty(), "one complete peer frame per Forward");
	serde_json::from_slice(&decoded.payload).unwrap()
}
async fn forwarded(directives: Vec<super::realtime_response::Directive>) -> Vec<Value> {
	let mut values = Vec::new();
	for directive in directives {
		if let super::realtime_response::Directive::Forward(raw) = directive {
			values.push(decode_forward(&raw).await);
		}
	}
	values
}
fn rule(action: &str, builtin: &str, label: &str) -> Value {
	json!({"scope":["messages"],"regex":{"action":action,"rules":[{"builtin":builtin}]},"rejection":{"status":451,"body":label}})
}
struct Expected {
	fields: Vec<String>,
	actions: Vec<GuardrailAction>,
	rejected: Option<String>,
}
async fn complete(rules: &[Value], fields: &[&str]) -> Expected {
	// Each native field is a separate Messages string. Never join native parts here.
	let choices: Vec<_> = fields.iter().enumerate().map(|(index,text)| {
        json!({"index":index,"message":{"role":"assistant","content":text},"finish_reason":"stop"})
    }).collect();
	let mut response: completions::Response =
		serde_json::from_value(json!({"model":"oracle","choices":choices})).unwrap();
	let guards: Vec<ResponseGuard> = serde_json::from_value(json!(rules)).unwrap();
	let client = crate::test_helpers::policy_client();
	let log = GuardrailLog::default();
	let context = crate::cel::LLMContext::from_llm_info(
		agent_llm::LLMInfo::new(
			Default::default(),
			response.to_llm_response(Default::default()),
		),
		None,
	);
	let rejected = Policy::apply_response_prompt_guard(
		&client,
		&mut response,
		&::http::HeaderMap::new(),
		&guards,
		None,
		&context,
		Some(&log),
		None,
		None,
	)
	.await
	.unwrap();
	let rejected = match rejected {
		Some(response) => Some(
			String::from_utf8(
				response
					.into_body()
					.collect()
					.await
					.unwrap()
					.to_bytes()
					.to_vec(),
			)
			.unwrap(),
		),
		None => None,
	};
	let value = serde_json::to_value(response).unwrap();
	Expected {
		fields: value["choices"]
			.as_array()
			.unwrap()
			.iter()
			.map(|c| c["message"]["content"].as_str().unwrap().to_owned())
			.collect(),
		actions: log
			.load_clone()
			.unwrap_or_default()
			.iter()
			.map(|entry| entry.action)
			.collect(),
		rejected,
	}
}
async fn barrier(h: &mut Harness) -> Vec<Value> {
	h.provider
		.write_all(&encoded(b"rt2-step", 9, true, false))
		.await
		.unwrap();
	through_ping(&mut h.client, b"rt2-step").await
}
fn appended(values: &[Value]) -> String {
	values
		.iter()
		.filter(|v| {
			matches!(
				v["type"].as_str(),
				Some("response.output_text.delta" | "response.output_audio_transcript.delta")
			)
		})
		.filter_map(|v| v["delta"].as_str())
		.collect()
}
fn terminal_text<'a>(values: &'a [Value], response_id: &str) -> &'a str {
	values
		.iter()
		.find(|v| v["type"] == "response.done" && v["response"]["id"] == response_id)
		.unwrap()["response"]["output"][0]["content"][0]["text"]
		.as_str()
		.unwrap()
}
fn metric(h: &Harness, action: GuardrailAction) -> u64 {
	h.policy_client
		.inputs
		.metrics
		.guardrail_checks
		.get_or_create(&GuardrailLabels {
			phase: GuardrailPhase::Response,
			action,
		})
		.get()
}
fn assert_outcomes(h: &Harness, expected: &[GuardrailAction]) {
	assert_eq!(
		h.actions(),
		expected
			.iter()
			.copied()
			.max()
			.into_iter()
			.collect::<Vec<_>>(),
		"bounded connection log keeps strongest regex outcome"
	);
	for action in [
		GuardrailAction::Allow,
		GuardrailAction::Mask,
		GuardrailAction::Audit,
		GuardrailAction::Reject,
		GuardrailAction::FailOpen,
	] {
		assert_eq!(
			metric(h, action),
			expected.iter().filter(|&&v| v == action).count() as u64
		);
	}
}
fn assert_prefix(values: &[Value], expected: &Expected, first_match: usize, original: &str) {
	let emitted = appended(values);
	if expected.rejected.is_some() {
		assert!(
			emitted.len() <= first_match,
			"released candidate prefix: {emitted:?}"
		);
		assert!(original.starts_with(&emitted));
	} else {
		assert!(
			expected.fields[0].starts_with(&emitted),
			"emitted {emitted:?} is not prefix of {:?}",
			expected.fields[0]
		);
	}
}

#[tokio::test]
async fn realtime_incremental_all_builtin_actions_and_scalar_delta_cuts_match_complete_oracle() {
	for (builtin, secret, marker) in CASES {
		let original = format!("🙂 {secret}>");
		for action in ["mask", "reject", "audit"] {
			let rules = vec![rule(action, builtin, "selected")];
			let expected = complete(&rules, &[&original]).await;
			if action == "mask" {
				assert_eq!(expected.fields, [format!("🙂 {marker}>")]);
			}
			for cut in original
				.char_indices()
				.map(|(n, _)| n)
				.chain(std::iter::once(original.len()))
			{
				let mut h = Harness::new(guard(vec![], rules.clone()), B);
				send(&mut h.provider, &created("r"), false).await;
				let mut received = barrier(&mut h).await;
				for part in [&original[..cut], &original[cut..]] {
					if !part.is_empty() {
						send(&mut h.provider, &delta("r", "i", 0, part), false).await;
					}
					received.extend(barrier(&mut h).await);
					assert_prefix(&received, &expected, "🙂 ".len(), &original);
				}
				send(
					&mut h.provider,
					&done("r", vec![item("i", &original)]),
					false,
				)
				.await;
				received.extend(barrier(&mut h).await);
				assert_prefix(&received, &expected, "🙂 ".len(), &original);
				if let Some(reason) = &expected.rejected {
					let errors: Vec<_> = received.iter().filter(|v| v["type"] == "error").collect();
					assert_eq!(errors.len(), 1, "{builtin}/{action}/{cut}");
					assert!(errors[0].to_string().contains(reason));
					let cancel: Value = serde_json::from_slice(&next(&mut h.provider).await.payload).unwrap();
					assert_eq!(cancel["response_id"], "r");
					assert!(!received.iter().any(|v| v["type"] == "response.done"));
				} else {
					assert_eq!(terminal_text(&received, "r"), expected.fields[0]);
					assert_eq!(appended(&received), expected.fields[0]);
				}
				assert_outcomes(&h, &expected.actions);
				h.stop().await;
			}
		}
	}
}

#[tokio::test]
async fn realtime_incremental_network_cuts_and_fragmented_unicode_never_release_original() {
	let source = "🙂 alice@example.com>";
	let value = delta("r", "i", 0, source);
	let bytes = encoded(&serde_json::to_vec(&value).unwrap(), 1, true, false);
	// Independent transport dimension; do not multiply every TCP cut by every semantic cut.
	for cut in 0..=bytes.len() {
		let mut h = Harness::new(guard(vec![], vec![rule("mask", "email", "blocked")]), B);
		send(&mut h.provider, &created("r"), false).await;
		barrier(&mut h).await;
		h.provider.write_all(&bytes[..cut]).await.unwrap();
		tokio::task::yield_now().await;
		h.provider.write_all(&bytes[cut..]).await.unwrap();
		send(&mut h.provider, &done("r", vec![item("i", source)]), false).await;
		let received = barrier(&mut h).await;
		assert_eq!(appended(&received), "🙂 <EMAIL_ADDRESS>>");
		assert_eq!(terminal_text(&received, "r"), "🙂 <EMAIL_ADDRESS>>");
		assert!(!json!(received).to_string().contains("alice"));
		h.stop().await;
	}
	let payload = serde_json::to_vec(&value).unwrap();
	let emoji = payload
		.windows(4)
		.position(|v| v == "🙂".as_bytes())
		.unwrap();
	let mut h = Harness::new(guard(vec![], vec![rule("mask", "email", "blocked")]), B);
	send(&mut h.provider, &created("r"), false).await;
	barrier(&mut h).await;
	for wire in [
		encoded(&payload[..emoji + 1], 1, false, false),
		encoded(b"middle", 9, true, false),
		encoded(&payload[emoji + 1..], 0, true, false),
	] {
		for byte in wire {
			h.provider.write_all(&[byte]).await.unwrap();
		}
	}
	assert!(through_ping(&mut h.client, b"middle").await.is_empty());
	send(&mut h.provider, &done("r", vec![item("i", source)]), false).await;
	let received = barrier(&mut h).await;
	assert_eq!(appended(&received), "🙂 <EMAIL_ADDRESS>>");
	h.stop().await;
}

#[tokio::test]
async fn realtime_incremental_future_earlier_guard_wins_without_premature_cancel() {
	for earlier_found in [false, true] {
		let rules = vec![
			rule("reject", "ssn", "earlier"),
			rule("reject", "email", "later"),
		];
		let later = "alice@example.com>";
		let earlier = if earlier_found {
			"123-45-6789>"
		} else {
			"harmless>"
		};
		let expected = complete(&rules, &[later, earlier]).await;
		let mut h = Harness::new(guard(vec![], rules), B);
		send(&mut h.provider, &created("r"), false).await;
		send(&mut h.provider, &delta("r", "i", 0, later), false).await;
		let mut values = barrier(&mut h).await;
		assert!(!values.iter().any(|v| v["type"] == "error"));
		assert!(appended(&values).is_empty());
		assert!(h.actions().is_empty());
		h.client
			.write_all(&encoded(b"before-winner", 9, true, true))
			.await
			.unwrap();
		assert!(
			through_ping(&mut h.provider, b"before-winner")
				.await
				.is_empty(),
			"tentative later Reject cannot cancel provider"
		);
		let mut second = delta("r", "j", 0, earlier);
		second["output_index"] = json!(1);
		send(&mut h.provider, &second, false).await;
		send(
			&mut h.provider,
			&done("r", vec![item("i", later), item("j", earlier)]),
			false,
		)
		.await;
		values.extend(barrier(&mut h).await);
		assert_eq!(values.iter().filter(|v| v["type"] == "error").count(), 1);
		assert!(
			json!(values)
				.to_string()
				.contains(expected.rejected.as_ref().unwrap())
		);
		assert!(!json!(values).to_string().contains("alice"));
		if earlier_found {
			let cancel: Value = serde_json::from_slice(&next(&mut h.provider).await.payload).unwrap();
			assert_eq!(cancel["response_id"], "r");
		}
		h.client
			.write_all(&encoded(b"settled", 9, true, true))
			.await
			.unwrap();
		assert!(
			through_ping(&mut h.provider, b"settled").await.is_empty(),
			"terminal winner must not cancel; active winner must not cancel twice"
		);
		assert_outcomes(&h, &expected.actions);
		h.stop().await;
	}
}

#[tokio::test]
async fn realtime_incremental_masks_audits_and_duplicate_guards_keep_configured_order() {
	let source = "alice@example.com>";
	for rules in [
		vec![
			rule("mask", "email", "mask"),
			rule("reject", "email", "removed"),
		],
		vec![
			rule("audit", "email", "audit"),
			rule("mask", "email", "mask"),
			rule("audit", "email", "absent"),
		],
		vec![
			rule("audit", "email", "first"),
			rule("audit", "email", "second"),
		],
		vec![
			rule("reject", "email", "first"),
			rule("mask", "email", "skipped"),
		],
	] {
		let expected = complete(&rules, &[source]).await;
		let mut h = Harness::new(guard(vec![], rules), B);
		send(&mut h.provider, &created("r"), false).await;
		send(&mut h.provider, &delta("r", "i", 0, source), false).await;
		send(&mut h.provider, &done("r", vec![item("i", source)]), false).await;
		let values = barrier(&mut h).await;
		if expected.rejected.is_some() {
			assert!(appended(&values).is_empty());
		} else {
			assert_eq!(terminal_text(&values, "r"), expected.fields[0]);
		}
		assert_outcomes(&h, &expected.actions);
		h.stop().await;
	}
}

#[tokio::test]
async fn realtime_incremental_each_snapshot_and_retired_copy_is_sanitized() {
	let source = "alice@example.com";
	let mut h = Harness::new(guard(vec![], vec![rule("mask", "email", "blocked")]), B);
	send(&mut h.provider, &created("r"), false).await;
	let mut initial = item("i", "alice@");
	initial["status"] = json!("in_progress");
	let copies = vec![
		event(
			json!({"type":"response.output_item.added","response_id":"r","output_index":0,"item":initial}),
		),
		delta("r", "i", 0, "example.com"),
		text_done("r", "i", 0, source),
		event(
			json!({"type":"response.content_part.done","response_id":"r","item_id":"i","output_index":0,"content_index":0,"part":{"type":"text","text":source}}),
		),
		event(
			json!({"type":"response.output_item.done","response_id":"r","output_index":0,"item":item("i",source)}),
		),
		done("r", vec![item("i", source)]),
	];
	for value in copies {
		send(&mut h.provider, &value, false).await;
	}
	let values = barrier(&mut h).await;
	assert!(!json!(values).to_string().contains("alice"));
	assert!(!json!(values).to_string().contains("example.com"));
	let added = values
		.iter()
		.find(|v| v["type"] == "response.output_item.added")
		.unwrap();
	let initial = added["item"]["content"][0]["text"].as_str().unwrap();
	assert_eq!(format!("{initial}{}", appended(&values)), "<EMAIL_ADDRESS>");
	for v in &values {
		match v["type"].as_str().unwrap() {
			"response.output_text.done" => assert_eq!(v["text"], "<EMAIL_ADDRESS>"),
			"response.content_part.done" => assert_eq!(v["part"]["text"], "<EMAIL_ADDRESS>"),
			"response.output_item.done" => assert_eq!(v["item"]["content"][0]["text"], "<EMAIL_ADDRESS>"),
			_ => {},
		}
	}
	assert_eq!(terminal_text(&values, "r"), "<EMAIL_ADDRESS>");
	assert_eq!(metric(&h, GuardrailAction::Mask), 1);
	for copy in [
		event(json!({"type":"conversation.item.retrieved","item":item("i",source)})),
		done("r", vec![item("i", source)]),
	] {
		send(&mut h.provider, &copy, false).await;
		let values = barrier(&mut h).await;
		assert_eq!(values.len(), 1);
		assert!(!json!(values).to_string().contains(source));
		assert!(json!(values).to_string().contains("<EMAIL_ADDRESS>"));
	}
	assert_eq!(
		metric(&h, GuardrailAction::Mask),
		3,
		"each fresh copy inspected once"
	);
	h.stop().await;
}

#[tokio::test]
async fn realtime_incremental_unrelated_ids_parts_and_transcripts_do_not_join() {
	let mut h = Harness::new(guard(vec![], vec![rule("mask", "email", "blocked")]), B);
	for id in ["a", "b"] {
		send(&mut h.provider, &created(id), false).await;
	}
	send(&mut h.provider, &delta("a", "i", 0, "alice@"), false).await;
	send(&mut h.provider, &delta("b", "j", 0, "example.com"), false).await;
	let transcript = event(
		json!({"type":"response.output_audio_transcript.delta","response_id":"a","item_id":"i","output_index":0,"content_index":1,"delta":"example.com"}),
	);
	send(&mut h.provider, &transcript, false).await;
	let mut audio = item("i", "alice@");
	audio["content"]
		.as_array_mut()
		.unwrap()
		.push(json!({"type":"audio","transcript":"example.com"}));
	send(&mut h.provider, &done("a", vec![audio.clone()]), false).await;
	send(
		&mut h.provider,
		&done("b", vec![item("j", "example.com")]),
		false,
	)
	.await;
	let values = barrier(&mut h).await;
	assert!(!json!(values).to_string().contains("<EMAIL_ADDRESS>"));
	let a = values
		.iter()
		.find(|v| v["type"] == "response.done" && v["response"]["id"] == "a")
		.unwrap();
	assert_eq!(a["response"]["output"], json!([audio]));
	assert_eq!(terminal_text(&values, "b"), "example.com");
	assert_eq!(metric(&h, GuardrailAction::Allow), 2);
	h.stop().await;
}

#[tokio::test]
async fn realtime_incremental_noop_audit_preserves_exact_original_json_bytes() {
	let mut h = Harness::new(guard(vec![], vec![rule("audit", "email", "blocked")]), B);
	for value in [
		created("r"),
		delta("r", "i", 0, "alice@example.com>"),
		done("r", vec![item("i", "alice@example.com>")]),
	] {
		let raw = serde_json::to_vec_pretty(&value).unwrap();
		h.provider
			.write_all(&encoded(&raw, 1, true, false))
			.await
			.unwrap();
	}
	h.provider
		.write_all(&encoded(b"done", 9, true, false))
		.await
		.unwrap();
	// Reconstruct authored event IDs from returned payloads and require original formatting.
	loop {
		let got = next(&mut h.client).await;
		if got.opcode == 9 {
			assert_eq!(got.payload, b"done");
			break;
		}
		let value: Value = serde_json::from_slice(&got.payload).unwrap();
		assert_eq!(got.payload, serde_json::to_vec_pretty(&value).unwrap());
	}
	assert_outcomes(&h, &[GuardrailAction::Audit]);
	h.stop().await;
}

#[tokio::test]
async fn realtime_incremental_empty_response_and_unsettled_disconnect_have_no_verdict() {
	for terminal in [false, true] {
		let mut h = Harness::new(guard(vec![], vec![rule("mask", "email", "blocked")]), B);
		send(&mut h.provider, &created("r"), false).await;
		if terminal {
			send(&mut h.provider, &done("r", vec![]), false).await;
		} else {
			send(&mut h.provider, &delta("r", "i", 0, "alice@"), false).await;
		}
		let values = barrier(&mut h).await;
		assert!(appended(&values).is_empty());
		h.stop().await;
		assert_outcomes(&h, &[]);
	}
}

#[tokio::test]
async fn realtime_incremental_progressive_mask_is_factual_on_disconnect() {
	let mut h = Harness::new(guard(vec![], vec![rule("mask", "email", "blocked")]), B);
	send(&mut h.provider, &created("r"), false).await;
	send(
		&mut h.provider,
		&delta("r", "i", 0, "alice@example.com>"),
		false,
	)
	.await;
	let values = barrier(&mut h).await;
	assert!(
		appended(&values).contains("<EMAIL_ADDRESS>"),
		"provider has not supplied any completion"
	);
	assert!(!json!(values).to_string().contains("alice"));
	h.stop().await;
	assert_outcomes(&h, &[GuardrailAction::Mask]);
}

#[tokio::test]
async fn realtime_incremental_completed_response_retirement_allows_cumulative_text_over_budget() {
	let limit = 4096;
	let source = format!("{} alice@example.com>", "!".repeat(900));
	let expected = format!("{} <EMAIL_ADDRESS>>", "!".repeat(900));
	let mut h = Harness::new(guard(vec![], vec![rule("mask", "email", "blocked")]), limit);
	for n in 0..6 {
		let r = format!("r{n}");
		let i = format!("i{n}");
		send(&mut h.provider, &created(&r), false).await;
		send(&mut h.provider, &delta(&r, &i, 0, &source), false).await;
		let mut values = barrier(&mut h).await;
		assert!(appended(&values).contains("<EMAIL_ADDRESS>"));
		send(&mut h.provider, &done(&r, vec![item(&i, &source)]), false).await;
		values.extend(barrier(&mut h).await);
		assert_eq!(terminal_text(&values, &r), expected);
		assert!(!json!(values).to_string().contains("alice@example.com"));
	}
	assert!(6 * source.len() > limit);
	assert_eq!(metric(&h, GuardrailAction::Mask), 6);
	h.stop().await;
}

#[tokio::test]
async fn realtime_incremental_active_history_budget_has_progress_and_a_generous_positive_control() {
	use super::realtime_response::{Directive, RealtimeResponses};
	let chunk = "!".repeat(600);
	let source = chunk.repeat(8);
	assert!(source.len() > 4096 && source.len() < 8192);
	for limit in [4096, 8192] {
		let policy = guard(vec![], vec![rule("audit", "email", "blocked")]);
		let client = crate::test_helpers::policy_client();
		let log = GuardrailLog::default();
		let mut state = RealtimeResponses::new(
			&policy,
			&client,
			&::http::HeaderMap::new(),
			None,
			log.clone(),
			limit,
		);
		let mut seen = String::new();
		let mut failure = None;
		let values = std::iter::once(created("r"))
			.chain((0..8).map(|_| delta("r", "i", 0, &chunk)))
			.chain(std::iter::once(done("r", vec![item("i", &source)])));
		for value in values {
			let raw = serde_json::to_vec(&value).unwrap();
			if value["type"] != "response.done" {
				assert!(raw.len() < 4096);
			}
			match state.process(&value, wire_value(&value)).await {
				Ok(directives) => {
					for directive in directives {
						match directive {
							Directive::Forward(raw) => {
								let value = decode_forward(&raw).await;
								seen.push_str(&appended(&[value]));
							},
							_ => panic!("safe fixture must not invent rejection or cancellation"),
						}
					}
				},
				Err(error) => {
					failure = Some(error.to_string());
					break;
				},
			}
		}
		assert!(
			!seen.is_empty(),
			"safe source made actual progress before any history limit"
		);
		if limit == 4096 {
			assert_eq!(
				failure.as_deref(),
				Some("Realtime retained text budget exceeded")
			);
			assert!(log.load_clone().unwrap_or_default().is_empty());
		} else {
			assert!(
				failure.is_none(),
				"same authored fixture at larger budget: {failure:?}"
			);
			assert_eq!(seen, source);
			state.finish().unwrap();
			assert_eq!(log.load_clone().unwrap()[0].action, GuardrailAction::Allow);
		}
	}
}

#[tokio::test]
async fn realtime_incremental_all_ordered_mask_pairs_match_complete_response() {
	let source = CASES
		.iter()
		.map(|(_, text, _)| format!("{text}> "))
		.collect::<String>();
	for (first, _, _) in CASES {
		for (second, _, _) in CASES {
			let rules = vec![rule("mask", first, "first"), rule("mask", second, "second")];
			let expected = complete(&rules, &[&source]).await;
			assert!(expected.rejected.is_none());
			let mut h = Harness::new(guard(vec![], rules), B);
			send(&mut h.provider, &created("r"), false).await;
			for part in source.as_bytes().chunks(7) {
				send(
					&mut h.provider,
					&delta("r", "i", 0, std::str::from_utf8(part).unwrap()),
					false,
				)
				.await;
			}
			send(&mut h.provider, &done("r", vec![item("i", &source)]), false).await;
			let values = barrier(&mut h).await;
			assert_eq!(
				appended(&values),
				expected.fields[0],
				"{first} then {second}"
			);
			assert_eq!(terminal_text(&values, "r"), expected.fields[0]);
			assert_outcomes(&h, &expected.actions);
			h.stop().await;
		}
	}
}

#[tokio::test]
async fn realtime_incremental_atomic_snapshot_growth_and_shrink_checks_final_event_budget() {
	let growing = format!("{}{}", "!".repeat(2000), "a@b.c ".repeat(8));
	let shrinking = format!("{}@b.c", "x".repeat(200));
	for swapped in [false, true] {
		let fields = if swapped {
			vec![shrinking.as_str(), growing.as_str()]
		} else {
			vec![growing.as_str(), shrinking.as_str()]
		};
		let rules = vec![rule("mask", "email", "blocked")];
		let expected = complete(&rules, &fields).await;
		let original = done("r", vec![item("i", fields[0]), item("j", fields[1])]);
		let limit = serde_json::to_vec(&original).unwrap().len() + 1;
		let grow_index = usize::from(swapped);
		let mut intermediate = original.clone();
		intermediate["response"]["output"][grow_index]["content"][0]["text"] =
			json!(expected.fields[grow_index]);
		let mut final_value = original.clone();
		for (index, text) in expected.fields.iter().enumerate() {
			final_value["response"]["output"][index]["content"][0]["text"] = json!(text);
		}
		assert!(serde_json::to_vec(&intermediate).unwrap().len() > limit);
		assert!(serde_json::to_vec(&final_value).unwrap().len() <= limit);
		assert!(growing.len() + shrinking.len() < limit);
		let mut h = Harness::new(guard(vec![], rules), limit);
		send(&mut h.provider, &created("r"), false).await;
		send(&mut h.provider, &original, false).await;
		let values = barrier(&mut h).await;
		let terminal = values.iter().find(|v| v["type"] == "response.done");
		assert_eq!(
			terminal,
			Some(&final_value),
			"original/intermediate/final sizes: {}/{}/{}, limit {limit}; received {values:?}",
			serde_json::to_vec(&original).unwrap().len(),
			serde_json::to_vec(&intermediate).unwrap().len(),
			serde_json::to_vec(&final_value).unwrap().len()
		);
		assert_outcomes(&h, &expected.actions);
		h.stop().await;
	}
}

#[tokio::test]
async fn realtime_incremental_failed_projection_does_not_commit_discarded_local_mask_evidence() {
	use super::realtime_response::{Directive, RealtimeResponses};
	let text = "2125550100";
	let rules = vec![rule("mask", "phoneNumber", "blocked")];
	let expected = complete(&rules, &[text]).await;
	assert_eq!(expected.fields, ["<PHONE_NUMBER>"]);
	let mut closing = text_done("r", "i", 0, text);
	closing["metadata"] = json!("");
	let base = serde_json::to_vec(&closing).unwrap().len();
	closing["metadata"] = json!("!".repeat(768 - base - 1));
	assert_eq!(serde_json::to_vec(&closing).unwrap().len(), 767);
	let mut expanded = closing.clone();
	expanded["text"] = json!(expected.fields[0]);
	assert!(serde_json::to_vec(&expanded).unwrap().len() > 768);
	for limit in [768, 832] {
		let client = crate::test_helpers::policy_client();
		let log = GuardrailLog::default();
		let policy = guard(vec![], rules.clone());
		let mut state = RealtimeResponses::new(
			&policy,
			&client,
			&::http::HeaderMap::new(),
			None,
			log.clone(),
			limit,
		);
		for value in [created("r"), delta("r", "i", 0, text)] {
			let directives = state.process(&value, wire_value(&value)).await.unwrap();
			for directive in directives {
				if let Directive::Forward(raw) = directive {
					let value = decode_forward(&raw).await;
					assert_ne!(
						value["type"], "response.output_text.delta",
						"no real lexical end yet"
					);
				}
			}
		}
		let result = state.process(&closing, wire_value(&closing)).await;
		if limit == 768 {
			let error = match result {
				Err(error) => error,
				Ok(_) => panic!("expanded done copy must exceed original event budget"),
			};
			assert_eq!(
				error.to_string(),
				"Realtime projected event budget exceeded"
			);
			drop(state);
			assert!(
				log.load_clone().unwrap_or_default().is_empty(),
				"nothing returned by the failed process call is prepared output"
			);
			for action in [
				GuardrailAction::Mask,
				GuardrailAction::Allow,
				GuardrailAction::Reject,
			] {
				assert_eq!(
					client
						.inputs
						.metrics
						.guardrail_checks
						.get_or_create(&GuardrailLabels {
							phase: GuardrailPhase::Response,
							action
						})
						.get(),
					0
				);
			}
		} else {
			let values = forwarded(result.unwrap()).await;
			assert_eq!(appended(&values), "<PHONE_NUMBER>");
			let end = done("r", vec![item("i", text)]);
			state.process(&end, wire_value(&end)).await.unwrap();
			state.finish().unwrap();
			drop(state);
			assert_eq!(log.load_clone().unwrap()[0].action, GuardrailAction::Mask);
		}
	}
}

#[tokio::test]
async fn realtime_incremental_long_open_components_emit_one_marker_before_terminal() {
	for (builtin, parts, marker) in [
		(
			"email",
			std::iter::once("a@b.c".to_owned())
				.chain((0..40).map(|_| ".segment".to_owned()))
				.collect::<Vec<_>>(),
			"<EMAIL_ADDRESS>",
		),
		(
			"creditCard",
			vec!["4111-1111-1111-1111 ".to_owned(); 20],
			"<CREDIT_CARD>",
		),
	] {
		let source = format!("{}>", parts.concat());
		let rules = vec![rule("mask", builtin, "blocked")];
		let expected = complete(&rules, &[&source]).await;
		assert_eq!(
			expected.fields[0].matches(marker).count(),
			1,
			"actual complete recognizer has one connected component"
		);
		let mut h = Harness::new(guard(vec![], rules), 4096);
		send(&mut h.provider, &created("r"), false).await;
		let mut values = barrier(&mut h).await;
		for part in parts {
			send(&mut h.provider, &delta("r", "i", 0, &part), false).await;
			values.extend(barrier(&mut h).await);
			assert!(expected.fields[0].starts_with(&appended(&values)));
			assert!(appended(&values).matches(marker).count() <= 1);
		}
		assert_eq!(
			appended(&values).matches(marker).count(),
			1,
			"marker must progress while provider still owns the response"
		);
		send(&mut h.provider, &delta("r", "i", 0, ">"), false).await;
		send(&mut h.provider, &done("r", vec![item("i", &source)]), false).await;
		values.extend(barrier(&mut h).await);
		assert_eq!(appended(&values), expected.fields[0]);
		assert_eq!(terminal_text(&values, "r"), expected.fields[0]);
		assert_outcomes(&h, &expected.actions);
		h.stop().await;
	}
}

#[tokio::test]
async fn realtime_incremental_partial_terminal_statuses_finish_produced_text_but_failed_does_not() {
	for status in ["incomplete", "cancelled", "failed"] {
		for final_only in [false, true] {
			for (builtin, text, marker) in [
				("email", "alice@example.com", "<EMAIL_ADDRESS>"),
				("phoneNumber", "2125550100", "<PHONE_NUMBER>"),
			] {
				let mut h = Harness::new(guard(vec![], vec![rule("mask", builtin, "blocked")]), B);
				send(&mut h.provider, &created("r"), false).await;
				let mut values = barrier(&mut h).await;
				// Deliberately unresolved source; no prior prepared Mask for failed status.
				if !final_only {
					let prefix = if builtin == "email" {
						"alice@"
					} else {
						"212555"
					};
					send(&mut h.provider, &delta("r", "i", 0, prefix), false).await;
					values.extend(barrier(&mut h).await);
					assert!(appended(&values).is_empty());
				}
				let mut end = done("r", vec![item("i", text)]);
				end["response"]["status"] = json!(status);
				end["response"]["status_details"] = json!({"type":status,"reason":"test-stop"});
				send(&mut h.provider, &end, false).await;
				if status == "failed" {
					let value: Value = serde_json::from_slice(&next(&mut h.client).await.payload).unwrap();
					assert_eq!(value["type"], "error");
					assert_eq!(value["error"]["code"], "response_inspection_failed");
					assert!(!value.to_string().contains(text));
					h.stop().await;
					assert_outcomes(&h, &[]);
				} else {
					values.extend(barrier(&mut h).await);
					let terminal = values
						.iter()
						.find(|v| v["type"] == "response.done")
						.unwrap();
					assert_eq!(terminal["response"]["status"], status);
					assert_eq!(
						terminal["response"]["status_details"],
						end["response"]["status_details"]
					);
					assert_eq!(terminal_text(&values, "r"), marker);
					assert!(!json!(values).to_string().contains(text));
					assert_outcomes(&h, &[GuardrailAction::Mask]);
					h.stop().await;
				}
			}
		}
	}
}

#[tokio::test]
async fn realtime_incremental_known_metadata_mask_rejection_and_readonly_preservation() {
	use super::realtime_response::RealtimeResponses;
	for (key, empty, present) in [
		("signature", json!(""), json!("opaque")),
		("thought_signature", json!(""), json!("opaque")),
		("thoughtSignature", json!(""), json!("opaque")),
		("reasoning_signature", json!(""), json!("opaque")),
		("fingerprint", json!(""), json!("opaque")),
		("encrypted_content", json!(""), json!("opaque")),
		("encryptedContent", json!(""), json!("opaque")),
		("annotations", json!([]), json!([{"text":"annotation"}])),
		("citations", json!([]), json!([{"text":"citation"}])),
		("logprobs", json!([]), json!([{"token":"token"}])),
	] {
		for on_part in [false, true] {
			for (action, metadata, unsupported) in [
				("mask", Value::Null, false),
				("mask", empty.clone(), false),
				("mask", present.clone(), true),
				("mask", json!(17), true),
				("audit", present.clone(), false),
				("reject", present.clone(), false),
			] {
				let source = if action == "reject" {
					"safe"
				} else {
					"alice@example.com"
				};
				let policy = guard(vec![], vec![rule(action, "email", "blocked")]);
				let client = crate::test_helpers::policy_client();
				let log = GuardrailLog::default();
				let mut state = RealtimeResponses::new(
					&policy,
					&client,
					&::http::HeaderMap::new(),
					None,
					log.clone(),
					B,
				);
				let start = created("r");
				state.process(&start, wire_value(&start)).await.unwrap();
				let mut end = done("r", vec![item("i", source)]);
				let target = if on_part {
					&mut end["response"]["output"][0]["content"][0]
				} else {
					&mut end["response"]["output"][0]
				};
				target[key] = metadata;
				let result = state.process(&end, wire_value(&end)).await;
				if unsupported {
					let error = match result {
						Err(error) => error,
						Ok(_) => panic!("Mask cannot preserve {key} beside rewritten native text"),
					};
					assert_eq!(
						error.to_string(),
						"Realtime Mask signed or annotated metadata is unsupported"
					);
					drop(state);
					assert!(log.load_clone().unwrap_or_default().is_empty());
					assert_eq!(
						client
							.inputs
							.metrics
							.guardrail_checks
							.get_or_create(&GuardrailLabels {
								phase: GuardrailPhase::Response,
								action: GuardrailAction::Mask
							})
							.get(),
						0
					);
				} else {
					let values = forwarded(result.unwrap()).await;
					let actual = values
						.iter()
						.find(|v| v["type"] == "response.done")
						.unwrap();
					let mut expected = end;
					if action == "mask" {
						expected["response"]["output"][0]["content"][0]["text"] = json!("<EMAIL_ADDRESS>");
					}
					assert_eq!(actual, &expected, "{action}/{key}/part={on_part}");
					state.finish().unwrap();
				}
			}
		}
	}
	// response.metadata is arbitrary application data, not a signature envelope.
	let policy = guard(vec![], vec![rule("mask", "email", "blocked")]);
	let client = crate::test_helpers::policy_client();
	let log = GuardrailLog::default();
	let mut state = RealtimeResponses::new(
		&policy,
		&client,
		&::http::HeaderMap::new(),
		None,
		log.clone(),
		B,
	);
	let start = created("metadata-control");
	state.process(&start, wire_value(&start)).await.unwrap();
	let mut end = done(
		"metadata-control",
		vec![item("metadata-item", "alice@example.com")],
	);
	end["response"]["metadata"] =
		json!({"signature":"application-tag","annotations":["business-value"]});
	let values = forwarded(state.process(&end, wire_value(&end)).await.unwrap()).await;
	let mut expected = end;
	expected["response"]["output"][0]["content"][0]["text"] = json!("<EMAIL_ADDRESS>");
	assert_eq!(values, [expected]);
	state.finish().unwrap();
	assert_eq!(log.load_clone().unwrap()[0].action, GuardrailAction::Mask);
}

#[tokio::test]
async fn realtime_incremental_late_immutable_metadata_is_withheld_after_factual_mask() {
	for on_part in [false, true] {
		let mut h = Harness::new(guard(vec![], vec![rule("mask", "email", "blocked")]), B);
		send(&mut h.provider, &created("r"), false).await;
		send(
			&mut h.provider,
			&delta("r", "i", 0, "alice@example.com>"),
			false,
		)
		.await;
		let prefix = barrier(&mut h).await;
		assert!(appended(&prefix).contains("<EMAIL_ADDRESS>"));
		let metadata = if on_part {
			event(
				json!({"type":"response.content_part.done","response_id":"r","item_id":"i","output_index":0,"content_index":0,"part":{"type":"text","text":"alice@example.com>","annotations":[{"text":"private annotation"}]}}),
			)
		} else {
			let mut final_item = item("i", "alice@example.com>");
			final_item["extra_content"] = json!({"google":{"thought_signature":"private signature"}});
			event(
				json!({"type":"response.output_item.done","response_id":"r","output_index":0,"item":final_item}),
			)
		};
		send(&mut h.provider, &metadata, false).await;
		let value: Value = serde_json::from_slice(&next(&mut h.client).await.payload).unwrap();
		assert_eq!(value["type"], "error");
		assert_eq!(value["error"]["code"], "response_inspection_failed");
		for private in [
			"alice@example.com",
			"private annotation",
			"private signature",
		] {
			assert!(!value.to_string().contains(private));
		}
		h.stop().await;
		assert_outcomes(&h, &[GuardrailAction::Mask]);
	}
}

#[tokio::test]
async fn realtime_incremental_cancel_actual_pending_card_and_phone_keeps_no_speculative_verdict() {
	use std::future::Future;
	use std::task::{Context, Poll};

	use super::realtime_response::RealtimeResponses;
	use crate::llm::policy::realtime_sequence::phone_evaluated_rows;
	for detector in ["creditCard", "phoneNumber"] {
		let source = if detector == "creditCard" {
			format!("{}>", "4000-5000-6000-3000-1000-".repeat(400))
		} else {
			" 1 1 1 1>".to_owned()
		};
		let oracle = complete(&[rule("mask", detector, "blocked")], &[&source]).await;
		assert_eq!(
			oracle.fields.as_slice(),
			std::slice::from_ref(&source),
			"the actual complete recognizer sees no match"
		);
		let mut observed = false;
		'alignment: for stages in 1..=12 {
			for padding in 0..8 {
				// Replay the same genuine process call to inspect a later yield
				// after ending its mutable borrow, never a fabricated pending job.
				for target_poll in 1..=8 {
					let client = crate::test_helpers::policy_client();
					let log = GuardrailLog::default();
					let policy = guard(vec![], vec![rule("mask", detector, "blocked"); stages]);
					let mut state = RealtimeResponses::new(
						&policy,
						&client,
						&::http::HeaderMap::new(),
						None,
						log.clone(),
						B,
					);
					let start = created("r");
					state.process(&start, wire_value(&start)).await.unwrap();
					let value = delta("r", "i", 0, &format!("{}{source}", "!".repeat(padding)));
					let raw = wire_value(&value);
					let mut process = Box::pin(state.process(&value, raw));
					let mut cx = Context::from_waker(futures_util::task::noop_waker_ref());
					let mut pending = false;
					let mut rows = 0;
					for _ in 0..target_poll {
						let before = phone_evaluated_rows();
						let polled = process.as_mut().poll(&mut cx);
						rows = phone_evaluated_rows() - before;
						assert!(
							rows <= 1,
							"one owner poll cannot evaluate multiple Phone rows"
						);
						match polled {
							Poll::Pending => pending = true,
							Poll::Ready(Ok(_)) => {
								pending = false;
								break;
							},
							Poll::Ready(Err(error)) => {
								panic!("valid cancellation fixture failed admission: {error}")
							},
						}
					}
					drop(process);
					let actual = if detector == "creditCard" {
						state.has_pending_card()
					} else {
						rows == 1 && state.has_phone_workspace()
					};
					if actual {
						assert!(
							pending,
							"observed job belongs to a suspended real process call"
						);
						observed = true;
					}
					drop(state);
					assert!(log.load_clone().unwrap_or_default().is_empty());
					for action in [
						GuardrailAction::Allow,
						GuardrailAction::Mask,
						GuardrailAction::Reject,
					] {
						assert_eq!(
							client
								.inputs
								.metrics
								.guardrail_checks
								.get_or_create(&GuardrailLabels {
									phase: GuardrailPhase::Response,
									action
								})
								.get(),
							0
						);
					}
					if observed {
						break 'alignment;
					}
					// Completion occurs at this same ordinal on a fresh replay too.
					// Never repoll a completed future or search impossible later yields.
					if !pending {
						break;
					}
				}
			}
		}
		assert!(
			observed,
			"no actual pending {detector} work was observed; do not infer cancellation coverage from a counter alone"
		);
	}
}

#[tokio::test]
async fn realtime_incremental_large_simple_event_yields_across_internal_feed_chunks() {
	use std::sync::Arc;
	use std::sync::atomic::{AtomicBool, Ordering};

	use super::realtime_response::RealtimeResponses;
	let mut two_stage_guard = rule("mask", "ssn", "blocked");
	two_stage_guard["regex"]["rules"] = json!([{"builtin":"ssn"},{"builtin":"ssn"}]);
	let policy = guard(vec![], vec![two_stage_guard]);
	let client = crate::test_helpers::policy_client();
	let log = GuardrailLog::default();
	let mut state = RealtimeResponses::new(
		&policy,
		&client,
		&::http::HeaderMap::new(),
		None,
		log.clone(),
		B,
	);
	let mut added = item("i", "");
	added["status"] = json!("in_progress");
	for value in [
		created("r"),
		event(
			json!({"type":"response.output_item.added","response_id":"r","output_index":0,"item":added}),
		),
	] {
		state.process(&value, wire_value(&value)).await.unwrap();
	}
	let source = "safe !".repeat(8192);
	assert_eq!(source.len(), 49_152);
	let value = delta("r", "i", 0, &source);
	assert!(serde_json::to_vec(&value).unwrap().len() < B);
	let ran = Arc::new(AtomicBool::new(false));
	let task_ran = ran.clone();
	let ready_task = tokio::spawn(async move {
		task_ran.store(true, Ordering::SeqCst);
	});
	assert!(
		!ran.load(Ordering::SeqCst),
		"current-thread task has not yielded before inspection"
	);
	// Two SSN stages perform more than 32 cumulative steps over 12 input chunks,
	// while each chunk stays below the yield threshold. There is no incidental
	// Phone-row or Card-drain yield: ordinary work credit must span chunks.
	let directives = state.process(&value, wire_value(&value)).await.unwrap();
	assert!(
		ran.load(Ordering::SeqCst),
		"large simple event completed without scheduling the ready peer task"
	);
	ready_task.await.unwrap();
	let mut values = forwarded(directives).await;
	let terminal = done("r", vec![item("i", &source)]);
	values.extend(
		forwarded(
			state
				.process(&terminal, wire_value(&terminal))
				.await
				.unwrap(),
		)
		.await,
	);
	assert_eq!(appended(&values), source);
	assert_eq!(terminal_text(&values, "r"), source);
	state.finish().unwrap();
	assert_eq!(log.load_clone().unwrap()[0].action, GuardrailAction::Allow);
}

#[tokio::test]
async fn realtime_incremental_repeated_early_copies_share_suffix_but_each_gets_a_full_marker() {
	use super::realtime_response::{Directive, RealtimeResponses};
	let rules = vec![rule("mask", "email", "blocked")];
	let expected = complete(&rules, &["a@b.c>"]).await;
	assert_eq!(expected.fields, ["<EMAIL_ADDRESS>>"]);
	let client = crate::test_helpers::policy_client();
	let log = GuardrailLog::default();
	let policy = guard(vec![], rules);
	let mut state = RealtimeResponses::new(
		&policy,
		&client,
		&::http::HeaderMap::new(),
		None,
		log.clone(),
		B,
	);
	let mut empty = item("i", "");
	empty["status"] = json!("in_progress");
	empty["content"] = json!([]);
	for value in [
		created("r"),
		event(
			json!({"type":"response.output_item.added","response_id":"r","output_index":0,"item":empty}),
		),
	] {
		let values = forwarded(state.process(&value, wire_value(&value)).await.unwrap()).await;
		assert_eq!(
			values,
			[value],
			"bootstrap has no held text or prior forward credit"
		);
	}
	let mut copies = Vec::new();
	let mut held_raw = 0usize;
	for index in 0..8 {
		let mut early = item("i", "a");
		early["status"] = json!("in_progress");
		let value =
			event(json!({"type":"conversation.item.added","item":early,"metadata":{"copy":index}}));
		let raw = wire_value(&value);
		held_raw += raw.len();
		let directives = state.process(&value, raw).await.unwrap();
		assert!(
			directives.is_empty(),
			"one-byte unresolved prefix must remain held"
		);
		copies.push(value);
	}
	let incoming = delta("r", "i", 0, "@b.c>");
	let incoming_raw = wire_value(&incoming);
	// This is a per-process ownership bound. Repeated snapshots each contain one
	// source byte yet must each receive the complete 15-byte replacement. JSON
	// envelopes mean this is not a claim that total wire expands fifteenfold.
	let max_marker_len = "<EMAIL_ADDRESS>".len();
	assert_eq!(max_marker_len, 15);
	let fixed_limit = max_marker_len * (held_raw + incoming_raw.len()) + 10 * (copies.len() + 1);
	let directives = state.process(&incoming, incoming_raw).await.unwrap();
	let returned_bytes = directives
		.iter()
		.map(|directive| match directive {
			Directive::Forward(raw) => raw.len(),
			_ => panic!("valid positive Mask fixture must not reject or cancel"),
		})
		.sum::<usize>();
	assert_eq!(state.forward_budget(), (fixed_limit, returned_bytes));
	assert!(
		returned_bytes > held_raw,
		"every earlier copy acquired a whole marker"
	);
	assert!(
		returned_bytes <= fixed_limit,
		"actual returned frames exceed fixed initial ownership allowance"
	);
	let values = forwarded(directives).await;
	for original in &copies {
		let actual = values
			.iter()
			.find(|value| value["event_id"] == original["event_id"])
			.unwrap();
		let mut sanitized = original.clone();
		sanitized["item"]["content"][0]["text"] = json!("<EMAIL_ADDRESS>");
		assert_eq!(actual, &sanitized);
	}
	assert_eq!(
		values
			.iter()
			.filter(|value| value["type"] == "conversation.item.added")
			.count(),
		copies.len()
	);
	assert_eq!(appended(&values), ">");
	assert_eq!(
		format!("<EMAIL_ADDRESS>{}", appended(&values)),
		expected.fields[0]
	);
	let terminal = done("r", vec![item("i", "a@b.c>")]);
	let final_values = forwarded(
		state
			.process(&terminal, wire_value(&terminal))
			.await
			.unwrap(),
	)
	.await;
	assert_eq!(terminal_text(&final_values, "r"), expected.fields[0]);
	state.finish().unwrap();
	assert_eq!(
		client
			.inputs
			.metrics
			.guardrail_checks
			.get_or_create(&GuardrailLabels {
				phase: GuardrailPhase::Response,
				action: GuardrailAction::Mask
			})
			.get(),
		1,
		"early snapshots remain one semantic response scope"
	);
}
