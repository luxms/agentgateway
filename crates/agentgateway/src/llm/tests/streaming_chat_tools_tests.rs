//! Enabled tool-only guards use the T1 authored decoded-leaf reference.
use std::sync::{Arc, Mutex};

use futures_util::StreamExt;
use tokio::sync::oneshot;

use super::buffered_chat_tools_tests::{
	B, arguments, call, canonical, choice, event, oracle, parsed, tool, transcript, wire,
	without_arguments,
};
use super::buffered_messages_tests::{bytewise, input};
use super::buffered_responses_tests::actions;
use super::*;
use crate::llm::policy::{ResponseGuard, StreamingResponseGuardPlan, VerifiedBuiltinSequence};
use crate::proxy::httpproxy::PolicyClient;
use crate::store::LLMResponsePolicies;
use crate::telemetry::log::GuardrailLog;
use crate::telemetry::metrics::GuardrailAction;

#[derive(Clone, Default)]
pub(super) struct Errors(
	pub(super) Arc<Mutex<Vec<&'static str>>>,
	pub(super) Arc<Mutex<Vec<String>>>,
);
struct Observer(Errors);
impl agent_http::BodyObserver for Observer {
	fn on_error(&mut self, error: &crate::http::Error) {
		self.0.0.lock().unwrap().push("error");
		self.0.1.lock().unwrap().push(error.to_string());
	}
	fn on_frame(&mut self, frame: &http_body::Frame<Bytes>) {
		if frame
			.data_ref()
			.is_some_and(|data| String::from_utf8_lossy(data).contains("\"error\""))
		{
			self.0.0.lock().unwrap().push("error_frame");
		}
	}
}
impl Drop for Observer {
	fn drop(&mut self) {
		self.0.0.lock().unwrap().push("drop");
	}
}
struct Owner {
	log: GuardrailLog,
	seen: Arc<Mutex<Vec<Vec<GuardrailAction>>>>,
}
impl Drop for Owner {
	fn drop(&mut self) {
		self.seen.lock().unwrap().push(actions(&self.log));
	}
}
pub(super) async fn run(
	client: &PolicyClient,
	guards: Vec<ResponseGuard>,
	source: crate::http::RawBody,
	limit: usize,
	log: GuardrailLog,
	seen: Arc<Mutex<Vec<Vec<GuardrailAction>>>>,
) -> Response {
	let errors = Errors::default();
	let mut response = ::http::Response::builder()
		.header(::http::header::CONTENT_TYPE, "text/event-stream")
		.body(
			Body::new(source)
				.with_observer(Observer(errors.clone()))
				.with_drop_guard(Owner {
					log: log.clone(),
					seen,
				}),
		)
		.unwrap();
	response
		.extensions_mut()
		.insert(crate::http::BufferLimit::new(limit));
	let capability = VerifiedBuiltinSequence::from_tool_guards(&guards).unwrap();
	let mut response = custom_provider(custom::ProviderFormat::Completions)
		.process_streaming(
			client.clone(),
			llm_request_with_tokens(Some(2)),
			LLMResponsePolicies {
				prompt_guard: guards,
				streaming_prompt_guard: StreamingResponseGuardPlan::VerifiedChatToolSequence(capability),
				..Default::default()
			},
			None,
			LLMLogging {
				guardrails: log,
				..Default::default()
			},
			None,
			response,
		)
		.await
		.unwrap();
	response.extensions_mut().insert(errors);
	response
}
pub(super) fn rejected(bytes: &Bytes) -> Value {
	let events = parsed(bytes);
	let failures: Vec<_> = events.iter().filter(|v| v.get("error").is_some()).collect();
	assert_eq!(failures.len(), 1, "{events:?}");
	assert_eq!(events.last().unwrap(), failures[0]);
	assert_eq!(failures[0]["error"]["code"], "guardrail_intervention");
	assert!(!String::from_utf8_lossy(bytes).contains("[DONE]"));
	failures[0]["error"].clone()
}
pub(super) async fn output(
	client: &PolicyClient,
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
	let bytes = response.into_body().collect().await.unwrap().to_bytes();
	let outcomes = actions(&log);
	assert_eq!(
		seen.lock().unwrap().as_slice(),
		std::slice::from_ref(&outcomes)
	);
	(bytes, outcomes)
}
pub(super) fn raw(events: &[Value]) -> Bytes {
	let bytes = wire(events);
	bytes.slice(..bytes.len() - b"data: [DONE]\r\n\r\n".len())
}
pub(super) fn tail(events: &[Value]) -> Bytes {
	let bytes = raw(events);
	bytes.slice(raw(&[]).len()..)
}
pub(super) fn content(bytes: &Bytes) -> String {
	parsed(bytes)
		.iter()
		.flat_map(|v| v["choices"].as_array().into_iter().flatten())
		.filter_map(|c| c["delta"]["content"].as_str())
		.collect()
}
fn safe() -> Value {
	event(vec![
		json!({"index":9,"delta":{"role":"assistant","content":"safe prefix"},"finish_reason":"stop"}),
	])
}
pub(super) async fn read_until(body: &mut Body, bytes: &mut Vec<u8>, needle: &str) {
	tokio::time::timeout(Duration::from_secs(5), async {
		while !String::from_utf8_lossy(bytes).contains(needle) {
			bytes.extend_from_slice(
				&body
					.frame()
					.await
					.expect("expected tool progress")
					.unwrap()
					.into_data()
					.unwrap(),
			);
		}
	})
	.await
	.expect("must progress before provider resumes");
}

#[tokio::test]
async fn streaming_chat_tools_all_detectors_actions_and_json_cuts_match_t1_oracle() {
	let client = crate::test_helpers::policy_client();
	for (builtin, secret) in [
		("email", "alice@example.com"),
		("ssn", "123-45-6789"),
		("caSin", "123-456-789"),
		("creditCard", "4111-1111-1111-1111"),
		("phoneNumber", "212-555-0100"),
	] {
		let tree = json!({"nested":[{"value":secret}],"count":4,"nil":null});
		let encoded = serde_json::to_string(&tree).unwrap();
		for action in ["mask", "reject", "audit"] {
			let guards = vec![tool(action, builtin)];
			let (expected, wanted, reject) = oracle(&guards, canonical(tree.clone(), None)).await;
			for cut in 0..=encoded.len() {
				let values = transcript(&encoded, cut);
				let source = wire(&values);
				let (actual, outcomes) = output(
					&client,
					guards.clone(),
					if cut % 2 == 0 {
						vec![source.clone()]
					} else {
						bytewise(&source)
					},
					B,
				)
				.await;
				assert_eq!(outcomes, wanted, "{builtin}/{action}/{cut}");
				if reject.is_some() {
					assert_eq!(rejected(&actual)["message"], "native blocked");
					assert!(arguments(&actual).is_empty());
				} else {
					assert_eq!(
						serde_json::from_str::<Value>(&arguments(&actual)[&(0, 0)]).unwrap(),
						expected["choices"][0]["message"]["tool_calls"][0]["function"]["arguments"]
					);
					assert_eq!(
						without_arguments(parsed(&actual)),
						without_arguments(values)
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
async fn streaming_chat_tools_ordered_masks_and_audit_reject_match_buffered() {
	let client = crate::test_helpers::policy_client();
	let tree = json!({"email":"123456789@example.com"});
	let encoded = serde_json::to_string(&tree).unwrap();
	let source = wire(&transcript(&encoded, 12));
	for guards in [
		vec![
			tool("mask", "ssn"),
			tool("mask", "email"),
			tool("audit", "email"),
		],
		vec![tool("mask", "email"), tool("reject", "email")],
		vec![tool("audit", "email"), tool("reject", "ssn")],
		vec![
			tool("mask", "ssn"),
			tool("mask", "ssn"),
			tool("mask", "email"),
		],
	] {
		let (_, wanted, reject) = oracle(&guards, canonical(tree.clone(), None)).await;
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
		}
	}
}

#[tokio::test]
async fn streaming_chat_tools_keys_siblings_numbers_and_unicode_transport_remain_exact() {
	let client = crate::test_helpers::policy_client();
	let encoded = r#" { "18446744073709551617":18446744073709551617, "decimal":0.123456789012345678901234567890, "zero":-0, "key@example.com":"safe", "siblings":["alice@","example.com"], "emoji":"😀", "email":"alice\u0040example.com" } "#;
	let expected = encoded.replace(
		r#""email":"alice\u0040example.com""#,
		r#""email":"<EMAIL_ADDRESS>""#,
	);
	let values = transcript(encoded, encoded.find("😀").unwrap());
	let source = wire(&values);
	for cut in 0..=source.len() {
		let (actual, outcomes) = output(
			&client,
			vec![tool("mask", "email")],
			vec![source.slice(..cut), source.slice(cut..)],
			B,
		)
		.await;
		assert_eq!(arguments(&actual)[&(0, 0)], expected);
		assert_eq!(
			without_arguments(parsed(&actual)),
			without_arguments(values.clone())
		);
		assert_eq!(outcomes, [GuardrailAction::Mask]);
	}
	let mut values = transcript(
		r#"{"a":"alice@","b":"example.com","card":4111111111111111,"inner":"{\"email\":\"alice\\u0040example.com\"}"}"#,
		4,
	);
	values[0]["choices"][0]["delta"]["content"] = json!("messages@example.com");
	let source = wire(&values);
	let (actual, outcomes) = output(
		&client,
		vec![tool("mask", "email"), tool("mask", "creditCard")],
		bytewise(&source),
		B,
	)
	.await;
	assert_eq!(actual, source);
	assert_eq!(outcomes, [GuardrailAction::Allow, GuardrailAction::Allow]);
}

#[tokio::test]
async fn streaming_chat_tools_sparse_interleaved_calls_never_join_and_preserve_wire_positions() {
	let client = crate::test_helpers::policy_client();
	let values = vec![
		event(vec![
			choice(
				4,
				vec![
					call(9, r#"{"email":"alice@"#, true),
					call(2, r#"{"a":"alice@"#, true),
				],
				false,
			),
			choice(0, vec![call(9, r#"{"email":"bob@"#, true)], false),
		]),
		event(vec![
			choice(0, vec![call(9, r#"example.net"}"#, false)], true),
			choice(
				4,
				vec![
					call(2, r#"","b":"example.com"}"#, false),
					call(9, r#"example.com"}"#, false),
				],
				true,
			),
		]),
	];
	let (actual, outcomes) = output(
		&client,
		vec![tool("mask", "email")],
		bytewise(&wire(&values)),
		B,
	)
	.await;
	let args = arguments(&actual);
	assert_eq!(
		serde_json::from_str::<Value>(&args[&(0, 9)]).unwrap(),
		json!({"email":"<EMAIL_ADDRESS>"})
	);
	assert_eq!(
		serde_json::from_str::<Value>(&args[&(4, 9)]).unwrap(),
		json!({"email":"<EMAIL_ADDRESS>"})
	);
	assert_eq!(
		serde_json::from_str::<Value>(&args[&(4, 2)]).unwrap(),
		json!({"a":"alice@","b":"example.com"})
	);
	assert_eq!(
		without_arguments(parsed(&actual)),
		without_arguments(values)
	);
	assert_eq!(outcomes, [GuardrailAction::Mask]);
}

#[tokio::test]
async fn streaming_chat_tools_safe_prefix_progresses_but_parseable_arguments_wait_for_choice_finish()
 {
	let client = crate::test_helpers::policy_client();
	let (finish_send, finish_wait) = oneshot::channel();
	let (eof_send, eof_wait) = oneshot::channel();
	let stream = futures_util::stream::iter([Ok::<_, std::io::Error>(raw(&[
		safe(),
		event(vec![choice(
			0,
			vec![call(0, r#"{"email":"alice@example.com"}"#, true)],
			false,
		)]),
	]))])
	.chain(futures_util::stream::once(async move {
		finish_wait.await.unwrap();
		Ok(tail(&[event(vec![choice(0, vec![], true)])]))
	}))
	.chain(futures_util::stream::once(async move {
		eof_wait.await.unwrap();
		Ok(Bytes::from_static(b"data: [DONE]\n\n"))
	}));
	let log = GuardrailLog::default();
	let seen = Arc::new(Mutex::new(vec![]));
	let response = run(
		&client,
		vec![tool("mask", "email")],
		crate::http::RawBody::from_stream(stream),
		B,
		log.clone(),
		seen.clone(),
	)
	.await;
	let mut body = response.into_body();
	let mut bytes = vec![];
	read_until(&mut body, &mut bytes, "safe prefix").await;
	assert!(
		tokio::time::timeout(Duration::from_millis(25), async {
			while let Some(frame) = body.frame().await {
				bytes.extend_from_slice(&frame.unwrap().into_data().unwrap());
			}
		})
		.await
		.is_err()
	);
	assert!(arguments(&Bytes::copy_from_slice(&bytes)).is_empty());
	assert!(!String::from_utf8_lossy(&bytes).contains("alice"));
	finish_send.send(()).unwrap();
	read_until(&mut body, &mut bytes, "<EMAIL_ADDRESS>").await;
	assert!(!String::from_utf8_lossy(&bytes).contains("[DONE]"));
	eof_send.send(()).unwrap();
	bytes.extend_from_slice(&body.collect().await.unwrap().to_bytes());
	assert_eq!(
		serde_json::from_str::<Value>(&arguments(&Bytes::from(bytes))[&(0, 0)]).unwrap(),
		json!({"email":"<EMAIL_ADDRESS>"})
	);
	assert_eq!(actions(&log), [GuardrailAction::Mask]);
	assert_eq!(*seen.lock().unwrap(), [vec![GuardrailAction::Mask]]);
}

#[tokio::test]
async fn streaming_chat_tools_done_without_choice_finish_waits_for_true_eof() {
	let client = crate::test_helpers::policy_client();
	let (release, wait) = oneshot::channel();
	let values = vec![
		safe(),
		event(vec![choice(
			0,
			vec![call(0, r#"{"email":"alice@example.com"}"#, true)],
			false,
		)]),
	];
	let stream = futures_util::stream::iter([Ok::<_, std::io::Error>(wire(&values))]).chain(
		futures_util::stream::once(async move {
			wait.await.unwrap();
			Ok(Bytes::new())
		}),
	);
	let log = GuardrailLog::default();
	let response = run(
		&client,
		vec![tool("mask", "email")],
		crate::http::RawBody::from_stream(stream),
		B,
		log.clone(),
		Arc::new(Mutex::new(vec![])),
	)
	.await;
	let mut body = response.into_body();
	let mut bytes = vec![];
	read_until(&mut body, &mut bytes, "safe prefix").await;
	assert!(
		tokio::time::timeout(Duration::from_millis(25), async {
			while let Some(frame) = body.frame().await {
				bytes.extend_from_slice(&frame.unwrap().into_data().unwrap());
			}
		})
		.await
		.is_err()
	);
	assert!(arguments(&Bytes::copy_from_slice(&bytes)).is_empty());
	assert!(!String::from_utf8_lossy(&bytes).contains("[DONE]"));
	assert!(actions(&log).is_empty());
	release.send(()).unwrap();
	bytes.extend_from_slice(&body.collect().await.unwrap().to_bytes());
	assert_eq!(
		serde_json::from_str::<Value>(&arguments(&Bytes::from(bytes))[&(0, 0)]).unwrap(),
		json!({"email":"<EMAIL_ADDRESS>"})
	);
	assert_eq!(actions(&log), [GuardrailAction::Mask]);
}

#[tokio::test]
async fn streaming_chat_tools_later_signed_choice_preserves_earlier_mask_rejection_priority() {
	let client = crate::test_helpers::policy_client();
	let before = vec![
		event(vec![choice(
			0,
			vec![call(0, r#"{"ssn":"123-45-6789"}"#, true)],
			true,
		)]),
		event(vec![choice(
			1,
			vec![call(0, r#"{"email":"alice@example.com"}"#, true)],
			true,
		)]),
	];
	let mut signed = call(0, r#"{"ssn":"123-45-6789"}"#, true);
	signed["extra_content"] = json!({"google":{"thought_signature":"opaque"}});
	let after = vec![event(vec![choice(2, vec![signed], true)])];
	let (release, wait) = oneshot::channel();
	let stream = futures_util::stream::iter([Ok::<_, std::io::Error>(raw(&before))]).chain(
		futures_util::stream::once(async move {
			wait.await.unwrap();
			Ok(Bytes::from(
				[tail(&after), Bytes::from_static(b"data: [DONE]\n\n")].concat(),
			))
		}),
	);
	let mut first = tool("mask", "ssn");
	first.rejection.body = Bytes::from_static(b"earlier signed tool wins");
	let log = GuardrailLog::default();
	let response = run(
		&client,
		vec![first, tool("reject", "email")],
		crate::http::RawBody::from_stream(stream),
		B,
		log.clone(),
		Arc::new(Mutex::new(vec![])),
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
	release.send(()).unwrap();
	bytes.extend_from_slice(&body.collect().await.unwrap().to_bytes());
	assert_eq!(
		rejected(&Bytes::from(bytes))["message"],
		"earlier signed tool wins"
	);
	assert_eq!(actions(&log), [GuardrailAction::Reject]);
}

#[tokio::test]
async fn streaming_chat_tools_cancel_before_commit_has_no_speculative_mask_and_after_commit_keeps_one()
 {
	let client = crate::test_helpers::policy_client();
	for prepared in [false, true] {
		let values = vec![
			safe(),
			event(vec![choice(
				0,
				vec![call(0, r#"{"email":"alice@example.com"}"#, true)],
				prepared,
			)]),
		];
		let source = crate::http::RawBody::from_stream(
			futures_util::stream::iter([Ok::<_, std::io::Error>(raw(&values))])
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
		read_until(
			&mut body,
			&mut bytes,
			if prepared {
				"<EMAIL_ADDRESS>"
			} else {
				"safe prefix"
			},
		)
		.await;
		if !prepared {
			assert!(
				tokio::time::timeout(Duration::from_millis(25), async {
					while let Some(frame) = body.frame().await {
						bytes.extend_from_slice(&frame.unwrap().into_data().unwrap());
					}
				})
				.await
				.is_err()
			);
			assert!(arguments(&Bytes::copy_from_slice(&bytes)).is_empty());
		}
		assert!(seen.lock().unwrap().is_empty());
		drop(body);
		let expected = if prepared {
			vec![GuardrailAction::Mask]
		} else {
			vec![]
		};
		assert_eq!(actions(&log), expected);
		assert_eq!(*seen.lock().unwrap(), [expected]);
	}
}

pub(super) fn inspection_error(bytes: &Bytes) {
	let events = parsed(bytes);
	let errors: Vec<_> = events.iter().filter(|v| v.get("error").is_some()).collect();
	assert_eq!(errors.len(), 1, "{events:?}");
	assert_eq!(events.last().unwrap(), errors[0]);
	assert_eq!(errors[0]["error"]["code"], "response_inspection_failed");
	assert!(!String::from_utf8_lossy(bytes).contains("[DONE]"));
}

#[tokio::test]
async fn streaming_chat_tools_shared_event_commit_is_atomic_and_hol_budget_fails_closed() {
	let client = crate::test_helpers::policy_client();
	for mode in ["shared_invalid", "duplicate", "truncated", "oversized_hol"] {
		let mut values = vec![safe()];
		match mode {
			"shared_invalid" => values.push(event(vec![choice(
				0,
				vec![
					call(0, r#"{"email":"alice@example.com"}"#, true),
					call(1, r#"{"bad":"unfinished"#, true),
				],
				true,
			)])),
			"duplicate" => values.extend(transcript(
				r#"{"a":"safe","\u0061":"secret@example.com"}"#,
				10,
			)),
			"truncated" => values.push(event(vec![choice(
				0,
				vec![call(0, r#"{"email":"alice@"#, true)],
				true,
			)])),
			_ => {
				values.push(event(vec![choice(
					0,
					vec![call(0, r#"{"email":"alice@"#, true)],
					false,
				)]));
				for _ in 0..40 {
					values.push(event(vec![
						json!({"index":1,"delta":{"content":"later harmless text ".repeat(8)},"finish_reason":null}),
					]));
				}
				values.push(event(vec![choice(
					0,
					vec![call(0, r#"example.com"}"#, false)],
					true,
				)]));
				values.push(event(vec![choice(1, vec![], true)]));
			},
		}
		let log = GuardrailLog::default();
		let seen = Arc::new(Mutex::new(vec![]));
		let response = run(
			&client,
			vec![tool("mask", "email")],
			input(
				values
					.iter()
					.map(|v| tail(std::slice::from_ref(v)))
					.chain(std::iter::once(Bytes::from_static(b"data: [DONE]\n\n")))
					.collect(),
			),
			if mode == "oversized_hol" { 1024 } else { B },
			log.clone(),
			seen.clone(),
		)
		.await;
		let errors = response.extensions().get::<Errors>().unwrap().clone();
		let actual = response
			.into_body()
			.collect()
			.await
			.expect("inspection error must be delivered before clean EOF")
			.to_bytes();
		inspection_error(&actual);
		assert_eq!(content(&actual), "safe prefix");
		assert!(arguments(&actual).is_empty());
		assert!(!String::from_utf8_lossy(&actual).contains("alice"));
		assert!(actions(&log).is_empty());
		assert_eq!(*seen.lock().unwrap(), [vec![]]);
		assert_eq!(*errors.0.lock().unwrap(), ["error", "error_frame", "drop"]);
		if mode == "oversized_hol" {
			assert!(
				errors
					.1
					.lock()
					.unwrap()
					.iter()
					.any(|e| e.contains("budget") || e.contains("limit")),
				"must hit a bounded retention constraint"
			);
		}
	}
}

#[tokio::test]
async fn streaming_chat_tools_trailers_do_not_seal_unfinished_arguments_or_hide_errors() {
	let client = crate::test_helpers::policy_client();
	for late_error in [false, true] {
		let mut trailers = HeaderMap::new();
		trailers.insert("x-end", ::http::HeaderValue::from_static("yes"));
		let values = vec![
			safe(),
			event(vec![choice(
				0,
				vec![call(0, r#"{"email":"alice@example.com"}"#, true)],
				false,
			)]),
		];
		let mut frames = vec![
			Ok(http_body::Frame::data(raw(&values))),
			Ok(http_body::Frame::trailers(trailers)),
		];
		frames.push(if late_error {
			Err(crate::http::Error::new(std::io::Error::other(
				"late upstream failure",
			)))
		} else {
			Ok(http_body::Frame::data(Bytes::from_static(
				b"data: [DONE]\n\n",
			)))
		});
		let log = GuardrailLog::default();
		let response = run(
			&client,
			vec![tool("mask", "email")],
			crate::http::RawBody::new(http_body_util::StreamBody::new(futures_util::stream::iter(
				frames,
			))),
			B,
			log.clone(),
			Arc::new(Mutex::new(vec![])),
		)
		.await;
		let errors = response.extensions().get::<Errors>().unwrap().clone();
		let actual = response.into_body().collect().await.unwrap().to_bytes();
		inspection_error(&actual);
		assert!(arguments(&actual).is_empty());
		assert!(actions(&log).is_empty());
		assert_eq!(*errors.0.lock().unwrap(), ["error", "error_frame", "drop"]);
	}
}

#[tokio::test]
async fn streaming_chat_tools_closed_calls_retire_before_cumulative_arguments_exceed_budget() {
	const LIMIT: usize = 4096;
	const CALLS: usize = 16;
	let client = crate::test_helpers::policy_client();
	let email = format!("{}@b.c", "a".repeat(400));
	let encoded = serde_json::to_string(&json!({"email":email})).unwrap();
	assert!(encoded.len() * CALLS > LIMIT);
	let values: Vec<_> = (0..CALLS)
		.map(|index| {
			event(vec![choice(
				index as u32,
				vec![call(0, &encoded, true)],
				true,
			)])
		})
		.collect();
	let frames: Vec<_> = values
		.iter()
		.map(|value| tail(std::slice::from_ref(value)))
		.collect();
	assert!(frames.iter().all(|frame| frame.len() < LIMIT));
	let (release, wait) = oneshot::channel();
	let source = crate::http::RawBody::from_stream(
		futures_util::stream::iter(frames.into_iter().map(Ok::<_, std::io::Error>)).chain(
			futures_util::stream::once(async move {
				wait.await.unwrap();
				Ok(Bytes::from_static(b"data: [DONE]\n\n"))
			}),
		),
	);
	let log = GuardrailLog::default();
	let seen = Arc::new(Mutex::new(vec![]));
	let response = run(
		&client,
		vec![tool("mask", "email")],
		source,
		LIMIT,
		log.clone(),
		seen.clone(),
	)
	.await;
	let mut body = response.into_body();
	let mut bytes = vec![];
	tokio::time::timeout(Duration::from_secs(5), async {
		while arguments(&Bytes::copy_from_slice(&bytes)).len() < CALLS {
			bytes.extend_from_slice(
				&body
					.frame()
					.await
					.expect("closed calls must retire and progress")
					.unwrap()
					.into_data()
					.unwrap(),
			);
		}
	})
	.await
	.expect("cumulative tool text must not become a whole-response archive");
	assert!(!String::from_utf8_lossy(&bytes).contains("[DONE]"));
	assert!(seen.lock().unwrap().is_empty());
	let emitted = Bytes::copy_from_slice(&bytes);
	assert_eq!(
		without_arguments(parsed(&emitted)),
		without_arguments(values)
	);
	let calls = arguments(&emitted);
	for index in 0..CALLS {
		assert_eq!(
			serde_json::from_str::<Value>(&calls[&(index as u64, 0)]).unwrap(),
			json!({"email":"<EMAIL_ADDRESS>"})
		);
	}
	assert!(!String::from_utf8_lossy(&bytes).contains(&"a".repeat(20)));
	release.send(()).unwrap();
	bytes.extend_from_slice(&body.collect().await.unwrap().to_bytes());
	assert!(String::from_utf8_lossy(&bytes).contains("[DONE]"));
	assert_eq!(actions(&log), [GuardrailAction::Mask]);
	assert_eq!(*seen.lock().unwrap(), [vec![GuardrailAction::Mask]]);
}

#[tokio::test]
async fn streaming_chat_tools_leaf_output_allowance_does_not_reduce_independent_scanner_budget() {
	const LIMIT: usize = 1024;
	let client = crate::test_helpers::policy_client();
	let tree = json!({"a":"a".repeat(500),"b":"b".repeat(500)});
	let encoded = serde_json::to_string(&tree).unwrap();
	assert_eq!(encoded.len(), 1015);
	assert!(500 * 2 + "a".len() + "b".len() <= LIMIT);
	let values = transcript(&encoded, 508);
	let frames: Vec<_> = values
		.iter()
		.map(|value| tail(std::slice::from_ref(value)))
		.collect();
	assert!(frames.iter().all(|frame| frame.len() <= LIMIT));
	let original = Bytes::from([frames.concat(), b"data: [DONE]\n\n".to_vec()].concat());
	assert!(
		original.len() > LIMIT,
		"this is incremental wire, not same-B Buffered admission"
	);
	assert!(original.len() <= 4 * LIMIT + 8);
	// The second 500-byte leaf leaves a 522-byte output allowance for the first.
	// That limit belongs to the decoded result, not its independently bounded
	// finite scanner's queued source, retained tail, and temporary scan context.
	let (actual, outcomes) = output(
		&client,
		vec![tool("mask", "ssn")],
		frames
			.into_iter()
			.chain(std::iter::once(Bytes::from_static(b"data: [DONE]\n\n")))
			.collect(),
		LIMIT,
	)
	.await;
	assert_eq!(actual, original);
	assert_eq!(arguments(&actual)[&(0, 0)], encoded);
	assert_eq!(
		serde_json::from_str::<Value>(&arguments(&actual)[&(0, 0)]).unwrap(),
		tree
	);
	assert_eq!(outcomes, [GuardrailAction::Allow]);
}

#[tokio::test]
async fn streaming_chat_tools_all_json_root_kinds_match_decoded_reference() {
	let client = crate::test_helpers::policy_client();
	for (name, encoded) in [
		("null", "null"),
		("true", "true"),
		("false", "false"),
		("number", "42"),
		("large_integer", "18446744073709551617"),
		("precise_decimal", "0.123456789012345678901234567890"),
		("empty_object", "{}"),
		("empty_array", "[]"),
		("empty_string", r#""""#),
		("escaped_string", r#""alice\u0040example.com""#),
		(
			"array_values",
			r#"["alice\u0040example.com","safe",null,7]"#,
		),
	] {
		let authored_tree: Value = serde_json::from_str(encoded).unwrap();
		for action in ["mask", "reject", "audit"] {
			let guards = vec![tool(action, "email")];
			let (expected, wanted, rejection) =
				oracle(&guards, canonical(authored_tree.clone(), None)).await;
			if !matches!(name, "escaped_string" | "array_values") {
				assert_eq!(wanted, [GuardrailAction::Allow], "{name}/{action}");
				assert!(rejection.is_none(), "{name}/{action}");
			}
			// The cut deliberately includes incomplete scalar/root syntax. The
			// chosen root is inspected only after the surrounding choice finishes.
			let values = transcript(encoded, encoded.len() / 2);
			let original = wire(&values);
			let (actual, outcomes) = output(&client, guards, bytewise(&original), B).await;
			assert_eq!(outcomes, wanted, "{name}/{action}");
			if rejection.is_some() {
				assert_eq!(rejected(&actual)["message"], "native blocked");
				assert!(arguments(&actual).is_empty(), "{name}/{action}");
				continue;
			}
			let arguments = arguments(&actual);
			let rendered = &arguments[&(0, 0)];
			if outcomes == [GuardrailAction::Mask] {
				assert_eq!(
					serde_json::from_str::<Value>(rendered).unwrap(),
					expected["choices"][0]["message"]["tool_calls"][0]["function"]["arguments"],
					"{name}/{action}",
				);
				assert_eq!(
					without_arguments(parsed(&actual)),
					without_arguments(values),
					"{name}/{action}",
				);
			} else {
				// Raw equality, not Value equality, proves that large numbers and
				// precise decimals were not rounded or reformatted on this path.
				assert_eq!(rendered, encoded, "{name}/{action}");
				assert_eq!(actual, original, "{name}/{action}");
			}
		}
	}
}
