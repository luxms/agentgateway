use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use agent_llm::ResponseType as _;
use agent_llm::parse::sse_decoder::{SseDecoder, SseFrame};
use serde_json::{Value, json};

use super::*;

fn event(choices: Value) -> Bytes {
	Bytes::from(format!(
		"data: {}\n\n",
		json!({
			"id": "chat-buffered", "model": "test-model", "object": "chat.completion.chunk",
			"choices": choices, "vendor_metadata": {"retained": true}
		})
	))
}

fn delta(index: u64, content: &str) -> Bytes {
	event(json!([{"index": index, "delta": {"content": content}}]))
}

fn finish(indices: &[u64]) -> Bytes {
	event(Value::Array(
		indices
			.iter()
			.map(|index| {
				json!({
					"index": index, "delta": {}, "finish_reason": "stop"
				})
			})
			.collect(),
	))
}

fn raw(chunks: Vec<Bytes>) -> agent_http::RawBody {
	agent_http::RawBody::from_stream(futures_util::stream::iter(
		chunks.into_iter().map(Ok::<_, std::io::Error>),
	))
}

async fn from_chunks(chunks: Vec<Bytes>, limit: usize) -> Result<BufferedChat, crate::http::Error> {
	let mut body = raw(chunks);
	collect(&mut body, limit).await
}

fn splits(wire: &Bytes) -> Vec<Vec<Bytes>> {
	let mut chunks: Vec<_> = (0..=wire.len())
		.map(|at| vec![wire.slice(..at), wire.slice(at..)])
		.collect();
	chunks.push((0..wire.len()).map(|at| wire.slice(at..at + 1)).collect());
	chunks
}

fn decoded_events(wire: &Bytes) -> Vec<Value> {
	let mut decoder = SseDecoder::new(wire.len().max(1));
	let mut input = bytes::BytesMut::from(wire.as_ref());
	let mut events = Vec::new();
	while let Some(frame) = decoder.decode_eof(&mut input).unwrap() {
		match frame {
			SseFrame::Event(data) if data.as_ref() != b"[DONE]" => {
				events.push(serde_json::from_slice(&data).unwrap())
			},
			SseFrame::Event(_) => {},
			SseFrame::TooLarge => panic!("replayed event unexpectedly exceeds complete wire length"),
		}
	}
	events
}

fn canonical_fields(buffered: &BufferedChat) -> std::collections::BTreeMap<u64, Value> {
	buffered
		.response
		.choices
		.iter()
		.map(|choice| {
			(
				choice.rest["index"].as_u64().unwrap(),
				serde_json::to_value(&choice.message).unwrap(),
			)
		})
		.collect()
}

#[tokio::test]
async fn canonical_fields_are_invariant_under_transport_and_delta_segmentation() {
	let mut baseline = None;
	for divided in [false, true] {
		let mut events = if divided {
			vec![
				event(
					json!([{"index": 8, "delta": {"content": "Привет ", "reasoning": "first ", "reasoning_content": "thought ", "refusal": "no "}}]),
				),
				delta(2, "other"),
				event(
					json!([{"index": 8, "delta": {"content": "alice@example.com", "reasoning": "second", "reasoning_content": "again", "refusal": "thanks"}}]),
				),
			]
		} else {
			vec![event(json!([
				{"index": 2, "delta": {"content": "other"}},
				{"index": 8, "delta": {"content": "Привет alice@example.com", "reasoning": "first second", "reasoning_content": "thought again", "refusal": "no thanks"}}
			]))]
		};
		events.extend([finish(&[2, 8]), Bytes::from_static(b"data: [DONE]\n\n")]);
		let wire = Bytes::from(events.concat());
		for chunks in splits(&wire) {
			let buffered = from_chunks(chunks, 8192).await.unwrap();
			let fields = canonical_fields(&buffered);
			assert_eq!(fields[&8]["content"], "Привет alice@example.com");
			assert_eq!(fields[&8]["reasoning"], "first second");
			assert_eq!(fields[&8]["reasoning_content"], "thought again");
			assert_eq!(fields[&8]["refusal"], "no thanks");
			assert_eq!(fields[&2]["content"], "other");
			if let Some(expected) = &baseline {
				assert_eq!(&fields, expected);
			} else {
				baseline = Some(fields);
			}
			assert_eq!(buffered.replay().unwrap().bytes, wire);
		}
	}
}

#[tokio::test]
async fn changed_fields_coalesce_once_without_mutating_unrelated_content() {
	let wire = Bytes::from([
		event(json!([{"index": 4, "delta": {"role": "assistant", "content": "ali", "reasoning": "unchanged"}}])),
		delta(1, "safe"), delta(4, "ce@example.com"), finish(&[4, 1]),
		Bytes::from_static(b"data: [DONE]\n\n"),
	].concat());
	let mut buffered = from_chunks(vec![wire], 8192).await.unwrap();
	let replacement = "<masked> \"quoted\" \\ slash\n世界";
	buffered.response.visit_text_mut(&mut |_, text| {
		if text == "alice@example.com" {
			*text = replacement.into();
		}
	});
	let replay = buffered.replay().unwrap();
	let events = decoded_events(&replay.bytes);
	let mut fragments = Vec::new();
	let mut safe = String::new();
	for event in &events {
		assert_eq!(event["vendor_metadata"]["retained"], true);
		for choice in event["choices"].as_array().unwrap() {
			if let Some(content) = choice["delta"]["content"].as_str() {
				match choice["index"].as_u64().unwrap() {
					4 => fragments.push(content.to_owned()),
					1 => safe.push_str(content),
					_ => unreachable!(),
				}
			}
		}
	}
	assert_eq!(fragments, [replacement, ""]);
	assert_eq!(safe, "safe");
	assert_eq!(events[0]["choices"][0]["delta"]["reasoning"], "unchanged");
	assert_eq!(events[0]["choices"][0]["delta"]["role"], "assistant");
	assert!(!String::from_utf8_lossy(&replay.bytes).contains("alice@example.com"));
}

#[tokio::test]
async fn control_headers_multiline_data_and_bom_survive_rewriting() {
	for ending in ["\n", "\r", "\r\n"] {
		let wire = Bytes::from(format!(
			"\u{feff}: prefix{e}{e}event: message{e}id: 7{e}retry: 1{e}data: {{\"id\":\"chat-buffered\",\"model\":\"test-model\",{e}data: \"choices\":[{{\"index\":0,\"delta\":{{\"content\":\"alice@example.com\"}},\"finish_reason\":\"stop\"}}]}}{e}{e}: tail{e}{e}data: [DONE]",
			e = ending,
		));
		for chunks in splits(&wire) {
			let buffered = from_chunks(chunks, 8192).await.unwrap();
			assert_eq!(buffered.replay().unwrap().bytes, wire);
		}
		let mut buffered = from_chunks(vec![wire], 8192).await.unwrap();
		buffered.response.visit_text_mut(&mut |_, text| {
			if text.contains('@') {
				*text = "<EMAIL_ADDRESS>".into();
			}
		});
		let replay = buffered.replay().unwrap();
		assert!(replay.bytes.starts_with(b"\xef\xbb\xbf"));
		let text = std::str::from_utf8(&replay.bytes).unwrap();
		for preserved in [": prefix", "event: message", "id: 7", "retry: 1", ": tail"] {
			assert!(text.contains(preserved), "missing {preserved}");
		}
		assert_eq!(
			decoded_events(&replay.bytes)[0]["choices"][0]["delta"]["content"],
			"<EMAIL_ADDRESS>"
		);
		assert!(!text.contains("alice@example.com"));
	}
}

#[tokio::test]
async fn usage_finish_and_tool_payloads_remain_verbatim() {
	let tool = "{\"email\":\"outside-message-scope@example.com\"}";
	let wire = Bytes::from([
		event(json!([{"index": 0, "delta": {"content": "safe", "tool_calls": [{"index": 0, "function": {"name": "lookup", "arguments": tool}}]}}])),
		finish(&[0]),
		Bytes::from(format!("data: {}\n\n", json!({"id":"chat-buffered","model":"test-model","choices":[],"usage":{"prompt_tokens":1,"completion_tokens":2,"total_tokens":3}}))),
		Bytes::from_static(b"data: [DONE]\n\n"),
	].concat());
	let buffered = from_chunks(vec![wire.clone()], 8192).await.unwrap();
	assert_eq!(buffered.response.model, "test-model");
	assert_eq!(buffered.response.usage.as_ref().unwrap().total_tokens, 3);
	assert_eq!(buffered.response.choices[0].rest["finish_reason"], "stop");
	assert_eq!(buffered.replay().unwrap().bytes, wire);
}

#[tokio::test]
async fn unsupported_protected_shapes_and_invalid_identity_fail_without_echoing_content() {
	let secret = "private@example.com";
	for choice in [
		json!({"delta":{"content":secret}}),
		json!({"index":-1,"delta":{"content":secret}}),
		json!({"index":"0","delta":{"content":secret}}),
		json!({"index":0.5,"delta":{"content":secret}}),
		json!({"index":0,"delta":{"content":[{"type":"text","text":secret}]}}),
		json!({"index":0,"delta":{"reasoning_details":[{"type":"reasoning.text","text":secret}]}}),
		json!({"index":0,"delta":{"audio":{"transcript":secret}}}),
		json!({"index":0,"message":{"content":secret}}),
	] {
		let error = from_chunks(
			vec![
				event(json!([choice])),
				Bytes::from_static(b"data: [DONE]\n\n"),
			],
			8192,
		)
		.await
		.err()
		.expect("unsupported shape must fail");
		assert!(!error.to_string().contains(secret));
	}
}

#[tokio::test]
async fn definite_completion_forbids_later_content_or_conflicting_metadata() {
	for chunks in [
		vec![delta(0, "first"), finish(&[0]), delta(0, "later")],
		vec![
			delta(0, "first"),
			Bytes::from_static(b"data: [DONE]\n\n"),
			delta(0, "later"),
		],
		vec![
			delta(0, "first"),
			Bytes::from_static(
				b"data: {\"id\":\"different\",\"model\":\"test-model\",\"choices\":[]}\n\n",
			),
		],
		vec![
			delta(0, "first"),
			Bytes::from_static(
				b"data: {\"id\":\"chat-buffered\",\"model\":\"different\",\"choices\":[]}\n\n",
			),
		],
	] {
		assert!(from_chunks(chunks, 8192).await.is_err());
	}
}

#[tokio::test]
async fn total_wire_budget_uses_wire_bytes_and_checked_replay_growth() {
	let wire = Bytes::from(
		[
			delta(0, "a"),
			finish(&[0]),
			Bytes::from_static(b"data: [DONE]\n\n"),
		]
		.concat(),
	);
	assert!(
		from_chunks(vec![wire.clone()], wire.len() - 1)
			.await
			.is_err()
	);
	let buffered = from_chunks(vec![wire.clone()], wire.len()).await.unwrap();
	assert_eq!(buffered.replay().unwrap().bytes, wire);
	let mut buffered = from_chunks(vec![wire.clone()], wire.len()).await.unwrap();
	buffered.response.visit_text_mut(&mut |_, text| {
		*text = "\\\"\n".repeat(wire.len());
	});
	assert!(buffered.replay().is_err());
}

#[tokio::test]
async fn malformed_framing_and_json_fail_but_unterminated_done_is_valid() {
	for bad in [
		b"data: {invalid}\n\n".as_slice(),
		b"data: {\"choices\": []}\n",
		b"\xef\xbb",
	] {
		assert!(
			from_chunks(vec![Bytes::copy_from_slice(bad)], 8192)
				.await
				.is_err()
		);
	}
	let wire = Bytes::from(
		[
			delta(0, "safe"),
			finish(&[0]),
			Bytes::from_static(b"data: [DONE]"),
		]
		.concat(),
	);
	let buffered = from_chunks(vec![wire.clone()], 8192).await.unwrap();
	assert_eq!(buffered.replay().unwrap().bytes, wire);
}

struct OwnedBody {
	frames: std::collections::VecDeque<Result<http_body::Frame<Bytes>, crate::http::Error>>,
	dropped: Arc<AtomicBool>,
}
impl http_body::Body for OwnedBody {
	type Data = Bytes;
	type Error = crate::http::Error;
	fn poll_frame(
		mut self: std::pin::Pin<&mut Self>,
		_cx: &mut std::task::Context<'_>,
	) -> std::task::Poll<Option<Result<http_body::Frame<Bytes>, Self::Error>>> {
		std::task::Poll::Ready(self.frames.pop_front())
	}
}
impl Drop for OwnedBody {
	fn drop(&mut self) {
		self.dropped.store(true, Ordering::Relaxed);
	}
}

#[tokio::test]
async fn borrowed_collection_keeps_owner_alive_and_retains_trailers() {
	let wire = Bytes::from(
		[
			delta(0, "safe"),
			finish(&[0]),
			Bytes::from_static(b"data: [DONE]\n\n"),
		]
		.concat(),
	);
	let trailers = ::http::HeaderMap::from_iter([(
		::http::HeaderName::from_static("x-test"),
		::http::HeaderValue::from_static("retained"),
	)]);
	let dropped = Arc::new(AtomicBool::new(false));
	let mut body = OwnedBody {
		frames: vec![
			Ok(http_body::Frame::data(wire.clone())),
			Ok(http_body::Frame::trailers(trailers.clone())),
		]
		.into(),
		dropped: dropped.clone(),
	};
	let buffered = collect(&mut body, 8192).await.unwrap();
	assert!(!dropped.load(Ordering::Relaxed));
	let replay = buffered.replay().unwrap();
	assert_eq!(replay.bytes, wire);
	assert_eq!(replay.trailers, Some(trailers));
	assert!(!dropped.load(Ordering::Relaxed));
	drop(body);
	assert!(dropped.load(Ordering::Relaxed));
}

#[tokio::test]
async fn upstream_body_error_never_becomes_a_replay() {
	let mut body = OwnedBody {
		frames: vec![
			Ok(http_body::Frame::data(delta(0, "private@example.com"))),
			Err(crate::http::Error::new(std::io::Error::other(
				"upstream failed",
			))),
		]
		.into(),
		dropped: Arc::new(AtomicBool::new(false)),
	};
	assert!(collect(&mut body, 8192).await.is_err());
}

#[tokio::test]
async fn mutation_without_an_original_field_position_is_rejected() {
	let wire = Bytes::from(
		[
			event(json!([{"index":0,"delta":{"role":"assistant"}}])),
			finish(&[0]),
			Bytes::from_static(b"data: [DONE]\n\n"),
		]
		.concat(),
	);
	let mut buffered = from_chunks(vec![wire], 8192).await.unwrap();
	buffered.response.choices[0].message.content = Some("new content".to_owned().into());
	assert!(buffered.replay().is_err());
}

fn mask_rules(patterns: &[&str]) -> super::super::RegexRules {
	use super::super::{Action, RegexRule, RegexRules};
	RegexRules {
		action: Action::Mask,
		rules: patterns
			.iter()
			.map(|pattern| RegexRule::Regex {
				pattern: regex::Regex::new(pattern).unwrap(),
			})
			.collect::<Vec<_>>()
			.into(),
	}
}

#[test]
fn bounded_regex_checks_each_rule_before_a_later_rule_can_shrink_it() {
	use super::super::{Policy, RegexResult};
	use crate::telemetry::metrics::GuardrailPhase;
	// The first rule grows eight bytes into 64; the second would shrink it back to eight.
	// A final-result-only check would incorrectly permit the 64-byte intermediate allocation.
	let rules = mask_rules(&["a", "(?:<masked>)+"]);
	assert!(
		Policy::apply_prompt_guard_regex_with_limit(
			"aaaaaaaa",
			&rules,
			GuardrailPhase::Response,
			Some(8),
		)
		.is_err()
	);
	let result = Policy::apply_prompt_guard_regex_with_limit(
		"aaaaaaaa",
		&rules,
		GuardrailPhase::Response,
		Some(64),
	)
	.unwrap();
	assert!(matches!(result, Some(RegexResult::Mask(ref text)) if text == "<masked>"));
}

#[test]
fn bounded_regex_exact_fit_preserves_unicode_and_ignores_zero_width_mask_matches() {
	use super::super::{Policy, RegexResult};
	use crate::telemetry::metrics::GuardrailPhase;
	let original = "前 a 後";
	let expected = "前 <masked> 後";
	let rules = mask_rules(&["a"]);
	let result = Policy::apply_prompt_guard_regex_with_limit(
		original,
		&rules,
		GuardrailPhase::Response,
		Some(expected.len()),
	)
	.unwrap();
	assert!(matches!(result, Some(RegexResult::Mask(ref text)) if text == expected));
	assert!(
		Policy::apply_prompt_guard_regex_with_limit(
			original,
			&rules,
			GuardrailPhase::Response,
			Some(expected.len() - 1),
		)
		.is_err()
	);
	assert!(
		Policy::apply_prompt_guard_regex_with_limit(
			"前後",
			&mask_rules(&["a*"]),
			GuardrailPhase::Response,
			Some("前後".len()),
		)
		.unwrap()
		.is_none()
	);
}

#[test]
fn bounded_builtin_mask_coalesces_overlaps_with_correct_unicode_offsets() {
	use super::super::{Action, Builtin, Policy, RegexResult, RegexRule, RegexRules, pii};
	use crate::telemetry::metrics::GuardrailPhase;
	// SSN3 and SSN5 both match this exact synthetic span. The output needs one marker.
	let original = "前 123-45-6789 後";
	let matches = pii::recognizer(&*pii::SSN, original);
	assert!(matches.len() >= 2);
	assert_eq!(
		(matches[0].start, matches[0].end),
		(matches[1].start, matches[1].end)
	);
	let rules = RegexRules {
		action: Action::Mask,
		rules: vec![RegexRule::Builtin {
			builtin: Builtin::Ssn,
		}]
		.into(),
	};
	let result = Policy::apply_prompt_guard_regex_with_limit(
		original,
		&rules,
		GuardrailPhase::Response,
		Some(original.len()),
	)
	.unwrap();
	assert!(matches!(result, Some(RegexResult::Mask(ref text)) if text == "前 <SSN> 後"));
}

#[test]
fn bounded_response_mask_accounts_for_other_fields_and_commits_no_partial_mutation() {
	use agent_llm::ContentScope;

	use super::super::Policy;
	let original = json!({"model":"test", "choices":[
		{"index":0,"message":{"role":"assistant","content":"a"}},
		{"index":1,"message":{"role":"assistant","content":"a"}}
	]});
	let mut response: completions::Response = serde_json::from_value(original).unwrap();
	let before = serde_json::to_value(&response).unwrap();
	let rules = mask_rules(&["a"]);
	let rejection = Default::default();
	// Each field fits separately; the second replacement pushes the aggregate to 16.
	assert!(
		Policy::evaluate_regex_response(
			&mut response,
			&rules,
			&rejection,
			&[ContentScope::Messages],
			Some(15),
		)
		.is_err()
	);
	assert_eq!(serde_json::to_value(&response).unwrap(), before);
	let outcome = Policy::evaluate_regex_response(
		&mut response,
		&rules,
		&rejection,
		&[ContentScope::Messages],
		Some(16),
	)
	.unwrap();
	// Even successful evaluation only stages replacements until the verdict is applied.
	assert_eq!(serde_json::to_value(&response).unwrap(), before);
	let (_, blocked) =
		Policy::apply_response_guard_outcome(outcome, &rejection, &mut response).unwrap();
	assert!(blocked.is_none());
	let after = serde_json::to_value(response).unwrap();
	assert_eq!(after["choices"][0]["message"]["content"], "<masked>");
	assert_eq!(after["choices"][1]["message"]["content"], "<masked>");
}

#[tokio::test]
async fn signed_reasoning_replays_unchanged_and_cannot_be_rewritten() {
	for field in ["reasoning", "reasoning_content"] {
		let mut fields = serde_json::Map::new();
		fields.insert(field.into(), json!("private@example.com"));
		fields.insert("signature".into(), json!("opaque-signature"));
		let wire = Bytes::from(
			[
				event(json!([{"index":0,"delta":fields}])),
				finish(&[0]),
				Bytes::from_static(b"data: [DONE]\n\n"),
			]
			.concat(),
		);
		let buffered = from_chunks(vec![wire.clone()], 8192).await.unwrap();
		assert_eq!(buffered.replay().unwrap().bytes, wire);
		let mut buffered = from_chunks(vec![wire], 8192).await.unwrap();
		buffered.response.visit_text_mut(&mut |_, text| {
			*text = "<masked>".into();
		});
		assert!(buffered.replay().is_err());
	}
}

#[tokio::test]
async fn retained_event_limit_accepts_exact_fit_with_terminal_marker() {
	const LIMIT: usize = 256;
	for (count, allowed) in [(4, true), (5, false)] {
		let wire = Bytes::from(format!(
			"{}data: [DONE]\n\n",
			"data: {\"choices\":[]}\n\n".repeat(count)
		));
		assert!(
			wire.len() < LIMIT,
			"test targets event count rather than wire bytes"
		);
		let result = from_chunks(vec![wire.clone()], LIMIT).await;
		if allowed {
			assert_eq!(result.unwrap().replay().unwrap().bytes, wire);
		} else {
			assert!(result.is_err());
		}
	}
}

#[tokio::test]
async fn duplicate_choice_identity_in_one_event_is_rejected() {
	assert!(
		from_chunks(
			vec![
				event(json!([
					{"index":0,"delta":{"content":"first"}},
					{"index":0,"delta":{"content":"second"}},
				])),
				Bytes::from_static(b"data: [DONE]\n\n"),
			],
			8192
		)
		.await
		.is_err()
	);
}

#[tokio::test]
async fn changed_fields_follow_choice_identity_when_array_positions_change() {
	let wire = Bytes::from(
		[
			event(json!([
				{"index":7,"delta":{"content":"a","refusal":"r","reasoning":"t","reasoning_content":"q"}},
				{"index":2,"delta":{"content":"x"}},
			])),
			event(json!([
				{"index":2,"delta":{"content":"y"}},
				{"index":7,"delta":{"content":"b","refusal":"s","reasoning":"u","reasoning_content":"v"}},
			])),
			finish(&[2, 7]),
			Bytes::from_static(b"data: [DONE]\n\n"),
		]
		.concat(),
	);
	let mut buffered = from_chunks(vec![wire], 8192).await.unwrap();
	buffered.response.visit_text_mut(&mut |_, text| {
		*text = format!("<{text}>");
	});
	let replay = buffered.replay().unwrap();
	let events = decoded_events(&replay.bytes);
	for (field, expected) in [
		("content", "<ab>"),
		("refusal", "<rs>"),
		("reasoning", "<tu>"),
		("reasoning_content", "<qv>"),
	] {
		assert_eq!(events[0]["choices"][0]["delta"][field], expected);
		assert_eq!(events[1]["choices"][1]["delta"][field], "");
	}
	assert_eq!(events[0]["choices"][1]["delta"]["content"], "<xy>");
	assert_eq!(events[1]["choices"][0]["delta"]["content"], "");
}

#[tokio::test]
async fn token_metadata_and_unmapped_signatures_fail_without_echoing_secret() {
	let secret = "private@example.com";
	for metadata in [
		json!({"logprobs":{"content":[{"token":secret,"bytes":secret.as_bytes()}]}}),
		json!({"signature":"opaque-signature"}),
		json!({"thought_signature":"opaque-signature"}),
	] {
		for on_choice in [false, true] {
			let mut value = json!({"choices":[{"index":0,"delta":{"content":secret}}]});
			let target = if on_choice {
				&mut value["choices"][0]
			} else {
				&mut value
			};
			target
				.as_object_mut()
				.unwrap()
				.extend(metadata.as_object().unwrap().clone());
			let wire = Bytes::from(format!("data: {value}\n\ndata: [DONE]\n\n"));
			let error = from_chunks(vec![wire], 8192)
				.await
				.err()
				.expect("unsupported metadata must fail closed");
			assert!(!error.to_string().contains(secret));
		}
	}
	let wire = Bytes::from(
		[
			event(json!([{"index":0,"delta":{"content":"safe"},"logprobs":null,"signature":null}])),
			finish(&[0]),
			Bytes::from_static(b"data: [DONE]\n\n"),
		]
		.concat(),
	);
	assert_eq!(
		from_chunks(vec![wire.clone()], 8192)
			.await
			.unwrap()
			.replay()
			.unwrap()
			.bytes,
		wire
	);
}

#[tokio::test]
async fn cumulative_usage_uses_last_snapshot_without_rewriting_original_events() {
	let mut events = vec![delta(0, "safe"), finish(&[0])];
	for usage in [
		Value::Null,
		json!({"prompt_tokens":1,"completion_tokens":2,"total_tokens":3}),
		json!({"prompt_tokens":1,"completion_tokens":4,"total_tokens":5}),
	] {
		events.push(Bytes::from(format!(
			"data: {}\n\n",
			json!({"choices":[], "usage":usage})
		)));
	}
	events.push(Bytes::from_static(b"data: [DONE]\n\n"));
	let wire = Bytes::from(events.concat());
	let buffered = from_chunks(vec![wire.clone()], 8192).await.unwrap();
	assert_eq!(buffered.response.usage.as_ref().unwrap().total_tokens, 5);
	assert_eq!(buffered.replay().unwrap().bytes, wire);
	assert!(
		from_chunks(
			vec![Bytes::from_static(
				b"data: {\"choices\":[],\"usage\":\"invalid\"}\n\ndata: [DONE]\n\n"
			)],
			8192
		)
		.await
		.is_err()
	);
}

#[tokio::test]
async fn duplicate_json_members_reject_before_any_noop_or_mask_replay() {
	// These must be raw JSON: constructing Value would erase duplicates before the test.
	let cases = [
		r#"{"choices":[{"index":0,"delta":{"content":"private@example.com","content":"safe"}}]}"#,
		r#"{"choices":[{"index":0,"delta":{"content":"safe","content":"private@example.com"}}]}"#,
		r#"{"choices":[{"index":0,"delta":{"content":"private@example.com"},"delta":{"content":"safe"}}]}"#,
		r#"{"choices":[{"index":0,"index":1,"delta":{"content":"private@example.com"}}]}"#,
		r#"{"choices":[{"index":0,"delta":{"content":"private@example.com"}}],"choices":[{"index":0,"delta":{"content":"safe"}}]}"#,
		r#"{"choices":[{"index":0,"delta":{"content":"private@example.com","cont\u0065nt":"safe"}}]}"#,
		r#"{"choices":[{"index":0,"delta":{"content":"safe"}}],"private_metadata_key":"private@example.com","private_metadata_key":"safe"}"#,
		r#"{"choices":[{"index":0,"delta":{"content":"safe"}}],"vendor":[{"nested":{"private_metadata_key":"private@example.com","private_metadata_key":"safe"}}]}"#,
		r#"{"choices":[{"index":0,"delta":{"content":"safe"}}],"vendor":{"\ud83d\ude00":"private@example.com","😀":"safe"}}"#,
		r#"{"model":"test","model":"test","choices":[{"index":0,"delta":{"content":"safe"}}]}"#,
	];
	for (case, json) in cases.iter().enumerate() {
		let wire = Bytes::from(format!("data: {json}\n\ndata: [DONE]\n\n"));
		let partitions = if case < 2 {
			splits(&wire)
		} else {
			vec![
				vec![wire.clone()],
				(0..wire.len()).map(|at| wire.slice(at..at + 1)).collect(),
			]
		};
		for chunks in partitions {
			let error = from_chunks(chunks, 8192)
				.await
				.err()
				.expect("ambiguous JSON cannot be replayed even when its last content value needs no mask");
			let diagnostic = error.to_string();
			assert_eq!(diagnostic, "invalid buffered Chat event JSON");
			for forbidden in ["private@example.com", "private_metadata_key", "😀"] {
				assert!(
					!diagnostic.contains(forbidden),
					"diagnostic echoed provider data: {diagnostic}"
				);
			}
		}
	}
}

#[tokio::test]
async fn deeply_nested_metadata_is_bounded_without_rejecting_normal_nested_values() {
	fn wire(depth: usize) -> Bytes {
		Bytes::from(format!(
			"data: {{\"choices\":[{{\"index\":0,\"delta\":{{\"content\":\"safe\"}}}}],\"vendor\":{}\"private@example.com\"{}}}\n\ndata: [DONE]\n\n",
			"[".repeat(depth),
			"]".repeat(depth)
		))
	}
	let valid = wire(32);
	for chunks in splits(&valid) {
		assert_eq!(
			from_chunks(chunks, 8192)
				.await
				.unwrap()
				.replay()
				.unwrap()
				.bytes,
			valid
		);
	}
	let too_deep = wire(256);
	for chunks in [
		vec![too_deep.clone()],
		(0..too_deep.len())
			.map(|at| too_deep.slice(at..at + 1))
			.collect(),
	] {
		let error = from_chunks(chunks, 8192)
			.await
			.err()
			.expect("excessive JSON nesting must fail within the wire budget");
		assert!(!error.to_string().contains("private@example.com"));
	}
}

#[tokio::test]
async fn unique_json_parser_preserves_scalar_metadata_and_per_object_key_scope() {
	let wire = Bytes::from_static(br#"data: {"choices":[{"index":0,"delta":{"content":"safe"}}],"vendor":{"number":18446744073709551615,"minimum":-9223372036854775808,"fraction":1.25e-30,"negative_zero":-0.0,"text":"\u4e16\u754c","yes":true,"no":false,"nothing":null,"children":[{"number":1},{"number":2}]}}

data: [DONE]

"#);
	for chunks in splits(&wire) {
		assert_eq!(
			from_chunks(chunks, 8192)
				.await
				.unwrap()
				.replay()
				.unwrap()
				.bytes,
			wire
		);
	}
}
