//! Exercise the actual bidirectional proxy through independently decoded peer frames.
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use serde_json::{Value, json};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, DuplexStream};

use super::*;
use crate::telemetry::log::GuardrailLog;
use crate::telemetry::metrics::GuardrailAction;

const B: usize = 65_536;

// This wire reader deliberately does not use the guarded production accumulator.
pub(super) struct PeerFrame {
	pub(super) opcode: u8,
	pub(super) masked: bool,
	pub(super) payload: Vec<u8>,
}
pub(super) async fn frame(io: &mut (impl AsyncRead + Unpin)) -> std::io::Result<PeerFrame> {
	let mut header = [0; 2];
	io.read_exact(&mut header).await?;
	assert_ne!(
		header[0] & 0x80,
		0,
		"test peer expects complete forwarded frames"
	);
	let len = match header[1] & 127 {
		126 => io.read_u16().await? as usize,
		127 => usize::try_from(io.read_u64().await?).unwrap(),
		n => n as usize,
	};
	assert!(len <= 2 * B, "unexpected unbounded peer frame");
	let masked = header[1] & 128 != 0;
	let mut mask = [0; 4];
	if masked {
		io.read_exact(&mut mask).await?;
	}
	let mut payload = vec![0; len];
	io.read_exact(&mut payload).await?;
	if masked {
		for (i, byte) in payload.iter_mut().enumerate() {
			*byte ^= mask[i % 4];
		}
	}
	Ok(PeerFrame {
		opcode: header[0] & 15,
		masked,
		payload,
	})
}
pub(super) fn encoded(payload: &[u8], opcode: u8, fin: bool, masked: bool) -> Vec<u8> {
	let mut out = vec![(if fin { 128 } else { 0 }) | opcode];
	let bit = if masked { 128 } else { 0 };
	match payload.len() {
		n @ 0..=125 => out.push(bit | n as u8),
		n @ 126..=65535 => {
			out.push(bit | 126);
			out.extend_from_slice(&(n as u16).to_be_bytes());
		},
		n => {
			out.push(bit | 127);
			out.extend_from_slice(&(n as u64).to_be_bytes());
		},
	}
	let mask = [13, 29, 47, 61];
	if masked {
		out.extend_from_slice(&mask);
	}
	out.extend(
		payload
			.iter()
			.enumerate()
			.map(|(i, b)| if masked { b ^ mask[i % 4] } else { *b }),
	);
	out
}
pub(super) async fn send(io: &mut (impl AsyncWrite + Unpin), value: &Value, masked: bool) {
	io.write_all(&encoded(
		&serde_json::to_vec(value).unwrap(),
		1,
		true,
		masked,
	))
	.await
	.unwrap();
}
pub(super) async fn next(io: &mut (impl AsyncRead + Unpin)) -> PeerFrame {
	tokio::time::timeout(Duration::from_secs(3), frame(io))
		.await
		.expect("proxy made no wire progress")
		.unwrap()
}
pub(super) async fn through_ping(io: &mut (impl AsyncRead + Unpin), token: &[u8]) -> Vec<Value> {
	let mut values = vec![];
	loop {
		let f = next(io).await;
		if f.opcode == 9 {
			assert_eq!(f.payload, token);
			return values;
		}
		assert_eq!(f.opcode, 1);
		values.push(serde_json::from_slice(&f.payload).unwrap());
	}
}
pub(super) fn event(mut value: Value) -> Value {
	static NEXT: AtomicUsize = AtomicUsize::new(0);
	value["event_id"] = json!(format!("test-{}", NEXT.fetch_add(1, Ordering::Relaxed)));
	value
}
fn rule(action: &str) -> Value {
	json!({"regex":{"action":action,"rules":[{"builtin":"email"}]},"rejection":{"body":"realtime blocked","status":451}})
}
pub(super) fn guard(request: Vec<Value>, response: Vec<Value>) -> PromptGuard {
	serde_json::from_value(json!({"streaming":"Enabled","request":request,"response":response}))
		.unwrap()
}
pub(super) struct Harness {
	pub(super) client: DuplexStream,
	pub(super) provider: DuplexStream,
	pub(super) task: tokio::task::JoinHandle<()>,
	pub(super) log: GuardrailLog,
	pub(super) policy_client: PolicyClient,
}
impl Harness {
	pub(super) fn new(guard: PromptGuard, limit: usize) -> Self {
		Self::with_client_capacity(guard, limit, 4 * B)
	}
	pub(super) fn with_client_capacity(guard: PromptGuard, limit: usize, capacity: usize) -> Self {
		let (client, client_proxy) = tokio::io::duplex(capacity);
		let (provider, provider_proxy) = tokio::io::duplex(4 * B);
		let log = GuardrailLog::default();
		let policy_client = crate::test_helpers::policy_client();
		let task = tokio::spawn(guarded_realtime_proxy(
			client_proxy,
			provider_proxy,
			limit,
			guard,
			policy_client.clone(),
			AsyncLog::default(),
			::http::HeaderMap::new(),
			None,
			log.clone(),
		));
		Self {
			client,
			provider,
			task,
			log,
			policy_client,
		}
	}
	pub(super) async fn stop(&mut self) {
		self.client.shutdown().await.unwrap();
		self.provider.shutdown().await.unwrap();
		tokio::time::timeout(Duration::from_secs(3), &mut self.task)
			.await
			.expect("proxy retained a disconnected owner")
			.unwrap();
	}
	pub(super) fn actions(&self) -> Vec<GuardrailAction> {
		self
			.log
			.load_clone()
			.unwrap_or_default()
			.iter()
			.map(|x| x.action)
			.collect()
	}
}
impl Drop for Harness {
	fn drop(&mut self) {
		self.task.abort();
	}
}
fn request(text: &str) -> Value {
	event(
		json!({"type":"conversation.item.create","previous_item_id":"prior","item":{"id":"user-item","type":"message","role":"user","content":[{"type":"input_text","text":text}],"metadata":{"keep":"unchanged"}}}),
	)
}
fn response(id: &str, status: &str, output: Vec<Value>) -> Value {
	json!({"id":id,"object":"realtime.response","status":status,"status_details":null,"output":output,"output_modalities":["text"],"max_output_tokens":"inf","usage":null})
}
pub(super) fn created(id: &str) -> Value {
	event(json!({"type":"response.created","response":response(id,"in_progress",vec![])}))
}
pub(super) fn item(id: &str, text: &str) -> Value {
	json!({"id":id,"type":"message","role":"assistant","status":"completed","content":[{"type":"text","text":text}]})
}
pub(super) fn delta(response: &str, item: &str, content: usize, text: &str) -> Value {
	event(
		json!({"type":"response.output_text.delta","response_id":response,"item_id":item,"output_index":0,"content_index":content,"delta":text}),
	)
}
pub(super) fn text_done(response: &str, item: &str, content: usize, text: &str) -> Value {
	event(
		json!({"type":"response.output_text.done","response_id":response,"item_id":item,"output_index":0,"content_index":content,"text":text}),
	)
}
pub(super) fn done(id: &str, output: Vec<Value>) -> Value {
	event(json!({"type":"response.done","response":response(id,"completed",output)}))
}

#[tokio::test]
async fn realtime_request_mask_changes_actual_upstream_fields_and_preserves_other_data() {
	let values = [
		(request("alice@example.com"), "/item/content/0/text"),
		(
			event(
				json!({"type":"conversation.item.create","item":{"id":"assistant","type":"message","role":"assistant","content":[{"type":"text","text":"alice@example.com"}]}}),
			),
			"/item/content/0/text",
		),
		(
			event(
				json!({"type":"conversation.item.create","item":{"id":"audio","type":"message","role":"user","content":[{"type":"input_audio","audio":"YWJj","transcript":"alice@example.com"}]}}),
			),
			"/item/content/0/transcript",
		),
		(
			event(
				json!({"type":"session.update","session":{"type":"realtime","instructions":"alice@example.com","audio":{"input":{"format":{"type":"audio/pcm","rate":24000}}}}}),
			),
			"/session/instructions",
		),
		(
			event(
				json!({"type":"response.create","response":{"instructions":"alice@example.com","conversation":"none","metadata":{"label":"keep"}}}),
			),
			"/response/instructions",
		),
		(
			event(
				json!({"type":"response.create","response":{"input":[{"id":"inline","type":"message","role":"user","content":[{"type":"input_text","text":"alice@example.com"}]}]}}),
			),
			"/response/input/0/content/0/text",
		),
	];
	let mut scoped = rule("mask");
	scoped["scope"] = json!(["messages", "systemPrompt"]);
	let mut h = Harness::new(guard(vec![scoped], vec![]), B);
	for (original, path) in values {
		send(&mut h.client, &original, true).await;
		let received = next(&mut h.provider).await;
		assert!(
			received.masked,
			"rewritten upstream requests must remain masked"
		);
		assert_eq!(received.opcode, 1);
		let mut expected = original;
		*expected.pointer_mut(path).unwrap() = json!("<EMAIL_ADDRESS>");
		assert_eq!(
			serde_json::from_slice::<Value>(&received.payload).unwrap(),
			expected
		);
	}
	assert!(h.actions().contains(&GuardrailAction::Mask));
	h.stop().await;
}

#[tokio::test]
async fn realtime_request_field_boundaries_and_guard_order_apply_before_forwarding() {
	let mut h = Harness::new(guard(vec![rule("mask"), rule("reject")], vec![]), B);
	let mut split = request("alice@");
	split["item"]["content"]
		.as_array_mut()
		.unwrap()
		.push(json!({"type":"input_text","text":"example.com"}));
	send(&mut h.client, &split, true).await;
	assert_eq!(
		serde_json::from_slice::<Value>(&next(&mut h.provider).await.payload).unwrap(),
		split
	);
	let original = request("alice@example.com");
	send(&mut h.client, &original, true).await;
	let mutated: Value = serde_json::from_slice(&next(&mut h.provider).await.payload).unwrap();
	assert_eq!(mutated["item"]["content"][0]["text"], "<EMAIL_ADDRESS>");
	h.stop().await;
	let mut h = Harness::new(guard(vec![rule("reject"), rule("mask")], vec![]), B);
	send(&mut h.client, &original, true).await;
	let error: Value = serde_json::from_slice(&next(&mut h.client).await.payload).unwrap();
	assert_eq!(error["type"], "error");
	assert!(error.to_string().contains("realtime blocked"));
	h.client
		.write_all(&encoded(b"request-barrier", 9, true, true))
		.await
		.unwrap();
	assert!(
		through_ping(&mut h.provider, b"request-barrier")
			.await
			.is_empty()
	);
	assert!(h.actions().contains(&GuardrailAction::Reject));
	assert!(!h.actions().contains(&GuardrailAction::Mask));
	h.stop().await;
}

#[tokio::test]
async fn realtime_request_audit_preserves_raw_but_invalid_backend_cannot_fail_open() {
	let mut failed: crate::llm::policy::RequestGuard = serde_json::from_value(rule("audit")).unwrap();
	failed.kind = crate::llm::policy::RequestGuardKind::Webhook(crate::llm::policy::Webhook {
		target: crate::types::agent::SimpleBackendReferenceWithPolicies {
			target: std::sync::Arc::new(crate::types::agent::SimpleBackendReference::Invalid),
			policies: vec![],
		}
		.into(),
		headers: Default::default(),
		forward_header_matches: vec![],
		failure_mode: crate::llm::policy::FailureMode::FailOpen,
		action: crate::llm::policy::RejectAuditAction::Reject,
	});
	for fail_open in [false, true] {
		let mut policy = guard(vec![rule("audit")], vec![]);
		if fail_open {
			policy.request = vec![failed.clone()];
		}
		let mut h = Harness::new(policy, B);
		let value = request("alice@example.com");
		let original = serde_json::to_vec_pretty(&value).unwrap();
		h.client
			.write_all(&encoded(&original, 1, true, true))
			.await
			.unwrap();
		if fail_open {
			tokio::time::timeout(Duration::from_secs(3), &mut h.task)
				.await
				.expect("invalid backend is a terminal local failure")
				.unwrap();
			let mut upstream = vec![];
			h.provider.read_to_end(&mut upstream).await.unwrap();
			assert!(upstream.is_empty());
			assert!(h.actions().is_empty());
		} else {
			assert_eq!(next(&mut h.provider).await.payload, original);
			assert_eq!(h.actions(), [GuardrailAction::Audit]);
			h.stop().await;
		}
	}
}

#[tokio::test]
async fn realtime_fragmented_request_with_ping_and_utf8_transport_cuts_is_masked() {
	let mut h = Harness::new(guard(vec![rule("mask")], vec![]), B);
	let value = request("🙂 alice@example.com");
	let payload = serde_json::to_vec(&value).unwrap();
	let unicode = payload
		.windows(4)
		.position(|b| b == "🙂".as_bytes())
		.unwrap();
	for cut in [1, unicode + 1, payload.len() / 2, payload.len() - 1] {
		let mut bytes = encoded(&payload[..cut], 1, false, true);
		bytes.extend(encoded(b"interleaved", 9, true, true));
		bytes.extend(encoded(&payload[cut..], 0, true, true));
		for byte in bytes {
			h.client.write_all(&[byte]).await.unwrap();
		}
		let mut text = None;
		let mut ping = false;
		while text.is_none() || !ping {
			let received = next(&mut h.provider).await;
			assert!(received.masked);
			match received.opcode {
				1 => {
					assert!(text.is_none());
					text = Some(serde_json::from_slice::<Value>(&received.payload).unwrap());
				},
				9 => {
					assert_eq!(received.payload, b"interleaved");
					ping = true;
				},
				opcode => panic!("unexpected forwarded fragment opcode {opcode}"),
			}
		}
		let mut expected = value.clone();
		expected["item"]["content"][0]["text"] = json!("🙂 <EMAIL_ADDRESS>");
		assert_eq!(text.unwrap(), expected);
	}
	h.stop().await;
}

#[tokio::test]
async fn realtime_response_identity_and_content_channels_do_not_join_unrelated_text() {
	for same_response in [false, true] {
		let mut h = Harness::new(guard(vec![], vec![rule("reject")]), B);
		send(&mut h.provider, &created("a"), false).await;
		if !same_response {
			send(&mut h.provider, &created("b"), false).await;
		}
		let b = if same_response { "a" } else { "b" };
		let bi = if same_response { "item-a" } else { "item-b" };
		let content = usize::from(same_response);
		for value in [
			delta("a", "item-a", 0, "alice@"),
			delta(b, bi, content, "example.com"),
			text_done("a", "item-a", 0, "alice@"),
			text_done(b, bi, content, "example.com"),
		] {
			send(&mut h.provider, &value, false).await;
		}
		h.provider
			.write_all(&encoded(b"isolated", 9, true, false))
			.await
			.unwrap();
		let values = through_ping(&mut h.client, b"isolated").await;
		assert!(!values.iter().any(|v| v["type"] == "error"));
		assert_eq!(
			values
				.iter()
				.filter(|v| v["type"] == "response.output_text.delta")
				.count(),
			2
		);
		assert!(!h.actions().contains(&GuardrailAction::Reject));
		h.stop().await;
	}
}

#[tokio::test]
async fn realtime_blocked_response_suppresses_every_copy_and_targets_only_its_identity() {
	let mut h = Harness::new(guard(vec![], vec![rule("reject")]), B);
	for id in ["a", "b"] {
		send(&mut h.provider, &created(id), false).await;
	}
	for value in [
		delta("a", "item-a", 0, "alice@"),
		delta("b", "item-b", 0, "safe "),
		delta("a", "item-a", 0, "example.com"),
		text_done("a", "item-a", 0, "alice@example.com"),
	] {
		send(&mut h.provider, &value, false).await;
	}
	let cancel = next(&mut h.provider).await;
	assert!(cancel.masked);
	let cancel: Value = serde_json::from_slice(&cancel.payload).unwrap();
	assert_eq!(cancel["type"], "response.cancel");
	assert_eq!(cancel["response_id"], "a");
	let secret = "alice@example.com";
	let copies = vec![
		text_done("a", "item-a", 0, secret),
		event(
			json!({"type":"response.content_part.done","response_id":"a","item_id":"item-a","output_index":0,"content_index":0,"part":{"type":"text","text":secret}}),
		),
		event(
			json!({"type":"response.output_item.done","response_id":"a","output_index":0,"item":item("item-a",secret)}),
		),
		done("a", vec![item("item-a", secret)]),
		event(
			json!({"type":"conversation.item.created","previous_item_id":null,"item":item("item-a",secret)}),
		),
		delta("a", "item-a", 0, secret),
		text_done("b", "item-b", 0, "safe "),
		done("b", vec![item("item-b", "safe ")]),
	];
	for value in copies {
		send(&mut h.provider, &value, false).await;
	}
	h.provider
		.write_all(&encoded(b"complete", 9, true, false))
		.await
		.unwrap();
	let values = through_ping(&mut h.client, b"complete").await;
	assert_eq!(values.iter().filter(|v| v["type"] == "error").count(), 1);
	assert!(!serde_json::to_string(&values).unwrap().contains(secret));
	assert!(
		!values
			.iter()
			.any(|v| v["type"] == "response.done" && v["response"]["id"] == "a")
	);
	assert!(
		values
			.iter()
			.any(|v| v["type"] == "response.done" && v["response"]["id"] == "b")
	);
	assert!(
		values
			.iter()
			.any(|v| v["type"] == "response.output_text.delta" && v["delta"] == "safe ")
	);
	h.client
		.write_all(&encoded(b"cancel-barrier", 9, true, true))
		.await
		.unwrap();
	assert!(
		through_ping(&mut h.provider, b"cancel-barrier")
			.await
			.is_empty(),
		"no duplicate or unrelated cancel"
	);
	h.stop().await;
}

#[tokio::test]
async fn realtime_final_only_and_residual_text_are_inspected_before_terminal_forwarding() {
	for final_only in [false, true] {
		for action in ["reject", "audit"] {
			let mut h = Harness::new(guard(vec![], vec![rule(action)]), B);
			send(&mut h.provider, &created("r"), false).await;
			if !final_only {
				send(
					&mut h.provider,
					&delta("r", "i", 0, "alice@example.com"),
					false,
				)
				.await;
			}
			let final_value = done("r", vec![item("i", "alice@example.com")]);
			send(&mut h.provider, &final_value, false).await;
			h.provider
				.write_all(&encoded(b"terminal", 9, true, false))
				.await
				.unwrap();
			let values = through_ping(&mut h.client, b"terminal").await;
			if action == "reject" {
				assert_eq!(values.iter().filter(|v| v["type"] == "error").count(), 1);
				assert!(
					!serde_json::to_string(&values)
						.unwrap()
						.contains("alice@example.com")
				);
				if !final_only {
					let cancellation: Value =
						serde_json::from_slice(&next(&mut h.provider).await.payload).unwrap();
					assert_eq!(cancellation["response_id"], "r");
				}
				h.client
					.write_all(&encoded(b"terminal-cancel-check", 9, true, true))
					.await
					.unwrap();
				assert!(
					through_ping(&mut h.provider, b"terminal-cancel-check")
						.await
						.is_empty()
				);
			} else {
				assert!(values.contains(&final_value));
				assert!(h.actions().contains(&GuardrailAction::Audit));
			}
			h.stop().await;
		}
	}
}

#[tokio::test]
async fn realtime_malformed_protected_requests_and_duplicate_keys_never_forward() {
	let payloads=vec![
        br#"{"type":"conversation.item.create","item":{"type":"message","role":"user","content":[{"type":"input_text","text":"alice@example.com","text":"safe"}]}}"#.to_vec(),
        serde_json::to_vec(&json!({"type":"session.update","session":{"instructions":42}})).unwrap(),
        serde_json::to_vec(&json!({"type":"response.create","response":{"input":[{"type":"message","role":"user","content":"alice@example.com"}]}})).unwrap(),
        br#"{"type":"conversation.item.create""#.to_vec(),
    ];
	for payload in payloads {
		let mut h = Harness::new(guard(vec![rule("mask")], vec![]), B);
		h.client
			.write_all(&encoded(&payload, 1, true, true))
			.await
			.unwrap();
		tokio::time::timeout(Duration::from_secs(3), &mut h.task)
			.await
			.expect("invalid protected event did not terminate")
			.unwrap();
		let mut upstream = vec![];
		h.provider.read_to_end(&mut upstream).await.unwrap();
		assert!(upstream.is_empty());
		assert!(!h.actions().contains(&GuardrailAction::Allow));
		assert!(!h.actions().contains(&GuardrailAction::Mask));
	}
}

#[tokio::test]
async fn realtime_fragment_aggregate_limit_and_disconnect_discard_held_originals() {
	let mut h = Harness::new(guard(vec![rule("mask")], vec![]), 256);
	let payload = serde_json::to_vec(&request(&"x".repeat(200))).unwrap();
	assert!(payload.len() > 256);
	for (i, part) in payload.chunks(100).enumerate() {
		h.client
			.write_all(&encoded(part, if i == 0 { 1 } else { 0 }, false, true))
			.await
			.unwrap();
	}
	tokio::time::timeout(Duration::from_secs(3), &mut h.task)
		.await
		.expect("aggregate fragments were unbounded")
		.unwrap();
	let mut upstream = vec![];
	h.provider.read_to_end(&mut upstream).await.unwrap();
	assert!(upstream.is_empty());
	assert!(h.actions().is_empty());
	let mut h = Harness::new(guard(vec![], vec![rule("reject")]), B);
	send(&mut h.provider, &created("r"), false).await;
	send(&mut h.provider, &delta("r", "i", 0, "alice@"), false).await;
	h.provider.shutdown().await.unwrap();
	tokio::time::timeout(Duration::from_secs(3), &mut h.task)
		.await
		.expect("upstream EOF retained readers or writers")
		.unwrap();
	let mut downstream = vec![];
	h.client.read_to_end(&mut downstream).await.unwrap();
	assert!(!String::from_utf8_lossy(&downstream).contains("alice@"));
	assert!(!h.actions().contains(&GuardrailAction::Allow));
}

#[tokio::test]
async fn realtime_scope_exclusions_and_audio_transport_remain_unchanged() {
	let mut messages_only = rule("mask");
	messages_only["scope"] = json!(["messages"]);
	let mut h = Harness::new(guard(vec![messages_only], vec![rule("reject")]), B);
	for original in [
		event(json!({"type":"session.update","session":{"instructions":"alice@example.com"}})),
		event(
			json!({"type":"conversation.item.create","item":{"type":"function_call_output","call_id":"call0","output":"alice@example.com"}}),
		),
		event(
			json!({"type":"conversation.item.create","item":{"type":"function_call","id":"call0","call_id":"call0","name":"lookup","arguments":"{\"email\":\"alice@example.com\"}"}}),
		),
		event(json!({"type":"input_audio_buffer.append","audio":"YWxpY2VAZXhhbXBsZS5jb20="})),
	] {
		send(&mut h.client, &original, true).await;
		assert_eq!(
			serde_json::from_slice::<Value>(&next(&mut h.provider).await.payload).unwrap(),
			original
		);
	}
	assert!(!h.actions().contains(&GuardrailAction::Mask));
	h.client
		.write_all(&encoded(b"binary bytes", 2, true, true))
		.await
		.unwrap();
	let binary = next(&mut h.provider).await;
	assert_eq!(binary.opcode, 2);
	assert_eq!(binary.payload, b"binary bytes");
	send(&mut h.provider, &created("audio"), false).await;
	let audio = event(
		json!({"type":"response.output_audio.delta","response_id":"audio","item_id":"audio-item","output_index":0,"content_index":1,"delta":"YWJj"}),
	);
	for value in [
		delta("audio", "audio-item", 0, "alice@"),
		audio.clone(),
		event(
			json!({"type":"response.output_audio_transcript.delta","response_id":"audio","item_id":"audio-item","output_index":0,"content_index":1,"delta":"example.com"}),
		),
		text_done("audio", "audio-item", 0, "alice@"),
		event(
			json!({"type":"response.output_audio_transcript.done","response_id":"audio","item_id":"audio-item","output_index":0,"content_index":1,"transcript":"example.com"}),
		),
	] {
		send(&mut h.provider, &value, false).await;
	}
	h.provider
		.write_all(&encoded(b"audio-end", 9, true, false))
		.await
		.unwrap();
	let values = through_ping(&mut h.client, b"audio-end").await;
	assert!(values.contains(&audio));
	assert!(!values.iter().any(|v| v["type"] == "error"));
	h.stop().await;
}

#[tokio::test]
async fn realtime_response_malformed_json_and_identity_limit_fail_without_raw_bypass() {
	for payload in [
        br#"{"type":"response.output_text.delta","response_id":"r","item_id":"i","output_index":0,"content_index":0,"delta":"alice@example.com","delta":"safe"}"#.to_vec(),
        serde_json::to_vec(&event(json!({"type":"response.unknown_text","response_id":"r","text":"alice@example.com"}))).unwrap(),
        serde_json::to_vec(&event(json!({"type":"response.output_text.delta","response_id":"r","item_id":"i","output_index":0,"content_index":0,"delta":42}))).unwrap(),
    ] {
        let mut h=Harness::new(guard(vec![],vec![rule("reject")]),B);
        send(&mut h.provider,&created("r"),false).await;
        h.provider.write_all(&encoded(&payload,1,true,false)).await.unwrap();
        tokio::time::timeout(Duration::from_secs(3),&mut h.task).await.expect("invalid server event did not terminate").unwrap();
        let mut emitted=vec![];h.client.read_to_end(&mut emitted).await.unwrap();
        assert!(!String::from_utf8_lossy(&emitted).contains("alice@example.com"));
        assert!(!h.actions().contains(&GuardrailAction::Allow));
    }
	let mut h = Harness::new(guard(vec![], vec![rule("reject")]), 1024);
	for index in 0..17 {
		send(&mut h.provider, &created(&format!("r{index}")), false).await;
	}
	tokio::time::timeout(Duration::from_secs(3), &mut h.task)
		.await
		.expect("lifetime identity quota was not enforced")
		.unwrap();
	assert!(h.actions().is_empty());
}

#[tokio::test]
async fn realtime_disconnect_cancels_actual_pending_remote_evaluation_without_verdict() {
	use wiremock::{Mock, MockServer, ResponseTemplate};
	let mock = MockServer::start().await;
	Mock::given(wiremock::matchers::method("POST"))
		.respond_with(
			ResponseTemplate::new(200)
				.set_body_json(json!({"action":"pass"}))
				.set_delay(Duration::from_secs(20)),
		)
		.mount(&mock)
		.await;
	let remote =
		json!({"webhook":{"target":{"host":mock.address().to_string()},"failureMode":"failClosed"}});
	let mut h = Harness::new(guard(vec![], vec![remote]), B);
	send(&mut h.provider, &created("pending"), false).await;
	send(
		&mut h.provider,
		&done("pending", vec![item("pending-item", "safe")]),
		false,
	)
	.await;
	tokio::time::timeout(Duration::from_secs(3), async {
		while mock.received_requests().await.unwrap().is_empty() {
			tokio::task::yield_now().await;
		}
	})
	.await
	.expect("real remote evaluator was never called");
	h.client.shutdown().await.unwrap();
	tokio::time::timeout(Duration::from_secs(3), &mut h.task)
		.await
		.expect("disconnect retained remote evaluation")
		.unwrap();
	assert!(h.actions().is_empty());
	let mut remaining = vec![];
	h.client.read_to_end(&mut remaining).await.unwrap();
	assert!(!String::from_utf8_lossy(&remaining).contains("pending-item"));
}

#[tokio::test]
async fn realtime_all_builtin_request_masks_reach_the_provider_and_default_scopes_are_preserved() {
	for (builtin, original, masked) in [
		("email", "alice@example.com", "<EMAIL_ADDRESS>"),
		("ssn", "123-45-6789", "<SSN>"),
		("caSin", "123-456-789", "<CA_SIN>"),
		("creditCard", "4111-1111-1111-1111", "<CREDIT_CARD>"),
		("phoneNumber", "212-555-0100", "<PHONE_NUMBER>"),
	] {
		let policy = json!({"regex":{"action":"mask","rules":[{"builtin":builtin}]}});
		let mut h = Harness::new(guard(vec![policy], vec![]), B);
		let original = request(original);
		send(&mut h.client, &original, true).await;
		let mut expected = original;
		expected["item"]["content"][0]["text"] = json!(masked);
		assert_eq!(
			serde_json::from_slice::<Value>(&next(&mut h.provider).await.payload).unwrap(),
			expected
		);
		assert_eq!(h.actions(), [GuardrailAction::Mask]);
		h.stop().await;
	}
	let mut h = Harness::new(guard(vec![rule("mask")], vec![]), B);
	for (original, path) in [
		(
			event(json!({"type":"session.update","session":{"instructions":"alice@example.com"}})),
			"/session/instructions",
		),
		(
			event(
				json!({"type":"conversation.item.create","item":{"type":"function_call_output","call_id":"call0","output":"alice@example.com"}}),
			),
			"/item/output",
		),
	] {
		send(&mut h.client, &original, true).await;
		let mut expected = original;
		*expected.pointer_mut(path).unwrap() = json!("<EMAIL_ADDRESS>");
		assert_eq!(
			serde_json::from_slice::<Value>(&next(&mut h.provider).await.payload).unwrap(),
			expected
		);
	}
	h.stop().await;
}

fn remote_request(server: &wiremock::MockServer, open: bool) -> Value {
	json!({"webhook":{"target":{"host":server.address().to_string()},"failureMode":if open {"failOpen"} else {"failClosed"}}})
}

#[tokio::test]
async fn realtime_request_remote_mask_changes_peer_frame_before_the_next_local_guard() {
	use wiremock::{Mock, MockServer, ResponseTemplate};
	let mock = MockServer::start().await;
	Mock::given(wiremock::matchers::method("POST"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"action":{"body":{"messages":[{"role":"user","content":"first sanitized"},{"role":"user","content":"<EMAIL_ADDRESS>"}]},"reason":"mask"}})))
        .expect(1).mount(&mock).await;
	let mut h = Harness::new(
		guard(vec![remote_request(&mock, false), rule("reject")], vec![]),
		B,
	);
	let mut original = request("first original");
	original["item"]["content"]
		.as_array_mut()
		.unwrap()
		.push(json!({"type":"input_text","text":"alice@example.com"}));
	send(&mut h.client, &original, true).await;
	let received = next(&mut h.provider).await;
	assert!(received.masked);
	let mut expected = original;
	expected["item"]["content"][0]["text"] = json!("first sanitized");
	expected["item"]["content"][1]["text"] = json!("<EMAIL_ADDRESS>");
	assert_eq!(
		serde_json::from_slice::<Value>(&received.payload).unwrap(),
		expected
	);
	let requests = mock.received_requests().await.unwrap();
	let body: Value = serde_json::from_slice(&requests[0].body).unwrap();
	assert_eq!(
		body["body"]["messages"],
		json!([{"role":"user","content":"first original"},{"role":"user","content":"alice@example.com"}])
	);
	assert_eq!(h.actions(), [GuardrailAction::Mask, GuardrailAction::Allow]);
	h.stop().await;
}

#[tokio::test]
async fn realtime_request_remote_shape_parse_and_size_errors_cannot_fail_open_or_log_mask() {
	use wiremock::{Mock, MockServer, ResponseTemplate};
	let replies=vec![
        ("extra message",json!({"action":{"body":{"messages":[{"role":"user","content":"safe"},{"role":"user","content":"extra"}]}}}).to_string()),
        ("changed role",json!({"action":{"body":{"messages":[{"role":"assistant","content":"safe"}]}}}).to_string()),
        ("malformed JSON","{".into()),
        ("duplicate key",r#"{"action":{"body":{"messages":[{"role":"user","content":"secret","content":"safe"}]}}}"#.into()),
        ("oversized reply",json!({"action":{"reason":"x".repeat(5000)}}).to_string()),
    ];
	for (name, reply) in replies {
		let mock = MockServer::start().await;
		Mock::given(wiremock::matchers::method("POST"))
			.respond_with(ResponseTemplate::new(200).set_body_string(reply))
			.expect(1)
			.mount(&mock)
			.await;
		let mut h = Harness::new(guard(vec![remote_request(&mock, true)], vec![]), 4096);
		send(&mut h.client, &request("alice@example.com"), true).await;
		tokio::time::timeout(Duration::from_secs(3), &mut h.task)
			.await
			.unwrap_or_else(|_| panic!("{name} remained active"))
			.unwrap();
		let mut upstream = vec![];
		h.provider.read_to_end(&mut upstream).await.unwrap();
		assert!(upstream.is_empty(), "{name} leaked a request");
		assert!(
			h.actions().is_empty(),
			"{name} invented an outcome: {:?}",
			h.actions()
		);
		let masked = h
			.policy_client
			.inputs
			.metrics
			.guardrail_checks
			.get_or_create(&crate::telemetry::metrics::GuardrailLabels {
				phase: crate::telemetry::metrics::GuardrailPhase::Request,
				action: GuardrailAction::Mask,
			})
			.get();
		assert_eq!(masked, 0, "{name} recorded a Mask before validation");
	}
}

#[tokio::test]
async fn realtime_request_remote_service_failure_forwards_raw_and_records_only_fail_open() {
	use wiremock::{Mock, MockServer, ResponseTemplate};
	let mock = MockServer::start().await;
	Mock::given(wiremock::matchers::method("POST"))
		.respond_with(ResponseTemplate::new(503))
		.expect(1)
		.mount(&mock)
		.await;
	let mut h = Harness::new(guard(vec![remote_request(&mock, true)], vec![]), B);
	let original = serde_json::to_vec_pretty(&request("alice@example.com")).unwrap();
	h.client
		.write_all(&encoded(&original, 1, true, true))
		.await
		.unwrap();
	assert_eq!(next(&mut h.provider).await.payload, original);
	assert_eq!(h.actions(), [GuardrailAction::FailOpen]);
	for (action, expected) in [
		(GuardrailAction::FailOpen, 1),
		(GuardrailAction::Allow, 0),
		(GuardrailAction::Mask, 0),
	] {
		let count = h
			.policy_client
			.inputs
			.metrics
			.guardrail_checks
			.get_or_create(&crate::telemetry::metrics::GuardrailLabels {
				phase: crate::telemetry::metrics::GuardrailPhase::Request,
				action,
			})
			.get();
		assert_eq!(count, expected);
	}
	h.stop().await;
}

#[tokio::test]
async fn realtime_completed_text_retires_but_later_copies_are_reinspected() {
	const LIMIT: usize = 2048;
	let text = "!".repeat(900);
	assert!(3 * text.len() > LIMIT);
	let mut h = Harness::new(guard(vec![], vec![rule("reject")]), LIMIT);
	for n in 0..3 {
		let id = format!("retired-{n}");
		let item_id = format!("retired-item-{n}");
		send(&mut h.provider, &created(&id), false).await;
		let terminal = done(&id, vec![item(&item_id, &text)]);
		assert!(serde_json::to_vec(&terminal).unwrap().len() < LIMIT);
		send(&mut h.provider, &terminal, false).await;
		h.provider
			.write_all(&encoded(b"retired", 9, true, false))
			.await
			.unwrap();
		let values = through_ping(&mut h.client, b"retired").await;
		assert!(values.contains(&terminal));
		assert!(!values.iter().any(|value| value["type"] == "error"));
	}
	let retrieval =
		event(json!({"type":"conversation.item.retrieved","item":item("retired-item-0",&text)}));
	let repeated_terminal = done("retired-0", vec![item("retired-item-0", &text)]);
	for value in [&retrieval, &repeated_terminal] {
		send(&mut h.provider, value, false).await;
	}
	h.provider
		.write_all(&encoded(b"reinspected", 9, true, false))
		.await
		.unwrap();
	let values = through_ping(&mut h.client, b"reinspected").await;
	assert!(values.contains(&retrieval));
	assert!(values.contains(&repeated_terminal));
	assert!(!values.iter().any(|value| value["type"] == "error"));
	// After retirement there is no historical equality promise. A new complete
	// copy is inspected again instead of bypassing protection as already seen.
	let late = event(
		json!({"type":"conversation.item.retrieved","item":item("retired-item-0","alice@example.com")}),
	);
	send(&mut h.provider, &late, false).await;

	h.provider
		.write_all(&encoded(b"late-copy", 9, true, false))
		.await
		.unwrap();
	let values = through_ping(&mut h.client, b"late-copy").await;
	assert_eq!(
		values
			.iter()
			.filter(|value| value["type"] == "error")
			.count(),
		1
	);
	assert!(
		!serde_json::to_string(&values)
			.unwrap()
			.contains("alice@example.com")
	);
	assert_eq!(h.actions(), [GuardrailAction::Reject]);
	h.client
		.write_all(&encoded(b"retired-no-cancel", 9, true, true))
		.await
		.unwrap();
	assert!(
		through_ping(&mut h.provider, b"retired-no-cancel")
			.await
			.is_empty(),
		"a retired copy cannot cancel a completed response"
	);
	h.stop().await;
}

#[tokio::test]
async fn realtime_unbound_complete_assistant_copies_are_inspected_without_inventing_cancel_id() {
	for pending_first in [false, true] {
		let mut h = Harness::new(guard(vec![], vec![rule("reject")]), B);
		let safe =
			event(json!({"type":"conversation.item.retrieved","item":item("unbound-safe","harmless")}));
		send(&mut h.provider, &safe, false).await;
		assert_eq!(
			serde_json::from_slice::<Value>(&next(&mut h.client).await.payload).unwrap(),
			safe
		);
		if pending_first {
			let mut pending = item("unbound-bad", "alice@");
			pending["status"] = json!("in_progress");
			send(
				&mut h.provider,
				&event(json!({"type":"conversation.item.created","item":pending})),
				false,
			)
			.await;
			h.provider
				.write_all(&encoded(b"still-held", 9, true, false))
				.await
				.unwrap();
			assert!(through_ping(&mut h.client, b"still-held").await.is_empty());
		}
		let bad = event(
			json!({"type":"conversation.item.done","item":item("unbound-bad","alice@example.com")}),
		);
		send(&mut h.provider, &bad, false).await;
		send(&mut h.provider, &bad, false).await;
		h.provider
			.write_all(&encoded(b"unbound-complete", 9, true, false))
			.await
			.unwrap();
		let values = through_ping(&mut h.client, b"unbound-complete").await;
		assert_eq!(
			values
				.iter()
				.filter(|value| value["type"] == "error")
				.count(),
			1
		);
		assert!(
			!serde_json::to_string(&values)
				.unwrap()
				.contains("alice@example.com")
		);
		h.client
			.write_all(&encoded(b"no-target", 9, true, true))
			.await
			.unwrap();
		assert!(
			through_ping(&mut h.provider, b"no-target").await.is_empty(),
			"unbound item has no response identity to cancel"
		);
		assert_eq!(h.actions(), [GuardrailAction::Reject]);
		h.stop().await;
	}
}

#[tokio::test(start_paused = true)]
async fn realtime_terminal_error_teardown_is_bounded_when_client_and_output_queue_are_full() {
	let mut h = Harness::with_client_capacity(guard(vec![rule("reject")], vec![]), 2048, 64);
	let mut bytes = vec![];
	for _ in 0..3 {
		bytes.extend(encoded(&vec![b'x'; 512], 2, true, false));
	}
	let truncated = encoded(b"unfinished", 1, true, false);
	bytes.extend_from_slice(&truncated[..3]);
	h.provider.write_all(&bytes).await.unwrap();
	h.provider.shutdown().await.unwrap();
	// Do not drain the client. One partially written frame fills its socket;
	// two further frames occupy the writer queue when terminal error enqueue runs.
	tokio::time::timeout(Duration::from_secs(12), &mut h.task)
		.await
		.expect("terminal error enqueue prevented bounded writer teardown")
		.unwrap();
	let mut emitted = vec![];
	h.client.read_to_end(&mut emitted).await.unwrap();
	assert_eq!(
		emitted.len(),
		64,
		"fixture must really saturate the downstream socket"
	);
	assert_eq!(&emitted[..4], &[0x82, 126, 2, 0]);
	assert!(h.actions().is_empty());
}
