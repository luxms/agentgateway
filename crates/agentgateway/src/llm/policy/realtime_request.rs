//! Complete Realtime request events with concrete, independently scoped text slots.
use serde_json::Value;

use super::*;

pub(crate) fn parse_event(payload: &[u8], limit: usize) -> anyhow::Result<Value> {
	anyhow::ensure!(payload.len() <= limit, "Realtime event limit exceeded");
	let value = super::streaming_json::from_slice(payload)?;
	anyhow::ensure!(
		value.is_object() && value["type"].is_string(),
		"invalid Realtime event envelope"
	);
	Ok(value)
}

#[derive(Clone, Copy)]
enum Location {
	Instructions {
		session: bool,
	},
	Part {
		input: Option<usize>,
		part: usize,
		field: &'static str,
	},
	ToolOutput {
		input: Option<usize>,
	},
}
impl Location {
	fn get(self, value: &Value) -> &Value {
		let item = |input| match input {
			Some(index) => &value["response"]["input"][index],
			None => &value["item"],
		};
		match self {
			Self::Instructions { session } => {
				&value[if session { "session" } else { "response" }]["instructions"]
			},
			Self::Part { input, part, field } => &item(input)["content"][part][field],
			Self::ToolOutput { input } => &item(input)["output"],
		}
	}
	fn item(value: &mut Value, input: Option<usize>) -> &mut Value {
		match input {
			Some(index) => &mut value["response"]["input"][index],
			None => &mut value["item"],
		}
	}
	fn value(self, value: &mut Value) -> &mut Value {
		match self {
			Self::Instructions { session } => {
				&mut value[if session { "session" } else { "response" }]["instructions"]
			},
			Self::Part { input, part, field } => &mut Self::item(value, input)["content"][part][field],
			Self::ToolOutput { input } => &mut Self::item(value, input)["output"],
		}
	}
}
struct Slot {
	location: Location,
	role: Strng,
	scope: ContentScope,
}
struct EventRequest {
	value: Value,
	slots: Vec<Slot>,
	invalid: bool,
}
impl EventRequest {
	fn new(value: Value, limit: usize) -> anyhow::Result<Self> {
		let mut result = Self {
			value,
			slots: Vec::new(),
			invalid: false,
		};
		match result.value["type"].as_str().expect("validated envelope") {
			"conversation.item.create" => result.item(None)?,
			"session.update" => {
				anyhow::ensure!(
					result.value["session"].is_object(),
					"invalid Realtime session update"
				);
				result.instructions(true)?;
			},
			"response.create" => {
				if let Some(response) = result.value.get("response") {
					anyhow::ensure!(response.is_object(), "invalid Realtime response settings");
					result.instructions(false)?;
					if let Some(input) = result.value["response"]
						.get("input")
						.filter(|v| !v.is_null())
					{
						let count = input
							.as_array()
							.ok_or_else(|| anyhow::anyhow!("invalid Realtime inline input"))?
							.len();
						for index in 0..count {
							result.item(Some(index))?;
						}
					}
				}
			},
			"response.cancel"
			| "conversation.item.retrieve"
			| "conversation.item.delete"
			| "conversation.item.truncate"
			| "input_audio_buffer.append"
			| "input_audio_buffer.commit"
			| "input_audio_buffer.clear"
			| "output_audio_buffer.clear" => {},
			_ => anyhow::bail!("unsupported protected Realtime client operation"),
		}
		anyhow::ensure!(
			result.slots.len() <= (limit / 32).max(1),
			"Realtime text field limit exceeded"
		);
		Ok(result)
	}
	fn instructions(&mut self, session: bool) -> anyhow::Result<()> {
		let parent = &self.value[if session { "session" } else { "response" }];
		if let Some(text) = parent.get("instructions").filter(|v| !v.is_null()) {
			anyhow::ensure!(text.is_string(), "invalid Realtime instructions");
			self.slots.push(Slot {
				location: Location::Instructions { session },
				role: "system".into(),
				scope: ContentScope::SystemPrompt,
			});
		}
		Ok(())
	}
	fn item(&mut self, input: Option<usize>) -> anyhow::Result<()> {
		let item = Location::item(&mut self.value, input);
		match item["type"].as_str() {
			Some("message") => {
				let role = item["role"]
					.as_str()
					.ok_or_else(|| anyhow::anyhow!("missing Realtime message role"))?;
				anyhow::ensure!(
					matches!(role, "user" | "assistant" | "system" | "developer"),
					"unsupported Realtime message role"
				);
				let scope = if matches!(role, "system" | "developer") {
					ContentScope::SystemPrompt
				} else {
					ContentScope::Messages
				};
				let role = strng::new(role);
				let content = item["content"]
					.as_array()
					.ok_or_else(|| anyhow::anyhow!("invalid Realtime message content"))?;
				for (part, value) in content.iter().enumerate() {
					let field = match value["type"].as_str() {
						Some("input_text" | "output_text" | "text") => Some("text"),
						Some("input_audio" | "output_audio" | "audio") => value
							.get("transcript")
							.filter(|v| !v.is_null())
							.map(|_| "transcript"),
						Some("input_image" | "image" | "image_url") => None,
						_ => anyhow::bail!("unsupported Realtime message content"),
					};
					if let Some(field) = field {
						anyhow::ensure!(value[field].is_string(), "invalid Realtime message text");
						self.slots.push(Slot {
							location: Location::Part { input, part, field },
							role: role.clone(),
							scope,
						});
					}
				}
			},
			Some("function_call_output") => {
				anyhow::ensure!(item["output"].is_string(), "invalid Realtime tool result");
				self.slots.push(Slot {
					location: Location::ToolOutput { input },
					role: "tool".into(),
					scope: ContentScope::ToolOutput,
				});
			},
			Some("function_call" | "item_reference") => {},
			_ => anyhow::bail!("unsupported protected Realtime input item"),
		}
		Ok(())
	}
}
impl RequestType for EventRequest {
	fn input_format() -> crate::llm::InputFormat {
		crate::llm::InputFormat::Realtime
	}
	fn body_is_json(&self) -> bool {
		true
	}
	fn supports_model(&self) -> bool {
		false
	}
	fn model(&mut self) -> &mut Option<String> {
		unimplemented!("Realtime event does not expose a model override")
	}
	fn prepend_prompts(&mut self, _: Vec<crate::llm::SimpleChatCompletionMessage>) {}
	fn append_prompts(&mut self, _: Vec<crate::llm::SimpleChatCompletionMessage>) {}
	fn to_llm_request(&self, _: Strng, _: bool) -> Result<crate::llm::LLMRequest, AIError> {
		unimplemented!("Realtime event is not an HTTP request")
	}
	fn to_value(&self) -> serde_json::Result<Value> {
		if self.invalid {
			return Err(serde::ser::Error::custom(
				"Realtime guard changed message count or roles",
			));
		}
		Ok(self.value.clone())
	}
	fn get_messages(&self) -> Vec<crate::llm::SimpleChatCompletionMessage> {
		self
			.slots
			.iter()
			.map(|slot| crate::llm::SimpleChatCompletionMessage {
				role: slot.role.clone(),
				content: strng::new(
					slot
						.location
						.get(&self.value)
						.as_str()
						.expect("validated string slot"),
				),
			})
			.collect()
	}
	fn set_messages(&mut self, messages: Vec<crate::llm::SimpleChatCompletionMessage>) {
		if messages.len() != self.slots.len()
			|| messages
				.iter()
				.zip(&self.slots)
				.any(|(message, slot)| message.role != slot.role)
		{
			self.invalid = true;
			return;
		}
		for (message, slot) in messages.into_iter().zip(&self.slots) {
			*slot.location.value(&mut self.value) = Value::String(message.content.to_string());
		}
	}
	fn visit_text_mut(&mut self, f: &mut dyn FnMut(crate::llm::RequestText, &mut String)) {
		for (index, slot) in self.slots.iter().enumerate() {
			let Value::String(text) = slot.location.value(&mut self.value) else {
				unreachable!("validated string slot")
			};
			f(
				crate::llm::RequestText {
					scope: slot.scope,
					get_messages_idx: Some(index),
				},
				text,
			);
		}
	}
}
fn validate_mutation(request: &dyn RequestType, limit: usize) -> anyhow::Result<()> {
	super::streaming_replay::bounded_json(&request.to_value()?, limit)?;
	Ok(())
}

pub(crate) enum RequestDecision {
	Forward(Option<Bytes>),
	Blocked(StreamingGuardrailOutcome),
}
impl PromptGuard {
	#[allow(clippy::too_many_arguments)]
	pub(crate) async fn inspect_realtime_request(
		&self,
		payload: &[u8],
		limit: usize,
		client: &PolicyClient,
		headers: &HeaderMap,
		original: Option<&cel::RequestSnapshot>,
		log: Option<&GuardrailLog>,
	) -> anyhow::Result<RequestDecision> {
		if self.request.is_empty() {
			return Ok(RequestDecision::Forward(None));
		}
		anyhow::ensure!(
			!self
				.request
				.iter()
				.any(|guard| guard.scope.contains(&ContentScope::ToolInput)),
			"Realtime request ToolInput guards are not supported"
		);
		let value = parse_event(payload, limit)?;
		let mut request = EventRequest::new(value.clone(), limit)?;
		if request.slots.is_empty() {
			return Ok(RequestDecision::Forward(None));
		}
		let event_log = GuardrailLog::default();
		let result = async {
			for guard in &self.request {
				let (action, rejected) = Policy::apply_single_request_guard(
					guard,
					&mut request,
					headers,
					client,
					original.and_then(|s| s.jwt.clone()),
					original,
					log.map(|_| &event_log),
					Some((validate_mutation, limit)),
				)
				.await?;
				Policy::record_guardrail_trip(client, GuardrailPhase::Request, action);
				if let Some(response) = rejected {
					let bytes = response.into_body().collect().await?.to_bytes();
					anyhow::ensure!(
						bytes.len() <= limit,
						"Realtime rejection body limit exceeded"
					);
					return Ok(RequestDecision::Blocked(
						StreamingGuardrailOutcome::Blocked(bytes),
					));
				}
			}
			Ok(RequestDecision::Forward(if request.value == value {
				None
			} else {
				Some(super::streaming_replay::bounded_json(&request.to_value()?, limit)?.into())
			}))
		}
		.await;
		if let Some(log) = log {
			merge_most_severe_guardrails(log, event_log);
		}
		result
	}
}
