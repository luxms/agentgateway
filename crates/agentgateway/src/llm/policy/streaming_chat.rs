//! Borrowed Chat Completions fields for streamed response inspection.
//!
//! Choice indices are supplied by the protocol, never inferred from array order.
//! Reasoning details retain their legacy per-choice traversal until item identity
//! can be resolved independently.

use serde_json::Value;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum ChatTextField {
	Content,
	Reasoning,
	ReasoningContent,
	LegacyReasoningDetails,
}

pub(super) struct ChatChoice<'a> {
	choice: &'a Value,
	delta: &'a Value,
}

impl ChatChoice<'_> {
	pub fn index(&self) -> Option<u64> {
		self.choice.get("index")?.as_u64()
	}

	pub fn reasoning_details(&self) -> impl Iterator<Item = &str> {
		self
			.delta
			.get("reasoning_details")
			.and_then(Value::as_array)
			.into_iter()
			.flatten()
			.filter_map(|detail| {
				let field = match detail.get("type")?.as_str()? {
					"reasoning.text" => "text",
					"reasoning.summary" => "summary",
					_ => return None,
				};
				detail.get(field)?.as_str()
			})
	}

	pub fn text_fields(&self) -> impl Iterator<Item = (ChatTextField, &str)> {
		[
			(ChatTextField::Content, "content"),
			(ChatTextField::Reasoning, "reasoning"),
			(ChatTextField::ReasoningContent, "reasoning_content"),
		]
		.into_iter()
		.filter_map(|(field, key)| Some((field, self.delta.get(key)?.as_str()?)))
	}
}

/// `Some(empty)` still identifies a Chat Completions event such as usage-only output.
pub(super) fn choices(event: &Value) -> Option<impl Iterator<Item = ChatChoice<'_>>> {
	Some(
		event
			.get("choices")?
			.as_array()?
			.iter()
			.filter_map(|choice| {
				Some(ChatChoice {
					choice,
					delta: choice.get("delta")?,
				})
			}),
	)
}

#[cfg(test)]
mod tests {
	use serde_json::json;

	use super::*;

	#[test]
	fn simple_fields_keep_choice_and_field_order_without_mutation() {
		let event = json!({
			"choices": [
				{"index": 8, "delta": {"content": "a", "reasoning": "b", "reasoning_content": "c"}},
				{"index": 2, "delta": {"content": "d", "reasoning": "e", "reasoning_content": "f"}}
			],
			"metadata": {"unknown": true}
		});
		let before = serde_json::to_string(&event).unwrap();
		let views: Vec<_> = choices(&event).unwrap().collect();
		let fields: Vec<_> = views.iter().flat_map(ChatChoice::text_fields).collect();
		assert_eq!(
			fields,
			vec![
				(ChatTextField::Content, "a"),
				(ChatTextField::Reasoning, "b"),
				(ChatTextField::ReasoningContent, "c"),
				(ChatTextField::Content, "d"),
				(ChatTextField::Reasoning, "e"),
				(ChatTextField::ReasoningContent, "f"),
			]
		);
		assert!(std::ptr::eq(
			fields[0].1.as_ptr(),
			event["choices"][0]["delta"]["content"]
				.as_str()
				.unwrap()
				.as_ptr()
		));
		assert_eq!(serde_json::to_string(&event).unwrap(), before);
	}

	#[test]
	fn absent_null_and_non_string_fields_are_not_text() {
		let event = json!({"choices": [
			{}, {"delta": null},
			{"delta": {"content": null, "reasoning": 1, "reasoning_content": []}},
			{"delta": {"content": "", "refusal": "excluded", "tool_calls": [{"function": {"arguments": "excluded"}}]}}
		]});
		let views: Vec<_> = choices(&event).unwrap().collect();
		assert_eq!(views.len(), 3);
		let fields: Vec<_> = views.iter().flat_map(ChatChoice::text_fields).collect();
		assert_eq!(fields, vec![(ChatTextField::Content, "")]);
	}

	#[test]
	fn usage_only_choices_are_distinct_from_other_protocols() {
		let usage = json!({"choices": [], "usage": {"total_tokens": 1}});
		assert_eq!(choices(&usage).unwrap().count(), 0);
		for other in [
			json!({"delta": {"text": "anthropic"}}),
			json!({"choices": null}),
			json!({"choices": {}}),
		] {
			assert!(choices(&other).is_none());
		}
	}
}
