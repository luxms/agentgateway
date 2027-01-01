use serde_json::json;

use super::*;

fn observe(state: &mut ChatEventState, value: Value) -> Result<Vec<u64>, crate::http::Error> {
	state.observe_json(&value, 16, |_| Ok(()))
}

#[test]
fn fields_keep_explicit_choice_identity_and_original_positions() {
	let mut state = ChatEventState::new(None);
	let value = json!({"choices":[
		{"index":7,"delta":{"content":"","refusal":"no","reasoning":"why","reasoning_content":"thought"}},
		{"index":2,"delta":{"content":null,"reasoning":"second"},"finish_reason":"stop"}
	]});
	let mut seen = Vec::new();
	let finished = state
		.observe_json(&value, 16, |field| {
			seen.push((
				field.choice_index,
				field.choice_position,
				field.field,
				field.text.to_owned(),
			));
			Ok(())
		})
		.unwrap();
	assert_eq!(
		seen,
		vec![
			(7, 0, "content", "".into()),
			(7, 0, "refusal", "no".into()),
			(7, 0, "reasoning", "why".into()),
			(7, 0, "reasoning_content", "thought".into()),
			(2, 1, "reasoning", "second".into())
		]
	);
	assert_eq!(finished, [2]);
	assert!(state.validate_eof().is_err());
	assert_eq!(
		observe(
			&mut state,
			json!({"choices":[{"index":7,"finish_reason":""}]})
		)
		.unwrap(),
		[7]
	);
	state.validate_eof().unwrap();
}

#[test]
fn hidden_typed_metadata_is_checked_without_strengthening_flattened_fields() {
	for field in ["model", "service_tier", "role"] {
		for bad in [json!(false), json!(42), json!([]), json!({})] {
			let value = if field == "role" {
				json!({"choices":[{"index":0,"delta":{"role":bad}}]})
			} else {
				let mut value = json!({});
				value[field] = bad;
				value
			};
			assert!(
				observe(&mut ChatEventState::new(None), value).is_err(),
				"field={field}"
			);
		}
		for allowed in [Value::Null, json!(""), json!("unusual-but-valid-string")] {
			let value = if field == "role" {
				json!({"choices":[{"index":0,"delta":{"role":allowed}}]})
			} else {
				let mut value = json!({});
				value[field] = allowed;
				value
			};
			observe(&mut ChatEventState::new(None), value).unwrap();
		}
	}
	let mut state = ChatEventState::new(None);
	let value = json!({"id":{"vendor":"id"},"created":[1,2],"system_fingerprint":false});
	observe(&mut state, value.clone()).unwrap();
	observe(&mut state, value).unwrap();
	state.observe_done().unwrap();
	state.validate_eof().unwrap();
}

#[test]
fn signature_placement_and_value_rules_remain_compatible() {
	for key in SIGNATURES {
		for value in [
			Value::Null,
			json!(""),
			json!("signature"),
			json!(0),
			json!(false),
			json!([]),
			json!({}),
		] {
			for choice in [false, true] {
				let mut event = json!({"choices":[{"index":0,"delta":{"reasoning":"signed text"}}]});
				if choice {
					event["choices"][0][key] = value.clone();
				} else {
					event[key] = value.clone();
				}
				assert_eq!(
					observe(&mut ChatEventState::new(None), event).is_ok(),
					value.is_null() || value.as_str() == Some("")
				);
			}
			let mut event = json!({"choices":[{"index":0,"delta":{"reasoning":"signed text"}}]});
			event["choices"][0]["delta"][key] = value.clone();
			let mut state = ChatEventState::new(None);
			observe(&mut state, event.clone()).unwrap();
			observe(&mut state, event).unwrap();
			state.observe_done().unwrap();
			state.validate_eof().unwrap();
		}
	}
}

#[test]
fn completion_and_absent_null_empty_shapes_keep_existing_distinctions() {
	observe(
		&mut ChatEventState::new(None),
		json!({"vendor":"metadata-only"}),
	)
	.unwrap();
	assert!(observe(&mut ChatEventState::new(None), json!({"choices":null})).is_err());
	let mut done = ChatEventState::new(None);
	done.observe_done().unwrap();
	done.validate_eof().unwrap();
	assert!(done.observe_done().is_err());
	assert!(observe(&mut done, json!({})).is_err());
	for delta in [Value::Null, json!({})] {
		let mut state = ChatEventState::new(None);
		observe(
			&mut state,
			json!({"choices":[{"index":0,"finish_reason":"stop"}]}),
		)
		.unwrap();
		observe(
			&mut state,
			json!({"choices":[{"index":0,"delta":delta,"finish_reason":"stop"}]}),
		)
		.unwrap();
		state.validate_eof().unwrap();
		assert!(
			observe(
				&mut state,
				json!({"choices":[{"index":0,"delta":{"content":null}}]})
			)
			.is_err()
		);
	}
}

#[test]
fn metadata_budget_counts_new_retention_but_refunds_replaced_usage() {
	let role = json!("x".repeat(100));
	let limit = metadata_size("role", &role, 1024).unwrap();
	let mut exact = ChatEventState::new(Some(limit));
	observe(
		&mut exact,
		json!({"choices":[{"index":0,"delta":{"role":role.clone()}}]}),
	)
	.unwrap();
	observe(
		&mut exact,
		json!({"choices":[{"index":0,"delta":{"role":role.clone()}}]}),
	)
	.unwrap();
	assert!(
		observe(
			&mut exact,
			json!({"choices":[{"index":1,"delta":{"role":role.clone()}}]})
		)
		.is_err()
	);
	assert!(
		observe(
			&mut ChatEventState::new(Some(limit - 1)),
			json!({"choices":[{"index":0,"delta":{"role":role}}]})
		)
		.is_err()
	);
	let mut state = ChatEventState::new(Some(256));
	for tokens in 0..1000 {
		observe(
			&mut state,
			json!({"usage":{"prompt_tokens":tokens,"completion_tokens":tokens,"total_tokens":2*tokens}}),
		)
		.unwrap();
	}
	let (metadata, _) = state.into_parts();
	assert_eq!(metadata["usage"]["total_tokens"], 1998);
}

#[test]
fn finished_choice_ids_cannot_reopen_or_evade_lifetime_choice_limit() {
	let mut state = ChatEventState::new(Some(1024));
	let first = json!({"choices":[{"index":10,"finish_reason":"stop"}]});
	state.observe_json(&first, 1, |_| Ok(())).unwrap();
	state.observe_json(&first, 1, |_| Ok(())).unwrap();
	assert!(
		state
			.observe_json(
				&json!({"choices":[{"index":20,"finish_reason":"stop"}]}),
				1,
				|_| Ok(())
			)
			.is_err()
	);
	assert!(
		state
			.observe_json(
				&json!({"choices":[{"index":10,"delta":{"content":"later"}}]}),
				1,
				|_| Ok(())
			)
			.is_err()
	);
}
