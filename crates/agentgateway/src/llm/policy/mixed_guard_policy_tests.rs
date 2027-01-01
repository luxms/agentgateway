use serde_json::json;

use super::*;

fn parse(response: serde_json::Value) -> PromptGuard {
	serde_json::from_value(json!({"streaming":"Enabled","response":response})).unwrap()
}

#[test]
fn mixed_guard_capability_preserves_actions_rules_duplicates_and_guard_boundaries() {
	let guard = parse(json!([
		{"regex":{"rules":[{"builtin":"email"},{"builtin":"ssn"},{"builtin":"email"}]}},
		{"regex":{"action":"audit","rules":[{"builtin":"email"},{"builtin":"ssn"}]}},
		{"regex":{"action":"reject","rules":[{"builtin":"creditCard"}]}}
	]));
	guard.validate().unwrap();
	let compiled = VerifiedBuiltinSequence::from_guards(&guard.response).unwrap();
	assert_eq!(
		compiled.actions.as_ref(),
		&[
			BuiltinGuardAction::Mask,
			BuiltinGuardAction::Audit,
			BuiltinGuardAction::Reject
		]
	);
	assert!(compiled.has_mask);
	assert_eq!(
		compiled
			.stages
			.iter()
			.map(|s| (s.guard, s.detector, s.action))
			.collect::<Vec<_>>(),
		vec![
			(0, StreamingBuiltin::Email, BuiltinGuardAction::Mask),
			(0, StreamingBuiltin::Ssn, BuiltinGuardAction::Mask),
			(0, StreamingBuiltin::Email, BuiltinGuardAction::Mask),
			(1, StreamingBuiltin::Email, BuiltinGuardAction::Audit),
			(1, StreamingBuiltin::Ssn, BuiltinGuardAction::Audit),
			(2, StreamingBuiltin::CreditCard, BuiltinGuardAction::Reject),
		]
	);
	let mut reversed = guard.response.clone();
	reversed.reverse();
	assert_ne!(
		Some(compiled),
		VerifiedBuiltinSequence::from_guards(&reversed)
	);
	let first = parse(json!([
		{"regex":{"action":"audit","rules":[{"builtin":"email"},{"builtin":"ssn"}]}},
		{"regex":{"action":"audit","rules":[{"builtin":"email"}]}}
	]));
	let moved = parse(json!([
		{"regex":{"action":"audit","rules":[{"builtin":"email"}]}},
		{"regex":{"action":"audit","rules":[{"builtin":"ssn"},{"builtin":"email"}]}}
	]));
	assert_ne!(
		VerifiedBuiltinSequence::from_guards(&first.response),
		VerifiedBuiltinSequence::from_guards(&moved.response),
		"identical flattened detectors retain distinct guard boundaries"
	);
}

#[test]
fn mixed_guard_capability_includes_single_and_pure_audit_without_masking() {
	for count in [1, 2, 3] {
		let response = (0..count).map(|_| json!({"regex":{"action":"audit","rules":[{"builtin":"phoneNumber"},{"builtin":"phoneNumber"}]}})).collect::<Vec<_>>();
		let guard = parse(json!(response));
		guard.validate().unwrap();
		assert!(guard.verified_builtin().is_none());
		assert!(VerifiedBuiltinRejectGuards::from_guards(&guard.response).is_none());
		assert!(VerifiedBuiltinMaskGuards::from_guards(&guard.response).is_none());
		let compiled = VerifiedBuiltinSequence::from_guards(&guard.response).unwrap();
		assert!(!compiled.has_mask);
		assert_eq!(
			compiled.actions.as_ref(),
			vec![BuiltinGuardAction::Audit; count]
		);
		assert_eq!(compiled.stages.len(), count * 2);
	}
}

#[test]
fn mixed_guard_capability_does_not_admit_custom_empty_or_other_scopes() {
	let mask = json!({"regex":{"rules":[{"builtin":"email"}]}});
	for second in [
		json!({"regex":{"action":"audit","rules":[{"pattern":"secret"}]}}),
		json!({"regex":{"action":"reject","rules":[]}}),
		json!({"scope":["messages","toolOutput"],"regex":{"action":"reject","rules":[{"builtin":"ssn"}]}}),
	] {
		let guard = parse(json!([mask, second]));
		assert!(VerifiedBuiltinSequence::from_guards(&guard.response).is_none());
		assert!(guard.validate().is_err());
	}
	let scoped = parse(
		json!([mask, {"scope":["toolInput"],"regex":{"action":"audit","rules":[{"builtin":"email"}]}}]),
	);
	assert!(VerifiedBuiltinSequence::from_guards(&scoped.response).is_none());
	assert!(VerifiedBuiltinSequence::from_tool_guards(&scoped.response).is_some());
	scoped.validate().unwrap();
	assert!(VerifiedBuiltinSequence::from_guards(&[]).is_none());
	let mut guard = parse(json!([mask]));
	guard.response[0].scope.clear();
	assert!(VerifiedBuiltinSequence::from_guards(&guard.response).is_none());
}
