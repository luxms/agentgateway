//! Exact complete/Buffered references for mixed-action delivery work.
//! These fixtures neither admit nor exercise the Enabled streaming path.
use super::*;

#[tokio::test]
async fn mixed_reference_earlier_mask_or_audit_outcome_uses_late_other_choice() {
	for buffered in [false, true] {
		for action in ["mask", "audit"] {
			for later_hit in [false, true] {
				let choices = vec![
					choice(0, "a@b.c | 4111111111111111"),
					choice(7, if later_hit { "000-00-0000" } else { "safe!" }),
				];
				let outcome = run(
					json!([
						builtin(action, "ssn", "prior", 450),
						builtin("reject", "email", "email-winner", 451),
						builtin("mask", "creditCard", "skipped", 452)
					]),
					choices.clone(),
					stream_choices(&choices),
					buffered,
				)
				.await;
				assert_rejection(&outcome, 451, "email-winner");
				let prior = if !later_hit {
					GuardrailAction::Allow
				} else if action == "mask" {
					GuardrailAction::Mask
				} else {
					GuardrailAction::Audit
				};
				assert_eq!(outcome.actions, [prior, GuardrailAction::Reject]);
				assert_eq!(
					message(&outcome, 0)["content"],
					"a@b.c | 4111111111111111",
					"guard after rejection is skipped"
				);
				assert_eq!(
					message(&outcome, 7)["content"],
					if later_hit && action == "mask" {
						"<SSN>"
					} else if later_hit {
						"000-00-0000"
					} else {
						"safe!"
					}
				);
			}
		}
	}
}

#[tokio::test]
async fn mixed_reference_late_earlier_reject_skips_downstream_mask_and_audit() {
	for buffered in [false, true] {
		for later_action in ["mask", "audit"] {
			for earlier_hit in [false, true] {
				let choices = vec![
					choice(0, "a@b.c"),
					choice(1, if earlier_hit { "000-00-0000" } else { "safe!" }),
				];
				let outcome = run(
					json!([
						builtin("reject", "ssn", "first-winner", 451),
						builtin(later_action, "email", "downstream", 452)
					]),
					choices.clone(),
					stream_choices(&choices),
					buffered,
				)
				.await;
				if earlier_hit {
					assert_rejection(&outcome, 451, "first-winner");
					assert_eq!(outcome.actions, [GuardrailAction::Reject]);
					assert_eq!(
						message(&outcome, 0)["content"],
						"a@b.c",
						"a downstream guard has no reference action or mutation"
					);
				} else {
					assert!(outcome.rejection.is_none());
					let expected = if later_action == "mask" {
						GuardrailAction::Mask
					} else {
						GuardrailAction::Audit
					};
					assert_eq!(outcome.actions, [GuardrailAction::Allow, expected]);
					assert_eq!(
						message(&outcome, 0)["content"],
						if later_action == "mask" {
							"<EMAIL_ADDRESS>"
						} else {
							"a@b.c"
						}
					);
				}
			}
		}
	}
}

const ISOLATED: [(&str, &str, &str); 5] = [
	("ssn", "000-00-0000", "<SSN>"),
	("caSin", "000-000-000", "<CA_SIN>"),
	("creditCard", "4111111111111111", "<CREDIT_CARD>"),
	("email", "a@b.c", "<EMAIL_ADDRESS>"),
	("phoneNumber", "212-555-0100", "<PHONE_NUMBER>"),
];

#[tokio::test]
async fn mixed_reference_each_builtin_mask_removes_later_audit_or_reject_match() {
	for buffered in [false, true] {
		for (name, text, marker) in ISOLATED {
			for after in ["audit", "reject"] {
				let choices = vec![choice(0, text)];
				let outcome = run(
					json!([
						builtin("mask", name, "mask", 450),
						builtin(after, name, "after", 451)
					]),
					choices.clone(),
					stream_choices(&choices),
					buffered,
				)
				.await;
				assert!(outcome.rejection.is_none());
				assert_eq!(
					outcome.actions,
					[GuardrailAction::Mask, GuardrailAction::Allow]
				);
				assert_eq!(message(&outcome, 0)["content"], marker);

				let outcome = run(
					json!([
						builtin(after, name, "before", 451),
						builtin("mask", name, "mask", 450)
					]),
					choices.clone(),
					stream_choices(&choices),
					buffered,
				)
				.await;
				if after == "reject" {
					assert_rejection(&outcome, 451, "before");
					assert_eq!(outcome.actions, [GuardrailAction::Reject]);
					assert_eq!(message(&outcome, 0)["content"], text);
				} else {
					assert!(outcome.rejection.is_none());
					assert_eq!(
						outcome.actions,
						[GuardrailAction::Audit, GuardrailAction::Mask]
					);
					assert_eq!(message(&outcome, 0)["content"], marker);
				}
			}
		}
	}
}

#[tokio::test]
async fn mixed_reference_single_and_duplicate_audit_do_not_mutate_and_keep_empty_allows() {
	for buffered in [false, true] {
		for (name, text, _) in ISOLATED {
			for count in [1, 2] {
				let guards: Vec<_> = (0..count)
					.map(|_| builtin("audit", name, "unused", 451))
					.collect();
				for hit in [false, true] {
					let source = if hit { text } else { "safe words!" };
					let choices = vec![choice(0, source)];
					let outcome = run(
						json!(guards),
						choices.clone(),
						stream_choices(&choices),
						buffered,
					)
					.await;
					assert!(outcome.rejection.is_none());
					assert_eq!(
						outcome.actions,
						vec![
							if hit {
								GuardrailAction::Audit
							} else {
								GuardrailAction::Allow
							};
							count
						]
					);
					assert_eq!(message(&outcome, 0)["content"], source);
				}
			}
		}
		for choices in [vec![], vec![choice(0, "")]] {
			let outcome = run(
				json!([
					builtin("audit", "email", "first", 450),
					builtin("audit", "ssn", "second", 451)
				]),
				choices.clone(),
				stream_choices(&choices),
				buffered,
			)
			.await;
			assert!(outcome.rejection.is_none());
			assert_eq!(
				outcome.actions,
				[GuardrailAction::Allow, GuardrailAction::Allow]
			);
		}
	}
}

#[tokio::test]
async fn mixed_reference_configured_reject_priority_keeps_only_visited_mixed_prefix() {
	for buffered in [false, true] {
		for ssn_present in [false, true] {
			let choices = vec![
				choice(0, "a@b.c | 4111111111111111"),
				choice(1, "212-555-0100"),
				choice(2, if ssn_present { "000-00-0000" } else { "safe!" }),
			];
			let outcome = run(
				json!([
					builtin("mask", "email", "mask", 450),
					builtin("audit", "phoneNumber", "audit", 450),
					builtin("reject", "ssn", "ssn-winner", 451),
					builtin("reject", "creditCard", "card-winner", 452),
					builtin("audit", "email", "skipped", 453)
				]),
				choices.clone(),
				stream_choices(&choices),
				buffered,
			)
			.await;
			if ssn_present {
				assert_rejection(&outcome, 451, "ssn-winner");
				assert_eq!(
					outcome.actions,
					[
						GuardrailAction::Mask,
						GuardrailAction::Audit,
						GuardrailAction::Reject
					]
				);
			} else {
				assert_rejection(&outcome, 452, "card-winner");
				assert_eq!(
					outcome.actions,
					[
						GuardrailAction::Mask,
						GuardrailAction::Audit,
						GuardrailAction::Allow,
						GuardrailAction::Reject
					]
				);
			}
			assert_eq!(
				message(&outcome, 0)["content"],
				"<EMAIL_ADDRESS> | 4111111111111111"
			);
		}
	}
}
