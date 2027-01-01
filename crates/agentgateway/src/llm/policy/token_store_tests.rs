use super::*;

#[test]
fn shared_store_deduplicates_within_tags_and_isolates_requests() {
	let mut store = TokenStore::new();
	let first = store.issue("TEST", "same original").unwrap();
	assert_eq!(first, store.issue("TEST", "same original").unwrap());
	let second = store.issue("TEST_LONG", "same original").unwrap();
	assert_ne!(first, second);
	assert_eq!(store.values.len(), 2);
	for token in [&first, &second] {
		assert_eq!(
			store.restore(token, &mut String::new(), true),
			"same original"
		);
	}
	let mut other = TokenStore::new();
	other.issue("TEST", "different request").unwrap();
	assert_eq!(other.restore(&first, &mut String::new(), true), first);
	assert!(!format!("{store:?}").contains("original"));
}

#[test]
fn tags_nonces_and_canonical_indices_must_match_an_issued_entry() {
	let mut store = TokenStore::new();
	let first = store.issue("TEST", "first secret").unwrap();
	store.issue("OTHER", "second secret").unwrap();
	let prefix = &store.prefixes["TEST"];
	for candidate in [
		first.replace("AGW_TOKEN_TEST_", "AGW_TOKEN_OTHER_"),
		first.replace("AGW_TOKEN_TEST_", "AGW_TOKEN_UNKNOWN_"),
		first.replace(&store.nonce, &"f".repeat(33)),
		format!("{prefix}1>"),
		format!("{prefix}00>"),
		format!("{prefix}-1>"),
		format!("{prefix}+0>"),
		format!("{prefix}184467440737095516160>"),
		format!("<AGW_EMAIL_{}_0>", store.nonce),
	] {
		assert_eq!(
			store.restore(&candidate, &mut String::new(), true),
			candidate
		);
		let mut pending = String::new();
		let restored: String = candidate
			.chars()
			.map(|c| store.restore(&c.to_string(), &mut pending, false))
			.collect();
		assert_eq!(restored + &store.restore("", &mut pending, true), candidate);
	}
}

#[test]
fn heterogeneous_adjacent_tokens_restore_at_every_utf8_boundary() {
	let mut store = TokenStore::new();
	let first = store.issue("TEST", "Привет").unwrap();
	let second = store.issue("TEST_LONG", "世界😀").unwrap();
	let wire = format!("é{first}{second}/{first}尾");
	let expected = "éПривет世界😀/Привет尾";
	for split in wire.char_indices().map(|(i, _)| i).chain([wire.len()]) {
		let mut pending = String::new();
		let output = store.restore(&wire[..split], &mut pending, false)
			+ &store.restore(&wire[split..], &mut pending, true);
		assert_eq!(output, expected, "split {split}");
		assert!(pending.is_empty());
	}
	let mut pending = String::new();
	let output: String = wire
		.chars()
		.map(|c| store.restore(&c.to_string(), &mut pending, false))
		.collect();
	assert_eq!(output, expected);
	assert!(pending.is_empty());
}

#[test]
fn unrecognized_runs_do_not_create_unbounded_pending_state() {
	let mut store = TokenStore::new();
	let issued = store.issue("TEST_LONG", "secret").unwrap();
	let max_pending = store.prefixes.values().map(String::len).max().unwrap() + 20;
	for text in [
		format!("<AGW_TOKEN_{}", "X".repeat(4096)),
		format!("{}{}", store.prefixes["TEST_LONG"], "9".repeat(4096)),
		format!("{}malformed {issued}", store.prefixes["TEST_LONG"]),
	] {
		let expected = store.restore(&text, &mut String::new(), true);
		let mut pending = String::new();
		let mut output = String::new();
		for ch in text.chars() {
			output.push_str(&store.restore(&ch.to_string(), &mut pending, false));
			assert!(pending.len() <= max_pending);
		}
		output.push_str(&store.restore("", &mut pending, true));
		assert_eq!(output, expected);
	}
}

#[test]
fn invalid_tags_and_mapping_overflow_are_errors_without_partial_entries() {
	let mut store = TokenStore::new();
	for tag in [
		"",
		"lower",
		"1TAG",
		"TAG>",
		"TAG-DASH",
		"ABCDEFGHIJKLMNOPQRSTUVWXYZABCDEFG",
	] {
		assert!(store.issue(tag, "secret").is_err());
	}
	assert!(store.values.is_empty());
	for index in 0..4096 {
		store.issue("TEST", &format!("value {index}")).unwrap();
	}
	assert!(store.issue("TEST", "value 0").is_ok());
	assert!(matches!(
		store.issue("OTHER", "value 0"),
		Err(AIError::RequestTooLarge)
	));
	assert_eq!(store.values.len(), 4096);
	assert!(!store.prefixes.contains_key("OTHER"));
}

#[test]
fn configuration_is_a_uniform_boolean_map_with_per_key_inheritance() {
	let mut global: Tokenization =
		serde_json::from_value(json!({"first":true,"second":true})).unwrap();
	global.overlay(serde_json::from_value(json!({"first":false})).unwrap());
	global.overlay(serde_json::from_value(json!({})).unwrap());
	assert_eq!(
		serde_json::to_value(&global).unwrap(),
		json!({"first":false,"second":true})
	);
	assert!(global.any_enabled());
	assert!(serde_json::from_str::<Tokenization>(r#"{"email":true,"email":false}"#).is_err());
	assert!(serde_norway::from_str::<Tokenization>("email: true\nemail: false\n").is_err());
	global.overlay(serde_json::from_value(json!({"second":false})).unwrap());
	assert!(!global.any_enabled());
	for invalid in [
		json!({"email":null}),
		json!({"email":"true"}),
		json!({"email":1}),
		json!({"email":{"enabled":true}}),
	] {
		assert!(serde_json::from_value::<Tokenization>(invalid).is_err());
	}
	assert!(
		serde_json::from_value::<Tokenization>(json!({"unknown":false}))
			.unwrap()
			.validate()
			.is_err()
	);
}

#[cfg(feature = "recognizer-phone")]
#[test]
fn disabling_is_uniform_but_enabling_requires_recognizer_capability() {
	let disabled: Tokenization = serde_json::from_value(json!({"phoneNumber":false})).unwrap();
	assert!(disabled.validate().is_ok());
	let enabled: Tokenization = serde_json::from_value(json!({"phoneNumber":true})).unwrap();
	assert!(
		enabled
			.validate()
			.unwrap_err()
			.contains("does not support tokenization")
	);
}

#[cfg(not(feature = "recognizer-email"))]
#[test]
fn compiled_out_email_is_explicitly_unavailable() {
	for enabled in [false, true] {
		let config: Tokenization = serde_json::from_value(json!({"email":enabled})).unwrap();
		assert!(config.validate().unwrap_err().contains("not compiled"));
	}
}

struct FixedRecognizer(Vec<(usize, usize)>);
impl recognizers::Recognizer for FixedRecognizer {
	fn name(&self) -> &str {
		"TEST"
	}
	fn recognize(&self, text: &str) -> Vec<recognizers::RecognizerResult> {
		self
			.0
			.iter()
			.map(|&(start, end)| recognizers::RecognizerResult {
				entity_type: "TEST".into(),
				matched: text.get(start..end).unwrap_or_default().into(),
				start,
				end,
				score: 1.0,
			})
			.collect()
	}
}

#[test]
fn all_recognizers_inspect_original_text_and_exact_duplicates_are_deterministic() {
	let first = FixedRecognizer(vec![(0, 3)]);
	let overlap = FixedRecognizer(vec![(0, 3), (4, 7)]);
	let mut store = TokenStore::new();
	let result = store
		.tokenize_text("abc def", &[("TEST", &first), ("OTHER", &overlap)])
		.unwrap()
		.unwrap();
	assert_eq!(store.values.len(), 2);
	assert_eq!(store.values[0].original, "abc");
	assert_eq!(store.values[1].original, "def");
	assert_eq!(store.values[1].tag, "OTHER");
	assert_eq!(store.restore(&result, &mut String::new(), true), "abc def");
}

#[test]
fn invalid_recognizer_ranges_fail_without_issuing_tokens() {
	for span in [(0, 0), (2, 1), (0, 100), (1, 2)] {
		let mut store = TokenStore::new();
		assert!(
			store
				.tokenize_text("éabc", &[("TEST", &FixedRecognizer(vec![span]))])
				.is_err()
		);
		assert!(store.values.is_empty());
	}
}

#[test]
fn partial_overlaps_fail_before_any_token_is_issued() {
	for overlap in [(1, 7), (0, 7), (1, 2)] {
		let mut store = TokenStore::new();
		assert!(
			store
				.tokenize_text(
					"abc def",
					&[
						("TEST", &FixedRecognizer(vec![(0, 3)])),
						("OTHER", &FixedRecognizer(vec![overlap])),
					]
				)
				.is_err()
		);
		assert!(store.values.is_empty());
	}
}
