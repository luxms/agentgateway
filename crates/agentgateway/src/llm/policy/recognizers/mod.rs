//! Compile-time recognizer inventory. The gateway links one final executable.
//!
//! Recognition algorithms, streaming state and metadata live together in the
//! child folders. Private policy module aliases preserve the reviewed scanners'
//! internal import paths during this extraction; there are no code copies.

use super::Builtin;
pub(crate) use super::pii::{Recognizer, RecognizerResult};

#[cfg(feature = "recognizer-ca-sin")]
#[path = "ca_sin/metadata.rs"]
mod ca_sin;
#[cfg(feature = "recognizer-credit-card")]
#[path = "credit_card/metadata.rs"]
mod credit_card;
#[cfg(feature = "recognizer-email")]
#[path = "email/metadata.rs"]
mod email;
#[cfg(feature = "recognizer-phone")]
#[path = "phone/metadata.rs"]
mod phone;
#[cfg(feature = "recognizer-ssn")]
#[path = "us_ssn/metadata.rs"]
mod us_ssn;

#[derive(Debug, Clone, Copy, serde::Serialize)]
pub(crate) struct TokenizationMetadata {
	pub(crate) tag: &'static str,
}

#[derive(Debug, Clone, serde::Serialize)]
pub(crate) struct StreamingMetadata {
	pub(crate) profile: &'static str,
}

#[derive(Debug, Clone, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct RecognizerMetadata {
	pub(crate) id: &'static str,
	pub(crate) name: &'static str,
	pub(crate) description: &'static str,
	pub(crate) entity_type: &'static str,
	pub(crate) settings_schema: serde_json::Value,
	pub(crate) streaming: StreamingMetadata,
	#[serde(skip_serializing_if = "Option::is_none")]
	pub(crate) tokenization: Option<TokenizationMetadata>,
}

pub(super) struct Descriptor {
	id: &'static str,
	name: &'static str,
	description: &'static str,
	entity_type: &'static str,
	streaming_profile: &'static str,
	tokenization: Option<TokenizationMetadata>,
}

type RecognizerFactory = fn() -> &'static dyn Recognizer;

static REGISTRY: &[(&Descriptor, RecognizerFactory)] = &[
	#[cfg(feature = "recognizer-email")]
	(&email::DESCRIPTOR, || &**super::pii::EMAIL),
	#[cfg(feature = "recognizer-phone")]
	(&phone::DESCRIPTOR, || &*super::pii::PHONE),
	#[cfg(feature = "recognizer-credit-card")]
	(&credit_card::DESCRIPTOR, || &*super::pii::CC),
	#[cfg(feature = "recognizer-ssn")]
	(&us_ssn::DESCRIPTOR, || &*super::pii::SSN),
	#[cfg(feature = "recognizer-ca-sin")]
	(&ca_sin::DESCRIPTOR, || &*super::pii::CA_SIN),
];

impl Descriptor {
	fn metadata(&self) -> RecognizerMetadata {
		RecognizerMetadata {
			id: self.id,
			name: self.name,
			description: self.description,
			entity_type: self.entity_type,
			settings_schema: serde_json::json!({
				"type": "object", "properties": {}, "additionalProperties": false
			}),
			streaming: StreamingMetadata {
				profile: self.streaming_profile,
			},
			tokenization: self.tokenization,
		}
	}
}

pub(crate) fn descriptors() -> Vec<RecognizerMetadata> {
	REGISTRY
		.iter()
		.map(|(descriptor, _)| descriptor.metadata())
		.collect()
}

pub(crate) fn descriptor(id: &str) -> Option<RecognizerMetadata> {
	REGISTRY
		.iter()
		.find(|(d, _)| d.id == id)
		.map(|(d, _)| d.metadata())
}

pub(crate) fn get(builtin: &Builtin) -> Option<&'static dyn Recognizer> {
	get_by_id(builtin.id())
}

pub(crate) fn get_by_id(id: &str) -> Option<&'static dyn Recognizer> {
	REGISTRY
		.iter()
		.find(|(d, _)| d.id == id)
		.map(|(_, get)| get())
}

pub(crate) fn validate_registry() -> Result<(), String> {
	validate_descriptors(REGISTRY.iter().map(|(d, _)| *d))
}

pub(crate) fn valid_token_tag(tag: &str) -> bool {
	!tag.is_empty()
		&& tag.len() <= 32
		&& tag.as_bytes()[0].is_ascii_uppercase()
		&& tag
			.bytes()
			.all(|b| b.is_ascii_uppercase() || b.is_ascii_digit() || b == b'_')
}

fn validate_descriptors<'a>(
	descriptors: impl IntoIterator<Item = &'a Descriptor>,
) -> Result<(), String> {
	let mut ids = std::collections::HashSet::new();
	let mut tags = std::collections::HashSet::new();
	for descriptor in descriptors {
		if !ids.insert(descriptor.id) {
			return Err(format!("duplicate recognizer ID: {}", descriptor.id));
		}
		if let Some(tokenization) = descriptor.tokenization {
			let tag = tokenization.tag;
			if !valid_token_tag(tag) {
				return Err(format!(
					"invalid token tag for recognizer {}",
					descriptor.id
				));
			}
			if !tags.insert(tag) {
				return Err(format!("duplicate recognizer token tag: {tag}"));
			}
		}
	}
	Ok(())
}

#[cfg(test)]
mod registry_tests {
	use super::*;
	#[test]
	fn registry_inventory_matches_compiled_features() {
		validate_registry().unwrap();
		for (id, enabled) in [
			("email", cfg!(feature = "recognizer-email")),
			("phoneNumber", cfg!(feature = "recognizer-phone")),
			("creditCard", cfg!(feature = "recognizer-credit-card")),
			("ssn", cfg!(feature = "recognizer-ssn")),
			("caSin", cfg!(feature = "recognizer-ca-sin")),
		] {
			assert_eq!(descriptor(id).is_some(), enabled, "{id}");
			assert_eq!(get_by_id(id).is_some(), enabled, "{id}");
			if let (Some(metadata), Some(recognizer)) = (descriptor(id), get_by_id(id)) {
				assert_eq!(metadata.entity_type, recognizer.name(), "{id}");
			}
		}
		assert!(get_by_id("unknown").is_none());
	}

	#[test]
	fn recognizer_settings_are_not_silently_ignored() {
		assert!(
			serde_json::from_value::<super::super::RegexRule>(serde_json::json!({"builtin": "email"}))
				.is_ok()
		);
		assert!(
			serde_json::from_value::<super::super::RegexRule>(
				serde_json::json!({"builtin": "email", "settings": {"unsupported": true}})
			)
			.is_err()
		);
	}

	#[test]
	fn configured_missing_recognizers_fail_in_every_guard_mode() {
		for id in ["email", "phoneNumber", "creditCard", "ssn", "caSin"] {
			for phase in ["request", "response"] {
				for mode in ["Disabled", "Enabled", "Buffered"] {
					let mut value = serde_json::json!({ "streaming": mode });
					value[phase] = serde_json::json!([{ "regex": { "rules": [{ "builtin": id }] } }]);
					let policy: super::super::PromptGuard = serde_json::from_value(value).unwrap();
					let validation = policy.validate_fragment();
					if get_by_id(id).is_none() {
						assert!(
							validation.unwrap_err().contains("not compiled"),
							"{phase}/{mode}/{id}"
						);
						assert!(policy.verified_builtin().is_none());
					} else {
						validation.unwrap();
					}
				}
			}
		}
	}
	fn descriptor_with(id: &'static str, tag: &'static str) -> Descriptor {
		Descriptor {
			id,
			name: "test",
			description: "test",
			entity_type: "TEST",
			streaming_profile: "none",
			tokenization: Some(TokenizationMetadata { tag }),
		}
	}
	#[test]
	fn duplicate_tags_and_invalid_token_syntax_are_rejected() {
		let first = descriptor_with("first", "EMAIL");
		let same_tag = descriptor_with("second", "EMAIL");
		assert!(validate_descriptors([&first, &same_tag]).is_err());
		let same_id = descriptor_with("first", "PHONE");
		assert!(validate_descriptors([&first, &same_id]).is_err());
		for tag in [
			"",
			"email",
			"1EMAIL",
			"EMAIL>",
			"EMAIL-TAG",
			"EMAIL TAG",
			"ABCDEFGHIJKLMNOPQRSTUVWXYZABCDEFG",
		] {
			assert!(
				validate_descriptors([&descriptor_with("test", tag)]).is_err(),
				"{tag}"
			);
		}
		assert!(validate_descriptors([&descriptor_with("test", "CUSTOM_2")]).is_ok());
	}
}
