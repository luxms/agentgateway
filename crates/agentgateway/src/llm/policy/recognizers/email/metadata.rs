use super::Descriptor;

pub(super) const DESCRIPTOR: Descriptor = Descriptor {
	id: "email",
	name: "Email",
	description: "Email addresses using the existing ASCII email grammar.",
	entity_type: "EMAIL_ADDRESS",
	streaming_profile: "monotone-open-spans",
	tokenization: Some(super::TokenizationMetadata { tag: "EMAIL" }),
};
