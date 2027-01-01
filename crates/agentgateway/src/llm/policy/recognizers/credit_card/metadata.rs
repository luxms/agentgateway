use super::Descriptor;

pub(super) const DESCRIPTOR: Descriptor = Descriptor {
	id: "creditCard",
	name: "Credit card",
	description: "Credit card numbers with existing checksum validation.",
	entity_type: "CREDIT_CARD",
	streaming_profile: "monotone-open-spans",
	tokenization: None,
};
