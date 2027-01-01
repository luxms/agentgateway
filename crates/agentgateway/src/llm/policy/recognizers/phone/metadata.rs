use super::Descriptor;

pub(super) const DESCRIPTOR: Descriptor = Descriptor {
	id: "phoneNumber",
	name: "Phone",
	description: "Phone numbers using the existing regional validation.",
	entity_type: "PHONE_NUMBER",
	streaming_profile: "closed-spans",
	tokenization: None,
};
