use super::Descriptor;

pub(super) const DESCRIPTOR: Descriptor = Descriptor {
	id: "ssn",
	name: "SSN",
	description: "US Social Security number pattern.",
	entity_type: "SSN",
	streaming_profile: "closed-spans",
	tokenization: None,
};
