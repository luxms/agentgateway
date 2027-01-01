use super::Descriptor;

pub(super) const DESCRIPTOR: Descriptor = Descriptor {
	id: "caSin",
	name: "CA SIN",
	description: "Canadian Social Insurance Number pattern.",
	entity_type: "CA_SIN",
	streaming_profile: "closed-spans",
	tokenization: None,
};
