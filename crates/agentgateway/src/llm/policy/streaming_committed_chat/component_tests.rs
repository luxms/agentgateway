use super::*;

#[test]
fn extending_an_open_component_uses_no_slot_and_preserves_the_first_emitted_marker() {
	let mut channel = Channel::new(StreamingBuiltin::CreditCard);
	let mut count = 0;
	channel
		.insert_edits(std::iter::once(0..15).collect(), &mut count, 1, true)
		.unwrap();
	let first = project_field(
		"0123456789",
		&(0..10),
		&channel.edits,
		&mut 0,
		"<CREDIT_CARD>",
		128,
	)
	.unwrap()
	.unwrap();
	assert_eq!(first, "<CREDIT_CARD>");
	channel.released = 10;
	channel
		.insert_edits(std::iter::once(10..20).collect(), &mut count, 1, true)
		.unwrap();
	assert_eq!(count, 1);
	assert_eq!(channel.edits.len(), 1);
	assert_eq!(channel.edits[0], 0..20);
	let later = project_field(
		"abcdefghij",
		&(10..20),
		&channel.edits,
		&mut 0,
		"<CREDIT_CARD>",
		128,
	)
	.unwrap()
	.unwrap();
	assert!(later.is_empty());
	let error = channel
		.insert_edits(std::iter::once(20..30).collect(), &mut count, 1, true)
		.unwrap_err();
	assert!(error.to_string().contains("retained edit limit"));
	assert_eq!(count, 1);
	assert_eq!(channel.edits[0], 0..20);
}

#[test]
fn adjacent_components_remain_distinct_while_strict_overlaps_share_one_marker() {
	for (second, expected, count_expected) in [
		(10..20, "<CREDIT_CARD><CREDIT_CARD>", 2),
		(9..20, "<CREDIT_CARD>", 1),
	] {
		let mut channel = Channel::new(StreamingBuiltin::CreditCard);
		let mut count = 0;
		channel
			.insert_edits(std::iter::once(0..10).collect(), &mut count, 2, true)
			.unwrap();
		channel
			.insert_edits(std::iter::once(second).collect(), &mut count, 2, true)
			.unwrap();
		let output = project_field(
			"0123456789abcdefghij",
			&(0..20),
			&channel.edits,
			&mut 0,
			"<CREDIT_CARD>",
			128,
		)
		.unwrap()
		.unwrap();
		assert_eq!(output, expected);
		assert_eq!(count, count_expected);
		assert_eq!(channel.edits.len(), count_expected);
	}
}
