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

#[test]
fn finished_email_choice_retires_released_open_component_without_another_text_field() {
	let mut inspection =
		CommittedChatInspection::new(4096, StreamingBuiltin::Email.into(), VerifiedAction::Mask);
	let first =
		serde_json::to_vec(&serde_json::json!({"choices":[{"index":0,"delta":{"content":"a@b.c"}}]}))
			.unwrap();
	let first_wire = format!("data: {}\n\n", std::str::from_utf8(&first).unwrap()).into_bytes();
	inspection
		.on_unit(
			Some(SseFrame::Event(Bytes::from(first))),
			first_wire.len() as u64,
			true,
			false,
		)
		.unwrap();
	while inspection.has_active() {
		assert_eq!(inspection.advance().unwrap(), super::Advance::Continue);
	}
	let released = inspection.prepare_ready(0, &first_wire).unwrap().unwrap();
	assert!(released.masked);
	assert_eq!(released.through_wire, first_wire.len() as u64);
	assert_eq!(
		inspection.edits, 1,
		"release through the current end must retain an open email"
	);
	let channel = &inspection.channels[&Key::Chat(0, "content")];
	assert_eq!(channel.released, 5);
	assert_eq!(channel.text.open_component_start(), Some(0));
	let finish = serde_json::to_vec(
		&serde_json::json!({"choices":[{"index":0,"delta":{},"finish_reason":"stop"}]}),
	)
	.unwrap();
	let finish_wire = format!("data: {}\n\n", std::str::from_utf8(&finish).unwrap()).into_bytes();
	inspection
		.on_unit(
			Some(SseFrame::Event(Bytes::from(finish))),
			(first_wire.len() + finish_wire.len()) as u64,
			true,
			false,
		)
		.unwrap();
	while inspection.has_active() {
		assert_eq!(inspection.advance().unwrap(), super::Advance::Continue);
	}
	inspection
		.prepare_ready(first_wire.len() as u64, &finish_wire)
		.unwrap()
		.unwrap();
	assert_eq!(
		inspection.edits, 0,
		"finish-only event must release the old slot"
	);
	let channel = &inspection.channels[&Key::Chat(0, "content")];
	assert_eq!(channel.text.open_component_start(), None);
	assert!(channel.edits.is_empty());
}

#[test]
fn email_extension_at_full_slot_capacity_preserves_identity_then_reuses_closed_slot() {
	let mut channel = Channel::new(StreamingBuiltin::Email);
	let mut count = 0;
	let updates = channel.text.append_mask("a@b.c", 32, 1).unwrap();
	channel.insert_edits(updates, &mut count, 1, true).unwrap();
	channel.released = 5;
	channel.retire_released(&mut count);
	assert_eq!(count, 1, "current end is still open after wire release");
	let updates = channel.text.append_mask("om", 32, 1).unwrap();
	channel.insert_edits(updates, &mut count, 1, true).unwrap();
	assert_eq!(count, 1);
	assert_eq!(channel.edits[0], 0..7);
	let extension = project_field("om", &(5..7), &channel.edits, &mut 0, "<EMAIL_ADDRESS>", 64)
		.unwrap()
		.unwrap();
	assert!(extension.is_empty());
	channel.released = 7;
	let updates = channel.text.append_mask("+d@e.f", 32, 1).unwrap();
	channel.insert_edits(updates, &mut count, 1, true).unwrap();
	assert_eq!(count, 1);
	assert_eq!(channel.edits[0], 7..13);
	let next = project_field(
		"+d@e.f",
		&(7..13),
		&channel.edits,
		&mut 0,
		"<EMAIL_ADDRESS>",
		64,
	)
	.unwrap()
	.unwrap();
	assert_eq!(next, "<EMAIL_ADDRESS>");
	channel.released = 13;
	let updates = channel.text.finish_mask(32, 1).unwrap();
	channel.insert_edits(updates, &mut count, 1, true).unwrap();
	assert_eq!(count, 0);
	assert!(channel.edits.is_empty());
}
