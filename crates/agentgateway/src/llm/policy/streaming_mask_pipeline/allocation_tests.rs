use super::*;

#[test]
fn ordered_mask_stage_metadata_counts_duplicates_at_exact_constructor_limit() {
	let order: Arc<[StreamingBuiltin]> = vec![StreamingBuiltin::Ssn; 2].into();
	let state = MaskPipeline::new(192, order.clone()).unwrap();
	assert_eq!(
		state.stages.len(),
		2,
		"duplicate rules remain separate semantic stages"
	);
	assert_eq!(state.retained_len(), 0);
	let error = MaskPipeline::new(191, order)
		.err()
		.expect("two stages cannot fit below their nominal metadata charge");
	assert!(
		error
			.to_string()
			.contains("ordered Mask stage metadata budget exceeded")
	);
	let order: Arc<[StreamingBuiltin]> = vec![StreamingBuiltin::Email; 42].into();
	assert_eq!(MaskPipeline::new(4096, order).unwrap().stages.len(), 42);
	let order: Arc<[StreamingBuiltin]> = vec![StreamingBuiltin::Email; 43].into();
	assert!(
		MaskPipeline::new(4096, order).is_err(),
		"deduplicating repeated rules would evade the real stage budget"
	);
}
