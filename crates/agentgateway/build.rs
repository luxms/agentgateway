fn main() {
	println!("cargo:rerun-if-changed=build.rs");
	println!("cargo:rustc-check-cfg=cfg(agw_all_builtin_recognizers)");
	// Test fixtures that exercise the complete inventory also work when all five
	// features are selected individually, without the recognizers-all shortcut.
	if [
		"CARGO_FEATURE_RECOGNIZER_EMAIL",
		"CARGO_FEATURE_RECOGNIZER_PHONE",
		"CARGO_FEATURE_RECOGNIZER_CREDIT_CARD",
		"CARGO_FEATURE_RECOGNIZER_SSN",
		"CARGO_FEATURE_RECOGNIZER_CA_SIN",
	]
	.into_iter()
	.all(|feature| std::env::var_os(feature).is_some())
	{
		println!("cargo:rustc-cfg=agw_all_builtin_recognizers");
	}
}
