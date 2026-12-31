use std::hint::black_box;
use std::time::{Duration, Instant};

use super::*;

/// Manual cost gate, not a wall-clock assertion or a benchmark of the transport.
/// Run alone with `--ignored --nocapture --test-threads=1` for the first-call sample.
#[test]
#[ignore = "manual whole-candidate evaluator latency probe"]
fn phone_candidate_evaluation_cost_probe() {
	const WARMUP: usize = 4;
	const SAMPLES: usize = 32;
	let recognizer = PhoneRecognizer::new();
	let fixtures = [
		("dense_two_digit_words", "20 ".repeat(85)),
		("dense_three_digit_words", "202 ".repeat(64)),
		("near_valid_six_words", "20 25 55 01 23 45 ".repeat(14)),
		("us_ca", "202 555 0123 416 555 0123 ".repeat(9)),
		("gb_de", "020 7946 0958 030 123456 ".repeat(10)),
		(
			"il_in_br",
			"03 555 1234 98765 43210 11 5555 1234 ".repeat(6),
		),
		("unicode_spaces", "20\u{3000}".repeat(85)),
		("single_digits", "1 ".repeat(128)),
		("long_digit_run", "1".repeat(256)),
		("punctuation", format!("1{}", "(+)-.".repeat(51))),
	];
	println!(
		"Phone evaluator probe: timing includes whole-run DP, all regional parse/validity calls and result allocation; excludes constructor/capture and result destruction. Only the first fixture's first invocation can include process-cold phone metadata initialization; later first invocations are fixture-cold. No latency threshold is asserted."
	);
	for (name, text) in fixtures {
		let captures: Vec<_> = CANDIDATE_RE.captures_iter(&text).collect();
		assert_eq!(
			captures.len(),
			1,
			"fixture must be one bounded raw candidate"
		);
		let run = captures[0].get(2).unwrap();
		assert_eq!(run.as_str(), text, "fixture must exercise the entire run");
		assert!(run.as_str().chars().count() <= 257);
		let measure = || {
			let started = Instant::now();
			let results = black_box(recognizer.evaluate_candidate(black_box(run)));
			let elapsed = started.elapsed();
			(elapsed, results.len())
		};
		let (first, expected_results) = measure();
		for _ in 0..WARMUP {
			assert_eq!(measure().1, expected_results);
		}
		let mut samples: Vec<Duration> = (0..SAMPLES)
			.map(|_| {
				let (elapsed, results) = measure();
				assert_eq!(results, expected_results);
				elapsed
			})
			.collect();
		samples.sort_unstable();
		let p50 = samples[(SAMPLES * 50).div_ceil(100) - 1];
		let p95 = samples[(SAMPLES * 95).div_ceil(100) - 1];
		println!(
			"{name}: bytes={} scalars={} words={} evaluator_calls={} results={} first_us={} warm_p50_us={} warm_p95_us={} warm_max_us={}",
			run.len(),
			run.as_str().chars().count(),
			run.as_str().split_whitespace().count(),
			1 + WARMUP + SAMPLES,
			expected_results,
			first.as_micros(),
			p50.as_micros(),
			p95.as_micros(),
			samples.last().unwrap().as_micros(),
		);
	}
}
