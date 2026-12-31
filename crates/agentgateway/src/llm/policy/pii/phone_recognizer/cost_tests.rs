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

		// Record every actual row invocation, not whole-candidate time divided by rows.
		// These samples follow all whole-candidate samples, so metadata is already warm.
		let mut rows = Vec::new();
		for _ in 0..SAMPLES {
			let mut evaluation = PhoneCandidateEvaluation::new(Cow::Borrowed(run.as_str()), run.start());
			while !evaluation.is_complete() {
				let started = Instant::now();
				black_box(evaluation.resume_row(black_box(&recognizer)));
				rows.push(started.elapsed());
			}
			assert_eq!(evaluation.finish().unwrap().len(), expected_results);
		}
		assert_eq!(
			rows.len(),
			SAMPLES * run.as_str().split_whitespace().count()
		);
		rows.sort_unstable();
		let row_p50 = rows[(rows.len() * 50).div_ceil(100) - 1];
		let row_p95 = rows[(rows.len() * 95).div_ceil(100) - 1];
		println!(
			"{name}: row_candidates={} measured_row_calls={} warm_row_p50_us={} warm_row_p95_us={} warm_row_max_us={} (excludes candidate setup and final reconstruction; no cold-row bound)",
			SAMPLES,
			rows.len(),
			row_p50.as_micros(),
			row_p95.as_micros(),
			rows.last().unwrap().as_micros(),
		);
	}
}
