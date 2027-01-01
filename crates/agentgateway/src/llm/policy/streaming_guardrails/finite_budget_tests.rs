use http_body_util::BodyExt as _;
use serde_json::json;

use super::sin_tests::{checks, delta, done, event, fields, input, oracle, wrap};
use super::*;
use crate::llm::policy::streaming_finite::{self, FiniteBuiltin, FiniteCommitState};
use crate::llm::policy::{StreamingBuiltin, VerifiedAction};

const BUFFER: usize = 2048;
fn crowded() -> Bytes {
	event(json!(
		(0..21)
			.map(|index| json!({"index":index,"delta":{"content":"x".repeat(32)}}))
			.collect::<Vec<_>>()
	))
}
fn assert_allocations(observations: &[streaming_finite::FiniteAllocation]) {
	assert!(
		!observations.is_empty(),
		"actual finite allocation sites must be observed"
	);
	for point in observations {
		let scope = point
			.scope
			.as_ref()
			.expect("production body must supply aggregate accounting scope");
		assert!(
			point.context_bytes <= scope.working_limit,
			"actual context exceeds passed working allowance"
		);
		assert!(
			point.context_bytes <= point.allocation_limit,
			"actual context exceeds checked allocation limit"
		);
		assert!(
			point.retained_bytes <= scope.aggregate_retained,
			"member source must be included in operation accounting"
		);
		assert!(
			point.context_bytes >= point.retained_bytes,
			"context must include existing scanner source"
		);
		assert!(
			point.replacement_bytes <= point.context_bytes,
			"replacement copies come from the actual context"
		);
		let live = scope.aggregate_retained + point.context_bytes + point.replacement_bytes;
		assert!(
			live <= scope.budget,
			"aggregate retained{} + actual context{} + replacement{} ={} exceeds{} (finish={})",
			scope.aggregate_retained,
			point.context_bytes,
			point.replacement_bytes,
			live,
			scope.budget,
			scope.finishing
		);
	}
}

#[tokio::test]
async fn singleton_fixed_reject_crowded_large_delta_preserves_success_with_bounded_allocations() {
	for detector in [StreamingBuiltin::Ssn, StreamingBuiltin::CaSin] {
		let first = crowded();
		let large = delta(0, "content", &"x".repeat(1900));
		assert!(first.len() < BUFFER && large.len() < BUFFER);
		let old_retained = fields(&first).len() * 12;
		let old_context = fields(&large)
			.get(&(0, "content".to_owned()))
			.unwrap()
			.len()
			+ 12;
		assert_eq!((old_retained, old_context), (252, 1912));
		assert!(
			old_retained + old_context > BUFFER,
			"the old unsliced context exceeded the operation budget"
		);
		let wire = Bytes::from([first.clone(), large.clone(), done()].concat());
		assert!(wire.len() < 4 * BUFFER + 8);
		let client = crate::test_helpers::policy_client();
		for transport in [
			vec![first.clone(), large.clone(), done()],
			vec![wire.clone()],
			(0..wire.len()).map(|at| wire.slice(at..at + 1)).collect(),
		] {
			let log = GuardrailLog::default();
			streaming_finite::start_allocation_observation();
			let output = wrap(
				input(transport),
				detector,
				VerifiedAction::Reject,
				&client,
				log.clone(),
				BUFFER,
			)
			.collect()
			.await
			.unwrap()
			.to_bytes();
			let observations = streaming_finite::take_allocation_observations();
			assert_eq!(
				output, wire,
				"a feasible large delta must be sliced, not rejected"
			);
			assert_allocations(&observations);
			assert!(
				observations.iter().any(
					|point| point.scope.as_ref().unwrap().aggregate_retained >= 252
						&& point.context_bytes > 512
				),
				"exercise crowded state plus a real bulk allocation"
			);
			assert!(
				observations
					.iter()
					.filter(|point| point.scope.as_ref().unwrap().finishing)
					.count()
					>= 21,
				"observe every genuine channel finish allocation"
			);
			assert_eq!(log.load_clone().unwrap().len(), 1);
		}
		assert_eq!(checks(&client, GuardrailAction::Allow), 3);
		assert_eq!(checks(&client, GuardrailAction::Reject), 0);
	}
}

#[test]
fn singleton_fixed_reject_exact_append_and_finish_limits_check_before_allocation() {
	for detector in [FiniteBuiltin::Ssn, FiniteBuiltin::CaSin] {
		for text in ["abcdefgh", "😀😀"] {
			let mut state = FiniteCommitState::new(detector);
			streaming_finite::start_allocation_observation();
			assert!(!state.append_reject(text, text.len(), 32).unwrap());
			let observed = state.observed();
			let committed = state.committed();
			let retained = state.retained_len();
			let success = streaming_finite::take_allocation_observations();
			assert!(
				success
					.iter()
					.any(|point| point.context_bytes == text.len())
			);
			streaming_finite::start_allocation_observation();
			assert!(
				state
					.append_reject("a", text.len(), 32)
					.unwrap_err()
					.to_string()
					.contains("budget")
			);
			assert!(
				streaming_finite::take_allocation_observations().is_empty(),
				"over-budget append must fail before allocation"
			);
			assert_eq!(
				(state.observed(), state.committed(), state.retained_len()),
				(observed, committed, retained)
			);
			streaming_finite::start_allocation_observation();
			assert!(
				state
					.finish_reject(text.len() - 1, 32)
					.unwrap_err()
					.to_string()
					.contains("budget")
			);
			assert!(
				streaming_finite::take_allocation_observations().is_empty(),
				"over-budget EOF must fail before allocation"
			);
			assert_eq!(
				(state.observed(), state.committed(), state.retained_len()),
				(observed, committed, retained)
			);
			streaming_finite::start_allocation_observation();
			assert!(!state.finish_reject(text.len(), 32).unwrap());
			let success = streaming_finite::take_allocation_observations();
			assert!(
				success
					.iter()
					.any(|point| point.context_bytes == text.len())
			);
			assert_eq!(state.committed(), text.len() as u64);
			assert_eq!(state.retained_len(), 0);
		}
	}
}

#[tokio::test]
async fn singleton_fixed_reject_matches_across_adaptive_feed_boundaries_without_prefix_disclosure()
{
	for (detector, numbers) in [
		(
			StreamingBuiltin::Ssn,
			vec![
				"00000-0000",
				"000-000000",
				"000-00-0000",
				"000000000",
				"000 00 0000",
				"000.00.0000",
			],
		),
		(
			StreamingBuiltin::CaSin,
			vec!["000000000", "000-000-000", "000 000 000"],
		),
	] {
		let client = crate::test_helpers::policy_client();
		for number in numbers {
			for (left, right, blocked) in [(" ", " ", true), ("Ж", " ", false), (" ", "x", false)] {
				let mut text = format!("{}{left}{number}{right}", "a".repeat(882 - left.len()));
				text.push_str(&"x".repeat(1900 - text.len()));
				let first = crowded();
				let large = delta(0, "content", &text);
				let wire = Bytes::from([first.clone(), large.clone(), done()].concat());
				let expected = oracle(wire.clone(), detector, VerifiedAction::Reject)
					.await
					.0;
				assert_eq!(
					expected == GuardrailAction::Reject,
					blocked,
					"real left and right boundary fixture"
				);
				for transport in [
					vec![first, large, done()],
					vec![wire.clone()],
					(0..wire.len()).map(|at| wire.slice(at..at + 1)).collect(),
				] {
					streaming_finite::start_allocation_observation();
					let output = wrap(
						input(transport),
						detector,
						VerifiedAction::Reject,
						&client,
						GuardrailLog::default(),
						BUFFER,
					)
					.collect()
					.await
					.unwrap()
					.to_bytes();
					assert_allocations(&streaming_finite::take_allocation_observations());
					assert_eq!(
						String::from_utf8_lossy(&output).contains("guardrail_blocked"),
						expected == GuardrailAction::Reject
					);
					if expected == GuardrailAction::Reject {
						assert!(
							fields(&output).values().all(String::is_empty),
							"crowded first event must stay held until reject"
						);
					} else {
						assert_eq!(output, wire);
					}
				}
			}
		}
	}
}

struct PendingFinite {
	data: Option<Bytes>,
	waiting: Arc<std::sync::atomic::AtomicBool>,
	dropped: Arc<std::sync::atomic::AtomicUsize>,
}
impl http_body::Body for PendingFinite {
	type Data = Bytes;
	type Error = crate::http::Error;
	fn poll_frame(
		mut self: Pin<&mut Self>,
		_: &mut Context<'_>,
	) -> Poll<Option<Result<Frame<Bytes>, Self::Error>>> {
		if let Some(bytes) = self.data.take() {
			Poll::Ready(Some(Ok(Frame::data(bytes))))
		} else {
			self
				.waiting
				.store(true, std::sync::atomic::Ordering::Relaxed);
			Poll::Pending
		}
	}
}
impl Drop for PendingFinite {
	fn drop(&mut self) {
		self
			.dropped
			.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
	}
}

#[tokio::test]
async fn singleton_fixed_reject_cancelled_provisional_boundary_keeps_candidate_private_and_bounded()
{
	use http_body::Body as _;
	for (detector, number) in [
		(StreamingBuiltin::Ssn, "000-00-0000"),
		(StreamingBuiltin::CaSin, "000-000-000"),
	] {
		let text = format!("{} {number}", "a".repeat(881));
		let wire = Bytes::from([crowded(), delta(0, "content", &text)].concat());
		let waiting = Arc::new(std::sync::atomic::AtomicBool::new(false));
		let dropped = Arc::new(std::sync::atomic::AtomicUsize::new(0));
		let client = crate::test_helpers::policy_client();
		let log = GuardrailLog::default();
		streaming_finite::start_allocation_observation();
		let upstream = agent_http::RawBody::new(PendingFinite {
			data: Some(wire),
			waiting: waiting.clone(),
			dropped: dropped.clone(),
		});
		let mut body = wrap(
			upstream,
			detector,
			VerifiedAction::Reject,
			&client,
			log.clone(),
			BUFFER,
		);
		let mut cx = Context::from_waker(futures_util::task::noop_waker_ref());
		let mut polls = 0;
		while !waiting.load(std::sync::atomic::Ordering::Relaxed) {
			polls += 1;
			assert!(
				polls < 200,
				"all available deltas must be inspected before waiting"
			);
			assert!(
				Pin::new(&mut body).poll_frame(&mut cx).is_pending(),
				"temporary end is not a genuine right boundary"
			);
		}
		assert_eq!(dropped.load(std::sync::atomic::Ordering::Relaxed), 0);
		drop(body);
		assert_eq!(dropped.load(std::sync::atomic::Ordering::Relaxed), 1);
		assert_allocations(&streaming_finite::take_allocation_observations());
		assert!(log.load_clone().unwrap_or_default().is_empty());
		assert_eq!(checks(&client, GuardrailAction::Allow), 0);
		assert_eq!(checks(&client, GuardrailAction::Reject), 0);
	}
}
