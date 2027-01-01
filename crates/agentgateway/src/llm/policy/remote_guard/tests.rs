use std::time::Duration;

use futures_util::{StreamExt, stream};
use serde_json::json;

use super::*;

#[rstest::rstest]
#[case::idle(true)]
#[case::deadline(false)]
#[tokio::test]
async fn buffered_remote_body_timeout_is_service_failure(#[case] idle: bool) {
	let input =
		stream::iter([Ok::<_, std::io::Error>(Bytes::from_static(b"{"))]).chain(stream::pending());
	let mut body = http::Body::from_stream(input);
	if idle {
		body.set_idle_timeout(Duration::from_millis(10));
	} else {
		body.set_deadline(tokio::time::Instant::now() + Duration::from_millis(10));
	}
	let response = ::http::Response::new(body);
	let failure = tokio::time::timeout(Duration::from_secs(2), read_json(response, 1024))
		.await
		.unwrap()
		.unwrap_err();
	assert!(failure.is::<ServiceFailure>(), "{failure:#}");
}

#[tokio::test]
async fn buffered_remote_bare_io_body_failure_is_not_service_outage() {
	for kind in [
		std::io::ErrorKind::Other,
		std::io::ErrorKind::ConnectionReset,
	] {
		let body = http::Body::from_stream(stream::iter([
			Ok(Bytes::from_static(b"{")),
			Err(std::io::Error::new(kind, "local body transform failure")),
		]));
		let error = read_json(::http::Response::new(body), 1024)
			.await
			.unwrap_err();
		assert!(
			!error.is::<ServiceFailure>(),
			"bare I/O must not bypass validation: {error:#}"
		);
	}
}

#[rstest::rstest]
#[case::buffered(8, 1024)]
#[case::backend(1024, 8)]
#[tokio::test]
async fn buffered_remote_chunked_limit_precedes_non_success_status(
	#[case] buffered_limit: usize,
	#[case] backend_limit: usize,
) {
	let body = http::Body::from_stream(stream::iter([
		Ok::<_, std::io::Error>(Bytes::from_static(b"{\"x\":\"")),
		Ok(Bytes::from_static(b"too long\"}")),
	]));
	let mut response = ::http::Response::builder().status(503).body(body).unwrap();
	response
		.extensions_mut()
		.insert(http::BufferLimit::new(backend_limit));
	let error = read_json(response, buffered_limit).await.unwrap_err();
	assert!(
		!error.is::<ServiceFailure>(),
		"oversized error replies must not fail open: {error:#}"
	);
}

#[test]
fn buffered_remote_request_limit_counts_json_escaping_and_envelope() {
	let value = json!({"body":{"choices":[{"message":{"role":"assistant","content":"a\n\"b😀"}}]}});
	let expected = serde_json::to_vec(&value).unwrap();
	assert_eq!(
		serialize(&value, Some(expected.len())).unwrap().as_ref(),
		expected
	);
	let error = serialize(&value, Some(expected.len() - 1)).unwrap_err();
	assert!(!error.is::<ServiceFailure>());
	assert_eq!(serialize(&value, None).unwrap().as_ref(), expected);
}
