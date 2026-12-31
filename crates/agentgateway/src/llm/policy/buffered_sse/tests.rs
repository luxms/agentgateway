use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use bytes::Bytes;
use http_body::Frame;
use http_body_util::StreamBody;

use super::*;

#[rstest::rstest]
#[case::body_error("error")]
#[case::data("data")]
#[case::second_trailers("trailers")]
#[tokio::test]
async fn buffered_sse_does_not_treat_trailers_as_verified_eof(#[case] ending: &str) {
	let terminal = match ending {
		"error" => Err(std::io::Error::other("post-trailer source failure")),
		"data" => Ok(Frame::data(Bytes::from_static(b"late protected text"))),
		_ => Ok(Frame::trailers(::http::HeaderMap::new())),
	};
	let polled = Arc::new(AtomicBool::new(false));
	let tail_polled = polled.clone();
	let mut frames = vec![
		Ok(Frame::data(Bytes::from_static(b"data: [DONE]\n\n"))),
		Ok(Frame::trailers(::http::HeaderMap::new())),
	]
	.into_iter();
	let mut tail = Some(terminal);
	let stream = futures_util::stream::poll_fn(move |_| {
		if let Some(frame) = frames.next() {
			return std::task::Poll::Ready(Some(frame));
		}
		tail_polled.store(true, Ordering::Relaxed);
		std::task::Poll::Ready(tail.take())
	});
	let mut body = crate::http::RawBody::new(StreamBody::new(stream));
	assert!(collect_wire(&mut body, 1024).await.is_err());
	assert!(
		polled.load(Ordering::Relaxed),
		"must observe the tail before releasing bytes"
	);
}

#[tokio::test]
async fn buffered_sse_retains_trailers_when_transport_really_finishes() {
	let bytes = Bytes::from_static(b"data: [DONE]\n\n");
	let trailers = ::http::HeaderMap::from_iter([(
		::http::HeaderName::from_static("x-complete"),
		::http::HeaderValue::from_static("yes"),
	)]);
	let mut body = crate::http::RawBody::new(StreamBody::new(futures_util::stream::iter([
		Ok::<_, std::io::Error>(Frame::data(bytes.clone())),
		Ok(Frame::trailers(trailers.clone())),
	])));
	let (collected, observed) = collect_wire(&mut body, 1024).await.unwrap();
	assert_eq!(collected, bytes);
	assert_eq!(observed, Some(trailers));
}
