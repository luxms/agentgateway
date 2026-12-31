//! Buffered guard transport limits and a narrow service-failure classification.
//! Local configuration, decoding, mapping and resource failures never carry this marker.

use bytes::Bytes;
use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::Value;

use crate::http;
use crate::proxy::ProxyError;

#[derive(Debug, thiserror::Error)]
#[error("remote guard service failed")]
pub(super) struct ServiceFailure;

pub(super) fn call_error(error: ProxyError, limit: Option<usize>) -> anyhow::Error {
	let service = match &error {
		ProxyError::DnsResolution { .. }
		| ProxyError::NoHealthyEndpoints
		| ProxyError::UpstreamCallTimeout => true,
		ProxyError::UpstreamCallFailed(error) => {
			error.is_connect_timeout() || transport_failure(error, true)
		},
		ProxyError::UpstreamTCPCallFailed(error) => transport_failure(error, true),
		_ => false,
	};
	let error = anyhow::Error::new(error);
	if limit.is_some() && service {
		error.context(ServiceFailure)
	} else {
		error
	}
}

pub(super) fn serialize<T: Serialize>(value: &T, limit: Option<usize>) -> anyhow::Result<Bytes> {
	Ok(match limit {
		Some(limit) => super::streaming_replay::bounded_json(value, limit)?.into(),
		None => serde_json::to_vec(value)?.into(),
	})
}

// Connection-specific I/O is accepted only at the call boundary. A bare I/O error
// during body processing could instead originate from a local transformation.
fn transport_failure(error: &(dyn std::error::Error + 'static), connection_io: bool) -> bool {
	let mut source = Some(error);
	let mut service = false;
	let mut local = false;
	while let Some(current) = source {
		local |= current.is::<http_body_util::LengthLimitError>();
		if let Some(hyper) = current.downcast_ref::<hyper::Error>() {
			local |= hyper.is_user();
			service |= !hyper.is_user();
		}
		service |=
			current.is::<agent_http::BodyTimeoutError>() || current.is::<tokio::time::error::Elapsed>();
		if connection_io && let Some(io) = current.downcast_ref::<std::io::Error>() {
			service |= matches!(
				io.kind(),
				std::io::ErrorKind::ConnectionRefused
					| std::io::ErrorKind::ConnectionReset
					| std::io::ErrorKind::ConnectionAborted
					| std::io::ErrorKind::BrokenPipe
					| std::io::ErrorKind::NotConnected
					| std::io::ErrorKind::TimedOut
					| std::io::ErrorKind::UnexpectedEof
			);
		}
		source = current.source();
	}
	service && !local
}

fn body_error(error: http::Error) -> anyhow::Error {
	let service = transport_failure(&error, false);
	let error = anyhow::Error::new(error);
	if service {
		error.context(ServiceFailure)
	} else {
		error
	}
}

pub(super) async fn read_json(response: http::Response, limit: usize) -> anyhow::Result<Value> {
	let status = response.status();
	let limit = limit.min(http::response_buffer_limit(&response));
	let bytes = http::read_body_with_limit(response.into_body(), limit)
		.await
		.map_err(body_error)?;
	if !status.is_success() {
		return Err(anyhow::anyhow!("remote guard HTTP status {status}").context(ServiceFailure));
	}
	super::streaming_json::from_slice(&bytes)
		.map_err(|_| anyhow::anyhow!("invalid buffered remote guard JSON"))
}

pub(super) fn decode<T: DeserializeOwned>(value: Value) -> anyhow::Result<T> {
	serde_json::from_value(value)
		.map_err(|_| anyhow::anyhow!("invalid buffered remote guard response shape"))
}

#[cfg(test)]
mod tests;
