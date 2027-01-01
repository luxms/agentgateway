//! Bounded wire collection and lossless replay shared by Buffered protocol adapters.
//! Protocol identities, terminal states and mutation mappings belong to each adapter.

use std::collections::BTreeSet;
use std::io::Write;
use std::ops::Range;

use bytes::{Bytes, BytesMut};
use http_body_util::BodyExt;
use serde_json::Value;

use super::streaming_replay::{LimitedWriter, bounded_json, replace_data};

pub(super) struct Event {
	pub wire: Range<usize>,
	pub value: Value,
}

pub(crate) struct Replay {
	pub bytes: Bytes,
	pub trailers: Option<::http::HeaderMap>,
}

/// Borrow the body so collection EOF cannot finalize its accounting before guards run.
pub(super) async fn collect_wire<B>(
	body: &mut B,
	limit: usize,
) -> Result<(Bytes, Option<::http::HeaderMap>), crate::http::Error>
where
	B: http_body::Body<Data = Bytes, Error = crate::http::Error> + Unpin,
{
	let mut wire = BytesMut::new();
	let mut trailers = None;
	let mut steps = 0;
	while let Some(frame) = body.frame().await {
		match frame?.into_data() {
			Ok(data) => {
				if trailers.is_some() {
					return Err(crate::http::Error::new(std::io::Error::other(
						"buffered data follows trailers",
					)));
				}
				if data.len() > limit.saturating_sub(wire.len()) {
					return Err(crate::http::Error::new(std::io::Error::other(
						"buffered response exceeds the total wire budget",
					)));
				}
				wire.extend_from_slice(&data);
			},
			Err(frame) => {
				if trailers.is_some() {
					return Err(crate::http::Error::new(std::io::Error::other(
						"buffered duplicate trailers",
					)));
				}
				trailers = Some(frame.into_trailers().expect("non-data frame is trailers"));
			},
		}
		steps += 1;
		if steps % 32 == 0 {
			tokio::task::yield_now().await;
		}
	}
	Ok((wire.freeze(), trailers))
}

pub(super) fn replay(
	wire: &Bytes,
	events: &[Event],
	changed: &BTreeSet<usize>,
	limit: usize,
) -> Result<Bytes, crate::http::Error> {
	let mut output = LimitedWriter::new(limit);
	let failure = |_| {
		crate::http::Error::new(std::io::Error::other(
			"buffered replay exceeds output budget",
		))
	};
	let mut offset = 0;
	for (index, event) in events.iter().enumerate() {
		output
			.write_all(&wire[offset..event.wire.start])
			.map_err(failure)?;
		let raw = &wire[event.wire.clone()];
		if changed.contains(&index) {
			let data = bounded_json(&event.value, limit)?;
			replace_data(raw, &data, &mut output)?;
		} else {
			output.write_all(raw).map_err(failure)?;
		}
		offset = event.wire.end;
	}
	output.write_all(&wire[offset..]).map_err(failure)?;
	Ok(output.into_bytes().into())
}

#[cfg(test)]
mod tests;
