//! Bounded serialization and lossless SSE data-line replacement shared by guard modes.

use std::io::Write;

use serde::Serialize;

fn error(reason: &'static str) -> crate::http::Error {
	crate::http::Error::new(std::io::Error::other(reason))
}

pub(super) struct LimitedWriter {
	bytes: Vec<u8>,
	limit: usize,
}
impl LimitedWriter {
	pub(super) fn new(limit: usize) -> Self {
		Self {
			bytes: Vec::new(),
			limit,
		}
	}
	pub(super) fn into_bytes(self) -> Vec<u8> {
		self.bytes
	}
}
impl Write for LimitedWriter {
	fn write(&mut self, data: &[u8]) -> std::io::Result<usize> {
		if data.len() > self.limit.saturating_sub(self.bytes.len()) {
			return Err(std::io::Error::other("buffer budget exceeded"));
		}
		self.bytes.extend_from_slice(data);
		Ok(data.len())
	}
	fn flush(&mut self) -> std::io::Result<()> {
		Ok(())
	}
}
pub(super) fn bounded_json(
	value: &impl Serialize,
	limit: usize,
) -> Result<Vec<u8>, crate::http::Error> {
	let mut output = LimitedWriter::new(limit);
	serde_json::to_writer(&mut output, value)
		.map_err(|_| error("Chat stream serialized content budget exceeded"))?;
	Ok(output.bytes)
}

/// Rewrite one decoder-confirmed event range, preserving its non-data lines and line endings.
/// `raw` may include leading control-only records and an initial UTF-8 BOM.
/// It must not contain another data event. `data` must be single-line serialized JSON.
pub(super) fn replace_data(
	mut raw: &[u8],
	data: &[u8],
	output: &mut LimitedWriter,
) -> Result<(), crate::http::Error> {
	let write_error = |_| error("Chat stream replay exceeds output budget");
	if let Some(rest) = raw.strip_prefix(b"\xef\xbb\xbf") {
		output.write_all(b"\xef\xbb\xbf").map_err(write_error)?;
		raw = rest;
	}
	let mut replaced = false;
	while !raw.is_empty() {
		let end = raw
			.iter()
			.position(|byte| matches!(byte, b'\r' | b'\n'))
			.unwrap_or(raw.len());
		let newline = if raw[end..].starts_with(b"\r\n") {
			2
		} else {
			usize::from(end < raw.len())
		};
		let next = end + newline;
		if raw[..end] == *b"data" || raw[..end].starts_with(b"data:") {
			if !replaced {
				output.write_all(b"data: ").map_err(write_error)?;
				output.write_all(data).map_err(write_error)?;
				output.write_all(&raw[end..next]).map_err(write_error)?;
				replaced = true;
			}
		} else {
			output.write_all(&raw[..next]).map_err(write_error)?;
		}
		raw = &raw[next..];
	}
	if !replaced {
		return Err(error("Chat stream event has no writable data field"));
	}
	Ok(())
}
