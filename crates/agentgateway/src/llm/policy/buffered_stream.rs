//! Select the native Buffered adapter without duplicating guard or deadline execution.

use agent_llm::ResponseType;
use bytes::Bytes;

use super::{buffered_chat, buffered_responses, buffered_sse};
use crate::llm::InputFormat;

pub(crate) enum BufferedStream {
	Chat(Box<buffered_chat::BufferedChat>),
	Responses(Box<buffered_responses::BufferedResponses>),
}

pub(crate) async fn collect<B>(
	body: &mut B,
	limit: usize,
	format: InputFormat,
) -> Result<BufferedStream, crate::http::Error>
where
	B: http_body::Body<Data = Bytes, Error = crate::http::Error> + Unpin,
{
	match format {
		InputFormat::Completions => Ok(BufferedStream::Chat(Box::new(
			buffered_chat::collect(body, limit).await?,
		))),
		InputFormat::Responses => Ok(BufferedStream::Responses(Box::new(
			buffered_responses::collect(body, limit).await?,
		))),
		_ => Err(crate::http::Error::new(std::io::Error::other(
			"unsupported Buffered response protocol",
		))),
	}
}

impl BufferedStream {
	// One borrowed adapter owns protocol-specific validation; the shared guard loop is unchanged.
	pub(crate) fn guard_response(&mut self) -> Box<dyn ResponseType + '_> {
		match self {
			Self::Chat(response) => Box::new(response.guard_response()),
			Self::Responses(response) => Box::new(response.guard_response()),
		}
	}

	pub(crate) fn replay(self) -> Result<buffered_sse::Replay, crate::http::Error> {
		match self {
			Self::Chat(response) => response.replay(),
			Self::Responses(response) => response.replay(),
		}
	}
}

pub(crate) fn validate_guard_mutation(response: &dyn ResponseType) -> anyhow::Result<()> {
	response.serialize()?;
	Ok(())
}
