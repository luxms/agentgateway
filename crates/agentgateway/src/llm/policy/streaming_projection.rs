//! Shared source-edit traversal for single-rule output and ordered Mask stages.

use std::collections::VecDeque;
use std::ops::Range;

pub(super) enum ProjectionFragment {
	Original(Range<usize>),
	Marker(&'static str),
}

/// Visit changed field fragments without constructing another transformed String.
/// Unchanged fields return false and emit nothing. Ranges refer to `text`.
pub(super) fn visit_projected(
	text: &str,
	source: &Range<u64>,
	edits: &VecDeque<Range<u64>>,
	edit_position: &mut usize,
	marker: &'static str,
	mut emit: impl FnMut(ProjectionFragment) -> Result<(), crate::http::Error>,
) -> Result<bool, crate::http::Error> {
	let mut cursor = source.start;
	let mut changed = false;
	let original = |start: u64, end: u64| -> Result<Range<usize>, crate::http::Error> {
		let start = start
			.checked_sub(source.start)
			.and_then(|n| usize::try_from(n).ok());
		let end = end
			.checked_sub(source.start)
			.and_then(|n| usize::try_from(n).ok());
		let invalid =
			|| crate::http::Error::new(std::io::Error::other("verified Chat edit offset invalid"));
		let range = start.ok_or_else(invalid)?..end.ok_or_else(invalid)?;
		text.get(range.clone()).ok_or_else(invalid)?;
		Ok(range)
	};
	while let Some(edit) = edits.get(*edit_position) {
		if edit.end <= source.start {
			*edit_position += 1;
			continue;
		}
		if edit.start >= source.end {
			break;
		}
		changed = true;
		let before = edit.start.max(source.start);
		if cursor < before {
			emit(ProjectionFragment::Original(original(cursor, before)?))?;
		}
		if source.start <= edit.start {
			emit(ProjectionFragment::Marker(marker))?;
		}
		cursor = edit.end.min(source.end);
		if edit.end <= source.end {
			*edit_position += 1;
		} else {
			break;
		}
	}
	if !changed {
		return Ok(false);
	}
	let rest = original(cursor, source.end)?;
	if !rest.is_empty() {
		emit(ProjectionFragment::Original(rest))?;
	}
	Ok(true)
}
