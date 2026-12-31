//! Shared strict decoded string-token mutation surface for function arguments.
//! Only changed strings are encoded; all other original JSON lexemes survive.
use std::io::Write;
use std::ops::Range;

use serde_json::Value;

use super::streaming_replay::LimitedWriter;
fn error(reason: &'static str) -> crate::http::Error {
	crate::http::Error::new(std::io::Error::other(reason))
}

struct ArgumentLeaf {
	token: Range<usize>,
	original: String,
	current: String,
}
#[derive(Default)]
pub(super) struct DecodeBudget {
	nodes: usize,
	decoded: usize,
	text: usize,
	leaves: usize,
}

impl DecodeBudget {
	pub(super) fn with_text(text: usize) -> Self {
		Self {
			text,
			..Self::default()
		}
	}
}

/// The mutation surface is exactly decoded string tokens. Structure, numeric
/// lexemes, keys and punctuation remain authoritative in source, not a Value clone.
pub(super) struct DecodedArguments {
	source: String,
	leaves: Vec<ArgumentLeaf>,
	keys_bytes: usize,
	original_bytes: usize,
	current_bytes: Option<usize>,
}
impl DecodedArguments {
	pub(super) fn parse(
		source: String,
		limit: usize,
		budget: &mut DecodeBudget,
	) -> Result<Self, crate::http::Error> {
		let tree = super::streaming_json::from_slice(source.as_bytes())
			.map_err(|_| error("invalid Chat tool argument JSON"))?;
		let previous_decoded = budget.decoded;
		let previous_text = budget.text;
		measure(
			&tree,
			&mut budget.nodes,
			&mut budget.decoded,
			&mut budget.text,
			limit,
		)?;
		let original_bytes = budget.text - previous_text;
		let keys_bytes = budget.decoded - previous_decoded - original_bytes;
		drop(tree);
		let raw: &serde_json::value::RawValue =
			serde_json::from_str(&source).map_err(|_| error("invalid Chat tool argument JSON"))?;
		let mut tokens = Vec::new();
		collect_string_tokens(&source, raw, &mut tokens, &mut budget.leaves, limit)?;
		let mut leaves = Vec::with_capacity(tokens.len());
		for token in tokens {
			let text: String = serde_json::from_str(&source[token.clone()])
				.map_err(|_| error("invalid Chat tool string token"))?;
			leaves.push(ArgumentLeaf {
				token,
				original: text.clone(),
				current: text,
			});
		}
		Ok(Self {
			source,
			leaves,
			keys_bytes,
			original_bytes,
			current_bytes: Some(original_bytes),
		})
	}
	pub(super) fn source(&self) -> &str {
		&self.source
	}
	pub(super) fn current_decoded_bytes(&self) -> Option<usize> {
		self.current_bytes()?.checked_add(self.keys_bytes)
	}
	pub(super) fn visit(&mut self, visitor: &mut dyn FnMut(&mut String)) {
		for leaf in &mut self.leaves {
			let before = leaf.current.len();
			visitor(&mut leaf.current);
			self.current_bytes = self
				.current_bytes
				.and_then(|n| n.checked_sub(before))
				.and_then(|n| n.checked_add(leaf.current.len()));
		}
	}

	pub(super) fn source_bytes(&self) -> usize {
		self.source.len()
	}
	pub(super) fn leaf_count(&self) -> usize {
		self.leaves.len()
	}
	pub(super) fn current_bytes(&self) -> Option<usize> {
		self.current_bytes
	}

	pub(super) fn decoded_bytes(&self) -> Option<usize> {
		self.current_bytes()?.checked_add(self.original_bytes)
	}
	pub(super) fn leaf(&self, ordinal: usize) -> Result<&str, crate::http::Error> {
		self
			.leaves
			.get(ordinal)
			.map(|leaf| leaf.current.as_str())
			.ok_or_else(|| error("unknown Chat tool leaf"))
	}
	pub(super) fn leaf_budget(
		&self,
		ordinal: usize,
		limit: usize,
	) -> Result<usize, crate::http::Error> {
		let old = self.leaf(ordinal)?.len();
		self
			.current_bytes()
			.and_then(|n| n.checked_sub(old))
			.and_then(|n| n.checked_add(self.keys_bytes))
			.and_then(|n| limit.checked_sub(n))
			.ok_or_else(|| error("Chat tool decoded JSON budget exceeded"))
	}

	pub(super) fn replace_leaf(
		&mut self,
		ordinal: usize,
		text: String,
		limit: usize,
	) -> Result<(), crate::http::Error> {
		let old = self.leaf(ordinal)?.len();
		let current = self
			.current_bytes()
			.and_then(|n| n.checked_sub(old))
			.and_then(|n| n.checked_add(text.len()))
			.filter(|n| n.checked_add(self.keys_bytes).is_some_and(|n| n <= limit))
			.ok_or_else(|| error("Chat tool decoded JSON budget exceeded"))?;
		self.leaves[ordinal].current = text;
		self.current_bytes = Some(current);
		Ok(())
	}

	pub(super) fn changed(&self) -> bool {
		self.leaves.iter().any(|leaf| leaf.original != leaf.current)
	}
	pub(super) fn rewrite(&self, limit: usize) -> Result<Option<String>, crate::http::Error> {
		if !self.changed() {
			return Ok(None);
		}
		let mut removed = 0usize;
		let mut inserted = 0usize;
		for leaf in self
			.leaves
			.iter()
			.filter(|leaf| leaf.original != leaf.current)
		{
			removed = removed
				.checked_add(leaf.token.len())
				.ok_or_else(|| error("Chat tool string size overflow"))?;
			inserted = inserted
				.checked_add(encoded_string_len(&leaf.current, limit)?)
				.filter(|n| *n <= limit)
				.ok_or_else(|| error("Chat tool transformed arguments exceed budget"))?;
		}
		self
			.source
			.len()
			.checked_sub(removed)
			.and_then(|n| n.checked_add(inserted))
			.filter(|n| *n <= limit)
			.ok_or_else(|| error("Chat tool transformed arguments exceed budget"))?;
		let mut output = LimitedWriter::new(limit);
		let mut offset = 0;
		for leaf in self
			.leaves
			.iter()
			.filter(|leaf| leaf.original != leaf.current)
		{
			if leaf.token.start < offset {
				return Err(error("Chat tool string source order changed"));
			}
			output
				.write_all(&self.source.as_bytes()[offset..leaf.token.start])
				.map_err(|_| error("Chat tool transformed arguments exceed budget"))?;
			serde_json::to_writer(&mut output, &leaf.current)
				.map_err(|_| error("Chat tool transformed arguments exceed budget"))?;
			offset = leaf.token.end;
		}
		output
			.write_all(&self.source.as_bytes()[offset..])
			.map_err(|_| error("Chat tool transformed arguments exceed budget"))?;
		String::from_utf8(output.into_bytes())
			.map(Some)
			.map_err(|_| error("invalid Chat tool JSON encoding"))
	}
}

/// Exact outer JSON string size, including quotes, with no output allocation.
pub(super) fn encoded_string_len(text: &str, limit: usize) -> Result<usize, crate::http::Error> {
	let mut counter = StringSize { bytes: 0, limit };
	serde_json::to_writer(&mut counter, text)
		.map_err(|_| error("Chat tool transformed arguments exceed budget"))?;
	Ok(counter.bytes)
}

/// RawValue borrows exact token ranges from the already strict-validated source.
/// Serde walks containers; no hand-written JSON lexer or second acceptance grammar.
/// Object insertion order matches Value's workspace preserve_order feature.
fn collect_string_tokens(
	source: &str,
	raw: &serde_json::value::RawValue,
	tokens: &mut Vec<Range<usize>>,
	count: &mut usize,
	limit: usize,
) -> Result<(), crate::http::Error> {
	let text = raw.get();
	match text.as_bytes().first() {
		Some(b'"') => {
			if *count >= (limit / 16).max(1) {
				return Err(error("Chat tool string position budget exceeded"));
			}
			let start = (text.as_ptr() as usize)
				.checked_sub(source.as_ptr() as usize)
				.ok_or_else(|| error("invalid Chat tool string source position"))?;
			let end = start
				.checked_add(text.len())
				.filter(|end| *end <= source.len())
				.ok_or_else(|| error("invalid Chat tool string source position"))?;
			tokens.push(start..end);
			*count += 1;
		},
		Some(b'[') => {
			let children: Vec<&serde_json::value::RawValue> =
				serde_json::from_str(text).map_err(|_| error("invalid Chat tool array source"))?;
			for child in children {
				collect_string_tokens(source, child, tokens, count, limit)?;
			}
		},
		Some(b'{') => {
			let children: indexmap::IndexMap<String, &serde_json::value::RawValue> =
				serde_json::from_str(text).map_err(|_| error("invalid Chat tool object source"))?;
			for child in children.values() {
				collect_string_tokens(source, child, tokens, count, limit)?;
			}
		},
		_ => {},
	}
	Ok(())
}

struct StringSize {
	bytes: usize,
	limit: usize,
}
impl Write for StringSize {
	fn write(&mut self, data: &[u8]) -> std::io::Result<usize> {
		self.bytes = self
			.bytes
			.checked_add(data.len())
			.filter(|n| *n <= self.limit)
			.ok_or_else(|| std::io::Error::other("Chat tool escaped string budget exceeded"))?;
		Ok(data.len())
	}
	fn flush(&mut self) -> std::io::Result<()> {
		Ok(())
	}
}

fn measure(
	value: &Value,
	nodes: &mut usize,
	decoded: &mut usize,
	text: &mut usize,
	limit: usize,
) -> Result<(), crate::http::Error> {
	*nodes = nodes
		.checked_add(1)
		.filter(|n| *n <= limit.max(1))
		.ok_or_else(|| error("Chat tool JSON node budget exceeded"))?;
	match value {
		Value::String(value) => {
			*decoded = decoded
				.checked_add(value.len())
				.filter(|n| *n <= limit)
				.ok_or_else(|| error("Chat tool decoded JSON budget exceeded"))?;
			*text = text
				.checked_add(value.len())
				.filter(|n| *n <= limit)
				.ok_or_else(|| error("Chat message and tool text budget exceeded"))?;
		},
		Value::Array(values) => {
			for value in values {
				measure(value, nodes, decoded, text, limit)?;
			}
		},
		Value::Object(values) => {
			for (key, value) in values {
				*decoded = decoded
					.checked_add(key.len())
					.filter(|n| *n <= limit)
					.ok_or_else(|| error("Chat tool decoded JSON budget exceeded"))?;
				measure(value, nodes, decoded, text, limit)?;
			}
		},
		_ => {},
	}
	Ok(())
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn shared_tool_arguments_preserve_numeric_lexemes_and_update_cached_bytes() {
		let source = r#" {"n":18446744073709551617,"f":0.123456789012345678901,"e":1.00e+09,"v":"alice@example.com","signature":"user data"} "#;
		let mut decoded =
			DecodedArguments::parse(source.into(), 4096, &mut DecodeBudget::default()).unwrap();
		assert_eq!(decoded.rewrite(4096).unwrap(), None);
		decoded.visit(&mut |text| {
			if text == "alice@example.com" {
				*text = "<EMAIL_ADDRESS>".into();
			}
		});
		assert_eq!(
			decoded.current_bytes(),
			Some("<EMAIL_ADDRESS>".len() + "user data".len())
		);
		assert_eq!(
			decoded.current_decoded_bytes(),
			Some("nf evsignature".replace(' ', "").len() + "<EMAIL_ADDRESS>".len() + "user data".len())
		);
		assert_eq!(
			decoded.rewrite(4096).unwrap().unwrap(),
			source.replace("alice@example.com", "<EMAIL_ADDRESS>")
		);
	}

	#[test]
	fn shared_tool_arguments_budget_spans_calls_and_existing_text() {
		let mut budget = DecodeBudget::with_text(40);
		DecodedArguments::parse(format!("\"{}\"", "a".repeat(20)), 64, &mut budget).unwrap();
		assert!(DecodedArguments::parse("\"12345\"".into(), 64, &mut budget).is_err());
		let mut budget = DecodeBudget::default();
		DecodedArguments::parse("[\"a\",\"b\",\"c\"]".into(), 64, &mut budget).unwrap();
		assert!(DecodedArguments::parse("[\"d\",\"e\"]".into(), 64, &mut budget).is_err());
	}

	#[test]
	fn shared_tool_arguments_any_root_and_strict_duplicates() {
		for source in ["null", "true", "12", "[]", "{}", "\"root text\""] {
			let decoded =
				DecodedArguments::parse(source.into(), 1024, &mut DecodeBudget::default()).unwrap();
			assert_eq!(decoded.source(), source);
			assert_eq!(decoded.rewrite(1024).unwrap(), None);
		}
		for source in ["", "{\"x\":1,\"x\":2}", "{} []"] {
			assert!(DecodedArguments::parse(source.into(), 1024, &mut DecodeBudget::default()).is_err());
		}
	}
}
