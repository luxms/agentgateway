//! JSON parsing for protected streaming events whose original wire may be replayed.

use serde::de::{MapAccess, SeqAccess, Visitor};
use serde::{Deserialize, Deserializer};
use serde_json::{Map, Value};

/// Reject ambiguous object keys before a protected event becomes eligible for release.
pub(super) fn from_slice(data: &[u8]) -> serde_json::Result<Value> {
	serde_json::from_slice::<UniqueValue>(data).map(|value| value.0)
}

/// Raw replay must not retain duplicate keys hidden by Value's last-key-wins parsing.
/// Use the normal JSON deserializer, including its recursion and number checks.
struct UniqueValue(Value);

impl<'de> Deserialize<'de> for UniqueValue {
	fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
		struct UniqueVisitor;

		impl<'de> Visitor<'de> for UniqueVisitor {
			type Value = UniqueValue;

			fn expecting(&self, formatter: &mut std::fmt::Formatter) -> std::fmt::Result {
				formatter.write_str("a JSON value without duplicate object keys")
			}

			fn visit_bool<E>(self, value: bool) -> Result<Self::Value, E> {
				Ok(UniqueValue(Value::Bool(value)))
			}

			fn visit_i64<E>(self, value: i64) -> Result<Self::Value, E> {
				Ok(UniqueValue(Value::Number(value.into())))
			}

			fn visit_u64<E>(self, value: u64) -> Result<Self::Value, E> {
				Ok(UniqueValue(Value::Number(value.into())))
			}

			fn visit_f64<E: serde::de::Error>(self, value: f64) -> Result<Self::Value, E> {
				serde_json::Number::from_f64(value)
					.map(|number| UniqueValue(Value::Number(number)))
					.ok_or_else(|| E::custom("invalid JSON number"))
			}

			fn visit_str<E>(self, value: &str) -> Result<Self::Value, E> {
				Ok(UniqueValue(Value::String(value.to_owned())))
			}

			fn visit_string<E>(self, value: String) -> Result<Self::Value, E> {
				Ok(UniqueValue(Value::String(value)))
			}

			fn visit_unit<E>(self) -> Result<Self::Value, E> {
				Ok(UniqueValue(Value::Null))
			}

			fn visit_seq<A: SeqAccess<'de>>(self, mut sequence: A) -> Result<Self::Value, A::Error> {
				let mut values = Vec::new();
				while let Some(UniqueValue(value)) = sequence.next_element()? {
					values.push(value);
				}
				Ok(UniqueValue(Value::Array(values)))
			}

			fn visit_map<A: MapAccess<'de>>(self, mut object: A) -> Result<Self::Value, A::Error> {
				let mut values = Map::new();
				while let Some(key) = object.next_key::<String>()? {
					// Keys are already unescaped, so alternate JSON spellings also collide.
					if values.contains_key(&key) {
						return Err(serde::de::Error::custom("duplicate JSON object key"));
					}
					values.insert(key, object.next_value::<UniqueValue>()?.0);
				}
				Ok(UniqueValue(Value::Object(values)))
			}
		}

		deserializer.deserialize_any(UniqueVisitor)
	}
}
