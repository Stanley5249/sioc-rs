//! JSON arrays of payload fields, which events and acks use on the wire.

use std::fmt;
use std::marker::PhantomData;

use serde::de::{self, DeserializeSeed, SeqAccess, Visitor};
use serde::ser::{SerializeSeq, Serializer};

use crate::error::PayloadError;
use crate::marker::{AckType, EventType};

/// Serializes a struct's fields as consecutive array elements. Derive it with
/// `#[derive(SerializePayload)]`.
pub trait SerializePayload {
    /// Appends each field to `seq` in order.
    ///
    /// # Errors
    ///
    /// Returns an error if a field fails to serialize.
    fn serialize_payload<S: SerializeSeq>(&self, seq: &mut S) -> Result<(), S::Error>;
}

/// Deserializes a struct's fields from consecutive array elements. Derive it
/// with `#[derive(DeserializePayload)]`.
pub trait DeserializePayload: Sized {
    /// Reads each field from `seq` in order.
    ///
    /// # Errors
    ///
    /// Returns an error if the sequence is short or a field fails to
    /// deserialize.
    fn deserialize_payload<'de, S: SeqAccess<'de>>(seq: &mut S) -> Result<Self, S::Error>;
}

impl SerializePayload for () {
    fn serialize_payload<S: SerializeSeq>(&self, _: &mut S) -> Result<(), S::Error> {
        Ok(())
    }
}

impl DeserializePayload for () {
    fn deserialize_payload<'de, S: SeqAccess<'de>>(seq: &mut S) -> Result<(), S::Error> {
        while seq.next_element::<de::IgnoredAny>()?.is_some() {}
        Ok(())
    }
}

/// Encodes an event as `[name, ...fields]`.
///
/// # Errors
///
/// Returns an error if a field fails to serialize.
pub fn event_to_json<E: EventType + SerializePayload>(event: &E) -> Result<String, PayloadError> {
    to_json(&Array(Some(E::NAME), event))
}

/// Decodes an event from `[name, ...fields]` and checks the name.
///
/// # Errors
///
/// Returns an error if the name differs or a field fails to deserialize.
pub fn event_from_json<E: EventType + DeserializePayload>(json: &str) -> Result<E, PayloadError> {
    from_json_seed(json, Fields(Some(E::NAME), PhantomData))
}

/// Encodes an ack as `[...fields]`.
///
/// # Errors
///
/// Returns an error if a field fails to serialize.
pub fn ack_to_json<A: AckType + SerializePayload>(ack: &A) -> Result<String, PayloadError> {
    to_json(&Array(None, ack))
}

/// Decodes an ack from `[...fields]`.
///
/// # Errors
///
/// Returns an error if a field fails to deserialize.
pub fn ack_from_json<A: AckType + DeserializePayload>(json: &str) -> Result<A, PayloadError> {
    from_json_seed(json, Fields(None, PhantomData))
}

/// Reads the name of an event, which an `EventRouter` dispatches on.
///
/// # Errors
///
/// Returns an error if the payload is not an array that starts with a
/// string.
pub fn event_name(json: &str) -> Result<String, PayloadError> {
    struct First;

    impl<'de> Visitor<'de> for First {
        type Value = String;

        fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str("an event array")
        }

        fn visit_seq<S: SeqAccess<'de>>(self, mut seq: S) -> Result<String, S::Error> {
            let name = seq
                .next_element()?
                .ok_or_else(|| de::Error::invalid_length(0, &"an event name"))?;
            while seq.next_element::<de::IgnoredAny>()?.is_some() {}
            Ok(name)
        }
    }

    impl<'de> DeserializeSeed<'de> for First {
        type Value = String;

        fn deserialize<D: de::Deserializer<'de>>(
            self,
            deserializer: D,
        ) -> Result<String, D::Error> {
            deserializer.deserialize_seq(self)
        }
    }

    from_json_seed(json, First)
}

pub(crate) fn to_json<T: serde::Serialize>(value: &T) -> Result<String, PayloadError> {
    let mut buffer = Vec::new();
    let mut serializer = serde_json::Serializer::new(&mut buffer);
    serde_path_to_error::serialize(value, &mut serializer).map_err(PayloadError::new::<T>)?;
    // SAFETY: serde_json writes UTF-8.
    Ok(unsafe { String::from_utf8_unchecked(buffer) })
}

fn from_json_seed<'de, S: DeserializeSeed<'de>>(
    json: &'de str,
    seed: S,
) -> Result<S::Value, PayloadError> {
    let mut deserializer = serde_json::Deserializer::from_str(json);
    let mut track = serde_path_to_error::Track::new();
    let tracked = serde_path_to_error::Deserializer::new(&mut deserializer, &mut track);
    seed.deserialize(tracked)
        .and_then(|value| deserializer.end().map(|()| value))
        .map_err(|error| {
            let error = serde_path_to_error::Error::new(track.path(), error);
            PayloadError::new::<S::Value>(error)
        })
}

/// A payload as a JSON array, after an event name if any.
struct Array<'a, T>(Option<&'static str>, &'a T);

impl<T: SerializePayload> serde::Serialize for Array<'_, T> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut seq = serializer.serialize_seq(None)?;
        if let Some(name) = self.0 {
            seq.serialize_element(name)?;
        }
        self.1.serialize_payload(&mut seq)?;
        seq.end()
    }
}

/// Reads [`Array`] back and checks the event name in place, so a name with
/// JSON escapes works without an allocation.
struct Fields<T>(Option<&'static str>, PhantomData<T>);

impl<'de, T: DeserializePayload> DeserializeSeed<'de> for Fields<T> {
    type Value = T;

    fn deserialize<D: de::Deserializer<'de>>(self, deserializer: D) -> Result<T, D::Error> {
        deserializer.deserialize_seq(self)
    }
}

impl<'de, T: DeserializePayload> Visitor<'de> for Fields<T> {
    type Value = T;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("a Socket.IO payload array")
    }

    fn visit_seq<S: SeqAccess<'de>>(self, mut seq: S) -> Result<T, S::Error> {
        if let Some(name) = self.0 {
            seq.next_element_seed(Name(name))?
                .ok_or_else(|| de::Error::invalid_length(0, &name))?;
        }
        T::deserialize_payload(&mut seq)
    }
}

struct Name(&'static str);

impl<'de> DeserializeSeed<'de> for Name {
    type Value = ();

    fn deserialize<D: de::Deserializer<'de>>(self, deserializer: D) -> Result<(), D::Error> {
        deserializer.deserialize_str(self)
    }
}

impl Visitor<'_> for Name {
    type Value = ();

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "the event name {:?}", self.0)
    }

    fn visit_str<E: de::Error>(self, name: &str) -> Result<(), E> {
        if name == self.0 {
            Ok(())
        } else {
            Err(E::invalid_value(de::Unexpected::Str(name), &self.0))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::marker::{NoAck, NoBinary};

    struct Ping;

    impl EventType for Ping {
        const NAME: &'static str = "ping";
        type Ack = NoAck;
        type Binary = NoBinary;
    }

    impl DeserializePayload for Ping {
        fn deserialize_payload<'de, S: SeqAccess<'de>>(seq: &mut S) -> Result<Self, S::Error> {
            <()>::deserialize_payload(seq).map(|()| Ping)
        }
    }

    impl SerializePayload for Ping {
        fn serialize_payload<S: SerializeSeq>(&self, _: &mut S) -> Result<(), S::Error> {
            Ok(())
        }
    }

    #[test]
    fn events_check_the_name_and_the_whole_input() {
        assert_eq!(event_to_json(&Ping).unwrap(), r#"["ping"]"#);
        event_from_json::<Ping>(r#"["ping", 1]"#).unwrap();
        for json in [r#"["pong"]"#, "[]", "42", r#"["ping"] []"#] {
            assert!(event_from_json::<Ping>(json).is_err(), "{json}");
        }
    }

    #[test]
    fn acks_are_bare_arrays() {
        assert_eq!(ack_to_json(&()).unwrap(), "[]");
        ack_from_json::<()>("[1, 2]").unwrap();
        assert!(ack_from_json::<()>("42").is_err());
    }

    #[test]
    fn errors_name_the_type_and_the_path() {
        let error = to_json(&std::collections::BTreeMap::from([(vec![1u8], 0)]))
            .unwrap_err()
            .to_string();
        assert!(error.contains("BTreeMap") && error.contains("key must be a string"));
        let error = from_json_seed(r#"[1,"x"]"#, PhantomData::<Vec<u32>>)
            .unwrap_err()
            .to_string();
        assert!(error.contains("[1]"), "{error}");
    }
}
