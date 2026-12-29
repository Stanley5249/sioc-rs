//! JSON arrays of payload fields, which events and acks use on the wire.

use std::borrow::Cow;
use std::fmt;
use std::marker::PhantomData;

use serde::de::{self, DeserializeSeed, SeqAccess, Visitor};
use serde::ser::{SerializeSeq, Serializer};

use crate::error::PayloadError;
use crate::marker::{AckType, EventType};
use crate::packet::DynEvent;
use crate::parser::elements;
use crate::text;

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
    to_json::<E>(&Array(Some(E::NAME), event))
}

/// Decodes an event from `[name, ...fields]` and checks the name.
///
/// # Errors
///
/// Returns an error if the name differs or a field fails to deserialize.
pub fn event_from_json<E: EventType + DeserializePayload>(json: &str) -> Result<E, PayloadError> {
    from_json(json, Some(E::NAME))
}

/// Encodes an ack as `[...fields]`.
///
/// # Errors
///
/// Returns an error if a field fails to serialize.
pub fn ack_to_json<A: AckType + SerializePayload>(ack: &A) -> Result<String, PayloadError> {
    to_json::<A>(&Array(None, ack))
}

/// Decodes an ack from `[...fields]`.
///
/// # Errors
///
/// Returns an error if a field fails to deserialize.
pub fn ack_from_json<A: AckType + DeserializePayload>(json: &str) -> Result<A, PayloadError> {
    from_json(json, None)
}

/// Reads the name of an event, which an `EventRouter` dispatches on.
///
/// # Errors
///
/// Returns an error if the payload is not an array that starts with a
/// string. Reads nothing after the name.
pub fn event_name(json: &str) -> Result<Cow<'_, str>, PayloadError> {
    /// Allocates only for a name with escapes.
    #[derive(serde::Deserialize)]
    struct Name<'a>(#[serde(borrow)] Cow<'a, str>);

    let mut values = serde_json::Deserializer::from_str(elements(json)).into_iter();
    let name = values
        .next()
        .unwrap_or_else(|| Err(de::Error::custom("expected an array with an event name")));
    if name.is_err()
        && let Cow::Owned(fixed) = text::mend(json)
    {
        return event_name(&fixed).map(|name| Cow::Owned(name.into_owned()));
    }
    name.map(|Name(name)| name).map_err(|error| {
        let path = serde_path_to_error::Track::new().path();
        PayloadError::new::<DynEvent>(None, serde_path_to_error::Error::new(path, error))
    })
}

/// Names `T` in an error. Serializes once, because a value may give up its
/// content the first time.
pub(crate) fn to_json<T>(value: &impl serde::Serialize) -> Result<String, PayloadError> {
    let mut buffer = Vec::new();
    let mut serializer = serde_json::Serializer::new(&mut buffer);
    serde_path_to_error::serialize(value, &mut serializer)
        .map_err(|error| PayloadError::new::<T>(None, error))?;
    Ok(String::from_utf8(buffer).expect("serde_json writes UTF-8"))
}

/// Tracking the path slows down every payload, so only one that fails is read
/// again to find where. It stays a failure if that succeeds.
fn from_json<T: DeserializePayload>(
    json: &str,
    name: Option<&'static str>,
) -> Result<T, PayloadError> {
    let json = &*text::mend(json);
    let mut deserializer = serde_json::Deserializer::from_str(json);
    let first = Fields(name, PhantomData)
        .deserialize(&mut deserializer)
        .and_then(|value: T| deserializer.end().map(|()| value));
    let first = match first {
        Ok(value) => return Ok(value),
        Err(error) => error,
    };
    let mut deserializer = serde_json::Deserializer::from_str(json);
    let mut track = serde_path_to_error::Track::new();
    let tracked = serde_path_to_error::Deserializer::new(&mut deserializer, &mut track);
    let again: Result<T, _> = Fields(name, PhantomData).deserialize(tracked);
    let error = serde_path_to_error::Error::new(track.path(), again.err().unwrap_or(first));
    Err(PayloadError::new::<T>(name, error))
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

    #[derive(Debug)]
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

    /// Fails only the first time.
    struct Flaky;

    static TRIES: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);

    fn flaky<E: de::Error>() -> Result<(), E> {
        match TRIES.fetch_add(1, std::sync::atomic::Ordering::Relaxed) {
            0 => Err(E::custom("first")),
            _ => Ok(()),
        }
    }

    impl DeserializePayload for Flaky {
        fn deserialize_payload<'de, S: SeqAccess<'de>>(_: &mut S) -> Result<Self, S::Error> {
            flaky().map(|()| Flaky)
        }
    }

    #[test]
    fn a_payload_that_failed_stays_a_failure() {
        let Err(error) = from_json::<Flaky>("[]", None) else {
            panic!("the second try must not count");
        };
        assert!(error.to_string().contains("first"), "{error}");
    }

    #[test]
    fn a_text_cut_inside_an_emoji_still_reads() {
        struct Text(String);
        impl DeserializePayload for Text {
            fn deserialize_payload<'de, S: SeqAccess<'de>>(seq: &mut S) -> Result<Self, S::Error> {
                Ok(Text(seq.next_element()?.unwrap()))
            }
        }
        let Ok(Text(text)) = from_json(r#"["a\ud83d"]"#, None) else {
            panic!("serde_json refuses the escape");
        };
        assert_eq!(text, "a\u{fffd}");
    }

    #[test]
    fn errors_name_the_type_and_the_path() {
        let error = to_json::<Ping>(&std::collections::BTreeMap::from([(vec![1u8], 0)]))
            .unwrap_err()
            .to_string();
        assert!(error.contains("Ping") && error.contains("key must be a string"));
        let error = event_from_json::<Ping>(r#"["pong"]"#).unwrap_err();
        assert!(
            std::error::Error::source(&error).is_none(),
            "the message already has it"
        );
    }
}
