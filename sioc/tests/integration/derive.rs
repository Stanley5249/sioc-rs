//! The derives' wire format, policies, and compile errors.

use std::collections::BTreeSet;
use std::marker::PhantomData;

use bytes::Bytes;
use serde::{Deserialize, Serialize};
use serde_json::json;
use sioc::error::EventError;
use sioc::prelude::*;

#[derive(Debug, PartialEq, EventType, SerializePayload, DeserializePayload)]
struct Hello;

/// A raw identifier is only how Rust spells the name.
#[derive(Debug, PartialEq, EventType, SerializePayload, DeserializePayload)]
struct r#Try;

#[derive(Clone, Debug, PartialEq, EventType, SerializePayload, DeserializePayload)]
struct Moved(i32, i32);

#[derive(Debug, PartialEq, EventType, SerializePayload, DeserializePayload)]
struct JoinRoom {
    room: String,
    __seq: u32,
}

#[derive(Debug, PartialEq, EventType, SerializePayload, DeserializePayload)]
#[sioc(event(name = "custom:event"))]
struct Renamed(u32);

#[derive(Debug, PartialEq, EventType, SerializePayload, DeserializePayload)]
struct Generic<T>(T);

#[derive(Debug, PartialEq, EventType, SerializePayload, DeserializePayload)]
struct Spread<T: Ord>(PhantomData<Hello>, #[sioc(flatten)] BTreeSet<T>);

#[derive(Debug, PartialEq, EventType, SerializePayload, DeserializePayload)]
struct Paged<T> {
    page: T,
    #[sioc(default)]
    size: u32,
    #[sioc(default)]
    after: Option<String>,
}

#[derive(
    Debug, PartialEq, Serialize, Deserialize, EventType, SerializePayload, DeserializePayload,
)]
#[serde(rename_all = "camelCase")]
#[sioc(object, strict)]
struct Profile<T> {
    user_name: T,
}

#[derive(Debug, PartialEq, EventType, SerializePayload, DeserializePayload)]
#[sioc(strict)]
struct Strict(String);

#[derive(Debug, PartialEq, EventType, SerializePayload, DeserializePayload)]
#[sioc(strict)]
struct Tagged {
    id: String,
    #[sioc(flatten)]
    tags: Vec<serde_json::Value>,
}

#[derive(Debug, PartialEq, AckType, SerializePayload, DeserializePayload)]
struct Saved {
    ok: bool,
    id: u64,
}

#[derive(Debug, PartialEq, AckType, SerializePayload, DeserializePayload)]
#[sioc(strict)]
struct StrictAck(bool);

#[derive(Debug, EventType, DeserializePayload)]
#[sioc(event(ack = "Saved", binary))]
struct Upload(Placeholder);

#[derive(Debug, EventRouter)]
enum Router {
    Hello(Event<Hello>),
    Renamed(Event<Renamed>),
    Upload(Event<Upload>),
}

#[derive(Clone, EventRouter)]
enum Plain {
    Moved(Event<Moved>),
}

#[derive(Debug, EventRouter)]
enum GenericRouter<E: EventType + DeserializePayload> {
    Error(Event<E>),
}

fn round_trip<E>(event: &E, json: &str)
where
    E: std::fmt::Debug + PartialEq + EventType + SerializePayload + DeserializePayload,
{
    assert_eq!(event_to_json(event).unwrap(), json);
    assert_eq!(event_from_json::<E>(json).unwrap(), *event);
}

#[derive(Debug, AckType, SerializePayload, DeserializePayload)]
#[sioc(ack(binary))]
struct BinaryAck(Placeholder);

#[test]
fn events_are_named_arrays_of_their_fields() {
    round_trip(&Hello, r#"["hello"]"#);
    round_trip(&r#Try, r#"["try"]"#);
    round_trip(&Moved(3, -7), r#"["moved",3,-7]"#);
    round_trip(
        &JoinRoom {
            room: "a".into(),
            __seq: 1,
        },
        r#"["join_room","a",1]"#,
    );
    round_trip(&Renamed(7), r#"["custom:event",7]"#);
    round_trip(&Generic(true), r#"["generic",true]"#);
    round_trip(
        &Spread(PhantomData, [2, 1].into()),
        r#"["spread",null,1,2]"#,
    );
    let user_name = "ann".to_owned();
    round_trip(&Profile { user_name }, r#"["profile",{"userName":"ann"}]"#);
    assert!(event_from_json::<Profile<String>>(r#"["profile",{"userName":"ann"},1]"#).is_err());
    round_trip(
        &Tagged {
            id: "s".into(),
            tags: vec![json!(1), json!("x")],
        },
        r#"["tagged","s",1,"x"]"#,
    );
    assert!(event_from_json::<Renamed>(r#"["renamed",7]"#).is_err());
}

#[test]
fn trailing_elements_fail_only_when_strict() {
    assert_eq!(
        event_from_json::<Hello>(r#"["hello",null]"#).unwrap(),
        Hello
    );
    assert!(event_from_json::<Strict>(r#"["strict","a",null]"#).is_err());
    assert_eq!(
        ack_from_json::<Saved>("[true,7,null]").unwrap(),
        Saved { ok: true, id: 7 }
    );
    assert!(ack_from_json::<StrictAck>("[true,null]").is_err());
}

#[test]
fn default_fields_may_be_missing_at_the_end() {
    for (json, size) in [(r#"["paged",7]"#, 0), (r#"["paged",7,20]"#, 20)] {
        let paged = event_from_json::<Paged<u8>>(json).unwrap();
        assert_eq!((paged.page, paged.size, paged.after), (7, size, None));
    }
    assert!(event_from_json::<Paged<u8>>(r#"["paged"]"#).is_err());
    assert!(event_from_json::<Paged<u8>>(r#"["paged",7,"x"]"#).is_err());
}

#[test]
fn acks_are_bare_arrays_of_their_fields() {
    assert_eq!(ack_to_json(&Saved { ok: true, id: 7 }).unwrap(), "[true,7]");
    let error = ack_from_json::<Saved>("[true]").unwrap_err().to_string();
    assert!(error.contains("missing field `id`"), "{error}");
    let error = event_from_json::<Moved>(r#"["moved",1,"x"]"#)
        .unwrap_err()
        .to_string();
    assert!(error.contains("[2]"), "{error}");
}

#[test]
fn attributes_pick_the_policies() {
    fn plain<E: EventType<Ack = NoAck, Binary = NoBinary>>() {}
    fn upload<E: EventType<Ack = HasAck<Saved>, Binary = HasBinary>>() {}
    fn binary_ack<A: AckType<Binary = HasBinary>>() {}
    plain::<Hello>();
    upload::<Upload>();
    binary_ack::<BinaryAck>();
}

#[test]
fn routers_dispatch_by_name() {
    let event = |json: &'static str| DynEvent::new(json, None);
    let hello = Router::try_from(event(r#"["hello"]"#)).unwrap();
    assert_eq!(hello.name(), "hello");
    assert!(matches!(
        Router::try_from(event(r#"["custom:event",7]"#)),
        Ok(Router::Renamed(Event {
            payload: Renamed(7),
            ..
        }))
    ));
    let moved = event(r#"["moved",1,2]"#);
    let Plain::Moved(copy) = Plain::try_from(moved.clone()).unwrap().clone();
    assert_eq!(copy.payload, Moved(1, 2));
    assert!(matches!(
        GenericRouter::<Moved>::try_from(moved),
        Ok(GenericRouter::Error(Event {
            payload: Moved(1, 2),
            ..
        }))
    ));

    let mut upload = DynEvent::new(r#"["upload",{"_placeholder":true,"num":0}]"#, Some(4));
    upload.attachments = vec![Bytes::from_static(b"x")];
    let Router::Upload(upload) = Router::try_from(upload).unwrap() else {
        panic!("expected an upload");
    };
    assert_eq!(
        (
            upload.id.get(),
            upload.payload.0.get(&upload.attachments).unwrap()
        ),
        (4, &Bytes::from_static(b"x"))
    );

    let unknown = Router::try_from(event(r#"["other"]"#)).unwrap_err();
    assert!(matches!(&unknown, EventError::UnknownEvent(name) if name == "other"));
    assert_eq!(unknown.event(), Some("other"));
    for (json, name) in [
        ("[]", None),
        ("[7]", None),
        ("true", None),
        (r#"["hello"] []"#, Some("hello")),
        (r#"["custom:event","x"]"#, Some("custom:event")),
    ] {
        let error = Router::try_from(event(json)).unwrap_err();
        assert!(matches!(error, EventError::Payload(_)), "{json}");
        assert_eq!(error.event(), name, "{json}");
    }
}

#[test]
fn routers_check_the_policies() {
    let upload = r#"["upload",{"_placeholder":true,"num":0}]"#;
    let mut with_attachments = DynEvent::new(r#"["hello"]"#, None);
    with_attachments.attachments = vec![Bytes::new()];
    for (event, expected) in [
        (
            DynEvent::new(r#"["hello"]"#, Some(1)),
            r#"UnexpectedAckId("hello")"#,
        ),
        (DynEvent::new(upload, None), r#"MissingAckId("upload")"#),
        (
            with_attachments,
            r#"Attachments { event: "hello", error: Unexpected }"#,
        ),
        (
            DynEvent::new(upload, Some(1)),
            r#"Attachments { event: "upload", error: Missing }"#,
        ),
    ] {
        let error = Router::try_from(event).unwrap_err();
        assert_eq!(format!("{error:?}"), expected);
    }
}

/// Compiler upgrades can change the wording, so refresh the snapshots in
/// `tests/ui` with `TRYBUILD=overwrite` and review the diff.
#[test]
fn misused_derives_point_at_the_mistake() {
    trybuild::TestCases::new().compile_fail("tests/ui/*.rs");
}
