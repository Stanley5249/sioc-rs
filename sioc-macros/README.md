# sioc-macros

Derive macros for [`sioc`](https://docs.rs/sioc).

| Derive               | Implements                                        |
| -------------------- | ------------------------------------------------- |
| `EventType`          | [`EventType`] [^event-type]                       |
| `AckType`            | [`AckType`] [^ack-type]                           |
| `SerializePayload`   | [`SerializePayload`] [^payload]                   |
| `DeserializePayload` | [`DeserializePayload`] [^payload]                 |
| `EventRouter`        | [`EventRouter`] and `TryFrom<DynEvent>` [^router] |

## Struct-level attributes

| Attribute | Applies to | Effect |
| --- | --- | --- |
| `#[sioc(event(name = "str"))]` | [`EventType`] | Overrides the event name. [^name] |
| `#[sioc(event(ack = "Type"))]` | [`EventType`] | Expects an acknowledgement of type `Type`. |
| `#[sioc(event(binary))]` | [`EventType`] | Carries binary attachments. |
| `#[sioc(ack(binary))]` | [`AckType`] | Carries binary attachments. |
| `#[sioc(strict)]` | [`DeserializePayload`] | Rejects extra elements. [^strict] |
| `#[sioc(object)]` | [`SerializePayload`], [`DeserializePayload`] | Makes the struct one argument. [^object] |

## Field-level attributes

| Attribute | Applies to | Effect |
| --- | --- | --- |
| `#[sioc(default)]` | [`DeserializePayload`] | Uses `Default` if the array ends before this field. |
| `#[sioc(flatten)]` | [`SerializePayload`], [`DeserializePayload`] | Spreads a collection field. [^flatten] |

Without attributes, an event has no acknowledgement and no binary attachments, and an ack has no binary attachments.

[^event-type]: Provides the event name constant and declares whether the event uses an acknowledgement and binary attachments.

[^ack-type]: Declares whether the acknowledgement carries binary attachments.

[^payload]: Encodes or decodes the struct fields as sequential JSON array elements. Every field must implement [`serde::Serialize`] or [`serde::Deserialize`]. The derive adds these bounds to a generic struct.

[^router]: Routes a server event by name. Each variant wraps one `EventHandler`, usually [`Event<E>`]. Its payload must implement [`EventType`] and [`DeserializePayload`]. Two variants with the same event do not compile, unless the enum is generic.

[^name]: By default, the struct name in `snake_case`, so `MyEvent` becomes `"my_event"`.

[^strict]: Elements left after the fields are read fail decoding, unless a trailing flatten field consumes them. By default, extra elements are ignored.

[^object]: Encodes the struct through its own serde derive, which you add along with any `#[serde(...)]` attributes. This matches `socket.emit("chat", { user, text })` on the JavaScript side.

[^flatten]: Use this on the last field only, with any collection that you can iterate and collect into. Serialization appends each item to the array. Deserialization collects all remaining elements into the field.

## License

MIT OR Apache-2.0.

[`EventType`]: https://docs.rs/sioc/latest/sioc/marker/trait.EventType.html
[`AckType`]: https://docs.rs/sioc/latest/sioc/marker/trait.AckType.html
[`SerializePayload`]: https://docs.rs/sioc/latest/sioc/payload/trait.SerializePayload.html
[`DeserializePayload`]: https://docs.rs/sioc/latest/sioc/payload/trait.DeserializePayload.html
[`EventRouter`]: https://docs.rs/sioc/latest/sioc/event/trait.EventRouter.html
[`Event<E>`]: https://docs.rs/sioc/latest/sioc/event/struct.Event.html
[`serde::Serialize`]: https://docs.rs/serde/latest/serde/trait.Serialize.html
[`serde::Deserialize`]: https://docs.rs/serde/latest/serde/trait.Deserialize.html
