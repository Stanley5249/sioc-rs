# Protocol rules

Every rule of the two protocol documents that `sioc` keeps or assumes, with an id, the party that owes it and where it is checked. The [specification](spec.md) and the code name a rule by this id, such as SIO-S1.

The rules come from these revisions, the newest on 2026-12-25:

| Document | Revision | Sections |
| --- | --- | --- |
| Engine.IO protocol, revision 4 | [`socketio/engine.io-protocol@f21de7b`](https://github.com/socketio/engine.io-protocol/blob/f21de7b00ed09b3bbad2807db718ea5d6bc36aba/README.md) | Transports, Protocol, Packet encoding |
| Socket.IO protocol, revision 5 | [`socketio/socket.io-protocol@4f633dd`](https://github.com/socketio/socket.io-protocol/blob/4f633dd6a4445492d57af3b27ddd2d336014f1f1/Readme.md) | Exchange protocol, Packet encoding |

A new revision of either document needs a new pin here and a check of every row.

## How to read the table

- **Owes** is the client, the server or both. A client rule is something that `sioc` guarantees. A server rule is something that `sioc` assumes about every server, so it belongs to E, the environment of the proofs. What a released server does beyond that lives in its [profile](profiles/).
- **Word** is the keyword of the document. "Prose" marks a rule that the document states without a keyword, and the row says how we read it.
- **Checked by** names a theorem in [`protocol/`](../sioc/src/spec/protocol/), a rule of the [specification](spec.md), a contract or a test. A server rule that the client checks is no premise, so only those marked E are.

## Engine.IO

| Id | Owes | Word | Rule | Source | Checked by |
| --- | --- | --- | --- | --- | --- |
| EIO-F1 | both | MUST | Packet types are open 0, close 1, ping 2, pong 3, message 4, upgrade 5 and noop 6. | Protocol, line 158 | `Packet::decode`, `Packet::write`, `packet_round_trip` |
| EIO-F2 | both | MUST | Polling packets in one body are separated by `\x1e`. Binary packets are base64 with a `b` in front. | Packet encoding, lines 316 and 318 | `batch`, `unpack`, `batch_round_trip` |
| EIO-F3 | both | MUST | Each packet goes in its own WebSocket frame. | Packet encoding, line 338 | `websocket::run` |
| EIO-C1 | client | MUST | Every request carries `EIO=4` and `transport`, and `sid` once the session exists. | Query parameters, lines 69 and 220 | `Transport::url`, tests |
| EIO-C2 | client | MUST | The session starts with an HTTP GET. | Handshake, line 170 | `polling::handshake` |
| EIO-C3 | client | MUST NOT | At most one POST is active. | HTTP long-polling, line 106 | P6, `Requests::may_post` |
| EIO-C4 | client | MUST NOT | At most one GET is active. | HTTP long-polling, line 129 | P6, `Requests::may_get` |
| EIO-C5 | client | MUST NOT | At most one WebSocket is open for a session. | WebSocket, line 147 | P6, `Requests::may_probe`, `a_session_opens_at_most_one_websocket` |
| EIO-C6 | client | Prose | A ping gets a pong within `pingTimeout`. We read it as one pong for the pings of one window. | Heartbeat, line 237 | P5 |
| EIO-C7 | client | SHOULD | The session ends when no ping came within `pingInterval + pingTimeout`. | Heartbeat, line 241 | P5 |
| EIO-C8 | client | SHOULD | A session starts with polling and then upgrades. | Upgrade, line 245 | `Transport` |
| EIO-C9 | client | MUST | An upgrade pauses polling, opens a WebSocket with the same `sid` and sends a ping with `probe`. | Upgrade, line 247 | P6, `Requests::may_get`, `Session::upgrade`, `Socket::ask` |
| EIO-C10 | client | MUST | The upgrade packet finishes an upgrade. | Upgrade, line 258 | `Requests::may_upgrade`, `Session::upgrade` |
| EIO-C11 | client | SHOULD | `maxPayload` limits how many packets one POST carries. | Packet encoding, line 334 | `encode_payload` |
| EIO-S1 | server | MUST | An accepted session starts with an open packet that holds `sid`, `upgrades`, `pingInterval`, `pingTimeout` and `maxPayload`. | Handshake, line 198 | `server_opens`, checked by `polling::handshake` |
| EIO-S2 | server | MUST | A successful POST gets HTTP 200 with the body `ok`. | HTTP long-polling, line 104 | `server_answers_post` models the body; the client uses HTTP error status handling rather than requiring exactly 200, and accepts Python’s `OK` |
| EIO-S3 | server | Prose | The server pings every `pingInterval`. | Heartbeat, line 237 | E, timed |
| EIO-S4 | server | MUST | During an upgrade the server answers a pending GET with noop and the probe with a pong that holds `probe`. | Upgrade, line 253 | `server_answers_probe`, checked by `websocket::probe` |
| EIO-S5 | server | MUST | A request with an unknown `sid`, a second POST or a second GET gets HTTP 400 and may end the session. | HTTP long-polling, lines 102, 106, 125 and 129 | E, Lose |
| EIO-T1 | both | Prose | A transport delivers the packets of each direction in order and loses none until it fails. The document asks for one POST and one GET "to ensure packet ordering", and WebSocket keeps order by itself. | HTTP long-polling, lines 106 and 129 | E |

## Socket.IO

| Id | Owes | Word | Rule | Source | Checked by |
| --- | --- | --- | --- | --- | --- |
| SIO-F1 | both | MUST | Packet types are CONNECT 0, DISCONNECT 1, EVENT 2, ACK 3, CONNECT_ERROR 4, BINARY_EVENT 5 and BINARY_ACK 6. | Exchange protocol, line 98 | `parser::decode`, `parser::encode` |
| SIO-F2 | both | MUST | A packet is `<type>[<attachments>-][<namespace>,][<id>][<json>]`, without the namespace for `/`. A namespace holds no comma. | Packet encoding, line 273 | `wire::round_trip`, `is_namespace`, `decodes_like_socket_io_parser` |
| SIO-F3 | both | MUST | Each Socket.IO packet travels as one Engine.IO message, and its attachments follow it in order. | Packet encoding, line 276 | P4 |
| SIO-C1 | client | MUST | A namespace starts with CONNECT, also the main namespace. | Connection to a namespace, lines 112 and 599 | P1, `client_keeps_its_side` |
| SIO-S1 | server | MUST | The server answers CONNECT with CONNECT, which holds the `sid`, or with CONNECT_ERROR. | Connection to a namespace, line 114 | E, `server_may_send` |
| SIO-S2 | server | MUST | A server closes the connection when the first packet is not CONNECT. | Connection to a namespace, line 128 | E, Lose |
| SIO-B1 | both | MAY | Several namespaces share one connection. | Connection to a namespace, line 130 | A1 |
| SIO-B2 | both | Prose | Data flows only once the namespace is connected. We read it as: a side sends EVENT, ACK or DISCONNECT only while it holds the namespace as connected. | Sending and receiving data, line 164 | `client_keeps_its_side`, `server_may_send` |
| SIO-B3 | both | MUST | An EVENT holds a non-empty array, and the receiver closes the connection otherwise. | Sending and receiving data, line 176 | `parser::decode`, C4 |
| SIO-B4 | both | MAY | An EVENT may carry an id to ask for an ack. | Acknowledgement, line 200 | P3, `ids_fresh` |
| SIO-B5 | both | MUST | The receiver of an id answers with an ACK that carries the same id. | Acknowledgement, line 211 | P3, `ids_never_shared`, passed to the application |
| SIO-B6 | both | MUST | An ACK holds an array, possibly empty. | Acknowledgement, line 213 | `parser::decode`, C4 |
| SIO-B7 | both | MAY | Either side ends a namespace with DISCONNECT at any time, and nothing answers it. | Disconnection from a namespace, line 245 | P2, C3, `server_may_send` |
