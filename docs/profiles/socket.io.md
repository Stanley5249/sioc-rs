# Profile: Socket.IO for Node

What the JavaScript server does beyond the [protocol rules](../protocol.md), with the evidence for each fact. The proofs take the server's rules as given, and a fact here is what makes an assumption of the [specification](../spec.md#assumptions) true for this server.

| Package     | Version                      | Pinned by  |
| ----------- | ---------------------------- | ---------- |
| `socket.io` | 4.8.4, also 4.4.1 and 3.1.2  | `bun.lock` |
| `engine.io` | 6.6.13, also 6.1.3 and 4.1.2 | `bun.lock` |

## Deviations from the protocol rules

None in a `just trace-e2e` run of 2026-12-25 on each of the three versions, which checked about 48,000 server packets and 31,000 client packets each against SIO-S1, SIO-B2, SIO-B3, SIO-B6, SIO-B7 and SIO-F3.

## Facts that the proofs rest on

| Id | Fact | Evidence | Needed for |
| --- | --- | --- | --- |
| N-1 | A packet for a namespace that has a socket is handled on the next tick, and a CONNECT for such a namespace closes the whole connection. | `socket.io@4.8.4` `dist/client.js` lines 205 to 219 | C1 |
| N-2 | A POST is answered with `ok` right after its packets are handed to the namespaces. The tick that handles them runs before the server reads another request. | `engine.io@6.6.13` `build/transports/polling.js` lines 143 to 157, with N-1 | the receipt assumption |
| N-3 | The WebSocket Pong can be queued before the server begins closing the namespace. | In the Node fixture on 2026-12-27, `ws.pong` returned before `Socket._onclose` started for all five numbered Pings in `reused_namespace_keeps_the_session`. The reuse test passed. | The transport response does not establish R1. |
| N-4 | A packet for a namespace without a socket that is not CONNECT closes the connection. | `socket.io@4.8.4` `dist/client.js` line 217 | SIO-S2 |
| N-5 | Engine.IO before 6.2 sends no `maxPayload`. | a24e878, `polling::handshake` | EIO-S1 |
