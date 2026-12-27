# Profile: python-socketio

What the Python server does beyond the [protocol rules](../protocol.md), with the evidence for each fact. The trace check in `sioc/tests/integration/traces.rs` accepts the deviations below for this server and no others.

| Package           | Version | Pinned by |
| ----------------- | ------- | --------- |
| `python-socketio` | 5.19.0  | `uv.lock` |
| `python-engineio` | 4.15.3  | `uv.lock` |

## Deviations from the protocol rules

A `just trace-e2e` run of 2026-12-25 checked about 37,000 server packets and 31,000 client packets.

| Id | Deviation | Evidence | Effect on `sioc` |
| --- | --- | --- | --- |
| PY-1 | A POST that the network cut is read as if it were whole, so its last packet can be a piece of what the client sent. That breaks EIO-T1 for this server. | `engineio/async_drivers/asgi.py` lines 147 to 151 stop reading at `http.disconnect` and keep the part they have. The trace of the faults tests shows an EVENT for `/marks-Po`, a cut of `/marks-Polling-3-2`, with no payload, and in another run a message with no Socket.IO type at all, cut right after its Engine.IO type. | The client never gets `ok`, so it treats the events of that POST as maybe handled (A5). A piece of a packet that is still valid text could reach the server as another packet. No proof covers this. |
| PY-2 | Handlers run in tasks of their own, so an ACK or an EVENT can leave after the namespace ended, against SIO-B2. | `socketio/async_server.py` lines 635 and 636 start a task for each event. The trace shows an ACK on `/marks-WebSocket-5-0` after the client's DISCONNECT. | `Core::receive` ignores both. A late ACK cannot reach a new request, because ack ids are never used twice (P3). |
| PY-3 | An EVENT for a namespace without a socket is ignored, and the connection stays open, even when it has no payload (SIO-B3). | `socketio/async_server.py` lines 631 to 634. The trace of PY-1 goes on after the cut packet. | None. |

## Facts that the proofs rest on

| Id | Fact | Evidence | Needed for |
| --- | --- | --- | --- |
| PY-4 | The Engine.IO layer handles the packets of a POST one after the other and before it answers, because python-socketio turns off its async handlers. DISCONNECT is handled inline. | `socketio/base_server.py` line 33, `socketio/async_server.py` lines 724 to 726 | the receipt assumption over polling only |
| PY-5 | CONNECT_ERROR held a bare string in an older release. 5.19.0 sends an object in the traces, and `sioc` accepts both. | 38eb456, `parser::tests::decodes_every_form_of_a_refusal` | SIO-S1 |

In the WebSocket case of `reused_namespace_keeps_the_session` on 2026-12-27, Uvicorn's `WSProtocol.handle_ping` wrote each of five Pongs before `AsyncServer._handle_disconnect` started. The client reused the namespace without losing the session. Neither the POST evidence nor this test proves R1 for WebSocket.
