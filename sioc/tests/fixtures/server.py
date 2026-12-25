"""The reference server of `server.ts` on python-socketio."""

import asyncio
import itertools
import json
import os
import socket
import sys
from collections import defaultdict

import socketio
import uvicorn
from socketio.exceptions import ConnectionRefusedError as RefusedError

UPGRADES = "--upgrades" in sys.argv
QUICK = "--quick-pings" in sys.argv

sio = socketio.AsyncServer(
    async_mode="asgi",
    namespaces="*",
    max_http_buffer_size=256,
    allow_upgrades=UPGRADES,
    ping_interval=0.5 if QUICK else 25,
    ping_timeout=0.5 if QUICK else 20,
)


EIO_TYPES = ("open", "close", "ping", "pong", "message", "upgrade", "noop")


def js_type(value: object) -> str:
    """Name a JSON value as JavaScript's `typeof` would."""
    if isinstance(value, bool):
        return "boolean"
    if isinstance(value, (int, float)):
        return "number"
    if isinstance(value, str):
        return "string"
    return "object"


def shape(data: object) -> dict[str, object]:
    """Return the parts of a Socket.IO packet that the protocol rules look at."""
    if not isinstance(data, str):
        return {"binary": True}
    at = 1
    kind = data[:1]
    attachments = 0
    if kind in ("5", "6"):
        dash = data.index("-", at)
        attachments = int(data[at:dash])
        at = dash + 1
    ns = "/"
    if data[at : at + 1] == "/":
        comma = data.find(",", at)
        end = len(data) if comma < 0 else comma
        ns = data[at:end]
        at = end if comma < 0 else end + 1
    digits = at
    while at < len(data) and data[at].isdigit():
        at += 1
    rest = data[at:]
    out: dict[str, object] = {
        "kind": kind,
        "attachments": attachments,
        "ns": ns,
        "id": at > digits,
        "payload": "none",
        "length": 0,
        "first": "none",
        "sid": False,
    }
    if rest:
        try:
            value = json.loads(rest)
        except ValueError:
            out["payload"] = "invalid"
        else:
            if isinstance(value, list):
                out["payload"] = "array"
                out["length"] = len(value)
                out["first"] = js_type(value[0]) if value else "none"
            elif value is None:
                out["payload"] = "null"
            else:
                out["payload"] = js_type(value)
                out["sid"] = isinstance(value, dict) and "sid" in value
    return out


def trace_sessions(path: str) -> None:
    """Write a JSON line for each Engine.IO packet of a session, like `server.ts`."""
    from engineio import async_socket  # noqa: PLC0415, only when tracing

    sessions = itertools.count(1)
    send, receive = async_socket.AsyncSocket.send, async_socket.AsyncSocket.receive

    def record(sock: object, direction: str, pkt: object) -> None:
        conn = getattr(sock, "sioc_trace", None)
        if conn is None:
            conn = f"{os.getpid()}-{next(sessions)}"
            sock.sioc_trace = conn  # type: ignore[attr-defined]
        kind = EIO_TYPES[pkt.packet_type]  # type: ignore[attr-defined]
        sio = shape(pkt.data) if kind == "message" else None  # type: ignore[attr-defined]
        line = json.dumps({"conn": conn, "dir": direction, "eio": kind, "sio": sio})
        with open(path, "a", encoding="utf-8") as file:  # noqa: PTH123
            file.write(line + "\n")

    async def traced_send(self: object, pkt: object) -> None:
        record(self, "out", pkt)
        await send(self, pkt)  # type: ignore[arg-type]

    async def traced_receive(self: object, pkt: object) -> None:
        record(self, "in", pkt)
        await receive(self, pkt)  # type: ignore[arg-type]

    async_socket.AsyncSocket.send = traced_send  # type: ignore[method-assign]
    async_socket.AsyncSocket.receive = traced_receive  # type: ignore[method-assign]


if TRACE := os.environ.get("SIOC_TRACE"):
    trace_sessions(TRACE)


def refuse(reason: str) -> None:
    """Refuse the CONNECT that is being handled."""
    raise RefusedError(reason)


class Reference(socketio.AsyncNamespace):
    """Handles every namespace. Each event comes with the name of its own."""

    def __init__(self) -> None:
        """Start with no sockets."""
        super().__init__("*")
        self.seen: defaultdict[str, int] = defaultdict(int)
        self.tokens: set[str] = set()
        self.marks: defaultdict[str, dict[str, list[int]]] = defaultdict(dict)

    async def on_connect(
        self, ns: str, sid: str, _env: object, auth: dict[str, str] | None
    ) -> None:
        """Accept a socket, or refuse it like `server.ts`."""
        if ns == "/denied":
            refuse("denied")
        if ns == "/once":
            token = (auth or {}).get("token", "")
            if token in self.tokens:
                refuse("used")
            self.tokens.add(token)
        if ns.startswith("/marks-"):
            self.marks[ns][sid] = []
        if ns == "/" and UPGRADES:
            sio.start_background_task(self.report_upgrade, ns, sid)

    async def report_upgrade(self, ns: str, sid: str) -> None:
        """Tell a socket once its session runs over WebSocket."""
        session = sio.manager.eio_sid_from_sid(sid, ns)
        while sio.eio.transport(session) != "websocket":  # noqa: ASYNC110, no event tells
            await asyncio.sleep(0.01)
        await sio.emit("upgraded", to=sid, namespace=ns)

    async def on_disconnect(self, ns: str, _sid: str, _reason: str) -> None:
        """Tell the observers that a socket left the root namespace."""
        if ns == "/":
            await sio.emit("gone", namespace="/observe")

    async def on_mark(self, ns: str, sid: str, seq: int) -> int:
        """Keep a mark and tell the socket how many it sent before."""
        mine = self.marks[ns][sid]
        mine.append(seq)
        await sio.emit("item", len(mine) - 1, to=sid, namespace=ns)
        return seq

    async def on_marks(self, ns: str, _sid: str) -> list[list[int]]:
        """Return the marks of a namespace, in one list for each socket."""
        return list(self.marks[ns].values())

    async def on_flood(self, ns: str, sid: str, count: int) -> None:
        """Send many items at once."""
        for seq in range(count):
            await sio.emit("item", seq, to=sid, namespace=ns)

    async def on_seen(self, _ns: str, sid: str, _seq: int) -> None:
        """Count what a socket reports."""
        self.seen[sid] += 1

    async def on_echo(self, ns: str, sid: str, seq: int) -> None:
        """Count a number and send it back."""
        self.seen[sid] += 1
        await sio.emit("item", seq, to=sid, namespace=ns)

    async def on_count(self, _ns: str, sid: str) -> int:
        """Return how much a socket reported."""
        return self.seen[sid]

    async def on_blob(self, ns: str, sid: str, data: bytes) -> bytes:
        """Send bytes back as an event and as an ack, and report the answer."""

        async def answered(answer: bytes) -> None:
            await sio.emit("item", len(answer), to=sid, namespace=ns)

        await sio.emit("blob", data, to=sid, namespace=ns, callback=answered)
        return data

    async def on_ask(self, ns: str, sid: str, n: int) -> None:
        """Ask the client back and report its answer."""

        async def answered(answer: int) -> None:
            await sio.emit("item", answer, to=sid, namespace=ns)

        await sio.emit("question", n, to=sid, namespace=ns, callback=answered)

    async def on_kick(self, ns: str, sid: str) -> None:
        """End one namespace."""
        await sio.disconnect(sid, namespace=ns)

    async def on_close_engine(self, ns: str, sid: str) -> None:
        """End the Engine.IO session, which the client sees as a lost connection."""
        await sio.eio.disconnect(sio.manager.eio_sid_from_sid(sid, ns))

    async def on_hang_up(self, ns: str, sid: str) -> None:
        """End the Engine.IO session and never answer the ack."""
        await self.on_close_engine(ns, sid)
        await asyncio.Event().wait()


async def main() -> None:
    """Serve until stdin closes, also when a Rust test unwinds."""
    sio.register_namespace(Reference())
    # asyncio sets TCP_NODELAY only on a socket that names its protocol. Without
    # it, each response takes 40 ms on Linux.
    listener = socket.socket(proto=socket.IPPROTO_TCP)
    listener.bind(("127.0.0.1", 0))
    listener.listen()
    app = socketio.ASGIApp(sio)
    config = uvicorn.Config(app, log_level="critical", timeout_graceful_shutdown=1)
    server = uvicorn.Server(config)
    serving = asyncio.create_task(server.serve(sockets=[listener]))
    # The Rust test reads the port from the first stdout line.
    sys.stdout.write(f"{listener.getsockname()[1]}\n")
    sys.stdout.flush()
    await asyncio.to_thread(sys.stdin.read)
    server.should_exit = True
    await serving


if __name__ == "__main__":
    asyncio.run(main())
