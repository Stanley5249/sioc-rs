"""The reference server of `server.ts` on python-socketio."""

import asyncio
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
