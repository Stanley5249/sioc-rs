/**
 * Reference Socket.IO server for the end-to-end tests in `sioc/tests/integration/e2e.rs`.
 * `SIOC_SERVER` names another version from `package.json`. Keep `server.py` in sync.
 */

import { createServer } from "node:http";
import type { AddressInfo } from "node:net";

const { Server } = (await import(
  process.env.SIOC_SERVER ?? "socket.io"
)) as typeof import("socket.io");

interface ClientToServer {
  flood: (count: number) => void;
  seen: (seq: number) => void;
  echo: (seq: number) => void;
  count: (ack: (count: number) => void) => void;
  blob: (data: Buffer, ack: (data: Buffer) => void) => void;
  kick: () => void;
  ask: (n: number) => void;
  close_engine: () => void;
  hang_up: (ack: (count: number) => void) => void;
  mark: (seq: number, ack: (seq: number) => void) => void;
  marks: (ack: (marks: number[][]) => void) => void;
}

interface ServerToClient {
  item: (seq: number) => void;
  blob: (data: Buffer, ack: (data: Buffer) => void) => void;
  gone: () => void;
  question: (n: number, ack: (answer: number) => void) => void;
  upgraded: () => void;
}

// `--upgrades` lets polling sessions upgrade to WebSocket and reports the
// WebSocket transport to each socket with an `upgraded` event.
const upgrades = process.argv.includes("--upgrades");
// Fault tests need both sides to notice a silent connection within a second.
const faults = process.argv.includes("--faults");

const app = createServer();
const sio = new Server<ClientToServer, ServerToClient>(app, {
  maxHttpBufferSize: 256,
  allowUpgrades: upgrades,
  ...(faults && { pingInterval: 500, pingTimeout: 500 }),
});

sio.of("/denied").use((_socket, next) => {
  next(new Error("denied"));
});

// Accepts each auth token once, so a CONNECT resent after a reconnection fails.
const tokens = new Set<string>();
sio.of("/once").use((socket, next) => {
  const token = String(socket.handshake.auth.token);
  if (tokens.has(token)) {
    next(new Error("used"));
    return;
  }
  tokens.add(token);
  next();
});

// Keeps the marks that a namespace got, in one list for each of its sockets,
// and tells a socket how many it sent before.
const marks = new Map<string, number[][]>();
sio.of(/^\/marks-/).on("connection", (socket) => {
  const log = marks.get(socket.nsp.name) ?? [];
  marks.set(socket.nsp.name, log);
  const mine: number[] = [];
  log.push(mine);

  socket.on("mark", (seq, ack) => {
    socket.emit("item", mine.length);
    mine.push(seq);
    ack(seq);
  });

  socket.on("marks", (ack) => {
    ack(log);
  });
});

const observers = sio.of("/observe");

sio.on("connection", (socket) => {
  let seen = 0;

  if (upgrades) {
    if (socket.conn.transport.name === "websocket") {
      socket.emit("upgraded");
    } else {
      socket.conn.once("upgrade", () => socket.emit("upgraded"));
    }
  }

  socket.on("flood", (count) => {
    for (let seq = 0; seq < count; seq++) {
      socket.emit("item", seq);
    }
  });

  socket.on("seen", () => {
    seen++;
  });

  socket.on("echo", (seq) => {
    seen++;
    socket.emit("item", seq);
  });

  socket.on("count", (ack) => {
    ack(seen);
  });

  socket.on("blob", (data, ack) => {
    // Reports the size of the client's binary answer.
    socket.emit("blob", data, (answer) => socket.emit("item", answer.length));
    ack(data);
  });

  socket.on("kick", () => {
    socket.disconnect();
  });

  // Asks the client back, then reports the client's answer as an item.
  socket.on("ask", (n) => {
    socket.emit("question", n, (answer) => socket.emit("item", answer));
  });

  // Ends the Engine.IO session, which the client sees as a dropped connection.
  socket.on("close_engine", () => {
    socket.conn.close();
  });

  // Ends the Engine.IO session without answering the ack.
  socket.on("hang_up", () => {
    socket.conn.close();
  });

  socket.on("disconnect", () => {
    observers.emit("gone");
  });
});

function main(): void {
  app.listen(0, "127.0.0.1", () => {
    const { port } = app.address() as AddressInfo;
    // The Rust test reads the port from the first stdout line.
    console.log(port);
  });
  // Closing stdin shuts down the server, including when a Rust test unwinds.
  process.stdin.on("end", () => {
    // A poll cut by the relay can keep sio.close() waiting forever.
    if (faults) process.exit(0);
    void sio.close();
  });
  process.stdin.resume();
}

if (import.meta.main) {
  main();
}
