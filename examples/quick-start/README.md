# Quick start

A chat client that joins a room, talks to a bot, and shares an image, using every feature of the main README. Use `server.ts` with the reference JavaScript server, which needs [Bun](https://bun.sh/docs/installation), or `server.py` with `python-socketio`, which needs [uv](https://docs.astral.sh/uv/getting-started/installation/). The bot stands in for other room members, so one client still sees broadcasts.

From the workspace root, start one server, which listens on `127.0.0.1:3000`:

```sh
bun install && bun examples/quick-start/server.ts
# or
uv run python examples/quick-start/server.py
```

Then run the client in a second terminal:

```sh
just examples::quick-start
```

Each side logs only the events it receives, with an arrow pointing at the receiver:

```text
server <- join      ferris wants room "rust"
client <- ack       join: 2 members
client <- notice    ferris joined rust
server <- image     crab.png (8 bytes)
server <- message   hello from Rust!
client <- image     crab.png (8 bytes)
client <- message   bot: hi ferris, you said "hello from Rust!"
client <- confirm   Leave the room?
server <- ack       confirm: yes
```

## Message flow

```text
 Rust client                                server (+ bot)
     |--- join {room, name} --------------------->|
     |<-- ack join {members} ---------------------|
     |<-- notice "ferris joined rust" ------------|
     |--- image {name, data} [binary] ----------->|
     |<-- image {name, data} [binary] ------------|
     |--- message {text} ------------------------>|
     |<-- message {from: "bot", text} ------------|
     |<-- confirm {question} ---------------------|
     |--- ack confirm true ---------------------->|
     |<-- disconnect -----------------------------|
```

1. The client emits `Join` and waits up to five seconds for a `RoomInfo` ack with the member count, which includes the bot. The server announces the newcomer with a `Notice` to the room.
2. The client shares `crab.png` as an `Image` event with one binary attachment. The server broadcasts it to the room, so the client receives it back.
3. The client sends a `Say` message. The server broadcasts it to other members, and the bot replies with a `Message`.
4. The server sends `Confirm` asking whether to leave the room. The client answers with an `Answer(true)` ack.
5. TypeScript closes the whole connection, and Python disconnects the namespace. The Rust client exits the receive loop and closes the remaining session in both cases.
