//! HTTP long-polling, like engine.io-client's `Polling`, and its upgrade to
//! WebSocket.

use std::collections::VecDeque;
use std::sync::Arc;

use bytes::Bytes;
use bytestring::ByteString;
#[cfg(verus_only)]
use {
    super::packet::{MAX_POLL_PACKETS, batch},
    crate::spec::engine::*,
    vstd::prelude::*,
};

use super::io::{self, Answer, Http, Polled, Ports, Socket};
use super::packet::{Handshake, MAX_BATCH, Packet, unpack};
#[cfg(verus_only)]
use super::session::Out;
use super::session::{Session, Wants};
use super::{Config, websocket};
use crate::error::SessionError;

#[cfg(verus_only)]
verus! {

impl Answer {
    /// The server that was asked sent it.
    pub(crate) open spec fn valid(self) -> bool {
        self.status == 200 && !self.redirected
    }

    /// The server processed the POST that it answers (C1).
    pub(crate) open spec fn takes(self) -> bool {
        self.valid() && (decoded(self.body) == "ok"@ || decoded(self.body) == "OK"@)
    }
}

} // verus!

#[cfg_attr(verus_only, verus_verify)]
impl Answer {
    /// The body, unless something other than the Engine.IO server answered.
    #[cfg_attr(verus_only, verus_spec(out => ensures
        out is Ok <==> self.valid(),
        out is Ok ==> out->Ok_0 == self.body,
    ))]
    fn body(self) -> Result<Bytes, SessionError> {
        if self.redirected {
            Err(SessionError::Protocol("the server redirected a request"))
        } else if self.status != 200 {
            Err(SessionError::HttpStatus(self.status))
        } else {
            Ok(self.body)
        }
    }

    /// Whether the server processed a POST (C1).
    #[cfg_attr(verus_only, verus_spec(out => ensures out is Ok ==> self.takes()))]
    pub(super) fn accept(self) -> Result<(), SessionError> {
        // python-engineio sends uppercase OK.
        match ByteString::try_from(self.body()?) {
            Ok(text) if text.as_str() == "ok" || text.as_str() == "OK" => Ok(()),
            _ => Err(SessionError::Protocol("unexpected polling response")),
        }
    }
}

/// Sends the first GET. The server may batch packets after Open, which the
/// session delivers first.
#[cfg_attr(verus_only, verus_spec(out => ensures out is Ok ==> (out->Ok_0).1@.len() < MAX_POLL_PACKETS))]
pub(super) async fn handshake(
    config: &Config,
) -> Result<(Handshake, VecDeque<Packet>), SessionError> {
    let mut packets = unpack(io::get(config).await?.body()?)?;
    match packets.pop_front() {
        Some(first) => Ok((first.into_handshake()?, packets)),
        None => Err(SessionError::Protocol("expected an Open packet")),
    }
}

/// Polls until the session ends. When the server offers WebSocket, probes it
/// meanwhile, like `Socket._probe`, and moves the session over once the probe
/// answers and no request is left. A failed probe keeps polling.
#[cfg_attr(verus_only, verus_spec(requires
    unread@.len() < MAX_POLL_PACKETS,
    !getting(http), !posting(http), !probing(http), got(http) =~= seq![], posted(http) =~= seq![],
    sent(ports.server_tx) =~= seq![], taken(ports.client_rx) =~= seq![],
))]
pub(super) async fn run(
    config: Arc<Config>,
    mut http: Http,
    handshake: Handshake,
    unread: VecDeque<Packet>,
    mut ports: Ports,
) -> Result<(), SessionError> {
    let mut polling = Polling {
        session: Session::new(&handshake),
        unread,
        max_payload: handshake.max_payload.unwrap_or(u64::MAX),
        getting: false,
        posting: false,
        socket: None,
    };
    if handshake.offers_websocket() {
        http.probe(config, handshake.sid);
    }
    let error = match poll(&mut polling, http, &mut ports).await {
        Ok(Some(socket)) => return websocket::run(socket, polling.session, ports).await,
        Ok(None) => return Ok(()),
        Err(error) => error,
    };
    proof_decl! {
        let ghost open = polling.session.is_open();
        let ghost read = polling.session.log().read + polling.unread@;
    }
    polling.session.finish(polling.unread, &mut ports).await;
    proof! { assert(open ==> gone(ports.server_tx) || sent(ports.server_tx) == given(read)); }
    Err(error)
}

/// Polls until the server took Close, or returns the WebSocket that takes over.
#[cfg_attr(verus_only, verifier::exec_allows_no_decreases_clause, verus_spec(out =>
    requires
        old(polling).wf(), linked(old(polling).session, *old(ports)), old(polling).socket is None,
        old(polling).session.log().read =~= seq![], old(polling).session.log().out =~= seq![],
        old(polling).getting == getting(http), old(polling).posting == posting(http),
        got(http) =~= seq![], posted(http) =~= seq![],
    ensures
        final(polling).session.wf(), linked(final(polling).session, *final(ports)),
        out matches Ok(Some(socket)) ==> flushed(socket) && !final(polling).session.closed() && final(polling).session.bounded(),
))]
async fn poll(
    polling: &mut Polling,
    mut http: Http,
    ports: &mut Ports,
) -> Result<Option<Socket>, SessionError> {
    proof_decl! { let ghost first = polling.unread@; }
    #[cfg_attr(verus_only, verus_spec(invariant
        polling.wf(),
        linked(polling.session, *ports),
        polling.socket is Some ==> flushed(polling.socket->0),
        polling.getting == getting(http),
        polling.posting == posting(http),
        // The session gets what the server says.
        arrive(polling.session.log().read + polling.unread@, first, got(http)),
        // The server gets what the session says.
        carry(posted(http), polling.session.log().out),
    ))]
    loop {
        polling.session.deliver(ports);
        if polling.session.is_read() {
            proof_decl! { let ghost all = polling.session.log().read + polling.unread@; }
            if let Some(packet) = polling.unread.pop_front() {
                polling.session.on_packet(packet)?;
                proof! { assert(polling.session.log().read + polling.unread@ =~= all); }
                continue;
            }
        }
        if let Some(socket) = polling.done() {
            io::upgraded();
            proof! {
                // The WebSocket takes over with nothing left behind.
                assert(!getting(http) && !posting(http));
                assert(polling.session.log().read + polling.unread@ =~= polling.session.log().read);
                assert(gone(ports.server_tx) || sent(ports.server_tx) =~= given(polling.session.log().read));
            }
            polling.session.upgrade();
            return Ok(Some(socket));
        }
        if polling.is_read() && polling.socket.is_none() {
            // A GET now would only put off the upgrade.
            proof! { assert(polling.socket is None); }
            polling.getting = true;
            http.get();
        }
        proof! {
            // Packets wait only for the manager, and the server is heard unless
            // they do or an upgrade waits.
            assert(polling.unread@.len() > 0 ==> polling.session.waits() is Some);
            assert(getting(http) || polling.session.waits() is Some || polling.socket is Some);
        }
        proof_decl! {
            let ghost bodies = got(http);
            let ghost waiting = polling.unread@;
        }
        match http.next(ports, &polling.wants()).await {
            Polled::Signal(signal) => polling.session.on_signal(signal)?,
            Polled::Got(answer) => {
                let body = answer?.body()?;
                polling.getting = false;
                polling.unread = unpack(body)?;
                proof! {
                    let read = polling.session.log().read;
                    assert(read + waiting =~= read);
                    arrive_body(read, first, bodies, body, polling.unread@);
                }
            }
            Polled::Idle => {
                proof_decl! { let ghost before = (posted(http), polling.session.log().out); }
                let body = polling.session.body(polling.max_payload);
                proof! {
                    let packets = choose|packets: Seq<Packet>| #![trigger outs(packets)] {
                        &&& packets.len() > 0 && body@ == batch(packets)
                        &&& polling.session.log().out == before.1 + outs(packets)
                    };
                    carry_body(before.0, before.1, packets);
                }
                polling.posting = true;
                http.post(body);
            }
            Polled::Posted(answer) => {
                proof_decl! { let ghost before = polling.session.log().out; }
                let receipt = polling.session.posted(answer?)?;
                polling.posting = false;
                proof! {
                    assert(before + seq![] =~= before);
                    if receipt is Some {
                        assert((before + asked(receipt)).drop_last() =~= before);
                    }
                }
                if let Some(receipt) = receipt {
                    ports.report(receipt);
                }
                if polling.session.is_closed() {
                    return Ok(None);
                }
            }
            Polled::Probed(Ok(socket)) => polling.socket = Some(socket),
            Polled::Probed(Err(error)) => {
                io::warn("failed to upgrade, continuing to poll", &error, None);
            }
        }
    }
}

/// The decisions of polling, which has one GET and one POST in flight (P6).
#[cfg_attr(verus_only, verus_verify)]
struct Polling {
    session: Session,
    /// The rest of the body of a GET.
    unread: VecDeque<Packet>,
    max_payload: u64,
    getting: bool,
    posting: bool,
    /// Set once the probe answered. No GET follows the one in flight, whose
    /// answer may carry packets. Once they are handed over, no message
    /// is taken from the manager either.
    socket: Option<Socket>,
}

#[cfg(verus_only)]
verus! {

impl Polling {
    spec fn wf(self) -> bool {
        &&& self.session.wf() && self.session.bounded()
        &&& self.unread@.len() <= MAX_POLL_PACKETS
        // A receipt still waits for a POST, and so does Close.
        &&& !self.posting ==> self.session.packs() && !self.session.closed()
        &&& self.session.closed() ==> self.session.unsent().len() == 0
        // Nothing is read behind the packets that wait.
        &&& self.getting ==> self.unread@.len() == 0 && self.session.waits() is None
    }

    spec fn read_all(self) -> bool {
        !self.getting && self.unread@.len() == 0 && self.session.waits() is None
    }

    spec fn paused(self) -> bool {
        self.socket is Some && self.read_all()
    }

    spec fn is_over(self) -> bool {
        self.paused() && !self.posting && self.session.unsent().len() == 0
    }
}

} // verus!

#[cfg_attr(verus_only, verus_verify)]
impl Polling {
    /// Whether every packet read is with the manager.
    #[cfg_attr(verus_only, verus_spec(out => ensures out == self.read_all()))]
    fn is_read(&self) -> bool {
        !self.getting && self.unread.is_empty() && self.session.is_read()
    }

    /// Whether reading ended for the upgrade. New messages wait only from then
    /// on, because a full manager must not hold up writes, pongs or Close.
    #[cfg_attr(verus_only, verus_spec(out => ensures out == self.paused()))]
    fn is_paused(&self) -> bool {
        self.socket.is_some() && self.is_read()
    }

    /// The WebSocket, once it can take over with nothing left behind.
    #[cfg_attr(verus_only, verus_spec(out => ensures
        out is Some == old(self).is_over(),
        out is None ==> *final(self) == *old(self),
        out is Some ==> out == old(self).socket,
        *final(self) == (Polling { socket: final(self).socket, ..*old(self) }),
    ))]
    fn done(&mut self) -> Option<Socket> {
        match self.is_paused() && !self.posting && self.session.is_sent() {
            true => self.socket.take(),
            false => None,
        }
    }

    #[cfg_attr(verus_only, verus_spec(out =>
        requires self.wf(), !self.is_over(),
        ensures
            out.until is Some || self.posting,
            out.room == self.session.waits() is Some,
            out.take || out.send ==> !self.posting,
            out.take ==> self.session.is_open() && self.session.unreceipted()
                && self.session.unsent().len() < MAX_BATCH,
            // A busy manager cannot put off an upgrade.
            out.take ==> !self.paused(),
            out.send ==> self.session.says(),
            // Sending never waits for the manager to read, also not during an
            // upgrade.
            self.posting || out.take || out.send,
            !self.paused() && !self.posting && self.session.says() ==> out.send,
    ))]
    fn wants(&self) -> Wants {
        let (idle, paused) = (!self.posting, self.is_paused());
        let take = idle && !paused && self.session.has_room(MAX_BATCH);
        let send = idle && !self.session.is_sent() || idle && !paused && self.session.has_out();
        self.session.wants(take, send)
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use futures_util::{SinkExt, StreamExt};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, TcpStream};
    use tokio::sync::{mpsc, watch};
    use tokio_tungstenite::tungstenite::Message as Frame;

    use super::super::tests::{config, handshake, message};
    use super::super::{ClientMessage, ServerMessage};
    use super::*;
    use crate::error::SessionError;

    struct Rig {
        listener: TcpListener,
        client_tx: mpsc::Sender<ClientMessage>,
        _server_rx: mpsc::Receiver<ServerMessage>,
    }

    /// A session with `unread` packets, whose heartbeat expires after `window`
    /// milliseconds and whose receiver holds one unread message.
    async fn rig(
        window: u64,
        upgrades: bool,
        unread: &[&'static str],
    ) -> (Rig, impl Future<Output = Result<(), SessionError>>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/", listener.local_addr().unwrap());
        let mut handshake = handshake(window, 0);
        if upgrades {
            handshake.upgrades.push("websocket".into());
        }
        let (server_tx, _server_rx) = mpsc::channel(1);
        let (client_tx, client_rx) = mpsc::channel(4);
        let config = config(&url, 4);
        let http = Http::new(&config, "1").unwrap();
        let ports = Ports {
            server_tx,
            client_rx,
            receipts_tx: watch::channel(0).0,
            timer: Box::pin(tokio::time::sleep(Duration::ZERO)),
        };
        let unread = unread.iter().map(|text| Packet::Message((*text).into()));
        let session = run(config, http, handshake, unread.collect(), ports);
        let rig = Rig {
            listener,
            client_tx,
            _server_rx,
        };
        (rig, session)
    }

    /// Accepts the next request, whose line starts with `method`.
    async fn accept(listener: &TcpListener, method: &str) -> TcpStream {
        let (socket, _) = listener.accept().await.unwrap();
        let mut line = [0; 4];
        assert_eq!(socket.peek(&mut line).await.unwrap(), 4);
        assert!(line.starts_with(method.as_bytes()));
        socket
    }

    /// Accepts the WebSocket and answers its probe.
    async fn accept_probe(listener: &TcpListener) -> tokio_tungstenite::WebSocketStream<TcpStream> {
        let socket = accept(listener, "GET").await;
        let mut socket = tokio_tungstenite::accept_async(socket).await.unwrap();
        let probe = socket.next().await.unwrap().unwrap();
        assert_eq!(probe, Frame::text("2probe"));
        socket.send(Frame::text("3probe")).await.unwrap();
        socket
    }

    async fn expect_post(socket: &mut TcpStream, body: &str) {
        let mut request = Vec::new();
        while !request.ends_with(format!("\r\n\r\n{body}").as_bytes()) {
            request.push(socket.read_u8().await.unwrap());
        }
        assert!(request.starts_with(b"POST "));
    }

    async fn answer(socket: &mut TcpStream, body: &str) {
        respond(socket, "200 OK", body).await;
    }

    async fn respond(socket: &mut TcpStream, status: &str, body: &str) {
        let len = body.len();
        let text = format!("HTTP/1.1 {status}\r\nContent-Length: {len}\r\n\r\n{body}");
        socket.write_all(text.as_bytes()).await.unwrap();
    }

    #[tokio::test]
    async fn a_stalled_post_cannot_suspend_the_heartbeat_during_upgrade() {
        // The full receiver holds up the first GET until the POST is out.
        let (mut rig, session) = rig(1000, true, &["first", "second"]).await;
        let server = async {
            let _socket = accept_probe(&rig.listener).await;
            rig.client_tx.send(message("0", vec![])).await.unwrap();
            let mut post = accept(&rig.listener, "POST").await;
            expect_post(&mut post, "40").await;
            // Reading ends now, and only the POST is left.
            rig._server_rx.recv().await.unwrap();
            rig._server_rx.recv().await.unwrap();
            std::future::pending::<()>().await;
        };
        let result = tokio::select! {
            result = session => result,
            () = server => unreachable!(),
            () = tokio::time::sleep(Duration::from_secs(3)) => panic!("heartbeat stalled"),
        };
        assert!(matches!(result, Err(SessionError::HeartbeatTimeout)));
    }

    /// Neither what was read (A7) nor what never left (A3) gets lost.
    #[tokio::test]
    async fn a_failed_session_hands_over_all_it_read_and_takes_no_more() {
        for refuses in [false, true] {
            let window = if refuses { 70_000 } else { 300 };
            let read = ["first", "second", "third"];
            let (mut rig, session) = rig(window, false, &read).await;
            let server = async {
                if refuses {
                    rig.client_tx.send(message("x", vec![])).await.unwrap();
                    let mut post = accept(&rig.listener, "POST").await;
                    expect_post(&mut post, "4x").await;
                    answer(&mut post, "no").await;
                }
                rig.client_tx.closed().await;
                for text in read {
                    let message = rig._server_rx.recv().await;
                    assert_eq!(message, Some(ServerMessage::Text(text.into())));
                }
                assert_eq!(rig._server_rx.recv().await, None);
            };
            let both = async { tokio::join!(session, server) };
            let (out, ()) = tokio::time::timeout(Duration::from_secs(5), both)
                .await
                .expect("the session goes on");
            assert_eq!(matches!(out, Err(SessionError::Protocol(_))), refuses);
            assert!(out.is_err());
        }
    }

    #[tokio::test]
    async fn a_bad_polling_part_preserves_the_valid_prefix() {
        for bad in ["9", "b!", ""] {
            let (mut rig, session) = rig(5000, false, &[]).await;
            let server = async {
                let mut get = accept(&rig.listener, "GET").await;
                answer(&mut get, &format!("4first\x1e4second\x1e{bad}\x1e4later")).await;
                for expected in ["first", "second"] {
                    assert_eq!(
                        rig._server_rx.recv().await,
                        Some(ServerMessage::Text(expected.into()))
                    );
                }
                assert_eq!(rig._server_rx.recv().await, None);
            };
            let (out, ()) = tokio::time::timeout(Duration::from_secs(5), async {
                tokio::join!(session, server)
            })
            .await
            .unwrap();
            assert!(matches!(out, Err(SessionError::Protocol(_))));
        }
    }

    #[tokio::test]
    async fn a_post_needs_the_answer_ok() {
        // python-engineio answers in uppercase.
        for (status, body, accepted) in [
            ("200 OK", "ok", true),
            ("200 OK", "OK", true),
            ("200 OK", "", false),
            ("200 OK", "6", false),
            ("202 Accepted", "ok", false),
            ("302 Found", "ok", false),
            (
                "302 Found\r\nConnection: close\r\nLocation: /other",
                "",
                false,
            ),
        ] {
            let (rig, session) = rig(70_000, false, &["first", "second"]).await;
            let server = async {
                drop(rig.client_tx);
                let mut socket = accept(&rig.listener, "POST").await;
                expect_post(&mut socket, "1").await;
                respond(&mut socket, status, body).await;
                if status.contains("Location") {
                    // This client follows redirects, and the other page says
                    // ok.
                    drop(socket);
                    let mut socket = accept(&rig.listener, "GET").await;
                    answer(&mut socket, "ok").await;
                }
            };
            let (out, ()) = tokio::join!(session, server);
            assert_eq!(out.is_ok(), accepted, "{status} {body:?}");
        }
    }

    /// Counts what arrives, because a chunked response declares no length.
    #[tokio::test]
    async fn a_response_has_at_most_64_mib() {
        const LIMIT: usize = 64 * 1024 * 1024;
        for (len, fits) in [(LIMIT, true), (LIMIT + 1, false)] {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let url = format!("http://{}/", listener.local_addr().unwrap());
            let config = config(&url, 4);
            let server = async {
                let mut socket = accept(&listener, "GET").await;
                let head =
                    format!("HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n{len:x}\r\n");
                socket.write_all(head.as_bytes()).await.unwrap();
                // Fails once the client gives up.
                let _ = socket.write_all(&vec![b'6'; len]).await;
                let _ = socket.write_all(b"\r\n0\r\n\r\n").await;
                // Dropping it with the request unread would reset it.
                socket
            };
            let (out, _socket) = tokio::join!(io::get(&config), server);
            match out {
                Ok(answer) => assert!(fits && answer.body.len() == len),
                Err(error) => {
                    assert!(
                        !fits && matches!(error, SessionError::Protocol(_)),
                        "{error}"
                    );
                }
            }
        }
    }

    /// A POST takes a round trip, so one takes everything that waits.
    #[tokio::test]
    async fn a_post_carries_all_that_waits() {
        for _ in 0..8 {
            let (rig, session) = rig(70_000, false, &["first", "second"]).await;
            for text in ["a", "b", "c", "d"] {
                rig.client_tx.send(message(text, vec![])).await.unwrap();
            }
            let server = async {
                let mut socket = accept(&rig.listener, "POST").await;
                expect_post(&mut socket, "4a\x1e4b\x1e4c\x1e4d").await;
            };
            let both = async {
                tokio::select! { _ = session => panic!("it ended"), () = server => {} }
            };
            tokio::time::timeout(Duration::from_secs(5), both)
                .await
                .expect("the POST left without a message that waited");
        }
    }

    #[tokio::test]
    async fn a_full_channel_does_not_block_writes_or_close() {
        // The upgrade must not stop the POSTs while packets wait for room.
        for upgrades in [false, true] {
            let (rig, session) = rig(70_000, upgrades, &["first", "second"]).await;
            let server = async {
                let _socket = match upgrades {
                    true => Some(accept_probe(&rig.listener).await),
                    false => None,
                };
                rig.client_tx.send(message("x", vec![])).await.unwrap();
                let mut socket = accept(&rig.listener, "POST").await;
                expect_post(&mut socket, "4x").await;
                drop(rig.client_tx);
                answer(&mut socket, "ok").await;
                expect_post(&mut socket, "1").await;
                answer(&mut socket, "ok").await;
            };
            let both = async { tokio::join!(session, server) };
            let (out, ()) = tokio::time::timeout(Duration::from_secs(5), both)
                .await
                .expect("the POSTs stalled");
            assert!(out.is_ok());
        }
    }
}
