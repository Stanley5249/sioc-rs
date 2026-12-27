//! HTTP long-polling, like engine.io-client's `Polling`, and its upgrade to
//! WebSocket.

use std::collections::VecDeque;
use std::sync::Arc;

use bytestring::ByteString;
#[cfg(verus_only)]
use {
    super::io::room, super::packet::batch, super::session::Signal, crate::spec::engine::*,
    crate::spec::protocol::engineio::Requests, vstd::prelude::*,
};

use super::io::{self, Http, Polled, Ports, Socket};
use super::packet::{Handshake, MAX_BATCH, Packet, unpack};
#[cfg(verus_only)]
use super::session::Out;
use super::session::{Session, Wants};
use super::{Config, websocket};
use crate::error::SessionError;

#[cfg_attr(verus_only, verus_spec(out => ensures
    out == crate::spec::protocol::engineio::accepted_post(body@),
))]
fn accepted_post(body: &str) -> bool {
    proof! {
        reveal_strlit("ok");
        reveal_strlit("OK");
        assert("ok"@ =~= seq!['o', 'k']);
        assert("OK"@ =~= seq!['O', 'K']);
    }
    body == "ok" || body == "OK"
}

/// Sends the first GET. The server may batch packets after Open, which the
/// session delivers first.
#[cfg_attr(verus_only, verus_verify)]
pub(super) async fn handshake(
    config: &Config,
) -> Result<(Handshake, VecDeque<Packet>), SessionError> {
    let mut packets = unpack(io::get(config).await?)?;
    let Some(first) = packets.pop_front() else {
        return Err(SessionError::Protocol("expected an Open packet"));
    };
    Ok((first.into_handshake()?, packets))
}

/// Polls until the session ends. When the server offers WebSocket, probes it
/// meanwhile, like `Socket._probe`, and moves the session over once the probe
/// answers and no request is left. A failed probe keeps polling.
#[cfg_attr(verus_only, verus_spec(requires
    requests(http) == Requests::new(), got(http) =~= seq![], posted(http) =~= seq![],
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
        old(polling).wf(), linked(old(polling).session, *old(ports)), old(polling).socket is None, !probed(http),
        old(polling).session.log().read =~= seq![], old(polling).session.log().out =~= seq![],
        old(polling).getting == getting(http), old(polling).posting == posting(http),
        got(http) =~= seq![], posted(http) =~= seq![],
    ensures
        final(polling).session.wf(), linked(final(polling).session, *final(ports)),
        out matches Ok(Some(socket)) ==> flushed(socket) && !final(polling).session.closed(),
))]
async fn poll(
    polling: &mut Polling,
    mut http: Http,
    ports: &mut Ports,
) -> Result<Option<Socket>, SessionError> {
    proof_decl! {
        let ghost first = polling.unread@;
        // The last wait gave the POST its turn, and none of the requests
        // answered since.
        let ghost mut idled = false;
        // What `quiet` was at the last wait, unless a request answered it.
        let ghost mut last: Option<nat> = None;
        // The last wait found room at the manager, which no delivery used yet.
        let ghost mut roomed = false;
    }
    #[cfg_attr(verus_only, verus_spec(invariant
        idled ==> polling.posting,
        // Each wait that no request ends lowers `quiet`, so only so many can
        // follow each other, whatever order `Http::next` takes.
        last is Some ==> polling.quiet() + if roomed { 0nat } else { 1 } <= last->0,
        roomed ==> room(*ports) && polling.session.waits() is Some,
        // EIO-C9: polling pauses once the probe answered.
        polling.socket is Some <==> probed(http),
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
        proof! { roomed = false; }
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
                // EIO-C9 and EIO-C10: the probe answered and no request is left.
                assert(requests(http).may_upgrade());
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
        let wants = polling.wants();
        proof! {
            // A POST is out after `Idle`, so `Idle` never wins two waits in a
            // row, and the manager waits too: only a request, room for the
            // inbox or the deadline can end this wait.
            assert(idled ==> !wants.send && !wants.take);
        }
        proof_decl! { let ghost at = polling.quiet(); }
        proof! { assert(last is Some ==> at < last->0); }
        let polled = http.next(ports, &wants).await;
        proof! {
            idled = polled is Idle || polled is Signal && idled;
            last = if polled is Idle || polled is Signal { Some(at) } else { None };
            roomed = polled matches Polled::Signal(Signal::Room);
        }
        match polled {
            Polled::Signal(signal) => polling.session.on_signal(signal)?,
            Polled::Got(body) => {
                let body = body?;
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
                // python-engineio sends uppercase OK.
                let answer = ByteString::try_from(answer?).unwrap_or_default();
                if !accepted_post(answer.as_str()) {
                    return Err(SessionError::Protocol("unexpected polling response"));
                }
                polling.posting = false;
                proof_decl! { let ghost before = polling.session.log().out; }
                let receipt = polling.session.posted();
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
                io::warn("failed to upgrade, continuing to poll", &error);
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
    /// How many waits in a row can still end without a request: a packet that
    /// waits for the manager, a message that the batch can take, the POST and
    /// the manager hanging up.
    spec fn quiet(self) -> nat {
        let waiting = self.unread@.len() + if self.session.waits() is Some { 1nat } else { 0 };
        let unsent = self.session.unsent().len();
        let batch = if self.posting { 0nat } else if unsent < MAX_BATCH { 2 * (MAX_BATCH - unsent) as nat + 2 } else { 2 };
        2 * waiting + batch + if self.session.is_open() { 1nat } else { 0 }
    }

    spec fn wf(self) -> bool {
        &&& self.session.wf()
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
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    use futures_util::{SinkExt, StreamExt};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, TcpStream};
    use tokio::sync::{mpsc, watch};
    use tokio_tungstenite::tungstenite::Message as Frame;

    use super::super::tests::{config, handshake, message};
    use super::super::{ClientMessage, ServerMessage};
    use super::*;
    use crate::error::TerminalError;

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
            reserved: None,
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
        let head = format!("HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n", body.len());
        socket.write_all((head + body).as_bytes()).await.unwrap();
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
        assert!(matches!(
            result,
            Err(SessionError::Failure(TerminalError::HeartbeatTimeout))
        ));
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
    async fn a_post_needs_the_answer_ok() {
        // python-engineio answers in uppercase.
        for (body, accepted) in [("ok", true), ("OK", true), ("", false), ("6", false)] {
            let (rig, session) = rig(70_000, false, &["first", "second"]).await;
            let server = async {
                drop(rig.client_tx);
                let mut socket = accept(&rig.listener, "POST").await;
                expect_post(&mut socket, "1").await;
                answer(&mut socket, body).await;
            };
            let (out, ()) = tokio::join!(session, server);
            assert_eq!(out.is_ok(), accepted, "{body:?}");
            assert!(matches!(out, Ok(()) | Err(SessionError::Protocol(_))));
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

    /// A failed probe keeps the session polling and opens no second
    /// WebSocket (EIO-C5).
    #[tokio::test]
    async fn a_session_opens_at_most_one_websocket() {
        let (rig, session) = rig(70_000, true, &[]).await;
        let probes = Arc::new(AtomicUsize::new(0));
        let (polled_tx, mut polled_rx) = mpsc::unbounded_channel();
        let server = {
            let probes = probes.clone();
            async move {
                loop {
                    let (mut socket, _) = rig.listener.accept().await.unwrap();
                    let probes = probes.clone();
                    let polled_tx = polled_tx.clone();
                    tokio::spawn(async move {
                        loop {
                            let mut head = Vec::new();
                            while !head.ends_with(b"\r\n\r\n") {
                                match socket.read_u8().await {
                                    Ok(byte) => head.push(byte),
                                    Err(_) => return,
                                }
                            }
                            let head = String::from_utf8_lossy(&head);
                            if head.contains("transport=websocket") {
                                // Refuse the WebSocket, so the probe fails.
                                probes.fetch_add(1, Ordering::SeqCst);
                                return;
                            }
                            let _ = polled_tx.send(());
                            if answer_or_hang_up(&mut socket, "6").await.is_err() {
                                return;
                            }
                        }
                    });
                }
            }
        };
        let polls = async {
            for _ in 0..20 {
                polled_rx.recv().await.unwrap();
            }
        };
        let all = async {
            tokio::select! {
                _ = session => panic!("the session ended"),
                () = server => unreachable!(),
                () = polls => {}
            }
        };
        tokio::time::timeout(Duration::from_secs(5), all)
            .await
            .expect("polling stopped");
        assert_eq!(probes.load(Ordering::SeqCst), 1);
    }

    async fn answer_or_hang_up(socket: &mut TcpStream, body: &str) -> std::io::Result<()> {
        let head = format!("HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n", body.len());
        socket.write_all((head + body).as_bytes()).await
    }

    #[tokio::test]
    async fn room_reserves_the_slot_until_delivery() {
        use super::super::session::Signal;

        let config = config("http://127.0.0.1/", 1);
        let mut http = Http::new(&config, "1").unwrap();
        let (server_tx, mut receiver) = mpsc::channel(1);
        let other = server_tx.clone();
        let (_client_tx, client_rx) = mpsc::channel(1);
        let mut ports = Ports {
            server_tx,
            reserved: None,
            client_rx,
            receipts_tx: watch::channel(0).0,
            timer: Box::pin(tokio::time::sleep(Duration::ZERO)),
        };
        let wants = Wants {
            room: true,
            take: false,
            send: false,
            until: None,
        };
        assert!(matches!(
            http.next(&mut ports, &wants).await,
            Polled::Signal(Signal::Room)
        ));
        assert!(matches!(
            other.try_reserve(),
            Err(mpsc::error::TrySendError::Full(_))
        ));
        let mut inbox = Some(ServerMessage::Text("first".into()));
        ports.deliver(&mut inbox);
        assert!(inbox.is_none());
        assert_eq!(
            receiver.try_recv().unwrap(),
            ServerMessage::Text("first".into())
        );
        // Cancel after Tokio hands the free slot to the waiting task but
        // before the task polls the reservation again.
        let held = other.try_reserve().unwrap();
        {
            let mut waiting = std::pin::pin!(http.next(&mut ports, &wants));
            assert!(futures_util::poll!(&mut waiting).is_pending());
            drop(held);
            assert!(matches!(
                other.try_reserve(),
                Err(mpsc::error::TrySendError::Full(_))
            ));
        }
        assert!(ports.reserved.is_none());
        assert!(other.try_reserve().is_ok());

        drop(receiver);
        assert!(matches!(
            http.next(&mut ports, &wants).await,
            Polled::Signal(Signal::Room)
        ));
        assert!(ports.reserved.is_none());
        inbox = Some(ServerMessage::Text("last".into()));
        ports.deliver(&mut inbox);
        assert!(inbox.is_none());
    }

    /// The answer to a POST waits behind a few rounds of room at most, though
    /// room is ready every time. With a fixed order it would wait until Tokio
    /// stops the task for its budget.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_answer_passes_room_that_is_always_ready() {
        use std::sync::Arc;
        use std::sync::atomic::AtomicBool;

        use super::super::session::Signal;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/", listener.local_addr().unwrap());
        let mut http = Http::new(&config(&url, 4), "1").unwrap();
        // Return the permit after each wait so room stays ready.
        let (server_tx, _server_rx) = mpsc::channel(1);
        let (_client_tx, client_rx) = mpsc::channel(1);
        let mut ports = Ports {
            server_tx,
            reserved: None,
            client_rx,
            receipts_tx: watch::channel(0).0,
            timer: Box::pin(tokio::time::sleep(Duration::ZERO)),
        };
        let answered = Arc::new(AtomicBool::new(false));
        let server = tokio::spawn({
            let answered = answered.clone();
            async move {
                let mut post = accept(&listener, "POST").await;
                expect_post(&mut post, "4x").await;
                answer(&mut post, "ok").await;
                answered.store(true, Ordering::Release);
                post
            }
        });
        http.post("4x".into());
        let wants = Wants {
            room: true,
            take: false,
            send: false,
            until: None,
        };
        let (mut counting, mut rooms) = (false, 0);
        let waits = async {
            loop {
                if !counting && answered.load(Ordering::Acquire) {
                    // Let the answer reach the request before counting.
                    tokio::time::sleep(Duration::from_millis(50)).await;
                    counting = true;
                }
                match http.next(&mut ports, &wants).await {
                    Polled::Signal(Signal::Room) => {
                        drop(ports.reserved.take().unwrap());
                        rooms += usize::from(counting);
                    }
                    Polled::Posted(answer) => break assert_eq!(&answer.unwrap()[..], b"ok"),
                    _ => panic!("only room and the POST are ready"),
                }
            }
        };
        let passed = tokio::time::timeout(Duration::from_secs(5), waits).await;
        assert!(passed.is_ok(), "the answer never passed the room");
        assert!(
            rooms < 64,
            "the answer waited behind {rooms} rounds of room"
        );
        drop(server.await.unwrap());
    }
}
