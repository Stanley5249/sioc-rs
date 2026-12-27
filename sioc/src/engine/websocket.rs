//! The WebSocket transport, like engine.io-client's `WS`.

use std::collections::VecDeque;

use bytestring::ByteString;
use futures_util::future::BoxFuture;
use tokio::net::TcpStream;
use tokio_tungstenite::MaybeTlsStream;
use tokio_tungstenite::tungstenite::{self, Message as Frame, Utf8Bytes};
use url::Url;
#[cfg(verus_only)]
use {crate::spec::engine::*, vstd::prelude::*};

use super::io::{self, Ports, Socket, Streamed};
use super::packet::{Handshake, MAX_BATCH, Packet};
use super::session::{Out, Session};
use super::{Config, Transport};
use crate::error::{SessionError, TerminalError};

/// A batch goes out at the latest once it has as many bytes, or [`MAX_BATCH`]
/// frames.
#[cfg_attr(verus_only, verus_verify)]
const FULL: usize = 64 * 1024;

/// An open WebSocket connection.
pub type WebSocketStream = tokio_tungstenite::WebSocketStream<MaybeTlsStream<TcpStream>>;

/// Opens the WebSocket connections of a client.
pub(crate) struct Connector(
    pub Box<dyn Fn(Url) -> BoxFuture<'static, tungstenite::Result<WebSocketStream>> + Send + Sync>,
);

/// Connects with the TLS settings of the default `reqwest::Client`, so both
/// transports trust the same servers, and disables Nagle's algorithm like
/// `ws`.
pub(crate) async fn connect(url: Url) -> tungstenite::Result<WebSocketStream> {
    #[cfg(feature = "rustls-tls")]
    let connecting =
        tokio_tungstenite::connect_async_tls_with_config(url, None, true, Some(rustls()?));
    #[cfg(not(feature = "rustls-tls"))]
    let connecting = tokio_tungstenite::connect_async_with_config(url, None, true);
    Ok(connecting.await?.0)
}

/// Share the platform verifier and TLS configuration across connections.
#[cfg(feature = "rustls-tls")]
fn rustls() -> tungstenite::Result<tokio_tungstenite::Connector> {
    use std::sync::{Arc, LazyLock};

    use rustls::ClientConfig;
    use rustls::crypto::{CryptoProvider, aws_lc_rs};
    use rustls_platform_verifier::BuilderVerifierExt;
    use tungstenite::error::TlsError;

    static CONFIG: LazyLock<Result<Arc<ClientConfig>, rustls::Error>> = LazyLock::new(|| {
        let provider = CryptoProvider::get_default().cloned();
        let provider = provider.unwrap_or_else(|| Arc::new(aws_lc_rs::default_provider()));
        let config = ClientConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()?
            .with_platform_verifier()?
            .with_no_client_auth();
        Ok(Arc::new(config))
    });
    let config = CONFIG.clone().map_err(TlsError::from)?;
    Ok(tokio_tungstenite::Connector::Rustls(config))
}

/// Opens a session over WebSocket from the start.
#[cfg_attr(verus_only, verus_spec(out => ensures out is Ok ==> flushed(out->Ok_0.0)))]
pub(super) async fn handshake(config: &Config) -> Result<(Socket, Handshake), SessionError> {
    let url = config.url(Transport::WebSocket, None)?;
    let mut socket = io::open(&config.connector, url).await?;
    match first(&mut socket).await? {
        Packet::Open(handshake) => Ok((socket, handshake)),
        _ => Err(SessionError::Protocol("expected an Open packet")),
    }
}

/// Opens a WebSocket for the polling session `sid` and checks that the server
/// answers a ping probe on it.
#[cfg_attr(verus_only, verus_spec(out => ensures out is Ok ==> flushed(out->Ok_0)))]
pub(super) async fn probe(config: &Config, sid: &str) -> Result<Socket, SessionError> {
    let url = config.url(Transport::WebSocket, Some(sid))?;
    let mut socket = io::open(&config.connector, url).await?;
    let ping = Packet::Ping(ByteString::from_static("probe"));
    feed(&mut socket, Out::Packet(ping))?;
    match first(&mut socket).await? {
        Packet::Pong(data) if data.as_str() == "probe" => Ok(socket),
        _ => Err(SessionError::Protocol("expected a probe Pong")),
    }
}

/// The first packet of the server.
#[cfg_attr(verus_only, verifier::exec_allows_no_decreases_clause, verus_spec(out => ensures
    out is Ok ==> flushed(*final(socket)),
))]
async fn first(socket: &mut Socket) -> Result<Packet, SessionError> {
    loop {
        if let Read::Packet(packet) = read(socket.ask().await)? {
            return Ok(packet);
        }
    }
}

/// Runs the session until the server ends it. When the manager hangs up, sends
/// Close and a close frame, then reads until the server answers, like `ws`,
/// because dropping a socket with unread frames resets it and loses what was
/// just sent. [`Engine::close`] bounds that wait. Any other end sends or
/// answers a close frame only if the socket takes it at once.
///
/// [`Engine::close`]: super::Engine::close
#[cfg_attr(verus_only, verus_spec(requires
    session.wf(), !session.closed(), linked(session, ports), flushed(socket),
))]
pub(super) async fn run(
    socket: Socket,
    mut session: Session,
    mut ports: Ports,
) -> Result<(), SessionError> {
    let out = exchange(socket, &mut session, &mut ports).await;
    proof_decl! {
        let ghost open = session.is_open();
        let ghost read = session.log().read;
    }
    session.finish(VecDeque::new(), &mut ports).await;
    proof! {
        assert(read + Seq::<Packet>::empty() =~= read);
        assert(open ==> gone(ports.server_tx) || sent(ports.server_tx) == given(read));
    }
    out
}

/// Sends and reads until the connection ends.
#[cfg_attr(verus_only, verifier::exec_allows_no_decreases_clause, verus_spec(
    requires
        old(session).wf(), !old(session).closed(), linked(*old(session), *old(ports)), flushed(socket),
    ensures
        final(session).wf(), linked(*final(session), *final(ports)),
))]
async fn exchange(
    mut socket: Socket,
    session: &mut Session,
    ports: &mut Ports,
) -> Result<(), SessionError> {
    // The frames since the last flush. Never waits to fill a batch.
    let mut batch = 0_usize;
    let mut pings = Pings {
        first: None,
        last: None,
    };
    proof_decl! {
        let ghost start = (fed(socket), session.log().out, frames(socket), session.log().read, reported(ports.receipts_tx));
        let ghost mut said = Seq::<Out>::empty();
        let ghost mut heard = Seq::<Frame>::empty();
        let ghost mut packets = Seq::<Packet>::empty();
        let ghost mut receipts = Seq::<u64>::empty();
    }
    #[cfg_attr(verus_only, verus_spec(invariant
        session.wf(),
        linked(*session, *ports),
        // The server gets what the session says.
        session.log().out =~= start.1 + said,
        fed(socket) =~= start.0 + framed(said),
        pings.sent_in(said),
        batch == 0 ==> flushed(socket),
        // The session and the manager get what the server says.
        frames(socket) =~= start.2 + heard,
        session.log().read =~= start.3 + packets,
        reported(ports.receipts_tx) =~= start.4 + receipts,
        tell(heard, packets, receipts),
    ))]
    loop {
        session.deliver(ports);
        #[cfg_attr(verus_only, verus_spec(
            invariant session.wf(),
            linked(*session, *ports),
            session.log().out =~= start.1 + said,
            fed(socket) =~= start.0 + framed(said),
            pings.sent_in(said),
            batch == 0 ==> flushed(socket),
            frames(socket) =~= start.2 + heard,
            session.log().read =~= start.3 + packets,
            decreases session.left(),
        ))]
        while session.has_out() && socket.is_ready()? {
            if let Some(out) = session.next() {
                proof! {
                    assert(said.push(out).drop_last() =~= said);
                    said = said.push(out);
                }
                batch = batch.saturating_add(cost(&out));
                let ping = match &out {
                    Out::Receipt(id) => Some(*id),
                    Out::Packet(_) => None,
                };
                feed(&mut socket, out)?;
                if let Some(id) = ping {
                    pings.sent(id);
                }
            }
        }
        let send = session.has_out();
        let wants = session.wants(!send && batch < FULL && session.has_room(1), send);
        proof! {
            // Whatever there is to say wakes the loop, and so does the manager.
            assert(session.says() ==> wants.send);
            assert(session.is_open() ==> wants.send || wants.take || batch > 0);
            assert(wants.until is Some || session.closed());
            // The rest waits in the bounded queue (A9).
            assert(wants.take ==> batch < FULL);
        }
        match socket.next(ports, &wants, batch > 0).await {
            Streamed::Signal(signal) => session.on_signal(signal)?,
            Streamed::Ready(ready) => {
                ready?;
                if !send {
                    batch = 0;
                }
            }
            Streamed::Frame(frame) => match read(frame)? {
                Read::Packet(packet) => session.on_packet(packet)?,
                Read::Receipt(Some(receipt)) => {
                    if pings.answer(receipt) {
                        proof! { assert(said.contains(Out::Receipt(receipt))); }
                        ports.report(receipt);
                    }
                }
                Read::Receipt(None) => {}
            },
        }
        proof! {
            // At most one frame came, with at most one packet or receipt.
            let all = (
                frames(socket).skip(start.2.len() as int),
                session.log().read.skip(start.3.len() as int),
                reported(ports.receipts_tx).skip(start.4.len() as int),
            );
            assert(all.0.len() > heard.len() ==> all.0.drop_last() =~= heard);
            assert(all.1.len() > packets.len() ==> all.1.drop_last() =~= packets);
            assert(all.2.len() > receipts.len() ==> all.2.drop_last() =~= receipts);
            assert(all.0.len() == heard.len() ==> all.0 =~= heard);
            assert(all.1.len() == packets.len() ==> all.1 =~= packets);
            assert(all.2.len() == receipts.len() ==> all.2 =~= receipts);
            heard = all.0;
            packets = all.1;
            receipts = all.2;
        }
    }
}

/// Keep the oldest pending Ping for progress and the newest for peers that
/// coalesce Pongs. Receipt IDs increase, and acknowledging one also covers all
/// earlier IDs.
#[cfg_attr(verus_only, verus_verify)]
struct Pings {
    first: Option<u64>,
    last: Option<u64>,
}

#[cfg(verus_only)]
verus! {
impl Pings {
    spec fn sent_in(self, sent: Seq<Out>) -> bool {
        &&& match self.first { None => true, Some(id) => sent.contains(Out::Receipt(id)) }
        &&& match self.last { None => true, Some(id) => sent.contains(Out::Receipt(id)) }
    }
}
}

#[cfg_attr(verus_only, verus_verify)]
impl Pings {
    #[cfg_attr(verus_only, verus_spec(ensures
        final(self).first == (if old(self).first is None { Some(id) } else { old(self).first }),
        final(self).last == Some(id),
    ))]
    fn sent(&mut self, id: u64) {
        if self.first.is_none() {
            self.first = Some(id);
        }
        self.last = Some(id);
    }

    #[cfg_attr(verus_only, verus_spec(accepted => ensures
        accepted == (old(self).last == Some(id) || old(self).first == Some(id)),
        final(self).last == (if old(self).last == Some(id) { None } else { old(self).last }),
        final(self).first == (if old(self).last == Some(id) { None } else if old(self).first == Some(id) { old(self).last } else { old(self).first }),
    ))]
    fn answer(&mut self, id: u64) -> bool {
        if self.last == Some(id) {
            self.first = None;
            self.last = None;
            true
        } else if self.first == Some(id) {
            self.first = self.last;
            true
        } else {
            false
        }
    }
}

/// How much of a batch it fills. A pong ends one, because the heartbeat never
/// waits.
#[cfg_attr(verus_only, verus_spec(cost => ensures cost > 0))]
fn cost(out: &Out) -> usize {
    let bytes = match out {
        Out::Packet(Packet::Pong(_)) => FULL,
        Out::Packet(packet) => packet.describe().1,
        Out::Receipt(_) => 0,
    };
    bytes.saturating_add(FULL / MAX_BATCH)
}

/// What a frame from the server says.
#[cfg_attr(verus_only, verus_verify)]
enum Read {
    Packet(Packet),
    /// The server has processed every message up to the one with this receipt.
    /// Without one, the frame only concerns WebSocket itself.
    Receipt(Option<u64>),
}

#[cfg_attr(verus_only, verus_spec(out => ensures match out {
    Err(_) => true,
    Ok(read) => frame is Some && frame->0 is Ok && match (frame->0->Ok_0, read) {
        (Frame::Text(text), Read::Packet(packet)) => packet.is_read(utf8(text)),
        (Frame::Binary(bytes), Read::Packet(packet)) => packet == Packet::Binary(bytes),
        (Frame::Pong(data), Read::Receipt(receipt)) => receipt == receipt_of(data),
        (Frame::Ping(_) | Frame::Frame(_), Read::Receipt(None)) => true,
        _ => false,
    },
}))]
fn read(frame: Option<tungstenite::Result<Frame>>) -> Result<Read, SessionError> {
    let Some(frame) = frame else {
        return Err(TerminalError::PeerClosed.into());
    };
    let packet = match frame? {
        Frame::Text(text) => Packet::decode(&io::text(text))?,
        Frame::Binary(bytes) => Packet::Binary(bytes),
        Frame::Close(_) => return Err(TerminalError::PeerClosed.into()),
        Frame::Pong(data) => return Ok(Read::Receipt(io::pong(data))),
        Frame::Ping(_) | Frame::Frame(_) => return Ok(Read::Receipt(None)),
    };
    io::trace("received packet", &packet);
    Ok(Read::Packet(packet))
}

/// Sends a packet or asks for a receipt. A close frame follows Close.
#[cfg_attr(verus_only, verus_spec(out =>
    requires is_said(what),
    ensures out is Ok ==> fed(*final(socket)) == fed(*old(socket)) + frame(what),
        frames(*final(socket)) == frames(*old(socket)),
))]
fn feed(socket: &mut Socket, what: Out) -> Result<(), SessionError> {
    if let Out::Packet(packet) = &what {
        io::trace("sent packet", packet);
    }
    let last = matches!(what, Out::Packet(Packet::Close));
    let frame = match what {
        Out::Receipt(receipt) => io::ping(receipt),
        Out::Packet(Packet::Binary(bytes)) => Frame::Binary(bytes),
        Out::Packet(packet) => {
            let mut text = String::new();
            packet.write(&mut text);
            Frame::Text(Utf8Bytes::from(text))
        }
    };
    socket.feed(frame)?;
    if last {
        socket.feed(Frame::Close(None))?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::Pings;

    #[test]
    fn receipts_match_only_outstanding_pings() {
        let mut pings = Pings {
            first: None,
            last: None,
        };
        for id in [4, 7, 11] {
            pings.sent(id);
        }
        assert!(!pings.answer(6));
        assert!(pings.answer(4));
        assert!(!pings.answer(4));
        pings.sent(12);
        assert!(pings.answer(12));
        assert!(!pings.answer(11));
        assert!(!pings.answer(12));
    }
}
