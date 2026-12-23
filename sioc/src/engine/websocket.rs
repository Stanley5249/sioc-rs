//! The WebSocket transport, like engine.io-client's `WS`.

use std::collections::VecDeque;

use bytestring::ByteString;
use futures_util::future::{BoxFuture, Either};
use tokio::net::TcpStream;
use tokio::sync::watch;
use tokio_tungstenite::MaybeTlsStream;
use tokio_tungstenite::tungstenite::{self, Message as Frame, Utf8Bytes};
use tokio_util::sync::CancellationToken;
use url::Url;
#[cfg(verus_only)]
use {super::packet::all_sent, crate::spec::engine::*, vstd::prelude::*};

use super::io::{self, Outgoing, Queue, Sink, Source};
use super::packet::{Handshake, MAX_BATCH, Packet};
use super::{Config, Reader, Transport, Writer};
use crate::error::SessionError;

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

#[cfg(verus_only)]
verus! {

/// The manager got every packet and receipt read since `old`.
spec fn all_handled(
    source: Source,
    old: Source,
    reader: Reader,
    before: Reader,
    tx: watch::Sender<u64>,
    had: watch::Sender<u64>,
) -> bool {
    exists|packets: Seq<Packet>, receipts: Seq<u64>| {
        &&& #[trigger] told(source, old, packets, receipts)
        &&& reader.handled(before, packets)
        &&& reported(tx) == reported(had) + receipts
    }
}

/// The server got all that the engine took since `before`, and then `last`.
spec fn all_fed(sink: Sink, old: Sink, queue: Queue, before: Queue, last: Seq<Packet>) -> bool {
    &&& extends(fed(sink), fed(old))
    &&& extends(taken(queue), taken(before))
    &&& since(fed(sink), fed(old)) == framed(wire(since(taken(queue), taken(before))) + outs(last))
}

/// What the message still has to send.
spec fn due(next: Option<Outgoing>) -> Seq<Out> {
    match next {
        Some(outgoing) => outs(packets(outgoing)) + asked(receipt(outgoing)),
        None => Seq::empty(),
    }
}

} // verus!

/// Opens a session over WebSocket from the start.
#[cfg_attr(verus_only, verus_verify)]
pub(super) async fn handshake(config: &Config) -> Result<(Sink, Source, Handshake), SessionError> {
    let url = config.url(Transport::WebSocket, None)?;
    let (sink, mut source) = io::open(&config.connector, url).await?;
    match recv(&mut source).await? {
        Read::Packet(Packet::Open(handshake)) => Ok((sink, source, handshake)),
        _ => Err(SessionError::Protocol("expected an Open packet")),
    }
}

/// Opens a WebSocket for the polling session `sid` and checks that the server
/// answers a ping probe on it.
#[cfg_attr(verus_only, verus_verify)]
pub(super) async fn probe(config: &Config, sid: &str) -> Result<(Sink, Source), SessionError> {
    let url = config.url(Transport::WebSocket, Some(sid))?;
    let (mut sink, mut source) = io::open(&config.connector, url).await?;
    feed(&mut sink, Packet::Ping(ByteString::from_static("probe"))).await?;
    sink.flush().await?;
    match recv(&mut source).await? {
        Read::Packet(Packet::Pong(data)) if data.as_str() == "probe" => Ok((sink, source)),
        _ => Err(SessionError::Protocol("expected a probe Pong")),
    }
}

/// Runs the session until either direction ends. After a polling upgrade,
/// sends Upgrade first. When the manager hangs up, sends Close and a close
/// frame, then reads until the server answers, like `ws`, because dropping a
/// socket with unread frames resets it and loses what was just sent.
/// [`Engine::close`] bounds that wait. Any other end sends or answers a close
/// frame only if the socket takes it at once.
///
/// [`Engine::close`]: super::Engine::close
#[cfg_attr(verus_only, verifier::exec_allows_no_decreases_clause, verus_verify)]
pub(super) async fn run(
    mut sink: Sink,
    mut source: Source,
    upgraded: bool,
    mut reader: Reader,
    writer: Writer,
) -> Result<(), SessionError> {
    let Writer {
        mut queue,
        mut receipts_tx,
    } = writer;
    if upgraded {
        feed(&mut sink, Packet::Upgrade).await?;
        io::before(reader.heartbeat.deadline, sink.flush()).await??;
    }
    let read = read(&mut source, &mut reader, &mut receipts_tx);
    let write = write(&mut sink, &mut queue);
    let awaiting_answer = match io::race(Box::pin(read), Box::pin(write)).await {
        Either::Left((out, _)) | Either::Right((out, _)) => out,
    };
    if let Ok(true) = awaiting_answer {
        while !matches!(
            source.next().await,
            None | Some(Err(_) | Ok(Frame::Close(_)))
        ) {}
    } else {
        sink.close_now();
    }
    awaiting_answer?;
    Ok(())
}

/// What a frame from the server says.
#[cfg_attr(verus_only, verus_verify)]
enum Read {
    Packet(Packet),
    /// The server has processed every message up to the one with this receipt.
    Receipt(u64),
    /// A close frame, or the end of the stream.
    End,
}

/// Reads until a frame says something. Cancel safe.
#[cfg_attr(verus_only, verifier::exec_allows_no_decreases_clause, verus_spec(out => ensures
    forall|start: Source, packets: Seq<Packet>, receipts: Seq<u64>| #[trigger]
        told(*old(source), start, packets, receipts) ==> match out {
            Ok(Read::Packet(packet)) => told(*final(source), start, packets.push(packet), receipts),
            Ok(Read::Receipt(receipt)) => told(*final(source), start, packets, receipts.push(receipt)),
            Ok(Read::End) => told(*final(source), start, packets, receipts),
            Err(_) => true,
        },
))]
async fn recv(source: &mut Source) -> Result<Read, SessionError> {
    #[cfg_attr(verus_only, verus_spec(
        invariant_except_break
            forall|start: Source, packets: Seq<Packet>, receipts: Seq<u64>| #[trigger]
                told(*old(source), start, packets, receipts) ==> told(*source, start, packets, receipts),
        ensures
            forall|start: Source, packets: Seq<Packet>, receipts: Seq<u64>| #[trigger]
                told(*old(source), start, packets, receipts) ==> told(*source, start, packets, receipts),
    ))]
    loop {
        proof_decl! { let ghost before = *source; }
        let Some(frame) = source.next().await else {
            proof! { assert(frames(*source) == frames(before)); }
            break;
        };
        let frame = frame?;
        proof! { read_more(*source, before, frame); }
        match frame {
            Frame::Text(text) => {
                let packet = Packet::decode(&io::text(text))?;
                io::trace("received packet", &packet);
                return Ok(Read::Packet(packet));
            }
            Frame::Binary(bytes) => {
                let packet = Packet::Binary(bytes);
                io::trace("received packet", &packet);
                return Ok(Read::Packet(packet));
            }
            Frame::Close(_) => break,
            Frame::Pong(data) => {
                if let Some(receipt) = io::pong(data) {
                    return Ok(Read::Receipt(receipt));
                }
            }
            Frame::Ping(_) | Frame::Frame(_) => {}
        }
    }
    Ok(Read::End)
}

/// Hands over every packet and receipt it reads until Close or the end of the
/// stream.
#[cfg_attr(verus_only, verifier::exec_allows_no_decreases_clause, verus_spec(out => ensures
    out is Ok ==> !out->Ok_0 && all_handled(*final(source), *old(source), *final(reader), *old(reader), *final(tx), *old(tx)),
))]
async fn read(
    source: &mut Source,
    reader: &mut Reader,
    tx: &mut watch::Sender<u64>,
) -> Result<bool, SessionError> {
    proof_decl! {
        let ghost mut packets = Seq::<Packet>::empty();
        let ghost mut receipts = Seq::<u64>::empty();
    }
    proof! {
        reader.handled_none();
        told_none(*source);
        assert(reported(*tx) + receipts =~= reported(*tx));
    }
    #[cfg_attr(verus_only, verus_spec(
        invariant
            told(*source, *old(source), packets, receipts),
            reader.handled(*old(reader), packets),
            reported(*tx) == reported(*old(tx)) + receipts,
        ensures
            all_handled(*source, *old(source), *reader, *old(reader), *tx, *old(tx)),
    ))]
    loop {
        match io::before(reader.heartbeat.deadline, recv(source)).await?? {
            Read::Packet(packet) => {
                proof_decl! { let ghost before = *reader; }
                let open = reader.on_packet(packet).await?;
                proof! {
                    reader.handled_more(before, *old(reader), packets, packet);
                    packets = packets.push(packet);
                }
                if !open {
                    break;
                }
            }
            Read::Receipt(receipt) => {
                io::report(tx, receipt);
                proof! {
                    receipts = receipts.push(receipt);
                    assert(reported(*tx) =~= reported(*old(tx)) + receipts);
                }
            }
            Read::End => break,
        }
    }
    Ok(false)
}

/// Returns `false` once the connection is closed, which ends the session like
/// the end of the stream.
#[cfg_attr(verus_only, verus_spec(out => ensures out == Ok::<_, SessionError>(true) ==> result is Ok))]
pub(super) fn opened(result: tungstenite::Result<()>) -> Result<bool, SessionError> {
    match result {
        Ok(()) => Ok(true),
        Err(error) if io::is_closed(&error) => Ok(false),
        Err(error) => Err(error.into()),
    }
}

#[cfg_attr(verus_only, verus_spec(out =>
    requires packet.is_sent(),
    ensures out == Ok::<_, SessionError>(true) ==> fed(*final(sink)) == fed(*old(sink)).push(frame(Out::Packet(packet))),
))]
async fn feed(sink: &mut Sink, packet: Packet) -> Result<bool, SessionError> {
    io::trace("sent packet", &packet);
    let frame = match packet {
        Packet::Binary(bytes) => Frame::Binary(bytes),
        packet => {
            let mut text = String::new();
            packet.write(&mut text);
            Frame::Text(Utf8Bytes::from(text))
        }
    };
    opened(sink.feed(frame).await)
}

/// Sends all that it takes, and Close once the manager hangs up. Returns
/// whether the server still owes an answer to the close frame.
#[cfg_attr(verus_only, verifier::exec_allows_no_decreases_clause, verus_spec(out => ensures
    out == Ok::<_, SessionError>(true) ==> all_fed(*final(sink), *old(sink), *final(queue), *old(queue), seq![Packet::Close]),
))]
async fn write(sink: &mut Sink, queue: &mut Queue) -> Result<bool, SessionError> {
    let never = CancellationToken::new();
    let mut packets = VecDeque::new();
    proof_decl! {
        let ghost start = (fed(*sink), taken(*queue));
        let ghost mut had = start.1;
        let ghost mut out = Seq::<Out>::empty();
    }
    proof! {
        assert(start.0.take(start.0.len() as int) =~= start.0);
        assert(start.1.take(start.1.len() as int) =~= start.1);
        assert(since(start.0, start.0) =~= framed(out));
        assert(since(start.1, start.1) =~= seq![]);
    }
    #[cfg_attr(verus_only, verus_spec(
        invariant
            start == (fed(*old(sink)), taken(*old(queue))),
            had == taken(*queue),
            packets@.len() == 0,
            extends(fed(*sink), start.0),
            extends(taken(*queue), start.1),
            since(fed(*sink), start.0) == framed(out),
            out == wire(since(taken(*queue), start.1)),
        ensures
            extends(fed(*sink), start.0),
            extends(taken(*queue), start.1),
            since(fed(*sink), start.0) == framed(out),
            out == wire(since(taken(*queue), start.1)),
    ))]
    while let Some(outgoing) = queue.next(&never).await {
        // Never wait to fill a batch. Flush after a pong or a large message,
        // keeping each header and its attachments together.
        let (mut next, mut bytes, mut count) = (Some(outgoing), 0_usize, 0);
        proof! {
            pushed(had, start.1, outgoing);
            wire_grows(since(had, start.1), outgoing);
            assert(out + due(Some(outgoing)) =~= wire(since(taken(*queue), start.1)));
        }
        #[cfg_attr(verus_only, verus_spec(
            invariant
                packets@.len() == 0,
                next is Some ==> count < MAX_BATCH,
                extends(fed(*sink), start.0),
                extends(taken(*queue), start.1),
                since(fed(*sink), start.0) == framed(out),
                out + due(next) == wire(since(taken(*queue), start.1)),
            ensures
                next is None,
            decreases MAX_BATCH - count,
        ))]
        while let Some(outgoing) = next {
            let pong = matches!(outgoing, Outgoing::Pong(_));
            let receipt = outgoing.append_to(&mut packets);
            proof_decl! { let ghost mut left = packets@; }
            #[cfg_attr(verus_only, verus_spec(
                invariant
                    left == packets@,
                    all_sent(left),
                    extends(fed(*sink), start.0),
                    since(fed(*sink), start.0) == framed(out),
                    out + outs(left) + asked(receipt) == wire(since(taken(*queue), start.1)),
                ensures
                    packets@.len() == 0,
                decreases packets@.len(),
            ))]
            while let Some(packet) = packets.pop_front() {
                bytes = bytes.saturating_add(packet.describe().1);
                proof! {
                    let next = Out::Packet(packet);
                    pushed(fed(*sink), start.0, frame(next));
                    assert(framed(out.push(next)) =~= framed(out).push(frame(next)));
                    assert(out + outs(left) =~= out.push(next) + outs(packets@));
                    out = out.push(next);
                    left = packets@;
                }
                if !feed(sink, packet).await? {
                    return Ok(false);
                }
            }
            if let Some(receipt) = receipt {
                proof! {
                    let next = Out::Receipt(receipt);
                    pushed(fed(*sink), start.0, frame(next));
                    assert(framed(out.push(next)) =~= framed(out).push(frame(next)));
                    assert(out + outs(left) + asked(Some(receipt)) =~= out.push(next));
                    out = out.push(next);
                }
                if !opened(sink.feed(io::ping(receipt)).await)? {
                    return Ok(false);
                }
            }
            proof! { assert(out =~= wire(since(taken(*queue), start.1))); }
            count += 1;
            proof_decl! { let ghost before = taken(*queue); }
            next = match pong || bytes >= 64 * 1024 || count == MAX_BATCH {
                true => None,
                false => queue.try_next(&never),
            };
            proof! {
                if next is Some {
                    let outgoing = next->0;
                    pushed(before, start.1, outgoing);
                    wire_grows(since(before, start.1), outgoing);
                }
                assert(out + due(next) =~= wire(since(taken(*queue), start.1)));
            }
        }
        proof! {
            had = taken(*queue);
            assert(out + due(None) =~= out);
        }
        if !opened(sink.flush().await)? {
            return Ok(false);
        }
    }
    proof! {
        let last = Out::Packet(Packet::Close);
        pushed(fed(*sink), start.0, frame(last));
        assert(framed(out + outs(seq![Packet::Close])) =~= framed(out).push(frame(last)));
    }
    Ok(feed(sink, Packet::Close).await? && opened(sink.close().await)?)
}
