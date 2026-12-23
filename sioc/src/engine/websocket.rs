//! The WebSocket transport, like engine.io-client's `WS`.

use std::collections::VecDeque;

use bytestring::ByteString;
use futures_util::future::BoxFuture;
use tokio::net::TcpStream;
use tokio_tungstenite::{MaybeTlsStream, tungstenite};
use tokio_util::sync::CancellationToken;
use url::Url;
#[cfg(verus_only)]
use {crate::spec::engine::*, vstd::prelude::*};

use super::io::{self, Outgoing, Queue, Sink, Source};
use super::packet::{Handshake, MAX_BATCH, Packet};
use super::{Config, Reader, Writer};
use crate::error::SessionError;

/// An open WebSocket connection.
pub type WebSocketStream = tokio_tungstenite::WebSocketStream<MaybeTlsStream<TcpStream>>;

/// Opens the WebSocket connections of a client.
pub(crate) type Connector =
    Box<dyn Fn(Url) -> BoxFuture<'static, tungstenite::Result<WebSocketStream>> + Send + Sync>;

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

    static CONFIG: LazyLock<Result<Arc<ClientConfig>, rustls::Error>> = LazyLock::new(|| {
        let provider = CryptoProvider::get_default()
            .cloned()
            .unwrap_or_else(|| Arc::new(aws_lc_rs::default_provider()));
        let config = ClientConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()?
            .with_platform_verifier()?
            .with_no_client_auth();
        Ok(Arc::new(config))
    });
    match &*CONFIG {
        Ok(config) => Ok(tokio_tungstenite::Connector::Rustls(config.clone())),
        Err(error) => Err(tungstenite::Error::Tls(error.clone().into())),
    }
}

#[cfg(verus_only)]
verus! {

/// The manager got every packet read since `old`.
spec fn all_handled(source: Source, old: Source, reader: Reader, before: Reader) -> bool {
    &&& extends(received(source), received(old))
    &&& reader.handled(before, since(received(source), received(old)))
}

/// The server got all that the engine took since `before`, and then `last`.
spec fn all_fed(sink: Sink, old: Sink, queue: Queue, before: Queue, last: Seq<Packet>) -> bool {
    &&& extends(fed(sink), fed(old))
    &&& extends(taken(queue), taken(before))
    &&& since(fed(sink), fed(old)) == wire(since(taken(queue), taken(before))) + outs(last)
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
#[cfg_attr(verus_only, verus_spec(out => ensures
    match out {
        Ok((_, source, handshake)) => received(source).last() == Packet::Open(handshake),
        _ => true,
    },
))]
pub(super) async fn handshake(config: &Config) -> Result<(Sink, Source, Handshake), SessionError> {
    let (sink, mut source) = io::open(config, None).await?;
    match source.recv().await? {
        Some(Packet::Open(handshake)) => Ok((sink, source, handshake)),
        _ => Err(SessionError::Protocol("expected an Open packet")),
    }
}

/// Opens a WebSocket for the polling session `sid` and checks that the server
/// answers a ping probe on it.
#[cfg_attr(verus_only, verus_verify)]
pub(super) async fn probe(config: &Config, sid: &str) -> Result<(Sink, Source), SessionError> {
    let (mut sink, mut source) = io::open(config, Some(sid)).await?;
    sink.feed(Packet::Ping(ByteString::from_static("probe")))
        .await?;
    sink.flush().await?;
    match source.recv().await? {
        Some(Packet::Pong(data)) if data.as_str() == "probe" => Ok((sink, source)),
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
#[cfg_attr(verus_only, verus_verify)]
pub(super) async fn run(
    mut sink: Sink,
    mut source: Source,
    upgraded: bool,
    mut reader: Reader,
    mut writer: Writer,
) -> Result<(), SessionError> {
    if upgraded {
        sink.feed(Packet::Upgrade).await?;
        io::before(reader.heartbeat.deadline, sink.flush()).await??;
    }
    source.report_to(writer.receipts_tx.clone());
    let read = read(&mut source, &mut reader);
    let write = write(&mut sink, &mut writer.queue);
    let awaiting_answer = io::first(read, write).await;
    if let Ok(true) = awaiting_answer {
        source.drain().await;
    } else {
        sink.close_now();
    }
    awaiting_answer?;
    Ok(())
}

/// Hands over every packet it reads until Close or the end of the stream.
#[cfg_attr(verus_only, verifier::exec_allows_no_decreases_clause, verus_spec(out => ensures
    out is Ok ==> !out->Ok_0 && all_handled(*final(source), *old(source), *final(reader), *old(reader)),
))]
async fn read(source: &mut Source, reader: &mut Reader) -> Result<bool, SessionError> {
    proof_decl! { let ghost mut had = received(*source); }
    proof! {
        assert(had.take(had.len() as int) =~= had);
        reader.handled_none();
        assert(since(had, had) =~= seq![]);
    }
    #[cfg_attr(verus_only, verus_spec(
        invariant
            had == received(*source),
            extends(had, received(*old(source))),
            reader.handled(*old(reader), since(had, received(*old(source)))),
        ensures
            all_handled(*source, *old(source), *reader, *old(reader)),
    ))]
    while let Some(packet) = io::before(reader.heartbeat.deadline, source.recv()).await?? {
        proof_decl! { let ghost before = *reader; }
        let open = reader.on_packet(packet).await?;
        proof! {
            pushed(had, received(*old(source)), packet);
            reader.handled_more(before, *old(reader), since(had, received(*old(source))), packet);
            had = had.push(packet);
        }
        if !open {
            break;
        }
    }
    Ok(false)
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
    }
    proof! {
        assert(start.0.take(start.0.len() as int) =~= start.0);
        assert(start.1.take(start.1.len() as int) =~= start.1);
        assert(since(start.0, start.0) =~= seq![]);
        assert(since(start.1, start.1) =~= seq![]);
    }
    #[cfg_attr(verus_only, verus_spec(
        invariant
            start == (fed(*old(sink)), taken(*old(queue))),
            had == taken(*queue),
            packets@.len() == 0,
            extends(fed(*sink), start.0),
            extends(taken(*queue), start.1),
            since(fed(*sink), start.0) == wire(since(taken(*queue), start.1)),
        ensures
            extends(fed(*sink), start.0),
            extends(taken(*queue), start.1),
            since(fed(*sink), start.0) == wire(since(taken(*queue), start.1)),
    ))]
    while let Some(outgoing) = queue.next(&never).await {
        // Never wait to fill a batch. Flush after a pong or a large message,
        // keeping each header and its attachments together.
        let (mut next, mut bytes, mut count) = (Some(outgoing), 0_usize, 0);
        proof! {
            pushed(had, start.1, outgoing);
            wire_grows(since(had, start.1), outgoing);
            assert(since(fed(*sink), start.0) + due(Some(outgoing)) =~= wire(since(taken(*queue), start.1)));
        }
        #[cfg_attr(verus_only, verus_spec(
            invariant
                packets@.len() == 0,
                next is Some ==> count < MAX_BATCH,
                extends(fed(*sink), start.0),
                extends(taken(*queue), start.1),
                since(fed(*sink), start.0) + due(next) == wire(since(taken(*queue), start.1)),
            ensures
                next is None,
        ))]
        while let Some(outgoing) = next {
            let pong = matches!(outgoing, Outgoing::Pong(_));
            let receipt = outgoing.append_to(&mut packets);
            proof_decl! { let ghost mut left = packets@; }
            #[cfg_attr(verus_only, verus_spec(
                invariant
                    left == packets@,
                    extends(fed(*sink), start.0),
                    since(fed(*sink), start.0) + outs(left) + asked(receipt) == wire(since(taken(*queue), start.1)),
                ensures
                    packets@.len() == 0,
            ))]
            while let Some(packet) = packets.pop_front() {
                bytes = bytes.saturating_add(packet.describe().1);
                proof! {
                    pushed(fed(*sink), start.0, Out::Packet(packet));
                    assert(outs(left) =~= seq![Out::Packet(packet)] + outs(packets@));
                    assert(since(fed(*sink), start.0) + outs(left) =~= since(fed(*sink), start.0).push(Out::Packet(packet)) + outs(packets@));
                    left = packets@;
                }
                if !sink.feed(packet).await? {
                    return Ok(false);
                }
            }
            if let Some(receipt) = receipt {
                proof! { pushed(fed(*sink), start.0, Out::Receipt(receipt)); }
                if !sink.ping(receipt).await? {
                    return Ok(false);
                }
            }
            proof! { assert(since(fed(*sink), start.0) =~= wire(since(taken(*queue), start.1))); }
            count += 1;
            proof_decl! { let ghost before = taken(*queue); }
            next = match pong || bytes >= 64 * 1024 || count == MAX_BATCH {
                true => None,
                false => queue.try_next(),
            };
            proof! {
                if next is Some {
                    let outgoing = next->0;
                    pushed(before, start.1, outgoing);
                    wire_grows(since(before, start.1), outgoing);
                    assert(since(fed(*sink), start.0) + due(next) =~= wire(since(taken(*queue), start.1)));
                }
            }
        }
        proof! { had = taken(*queue); }
        if !sink.flush().await? {
            return Ok(false);
        }
    }
    proof! {
        pushed(fed(*sink), start.0, Out::Packet(Packet::Close));
        let sent = wire(since(taken(*queue), start.1));
        assert(sent + outs(seq![Packet::Close]) =~= sent.push(Out::Packet(Packet::Close)));
    }
    Ok(sink.feed(Packet::Close).await? && sink.flush().await? && sink.close().await?)
}
