//! The WebSocket transport, like engine.io-client's `WS`.

use std::collections::VecDeque;

use futures_util::future::BoxFuture;
use tokio::net::TcpStream;
use tokio_tungstenite::{MaybeTlsStream, tungstenite};
use tokio_util::sync::CancellationToken;
use url::Url;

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

/// Opens a session over WebSocket from the start.
pub(super) async fn handshake(config: &Config) -> Result<(Sink, Source, Handshake), SessionError> {
    let (sink, mut source) = io::open(config, None).await?;
    match source.recv().await? {
        Some(Packet::Open(handshake)) => Ok((sink, source, handshake)),
        _ => Err(SessionError::Protocol("expected an Open packet")),
    }
}

/// Opens a WebSocket for the polling session `sid` and checks that the server
/// answers a ping probe on it.
pub(super) async fn probe(config: &Config, sid: &str) -> Result<(Sink, Source), SessionError> {
    let (mut sink, mut source) = io::open(config, Some(sid)).await?;
    sink.feed(Packet::Ping("probe".into())).await?;
    sink.flush().await?;
    match source.recv().await? {
        Some(Packet::Pong(data)) if data == "probe" => Ok((sink, source)),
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
pub(super) async fn run(
    mut sink: Sink,
    mut source: Source,
    upgraded: bool,
    mut reader: Reader,
    mut writer: Writer,
) -> Result<(), SessionError> {
    if upgraded {
        tracing::debug!("upgraded to WebSocket");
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
    awaiting_answer.map(drop)
}

async fn read(source: &mut Source, reader: &mut Reader) -> Result<bool, SessionError> {
    while let Some(packet) = io::before(reader.heartbeat.deadline, source.recv()).await?? {
        if !reader.on_packet(packet).await? {
            break;
        }
    }
    Ok(false)
}

/// Returns whether the server still owes an answer to the close frame.
async fn write(sink: &mut Sink, queue: &mut Queue) -> Result<bool, SessionError> {
    let never = CancellationToken::new();
    let mut packets = VecDeque::new();
    while let Some(outgoing) = queue.next(&never).await {
        // Never wait to fill a batch. Flush after a pong or a large message,
        // keeping each header and its attachments together.
        let (mut next, mut bytes, mut count) = (Some(outgoing), 0, 0);
        while let Some(outgoing) = next {
            let pong = matches!(outgoing, Outgoing::Pong(_));
            let receipt = outgoing.append_to(&mut packets);
            while let Some(packet) = packets.pop_front() {
                bytes += packet.describe().1;
                if !sink.feed(packet).await? {
                    return Ok(false);
                }
            }
            if let Some(receipt) = receipt
                && !sink.ping(receipt).await?
            {
                return Ok(false);
            }
            count += 1;
            next = match pong || bytes >= 64 * 1024 || count == MAX_BATCH {
                true => None,
                false => queue.try_next(),
            };
        }
        if !sink.flush().await? {
            return Ok(false);
        }
    }
    Ok(sink.feed(Packet::Close).await? && sink.flush().await? && sink.close().await?)
}
