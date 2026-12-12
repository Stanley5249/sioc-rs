//! The WebSocket transport, like engine.io-client's `WS`.

use bytestring::ByteString;
use futures_util::{SinkExt, Stream, StreamExt};
use tokio::net::TcpStream;
use tokio_tungstenite::MaybeTlsStream;
use tokio_tungstenite::tungstenite::error::ProtocolError;
use tokio_tungstenite::tungstenite::{self, Message as Frame};
use url::Url;

use super::packet::{Handshake, Packet};
use super::{Config, Reader, Writer};
use crate::error::ConnectionError;

/// An open WebSocket connection.
pub type WebSocketStream = tokio_tungstenite::WebSocketStream<MaybeTlsStream<TcpStream>>;

/// Opens WebSocket connections, for TLS or header settings that the default
/// `()` connector lacks. Any
/// `Fn(Url) -> impl Future<Output = tungstenite::Result<WebSocketStream>>`
/// is a connector.
pub trait WebSocketConnector: Send + Sync + 'static {
    /// Opens a connection to `url`.
    fn connect(
        &self,
        url: Url,
    ) -> impl Future<Output = tungstenite::Result<WebSocketStream>> + Send;
}

impl<F, Fut> WebSocketConnector for F
where
    F: Fn(Url) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = tungstenite::Result<WebSocketStream>> + Send,
{
    fn connect(
        &self,
        url: Url,
    ) -> impl Future<Output = tungstenite::Result<WebSocketStream>> + Send {
        self(url)
    }
}

/// Connects with the TLS settings of the default `reqwest::Client`, so both
/// transports trust the same servers, and disables Nagle's algorithm like
/// `ws`.
impl WebSocketConnector for () {
    async fn connect(&self, url: Url) -> tungstenite::Result<WebSocketStream> {
        #[cfg(feature = "rustls-tls")]
        let connecting =
            tokio_tungstenite::connect_async_tls_with_config(url, None, true, Some(rustls()?));
        #[cfg(not(feature = "rustls-tls"))]
        let connecting = tokio_tungstenite::connect_async_with_config(url, None, true);
        Ok(connecting.await?.0)
    }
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
pub(super) async fn handshake<C: WebSocketConnector>(
    config: &Config<C>,
) -> Result<(WebSocketStream, Handshake), ConnectionError> {
    let mut stream = open(config, None).await?;
    match recv(&mut stream).await? {
        Some(Packet::Open(handshake)) => Ok((stream, handshake)),
        _ => Err(ConnectionError::Protocol("expected an Open packet")),
    }
}

/// Opens a WebSocket for the polling session `sid` and checks that the server
/// answers a ping probe on it.
pub(super) async fn probe<C: WebSocketConnector>(
    config: &Config<C>,
    sid: &str,
) -> Result<WebSocketStream, ConnectionError> {
    let mut stream = open(config, Some(sid)).await?;
    stream.send(frame(Packet::Ping("probe".into()))).await?;
    match recv(&mut stream).await? {
        Some(Packet::Pong(data)) if data == "probe" => Ok(stream),
        _ => Err(ConnectionError::Protocol("expected a probe Pong")),
    }
}

/// Runs the session until either direction ends. After a polling upgrade,
/// sends Upgrade first. When the manager hangs up, sends Close and a close
/// frame without waiting for the server's, like `WebSocket.close`.
pub(super) async fn run(
    mut stream: WebSocketStream,
    upgraded: bool,
    mut reader: Reader,
    mut writer: Writer,
) -> Result<(), ConnectionError> {
    if upgraded {
        reader
            .heartbeat
            .limit(stream.send(frame(Packet::Upgrade)))
            .await??;
    }
    let (mut sink, mut stream) = stream.split();
    let read = async {
        while let Some(packet) = reader.heartbeat.limit(recv(&mut stream)).await?? {
            if !reader.on_packet(packet).await? {
                break;
            }
        }
        Ok(())
    };
    let write = async {
        while let Some(first) = writer.next().await {
            // Never wait to fill a batch. Flush after a pong or a large
            // message, keeping each header and its attachments together.
            let ready = std::iter::once(first).chain(std::iter::from_fn(|| writer.try_next()));
            let mut bytes = 0;
            for (packet, attachments) in ready.take(16) {
                let pong = matches!(packet, Packet::Pong(_));
                let frames =
                    std::iter::once(packet).chain(attachments.into_iter().map(Packet::Binary));
                for packet in frames {
                    let frame = frame(packet);
                    bytes += frame.len();
                    if closed(sink.feed(frame).await)? {
                        return Ok(());
                    }
                }
                if pong || bytes >= 64 * 1024 {
                    break;
                }
            }
            if closed(sink.flush().await)? {
                return Ok(());
            }
        }
        if !closed(sink.send(frame(Packet::Close)).await)? {
            closed(sink.close().await)?;
        }
        Ok(())
    };
    tokio::select! {
        result = read => result,
        result = write => result,
    }
}

async fn open<C: WebSocketConnector>(
    config: &Config<C>,
    sid: Option<&str>,
) -> Result<WebSocketStream, ConnectionError> {
    let mut url = config.url.clone();
    let scheme = match url.scheme() {
        "http" | "ws" => "ws",
        "https" | "wss" => "wss",
        _ => {
            return Err(ConnectionError::Protocol(
                "unsupported WebSocket URL scheme",
            ));
        }
    };
    url.set_scheme(scheme)
        .map_err(|()| ConnectionError::Protocol("invalid WebSocket URL"))?;
    {
        let mut query = url.query_pairs_mut();
        query
            .append_pair("EIO", "4")
            .append_pair("transport", "websocket");
        if let Some(sid) = sid {
            query.append_pair("sid", sid);
        }
    }
    Ok(config.connector.connect(url).await?)
}

/// Reads the next packet, skipping WebSocket control frames, or `None` at the
/// close frame or the end of the stream.
async fn recv<S>(stream: &mut S) -> Result<Option<Packet>, ConnectionError>
where
    S: Stream<Item = tungstenite::Result<Frame>> + Unpin,
{
    loop {
        let Some(frame) = stream.next().await else {
            return Ok(None);
        };
        return match frame? {
            Frame::Text(text) => {
                // SAFETY: `Utf8Bytes` holds valid UTF-8.
                let text = unsafe { ByteString::from_bytes_unchecked(text.into()) };
                Packet::decode(&text).map(Some)
            }
            Frame::Binary(bytes) => Ok(Some(Packet::Binary(bytes))),
            Frame::Close(_) => Ok(None),
            Frame::Ping(_) | Frame::Pong(_) | Frame::Frame(_) => continue,
        };
    }
}

fn frame(packet: Packet) -> Frame {
    let (kind, len) = packet.describe();
    tracing::trace!(kind, len, "sent packet");
    match packet {
        Packet::Binary(bytes) => Frame::Binary(bytes),
        packet => {
            let mut text = String::new();
            packet.write(&mut text);
            Frame::text(text)
        }
    }
}

/// Whether a write found the connection closed, which ends the session like
/// the end of the stream does.
fn closed(result: tungstenite::Result<()>) -> Result<bool, ConnectionError> {
    match result {
        Ok(()) => Ok(false),
        Err(
            tungstenite::Error::ConnectionClosed
            | tungstenite::Error::AlreadyClosed
            | tungstenite::Error::Protocol(ProtocolError::SendAfterClosing),
        ) => Ok(true),
        Err(error) => Err(error.into()),
    }
}
