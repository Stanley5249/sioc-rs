//! HTTP long-polling, like engine.io-client's `Polling`, and its upgrade to
//! WebSocket.

use std::collections::VecDeque;
use std::pin::pin;
use std::sync::Arc;
use std::vec::IntoIter;

use bytestring::ByteString;
use tokio_util::sync::CancellationToken;
use url::Url;

use super::packet::{Handshake, MAX_BATCH, Packet, decode_payload, encode_payload};
use super::websocket::{self, WebSocketConnector};
use super::{Config, Reader, Transport, Writer};
use crate::error::SessionError;

/// Why a polling loop stopped.
enum Flow {
    /// An upgrade paused it between requests.
    Paused,
    /// The session ended.
    Ended,
}

/// Sends the first GET. The server may batch packets after Open, which the
/// session delivers first.
pub(super) async fn handshake<C>(
    config: &Config<C>,
) -> Result<(Url, Handshake, IntoIter<Packet>), SessionError> {
    let mut url = Transport::Polling.url(&config.url, None)?;
    let mut packets = get(&config.http, &url).await?.into_iter();
    let Some(Packet::Open(handshake)) = packets.next() else {
        return Err(SessionError::Protocol("expected an Open packet"));
    };
    url.query_pairs_mut().append_pair("sid", &handshake.sid);
    Ok((url, handshake, packets))
}

/// Polls until the session ends. When the server offers WebSocket, probes it
/// meanwhile, like `Socket._probe`, and once the probe answers, lets each loop
/// finish its request in flight and moves the session over. A failed probe
/// keeps polling.
pub(super) async fn run<C: WebSocketConnector>(
    config: Arc<Config<C>>,
    url: Url,
    handshake: Handshake,
    rest: IntoIter<Packet>,
    (mut reader, mut writer): (Reader, Writer),
) -> Result<(), SessionError> {
    let stream = {
        let pause = CancellationToken::new();
        let mut polls = pin!(poll(
            &config.http,
            &url,
            handshake.max_payload.unwrap_or(u64::MAX),
            rest,
            &mut reader,
            &mut writer,
            &pause
        ));
        let offered = handshake
            .upgrades
            .iter()
            .any(|upgrade| upgrade == "websocket");
        tokio::select! {
            flow = &mut polls => return flow.map(drop),
            result = websocket::probe(&config, &handshake.sid), if offered => match result {
                Ok(stream) => {
                    pause.cancel();
                    match polls.await? {
                        Flow::Paused => stream,
                        Flow::Ended => return Ok(()),
                    }
                }
                Err(error) => {
                    tracing::warn!(%error, "failed to upgrade, continuing to poll");
                    return polls.await.map(drop);
                }
            },
        }
    };
    tracing::debug!("upgraded to WebSocket");
    websocket::run(stream, true, reader, writer).await
}

/// Runs the GET and POST loops until both pause or either ends the session.
/// The writer pauses last, because the reader first hands over the packets it
/// has, and a full channel must not hold up writes, pongs or Close.
async fn poll(
    http: &reqwest::Client,
    url: &Url,
    max_payload: u64,
    rest: IntoIter<Packet>,
    reader: &mut Reader,
    writer: &mut Writer,
    pause: &CancellationToken,
) -> Result<Flow, SessionError> {
    let reader_paused = CancellationToken::new();
    let mut posts = pin!(write(http, url, max_payload, writer, &reader_paused));
    tokio::select! {
        flow = read(http, url, rest, reader, pause) => if matches!(flow?, Flow::Ended) {
            return Ok(Flow::Ended);
        },
        flow = &mut posts => return flow,
    }
    reader_paused.cancel();
    // No more GETs will enforce the deadline while the last POST drains.
    reader.heartbeat.limit(posts).await?
}

/// Pauses only between requests, because the server answers the GET in
/// flight once the probe succeeds, and that answer may carry packets.
async fn read(
    http: &reqwest::Client,
    url: &Url,
    mut packets: IntoIter<Packet>,
    reader: &mut Reader,
    pause: &CancellationToken,
) -> Result<Flow, SessionError> {
    // A full channel during the first response must still allow POSTs.
    loop {
        for packet in packets {
            if !reader.on_packet(packet).await? {
                return Ok(Flow::Ended);
            }
        }
        if pause.is_cancelled() {
            return Ok(Flow::Paused);
        }
        packets = reader.heartbeat.limit(get(http, url)).await??.into_iter();
    }
}

/// Batches packets into POSTs, and posts Close once the manager hangs up.
/// Pauses only once every packet it took is posted. The answer to a POST is
/// the receipt of its packets, so a message that asks for one is posted last.
async fn write(
    http: &reqwest::Client,
    url: &Url,
    max_payload: u64,
    writer: &mut Writer,
    pause: &CancellationToken,
) -> Result<Flow, SessionError> {
    let mut queue = VecDeque::new();
    let mut receipt = None;
    loop {
        if queue.is_empty() {
            if let Some(receipt) = receipt.take() {
                writer.receipts_tx.send_replace(receipt);
            }
            let next = tokio::select! {
                biased;
                () = pause.cancelled() => return Ok(Flow::Paused),
                next = writer.next() => next,
            };
            let Some((packet, attachments, asked)) = next else {
                post(http, url, "1".into()).await?;
                return Ok(Flow::Ended);
            };
            queue.push_back(packet);
            queue.extend(attachments.into_iter().map(Packet::Binary));
            receipt = asked;
        }
        while queue.len() < MAX_BATCH
            && receipt.is_none()
            && !pause.is_cancelled()
            && let Some((packet, attachments, asked)) = writer.try_next()
        {
            queue.push_back(packet);
            queue.extend(attachments.into_iter().map(Packet::Binary));
            receipt = asked;
        }
        post(http, url, encode_payload(&mut queue, max_payload)).await?;
    }
}

async fn get(http: &reqwest::Client, url: &Url) -> Result<Vec<Packet>, SessionError> {
    let response = http.get(url.clone()).send().await?.error_for_status()?;
    let body = ByteString::try_from(response.bytes().await?)
        .map_err(|_| SessionError::Protocol("invalid UTF-8 in a polling payload"))?;
    tracing::trace!(len = body.len(), "received polling payload");
    decode_payload(&body)
}

async fn post(http: &reqwest::Client, url: &Url, body: String) -> Result<(), SessionError> {
    tracing::trace!(len = body.len(), "sent polling payload");
    let response = http.post(url.clone()).body(body).send().await?;
    let body = response.error_for_status()?.bytes().await?;
    // python-engineio sends uppercase OK.
    if body.eq_ignore_ascii_case(b"ok") {
        Ok(())
    } else {
        Err(SessionError::Protocol("unexpected polling response"))
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use bytes::Bytes;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, TcpStream};
    use tokio::sync::{mpsc, watch};

    use super::super::tests::{handshake, message};
    use super::super::{ClientMessage, ServerMessage, channels};
    use super::*;
    use crate::error::TerminalError;

    struct Rig {
        listener: TcpListener,
        http: reqwest::Client,
        url: Url,
        reader: Reader,
        writer: Writer,
        client_tx: mpsc::Sender<ClientMessage>,
        _server_rx: mpsc::Receiver<ServerMessage>,
        receipts: watch::Receiver<u64>,
    }

    /// The loops of a session whose heartbeat expires after `window`
    /// milliseconds and whose receiver holds one unread message.
    async fn rig(window: u64) -> Rig {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/", listener.local_addr().unwrap());
        let handshake = handshake(window, 0);
        let (server_tx, _server_rx) = mpsc::channel(1);
        let (client_tx, client_rx) = mpsc::channel(4);
        let (receipts_tx, receipts) = watch::channel(0);
        let (reader, writer) = channels(&handshake, server_tx, client_rx, receipts_tx);
        Rig {
            listener,
            http: reqwest::Client::builder().no_proxy().build().unwrap(),
            url: url.parse().unwrap(),
            reader,
            writer,
            client_tx,
            _server_rx,
            receipts,
        }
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
        let mut rig = rig(1000).await;
        rig.client_tx.send(message("0", vec![])).await.unwrap();
        let pause = CancellationToken::new();
        let mut paused = false;
        let server = async {
            let (mut first, _) = rig.listener.accept().await.unwrap();
            let (mut second, _) = rig.listener.accept().await.unwrap();
            let methods = (
                first.read_u8().await.unwrap(),
                second.read_u8().await.unwrap(),
            );
            let get = match methods {
                (b'G', b'P') => &mut first,
                (b'P', b'G') => &mut second,
                _ => panic!("expected a GET and a POST"),
            };
            pause.cancel();
            answer(get, "6").await;
            paused = true;
            std::future::pending::<()>().await;
        };
        let rest = IntoIter::default();
        let (reader, writer) = (&mut rig.reader, &mut rig.writer);
        let result = tokio::select! {
            result = poll(&rig.http, &rig.url, 1000, rest, reader, writer, &pause) => result,
            () = server => unreachable!(),
            () = tokio::time::sleep(Duration::from_secs(3)) => panic!("heartbeat stalled"),
        };
        assert!(paused);
        assert!(matches!(
            result,
            Err(SessionError::Failure(TerminalError::HeartbeatTimeout))
        ));
    }

    #[tokio::test]
    async fn a_full_channel_does_not_block_writes_or_close() {
        // The upgrade must not pause the writer before the reader can pause.
        for upgrading in [false, true] {
            let mut rig = rig(70_000).await;
            let rest = ["first", "second"].map(|text| Packet::Message(text.into()));
            let pause = CancellationToken::new();
            if upgrading {
                pause.cancel();
            }
            let server = async {
                rig.client_tx.send(message("x", vec![])).await.unwrap();
                let (mut socket, _) = rig.listener.accept().await.unwrap();
                expect_post(&mut socket, "4x").await;
                drop(rig.client_tx);
                answer(&mut socket, "ok").await;
                expect_post(&mut socket, "1").await;
                answer(&mut socket, "ok").await;
            };
            let rest = Vec::from(rest).into_iter();
            let (reader, writer) = (&mut rig.reader, &mut rig.writer);
            let client = poll(&rig.http, &rig.url, 1000, rest, reader, writer, &pause);
            let both = async { tokio::join!(client, server) };
            let (flow, ()) = tokio::time::timeout(Duration::from_secs(5), both)
                .await
                .expect("the writer stalled");
            assert!(matches!(flow, Ok(Flow::Ended)));
        }
    }

    #[tokio::test]
    async fn a_batch_keeps_attachments_and_ends_at_a_receipt() {
        let mut rig = rig(70_000).await;
        let binary = message("y", vec![Bytes::from_static(b"a")]);
        let mut last = message("1", vec![]);
        last.receipt = Some(7);
        for message in [message("x", vec![]), binary, last, message("0", vec![])] {
            rig.client_tx.try_send(message).unwrap();
        }
        drop(rig.client_tx);
        let server = async {
            let (mut socket, _) = rig.listener.accept().await.unwrap();
            expect_post(&mut socket, "4x\x1e4y\x1ebYQ==\x1e41").await;
            assert_eq!(*rig.receipts.borrow(), 0);
            answer(&mut socket, "ok").await;
            expect_post(&mut socket, "40").await;
            assert_eq!(*rig.receipts.borrow(), 7);
            answer(&mut socket, "ok").await;
            expect_post(&mut socket, "1").await;
            answer(&mut socket, "ok").await;
        };
        let pause = CancellationToken::new();
        let client = write(&rig.http, &rig.url, 1000, &mut rig.writer, &pause);
        let both = async { tokio::join!(client, server) };
        let (flow, ()) = tokio::time::timeout(Duration::from_secs(5), both)
            .await
            .expect("the server got other bodies");
        assert!(matches!(flow, Ok(Flow::Ended)));
    }
}
