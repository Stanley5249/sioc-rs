//! HTTP long-polling, like engine.io-client's `Polling`, and its upgrade to
//! WebSocket.

use std::collections::VecDeque;
use std::sync::Arc;

use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

use super::io::{self, Flow, Http, Outgoing};
use super::packet::{Handshake, MAX_BATCH, Packet, decode_payload, encode_payload};
use super::{Config, Reader, Transport, Writer, websocket};
use crate::error::SessionError;

/// Sends the first GET. The server may batch packets after Open, which the
/// session delivers first.
pub(super) async fn handshake(
    config: &Config,
) -> Result<(Http, Handshake, VecDeque<Packet>), SessionError> {
    let mut http = Http {
        client: config.http.clone(),
        url: Transport::Polling.url(&config.url, None)?,
    };
    let mut packets = decode_payload(&http.get().await?)?;
    let Some(Packet::Open(handshake)) = packets.pop_front() else {
        return Err(SessionError::Protocol("expected an Open packet"));
    };
    http.url
        .query_pairs_mut()
        .append_pair("sid", &handshake.sid);
    Ok((http, handshake, packets))
}

/// Polls until the session ends. When the server offers WebSocket, probes it
/// meanwhile, like `Socket._probe`, and once the probe answers, lets each loop
/// finish its request in flight and moves the session over.
pub(super) async fn run(
    config: Arc<Config>,
    http: Http,
    handshake: Handshake,
    rest: VecDeque<Packet>,
    (mut reader, mut writer): (Reader, Writer),
) -> Result<(), SessionError> {
    let pause = CancellationToken::new();
    let limit = handshake.max_payload.unwrap_or(u64::MAX);
    let polls = poll(http, limit, rest, &mut reader, &mut writer, &pause);
    if !handshake.offers_websocket() {
        polls.await?;
        return Ok(());
    }
    let probe = websocket::probe(&config, &handshake.sid);
    let Some((sink, source)) = io::upgrade(polls, probe, &pause).await? else {
        return Ok(());
    };
    websocket::run(sink, source, true, reader, writer).await
}

/// Runs the GET and POST loops until both pause or either ends the session.
async fn poll(
    http: Http,
    max_payload: u64,
    rest: VecDeque<Packet>,
    reader: &mut Reader,
    writer: &mut Writer,
    pause: &CancellationToken,
) -> Result<Flow, SessionError> {
    let reader_paused = CancellationToken::new();
    let (mut gets, mut posts) = (http.clone(), http);
    let read = read(&mut gets, rest, reader, pause);
    let write = write(&mut posts, max_payload, writer, &reader_paused);
    io::both(read, write, &reader_paused).await
}

/// Hands over every packet it reads. Pauses only between requests, because the
/// server answers the GET in flight once the probe succeeds, and that answer
/// may carry packets. Returns the ping deadline then, or `None` at Close.
async fn read(
    http: &mut Http,
    mut packets: VecDeque<Packet>,
    reader: &mut Reader,
    pause: &CancellationToken,
) -> Result<Option<Instant>, SessionError> {
    loop {
        while let Some(packet) = packets.pop_front() {
            if !reader.on_packet(packet).await? {
                return Ok(None);
            }
        }
        if pause.is_cancelled() {
            return Ok(Some(reader.heartbeat.deadline));
        }
        let body = io::before(reader.heartbeat.deadline, http.get()).await??;
        packets = decode_payload(&body)?;
    }
}

/// Batches packets into POSTs, and posts Close once the manager hangs up.
/// Pauses only once every packet it took is posted. The answer to a POST is
/// the receipt of its packets, so a message that asks for one is posted last.
async fn write(
    http: &mut Http,
    max_payload: u64,
    writer: &mut Writer,
    pause: &CancellationToken,
) -> Result<Flow, SessionError> {
    let mut packets = VecDeque::new();
    loop {
        let Some(outgoing) = writer.queue.next(pause).await else {
            if pause.is_cancelled() {
                return Ok(Flow::Paused);
            }
            http.post("1".to_owned()).await?;
            return Ok(Flow::Ended);
        };
        let mut receipt = outgoing.append_to(&mut packets);
        while !packets.is_empty() {
            while packets.len() < MAX_BATCH && receipt.is_none() && !pause.is_cancelled() {
                let Some(outgoing) = writer.queue.try_next() else {
                    break;
                };
                receipt = outgoing.append_to(&mut packets);
            }
            http.post(encode_payload(&mut packets, max_payload)).await?;
        }
        if let Some(receipt) = receipt {
            io::report(&mut writer.receipts_tx, receipt);
        }
    }
}

impl Outgoing {
    /// Adds a packet and the attachments that follow it, and returns the
    /// receipt that the message asks for.
    pub(super) fn append_to(self, packets: &mut VecDeque<Packet>) -> Option<u64> {
        match self {
            Self::Pong(data) => {
                packets.push_back(Packet::Pong(data));
                None
            }
            Self::Message(message) => {
                packets.push_back(Packet::Message(message.text.into()));
                for bytes in message.attachments {
                    packets.push_back(Packet::Binary(bytes));
                }
                message.receipt
            }
        }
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
        http: Http,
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
            http: Http {
                client: reqwest::Client::builder().no_proxy().build().unwrap(),
                url: url.parse().unwrap(),
            },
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
        let rest = VecDeque::new();
        let (reader, writer) = (&mut rig.reader, &mut rig.writer);
        let result = tokio::select! {
            result = poll(rig.http.clone(), 1000, rest, reader, writer, &pause) => result,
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
            let rest = VecDeque::from(rest);
            let (reader, writer) = (&mut rig.reader, &mut rig.writer);
            let client = poll(rig.http.clone(), 1000, rest, reader, writer, &pause);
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
        let client = write(&mut rig.http, 1000, &mut rig.writer, &pause);
        let both = async { tokio::join!(client, server) };
        let (flow, ()) = tokio::time::timeout(Duration::from_secs(5), both)
            .await
            .expect("the server got other bodies");
        assert!(matches!(flow, Ok(Flow::Ended)));
    }
}
