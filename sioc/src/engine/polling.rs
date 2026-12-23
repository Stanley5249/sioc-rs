//! HTTP long-polling, like engine.io-client's `Polling`, and its upgrade to
//! WebSocket.

use std::collections::VecDeque;
use std::sync::Arc;

use bytestring::ByteString;
use futures_util::future::{Either, select};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;
#[cfg(verus_only)]
use {
    super::packet::{all_sent, batch},
    crate::spec::engine::*,
    vstd::future::*,
    vstd::prelude::*,
};

use super::io::{self, Gets, Outgoing, Posts};
use super::packet::{Handshake, MAX_BATCH, Packet, encode_payload, unpack};
use super::{Config, Reader, Writer, websocket};
use crate::error::SessionError;

#[cfg(verus_only)]
verus! {

/// Some body held Open and then exactly `rest`.
pub(super) open spec fn opens(handshake: Handshake, rest: Seq<Packet>) -> bool {
    exists|body: bytes::Bytes| #[trigger] holds(body, seq![Packet::Open(handshake)] + rest)
}

} // verus!

/// Sends the first GET. The server may batch packets after Open, which the
/// session delivers first.
#[cfg_attr(verus_only, verus_spec(out => ensures
    out is Ok ==> opens((out->Ok_0).2, (out->Ok_0).3@),
))]
pub(super) async fn handshake(
    config: &Config,
) -> Result<(Gets, Posts, Handshake, VecDeque<Packet>), SessionError> {
    let (mut gets, _) = io::http(config, None)?;
    let body = gets.get().await?;
    let mut packets = unpack(body)?;
    proof_decl! { let ghost all = packets@; }
    let Some(Packet::Open(handshake)) = packets.pop_front() else {
        return Err(SessionError::Protocol("expected an Open packet"));
    };
    proof! {
        assert(all =~= seq![Packet::Open(handshake)] + packets@);
        assert(holds(body, seq![Packet::Open(handshake)] + packets@));
        assert(opens(handshake, packets@));
    }
    let (gets, posts) = io::http(config, Some(&handshake.sid))?;
    Ok((gets, posts, handshake, packets))
}

/// Polls until the session ends. When the server offers WebSocket, probes it
/// meanwhile, like `Socket._probe`, and once the probe answers, lets each loop
/// finish its request in flight and moves the session over.
#[cfg_attr(verus_only, verus_verify)]
pub(super) async fn run(
    config: Arc<Config>,
    mut gets: Gets,
    mut posts: Posts,
    handshake: Handshake,
    rest: VecDeque<Packet>,
    mut reader: Reader,
    mut writer: Writer,
) -> Result<(), SessionError> {
    proof_decl! { let ghost start = (gets, posts, rest@, reader, writer); }
    let pause = CancellationToken::new();
    let limit = handshake.max_payload.unwrap_or(u64::MAX);
    let polls = poll(
        &mut gets,
        &mut posts,
        limit,
        rest,
        &mut reader,
        &mut writer,
        &pause,
    );
    if !handshake.offers_websocket() {
        polls.await?;
        return Ok(());
    }
    let probe = websocket::probe(&config, &handshake.sid);
    let Some((sink, source)) = upgrade(polls, probe, &pause).await? else {
        return Ok(());
    };
    // The WebSocket takes over with nothing left behind on either side.
    proof! {
        assert(all_read(gets, start.0, start.2, reader, start.3));
        assert(all_posted(posts, start.1, writer, start.4, seq![]));
    }
    websocket::run(sink, source, true, reader, writer).await
}

#[cfg(verus_only)]
verus! {

/// The manager got every packet of `first` and of the bodies since `old`.
spec fn all_read(gets: Gets, old: Gets, first: Seq<Packet>, reader: Reader, before: Reader) -> bool {
    exists|seen: Seq<Packet>|
        {
            &&& #[trigger] arrive(seen, first, since(got(gets), got(old)))
            &&& reader.handled(before, seen)
        }
}

/// The server got all that the engine took since `old`, and then `last`.
spec fn all_posted(posts: Posts, old: Posts, writer: Writer, before: Writer, last: Seq<Packet>) -> bool {
    &&& extends(taken(writer.queue), taken(before.queue))
    &&& carry(since(posted(posts), posted(old)), wire(since(taken(writer.queue), taken(before.queue))) + outs(last))
}

} // verus!

#[cfg(verus_only)]
verus! {

/// Taking one more message puts it behind what is still to post.
proof fn owed(sent: Seq<Out>, before: Seq<Packet>, had: Seq<Outgoing>, start: Seq<Outgoing>, next: Outgoing, after: Seq<Packet>)
    requires
        extends(had, start),
        sent + outs(before) == wire(since(had, start)),
        after == before + packets(next),
    ensures
        extends(had.push(next), start),
        sent + outs(after) + asked(receipt(next)) == wire(since(had.push(next), start)),
        all_sent(packets(next)),
{
    pushed(had, start, next);
    wire_grows(since(had, start), next);
    assert(outs(after) =~= outs(before) + outs(packets(next)));
    assert(sent + outs(after) =~= sent + outs(before) + outs(packets(next)));
}

} // verus!

/// Runs the GET and POST loops until both pause or either ends the session.
#[cfg_attr(verus_only, verus_spec(out => ensures
    out == Ok::<_, SessionError>(Flow::Paused) ==> {
        &&& all_read(*final(gets), *old(gets), rest@, *final(reader), *old(reader))
        &&& all_posted(*final(posts), *old(posts), *final(writer), *old(writer), seq![])
    },
))]
async fn poll(
    gets: &mut Gets,
    posts: &mut Posts,
    max_payload: u64,
    rest: VecDeque<Packet>,
    reader: &mut Reader,
    writer: &mut Writer,
    pause: &CancellationToken,
) -> Result<Flow, SessionError> {
    let reader_paused = CancellationToken::new();
    let read = read(gets, rest, reader, pause);
    let write = write(posts, max_payload, writer, &reader_paused);
    both(read, write, &reader_paused).await
}

/// Why a loop stopped.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(verus_only, verus_verify)]
enum Flow {
    /// An upgrade paused it between requests.
    Paused,
    /// The session ended.
    Ended,
}

/// Runs both loops until both pause, or either ends the session. The writer
/// pauses last, because the reader first hands over the packets it has, and a
/// full channel must not hold up writes, pongs or Close.
#[cfg_attr(verus_only, verus_spec(out =>
    requires read.obeys_future_laws(), write.obeys_future_laws(),
    ensures out == Ok::<_, SessionError>(Flow::Paused) ==> {
        &&& read.awaited() && read@ is Ok && read@->Ok_0 is Some
        &&& write.awaited() && write@ == out
    },
))]
async fn both<R, W>(
    read: R,
    write: W,
    reader_paused: &CancellationToken,
) -> Result<Flow, SessionError>
where
    R: Future<Output = Result<Option<Instant>, SessionError>>,
    W: Future<Output = Result<Flow, SessionError>>,
{
    proof! { broadcast use boxed_future; }
    let (deadline, write) = match select(Box::pin(read), Box::pin(write)).await {
        Either::Left((deadline, write)) => (deadline?, write),
        Either::Right((flow, _)) => {
            flow?;
            return Ok(Flow::Ended);
        }
    };
    let Some(deadline) = deadline else {
        return Ok(Flow::Ended);
    };
    reader_paused.cancel();
    // No more GETs will enforce the deadline while the last POST drains.
    io::before(deadline, write).await?
}

/// Polls while the probe runs. Once the probe answers, pauses the loops and
/// returns its result. A failed probe keeps polling.
#[cfg_attr(verus_only, verus_spec(out =>
    requires polls.obeys_future_laws(), probe.obeys_future_laws(),
    ensures out is Ok && out->Ok_0 is Some ==> {
        &&& polls.awaited() && polls@ == Ok::<_, SessionError>(Flow::Paused)
        &&& probe.awaited() && probe@ == Ok::<_, SessionError>(out->Ok_0->0)
    },
))]
async fn upgrade<T, L, P>(
    polls: L,
    probe: P,
    pause: &CancellationToken,
) -> Result<Option<T>, SessionError>
where
    L: Future<Output = Result<Flow, SessionError>>,
    P: Future<Output = Result<T, SessionError>>,
{
    proof! { broadcast use boxed_future; }
    let (probed, polls) = match select(Box::pin(polls), Box::pin(probe)).await {
        Either::Left((flow, _)) => {
            flow?;
            return Ok(None);
        }
        Either::Right(out) => out,
    };
    match &probed {
        Ok(_) => pause.cancel(),
        Err(error) => io::warn("failed to upgrade, continuing to poll", error),
    }
    match (polls.await?, probed) {
        (Flow::Paused, Ok(out)) => Ok(Some(out)),
        _ => Ok(None),
    }
}

#[cfg_attr(verus_only, verus_spec(out => ensures
    out is Ok ==> posted(*final(posts)) == posted(*old(posts)).push(Post::Body(body@)),
))]
async fn post(posts: &mut Posts, body: String) -> Result<(), SessionError> {
    if posts.post(body).await? {
        Ok(())
    } else {
        Err(SessionError::Protocol("unexpected polling response"))
    }
}

/// Hands over every packet it reads. Pauses only between requests, because the
/// server answers the GET in flight once the probe succeeds, and that answer
/// may carry packets. Returns the ping deadline then, or `None` at Close.
#[cfg_attr(verus_only, verifier::exec_allows_no_decreases_clause, verus_spec(out => ensures
    match out {
        Ok(Some(_)) => all_read(*final(gets), *old(gets), rest@, *final(reader), *old(reader)),
        _ => true,
    },
))]
async fn read(
    gets: &mut Gets,
    rest: VecDeque<Packet>,
    reader: &mut Reader,
    pause: &CancellationToken,
) -> Result<Option<Instant>, SessionError> {
    let mut packets = rest;
    proof_decl! {
        let ghost first = packets@;
        let ghost mut seen = Seq::<Packet>::empty();
        let ghost mut left = first;
    }
    proof! {
        assert(seen + packets@ =~= first);
        assert(since(got(*gets), got(*old(gets))) =~= seq![]);
        assert(got(*gets).take(got(*gets).len() as int) =~= got(*gets));
        reader.handled_none();
    }
    #[cfg_attr(verus_only, verus_spec(invariant
        extends(got(*gets), got(*old(gets))),
        arrive(seen + packets@, first, since(got(*gets), got(*old(gets)))),
        reader.handled(*old(reader), seen),
        left == packets@,
        first == rest@,
    ))]
    loop {
        #[cfg_attr(verus_only, verus_spec(invariant
            extends(got(*gets), got(*old(gets))),
            arrive(seen + packets@, first, since(got(*gets), got(*old(gets)))),
            reader.handled(*old(reader), seen),
            left == packets@,
        ensures
            packets@.len() == 0,
        ))]
        while let Some(packet) = packets.pop_front() {
            proof_decl! { let ghost before = *reader; }
            proof! {
                assert(seen.push(packet) + packets@ =~= seen + left);
                left = packets@;
            }
            if !reader.on_packet(packet).await? {
                return Ok(None);
            }
            proof! {
                reader.handled_more(before, *old(reader), seen, packet);
                seen = seen.push(packet);
            }
        }
        proof! {
            assert(seen + packets@ =~= seen);
            assert(arrive(seen, first, since(got(*gets), got(*old(gets)))));
        }
        proof_decl! { let ghost asked = got(*gets); }
        if pause.is_cancelled() {
            return Ok(Some(reader.heartbeat.deadline));
        }
        let body = io::before(reader.heartbeat.deadline, gets.get()).await??;
        packets = unpack(body)?;
        proof! {
            pushed(asked, got(*old(gets)), body);
            arrive_body(seen, first, since(asked, got(*old(gets))), body, packets@);
            left = packets@;
        }
    }
}

/// Batches packets into POSTs, and posts Close once the manager hangs up.
/// Pauses only once every packet it took is posted. The answer to a POST is
/// the receipt of its packets, so a message that asks for one is posted last.
#[cfg_attr(verus_only, verifier::exec_allows_no_decreases_clause, verus_spec(out => ensures
    out is Ok ==> all_posted(*final(posts), *old(posts), *final(writer), *old(writer), match out->Ok_0 {
        Flow::Paused => seq![],
        Flow::Ended => seq![Packet::Close],
    }),
))]
async fn write(
    posts: &mut Posts,
    max_payload: u64,
    writer: &mut Writer,
    pause: &CancellationToken,
) -> Result<Flow, SessionError> {
    let mut packets = VecDeque::new();
    proof_decl! {
        let ghost mut sent = Seq::<Out>::empty();
        let ghost mut had = taken(writer.queue);
    }
    proof! {
        assert(had.take(had.len() as int) =~= had);
        assert(since(had, had) =~= seq![]);
        assert(posted(*posts).take(posted(*posts).len() as int) =~= posted(*posts));
        assert(since(posted(*posts), posted(*posts)) =~= seq![]);
    }
    #[cfg_attr(verus_only, verus_spec(invariant
        packets@.len() == 0,
        taken(writer.queue) == had,
        extends(had, taken(old(writer).queue)),
        extends(posted(*posts), posted(*old(posts))),
        carry(since(posted(*posts), posted(*old(posts))), sent),
        sent == wire(since(had, taken(old(writer).queue))),
    ))]
    loop {
        let Some(outgoing) = writer.queue.next(pause).await else {
            if pause.is_cancelled() {
                proof! { assert(sent + outs(seq![]) =~= sent); }
                return Ok(Flow::Paused);
            }
            packets.push_back(Packet::Close);
            let body = encode_payload(&mut packets, max_payload);
            proof! {
                assert(batch(seq![Packet::Close]) == body@);
                carry_body(posted(*posts), posted(*old(posts)), sent, seq![Packet::Close]);
            }
            post(posts, body).await?;
            return Ok(Flow::Ended);
        };
        let mut receipt = outgoing.append_to(&mut packets);
        proof! {
            owed(sent, seq![], had, taken(old(writer).queue), outgoing, packets@);
            had = had.push(outgoing);
        }
        #[cfg_attr(verus_only, verus_spec(invariant
            all_sent(packets@),
            taken(writer.queue) == had,
            extends(had, taken(old(writer).queue)),
            extends(posted(*posts), posted(*old(posts))),
            carry(since(posted(*posts), posted(*old(posts))), sent),
            sent + outs(packets@) + asked(receipt) == wire(since(had, taken(old(writer).queue))),
        ensures
            packets@.len() == 0,
        ))]
        while !packets.is_empty() {
            #[cfg_attr(verus_only, verus_spec(invariant
                all_sent(packets@),
                packets@.len() > 0,
                taken(writer.queue) == had,
                extends(had, taken(old(writer).queue)),
                sent + outs(packets@) + asked(receipt) == wire(since(had, taken(old(writer).queue))),
            ))]
            while packets.len() < MAX_BATCH && receipt.is_none() {
                let Some(outgoing) = writer.queue.try_next(pause) else {
                    break;
                };
                proof_decl! { let ghost before = packets@; }
                receipt = outgoing.append_to(&mut packets);
                proof! {
                    owed(sent, before, had, taken(old(writer).queue), outgoing, packets@);
                    had = had.push(outgoing);
                }
            }
            proof_decl! { let ghost before = packets@; }
            let body = encode_payload(&mut packets, max_payload);
            proof! {
                let now = before.take(before.len() - packets@.len());
                carry_body(posted(*posts), posted(*old(posts)), sent, now);
                assert(sent + outs(now) + outs(packets@) =~= sent + outs(before));
                sent = sent + outs(now);
            }
            post(posts, body).await?;
        }
        if let Some(receipt) = receipt {
            proof! {
                carry_receipt(posted(*posts), posted(*old(posts)), sent, receipt);
                assert(sent + outs(packets@) =~= sent);
                sent = sent + asked(Some(receipt));
            }
            posts.report(&writer.receipts_tx, receipt);
        }
    }
}

#[cfg_attr(verus_only, verus_verify)]
impl Outgoing {
    /// Adds a packet and the attachments that follow it, and returns the
    /// receipt that the message asks for.
    #[cfg_attr(verus_only, verus_spec(out => ensures
        final(packets)@ == old(packets)@ + self::packets(self),
        out == receipt(self),
    ))]
    pub(super) fn append_to(self, packets: &mut VecDeque<Packet>) -> Option<u64> {
        match self {
            Self::Pong(data) => {
                packets.push_back(Packet::Pong(data));
                None
            }
            Self::Message(message) => {
                packets.push_back(Packet::Message(ByteString::from(message.text)));
                proof_decl! { let ghost start = packets@; }
                #[cfg_attr(verus_only, verus_spec(attachments => invariant
                    packets@ =~= start + attachments.seq().take(attachments.index()).map_values(
                        |bytes: bytes::Bytes| Packet::Binary(bytes),
                    ),
                ))]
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

    use super::super::tests::{config, handshake, message};
    use super::super::{ClientMessage, ServerMessage, channels};
    use super::*;
    use crate::error::TerminalError;

    struct Rig {
        listener: TcpListener,
        http: (Gets, Posts),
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
            http: io::http(&config(&url), Some("1")).unwrap(),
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
        let (gets, posts) = (&mut rig.http.0, &mut rig.http.1);
        let result = tokio::select! {
            result = poll(gets, posts, 1000, rest, reader, writer, &pause) => result,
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
            let (gets, posts) = (&mut rig.http.0, &mut rig.http.1);
            let client = poll(gets, posts, 1000, rest, reader, writer, &pause);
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
        let client = write(&mut rig.http.1, 1000, &mut rig.writer, &pause);
        let both = async { tokio::join!(client, server) };
        let (flow, ()) = tokio::time::timeout(Duration::from_secs(5), both)
            .await
            .expect("the server got other bodies");
        assert!(matches!(flow, Ok(Flow::Ended)));
    }
}
