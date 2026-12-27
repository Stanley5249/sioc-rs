//! What passes between the manager, the engine and the server.
//!
//! A log is what a channel or connection carried so far. Only the functions in
//! `engine/io.rs` change one, as their contracts say.

use std::pin::Pin;

use bytestring::ByteString;
use tokio::sync::{mpsc, watch};
use tokio::time::Instant;
use tokio_tungstenite::tungstenite::protocol::CloseFrame;
use tokio_tungstenite::tungstenite::protocol::frame::Frame as RawFrame;
use tokio_tungstenite::tungstenite::{self, Message as Frame, Utf8Bytes};
use tokio_util::task::AbortOnDropHandle;
use vstd::future::*;
use vstd::prelude::*;

use crate::engine::io::{Http, Ports, Socket};
use crate::engine::packet::{Packet, batch, parts};
use crate::engine::session::{Out, Session};
use crate::engine::{ClientMessage, Config, Connector, ServerMessage, Transport};
use crate::error::SessionError;
use crate::spec::outside::{ns_text, packed};
use crate::spec::protocol::engineio::{Answer, Request, Requests};

verus! {

#[verifier::external_type_specification]
#[verifier::external_body]
#[verifier::reject_recursive_types(T)]
pub struct ExSender<T>(mpsc::Sender<T>);

#[verifier::external_type_specification]
#[verifier::external_body]
#[verifier::reject_recursive_types(T)]
pub struct ExWatch<T>(watch::Sender<T>);

#[verifier::external_type_specification]
#[verifier::external_body]
#[verifier::reject_recursive_types(T)]
pub struct ExReceiver<T>(mpsc::Receiver<T>);

#[verifier::external_type_specification]
#[verifier::external_body]
#[verifier::reject_recursive_types(T)]
pub struct ExWatchReceiver<T>(watch::Receiver<T>);

/// `Semaphore::MAX_PERMITS`.
pub open spec fn max_capacity() -> usize {
    usize::MAX / 8
}

pub assume_specification<T>[ mpsc::channel::<T> ](capacity: usize) -> (out: (mpsc::Sender<T>, mpsc::Receiver<T>))
    requires
        0 < capacity <= max_capacity(),
    ensures
        sent(out.0) == Seq::<T>::empty(),
        taken(out.1) == Seq::<T>::empty(),
;

pub assume_specification<T>[ watch::channel::<T> ](init: T) -> (out: (watch::Sender<T>, watch::Receiver<T>))
    ensures
        shared_value(out.0) == init,
;

/// What the receivers see.
pub uninterp spec fn shared_value<T>(tx: watch::Sender<T>) -> T;

#[verifier::external_type_specification]
#[verifier::external_body]
pub struct ExInstant(Instant);

pub assume_specification[ <url::Url as Clone>::clone ](url: &url::Url) -> url::Url;

pub assume_specification[ <reqwest::Client as Clone>::clone ](client: &reqwest::Client) -> reqwest::Client;

#[verifier::external_type_specification]
#[verifier::external_body]
pub(crate) struct ExSocket(Socket);

#[verifier::external_type_specification]
#[verifier::external_body]
pub(crate) struct ExHttp(Http);

#[verifier::external_type_specification]
#[verifier::external_body]
#[verifier::reject_recursive_types(T)]
pub struct ExTask<T>(AbortOnDropHandle<T>);

#[verifier::external_type_specification]
#[verifier::external_body]
pub struct ExJoinError(tokio::task::JoinError);

#[verifier::external_type_specification]
#[verifier::external_body]
pub struct ExUtf8Error(core::str::Utf8Error);

#[verifier::external_type_specification]
pub struct ExFrame(Frame);

#[verifier::external_type_specification]
#[verifier::external_body]
pub struct ExUtf8Bytes(Utf8Bytes);

#[verifier::external_type_specification]
#[verifier::external_body]
pub struct ExCloseFrame(CloseFrame);

#[verifier::external_type_specification]
#[verifier::external_body]
pub struct ExRawFrame(RawFrame);

#[verifier::external_type_specification]
#[verifier::external_body]
pub struct ExTungsteniteError(tungstenite::Error);

pub assume_specification[ <Utf8Bytes as From<String>>::from ](text: String) -> (out: Utf8Bytes)
    ensures
        out == to_utf8(text@),
;

pub assume_specification[ <SessionError as From<tungstenite::Error>>::from ](error: tungstenite::Error) -> SessionError;

pub assume_specification[ <ByteString as TryFrom<bytes::Bytes>>::try_from ](body: bytes::Bytes) -> (out: Result<
    ByteString,
    <ByteString as TryFrom<bytes::Bytes>>::Error,
>)
    ensures
        out is Ok ==> ns_text(out->Ok_0) == decoded(body),
        is_text(body) ==> out is Ok,
;

/// The bytes are UTF-8.
pub uninterp spec fn is_text(bytes: bytes::Bytes) -> bool;

pub assume_specification[ <bytes::Bytes as From<Utf8Bytes>>::from ](text: Utf8Bytes) -> (out: bytes::Bytes)
    ensures
        is_text(out) && decoded(out) == utf8(text),
;

#[verifier::external_type_specification]
#[verifier::external_body]
#[verifier::reject_recursive_types(T)]
pub struct ExPending<T>(core::future::Pending<T>);

/// Nothing comes after it.
pub assume_specification<T>[ core::future::pending::<T> ]() -> (out: core::future::Pending<T>)
    ensures
        !out.awaited(),
;

/// The server wants TLS.
pub open spec fn is_secure(scheme: Seq<char>) -> bool {
    scheme == "https"@ || scheme == "wss"@
}

pub assume_specification<T>[ Box::<T>::pin ](value: T) -> Pin<Box<T>>;

#[verifier::external_type_specification]
#[verifier::external_body]
#[verifier::reject_recursive_types(F)]
pub struct ExTimeout<F>(tokio::time::Timeout<F>);

pub assume_specification<F: IntoFuture>[ tokio::time::timeout::<F> ](limit: core::time::Duration, future: F) -> tokio::time::Timeout<F::IntoFuture>;

#[verifier::external_type_specification]
pub(crate) struct ExConfig(Config);

#[verifier::external_type_specification]
#[verifier::external_body]
pub(crate) struct ExConnector(Connector);

#[verifier::external_type_specification]
pub struct ExTransport(Transport);

#[verifier::external_type_specification]
#[verifier::external_body]
pub struct ExUrl(url::Url);

#[verifier::external_type_specification]
#[verifier::external_body]
pub struct ExClient(reqwest::Client);

/// The bodies that the server answered GETs with.
pub(crate) uninterp spec fn got(http: Http) -> Seq<bytes::Bytes>;

/// The bodies that went out as POSTs.
pub(crate) uninterp spec fn posted(http: Http) -> Seq<Seq<char>>;

/// Whether a GET waits for its answer.
pub(crate) uninterp spec fn getting(http: Http) -> bool;

pub(crate) uninterp spec fn posting(http: Http) -> bool;

/// How many WebSockets the session opened on the side (EIO-C5).
pub(crate) uninterp spec fn probes(http: Http) -> nat;

/// Whether a WebSocket answered the probe.
pub(crate) uninterp spec fn probed(http: Http) -> bool;

/// What the session asked, as the Engine.IO rules see it.
pub(crate) open spec fn requests(http: Http) -> Requests {
    Requests { getting: getting(http), posting: posting(http), probes: probes(http), probed: probed(http) }
}

/// The frames handed to a WebSocket.
pub(crate) uninterp spec fn fed(socket: Socket) -> Seq<Frame>;

/// Whether all of them left the client.
pub(crate) uninterp spec fn flushed(socket: Socket) -> bool;

/// The frames read from a WebSocket.
pub(crate) uninterp spec fn frames(socket: Socket) -> Seq<Frame>;

/// What the engine took from the manager.
pub uninterp spec fn taken<T>(rx: mpsc::Receiver<T>) -> Seq<T>;

/// What this end handed to the other.
pub uninterp spec fn sent<T>(tx: mpsc::Sender<T>) -> Seq<T>;

/// Whether the other end dropped it, so nothing arrives any more.
pub(crate) uninterp spec fn gone<T>(tx: mpsc::Sender<T>) -> bool;

/// The receipts reported to the manager.
pub(crate) uninterp spec fn reported(tx: watch::Sender<u64>) -> Seq<u64>;

/// The text of a WebSocket frame.
pub uninterp spec fn utf8(text: Utf8Bytes) -> Seq<char>;

pub uninterp spec fn to_utf8(text: Seq<char>) -> Utf8Bytes;

/// The text in the body of an HTTP response.
pub uninterp spec fn decoded(body: bytes::Bytes) -> Seq<char>;

/// How a ping carries a receipt.
pub(crate) uninterp spec fn asking(receipt: u64) -> bytes::Bytes;

/// The receipt that a pong answers.
pub(crate) uninterp spec fn receipt_of(pong: bytes::Bytes) -> Option<u64>;

/// Whether the deadline is a window after some time during the last call.
pub(crate) uninterp spec fn renewed(deadline: Instant, window: core::time::Duration) -> bool;

/// How it goes over a WebSocket. A close frame follows Close.
pub(crate) open spec fn frame(out: Out) -> Seq<Frame> {
    match out {
        Out::Receipt(receipt) => seq![Frame::Ping(asking(receipt))],
        Out::Packet(Packet::Binary(bytes)) => seq![Frame::Binary(bytes)],
        Out::Packet(Packet::Close) => seq![Frame::Text(to_utf8(Packet::Close.text())), Frame::Close(None)],
        Out::Packet(packet) => seq![Frame::Text(to_utf8(packet.text()))],
    }
}

/// Whether a client may say it.
pub(crate) open spec fn is_said(out: Out) -> bool {
    match out {
        Out::Packet(packet) => packet.is_sent(),
        Out::Receipt(_) => true,
    }
}

pub(crate) open spec fn framed(outs: Seq<Out>) -> Seq<Frame>
    decreases outs.len(),
{
    if outs.len() == 0 { Seq::empty() } else { framed(outs.drop_last()) + frame(outs.last()) }
}

/// The packets arrive in order. A Pong can be unsolicited or superseded, so not every Pong is reported.
pub(crate) open spec fn tell(frames: Seq<Frame>, packets: Seq<Packet>, receipts: Seq<u64>) -> bool
    decreases frames.len(),
{
    if frames.len() == 0 {
        packets.len() == 0 && receipts.len() == 0
    } else {
        let before = frames.drop_last();
        match frames.last() {
            Frame::Text(text) => {
                packets.len() > 0 && packets.last().is_read(utf8(text)) && tell(before, packets.drop_last(), receipts)
            },
            Frame::Binary(bytes) => {
                packets.len() > 0 && packets.last() == Packet::Binary(bytes) && tell(before, packets.drop_last(), receipts)
            },
            Frame::Pong(data) => match receipt_of(data) {
                Some(receipt) => {
                    tell(before, packets, receipts) || (receipts.len() > 0 && receipts.last() == receipt && tell(before, packets, receipts.drop_last()))
                },
                None => tell(before, packets, receipts),
            },
            _ => tell(before, packets, receipts),
        }
    }
}

pub(crate) open spec fn outs(packets: Seq<Packet>) -> Seq<Out> {
    packets.map_values(|packet: Packet| Out::Packet(packet))
}

pub(crate) open spec fn asked(receipt: Option<u64>) -> Seq<Out> {
    match receipt {
        Some(receipt) => seq![Out::Receipt(receipt)],
        None => Seq::empty(),
    }
}

/// P4 for sending: the attachments directly follow their packet.
pub(crate) open spec fn message(message: ClientMessage) -> Seq<Packet> {
    seq![Packet::Message(packed(message.text@))] + message.attachments@.map_values(
        |bytes: bytes::Bytes| Packet::Binary(bytes),
    )
}

/// What a session has to say, in this order.
pub(crate) enum Work {
    Message(ClientMessage),
    Pong(ByteString),
    Upgrade,
    Close,
}

pub(crate) open spec fn packets(work: Work) -> Seq<Packet> {
    match work {
        Work::Message(m) => message(m),
        Work::Pong(data) => seq![Packet::Pong(data)],
        Work::Upgrade => seq![Packet::Upgrade],
        Work::Close => seq![Packet::Close],
    }
}

pub(crate) open spec fn receipt(work: Work) -> Option<u64> {
    match work {
        Work::Message(m) => m.receipt,
        _ => None,
    }
}

/// The part of the work that the manager gave.
pub(crate) open spec fn messages(work: Seq<Work>) -> Seq<ClientMessage>
    decreases work.len(),
{
    if work.len() == 0 {
        Seq::empty()
    } else {
        messages(work.drop_last()) + match work.last() {
            Work::Message(m) => seq![m],
            _ => Seq::empty(),
        }
    }
}

/// What a session read, was to say, and said.
pub(crate) struct Log {
    pub read: Seq<Packet>,
    pub work: Seq<Work>,
    pub out: Seq<Out>,
}

pub(crate) fn new_log() -> (out: Ghost<Log>)
    ensures
        out@ == (Log { read: seq![], work: seq![], out: seq![] }),
{
    Ghost(Log { read: seq![], work: seq![], out: seq![] })
}

pub(crate) proof fn one_more(work: Seq<Work>, next: Work)
    ensures
        wire(work.push(next)) == wire(work) + outs(packets(next)) + asked(receipt(next)),
        messages(work.push(next)) == messages(work) + match next { Work::Message(m) => seq![m], _ => seq![] },
{
    assert(work.push(next).drop_last() =~= work);
}

/// All that the server gets for the work.
pub(crate) open spec fn wire(work: Seq<Work>) -> Seq<Out>
    decreases work.len(),
{
    if work.len() == 0 {
        Seq::empty()
    } else {
        wire(work.drop_last()) + outs(packets(work.last())) + asked(receipt(work.last()))
    }
}

pub(crate) open spec fn joined<T>(all: Seq<T>, before: Seq<T>, last: Seq<T>) -> bool {
    all == before + last
}

/// Whether the POSTs carry exactly the packets of `out`, in order.
pub(crate) open spec fn carry(posts: Seq<Seq<char>>, out: Seq<Out>) -> bool
    decreases out.len(),
{
    if out.len() == 0 {
        posts.len() == 0
    } else if out.last() is Receipt {
        carry(posts, out.drop_last())
    } else {
        exists|before: Seq<Out>, packets: Seq<Packet>| {
            &&& #[trigger] joined(out, before, outs(packets)) && packets.len() > 0
            &&& posts.len() > 0 && posts.last() == batch(packets) && carry(posts.drop_last(), before)
        }
    }
}

/// Whether the body of a GET holds these packets.
pub(crate) open spec fn holds(body: bytes::Bytes, packets: Seq<Packet>) -> bool {
    let parts = parts(decoded(body));
    &&& packets.len() == parts.len()
    &&& forall|i| 0 <= i < packets.len() ==> (#[trigger] packets[i]).is_read(parts[i])
}

/// Whether `packets` are `first` and then those of the bodies.
pub(crate) open spec fn arrive(packets: Seq<Packet>, first: Seq<Packet>, bodies: Seq<bytes::Bytes>) -> bool
    decreases bodies.len(),
{
    if bodies.len() == 0 {
        packets == first
    } else {
        exists|before: Seq<Packet>, last: Seq<Packet>| {
            #[trigger] joined(packets, before, last) && arrive(before, first, bodies.drop_last()) && holds(bodies.last(), last)
        }
    }
}

/// What the manager gets for the packets.
pub(crate) open spec fn given(packets: Seq<Packet>) -> Seq<ServerMessage>
    decreases packets.len(),
{
    if packets.len() == 0 {
        Seq::empty()
    } else {
        given(packets.drop_last()) + match packets.last() {
            Packet::Message(text) => seq![ServerMessage::Text(text)],
            Packet::Binary(bytes) => seq![ServerMessage::Binary(bytes)],
            _ => Seq::empty(),
        }
    }
}

/// The message that waits for room at the manager.
pub(crate) open spec fn waiting(inbox: Option<ServerMessage>) -> Seq<ServerMessage> {
    match inbox {
        Some(message) => seq![message],
        None => Seq::empty(),
    }
}

/// Every packet read went to the manager or waits for room there, unless it is
/// gone, and every message of the manager went into the session.
pub(crate) open spec fn linked(session: Session, ports: Ports) -> bool {
    &&& gone(ports.server_tx) || sent(ports.server_tx) + waiting(session.waits()) == given(session.log().read)
    &&& taken(ports.client_rx) == messages(session.log().work)
}

/// The next body takes `packets`.
pub(crate) proof fn carry_body(posts: Seq<Seq<char>>, out: Seq<Out>, packets: Seq<Packet>)
    requires
        carry(posts, out),
        packets.len() > 0,
    ensures
        carry(posts.push(batch(packets)), out + outs(packets)),
{
    assert(joined(out + outs(packets), out, outs(packets)));
    assert(posts.push(batch(packets)).drop_last() =~= posts);
}

pub(crate) proof fn arrive_body(all: Seq<Packet>, first: Seq<Packet>, bodies: Seq<bytes::Bytes>, body: bytes::Bytes, last: Seq<Packet>)
    requires
        arrive(all, first, bodies),
        holds(body, last),
    ensures
        arrive(all + last, first, bodies.push(body)),
{
    assert(bodies.push(body).drop_last() =~= bodies);
    assert(joined(all + last, all, last));
}

} // verus!
