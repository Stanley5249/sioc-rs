//! What passes between the manager, the engine and the server.
//!
//! A log is what a channel or connection carried so far. Only the functions in
//! `engine/io.rs` change one, as their contracts say.

use std::pin::Pin;

use bytestring::ByteString;
use futures_util::future::{Either, Select, select};
use tokio::sync::{mpsc, watch};
use tokio::time::Instant;
use tokio_tungstenite::tungstenite::protocol::CloseFrame;
use tokio_tungstenite::tungstenite::protocol::frame::Frame as RawFrame;
use tokio_tungstenite::tungstenite::{self, Message as Frame, Utf8Bytes};
use tokio_util::sync::CancellationToken;
use tokio_util::task::AbortOnDropHandle;
use vstd::future::*;
use vstd::prelude::*;

use crate::engine::io::{Gets, Outgoing, Posts, Queue, Sink, Source};
use crate::engine::packet::{Packet, batch, parts};
use crate::engine::{ClientMessage, Config, Connector, ServerMessage, Transport};
use crate::error::SessionError;
use crate::spec::outside::{ns_text, packed};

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

/// Tokio allows an eighth of `usize::MAX`, here on 32 bits.
pub open spec fn max_capacity() -> usize {
    0x1fff_ffff
}

pub assume_specification<T>[ mpsc::channel::<T> ](capacity: usize) -> (out: (mpsc::Sender<T>, mpsc::Receiver<T>))
    requires
        0 < capacity <= max_capacity(),
    ensures
        sent(out.0) == Seq::<T>::empty(),
;

pub assume_specification<T>[ watch::channel::<T> ](init: T) -> (watch::Sender<T>, watch::Receiver<T>);

#[verifier::external_type_specification]
#[verifier::external_body]
pub struct ExInstant(Instant);

#[verifier::external_type_specification]
#[verifier::external_body]
pub struct ExCancellationToken(CancellationToken);

pub assume_specification[ CancellationToken::new ]() -> CancellationToken;

pub assume_specification[ CancellationToken::cancel ](token: &CancellationToken);

pub assume_specification[ CancellationToken::is_cancelled ](token: &CancellationToken) -> bool;

pub assume_specification[ <url::Url as Clone>::clone ](url: &url::Url) -> url::Url;

pub assume_specification[ <reqwest::Client as Clone>::clone ](client: &reqwest::Client) -> reqwest::Client;

#[verifier::external_type_specification]
#[verifier::external_body]
pub(crate) struct ExSink(Sink);

#[verifier::external_type_specification]
#[verifier::external_body]
pub(crate) struct ExSource(Source);

#[verifier::external_type_specification]
pub(crate) struct ExQueue(Queue);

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
#[verifier::reject_recursive_types(A)]
#[verifier::reject_recursive_types(B)]
pub struct ExSelect<A, B>(Select<A, B>);

#[verifier::external_type_specification]
pub struct ExEither<A, B>(Either<A, B>);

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

/// What is boxed.
pub uninterp spec fn unboxed<T>(boxed: Pin<Box<T>>) -> T;

pub assume_specification<T>[ Box::<T>::pin ](value: T) -> (out: Pin<Box<T>>)
    ensures
        unboxed(out) == value,
;

/// Boxing a future changes nothing about it.
pub broadcast axiom fn boxed_future<F: Future>(boxed: Pin<Box<F>>)
    ensures
        #![trigger boxed.awaited()]
        #![trigger FutureSpec::view(&boxed)]
        boxed.awaited() ==> unboxed(boxed).awaited(),
        boxed.obeys_future_laws() == unboxed(boxed).obeys_future_laws(),
        FutureSpec::view(&boxed) == unboxed(boxed)@,
;

#[verifier::external_type_specification]
#[verifier::external_body]
#[verifier::reject_recursive_types(F)]
pub struct ExTimeout<F>(tokio::time::Timeout<F>);

/// The future that a value turns into, which is itself for a future.
pub uninterp spec fn into_future<F: IntoFuture>(future: F) -> F::IntoFuture;

pub broadcast axiom fn into_itself<F: Future>(future: F)
    ensures
        #[trigger] into_future::<F>(future) == future,
;

pub assume_specification<F: IntoFuture>[ tokio::time::timeout_at::<F> ](deadline: Instant, future: F) -> (out: tokio::time::Timeout<F::IntoFuture>)
    ensures
        out.obeys_future_laws(),
        out.awaited() && out@ is Ok ==> {
            &&& into_future(future).awaited()
            &&& into_future(future).obeys_future_laws() ==> out@->Ok_0 == into_future(future)@
        },
;

/// The first to end, and the other as it is then.
pub assume_specification<A: Future + Unpin, B: Future + Unpin>[ select::<A, B> ](a: A, b: B) -> (out: Select<A, B>)
    ensures
        out.obeys_future_laws(),
        out.awaited() ==> match out@ {
            Either::Left((out, rest)) => {
                &&& a.awaited() && (a.obeys_future_laws() ==> out == a@)
                &&& (rest.awaited() ==> b.awaited()) && rest@ == b@
                &&& rest.obeys_future_laws() == b.obeys_future_laws()
            },
            Either::Right((out, rest)) => {
                &&& b.awaited() && (b.obeys_future_laws() ==> out == b@)
                &&& (rest.awaited() ==> a.awaited()) && rest@ == a@
                &&& rest.obeys_future_laws() == a.obeys_future_laws()
            },
        },
;

#[verifier::external_type_specification]
pub(crate) struct ExOutgoing(Outgoing);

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
pub(crate) uninterp spec fn got(gets: Gets) -> Seq<bytes::Bytes>;

/// The bodies that the server took, and the receipts reported between.
pub(crate) uninterp spec fn posted(posts: Posts) -> Seq<Post>;

/// The frames handed to a WebSocket.
pub(crate) uninterp spec fn fed(sink: Sink) -> Seq<Frame>;

/// The frames read from a WebSocket.
pub(crate) uninterp spec fn frames(source: Source) -> Seq<Frame>;

/// What the engine took from the manager, with the pongs.
pub(crate) uninterp spec fn taken(queue: Queue) -> Seq<Outgoing>;

/// What this end handed to the other.
pub uninterp spec fn sent<T>(tx: mpsc::Sender<T>) -> Seq<T>;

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

pub(crate) open spec fn took(new: Queue, old: Queue, out: Option<Outgoing>) -> bool {
    taken(new) == match out {
        Some(outgoing) => taken(old).push(outgoing),
        None => taken(old),
    }
}

/// Whether the deadline is a window after some time during the last call.
pub(crate) uninterp spec fn renewed(deadline: Instant, window: core::time::Duration) -> bool;

pub(crate) enum Post {
    Body(Seq<char>),
    Receipt(u64),
}

/// One thing on the way to the server.
pub(crate) enum Out {
    Packet(Packet),
    /// A request for a receipt of everything before it.
    Receipt(u64),
}

/// How it goes over a WebSocket.
pub(crate) open spec fn frame(out: Out) -> Frame {
    match out {
        Out::Receipt(receipt) => Frame::Ping(asking(receipt)),
        Out::Packet(Packet::Binary(bytes)) => Frame::Binary(bytes),
        Out::Packet(packet) => Frame::Text(to_utf8(packet.text())),
    }
}

pub(crate) open spec fn framed(outs: Seq<Out>) -> Seq<Frame> {
    outs.map_values(|out: Out| frame(out))
}

/// Whether the frames carry exactly these packets and receipts, in order.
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
                    receipts.len() > 0 && receipts.last() == receipt && tell(before, packets, receipts.drop_last())
                },
                None => tell(before, packets, receipts),
            },
            _ => tell(before, packets, receipts),
        }
    }
}

/// What the client read since `start`.
pub(crate) open spec fn told(source: Source, start: Source, packets: Seq<Packet>, receipts: Seq<u64>) -> bool {
    &&& extends(frames(source), frames(start))
    &&& tell(since(frames(source), frames(start)), packets, receipts)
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

pub(crate) open spec fn packets(outgoing: Outgoing) -> Seq<Packet> {
    match outgoing {
        Outgoing::Pong(data) => seq![Packet::Pong(data)],
        Outgoing::Message(m) => message(m),
    }
}

pub(crate) open spec fn receipt(outgoing: Outgoing) -> Option<u64> {
    match outgoing {
        Outgoing::Pong(_) => None,
        Outgoing::Message(m) => m.receipt,
    }
}

/// All that the server gets for what the engine took.
pub(crate) open spec fn wire(taken: Seq<Outgoing>) -> Seq<Out>
    decreases taken.len(),
{
    if taken.len() == 0 {
        Seq::empty()
    } else {
        wire(taken.drop_last()) + outs(packets(taken.last())) + asked(receipt(taken.last()))
    }
}

pub(crate) open spec fn joined<T>(all: Seq<T>, before: Seq<T>, last: Seq<T>) -> bool {
    all == before + last
}

/// Whether the posts carry exactly `out`, in order.
pub(crate) open spec fn carry(posts: Seq<Post>, out: Seq<Out>) -> bool
    decreases posts.len(),
{
    if posts.len() == 0 {
        out.len() == 0
    } else {
        match posts.last() {
            Post::Receipt(receipt) => {
                out.len() > 0 && out.last() == Out::Receipt(receipt) && carry(posts.drop_last(), out.drop_last())
            },
            Post::Body(body) => exists|before: Seq<Out>, packets: Seq<Packet>| {
                #[trigger] joined(out, before, outs(packets)) && body == batch(packets) && carry(posts.drop_last(), before)
            },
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

/// The pongs that the packets ask for.
pub(crate) open spec fn pongs(packets: Seq<Packet>) -> Seq<ByteString>
    decreases packets.len(),
{
    if packets.len() == 0 {
        Seq::empty()
    } else {
        pongs(packets.drop_last()) + match packets.last() {
            Packet::Ping(data) => seq![data],
            _ => Seq::empty(),
        }
    }
}

/// `new` goes on from `old`.
pub(crate) open spec fn extends<T>(new: Seq<T>, old: Seq<T>) -> bool {
    old.len() <= new.len() && new.take(old.len() as int) == old
}

/// What `new` adds to `old`.
pub(crate) open spec fn since<T>(new: Seq<T>, old: Seq<T>) -> Seq<T> {
    new.skip(old.len() as int)
}

pub(crate) proof fn wire_grows(taken: Seq<Outgoing>, next: Outgoing)
    ensures
        wire(taken.push(next)) == wire(taken) + outs(packets(next)) + asked(receipt(next)),
{
    assert(taken.push(next).drop_last() =~= taken);
}

/// The next body takes `packets`.
pub(crate) proof fn carry_body(posts: Seq<Post>, start: Seq<Post>, out: Seq<Out>, packets: Seq<Packet>)
    requires
        extends(posts, start),
        carry(since(posts, start), out),
    ensures
        extends(posts.push(Post::Body(batch(packets))), start),
        carry(since(posts.push(Post::Body(batch(packets))), start), out + outs(packets)),
{
    let body = Post::Body(batch(packets));
    pushed(posts, start, body);
    assert(joined(out + outs(packets), out, outs(packets)));
}

pub(crate) proof fn carry_receipt(posts: Seq<Post>, start: Seq<Post>, out: Seq<Out>, receipt: u64)
    requires
        extends(posts, start),
        carry(since(posts, start), out),
    ensures
        extends(posts.push(Post::Receipt(receipt)), start),
        carry(since(posts.push(Post::Receipt(receipt)), start), out + asked(Some(receipt))),
{
    pushed(posts, start, Post::Receipt(receipt));
    assert((out + asked(Some(receipt))).drop_last() =~= out);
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

/// What one more frame adds to every account of the frames before it.
pub(crate) proof fn read_more(new: Source, old: Source, frame: Frame)
    requires
        frames(new) == frames(old).push(frame),
    ensures
        forall|start: Source, packets: Seq<Packet>, receipts: Seq<u64>| #[trigger]
            told(old, start, packets, receipts) ==> match frame {
                Frame::Text(text) => forall|packet: Packet| #[trigger]
                    packet.is_read(utf8(text)) ==> told(new, start, packets.push(packet), receipts),
                Frame::Binary(bytes) => told(new, start, packets.push(Packet::Binary(bytes)), receipts),
                Frame::Pong(data) => match receipt_of(data) {
                    Some(receipt) => told(new, start, packets, receipts.push(receipt)),
                    None => told(new, start, packets, receipts),
                },
                _ => told(new, start, packets, receipts),
            },
{
    assert forall|start: Source, packets: Seq<Packet>, receipts: Seq<u64>| #[trigger]
        told(old, start, packets, receipts) implies match frame {
        Frame::Text(text) => forall|packet: Packet| #[trigger]
            packet.is_read(utf8(text)) ==> told(new, start, packets.push(packet), receipts),
        Frame::Binary(bytes) => told(new, start, packets.push(Packet::Binary(bytes)), receipts),
        Frame::Pong(data) => match receipt_of(data) {
            Some(receipt) => told(new, start, packets, receipts.push(receipt)),
            None => told(new, start, packets, receipts),
        },
        _ => told(new, start, packets, receipts),
    } by {
        pushed(frames(old), frames(start), frame);
        assert forall|packet: Packet| (#[trigger] packets.push(packet)).drop_last() == packets by {
            assert(packets.push(packet).drop_last() =~= packets);
        }
        assert forall|receipt: u64| (#[trigger] receipts.push(receipt)).drop_last() == receipts by {
            assert(receipts.push(receipt).drop_last() =~= receipts);
        }
    }
}

pub(crate) proof fn told_none(source: Source)
    ensures
        told(source, source, seq![], seq![]),
{
    assert(frames(source).take(frames(source).len() as int) =~= frames(source));
}

pub(crate) proof fn pushed<T>(new: Seq<T>, old: Seq<T>, item: T)
    requires
        extends(new, old),
    ensures
        extends(new.push(item), old),
        since(new.push(item), old) == since(new, old).push(item),
        since(new.push(item), old).drop_last() == since(new, old),
{
    assert(since(new.push(item), old) =~= since(new, old).push(item));
    assert(since(new.push(item), old).drop_last() =~= since(new, old));
    assert(new.push(item).take(old.len() as int) =~= new.take(old.len() as int));
}

} // verus!
