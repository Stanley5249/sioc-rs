//! What passes between the manager, the engine and the server.
//!
//! A log is what a channel or connection carried so far. Only the functions in
//! `engine/io.rs` change one, as their contracts say.

use bytestring::ByteString;
use tokio::sync::{mpsc, watch};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;
use vstd::prelude::*;

use crate::engine::io::{Flow, Gets, Outgoing, Posts, Queue, Sink, Source};
use crate::engine::packet::{Packet, batch, parts};
use crate::engine::{ClientMessage, Config, ServerMessage};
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

pub assume_specification<T>[ <watch::Sender<T> as Clone>::clone ](tx: &watch::Sender<T>) -> watch::Sender<T>;

#[verifier::external_type_specification]
#[verifier::external_body]
pub struct ExInstant(Instant);

#[verifier::external_type_specification]
#[verifier::external_body]
pub struct ExCancellationToken(CancellationToken);

pub assume_specification[ CancellationToken::new ]() -> CancellationToken;

pub assume_specification[ CancellationToken::is_cancelled ](token: &CancellationToken) -> bool;

#[verifier::external_type_specification]
#[verifier::external_body]
pub(crate) struct ExGets(Gets);

#[verifier::external_type_specification]
#[verifier::external_body]
pub(crate) struct ExPosts(Posts);

#[verifier::external_type_specification]
#[verifier::external_body]
pub(crate) struct ExSink(Sink);

#[verifier::external_type_specification]
#[verifier::external_body]
pub(crate) struct ExSource(Source);

#[verifier::external_type_specification]
#[verifier::external_body]
pub(crate) struct ExQueue(Queue);

#[verifier::external_type_specification]
pub(crate) struct ExOutgoing(Outgoing);

#[verifier::external_type_specification]
pub(crate) struct ExFlow(Flow);

#[verifier::external_type_specification]
#[verifier::external_body]
pub(crate) struct ExConfig(Config);

/// The bodies that the server answered GETs with.
pub(crate) uninterp spec fn got(gets: Gets) -> Seq<ByteString>;

/// The bodies that the server answered, and the receipts reported between.
pub(crate) uninterp spec fn posted(posts: Posts) -> Seq<Post>;

/// The packets handed to a WebSocket, and the pings that ask for receipts.
pub(crate) uninterp spec fn fed(sink: Sink) -> Seq<Out>;

/// The packets read from a WebSocket.
pub(crate) uninterp spec fn received(source: Source) -> Seq<Packet>;

/// What the engine took from the manager, with the pongs.
pub(crate) uninterp spec fn taken(queue: Queue) -> Seq<Outgoing>;

/// What the engine handed to the manager.
pub(crate) uninterp spec fn delivered(tx: mpsc::Sender<ServerMessage>) -> Seq<ServerMessage>;

/// The pongs that the reader asked the writer to send.
pub(crate) uninterp spec fn offered(tx: mpsc::Sender<ByteString>) -> Seq<ByteString>;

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
pub(crate) open spec fn holds(body: ByteString, packets: Seq<Packet>) -> bool {
    let parts = parts(ns_text(body));
    &&& packets.len() == parts.len()
    &&& forall|i| 0 <= i < packets.len() ==> (#[trigger] packets[i]).is_read(parts[i])
}

/// Whether `packets` are `first` and then those of the bodies.
pub(crate) open spec fn arrive(packets: Seq<Packet>, first: Seq<Packet>, bodies: Seq<ByteString>) -> bool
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

pub(crate) proof fn arrive_body(all: Seq<Packet>, first: Seq<Packet>, bodies: Seq<ByteString>, body: ByteString, last: Seq<Packet>)
    requires
        arrive(all, first, bodies),
        holds(body, last),
    ensures
        arrive(all + last, first, bodies.push(body)),
{
    assert(bodies.push(body).drop_last() =~= bodies);
    assert(joined(all + last, all, last));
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
