//! The client behind a relay that cuts, stalls and splits its connections.
//!
//! A seed decides what the relay does and when, counted in bytes. The rest of
//! the timing is up to the system, so a seed gives similar runs and not equal
//! ones. A failing case names its seed.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use fastrand::Rng;
use futures_util::future::join_all;
use sioc::error::AckError;
use sioc::prelude::*;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinSet;
use url::Url;

use super::fixtures::{Server, Total};
use super::{CASE_TIMEOUT, CaseGuard, Item};

const SEEDS: std::ops::Range<u64> = 0..8;
const NAMESPACES: usize = 3;
const MARKS: u32 = 120;

#[derive(Debug, EventType, SerializePayload)]
#[sioc(event(ack = "Total"))]
struct Mark(u32);
#[derive(Debug, AckType, DeserializePayload)]
struct Seen(Vec<Vec<u32>>);
#[derive(Debug, EventType, SerializePayload)]
#[sioc(event(ack = "Seen"))]
struct Marks;

/// Relays connections to a server and harms them until it calms down.
struct Relay {
    url: Url,
    calm: Arc<AtomicBool>,
    _task: JoinSet<()>,
}

impl Relay {
    async fn start(server: &Url, seed: u64) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut url = server.clone();
        let port = listener.local_addr().unwrap().port();
        url.set_port(Some(port)).unwrap();
        let target = ("127.0.0.1", server.port().unwrap());
        let calm = Arc::new(AtomicBool::new(false));
        let is_calm = Arc::clone(&calm);
        let mut task = JoinSet::new();
        task.spawn(async move {
            let mut seeds = Rng::with_seed(seed);
            let mut connections = JoinSet::new();
            while let Ok((client, _)) = listener.accept().await {
                // Many runs in a row use up the ports of the system for a
                // while.
                let Ok(server) = TcpStream::connect(target).await else {
                    continue;
                };
                let (up, down) = (seeds.fork(), seeds.fork());
                let is_calm = Arc::clone(&is_calm);
                connections.spawn(async move {
                    let (from_client, to_client) = client.into_split();
                    let (from_server, to_server) = server.into_split();
                    // The first error drops both connections.
                    let _ = tokio::try_join!(
                        pump(from_client, to_server, up, &is_calm),
                        pump(from_server, to_client, down, &is_calm),
                    );
                });
            }
        });
        Self {
            url,
            calm,
            _task: task,
        }
    }
}

/// Copies one direction in small pieces, with a fault after every few
/// thousand bytes.
async fn pump(
    mut from: OwnedReadHalf,
    mut to: OwnedWriteHalf,
    mut rng: Rng,
    calm: &AtomicBool,
) -> std::io::Result<()> {
    let mut buffer = [0; 512];
    let mut healthy = rng.usize(1..12_000);
    loop {
        let piece = rng.usize(1..=buffer.len());
        let read = from.read(&mut buffer[..piece]).await?;
        if read == 0 {
            return to.shutdown().await;
        }
        healthy = healthy.saturating_sub(read);
        if healthy == 0 && !calm.load(Ordering::Relaxed) {
            healthy = rng.usize(1..12_000);
            match rng.u8(0..4) {
                0 | 1 => return Err(std::io::ErrorKind::ConnectionReset.into()),
                2 => tokio::time::sleep(Duration::from_millis(rng.u64(1..400))).await,
                // Only the heartbeat notices this one.
                _ => std::future::pending().await,
            }
        }
        to.write_all(&buffer[..read]).await?;
    }
}

/// What the client learned about its marks.
#[derive(Default)]
struct Fates {
    acked: Vec<u32>,
    unsent: Vec<u32>,
    lost: usize,
}

/// Waits for the fate of each mark, which a hung request would hold up.
async fn learn(handles: Vec<AckHandle<Total>>) -> Fates {
    let mut fates = Fates::default();
    for (seq, handle) in (0..).zip(handles) {
        match handle.await {
            Ok(ack) => {
                assert_eq!(ack.payload.0, seq);
                fates.acked.push(seq);
            }
            Err(AckError::NotSent) => fates.unsent.push(seq),
            Err(AckError::Lost) => fates.lost += 1,
            Err(error) => panic!("mark {seq}: {error}"),
        }
    }
    fates
}

/// Reads everything and returns the number of connections. Within each of
/// them no item is missing (A7), however slowly the application reads.
async fn read(mut rx: SocketReceiver, mut rng: Rng) -> usize {
    let (mut connections, mut next) = (0, 0);
    while let Some(packet) = rx.recv().await {
        match packet {
            ServerPacket::Connect(_) => (connections, next) = (connections + 1, 0),
            ServerPacket::Event(event) => {
                let item: Item = event_from_json(&event.payload).unwrap();
                assert_eq!(item.0, next);
                next += 1;
            }
        }
        if rng.u8(..) == 0 {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }
    connections
}

/// Returns how often the namespaces connected and how many marks got lost.
async fn scenario(server: &Url, transport: Transport, seed: u64) -> (usize, usize) {
    let relay = Relay::start(server, seed).await;
    let mut reconnection = ReconnectionConfig::default();
    reconnection.delay = Duration::from_millis(20);
    reconnection.delay_max = Duration::from_millis(20);
    let client = ClientBuilder::new(relay.url.clone())
        .transport(transport)
        .channels(4)
        .reconnection(Some(reconnection))
        .timeout(Some(Duration::from_secs(1)))
        .open()
        .unwrap();
    let names = join_all((0..NAMESPACES).map(async |i| {
        let connect = || {
            let ns = format!("/marks-{transport:?}-{seed}-{i}");
            let (tx, rx) = client.connect(ns).unwrap();
            let rng = Rng::with_seed(seed + i as u64);
            (tx, tokio::spawn(read(rx, rng)))
        };
        let (mut tx, reading) = connect();
        let mut readings = vec![reading];
        let mut handles = Vec::new();
        for seq in 0..MARKS {
            handles.push(tx.emit(Mark(seq)).await.unwrap());
        }
        if i == 0 {
            // A4 and A8: what is left goes out or fails, and the name is free.
            tx.disconnect();
            let (next, reading) = connect();
            tx = next;
            readings.push(reading);
        }
        (tx, readings, learn(handles).await)
    }))
    .await;

    // The client recovers on its own once the network does.
    relay.calm.store(true, Ordering::Relaxed);
    let mut lost = 0;
    let mut readers = Vec::new();
    for (tx, readings, fates) in names {
        let sockets = loop {
            if let Ok(ack) = tx.emit(Marks).await.unwrap().await {
                break ack.payload.0;
            }
        };
        // A2: in the order of `emit` on each connection, and none twice. The
        // server lists its sockets by age, so this holds for the whole list
        // even if an old socket got a mark late.
        let mut seen = sockets.concat();
        assert!(seen.is_sorted_by(|a, b| a < b), "{sockets:?}");
        // A5: what an ack or a failure says is true.
        for seq in &fates.acked {
            assert!(seen.contains(seq), "mark {seq} was acked but never came");
        }
        for seq in &fates.unsent {
            assert!(!seen.contains(seq), "mark {seq} came but counts as unsent");
        }
        seen.retain(|seq| !fates.acked.contains(seq));
        assert!(seen.len() <= fates.lost);
        lost += fates.lost;
        tx.disconnect();
        readers.extend(readings);
    }
    client.join().await;
    let connections = join_all(readers).await;
    (connections.into_iter().map(Result::unwrap).sum(), lost)
}

async fn survive(args: &[&str], transport: Transport) {
    let server = Server::start(args).await;
    let url = &server.url;
    let runs = join_all(SEEDS.map(async |seed| {
        let case = format!("{transport:?} transport, seed {seed}");
        let guard = CaseGuard(&case);
        let run = tokio::time::timeout(CASE_TIMEOUT, scenario(url, transport, seed))
            .await
            .unwrap_or_else(|_| panic!("{case}: hung for {CASE_TIMEOUT:?}"));
        std::mem::forget(guard);
        run
    }))
    .await;
    let connections: usize = runs.iter().map(|run| run.0).sum();
    let lost: usize = runs.iter().map(|run| run.1).sum();
    // Otherwise the relay did no harm and the test shows nothing.
    assert!(connections >= 2 * NAMESPACES * SEEDS.count());
    assert!(lost > 0);
    // A cut request can keep the JS server alive, so let Drop kill it.
    // Killing uv leaves its Python child with the test's output pipes.
    if std::env::var("SIOC_SERVER").as_deref() == Ok("python-socketio") {
        server.stop().await;
    }
}

#[tokio::test]
#[ignore = "requires bun; run just test-e2e"]
async fn a_websocket_survives_faults() {
    survive(&["--quick-pings"], Transport::WebSocket).await;
}

#[tokio::test]
#[ignore = "requires bun; run just test-e2e"]
async fn polling_survives_faults() {
    survive(&["--quick-pings"], Transport::Polling).await;
}

#[tokio::test]
#[ignore = "requires bun; run just test-e2e"]
async fn an_upgrade_survives_faults() {
    survive(&["--quick-pings", "--upgrades"], Transport::Polling).await;
}
