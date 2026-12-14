//! WebSocket ack throughput against the Bun reference server.

#[path = "../tests/fixtures/mod.rs"]
mod fixtures;

use std::collections::VecDeque;
use std::time::{Duration, Instant};

use criterion::{
    BenchmarkId, Criterion, SamplingMode, Throughput, criterion_group, criterion_main,
};
use sioc::prelude::{AckHandle, SocketSender, Transport};
use tokio::runtime::Builder;

use self::fixtures::{Count, Total};

const REQUESTS: u64 = 256;

fn pipelined_acks(c: &mut Criterion) {
    let runtime = Builder::new_current_thread().enable_all().build().unwrap();
    let mut group = c.benchmark_group("pipelined_acks");
    group
        .throughput(Throughput::Elements(REQUESTS))
        .sampling_mode(SamplingMode::Flat)
        .sample_size(20);
    for window in [1, 64] {
        let mut session = None;
        // Criterion invokes the closure only for selected cases. Reuse the
        // connection across warmup and measurement, then close it once.
        group.bench_function(BenchmarkId::from_parameter(window), |b| {
            let (_, _, tx, _) = session.get_or_insert_with(|| {
                runtime.block_on(async {
                    let server = fixtures::Server::start(&[]).await;
                    let client = server.client(Transport::WebSocket, window);
                    let (tx, rx) = fixtures::connected(&client, "/").await;
                    (server, client, tx, rx)
                })
            });
            b.iter_custom(|iterations| {
                let count = usize::try_from(iterations * REQUESTS).unwrap();
                runtime.block_on(async {
                    let start = Instant::now();
                    tokio::time::timeout(Duration::from_secs(60), pipeline(tx, window, count))
                        .await
                        .unwrap();
                    start.elapsed()
                })
            });
        });
        if let Some((server, client, tx, rx)) = session {
            runtime.block_on(async {
                fixtures::finish(client, tx, rx).await;
                server.stop().await;
            });
        }
    }
}

/// Keep at most `window` requests outstanding and check every reply.
async fn pipeline(tx: &SocketSender, window: usize, count: usize) {
    let mut pending = VecDeque::<AckHandle<Total>>::with_capacity(window);
    for _ in 0..count {
        if pending.len() == window {
            let ack = pending.pop_front().unwrap();
            assert_eq!(ack.await.unwrap().payload.0, 0);
        }
        pending.push_back(tx.emit(Count).await.unwrap());
    }
    for ack in pending {
        assert_eq!(ack.await.unwrap().payload.0, 0);
    }
}

criterion_group!(benches, pipelined_acks);
criterion_main!(benches);
