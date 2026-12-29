//! Reference server and Socket.IO helpers shared by integration tests and
//! benchmarks.

use std::path::Path;
use std::process::Stdio;
use std::time::Duration;

use sioc::prelude::*;
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::process::{Child, Command};
use url::Url;

#[derive(Debug, AckType, DeserializePayload)]
pub struct Total(pub u32);
#[derive(Debug, EventType, SerializePayload)]
#[sioc(event(ack = "Total"))]
pub struct Count;

/// Owns a reference server child, which exits once its stdin closes.
pub struct Server {
    child: Child,
    pub url: Url,
}

impl Server {
    /// Starts the server with `args`, such as `--upgrades`. `SIOC_SERVER`
    /// picks `python-socketio` or an old version from `package.json`, which
    /// runs on Node because it hangs on Bun.
    pub async fn start(args: &[&str]) -> Self {
        let root = Path::new(env!("CARGO_MANIFEST_DIR")).parent().unwrap();
        let command: &[&str] = match std::env::var("SIOC_SERVER").as_deref() {
            Err(_) => &["bun", "sioc/tests/fixtures/server.ts"],
            Ok("python-socketio") => &["uv", "run", "sioc/tests/fixtures/server.py"],
            Ok(_) => &["node", "sioc/tests/fixtures/server.ts"],
        };
        let mut child = Command::new(command[0])
            .args(&command[1..])
            .args(args)
            .current_dir(root)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        // The server prints its port once it listens on it.
        let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
        let port = tokio::time::timeout(Duration::from_secs(10), lines.next_line())
            .await
            .expect("the reference server listens within 10 seconds")
            .unwrap()
            .expect("the reference server prints its port");
        let url = Url::parse(&format!("http://127.0.0.1:{port}")).unwrap();
        Self { child, url }
    }

    pub async fn stop(mut self) {
        drop(self.child.stdin.take());
        let status = tokio::time::timeout(Duration::from_secs(10), self.child.wait())
            .await
            .expect("the reference server exits within 10 seconds")
            .unwrap();
        assert!(status.success());
    }

    /// Opens a client that reconnects after 50 milliseconds, to keep the
    /// reconnection tests short.
    pub fn client(&self, transport: Transport, capacity: usize) -> Client {
        let reconnection = ReconnectionConfig {
            delay: Duration::from_millis(50),
            delay_max: Duration::from_millis(50),
            ..Default::default()
        };
        ClientBuilder::new(self.url.clone())
            .transport(transport)
            .channels(capacity)
            .reconnection(Some(reconnection))
            .open()
            .unwrap()
    }
}

pub async fn connected(client: &Client, ns: &str) -> (SocketSender, SocketReceiver) {
    let (tx, mut rx) = client.connect(ns).unwrap();
    assert!(matches!(rx.recv().await, Some(ServerPacket::Connect(_))));
    (tx, rx)
}

/// Disconnects the namespace and waits until the client ends.
pub async fn finish(client: Client, tx: SocketSender, mut rx: SocketReceiver) {
    tx.disconnect();
    while rx.recv().await.is_some() {}
    client.join().await;
}
