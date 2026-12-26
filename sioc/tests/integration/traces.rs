//! Checks a trace of a real server against the protocol rules of
//! `docs/protocol.md`, the way `sioc/src/spec/protocol/socketio.rs` states
//! them. `just trace-e2e` runs the end-to-end tests with `SIOC_TRACE`, which
//! makes the reference server write one JSON line for each Engine.IO packet,
//! and then runs this check. What a server does beyond the rules must be in its
//! profile in `docs/profiles/`, and is listed in [`profile`].

use std::collections::{BTreeMap, HashMap};

use serde_json::Value;

#[derive(Clone, Copy, Debug, PartialEq)]
enum View {
    Idle,
    Asked,
    Joined,
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Packet {
    Connect,
    ConnectError,
    Event,
    Ack,
    Disconnect,
}

/// `server_may_send` of the specification.
fn server_may_send(view: View, packet: Packet) -> bool {
    match packet {
        Packet::Connect | Packet::ConnectError => view == View::Asked,
        _ => view == View::Joined,
    }
}

fn server_sent(view: View, packet: Packet) -> View {
    match packet {
        Packet::Connect => View::Joined,
        Packet::ConnectError | Packet::Disconnect => View::Idle,
        _ => view,
    }
}

fn server_heard(view: View, packet: Packet) -> View {
    match (view, packet) {
        (View::Idle, Packet::Connect) => View::Asked,
        (View::Joined, Packet::Disconnect) => View::Idle,
        _ => view,
    }
}

/// One namespace of one session as the server sees it.
struct Name {
    view: View,
    /// The server ended the namespace, so packets that the client sent before
    /// it heard that may still arrive (C3).
    ended: bool,
}

#[derive(Default)]
struct Session {
    sent: usize,
    names: HashMap<String, Name>,
    /// Attachments that the last packet of each direction still waits for.
    attachments: HashMap<&'static str, u64>,
}

/// Rule ids with what broke them, how often, and the first line that did.
#[derive(Default)]
struct Findings(BTreeMap<String, (usize, String)>);

impl Findings {
    fn add(&mut self, finding: String, line: &str) {
        let entry = self
            .0
            .entry(finding)
            .or_insert_with(|| (0, line.to_owned()));
        entry.0 += 1;
    }
}

fn packet(kind: &str) -> Option<Packet> {
    Some(match kind {
        "0" => Packet::Connect,
        "1" => Packet::Disconnect,
        "2" | "5" => Packet::Event,
        "3" | "6" => Packet::Ack,
        "4" => Packet::ConnectError,
        _ => return None,
    })
}

fn check(lines: &str) -> (Findings, BTreeMap<&'static str, usize>) {
    let mut findings = Findings::default();
    let mut checked = BTreeMap::new();
    let mut sessions: HashMap<String, Session> = HashMap::new();
    for line in lines.lines().filter(|line| !line.is_empty()) {
        let record: Value = serde_json::from_str(line).expect("a trace line is JSON");
        let session = sessions
            .entry(record["conn"].as_str().unwrap().to_owned())
            .or_default();
        let dir = if record["dir"] == "out" { "out" } else { "in" };
        let eio = record["eio"].as_str().unwrap();
        if dir == "out" {
            session.sent += 1;
            if eio == "open" {
                *checked.entry("EIO-S1").or_default() += 1;
                if session.sent != 1 {
                    findings.add("EIO-S1: open is not the first packet".into(), line);
                }
            }
        }
        if eio != "message" {
            continue;
        }
        let sio = &record["sio"];
        let waiting = session.attachments.entry(dir).or_default();
        if sio["binary"] == true {
            *checked.entry("SIO-F3").or_default() += 1;
            match waiting.checked_sub(1) {
                Some(left) => *waiting = left,
                None => findings.add(
                    format!("SIO-F3: binary message without a packet ({dir})"),
                    line,
                ),
            }
            continue;
        }
        if *waiting > 0 {
            findings.add(format!("SIO-F3: text before all attachments ({dir})"), line);
        }
        *waiting = sio["attachments"].as_u64().unwrap();
        let Some(kind) = packet(sio["kind"].as_str().unwrap()) else {
            findings.add(format!("SIO-F1: unknown type ({dir})"), line);
            continue;
        };
        let name = session
            .names
            .entry(sio["ns"].as_str().unwrap().to_owned())
            .or_insert(Name {
                view: View::Idle,
                ended: false,
            });
        let payload = sio["payload"].as_str().unwrap();
        if dir == "out" {
            check_server(&mut findings, &mut checked, name, kind, sio, payload, line);
        } else {
            check_client(&mut findings, &mut checked, name, kind, sio, payload, line);
        }
    }
    (findings, checked)
}

fn check_server(
    findings: &mut Findings,
    checked: &mut BTreeMap<&'static str, usize>,
    name: &mut Name,
    kind: Packet,
    sio: &Value,
    payload: &str,
    line: &str,
) {
    *checked.entry("SIO-S1, SIO-B2, SIO-B7").or_default() += 1;
    if !server_may_send(name.view, kind) {
        findings.add(
            format!("SIO-B2: server sends {kind:?} while {:?}", name.view),
            line,
        );
    }
    match kind {
        Packet::Connect if payload != "object" || sio["sid"] != true => {
            findings.add(
                "SIO-S1: CONNECT without an object that holds sid".into(),
                line,
            );
        }
        Packet::ConnectError if payload != "object" => {
            findings.add(
                format!("SIO-S1: CONNECT_ERROR holds {payload}, not an object"),
                line,
            );
        }
        Packet::Event => {
            *checked.entry("SIO-B3").or_default() += 1;
            let named = matches!(sio["first"].as_str(), Some("string" | "number"));
            if payload != "array" || !named {
                findings.add("SIO-B3: server EVENT without a named array".into(), line);
            }
        }
        Packet::Ack => {
            *checked.entry("SIO-B5, SIO-B6").or_default() += 1;
            if payload != "array" || sio["id"] != true {
                findings.add("SIO-B6: server ACK without an array and an id".into(), line);
            }
        }
        _ => {}
    }
    name.ended |= matches!(kind, Packet::ConnectError | Packet::Disconnect);
    name.view = server_sent(name.view, kind);
}

/// The client's side, as far as the server sees it. A packet that crossed
/// the server's DISCONNECT is no fault of the client's.
fn check_client(
    findings: &mut Findings,
    checked: &mut BTreeMap<&'static str, usize>,
    name: &mut Name,
    kind: Packet,
    sio: &Value,
    payload: &str,
    line: &str,
) {
    *checked.entry("SIO-C1, SIO-B2 (client)").or_default() += 1;
    let allowed = match kind {
        Packet::Connect => name.view == View::Idle,
        Packet::ConnectError => false,
        _ => name.view == View::Joined || name.ended,
    };
    if !allowed {
        findings.add(
            format!(
                "SIO-C1, SIO-B2: client sends {kind:?} while {:?}",
                name.view
            ),
            line,
        );
    }
    if kind == Packet::Event {
        let named = matches!(sio["first"].as_str(), Some("string" | "number"));
        if payload != "array" || !named {
            findings.add("SIO-B3: client EVENT without a named array".into(), line);
        }
    }
    if kind == Packet::Connect {
        name.ended = false;
    }
    name.view = server_heard(name.view, kind);
}

/// What a server's profile in `docs/profiles/` says that it may do beyond the
/// rules. A trace need not show each of them.
fn profile(server: &str) -> &'static [&'static str] {
    match server {
        "python-socketio" => &[
            // PY-1: a POST that the network cut is read as if it were whole,
            // so its last packet can be a piece of what the client sent.
            "SIO-B3: client EVENT without a named array",
            "SIO-C1, SIO-B2: client sends Event while Idle",
            // A cut right after the Engine.IO type leaves no Socket.IO type.
            "SIO-F1: unknown type (in)",
            // PY-2: handlers run in tasks of their own, so their acks and
            // events can leave after the namespace ended.
            "SIO-B2: server sends Ack while Idle",
            "SIO-B2: server sends Event while Idle",
        ],
        _ => &[],
    }
}

#[test]
#[ignore = "needs a trace from `just trace-e2e`"]
fn server_traces_keep_the_protocol() {
    let Ok(path) = std::env::var("SIOC_TRACE") else {
        eprintln!("skipped, because SIOC_TRACE names no trace");
        return;
    };
    let server = std::env::var("SIOC_SERVER").unwrap_or_else(|_| "socket.io".into());
    let lines = std::fs::read_to_string(&path).expect("the trace exists");
    let (findings, checked) = check(&lines);
    println!("{server}: {} packets", lines.lines().count());
    for (rule, count) in &checked {
        println!("checked {rule}: {count}");
    }
    for (finding, (count, line)) in &findings.0 {
        println!("{finding}: {count}, first {line}");
    }
    let known = profile(&server);
    let unknown: Vec<_> = findings
        .0
        .keys()
        .filter(|finding| !known.contains(&finding.as_str()))
        .collect();
    assert!(
        unknown.is_empty(),
        "not in the profile of {server}: {unknown:#?}"
    );
    assert!(
        checked.contains_key("SIO-S1, SIO-B2, SIO-B7"),
        "the trace holds no server packet"
    );
}

/// The check finds what each rule forbids, so a clean trace means something.
#[test]
fn the_trace_check_finds_broken_rules() {
    let line = |dir: &str, kind: &str, payload: &str, first: &str| {
        format!(
            r#"{{"conn":"1","dir":"{dir}","eio":"message","sio":{{"kind":"{kind}","attachments":0,"ns":"/","id":false,"payload":"{payload}","length":1,"first":"{first}","sid":true}}}}"#
        )
    };
    let cases = [
        (
            vec![line("out", "2", "array", "string")],
            "SIO-B2: server sends Event while Idle",
        ),
        (
            vec![line("in", "2", "array", "string")],
            "SIO-C1, SIO-B2: client sends Event while Idle",
        ),
        (
            vec![
                line("in", "0", "none", "none"),
                line("out", "4", "string", "none"),
            ],
            "SIO-S1: CONNECT_ERROR holds string, not an object",
        ),
        (
            vec![
                line("in", "0", "none", "none"),
                line("out", "0", "object", "none"),
                line("out", "2", "array", "object"),
            ],
            "SIO-B3: server EVENT without a named array",
        ),
    ];
    for (lines, expected) in cases {
        let (findings, _) = check(&lines.join("\n"));
        assert_eq!(
            findings.0.keys().collect::<Vec<_>>(),
            [expected],
            "{lines:?}"
        );
    }
    let clean = [
        line("in", "0", "none", "none"),
        line("out", "0", "object", "none"),
        line("in", "2", "array", "string"),
        line("out", "2", "array", "string"),
        line("out", "1", "none", "none"),
        line("in", "2", "array", "string"),
    ];
    assert!(
        check(&clean.join("\n")).0.0.is_empty(),
        "a packet that crossed DISCONNECT is fine"
    );
}
