//! Compares the decoder with socket.io-parser, the decoder of the Node server,
//! over every combination of the parts of a packet. `decode` only promises what
//! a packet that it accepts says, so this shows one that it refuses and should
//! not.

use std::process::Command;

use bytes::Bytes;
use serde_json::{Map, Value, json};

use super::{Decoded, Decoder};
use crate::engine::ServerMessage;
use crate::text::mend;

const TYPES: &[&str] = &["0", "1", "2", "3", "4", "5", "6", "7", "x", ""];

const COUNTS: &[&str] = &["", "1-", "2-", "0-", "10-", "11-", "01-", "1", "a-", "-"];

const NAMESPACES: &[&str] = &["", "/", "/,", "/a", "/a,", "/a?x=1,", "/é,", "/a/b,", "a,"];

const IDS: &[&str] = &[
    "",
    "0",
    "7",
    "007",
    "18446744073709551615",
    "18446744073709551616",
    " ",
];

const DATA: &[&str] = &[
    "",
    r#"["e"]"#,
    r#"["e",1,{"a":[2]}]"#,
    "[1]",
    "[-1]",
    "[1.5]",
    "[]",
    "[null]",
    "[[1]]",
    r#"["connect"]"#,
    r#"["disconnect",1]"#,
    r#"["newListener"]"#,
    r#"["e"] "#,
    r#" ["e"]"#,
    r#"["e"]x"#,
    "[",
    "{}",
    r#"{"sid":"s"}"#,
    r#"{"sid":"s","pid":"p"}"#,
    r#"{"sid":1}"#,
    r#""no""#,
    r#"["e","\ud83d"]"#,
    r#"["e",{"_placeholder":true,"num":0},"\ud83d"]"#,
    r#"{"message":"\ud83d","data":"\ude00"}"#,
    r#"{"message":"no","data":1}"#,
    r#"{"message":1}"#,
    "null",
    "1",
    r#"[{"_placeholder":true,"num":0}]"#,
    r#"["e",{"_placeholder":true,"num":0}]"#,
    r#"["e",{"_placeholder":true,"num":1}]"#,
    r#"["e",{"_placeholder":true,"num":0},{"_placeholder":true,"num":1}]"#,
    r#"["e",{"a":{"_placeholder":true,"num":0}}]"#,
    r#"["e",{"_placeholder":true,"num":0,"x":1}]"#,
    r#"["e",{"_placeholder":true}]"#,
    r#"["e",{"_placeholder":true,"num":"0"}]"#,
    r#"["e",{"_placeholder":true,"num":0.0}]"#,
];

/// The attachments that a count announces, so that both get as many.
fn attachments(count: &str) -> usize {
    count
        .strip_suffix('-')
        .and_then(|digits| digits.parse().ok())
        .unwrap_or(0)
}

fn payload(text: &str) -> Value {
    serde_json::from_str(&mend(text)).expect("an accepted payload is JSON")
}

/// What sioc reads, in the form of `parser.ts`.
fn read(text: &str, attachments: usize) -> Value {
    let mut decoder = Decoder::new();
    let mut out = decoder.add(ServerMessage::Text(text.into()));
    for num in 0..attachments {
        if !matches!(out, Ok(None)) {
            break;
        }
        out = decoder.add(ServerMessage::Binary(Bytes::from(vec![num as u8])));
    }
    let Ok(Some((ns, packet))) = out else {
        return json!({ "ok": false });
    };
    let (kind, id, data, attachments) = match packet {
        Decoded::Connect(connect) => {
            let mut data = Map::from_iter([("sid".into(), connect.sid.to_string().into())]);
            data.extend(connect.extra);
            (0, None, Some(Value::Object(data)), 0)
        }
        Decoded::Disconnect => (1, None, None, 0),
        Decoded::Event(event) => {
            let id = event.id.map(|id| id.get());
            let data = payload(event.payload.as_str());
            (2, id, Some(data), event.attachments.len())
        }
        Decoded::Ack(id, ack) => (
            3,
            Some(id),
            Some(payload(ack.payload.as_str())),
            ack.attachments.len(),
        ),
        Decoded::ConnectError(error) => {
            let mut data = Map::from_iter([("message".into(), error.message.to_string().into())]);
            data.extend(error.extra);
            (4, None, Some(Value::Object(data)), 0)
        }
    };
    let mut reading = json!({
        "ok": true,
        "type": kind,
        "nsp": ns.as_str(),
        "id": id.map(|id| id.to_string()),
        "attachments": attachments,
    });
    if let Some(data) = data {
        reading["data"] = data;
    }
    reading
}

/// One combination of the parts of a packet.
struct Case {
    id: &'static str,
    data: &'static str,
    text: String,
    sioc: Value,
}

fn id_of(reading: &Value) -> Option<f64> {
    reading["id"].as_str().map(|id| id.parse().unwrap())
}

/// The value as JavaScript holds it, where every number is a float.
fn in_js(value: &Value) -> Value {
    match value {
        Value::Number(number) => json!(number.as_f64()),
        Value::Array(items) => Value::Array(items.iter().map(in_js).collect()),
        Value::Object(map) => Value::Object(
            map.iter()
                .map(|(key, item)| (key.clone(), in_js(item)))
                .collect(),
        ),
        other => other.clone(),
    }
}

/// Takes the other keys out of each placeholder, which the parser replaces
/// whole.
fn bare(value: &Value) -> Value {
    match value {
        Value::Array(items) => Value::Array(items.iter().map(bare).collect()),
        Value::Object(map) if map.get("_placeholder") == Some(&Value::Bool(true)) => {
            json!({ "_placeholder": true, "num": map.get("num") })
        }
        Value::Object(map) => Value::Object(
            map.iter()
                .map(|(key, item)| (key.clone(), bare(item)))
                .collect(),
        ),
        other => other.clone(),
    }
}

/// Why the two read a case otherwise, if the difference is one we know.
fn known(case: &Case, js: &Value) -> Option<&'static str> {
    let sioc = &case.sioc;
    // socket.io-parser reads a character with `Number`, which makes a space 0.
    let space = case.id == " " || case.id.is_empty() && case.data.starts_with(' ');
    if js["ok"] == false {
        return None;
    }
    if sioc["ok"] == false {
        return Some(if case.text.starts_with(' ') {
            "the parser reads a leading space as type 0"
        } else if space && js["id"] == "0" {
            "the parser reads a space as the id 0"
        } else if js.get("data").is_none() {
            "sioc needs a payload, which every server sends"
        } else if id_of(js).is_some_and(|id| id >= 2f64.powi(64)) {
            "sioc refuses an id over u64"
        } else if js["type"] == 3 && js["id"].is_null() {
            "sioc needs the id of an ack"
        } else if js["type"] == 1 {
            "sioc refuses DISCONNECT with an id"
        } else if js["type"] == 0 && !js["data"]["sid"].is_string() {
            "sioc needs the sid of CONNECT (SIO-S1)"
        } else if js["type"] == 4 && !js["data"]["message"].is_string() {
            "sioc needs a message of CONNECT_ERROR that is a string"
        } else if case.data.contains(r#""num":0.0"#) {
            "sioc needs the index of a placeholder as an integer"
        } else {
            return None;
        });
    }
    let mut why = case
        .data
        .contains(r"\ud")
        .then_some("sioc replaces half a surrogate pair");
    for field in ["type", "nsp", "id", "data", "attachments"] {
        if sioc.get(field).map(in_js) == js.get(field).map(in_js) {
            continue;
        }
        why = Some(match field {
            "id" if space && js["id"] == "0" && sioc["id"].is_null() => {
                "the parser reads a space as the id 0"
            }
            "id" if sioc["id"].is_null() && matches!(sioc["type"].as_u64(), Some(0 | 1 | 4)) => {
                "sioc drops an id from a packet that has none"
            }
            "id" if id_of(sioc).is_some() && id_of(sioc) == id_of(js) => {
                "JavaScript rounds an id past 2^53"
            }
            "data" if in_js(&bare(&sioc["data"])) == in_js(&bare(&js["data"])) => {
                "the parser replaces a placeholder with more keys whole"
            }
            _ => return None,
        });
    }
    why
}

#[test]
#[ignore = "requires bun; run just test-differential"]
fn decodes_like_socket_io_parser() {
    let mut cases = Vec::new();
    let mut input = Vec::new();
    for kind in TYPES {
        for count in COUNTS {
            for ns in NAMESPACES {
                for id in IDS {
                    for data in DATA {
                        let text = format!("{kind}{count}{ns}{id}{data}");
                        let attachments = attachments(count).min(12);
                        let sioc = read(&text, attachments);
                        input.push(
                            json!({ "text": text, "attachments": attachments, "sioc": sioc }),
                        );
                        cases.push(Case {
                            id,
                            data,
                            text,
                            sioc,
                        });
                    }
                }
            }
        }
    }
    let path = std::env::temp_dir().join(format!("sioc-differential-{}.json", std::process::id()));
    std::fs::write(&path, serde_json::to_vec(&input).unwrap()).unwrap();
    let script = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures/parser.ts");
    let output = Command::new("bun")
        .args(["run", script])
        .arg(&path)
        .output();
    std::fs::remove_file(&path).unwrap();
    let output = output.expect("bun runs");
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );

    let mut reasons = std::collections::BTreeMap::<&str, usize>::new();
    let mut unknown = Vec::new();
    for line in String::from_utf8(output.stdout).unwrap().lines() {
        let difference: Value = serde_json::from_str(&mend(line)).unwrap();
        let case = &cases[difference["index"].as_u64().unwrap() as usize];
        match known(case, &difference["js"]) {
            Some(why) => *reasons.entry(why).or_default() += 1,
            None => unknown.push(format!(
                "{:?}: sioc {} js {}",
                case.text, case.sioc, difference["js"]
            )),
        }
    }
    let read = cases.iter().filter(|case| case.sioc["ok"] == true).count();
    println!("{read} of {} cases decode", cases.len());
    for (why, count) in &reasons {
        println!("{count:>6} {why}");
    }
    assert!(read > 5000, "the cases reach the decoder");
    assert!(
        unknown.is_empty(),
        "{} differ:\n{}",
        unknown.len(),
        unknown[..unknown.len().min(20)].join("\n")
    );
}
