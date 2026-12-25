//! Keeps a list of what Verus takes without a proof.

use std::fs;
use std::path::{Path, PathBuf};

const ROOT: &str = env!("CARGO_MANIFEST_DIR");
const LIST: &str = include_str!("../fixtures/trusted.txt");

fn sources(folder: &Path) -> Vec<PathBuf> {
    let entries = fs::read_dir(folder)
        .unwrap()
        .map(|entry| entry.unwrap().path());
    let mut files: Vec<PathBuf> = entries
        .flat_map(|path| {
            if path.is_dir() {
                sources(&path)
            } else {
                vec![path]
            }
        })
        .collect();
    files.retain(|path| path.extension().is_some_and(|extension| extension == "rs"));
    files.sort();
    files
}

/// The first word after `keyword`, such as the name after `fn`.
fn word_after<'a>(line: &'a str, keyword: &str) -> Option<&'a str> {
    let (before, after) = line.split_once(keyword)?;
    let is_word = before.is_empty() || before.ends_with([' ', '(']);
    let end = after.find(|c: char| !c.is_alphanumeric() && c != '_');
    is_word.then(|| &after[..end.unwrap_or(after.len())])
}

/// The type that an `impl` at the start of a line is for.
fn implemented(line: &str) -> Option<&str> {
    let mut rest = line.strip_prefix("impl")?;
    if rest.starts_with('<') {
        rest = rest.split_once("> ")?.1;
    }
    let name = rest.split_once(" for ").map_or(rest, |(_, name)| name);
    name.trim().split(['<', ' ']).next()
}

/// Names everything in a file that Verus believes.
fn trusted(text: &str) -> Vec<String> {
    let mut names = Vec::new();
    let mut owner = "";
    let mut is_marked = false;
    let mut is_unbounded = false;
    for line in text.lines() {
        if let Some(name) = implemented(line) {
            owner = name;
        } else if line == "}" {
            owner = "";
        }
        let code = line.trim_start();
        if code.starts_with("//") {
            continue;
        }
        if let Some((_, call)) = code.split_once("assume_specification") {
            let (_, path) = call.split_once("[ ").expect("rustfmt puts spaces there");
            let (path, _) = path.split_once(" ](").expect("rustfmt puts spaces there");
            names.push(format!("assume {path}"));
        } else if let Some(name) = word_after(code, "axiom fn ") {
            names.push(format!("axiom {name}"));
        } else if let Some(name) =
            word_after(code, "spec fn ").filter(|name| name.starts_with("assumed_"))
        {
            let path = if owner.is_empty() {
                name.into()
            } else {
                format!("{owner}::{name}")
            };
            names.push(format!("assumed {path}"));
        }
        for escape in ["assume(", "admit(", "assume_new("] {
            assert!(
                !code.contains(escape),
                "a proof must not skip a step: {code}"
            );
        }
        is_marked |= code.contains("external_body")
            || code.contains("verifier::external)")
            || code.contains("verifier::external]");
        is_unbounded |= code.contains("exec_allows_no_decreases_clause");
        if let Some(name) = word_after(code, "fn ").filter(|_| is_marked || is_unbounded) {
            let path = if owner.is_empty() {
                name.into()
            } else {
                format!("{owner}::{name}")
            };
            if is_unbounded {
                names.push(format!("loop {path}"));
            }
            if is_marked {
                names.push(path);
            }
            is_marked = false;
            is_unbounded = false;
        } else if ["struct ", "enum "]
            .iter()
            .any(|item| word_after(code, item).is_some())
        {
            is_marked = false;
            is_unbounded = false;
        }
    }
    names
}

/// Reviewers see a new line in the list, so nobody trusts code by accident.
#[test]
fn every_trusted_item_is_listed_with_what_checks_it() {
    let root = Path::new(ROOT);
    let mut found = Vec::new();
    let mut tests = String::new();
    for path in sources(&root.join("src")) {
        let text = fs::read_to_string(&path).unwrap();
        let file = path.strip_prefix(root.join("src")).unwrap();
        let file = file.to_str().unwrap().replace('\\', "/");
        found.extend(
            trusted(&text)
                .into_iter()
                .map(|name| format!("{file} {name}")),
        );
        tests += &text;
    }

    let lines = LIST
        .lines()
        .filter(|line| !line.is_empty() && !line.starts_with('#'));
    let (listed, checks): (Vec<_>, Vec<_>) = lines
        .map(|line| line.rsplit_once(" = ").expect("a check follows the name"))
        .unzip();
    let new: Vec<_> = found
        .iter()
        .filter(|name| !listed.contains(&&***name))
        .collect();
    assert!(new.is_empty(), "not in fixtures/trusted.txt: {new:#?}");
    assert_eq!(listed, found, "fixtures/trusted.txt lists something else");
    for check in checks.iter().flat_map(|checks| checks.split(", ")) {
        let is_test = tests.contains(&format!("fn {check}()"));
        assert!(
            is_test || ["plain", "documented", "named", "waits", "assumed"].contains(&check),
            "no test has the name {check}"
        );
    }
}
