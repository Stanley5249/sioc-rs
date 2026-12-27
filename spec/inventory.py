# /// script
# requires-python = ">=3.14"
# dependencies = []
# ///
"""Inventory the production crates after macro expansion, without test code."""

import argparse
import json
import re
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import Iterator

ROOT = Path(__file__).resolve().parents[1]
type Graph = dict[str, list[str]]


def _cycles(graph: Graph) -> Iterator[str]:
    """Report DFS back edges, including self-loops and unreachable components."""
    active: set[str] = set()
    seen: set[str] = set()

    def visit(block: str) -> Iterator[str]:
        seen.add(block)
        active.add(block)
        for target in graph[block]:
            if target in active:
                yield f"{block} -> {target}"
            elif target not in seen:
                yield from visit(target)
        active.remove(block)

    for block in graph:
        if block not in seen:
            yield from visit(block)


def _inventory(mir: str) -> dict[str, list[str]]:
    """Keep block ids local to each MIR body, including duplicate CTFE bodies."""
    functions: list[str] = []
    branches: list[str] = []
    cycles: list[str] = []
    pending: list[str] = []
    for index, body in enumerate(
        re.finditer(r"^fn (.+?)\n(.*?)^}", mir, re.MULTILINE | re.DOTALL)
    ):
        name = f"{index} {body[1].split('(', 1)[0]}"
        functions.append(name)
        graph: Graph = {}
        for block, content in re.findall(
            r"^    (bb\d+)(?: \(cleanup\))?: \{\n(.*?)^    }",
            body[2],
            re.MULTILINE | re.DOTALL,
        ):
            terminator = content.rstrip().splitlines()[-1]
            targets = re.findall(r"\bbb\d+\b", terminator.rpartition(" -> ")[2])
            graph[block] = targets
            if len(targets) > 1:
                branches.append(f"{name} {block} -> {', '.join(targets)}")
            if re.search(r"^\s*_0 = .*Poll::<.*>::Pending;", content, re.MULTILINE):
                pending.append(f"{name} {block}")
        if "bb0" not in graph:
            msg = f"Unrecognized MIR for {name}"
            raise ValueError(msg)
        cycles.extend(f"{name} {edge}" for edge in _cycles(graph))
    if not functions or not branches:
        msg = "Missing function or branch records in rustc MIR"
        raise ValueError(msg)
    return {
        "bodies": functions,
        "branches": branches,
        "back_edges": cycles,
        "pending": pending,
    }


def _build(crate: str, *flags: str) -> dict[str, list[str]]:
    cargo = shutil.which("cargo")
    if not cargo:
        msg = "cargo is required"
        raise FileNotFoundError(msg)
    args = ["--locked", "-p", crate, *flags]
    with tempfile.TemporaryDirectory() as temp:
        path = Path(temp) / "build.mir"
        subprocess.run(  # noqa: S603 - fixed Cargo arguments and a temporary output
            [cargo, "rustc", *args, "--lib", "--", f"--emit=mir={path}"],
            cwd=ROOT,
            check=True,
        )
        result = _inventory(path.read_text(encoding="utf-8"))
    tree = subprocess.check_output(  # noqa: S603 - fixed Cargo arguments
        [cargo, "tree", *args, "--edges", "normal,build", "--prefix", "none"],
        cwd=ROOT,
        text=True,
    )
    packages = {line.partition(" (")[0] for line in tree.splitlines()}
    result["dependencies"] = sorted(p for p in packages if p.split()[0] != crate)
    return result


def _main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--details", action="store_true")
    options = parser.parse_args()
    builds = {
        "sioc-macros": _build("sioc-macros"),
        "no-tls": _build("sioc", "--no-default-features"),
        "rustls": _build("sioc"),
        "native-tls": _build("sioc", "--no-default-features", "--features=native-tls"),
        "both": _build("sioc", "--all-features"),
    }
    if options.details:
        json.dump(builds, sys.stdout, indent=2)
    else:
        for name, items in builds.items():
            summary = " ".join(f"{key}={len(rows)}" for key, rows in items.items())
            sys.stdout.write(f"{name} {summary}\n")


if __name__ == "__main__":
    _main()
