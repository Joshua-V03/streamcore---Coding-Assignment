#!/usr/bin/env python3
"""MANDATORY session recorder. Run this in a separate terminal for the whole
assignment and submit the resulting recorder/session.jsonl:

    python recorder/record.py        # leave running; Ctrl-C when done

It watches src/ and tests/ and appends edit events (sizes and diff magnitudes
over time) to recorder/session.jsonl. It records ONLY content hashes and line
counts — never your keystrokes, screen, or file contents. Dependency-free
(stdlib only).
"""

from __future__ import annotations

import hashlib
import json
import os
import signal
import sys
import time
from pathlib import Path
from types import FrameType

ROOT = Path(__file__).resolve().parents[1]
WATCH = [ROOT / "src", ROOT / "tests"]
OUT = Path(__file__).resolve().parent / "session.jsonl"
POLL_S = 0.4
EXTS = {".py"}

_last: dict[str, tuple[list[str], str]] = {}


def now_ms() -> int:
    return int(time.time() * 1000)


def sha(s: str) -> str:
    return hashlib.sha256(s.encode("utf-8")).hexdigest()[:16]


def line_diff(old: list[str], new: list[str]) -> tuple[int, int]:
    """LCS-based added/removed line counts (capped for cost)."""
    n, m = len(old), len(new)
    if n * m > 4_000_000:
        return max(0, m - n), max(0, n - m)
    dp = [[0] * (m + 1) for _ in range(n + 1)]
    for i in range(n - 1, -1, -1):
        for j in range(m - 1, -1, -1):
            dp[i][j] = dp[i + 1][j + 1] + 1 if old[i] == new[j] else max(dp[i + 1][j], dp[i][j + 1])
    lcs = dp[0][0]
    return m - lcs, n - lcs


def emit(ev: dict[str, object]) -> None:
    with OUT.open("a") as f:
        f.write(json.dumps(ev) + "\n")


def walk() -> list[Path]:
    out: list[Path] = []
    for base in WATCH:
        if not base.exists():
            continue
        for p in base.rglob("*"):
            if p.is_file() and p.suffix in EXTS and "__pycache__" not in p.parts:
                out.append(p)
    return out


def scan(first: bool) -> None:
    for f in walk():
        try:
            content = f.read_text(encoding="utf-8")
        except (OSError, UnicodeDecodeError):
            continue
        rel = str(f.relative_to(ROOT))
        h = sha(content)
        prev = _last.get(rel)
        if prev and prev[1] == h:
            continue
        lines = content.split("\n")
        added, removed = (len(lines), 0) if not prev else line_diff(prev[0], lines)
        _last[rel] = (lines, h)
        if not first or not prev:
            emit({
                "type": "seed" if not prev else "edit",
                "t": now_ms(),
                "rel": rel,
                "bytes": len(content.encode("utf-8")),
                "totalLines": len(lines),
                "addedLines": added,
                "removedLines": removed,
                "hash": h,
            })


def shutdown(_sig: int, _frame: FrameType | None) -> None:
    emit({"type": "session_end", "t": now_ms()})
    print(f"\nSession recorded to {OUT}")
    sys.exit(0)


def main() -> None:
    emit({"type": "session_start", "t": now_ms(), "python": sys.version.split()[0], "root": str(ROOT)})
    scan(first=True)
    signal.signal(signal.SIGINT, shutdown)
    signal.signal(signal.SIGTERM, shutdown)
    print(f"Recording edits to {OUT}. Leave this running. Ctrl-C when done.")
    while True:
        time.sleep(POLL_S)
        scan(first=False)


if __name__ == "__main__":
    os.makedirs(OUT.parent, exist_ok=True)
    main()
