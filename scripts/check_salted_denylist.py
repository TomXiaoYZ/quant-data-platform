#!/usr/bin/env python3
"""Clean-room gate: irreversible salted SHA-256 identifier and 1-3 n-gram scanner.

Reads `.ci/denylist.sha256` (zero plaintext terms stored in the repository),
extracts raw identifiers and normalized 1..3-gram lowercase word sequences from
all Git-tracked UTF-8 text files, and checks `SHA256(salt + ":" + token)` against
the forbidden digest set.

Fails closed (exit 2) if the denylist file is missing, unreadable, empty, or
malformed; exits 1 and prints `file:line` for every matched hash; exits 0 when clean.

  python3 scripts/check_salted_denylist.py [--root .] [--denylist .ci/denylist.sha256]
"""
from __future__ import annotations

import argparse
import hashlib
import pathlib
import re
import subprocess
import sys

HEX64_RE = re.compile(r"^[0-9a-f]{64}$")
SALT_RE = re.compile(r"^[A-Za-z0-9._-]{16,256}$")
RAW_IDENT_RE = re.compile(
    r"[A-Za-z_][A-Za-z0-9_]*|[A-Za-z0-9]+(?:-[A-Za-z0-9]+)+|[\u4e00-\u9fff]{2,}"
)
WORD_ATOM_RE = re.compile(
    r"[A-Z]+(?=[A-Z][a-z])|[A-Z]?[a-z0-9]+|[A-Z0-9]+|[\u4e00-\u9fff]+"
)


def salted_sha256(salt: str, token: str) -> str:
    normalized = " ".join(token.strip().lower().split())
    return hashlib.sha256(f"{salt}:{normalized}".encode("utf-8")).hexdigest()


def fail_closed(msg: str) -> None:
    print(f"denylist error: {msg}", file=sys.stderr)
    sys.exit(2)


def load_denylist(path: pathlib.Path) -> tuple[str, set[str]]:
    # Boundary: `.ci/denylist.sha256` format parsing (fail-closed on missing or corrupt input).
    if not path.is_file():
        fail_closed(f"missing denylist file: {path}")
    try:
        raw_text = path.read_text(encoding="utf-8")
    except (OSError, UnicodeDecodeError) as exc:
        fail_closed(f"cannot read denylist {path}: {exc}")
        return "", set()

    salt = ""
    hashes: set[str] = set()
    for lineno, raw_line in enumerate(raw_text.splitlines(), start=1):
        line = raw_line.strip()
        if line and not line.startswith("#"):
            if line.startswith("salt="):
                if salt:
                    fail_closed(f"{path}:{lineno}: duplicate salt= header")
                candidate = line[5:].strip()
                if not SALT_RE.match(candidate):
                    fail_closed(f"{path}:{lineno}: invalid salt format (require 16..256 ASCII chars)")
                salt = candidate
            elif HEX64_RE.match(line):
                hashes.add(line)
            else:
                fail_closed(f"{path}:{lineno}: malformed entry (expected 64-char lowercase hex sha256)")

    if not salt:
        fail_closed(f"{path}: missing salt= header")
    if not hashes:
        fail_closed(f"{path}: denylist contains zero sha256 digests")
    return salt, hashes


def decode_utf8_if_text(raw: bytes) -> tuple[bool, str]:
    # Boundary: skip non-UTF-8 binary files tracked by Git.
    if b"\x00" in raw:
        return False, ""
    try:
        return True, raw.decode("utf-8")
    except UnicodeDecodeError:
        return False, ""


def iter_file_candidates(text: str):
    atoms: list[tuple[str, int]] = []
    per_line_seen: set[tuple[str, int]] = set()

    for lineno, line in enumerate(text.splitlines(), start=1):
        for match in RAW_IDENT_RE.finditer(line):
            tok = match.group(0).lower()
            key = (tok, lineno)
            if key not in per_line_seen:
                per_line_seen.add(key)
                yield key
        for match in WORD_ATOM_RE.finditer(line):
            atoms.append((match.group(0).lower(), lineno))

    total = len(atoms)
    for idx in range(total):
        w1, line1 = atoms[idx]
        for gram in (
            w1,
            f"{w1} {atoms[idx + 1][0]}" if idx + 1 < total else "",
            f"{w1} {atoms[idx + 1][0]} {atoms[idx + 2][0]}" if idx + 2 < total else "",
        ):
            if gram:
                key = (gram, line1)
                if key not in per_line_seen:
                    per_line_seen.add(key)
                    yield key


def tracked_files(root: pathlib.Path) -> list[str]:
    proc = subprocess.run(
        ["git", "-C", str(root), "ls-files", "-z"],
        capture_output=True,
        check=False,
    )
    if proc.returncode != 0:
        err = proc.stderr.decode("utf-8", errors="replace").strip()
        fail_closed(f"git ls-files failed in {root}: {err}")
    entries = proc.stdout.decode("utf-8", errors="surrogateescape").split("\0")
    return [entry for entry in entries if entry]


def scan_repository(root: pathlib.Path, denylist_path: pathlib.Path) -> tuple[int, list[str]]:
    salt, denied_hashes = load_denylist(denylist_path)
    safe_tokens: set[str] = set()
    hits: list[str] = []
    scanned = 0

    for rel_path in tracked_files(root):
        full_path = root / rel_path
        if full_path.is_file() and not full_path.is_symlink():
            is_text, text = decode_utf8_if_text(full_path.read_bytes())
            if is_text:
                scanned += 1
                for tok, lineno in iter_file_candidates(text):
                    if tok not in safe_tokens:
                        digest = salted_sha256(salt, tok)
                        if digest in denied_hashes:
                            hits.append(f"{rel_path}:{lineno}: matched salted denylist sha256={digest}")
                        else:
                            safe_tokens.add(tok)
    return scanned, hits


def main() -> None:
    ap = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    ap.add_argument("--root", default=".", help="Git repository root to scan (default: .)")
    ap.add_argument(
        "--denylist",
        default="",
        help="Path to salted sha256 denylist (default: <root>/.ci/denylist.sha256)",
    )
    args = ap.parse_args()
    root = pathlib.Path(args.root).resolve()
    denylist_path = (
        pathlib.Path(args.denylist).resolve()
        if args.denylist
        else (root / ".ci" / "denylist.sha256")
    )
    scanned, hits = scan_repository(root, denylist_path)
    if hits:
        print("salted denylist gate FAILED:", file=sys.stderr)
        for hit in hits:
            print(f"  {hit}", file=sys.stderr)
        sys.exit(1)
    print(f"salted denylist gate OK: {scanned} tracked text files scanned, 0 matches")


if __name__ == "__main__":
    main()
