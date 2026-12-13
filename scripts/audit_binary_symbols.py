#!/usr/bin/env python3
"""Clean-room gate: compiled binary string and symbol-table audit.

Scans printable ASCII / UTF-16LE strings and native object symbol tables (`nm`)
of a compiled binary (such as `qdp`) to guarantee zero leakage of:
  - build-host user home directories (`/Users/<user>/`, `/home/<user>/`, `C:\\Users\\<user>\\`, `/root/.cargo/`),
  - local worktree paths (`/.worktrees/<task>`),
  - exchange write-credential / private execution key environment names or embedded key material,
  - forbidden bundled C++/OpenSSL engine symbols (`duckdb_*`, `OPENSSL_init_ssl`, `SSL_CTX_new`).

Exits 0 when clean, 1 on any rule violation, and 2 (fail-closed) if the binary
cannot be read or inspected.

  python3 scripts/audit_binary_symbols.py --binary target/release/qdp [--forbid-regex PATTERN]
"""
from __future__ import annotations

import argparse
import pathlib
import re
import subprocess
import sys

ASCII_STR_RE = re.compile(rb"[\x20-\x7e]{5,}")
UTF16LE_STR_RE = re.compile(rb"(?:[\x20-\x7e]\x00){5,}")

NATIVE_OBJECT_MAGICS = (
    b"\x7fELF",
    b"\xfe\xed\xfa\xce",
    b"\xce\xfa\xed\xfe",
    b"\xfe\xed\xfa\xcf",
    b"\xcf\xfa\xed\xfe",
    b"\xca\xfe\xba\xbe",
    b"\xbe\xba\xfe\xca",
)

PEM_PRIVATE_HEADER = r"-----BEGIN (?:RSA |EC |OPENSSH |ENCRYPTED )?" + r"PRIVATE KEY-----"

DEFAULT_FORBIDDEN_RULES: tuple[tuple[str, str], ...] = (
    ("macos_user_home_path", r"(?<![A-Za-z0-9_])/Users/[A-Za-z0-9._-]+/"),
    ("linux_user_home_path", r"(?<![A-Za-z0-9_])/home/[A-Za-z0-9._-]+/"),
    ("root_home_private_path", r"(?<![A-Za-z0-9_])/root/\.(?:cargo|rustup|ssh|aws|config|gnupg)/"),
    ("windows_user_home_path", r"(?i)(?<![A-Za-z0-9_])[A-Z]:\\Users\\[A-Za-z0-9._-]+\\"),
    ("worktree_private_path", r"/\.worktrees/[A-Za-z0-9._-]+"),
    (
        "embedded_secret_assignment",
        r"\b(?:AWS_SECRET_ACCESS_KEY|OPENAI_API_KEY|ANTHROPIC_API_KEY|GITHUB_TOKEN|GH_TOKEN|DATABASE_PASSWORD)=\S+",
    ),
    (
        "exchange_write_credential_var",
        r"\b(?:BINANCE_API_SECRET|OKX_PASSPHRASE|BYBIT_API_SECRET|IBKR_TWS_PASSWORD|HYPERLIQUID_PRIVATE_KEY|QDP_EXEC_PRIVATE_KEY|QDP_PRIVATE_STRATEGY_KEY)\b",
    ),
    (
        "embedded_private_key_or_token",
        PEM_PRIVATE_HEADER + r"|\b(?:AKIA[0-9A-Z]{16}|ghp_[A-Za-z0-9]{36})\b",
    ),
    (
        "forbidden_native_engine_symbol",
        r"\b(?:duckdb_open|duckdb_query|OPENSSL_init_ssl|SSL_CTX_new)\b",
    ),
)


def fail_closed(msg: str) -> None:
    print(f"binary audit error: {msg}", file=sys.stderr)
    sys.exit(2)


def compile_rules(extra_patterns: list[str]) -> list[tuple[str, re.Pattern[str]]]:
    compiled: list[tuple[str, re.Pattern[str]]] = [
        (name, re.compile(pattern)) for name, pattern in DEFAULT_FORBIDDEN_RULES
    ]
    for idx, pattern in enumerate(extra_patterns, start=1):
        compiled.append((f"custom_forbid_{idx}", re.compile(pattern)))
    return compiled


def extract_printable_strings(raw: bytes) -> list[str]:
    extracted = [m.group(0).decode("ascii") for m in ASCII_STR_RE.finditer(raw)]
    extracted.extend(m.group(0).decode("utf-16le") for m in UTF16LE_STR_RE.finditer(raw))
    return extracted


def extract_symbol_table(binary_path: pathlib.Path, raw: bytes) -> list[str]:
    if len(raw) < 4 or raw[:4] not in NATIVE_OBJECT_MAGICS:
        return []
    # Boundary: external `nm` tool exit status handling on ELF/Mach-O binaries.
    proc = subprocess.run(["nm", str(binary_path)], capture_output=True, check=False)
    stderr_text = proc.stderr.decode("utf-8", errors="replace").strip()
    if proc.returncode != 0 and "no symbols" not in stderr_text.lower():
        fail_closed(f"nm failed on {binary_path} (exit {proc.returncode}): {stderr_text}")
    return proc.stdout.decode("utf-8", errors="replace").splitlines()


def audit_binary(binary_path: pathlib.Path, extra_patterns: list[str]) -> tuple[int, int, list[str]]:
    if not binary_path.is_file():
        fail_closed(f"missing binary file: {binary_path}")
    raw = binary_path.read_bytes()
    if not raw:
        fail_closed(f"empty binary file: {binary_path}")

    rules = compile_rules(extra_patterns)
    strings = extract_printable_strings(raw)
    symbols = extract_symbol_table(binary_path, raw)

    violations: list[str] = []
    for source_kind, entries in (("string", strings), ("symbol", symbols)):
        for entry in entries:
            for rule_name, rx in rules:
                match = rx.search(entry)
                if match:
                    snippet = entry.strip()
                    if len(snippet) > 140:
                        snippet = snippet[:140] + "..."
                    violations.append(
                        f"[{source_kind}:{rule_name}] matched {match.group(0)!r} in {snippet!r}"
                    )
                    if len(violations) >= 50:
                        return len(strings), len(symbols), violations
    return len(strings), len(symbols), violations


def main() -> None:
    ap = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    ap.add_argument("--binary", required=True, help="Path to compiled binary artifact to audit")
    ap.add_argument(
        "--forbid-regex",
        action="append",
        default=[],
        help="Additional forbidden regex pattern (repeatable)",
    )
    args = ap.parse_args()
    binary_path = pathlib.Path(args.binary)
    str_count, sym_count, violations = audit_binary(binary_path, args.forbid_regex)
    if violations:
        print(f"binary symbol/string audit FAILED on {binary_path}:", file=sys.stderr)
        for violation in violations:
            print(f"  {violation}", file=sys.stderr)
        sys.exit(1)
    print(
        f"binary symbol/string audit OK: {binary_path} "
        f"({str_count} printable strings, {sym_count} symbols, 0 violations)"
    )


if __name__ == "__main__":
    main()
