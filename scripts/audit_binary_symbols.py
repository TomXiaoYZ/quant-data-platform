#!/usr/bin/env python3
"""Clean-room gate: compiled binary string and symbol-table audit.

Scans printable ASCII / UTF-16LE strings and native object symbol tables (`nm`)
of a compiled binary (such as `qdp`) to guarantee zero leakage of:
  - build-host user home directories (`/Users/<user>/`, `/home/<user>/`, `C:\\Users\\<user>\\`, `/root/.cargo/`),
  - local worktree paths (`/.worktrees/<task>`),
  - exchange write-credential / private execution key environment names or embedded key material,
  - forbidden bundled C++/OpenSSL engine symbols (`duckdb_*`, `_ZN6duckdb*`, `OPENSSL_init_*`, `SSL_CTX_*`).

Diagnostics report only the violated rule and artifact offset/symbol line without
echoing matched credential values or surrounding string contents into CI logs.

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

UTF8_STR_RE = re.compile(
    rb"(?:[\x20-\x7e]|\xc2[\xa0-\xbf]|[\xc3-\xdf][\x80-\xbf]"
    rb"|(?:[\xe0][\xa0-\xbf]|[\xe1-\xec\xee-\xef][\x80-\xbf]|\xed[\x80-\x9f])[\x80-\xbf]"
    rb"|(?:\xf0[\x90-\xbf]|[\xf1-\xf3][\x80-\xbf]|\xf4[\x80-\x8f])[\x80-\xbf]{2}){5,}"
)
UTF16LE_ANCHOR_RE = re.compile(rb"(?:[\x20-\x7e]\x00){3,}")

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
    ("macos_user_home_path", r"/Users/[\w.][\w. -]{0,79}/"),
    ("linux_user_home_path", r"/home/[\w.][\w. -]{0,79}/"),
    ("root_home_private_path", r"/root/\.(?:cargo|rustup|ssh|aws|config|gnupg)/"),
    ("windows_user_home_path", r"(?i)[A-Z]:\\Users\\[\w.][\w. -]{0,79}\\"),
    ("worktree_private_path", r"/\.worktrees/[A-Za-z0-9._-]+"),
    (
        "embedded_secret_assignment",
        r"(?:AWS_SECRET_ACCESS_KEY|AWS_SESSION_TOKEN|OPENAI_API_KEY|ANTHROPIC_API_KEY|GITHUB_TOKEN|GH_TOKEN|DATABASE_PASSWORD)=\S+",
    ),
    (
        "sensitive_secret_env_var",
        r"(?:AWS_SECRET_ACCESS_KEY|AWS_SESSION_TOKEN|OPENAI_API_KEY|ANTHROPIC_API_KEY|GITHUB_TOKEN|GH_TOKEN|DATABASE_PASSWORD)",
    ),
    (
        "exchange_write_credential_var",
        r"(?:BINANCE_API_SECRET|OKX_PASSPHRASE|BYBIT_API_SECRET|IBKR_TWS_PASSWORD|HYPERLIQUID_PRIVATE_KEY|QDP_EXEC_PRIVATE_KEY|QDP_PRIVATE_STRATEGY_KEY)",
    ),
    (
        "embedded_private_key_or_token",
        PEM_PRIVATE_HEADER + r"|AKIA[0-9A-Z]{16}|ghp_[A-Za-z0-9]{36}",
    ),
    (
        "forbidden_native_engine_symbol",
        r"(?:^|[^A-Za-z0-9_])_*(?:duckdb_[A-Za-z0-9_]+|ZN6duckdb[A-Za-z0-9_]+|OPENSSL_init_[A-Za-z0-9_]+|SSL_CTX_[A-Za-z0-9_]+|TLS_client_method)(?:$|[^A-Za-z0-9_])",
    ),
)

CREDENTIAL_RULE_NAMES = frozenset(
    {
        "embedded_secret_assignment",
        "sensitive_secret_env_var",
        "exchange_write_credential_var",
        "embedded_private_key_or_token",
    }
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


def _utf16le_step(raw: bytes, idx: int, limit: int, forward: bool) -> int:
    pos = idx if forward else idx - 2
    if (forward and pos + 2 <= limit) or (not forward and pos >= limit):
        cp = raw[pos] | (raw[pos + 1] << 8)
        if (0x20 <= cp <= 0x7E) or (0xA0 <= cp <= 0xD7FF) or (0xE000 <= cp <= 0xFFFD):
            return 2
    pair = idx if forward else idx - 4
    if (forward and pair + 4 <= limit) or (not forward and pair >= limit):
        hi = raw[pair] | (raw[pair + 1] << 8)
        lo = raw[pair + 2] | (raw[pair + 3] << 8)
        if 0xD800 <= hi <= 0xDBFF and 0xDC00 <= lo <= 0xDFFF:
            return 4
    return 0


def extract_printable_strings(raw: bytes) -> list[tuple[int, str]]:
    extracted = [(m.start(), m.group(0).decode("utf-8")) for m in UTF8_STR_RE.finditer(raw)]
    n = len(raw)
    uncapped_end = [-1, -1]
    seen_spans: set[tuple[int, int]] = set()
    for m in UTF16LE_ANCHOR_RE.finditer(raw):
        s, e = m.start(), m.end()
        parity = s & 1
        if e > uncapped_end[parity]:
            lim_l, lim_r = max(0, s - 512), min(n, e + 512)
            while True:
                step = _utf16le_step(raw, s, lim_l, False)
                if not step:
                    break
                s -= step
            while True:
                step = _utf16le_step(raw, e, lim_r, True)
                if not step:
                    break
                e += step
            if _utf16le_step(raw, s, 0, False) == 0 and _utf16le_step(raw, e, n, True) == 0:
                uncapped_end[parity] = e
            if (s, e) not in seen_spans:
                seen_spans.add((s, e))
                text = raw[s:e].decode("utf-16le")
                if len(text) >= 5:
                    extracted.append((s, text))
    return extracted


def extract_symbol_table(
    binary_path: pathlib.Path, raw: bytes, strings_only: bool
) -> list[tuple[int, str]]:
    if strings_only:
        return []
    if len(raw) < 4 or raw[:4] not in NATIVE_OBJECT_MAGICS:
        fail_closed(
            f"unrecognized native object format on {binary_path.name} "
            "(pass --strings-only for synthetic byte samples)"
        )
    # Boundary: external `nm` tool availability, exit status, and non-empty symbol table.
    try:
        proc = subprocess.run(["nm", str(binary_path)], capture_output=True, check=False)
    except OSError:
        fail_closed("nm executable is unavailable")
        return []
    if proc.returncode != 0:
        fail_closed(f"nm exited with status {proc.returncode} on {binary_path.name}")
    lines = [
        (lineno, line)
        for lineno, line in enumerate(
            proc.stdout.decode("utf-8", errors="replace").splitlines(), start=1
        )
        if line.strip()
    ]
    if not lines:
        fail_closed(f"symbol table is empty on {binary_path.name}")
    return lines


def format_violation(source_kind: str, loc_value: int, rule_name: str, entry_len: int) -> str:
    loc = f"offset=0x{loc_value:x}" if source_kind == "string" else f"symbol_line={loc_value}"
    if rule_name in CREDENTIAL_RULE_NAMES or rule_name.startswith("custom_forbid_"):
        return f"[{source_kind}:{rule_name}] {loc} matched redacted credential pattern (entry_len={entry_len})"
    return f"[{source_kind}:{rule_name}] {loc} matched forbidden pattern (entry_len={entry_len})"


def audit_binary(
    binary_path: pathlib.Path, extra_patterns: list[str], strings_only: bool = False
) -> tuple[int, int, list[str]]:
    if not binary_path.is_file():
        fail_closed(f"missing binary file: {binary_path}")
    raw = binary_path.read_bytes()
    if not raw:
        fail_closed(f"empty binary file: {binary_path}")

    rules = compile_rules(extra_patterns)
    strings = extract_printable_strings(raw)
    symbols = extract_symbol_table(binary_path, raw, strings_only)

    violations: list[str] = []
    for source_kind, entries in (("string", strings), ("symbol", symbols)):
        for loc_value, entry in entries:
            assigned_starts: set[int] = set()
            for rule_name, rx in rules:
                starts = {m.start() for m in rx.finditer(entry)}
                if rule_name == "embedded_secret_assignment":
                    assigned_starts = starts
                elif rule_name == "sensitive_secret_env_var":
                    starts -= assigned_starts
                if starts:
                    violations.append(format_violation(source_kind, loc_value, rule_name, len(entry)))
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
    ap.add_argument(
        "--strings-only",
        action="store_true",
        help="Audit printable strings only (explicit mode for synthetic non-object byte samples)",
    )
    args = ap.parse_args()
    binary_path = pathlib.Path(args.binary)
    str_count, sym_count, violations = audit_binary(
        binary_path, args.forbid_regex, args.strings_only
    )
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
