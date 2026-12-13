#!/usr/bin/env python3
"""Automated synthetic leak-probe suite for QDP's four clean-room gates.

Verifies in ephemeral `tempfile.TemporaryDirectory` sandboxes (auto-cleaned, zero
plaintext denylist secrets or static credentials committed in source) that:
  1. `cargo-deny` blocks GPL-3.0 dependencies and unpinned/untrusted Git sources;
  2. `check_salted_denylist.py` blocks plain/hyphenated identifiers, 1..3-grams,
     committed blobs masked by clean working-tree edits, and corrupt denylists;
  3. `gitleaks` blocks runtime-assembled synthetic credentials in Git history;
  4. `audit_binary_symbols.py` blocks build-host user paths, `_duckdb_*`/`duckdb_*`
     native symbols, and secret vars while redacting secret values from diagnostics;
and asserts that the current clean repository HEAD passes every clean-room gate.
"""
from __future__ import annotations

import os
import pathlib
import random
import shutil
import string
import subprocess
import sys
import tempfile
import unittest

REPO_ROOT = pathlib.Path(__file__).resolve().parent.parent
sys.dont_write_bytecode = True
sys.path.insert(0, str(REPO_ROOT / "scripts"))
import check_salted_denylist  # noqa: E402


def tool_env() -> dict[str, str]:
    env = os.environ.copy()
    extra = [
        str(pathlib.Path.home() / ".cargo" / "bin"),
        str(pathlib.Path.home() / ".local" / "bin"),
        "/opt/homebrew/bin",
        "/usr/local/bin",
    ]
    env["PATH"] = os.pathsep.join(extra + [env.get("PATH", "")])
    return env


def run_cmd(cmd: list[str], cwd: pathlib.Path = REPO_ROOT) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        cmd,
        cwd=str(cwd),
        env=tool_env(),
        capture_output=True,
        text=True,
        check=False,
    )


def init_git_repo(repo_dir: pathlib.Path) -> None:
    for args in (
        ["init", "-q"],
        ["config", "user.email", "probe@qdp.invalid"],
        ["config", "user.name", "QDP Cleanroom Probe"],
    ):
        res = run_cmd(["git", *args], cwd=repo_dir)
        assert res.returncode == 0, f"git {args} failed: {res.stderr}"


def probe_cargo_deny_blocks_gpl_and_unknown_git() -> None:
    deny_cfg = REPO_ROOT / "deny.toml"
    with tempfile.TemporaryDirectory(prefix="qdp-probe-deny-") as tmp:
        tmp_path = pathlib.Path(tmp)

        gpl_ws = tmp_path / "gpl_case"
        (gpl_ws / "gpl_dep" / "src").mkdir(parents=True)
        (gpl_ws / "src").mkdir(parents=True)
        (gpl_ws / "gpl_dep" / "Cargo.toml").write_text(
            '[package]\nname = "gpl_dep"\nversion = "0.1.0"\nedition = "2021"\nlicense = "GPL-3.0-only"\n',
            encoding="utf-8",
        )
        (gpl_ws / "gpl_dep" / "src" / "lib.rs").write_text("pub fn f() -> u8 { 1 }\n", encoding="utf-8")
        (gpl_ws / "Cargo.toml").write_text(
            '[package]\nname = "probe_app"\nversion = "0.1.0"\nedition = "2021"\nlicense = "Apache-2.0"\n'
            '[dependencies]\ngpl_dep = { path = "gpl_dep" }\n',
            encoding="utf-8",
        )
        (gpl_ws / "src" / "lib.rs").write_text("pub use gpl_dep::f;\n", encoding="utf-8")
        shutil.copy2(deny_cfg, gpl_ws / "deny.toml")
        res_gpl = run_cmd(
            ["cargo", "deny", "--manifest-path", str(gpl_ws / "Cargo.toml"), "check", "licenses", "bans", "sources"],
            cwd=gpl_ws,
        )
        assert res_gpl.returncode != 0, "expected cargo-deny to block GPL-3.0-only dependency"

        git_dep = tmp_path / "ext_git_crate"
        (git_dep / "src").mkdir(parents=True)
        init_git_repo(git_dep)
        (git_dep / "Cargo.toml").write_text(
            '[package]\nname = "ext_git_crate"\nversion = "0.1.0"\nedition = "2021"\nlicense = "Apache-2.0"\n',
            encoding="utf-8",
        )
        (git_dep / "src" / "lib.rs").write_text("pub fn g() -> u8 { 2 }\n", encoding="utf-8")
        assert run_cmd(["git", "add", "."], cwd=git_dep).returncode == 0
        assert run_cmd(["git", "commit", "-qm", "init"], cwd=git_dep).returncode == 0

        git_ws = tmp_path / "git_case"
        (git_ws / "src").mkdir(parents=True)
        git_url = git_dep.as_uri()
        (git_ws / "Cargo.toml").write_text(
            '[package]\nname = "git_probe"\nversion = "0.1.0"\nedition = "2021"\nlicense = "Apache-2.0"\n'
            f'[dependencies]\next_git_crate = {{ git = "{git_url}" }}\n',
            encoding="utf-8",
        )
        (git_ws / "src" / "lib.rs").write_text("pub use ext_git_crate::g;\n", encoding="utf-8")
        shutil.copy2(deny_cfg, git_ws / "deny.toml")
        res_git = run_cmd(
            ["cargo", "deny", "--manifest-path", str(git_ws / "Cargo.toml"), "check", "licenses", "bans", "sources"],
            cwd=git_ws,
        )
        assert res_git.returncode != 0, "expected cargo-deny to block unauthorized Git dependency"
    assert not tmp_path.exists()


def probe_salted_denylist_blocks_ngrams_hyphenated_and_committed() -> None:
    script = str(REPO_ROOT / "scripts" / "check_salted_denylist.py")
    with tempfile.TemporaryDirectory(prefix="qdp-probe-denylist-") as tmp:
        tmp_path = pathlib.Path(tmp)
        init_git_repo(tmp_path)
        salt = "probe-ephemeral-salt-20261213"
        t1 = "_".join(["synthetic", "desk", "canary"])
        t2 = " ".join(["shadow", "routing"])
        t3 = " ".join(["hidden", "carry", "overlay"])
        t4 = "-".join(["synthetic", "kebab", "canary"])
        denylist = tmp_path / ".ci" / "denylist.sha256"
        denylist.parent.mkdir(parents=True)
        denylist.write_text(
            f"salt={salt}\n"
            f"{check_salted_denylist.salted_sha256(salt, t1)}\n"
            f"{check_salted_denylist.salted_sha256(salt, t2)}\n"
            f"{check_salted_denylist.salted_sha256(salt, t3)}\n"
            f"{check_salted_denylist.salted_sha256(salt, t4)}\n",
            encoding="utf-8",
        )
        (tmp_path / "src.rs").write_text(
            f"pub fn demo() {{\n    let {t1} = 1;\n    let shadowRoutingFlag = 2;\n}}\n",
            encoding="utf-8",
        )
        (tmp_path / "notes.md").write_text(f" Run {t3} pipeline.\n", encoding="utf-8")
        (tmp_path / "params.toml").write_text(f'{t4} = true\n', encoding="utf-8")
        (tmp_path / "blob.bin").write_bytes(b"\x00\xff\xfe\x80non-utf8-binary")
        assert run_cmd(["git", "add", "."], cwd=tmp_path).returncode == 0

        res_hit = run_cmd([sys.executable, script, "--root", str(tmp_path)])
        assert res_hit.returncode == 1, f"expected exit 1 on denylist hit, got {res_hit.returncode}"
        for expected_loc in ("src.rs:2:", "src.rs:3:", "notes.md:1:", "params.toml:1:"):
            assert expected_loc in res_hit.stderr, f"missing {expected_loc} in {res_hit.stderr}"

        # Commit the denied files, then scrub the working tree without committing:
        # both default scan and `--rev HEAD` pre-push scan must still block the committed blobs.
        assert run_cmd(["git", "commit", "-qm", "commit denied blobs"], cwd=tmp_path).returncode == 0
        for clean_name in ("src.rs", "notes.md", "params.toml"):
            (tmp_path / clean_name).write_text("clean = 1\n", encoding="utf-8")
        res_masked_default = run_cmd([sys.executable, script, "--root", str(tmp_path)])
        assert res_masked_default.returncode == 1, "expected committed blob hit even when worktree is scrubbed"
        res_masked_rev = run_cmd([sys.executable, script, "--root", str(tmp_path), "--rev", "HEAD"])
        assert res_masked_rev.returncode == 1, "expected --rev HEAD to catch committed denied blob"

        bad_denylist = tmp_path / "corrupt.sha256"
        bad_denylist.write_text(f"salt={salt}\nnot_a_valid_sha256_hex\n", encoding="utf-8")
        res_bad = run_cmd([sys.executable, script, "--root", str(tmp_path), "--denylist", str(bad_denylist)])
        assert res_bad.returncode == 2, "expected fail-closed exit 2 on malformed denylist"
    assert not tmp_path.exists()


def probe_gitleaks_blocks_runtime_synthetic_secret() -> None:
    with tempfile.TemporaryDirectory(prefix="qdp-probe-gitleaks-") as tmp:
        tmp_path = pathlib.Path(tmp)
        init_git_repo(tmp_path)
        rng = random.Random(20261213)
        prefix = "".join(["g", "h", "p", "_"])
        token = prefix + "".join(rng.choice(string.ascii_letters + string.digits) for _ in range(36))
        (tmp_path / "config.toml").write_text(f'api_token = "{token}"\n', encoding="utf-8")
        assert run_cmd(["git", "add", "config.toml"], cwd=tmp_path).returncode == 0
        assert run_cmd(["git", "commit", "-qm", "inject synthetic token"], cwd=tmp_path).returncode == 0

        res = run_cmd(["gitleaks", "detect", "--source", str(tmp_path), "--redact"])
        assert res.returncode != 0, "expected gitleaks to block dynamically assembled synthetic token"
    assert not tmp_path.exists()


def probe_binary_audit_blocks_paths_symbols_and_redacts_secrets() -> None:
    script = str(REPO_ROOT / "scripts" / "audit_binary_symbols.py")
    with tempfile.TemporaryDirectory(prefix="qdp-probe-binary-") as tmp:
        tmp_path = pathlib.Path(tmp)
        dirty_bin = tmp_path / "qdp_dirty.bin"
        user_leak = "/" + "/".join(["Users", "alice", "secret", "alpha.rs"])
        dirty_bin.write_bytes(b"\x00\x01QDP\x00" + user_leak.encode("ascii") + b"\x00")
        res_dirty = run_cmd([sys.executable, script, "--binary", str(dirty_bin)])
        assert res_dirty.returncode == 1, "expected binary audit to reject /Users/alice/secret path"
        assert "macos_user_home_path" in res_dirty.stderr

        # Secret assignment must be rejected AND its secret value must be redacted from logs.
        secret_bin = tmp_path / "qdp_secret.bin"
        secret_val = "-".join(["synthetic", "redacted", "canary", "98765"])
        secret_assign = "_".join(["GITHUB", "TOKEN"]) + "=" + secret_val
        secret_bin.write_bytes(b"\x00\x01QDP\x00" + secret_assign.encode("ascii") + b"\x00")
        res_secret = run_cmd([sys.executable, script, "--binary", str(secret_bin)])
        assert res_secret.returncode == 1, "expected binary audit to reject embedded GITHUB_TOKEN assignment"
        assert "embedded_secret_assignment" in res_secret.stderr
        assert secret_val not in res_secret.stderr and secret_val not in res_secret.stdout

        # Full DuckDB namespace (`duckdb_close` and Mach-O underscore-prefixed `_duckdb_open`).
        for sym in ("_".join(["duckdb", "close"]), "_" + "_".join(["duckdb", "open"])):
            sym_bin = tmp_path / f"qdp_{sym}.bin"
            sym_bin.write_bytes(b"\x00\x01QDP\x00" + sym.encode("ascii") + b"\x00")
            res_sym = run_cmd([sys.executable, script, "--binary", str(sym_bin)])
            assert res_sym.returncode == 1, f"expected binary audit to reject {sym}"
            assert "forbidden_native_engine_symbol" in res_sym.stderr

        clean_bin = tmp_path / "qdp_clean.bin"
        clean_bin.write_bytes(b"\x00\x01/workspace/crates/qdp/src/main.rs\x00/cargo/registry/src/lib.rs\x00")
        res_clean = run_cmd([sys.executable, script, "--binary", str(clean_bin)])
        assert res_clean.returncode == 0, f"expected clean remapped binary to pass: {res_clean.stderr}"
    assert not tmp_path.exists()


def verify_clean_head_passes_all_gates() -> None:
    res_denylist = run_cmd(
        [sys.executable, str(REPO_ROOT / "scripts" / "check_salted_denylist.py"), "--root", str(REPO_ROOT)]
    )
    assert res_denylist.returncode == 0, f"HEAD failed salted denylist: {res_denylist.stderr}"

    res_deny = run_cmd(
        ["cargo", "deny", "--manifest-path", str(REPO_ROOT / "Cargo.toml"), "check", "licenses", "bans", "sources"],
        cwd=REPO_ROOT,
    )
    assert res_deny.returncode == 0, f"HEAD failed cargo-deny: {res_deny.stderr}"

    res_gitleaks = run_cmd(
        ["gitleaks", "detect", "--source", str(REPO_ROOT), "--log-opts=HEAD", "--redact"],
        cwd=REPO_ROOT,
    )
    assert res_gitleaks.returncode == 0, f"HEAD failed gitleaks: {res_gitleaks.stderr}"


def test_cleanroom_gates_block_synthetic_leaks_and_pass_head() -> None:
    probe_cargo_deny_blocks_gpl_and_unknown_git()
    probe_salted_denylist_blocks_ngrams_hyphenated_and_committed()
    probe_gitleaks_blocks_runtime_synthetic_secret()
    probe_binary_audit_blocks_paths_symbols_and_redacts_secrets()
    verify_clean_head_passes_all_gates()


class CleanroomGateTest(unittest.TestCase):
    def test_cleanroom_gates_block_synthetic_leaks_and_pass_head(self) -> None:
        test_cleanroom_gates_block_synthetic_leaks_and_pass_head()


if __name__ == "__main__":
    test_cleanroom_gates_block_synthetic_leaks_and_pass_head()
    print("cleanroom synthetic leak probes OK: all 4 leak classes blocked and HEAD passed")
