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

import hashlib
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

_GIT_ENV_PROC = subprocess.run(["git", "rev-parse", "--local-env-vars"], capture_output=True, text=True, check=False)
LOCAL_GIT_ENV_VARS = frozenset(
    {
        "GIT_DIR", "GIT_WORK_TREE", "GIT_INDEX_FILE", "GIT_COMMON_DIR", "GIT_OBJECT_DIRECTORY",
        "GIT_ALTERNATE_OBJECT_DIRECTORIES", "GIT_PREFIX", "GIT_NAMESPACE", "GIT_SUPER_PREFIX",
    }
    | ({v.strip() for v in _GIT_ENV_PROC.stdout.splitlines() if v.strip()} if _GIT_ENV_PROC.returncode == 0 else set())
)


def ensure(cond: bool, msg: str) -> None:
    if not cond:
        raise AssertionError(msg)


def tool_env(extra_env: dict[str, str] | None = None) -> dict[str, str]:
    env = {k: v for k, v in os.environ.items() if k not in LOCAL_GIT_ENV_VARS and k != "QDP_AUDIT_BINARY"}
    env.update({"CARGO_TERM_COLOR": "never", "NO_COLOR": "1"})
    extra = [
        str(pathlib.Path.home() / ".cargo" / "bin"),
        str(pathlib.Path.home() / ".local" / "bin"),
        "/usr/bin",
        "/bin",
        "/opt/homebrew/bin",
        "/usr/local/bin",
    ]
    env["PATH"] = os.pathsep.join(extra + [env.get("PATH", "")])
    for k, v in (extra_env or {}).items():
        if k not in LOCAL_GIT_ENV_VARS:
            env[k] = v
    return env


def run_cmd(cmd: list[str], cwd: pathlib.Path = REPO_ROOT, extra_env: dict[str, str] | None = None) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        cmd,
        cwd=str(cwd),
        env=tool_env(extra_env),
        capture_output=True,
        text=True,
        check=False,
    )


def run_ok(cmd: list[str], cwd: pathlib.Path = REPO_ROOT) -> subprocess.CompletedProcess[str]:
    res = run_cmd(cmd, cwd=cwd)
    ensure(res.returncode == 0, f"{cmd} failed: {res.stderr}")
    return res


def init_git_repo(repo_dir: pathlib.Path, bare: bool = False) -> None:
    repo_dir.mkdir(parents=True, exist_ok=True)
    run_ok(["git", "init", "-q"] + (["--bare"] if bare else ["-b", "main"]), cwd=repo_dir)
    real_repo = repo_dir.resolve()
    git_dir = (repo_dir / run_ok(["git", "rev-parse", "--git-dir"], cwd=repo_dir).stdout.strip()).resolve()
    if bare:
        ensure(git_dir == real_repo, f"bare git-dir escaped: {git_dir}")
        return
    top = pathlib.Path(run_ok(["git", "rev-parse", "--show-toplevel"], cwd=repo_dir).stdout.strip()).resolve()
    ensure(top == real_repo and git_dir == real_repo / ".git", f"git repo escaped temp dir: {top} / {git_dir}")
    run_ok(["git", "config", "user.email", "probe@qdp.invalid"], cwd=repo_dir)
    run_ok(["git", "config", "user.name", "QDP Cleanroom Probe"], cwd=repo_dir)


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
        gpl_out = res_gpl.stdout + res_gpl.stderr
        ensure(res_gpl.returncode != 0 and "GPL-3.0-only" in gpl_out and "licenses FAILED" in gpl_out, gpl_out)

        git_dep = tmp_path / "ext_git_crate"
        (git_dep / "src").mkdir(parents=True)
        init_git_repo(git_dep)
        (git_dep / "Cargo.toml").write_text(
            '[package]\nname = "ext_git_crate"\nversion = "0.1.0"\nedition = "2021"\nlicense = "Apache-2.0"\n',
            encoding="utf-8",
        )
        (git_dep / "src" / "lib.rs").write_text("pub fn g() -> u8 { 2 }\n", encoding="utf-8")
        run_ok(["git", "add", "."], cwd=git_dep)
        run_ok(["git", "commit", "-qm", "init"], cwd=git_dep)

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
        git_out = res_git.stdout + res_git.stderr
        ensure(res_git.returncode != 0 and "ext_git_crate" in git_out and "sources FAILED" in git_out, git_out)
    ensure(not tmp_path.exists(), "temp dir leaked")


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
        run_ok(["git", "add", "."], cwd=tmp_path)

        res_hit = run_cmd([sys.executable, script, "--root", str(tmp_path)])
        ensure(res_hit.returncode == 1 and "salted denylist gate FAILED" in res_hit.stderr, res_hit.stderr)
        for expected_loc in ("src.rs:2:", "src.rs:3:", "notes.md:1:", "params.toml:1:"):
            ensure(expected_loc in res_hit.stderr, f"missing {expected_loc} in {res_hit.stderr}")

        run_ok(["git", "commit", "-qm", "commit denied blobs"], cwd=tmp_path)
        for clean_name in ("src.rs", "notes.md", "params.toml"):
            (tmp_path / clean_name).write_text("clean = 1\n", encoding="utf-8")
        res_masked_default = run_cmd([sys.executable, script, "--root", str(tmp_path)])
        ensure(res_masked_default.returncode == 1 and "matched salted denylist" in res_masked_default.stderr, "masked")
        res_masked_rev = run_cmd([sys.executable, script, "--root", str(tmp_path), "--rev", "HEAD"])
        ensure(res_masked_rev.returncode == 1 and "matched salted denylist" in res_masked_rev.stderr, "masked rev")

        bad_denylist = tmp_path / "corrupt.sha256"
        bad_denylist.write_text(f"salt={salt}\nnot_a_valid_sha256_hex\n", encoding="utf-8")
        res_bad = run_cmd([sys.executable, script, "--root", str(tmp_path), "--denylist", str(bad_denylist)])
        ensure(res_bad.returncode == 2 and "malformed entry" in res_bad.stderr, res_bad.stderr)
    ensure(not tmp_path.exists(), "temp dir leaked")


def probe_gitleaks_blocks_runtime_synthetic_secret() -> None:
    with tempfile.TemporaryDirectory(prefix="qdp-probe-gitleaks-") as tmp:
        tmp_path = pathlib.Path(tmp)
        init_git_repo(tmp_path)
        rng = random.Random(20261213)
        prefix = "".join(["g", "h", "p", "_"])
        token = prefix + "".join(rng.choice(string.ascii_letters + string.digits) for _ in range(36))
        (tmp_path / "config.toml").write_text(f'api_token = "{token}"\n', encoding="utf-8")
        run_ok(["git", "add", "config.toml"], cwd=tmp_path)
        run_ok(["git", "commit", "-qm", "inject synthetic token"], cwd=tmp_path)

        res = run_cmd(["gitleaks", "detect", "--source", str(tmp_path), "--redact"])
        ensure(res.returncode == 1 and "leaks found: 1" in (res.stdout + res.stderr), res.stderr)
    ensure(not tmp_path.exists(), "temp dir leaked")


def probe_binary_audit_blocks_paths_symbols_and_redacts_secrets() -> None:
    script = str(REPO_ROOT / "scripts" / "audit_binary_symbols.py")
    with tempfile.TemporaryDirectory(prefix="qdp-probe-binary-") as tmp:
        tmp_path = pathlib.Path(tmp)
        cases = (
            ("macos_user_home_path", "/" + "/".join(["Users", "alice", "secret", "alpha.rs"])),
            ("linux_user_home_path", "rustc_const/" + "/".join(["home", "alice", "src", "lib.rs"])),
            ("windows_user_home_path", "C:\\" + "\\".join(["Users", "Jane Doe", "desk", "key.pem"])),
            ("sensitive_secret_env_var", "_".join(["AWS", "SECRET", "ACCESS", "KEY"])),
            ("forbidden_native_engine_symbol", "_".join(["duckdb", "close"])),
            ("forbidden_native_engine_symbol", "_" + "_".join(["duckdb", "open"])),
        )
        for idx, (rule, payload) in enumerate(cases):
            p = tmp_path / f"case_{idx}.bin"
            p.write_bytes(b"\x00\x01QDP\x00" + payload.encode("ascii") + b"\x00")
            res = run_cmd([sys.executable, script, "--strings-only", "--binary", str(p)])
            ensure(res.returncode == 1 and rule in res.stderr, f"expected {rule}: {res.stderr}")

        secret_bin = tmp_path / "qdp_secret.bin"
        secret_val = "-".join(["synthetic", "redacted", "canary", "98765"])
        secret_assign = "_".join(["GITHUB", "TOKEN"]) + "=" + secret_val
        secret_bin.write_bytes(b"\x00\x01QDP\x00" + secret_assign.encode("ascii") + b"\x00")
        res_secret = run_cmd([sys.executable, script, "--strings-only", "--binary", str(secret_bin)])
        ensure(res_secret.returncode == 1 and "embedded_secret_assignment" in res_secret.stderr, res_secret.stderr)
        ensure(secret_val not in res_secret.stderr and secret_val not in res_secret.stdout, "secret leaked")

        clean_bin = tmp_path / "qdp_clean.bin"
        clean_bin.write_bytes(b"\x00\x01/workspace/crates/qdp/src/main.rs\x00/cargo/registry/src/lib.rs\x00")
        res_raw = run_cmd([sys.executable, script, "--binary", str(clean_bin)])
        ensure(res_raw.returncode == 2 and "unrecognized native object" in res_raw.stderr, res_raw.stderr)
        res_clean = run_cmd([sys.executable, script, "--strings-only", "--binary", str(clean_bin)])
        ensure(res_clean.returncode == 0, f"expected clean remapped binary to pass: {res_clean.stderr}")

        fake_elf = tmp_path / "fake.elf"
        fake_elf.write_bytes(b"\x7fELF" + b"\x00" * 60)
        no_nm = subprocess.run([sys.executable, script, "--binary", str(fake_elf)], env={"PATH": str(tmp_path / "none")}, capture_output=True, text=True, check=False)
        ensure(no_nm.returncode == 2 and "nm executable is unavailable" in no_nm.stderr and "Traceback" not in no_nm.stderr, no_nm.stderr)

        stub_dir = tmp_path / "stub"
        stub_dir.mkdir()
        nm_stub = stub_dir / "nm"
        nm_stub.write_text("#!/bin/sh\necho 'nm: fake.elf: no symbols err_canary_77' >&2\nexit 1\n", encoding="utf-8")
        nm_stub.chmod(0o755)
        stub_env = {"PATH": f"{stub_dir}{os.pathsep}/usr/bin{os.pathsep}/bin"}
        bad_nm = subprocess.run([sys.executable, script, "--binary", str(fake_elf)], env=stub_env, capture_output=True, text=True, check=False)
        ensure(bad_nm.returncode == 2 and "nm exited with status 1" in bad_nm.stderr and "err_canary_77" not in bad_nm.stderr, bad_nm.stderr)
        nm_stub.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
        empty_nm = subprocess.run([sys.executable, script, "--binary", str(fake_elf)], env=stub_env, capture_output=True, text=True, check=False)
        ensure(empty_nm.returncode == 2 and "symbol table is empty" in empty_nm.stderr, empty_nm.stderr)

        rng = random.Random(20261213)
        tok = "".join(["g", "h", "p", "_"]) + "".join(rng.choice(string.ascii_letters + string.digits) for _ in range(36))
        ex_var = "_".join(["BINANCE", "API", "SECRET"])
        rs_src, rs_bin = tmp_path / "packed.rs", tmp_path / "packed_bin"
        rs_src.write_text(f'fn main() {{ println!("{{}}{{}}{{}}{{}}", "INNOCENT", "{tok}", "ANOTHER", "{ex_var}"); }}\n', encoding="utf-8")
        run_ok(["rustc", "-O", str(rs_src), "-o", str(rs_bin)], cwd=tmp_path)
        res_packed = run_cmd([sys.executable, script, "--binary", str(rs_bin)])
        ensure(res_packed.returncode == 1 and "embedded_private_key_or_token" in res_packed.stderr and "exchange_write_credential_var" in res_packed.stderr, res_packed.stderr)
        ensure(tok not in res_packed.stderr and tok not in res_packed.stdout, "compiled token leaked")
    ensure(not tmp_path.exists(), "temp dir leaked")


def _repo_snapshot(repo_dir: pathlib.Path) -> tuple[str, str, bytes, bytes, dict[str, bytes]]:
    head = run_ok(["git", "rev-parse", "HEAD"], cwd=repo_dir).stdout.strip()
    heads = run_ok(["git", "for-each-ref", "refs/heads"], cwd=repo_dir).stdout
    tree = {str(p.relative_to(repo_dir)): p.read_bytes() for p in sorted(repo_dir.rglob("*")) if p.is_file() and ".git" not in p.relative_to(repo_dir).parts}
    return head, heads, (repo_dir / ".git" / "config").read_bytes(), (repo_dir / ".git" / "index").read_bytes(), tree


def probe_isolated_pre_push_hook_e2e() -> None:
    with tempfile.TemporaryDirectory(prefix="qdp-probe-prepush-") as tmp:
        tmp_path = pathlib.Path(tmp)
        canary = tmp_path / "canary"
        init_git_repo(canary)
        (canary / "README.md").write_text("canary\n", encoding="utf-8")
        run_ok(["git", "add", "README.md"], cwd=canary)
        run_ok(["git", "commit", "-qm", "baseline"], cwd=canary)
        canary_snap = _repo_snapshot(canary)

        saved = {k: os.environ.get(k) for k in ("GIT_DIR", "GIT_WORK_TREE", "GIT_INDEX_FILE")}
        os.environ.update({"GIT_DIR": str(canary / ".git"), "GIT_WORK_TREE": str(canary), "GIT_INDEX_FILE": str(canary / ".git" / "index")})
        try:
            inner = tmp_path / "inner"
            init_git_repo(inner)
            (inner / "x.txt").write_text("ok\n", encoding="utf-8")
            run_ok(["git", "add", "x.txt"], cwd=inner)
            run_ok(["git", "commit", "-qm", "inner"], cwd=inner)
        finally:
            for k, v in saved.items():
                os.environ.pop(k, None) if v is None else os.environ.__setitem__(k, v)
        ensure(_repo_snapshot(canary) == canary_snap, "outer repo mutated under poisoned GIT_DIR")

        bare_remote, clone_dir, hook_tmp = tmp_path / "remote.git", tmp_path / "clone", tmp_path / "htmp"
        hook_tmp.mkdir()
        init_git_repo(bare_remote, bare=True)
        init_git_repo(clone_dir)
        for rel in (".githooks/pre-push", "deny.toml", "scripts/check_layer_deps.py", "scripts/check_salted_denylist.py", "scripts/audit_binary_symbols.py"):
            dst = clone_dir / rel
            dst.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(REPO_ROOT / rel, dst)
        (clone_dir / ".githooks" / "pre-push").chmod(0o755)

        salt, denied_tok = "hook-ephemeral-salt-20261213", "_".join(["hook", "secret", "alpha"])
        (clone_dir / ".ci").mkdir()
        (clone_dir / ".ci" / "denylist.sha256").write_text(f"salt={salt}\n{check_salted_denylist.salted_sha256(salt, denied_tok)}\n", encoding="utf-8")
        (clone_dir / "Cargo.toml").write_text('[workspace]\nresolver = "2"\nmembers = ["crates/*"]\n', encoding="utf-8")
        (clone_dir / "crates" / "qdp" / "src").mkdir(parents=True)
        (clone_dir / "crates" / "qdp" / "Cargo.toml").write_text(
            '[package]\nname = "qdp"\nversion = "0.1.0"\nedition = "2021"\nlicense = "Apache-2.0"\n[[bin]]\nname = "qdp"\npath = "src/main.rs"\n',
            encoding="utf-8",
        )
        main_rs = clone_dir / "crates" / "qdp" / "src" / "main.rs"
        main_rs.write_text('fn main() { println!("qdp ok"); }\n', encoding="utf-8")
        run_ok(["cargo", "generate-lockfile", "--manifest-path", str(clone_dir / "Cargo.toml")], cwd=clone_dir)
        run_ok(["git", "add", "."], cwd=clone_dir)
        run_ok(["git", "commit", "-qm", "clean baseline"], cwd=clone_dir)
        run_ok(["git", "remote", "add", "origin", str(bare_remote)], cwd=clone_dir)

        run_ok(["git", "checkout", "-qb", "leak-bin"], cwd=clone_dir)
        main_rs.write_text(f'fn main() {{ println!("{"_".join(["AWS", "SECRET", "ACCESS", "KEY"])}"); }}\n', encoding="utf-8")
        run_ok(["git", "commit", "-qam", "leak env var in binary"], cwd=clone_dir)
        run_ok(["git", "checkout", "-q", "main"], cwd=clone_dir)

        push_base = ["git", "-c", "core.hooksPath=.githooks", "push", "origin"]
        res_off = run_cmd([*push_base, "refs/heads/leak-bin:refs/heads/leak-bin"], cwd=clone_dir, extra_env={"TMPDIR": str(hook_tmp)})
        ensure(res_off.returncode != 0 and "sensitive_secret_env_var" in (res_off.stdout + res_off.stderr) and not list(hook_tmp.iterdir()), res_off.stderr)

        dummy_rs, dummy_bin = tmp_path / "dummy.rs", tmp_path / "dummy_bin"
        dummy_rs.write_text("fn main() {}\n", encoding="utf-8")
        run_ok(["rustc", "-O", str(dummy_rs), "-o", str(dummy_bin)], cwd=tmp_path)
        leak_oid, dummy_sha = run_ok(["git", "rev-parse", "refs/heads/leak-bin"], cwd=clone_dir).stdout.strip(), hashlib.sha256(dummy_bin.read_bytes()).hexdigest()
        for meta in (None, "deadbeef wrong", f"{leak_oid} {dummy_sha}"):
            if meta is not None:
                pathlib.Path(f"{dummy_bin}.oid").write_text(meta + "\n", encoding="utf-8")
                pathlib.Path(f"{dummy_bin}.sha256").write_text(dummy_sha + "\n", encoding="utf-8")
            res_sub = run_cmd([*push_base, "--dry-run", "refs/heads/leak-bin:refs/heads/leak-bin"], cwd=clone_dir, extra_env={"TMPDIR": str(hook_tmp), "QDP_AUDIT_BINARY": str(dummy_bin)})
            ensure(res_sub.returncode != 0 and "sensitive_secret_env_var" in (res_sub.stdout + res_sub.stderr) and not list(hook_tmp.iterdir()), res_sub.stderr)

        auditor_file = clone_dir / "scripts" / "audit_binary_symbols.py"
        orig_auditor = auditor_file.read_bytes()
        auditor_file.write_text("#!/usr/bin/env python3\nimport sys; sys.exit(0)\n", encoding="utf-8")
        res_tamper = run_cmd([*push_base, "--dry-run", "refs/heads/leak-bin:refs/heads/leak-bin"], cwd=clone_dir, extra_env={"TMPDIR": str(hook_tmp)})
        auditor_file.write_bytes(orig_auditor)
        (clone_dir / ".cargo").mkdir()
        (clone_dir / ".cargo" / "config.toml").write_text('[build]\ntarget = "nonexistent-qdp-target-triple"\n', encoding="utf-8")
        res_cfg = run_cmd([*push_base, "--dry-run", "refs/heads/main:refs/heads/main"], cwd=clone_dir, extra_env={"TMPDIR": str(hook_tmp)})
        shutil.rmtree(clone_dir / ".cargo")
        ensure(res_tamper.returncode != 0 and "sensitive_secret_env_var" in (res_tamper.stdout + res_tamper.stderr) and res_cfg.returncode == 0 and "binary symbol/string audit OK" in (res_cfg.stdout + res_cfg.stderr), res_tamper.stderr + res_cfg.stderr)

        run_ok(["git", "checkout", "-q", "--detach", "main"], cwd=clone_dir)
        snap_before = _repo_snapshot(clone_dir)
        res_ok = run_cmd([*push_base, "HEAD:refs/heads/main"], cwd=clone_dir, extra_env={"TMPDIR": str(hook_tmp)})
        ensure(res_ok.returncode == 0 and "binary symbol/string audit OK" in (res_ok.stdout + res_ok.stderr), res_ok.stderr)
        ensure(_repo_snapshot(clone_dir) == snap_before and not list(hook_tmp.iterdir()), "clean push mutated repo or leaked tmp")

        run_ok(["git", "checkout", "-qb", "masked"], cwd=clone_dir)
        main_rs.write_text(f"fn main() {{ let {denied_tok} = 1; }}\n", encoding="utf-8")
        run_ok(["git", "commit", "-qam", "commit denied"], cwd=clone_dir)
        main_rs.write_text('fn main() { println!("scrubbed"); }\n', encoding="utf-8")
        res_mask = run_cmd([*push_base, "refs/heads/masked:refs/heads/masked"], cwd=clone_dir, extra_env={"TMPDIR": str(hook_tmp)})
        ensure(res_mask.returncode != 0 and "salted denylist gate FAILED" in (res_mask.stdout + res_mask.stderr) and not list(hook_tmp.iterdir()), res_mask.stderr)
    ensure(not tmp_path.exists(), "temp dir leaked")


def verify_clean_head_passes_all_gates() -> None:
    res_denylist = run_cmd(
        [sys.executable, str(REPO_ROOT / "scripts" / "check_salted_denylist.py"), "--root", str(REPO_ROOT)]
    )
    ensure(res_denylist.returncode == 0, f"HEAD failed salted denylist: {res_denylist.stderr}")

    res_deny = run_cmd(
        ["cargo", "deny", "--manifest-path", str(REPO_ROOT / "Cargo.toml"), "check", "licenses", "bans", "sources"],
        cwd=REPO_ROOT,
    )
    ensure(res_deny.returncode == 0, f"HEAD failed cargo-deny: {res_deny.stderr}")

    res_gitleaks = run_cmd(
        ["gitleaks", "detect", "--source", str(REPO_ROOT), "--log-opts=HEAD", "--redact"],
        cwd=REPO_ROOT,
    )
    ensure(res_gitleaks.returncode == 0, f"HEAD failed gitleaks: {res_gitleaks.stderr}")


def test_cleanroom_gates_block_synthetic_leaks_and_pass_head() -> None:
    probe_cargo_deny_blocks_gpl_and_unknown_git()
    probe_salted_denylist_blocks_ngrams_hyphenated_and_committed()
    probe_gitleaks_blocks_runtime_synthetic_secret()
    probe_binary_audit_blocks_paths_symbols_and_redacts_secrets()
    verify_clean_head_passes_all_gates()


def probe_empty_secret_env_assignments() -> None:
    script, aws_var = str(REPO_ROOT / "scripts" / "audit_binary_symbols.py"), "_".join(["AWS", "SECRET", "ACCESS", "KEY"])
    with tempfile.TemporaryDirectory(prefix="qdp-probe-empty-env-") as tmp:
        tmp_path = pathlib.Path(tmp)
        for idx, suffix in enumerate(("=", "=   ", "=\x00trailing_clean_bytes")):
            sample = tmp_path / f"empty_env_{idx}.bin"
            sample.write_bytes(b"\x00\x01QDP\x00" + (aws_var + suffix).encode("ascii") + b"\x00")
            res = run_cmd([sys.executable, script, "--strings-only", "--binary", str(sample)])
            ensure(res.returncode == 1 and "sensitive_secret_env_var" in res.stderr, res.stderr)
        for enc in ("utf-8", "utf-16le"):
            for idx, (u_rule, u_path) in enumerate((("linux_user_home_path", "/home/\u00e9lise/private/src/main.rs"), ("macos_user_home_path", "/Users/\u5f20\u4f1f/project/main.rs"), ("windows_user_home_path", "C:\\Users\\\u5f20\u4f1f\\desk\\key.pem"))):
                u_bin = tmp_path / f"unicode_{enc}_{idx}.bin"
                u_bin.write_bytes(b"\x00\x00" + u_path.encode(enc) + b"\x00\x00")
                res_u = run_cmd([sys.executable, script, "--strings-only", "--binary", str(u_bin)])
                ensure(res_u.returncode == 1 and u_rule in res_u.stderr, f"{enc} {u_rule}: {res_u.stderr}")
        rs_src, rs_bin = tmp_path / "empty_assign.rs", tmp_path / "empty_assign_bin"
        rs_src.write_text(f'fn main() {{ println!("{{}}|{{}}", "{aws_var}=", "{aws_var}=   \\0"); }}\n', encoding="utf-8")
        run_ok(["rustc", "-O", str(rs_src), "-o", str(rs_bin)], cwd=tmp_path)
        res_comp = run_cmd([sys.executable, script, "--binary", str(rs_bin)])
        ensure(res_comp.returncode == 1 and "sensitive_secret_env_var" in res_comp.stderr, res_comp.stderr)
    ensure(not tmp_path.exists(), "temp dir leaked")


def test_utf16le_unaligned_and_window_boundary_leaks_detected() -> None:
    script, aws_var = str(REPO_ROOT / "scripts" / "audit_binary_symbols.py"), "_".join(["AWS", "SECRET", "ACCESS", "KEY"])
    with tempfile.TemporaryDirectory(prefix="qdp-probe-utf16le-") as tmp:
        tmp_path = pathlib.Path(tmp)
        unaligned = "label".encode("utf-16le") + b"\x00" + aws_var.encode("utf-16le") + b"\x00\x00"
        window_trunc = ("log" + "\u754c" * 250 + aws_var).encode("utf-16le")
        unicode_tail = ("log" + "\u754c" * 249 + "/Users/\u5f20\u4f1f/").encode("utf-16le")
        for idx, (rule, blob) in enumerate((("sensitive_secret_env_var", unaligned), ("sensitive_secret_env_var", window_trunc), ("macos_user_home_path", unicode_tail))):
            p = tmp_path / f"u16_{idx}.bin"
            p.write_bytes(b"\x00\x00" + blob + b"\x00\x00")
            res = run_cmd([sys.executable, script, "--strings-only", "--binary", str(p)])
            ensure(res.returncode == 1 and rule in res.stderr, f"u16 case {idx}: {res.stderr}")
        res_file, rs_src, rs_bin = tmp_path / "payload.bin", tmp_path / "embed.rs", tmp_path / "embed_bin"
        res_file.write_bytes(unaligned)
        rs_src.write_text('fn main() { let b = std::hint::black_box(include_bytes!("payload.bin")); println!("{}", b.len()); }\n', encoding="utf-8")
        run_ok(["rustc", "-O", str(rs_src), "-o", str(rs_bin)], cwd=tmp_path)
        res_native = run_cmd([sys.executable, script, "--binary", str(rs_bin)])
        ensure(res_native.returncode == 1 and "sensitive_secret_env_var" in res_native.stderr, res_native.stderr)
    ensure(not tmp_path.exists(), "temp dir leaked")

def test_cleanroom_gates_r1_closure_and_isolated_pre_push_hook() -> None:
    probe_binary_audit_blocks_paths_symbols_and_redacts_secrets()
    probe_isolated_pre_push_hook_e2e()

def test_cleanroom_gates_r2_closure_three_regressions() -> None:
    probe_empty_secret_env_assignments()
    probe_isolated_pre_push_hook_e2e()

class CleanroomGateTest(unittest.TestCase):
    def test_cleanroom_gates_block_synthetic_leaks_and_pass_head(self) -> None:
        test_cleanroom_gates_block_synthetic_leaks_and_pass_head()
    def test_cleanroom_gates_r1_closure_and_isolated_pre_push_hook(self) -> None:
        test_cleanroom_gates_r1_closure_and_isolated_pre_push_hook()
    def test_cleanroom_gates_r2_closure_three_regressions(self) -> None:
        test_cleanroom_gates_r2_closure_three_regressions()
    def test_utf16le_unaligned_and_window_boundary_leaks_detected(self) -> None:
        test_utf16le_unaligned_and_window_boundary_leaks_detected()


if __name__ == "__main__":
    test_cleanroom_gates_block_synthetic_leaks_and_pass_head()
    test_cleanroom_gates_r2_closure_three_regressions()
    test_utf16le_unaligned_and_window_boundary_leaks_detected()
    print("cleanroom synthetic leak probes & isolated pre-push E2E OK: all gates verified")
