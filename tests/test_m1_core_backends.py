"""Tests for M1: core domain models, security, CAS snapshots, ledger, and backends."""

from __future__ import annotations

import asyncio
import json
import os
import stat
import sys
from pathlib import Path
from types import SimpleNamespace
from typing import Self

import httpx
import pytest

from gembridge.backends import (
    DockerBackend,
    LocalBackend,
    MultiRootRouter,
    PeerBackend,
    SSHBackend,
    WSLBackend,
    apply_patch_text,
    decode_wsl_output,
    discover_docker_containers,
    discover_wsl_distros,
    generate_pairing_code,
    parse_ssh_config,
    validate_pairing_code,
)
from gembridge.core import (
    RECEIPT_MAX_BYTES,
    AppConfig,
    BackendConfig,
    BoundedRingBuffer,
    CASSnapshotStore,
    ChangesetOperation,
    CommandBlockedError,
    GroundTruthLedger,
    OutputCompactor,
    PathEscapeError,
    PeerOptions,
    PermissionDeniedError,
    PermissionPolicy,
    SSHOptions,
    TaskCapsule,
    WorkspaceRoot,
    check_catastrophic_command,
    ensure_within_posix_root,
    ensure_within_root,
    redact_secrets,
    sha256_bytes,
)


def test_models_and_task_capsule() -> None:
    cfg = AppConfig(
        backends=[
            BackendConfig(
                backend_id="local",
                kind="local",
                roots=[WorkspaceRoot(root_id="app", path="D:/work/app", is_primary=True)],
            )
        ]
    )
    assert cfg.model_mode == "auto"
    assert cfg.cas_max_bytes == 50 * 1024 * 1024
    capsule = TaskCapsule(task_id="T42", instructions="Refactor parser module")
    trigger = capsule.short_trigger("GemBridge")
    assert "#T42" in trigger
    assert "get_pending_task" in trigger
    assert len(trigger) <= 80
    op = ChangesetOperation(op="write", path="a.py", content="print(1)\n")
    assert op.op == "write"


def test_path_containment_and_prefix_attack(tmp_path: Path) -> None:
    root = tmp_path / "app"
    sibling = tmp_path / "app2"
    root.mkdir()
    sibling.mkdir()
    (root / "ok.txt").write_text("ok", encoding="utf-8")
    (sibling / "secret.txt").write_text("no", encoding="utf-8")

    # Valid path inside root (including non-existent child)
    assert ensure_within_root("sub/new.py", root) == (root / "sub" / "new.py").resolve()
    assert ensure_within_root(root / "ok.txt", root) == (root / "ok.txt").resolve()

    # Traversal escapes
    with pytest.raises(PathEscapeError):
        ensure_within_root("../app2/secret.txt", root)
    with pytest.raises(PathEscapeError):
        ensure_within_root(sibling / "secret.txt", root)
    with pytest.raises(PathEscapeError):
        ensure_within_root("bad\x00name.txt", root)

    # POSIX remote containment
    assert ensure_within_posix_root("src/main.py", "/srv/repo") == "/srv/repo/src/main.py"
    with pytest.raises(PathEscapeError):
        ensure_within_posix_root("../repo2/x", "/srv/repo")
    with pytest.raises(PathEscapeError):
        ensure_within_posix_root("/etc/passwd", "/srv/repo")

    # Symlink escape test (skip only if OS forbids symlink creation)
    outside = tmp_path / "outside.txt"
    outside.write_text("outside", encoding="utf-8")
    link = root / "link.txt"
    try:
        os.symlink(outside, link)
    except (OSError, NotImplementedError):
        pytest.skip("Symlink creation requires elevated privileges on this Windows host.")
    with pytest.raises(PathEscapeError):
        ensure_within_root("link.txt", root)


@pytest.mark.parametrize(
    "cmd",
    [
        "rm -rf /",
        "sudo rm -fr /*",
        "rm -r -f /etc/*",
        "mkfs.ext4 /dev/sda1",
        "format C:",
        "format-volume -DriveLetter D",
        "diskpart",
        "bcdedit /set test",
        "dd if=/dev/zero of=/dev/sda bs=1M",
        "rd /s /q C:\\",
        "Remove-Item -Recurse -Force C:\\*",
        "vssadmin delete shadows /all",
        "cipher /w:C:\\",
        "reg delete HKLM\\SOFTWARE\\Foo",
        ":(){ :|:& };:",
        "echo hi > /dev/sda",
    ],
)
def test_catastrophic_command_blocked(cmd: str) -> None:
    decision = check_catastrophic_command(cmd)
    assert not decision.allowed
    policy = PermissionPolicy("full_auto")
    with pytest.raises(CommandBlockedError):
        policy.authorize_command(cmd)


@pytest.mark.parametrize(
    "cmd",
    [
        "pytest tests/ -q",
        "python -c 'print(123)'",
        "rm -rf build/dist",
        "git status --short",
        "echo formatting report",
    ],
)
def test_safe_commands_allowed(cmd: str) -> None:
    assert check_catastrophic_command(cmd).allowed


def test_permission_policy_modes(tmp_path: Path) -> None:
    ro = PermissionPolicy("read_only")
    assert ro.authorize_path("a.txt", tmp_path, "read") == (tmp_path / "a.txt").resolve()
    with pytest.raises(PermissionDeniedError):
        ro.authorize_path("a.txt", tmp_path, "write")
    with pytest.raises(PermissionDeniedError):
        ro.authorize_command("pytest")

    fa = PermissionPolicy("full_auto")
    with pytest.raises(PermissionDeniedError):
        fa.authorize_path("a.txt", tmp_path, "write", root_read_only=True)


def test_secret_redaction() -> None:
    sample = (
        "OPENAI=sk-proj-1234567890abcdefghijklmnop "
        "GH=ghp_1234567890abcdefghij1234 "
        "G=AIzaSyDummyKeyValue123456789012345 "
        "Authorization: Bearer eyJhbGciOiJIUzI1NiJ9.payload.sig "
        "password=SuperSecretValue "
        "https://alice:hunter2@git.example.com/repo.git"
    )
    redacted = redact_secrets(sample)
    for leak in ("sk-proj-1234567890", "ghp_1234567890", "AIzaSyDummyKeyValue", "SuperSecretValue", "hunter2"):
        assert leak not in redacted
    assert "eyJhbGciOiJIUzI1NiJ9" not in redacted
    assert "REDACTED" in redacted


def test_cas_snapshot_dedup_lru_and_rollback(tmp_path: Path) -> None:
    f1 = tmp_path / "a.txt"
    f2 = tmp_path / "b.txt"
    f3 = tmp_path / "new.txt"
    f1.write_text("alpha-v1", encoding="utf-8")
    f2.write_text("beta-v1", encoding="utf-8")

    store = CASSnapshotStore(tmp_path, max_bytes=2048)
    m1 = store.create_snapshot([f1, f2, f3], task_id="T1", note="before edit")
    assert store.blob_count() == 2

    # Same content stored again should deduplicate
    store.create_snapshot([f1, f2], task_id="T2")
    assert store.blob_count() == 2

    # Mutate workspace: modify f1, delete f2, create f3
    f1.write_text("alpha-v2", encoding="utf-8")
    f2.unlink()
    f3.write_text("created-during-task", encoding="utf-8")
    m1_post = store.record_post_state(m1.snapshot_id)
    assert any(e.rel_path == "new.txt" and e.existed_after for e in m1_post.entries)

    # Atomic 1-click rollback
    report = store.rollback(m1.snapshot_id)
    assert set(report["restored"]) == {"a.txt", "b.txt"}
    assert report["deleted"] == ["new.txt"]
    assert f1.read_text(encoding="utf-8") == "alpha-v1"
    assert f2.read_text(encoding="utf-8") == "beta-v1"
    assert not f3.exists()

    # LRU eviction under small budget
    lru_store = CASSnapshotStore(tmp_path / "lru_ws", max_bytes=1200)
    b1 = lru_store.store_blob(b"A" * 500)
    b2 = lru_store.store_blob(b"B" * 500)
    # Touch b1 so b2 becomes least recently used
    assert lru_store.read_blob(b1) == b"A" * 500
    b3 = lru_store.store_blob(b"C" * 500)
    assert lru_store.total_blob_bytes() <= 1200
    assert (lru_store.cas_dir / b1).is_file()
    assert (lru_store.cas_dir / b3).is_file()
    assert not (lru_store.cas_dir / b2).is_file()


def test_ring_buffer_compactor_and_ledger_budget() -> None:
    ring = BoundedRingBuffer(max_bytes=1024)
    for i in range(40):
        ring.append(f"line-{i:02d}-" + ("x" * 60) + "\n")
    assert ring.current_bytes <= 1024
    assert ring.dropped_bytes > 0
    assert "line-39-" in ring.get_text()

    compactor = OutputCompactor(max_bytes=4096)
    huge = "\n".join(f"row-{i:04d} password=secretval-{i} " + ("z" * 40) for i in range(300))
    res = compactor.compact(huge)
    assert res.truncated
    assert len(res.text.encode("utf-8")) <= 4096
    assert "secretval-" not in res.text
    assert "truncated" in res.text

    page1 = compactor.slice_page("abcdefghij" * 600, cursor=0, page_bytes=2048)
    assert page1.next_cursor is not None
    page2 = compactor.slice_page("abcdefghij" * 600, cursor=page1.next_cursor, page_bytes=2048)
    assert len(page1.text) == 2048
    assert page2.cursor == page1.next_cursor

    ledger = GroundTruthLedger("T99", snapshot_id="snap_abc")
    for i in range(60):
        ledger.record_file_change(
            f"src/pkg/module_{i:02d}.py",
            pre_sha256="0" * 64,
            post_sha256=sha256_bytes(f"v{i}".encode()),
            bytes_after=100 + i,
        )
    # Revert one file back to pre_sha -> should be omitted as unchanged
    ledger.record_file_change("src/pkg/module_00.py", pre_sha256="9" * 64, post_sha256="0" * 64)
    for i in range(15):
        ledger.record_command(
            f"pytest test_{i}.py",
            exit_code=0,
            duration_ms=120,
            stdout="ok " * 200,
        )
    receipt = ledger.build_receipt(status="completed", summary="Batch refactor verified.")
    raw = json.dumps(receipt.model_dump(), ensure_ascii=True, separators=(",", ":"))
    assert len(raw.encode("utf-8")) <= RECEIPT_MAX_BYTES
    assert receipt.truncated
    assert receipt.omitted_files_count > 0 or receipt.omitted_commands_count > 0
    assert all(f.path != "src/pkg/module_00.py" for f in receipt.files_changed)


def test_multi_root_longest_prefix_router(tmp_path: Path) -> None:
    base = tmp_path / "workspace"
    nested = base / "subpkg"
    base.mkdir()
    nested.mkdir()
    router = MultiRootRouter(
        [
            WorkspaceRoot(root_id="base", path=str(base), is_primary=True),
            WorkspaceRoot(root_id="sub", path=str(nested), read_only=True),
        ]
    )
    cfg, _, target = router.resolve(str(nested / "file.py"))
    assert cfg.root_id == "sub"
    assert cfg.read_only is True
    assert target == (nested / "file.py").resolve()

    cfg2, _, target2 = router.resolve("sub:hello.py")
    assert cfg2.root_id == "sub"
    assert target2 == (nested / "hello.py").resolve()

    cfg3, _, _ = router.resolve("README.md")
    assert cfg3.root_id == "base"

    with pytest.raises(PathEscapeError):
        router.resolve("sub:../escape.py")
    with pytest.raises(PathEscapeError):
        router.resolve(str(tmp_path / "other.py"))


def test_apply_patch_search_replace_and_unified() -> None:
    src = "def add(a, b):\n    return a + b\n\ndef sub(a, b):\n    return a - b\n"
    sr_patch = (
        "<<<<<<< SEARCH\n"
        "    return a + b\n"
        "=======\n"
        "    return int(a) + int(b)\n"
        ">>>>>>> REPLACE\n"
    )
    out, count = apply_patch_text(src, sr_patch)
    assert count == 1
    assert "return int(a) + int(b)" in out

    diff = (
        "--- a/math.py\n"
        "+++ b/math.py\n"
        "@@ -4,2 +4,2 @@\n"
        " def sub(a, b):\n"
        "-    return a - b\n"
        "+    return int(a) - int(b)\n"
    )
    out2, count2 = apply_patch_text(out, diff)
    assert count2 == 1
    assert "return int(a) - int(b)" in out2


async def test_local_backend_full_lifecycle(tmp_path: Path) -> None:
    backend = LocalBackend(
        [WorkspaceRoot(root_id="main", path=str(tmp_path), is_primary=True)]
    )
    try:
        w = await backend.write_file("src/app.py", "alpha = 1\nbeta = 2\ngamma = 3\n")
        assert w.created
        r = await backend.read_file("src/app.py", start_line=2, end_line=3)
        assert r.content == "beta = 2\ngamma = 3\n"
        assert r.total_lines == 3

        p = await backend.apply_patch(
            "src/app.py",
            "<<<<<<< SEARCH\nbeta = 2\n=======\nbeta = 20\n>>>>>>> REPLACE\n",
        )
        assert p.pre_sha256 == w.post_sha256
        assert p.hunks_applied == 1

        tree = await backend.list_tree(".", max_depth=3)
        assert any(e.path == "src/app.py" and e.kind == "file" for e in tree)

        s = await backend.search_text("beta = 20", glob="*.py")
        assert len(s.matches) == 1
        assert s.matches[0].line == 2

        res = await backend.exec_command(f'"{sys.executable}" -c "print(\'hello-local\')"')
        assert res.exit_code == 0
        assert "hello-local" in res.stdout

        # Background task completion + cursor poll
        bg = await backend.start_bg_task(
            f'"{sys.executable}" -c "import time; print(\'step1\', flush=True); time.sleep(0.1); print(\'step2\', flush=True)"'
        )
        info = bg
        for _ in range(30):
            info = await backend.poll_bg_task(bg.task_id, cursor=0)
            if info.state == "completed":
                break
            await asyncio.sleep(0.05)
        assert info.state == "completed"
        assert "step1" in info.output and "step2" in info.output

        # Background task cancellation
        bg2 = await backend.start_bg_task(
            f'"{sys.executable}" -c "import time; time.sleep(30)"'
        )
        cancelled = await backend.cancel_bg_task(bg2.task_id)
        assert cancelled.state == "cancelled"

        # Escape & delete
        with pytest.raises(PathEscapeError):
            await backend.read_file("../outside.txt")
        d = await backend.delete_file("src/app.py")
        assert d.deleted
    finally:
        await backend.close()


def test_parse_ssh_config_with_include(tmp_path: Path) -> None:
    inc = tmp_path / "extra.conf"
    inc.write_text(
        "Host gpu-box\n  HostName 10.0.0.9\n  User ml\n  Port 2222\n  IdentityFile ~/.ssh/id_gpu\n",
        encoding="utf-8",
    )
    cfg = tmp_path / "config"
    cfg.write_text(
        f"Include {inc}\n"
        "Host *\n  ServerAliveInterval 60\n"
        "Host prod\n  HostName example.org\n  User deploy\n  ProxyJump bastion\n",
        encoding="utf-8",
    )
    hosts = parse_ssh_config(cfg)
    by_alias = {h.alias: h for h in hosts}
    assert set(by_alias.keys()) == {"gpu-box", "prod"}
    assert by_alias["gpu-box"].port == 2222
    assert by_alias["gpu-box"].hostname == "10.0.0.9"
    assert by_alias["prod"].proxy_jump == "bastion"


class _FakeSFTPFile:
    def __init__(self, store: dict[str, bytes], path: str, mode: str) -> None:
        self._store = store
        self._path = path
        self._mode = mode

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(self, *args: object) -> None:
        return None

    async def read(self) -> bytes:
        return self._store[self._path]

    async def write(self, data: bytes) -> None:
        self._store[self._path] = data


class _FakeSFTP:
    def __init__(self, store: dict[str, bytes]) -> None:
        self.store = store

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(self, *args: object) -> None:
        return None

    def open(self, path: str, mode: str) -> _FakeSFTPFile:
        return _FakeSFTPFile(self.store, path, mode)

    async def exists(self, path: str) -> bool:
        return path in self.store

    async def makedirs(self, path: str, exist_ok: bool = True) -> None:
        return None

    async def posix_rename(self, src: str, dst: str) -> None:
        self.store[dst] = self.store.pop(src)

    async def remove(self, path: str) -> None:
        self.store.pop(path, None)

    async def scandir(self, path: str) -> list[SimpleNamespace]:
        prefix = path.rstrip("/") + "/"
        out = []
        for full, data in self.store.items():
            if full.startswith(prefix):
                rest = full[len(prefix) :]
                if "/" not in rest:
                    out.append(
                        SimpleNamespace(
                            filename=rest,
                            attrs=SimpleNamespace(permissions=stat.S_IFREG | 0o644, size=len(data)),
                        )
                    )
        return out


class _FakeSSHConn:
    def __init__(self) -> None:
        self.files: dict[str, bytes] = {"/srv/app/hello.py": b"print('old')\n"}
        self.commands: list[str] = []
        self.closed = False

    def is_closed(self) -> bool:
        return self.closed

    def start_sftp_client(self) -> _FakeSFTP:
        return _FakeSFTP(self.files)

    async def run(self, cmd: str, check: bool = False) -> SimpleNamespace:
        self.commands.append(cmd)
        if "grep " in cmd:
            return SimpleNamespace(
                exit_status=0,
                stdout="/srv/app/hello.py:1:print('new')\n",
                stderr="",
            )
        if "nohup sh -c" in cmd:
            return SimpleNamespace(exit_status=0, stdout="4321\n", stderr="")
        if "__GB_STATE__" in cmd:
            return SimpleNamespace(
                exit_status=0,
                stdout="__GB_STATE__:completed\n__GB_PID__:4321\n__GB_EXIT__:0\n__GB_LOG_BEGIN__\ndone!\n",
                stderr="",
            )
        if "kill -TERM" in cmd:
            return SimpleNamespace(exit_status=0, stdout="4321", stderr="")
        return SimpleNamespace(exit_status=0, stdout="remote-ok\n", stderr="")

    def close(self) -> None:
        self.closed = True

    async def wait_closed(self) -> None:
        return None


async def test_ssh_backend_mocked() -> None:
    conn = _FakeSSHConn()

    async def _connect(_opts: SSHOptions) -> _FakeSSHConn:
        return conn

    ssh = SSHBackend(SSHOptions(host="10.0.0.5", username="dev"), "/srv/app", connector=_connect)
    r = await ssh.read_file("hello.py")
    assert "old" in r.content

    w = await ssh.write_file("notes.txt", "abc\n")
    assert w.created
    p = await ssh.apply_patch(
        "hello.py", "<<<<<<< SEARCH\nold\n=======\nnew\n>>>>>>> REPLACE\n"
    )
    assert p.hunks_applied == 1

    tree = await ssh.list_tree(".")
    assert {e.path for e in tree} == {"hello.py", "notes.txt"}

    s = await ssh.search_text("new")
    assert len(s.matches) == 1

    ex = await ssh.exec_command("echo hi")
    assert ex.exit_code == 0 and "remote-ok" in ex.stdout

    bg = await ssh.start_bg_task("sleep 1")
    assert bg.pid == 4321
    polled = await ssh.poll_bg_task(bg.task_id)
    assert polled.state == "completed" and "done!" in polled.output
    cancelled = await ssh.cancel_bg_task(bg.task_id)
    assert cancelled.state == "cancelled"

    with pytest.raises(PathEscapeError):
        await ssh.read_file("/etc/shadow")
    with pytest.raises(CommandBlockedError):
        await ssh.exec_command("rm -rf /")

    await ssh.close()
    assert conn.closed


async def test_wsl_docker_discovery_and_peer_backend() -> None:
    # WSL UTF-16LE verbose output
    raw_wsl_v = (
        "  NAME      STATE           VERSION\r\n"
        "* Ubuntu    Running         2\r\n"
        "  Debian    Stopped         2\r\n"
    ).encode("utf-16-le")
    assert "Ubuntu" in decode_wsl_output(raw_wsl_v)

    async def wsl_runner(argv, input_bytes=None, timeout_s=60.0):
        if argv == ["wsl", "-l", "-v"]:
            return 0, raw_wsl_v, b""
        if "cat --" in argv[-1]:
            return 0, b"hello wsl\n", b""
        return 0, b"wsl-ok\n", b""

    distros = await discover_wsl_distros(runner=wsl_runner)
    assert len(distros) == 2
    assert distros[0].name == "Ubuntu" and distros[0].is_default and distros[0].version == 2

    # Fallback to -l -q
    async def wsl_q_runner(argv, input_bytes=None, timeout_s=60.0):
        if "-v" in argv:
            return 1, b"", b"unsupported"
        return 0, "Ubuntu-24.04\r\n".encode("utf-16-le"), b""

    distros_q = await discover_wsl_distros(runner=wsl_q_runner)
    assert [d.name for d in distros_q] == ["Ubuntu-24.04"]

    wsl_be = WSLBackend("Ubuntu", "/home/dev/proj", runner=wsl_runner)
    wsl_r = await wsl_be.read_file("a.txt")
    assert wsl_r.content == "hello wsl\n"
    wsl_ex = await wsl_be.exec_command("uname -a")
    assert "wsl-ok" in wsl_ex.stdout

    # Docker discovery + exec
    docker_json = (
        b'{"ID":"abc123","Names":"dev-api","Image":"python:3.12","Status":"Up 2 hours"}\n'
        b'{"ID":"def456","Names":"pg","Image":"postgres:16","Status":"Up 2 hours"}\n'
    )

    async def docker_runner(argv, input_bytes=None, timeout_s=60.0):
        if argv[:2] == ["docker", "ps"]:
            return 0, docker_json, b""
        return 0, b"docker-ok\n", b""

    containers = await discover_docker_containers(runner=docker_runner)
    assert [c.name for c in containers] == ["dev-api", "pg"]
    docker_be = DockerBackend("dev-api", "/app", runner=docker_runner)
    d_ex = await docker_be.exec_command("python --version")
    assert "docker-ok" in d_ex.stdout

    # Peer pairing code & mocked RPC
    code = generate_pairing_code()
    assert validate_pairing_code(code)
    assert not validate_pairing_code("12ab56")

    def handler(request: httpx.Request) -> httpx.Response:
        assert request.headers["X-GemBridge-Pairing-Code"] == code
        payload = json.loads(request.content.decode("utf-8"))
        if payload["method"] == "exec_command":
            return httpx.Response(
                200,
                json={
                    "command": payload["params"]["command"],
                    "cwd": "/peer/app",
                    "exit_code": 0,
                    "stdout": "peer-ok\n",
                    "stderr": "",
                    "duration_ms": 5,
                },
            )
        return httpx.Response(404)

    peer = PeerBackend(
        PeerOptions(hub_url="http://127.0.0.1:19999", pairing_code=code),
        transport=httpx.MockTransport(handler),
    )
    p_ex = await peer.exec_command("echo hi")
    assert p_ex.stdout == "peer-ok\n"
    await peer.close()
