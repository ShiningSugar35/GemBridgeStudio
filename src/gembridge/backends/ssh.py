"""Agentless asyncssh + SFTP backend, ~/.ssh/config scanner, and durable nohup tasks."""

from __future__ import annotations

import asyncio
import contextlib
import os
import posixpath
import re
import shlex
import stat
import time
import uuid
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from gembridge.backends.base import (
    BgState,
    BgTaskInfo,
    DeleteResult,
    ExecResult,
    ExecutionBackend,
    FileReadResult,
    PatchResult,
    SearchMatch,
    SearchResult,
    TreeEntry,
    WriteResult,
    apply_patch_text,
    sanitize_match_text,
)
from gembridge.core.ledger import DEFAULT_OUTPUT_MAX_BYTES, OutputCompactor
from gembridge.core.models import PermissionMode, SSHOptions
from gembridge.core.security import (
    ActionKind,
    PermissionPolicy,
    redact_secrets,
)
from gembridge.core.snapshots import sha256_bytes


@dataclass(slots=True)
class SSHHostConfig:
    """Parsed concrete host entry from ~/.ssh/config."""

    alias: str
    hostname: str | None = None
    user: str | None = None
    port: int = 22
    identity_file: str | None = None
    proxy_jump: str | None = None
    options: dict[str, str] = field(default_factory=dict)


def _strip_ssh_comment(line: str) -> str:
    stripped = line.strip()
    if not stripped or stripped.startswith("#"):
        return ""
    return stripped


def parse_ssh_config(
    config_path: str | Path | None = None,
    *,
    include_wildcards: bool = False,
) -> list[SSHHostConfig]:
    """Parse ~/.ssh/config (including Include directives) into SSHHostConfig entries."""
    root_path = Path(config_path) if config_path is not None else (Path.home() / ".ssh" / "config")
    visited: set[Path] = set()
    entries: list[SSHHostConfig] = []

    def _parse_file(path: Path) -> None:
        try:
            resolved = path.expanduser().resolve()
        except OSError:
            return
        if resolved in visited or not resolved.is_file():
            return
        visited.add(resolved)

        try:
            lines = resolved.read_text(encoding="utf-8", errors="replace").splitlines()
        except OSError:
            return

        current_hosts: list[SSHHostConfig] = []
        for raw_line in lines:
            line = _strip_ssh_comment(raw_line)
            if not line:
                continue
            parts = re.split(r"[\s=]+", line, maxsplit=1)
            if len(parts) < 2:
                continue
            key, val = parts[0].lower(), parts[1].strip().strip('"')

            if key == "include":
                inc_pattern = Path(val).expanduser()
                if inc_pattern.is_absolute():
                    inc_paths = sorted(inc_pattern.parent.glob(inc_pattern.name))
                else:
                    inc_paths = sorted(resolved.parent.glob(val))
                for inc_path in inc_paths:
                    _parse_file(inc_path)
                continue

            if key == "host":
                aliases = val.split()
                current_hosts = []
                for alias in aliases:
                    is_wildcard = any(ch in alias for ch in ("*", "?", "!"))
                    if is_wildcard and not include_wildcards:
                        continue
                    cfg = SSHHostConfig(alias=alias)
                    entries.append(cfg)
                    current_hosts.append(cfg)
                continue

            if key == "match":
                current_hosts = []
                continue

            for cfg in current_hosts:
                if key == "hostname":
                    cfg.hostname = val
                elif key == "user":
                    cfg.user = val
                elif key == "port":
                    with contextlib.suppress(ValueError):
                        cfg.port = int(val)
                elif key == "identityfile":
                    cfg.identity_file = str(Path(val).expanduser())
                elif key == "proxyjump":
                    cfg.proxy_jump = val
                else:
                    cfg.options[key] = val

    _parse_file(root_path)
    return entries


ConnectorFactory = Callable[[SSHOptions], Awaitable[Any]]


async def _default_asyncssh_connect(options: SSHOptions) -> Any:
    import asyncssh

    kwargs: dict[str, Any] = {
        "host": options.host,
        "port": options.port,
        "connect_timeout": options.connect_timeout_s,
        "known_hosts": options.known_hosts,
    }
    if options.username:
        kwargs["username"] = options.username
    if options.identity_file:
        kwargs["client_keys"] = [options.identity_file]
    if options.password_env:
        pw = os.environ.get(options.password_env)
        if pw:
            kwargs["password"] = pw
    if options.proxy_jump:
        kwargs["tunnel"] = options.proxy_jump
    return await asyncssh.connect(**kwargs)


def _decode_out(value: Any) -> str:
    if value is None:
        return ""
    if isinstance(value, bytes):
        return value.decode("utf-8", errors="replace")
    return str(value)


def _validate_task_id(task_id: str) -> str:
    if not task_id or not re.fullmatch(r"[A-Za-z0-9._-]+", task_id):
        raise ValueError(f"Invalid background task_id: {task_id!r}")
    return task_id


class SSHBackend(ExecutionBackend):
    """Agentless asyncssh + SFTP execution backend with durable nohup background tasks."""

    def __init__(
        self,
        options: SSHOptions,
        remote_root: str,
        *,
        permission_mode: PermissionMode = "full_auto",
        root_read_only: bool = False,
        output_max_bytes: int = DEFAULT_OUTPUT_MAX_BYTES,
        connector: ConnectorFactory | None = None,
    ) -> None:
        self.options = options
        self.remote_root = posixpath.normpath(remote_root)
        self.root_read_only = root_read_only
        self.policy = PermissionPolicy(permission_mode)
        self.compactor = OutputCompactor(max_bytes=output_max_bytes, redact=True)
        self._connector: ConnectorFactory = connector or _default_asyncssh_connect
        self._conn: Any = None
        self._conn_lock = asyncio.Lock()

    def _authorize_remote(self, path: str, action: ActionKind) -> str:
        return self.policy.authorize_posix_path(
            path,
            self.remote_root,
            action,
            root_read_only=self.root_read_only,
        )

    def _bg_dir_quoted(self, task_id: str) -> str:
        safe_id = _validate_task_id(task_id)
        base = self.options.bg_base_dir
        if base.startswith("/"):
            return shlex.quote(posixpath.join(base, safe_id))
        return f'"$HOME"/{shlex.quote(posixpath.join(base, safe_id))}'

    async def _get_conn(self) -> Any:
        async with self._conn_lock:
            if self._conn is not None:
                is_closed = getattr(self._conn, "is_closed", None)
                if callable(is_closed):
                    if not is_closed():
                        return self._conn
                else:
                    return self._conn
            self._conn = await self._connector(self.options)
            return self._conn

    async def _sftp_read_bytes(self, sftp: Any, path: str) -> bytes:
        async with sftp.open(path, "rb") as fh:
            data = await fh.read()
        return data if isinstance(data, bytes) else data.encode("utf-8")

    async def _sftp_write_bytes(self, sftp: Any, path: str, data: bytes) -> None:
        parent = posixpath.dirname(path)
        if parent:
            await sftp.makedirs(parent, exist_ok=True)
        tmp_path = f"{path}.gb_tmp_{uuid.uuid4().hex[:8]}"
        async with sftp.open(tmp_path, "wb") as fh:
            await fh.write(data)
        try:
            if hasattr(sftp, "posix_rename"):
                await sftp.posix_rename(tmp_path, path)
            else:
                await sftp.rename(tmp_path, path)
        except BaseException:
            with contextlib.suppress(Exception):
                await sftp.remove(tmp_path)
            raise

    async def read_file(
        self,
        path: str,
        *,
        start_line: int | None = None,
        end_line: int | None = None,
        max_bytes: int = 8192,
    ) -> FileReadResult:
        target = self._authorize_remote(path, "read")
        conn = await self._get_conn()
        async with conn.start_sftp_client() as sftp:
            raw = await self._sftp_read_bytes(sftp, target)

        digest = sha256_bytes(raw)
        text = raw.decode("utf-8", errors="replace")
        all_lines = text.splitlines(keepends=True)
        total_lines = len(all_lines)
        s_line = max(1, start_line) if start_line is not None else 1
        e_line = min(total_lines, end_line) if end_line is not None else total_lines
        if total_lines == 0:
            selected = ""
            actual_end = 0
        else:
            slice_lines = all_lines[s_line - 1 : max(s_line - 1, e_line)]
            selected = "".join(slice_lines)
            actual_end = s_line + len(slice_lines) - 1 if slice_lines else s_line - 1

        compacted = self.compactor.compact(selected, max_bytes=max_bytes)
        return FileReadResult(
            path=target,
            content=compacted.text,
            sha256=digest,
            total_bytes=len(raw),
            total_lines=total_lines,
            start_line=s_line,
            end_line=actual_end,
            truncated=compacted.truncated,
        )

    async def write_file(
        self,
        path: str,
        content: str,
        *,
        create_parents: bool = True,
    ) -> WriteResult:
        target = self._authorize_remote(path, "write")
        conn = await self._get_conn()
        data = content.encode("utf-8")
        async with conn.start_sftp_client() as sftp:
            pre_sha: str | None = None
            existed = False
            with contextlib.suppress(Exception):
                if await sftp.exists(target):
                    existed = True
                    pre_sha = sha256_bytes(await self._sftp_read_bytes(sftp, target))
            if not create_parents:
                parent = posixpath.dirname(target)
                if parent and not await sftp.exists(parent):
                    raise FileNotFoundError(f"Remote parent directory missing: {parent}")
            await self._sftp_write_bytes(sftp, target, data)
        return WriteResult(
            path=target,
            pre_sha256=pre_sha,
            post_sha256=sha256_bytes(data),
            bytes_written=len(data),
            created=not existed,
        )

    async def apply_patch(self, path: str, patch_text: str) -> PatchResult:
        target = self._authorize_remote(path, "write")
        conn = await self._get_conn()
        async with conn.start_sftp_client() as sftp:
            raw = await self._sftp_read_bytes(sftp, target)
            pre_sha = sha256_bytes(raw)
            updated, hunks_applied = apply_patch_text(raw.decode("utf-8"), patch_text)
            await self._sftp_write_bytes(sftp, target, updated.encode("utf-8"))
        return PatchResult(
            path=target,
            pre_sha256=pre_sha,
            post_sha256=sha256_bytes(updated.encode("utf-8")),
            hunks_applied=hunks_applied,
        )

    async def delete_file(self, path: str) -> DeleteResult:
        target = self._authorize_remote(path, "delete")
        conn = await self._get_conn()
        async with conn.start_sftp_client() as sftp:
            exists = await sftp.exists(target)
            if not exists:
                return DeleteResult(path=target, pre_sha256=None, deleted=False)
            pre_sha: str | None = None
            with contextlib.suppress(Exception):
                pre_sha = sha256_bytes(await self._sftp_read_bytes(sftp, target))
            await sftp.remove(target)
        return DeleteResult(path=target, pre_sha256=pre_sha, deleted=True)

    async def list_tree(
        self,
        path: str = ".",
        *,
        max_depth: int = 3,
        max_entries: int = 200,
        include_hidden: bool = False,
    ) -> list[TreeEntry]:
        target = self._authorize_remote(path, "read")
        conn = await self._get_conn()
        entries: list[TreeEntry] = []

        async with conn.start_sftp_client() as sftp:
            async def _walk(cur: str, depth: int) -> None:
                if depth > max_depth or len(entries) >= max_entries:
                    return
                items = await sftp.scandir(cur)
                sorted_items = sorted(items, key=lambda i: i.filename.lower())
                for item in sorted_items:
                    if len(entries) >= max_entries:
                        break
                    name = item.filename
                    if name in (".", ".."):
                        continue
                    if not include_hidden and name.startswith("."):
                        continue
                    full = posixpath.join(cur, name)
                    rel = posixpath.relpath(full, target)
                    attrs = item.attrs
                    perms = getattr(attrs, "permissions", 0) or 0
                    size = getattr(attrs, "size", 0) or 0
                    if stat.S_ISLNK(perms):
                        entries.append(TreeEntry(path=rel, kind="symlink", size=0))
                    elif stat.S_ISDIR(perms):
                        entries.append(TreeEntry(path=rel, kind="dir", size=0))
                        if depth < max_depth:
                            await _walk(full, depth + 1)
                    else:
                        entries.append(TreeEntry(path=rel, kind="file", size=int(size)))

            await _walk(target, 1)
        return entries

    async def search_text(
        self,
        query: str,
        path: str = ".",
        *,
        regex: bool = False,
        case_sensitive: bool = False,
        max_matches: int = 50,
        glob: str | None = None,
    ) -> SearchResult:
        target = self._authorize_remote(path, "read")
        conn = await self._get_conn()
        flags = ["-rnI"]
        if not regex:
            flags.append("-F")
        if not case_sensitive:
            flags.append("-i")
        if glob:
            flags.extend(["--include", shlex.quote(glob)])
        cmd = f"grep {' '.join(flags)} -m {int(max_matches)} -- {shlex.quote(query)} {shlex.quote(target)}"
        result = await conn.run(cmd, check=False)
        raw_out = _decode_out(result.stdout)
        matches: list[SearchMatch] = []
        for line in raw_out.splitlines():
            parts = line.split(":", 2)
            if len(parts) < 3:
                continue
            file_str, line_str, snippet = parts
            with contextlib.suppress(ValueError):
                line_no = int(line_str)
                rel = posixpath.relpath(file_str, target) if file_str.startswith("/") else file_str
                matches.append(
                    SearchMatch(path=rel, line=line_no, text=sanitize_match_text(snippet))
                )
            if len(matches) >= max_matches:
                break
        return SearchResult(
            query=query,
            matches=matches,
            truncated=len(matches) >= max_matches,
            scanned_files=0,
        )

    async def exec_command(
        self,
        command: str,
        *,
        cwd: str | None = None,
        timeout_s: float = 60.0,
        env: dict[str, str] | None = None,
    ) -> ExecResult:
        self.policy.authorize_command(command)
        work_dir = self._authorize_remote(cwd, "read") if cwd else self.remote_root
        env_prefix = ""
        if env:
            env_prefix = " ".join(f"{k}={shlex.quote(v)}" for k, v in env.items()) + " "
        wrapped = f"cd {shlex.quote(work_dir)} && {env_prefix}{command}"

        conn = await self._get_conn()
        start = time.monotonic()
        timed_out = False
        try:
            res = await asyncio.wait_for(conn.run(wrapped, check=False), timeout=timeout_s)
            exit_code = res.exit_status
            stdout_raw = _decode_out(res.stdout)
            stderr_raw = _decode_out(res.stderr)
        except TimeoutError:
            timed_out = True
            exit_code = None
            stdout_raw = ""
            stderr_raw = f"Command timed out after {timeout_s}s."

        duration_ms = int((time.monotonic() - start) * 1000)
        out_c = self.compactor.compact(stdout_raw)
        err_c = self.compactor.compact(stderr_raw)
        return ExecResult(
            command=redact_secrets(command),
            cwd=work_dir,
            exit_code=exit_code,
            stdout=out_c.text,
            stderr=err_c.text,
            duration_ms=duration_ms,
            timed_out=timed_out,
            truncated=out_c.truncated or err_c.truncated,
        )

    async def start_bg_task(
        self,
        command: str,
        *,
        cwd: str | None = None,
        env: dict[str, str] | None = None,
        task_id: str | None = None,
    ) -> BgTaskInfo:
        self.policy.authorize_command(command)
        work_dir = self._authorize_remote(cwd, "read") if cwd else self.remote_root
        tid = _validate_task_id(task_id or f"rbg_{uuid.uuid4().hex[:10]}")
        bg_dir = self._bg_dir_quoted(tid)
        env_prefix = ""
        if env:
            env_prefix = " ".join(f"export {k}={shlex.quote(v)}; " for k, v in env.items())
        inner = f"cd {shlex.quote(work_dir)} && {env_prefix}{command}; printf '%s' $? > {bg_dir}/exit"
        launch_cmd = (
            f"mkdir -p {bg_dir} && rm -f {bg_dir}/exit {bg_dir}/pid {bg_dir}/output.log && "
            f"nohup sh -c {shlex.quote(inner)} > {bg_dir}/output.log 2>&1 < /dev/null & "
            f"PID=$!; printf '%s' \"$PID\" > {bg_dir}/pid; printf '%s' \"$PID\""
        )
        conn = await self._get_conn()
        res = await conn.run(launch_cmd, check=False)
        pid_text = _decode_out(res.stdout).strip()
        pid = int(pid_text) if pid_text.isdigit() else None
        return BgTaskInfo(task_id=tid, state="running", pid=pid)

    async def poll_bg_task(
        self,
        task_id: str,
        *,
        cursor: int = 0,
        max_bytes: int = 6144,
    ) -> BgTaskInfo:
        tid = _validate_task_id(task_id)
        bg_dir = self._bg_dir_quoted(tid)
        start_byte = max(1, int(cursor) + 1)
        poll_cmd = (
            f"if [ ! -d {bg_dir} ]; then echo '__GB_STATE__:unknown'; exit 0; fi; "
            f"PID=$(cat {bg_dir}/pid 2>/dev/null || true); "
            f"EXIT=$(cat {bg_dir}/exit 2>/dev/null || true); "
            f"if [ -n \"$EXIT\" ]; then "
            f"  if [ \"$EXIT\" = '0' ]; then echo '__GB_STATE__:completed'; "
            f"  else echo '__GB_STATE__:failed'; fi; "
            f"elif [ -n \"$PID\" ] && kill -0 \"$PID\" 2>/dev/null; then echo '__GB_STATE__:running'; "
            f"else echo '__GB_STATE__:unknown'; fi; "
            f"echo \"__GB_PID__:$PID\"; "
            f"echo \"__GB_EXIT__:$EXIT\"; "
            f"echo '__GB_LOG_BEGIN__'; "
            f"if [ -f {bg_dir}/output.log ]; then tail -c +{start_byte} {bg_dir}/output.log | head -c {int(max_bytes)}; fi"
        )
        conn = await self._get_conn()
        res = await conn.run(poll_cmd, check=False)
        raw = _decode_out(res.stdout)

        state: BgState = "unknown"
        pid: int | None = None
        exit_code: int | None = None
        log_text = ""

        if "__GB_LOG_BEGIN__\n" in raw:
            header, log_text = raw.split("__GB_LOG_BEGIN__\n", 1)
        elif "__GB_LOG_BEGIN__" in raw:
            header, log_text = raw.split("__GB_LOG_BEGIN__", 1)
        else:
            header = raw

        for line in header.splitlines():
            if line.startswith("__GB_STATE__:"):
                val = line.split(":", 1)[1].strip()
                if val in ("running", "completed", "failed", "cancelled", "unknown"):
                    state = val  # type: ignore[assignment]
            elif line.startswith("__GB_PID__:"):
                val = line.split(":", 1)[1].strip()
                if val.isdigit():
                    pid = int(val)
            elif line.startswith("__GB_EXIT__:"):
                val = line.split(":", 1)[1].strip()
                if re.fullmatch(r"-?\d+", val):
                    exit_code = int(val)

        clean_log = redact_secrets(log_text)
        read_bytes = len(log_text.encode("utf-8"))
        next_cursor = (cursor + read_bytes) if read_bytes > 0 else cursor
        return BgTaskInfo(
            task_id=tid,
            state=state,
            exit_code=exit_code,
            output=clean_log,
            cursor=cursor,
            next_cursor=next_cursor if read_bytes >= max_bytes else None,
            pid=pid,
        )

    async def cancel_bg_task(self, task_id: str) -> BgTaskInfo:
        tid = _validate_task_id(task_id)
        bg_dir = self._bg_dir_quoted(tid)
        cmd = (
            f"if [ -f {bg_dir}/pid ]; then "
            f"  PID=$(cat {bg_dir}/pid); "
            f"  kill -TERM \"$PID\" 2>/dev/null || true; "
            f"  sleep 0.2; "
            f"  kill -KILL \"$PID\" 2>/dev/null || true; "
            f"  printf '143' > {bg_dir}/exit; "
            f"  printf '%s' \"$PID\"; "
            f"fi"
        )
        conn = await self._get_conn()
        res = await conn.run(cmd, check=False)
        pid_text = _decode_out(res.stdout).strip()
        pid = int(pid_text) if pid_text.isdigit() else None
        return BgTaskInfo(task_id=tid, state="cancelled", exit_code=143, pid=pid)

    async def close(self) -> None:
        async with self._conn_lock:
            if self._conn is not None:
                close_fn = getattr(self._conn, "close", None)
                if callable(close_fn):
                    close_fn()
                wait_closed = getattr(self._conn, "wait_closed", None)
                if callable(wait_closed):
                    with contextlib.suppress(Exception):
                        await wait_closed()
                self._conn = None
