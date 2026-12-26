"""Auto-discovery and adapters for WSL distros, Docker containers, and Peer nodes."""

from __future__ import annotations

import asyncio
import contextlib
import json
import posixpath
import re
import secrets
import shlex
import time
import uuid
from collections.abc import Awaitable, Callable
from dataclasses import dataclass

import httpx

from gembridge.backends.base import (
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
from gembridge.core.models import BackendConfig, PeerOptions, PermissionMode, WorkspaceRoot
from gembridge.core.security import PermissionPolicy, redact_secrets
from gembridge.core.snapshots import sha256_bytes

# async runner(argv, input_bytes=None, timeout_s=60.0) -> (returncode, stdout_bytes, stderr_bytes)
CmdRunner = Callable[..., Awaitable[tuple[int, bytes, bytes]]]


async def default_subprocess_runner(
    argv: list[str],
    *,
    input_bytes: bytes | None = None,
    timeout_s: float = 60.0,
) -> tuple[int, bytes, bytes]:
    proc = await asyncio.create_subprocess_exec(
        *argv,
        stdin=asyncio.subprocess.PIPE if input_bytes is not None else asyncio.subprocess.DEVNULL,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    try:
        out, err = await asyncio.wait_for(proc.communicate(input=input_bytes), timeout=timeout_s)
        return proc.returncode or 0, out, err
    except TimeoutError:
        with contextlib.suppress(ProcessLookupError):
            proc.kill()
        out, err = await proc.communicate()
        return -1, out, err + b"\n[timed out]"


@dataclass(slots=True)
class WSLDistroInfo:
    name: str
    state: str = "Unknown"
    version: int | None = None
    is_default: bool = False


@dataclass(slots=True)
class DockerContainerInfo:
    container_id: str
    name: str
    image: str
    status: str = ""


def decode_wsl_output(raw: bytes) -> str:
    """Decode wsl.exe output safely whether UTF-16LE (Windows default) or UTF-8."""
    if not raw:
        return ""
    if raw.startswith((b"\xff\xfe", b"\xfe\xff")):
        text = raw.decode("utf-16", errors="replace")
    elif raw.count(b"\x00") >= max(1, len(raw) // 6):
        text = raw.decode("utf-16-le", errors="replace")
    else:
        text = raw.decode("utf-8", errors="replace")
    return text.replace("\ufeff", "").replace("\x00", "").replace("\r", "")


def parse_wsl_list_quiet(text: str) -> list[WSLDistroInfo]:
    """Parse output of `wsl -l -q` into WSLDistroInfo entries."""
    distros: list[WSLDistroInfo] = []
    for line in text.splitlines():
        name = line.strip()
        if not name:
            continue
        distros.append(WSLDistroInfo(name=name))
    return distros


def parse_wsl_list_verbose(text: str) -> list[WSLDistroInfo]:
    """Parse output of `wsl -l -v` into WSLDistroInfo entries."""
    distros: list[WSLDistroInfo] = []
    for line in text.splitlines():
        if not line.strip():
            continue
        is_default = line.lstrip().startswith("*")
        cleaned = line.strip().lstrip("*").strip()
        if cleaned.upper().startswith("NAME"):
            continue
        parts = re.split(r"\s{2,}|\t+", cleaned)
        if not parts:
            continue
        name = parts[0].strip()
        state = parts[1].strip() if len(parts) >= 2 else "Unknown"
        version: int | None = None
        if len(parts) >= 3 and parts[2].strip().isdigit():
            version = int(parts[2].strip())
        distros.append(WSLDistroInfo(name=name, state=state, version=version, is_default=is_default))
    return distros


async def discover_wsl_distros(runner: CmdRunner | None = None) -> list[WSLDistroInfo]:
    """Auto-discover installed WSL distributions (`wsl -l -v` with `-l -q` fallback)."""
    exec_fn = runner or default_subprocess_runner
    try:
        rc, out, _ = await exec_fn(["wsl", "-l", "-v"], timeout_s=10.0)
        if rc == 0:
            parsed = parse_wsl_list_verbose(decode_wsl_output(out))
            if parsed:
                return parsed
    except FileNotFoundError:
        return []
    except OSError:
        return []

    try:
        rc, out, _ = await exec_fn(["wsl", "-l", "-q"], timeout_s=10.0)
        if rc == 0:
            return parse_wsl_list_quiet(decode_wsl_output(out))
    except OSError:
        return []
    return []


def parse_docker_ps_json(text: str) -> list[DockerContainerInfo]:
    """Parse newline-delimited JSON output from `docker ps --format '{{json .}}'`."""
    containers: list[DockerContainerInfo] = []
    for line in text.splitlines():
        stripped = line.strip()
        if not stripped:
            continue
        try:
            obj = json.loads(stripped)
        except json.JSONDecodeError:
            continue
        if not isinstance(obj, dict):
            continue
        cid = str(obj.get("ID") or obj.get("id") or "")
        name = str(obj.get("Names") or obj.get("Name") or cid)
        image = str(obj.get("Image") or "")
        status = str(obj.get("Status") or "")
        if cid or name:
            containers.append(
                DockerContainerInfo(container_id=cid, name=name, image=image, status=status)
            )
    return containers


async def discover_docker_containers(runner: CmdRunner | None = None) -> list[DockerContainerInfo]:
    """Auto-discover running Docker containers."""
    exec_fn = runner or default_subprocess_runner
    try:
        rc, out, _ = await exec_fn(
            ["docker", "ps", "--format", "{{json .}}"],
            timeout_s=10.0,
        )
        if rc != 0:
            return []
        return parse_docker_ps_json(out.decode("utf-8", errors="replace"))
    except OSError:
        return []


def generate_pairing_code() -> str:
    """Generate a cryptographically random 6-digit numeric Peer pairing code."""
    return f"{secrets.randbelow(1_000_000):06d}"


def validate_pairing_code(code: str) -> bool:
    """Return True iff code is exactly 6 ASCII digits."""
    return bool(re.fullmatch(r"\d{6}", code or ""))


class _PosixShellBackendBase(ExecutionBackend):
    """Shared POSIX-shell implementation for WSL and Docker ExecutionBackends."""

    def __init__(
        self,
        root_path: str,
        *,
        permission_mode: PermissionMode = "full_auto",
        root_read_only: bool = False,
        output_max_bytes: int = DEFAULT_OUTPUT_MAX_BYTES,
        runner: CmdRunner | None = None,
        bg_base_dir: str = "/tmp/gembridge-bg",
    ) -> None:
        self.root_path = posixpath.normpath(root_path)
        self.root_read_only = root_read_only
        self.policy = PermissionPolicy(permission_mode)
        self.compactor = OutputCompactor(max_bytes=output_max_bytes, redact=True)
        self._runner: CmdRunner = runner or default_subprocess_runner
        self._bg_base_dir = bg_base_dir

    def _wrap_shell(self, sh_command: str) -> list[str]:
        raise NotImplementedError

    def _authorize(self, path: str, action: str) -> str:
        return self.policy.authorize_posix_path(
            path,
            self.root_path,
            action,  # type: ignore[arg-type]
            root_read_only=self.root_read_only,
        )

    async def _run_sh(
        self,
        sh_command: str,
        *,
        input_bytes: bytes | None = None,
        timeout_s: float = 60.0,
    ) -> tuple[int, bytes, bytes]:
        return await self._runner(
            self._wrap_shell(sh_command),
            input_bytes=input_bytes,
            timeout_s=timeout_s,
        )

    async def read_file(
        self,
        path: str,
        *,
        start_line: int | None = None,
        end_line: int | None = None,
        max_bytes: int = 8192,
    ) -> FileReadResult:
        target = self._authorize(path, "read")
        rc, out, err = await self._run_sh(f"cat -- {shlex.quote(target)}")
        if rc != 0:
            raise FileNotFoundError(err.decode("utf-8", errors="replace").strip() or target)
        digest = sha256_bytes(out)
        text = out.decode("utf-8", errors="replace")
        all_lines = text.splitlines(keepends=True)
        total_lines = len(all_lines)
        s_line = max(1, start_line) if start_line is not None else 1
        e_line = min(total_lines, end_line) if end_line is not None else total_lines
        selected = "" if total_lines == 0 else "".join(all_lines[s_line - 1 : max(s_line - 1, e_line)])
        actual_end = 0 if total_lines == 0 else s_line + len(all_lines[s_line - 1 : e_line]) - 1
        compacted = self.compactor.compact(selected, max_bytes=max_bytes)
        return FileReadResult(
            path=target,
            content=compacted.text,
            sha256=digest,
            total_bytes=len(out),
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
        target = self._authorize(path, "write")
        parent = posixpath.dirname(target)
        data = content.encode("utf-8")
        mk = f"mkdir -p -- {shlex.quote(parent)} && " if create_parents and parent else ""
        cmd = (
            f"PRE=''; if [ -f {shlex.quote(target)} ]; then "
            f"PRE=$(sha256sum {shlex.quote(target)} | awk '{{print $1}}'); fi; "
            f"{mk}cat > {shlex.quote(target)} && printf '__PRE__:%s' \"$PRE\""
        )
        rc, out, err = await self._run_sh(cmd, input_bytes=data)
        if rc != 0:
            raise OSError(err.decode("utf-8", errors="replace").strip() or f"write failed: {target}")
        out_str = out.decode("utf-8", errors="replace").strip()
        pre_sha = out_str.split("__PRE__:", 1)[1].strip() if "__PRE__:" in out_str else ""
        return WriteResult(
            path=target,
            pre_sha256=pre_sha or None,
            post_sha256=sha256_bytes(data),
            bytes_written=len(data),
            created=not bool(pre_sha),
        )

    async def apply_patch(self, path: str, patch_text: str) -> PatchResult:
        target = self._authorize(path, "write")
        rc, out, err = await self._run_sh(f"cat -- {shlex.quote(target)}")
        if rc != 0:
            raise FileNotFoundError(err.decode("utf-8", errors="replace").strip() or target)
        pre_sha = sha256_bytes(out)
        updated, hunks = apply_patch_text(out.decode("utf-8"), patch_text)
        data = updated.encode("utf-8")
        rc_w, _, err_w = await self._run_sh(f"cat > {shlex.quote(target)}", input_bytes=data)
        if rc_w != 0:
            raise OSError(err_w.decode("utf-8", errors="replace").strip() or target)
        return PatchResult(
            path=target,
            pre_sha256=pre_sha,
            post_sha256=sha256_bytes(data),
            hunks_applied=hunks,
        )

    async def delete_file(self, path: str) -> DeleteResult:
        target = self._authorize(path, "delete")
        cmd = (
            f"if [ -e {shlex.quote(target)} ]; then "
            f"PRE=$(sha256sum {shlex.quote(target)} 2>/dev/null | awk '{{print $1}}'); "
            f"rm -f -- {shlex.quote(target)} && printf 'DEL:%s' \"$PRE\"; "
            f"else printf 'NONE'; fi"
        )
        rc, out, _ = await self._run_sh(cmd)
        text = out.decode("utf-8", errors="replace").strip()
        if rc == 0 and text.startswith("DEL:"):
            return DeleteResult(path=target, pre_sha256=text[4:] or None, deleted=True)
        return DeleteResult(path=target, pre_sha256=None, deleted=False)

    async def list_tree(
        self,
        path: str = ".",
        *,
        max_depth: int = 3,
        max_entries: int = 200,
        include_hidden: bool = False,
    ) -> list[TreeEntry]:
        target = self._authorize(path, "read")
        hidden_clause = "" if include_hidden else " -not -path '*/.*'"
        cmd = (
            f"find {shlex.quote(target)} -mindepth 1 -maxdepth {int(max_depth)}"
            f"{hidden_clause} -printf '%y\\t%s\\t%P\\n' | head -n {int(max_entries)}"
        )
        rc, out, _ = await self._run_sh(cmd)
        if rc != 0:
            return []
        entries: list[TreeEntry] = []
        for line in out.decode("utf-8", errors="replace").splitlines():
            parts = line.split("\t", 2)
            if len(parts) != 3:
                continue
            ftype, size_s, rel = parts
            kind = "dir" if ftype == "d" else ("symlink" if ftype == "l" else "file")
            size = int(size_s) if size_s.isdigit() else 0
            entries.append(TreeEntry(path=rel, kind=kind, size=size))  # type: ignore[arg-type]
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
        target = self._authorize(path, "read")
        flags = ["-rnI"]
        if not regex:
            flags.append("-F")
        if not case_sensitive:
            flags.append("-i")
        if glob:
            flags.extend(["--include", shlex.quote(glob)])
        cmd = f"grep {' '.join(flags)} -m {int(max_matches)} -- {shlex.quote(query)} {shlex.quote(target)}"
        _, out, _ = await self._run_sh(cmd)
        matches: list[SearchMatch] = []
        for line in out.decode("utf-8", errors="replace").splitlines():
            parts = line.split(":", 2)
            if len(parts) < 3:
                continue
            fpath, lno, snippet = parts
            if lno.isdigit():
                rel = posixpath.relpath(fpath, target) if fpath.startswith("/") else fpath
                matches.append(
                    SearchMatch(path=rel, line=int(lno), text=sanitize_match_text(snippet))
                )
            if len(matches) >= max_matches:
                break
        return SearchResult(query=query, matches=matches, truncated=len(matches) >= max_matches)

    async def exec_command(
        self,
        command: str,
        *,
        cwd: str | None = None,
        timeout_s: float = 60.0,
        env: dict[str, str] | None = None,
    ) -> ExecResult:
        self.policy.authorize_command(command)
        work_dir = self._authorize(cwd, "read") if cwd else self.root_path
        env_prefix = ""
        if env:
            env_prefix = " ".join(f"{k}={shlex.quote(v)}" for k, v in env.items()) + " "
        start = time.monotonic()
        rc, out, err = await self._run_sh(
            f"cd {shlex.quote(work_dir)} && {env_prefix}{command}",
            timeout_s=timeout_s,
        )
        duration_ms = int((time.monotonic() - start) * 1000)
        timed_out = rc == -1 and b"[timed out]" in err
        out_c = self.compactor.compact(out.decode("utf-8", errors="replace"))
        err_c = self.compactor.compact(err.decode("utf-8", errors="replace"))
        return ExecResult(
            command=redact_secrets(command),
            cwd=work_dir,
            exit_code=None if timed_out else rc,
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
        work_dir = self._authorize(cwd, "read") if cwd else self.root_path
        tid = task_id or f"bg_{uuid.uuid4().hex[:10]}"
        if not re.fullmatch(r"[A-Za-z0-9._-]+", tid):
            raise ValueError(f"Invalid task_id: {tid!r}")
        bg_dir = shlex.quote(posixpath.join(self._bg_base_dir, tid))
        env_prefix = ""
        if env:
            env_prefix = " ".join(f"export {k}={shlex.quote(v)}; " for k, v in env.items())
        inner = f"cd {shlex.quote(work_dir)} && {env_prefix}{command}; printf '%s' $? > {bg_dir}/exit"
        launch = (
            f"mkdir -p {bg_dir} && rm -f {bg_dir}/exit {bg_dir}/pid {bg_dir}/output.log && "
            f"nohup sh -c {shlex.quote(inner)} > {bg_dir}/output.log 2>&1 < /dev/null & "
            f"PID=$!; printf '%s' \"$PID\" > {bg_dir}/pid; printf '%s' \"$PID\""
        )
        _, out, _ = await self._run_sh(launch)
        pid_s = out.decode("utf-8", errors="replace").strip()
        return BgTaskInfo(task_id=tid, state="running", pid=int(pid_s) if pid_s.isdigit() else None)

    async def poll_bg_task(
        self,
        task_id: str,
        *,
        cursor: int = 0,
        max_bytes: int = 6144,
    ) -> BgTaskInfo:
        bg_dir = shlex.quote(posixpath.join(self._bg_base_dir, task_id))
        start_byte = max(1, int(cursor) + 1)
        cmd = (
            f"if [ ! -d {bg_dir} ]; then echo '__GB_STATE__:unknown'; exit 0; fi; "
            f"PID=$(cat {bg_dir}/pid 2>/dev/null || true); "
            f"EXIT=$(cat {bg_dir}/exit 2>/dev/null || true); "
            f"if [ -n \"$EXIT\" ]; then "
            f"  if [ \"$EXIT\" = '0' ]; then echo '__GB_STATE__:completed'; "
            f"  else echo '__GB_STATE__:failed'; fi; "
            f"elif [ -n \"$PID\" ] && kill -0 \"$PID\" 2>/dev/null; then echo '__GB_STATE__:running'; "
            f"else echo '__GB_STATE__:unknown'; fi; "
            f"echo \"__GB_PID__:$PID\"; echo \"__GB_EXIT__:$EXIT\"; echo '__GB_LOG_BEGIN__'; "
            f"if [ -f {bg_dir}/output.log ]; then tail -c +{start_byte} {bg_dir}/output.log | head -c {int(max_bytes)}; fi"
        )
        _, out, _ = await self._run_sh(cmd)
        raw = out.decode("utf-8", errors="replace")
        header, log_text = raw.split("__GB_LOG_BEGIN__\n", 1) if "__GB_LOG_BEGIN__\n" in raw else (raw, "")
        state = "unknown"
        pid: int | None = None
        exit_code: int | None = None
        for line in header.splitlines():
            if line.startswith("__GB_STATE__:"):
                state = line.split(":", 1)[1].strip()
            elif line.startswith("__GB_PID__:"):
                v = line.split(":", 1)[1].strip()
                if v.isdigit():
                    pid = int(v)
            elif line.startswith("__GB_EXIT__:"):
                v = line.split(":", 1)[1].strip()
                if re.fullmatch(r"-?\d+", v):
                    exit_code = int(v)
        read_bytes = len(log_text.encode("utf-8"))
        return BgTaskInfo(
            task_id=task_id,
            state=state,  # type: ignore[arg-type]
            exit_code=exit_code,
            output=redact_secrets(log_text),
            cursor=cursor,
            next_cursor=(cursor + read_bytes) if read_bytes >= max_bytes else None,
            pid=pid,
        )

    async def cancel_bg_task(self, task_id: str) -> BgTaskInfo:
        bg_dir = shlex.quote(posixpath.join(self._bg_base_dir, task_id))
        cmd = (
            f"if [ -f {bg_dir}/pid ]; then PID=$(cat {bg_dir}/pid); "
            f"kill -TERM \"$PID\" 2>/dev/null || true; printf '143' > {bg_dir}/exit; "
            f"printf '%s' \"$PID\"; fi"
        )
        _, out, _ = await self._run_sh(cmd)
        pid_s = out.decode("utf-8", errors="replace").strip()
        return BgTaskInfo(
            task_id=task_id,
            state="cancelled",
            exit_code=143,
            pid=int(pid_s) if pid_s.isdigit() else None,
        )


class WSLBackend(_PosixShellBackendBase):
    """ExecutionBackend targeting a discovered WSL distribution."""

    def __init__(
        self,
        distro: str,
        root_path: str = "/home",
        *,
        user: str | None = None,
        permission_mode: PermissionMode = "full_auto",
        root_read_only: bool = False,
        output_max_bytes: int = DEFAULT_OUTPUT_MAX_BYTES,
        runner: CmdRunner | None = None,
    ) -> None:
        super().__init__(
            root_path,
            permission_mode=permission_mode,
            root_read_only=root_read_only,
            output_max_bytes=output_max_bytes,
            runner=runner,
        )
        self.distro = distro
        self.user = user

    def _wrap_shell(self, sh_command: str) -> list[str]:
        argv = ["wsl", "-d", self.distro]
        if self.user:
            argv.extend(["-u", self.user])
        argv.extend(["--", "sh", "-lc", sh_command])
        return argv


class DockerBackend(_PosixShellBackendBase):
    """ExecutionBackend targeting a running Docker container."""

    def __init__(
        self,
        container: str,
        root_path: str = "/workspace",
        *,
        user: str | None = None,
        permission_mode: PermissionMode = "full_auto",
        root_read_only: bool = False,
        output_max_bytes: int = DEFAULT_OUTPUT_MAX_BYTES,
        runner: CmdRunner | None = None,
    ) -> None:
        super().__init__(
            root_path,
            permission_mode=permission_mode,
            root_read_only=root_read_only,
            output_max_bytes=output_max_bytes,
            runner=runner,
        )
        self.container = container
        self.user = user

    def _wrap_shell(self, sh_command: str) -> list[str]:
        argv = ["docker", "exec", "-i"]
        if self.user:
            argv.extend(["-u", self.user])
        argv.extend([self.container, "sh", "-lc", sh_command])
        return argv


class PeerBackend(ExecutionBackend):
    """ExecutionBackend forwarding calls over HTTP (trust_env=False) to a paired peer PC."""

    def __init__(
        self,
        options: PeerOptions,
        *,
        permission_mode: PermissionMode = "full_auto",
        transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        if not validate_pairing_code(options.pairing_code):
            raise ValueError("Peer pairing code must be exactly 6 ASCII digits.")
        self.options = options
        self.policy = PermissionPolicy(permission_mode)
        self._client = httpx.AsyncClient(
            base_url=options.hub_url.rstrip("/"),
            timeout=options.timeout_s,
            trust_env=False,
            transport=transport,
        )

    async def _rpc(self, method: str, params: dict) -> dict:
        headers = {"X-GemBridge-Pairing-Code": self.options.pairing_code}
        if self.options.token_env:
            import os

            token = os.environ.get(self.options.token_env)
            if token:
                headers["Authorization"] = f"Bearer {token}"
        resp = await self._client.post(
            "/api/peer/rpc",
            json={"method": method, "params": params},
            headers=headers,
        )
        resp.raise_for_status()
        data = resp.json()
        if not isinstance(data, dict):
            raise TypeError(f"Invalid peer RPC response for {method}")
        return data

    async def read_file(
        self,
        path: str,
        *,
        start_line: int | None = None,
        end_line: int | None = None,
        max_bytes: int = 8192,
    ) -> FileReadResult:
        res = await self._rpc(
            "read_file",
            {"path": path, "start_line": start_line, "end_line": end_line, "max_bytes": max_bytes},
        )
        return FileReadResult(**res)

    async def write_file(
        self,
        path: str,
        content: str,
        *,
        create_parents: bool = True,
    ) -> WriteResult:
        if self.policy.mode == "read_only":
            raise PermissionError("write_file denied in read_only mode.")
        res = await self._rpc(
            "write_file",
            {"path": path, "content": content, "create_parents": create_parents},
        )
        return WriteResult(**res)

    async def apply_patch(self, path: str, patch_text: str) -> PatchResult:
        if self.policy.mode == "read_only":
            raise PermissionError("apply_patch denied in read_only mode.")
        res = await self._rpc("apply_patch", {"path": path, "patch_text": patch_text})
        return PatchResult(**res)

    async def delete_file(self, path: str) -> DeleteResult:
        if self.policy.mode == "read_only":
            raise PermissionError("delete_file denied in read_only mode.")
        res = await self._rpc("delete_file", {"path": path})
        return DeleteResult(**res)

    async def list_tree(
        self,
        path: str = ".",
        *,
        max_depth: int = 3,
        max_entries: int = 200,
        include_hidden: bool = False,
    ) -> list[TreeEntry]:
        res = await self._rpc(
            "list_tree",
            {
                "path": path,
                "max_depth": max_depth,
                "max_entries": max_entries,
                "include_hidden": include_hidden,
            },
        )
        return [TreeEntry(**item) for item in res.get("entries", [])]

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
        res = await self._rpc(
            "search_text",
            {
                "query": query,
                "path": path,
                "regex": regex,
                "case_sensitive": case_sensitive,
                "max_matches": max_matches,
                "glob": glob,
            },
        )
        return SearchResult(
            query=res.get("query", query),
            matches=[SearchMatch(**m) for m in res.get("matches", [])],
            truncated=bool(res.get("truncated", False)),
            scanned_files=int(res.get("scanned_files", 0)),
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
        res = await self._rpc(
            "exec_command",
            {"command": command, "cwd": cwd, "timeout_s": timeout_s, "env": env},
        )
        return ExecResult(**res)

    async def start_bg_task(
        self,
        command: str,
        *,
        cwd: str | None = None,
        env: dict[str, str] | None = None,
        task_id: str | None = None,
    ) -> BgTaskInfo:
        self.policy.authorize_command(command)
        res = await self._rpc(
            "start_bg_task",
            {"command": command, "cwd": cwd, "env": env, "task_id": task_id},
        )
        return BgTaskInfo(**res)

    async def poll_bg_task(
        self,
        task_id: str,
        *,
        cursor: int = 0,
        max_bytes: int = 6144,
    ) -> BgTaskInfo:
        res = await self._rpc(
            "poll_bg_task",
            {"task_id": task_id, "cursor": cursor, "max_bytes": max_bytes},
        )
        return BgTaskInfo(**res)

    async def cancel_bg_task(self, task_id: str) -> BgTaskInfo:
        res = await self._rpc("cancel_bg_task", {"task_id": task_id})
        return BgTaskInfo(**res)

    async def close(self) -> None:
        await self._client.aclose()


def build_backend_from_config(cfg: BackendConfig) -> ExecutionBackend:
    """Instantiate a concrete ExecutionBackend adapter from a persisted BackendConfig."""
    from gembridge.backends.local import LocalBackend
    from gembridge.backends.ssh import SSHBackend

    if cfg.kind == "local":
        if cfg.full_access:
            from gembridge.backends.local import full_access_workspace_roots

            roots = full_access_workspace_roots()
        else:
            roots = cfg.roots or [WorkspaceRoot(root_id=cfg.backend_id, path=".", is_primary=True)]
        return LocalBackend(roots, permission_mode=cfg.permission_mode)
    if cfg.kind == "ssh":
        if cfg.ssh is None:
            raise ValueError(f"SSH backend {cfg.backend_id!r} requires ssh options.")
        remote_root = cfg.roots[0].path if cfg.roots else "/"
        read_only = cfg.roots[0].read_only if cfg.roots else False
        return SSHBackend(
            cfg.ssh,
            remote_root,
            permission_mode=cfg.permission_mode,
            root_read_only=read_only,
        )
    if cfg.kind == "wsl":
        if cfg.wsl is None:
            raise ValueError(f"WSL backend {cfg.backend_id!r} requires wsl options.")
        root_path = cfg.roots[0].path if cfg.roots else "/home"
        read_only = cfg.roots[0].read_only if cfg.roots else False
        return WSLBackend(
            cfg.wsl.distro,
            root_path,
            user=cfg.wsl.user,
            permission_mode=cfg.permission_mode,
            root_read_only=read_only,
        )
    if cfg.kind == "docker":
        if cfg.docker is None:
            raise ValueError(f"Docker backend {cfg.backend_id!r} requires docker options.")
        root_path = cfg.roots[0].path if cfg.roots else (cfg.docker.workdir or "/workspace")
        read_only = cfg.roots[0].read_only if cfg.roots else False
        return DockerBackend(
            cfg.docker.container,
            root_path,
            user=cfg.docker.user,
            permission_mode=cfg.permission_mode,
            root_read_only=read_only,
        )
    if cfg.kind == "peer":
        if cfg.peer is None:
            raise ValueError(f"Peer backend {cfg.backend_id!r} requires peer options.")
        return PeerBackend(cfg.peer, permission_mode=cfg.permission_mode)
    raise ValueError(f"Unsupported backend kind: {cfg.kind!r}")
