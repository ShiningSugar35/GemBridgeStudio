"""Local multi-root ExecutionBackend with longest-prefix routing and async bg tasks."""

from __future__ import annotations

import asyncio
import contextlib
import fnmatch
import os
import shutil
import tempfile
import time
import uuid
from dataclasses import dataclass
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
    SearchResult,
    TreeEntry,
    WriteResult,
    apply_patch_text,
)
from gembridge.core.ledger import (
    DEFAULT_OUTPUT_MAX_BYTES,
    DEFAULT_RING_MAX_BYTES,
    BoundedRingBuffer,
    OutputCompactor,
)
from gembridge.core.models import PermissionMode, WorkspaceRoot
from gembridge.core.security import (
    ActionKind,
    PathEscapeError,
    PermissionPolicy,
    is_within_root,
    redact_secrets,
    resolve_local_canonical,
)
from gembridge.core.snapshots import sha256_bytes, sha256_file


def full_access_workspace_roots() -> list[WorkspaceRoot]:
    """Default no-workspace backend: home as primary root plus every existing drive root."""
    roots: list[WorkspaceRoot] = [
        WorkspaceRoot(root_id="home", path=str(Path.home()), is_primary=True)
    ]
    if os.name == "nt":
        for letter in "CDEFGHIJKLMNOPQRSTUVWXYZ":
            drive = Path(f"{letter}:\\")
            try:
                if drive.exists():
                    roots.append(WorkspaceRoot(root_id=f"drive-{letter.lower()}", path=str(drive)))
            except OSError:
                continue
    else:
        roots.append(WorkspaceRoot(root_id="drive-root", path="/"))
    return roots


_DEFAULT_SKIP_DIRS = frozenset(
    {".git", ".hg", ".svn", ".venv", "venv", "node_modules", "__pycache__", ".gembridge"}
)


class MultiRootRouter:
    """Routes relative, root_id-prefixed, and absolute paths via longest-prefix match."""

    def __init__(self, roots: list[WorkspaceRoot]) -> None:
        if not roots:
            raise ValueError("MultiRootRouter requires at least one WorkspaceRoot.")
        self._roots: list[tuple[WorkspaceRoot, Path]] = [
            (root, resolve_local_canonical(root.path)) for root in roots
        ]
        self._by_id: dict[str, tuple[WorkspaceRoot, Path]] = {
            root.root_id: (root, canon) for root, canon in self._roots
        }
        primaries = [item for item in self._roots if item[0].is_primary]
        self._primary: tuple[WorkspaceRoot, Path] = primaries[0] if primaries else self._roots[0]
        # Longest canonical root path first for deterministic longest-prefix matching
        self._sorted_by_prefix = sorted(
            self._roots,
            key=lambda item: len(str(item[1])),
            reverse=True,
        )

    @property
    def primary_root(self) -> tuple[WorkspaceRoot, Path]:
        return self._primary

    @property
    def roots(self) -> list[tuple[WorkspaceRoot, Path]]:
        return list(self._roots)

    def resolve(self, raw_path: str) -> tuple[WorkspaceRoot, Path, Path]:
        """Resolve raw_path to (WorkspaceRoot, canonical_root, canonical_target)."""
        if "\x00" in raw_path:
            raise PathEscapeError("Path contains NUL byte.")
        if raw_path.startswith(("\\\\.\\", "//./")):
            raise PathEscapeError(f"Device path blocked: {raw_path!r}")

        # Explicit root alias prefix: "root_id:relative/path" (skip Windows drive "C:\...")
        if ":" in raw_path and not (len(raw_path) >= 2 and raw_path[1] == ":" and raw_path[0].isalpha()):
            prefix, rest = raw_path.split(":", 1)
            if prefix in self._by_id:
                root_cfg, canon_root = self._by_id[prefix]
                rel = rest.lstrip("/\\") or "."
                canon_target = resolve_local_canonical(canon_root / rel)
                if not is_within_root(canon_target, canon_root):
                    raise PathEscapeError(
                        f"Path {raw_path!r} escapes aliased root {root_cfg.root_id!r}."
                    )
                return root_cfg, canon_root, canon_target

        candidate = Path(raw_path)
        if candidate.is_absolute():
            canon_target = resolve_local_canonical(candidate)
            for root_cfg, canon_root in self._sorted_by_prefix:
                if is_within_root(canon_target, canon_root):
                    return root_cfg, canon_root, canon_target
            raise PathEscapeError(f"Absolute path {raw_path!r} is outside all registered roots.")

        # Relative path -> primary root
        root_cfg, canon_root = self._primary
        canon_target = resolve_local_canonical(canon_root / raw_path)
        if not is_within_root(canon_target, canon_root):
            raise PathEscapeError(
                f"Relative path {raw_path!r} escapes primary root {str(canon_root)!r}."
            )
        return root_cfg, canon_root, canon_target


@dataclass
class _LocalBgTask:
    task_id: str
    process: asyncio.subprocess.Process
    ring: BoundedRingBuffer
    pump_task: asyncio.Task[None]
    state: BgState = "running"
    exit_code: int | None = None
    cancelled: bool = False


async def _terminate_process_tree(proc: asyncio.subprocess.Process) -> None:
    if proc.returncode is not None:
        return
    if os.name == "nt":
        killer = await asyncio.create_subprocess_exec(
            "taskkill",
            "/T",
            "/F",
            "/PID",
            str(proc.pid),
            stdout=asyncio.subprocess.DEVNULL,
            stderr=asyncio.subprocess.DEVNULL,
        )
        with contextlib.suppress(asyncio.TimeoutError):
            await asyncio.wait_for(killer.wait(), timeout=5.0)
        if proc.returncode is None:
            with contextlib.suppress(ProcessLookupError):
                proc.kill()
    else:
        import signal

        with contextlib.suppress(ProcessLookupError, PermissionError):
            os.killpg(os.getpgid(proc.pid), signal.SIGTERM)
        try:
            await asyncio.wait_for(proc.wait(), timeout=2.0)
        except TimeoutError:
            with contextlib.suppress(ProcessLookupError, PermissionError):
                os.killpg(os.getpgid(proc.pid), signal.SIGKILL)


def _atomic_write_text(target: Path, content: str) -> None:
    target.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(prefix=".gb_tmp_", dir=str(target.parent))
    data = content.encode("utf-8")
    try:
        with os.fdopen(fd, "wb") as fh:
            fh.write(data)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp_name, target)
    except BaseException:
        with contextlib.suppress(OSError):
            os.unlink(tmp_name)
        raise


def _is_binary_file(path: Path) -> bool:
    try:
        with path.open("rb") as fh:
            sample = fh.read(4096)
        return b"\x00" in sample
    except OSError:
        return True


def sniff_image_mime(data: bytes) -> str | None:
    """Detect supported raster image MIME types from magic bytes."""
    if data.startswith(b"\x89PNG\r\n\x1a\n"):
        return "image/png"
    if data.startswith(b"\xff\xd8\xff"):
        return "image/jpeg"
    if data.startswith((b"GIF87a", b"GIF89a")):
        return "image/gif"
    if len(data) >= 12 and data[:4] == b"RIFF" and data[8:12] == b"WEBP":
        return "image/webp"
    return None


def _gitignore_patterns(root: Path) -> list[str]:
    try:
        lines = (root / ".gitignore").read_text(encoding="utf-8", errors="replace").splitlines()
    except OSError:
        return []
    patterns: list[str] = []
    for raw in lines:
        line = raw.strip()
        if not line or line.startswith(("#", "!")):
            continue
        patterns.append(line.lstrip("/"))
    return patterns


def _matches_gitignore(rel_posix: str, name: str, patterns: list[str]) -> bool:
    for pat in patterns:
        if pat.endswith("/"):
            seg = pat.rstrip("/")
            if any(fnmatch.fnmatch(part, seg) for part in rel_posix.split("/")[:-1]):
                return True
            continue
        if fnmatch.fnmatch(rel_posix, pat) or fnmatch.fnmatch(name, pat):
            return True
    return False


class LocalBackend(ExecutionBackend):
    """Multi-root local filesystem & subprocess backend."""

    def __init__(
        self,
        roots: list[WorkspaceRoot],
        *,
        permission_mode: PermissionMode = "full_auto",
        output_max_bytes: int = DEFAULT_OUTPUT_MAX_BYTES,
        ring_max_bytes: int = DEFAULT_RING_MAX_BYTES,
    ) -> None:
        self.router = MultiRootRouter(roots)
        self.policy = PermissionPolicy(permission_mode)
        self.compactor = OutputCompactor(max_bytes=output_max_bytes, redact=True)
        self.ring_max_bytes = ring_max_bytes
        self._bg_tasks: dict[str, _LocalBgTask] = {}

    def _authorize(self, path: str, action: ActionKind) -> Path:
        root_cfg, canon_root, canon_target = self.router.resolve(path)
        return self.policy.authorize_path(
            canon_target,
            canon_root,
            action,
            root_read_only=root_cfg.read_only,
        )

    async def read_file(
        self,
        path: str,
        *,
        start_line: int | None = None,
        end_line: int | None = None,
        max_bytes: int = 8192,
        show_line_numbers: bool = False,
    ) -> FileReadResult:
        """Strictly line-based pagination that never silently drops middle lines."""
        target = self._authorize(path, "read")
        if not target.is_file():
            raise FileNotFoundError(f"File not found: {target}")
        raw = target.read_bytes()
        digest = sha256_bytes(raw)
        text = raw.decode("utf-8", errors="replace")
        all_lines = text.splitlines(keepends=True)
        total_lines = len(all_lines)
        budget = max(256, int(max_bytes))
        s_line = max(1, start_line) if start_line is not None else 1
        e_line = min(total_lines, end_line) if end_line is not None else total_lines
        if total_lines == 0 or s_line > total_lines or e_line < s_line:
            return FileReadResult(
                path=str(target),
                content="",
                sha256=digest,
                total_bytes=len(raw),
                total_lines=total_lines,
                start_line=s_line,
                end_line=0 if total_lines == 0 else min(e_line, total_lines),
                actual_end_line=0 if total_lines == 0 else s_line - 1,
                show_line_numbers=show_line_numbers,
            )
        chunks: list[str] = []
        used = 0
        actual_end = s_line - 1
        truncated = False
        next_start: int | None = None
        for idx in range(s_line - 1, e_line):
            line_no = idx + 1
            prefix = f"{line_no}|" if show_line_numbers else ""
            rendered = prefix + all_lines[idx]
            encoded = rendered.encode("utf-8")
            remaining = budget - used
            if remaining <= 0:
                truncated = True
                next_start = line_no
                break
            if len(encoded) > remaining:
                if not chunks:
                    part = rendered.encode("utf-8")[:remaining].decode("utf-8", errors="ignore")
                    chunks.append(part + "\n...[line truncated]\n")
                    used = budget
                    actual_end = line_no
                    truncated = True
                    next_start = line_no + 1 if line_no < total_lines else None
                else:
                    truncated = True
                    next_start = line_no
                break
            chunks.append(rendered)
            used += len(encoded)
            actual_end = line_no
            if used >= budget and line_no < e_line:
                truncated = True
                next_start = line_no + 1
                break
        continuation = None
        if truncated and next_start is not None:
            continuation = (
                f"Truncated at line {actual_end}/{total_lines}. "
                f"Call read_file with start_line={next_start} to continue."
            )
        return FileReadResult(
            path=str(target),
            content="".join(chunks),
            sha256=digest,
            total_bytes=len(raw),
            total_lines=total_lines,
            start_line=s_line,
            end_line=actual_end,
            truncated=truncated,
            actual_end_line=actual_end,
            next_start_line=next_start,
            show_line_numbers=show_line_numbers,
            continuation=continuation,
        )

    async def read_text_source(self, path: str, *, max_bytes: int = 262144) -> tuple[str, bool]:
        """Read a bounded whole text source for outline/symbol analysis."""
        target = self._authorize(path, "read")
        if not target.is_file():
            raise FileNotFoundError(f"File not found: {target}")
        raw = target.read_bytes()
        return raw[:max_bytes].decode("utf-8", errors="replace"), len(raw) > max_bytes

    async def read_image_file(
        self, path: str, *, max_bytes: int = 4 * 1024 * 1024
    ) -> tuple[bytes, str, str]:
        """Read a raster image within the registered roots for MCP image content."""
        target = self._authorize(path, "read")
        if not target.is_file():
            raise FileNotFoundError(f"Image not found: {target}")
        size = target.stat().st_size
        if size > max_bytes:
            raise ValueError(
                f"Image too large ({size} bytes > {max_bytes}). Resize/crop it first."
            )
        data = target.read_bytes()
        mime = sniff_image_mime(data)
        if mime is None:
            raise ValueError(
                f"Unsupported image format for {path}. Supported: PNG, JPEG, GIF, WebP."
            )
        return data, mime, sha256_bytes(data)

    async def move_file(
        self, path: str, destination: str, *, create_parents: bool = True
    ) -> dict[str, Any]:
        """Move or rename one file inside registered roots (no silent overwrite)."""
        src = self._authorize(path, "write")
        dst = self._authorize(destination, "write")
        if src == dst:
            raise ValueError(f"Move source and destination are identical: {src}")
        if not src.is_file():
            raise FileNotFoundError(f"Move source not found: {src}")
        if dst.exists():
            raise FileExistsError(f"Move destination already exists: {dst}")
        if create_parents:
            dst.parent.mkdir(parents=True, exist_ok=True)
        pre_sha = sha256_file(src)
        shutil.move(str(src), str(dst))
        return {
            "path": str(src),
            "destination": str(dst),
            "pre_sha256": pre_sha,
            "post_sha256": sha256_file(dst),
        }

    async def write_file(
        self,
        path: str,
        content: str,
        *,
        create_parents: bool = True,
    ) -> WriteResult:
        target = self._authorize(path, "write")
        if not create_parents and not target.parent.is_dir():
            raise FileNotFoundError(f"Parent directory missing: {target.parent}")
        existed = target.is_file()
        pre_sha = sha256_file(target) if existed else None
        _atomic_write_text(target, content)
        post_bytes = content.encode("utf-8")
        return WriteResult(
            path=str(target),
            pre_sha256=pre_sha,
            post_sha256=sha256_bytes(post_bytes),
            bytes_written=len(post_bytes),
            created=not existed,
        )

    async def apply_patch(
        self,
        path: str,
        patch_text: str,
    ) -> PatchResult:
        target = self._authorize(path, "write")
        if not target.is_file():
            raise FileNotFoundError(f"Cannot patch missing file: {target}")
        raw = target.read_bytes()
        pre_sha = sha256_bytes(raw)
        original = raw.decode("utf-8")
        updated, hunks_applied = apply_patch_text(original, patch_text)
        _atomic_write_text(target, updated)
        return PatchResult(
            path=str(target),
            pre_sha256=pre_sha,
            post_sha256=sha256_bytes(updated.encode("utf-8")),
            hunks_applied=hunks_applied,
        )

    async def delete_file(self, path: str) -> DeleteResult:
        target = self._authorize(path, "delete")
        if not target.exists() and not target.is_symlink():
            return DeleteResult(path=str(target), pre_sha256=None, deleted=False)
        pre_sha = sha256_file(target) if target.is_file() and not target.is_symlink() else None
        target.unlink(missing_ok=True)
        return DeleteResult(path=str(target), pre_sha256=pre_sha, deleted=True)

    async def list_tree(
        self,
        path: str = ".",
        *,
        max_depth: int = 3,
        max_entries: int = 200,
        include_hidden: bool = False,
    ) -> list[TreeEntry]:
        target = self._authorize(path, "read")
        if not target.is_dir():
            raise NotADirectoryError(f"Directory not found: {target}")

        entries: list[TreeEntry] = []

        def _walk(current: Path, depth: int) -> None:
            if depth > max_depth or len(entries) >= max_entries:
                return
            try:
                children = sorted(current.iterdir(), key=lambda p: (not p.is_dir(), p.name.lower()))
            except OSError:
                return
            for child in children:
                if len(entries) >= max_entries:
                    break
                name = child.name
                if not include_hidden and (name.startswith(".") or name in _DEFAULT_SKIP_DIRS):
                    continue
                rel = child.relative_to(target).as_posix()
                if child.is_symlink():
                    entries.append(TreeEntry(path=rel, kind="symlink", size=0))
                    continue
                if child.is_dir():
                    entries.append(TreeEntry(path=rel, kind="dir", size=0))
                    if depth < max_depth:
                        _walk(child, depth + 1)
                elif child.is_file():
                    try:
                        size = child.stat().st_size
                    except OSError:
                        size = 0
                    entries.append(TreeEntry(path=rel, kind="file", size=size))

        _walk(target, 1)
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
        context_lines: int = 0,
        include_hidden: bool = False,
    ) -> SearchResult:
        from gembridge.core.searchcode import search_local

        target = self._authorize(path, "read")
        return await asyncio.to_thread(
            search_local,
            target,
            query,
            regex=regex,
            case_sensitive=case_sensitive,
            max_matches=max_matches,
            glob=glob,
            context_lines=max(0, int(context_lines)),
            include_hidden=include_hidden,
            max_bytes=self.compactor.max_bytes,
        )

    def _build_env(self, extra_env: dict[str, str] | None) -> dict[str, str]:
        env = dict(os.environ)
        env.setdefault("PYTHONIOENCODING", "utf-8")
        if extra_env:
            env.update(extra_env)
        return env

    def _resolve_shell_argv(self, command: str, shell: str) -> list[str] | None:
        """Map shell=auto/powershell/pwsh/cmd/bash to explicit argv; None keeps legacy shell."""
        shell = (shell or "auto").strip().lower()
        if shell == "auto":
            return None
        if os.name != "nt":
            if shell == "bash":
                exe = shutil.which("bash") or "/bin/bash"
                return [exe, "-lc", command]
            raise ValueError(
                f"shell={shell!r} is only supported on Windows. Use shell='auto' or 'bash'."
            )
        if shell == "cmd":
            return [os.environ.get("COMSPEC", "cmd.exe"), "/d", "/s", "/c", command]
        if shell == "powershell":
            exe = shutil.which("powershell") or "powershell.exe"
            return [exe, "-NoLogo", "-NoProfile", "-NonInteractive", "-Command", command]
        if shell == "pwsh":
            exe = shutil.which("pwsh")
            if not exe:
                raise ValueError("pwsh (PowerShell 7) is not installed; use shell='powershell'.")
            return [exe, "-NoLogo", "-NoProfile", "-NonInteractive", "-Command", command]
        if shell == "bash":
            exe = shutil.which("bash")
            if not exe:
                for cand in (
                    r"C:\Program Files\Git\bin\bash.exe",
                    r"C:\Program Files\Git\usr\bin\bash.exe",
                ):
                    if Path(cand).is_file():
                        exe = cand
                        break
            if not exe:
                raise ValueError("bash was not found (install Git Bash) or use shell='auto'.")
            return [exe, "-lc", command]
        raise ValueError(
            f"Unsupported shell={shell!r}. Allowed on Windows: auto, powershell, pwsh, cmd, bash."
        )

    async def exec_command(
        self,
        command: str,
        *,
        cwd: str | None = None,
        timeout_s: float = 60.0,
        env: dict[str, str] | None = None,
        shell: str = "auto",
    ) -> ExecResult:
        self.policy.authorize_command(command)
        work_dir = self._authorize(cwd, "read") if cwd else self.router.primary_root[1]
        if not work_dir.is_dir():
            raise NotADirectoryError(f"Working directory not found: {work_dir}")

        start = time.monotonic()
        popen_kwargs: dict = {}
        if os.name != "nt":
            popen_kwargs["start_new_session"] = True
        shell_argv = self._resolve_shell_argv(command, shell)
        if shell_argv is not None:
            proc = await asyncio.create_subprocess_exec(
                *shell_argv,
                cwd=str(work_dir),
                env=self._build_env(env),
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
                **popen_kwargs,
            )
        else:
            proc = await asyncio.create_subprocess_shell(
                command,
                cwd=str(work_dir),
                env=self._build_env(env),
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
                **popen_kwargs,
            )
        timed_out = False
        try:
            stdout_raw, stderr_raw = await asyncio.wait_for(proc.communicate(), timeout=timeout_s)
        except TimeoutError:
            timed_out = True
            await _terminate_process_tree(proc)
            stdout_raw, stderr_raw = await proc.communicate()

        duration_ms = int((time.monotonic() - start) * 1000)
        tail_bias = proc.returncode not in (0, None)
        out_c = self.compactor.compact(
            stdout_raw.decode("utf-8", errors="replace"), tail_bias=tail_bias
        )
        err_c = self.compactor.compact(
            stderr_raw.decode("utf-8", errors="replace"), tail_bias=tail_bias
        )
        return ExecResult(
            command=redact_secrets(command),
            cwd=str(work_dir),
            exit_code=proc.returncode,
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
        work_dir = self._authorize(cwd, "read") if cwd else self.router.primary_root[1]
        if not work_dir.is_dir():
            raise NotADirectoryError(f"Working directory not found: {work_dir}")

        tid = task_id or f"bg_{uuid.uuid4().hex[:10]}"
        if tid in self._bg_tasks:
            raise ValueError(f"Background task id already exists: {tid}")

        popen_kwargs: dict = {}
        if os.name != "nt":
            popen_kwargs["start_new_session"] = True
        proc = await asyncio.create_subprocess_shell(
            command,
            cwd=str(work_dir),
            env=self._build_env(env),
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.STDOUT,
            **popen_kwargs,
        )
        ring = BoundedRingBuffer(max_bytes=self.ring_max_bytes)

        async def _pump() -> None:
            try:
                assert proc.stdout is not None
                while True:
                    chunk = await proc.stdout.read(4096)
                    if not chunk:
                        break
                    ring.append(redact_secrets(chunk.decode("utf-8", errors="replace")))
                rc = await proc.wait()
                entry.exit_code = rc
                if entry.cancelled:
                    entry.state = "cancelled"
                else:
                    entry.state = "completed" if rc == 0 else "failed"
            except asyncio.CancelledError:
                entry.state = "cancelled"
                raise

        entry = _LocalBgTask(
            task_id=tid,
            process=proc,
            ring=ring,
            pump_task=asyncio.create_task(_pump()),
        )
        self._bg_tasks[tid] = entry
        return BgTaskInfo(task_id=tid, state="running", pid=proc.pid)

    async def poll_bg_task(
        self,
        task_id: str,
        *,
        cursor: int = 0,
        max_bytes: int = 6144,
    ) -> BgTaskInfo:
        entry = self._bg_tasks.get(task_id)
        if entry is None:
            return BgTaskInfo(task_id=task_id, state="unknown")

        if entry.process.returncode is not None and not entry.pump_task.done():
            with contextlib.suppress(asyncio.TimeoutError):
                await asyncio.wait_for(asyncio.shield(entry.pump_task), timeout=1.0)

        window_text = entry.ring.get_text()
        window_start = entry.ring.dropped_bytes
        rel_cursor = max(0, cursor - window_start)
        page = self.compactor.slice_page(window_text, cursor=rel_cursor, page_bytes=max_bytes)
        abs_cursor = window_start + page.cursor
        abs_next = (window_start + page.next_cursor) if page.next_cursor is not None else None
        return BgTaskInfo(
            task_id=task_id,
            state=entry.state,
            exit_code=entry.exit_code,
            output=page.text,
            cursor=abs_cursor,
            next_cursor=abs_next,
            dropped_bytes=entry.ring.dropped_bytes,
            pid=entry.process.pid,
        )

    async def cancel_bg_task(self, task_id: str) -> BgTaskInfo:
        entry = self._bg_tasks.get(task_id)
        if entry is None:
            return BgTaskInfo(task_id=task_id, state="unknown")
        entry.cancelled = True
        await _terminate_process_tree(entry.process)
        with contextlib.suppress(asyncio.TimeoutError, asyncio.CancelledError):
            await asyncio.wait_for(entry.pump_task, timeout=3.0)
        entry.state = "cancelled"
        entry.exit_code = entry.process.returncode
        return BgTaskInfo(
            task_id=task_id,
            state="cancelled",
            exit_code=entry.exit_code,
            pid=entry.process.pid,
            dropped_bytes=entry.ring.dropped_bytes,
        )

    async def list_bg_tasks(self) -> list[BgTaskInfo]:
        """Return active and recent background task summaries (newest last)."""
        entries = list(self._bg_tasks.items())
        running = [item for item in entries if item[1].state == "running"]
        others = [item for item in entries if item[1].state != "running"][-20:]
        return [
            BgTaskInfo(
                task_id=tid,
                state=entry.state,
                exit_code=entry.exit_code,
                pid=entry.process.pid,
                dropped_bytes=entry.ring.dropped_bytes,
            )
            for tid, entry in running + others
        ]

    async def close(self) -> None:
        for tid, entry in list(self._bg_tasks.items()):
            if entry.state == "running":
                await self.cancel_bg_task(tid)
