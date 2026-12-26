"""MCP 2026 ToolAnnotations catalog and atomic tool dispatcher."""

from __future__ import annotations

import asyncio
import base64
import contextlib
import json
import os
import posixpath
import threading
import uuid
from collections.abc import Callable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Literal

from gembridge.backends.base import ExecutionBackend
from gembridge.backends.local import LocalBackend
from gembridge.core.ledger import RECEIPT_MAX_BYTES, GroundTruthLedger, OutputCompactor
from gembridge.core.models import (
    ChangesetOperation,
    GroundTruthReceipt,
    TaskCapsule,
    utc_now_iso,
)
from gembridge.core.outline import build_code_outline
from gembridge.core.security import redact_secrets
from gembridge.core.snapshots import CASSnapshotStore, sha256_bytes
from gembridge.gateway.catalog import (
    TOOL_CATALOG,
)


def _atomic_json_write(path: Path, payload: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".tmp")
    tmp.write_text(json.dumps(payload, indent=2, ensure_ascii=True) + "\n", encoding="utf-8")
    os.replace(tmp, path)


@dataclass
class MissionRecord:
    """Persisted durable state for an autonomous Ralph-Loop mission."""

    mission_id: str
    task_id: str
    project_id: str
    backend_id: str
    title: str
    instructions: str
    status: str = "queued"
    turn: int = 0
    max_turns: int = 12
    context_files: list[str] = field(default_factory=list)
    checkpoints: list[dict[str, Any]] = field(default_factory=list)
    created_at: str = field(default_factory=utc_now_iso)
    updated_at: str = field(default_factory=utc_now_iso)

    def to_dict(self) -> dict[str, Any]:
        return {
            "mission_id": self.mission_id,
            "task_id": self.task_id,
            "project_id": self.project_id,
            "backend_id": self.backend_id,
            "title": self.title,
            "instructions": self.instructions,
            "status": self.status,
            "turn": self.turn,
            "max_turns": self.max_turns,
            "context_files": self.context_files,
            "checkpoints": self.checkpoints,
            "created_at": self.created_at,
            "updated_at": self.updated_at,
        }


class TaskRuntimeStore:
    """Thread-safe task capsule queue, ledger tracker, and durable mission persistence."""

    def __init__(self, state_dir: Path | None = None) -> None:
        self.state_dir = state_dir
        self.runs_dir = (state_dir / "runs") if state_dir is not None else None
        if self.runs_dir is not None:
            self.runs_dir.mkdir(parents=True, exist_ok=True)
        self._lock = threading.RLock()
        self._tasks: dict[str, TaskCapsule] = {}
        self._ledgers: dict[str, GroundTruthLedger] = {}
        self._receipts: dict[str, GroundTruthReceipt] = {}
        self._missions: dict[str, MissionRecord] = {}
        self._snapshot_roots: dict[str, str] = {}  # snapshot_id -> backend_id
        self._snapshot_groups: dict[str, list[str]] = {}  # snapshot_id -> sibling ids
        self._enqueue_listener: Callable[[TaskCapsule], None] | None = None
        if self.runs_dir is not None:
            self._load_persisted_missions()

    def set_enqueue_listener(self, listener: Callable[[TaskCapsule], None] | None) -> None:
        """Register a callback fired whenever a task capsule is enqueued."""
        with self._lock:
            self._enqueue_listener = listener

    def _load_persisted_missions(self) -> None:
        assert self.runs_dir is not None
        for path in sorted(self.runs_dir.glob("mission_*.json")):
            try:
                raw = json.loads(path.read_text(encoding="utf-8"))
                rec = MissionRecord(**raw)
                self._missions[rec.mission_id] = rec
            except (OSError, json.JSONDecodeError, TypeError):
                continue

    def _persist_mission(self, rec: MissionRecord) -> None:
        if self.runs_dir is None:
            return
        _atomic_json_write(self.runs_dir / f"{rec.mission_id}.json", rec.to_dict())

    def _persist_task(self, capsule: TaskCapsule) -> None:
        if self.runs_dir is None:
            return
        _atomic_json_write(self.runs_dir / f"task_{capsule.task_id}.json", capsule.model_dump())

    def enqueue_task(self, capsule: TaskCapsule) -> TaskCapsule:
        with self._lock:
            self._tasks[capsule.task_id] = capsule
            self._ledgers.setdefault(
                capsule.task_id,
                GroundTruthLedger(capsule.task_id, snapshot_id=capsule.snapshot_id),
            )
            self._persist_task(capsule)
            listener = self._enqueue_listener
        if listener is not None:
            listener(capsule)
        return capsule

    def pending_tasks(self) -> list[TaskCapsule]:
        """Return pending TaskCapsules in FIFO order."""
        with self._lock:
            return [c for c in self._tasks.values() if c.status == "pending"]

    def mark_dispatched(
        self,
        task_id: str,
        *,
        account_id: str,
        status: Literal["running", "needs_human"] = "running",
        checkpoint_action: str = "dispatched",
    ) -> None:
        """Persist dispatch outcome for a task and any linked autonomous mission."""
        with self._lock:
            cap = self._tasks.get(task_id)
            if cap is not None:
                cap.account_id = account_id
                cap.status = status
                cap.updated_at = utc_now_iso()
                self._persist_task(cap)
            for rec in self._missions.values():
                if rec.task_id == task_id:
                    rec.status = status
                    rec.updated_at = utc_now_iso()
                    rec.checkpoints.append(
                        {"turn": rec.turn, "account_id": account_id, "action": checkpoint_action}
                    )
                    self._persist_mission(rec)

    def get_task(self, task_id: str) -> TaskCapsule | None:
        with self._lock:
            return self._tasks.get(task_id)

    def get_or_create_ledger(self, task_id: str) -> GroundTruthLedger:
        with self._lock:
            ledger = self._ledgers.get(task_id)
            if ledger is None:
                ledger = GroundTruthLedger(task_id)
                self._ledgers[task_id] = ledger
            return ledger

    def register_snapshot(self, snapshot_id: str, backend_id: str) -> None:
        with self._lock:
            self._snapshot_roots[snapshot_id] = backend_id

    def link_snapshot_group(self, snapshot_ids: list[str], backend_id: str) -> None:
        """Link snapshots created together (multi-root changeset) for atomic rollback."""
        with self._lock:
            ids = list(snapshot_ids)
            for sid in ids:
                self._snapshot_roots[sid] = backend_id
                self._snapshot_groups[sid] = ids

    def snapshot_group(self, snapshot_id: str) -> list[str]:
        with self._lock:
            return list(self._snapshot_groups.get(snapshot_id) or [snapshot_id])

    def snapshot_backend(self, snapshot_id: str) -> str | None:
        with self._lock:
            return self._snapshot_roots.get(snapshot_id)

    def claim_pending_task(
        self,
        *,
        task_id: str | None = None,
        worker_slot: str | None = None,
        claim: bool = True,
    ) -> TaskCapsule | None:
        with self._lock:
            target: TaskCapsule | None = None
            if task_id is not None:
                target = self._tasks.get(task_id)
            else:
                # Prefer task pinned to this worker slot, otherwise oldest pending
                for cap in self._tasks.values():
                    if cap.status == "pending" and worker_slot and cap.account_id == worker_slot:
                        target = cap
                        break
                if target is None:
                    for cap in self._tasks.values():
                        if cap.status == "pending" and (
                            not worker_slot or cap.account_id in (None, worker_slot)
                        ):
                            target = cap
                            break
            if target is None:
                return None
            if claim and target.status == "pending":
                target.status = "running"
                target.updated_at = utc_now_iso()
                if worker_slot and not target.account_id:
                    target.account_id = worker_slot
                self._persist_task(target)
            return target

    def complete_task(
        self,
        task_id: str,
        *,
        status: Literal["completed", "failed", "needs_human", "paused"] = "completed",
        summary: str = "",
    ) -> GroundTruthReceipt:
        with self._lock:
            ledger = self.get_or_create_ledger(task_id)
            receipt = ledger.build_receipt(
                status=status,
                summary=summary,
                max_bytes=RECEIPT_MAX_BYTES,
            )
            self._receipts[task_id] = receipt
            capsule = self._tasks.get(task_id)
            if capsule is not None:
                capsule.status = status
                capsule.updated_at = utc_now_iso()
                self._persist_task(capsule)
            for rec in self._missions.values():
                if rec.task_id == task_id:
                    rec.status = status
                    rec.updated_at = utc_now_iso()
                    self._persist_mission(rec)
            return receipt

    def get_receipt(self, task_id: str) -> GroundTruthReceipt | None:
        with self._lock:
            return self._receipts.get(task_id)

    def create_mission(
        self,
        *,
        instructions: str,
        backend_id: str,
        project_id: str = "default",
        title: str = "",
        context_files: list[str] | None = None,
        task_weight: Literal["fast", "deep"] = "deep",
        max_turns: int = 12,
    ) -> MissionRecord:
        with self._lock:
            mission_id = f"mission_{uuid.uuid4().hex[:10]}"
            task_id = f"T_{uuid.uuid4().hex[:8]}"
            capsule = TaskCapsule(
                task_id=task_id,
                project_id=project_id,
                backend_id=backend_id,
                title=title or instructions[:48],
                instructions=instructions,
                context_files=list(context_files or []),
                task_weight=task_weight,
                status="pending",
                metadata={"mission_id": mission_id},
            )
            self.enqueue_task(capsule)
            rec = MissionRecord(
                mission_id=mission_id,
                task_id=task_id,
                project_id=project_id,
                backend_id=backend_id,
                title=title or instructions[:48],
                instructions=instructions,
                status="queued",
                max_turns=max_turns,
                context_files=list(context_files or []),
            )
            self._missions[mission_id] = rec
            self._persist_mission(rec)
            return rec

    def get_mission(self, mission_id: str) -> MissionRecord | None:
        with self._lock:
            return self._missions.get(mission_id)

    def list_missions(self) -> list[MissionRecord]:
        with self._lock:
            return list(self._missions.values())

    def pending_count(self) -> int:
        with self._lock:
            return sum(1 for c in self._tasks.values() if c.status == "pending")

    def running_task_counts(self) -> dict[str, int]:
        with self._lock:
            counts: dict[str, int] = {}
            for c in self._tasks.values():
                if c.status == "running" and c.account_id:
                    counts[c.account_id] = counts.get(c.account_id, 0) + 1
            return counts

    def running_tasks(self) -> list[TaskCapsule]:
        with self._lock:
            return [c for c in self._tasks.values() if c.status == "running"]

    def running_project_count(self, account_id: str) -> int:
        with self._lock:
            return len(
                {
                    c.project_id
                    for c in self._tasks.values()
                    if c.account_id == account_id and c.status == "running"
                }
            )

    def pause_running_for_account(self, account_id: str, notice: str) -> list[str]:
        """Mark this account's running tasks/missions paused for user handoff (in memory)."""
        paused: list[str] = []
        with self._lock:
            for cap in self._tasks.values():
                if cap.account_id != account_id or cap.status != "running":
                    continue
                cap.status = "paused"
                cap.metadata["paused_by_user"] = "1"
                cap.metadata["pause_notice"] = notice
                cap.updated_at = utc_now_iso()
                self._persist_task(cap)
                paused.append(cap.task_id)
                for rec in self._missions.values():
                    if rec.task_id == cap.task_id and rec.status not in (
                        "completed",
                        "failed",
                        "cancelled",
                    ):
                        rec.status = "paused"
                        rec.updated_at = utc_now_iso()
                        rec.checkpoints.append(
                            {
                                "turn": rec.turn,
                                "account_id": account_id,
                                "action": "paused_by_user",
                                "note": notice,
                            }
                        )
                        self._persist_mission(rec)
        return paused

    def resume_paused_for_account(
        self, account_id: str, *, requeue: bool = False
    ) -> list[str]:
        """Resume paused-by-user tasks: running again in place, or queue for re-dispatch."""
        resumed: list[str] = []
        with self._lock:
            for cap in self._tasks.values():
                if (
                    cap.account_id != account_id
                    or cap.status != "paused"
                    or cap.metadata.get("paused_by_user") != "1"
                ):
                    continue
                cap.metadata.pop("paused_by_user", None)
                cap.status = "pending" if requeue else "running"
                cap.updated_at = utc_now_iso()
                self._receipts.pop(cap.task_id, None)
                self._persist_task(cap)
                resumed.append(cap.task_id)
                for rec in self._missions.values():
                    if rec.task_id == cap.task_id and rec.status == "paused":
                        rec.status = "queued" if requeue else "running"
                        rec.updated_at = utc_now_iso()
                        rec.checkpoints.append(
                            {
                                "turn": rec.turn,
                                "account_id": account_id,
                                "action": "resumed_after_pause",
                            }
                        )
                        self._persist_mission(rec)
        return resumed


class ChangesetConflictError(RuntimeError):
    """Raised when optimistic SHA-256 locking detects a concurrent edit."""


class ToolDispatcher:
    """Routes MCP tool invocations to registered ExecutionBackends with CAS safety."""

    def __init__(
        self,
        backends: dict[str, ExecutionBackend],
        *,
        default_backend_id: str = "local",
        task_store: TaskRuntimeStore | None = None,
        cas_max_bytes: int = 50 * 1024 * 1024,
        output_max_bytes: int = 6144,
    ) -> None:
        self.backends = backends
        self.default_backend_id = default_backend_id
        self.task_store = task_store or TaskRuntimeStore()
        self.cas_max_bytes = cas_max_bytes
        self.compactor = OutputCompactor(max_bytes=output_max_bytes, redact=True)
        self._apply_lock = asyncio.Lock()
        self.availability_checker: Callable[[], tuple[bool, str]] | None = None

    def _get_backend(self, backend_id: str | None) -> tuple[str, ExecutionBackend]:
        bid = backend_id or self.default_backend_id
        if bid not in self.backends:
            if not backend_id and len(self.backends) == 1:
                only_id = next(iter(self.backends))
                return only_id, self.backends[only_id]
            raise KeyError(f"Unknown backend_id: {bid!r}")
        return bid, self.backends[bid]

    def _cas_store_for(self, backend: ExecutionBackend, sample_path: str) -> CASSnapshotStore | None:
        if not isinstance(backend, LocalBackend):
            return None
        _, canon_root, _ = backend.router.resolve(sample_path)
        return CASSnapshotStore(canon_root, max_bytes=self.cas_max_bytes)

    @staticmethod
    def _number_lines(content: str, start_line: int) -> str:
        parts = content.splitlines(keepends=True)
        return "".join(f"{start_line + i:>6}: {line}" for i, line in enumerate(parts))

    def _file_payload(self, r: Any) -> dict[str, Any]:
        actual_end = r.actual_end_line if r.actual_end_line is not None else r.end_line
        next_start = r.next_start_line
        if r.truncated and next_start is None and r.total_lines and actual_end < r.total_lines:
            next_start = actual_end + 1
        continuation = r.continuation
        if r.truncated and continuation is None and next_start is not None:
            continuation = (
                f"Truncated at line {actual_end}/{r.total_lines}. "
                f"Call read_file with start_line={next_start} to continue."
            )
        return {
            "path": r.path,
            "sha256": r.sha256,
            "total_bytes": r.total_bytes,
            "total_lines": r.total_lines,
            "start_line": r.start_line,
            "end_line": actual_end,
            "actual_end_line": actual_end,
            "next_start_line": next_start,
            "truncated": r.truncated,
            "show_line_numbers": r.show_line_numbers,
            "continuation": continuation,
            "content": r.content,
        }

    async def _read_text_file(
        self, be: ExecutionBackend, path: str, args: dict[str, Any]
    ) -> dict[str, Any]:
        show = bool(args.get("show_line_numbers", True))
        kw = {
            "start_line": args.get("start_line"),
            "end_line": args.get("end_line"),
            "max_bytes": int(args.get("max_bytes", 8192)),
        }
        if isinstance(be, LocalBackend):
            r = await be.read_file(path, show_line_numbers=show, **kw)
            out = self._file_payload(r)
            out["show_line_numbers"] = show
            if r.truncated and r.next_start_line is not None:
                out["continuation"] = (
                    f"Truncated at line {r.actual_end_line}/{r.total_lines}. "
                    f"Call read_file with start_line={r.next_start_line} to continue."
                )
            return out
        r = await be.read_file(path, **kw)
        if show and r.content:
            r.content = self._number_lines(r.content, r.start_line)
            r.show_line_numbers = True
        return self._file_payload(r)

    async def _read_outline(self, be: ExecutionBackend, path: str, max_symbols: int) -> dict[str, Any]:
        source_truncated = False
        if isinstance(be, LocalBackend):
            text, source_truncated = await be.read_text_source(path, max_bytes=262144)
        else:
            r = await be.read_file(path, max_bytes=16384)
            text, source_truncated = r.content, r.truncated
        data = build_code_outline(text, path, max_symbols=max(1, min(500, max_symbols)))
        data["path"] = path
        data["source_truncated"] = source_truncated
        return data

    async def call_tool(
        self,
        name: str,
        arguments: dict[str, Any] | None = None,
        *,
        worker_slot: str | None = None,
    ) -> dict[str, Any]:
        args = dict(arguments or {})
        if name == "list_workspaces":
            return self._list_workspaces()
        if name == "read_file":
            _, be = self._get_backend(args.get("backend_id"))
            path = str(args.get("path") or "").strip()
            if not path:
                raise ValueError("read_file requires 'path'. Example: read_file(path='src/app.py').")
            mode = str(args.get("mode") or "text").lower()
            if mode == "outline":
                return await self._read_outline(be, path, int(args.get("max_symbols", 200)))
            if mode != "text":
                raise ValueError("read_file mode must be 'text' or 'outline'.")
            if isinstance(be, LocalBackend) and Path(path).suffix.lower() in {
                ".png", ".jpg", ".jpeg", ".gif", ".webp"
            }:
                data, mime, digest = await be.read_image_file(path)
                return {
                    "kind": "image",
                    "path": path,
                    "mime_type": mime,
                    "size_bytes": len(data),
                    "sha256": digest,
                    "image_base64": base64.b64encode(data).decode("ascii"),
                }
            return await self._read_text_file(be, path, args)
        if name == "list_tree":
            _, be = self._get_backend(args.get("backend_id"))
            entries = await be.list_tree(
                args.get("path", "."),
                max_depth=int(args.get("max_depth", 3)),
                max_entries=int(args.get("max_entries", 200)),
                include_hidden=bool(args.get("include_hidden", False)),
            )
            return {
                "entries": [{"path": e.path, "kind": e.kind, "size": e.size} for e in entries],
                "count": len(entries),
            }
        if name == "search_code":
            _, be = self._get_backend(args.get("backend_id"))
            query = str(args.get("query") or "")
            if not query:
                raise ValueError("search_code requires a non-empty 'query' string.")
            kw = {
                "regex": bool(args.get("regex", False)),
                "case_sensitive": bool(args.get("case_sensitive", False)),
                "max_matches": int(args.get("max_matches", 50)),
                "glob": args.get("glob"),
            }
            if isinstance(be, LocalBackend):
                kw["context_lines"] = int(args.get("context_lines", 0))
                kw["include_hidden"] = bool(args.get("include_hidden", False))
            sr = await be.search_text(query, args.get("path", "."), **kw)
            return {
                "query": sr.query,
                "matches": [
                    {
                        "path": m.path,
                        "line": m.line,
                        "text": m.text,
                        "context_before": m.context_before,
                        "context_after": m.context_after,
                    }
                    for m in sr.matches
                ],
                "truncated": sr.truncated,
                "scanned_files": sr.scanned_files,
            }
        if name == "git_status_diff":
            _, be = self._get_backend(args.get("backend_id"))
            cwd = args.get("cwd")
            st = await be.exec_command("git status --short --branch", cwd=cwd, timeout_s=20.0)
            payload: dict[str, Any] = {
                "exit_code": st.exit_code,
                "status": self.compactor.compact(st.stdout, max_bytes=3072).text,
                "stderr": st.stderr,
            }
            if args.get("include_diff", True):
                cmd = "git diff --stat" if args.get("stat_only", False) else "git diff"
                df = await be.exec_command(cmd, cwd=cwd, timeout_s=20.0)
                payload["diff"] = self.compactor.compact(df.stdout, max_bytes=4096).text
            return payload
        if name == "get_task_status":
            tid = str(args["task_id"])
            task = self.task_store.get_task(tid)
            if task is not None:
                receipt = self.task_store.get_receipt(tid)
                return {
                    "kind": "task",
                    "task_id": task.task_id,
                    "status": task.status,
                    "account_id": task.account_id,
                    "receipt": receipt.model_dump() if receipt else None,
                }
            mission = self.task_store.get_mission(tid)
            if mission is not None:
                return {"kind": "mission", **mission.to_dict()}
            return {"found": False, "task_id": tid}
        if name == "get_pending_task":
            cap = self.task_store.claim_pending_task(
                task_id=args.get("task_id"),
                worker_slot=worker_slot,
                claim=bool(args.get("claim", True)),
            )
            if cap is None:
                return {"has_task": False}
            return {"has_task": True, "task": cap.model_dump()}
        if name == "apply_changeset":
            return await self._apply_changeset(args)
        if name == "exec_command":
            _, be = self._get_backend(args.get("backend_id"))
            shell = str(args.get("shell") or "auto").lower()
            kw = {"cwd": args.get("cwd"), "timeout_s": float(args.get("timeout_s", 60.0))}
            if isinstance(be, LocalBackend):
                kw["shell"] = shell
            elif shell != "auto":
                raise ValueError(
                    "shell selection is only supported on the local backend; "
                    "omit shell or use shell='auto' for remote backends."
                )
            res = await be.exec_command(args["command"], **kw)
            task_id = args.get("task_id")
            if task_id:
                self.task_store.get_or_create_ledger(str(task_id)).record_command(
                    res.command,
                    exit_code=res.exit_code,
                    duration_ms=res.duration_ms,
                    timed_out=res.timed_out,
                    stdout=res.stdout,
                    stderr=res.stderr,
                )
            return {
                "exit_code": res.exit_code,
                "stdout": res.stdout,
                "stderr": res.stderr,
                "duration_ms": res.duration_ms,
                "timed_out": res.timed_out,
                "truncated": res.truncated,
            }
        if name == "rollback_changeset":
            return self._rollback_changeset(args)
        if name == "report_task_done":
            receipt = self.task_store.complete_task(
                str(args["task_id"]),
                status=args.get("status", "completed"),
                summary=str(args.get("summary", "")),
            )
            return receipt.model_dump()
        if name == "dispatch_autonomous_mission":
            bid, _ = self._get_backend(args.get("backend_id"))
            if self.availability_checker is not None:
                available, reason = self.availability_checker()
                if not available:
                    return {
                        "status": "quota_exhausted",
                        "fallback_to_host": True,
                        "message": (
                            "Gemini current usage is exhausted or no usable account is available "
                            f"({reason}). Do not queue or retry; complete this task directly "
                            "with your own (host) quota. Delegation resumes after usage refreshes."
                        ),
                    }
            rec = self.task_store.create_mission(
                instructions=str(args["instructions"]),
                backend_id=bid,
                project_id=str(args.get("project_id", "default")),
                title=str(args.get("title", "")),
                context_files=list(args.get("context_files") or []),
                task_weight=args.get("task_weight", "deep"),
                max_turns=int(args.get("max_turns", 12)),
            )
            return {
                "mission_id": rec.mission_id,
                "task_id": rec.task_id,
                "status": rec.status,
                "backend_id": rec.backend_id,
                "max_turns": rec.max_turns,
            }
        if name == "start_bg_task":
            _, be = self._get_backend(args.get("backend_id"))
            command = str(args.get("command") or "")
            if not command:
                raise ValueError("start_bg_task requires 'command'.")
            info = await be.start_bg_task(
                command, cwd=args.get("cwd"), task_id=args.get("task_id")
            )
            return {
                "task_id": info.task_id,
                "state": info.state,
                "pid": info.pid,
                "next": f"poll_bg_task(task_id='{info.task_id}') to read output.",
            }
        if name in {"poll_bg_task", "cancel_bg_task"}:
            _, be = self._get_backend(args.get("backend_id"))
            tid = str(args.get("task_id") or "")
            if not tid:
                raise ValueError(f"{name} requires 'task_id'. Use list_bg_tasks() to discover ids.")
            if name == "poll_bg_task":
                info = await be.poll_bg_task(
                    tid,
                    cursor=int(args.get("cursor", 0)),
                    max_bytes=int(args.get("max_bytes", 6144)),
                )
            else:
                info = await be.cancel_bg_task(tid)
            return {
                "task_id": info.task_id,
                "state": info.state,
                "exit_code": info.exit_code,
                "pid": info.pid,
                "output": info.output,
                "cursor": info.cursor,
                "next_cursor": info.next_cursor,
                "dropped_bytes": info.dropped_bytes,
            }
        if name == "list_bg_tasks":
            _, be = self._get_backend(args.get("backend_id"))
            infos = await be.list_bg_tasks()
            return {
                "tasks": [
                    {
                        "task_id": i.task_id,
                        "state": i.state,
                        "pid": i.pid,
                        "exit_code": i.exit_code,
                    }
                    for i in infos
                ],
                "count": len(infos),
            }
        if name == "read_files":
            return await self._read_files(args)
        if name == "list_snapshots":
            return self._list_snapshots(args)
        available = ", ".join(s.name for s in TOOL_CATALOG)
        raise ValueError(f"Unknown MCP tool: {name!r}. Available tools: {available}")

    async def _read_files(self, args: dict[str, Any]) -> dict[str, Any]:
        files = args.get("files")
        if not isinstance(files, list) or not files:
            raise ValueError("read_files requires non-empty 'files': [{'path': '...'}].")
        _, be = self._get_backend(args.get("backend_id"))
        show = bool(args.get("show_line_numbers", True))
        remaining = max(256, min(32768, int(args.get("max_bytes", 8192))))
        results: list[dict[str, Any]] = []
        any_truncated = False
        for idx, item in enumerate(files[:20]):
            if not isinstance(item, dict) or not item.get("path"):
                results.append({"error": "Each files item requires 'path'."})
                continue
            if remaining <= 0:
                results.append({"path": item["path"], "skipped": True, "reason": "shared byte budget exhausted"})
                any_truncated = True
                continue
            pending = max(1, len(files[:20]) - idx)
            per_budget = min(remaining, max(8192, remaining // pending))
            piece = await self._read_text_file(
                be,
                str(item["path"]),
                {
                    "start_line": item.get("start_line"),
                    "end_line": item.get("end_line"),
                    "max_bytes": per_budget,
                    "show_line_numbers": show,
                },
            )
            used = len(str(piece.get("content") or "").encode("utf-8"))
            remaining = max(0, remaining - used)
            if piece.get("truncated"):
                any_truncated = True
            results.append(piece)
        return {
            "files": results,
            "bytes_remaining": remaining,
            "truncated": any_truncated,
            "count": len(results),
        }

    def _list_snapshots(self, args: dict[str, Any]) -> dict[str, Any]:
        bid_filter = args.get("backend_id")
        items: list[dict[str, Any]] = []
        for bid, be in self.backends.items():
            if bid_filter and bid != bid_filter:
                continue
            if not isinstance(be, LocalBackend):
                continue
            for _, canon_root in be.router.roots:
                store = CASSnapshotStore(canon_root, max_bytes=self.cas_max_bytes)
                for m in reversed(store.list_manifests()):
                    items.append(
                        {
                            "snapshot_id": m.snapshot_id,
                            "task_id": m.task_id,
                            "backend_id": bid,
                            "root_path": str(canon_root),
                            "created_at": m.created_at,
                            "note": m.note,
                            "file_count": len(m.entries),
                        }
                    )
        return {"snapshots": items, "count": len(items)}

    def _list_workspaces(self) -> dict[str, Any]:
        items: list[dict[str, Any]] = []
        for bid, be in self.backends.items():
            roots: list[dict[str, Any]] = []
            if isinstance(be, LocalBackend):
                for rcfg, canon in be.router.roots:
                    roots.append(
                        {
                            "root_id": rcfg.root_id,
                            "path": str(canon),
                            "read_only": rcfg.read_only,
                            "is_primary": rcfg.is_primary,
                        }
                    )
            else:
                remote_root = getattr(be, "remote_root", None) or getattr(be, "root_path", "")
                roots.append({"root_id": bid, "path": str(remote_root)})
            items.append(
                {
                    "backend_id": bid,
                    "kind": type(be).__name__,
                    "roots": roots,
                }
            )
        return {"default_backend_id": self.default_backend_id, "workspaces": items}

    async def _probe_current_sha(self, be: ExecutionBackend, path: str) -> tuple[bool, str | None]:
        try:
            r = await be.read_file(path, max_bytes=256)
            return True, r.sha256
        except FileNotFoundError:
            return False, None

    async def _apply_changeset(self, args: dict[str, Any]) -> dict[str, Any]:
        bid, be = self._get_backend(args.get("backend_id"))
        raw_ops = args.get("operations") or []
        if not raw_ops:
            raise ValueError("apply_changeset requires at least one operation.")
        ops = [ChangesetOperation.model_validate(item) for item in raw_ops]
        task_id = str(args.get("task_id") or f"cs_{uuid.uuid4().hex[:8]}")
        note = redact_secrets(str(args.get("note", "apply_changeset")))

        async with self._apply_lock:
            # Phase 1: Optimistic SHA-256 lock pre-check across ALL files before any write
            pre_state: dict[str, tuple[bool, str | None]] = {}
            for op in ops:
                if op.path not in pre_state:
                    pre_state[op.path] = await self._probe_current_sha(be, op.path)
                existed, current_sha = pre_state[op.path]
                if op.expected_sha256 is not None:
                    expected = op.expected_sha256.strip().lower()
                    if expected in ("", "none", "absent"):
                        if existed:
                            raise ChangesetConflictError(
                                f"Optimistic lock conflict on {op.path}: expected absent, got {current_sha}."
                            )
                    elif current_sha != expected:
                        raise ChangesetConflictError(
                            f"Optimistic lock conflict on {op.path}: expected {expected}, got {current_sha}."
                        )

            # Phase 2: Create CAS snapshots per affected root before any mutation
            snapshots: list[tuple[CASSnapshotStore, str]] = []
            if isinstance(be, LocalBackend):
                cas_by_root: dict[Path, tuple[CASSnapshotStore, list[Path]]] = {}
                for op in ops:
                    candidate_paths = [op.path]
                    if op.op == "move" and op.destination:
                        candidate_paths.append(op.destination)
                    for raw_target in candidate_paths:
                        _, canon_root, canon_target = be.router.resolve(raw_target)
                        if canon_root not in cas_by_root:
                            cas_by_root[canon_root] = (
                                CASSnapshotStore(canon_root, max_bytes=self.cas_max_bytes),
                                [],
                            )
                        cas_by_root[canon_root][1].append(canon_target)
                for store, targets in cas_by_root.values():
                    manifest = store.create_snapshot(targets, task_id=task_id, note=note)
                    snapshots.append((store, manifest.snapshot_id))
                snapshot_ids = [sid for _, sid in snapshots]
                if snapshot_ids:
                    self.task_store.link_snapshot_group(snapshot_ids, bid)
            snapshot_ids = [sid for _, sid in snapshots]
            snapshot_id = snapshot_ids[0] if snapshot_ids else None

            # Phase 3: Apply mutations sequentially; auto-rollback on any error
            ledger = self.task_store.get_or_create_ledger(task_id)
            if snapshot_id:
                ledger.snapshot_id = snapshot_id
            applied: list[dict[str, Any]] = []
            try:
                for op in ops:
                    _, pre_sha = pre_state[op.path]
                    if op.op == "write":
                        if op.content is None:
                            raise ValueError(f"write op missing content for {op.path}")
                        w = await be.write_file(op.path, op.content)
                        ledger.record_file_change(
                            op.path,
                            pre_sha256=pre_sha,
                            post_sha256=w.post_sha256,
                            bytes_after=w.bytes_written,
                        )
                        applied.append(
                            {"op": "write", "path": op.path, "post_sha256": w.post_sha256}
                        )
                    elif op.op == "patch":
                        if op.patch is None:
                            raise ValueError(f"patch op missing patch text for {op.path}")
                        p = await be.apply_patch(op.path, op.patch)
                        post_bytes = None
                        if isinstance(be, LocalBackend):
                            _, _, target = be.router.resolve(op.path)
                            if target.is_file():
                                post_bytes = target.stat().st_size
                        ledger.record_file_change(
                            op.path,
                            pre_sha256=pre_sha,
                            post_sha256=p.post_sha256,
                            bytes_after=post_bytes,
                        )
                        applied.append(
                            {
                                "op": "patch",
                                "path": op.path,
                                "post_sha256": p.post_sha256,
                                "hunks_applied": p.hunks_applied,
                            }
                        )
                    elif op.op == "delete":
                        d = await be.delete_file(op.path)
                        ledger.record_file_change(
                            op.path,
                            pre_sha256=pre_sha,
                            post_sha256=None,
                            bytes_after=0,
                        )
                        applied.append(
                            {"op": "delete", "path": op.path, "deleted": d.deleted}
                        )
                    elif op.op == "move":
                        if not op.destination:
                            raise ValueError(f"move op missing destination for {op.path}")
                        if not isinstance(be, LocalBackend):
                            raise ValueError("move op is currently supported on the local backend only.")
                        m = await be.move_file(op.path, op.destination)
                        ledger.record_file_change(
                            op.path, pre_sha256=m["pre_sha256"], post_sha256=None, bytes_after=0
                        )
                        ledger.record_file_change(
                            op.destination,
                            pre_sha256=None,
                            post_sha256=m["post_sha256"],
                            bytes_after=None,
                        )
                        applied.append(
                            {
                                "op": "move",
                                "path": op.path,
                                "destination": op.destination,
                                "post_sha256": m["post_sha256"],
                            }
                        )
                    else:
                        raise ValueError(f"Unsupported changeset op: {op.op}")
            except BaseException:
                for store, sid in reversed(snapshots):
                    with contextlib.suppress(Exception):
                        store.rollback(sid)
                raise

            for store, sid in snapshots:
                store.record_post_state(sid)

            # Phase 4: Optional post-edit verification command in the same single tool call
            verify_info: dict[str, Any] | None = None
            verify_cmd = args.get("verify_command")
            if verify_cmd:
                vres = await be.exec_command(
                    str(verify_cmd),
                    cwd=args.get("verify_cwd"),
                    timeout_s=float(args.get("verify_timeout_s", 120.0)),
                )
                ledger.record_command(
                    vres.command,
                    exit_code=vres.exit_code,
                    duration_ms=vres.duration_ms,
                    timed_out=vres.timed_out,
                    stdout=vres.stdout,
                    stderr=vres.stderr,
                )
                verify_info = {
                    "exit_code": vres.exit_code,
                    "stdout": vres.stdout,
                    "stderr": vres.stderr,
                    "duration_ms": vres.duration_ms,
                    "timed_out": vres.timed_out,
                }

            receipt = ledger.build_receipt(
                status=(
                    "failed"
                    if (verify_info is not None and verify_info["exit_code"] not in (0, None))
                    else "completed"
                ),
                summary=note,
                max_bytes=RECEIPT_MAX_BYTES,
            )
            return {
                "task_id": task_id,
                "snapshot_id": snapshot_id,
                "snapshot_ids": snapshot_ids,
                "applied": applied,
                "verify": verify_info,
                "receipt": receipt.model_dump(),
            }

    def _rollback_changeset(self, args: dict[str, Any]) -> dict[str, Any]:
        snapshot_id = str(args["snapshot_id"])
        bid = args.get("backend_id") or self.task_store.snapshot_backend(snapshot_id)
        _, be = self._get_backend(bid)
        if not isinstance(be, LocalBackend):
            raise NotImplementedError("CAS snapshot rollback is supported on LocalBackend.")
        ids = self.task_store.snapshot_group(snapshot_id)
        located = []
        for sid in ids:
            for _, canon_root in be.router.roots:
                store = CASSnapshotStore(canon_root, max_bytes=self.cas_max_bytes)
                if (store.manifests_dir / (sid + ".json")).is_file():
                    located.append((sid, store, str(canon_root)))
                    break
            else:
                if sid == snapshot_id:
                    raise FileNotFoundError("Snapshot not found: " + sid)
        results = []
        restored, deleted, skipped = [], [], []
        for sid, store, root in reversed(located):
            res = store.rollback(sid)
            restored.extend(res.get("restored", []))
            deleted.extend(res.get("deleted", []))
            skipped.extend(res.get("skipped", []))
            results.append({"snapshot_id": sid, "root": root, **res})
        return {
            "snapshot_id": snapshot_id,
            "snapshot_ids": [sid for sid, _, _ in located],
            "root": located[0][2] if located else None,
            "restored": restored,
            "deleted": deleted,
            "skipped": skipped,
            "results": results,
        }


def compute_sha256_text(text: str) -> str:
    return sha256_bytes(text.encode("utf-8"))


def normalize_posix(path: str) -> str:
    return posixpath.normpath(path)
