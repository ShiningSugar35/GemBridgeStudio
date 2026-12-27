"""MCP 2026 ToolAnnotations catalog, Mcp-Session-Id affinity, and atomic tool dispatcher."""

from __future__ import annotations

import asyncio
import base64
import contextlib
import json
import os
import posixpath
import threading
import time
import uuid
from collections import OrderedDict
from collections.abc import Callable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Literal

from gembridge.backends.base import ExecutionBackend
from gembridge.backends.local import LocalBackend
from gembridge.core.ledger import (
    RECEIPT_MAX_BYTES,
    GroundTruthLedger,
    OutputCompactor,
    _truncate_utf8,
)
from gembridge.core.models import (
    IN_FLIGHT_TASK_STATUSES,
    ChangesetOperation,
    ExecutionMode,
    GroundTruthReceipt,
    TaskCapsule,
    utc_now_iso,
)
from gembridge.core.outline import build_code_outline
from gembridge.core.security import redact_secrets
from gembridge.core.snapshots import CASSnapshotStore, sha256_bytes
from gembridge.gateway.catalog import TOOL_CATALOG

SESSION_AFFINITY_MAX = 256
HANDOFF_BATON_MAX_BYTES = 2048
CLAIMABLE_TASK_STATUSES = ("pending", "dispatched", "handoff_pending")
TERMINAL_OR_BLOCKED_STATUSES = ("cancelled", "completed", "failed", "needs_human", "paused")

WORKER_EXECUTION_HINT = (
    "优先用 batch_workspace_ops / read_files 合并只读探索，用 apply_changeset(verify_command=...) "
    "一步完成改码与测试验证；若单轮工具预算将尽仍未完成，可调用 save_task_checkpoint"
    "（或在 report_task_done(status='paused', summary=...) / 留存进度）等待系统自动换新页接力。"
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
    execution_mode: str = "chat"
    expected_duration_s: float | None = None
    context_files: list[str] = field(default_factory=list)
    checkpoints: list[dict[str, Any]] = field(default_factory=list)
    created_at: str = field(default_factory=utc_now_iso)
    updated_at: str = field(default_factory=utc_now_iso)
    acceptance_command: str | None = None
    scope_paths: list[str] = field(default_factory=list)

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
            "execution_mode": self.execution_mode,
            "expected_duration_s": self.expected_duration_s,
            "context_files": self.context_files,
            "checkpoints": self.checkpoints,
            "created_at": self.created_at,
            "updated_at": self.updated_at,
            "acceptance_command": self.acceptance_command,
            "scope_paths": self.scope_paths,
        }


class TaskRuntimeStore:
    """Thread-safe task capsule queue, session affinity map, ledger tracker, and mission persistence."""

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
        self._snapshot_roots: dict[str, str] = {}
        self._snapshot_groups: dict[str, list[str]] = {}
        self._last_tool_call_at: dict[str, float] = {}
        self._session_task_map: OrderedDict[str, str] = OrderedDict()
        self._chat_history_path = (state_dir / "task_chat_history.json") if state_dir is not None else None
        self._task_chats: list[dict[str, Any]] = []
        self._waiters: list[tuple[asyncio.AbstractEventLoop, asyncio.Event]] = []
        self._waiters_lock = threading.Lock()
        self._enqueue_listener: Callable[[TaskCapsule], None] | None = None
        self._state_listeners: list[Callable[[str, dict[str, Any]], None]] = []
        if self.runs_dir is not None:
            self._load_persisted_missions()
        self._load_chat_history()

    def _load_chat_history(self) -> None:
        if self._chat_history_path is None or not self._chat_history_path.is_file():
            return
        with contextlib.suppress(OSError, json.JSONDecodeError):
            raw = json.loads(self._chat_history_path.read_text(encoding="utf-8"))
            if isinstance(raw, list):
                self._task_chats = [item for item in raw if isinstance(item, dict) and item.get("chat_id")]

    def _persist_chat_history(self) -> None:
        if self._chat_history_path is None:
            return
        _atomic_json_write(self._chat_history_path, self._task_chats[-500:])

    def record_task_chat(self, account_id: str, task_id: str, chat_id: str) -> bool:
        """Persist a GemBridge-owned Gemini chat_id to the cleanup whitelist registry."""
        aid = str(account_id or "").strip()
        tid = str(task_id or "").strip()
        cid = str(chat_id or "").strip()
        if not aid or not tid or not cid:
            return False
        with self._lock:
            cap = self._tasks.get(tid)
            if cap is not None:
                existing_meta = [x for x in (cap.metadata.get("gemini_chat_ids") or "").split(",") if x]
                if cid not in existing_meta:
                    existing_meta.append(cid)
                    cap.metadata["gemini_chat_ids"] = ",".join(existing_meta[-20:])
                    self._persist_task(cap)
            for entry in self._task_chats:
                if entry.get("account_id") == aid and entry.get("chat_id") == cid:
                    if not entry.get("task_id"):
                        entry["task_id"] = tid
                        self._persist_chat_history()
                    return False
            self._task_chats.append(
                {
                    "account_id": aid,
                    "task_id": tid,
                    "chat_id": cid,
                    "recorded_at": utc_now_iso(),
                    "deleted": False,
                }
            )
            if len(self._task_chats) > 500:
                self._task_chats = self._task_chats[-500:]
            self._persist_chat_history()
            return True

    def list_recorded_chats(
        self,
        account_id: str,
        *,
        only_undeleted: bool = True,
        only_terminal: bool = True,
    ) -> list[str]:
        """Return whitelisted GemBridge chat_ids eligible for safe deletion on account_id."""
        aid = str(account_id or "").strip()
        out: list[str] = []
        with self._lock:
            for entry in self._task_chats:
                if entry.get("account_id") != aid:
                    continue
                if only_undeleted and entry.get("deleted"):
                    continue
                if only_terminal:
                    tid = str(entry.get("task_id") or "")
                    cap = self._tasks.get(tid)
                    if cap is not None and cap.status in IN_FLIGHT_TASK_STATUSES:
                        continue
                cid = str(entry.get("chat_id") or "").strip()
                if cid and cid not in out:
                    out.append(cid)
        return out

    def mark_chat_deleted(self, account_id: str, chat_id: str) -> None:
        """Mark a whitelisted chat_id as deleted so cleanup stays idempotent."""
        aid = str(account_id or "").strip()
        cid = str(chat_id or "").strip()
        changed = False
        with self._lock:
            for entry in self._task_chats:
                if (
                    entry.get("account_id") == aid
                    and entry.get("chat_id") == cid
                    and not entry.get("deleted")
                ):
                    entry["deleted"] = True
                    entry["deleted_at"] = utc_now_iso()
                    changed = True
            if changed:
                self._persist_chat_history()

    def set_enqueue_listener(self, listener: Callable[[TaskCapsule], None] | None) -> None:
        """Register a callback fired whenever a task capsule is enqueued."""
        with self._lock:
            self._enqueue_listener = listener

    def add_state_listener(self, listener: Callable[[str, dict[str, Any]], None]) -> None:
        """Register a lifecycle event listener (for FlightRecorder and scheduler fast-wake)."""
        with self._lock:
            if listener not in self._state_listeners:
                self._state_listeners.append(listener)

    def remove_state_listener(self, listener: Callable[[str, dict[str, Any]], None]) -> None:
        with self._lock:
            if listener in self._state_listeners:
                self._state_listeners.remove(listener)

    def _emit_state_event(self, event: str, payload: dict[str, Any]) -> None:
        with self._lock:
            listeners = list(self._state_listeners)
        for fn in listeners:
            with contextlib.suppress(Exception):
                fn(event, payload)

    def _load_persisted_missions(self) -> None:
        assert self.runs_dir is not None
        allowed_m_keys = set(MissionRecord.__dataclass_fields__)
        for path in sorted(self.runs_dir.glob("mission_*.json")):
            try:
                raw = json.loads(path.read_text(encoding="utf-8"))
                if not isinstance(raw, dict):
                    continue
                rec = MissionRecord(**{k: v for k, v in raw.items() if k in allowed_m_keys})
                self._missions[rec.mission_id] = rec
            except (OSError, json.JSONDecodeError, TypeError):
                continue
        for path in sorted(self.runs_dir.glob("task_*.json")):
            try:
                raw = json.loads(path.read_text(encoding="utf-8"))
                cap = TaskCapsule.model_validate(raw)
                self._tasks[cap.task_id] = cap
                self._ledgers.setdefault(
                    cap.task_id,
                    GroundTruthLedger(cap.task_id, snapshot_id=cap.snapshot_id),
                )
            except (OSError, json.JSONDecodeError, ValueError, TypeError):
                continue
        # Startup zombie repair: tasks left in-flight by a dead process must not stay running.
        for rec in self._missions.values():
            if rec.status in ("running", "dispatched", "handoff_pending", "queued", "pending"):
                rec.status = "failed"
                rec.updated_at = utc_now_iso()
                rec.checkpoints.append({"turn": rec.turn, "action": "interrupted_by_restart"})
                self._persist_mission(rec)
        for cap in self._tasks.values():
            if cap.status in ("running", "dispatched", "handoff_pending", "pending"):
                cap.status = "failed"
                cap.updated_at = utc_now_iso()
                self._persist_task(cap)

    def _persist_mission(self, rec: MissionRecord) -> None:
        if self.runs_dir is None:
            return
        _atomic_json_write(self.runs_dir / f"{rec.mission_id}.json", rec.to_dict())

    def _persist_task(self, capsule: TaskCapsule) -> None:
        if self.runs_dir is None:
            return
        _atomic_json_write(self.runs_dir / f"task_{capsule.task_id}.json", capsule.model_dump())

    def bind_session_task(self, mcp_session_id: str | None, task_id: str) -> None:
        """Bind Mcp-Session-Id -> task_id in a 256-entry bounded LRU (updating on fresh-tab handoff)."""
        sid = (mcp_session_id or "").strip()
        if not sid or not task_id:
            return
        with self._lock:
            stale = [
                old_sid
                for old_sid, mapped_tid in self._session_task_map.items()
                if mapped_tid == task_id and old_sid != sid
            ]
            for old_sid in stale:
                self._session_task_map.pop(old_sid, None)
            self._session_task_map[sid] = task_id
            self._session_task_map.move_to_end(sid)
            while len(self._session_task_map) > SESSION_AFFINITY_MAX:
                self._session_task_map.popitem(last=False)

    def unbind_task_sessions(self, task_id: str) -> None:
        with self._lock:
            stale = [sid for sid, tid in self._session_task_map.items() if tid == task_id]
            for sid in stale:
                self._session_task_map.pop(sid, None)

    def resolve_task_by_session(self, mcp_session_id: str | None) -> str | None:
        """Return active task_id bound to Mcp-Session-Id, or None if unbound/terminal."""
        sid = (mcp_session_id or "").strip()
        if not sid:
            return None
        with self._lock:
            tid = self._session_task_map.get(sid)
            if not tid:
                return None
            cap = self._tasks.get(tid)
            if cap is None or cap.status not in IN_FLIGHT_TASK_STATUSES:
                self._session_task_map.pop(sid, None)
                return None
            self._session_task_map.move_to_end(sid)
            return tid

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
        self._emit_state_event(
            "task/enqueued",
            {
                "task_id": capsule.task_id,
                "project_id": capsule.project_id,
                "backend_id": capsule.backend_id,
                "execution_mode": capsule.execution_mode,
                "title": capsule.title,
            },
        )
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
        status: Literal["dispatched", "running", "needs_human"] = "dispatched",
        checkpoint_action: str = "dispatched",
    ) -> None:
        """Persist dispatch outcome (defaults to 'dispatched' until get_pending_task claims it)."""
        title = ""
        project_id = "default"
        execution_mode = "chat"
        with self._lock:
            cap = self._tasks.get(task_id)
            if cap is not None:
                cap.account_id = account_id
                cap.status = status
                cap.updated_at = utc_now_iso()
                title = cap.title
                project_id = cap.project_id
                execution_mode = cap.execution_mode
                self._persist_task(cap)
            for rec in self._missions.values():
                if rec.task_id == task_id:
                    rec.status = status
                    rec.updated_at = utc_now_iso()
                    rec.checkpoints.append(
                        {"turn": rec.turn, "account_id": account_id, "action": checkpoint_action}
                    )
                    self._persist_mission(rec)
        if status == "needs_human":
            self._notify_waiters()
            self._emit_state_event(
                "task/failed",
                {
                    "task_id": task_id,
                    "project_id": project_id,
                    "account_id": account_id,
                    "status": "needs_human",
                    "action": checkpoint_action,
                },
            )
        else:
            self._emit_state_event(
                "task/dispatched",
                {
                    "task_id": task_id,
                    "project_id": project_id,
                    "account_id": account_id,
                    "status": status,
                    "execution_mode": execution_mode,
                    "title": title,
                },
            )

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

    def get_existing_ledger(self, task_id: str) -> GroundTruthLedger | None:
        with self._lock:
            return self._ledgers.get(task_id)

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

    def save_checkpoint_note(self, task_id: str, next_steps: str) -> TaskCapsule | None:
        """Record a concise worker handoff note into TaskCapsule.metadata['handoff_note']."""
        clean_note, _ = _truncate_utf8(redact_secrets(str(next_steps or "").strip()), 800)
        with self._lock:
            cap = self._tasks.get(task_id)
            if cap is None:
                return None
            cap.metadata["handoff_note"] = clean_note
            cap.updated_at = utc_now_iso()
            self._persist_task(cap)
        self._emit_state_event(
            "task/checkpoint",
            {"task_id": task_id, "note": clean_note[:160]},
        )
        return cap

    def solidify_handoff_baton(
        self, task_id: str, *, max_bytes: int = HANDOFF_BATON_MAX_BYTES
    ) -> dict[str, Any]:
        """Freeze GroundTruthLedger progress + last command + handoff_note (<=2 KB) for fresh-tab relay."""
        limit = max(512, min(HANDOFF_BATON_MAX_BYTES, int(max_bytes)))
        with self._lock:
            cap = self._tasks.get(task_id)
            ledger = self._ledgers.get(task_id)
            changed = [
                {
                    "path": fc.path,
                    "action": fc.action,
                    "post_sha256": fc.post_sha256,
                }
                for fc in (ledger.changed_files() if ledger is not None else [])
            ]
            last_cmd_dict: dict[str, Any] | None = None
            if ledger is not None and ledger._commands:
                last_cmd = ledger._commands[-1]
                err_ex, _ = _truncate_utf8(last_cmd.stderr_excerpt, 240)
                out_ex, _ = _truncate_utf8(last_cmd.stdout_excerpt, 160)
                last_cmd_dict = {
                    "command": last_cmd.command,
                    "exit_code": last_cmd.exit_code,
                    "timed_out": last_cmd.timed_out,
                    "stderr_excerpt": err_ex,
                    "stdout_excerpt": out_ex,
                }
            note = (cap.metadata.get("handoff_note", "") if cap is not None else "") or ""
            note, _ = _truncate_utf8(note, 512)
            baton: dict[str, Any] = {
                "changed_files": changed,
                "last_command": last_cmd_dict,
                "handoff_note": note,
            }

            def _baton_bytes() -> int:
                raw = json.dumps(baton, ensure_ascii=False, separators=(",", ":"))
                return len(raw.encode("utf-8"))

            if _baton_bytes() > limit and baton["last_command"] is not None:
                lc = baton["last_command"]
                lc["stdout_excerpt"], _ = _truncate_utf8(str(lc.get("stdout_excerpt") or ""), 64)
                lc["stderr_excerpt"], _ = _truncate_utf8(str(lc.get("stderr_excerpt") or ""), 96)
            while _baton_bytes() > limit and len(baton["changed_files"]) > 1:
                baton["changed_files"].pop(0)
            if _baton_bytes() > limit and baton["handoff_note"]:
                baton["handoff_note"], _ = _truncate_utf8(str(baton["handoff_note"]), 160)

            account_id = None
            project_id = "default"
            if cap is not None:
                cap.metadata["handoff_baton"] = json.dumps(
                    baton, ensure_ascii=True, separators=(",", ":")
                )
                cap.status = "handoff_pending"
                cap.updated_at = utc_now_iso()
                account_id = cap.account_id
                project_id = cap.project_id
                self._persist_task(cap)
            for rec in self._missions.values():
                if rec.task_id == task_id and rec.status in IN_FLIGHT_TASK_STATUSES:
                    rec.status = "handoff_pending"
                    rec.updated_at = utc_now_iso()
                    self._persist_mission(rec)
            self.unbind_task_sessions(task_id)

        self._emit_state_event(
            "task/handoff",
            {
                "task_id": task_id,
                "project_id": project_id,
                "account_id": account_id,
                "changed_files_count": len(baton["changed_files"]),
            },
        )
        return baton

    def claim_pending_task(
        self,
        *,
        task_id: str | None = None,
        worker_slot: str | None = None,
        claim: bool = True,
        mcp_session_id: str | None = None,
        checkpoint_note: str | None = None,
    ) -> TaskCapsule | None:
        """Strictly gated task claim: blocks terminal/foreign-running tasks and binds Mcp-Session-Id."""
        sid = (mcp_session_id or "").strip() or None
        transitioned = False
        with self._lock:
            target: TaskCapsule | None = None
            if task_id is not None and str(task_id).strip():
                cand = self._tasks.get(str(task_id).strip())
                if cand is None or cand.status in TERMINAL_OR_BLOCKED_STATUSES:
                    return None
                if cand.status == "running":
                    if not claim:
                        target = cand
                    elif sid and self._session_task_map.get(sid) == cand.task_id:
                        # Idempotent re-read from the EXACT same MCP session
                        target = cand
                    else:
                        return None
                elif cand.status in CLAIMABLE_TASK_STATUSES:
                    target = cand
                else:
                    return None
            else:
                # 1. Idempotent re-read if this session already claimed an active task
                if sid and sid in self._session_task_map:
                    bound_tid = self._session_task_map[sid]
                    bound_cap = self._tasks.get(bound_tid)
                    if bound_cap is not None and bound_cap.status in IN_FLIGHT_TASK_STATUSES:
                        target = bound_cap
                # 2. Prefer dispatched/handoff_pending, then pending, matching worker_slot
                if target is None and worker_slot:
                    for desired in (("dispatched", "handoff_pending"), ("pending",)):
                        for cap in self._tasks.values():
                            if cap.status in desired and cap.account_id == worker_slot:
                                target = cap
                                break
                        if target is not None:
                            break
                if target is None:
                    for desired in (("dispatched", "handoff_pending"), ("pending",)):
                        for cap in self._tasks.values():
                            if cap.status in desired and (
                                not worker_slot or cap.account_id in (None, worker_slot)
                            ):
                                target = cap
                                break
                        if target is not None:
                            break

            if target is None:
                return None

            if checkpoint_note and str(checkpoint_note).strip():
                clean_note, _ = _truncate_utf8(
                    redact_secrets(str(checkpoint_note).strip()), 800
                )
                target.metadata["handoff_note"] = clean_note
                target.updated_at = utc_now_iso()
                self._persist_task(target)

            if claim:
                if target.status in CLAIMABLE_TASK_STATUSES:
                    target.status = "running"
                    target.updated_at = utc_now_iso()
                    if worker_slot and not target.account_id:
                        target.account_id = worker_slot
                    self._persist_task(target)
                    for rec in self._missions.values():
                        if rec.task_id == target.task_id and rec.status in (
                            "queued",
                            "dispatched",
                            "handoff_pending",
                        ):
                            rec.status = "running"
                            rec.updated_at = utc_now_iso()
                            rec.checkpoints.append({"turn": rec.turn, "action": "claimed"})
                            self._persist_mission(rec)
                    transitioned = True
                if sid:
                    self.bind_session_task(sid, target.task_id)

        if transitioned:
            self._emit_state_event(
                "task/claimed",
                {
                    "task_id": target.task_id,
                    "project_id": target.project_id,
                    "account_id": target.account_id,
                    "mcp_session_id": (sid or "")[:12] or None,
                    "title": target.title,
                },
            )
        return target

    def complete_task(
        self,
        task_id: str,
        *,
        status: Literal["completed", "failed", "needs_human", "paused"] = "completed",
        summary: str = "",
    ) -> GroundTruthReceipt:
        account_id: str | None = None
        project_id = "default"
        title = ""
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
                account_id = capsule.account_id
                project_id = capsule.project_id
                title = capsule.title
                self._persist_task(capsule)
            for rec in self._missions.values():
                if rec.task_id == task_id:
                    rec.status = status
                    rec.updated_at = utc_now_iso()
                    self._persist_mission(rec)
            if status in ("completed", "failed"):
                self.unbind_task_sessions(task_id)
        self.prune_history()
        self._notify_waiters()
        ev_name = "task/completed" if status == "completed" else "task/failed"
        self._emit_state_event(
            ev_name,
            {
                "task_id": task_id,
                "project_id": project_id,
                "account_id": account_id,
                "status": status,
                "title": title,
                "summary": redact_secrets(summary)[:240],
                "files_changed": len(receipt.files_changed),
            },
        )
        return receipt

    def get_receipt(self, task_id: str) -> GroundTruthReceipt | None:
        with self._lock:
            return self._receipts.get(task_id)

    def _notify_waiters(self) -> None:
        """Wake event-driven waiters across threads via loop.call_soon_threadsafe."""
        with self._waiters_lock:
            snapshot = list(self._waiters)
        dead: list[tuple[asyncio.AbstractEventLoop, asyncio.Event]] = []
        for loop, ev in snapshot:
            try:
                loop.call_soon_threadsafe(ev.set)
            except RuntimeError:
                dead.append((loop, ev))
        if dead:
            with self._waiters_lock:
                self._waiters = [item for item in self._waiters if item not in dead]

    def _summarize_wait_ids(self, ids: list[str]) -> dict[str, Any]:
        items: list[dict[str, Any]] = []
        for raw_id in ids:
            sid = str(raw_id)
            m = self.get_mission(sid)
            tid = m.task_id if m is not None else sid
            cap = self.get_task(tid)
            if m is None and cap is not None:
                m = next((mm for mm in self.list_missions() if mm.task_id == tid), None)
            if m is None and cap is None:
                items.append(
                    {
                        "task_id": sid,
                        "mission_id": None,
                        "status": "not_found",
                        "turn": 0,
                        "receipt": None,
                    }
                )
                continue
            status = cap.status if cap is not None else (m.status if m else "not_found")
            if m is not None and m.status in (
                "completed",
                "failed",
                "cancelled",
                "needs_human",
                "paused",
            ):
                status = m.status
            rcpt = self.get_receipt(tid)
            items.append(
                {
                    "task_id": tid,
                    "mission_id": m.mission_id if m is not None else None,
                    "status": status,
                    "turn": m.turn if m is not None else 0,
                    "receipt": rcpt.model_dump() if rcpt is not None else None,
                }
            )
        done_states = {"completed", "failed", "cancelled", "needs_human", "paused"}
        all_done = bool(items) and all(it["status"] in done_states for it in items)
        resolved = all(it["status"] in done_states or it["status"] == "not_found" for it in items)
        return {"all_done": all_done, "resolved": resolved, "tasks": items}

    async def wait_for_tasks(
        self, task_ids: list[str], *, timeout_s: float = 120.0
    ) -> dict[str, Any]:
        """Event-driven wait (zero polling) until all target tasks resolve or deadline expires."""
        ids = [str(x) for x in (task_ids or [])]
        if not ids:
            return {"all_done": True, "tasks": [], "timed_out": False}
        loop = asyncio.get_running_loop()
        ev = asyncio.Event()
        entry = (loop, ev)
        with self._waiters_lock:
            self._waiters.append(entry)
        deadline = loop.time() + max(0.0, float(timeout_s))
        try:
            while True:
                ev.clear()
                summary = self._summarize_wait_ids(ids)
                if summary["resolved"]:
                    return {
                        "all_done": summary["all_done"],
                        "tasks": summary["tasks"],
                        "timed_out": False,
                    }
                rem = deadline - loop.time()
                if rem <= 0:
                    return {
                        "all_done": summary["all_done"],
                        "tasks": summary["tasks"],
                        "timed_out": True,
                    }
                try:
                    await asyncio.wait_for(ev.wait(), timeout=rem)
                except (asyncio.TimeoutError, TimeoutError):
                    final_summary = self._summarize_wait_ids(ids)
                    return {
                        "all_done": final_summary["all_done"],
                        "tasks": final_summary["tasks"],
                        "timed_out": not final_summary["resolved"],
                    }
        finally:
            with self._waiters_lock:
                if entry in self._waiters:
                    self._waiters.remove(entry)

    def recent_completed_for_project(
        self, project_id: str, *, limit: int = 3
    ) -> list[dict[str, Any]]:
        """Return compact summaries of recent completed tasks in the same project."""
        lim = max(0, int(limit))
        if lim == 0:
            return []
        rows: list[tuple[str, int, dict[str, Any]]] = []
        with self._lock:
            for idx, (tid, cap) in enumerate(self._tasks.items()):
                if cap.project_id != project_id or cap.status != "completed":
                    continue
                rcpt = self._receipts.get(tid)
                files = [str(f.path) for f in (rcpt.files_changed if rcpt else [])][:8]
                summary = (rcpt.summary if rcpt else "") or ""
                rows.append(
                    (
                        cap.updated_at or "",
                        idx,
                        {
                            "task_id": tid,
                            "title": cap.title or "",
                            "summary": summary[:300],
                            "files_changed": files,
                        },
                    )
                )
        rows.sort(key=lambda r: (r[0], r[1]), reverse=True)
        return [item for _, _, item in rows[:lim]]

    def prune_history(self, max_terminal: int = 100) -> int:
        """Bound terminal history in memory and runs/*.json to newest max_terminal entries."""
        with self._lock:
            limit = max(0, int(max_terminal))
            terminal = [
                m
                for m in self._missions.values()
                if m.status in ("completed", "failed", "cancelled")
            ]
            if len(terminal) <= limit:
                return 0
            ordered = sorted(
                enumerate(terminal), key=lambda pair: (pair[1].updated_at or "", pair[0])
            )
            remove_count = len(terminal) - limit
            to_remove = [m for _, m in ordered[:remove_count]]
            tids = {m.task_id for m in to_remove}
            for m in to_remove:
                self._missions.pop(m.mission_id, None)
                if self.runs_dir is not None:
                    with contextlib.suppress(OSError):
                        (self.runs_dir / f"{m.mission_id}.json").unlink(missing_ok=True)
            for tid in tids:
                self.unbind_task_sessions(tid)
                self._tasks.pop(tid, None)
                self._ledgers.pop(tid, None)
                self._receipts.pop(tid, None)
                self._last_tool_call_at.pop(tid, None)
                if self.runs_dir is not None:
                    with contextlib.suppress(OSError):
                        (self.runs_dir / f"task_{tid}.json").unlink(missing_ok=True)
            return len(to_remove)

    def cancel_task(self, task_id: str, *, reason: str = "") -> dict[str, Any]:
        """Cancel a running/pending worker task and linked missions to stop supervision."""
        result: dict[str, Any] = {}
        account_id: str | None = None
        project_id = "default"
        real_task_id = task_id
        with self._lock:
            cap = self._tasks.get(task_id)
            missions = [
                m
                for m in self._missions.values()
                if m.task_id == task_id or m.mission_id == task_id
            ]
            if cap is None and not missions:
                result = {"ok": False, "found": False, "task_id": task_id}
            else:
                real_task_id = cap.task_id if cap is not None else missions[0].task_id
                if cap is None:
                    cap = self._tasks.get(real_task_id)
                now = utc_now_iso()
                if cap is not None:
                    account_id = cap.account_id
                    project_id = cap.project_id
                    cap.status = "cancelled"
                    if reason:
                        cap.metadata["cancel_reason"] = reason[:200]
                    cap.updated_at = now
                    self._persist_task(cap)
                for rec in self._missions.values():
                    if rec.task_id == real_task_id and rec.status not in (
                        "completed",
                        "failed",
                        "cancelled",
                    ):
                        rec.status = "cancelled"
                        rec.updated_at = now
                        rec.checkpoints.append(
                            {"turn": rec.turn, "action": "cancelled_by_host", "note": reason[:120]}
                        )
                        self._persist_mission(rec)
                self._receipts.pop(real_task_id, None)
                self.unbind_task_sessions(real_task_id)
                result = {
                    "ok": True,
                    "found": True,
                    "task_id": real_task_id,
                    "status": "cancelled",
                }
        if result.get("ok"):
            self.prune_history()
            self._notify_waiters()
            self._emit_state_event(
                "task/failed",
                {
                    "task_id": real_task_id,
                    "project_id": project_id,
                    "account_id": account_id,
                    "status": "cancelled",
                    "summary": redact_secrets(reason)[:200],
                },
            )
        return result

    def create_mission(
        self,
        *,
        instructions: str,
        backend_id: str,
        project_id: str = "default",
        title: str = "",
        context_files: list[str] | None = None,
        task_weight: Literal["fast", "deep"] = "deep",
        execution_mode: ExecutionMode = "chat",
        expected_duration_s: float | None = None,
        max_turns: int = 12,
        acceptance_command: str | None = None,
        scope_paths: list[str] | None = None,
    ) -> MissionRecord:
        mode: ExecutionMode = "task" if str(execution_mode or "chat").lower() == "task" else "chat"
        exp_dur: float | None = None
        if expected_duration_s is not None:
            exp_dur = max(60.0, min(1800.0, float(expected_duration_s)))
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
                acceptance_command=acceptance_command,
                scope_paths=list(scope_paths or []),
                task_weight=task_weight,
                execution_mode=mode,
                expected_duration_s=exp_dur,
                status="pending",
                metadata={"mission_id": mission_id},
            )
            rec = MissionRecord(
                mission_id=mission_id,
                task_id=task_id,
                project_id=project_id,
                backend_id=backend_id,
                title=title or instructions[:48],
                instructions=instructions,
                status="queued",
                max_turns=max_turns,
                execution_mode=mode,
                expected_duration_s=exp_dur,
                context_files=list(context_files or []),
                acceptance_command=acceptance_command,
                scope_paths=list(scope_paths or []),
            )
            self._missions[mission_id] = rec
            self._persist_mission(rec)
        self.enqueue_task(capsule)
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
        """Count in-flight tasks ('dispatched', 'handoff_pending', 'running') per account."""
        with self._lock:
            counts: dict[str, int] = {}
            for c in self._tasks.values():
                if c.status in IN_FLIGHT_TASK_STATUSES and c.account_id:
                    counts[c.account_id] = counts.get(c.account_id, 0) + 1
            return counts

    def active_projects_by_account(self) -> dict[str, set[str]]:
        """Map account_id -> set of project_ids currently in-flight on that account."""
        with self._lock:
            out: dict[str, set[str]] = {}
            for c in self._tasks.values():
                if c.status in IN_FLIGHT_TASK_STATUSES and c.account_id:
                    out.setdefault(c.account_id, set()).add(c.project_id)
            return out

    def running_tasks(self) -> list[TaskCapsule]:
        """Return all in-flight tasks ('dispatched', 'handoff_pending', 'running')."""
        with self._lock:
            return [c for c in self._tasks.values() if c.status in IN_FLIGHT_TASK_STATUSES]

    def running_project_count(self, account_id: str) -> int:
        with self._lock:
            return len(
                {
                    c.project_id
                    for c in self._tasks.values()
                    if c.account_id == account_id and c.status in IN_FLIGHT_TASK_STATUSES
                }
            )

    def pause_running_for_account(self, account_id: str, notice: str) -> list[str]:
        """Mark this account's in-flight tasks/missions paused for user handoff (in memory)."""
        paused: list[str] = []
        with self._lock:
            for cap in self._tasks.values():
                if cap.account_id != account_id or cap.status not in IN_FLIGHT_TASK_STATUSES:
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
        if paused:
            self._notify_waiters()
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
        self._last_tool_call_at: dict[str, float] = self.task_store._last_tool_call_at
        self.on_tool_activity: Callable[..., None] | None = None

    def last_tool_call_at(self, task_id: str) -> float | None:
        """Return monotonic timestamp of the most recent tool call for task_id (if any)."""
        return self._last_tool_call_at.get(str(task_id))

    def _emit_tool_activity(
        self,
        account_id: str | None,
        project_id: str,
        task_id: str | None,
        task_completed: bool,
    ) -> None:
        cb = self.on_tool_activity
        if cb is None:
            return
        with contextlib.suppress(Exception):
            try:
                cb(account_id, project_id, task_id, task_completed)
            except TypeError:
                cb(account_id, project_id, task_completed)

    def _resolve_task_id(
        self,
        task_id: Any,
        worker_slot: str | None = None,
        mcp_session_id: str | None = None,
    ) -> str | None:
        """Resolve omitted task_id via Mcp-Session-Id affinity first, then unambiguous slot/sole task."""
        if task_id is not None and str(task_id).strip():
            return str(task_id).strip()
        bound = self.task_store.resolve_task_by_session(mcp_session_id)
        if bound:
            return bound
        running = [c for c in self.task_store.running_tasks() if c.status == "running"]
        if worker_slot:
            matched = [c for c in running if c.account_id == worker_slot]
            return matched[0].task_id if len(matched) == 1 else None
        if len(running) == 1:
            return running[0].task_id
        return None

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
        return "".join(f"{start_line + i}|{line}" for i, line in enumerate(parts))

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
        raw = {
            "path": r.path,
            "sha256": r.sha256,
            "total_bytes": r.total_bytes,
            "total_lines": r.total_lines,
            "start_line": r.start_line,
            "end_line": actual_end,
            "next_start_line": next_start,
            "truncated": r.truncated,
            "show_line_numbers": r.show_line_numbers,
            "continuation": continuation,
            "content": r.content,
        }
        return {k: v for k, v in raw.items() if v is not None and v != []}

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

    async def _exec_list_tree_op(
        self, be: ExecutionBackend, args: dict[str, Any]
    ) -> dict[str, Any]:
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

    async def _exec_search_code_op(
        self, be: ExecutionBackend, args: dict[str, Any]
    ) -> dict[str, Any]:
        query = str(args.get("query") or "")
        if not query:
            raise ValueError("search_code requires a non-empty 'query' string.")
        kw: dict[str, Any] = {
            "regex": bool(args.get("regex", False)),
            "case_sensitive": bool(args.get("case_sensitive", False)),
            "max_matches": int(args.get("max_matches", 50)),
            "glob": args.get("glob"),
        }
        if isinstance(be, LocalBackend):
            kw["context_lines"] = int(args.get("context_lines", 0))
            kw["include_hidden"] = bool(args.get("include_hidden", False))
        sr = await be.search_text(query, args.get("path", "."), **kw)
        matches_out = []
        for m in sr.matches:
            row: dict[str, Any] = {"path": m.path, "line": m.line, "text": m.text}
            if m.context_before:
                row["context_before"] = m.context_before
            if m.context_after:
                row["context_after"] = m.context_after
            matches_out.append(row)
        return {
            "query": sr.query,
            "matches": matches_out,
            "truncated": sr.truncated,
            "scanned_files": sr.scanned_files,
        }

    async def _exec_git_status_diff_op(
        self, be: ExecutionBackend, args: dict[str, Any], *, diff_cap: int = 4096
    ) -> dict[str, Any]:
        cwd = args.get("cwd")
        st = await be.exec_command("git status --short --branch", cwd=cwd, timeout_s=20.0)
        payload: dict[str, Any] = {
            "exit_code": st.exit_code,
            "status": self.compactor.compact(st.stdout, max_bytes=min(3072, diff_cap)).text,
            "stderr": st.stderr,
        }
        if args.get("include_diff", True):
            cmd = "git diff --stat" if args.get("stat_only", False) else "git diff"
            df = await be.exec_command(cmd, cwd=cwd, timeout_s=20.0)
            payload["diff"] = self.compactor.compact(df.stdout, max_bytes=max(256, diff_cap)).text
        return payload

    async def _batch_workspace_ops(self, args: dict[str, Any]) -> dict[str, Any]:
        """Execute up to 12 read-only workspace sub-operations under a shared byte budget."""
        ops = args.get("ops")
        if not isinstance(ops, list) or not ops:
            raise ValueError("batch_workspace_ops requires a non-empty 'ops' list.")
        if len(ops) > 12:
            raise ValueError("batch_workspace_ops accepts at most 12 sub-operations per call.")
        allowed_ops = {"list_tree", "search_code", "read_file", "git_status_diff"}
        for item in ops:
            if not isinstance(item, dict) or str(item.get("op") or "") not in allowed_ops:
                raise ValueError(
                    f"Unsupported batch_workspace_ops sub-operation; allowed: {sorted(allowed_ops)}."
                )

        default_bid = args.get("backend_id")
        remaining = max(256, min(32768, int(args.get("max_bytes", 16384))))
        results: list[dict[str, Any]] = []
        any_truncated = False

        for idx, item in enumerate(ops):
            op_kind = str(item["op"])
            if remaining <= 0:
                results.append(
                    {
                        "index": idx,
                        "op": op_kind,
                        "skipped": True,
                        "reason": "shared byte budget exhausted",
                    }
                )
                any_truncated = True
                continue
            pending = max(1, len(ops) - idx)
            per_budget = min(remaining, max(1024, remaining // pending))
            if item.get("max_bytes") is not None:
                per_budget = min(remaining, max(256, int(item["max_bytes"])))
            try:
                _, be = self._get_backend(item.get("backend_id") or default_bid)
                if op_kind == "list_tree":
                    sub = dict(item)
                    if "max_entries" not in sub:
                        sub["max_entries"] = max(20, min(200, per_budget // 48))
                    data = await self._exec_list_tree_op(be, sub)
                elif op_kind == "search_code":
                    sub = dict(item)
                    if "max_matches" not in sub:
                        sub["max_matches"] = max(10, min(50, per_budget // 120))
                    data = await self._exec_search_code_op(be, sub)
                elif op_kind == "read_file":
                    path = str(item.get("path") or "").strip()
                    if not path:
                        raise ValueError("read_file sub-operation requires 'path'.")
                    mode = str(item.get("mode") or "text").lower()
                    if mode == "outline":
                        data = await self._read_outline(
                            be, path, int(item.get("max_symbols") or 120)
                        )
                    else:
                        sub = dict(item)
                        sub["max_bytes"] = max(256, per_budget)
                        data = await self._read_text_file(be, path, sub)
                else:
                    data = await self._exec_git_status_diff_op(
                        be, item, diff_cap=max(512, per_budget)
                    )
                row: dict[str, Any] = {"index": idx, "op": op_kind, "ok": True, "result": data}
                if data.get("truncated"):
                    any_truncated = True
            except Exception as exc:  # noqa: BLE001 - single sub-op error must not abort batch
                row = {
                    "index": idx,
                    "op": op_kind,
                    "ok": False,
                    "error": redact_secrets(str(exc)),
                }

            encoded = json.dumps(row, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
            if len(encoded) > remaining:
                any_truncated = True
                compacted = self.compactor.compact(
                    encoded.decode("utf-8"), max_bytes=max(256, remaining)
                )
                row = {
                    "index": idx,
                    "op": op_kind,
                    "ok": row.get("ok", True),
                    "truncated": True,
                    "compacted": compacted.text,
                }
                used = len(compacted.text.encode("utf-8"))
            else:
                used = len(encoded)
            remaining = max(0, remaining - used)
            results.append(row)

        return {
            "results": results,
            "count": len(results),
            "bytes_remaining": remaining,
            "truncated": any_truncated,
        }

    async def call_tool(
        self,
        name: str,
        arguments: dict[str, Any] | None = None,
        *,
        worker_slot: str | None = None,
        mcp_session_id: str | None = None,
    ) -> dict[str, Any]:
        args = dict(arguments or {})
        resolved_tid = self._resolve_task_id(args.get("task_id"), worker_slot, mcp_session_id)
        if resolved_tid:
            self._last_tool_call_at[resolved_tid] = time.monotonic()
            if name != "get_pending_task":
                cap_act = self.task_store.get_task(resolved_tid)
                if cap_act is not None:
                    self._emit_tool_activity(
                        cap_act.account_id, cap_act.project_id, cap_act.task_id, False
                    )
        if (
            name in ("apply_changeset", "exec_command", "save_task_checkpoint")
            and not args.get("task_id")
            and resolved_tid
        ):
            args["task_id"] = resolved_tid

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
                ".png",
                ".jpg",
                ".jpeg",
                ".gif",
                ".webp",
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
            return await self._exec_list_tree_op(be, args)
        if name == "search_code":
            _, be = self._get_backend(args.get("backend_id"))
            return await self._exec_search_code_op(be, args)
        if name == "git_status_diff":
            _, be = self._get_backend(args.get("backend_id"))
            return await self._exec_git_status_diff_op(be, args)
        if name == "batch_workspace_ops":
            return await self._batch_workspace_ops(args)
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
                mcp_session_id=mcp_session_id,
                checkpoint_note=args.get("checkpoint_note"),
            )
            if cap is None:
                return {"has_task": False}
            self._last_tool_call_at[cap.task_id] = time.monotonic()
            return {"has_task": True, "task": await self._hydrate_pending_task(cap)}
        if name == "save_task_checkpoint":
            tid_cp = str(args.get("task_id") or "").strip()
            if not tid_cp:
                raise ValueError(
                    "save_task_checkpoint requires an active session or explicit 'task_id'."
                )
            next_steps = str(args.get("next_steps") or "").strip()
            if not next_steps:
                raise ValueError("save_task_checkpoint requires non-empty 'next_steps'.")
            saved = self.task_store.save_checkpoint_note(tid_cp, next_steps)
            if saved is None:
                raise KeyError(f"Unknown task_id: {tid_cp!r}")
            return {
                "ok": True,
                "task_id": tid_cp,
                "handoff_note": saved.metadata.get("handoff_note", ""),
            }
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
            tid = str(args["task_id"])
            req_status = args.get("status", "completed")
            summary_txt = str(args.get("summary", ""))
            cap = self.task_store.get_task(tid)
            if (
                req_status == "paused"
                and cap is not None
                and cap.metadata.get("paused_by_user") != "1"
                and any(m.task_id == tid for m in self.task_store.list_missions())
            ):
                # Voluntary worker pause before per-turn budget exhaustion -> schedule fresh-tab relay
                self.task_store.save_checkpoint_note(tid, summary_txt or "paused for fresh-tab relay")
                with self.task_store._lock:
                    cap.metadata["handoff_requested"] = "1"
                    self.task_store._persist_task(cap)
                self.task_store._emit_state_event(
                    "task/handoff_requested",
                    {
                        "task_id": tid,
                        "project_id": cap.project_id,
                        "account_id": cap.account_id,
                    },
                )
                return {
                    "task_id": tid,
                    "status": "handoff_scheduled",
                    "handoff_note": cap.metadata.get("handoff_note", ""),
                    "message": "Checkpoint saved; supervisor will continue in a fresh Temporary Chat tab.",
                }
            if req_status == "completed" and cap is not None and cap.acceptance_command:
                _, be_acc = self._get_backend(cap.backend_id)
                vres = await be_acc.exec_command(cap.acceptance_command, timeout_s=180.0)
                self.task_store.get_or_create_ledger(tid).record_command(
                    vres.command,
                    exit_code=vres.exit_code,
                    duration_ms=vres.duration_ms,
                    timed_out=vres.timed_out,
                    stdout=vres.stdout,
                    stderr=vres.stderr,
                )
                if vres.exit_code != 0:
                    return {
                        "task_id": tid,
                        "status": "verification_failed",
                        "accepted": False,
                        "acceptance_command": cap.acceptance_command,
                        "exit_code": vres.exit_code,
                        "stdout": vres.stdout,
                        "stderr": vres.stderr,
                        "message": (
                            "Acceptance gate failed (exit_code != 0). "
                            "Fix the errors above and call report_task_done again."
                        ),
                    }
            receipt = self.task_store.complete_task(
                tid,
                status=req_status,
                summary=summary_txt,
            )
            if receipt.status == "completed":
                cap_done = self.task_store.get_task(tid) or cap
                if cap_done is not None:
                    self._emit_tool_activity(
                        cap_done.account_id, cap_done.project_id, cap_done.task_id, True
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
            exp_arg = args.get("expected_duration_s")
            rec = self.task_store.create_mission(
                instructions=str(args["instructions"]),
                backend_id=bid,
                project_id=str(args.get("project_id", "default")),
                title=str(args.get("title", "")),
                context_files=list(args.get("context_files") or []),
                task_weight=args.get("task_weight", "deep"),
                execution_mode=args.get("execution_mode", "chat"),
                expected_duration_s=float(exp_arg) if exp_arg is not None else None,
                max_turns=int(args.get("max_turns", 12)),
                acceptance_command=args.get("acceptance_command"),
                scope_paths=list(args.get("scope_paths") or []),
            )
            return {
                "mission_id": rec.mission_id,
                "task_id": rec.task_id,
                "status": rec.status,
                "backend_id": rec.backend_id,
                "execution_mode": rec.execution_mode,
                "expected_duration_s": rec.expected_duration_s,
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

    async def _try_read_outline(
        self, be: ExecutionBackend, path: str, max_symbols: int
    ) -> dict[str, Any] | None:
        try:
            return await self._read_outline(be, path, max_symbols)
        except Exception:  # noqa: BLE001 - unreadable context file must not block claim
            return None

    async def _hydrate_pending_task(self, cap: TaskCapsule) -> dict[str, Any]:
        """Attach workspace roots, outlines, small-file snippets, baton progress, and hints (<=6 KB)."""
        data = cap.model_dump()
        # Strip internal serialized baton blob from raw metadata to avoid duplicate bytes
        meta = dict(data.get("metadata") or {})
        raw_baton = meta.pop("handoff_baton", None)
        data["metadata"] = meta

        be: ExecutionBackend | None = None
        bid = cap.backend_id
        try:
            bid, be = self._get_backend(cap.backend_id)
        except KeyError:
            try:
                bid, be = self._get_backend(None)
            except KeyError:
                be = None

        workspace_roots: list[dict[str, Any]] = []
        if be is not None:
            if isinstance(be, LocalBackend):
                workspace_roots = [
                    {"root_id": rcfg.root_id, "path": str(canon)}
                    for rcfg, canon in be.router.roots
                ]
            else:
                remote_root = getattr(be, "remote_root", None) or getattr(be, "root_path", "")
                workspace_roots = [{"root_id": bid, "path": str(remote_root)}]

        context_outlines: list[dict[str, Any]] = []
        if be is not None:
            for rel in list(cap.context_files or [])[:20]:
                outline = await self._try_read_outline(be, str(rel), 60)
                if outline is None:
                    continue
                syms = [
                    {"name": s.get("name"), "line": s.get("line")}
                    for s in (outline.get("symbols") or [])[:60]
                ]
                context_outlines.append({"path": str(rel), "symbols": syms})

        progress_so_far: list[dict[str, Any]] = []
        last_cmd_summary: dict[str, Any] | None = None
        ledger = self.task_store.get_existing_ledger(cap.task_id)
        if ledger is not None:
            progress_so_far = [
                {
                    "path": fc.path,
                    "action": fc.action,
                    "post_sha256": fc.post_sha256,
                }
                for fc in ledger.changed_files()
            ]
            if ledger._commands:
                lc = ledger._commands[-1]
                last_cmd_summary = {
                    "command": lc.command,
                    "exit_code": lc.exit_code,
                    "timed_out": lc.timed_out,
                    "stderr_excerpt": lc.stderr_excerpt[:240],
                    "stdout_excerpt": lc.stdout_excerpt[:160],
                }

        handoff_baton: dict[str, Any] | None = None
        if raw_baton:
            with contextlib.suppress(json.JSONDecodeError):
                parsed_baton = json.loads(raw_baton)
                if isinstance(parsed_baton, dict):
                    handoff_baton = parsed_baton
        if handoff_baton is None and (
            progress_so_far or last_cmd_summary or meta.get("handoff_note")
        ):
            handoff_baton = {
                "changed_files": progress_so_far,
                "last_command": last_cmd_summary,
                "handoff_note": meta.get("handoff_note", ""),
            }

        # Never touch instructions here: the 6144-byte budget only caps hydrated extras.
        data["workspace_roots"] = workspace_roots
        data["context_outlines"] = context_outlines
        data["context_snippets"] = []
        data["progress_so_far"] = progress_so_far
        if handoff_baton is not None:
            data["handoff_baton"] = handoff_baton
        data["recent_project_digest"] = self.task_store.recent_completed_for_project(
            cap.project_id, limit=3
        )
        data["execution_hint"] = WORKER_EXECUTION_HINT
        data["completion_gate"] = "运行验证命令确认 exit_code=0 后再调用 report_task_done"

        budget = 6144

        def _extras_size() -> int:
            extras: dict[str, Any] = {
                "workspace_roots": data["workspace_roots"],
                "context_outlines": data["context_outlines"],
                "context_snippets": data["context_snippets"],
                "progress_so_far": data["progress_so_far"],
                "recent_project_digest": data["recent_project_digest"],
                "execution_hint": data["execution_hint"],
                "completion_gate": data["completion_gate"],
            }
            if "handoff_baton" in data:
                extras["handoff_baton"] = data["handoff_baton"]
            blob = json.dumps(extras, ensure_ascii=False, separators=(",", ":"))
            return len(blob.encode("utf-8"))

        # Pre-hydrate first-screen snippets of small context_files when byte budget has headroom
        if be is not None and cap.context_files:
            base_overhead = min(
                1400,
                len(json.dumps(cap.instructions, ensure_ascii=False).encode("utf-8")) + 600,
            )
            snippet_ceiling = max(0, budget - base_overhead)
            for rel in list(cap.context_files)[:6]:
                avail = snippet_ceiling - _extras_size()
                if avail < 384:
                    break
                piece: dict[str, Any] | None = None
                with contextlib.suppress(Exception):
                    piece = await self._read_text_file(
                        be,
                        str(rel),
                        {
                            "start_line": 1,
                            "end_line": 45,
                            "max_bytes": min(1536, avail),
                            "show_line_numbers": True,
                        },
                    )
                if not piece:
                    continue
                total_b = int(piece.get("total_bytes") or 0)
                if total_b > 12288:
                    continue
                entry = {
                    "path": str(rel),
                    "sha256": piece.get("sha256"),
                    "total_lines": piece.get("total_lines"),
                    "truncated": bool(piece.get("truncated")),
                    "content": piece.get("content", ""),
                }
                data["context_snippets"].append(entry)
                if _extras_size() > snippet_ceiling or _extras_size() > budget:
                    data["context_snippets"].pop()
                    break

        while data["context_snippets"] and _extras_size() > budget:
            data["context_snippets"].pop()
        while data["context_outlines"] and _extras_size() > budget:
            target = max(
                data["context_outlines"], key=lambda item: len(item.get("symbols") or [])
            )
            syms = target.get("symbols") or []
            if len(syms) > 8:
                target["symbols"] = syms[: max(8, len(syms) // 2)]
            else:
                data["context_outlines"].remove(target)
        while data["recent_project_digest"] and _extras_size() > budget:
            data["recent_project_digest"].pop()
        while data["progress_so_far"] and _extras_size() > budget:
            data["progress_so_far"].pop(0)
        while len(data["workspace_roots"]) > 1 and _extras_size() > budget:
            data["workspace_roots"].pop()
        return data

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
                results.append(
                    {
                        "path": item["path"],
                        "skipped": True,
                        "reason": "shared byte budget exhausted",
                    }
                )
                any_truncated = True
                continue
            pending = max(1, len(files[:20]) - idx)
            per_budget = min(remaining, max(8192, remaining // pending))
            if str(item.get("mode") or "text").lower() == "outline":
                try:
                    piece = await self._read_outline(
                        be, str(item["path"]), int(item.get("max_symbols") or 200)
                    )
                except Exception as exc:  # noqa: BLE001 - keep batch going on single-file error
                    piece = {"path": str(item["path"]), "error": str(exc)}
                used = len(
                    json.dumps(piece, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
                )
                remaining = max(0, remaining - used)
                results.append(piece)
                continue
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

    def _canon_compare_path(self, backend: ExecutionBackend, p: str) -> str:
        s = str(p).strip()
        if isinstance(backend, LocalBackend):
            with contextlib.suppress(Exception):
                _, _, canon = backend.router.resolve(s)
                return os.path.normcase(os.path.normpath(str(canon)))
        return os.path.normcase(os.path.normpath(os.path.abspath(s)))

    def _path_in_scopes(
        self, canon_target: str, scopes: list[str], backend: ExecutionBackend
    ) -> bool:
        for sp in scopes:
            s_norm = self._canon_compare_path(backend, sp).rstrip("\\/")
            if canon_target == s_norm or canon_target.startswith(s_norm + os.sep):
                return True
        return False

    def _check_write_scope_and_locks(
        self,
        task_id: str | None,
        backend: ExecutionBackend,
        target_paths: list[str],
    ) -> None:
        """Enforce task scope_paths allowlist and mutual exclusion across in-flight tasks."""
        task = self.task_store.get_task(task_id) if task_id else None
        if task is None and task_id:
            rec = self.task_store.get_mission(task_id)
            if rec is not None:
                task = self.task_store.get_task(rec.task_id)
        if task is not None and task.scope_paths:
            for p in target_paths:
                canon_t = self._canon_compare_path(backend, p)
                if not self._path_in_scopes(canon_t, list(task.scope_paths), backend):
                    raise PermissionError(
                        f"Path {p!r} is outside assigned task scope_paths={task.scope_paths}"
                    )

        running_others = [
            t for t in self.task_store.running_tasks() if t.task_id != task_id
        ]
        if not running_others:
            return
        canon_targets = [
            (p, self._canon_compare_path(backend, p)) for p in target_paths
        ]
        for other in running_others:
            ledger = self.task_store.get_existing_ledger(other.task_id)
            changed = (
                {
                    self._canon_compare_path(backend, fc.path)
                    for fc in ledger.changed_files()
                }
                if ledger is not None
                else set()
            )
            for raw_p, canon_t in canon_targets:
                locked_by_changes = canon_t in changed
                locked_by_scope = bool(other.scope_paths) and self._path_in_scopes(
                    canon_t, list(other.scope_paths), backend
                )
                if locked_by_changes or locked_by_scope:
                    raise ChangesetConflictError(
                        f"Path {raw_p!r} is currently locked by concurrent running task "
                        f"{other.task_id}"
                    )

    async def _apply_changeset(self, args: dict[str, Any]) -> dict[str, Any]:
        bid, be = self._get_backend(args.get("backend_id"))
        raw_ops = args.get("operations") or []
        if not raw_ops:
            raise ValueError("apply_changeset requires at least one operation.")
        ops = [ChangesetOperation.model_validate(item) for item in raw_ops]
        task_id = str(args.get("task_id") or f"cs_{uuid.uuid4().hex[:8]}")
        note = redact_secrets(str(args.get("note", "apply_changeset")))

        async with self._apply_lock:
            write_targets = [op.path for op in ops] + [
                op.destination for op in ops if op.op == "move" and op.destination
            ]
            self._check_write_scope_and_locks(task_id, be, write_targets)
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
