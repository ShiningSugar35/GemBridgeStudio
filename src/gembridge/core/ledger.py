"""Ground-Truth Ledger (<= 3 KB receipt), OutputCompactor (4-8 KB), and 64 KB ring buffer."""

from __future__ import annotations

import json
from collections import deque
from dataclasses import dataclass
from typing import Literal

from gembridge.core.models import (
    CommandRecord,
    FileChangeRecord,
    GroundTruthReceipt,
    TaskStatus,
)
from gembridge.core.security import redact_secrets

DEFAULT_RING_MAX_BYTES = 64 * 1024  # 64 KB
DEFAULT_OUTPUT_MAX_BYTES = 6144  # 6 KB (within 4-8 KB target window)
RECEIPT_MAX_BYTES = 3072  # 3 KB hard ceiling


def _truncate_utf8(text: str, max_bytes: int) -> tuple[str, bool]:
    """Truncate text cleanly on UTF-8 codepoint boundary to at most max_bytes."""
    raw = text.encode("utf-8")
    if len(raw) <= max_bytes:
        return text, False
    if max_bytes <= 0:
        return "", True
    clipped = raw[:max_bytes]
    while True:
        try:
            return clipped.decode("utf-8"), True
        except UnicodeDecodeError:
            clipped = clipped[:-1]


class BoundedRingBuffer:
    """Memory-bounded 64 KB UTF-8 text ring buffer backed by collections.deque."""

    def __init__(self, max_bytes: int = DEFAULT_RING_MAX_BYTES) -> None:
        self.max_bytes = max(256, int(max_bytes))
        self._chunks: deque[tuple[str, int]] = deque()
        self._current_bytes = 0
        self.total_bytes = 0
        self.dropped_bytes = 0

    def append(self, text: str) -> None:
        if not text:
            return
        encoded = text.encode("utf-8")
        size = len(encoded)
        self.total_bytes += size

        if size >= self.max_bytes:
            # Keep only the trailing max_bytes slice
            tail = encoded[-self.max_bytes :]
            while True:
                try:
                    decoded = tail.decode("utf-8")
                    break
                except UnicodeDecodeError:
                    tail = tail[1:]
            dropped = self._current_bytes + (size - len(tail))
            self._chunks.clear()
            tail_size = len(decoded.encode("utf-8"))
            self._chunks.append((decoded, tail_size))
            self._current_bytes = tail_size
            self.dropped_bytes += dropped
            return

        self._chunks.append((text, size))
        self._current_bytes += size
        while self._current_bytes > self.max_bytes and self._chunks:
            _, chunk_size = self._chunks.popleft()
            self._current_bytes -= chunk_size
            self.dropped_bytes += chunk_size

    def get_text(self) -> str:
        return "".join(chunk for chunk, _ in self._chunks)

    @property
    def current_bytes(self) -> int:
        return self._current_bytes

    def clear(self) -> None:
        self._chunks.clear()
        self._current_bytes = 0
        self.total_bytes = 0
        self.dropped_bytes = 0


@dataclass(frozen=True, slots=True)
class CompactedOutput:
    """Transport-safe bounded projection with optional cursor pagination."""

    text: str
    truncated: bool
    total_bytes: int
    shown_bytes: int
    omitted_bytes: int
    cursor: int = 0
    next_cursor: int | None = None


class OutputCompactor:
    """Enforce 4-8 KB transport caps on stdout/stderr/search payloads."""

    def __init__(self, max_bytes: int = DEFAULT_OUTPUT_MAX_BYTES, *, redact: bool = True) -> None:
        self.max_bytes = max(256, int(max_bytes))
        self.redact = redact

    def compact(
        self,
        text: str,
        *,
        max_bytes: int | None = None,
        tail_bias: bool = False,
    ) -> CompactedOutput:
        """Compact long output by preserving head and tail around an omission marker."""
        prepared = redact_secrets(text) if self.redact else text
        limit = max(256, int(max_bytes if max_bytes is not None else self.max_bytes))
        encoded = prepared.encode("utf-8")
        total = len(encoded)
        if total <= limit:
            return CompactedOutput(
                text=prepared,
                truncated=False,
                total_bytes=total,
                shown_bytes=total,
                omitted_bytes=0,
                cursor=0,
                next_cursor=None,
            )

        marker = "\n... [truncated {omitted} bytes] ...\n"
        reserve = len(marker.format(omitted=total).encode("utf-8"))
        budget = max(64, limit - reserve)
        head_budget = int(budget * (0.35 if tail_bias else 0.65))
        tail_budget = budget - head_budget

        head_text, _ = _truncate_utf8(prepared, head_budget)
        tail_raw = encoded[-tail_budget:] if tail_budget > 0 else b""
        while tail_raw:
            try:
                tail_text = tail_raw.decode("utf-8")
                break
            except UnicodeDecodeError:
                tail_raw = tail_raw[1:]
        else:
            tail_text = ""

        shown_raw = len(head_text.encode("utf-8")) + len(tail_text.encode("utf-8"))
        omitted = max(0, total - shown_raw)
        final_text = head_text + marker.format(omitted=omitted) + tail_text
        # Guarantee hard ceiling even with marker expansion
        final_text, _ = _truncate_utf8(final_text, limit)
        return CompactedOutput(
            text=final_text,
            truncated=True,
            total_bytes=total,
            shown_bytes=len(final_text.encode("utf-8")),
            omitted_bytes=omitted,
            cursor=0,
            next_cursor=len(head_text.encode("utf-8")),
        )

    def slice_page(
        self,
        text: str,
        *,
        cursor: int = 0,
        page_bytes: int | None = None,
    ) -> CompactedOutput:
        """Return a UTF-8 safe cursor-paginated slice of text."""
        prepared = redact_secrets(text) if self.redact else text
        encoded = prepared.encode("utf-8")
        total = len(encoded)
        limit = max(256, int(page_bytes if page_bytes is not None else self.max_bytes))
        start = max(0, min(int(cursor), total))
        end = min(total, start + limit)
        window = encoded[start:end]
        # Avoid splitting multi-byte UTF-8 sequences at start/end boundaries
        while start > 0 and window and (window[0] & 0xC0) == 0x80:
            window = window[1:]
            start += 1
        while window:
            try:
                page = window.decode("utf-8")
                break
            except UnicodeDecodeError:
                window = window[:-1]
                end -= 1
        else:
            page = ""

        next_cursor = end if end < total else None
        shown = len(page.encode("utf-8"))
        return CompactedOutput(
            text=page,
            truncated=next_cursor is not None or start > 0,
            total_bytes=total,
            shown_bytes=shown,
            omitted_bytes=max(0, total - shown),
            cursor=start,
            next_cursor=next_cursor,
        )


def _classify_change(pre_sha: str | None, post_sha: str | None) -> Literal[
    "created", "modified", "deleted", "unchanged"
]:
    if pre_sha is None and post_sha is not None:
        return "created"
    if pre_sha is not None and post_sha is None:
        return "deleted"
    if pre_sha != post_sha:
        return "modified"
    return "unchanged"


class GroundTruthLedger:
    """Tracks actual file SHA-256 deltas and command exits independently of LLM claims."""

    def __init__(
        self,
        task_id: str,
        *,
        snapshot_id: str | None = None,
        excerpt_max_bytes: int = 384,
    ) -> None:
        self.task_id = task_id
        self.snapshot_id = snapshot_id
        self.excerpt_max_bytes = max(64, int(excerpt_max_bytes))
        self._pre_hashes: dict[str, str | None] = {}
        self._post_hashes: dict[str, tuple[str | None, int | None]] = {}
        self._commands: list[CommandRecord] = []

    def record_file_change(
        self,
        path: str,
        *,
        pre_sha256: str | None,
        post_sha256: str | None,
        bytes_after: int | None = None,
    ) -> FileChangeRecord:
        """Record a file mutation, preserving the earliest pre_sha256 for this task."""
        if path not in self._pre_hashes:
            self._pre_hashes[path] = pre_sha256
        self._post_hashes[path] = (post_sha256, bytes_after)
        return FileChangeRecord(
            path=path,
            action=_classify_change(self._pre_hashes[path], post_sha256),
            pre_sha256=self._pre_hashes[path],
            post_sha256=post_sha256,
            bytes_after=bytes_after,
        )

    def record_command(
        self,
        command: str,
        *,
        exit_code: int | None,
        duration_ms: int = 0,
        timed_out: bool = False,
        stdout: str = "",
        stderr: str = "",
    ) -> CommandRecord:
        """Record a command execution with redacted, bounded excerpts."""
        clean_cmd, _ = _truncate_utf8(redact_secrets(command), 200)
        clean_out, _ = _truncate_utf8(redact_secrets(stdout), self.excerpt_max_bytes)
        clean_err, _ = _truncate_utf8(redact_secrets(stderr), self.excerpt_max_bytes)
        rec = CommandRecord(
            command=clean_cmd,
            exit_code=exit_code,
            duration_ms=max(0, int(duration_ms)),
            timed_out=timed_out,
            stdout_excerpt=clean_out,
            stderr_excerpt=clean_err,
        )
        self._commands.append(rec)
        return rec

    def changed_files(self) -> list[FileChangeRecord]:
        records: list[FileChangeRecord] = []
        for path, pre_sha in self._pre_hashes.items():
            post_sha, bytes_after = self._post_hashes.get(path, (pre_sha, None))
            action = _classify_change(pre_sha, post_sha)
            if action != "unchanged":
                records.append(
                    FileChangeRecord(
                        path=path,
                        action=action,
                        pre_sha256=pre_sha,
                        post_sha256=post_sha,
                        bytes_after=bytes_after,
                    )
                )
        return records

    @staticmethod
    def receipt_size_bytes(receipt: GroundTruthReceipt) -> int:
        encoded = json.dumps(receipt.model_dump(), ensure_ascii=True, separators=(",", ":"))
        return len(encoded.encode("utf-8"))

    def build_receipt(
        self,
        *,
        status: TaskStatus,
        summary: str = "",
        max_bytes: int = RECEIPT_MAX_BYTES,
    ) -> GroundTruthReceipt:
        """Build a GroundTruthReceipt guaranteed <= max_bytes (default 3 KB)."""
        clean_summary, summary_cut = _truncate_utf8(redact_secrets(summary), 512)
        files = list(self.changed_files())
        commands = list(self._commands)
        omitted_files = 0
        omitted_cmds = 0
        truncated = summary_cut

        receipt = GroundTruthReceipt(
            task_id=self.task_id,
            status=status,
            summary=clean_summary,
            snapshot_id=self.snapshot_id,
            files_changed=files,
            omitted_files_count=omitted_files,
            commands=commands,
            omitted_commands_count=omitted_cmds,
            truncated=truncated,
        )

        # Stage 1: shrink command excerpts if over budget
        if self.receipt_size_bytes(receipt) > max_bytes:
            truncated = True
            receipt.truncated = True
            for cmd in receipt.commands:
                cmd.stdout_excerpt, _ = _truncate_utf8(cmd.stdout_excerpt, 120)
                cmd.stderr_excerpt, _ = _truncate_utf8(cmd.stderr_excerpt, 120)

        # Stage 2: drop older command records while preserving newest commands
        while self.receipt_size_bytes(receipt) > max_bytes and receipt.commands:
            receipt.commands.pop(0)
            omitted_cmds += 1
            receipt.omitted_commands_count = omitted_cmds
            receipt.truncated = True

        # Stage 3: drop excess file entries from the end if still over budget
        while self.receipt_size_bytes(receipt) > max_bytes and receipt.files_changed:
            receipt.files_changed.pop()
            omitted_files += 1
            receipt.omitted_files_count = omitted_files
            receipt.truncated = True

        # Stage 4: trim summary if even empty lists exceed budget
        if self.receipt_size_bytes(receipt) > max_bytes:
            receipt.summary, _ = _truncate_utf8(receipt.summary, 64)
            receipt.truncated = True

        return receipt
