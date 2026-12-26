"""Abstract ExecutionBackend interface, shared result types, and patch utilities."""

from __future__ import annotations

import re
from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from typing import Literal

from gembridge.core.security import redact_secrets

BgState = Literal["running", "completed", "failed", "cancelled", "unknown"]

_SEARCH_BLOCK_RE = re.compile(
    r"<<<<<<<\s*SEARCH\r?\n(.*?)\r?\n=======\r?\n(.*?)\r?\n>>>>>>>\s*REPLACE",
    re.DOTALL,
)
_HUNK_HEADER_RE = re.compile(r"^@@ -(\d+)(?:,(\d+))? \+(\d+)(?:,(\d+))? @@")


@dataclass(slots=True)
class FileReadResult:
    path: str
    content: str
    sha256: str
    total_bytes: int
    total_lines: int
    start_line: int = 1
    end_line: int = 0
    truncated: bool = False
    actual_end_line: int | None = None
    next_start_line: int | None = None
    show_line_numbers: bool = False
    continuation: str | None = None


@dataclass(slots=True)
class WriteResult:
    path: str
    pre_sha256: str | None
    post_sha256: str
    bytes_written: int
    created: bool


@dataclass(slots=True)
class PatchResult:
    path: str
    pre_sha256: str
    post_sha256: str
    hunks_applied: int


@dataclass(slots=True)
class DeleteResult:
    path: str
    pre_sha256: str | None
    deleted: bool


@dataclass(slots=True)
class TreeEntry:
    path: str
    kind: Literal["file", "dir", "symlink"]
    size: int = 0


@dataclass(slots=True)
class SearchMatch:
    path: str
    line: int
    text: str
    context_before: list[str] = field(default_factory=list)
    context_after: list[str] = field(default_factory=list)


@dataclass(slots=True)
class SearchResult:
    query: str
    matches: list[SearchMatch] = field(default_factory=list)
    truncated: bool = False
    scanned_files: int = 0


@dataclass(slots=True)
class ExecResult:
    command: str
    cwd: str
    exit_code: int | None
    stdout: str
    stderr: str
    duration_ms: int
    timed_out: bool = False
    truncated: bool = False


@dataclass(slots=True)
class BgTaskInfo:
    task_id: str
    state: BgState
    exit_code: int | None = None
    output: str = ""
    cursor: int = 0
    next_cursor: int | None = None
    dropped_bytes: int = 0
    pid: int | None = None


_PATCH_RETRY_HINT = (
    "Call read_file(start_line=..., end_line=...) to re-read exact lines before patching."
)


def apply_patch_text(original: str, patch_text: str) -> tuple[str, int]:
    """Apply either SEARCH/REPLACE blocks or unified diff hunks to text."""
    total_lines = len(original.splitlines())
    blocks = list(_SEARCH_BLOCK_RE.finditer(patch_text))
    if blocks:
        updated = original
        applied = 0
        for match in blocks:
            search_str = match.group(1)
            replace_str = match.group(2)
            count = updated.count(search_str)
            if count == 0:
                raise ValueError(
                    f"SEARCH block not found (block #{applied + 1}). "
                    f"Current file total_lines={total_lines}. {_PATCH_RETRY_HINT}"
                )
            if count > 1:
                raise ValueError(
                    f"SEARCH block #{applied + 1} is ambiguous ({count} occurrences). "
                    f"Current file total_lines={total_lines}. {_PATCH_RETRY_HINT}"
                )
            updated = updated.replace(search_str, replace_str, 1)
            applied += 1
        return updated, applied

    return _apply_unified_diff(original, patch_text, total_lines=total_lines)


def _apply_unified_diff(
    original: str, diff_text: str, *, total_lines: int | None = None
) -> tuple[str, int]:
    raw_lines = diff_text.splitlines()
    had_trailing_newline = original.endswith("\n")
    lines = original.splitlines()

    # Parse hunks
    hunks: list[tuple[int, list[str]]] = []
    idx = 0
    while idx < len(raw_lines):
        header_match = _HUNK_HEADER_RE.match(raw_lines[idx])
        if header_match:
            old_start = int(header_match.group(1))
            idx += 1
            body: list[str] = []
            while idx < len(raw_lines):
                line = raw_lines[idx]
                if _HUNK_HEADER_RE.match(line) or line.startswith(("diff --git ", "--- ", "+++ ")):
                    break
                if line.startswith("\\ No newline at end of file"):
                    idx += 1
                    continue
                if line.startswith((" ", "+", "-")):
                    body.append(line)
                    idx += 1
                elif line == "":
                    # Treat empty line inside hunk as blank context line
                    body.append(" ")
                    idx += 1
                else:
                    break
            hunks.append((old_start, body))
        else:
            idx += 1

    if total_lines is None:
        total_lines = len(lines)
    if not hunks:
        raise ValueError(
            f"Patch contains neither SEARCH/REPLACE blocks nor unified diff hunks. "
            f"Current file total_lines={total_lines}. {_PATCH_RETRY_HINT}"
        )

    offset = 0
    for hunk_num, (old_start, body) in enumerate(hunks, start=1):
        target_idx = max(0, old_start - 1) + offset
        expected = [line[1:] for line in body if line[0] in (" ", "-")]
        replacement = [line[1:] for line in body if line[0] in (" ", "+")]

        # Exact position check first, then fallback fuzz search if unambiguous
        if lines[target_idx : target_idx + len(expected)] == expected:
            pos = target_idx
        else:
            hits = [
                cand
                for cand in range(len(lines) - len(expected) + 1)
                if lines[cand : cand + len(expected)] == expected
            ]
            if len(hits) != 1:
                raise ValueError(
                    f"Unified diff hunk #{hunk_num} failed to match cleanly "
                    f"(expected line {old_start}, matches={len(hits)}). "
                    f"Current file total_lines={total_lines}. {_PATCH_RETRY_HINT}"
                )
            pos = hits[0]

        lines[pos : pos + len(expected)] = replacement
        offset += len(replacement) - len(expected)

    result = "\n".join(lines)
    if had_trailing_newline and (result or original):
        result += "\n"
    return result, len(hunks)


def sanitize_match_text(text: str, max_chars: int = 240) -> str:
    clean = redact_secrets(text.rstrip("\r\n"))
    if len(clean) > max_chars:
        return clean[:max_chars] + "..."
    return clean


class ExecutionBackend(ABC):
    """Unified execution contract across local, SSH, WSL, Docker, and Peer environments."""

    @abstractmethod
    async def read_file(
        self,
        path: str,
        *,
        start_line: int | None = None,
        end_line: int | None = None,
        max_bytes: int = 8192,
    ) -> FileReadResult:
        """Read file contents within a byte/line budget."""

    @abstractmethod
    async def write_file(
        self,
        path: str,
        content: str,
        *,
        create_parents: bool = True,
    ) -> WriteResult:
        """Atomically write UTF-8 text to a file."""

    @abstractmethod
    async def apply_patch(
        self,
        path: str,
        patch_text: str,
    ) -> PatchResult:
        """Apply a SEARCH/REPLACE block or unified diff patch to a file."""

    async def delete_file(self, path: str) -> DeleteResult:
        """Delete a file within registered workspace roots."""
        raise NotImplementedError(f"{type(self).__name__} does not implement delete_file.")

    @abstractmethod
    async def list_tree(
        self,
        path: str = ".",
        *,
        max_depth: int = 3,
        max_entries: int = 200,
        include_hidden: bool = False,
    ) -> list[TreeEntry]:
        """List directory entries up to max_depth and max_entries."""

    @abstractmethod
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
        """Search UTF-8 text files for literal or regex matches."""

    @abstractmethod
    async def exec_command(
        self,
        command: str,
        *,
        cwd: str | None = None,
        timeout_s: float = 60.0,
        env: dict[str, str] | None = None,
    ) -> ExecResult:
        """Execute a foreground command with safety fuse and output compaction."""

    @abstractmethod
    async def start_bg_task(
        self,
        command: str,
        *,
        cwd: str | None = None,
        env: dict[str, str] | None = None,
        task_id: str | None = None,
    ) -> BgTaskInfo:
        """Launch a durable background command returning its task identifier."""

    @abstractmethod
    async def poll_bg_task(
        self,
        task_id: str,
        *,
        cursor: int = 0,
        max_bytes: int = 6144,
    ) -> BgTaskInfo:
        """Poll background task status and read bounded output from cursor."""

    @abstractmethod
    async def cancel_bg_task(self, task_id: str) -> BgTaskInfo:
        """Cancel a running background task cleanly."""

    async def list_bg_tasks(self) -> list[BgTaskInfo]:
        """Return active and recently finished background tasks (lightweight summaries)."""
        return []

    async def close(self) -> None:
        """Release any pooled connections or background watchers."""
        return
