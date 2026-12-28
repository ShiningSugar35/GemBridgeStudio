"""Path containment, catastrophic command hard-fuse, secret redaction, and policy."""

from __future__ import annotations

import os
import posixpath
import re
from dataclasses import dataclass
from pathlib import Path, PurePosixPath
from typing import Literal

from gembridge.core.models import PermissionMode

ActionKind = Literal["read", "write", "delete", "exec"]


class SecurityError(PermissionError):
    """Base error for security policy violations."""


class PathEscapeError(SecurityError):
    """Raised when a path escapes registered workspace roots."""


class CommandBlockedError(SecurityError):
    """Raised when a command hits the catastrophic hard-fuse."""


class PermissionDeniedError(SecurityError):
    """Raised when the active PermissionMode forbids an operation."""


@dataclass(frozen=True, slots=True)
class PolicyDecision:
    """Result of checking an operation against PermissionPolicy."""

    allowed: bool
    reason: str
    code: str = "ok"


# Hard-fuse patterns blocking catastrophic OS, disk, boot, or root-wipe commands.
_CATASTROPHIC_PATTERNS: tuple[tuple[str, re.Pattern[str]], ...] = (
    (
        "rm_root",
        re.compile(
            r"(?:^|[;&|]\s*|\s)(?:sudo\s+)?rm\s+"
            r"(?:-[a-zA-Z]*[rR][a-zA-Z]*\s+-[a-zA-Z]*[fF][a-zA-Z]*|"
            r"-[a-zA-Z]*[fF][a-zA-Z]*\s+-[a-zA-Z]*[rR][a-zA-Z]*|"
            r"-[a-zA-Z]*(?:[rR][a-zA-Z]*[fF]|[fF][a-zA-Z]*[rR])[a-zA-Z]*|"
            r"--recursive\s+--force|--force\s+--recursive)"
            r"\s+(?:--no-preserve-root\s+)?(?:/(?:\*|\s|$)|/(?:bin|boot|dev|etc|home|lib|lib64|proc|root|sbin|sys|usr|var)(?:/?\*|\s|$)|~/?(?:\*|\s|$)|[a-zA-Z]:[/\\](?:\*|\s|$))",
        ),
    ),
    (
        "mkfs",
        re.compile(r"(?:^|[;&|\s])(?:sudo\s+)?mkfs(?:\.[a-z0-9_+-]+)?\b", re.IGNORECASE),
    ),
    (
        "format_drive",
        re.compile(
            r"(?:^|[;&|\s])format(?:\.com)?\s+[a-zA-Z]:(?:\s|$|/)|"
            r"(?:^|[;&|\s])format-volume\b",
            re.IGNORECASE,
        ),
    ),
    (
        "diskpart",
        re.compile(r"(?:^|[;&|\s])diskpart(?:\.exe)?\b", re.IGNORECASE),
    ),
    (
        "bcdedit",
        re.compile(r"(?:^|[;&|\s])bcdedit(?:\.exe)?\b", re.IGNORECASE),
    ),
    (
        "dd_raw_device",
        re.compile(r"(?:^|[;&|\s])(?:sudo\s+)?dd\b[^\n;&|]*\bof=/dev/", re.IGNORECASE),
    ),
    (
        "fdisk_parted",
        re.compile(r"(?:^|[;&|\s])(?:sudo\s+)?(?:fdisk|parted|sgdisk|wipefs)\s+/dev/", re.IGNORECASE),
    ),
    (
        "win_rd_root",
        re.compile(
            r"(?:^|[;&|\s])(?:rd|rmdir)\s+(?:/[sq]\s+)+[\"']?[a-zA-Z]:\\?[\"']?(?:\s|$|[;&|])",
            re.IGNORECASE,
        ),
    ),
    (
        "win_del_root",
        re.compile(
            r"(?:^|[;&|\s])del\s+(?:/[fqsa]\s+)+[\"']?[a-zA-Z]:\\(?:\*\.\*|\*)?[\"']?(?:\s|$|[;&|])",
            re.IGNORECASE,
        ),
    ),
    (
        "ps_remove_root",
        re.compile(
            r"remove-item\b[^\n;&|]*(?:-recurse\b)[^\n;&|]*[\"']?(?:[a-zA-Z]:\\(?:\*)?|/(?:\*)?)[\"']?(?:\s|$|[;&|])",
            re.IGNORECASE,
        ),
    ),
    (
        "vssadmin_delete",
        re.compile(r"\bvssadmin(?:\.exe)?\s+delete\s+shadows\b", re.IGNORECASE),
    ),
    (
        "cipher_wipe",
        re.compile(r"\bcipher(?:\.exe)?\s+/w:", re.IGNORECASE),
    ),
    (
        "reg_delete_hklm",
        re.compile(r"\breg(?:\.exe)?\s+delete\s+hklm\\", re.IGNORECASE),
    ),
    (
        "fork_bomb",
        re.compile(r":\(\)\s*\{\s*:\s*\|\s*:\s*&\s*\}\s*;\s*:"),
    ),
    (
        "chmod_chown_root",
        re.compile(
            r"(?:^|[;&|\s])(?:sudo\s+)?(?:chmod|chown)\s+-[a-zA-Z]*R[a-zA-Z]*\s+[^\s]+\s+/(?:\s|$|\*)",
        ),
    ),
    (
        "raw_device_redirect",
        re.compile(r">\s*/dev/(?:sd[a-z]\d*|nvme\d+n\d+(?:p\d+)?|mmcblk\d+|disk\d+)\b"),
    ),
)

_SECRET_PATTERNS: tuple[tuple[re.Pattern[str], str], ...] = (
    (
        re.compile(r"-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----.*?-----END [A-Z0-9 ]*PRIVATE KEY-----", re.DOTALL),
        "[REDACTED_PRIVATE_KEY]",
    ),
    (re.compile(r"\b(?:sk-[a-zA-Z0-9_-]{16,}|sk-proj-[a-zA-Z0-9_-]{16,})\b"), "[REDACTED_API_KEY]"),
    (re.compile(r"\bAIza[0-9A-Za-z_-]{20,}\b"), "[REDACTED_GOOGLE_KEY]"),
    (re.compile(r"\b(?:ghp|gho|ghu|ghs|ghr)_[A-Za-z0-9]{20,}\b"), "[REDACTED_GH_TOKEN]"),
    (re.compile(r"\bgithub_pat_[A-Za-z0-9_]{20,}\b"), "[REDACTED_GH_TOKEN]"),
    (re.compile(r"\bAKIA[0-9A-Z]{16}\b"), "[REDACTED_AWS_KEY]"),
    (re.compile(r"\bxox[baprs]-[A-Za-z0-9-]{10,}\b"), "[REDACTED_SLACK_TOKEN]"),
    (re.compile(r"\b[1-3][a-zA-Z0-9]{24,}_[a-zA-Z0-9]{16,}\b"), "[REDACTED_NGROK_TOKEN]"),
    (re.compile(r"\bgb_(?:at|rt)_[A-Za-z0-9_-]{16,}\b"), "[REDACTED_GB_OAUTH_TOKEN]"),
    (re.compile(r"(?i)(authorization\s*:\s*bearer\s+)([^\s\"']+)"), r"\1[REDACTED]"),
    (
        re.compile(r"(?i)(https?://[^/\s:@]+:)([^@\s/]+)(@)"),
        r"\1[REDACTED]\3",
    ),
    (
        re.compile(
            r"(?i)\b((?:api[_-]?key|access[_-]?token|auth[_-]?token|secret|password|passwd|client[_-]?secret|tunnel[_-]?token)"
            r"\s*[:=]\s*[\"']?)([^\s\"'&,;}]{4,})"
        ),
        r"\1[REDACTED]",
    ),
)


def _norm_case(path_str: str) -> str:
    return os.path.normcase(os.path.normpath(path_str))


def resolve_local_canonical(path: str | Path) -> Path:
    """Resolve a local path strictly, following symlinks/junctions even for new children."""
    raw = str(path)
    if "\x00" in raw:
        raise PathEscapeError("Path contains NUL byte.")
    candidate = Path(raw).expanduser()
    try:
        # strict=False resolves existing symlinks/junctions while preserving non-existent tail
        return candidate.resolve(strict=False)
    except OSError as exc:
        raise PathEscapeError(f"Failed to canonicalize path {raw!r}: {exc}") from exc


def is_within_root(target: str | Path, root: str | Path) -> bool:
    """Return True if target is equal to or strictly inside root after canonicalization."""
    t_canon = _norm_case(str(resolve_local_canonical(target)))
    r_canon = _norm_case(str(resolve_local_canonical(root)))
    try:
        common = os.path.commonpath([t_canon, r_canon])
    except ValueError:
        # Different drives on Windows
        return False
    return common == r_canon


def ensure_within_root(target: str | Path, root: str | Path) -> Path:
    """Return canonicalized target path if strictly inside root, else raise PathEscapeError."""
    raw = str(target)
    if "\x00" in raw:
        raise PathEscapeError("Path contains NUL byte.")
    r_canon = resolve_local_canonical(root)
    p = Path(raw)
    combined = p if p.is_absolute() else (r_canon / p)
    t_canon = resolve_local_canonical(combined)

    # Reject Windows device namespace escapes like \\.\ or \\?\
    if str(raw).startswith(("\\\\.\\", "//./")):
        raise PathEscapeError(f"Device path blocked: {raw!r}")

    if not is_within_root(t_canon, r_canon):
        raise PathEscapeError(f"Path {raw!r} escapes workspace root {str(r_canon)!r}.")
    return t_canon


def ensure_within_posix_root(target: str, root: str) -> str:
    """Validate and normalize a remote POSIX path against a remote POSIX root."""
    if "\x00" in target or "\x00" in root:
        raise PathEscapeError("Remote path contains NUL byte.")
    r_norm = posixpath.normpath(root)
    if not r_norm.startswith("/"):
        raise PathEscapeError(f"Remote root must be absolute POSIX path: {root!r}")
    joined = target if target.startswith("/") else posixpath.join(r_norm, target)
    t_norm = posixpath.normpath(joined)
    if t_norm != r_norm and not t_norm.startswith(r_norm.rstrip("/") + "/") and r_norm != "/":
        raise PathEscapeError(f"Remote path {target!r} escapes root {r_norm!r}.")
    # Ensure no lingering ".." segments even in edge cases
    if ".." in PurePosixPath(t_norm).parts:
        raise PathEscapeError(f"Remote path contains parent traversal: {target!r}")
    return t_norm


def check_catastrophic_command(command: str) -> PolicyDecision:
    """Check whether a shell command matches the hard catastrophic fuse."""
    if not command or "\x00" in command:
        return PolicyDecision(allowed=False, reason="Empty or NUL-containing command.", code="invalid_command")
    normalized = command.strip()
    for rule_name, pattern in _CATASTROPHIC_PATTERNS:
        if pattern.search(normalized):
            return PolicyDecision(
                allowed=False,
                reason=f"Blocked by catastrophic safety fuse ({rule_name}).",
                code=f"fuse:{rule_name}",
            )
    return PolicyDecision(allowed=True, reason="Passed safety fuse.")


def redact_secrets(text: str) -> str:
    """Redact common API keys, tokens, private keys, and credentials from text."""
    if not text:
        return text
    result = text
    for pattern, replacement in _SECRET_PATTERNS:
        result = pattern.sub(replacement, result)
    return result


class PermissionPolicy:
    """Workspace permission gate combining mode rules, path containment, and hard-fuse."""

    def __init__(self, mode: PermissionMode = "full_auto") -> None:
        self.mode: PermissionMode = mode

    def authorize_path(
        self,
        target: str | Path,
        root: str | Path,
        action: ActionKind,
        *,
        root_read_only: bool = False,
    ) -> Path:
        """Validate path containment and write/delete permission."""
        canonical = ensure_within_root(target, root)
        if action in ("write", "delete") and (self.mode == "read_only" or root_read_only):
            raise PermissionDeniedError(
                f"Action '{action}' denied in read-only mode for {canonical}."
            )
        return canonical

    def authorize_posix_path(
        self,
        target: str,
        root: str,
        action: ActionKind,
        *,
        root_read_only: bool = False,
    ) -> str:
        """Validate remote POSIX path containment and write/delete permission."""
        canonical = ensure_within_posix_root(target, root)
        if action in ("write", "delete") and (self.mode == "read_only" or root_read_only):
            raise PermissionDeniedError(
                f"Action '{action}' denied in read-only mode for {canonical}."
            )
        return canonical

    def authorize_command(self, command: str) -> PolicyDecision:
        """Evaluate command safety fuse and mode constraints."""
        fuse = check_catastrophic_command(command)
        if not fuse.allowed:
            raise CommandBlockedError(fuse.reason)
        if self.mode == "read_only":
            raise PermissionDeniedError("Command execution denied in read_only permission mode.")
        return fuse
