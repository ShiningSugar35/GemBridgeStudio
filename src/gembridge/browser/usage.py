"""Gemini Web/App usage-limit parsing, exhaustion detection, and lightweight snapshots."""

from __future__ import annotations

import re
import time
from dataclasses import dataclass
from typing import Any

_CURRENT_RE = re.compile(r"(current\s*usage|current\s*use|当前用量|目前用量|本次用量)", re.IGNORECASE)
_WEEKLY_RE = re.compile(r"(weekly\s*limit|weekly\s*usage|每周(?:限额|上限|用量)|本周(?:用量|限额))", re.IGNORECASE)
_RESET_RE = re.compile(r"((?:resets?|refreshes?|renews?|刷新|重置|恢复)[^.;\n]{0,60})", re.IGNORECASE)
_PCT_RE = re.compile(r"(\d{1,3})\s*%")
_EXHAUSTED_RE = re.compile(
    r"(limit\s*reached|reached\s+(?:your|the)?\s*limit|used\s*up|out\s+of\s+(?:usage|quota)|"
    r"no\s+(?:usage|quota|credits?)\s+left|quota\s+exhausted|"
    r"用量.{0,6}(?:用完|耗尽|已达上限)|额度.{0,6}(?:用完|耗尽|已达上限)|配额.{0,6}(?:用完|耗尽))",
    re.IGNORECASE,
)


@dataclass(slots=True)
class UsageSnapshot:
    current_usage: str | None = None
    weekly_limit: str | None = None
    fetched_at: float | None = None
    ok: bool = False
    error: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "current_usage": self.current_usage,
            "weekly_limit": self.weekly_limit,
            "fetched_at": self.fetched_at,
            "ok": self.ok,
            "error": self.error,
        }


def usage_used_percent(text: str | None) -> float | None:
    """Return 0-100 used percentage from labels like '72% used' or '28% left'."""
    if not text:
        return None
    match = _PCT_RE.search(text)
    if not match:
        return None
    pct = max(0, min(100, int(match.group(1))))
    lower = text.lower()
    if re.search(r"(remaining|left|剩余|可用|还有)", lower) and not re.search(
        r"(used|已用|使用)", lower
    ):
        return float(max(0, 100 - pct))
    return float(pct)


def is_usage_exhausted(text: str | None) -> bool:
    if not text:
        return False
    if _EXHAUSTED_RE.search(text):
        return True
    used = usage_used_percent(text)
    return used is not None and used >= 100.0


_NOISE_LINES = frozenset({"info", "help", "error", "warning", "chevron_right", "open_in_new"})


def _extract_block(lines: list[str], label_re: re.Pattern[str]) -> str | None:
    for idx, line in enumerate(lines):
        if not label_re.search(line):
            continue
        pieces: list[str] = []
        reset_note: str | None = None
        rest = label_re.sub("", line).strip(" :：-\t")
        if rest and rest.lower() not in _NOISE_LINES:
            pieces.append(rest)
        for nxt in lines[idx + 1 : idx + 5]:
            candidate = nxt.strip()
            if not candidate or candidate.lower() in _NOISE_LINES:
                continue
            if _CURRENT_RE.search(candidate) or _WEEKLY_RE.search(candidate):
                break
            if _RESET_RE.search(candidate) and not _PCT_RE.search(candidate):
                if reset_note is None:
                    reset_note = candidate
                continue
            if len(pieces) < 2:
                pieces.append(candidate)
            if _PCT_RE.search(" ".join(pieces)) and reset_note is not None:
                break
        if reset_note is not None and not _PCT_RE.search(reset_note):
            pieces.append(reset_note)
        value = " ".join(pieces).strip()
        if value:
            return re.sub(r"\s+", " ", value)[:180]
    return None


def parse_usage_text(text: str) -> dict[str, str | None]:
    """Extract Current usage and Weekly limit display strings from Settings dialog text."""
    raw = (text or "").replace("\r", "\n")
    lines = [re.sub(r"[ \t]+", " ", ln).strip() for ln in raw.split("\n")]
    lines = [ln for ln in lines if ln]
    return {
        "current_usage": _extract_block(lines, _CURRENT_RE),
        "weekly_limit": _extract_block(lines, _WEEKLY_RE),
    }


def build_usage_snapshot(text: str, *, now: float | None = None) -> UsageSnapshot:
    parsed = parse_usage_text(text)
    ok = bool(parsed.get("current_usage") or parsed.get("weekly_limit"))
    ts = float(now) if now is not None else time.time()
    return UsageSnapshot(
        current_usage=parsed.get("current_usage"),
        weekly_limit=parsed.get("weekly_limit"),
        fetched_at=ts if ok else None,
        ok=ok,
        error=None if ok else "Usage limits labels not found on the page.",
    )
