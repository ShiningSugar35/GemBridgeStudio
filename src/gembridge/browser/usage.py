"""Gemini Web/App usage-limit parsing (GraphQL UsagePageQuery + bilingual DOM fallback)."""

from __future__ import annotations

import json
import re
import time
from dataclasses import dataclass
from typing import Any

_CURRENT_RE = re.compile(r"(current\s*usage|current\s*use|5\s*h(?:our)?|当前用量|目前用量|本次用量)", re.IGNORECASE)
_WEEKLY_RE = re.compile(r"(weekly\s*limit|weekly\s*usage|7\s*day|每周(?:限额|上限|用量)|本周(?:用量|限额))", re.IGNORECASE)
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

    @classmethod
    def from_dict(cls, raw: dict[str, Any] | None) -> UsageSnapshot | None:
        if not isinstance(raw, dict):
            return None
        fetched = raw.get("fetched_at")
        return cls(
            current_usage=str(raw["current_usage"]) if raw.get("current_usage") else None,
            weekly_limit=str(raw["weekly_limit"]) if raw.get("weekly_limit") else None,
            fetched_at=float(fetched) if isinstance(fetched, (int, float)) else None,
            ok=bool(raw.get("ok")),
            error=str(raw["error"]) if raw.get("error") else None,
        )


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
    """Extract Current usage and Weekly limit display strings from page text."""
    raw = (text or "").replace("\r", "\n")
    lines = [re.sub(r"[ \t]+", " ", ln).strip() for ln in raw.split("\n")]
    lines = [ln for ln in lines if ln]
    return {
        "current_usage": _extract_block(lines, _CURRENT_RE),
        "weekly_limit": _extract_block(lines, _WEEKLY_RE),
    }


def _coerce_pct_from_entry(entry: dict[str, Any]) -> int | None:
    for key in (
        "usedPercent",
        "used_percent",
        "percentUsed",
        "percent_used",
        "usagePercent",
        "usage_percent",
        "percentage",
        "percent",
    ):
        val = entry.get(key)
        if isinstance(val, (int, float)):
            if 0.0 < float(val) < 1.0 and key in ("usageRatio", "ratio"):
                return max(0, min(100, round(float(val) * 100)))
            return max(0, min(100, round(float(val))))
        if isinstance(val, str):
            m = _PCT_RE.search(val)
            if m:
                return max(0, min(100, int(m.group(1))))
            try:
                return max(0, min(100, round(float(val))))
            except ValueError:
                pass
    for rkey in ("remainingPercent", "remaining_percent", "percentRemaining"):
        val = entry.get(rkey)
        if isinstance(val, (int, float)):
            return max(0, min(100, 100 - round(float(val))))
    for ratio_key in ("usedRatio", "used_ratio", "ratio", "fractionUsed", "fraction_used"):
        val = entry.get(ratio_key)
        if isinstance(val, (int, float)):
            fval = float(val)
            pct = round(fval * 100.0) if fval <= 1.0 else round(fval)
            return max(0, min(100, pct))
    used = entry.get("used") if entry.get("used") is not None else entry.get("consumed")
    limit = entry.get("limit") if entry.get("limit") is not None else entry.get("quota")
    if isinstance(used, (int, float)) and isinstance(limit, (int, float)) and float(limit) > 0:
        return max(0, min(100, round(float(used) * 100.0 / float(limit))))
    for tkey in ("displayText", "display_text", "label", "summary", "valueText"):
        tval = entry.get(tkey)
        if isinstance(tval, str):
            p = usage_used_percent(tval)
            if p is not None:
                return round(p)
    return None


def _coerce_reset_from_entry(entry: dict[str, Any]) -> str | None:
    for key in (
        "resetText",
        "reset_text",
        "resetDescription",
        "reset_description",
        "resetsAt",
        "resets_at",
        "resetTime",
        "reset_time",
        "nextResetTime",
        "next_reset_time",
    ):
        val = entry.get(key)
        if isinstance(val, str) and val.strip():
            txt = val.strip()
            if re.match(r"^(resets?|刷新|重置|恢复)", txt, re.IGNORECASE):
                return txt[:80]
            return f"Resets {txt}"[:80]
        if isinstance(val, (int, float)) and float(val) > 0:
            ts = float(val) / 1000.0 if float(val) > 1e12 else float(val)
            delta_m = max(0, round((ts - time.time()) / 60.0))
            if delta_m >= 60:
                return f"Resets in {delta_m // 60}h {delta_m % 60}m"
            return f"Resets in {delta_m}m"
    return None


def _format_entry(entry: dict[str, Any]) -> str | None:
    pct = _coerce_pct_from_entry(entry)
    if pct is None:
        return None
    reset = _coerce_reset_from_entry(entry)
    return f"{pct}% used ({reset})" if reset else f"{pct}% used"


def _find_usage_info_nodes(node: Any) -> list[dict[str, Any]]:
    found: list[dict[str, Any]] = []
    if isinstance(node, dict):
        # 2026-12 Gemini Web UsagePageQuery canonical nested path + legacy fallback
        viewer = (node.get("data") or node).get("viewer") if isinstance(node.get("data") or node, dict) else None
        if isinstance(viewer, dict):
            gate = viewer.get("if_can_see_usage_limits") or viewer
            if isinstance(gate, dict):
                rpcs = gate.get("rpcs") or gate
                if isinstance(rpcs, dict) and isinstance(rpcs.get("getUsageInfo"), dict):
                    found.append(rpcs["getUsageInfo"])
        if isinstance(node.get("getUsageInfo"), dict):
            found.append(node["getUsageInfo"])
        for val in node.values():
            if isinstance(val, (dict, list)):
                found.extend(_find_usage_info_nodes(val))
    elif isinstance(node, list):
        for item in node:
            if isinstance(item, (dict, list)):
                found.extend(_find_usage_info_nodes(item))
    return found


def parse_usage_graphql(payload: Any) -> dict[str, str | None]:
    """Parse Gemini Web UsagePageQuery GraphQL response JSON (nested & legacy schemas)."""
    data = payload
    if isinstance(data, str):
        stripped = data.strip()
        if stripped.startswith(")]}'"):
            stripped = stripped.split("\n", 1)[-1].strip()
        try:
            data = json.loads(stripped)
        except json.JSONDecodeError:
            return {"current_usage": None, "weekly_limit": None}

    cur_str: str | None = None
    wk_str: str | None = None
    candidates = _find_usage_info_nodes(data)
    if isinstance(data, dict):
        candidates.append(data)

    for info in candidates:
        for k_cur in ("currentUsage", "current_usage", "fiveHourUsage", "rollingWindow", "shortTerm", "sessionUsage"):
            sub = info.get(k_cur)
            if cur_str is None and isinstance(sub, dict):
                cur_str = _format_entry(sub)
            elif cur_str is None and isinstance(sub, str) and _PCT_RE.search(sub):
                cur_str = sub.strip()[:180]
        for k_wk in ("weeklyLimit", "weekly_limit", "weeklyUsage", "weekly_usage", "sevenDayUsage", "longTerm"):
            sub = info.get(k_wk)
            if wk_str is None and isinstance(sub, dict):
                wk_str = _format_entry(sub)
            elif wk_str is None and isinstance(sub, str) and _PCT_RE.search(sub):
                wk_str = sub.strip()[:180]

        for fk_cur in (
            "currentUsagePercent",
            "current_usage_percent",
            "fiveHourUsagePercent",
            "five_hour_usage_percent",
        ):
            fval_c = info.get(fk_cur)
            if cur_str is None and isinstance(fval_c, (int, float)):
                pct_c = round(float(fval_c) * 100) if 0.0 < float(fval_c) < 1.0 else round(float(fval_c))
                cur_str = f"{max(0, min(100, pct_c))}% used"
        for fk_wk in (
            "weeklyUsagePercent",
            "weekly_usage_percent",
            "weeklyLimitPercent",
            "weekly_limit_percent",
        ):
            fval_w = info.get(fk_wk)
            if wk_str is None and isinstance(fval_w, (int, float)):
                pct_w = round(float(fval_w) * 100) if 0.0 < float(fval_w) < 1.0 else round(float(fval_w))
                wk_str = f"{max(0, min(100, pct_w))}% used"

        for list_key in ("windows", "usageWindows", "limits", "quotas", "items", "tiers", "buckets"):
            arr = info.get(list_key)
            if not isinstance(arr, list):
                continue
            for item in arr:
                if not isinstance(item, dict):
                    continue
                formatted = _format_entry(item)
                if not formatted:
                    continue
                kind_blob = " ".join(
                    str(item.get(k) or "")
                    for k in ("windowType", "type", "kind", "id", "name", "title", "label", "period")
                )
                dur_s = item.get("windowSeconds") or item.get("durationSeconds") or item.get("periodSeconds")
                if cur_str is None and (
                    _CURRENT_RE.search(kind_blob)
                    or re.search(r"FIVE_HOUR|ROLLING|SHORT|SESSION|5H", kind_blob, re.IGNORECASE)
                    or (isinstance(dur_s, (int, float)) and 0 < float(dur_s) <= 28800)
                ):
                    cur_str = formatted
                elif wk_str is None and (
                    _WEEKLY_RE.search(kind_blob)
                    or re.search(r"WEEK|SEVEN_DAY|7D|LONG", kind_blob, re.IGNORECASE)
                    or (isinstance(dur_s, (int, float)) and float(dur_s) >= 86400 * 5)
                ):
                    wk_str = formatted
        if cur_str and wk_str:
            break

    return {"current_usage": cur_str, "weekly_limit": wk_str}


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


def build_usage_snapshot_from_raw(raw: dict[str, Any], *, now: float | None = None) -> UsageSnapshot:
    """Build UsageSnapshot prioritizing GraphQL UsagePageQuery packets with DOM fallback."""
    cur_val: str | None = None
    wk_val: str | None = None

    gql_packets = raw.get("graphql")
    if isinstance(gql_packets, list):
        for pkt in gql_packets:
            parsed_gql = parse_usage_graphql(pkt)
            cur_val = cur_val or parsed_gql.get("current_usage")
            wk_val = wk_val or parsed_gql.get("weekly_limit")
    elif gql_packets is not None:
        parsed_gql = parse_usage_graphql(gql_packets)
        cur_val = cur_val or parsed_gql.get("current_usage")
        wk_val = wk_val or parsed_gql.get("weekly_limit")

    if not cur_val or not wk_val:
        text = str(raw.get("text") or "")
        if text:
            parsed_dom = parse_usage_text(text)
            cur_val = cur_val or parsed_dom.get("current_usage")
            wk_val = wk_val or parsed_dom.get("weekly_limit")

    if (not cur_val or not wk_val) and isinstance(raw.get("progress_bars"), list):
        bars = [b for b in raw["progress_bars"] if isinstance(b, (int, float))]
        if len(bars) >= 1 and not cur_val:
            cur_val = f"{max(0, min(100, round(float(bars[0]))))}% used"
        if len(bars) >= 2 and not wk_val:
            wk_val = f"{max(0, min(100, round(float(bars[1]))))}% used"

    ok = bool(cur_val or wk_val)
    ts = float(now) if now is not None else time.time()
    return UsageSnapshot(
        current_usage=cur_val,
        weekly_limit=wk_val,
        fetched_at=ts if ok else None,
        ok=ok,
        error=None if ok else str(raw.get("reason") or "Usage limits labels not found on the page."),
    )
