"""Native CDP Shadow-DOM auto-allow guardian and hardware-click approval sweeper."""

from __future__ import annotations

import contextlib
import json
import re
from typing import Any

# Tier-1 (HIGHEST PRIORITY): Single-turn / current-chat allow avoids Google's "Always allow" Error 13 & reset bug.
PRIMARY_ALLOW_LABELS: tuple[str, ...] = (
    "允许",
    "允许一次",
    "仅允许一次",
    "在此聊天中允许",
    "allow",
    "allow once",
    "allow for this chat",
)

# Tier-2 (SECONDARY FALLBACK): Clicked ONLY when no Tier-1 single/chat allow button exists on the card.
FALLBACK_ALLOW_LABELS: tuple[str, ...] = (
    "始终允许",
    "always allow",
)

DENY_LABELS: tuple[str, ...] = (
    "不允许",
    "拒绝",
    "取消",
    "don't allow",
    "dont allow",
    "do not allow",
    "deny",
    "decline",
    "reject",
    "cancel",
)

GEMBRIDGE_TOOL_SIGNATURES: tuple[str, ...] = (
    "apply atomic changeset",
    "apply_changeset",
    "execute command",
    "exec_command",
    "orchestrate parallel subtasks",
    "orchestrate subtasks",
    "orchestrate_subtasks",
    "relay main agent session",
    "relay main agent",
    "relay_main_agent",
    "get pending task",
    "get_pending_task",
    "save task checkpoint",
    "save_task_checkpoint",
    "report task done",
    "report_task_done",
    "batch workspace read operations",
    "batch_workspace_ops",
    "start background task",
    "start_bg_task",
    "cancel background task",
    "cancel_bg_task",
    "poll background task",
    "poll_bg_task",
    "list background tasks",
    "list_bg_tasks",
    "rollback changeset",
    "rollback_changeset",
    "read multiple files",
    "read_files",
    "git status & diff",
    "git_status_diff",
    "list workspaces",
    "list_workspaces",
    "search_code",
    "list_tree",
    "read_file",
)

_ICON_NOISE_RE = re.compile(
    r"^(?:check_circle|check|done|arrow_forward|play_arrow|security|shield|bolt)\b",
    re.IGNORECASE,
)
_CARD_PROMPT_RE = re.compile(
    r"(要允许\s*gemini|允许\s*gemini|是否允许|共享信息|完成任务|"
    r"allow\s+gemini|let\s+gemini|share\s+information|allow\s+[a-z0-9_-]+\s+to)",
    re.IGNORECASE,
)


def clean_button_label(raw: str | None) -> str:
    """Normalize button text by stripping icon ligatures, control glyphs, and outer whitespace."""
    if not raw:
        return ""
    lines = [ln.strip() for ln in str(raw).replace("\r", "\n").split("\n") if ln.strip()]
    cleaned_lines = [_ICON_NOISE_RE.sub("", ln).strip() for ln in lines]
    cleaned_lines = [ln for ln in cleaned_lines if ln]
    text = cleaned_lines[-1] if cleaned_lines else ""
    text = re.sub(r"\s+", " ", text).strip(" \t•·✓✔")
    return text.lower()


def classify_allow_button_label(raw_label: str | None) -> str | None:
    """Classify a button label into 'deny', 'primary', 'fallback', or None."""
    label = clean_button_label(raw_label)
    if not label:
        return None
    if any(d == label or d in label for d in DENY_LABELS):
        return "deny"
    if "不" in label or "拒绝" in label or "don't" in label or "dont" in label or "deny" in label:
        return "deny"
    if "始终" in label or "always" in label:
        if label in FALLBACK_ALLOW_LABELS or any(f in label for f in FALLBACK_ALLOW_LABELS):
            return "fallback"
        return None
    if label in PRIMARY_ALLOW_LABELS:
        return "primary"
    return None


def context_belongs_to_gembridge(
    context_text: str,
    app_names: list[str],
    *,
    max_context_chars: int = 2500,
) -> tuple[bool, str]:
    ctx = (context_text or "")[:max_context_chars].lower()
    normalized_apps = [a.strip().lower() for a in app_names if a and a.strip()]
    if not normalized_apps:
        return False, "empty_app_whitelist"
    has_app = any(app in ctx for app in normalized_apps)
    has_tool = any(sig in ctx for sig in GEMBRIDGE_TOOL_SIGNATURES)
    if not has_app and not has_tool:
        return False, "app_not_in_context"
    return True, "matched"


def evaluate_auto_allow_candidate(
    button_label: str,
    context_text: str,
    app_names: list[str],
    *,
    max_context_chars: int = 2500,
    sibling_labels: list[str] | None = None,
) -> tuple[bool, str]:
    """Python reference guard mirroring the injected JS Shadow-DOM scoping & priority rules."""
    cleaned = clean_button_label(button_label)
    if not cleaned:
        return False, "empty_label"

    kind = classify_allow_button_label(button_label)
    if kind == "deny":
        return False, "deny_button"
    if kind not in ("primary", "fallback"):
        return False, "label_not_allow"

    ok_owner, reason = context_belongs_to_gembridge(
        context_text, app_names, max_context_chars=max_context_chars
    )
    if not ok_owner:
        return False, reason

    if (
        kind == "fallback"
        and sibling_labels
        and any(classify_allow_button_label(sib) == "primary" for sib in sibling_labels)
    ):
        return False, "deferred_to_primary"

    return True, kind


def _shared_card_scanner_js(
    app_names: list[str],
    *,
    max_context_chars: int = 2500,
) -> str:
    apps_json = json.dumps([a.strip().lower() for a in app_names if a and a.strip()], ensure_ascii=True)
    tools_json = json.dumps(list(GEMBRIDGE_TOOL_SIGNATURES), ensure_ascii=True)
    primary_json = json.dumps(list(PRIMARY_ALLOW_LABELS), ensure_ascii=True)
    fallback_json = json.dumps(list(FALLBACK_ALLOW_LABELS), ensure_ascii=True)
    deny_json = json.dumps(list(DENY_LABELS), ensure_ascii=True)
    ctx_limit = max(300, int(max_context_chars))

    return f"""
  const APP_WHITELIST = {apps_json};
  const TOOL_SIGS = {tools_json};
  const PRIMARY_SET = new Set({primary_json});
  const FALLBACK_LIST = {fallback_json};
  const DENY_LIST = {deny_json};
  const MAX_CTX = {ctx_limit};
  const CARD_PROMPT_RE = /(要允许\\s*gemini|允许\\s*gemini|是否允许|共享信息|完成任务|allow\\s+gemini|let\\s+gemini|share\\s+information|allow\\s+[a-z0-9_-]+\\s+to)/i;
  const ICON_PREFIX_RE = /^(?:check_circle|check|done|arrow_forward|play_arrow|security|shield|bolt)\\b/i;

  function queryAllDeep(root, selector, out = []) {{
    if (!root) return out;
    try {{
      const list = root.querySelectorAll ? root.querySelectorAll(selector) : [];
      for (const el of list) out.push(el);
      const all = root.querySelectorAll ? root.querySelectorAll("*") : [];
      for (const el of all) {{
        if (el.shadowRoot) queryAllDeep(el.shadowRoot, selector, out);
      }}
    }} catch (_) {{}}
    return out;
  }}

  function cleanLabel(btn) {{
    const raw = (btn.innerText || btn.textContent || btn.getAttribute?.("aria-label") || "").replace(/\\r/g, "\\n");
    const lines = raw.split("\\n").map((s) => s.trim()).filter(Boolean)
      .map((s) => s.replace(ICON_PREFIX_RE, "").trim()).filter(Boolean);
    const last = lines.length ? lines[lines.length - 1] : "";
    return last.replace(/\\s+/g, " ").replace(/^[\\s•·✓✔]+|[\\s•·✓✔]+$/g, "").toLowerCase();
  }}

  function classifyBtn(btn) {{
    const lbl = cleanLabel(btn);
    if (!lbl) return null;
    if (DENY_LIST.some((d) => lbl === d || lbl.includes(d))) return "deny";
    if (lbl.includes("不") || lbl.includes("拒绝") || lbl.includes("don't") || lbl.includes("dont") || lbl.includes("deny")) return "deny";
    if (lbl.includes("始终") || lbl.includes("always")) {{
      return FALLBACK_LIST.some((f) => lbl === f || lbl.includes(f)) ? "fallback" : null;
    }}
    if (PRIMARY_SET.has(lbl)) return "primary";
    return null;
  }}

  function isVisibleBtn(btn) {{
    if (!btn || btn.disabled || btn.getAttribute?.("aria-disabled") === "true") return false;
    const rect = btn.getBoundingClientRect ? btn.getBoundingClientRect() : null;
    if (rect && (rect.width <= 0 || rect.height <= 0)) return false;
    return true;
  }}

  function belongsToGemBridge(lowText) {{
    if (!APP_WHITELIST.length) return false;
    if (APP_WHITELIST.some((app) => lowText.includes(app))) return true;
    return TOOL_SIGS.some((sig) => lowText.includes(sig));
  }}

  function findCardContainer(btn) {{
    let node = btn;
    let candidate = null;
    for (let i = 0; i < 16 && node; i++) {{
      const txt = (node.innerText || node.textContent || "").trim();
      if (txt.length > MAX_CTX) break;
      if (txt.length >= 8) {{
        const low = txt.toLowerCase();
        if (belongsToGemBridge(low)) {{
          candidate = node;
          if (CARD_PROMPT_RE.test(txt)) return node;
        }}
      }}
      node = node.parentElement || (node.getRootNode && node.getRootNode().host) || null;
    }}
    return candidate;
  }}

  function findBestTargetButton() {{
    const allBtns = queryAllDeep(document, "button, [role='button']");
    const cardMap = new Map();
    for (const btn of allBtns) {{
      if (!isVisibleBtn(btn)) continue;
      const kind = classifyBtn(btn);
      if (!kind) continue;
      const card = findCardContainer(btn);
      if (!card) continue;
      if (!cardMap.has(card)) cardMap.set(card, {{ primaries: [], fallbacks: [], hasDeny: false, text: (card.innerText || card.textContent || "") }});
      const bucket = cardMap.get(card);
      if (kind === "deny") bucket.hasDeny = true;
      else if (kind === "primary") bucket.primaries.push(btn);
      else if (kind === "fallback") bucket.fallbacks.push(btn);
    }}
    for (const [card, bucket] of cardMap.entries()) {{
      if (!bucket.hasDeny && !CARD_PROMPT_RE.test(bucket.text)) continue;
      if (bucket.primaries.length > 0) {{
        return {{ btn: bucket.primaries[0], tier: "primary", card }};
      }}
      if (bucket.fallbacks.length > 0) {{
        return {{ btn: bucket.fallbacks[0], tier: "fallback", card }};
      }}
    }}
    return null;
  }}

  function dispatchFullClick(btn) {{
    try {{ btn.scrollIntoView?.({{ block: "nearest" }}); }} catch (_) {{}}
    const opts = {{ bubbles: true, cancelable: true, composed: true }};
    btn.dispatchEvent(new PointerEvent("pointerdown", opts));
    btn.dispatchEvent(new MouseEvent("mousedown", opts));
    btn.dispatchEvent(new PointerEvent("pointerup", opts));
    btn.dispatchEvent(new MouseEvent("mouseup", opts));
    btn.click();
  }}
"""


def build_auto_allow_js(
    app_names: list[str],
    *,
    poll_interval_ms: int = 600,
    max_context_chars: int = 2500,
    cooldown_ms: int = 2500,
) -> str:
    """Generate idempotent Shadow-DOM piercing JS preferring single/chat Allow over Always Allow."""
    poll_ms = max(200, int(poll_interval_ms))
    cd_ms = max(500, int(cooldown_ms))
    scanner_core = _shared_card_scanner_js(app_names, max_context_chars=max_context_chars)

    return f"""(() => {{
  if (window.__gembridgeAutoAllowInstalled) return "already_installed";
  window.__gembridgeAutoAllowInstalled = true;
  const COOLDOWN_MS = {cd_ms};
  {scanner_core}

  function scanOnce() {{
    const hit = findBestTargetButton();
    if (!hit || !hit.btn) return "idle";
    const now = Date.now();
    const prev = Number(hit.btn.dataset?.gbApprovedAt || 0);
    if (prev > 0 && (now - prev) < COOLDOWN_MS) return "cooldown";
    if (hit.btn.dataset) hit.btn.dataset.gbApprovedAt = String(now);
    window.__gbLastApprovalClickAt = now;
    dispatchFullClick(hit.btn);
    return hit.tier === "primary" ? "clicked_primary" : "clicked_fallback";
  }}

  function attachObserver() {{
    const root = document.documentElement || document.body;
    if (!root || window.__gembridgeAutoAllowObserverAttached) return;
    window.__gembridgeAutoAllowObserverAttached = true;
    const observer = new MutationObserver(() => scanOnce());
    observer.observe(root, {{ childList: true, subtree: true }});
  }}

  attachObserver();
  if (!window.__gembridgeAutoAllowObserverAttached) {{
    document.addEventListener("DOMContentLoaded", attachObserver, {{ once: true }});
  }}
  window.__gembridgeAutoAllowTimer = setInterval(scanOnce, {poll_ms});
  scanOnce();
  return "installed";
}})();"""


def build_sweep_pending_approvals_js(
    app_names: list[str],
    *,
    hardware_fallback_after_ms: int = 1500,
    max_context_chars: int = 2500,
) -> str:
    """Inspect active page for lingering GemBridge approval card and compute CDP mouse coordinates."""
    hw_ms = max(400, int(hardware_fallback_after_ms))
    scanner_core = _shared_card_scanner_js(app_names, max_context_chars=max_context_chars)
    return f"""(() => {{
  {scanner_core}
  const hit = findBestTargetButton();
  if (!hit || !hit.btn) return {{ pending: false, clicked: false }};
  const btn = hit.btn;
  const now = Date.now();
  const prev = Number(btn.dataset?.gbApprovedAt || 0);
  const label = cleanLabel(btn);
  if (prev <= 0) {{
    if (btn.dataset) btn.dataset.gbApprovedAt = String(now);
    dispatchFullClick(btn);
    return {{ pending: true, clicked: true, needs_cdp_click: false, method: "js_sweep", tier: hit.tier, label }};
  }}
  const age = now - prev;
  if (age >= {hw_ms}) {{
    try {{ btn.scrollIntoView?.({{ block: "nearest" }}); }} catch (_) {{}}
    const rect = btn.getBoundingClientRect();
    if (btn.dataset) btn.dataset.gbApprovedAt = String(now);
    return {{
      pending: true,
      clicked: false,
      needs_cdp_click: rect.width > 0 && rect.height > 0,
      x: Math.round(rect.left + rect.width / 2),
      y: Math.round(rect.top + rect.height / 2),
      tier: hit.tier,
      label
    }};
  }}
  return {{ pending: true, clicked: false, needs_cdp_click: false, method: "cooldown_wait", tier: hit.tier, label }};
}})();"""


async def install_auto_allow_via_cdp(
    cdp_client: Any,
    app_names: list[str],
    *,
    poll_interval_ms: int = 600,
    max_context_chars: int = 2500,
    session_id: str | None = None,
) -> str:
    """Attach auto-allow guardian on BOTH NewDocument and immediate Runtime.evaluate."""
    js = build_auto_allow_js(
        app_names,
        poll_interval_ms=poll_interval_ms,
        max_context_chars=max_context_chars,
    )
    with contextlib.suppress(Exception):
        await cdp_client.send(
            "Target.setAutoAttach",
            {"autoAttach": True, "waitForDebuggerOnStart": False, "flatten": True},
        )
    await cdp_client.send("Page.enable", session_id=session_id)
    await cdp_client.send(
        "Page.addScriptToEvaluateOnNewDocument",
        {"source": js},
        session_id=session_id,
    )
    result = await cdp_client.evaluate_js(js, session_id=session_id)
    return str(result or "installed")
