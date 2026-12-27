"""Pure-Python websockets CDP client for Temporary Chat, silent model matching, and Task Capsules."""

from __future__ import annotations

import asyncio
import contextlib
import json
import re
import time
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from typing import Any

import httpx

from gembridge.browser.isolator import VISIBILITY_OVERRIDE_JS
from gembridge.core.models import ModelSelectionMode, TaskCapsule

_FAST_MODEL_HINTS = ("flash", "lite", "fast", "mini", "turbo", "快速")
_DEEP_MODEL_HINTS = (
    "pro",
    "thinking",
    "reason",
    "ultra",
    "carbon",
    "neon",
    "helium",
    "deep",
    "推理",
    "深度",
)
_ALNUM_CUSTOM_MODEL_RE = re.compile(r"^[A-Za-z0-9]+$")
_GEMINI_CHAT_ID_RE = re.compile(r"^[A-Za-z0-9_-]{6,64}$")
_GEMINI_CHAT_URL_RE = re.compile(
    r"^https?://gemini\.google\.com/(?:u/\d+/)?app/([A-Za-z0-9_-]{6,64})(?:[/?#]|$)",
    re.IGNORECASE,
)


def is_valid_gemini_chat_id(chat_id: str | None) -> bool:
    """Return True when chat_id matches Gemini's conversation ID token format."""
    return bool(chat_id and _GEMINI_CHAT_ID_RE.fullmatch(str(chat_id).strip()))


def extract_gemini_chat_id(url: str | None) -> str | None:
    """Extract a conversation chat_id from https://gemini.google.com/app/<chat_id>."""
    if not url:
        return None
    m = _GEMINI_CHAT_URL_RE.match(str(url).strip())
    return m.group(1) if m else None


@dataclass(slots=True)
class DiscoveredModel:
    label: str


@dataclass(slots=True)
class AccountCapabilities:
    models: list[DiscoveredModel] = field(default_factory=list)
    active_model: str | None = None
    account_email: str | None = None


@dataclass(frozen=True, slots=True)
class CDPSelection:
    model_label: str
    mode: ModelSelectionMode
    reason: str


def is_valid_custom_model_input(query: str | None) -> bool:
    """Return True when query is a non-empty pure ASCII alphanumeric identifier."""
    return bool(query and _ALNUM_CUSTOM_MODEL_RE.fullmatch(query.strip()))


def normalize_model_token(text: str | None) -> str:
    """Strip spaces/punctuation and lowercase for resilient model name matching."""
    return "".join(ch.lower() for ch in str(text or "") if ch.isalnum())


def match_custom_model_label(query: str, candidates: list[str]) -> str | None:
    """Match a user's normalized model query (e.g. 'helium', '4carbon', 'Carbon') to a live label."""
    q_norm = normalize_model_token(query)
    if not q_norm:
        return None
    cleaned = [c.strip() for c in candidates if str(c or "").strip()]
    if not cleaned:
        return None

    # 1. Exact normalized match (e.g. '4carbon' -> '4 Carbon', 'HELIUM' -> 'Helium')
    for cand in cleaned:
        if normalize_model_token(cand) == q_norm:
            return cand

    # 2. Word-token match (e.g. 'Carbon' -> '4 Carbon')
    token_hits: list[tuple[int, int, str]] = []
    for idx, cand in enumerate(cleaned):
        tokens = [t.lower() for t in re.split(r"[^A-Za-z0-9\u4e00-\u9fff]+", cand) if t]
        if q_norm in tokens:
            token_hits.append((len(normalize_model_token(cand)), idx, cand))
    if token_hits:
        token_hits.sort()
        return token_hits[0][2]

    # 3. Substring normalized match (shortest normalized candidate wins)
    sub_hits: list[tuple[int, int, str]] = []
    for idx, cand in enumerate(cleaned):
        c_norm = normalize_model_token(cand)
        if q_norm in c_norm:
            sub_hits.append((len(c_norm), idx, cand))
    if sub_hits:
        sub_hits.sort()
        return sub_hits[0][2]
    return None


def classify_and_select_model(
    capabilities: AccountCapabilities,
    *,
    mode: ModelSelectionMode = "auto",
    task_weight: str = "deep",
    custom_model_label: str | None = None,
) -> CDPSelection:
    """Resolve explicit Custom model match or weighted Auto fallback from capabilities."""
    if not capabilities.models:
        raise ValueError("No live Gemini Web models discovered for this account.")

    labels = [m.label for m in capabilities.models]
    if mode == "custom":
        if not custom_model_label:
            raise ValueError("Custom mode requires an explicit custom_model_label.")
        matched = match_custom_model_label(custom_model_label, labels)
        if matched is None:
            raise ValueError(
                f"Requested custom model {custom_model_label!r} not exposed by account DOM."
            )
        return CDPSelection(
            model_label=matched,
            mode="custom",
            reason="Explicit user Custom selection.",
        )

    hints = _FAST_MODEL_HINTS if task_weight == "fast" else _DEEP_MODEL_HINTS
    best_model = max(
        capabilities.models,
        key=lambda m: sum(1 for h in hints if h in m.label.lower()),
    )
    return CDPSelection(
        model_label=best_model.label,
        mode="auto",
        reason=f"Auto ({task_weight}) model classification.",
    )


async def wait_for_cdp_debugger_url(
    cdp_port: int,
    *,
    host: str = "127.0.0.1",
    timeout_s: float = 15.0,
    poll_interval_s: float = 0.2,
    transport: httpx.AsyncBaseTransport | None = None,
) -> str:
    """Poll http://127.0.0.1:<port>/json/version until Chromium exposes webSocketDebuggerUrl."""
    endpoint = f"http://{host}:{int(cdp_port)}/json/version"
    deadline = time.monotonic() + max(0.5, float(timeout_s))
    last_err = ""
    async with httpx.AsyncClient(timeout=2.0, trust_env=False, transport=transport) as client:
        while True:
            try:
                resp = await client.get(endpoint)
                if resp.status_code == 200:
                    data = resp.json()
                    ws_url = data.get("webSocketDebuggerUrl") if isinstance(data, dict) else None
                    if isinstance(ws_url, str) and ws_url.startswith(("ws://", "wss://")):
                        return ws_url
                    last_err = f"Missing webSocketDebuggerUrl in {endpoint} response."
                else:
                    last_err = f"HTTP {resp.status_code} from {endpoint}"
            except (httpx.HTTPError, ValueError) as exc:
                last_err = str(exc)
            if time.monotonic() >= deadline:
                raise TimeoutError(
                    f"Timed out waiting for Chromium CDP endpoint {endpoint}: {last_err}"
                )
            await asyncio.sleep(poll_interval_s)


async def list_cdp_http_targets(
    cdp_port: int,
    *,
    host: str = "127.0.0.1",
    transport: httpx.AsyncBaseTransport | None = None,
) -> list[dict[str, Any]]:
    """Query http://127.0.0.1:<port>/json/list for open page targets (trust_env=False)."""
    endpoint = f"http://{host}:{int(cdp_port)}/json/list"
    async with httpx.AsyncClient(timeout=3.0, trust_env=False, transport=transport) as client:
        resp = await client.get(endpoint)
        resp.raise_for_status()
        data = resp.json()
        return list(data) if isinstance(data, list) else []


CommandHandler = Callable[[str, dict[str, Any] | None], Awaitable[dict[str, Any]]]


class CDPClient:
    """Minimal async CDP client over websockets with flattened Page Session routing."""

    def __init__(
        self,
        ws_url: str,
        *,
        command_handler: CommandHandler | None = None,
    ) -> None:
        self.ws_url = ws_url
        self._handler = command_handler
        self._ws: Any = None
        self._msg_id = 0
        self._lock = asyncio.Lock()
        self._default_session_id: str | None = None
        self._target_sessions: dict[str, str] = {}

    def _effective_session(self, session_id: str | None) -> str | None:
        return session_id if session_id is not None else self._default_session_id

    async def connect(self) -> None:
        if self._handler is not None:
            return
        import websockets

        self._ws = await websockets.connect(self.ws_url, max_size=8 * 1024 * 1024)

    async def send(
        self,
        method: str,
        params: dict[str, Any] | None = None,
        *,
        session_id: str | None = None,
    ) -> dict[str, Any]:
        if self._handler is not None:
            return await self._handler(method, params)
        if self._ws is None:
            await self.connect()
        assert self._ws is not None
        async with self._lock:
            self._msg_id += 1
            cid = self._msg_id
            payload: dict[str, Any] = {"id": cid, "method": method}
            if params:
                payload["params"] = params
            if session_id:
                payload["sessionId"] = session_id
            await self._ws.send(json.dumps(payload, ensure_ascii=True))
            while True:
                raw = await self._ws.recv()
                msg = json.loads(raw)
                if msg.get("id") == cid:
                    if "error" in msg:
                        raise RuntimeError(f"CDP error for {method}: {msg['error']}")
                    return dict(msg.get("result") or {})

    async def attach_to_target(self, target_id: str) -> str | None:
        """Attach to a tab target with flatten=True and cache its CDP Page sessionId."""
        if target_id in self._target_sessions:
            return self._target_sessions[target_id]
        res = await self.send(
            "Target.attachToTarget",
            {"targetId": target_id, "flatten": True},
        )
        sid = res.get("sessionId")
        if isinstance(sid, str) and sid:
            self._target_sessions[target_id] = sid
            if self._default_session_id is None:
                self._default_session_id = sid
            return sid
        return None

    async def activate_target(self, target_id: str) -> None:
        """Bring target tab to active focus inside its isolated browser window."""
        if not target_id:
            return
        with contextlib.suppress(Exception):
            await self.send("Target.activateTarget", {"targetId": target_id})

    async def ensure_page_session(self, target_id: str | None = None) -> str | None:
        """Ensure an active flattened Page session exists, never attaching dirty /app/<id> tabs."""
        if target_id:
            return await self.attach_to_target(target_id)
        if self._default_session_id is not None:
            return self._default_session_id
        targets = await self.list_targets()
        pages = [t for t in targets if t.get("type") == "page" and t.get("targetId")]
        if not pages:
            return None

        def _is_dirty_history(u: str) -> bool:
            low = u.lower().split("?", 1)[0].split("#", 1)[0].rstrip("/")
            return "gemini.google.com/app/" in low

        clean_gemini = [
            t
            for t in pages
            if "gemini.google.com" in str(t.get("url") or "").lower()
            and not _is_dirty_history(str(t.get("url") or ""))
        ]
        if clean_gemini:
            return await self.attach_to_target(str(clean_gemini[0]["targetId"]))
        non_dirty = [t for t in pages if not _is_dirty_history(str(t.get("url") or ""))]
        if non_dirty:
            return await self.attach_to_target(str(non_dirty[0]["targetId"]))
        new_tid = await self.create_tab("https://gemini.google.com/app")
        if new_tid:
            return await self.attach_to_target(new_tid)
        return None

    async def evaluate_js(self, expression: str, *, session_id: str | None = None) -> Any:
        sid = self._effective_session(session_id)
        res = await self.send(
            "Runtime.evaluate",
            {"expression": expression, "returnByValue": True, "awaitPromise": True},
            session_id=sid,
        )
        return (res.get("result") or {}).get("value")

    async def install_visibility_lock(self, *, session_id: str | None = None) -> None:
        sid = self._effective_session(session_id)
        await self.send("Page.enable", session_id=sid)
        await self.send(
            "Page.addScriptToEvaluateOnNewDocument",
            {"source": VISIBILITY_OVERRIDE_JS},
            session_id=sid,
        )
        await self.evaluate_js(VISIBILITY_OVERRIDE_JS, session_id=sid)

    async def prepare_session_mode(
        self,
        *,
        execution_mode: str = "chat",
        temporary_chat: bool = True,
        session_id: str | None = None,
    ) -> dict[str, Any]:
        """Silently activate Temporary Chat (for chat mode) and align Chat/Task mode switch."""
        sid = self._effective_session(session_id)
        mode = "task" if str(execution_mode or "chat").strip().lower() == "task" else "chat"
        want_temp = bool(temporary_chat and mode == "chat")
        mode_json = json.dumps(mode, ensure_ascii=True)
        temp_json = json.dumps(want_temp, ensure_ascii=True)
        js = (
            "(async () => {"
            "  const sleep = (ms) => new Promise((r) => setTimeout(r, ms));"
            f"  const wantMode = {mode_json};"
            f"  const wantTemp = {temp_json};"
            "  const attrBlob = (el) => ["
            "    el.getAttribute?.('aria-label') || '',"
            "    el.getAttribute?.('data-test-id') || '',"
            "    el.getAttribute?.('mattooltip') || '',"
            "    el.getAttribute?.('data-mat-tooltip') || '',"
            "    el.getAttribute?.('title') || '',"
            "    (el.innerText || '').trim().split('\\n')[0] || ''"
            "  ].join(' ').trim();"
            "  const isActive = (el) => Boolean("
            "    el.getAttribute?.('aria-pressed') === 'true' ||"
            "    el.getAttribute?.('aria-selected') === 'true' ||"
            "    el.getAttribute?.('aria-checked') === 'true' ||"
            "    el.classList?.contains('active') ||"
            "    el.classList?.contains('selected')"
            "  );"
            "  let tempState = 'skipped';"
            "  if (wantTemp) {"
            "    const TEMP_RE = /temporary\\s*chat|temp[-_]?chat|临时对话|临时聊天/i;"
            "    const alreadyBanner = Boolean(document.querySelector("
            "      '[data-test-id*=\"temp-chat-banner\"], [data-test-id*=\"temporary-chat-active\"]'"
            "    ));"
            "    const candidates = Array.from(document.querySelectorAll("
            "      'button, [role=\"button\"], [role=\"menuitem\"], [data-test-id*=\"temp\"], [mattooltip]'"
            "    ));"
            "    const btn = candidates.find((el) => {"
            "      if (el.tagName === 'A' && /^https?:/i.test(el.getAttribute('href') || '')) return false;"
            "      return TEMP_RE.test(attrBlob(el));"
            "    });"
            "    if (alreadyBanner || (btn && isActive(btn))) {"
            "      tempState = 'already_active';"
            "    } else if (btn && typeof btn.click === 'function') {"
            "      btn.click();"
            "      tempState = 'activated';"
            "      await sleep(200);"
            "    } else {"
            "      tempState = 'unavailable';"
            "    }"
            "  }"
            "  let modeSwitched = false;"
            "  const CHAT_RE = /^(chat|对话|聊天|对话模式)$/i;"
            "  const TASK_RE = /^(task|tasks|任务|任务模式)$/i;"
            "  const findModeSwitches = () => {"
            "    const switches = Array.from(document.querySelectorAll("
            "      'button, [role=\"tab\"], [role=\"radio\"], [data-test-id*=\"mode\"]'"
            "    )).filter((el) => !el.closest('nav, [role=\"navigation\"]'));"
            "    const cEl = switches.find((el) => {"
            "      const t = (el.innerText || el.getAttribute?.('aria-label') || '').trim();"
            "      const tid = (el.getAttribute?.('data-test-id') || '').toLowerCase();"
            "      return CHAT_RE.test(t) || /\\bchat[-_\\s]?mode\\b/.test(tid + ' ' + t.toLowerCase());"
            "    });"
            "    const tEl = switches.find((el) => {"
            "      const t = (el.innerText || el.getAttribute?.('aria-label') || '').trim();"
            "      const tid = (el.getAttribute?.('data-test-id') || '').toLowerCase();"
            "      return TASK_RE.test(t) || /\\btask[-_\\s]?mode\\b/.test(tid + ' ' + t.toLowerCase());"
            "    });"
            "    return { cEl, tEl };"
            "  };"
            "  let { cEl: chatEl, tEl: taskEl } = findModeSwitches();"
            "  if (!chatEl && !taskEl) {"
            "    const dl = Date.now() + 3000;"
            "    while (Date.now() < dl && !chatEl && !taskEl) {"
            "      await sleep(150);"
            "      ({ cEl: chatEl, tEl: taskEl } = findModeSwitches());"
            "    }"
            "  }"
            "  if (chatEl || taskEl) {"
            "    const targetEl = wantMode === 'task' ? taskEl : chatEl;"
            "    if (targetEl && !isActive(targetEl) && typeof targetEl.click === 'function') {"
            "      targetEl.click();"
            "      modeSwitched = true;"
            "      await sleep(180);"
            "    }"
            "  }"
            "  return { ok: true, execution_mode: wantMode, temporary_chat: tempState, mode_switched: modeSwitched };"
            "})()"
        )
        raw = await self.evaluate_js(js, session_id=sid)
        if isinstance(raw, dict):
            return raw
        return {
            "ok": bool(raw),
            "execution_mode": mode,
            "temporary_chat": "activated" if want_temp else "skipped",
            "mode_switched": False,
        }

    async def discover_account_models(self, *, session_id: str | None = None) -> AccountCapabilities:
        """Query the live Gemini Web DOM model picker (opening menu briefly if closed)."""
        sid = self._effective_session(session_id)
        js = (
            "(async () => {"
            "  const sleep = (ms) => new Promise((r) => setTimeout(r, ms));"
            "  const menuSel = 'gem-menu-item[data-test-id^=\"bard-mode-option-\"], "
            "[data-test-id^=\"bard-mode-option-\"], [role=\"menuitemradio\"], [role=\"option\"], "
            "[data-test-id*=\"model\"], [data-model-option]';"
            "  const fallbackMenuSel = '.mat-mdc-menu-item, [role=\"menuitem\"]';"
            "  const triggerSel = 'bard-mode-switcher button, [data-test-id*=\"bard-mode-menu\"], "
            "button[aria-label*=\"model\" i], button[aria-label*=\"模型\"]';"
            "  const TRIGGER_HINT_RE = /gemini|flash|pro|ultra|thinking|helium|carbon|neon|fast|deep|2\\.|3\\.|4\\.|模型|模式|推理|思考/i;"
            "  const BAD_LABELS = new Set(['upload', 'push_pin', 'edit', 'delete', 'share', 'more_vert', "
            "'mark_chat_unread', 'report', 'flag', 'content_copy', 'thumb_up', 'thumb_down', 'close', 'settings']);"
            "  const MODEL_NAME_RE = /gemini|flash|pro|ultra|thinking|helium|carbon|neon|2\\.|3\\.|4\\./i;"
            "  const LABEL_HINT_RE = /gemini|flash|pro|ultra|thinking|helium|carbon|neon|fast|deep|2\\.|3\\.|4\\.|推理|快速|思考|高级|模型/i;"
            "  const IGNORE_BADGE_RE = /^(new|新|beta|preview|实验)$/i;"
            "  const extractLabel = (el) => {"
            "    const raw = (el.innerText || el.getAttribute?.('aria-label') || '').trim();"
            "    const lines = raw.split(/\\r?\\n/).map((s) => s.trim()).filter((s) => s && !IGNORE_BADGE_RE.test(s));"
            "    if (!lines.length) return '';"
            "    return lines.find((ln) => MODEL_NAME_RE.test(ln)) || lines.find((ln) => LABEL_HINT_RE.test(ln)) || lines[0];"
            "  };"
            "  const isUploaderOrNav = (el) => {"
            "    const tid = (el.getAttribute?.('data-test-id') || '').toLowerCase();"
            "    if (tid.includes('uploader') || tid.includes('upload')) return true;"
            "    return Boolean(el.closest?.('nav, [role=\"navigation\"]'));"
            "  };"
            "  const findTrigger = () => Array.from(document.querySelectorAll(triggerSel)).find((b) => {"
            "    if (b.closest('[role=\"menu\"], nav, [role=\"navigation\"]')) return false;"
            "    if (b.getAttribute('role') === 'menuitem' || b.getAttribute('role') === 'menuitemradio') return false;"
            "    const txt = ((b.innerText || '') + ' ' + (b.getAttribute('aria-label') || '')).trim();"
            "    return TRIGGER_HINT_RE.test(txt) || Boolean(b.closest('bard-mode-switcher'));"
            "  });"
            "  let openedTrigger = null;"
            "  let items = Array.from(document.querySelectorAll(menuSel)).filter((el) => !isUploaderOrNav(el));"
            "  if (!items.length) {"
            "    let trigger = findTrigger();"
            "    if (!trigger) {"
            "      const tDl = Date.now() + 3000;"
            "      while (Date.now() < tDl && !trigger) { await sleep(150); trigger = findTrigger(); }"
            "    }"
            "    if (trigger && typeof trigger.click === 'function') {"
            "      if (trigger.getAttribute?.('aria-expanded') !== 'true') {"
            "        trigger.click();"
            "        openedTrigger = trigger;"
            "      }"
            "      const iDl = Date.now() + 1200;"
            "      while (Date.now() < iDl) {"
            "        await sleep(120);"
            "        items = Array.from(document.querySelectorAll(menuSel)).filter((el) => !isUploaderOrNav(el));"
            "        if (items.length) break;"
            "      }"
            "      if (!items.length) {"
            "        items = Array.from(document.querySelectorAll(fallbackMenuSel)).filter((el) => !isUploaderOrNav(el));"
            "      }"
            "    }"
            "  }"
            "  const seen = new Set();"
            "  const models = [];"
            "  for (const el of items) {"
            "    const rawLabel = extractLabel(el);"
            "    if (!rawLabel || rawLabel.length > 80 || seen.has(rawLabel.toLowerCase())) continue;"
            "    const low = rawLabel.toLowerCase();"
            "    if (BAD_LABELS.has(low)) continue;"
            "    if (!/[a-z\\u4e00-\\u9fff]/.test(low) && !/[\\u4e00-\\u9fff]/.test(rawLabel)) continue;"
            "    if (!LABEL_HINT_RE.test(rawLabel)) continue;"
            "    seen.add(low);"
            "    models.push({ label: rawLabel });"
            "  }"
            "  const activeModel = document.querySelector('[data-active-model], bard-mode-switcher button')?.textContent?.trim() || null;"
            "  const acctEl = document.querySelector('a[aria-label*=\"@\"], button[aria-label*=\"@\"]');"
            "  const acctLabel = acctEl ? (acctEl.getAttribute('aria-label') || '') : '';"
            "  const em = acctLabel.match(/[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\\.[A-Za-z]{2,}/);"
            "  if (openedTrigger) {"
            "    if (openedTrigger.getAttribute?.('aria-expanded') === 'true' && typeof openedTrigger.click === 'function') {"
            "      openedTrigger.click();"
            "    } else {"
            "      document.dispatchEvent(new KeyboardEvent('keydown', { key: 'Escape', bubbles: true }));"
            "    }"
            "  }"
            "  return { models, active_model: activeModel, account_email: em ? em[0] : null };"
            "})()"
        )
        raw = await self.evaluate_js(js, session_id=sid) or {}
        if not isinstance(raw, dict):
            raw = {}
        models = [
            DiscoveredModel(label=str(m.get("label", "")).strip())
            for m in (raw.get("models") or [])
            if isinstance(m, dict) and str(m.get("label", "")).strip()
        ]
        return AccountCapabilities(
            models=models,
            active_model=raw.get("active_model"),
            account_email=raw.get("account_email"),
        )

    async def select_model(
        self,
        model_label: str,
        *,
        session_id: str | None = None,
    ) -> bool:
        """Click the matched model option in the live Gemini Web DOM and close the menu."""
        sid = self._effective_session(session_id)
        norm_target = normalize_model_token(model_label)
        m_json = json.dumps(norm_target, ensure_ascii=True)
        js = (
            "(async () => {"
            "  const sleep = (ms) => new Promise((r) => setTimeout(r, ms));"
            f"  const targetNorm = {m_json};"
            "  if (!targetNorm) return false;"
            "  const norm = (s) => String(s || '').toLowerCase().replace(/[^a-z0-9\\u4e00-\\u9fff]/g, '');"
            "  const menuSel = 'gem-menu-item[data-test-id^=\"bard-mode-option-\"], "
            "[data-test-id^=\"bard-mode-option-\"], [role=\"menuitemradio\"], [role=\"option\"], "
            "[data-test-id*=\"model\"], [data-model-option]';"
            "  const fallbackMenuSel = '.mat-mdc-menu-item, [role=\"menuitem\"]';"
            "  const triggerSel = 'bard-mode-switcher button, [data-test-id*=\"bard-mode-menu\"], "
            "button[aria-label*=\"model\" i], button[aria-label*=\"模型\"]';"
            "  const isUploaderOrNav = (el) => {"
            "    const tid = (el.getAttribute?.('data-test-id') || '').toLowerCase();"
            "    if (tid.includes('uploader') || tid.includes('upload')) return true;"
            "    return Boolean(el.closest?.('nav, [role=\"navigation\"]'));"
            "  };"
            "  const findTrigger = () => Array.from(document.querySelectorAll(triggerSel)).find("
            "    (b) => !b.closest('[role=\"menu\"], nav, [role=\"navigation\"]')"
            "  );"
            "  let openedTrigger = null;"
            "  let opts = Array.from(document.querySelectorAll(menuSel)).filter((el) => !isUploaderOrNav(el));"
            "  if (!opts.length) {"
            "    let trigger = findTrigger();"
            "    if (!trigger) {"
            "      const tDl = Date.now() + 3000;"
            "      while (Date.now() < tDl && !trigger) { await sleep(150); trigger = findTrigger(); }"
            "    }"
            "    if (trigger && typeof trigger.click === 'function') {"
            "      if (trigger.getAttribute?.('aria-expanded') !== 'true') {"
            "        trigger.click(); openedTrigger = trigger;"
            "      }"
            "      const iDl = Date.now() + 1200;"
            "      while (Date.now() < iDl) {"
            "        await sleep(120);"
            "        opts = Array.from(document.querySelectorAll(menuSel)).filter((el) => !isUploaderOrNav(el));"
            "        if (opts.length) break;"
            "      }"
            "      if (!opts.length) {"
            "        opts = Array.from(document.querySelectorAll(fallbackMenuSel)).filter((el) => !isUploaderOrNav(el));"
            "      }"
            "    }"
            "  }"
            "  const matchesOption = (el) => {"
            "    const raw = (el.innerText || el.getAttribute?.('aria-label') || '').trim();"
            "    const lines = raw.split(/\\r?\\n/).map((s) => norm(s)).filter(Boolean);"
            "    if (lines.some((n) => n === targetNorm)) return true;"
            "    const whole = norm(raw);"
            "    return Boolean(lines.some((n) => n.includes(targetNorm)) || (whole && whole.includes(targetNorm)));"
            "  };"
            "  const hit = opts.find(matchesOption);"
            "  if (!hit) {"
            "    if (openedTrigger) {"
            "      if (openedTrigger.getAttribute?.('aria-expanded') === 'true' && typeof openedTrigger.click === 'function') {"
            "        openedTrigger.click();"
            "      } else {"
            "        document.dispatchEvent(new KeyboardEvent('keydown', { key: 'Escape', bubbles: true }));"
            "      }"
            "    }"
            "    return false;"
            "  }"
            "  hit.click();"
            "  await sleep(150);"
            "  if (openedTrigger && openedTrigger.getAttribute?.('aria-expanded') === 'true' && typeof openedTrigger.click === 'function') {"
            "    openedTrigger.click();"
            "  } else {"
            "    document.dispatchEvent(new KeyboardEvent('keydown', { key: 'Escape', bubbles: true }));"
            "  }"
            "  return true;"
            "})()"
        )
        return bool(await self.evaluate_js(js, session_id=sid))

    async def apply_custom_model(
        self,
        query: str,
        *,
        session_id: str | None = None,
    ) -> dict[str, Any]:
        """Silently discover candidates, normalize-match query, and click if matched."""
        cleaned = (query or "").strip()
        if not is_valid_custom_model_input(cleaned):
            raise ValueError("Custom 模型名称仅允许包含英文字母与数字（如 Helium、4Carbon）。")
        sid = self._effective_session(session_id)
        caps = await self.discover_account_models(session_id=sid)
        candidates = [m.label for m in caps.models]
        matched = match_custom_model_label(cleaned, candidates)
        if matched is None:
            return {
                "ok": False,
                "matched_label": None,
                "candidates": candidates,
                "account_email": caps.account_email,
            }
        clicked = await self.select_model(matched, session_id=sid)
        return {
            "ok": clicked,
            "matched_label": matched if clicked else None,
            "candidates": candidates,
            "account_email": caps.account_email,
        }

    @staticmethod
    def _composer_insert_and_send_js(text: str) -> str:
        text_json = json.dumps(text, ensure_ascii=True)
        return (
            "(async () => {"
            "  const sleep = (ms) => new Promise((r) => setTimeout(r, ms));"
            "  const box = document.querySelector("
            "    'rich-textarea [contenteditable=\"true\"], div[contenteditable=\"true\"][role=\"textbox\"], .ql-editor[contenteditable=\"true\"], textarea'"
            "  );"
            "  if (!box) return false;"
            "  box.focus();"
            f"  const text = {text_json};"
            "  let inserted = false;"
            "  try {"
            "    document.execCommand('selectAll');"
            "    inserted = Boolean(document.execCommand('insertText', false, text));"
            "  } catch (_) { inserted = false; }"
            "  if (!inserted || (('value' in box) && box.value !== text)) {"
            "    if ('value' in box) { box.value = text; } else { box.innerText = text; }"
            "    box.dispatchEvent(new InputEvent('input', {bubbles: true, data: text}));"
            "  }"
            "  await sleep(120);"
            "  const sendSel = 'button[aria-label=\"Send\" i], button[aria-label=\"Send message\" i], "
            "button[aria-label=\"发送\"], button[aria-label=\"发送消息\"], button.send-button, "
            "button[data-test-id*=\"send\"]';"
            "  const findSendBtn = () => {"
            "    const scope = box.closest?.('input-area-v2, .input-area-container, .input-area, "
            ".text-input-field, form, [class*=\"input-area\"]') || null;"
            "    const roots = scope ? [scope, document] : [document];"
            "    for (const root of roots) {"
            "      const hit = Array.from(root.querySelectorAll(sendSel)).find((btn) => {"
            "        if (btn.closest?.('nav, [role=\"navigation\"], bard-sidenav')) return false;"
            "        const aria = (btn.getAttribute?.('aria-label') || '').trim();"
            "        if (/更多选项|more options/i.test(aria)) return false;"
            "        if (btn.classList?.contains('mat-mdc-menu-trigger')) return false;"
            "        return true;"
            "      });"
            "      if (hit) return hit;"
            "    }"
            "    return null;"
            "  };"
            "  const sendBtn = findSendBtn();"
            "  if (sendBtn && !sendBtn.disabled) {"
            "    sendBtn.click();"
            "  } else {"
            "    box.dispatchEvent(new KeyboardEvent('keydown', {key: 'Enter', code: 'Enter', bubbles: true}));"
            "  }"
            "  return true;"
            "})()"
        )

    @staticmethod
    def _composer_mention_and_send_js(
        app_name: str,
        suffix_text: str,
        fallback_full_text: str,
        *,
        skip_prefix_insert: bool = False,
    ) -> str:
        """Instantiate Connected App @Mention Chip via autocomplete popup, then append task trigger."""
        app_json = json.dumps(app_name, ensure_ascii=True)
        suffix_json = json.dumps(suffix_text, ensure_ascii=True)
        full_json = json.dumps(fallback_full_text, ensure_ascii=True)
        skip_json = json.dumps(bool(skip_prefix_insert), ensure_ascii=True)
        return (
            "(async () => {"
            "  const sleep = (ms) => new Promise((r) => setTimeout(r, ms));"
            "  const box = document.querySelector("
            "    'rich-textarea [contenteditable=\"true\"], div[contenteditable=\"true\"][role=\"textbox\"], .ql-editor[contenteditable=\"true\"], textarea'"
            "  );"
            "  if (!box) return false;"
            f"  const appName = {app_json};"
            f"  const suffix = {suffix_json};"
            f"  const text = {full_json};"
            f"  const skipPrefix = {skip_json};"
            "  const prefix = '@' + appName;"
            "  box.focus();"
            "  if (!skipPrefix) {"
            "    try { document.execCommand('selectAll'); document.execCommand('delete'); } catch (_) {}"
            "    if ('value' in box) { box.value = ''; } else if ((box.innerText || '').trim()) { box.innerText = ''; }"
            "    let prefixOk = false;"
            "    try { prefixOk = Boolean(document.execCommand('insertText', false, prefix)); } catch (_) { prefixOk = false; }"
            "    if (!prefixOk || (('value' in box) && box.value !== prefix)) {"
            "      if ('value' in box) { box.value = prefix; } else { box.innerText = prefix; }"
            "    }"
            "    try {"
            "      box.dispatchEvent(new InputEvent('input', {bubbles: true, inputType: 'insertText', data: prefix}));"
            "    } catch (_) {}"
            "  }"
            "  const popupSel = '[role=\"listbox\"] [role=\"option\"], .mat-mdc-option, "
            ".at-mentions-v2-item, .cdk-overlay-pane [role=\"option\"], .cdk-overlay-pane [role=\"menuitem\"], "
            "[data-test-id*=\"mention\"] [role=\"option\"]';"
            "  const lowApp = appName.toLowerCase();"
            "  let candidate = null;"
            "  const deadline = Date.now() + 1200;"
            "  while (Date.now() < deadline) {"
            "    const opts = Array.from(document.querySelectorAll(popupSel));"
            "    candidate = opts.find((el) => {"
            "      if (el === box || (typeof box.contains === 'function' && box.contains(el))) return false;"
            "      const label = ((el.innerText || '') + ' ' + (el.getAttribute?.('aria-label') || '')).toLowerCase();"
            "      return label.includes(lowApp);"
            "    }) || null;"
            "    if (candidate) break;"
            "    await sleep(100);"
            "  }"
            "  if (candidate && typeof candidate.click === 'function') {"
            "    candidate.click();"
            "    await sleep(100);"
            "    box.focus();"
            "    try {"
            "      const sel = window.getSelection?.();"
            "      if (sel && typeof sel.selectAllChildren === 'function' && !('value' in box)) {"
            "        sel.selectAllChildren(box);"
            "        sel.collapseToEnd();"
            "      }"
            "    } catch (_) {}"
            "    let appended = false;"
            "    try { appended = Boolean(document.execCommand('insertText', false, suffix)); } catch (_) { appended = false; }"
            "    if (!appended) {"
            "      if ('value' in box) {"
            "        box.value = (box.value || prefix) + suffix;"
            "      } else if (typeof box.appendChild === 'function' && typeof document.createTextNode === 'function') {"
            "        box.appendChild(document.createTextNode(suffix));"
            "      }"
            "      try { box.dispatchEvent(new InputEvent('input', {bubbles: true, data: suffix})); } catch (_) {}"
            "    }"
            "  } else {"
            "    box.focus();"
            "    let inserted = false;"
            "    try {"
            "      document.execCommand('selectAll');"
            "      inserted = Boolean(document.execCommand('insertText', false, text));"
            "    } catch (_) { inserted = false; }"
            "    if (!inserted || (('value' in box) && box.value !== text)) {"
            "      if ('value' in box) { box.value = text; } else { box.innerText = text; }"
            "      try { box.dispatchEvent(new InputEvent('input', {bubbles: true, data: text})); } catch (_) {}"
            "    }"
            "  }"
            "  await sleep(120);"
            "  const sendSel = 'button[aria-label=\"Send\" i], button[aria-label=\"Send message\" i], "
            "button[aria-label=\"发送\"], button[aria-label=\"发送消息\"], button.send-button, "
            "button[data-test-id*=\"send\"]';"
            "  const findSendBtn = () => {"
            "    const scope = box.closest?.('input-area-v2, .input-area-container, .input-area, "
            ".text-input-field, form, [class*=\"input-area\"]') || null;"
            "    const roots = scope ? [scope, document] : [document];"
            "    for (const root of roots) {"
            "      const hit = Array.from(root.querySelectorAll(sendSel)).find((btn) => {"
            "        if (btn.closest?.('nav, [role=\"navigation\"], bard-sidenav')) return false;"
            "        const aria = (btn.getAttribute?.('aria-label') || '').trim();"
            "        if (/更多选项|more options/i.test(aria)) return false;"
            "        if (btn.classList?.contains('mat-mdc-menu-trigger')) return false;"
            "        return true;"
            "      });"
            "      if (hit) return hit;"
            "    }"
            "    return null;"
            "  };"
            "  const sendBtn = findSendBtn();"
            "  if (sendBtn && !sendBtn.disabled) {"
            "    sendBtn.click();"
            "  } else {"
            "    box.dispatchEvent(new KeyboardEvent('keydown', {key: 'Enter', code: 'Enter', bubbles: true}));"
            "  }"
            "  const genSel = 'button[aria-label*=\"Stop\" i], button[aria-label*=\"停止\"], "
            "[data-generating=\"true\"], [aria-busy=\"true\"], mat-progress-spinner, .stop-icon, [data-test-id*=\"stop\"]';"
            "  const isActiveGen = () => Array.from(document.querySelectorAll(genSel)).some((el) => {"
            "    const tid = (el.getAttribute?.('data-test-id') || '').toLowerCase();"
            "    if (tid === 'loading-content-spinner' || tid.includes('loading-content')) return false;"
            "    if (el.closest?.('nav, [role=\"navigation\"], bard-sidenav, .sidenav, [data-test-id*=\"sidenav\"]')) return false;"
            "    const aria = (el.getAttribute?.('aria-label') || '').toLowerCase();"
            "    if ((el.tagName === 'MAT-PROGRESS-SPINNER' || el.getAttribute?.('aria-busy') === 'true') && /加载|loading|gem|对话|history|recent/.test(aria)) return false;"
            "    return true;"
            "  });"
            "  for (let i = 0; i < 4; i++) {"
            "    if (isActiveGen()) break;"
            "    const rem = ('value' in box) ? (box.value || '') : (box.innerText || '');"
            "    if (!rem.trim()) break;"
            "    await sleep(80);"
            "  }"
            "  return true;"
            "})()"
        )

    async def _type_mention_via_cdp_keys(
        self,
        app_name: str,
        *,
        session_id: str | None = None,
    ) -> bool:
        """Type @<app_name> via real CDP key events so Gemini's at-mentions-v2 popup opens."""
        if self._handler is not None or self._ws is None:
            return False
        focused = await self.evaluate_js(
            "(() => {"
            "  const box = document.querySelector("
            "    'rich-textarea [contenteditable=\"true\"], div[contenteditable=\"true\"][role=\"textbox\"], .ql-editor[contenteditable=\"true\"], textarea'"
            "  );"
            "  if (!box) return false;"
            "  box.focus();"
            "  try { document.execCommand('selectAll'); document.execCommand('delete'); } catch (_) {}"
            "  if ('value' in box) { box.value = ''; } else if ((box.innerText || '').trim()) { box.innerText = ''; }"
            "  return true;"
            "})()",
            session_id=session_id,
        )
        if not focused:
            return False
        text = f"@{app_name}"
        for ch in text:
            down: dict[str, Any] = {"type": "keyDown", "key": ch, "text": ch}
            up: dict[str, Any] = {"type": "keyUp", "key": ch}
            if ch == "@":
                down["code"] = "Digit2"
                down["modifiers"] = 8
                up["code"] = "Digit2"
                up["modifiers"] = 8
            await self.send("Input.dispatchKeyEvent", down, session_id=session_id)
            await self.send("Input.dispatchKeyEvent", up, session_id=session_id)
        await asyncio.sleep(0.5)
        return True

    async def inject_task_trigger(
        self,
        capsule: TaskCapsule,
        *,
        app_name: str = "GemBridge",
        session_id: str | None = None,
    ) -> str:
        """Instantiate @GemBridge Mention Chip and submit the short Task Capsule trigger."""
        sid = self._effective_session(session_id)
        trigger = capsule.short_trigger(app_name)
        typed_live = await self._type_mention_via_cdp_keys(app_name, session_id=sid)
        js = self._composer_mention_and_send_js(
            app_name,
            capsule.short_trigger_suffix(),
            trigger,
            skip_prefix_insert=typed_live,
        )
        await self.evaluate_js(js, session_id=sid)
        return trigger

    async def inject_handoff_trigger(
        self,
        capsule: TaskCapsule,
        *,
        app_name: str = "GemBridge",
        session_id: str | None = None,
    ) -> str:
        """Instantiate @GemBridge Mention Chip and submit the Fresh-Tab Baton Handoff trigger."""
        sid = self._effective_session(session_id)
        trigger = capsule.handoff_trigger(app_name)
        typed_live = await self._type_mention_via_cdp_keys(app_name, session_id=sid)
        js = self._composer_mention_and_send_js(
            app_name,
            capsule.handoff_trigger_suffix(),
            trigger,
            skip_prefix_insert=typed_live,
        )
        await self.evaluate_js(js, session_id=sid)
        return trigger

    async def is_blank_conversation_page(self, *, session_id: str | None = None) -> bool:
        """Return False only if DOM clearly contains existing chat turns or non-blank history URL."""
        sid = self._effective_session(session_id)
        js = (
            "(() => {"
            "  const p = (location.pathname || '').replace(/\\/+$/, '');"
            "  if (p && p !== '/app' && !/^\\/u\\/\\d+\\/app$/.test(p)) return 'dirty';"
            "  const hasTurns = Boolean(document.querySelector("
            "    'user-query, model-response, [data-message-id], message-content, .conversation-turn'"
            "  ));"
            "  return hasTurns ? 'dirty' : 'clean';"
            "})()"
        )
        res = await self.evaluate_js(js, session_id=sid)
        return res != "dirty"

    async def is_generating(self, *, session_id: str | None = None) -> bool:
        sid = self._effective_session(session_id)
        js = (
            "(() => {"
            "  const els = Array.from(document.querySelectorAll("
            "    'button[aria-label*=\"Stop\" i], button[aria-label*=\"停止\"], "
            "[data-generating=\"true\"], [aria-busy=\"true\"], mat-progress-spinner, "
            ".stop-icon, [data-test-id*=\"stop\"]'"
            "  ));"
            "  return els.some((el) => {"
            "    const tid = (el.getAttribute?.('data-test-id') || '').toLowerCase();"
            "    if (tid === 'loading-content-spinner' || tid.includes('loading-content')) return false;"
            "    if (el.closest?.('nav, [role=\"navigation\"], bard-sidenav, .sidenav, [data-test-id*=\"sidenav\"]')) return false;"
            "    const aria = (el.getAttribute?.('aria-label') || '').toLowerCase();"
            "    if ((el.tagName === 'MAT-PROGRESS-SPINNER' || el.getAttribute?.('aria-busy') === 'true') && /加载|loading|gem|对话|history|recent/.test(aria)) return false;"
            "    return true;"
            "  });"
            "})()"
        )
        return bool(await self.evaluate_js(js, session_id=sid))

    async def wait_for_page_ready(
        self,
        *,
        session_id: str | None = None,
        timeout_s: float = 12.0,
    ) -> bool:
        """Wait until Gemini DOM finishes initial load (composer or sign-in link present)."""
        sid = self._effective_session(session_id)
        js = (
            "(() => {"
            "  if (document.readyState === 'loading') return false;"
            "  const href = (location.href || '').toLowerCase();"
            "  if (href.includes('/servicelogin') || href.includes('/signin')) return true;"
            "  const hasBox = Boolean(document.querySelector("
            "    'rich-textarea [contenteditable=\"true\"], div[contenteditable=\"true\"][role=\"textbox\"], textarea'"
            "  ));"
            "  const hasSignIn = Boolean(document.querySelector("
            "    'a[href*=\"ServiceLogin\"]'"
            "  ));"
            "  return hasBox || hasSignIn;"
            "})()"
        )
        deadline = time.monotonic() + max(0.5, float(timeout_s))
        while True:
            ready = await self.evaluate_js(js, session_id=sid)
            if ready:
                return True
            if time.monotonic() >= deadline:
                return False
            await asyncio.sleep(0.25)

    async def check_needs_human_auth(self, *, session_id: str | None = None) -> bool:
        sid = self._effective_session(session_id)
        js = (
            "(() => {"
            "  const href = (location.href || '').toLowerCase();"
            "  if (href.includes('accounts.google.com') || href.includes('/signin')) return true;"
            "  const txt = (document.body?.innerText || '').toLowerCase();"
            "  if (txt.includes('verify you are human') || txt.includes('unusual traffic')) return true;"
            "  const hasAvatar = Boolean(document.querySelector("
            "    'a[aria-label*=\"@\"], button[aria-label*=\"@\"], a[href*=\"SignOutOptions\"]'"
            "  ));"
            "  const hasSignInLink = Boolean(document.querySelector("
            "    'a[href*=\"ServiceLogin\"], a[href*=\"accounts.google.com/ServiceLogin\"]'"
            "  ));"
            "  return !hasAvatar && hasSignInLink;"
            "})()"
        )
        return bool(await self.evaluate_js(js, session_id=sid))

    async def _fetch_usage_via_dedicated_tab(self, *, timeout_s: float = 10.0) -> dict[str, Any]:
        """Open a temporary background tab to /usage so active chat tabs stay untouched."""
        tid = ""
        try:
            tid = await self.create_tab("https://gemini.google.com/usage")
            if not tid:
                return {"ok": False, "text": "", "reason": "failed_to_open_usage_tab"}
            sid = await self.attach_to_target(tid)
            deadline = time.monotonic() + max(2.0, float(timeout_s))
            last_text = ""
            while True:
                state = await self.evaluate_js(
                    "(() => ({"
                    "  href: String(location.href || ''),"
                    "  text: String(document.body ? (document.body.innerText || '') : '')"
                    "}))()",
                    session_id=sid,
                )
                if isinstance(state, dict):
                    href = str(state.get("href") or "").lower()
                    if "accounts.google.com" in href or "/signin" in href:
                        return {"ok": False, "reason": "login_required", "text": ""}
                    text = str(state.get("text") or "")
                    last_text = text
                    if re.search(r"(current\s*usage|weekly\s*limit|当前用量|每周限额|本周用量)", text, re.IGNORECASE) and "%" in text:
                        return {
                            "ok": True,
                            "text": text[:4000],
                            "found_settings": True,
                            "found_item": True,
                        }
                if time.monotonic() >= deadline:
                    return {
                        "ok": bool(last_text),
                        "text": last_text[:4000],
                        "found_settings": True,
                        "found_item": False,
                    }
                await asyncio.sleep(0.35)
        finally:
            if tid:
                with contextlib.suppress(Exception):
                    await self.close_tab(tid)

    async def fetch_usage_limits(self, *, session_id: str | None = None) -> dict[str, Any]:
        """Fetch Settings > Usage limits (uses a dedicated /usage tab on live CDP)."""
        if self._handler is None and self._ws is not None:
            return await self._fetch_usage_via_dedicated_tab()
        sid = self._effective_session(session_id)
        js = r"""
(async () => {
  const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
  const txt = (el) => ((el && (el.innerText || el.getAttribute('aria-label'))) || '').trim();
  if ((location.href || '').includes('accounts.google.com')) {
    return { ok: false, reason: 'login_required', text: '' };
  }
  let opened = false;
  const isLinkEl = (el) => Boolean(el && (el.tagName === 'A' || el.closest('a[href]')));
  const safeClick = (el) => { if (isLinkEl(el)) return false; el.click(); return true; };
  const pick = (re) => Array.from(document.querySelectorAll('[role="menuitem"],[role="option"],[role="tab"],button')).find((el) => {
    if (el.tagName === 'A' || el.closest('a[href]')) return false;
    return re.test(txt(el));
  });
  let item = null;
  let settingsBtn = null;
  for (let attempt = 0; attempt < 2 && !item; attempt++) {
    settingsBtn = Array.from(document.querySelectorAll('button,[role="button"]')).find((el) =>
      !el.closest('a[href]') && /settings|设置/i.test((el.getAttribute('aria-label') || '') + ' ' + txt(el))
    );
    if (settingsBtn) { if (safeClick(settingsBtn)) { opened = true; await sleep(500); } }
    item = pick(/usage limits|usage limit|用量限额|用量上限|使用量|使用限制|配额/i);
    if (!item) {
      const deeper = pick(/settings|设置/i);
      if (deeper && safeClick(deeper)) { await sleep(700); item = pick(/usage limits|usage limit|用量限额|用量上限|使用量|使用限制|配额/i); }
    }
    if (!item) await sleep(800);
  }
  if (item) { safeClick(item); await sleep(900); }
  let text = '';
  const dialogs = Array.from(document.querySelectorAll('[role="dialog"],dialog,.cdk-overlay-pane,.mat-mdc-dialog-container,.mat-dialog-container'));
  for (const d of dialogs) {
    const t = txt(d);
    if (t && /usage|limit|用量|限额|配额/i.test(t)) { text = t; break; }
  }
  if (!text) text = document.body ? (document.body.innerText || '') : '';
  const closeBtn = Array.from(document.querySelectorAll('button[aria-label*="Close" i],button[aria-label*="关闭"],button[aria-label="Close"]')).find((b) => {
    const dlg = b.closest('[role="dialog"],dialog,.cdk-overlay-pane');
    return dlg && (dlg.innerText || '').length > 20;
  });
  if (closeBtn) closeBtn.click();
  document.dispatchEvent(new KeyboardEvent('keydown', { key: 'Escape', bubbles: true }));
  if (opened && !item) document.dispatchEvent(new KeyboardEvent('keydown', { key: 'Escape', bubbles: true }));
  return { ok: Boolean(text), text: text.slice(0, 4000), found_settings: Boolean(settingsBtn), found_item: Boolean(item) };
})()
"""
        raw = await self.evaluate_js(js, session_id=sid) or {}
        if not isinstance(raw, dict):
            return {"ok": False, "text": "", "reason": "invalid_result"}
        return raw

    async def detect_signed_in_email(self, *, session_id: str | None = None) -> str | None:
        """Best-effort read of the signed-in Google account email from the live Gemini DOM."""
        sid = self._effective_session(session_id)
        js = (
            "(() => {"
            "  const href = (location.href || '').toLowerCase();"
            "  if (href.includes('accounts.google.com') || href.includes('/signin') || href.includes('servicelogin')) return null;"
            "  const re = /[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\\.[A-Za-z]{2,}/;"
            "  for (const el of document.querySelectorAll('[aria-label*=\"@\"], [data-email]')) {"
            "    const raw = (el.getAttribute('data-email') || '') + ' ' + (el.getAttribute('aria-label') || '') + ' ' + (el.getAttribute('title') || '');"
            "    const m = raw.match(re); if (m) return m[0];"
            "  }"
            "  const text = document.body ? document.body.innerText : '';"
            "  const m2 = text.match(re);"
            "  if (m2 && !/google\\.com$/.test(m2[0])) return m2[0];"
            "  return null;"
            "})()"
        )
        raw = await self.evaluate_js(js, session_id=sid)
        return str(raw).strip() if isinstance(raw, str) and "@" in raw else None

    async def send_prompt_text(self, text: str, *, session_id: str | None = None) -> bool:
        """Inject plain text into Gemini's composer and submit it (no model picker changes)."""
        sid = self._effective_session(session_id)
        js = self._composer_insert_and_send_js(text)
        return bool(await self.evaluate_js(js, session_id=sid))

    async def send_continue_prompt(self, text: str, *, session_id: str | None = None) -> bool:
        """Send a real continuation instruction into the current composer."""
        return await self.send_prompt_text(text, session_id=session_id)

    async def get_current_url(self, *, session_id: str | None = None) -> str | None:
        """Return the active location.href of the given CDP Page session."""
        sid = self._effective_session(session_id)
        val = await self.evaluate_js("String(location.href || '')", session_id=sid)
        return str(val).strip() if isinstance(val, str) and val.strip() else None

    async def delete_conversation(
        self,
        chat_id: str,
        *,
        session_id: str | None = None,
    ) -> dict[str, Any]:
        """Delete ONE exact Gemini sidebar conversation by validated chat_id (whitelist-safe)."""
        cid = str(chat_id or "").strip()
        if not is_valid_gemini_chat_id(cid):
            return {"deleted": False, "status": "invalid_chat_id", "chat_id": cid}

        created_tid = ""
        sid = session_id
        try:
            if sid is None and self._handler is None and self._ws is not None:
                created_tid = await self.create_tab("https://gemini.google.com/app")
                sid = await self.attach_to_target(created_tid)
                await self.wait_for_page_ready(session_id=sid, timeout_s=15.0)
                await asyncio.sleep(1.5)
            else:
                sid = self._effective_session(sid)

            cid_json = json.dumps(cid, ensure_ascii=True)
            js = (
                "(async () => {"
                "  const sleep = (ms) => new Promise((r) => setTimeout(r, ms));"
                f"  const chatId = {cid_json};"
                "  const findLink = () => {"
                "    const links = Array.from(document.querySelectorAll('bard-sidenav a[href*=\"/app/\"], nav a[href*=\"/app/\"], a[href*=\"/app/\"]'));"
                "    return links.find((a) => {"
                "      const h = (a.getAttribute('href') || '').split('?')[0].split('#')[0].replace(/\\/+$/, '');"
                "      return h.endsWith('/app/' + chatId);"
                "    }) || null;"
                "  };"
                "  let link = findLink();"
                "  if (!link) {"
                "    const openBtn = Array.from(document.querySelectorAll('button')).find((b) =>"
                "      /open sidebar|展开边栏|打开边栏|main menu|主菜单/i.test(b.getAttribute('aria-label') || '')"
                "    );"
                "    if (openBtn && typeof openBtn.click === 'function') {"
                "      openBtn.click();"
                "      await sleep(700);"
                "    }"
                "    const dl = Date.now() + 3000;"
                "    while (Date.now() < dl && !link) { await sleep(200); link = findLink(); }"
                "  }"
                "  if (!link) return { deleted: false, status: 'not_found', chat_id: chatId };"
                "  const row = link.closest('[data-test-id*=\"conversation\"], .conversation-items-container, .conversation-list-item, li') || link.parentElement?.parentElement || link.parentElement;"
                "  if (row && typeof row.dispatchEvent === 'function') {"
                "    row.dispatchEvent(new MouseEvent('mouseenter', { bubbles: true }));"
                "    row.dispatchEvent(new MouseEvent('mouseover', { bubbles: true }));"
                "    await sleep(150);"
                "  }"
                "  const moreSel = 'button[data-test-id*=\"actions\"], button[aria-label*=\"More options\" i], button[aria-label*=\"更多选项\"], button.conversation-actions-menu-button';"
                "  const moreBtn = (row && row.querySelector(moreSel)) || (link.parentElement?.parentElement && link.parentElement.parentElement.querySelector(moreSel));"
                "  if (!moreBtn || typeof moreBtn.click !== 'function') {"
                "    return { deleted: false, status: 'more_button_not_found', chat_id: chatId };"
                "  }"
                "  moreBtn.click();"
                "  await sleep(350);"
                "  const menuItems = Array.from(document.querySelectorAll('[role=\"menuitem\"], gem-menu-item, .cdk-overlay-pane button, .mat-mdc-menu-item'));"
                "  const delItem = menuItems.find((el) => {"
                "    const tid = (el.getAttribute?.('data-test-id') || '').toLowerCase();"
                "    const txt = ((el.innerText || '') + ' ' + (el.getAttribute?.('aria-label') || '')).trim();"
                "    return tid.includes('delete') || /^(delete|删除|删除对话)$/i.test(txt.split(/\\r?\\n/)[0].trim());"
                "  });"
                "  if (!delItem || typeof delItem.click !== 'function') {"
                "    document.dispatchEvent(new KeyboardEvent('keydown', { key: 'Escape', bubbles: true }));"
                "    return { deleted: false, status: 'delete_menu_item_not_found', chat_id: chatId };"
                "  }"
                "  delItem.click();"
                "  await sleep(350);"
                "  const dlgBtns = Array.from(document.querySelectorAll('[role=\"dialog\"] button, mat-dialog-container button, .cdk-overlay-pane button'));"
                "  const confirmBtn = dlgBtns.find((b) => {"
                "    const tid = (b.getAttribute?.('data-test-id') || '').toLowerCase();"
                "    const txt = ((b.innerText || '') + ' ' + (b.getAttribute?.('aria-label') || '')).trim();"
                "    if (/cancel|取消/i.test(txt)) return false;"
                "    return tid.includes('confirm') || tid.includes('delete') || /^(delete|confirm|删除|确认删除|确定)$/i.test(txt);"
                "  });"
                "  if (!confirmBtn || typeof confirmBtn.click !== 'function') {"
                "    return { deleted: false, status: 'confirm_button_not_found', chat_id: chatId };"
                "  }"
                "  confirmBtn.click();"
                "  const vDl = Date.now() + 4000;"
                "  while (Date.now() < vDl) {"
                "    await sleep(200);"
                "    if (!findLink()) return { deleted: true, status: 'deleted', chat_id: chatId };"
                "  }"
                "  return { deleted: false, status: 'still_present_after_confirm', chat_id: chatId };"
                "})()"
            )
            res = await self.evaluate_js(js, session_id=sid)
            if isinstance(res, dict):
                return res
            return {"deleted": False, "status": "unexpected_result", "chat_id": cid}
        finally:
            if created_tid:
                with contextlib.suppress(Exception):
                    await self.close_tab(created_tid)

    async def reload_page(self, *, session_id: str | None = None) -> None:
        sid = self._effective_session(session_id)
        await self.send("Page.reload", {"ignoreCache": False}, session_id=sid)

    async def create_tab(self, url: str = "https://gemini.google.com/app") -> str:
        res = await self.send("Target.createTarget", {"url": url})
        return str(res.get("targetId") or "")

    async def close_tab(self, target_id: str) -> None:
        sid = self._target_sessions.pop(target_id, None)
        if sid is not None and self._default_session_id == sid:
            self._default_session_id = None
        await self.send("Target.closeTarget", {"targetId": target_id})

    async def list_targets(self) -> list[dict[str, Any]]:
        res = await self.send("Target.getTargets")
        return list(res.get("targetInfos") or [])

    async def graceful_close(self) -> None:
        """Issue Browser.close over CDP so cookies and login state flush cleanly to disk."""
        try:
            with contextlib.suppress(Exception):
                await self.send("Browser.close")
        finally:
            self._target_sessions.clear()
            self._default_session_id = None
            if self._ws is not None:
                with contextlib.suppress(Exception):
                    await self._ws.close()
                self._ws = None
