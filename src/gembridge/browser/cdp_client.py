"""Pure-Python websockets CDP client for standard /app sessions, High thinking, and approval sweep."""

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


DEFAULT_CDP_COMMAND_TIMEOUT_S = 30.0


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

    @property
    def _page_session_id(self) -> str | None:
        return self._default_session_id

    @_page_session_id.setter
    def _page_session_id(self, value: str | None) -> None:
        self._default_session_id = value

    def evict_session(self, session_id: str | None) -> None:
        """Evict a dead CDP sessionId (-32001) and any cached targetId -> sessionId entries."""
        if not session_id:
            self._default_session_id = None
            return
        if self._default_session_id == session_id:
            self._default_session_id = None
        stale_tids = [tid for tid, sid in self._target_sessions.items() if sid == session_id]
        for tid in stale_tids:
            self._target_sessions.pop(tid, None)

    def _reset_dead_transport(self) -> None:
        ws = self._ws
        self._ws = None
        self._default_session_id = None
        self._target_sessions.clear()
        if ws is not None:
            with contextlib.suppress(Exception):
                asyncio.create_task(ws.close())

    def _effective_session(self, session_id: str | None) -> str | None:
        return session_id if session_id is not None else self._default_session_id

    async def connect(self) -> None:
        if self._handler is not None:
            return
        import websockets

        self._ws = await websockets.connect(
            self.ws_url,
            max_size=8 * 1024 * 1024,
            ping_interval=None,
            ping_timeout=None,
        )

    async def send(
        self,
        method: str,
        params: dict[str, Any] | None = None,
        *,
        session_id: str | None = None,
        timeout_s: float | None = DEFAULT_CDP_COMMAND_TIMEOUT_S,
    ) -> dict[str, Any]:
        if self._handler is not None:
            try:
                return await self._handler(method, params)
            except Exception as exc:
                low = str(exc).lower()
                if "-32001" in low or "session with given id not found" in low:
                    self.evict_session(session_id or self._default_session_id)
                raise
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

            async def _roundtrip() -> dict[str, Any]:
                assert self._ws is not None
                await self._ws.send(json.dumps(payload, ensure_ascii=True))
                while True:
                    raw = await self._ws.recv()
                    msg = json.loads(raw)
                    if msg.get("id") == cid:
                        if "error" in msg:
                            err_obj = msg["error"]
                            err_code = err_obj.get("code") if isinstance(err_obj, dict) else None
                            err_txt = str(err_obj).lower()
                            if err_code == -32001 or "session with given id not found" in err_txt:
                                self.evict_session(session_id or self._default_session_id)
                            raise RuntimeError(f"CDP error for {method}: {err_obj}")
                        return dict(msg.get("result") or {})

            try:
                if timeout_s is not None and timeout_s > 0:
                    return await asyncio.wait_for(_roundtrip(), timeout=timeout_s)
                return await _roundtrip()
            except RuntimeError:
                raise
            except (TimeoutError, asyncio.TimeoutError) as exc:
                self._reset_dead_transport()
                raise TimeoutError(f"CDP command timed out after {timeout_s}s: {method}") from exc
            except Exception:
                self._reset_dead_transport()
                raise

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

    @staticmethod
    def _is_clean_gemini_app_url(url: str) -> bool:
        low = (url or "").lower().split("?", 1)[0].split("#", 1)[0].rstrip("/")
        if "gemini.google.com" not in low:
            return False
        if "gemini.google.com/app/" in low:
            return False
        return low.endswith("/app")

    async def ensure_page_session(
        self,
        target_id: str | None = None,
        *,
        require_app_page: bool = False,
    ) -> str | None:
        """Ensure an active flattened Page session exists, preferring clean /app root tabs."""
        if target_id:
            return await self.attach_to_target(target_id)
        if self._default_session_id is not None:
            if not require_app_page:
                return self._default_session_id
            cur_url = None
            try:
                cur_url = await self.get_current_url(session_id=self._default_session_id)
            except RuntimeError:
                self.evict_session(self._default_session_id)
            if self._default_session_id is not None and (
                cur_url is None or self._is_clean_gemini_app_url(cur_url) or "/app/" in cur_url.lower()
            ):
                return self._default_session_id
        targets = await self.list_targets()
        pages = [t for t in targets if t.get("type") == "page" and t.get("targetId")]
        if not pages and not require_app_page:
            return None

        def _is_dirty_history(u: str) -> bool:
            low = u.lower().split("?", 1)[0].split("#", 1)[0].rstrip("/")
            return "gemini.google.com/app/" in low

        clean_app = [
            t for t in pages if self._is_clean_gemini_app_url(str(t.get("url") or ""))
        ]
        if clean_app:
            sid = await self.attach_to_target(str(clean_app[0]["targetId"]))
            if sid:
                self._default_session_id = sid
            return sid

        if require_app_page:
            any_app = [
                t
                for t in pages
                if "gemini.google.com" in str(t.get("url") or "").lower()
                and "/app/" in str(t.get("url") or "").lower()
            ]
            if any_app:
                return await self.attach_to_target(str(any_app[0]["targetId"]))
            new_tid = await self.create_tab("https://gemini.google.com/app")
            if new_tid:
                sid = await self.attach_to_target(new_tid)
                if sid:
                    self._default_session_id = sid
                return sid
            return None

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
        session_id: str | None = None,
    ) -> dict[str, Any]:
        """Align regular /app Chat vs Gemini Tasks mode (never using Temporary Chat so @Connector works)."""
        sid = self._effective_session(session_id)
        mode = "task" if str(execution_mode or "chat").strip().lower() == "task" else "chat"
        mode_json = json.dumps(mode, ensure_ascii=True)
        js = (
            "(async () => {"
            "  const sleep = (ms) => new Promise((r) => setTimeout(r, ms));"
            f"  const wantMode = {mode_json};"
            "  const isActive = (el) => Boolean("
            "    el.getAttribute?.('aria-pressed') === 'true' ||"
            "    el.getAttribute?.('aria-selected') === 'true' ||"
            "    el.getAttribute?.('aria-checked') === 'true' ||"
            "    el.classList?.contains('active') ||"
            "    el.classList?.contains('selected')"
            "  );"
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
            "  if (!chatEl && !taskEl && wantMode === 'task') {"
            "    const dl = Date.now() + 2000;"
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
            "  return { ok: true, execution_mode: wantMode, mode_switched: modeSwitched };"
            "})()"
        )
        raw = await self.evaluate_js(js, session_id=sid)
        if isinstance(raw, dict):
            return raw
        return {
            "ok": bool(raw),
            "execution_mode": mode,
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

    async def select_highest_thinking_level(
        self,
        *,
        session_id: str | None = None,
    ) -> dict[str, Any]:
        """Select highest unlocked Thinking level (keyword priority -> bottom fallback -> <300ms degrade)."""
        sid = self._effective_session(session_id)
        js = (
            "(async () => {"
            "  const sleep = (ms) => new Promise((r) => setTimeout(r, ms));"
            "  const LOCK_RE = /upgrade|subscribe|unlock|plus|pro\\s*plan|升级|订阅|解锁/i;"
            "  const TRIG_RE = /thinking\\s*level|thinking|reasoning|effort|思考档位|推理档位|思考程度|推理深度|\\b(low|medium|high|max)\\b/i;"
            "  const isLocked = (el) => {"
            "    if (!el) return true;"
            "    if (el.disabled || el.getAttribute?.('aria-disabled') === 'true') return true;"
            "    if (el.classList?.contains('disabled') || el.classList?.contains('locked')) return true;"
            "    if (el.querySelector?.('[data-icon=\"lock\"], .lock-icon')) return true;"
            "    const icons = Array.from(el.querySelectorAll?.('mat-icon, i, span.google-symbols') || []);"
            "    if (icons.some((ic) => /^lock$/i.test((ic.innerText || '').trim()))) return true;"
            "    const txt = ((el.innerText || '') + ' ' + (el.getAttribute?.('aria-label') || '')).trim();"
            "    return LOCK_RE.test(txt);"
            "  };"
            "  const trigCandidates = Array.from(document.querySelectorAll("
            "    '[data-test-id*=\"thinking\" i], [data-test-id*=\"reasoning\" i], [data-test-id*=\"effort\" i], '"
            "    + 'button[aria-label*=\"thinking\" i], button[aria-label*=\"思考\"], button[aria-label*=\"推理\"]'"
            "  )).filter((el) => !el.closest('nav, [role=\"navigation\"]'));"
            "  let trigger = trigCandidates.find((el) => TRIG_RE.test((el.innerText || '') + ' ' + (el.getAttribute?.('aria-label') || ''))) || trigCandidates[0] || null;"
            "  if (!trigger) return { ok: false, selected: null, strategy: 'default_fallback' };"
            "  let opened = false;"
            "  if (trigger.getAttribute?.('aria-expanded') !== 'true' && typeof trigger.click === 'function') {"
            "    trigger.click(); opened = true;"
            "    await sleep(110);"
            "  }"
            "  const rawItems = Array.from(document.querySelectorAll("
            "    '.cdk-overlay-pane [role=\"menuitemradio\"], .cdk-overlay-pane [role=\"option\"], '"
            "    + '.cdk-overlay-pane [role=\"menuitem\"], .cdk-overlay-pane gem-menu-item, '"
            "    + '.cdk-overlay-pane .mat-mdc-menu-item, [data-test-id*=\"thinking-option\" i], [data-test-id*=\"effort-option\" i]'"
            "  ));"
            "  const unlocked = rawItems.filter((el) => !isLocked(el) && ((el.innerText || el.getAttribute?.('aria-label') || '').trim().length > 0));"
            "  const closeMenu = () => {"
            "    if (opened) document.dispatchEvent(new KeyboardEvent('keydown', { key: 'Escape', bubbles: true }));"
            "  };"
            "  if (!unlocked.length) { closeMenu(); return { ok: false, selected: null, strategy: 'default_fallback' }; }"
            "  const labelOf = (el) => ((el.innerText || el.getAttribute?.('aria-label') || '').trim().split(/\\r?\\n/)[0] || '').trim();"
            "  const tiers = ["
            "    /\\b(xhigh|x-high|max|maximum|ultra)\\b|极高|最高/i,"
            "    /\\b(high)\\b|^高$|高档|深度/i,"
            "    /\\b(medium|med)\\b|^中$|中等|标准/i"
            "  ];"
            "  let chosen = null;"
            "  let strategy = 'keyword';"
            "  for (const re of tiers) {"
            "    chosen = unlocked.find((el) => re.test(labelOf(el)));"
            "    if (chosen) break;"
            "  }"
            "  if (!chosen) {"
            "    chosen = unlocked[unlocked.length - 1];"
            "    strategy = 'positional_bottom';"
            "  }"
            "  const pickedLabel = labelOf(chosen);"
            "  if (typeof chosen.click === 'function') chosen.click();"
            "  await sleep(60);"
            "  closeMenu();"
            "  return { ok: true, selected: pickedLabel, strategy };"
            "})()"
        )
        with contextlib.suppress(Exception):
            res = await asyncio.wait_for(self.evaluate_js(js, session_id=sid), timeout=0.6)
            if isinstance(res, dict):
                return res
        return {"ok": False, "selected": None, "strategy": "default_fallback"}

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

    @staticmethod
    def _select_mention_popup_and_focus_end_js(app_name: str) -> str:
        """Click visible @mention autocomplete item if present, then place caret at composer end."""
        app_json = json.dumps(app_name, ensure_ascii=True)
        return (
            "(async () => {"
            "  const sleep = (ms) => new Promise((r) => setTimeout(r, ms));"
            "  const box = document.querySelector("
            "    'rich-textarea [contenteditable=\"true\"], div[contenteditable=\"true\"][role=\"textbox\"], .ql-editor[contenteditable=\"true\"], textarea'"
            "  );"
            "  if (!box) return { ok: false, clicked_popup: false };"
            f"  const lowApp = ({app_json}).toLowerCase();"
            "  const popupSel = '[role=\"listbox\"] [role=\"option\"], [role=\"menu\"] [role=\"menuitem\"], "
            ".mat-mdc-option, .at-mentions-v2-item, .cdk-overlay-pane [role=\"option\"], "
            ".cdk-overlay-pane [role=\"menuitem\"], [data-test-id*=\"mention\"] [role=\"option\"]';"
            "  let candidate = null;"
            "  const deadline = Date.now() + 700;"
            "  while (Date.now() < deadline && !candidate) {"
            "    const opts = Array.from(document.querySelectorAll(popupSel));"
            "    candidate = opts.find((el) => {"
            "      if (el === box || (typeof box.contains === 'function' && box.contains(el))) return false;"
            "      if (el.closest?.('nav, [role=\"navigation\"], bard-sidenav')) return false;"
            "      const label = ((el.innerText || '') + ' ' + (el.getAttribute?.('aria-label') || '')).toLowerCase();"
            "      return label.includes(lowApp);"
            "    }) || null;"
            "    if (!candidate) await sleep(90);"
            "  }"
            "  let clicked = false;"
            "  if (candidate && typeof candidate.click === 'function') {"
            "    candidate.click();"
            "    clicked = true;"
            "    await sleep(140);"
            "  }"
            "  box.focus();"
            "  if (!('value' in box)) {"
            "    try {"
            "      const target = box.querySelector('p:last-of-type') || box;"
            "      const sel = window.getSelection?.();"
            "      if (sel) {"
            "        const range = document.createRange();"
            "        range.selectNodeContents(target);"
            "        range.collapse(false);"
            "        sel.removeAllRanges();"
            "        sel.addRange(range);"
            "      }"
            "    } catch (_) {}"
            "  }"
            "  return { ok: true, clicked_popup: clicked };"
            "})()"
        )

    @staticmethod
    def _verify_composer_probe_and_send_js(
        expected_probe: str,
        suffix_fallback: str,
        *,
        force_send: bool = False,
    ) -> str:
        """Verify expected suffix/text landed in Quill or Lexical composer, then click Send."""
        probe_json = json.dumps(expected_probe, ensure_ascii=True)
        suffix_json = json.dumps(suffix_fallback, ensure_ascii=True)
        force_json = json.dumps(bool(force_send), ensure_ascii=True)
        return (
            "(async () => {"
            "  const sleep = (ms) => new Promise((r) => setTimeout(r, ms));"
            "  const box = document.querySelector("
            "    'rich-textarea [contenteditable=\"true\"], div[contenteditable=\"true\"][role=\"textbox\"], .ql-editor[contenteditable=\"true\"], textarea'"
            "  );"
            "  if (!box) return { sent: false, needs_retry: false };"
            f"  const probe = {probe_json};"
            f"  const suffix = {suffix_json};"
            f"  const forceSend = {force_json};"
            "  await sleep(100);"
            "  const readText = () => String(('value' in box) ? (box.value || '') : (box.innerText || ''));"
            "  if (probe && !readText().includes(probe)) {"
            "    if (!forceSend) {"
            "      box.focus();"
            "      if (!('value' in box)) {"
            "        try {"
            "          const target = box.querySelector('p:last-of-type') || box;"
            "          const sel = window.getSelection?.();"
            "          if (sel) {"
            "            const range = document.createRange();"
            "            range.selectNodeContents(target);"
            "            range.collapse(false);"
            "            sel.removeAllRanges();"
            "            sel.addRange(range);"
            "          }"
            "        } catch (_) {}"
            "      }"
            "      return { sent: false, needs_retry: true };"
            "    }"
            "    box.focus();"
            "    if ('value' in box) {"
            "      box.value = (box.value || '') + suffix;"
            "      try { box.dispatchEvent(new InputEvent('input', {bubbles: true, data: suffix})); } catch (_) {}"
            "    } else {"
            "      try {"
            "        const target = box.querySelector('p:last-of-type') || box;"
            "        const sel = window.getSelection?.();"
            "        if (sel) {"
            "          const range = document.createRange();"
            "          range.selectNodeContents(target);"
            "          range.collapse(false);"
            "          sel.removeAllRanges();"
            "          sel.addRange(range);"
            "        }"
            "        document.execCommand('insertText', false, suffix);"
            "      } catch (_) {}"
            "    }"
            "    await sleep(100);"
            "  }"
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
            "    if (!readText().trim()) break;"
            "    await sleep(80);"
            "  }"
            "  return { sent: true, needs_retry: false };"
            "})()"
        )

    async def _clear_composer_via_cdp(
        self,
        *,
        session_id: str | None = None,
    ) -> bool:
        """Focus composer and clear via real CDP Ctrl+A + Backspace (Lexical + Quill safe)."""
        if self._handler is not None or self._ws is None:
            return False
        focused = await self.evaluate_js(
            "(() => {"
            "  const box = document.querySelector("
            "    'rich-textarea [contenteditable=\"true\"], div[contenteditable=\"true\"][role=\"textbox\"], .ql-editor[contenteditable=\"true\"], textarea'"
            "  );"
            "  if (!box) return false;"
            "  box.focus();"
            "  return true;"
            "})()",
            session_id=session_id,
        )
        if not focused:
            return False
        await self.send(
            "Input.dispatchKeyEvent",
            {
                "type": "keyDown",
                "key": "a",
                "code": "KeyA",
                "windowsVirtualKeyCode": 65,
                "modifiers": 2,
            },
            session_id=session_id,
        )
        await self.send(
            "Input.dispatchKeyEvent",
            {
                "type": "keyUp",
                "key": "a",
                "code": "KeyA",
                "windowsVirtualKeyCode": 65,
                "modifiers": 2,
            },
            session_id=session_id,
        )
        await self.send(
            "Input.dispatchKeyEvent",
            {
                "type": "keyDown",
                "key": "Backspace",
                "code": "Backspace",
                "windowsVirtualKeyCode": 8,
            },
            session_id=session_id,
        )
        await self.send(
            "Input.dispatchKeyEvent",
            {
                "type": "keyUp",
                "key": "Backspace",
                "code": "Backspace",
                "windowsVirtualKeyCode": 8,
            },
            session_id=session_id,
        )
        await asyncio.sleep(0.08)
        return True

    async def _type_mention_via_cdp_keys(
        self,
        app_name: str,
        *,
        session_id: str | None = None,
    ) -> bool:
        """Type @<app_name> via real CDP key events so Quill popup or Lexical @mention activates."""
        if not await self._clear_composer_via_cdp(session_id=session_id):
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
        await asyncio.sleep(0.45)
        return True

    async def _inject_mention_and_suffix(
        self,
        *,
        app_name: str,
        suffix_text: str,
        fallback_full_text: str,
        expected_probe: str,
        session_id: str | None = None,
    ) -> None:
        sid = self._effective_session(session_id)
        typed_live = await self._type_mention_via_cdp_keys(app_name, session_id=sid)
        if not typed_live:
            js = self._composer_mention_and_send_js(
                app_name,
                suffix_text,
                fallback_full_text,
                skip_prefix_insert=False,
            )
            await self.evaluate_js(js, session_id=sid)
            return

        await self.evaluate_js(
            self._select_mention_popup_and_focus_end_js(app_name),
            session_id=sid,
        )
        await self.send("Input.insertText", {"text": suffix_text}, session_id=sid)
        check = await self.evaluate_js(
            self._verify_composer_probe_and_send_js(
                expected_probe,
                suffix_text,
                force_send=False,
            ),
            session_id=sid,
        )
        if isinstance(check, dict) and check.get("needs_retry"):
            await self.send("Input.insertText", {"text": suffix_text}, session_id=sid)
            await self.evaluate_js(
                self._verify_composer_probe_and_send_js(
                    expected_probe,
                    suffix_text,
                    force_send=True,
                ),
                session_id=sid,
            )

    async def inject_task_trigger(
        self,
        capsule: TaskCapsule,
        *,
        app_name: str = "GemBridge",
        session_id: str | None = None,
    ) -> str:
        """Instantiate @GemBridge Mention Chip and submit the short Task Capsule trigger."""
        trigger = capsule.short_trigger(app_name)
        await self._inject_mention_and_suffix(
            app_name=app_name,
            suffix_text=capsule.short_trigger_suffix(),
            fallback_full_text=trigger,
            expected_probe=capsule.task_id,
            session_id=session_id,
        )
        return trigger

    async def inject_handoff_trigger(
        self,
        capsule: TaskCapsule,
        *,
        app_name: str = "GemBridge",
        session_id: str | None = None,
    ) -> str:
        """Instantiate @GemBridge Mention Chip and submit the Fresh-Tab Baton Handoff trigger."""
        trigger = capsule.handoff_trigger(app_name)
        await self._inject_mention_and_suffix(
            app_name=app_name,
            suffix_text=capsule.handoff_trigger_suffix(),
            fallback_full_text=trigger,
            expected_probe=capsule.task_id,
            session_id=session_id,
        )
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
            "  if (href.includes('accounts.google.com') || href.includes('/signin') || href.includes('google.com/sorry') || href.includes('/sorry/')) return true;"
            "  if (document.querySelector('iframe[src*=\"recaptcha\"], #recaptcha, form[action*=\"/sorry/\"]')) return true;"
            "  const txt = (document.body?.innerText || '').toLowerCase();"
            "  if (txt.includes('verify you are human') || txt.includes('unusual traffic') || txt.includes('异常流量') || txt.includes('人机身份验证')) return true;"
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

    async def _fetch_usage_via_dedicated_tab(self, *, timeout_s: float = 8.0) -> dict[str, Any]:
        """Silently fetch /usage in a hidden background target (GraphQL UsagePageQuery + 4s DOM fallback)."""
        gql_hook_js = (
            "(() => {"
            "  if (window.__gbUsageHookInstalled) return;"
            "  window.__gbUsageHookInstalled = true;"
            "  window.__gbUsageGql = [];"
            "  const recordIfUsage = (url, bodyText) => {"
            "    try {"
            "      const u = String(url || '');"
            "      if (!/executeQuery|graphql|UsagePageQuery|usage/i.test(u) && !/getUsageInfo|if_can_see_usage_limits/i.test(bodyText)) return;"
            "      if (bodyText && bodyText.length < 262144) window.__gbUsageGql.push(bodyText);"
            "    } catch (_) {}"
            "  };"
            "  const origFetch = window.fetch;"
            "  if (typeof origFetch === 'function') {"
            "    window.fetch = async function(...args) {"
            "      const resp = await origFetch.apply(this, args);"
            "      try {"
            "        const reqUrl = typeof args[0] === 'string' ? args[0] : (args[0]?.url || '');"
            "        resp.clone().text().then((t) => recordIfUsage(reqUrl, t)).catch(() => {});"
            "      } catch (_) {}"
            "      return resp;"
            "    };"
            "  }"
            "  const origOpen = XMLHttpRequest.prototype.open;"
            "  const origSend = XMLHttpRequest.prototype.send;"
            "  XMLHttpRequest.prototype.open = function(m, url, ...rest) {"
            "    this.__gbUrl = url;"
            "    return origOpen.call(this, m, url, ...rest);"
            "  };"
            "  XMLHttpRequest.prototype.send = function(...args) {"
            "    this.addEventListener('load', function() {"
            "      try { recordIfUsage(this.__gbUrl, String(this.responseText || '')); } catch (_) {}"
            "    });"
            "    return origSend.apply(this, args);"
            "  };"
            "})()"
        )
        tid = ""
        try:
            tid = await self.create_tab("about:blank", background=True)
            if not tid:
                return {"ok": False, "text": "", "reason": "failed_to_open_usage_tab"}
            sid = await self.attach_to_target(tid)
            with contextlib.suppress(Exception):
                await self.send("Page.enable", session_id=sid)
                await self.send("Network.enable", {"maxPostDataSize": 4096}, session_id=sid)
                await self.send(
                    "Page.addScriptToEvaluateOnNewDocument",
                    {"source": gql_hook_js},
                    session_id=sid,
                )
            await self.send(
                "Page.navigate",
                {"url": "https://gemini.google.com/usage"},
                session_id=sid,
            )
            t0 = time.monotonic()
            gql_deadline = t0 + min(4.0, max(1.5, float(timeout_s) * 0.5))
            deadline = t0 + max(4.2, float(timeout_s))
            last_text = ""
            last_bars: list[float] = []
            while True:
                now_m = time.monotonic()
                state = await self.evaluate_js(
                    "(() => {"
                    "  const bars = Array.from(document.querySelectorAll('[role=\"progressbar\"]')).map((b) => {"
                    "    const v = Number(b.getAttribute('aria-valuenow'));"
                    "    return Number.isFinite(v) ? v : null;"
                    "  }).filter((v) => v !== null);"
                    "  return {"
                    "    href: String(location.href || ''),"
                    "    gql: Array.isArray(window.__gbUsageGql) ? window.__gbUsageGql.slice(0, 6) : [],"
                    "    bars,"
                    "    text: String(document.body ? (document.body.innerText || '') : '')"
                    "  };"
                    "})()",
                    session_id=sid,
                )
                if isinstance(state, dict):
                    href = str(state.get("href") or "").lower()
                    if "google.com/sorry" in href or "/sorry/" in href:
                        return {"ok": False, "reason": "unusual_traffic_challenge", "text": ""}
                    if "accounts.google.com" in href or "/signin" in href:
                        return {"ok": False, "reason": "login_required", "text": ""}
                    gql_list = state.get("gql") or []
                    if isinstance(gql_list, list) and gql_list:
                        from gembridge.browser.usage import parse_usage_graphql

                        for pkt in gql_list:
                            parsed = parse_usage_graphql(pkt)
                            if parsed.get("current_usage") or parsed.get("weekly_limit"):
                                return {
                                    "ok": True,
                                    "graphql": gql_list,
                                    "text": str(state.get("text") or "")[:4000],
                                    "channel": "graphql",
                                }
                    text = str(state.get("text") or "")
                    last_text = text
                    raw_bars = state.get("bars")
                    if isinstance(raw_bars, list):
                        last_bars = [float(x) for x in raw_bars if isinstance(x, (int, float))]
                    if (
                        (now_m >= gql_deadline or not gql_list)
                        and "%" in text
                        and re.search(
                            r"(current\s*usage|weekly\s*limit|当前用量|每周限额|本周用量)",
                            text,
                            re.IGNORECASE,
                        )
                    ):
                        return {
                            "ok": True,
                            "text": text[:4000],
                            "progress_bars": last_bars,
                            "channel": "dom",
                        }
                if now_m >= deadline:
                    return {
                        "ok": bool(last_text or last_bars),
                        "text": last_text[:4000],
                        "progress_bars": last_bars,
                        "channel": "dom_timeout",
                    }
                await asyncio.sleep(0.3)
        finally:
            if tid:
                with contextlib.suppress(Exception):
                    await self.close_tab(tid)

    async def fetch_usage_limits(self, *, session_id: str | None = None) -> dict[str, Any]:
        """Fetch /usage via hidden background target (zero menu clicking, zero focus theft)."""
        if self._handler is None and self._ws is not None:
            return await self._fetch_usage_via_dedicated_tab()
        # Mock handler compatibility in unit tests: try background target first; fallback to passive DOM read
        res_bg = await self._fetch_usage_via_dedicated_tab(timeout_s=1.0)
        if res_bg.get("ok") or res_bg.get("reason") in (
            "login_required",
            "unusual_traffic_challenge",
        ):
            return res_bg
        sid = self._effective_session(session_id)
        passive_js = (
            "(() => {"
            "  if ((location.href || '').includes('accounts.google.com')) {"
            "    return { ok: false, reason: 'login_required', text: '' };"
            "  }"
            "  const text = document.body ? (document.body.innerText || '') : '';"
            "  const gql = Array.isArray(window.__gbUsageGql) ? window.__gbUsageGql : [];"
            "  return { ok: Boolean(text || gql.length), text: String(text).slice(0, 4000), graphql: gql };"
            "})()"
        )
        raw = await self.evaluate_js(passive_js, session_id=sid) or {}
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
        if await self._clear_composer_via_cdp(session_id=sid):
            await self.send("Input.insertText", {"text": text}, session_id=sid)
            probe = text.strip()[:16]
            res = await self.evaluate_js(
                self._verify_composer_probe_and_send_js(probe, text, force_send=True),
                session_id=sid,
            )
            if isinstance(res, dict):
                return bool(res.get("sent"))
            return bool(res)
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

    async def sweep_pending_approvals(
        self,
        *,
        session_id: str | None = None,
        app_names: list[str] | None = None,
    ) -> dict[str, Any]:
        """Sweep pending GemBridge approval cards; escalate to CDP Input.dispatchMouseEvent if >1500ms."""
        from gembridge.browser.auto_allow import build_sweep_pending_approvals_js

        sid = self._effective_session(session_id)
        js = build_sweep_pending_approvals_js(list(app_names or ["GemBridge"]))
        raw = await self.evaluate_js(js, session_id=sid)
        if not isinstance(raw, dict) or not raw.get("pending"):
            return {"pending": False, "clicked": False}
        if raw.get("needs_cdp_click"):
            x = float(raw.get("x") or 0.0)
            y = float(raw.get("y") or 0.0)
            if x > 0 and y > 0:
                await self.send(
                    "Input.dispatchMouseEvent",
                    {"type": "mouseMoved", "x": x, "y": y},
                    session_id=sid,
                )
                await self.send(
                    "Input.dispatchMouseEvent",
                    {
                        "type": "mousePressed",
                        "x": x,
                        "y": y,
                        "button": "left",
                        "buttons": 1,
                        "clickCount": 1,
                    },
                    session_id=sid,
                )
                await self.send(
                    "Input.dispatchMouseEvent",
                    {
                        "type": "mouseReleased",
                        "x": x,
                        "y": y,
                        "button": "left",
                        "buttons": 0,
                        "clickCount": 1,
                    },
                    session_id=sid,
                )
                return {
                    "pending": True,
                    "clicked": True,
                    "method": "cdp_mouse",
                    "x": x,
                    "y": y,
                    "label": raw.get("label"),
                    "tier": raw.get("tier"),
                }
        return raw

    async def probe_conversation_gembridge_task_id(
        self,
        chat_id: str,
        *,
        session_id: str | None = None,
    ) -> str | None:
        """Open /app/<chat_id> and return T_<8hex> ONLY if message body proves GemBridge created it."""
        cid = str(chat_id or "").strip()
        if not is_valid_gemini_chat_id(cid):
            return None
        sid = self._effective_session(session_id)
        await self.send(
            "Page.navigate",
            {"url": f"https://gemini.google.com/app/{cid}"},
            session_id=sid,
        )
        await self.wait_for_page_ready(session_id=sid, timeout_s=5.0)
        cid_json = json.dumps(cid, ensure_ascii=True)
        js = (
            "(async () => {"
            "  const sleep = (ms) => new Promise((r) => setTimeout(r, ms));"
            f"  const expectedCid = {cid_json};"
            "  const dl = Date.now() + 2600;"
            "  while (Date.now() < dl) {"
            "    const p = (location.pathname || '').replace(/\\/+$/, '');"
            "    if (p === '/app' || /^\\/u\\/\\d+\\/app$/.test(p)) return '__NOT_FOUND__';"
            "    const hasTurn = Boolean(document.querySelector("
            "      'user-query, model-response, [data-message-id], message-content, .conversation-turn'"
            "    ));"
            "    const mainEl = document.querySelector('main, chat-window, infinite-scroller.chat-history') || document.body;"
            "    const txt = (mainEl ? (mainEl.innerText || '') : '');"
            "    const m1 = txt.match(/get_pending_task\\s*\\(\\s*task_id\\s*=\\s*['\\\"](T_[0-9a-fA-F]{8})['\\\"]/);"
            "    if (m1) return m1[1];"
            "    const m2 = txt.match(/(?:领取任务|接力继续任务)\\s+#(T_[0-9a-fA-F]{8})\\b/);"
            "    if (m2) return m2[1];"
            "    const m3 = txt.match(/relay_main_agent\\s*\\([^)]*relay_id\\s*=\\s*['\\\"]([A-Za-z0-9_-]+)['\\\"]/);"
            "    if (m3) return 'relay_' + m3[1];"
            "    if (hasTurn && txt.trim().length > 12 && p.endsWith('/app/' + expectedCid)) return '__PERSONAL__';"
            "    await sleep(160);"
            "  }"
            "  return '__UNLOADED__';"
            "})()"
        )
        raw = await asyncio.wait_for(self.evaluate_js(js, session_id=sid), timeout=4.0)
        if raw == "__PERSONAL__":
            return None
        if isinstance(raw, str) and raw:
            return raw
        return "__UNLOADED__"

    async def scan_sidebar_conversations(
        self,
        *,
        session_id: str | None = None,
    ) -> list[dict[str, str]]:
        """Read visible sidebar conversation IDs and row aria/text labels without toggling open sidebars shut."""
        sid = self._effective_session(session_id)
        js = (
            "(async () => {"
            "  const sleep = (ms) => new Promise((r) => setTimeout(r, ms));"
            "  const isVisibleEl = (el) => {"
            "    if (!el || typeof el.getBoundingClientRect !== 'function') return false;"
            "    const r = el.getBoundingClientRect();"
            "    if (!r || r.width < 8 || r.height < 8) return false;"
            "    const cs = window.getComputedStyle ? window.getComputedStyle(el) : null;"
            "    return !cs || (cs.display !== 'none' && cs.visibility !== 'hidden');"
            "  };"
            "  const allLinks = () => Array.from(document.querySelectorAll("
            "    'bard-sidenav a[href*=\"/app/\"], side-navigation-v2 a[href*=\"/app/\"], '"
            "    + '[data-test-id=\"all-conversations\"] a[href*=\"/app/\"], nav a[href*=\"/app/\"], a[href*=\"/app/\"]'"
            "  )).filter((a) => /\\/app\\/[a-zA-Z0-9_-]{8,}/.test(a.getAttribute('href') || ''));"
            "  const visLinks = () => allLinks().filter(isVisibleEl);"
            "  const findOpenSidebarBtn = () => {"
            "    const btns = Array.from(document.querySelectorAll('button, [role=\"button\"]'));"
            "    const byAria = btns.find((b) => {"
            "      const aria = (b.getAttribute('aria-label') || '').trim();"
            "      if (/new chat|新对话|发起新对话|close|关闭|collapse|收起/i.test(aria)) return false;"
            "      return /open sidebar|展开边栏|打开边栏|main menu|主菜单|show sidebar|显示边栏/i.test(aria);"
            "    });"
            "    if (byAria) return byAria;"
            "    const fb = document.querySelector('[data-test-id=\"side-nav-menu-button\"], [data-test-id=\"side-nav-sparkle-button\"]');"
            "    if (fb && !/new chat|新对话|发起新对话|close|关闭|collapse|收起/i.test(fb.getAttribute('aria-label') || '')) return fb;"
            "    return null;"
            "  };"
            "  if (visLinks().length === 0) {"
            "    let clickedOpen = false;"
            "    const dl = Date.now() + 2200;"
            "    while (Date.now() < dl && visLinks().length === 0) {"
            "      if (!clickedOpen) {"
            "        const openBtn = findOpenSidebarBtn();"
            "        if (openBtn && typeof openBtn.click === 'function') {"
            "          openBtn.click();"
            "          clickedOpen = true;"
            "        }"
            "      }"
            "      await sleep(120);"
            "    }"
            "    if (visLinks().length > 0) await sleep(100);"
            "  }"
            "  const seen = new Map();"
            "  const harvest = () => {"
            "    for (const a of visLinks()) {"
            "      const h = (a.getAttribute('href') || '').split('?')[0].split('#')[0].replace(/\\/+$/, '');"
            "      const m = h.match(/\\/app\\/([a-zA-Z0-9_-]{8,})$/);"
            "      if (!m) continue;"
            "      const cid = m[1];"
            "      if (seen.has(cid)) continue;"
            "      const row = a.closest('[data-test-id*=\"conversation\"], .conversation-items-container, li') || a.parentElement || a;"
            "      const btn = row ? row.querySelector('button[aria-label]') : null;"
            "      const label = (((a.innerText || '') + ' ' + (a.getAttribute('aria-label') || '') + ' ' + (btn ? (btn.getAttribute('aria-label') || '') : '')).trim()).slice(0, 240);"
            "      seen.set(cid, label);"
            "    }"
            "  };"
            "  harvest();"
            "  const first = visLinks()[0];"
            "  let scroller = null;"
            "  let cur = first ? first.parentElement : null;"
            "  while (cur && cur !== document.body) {"
            "    if (cur.scrollHeight > cur.clientHeight + 20) { scroller = cur; break; }"
            "    cur = cur.parentElement;"
            "  }"
            "  if (scroller) {"
            "    for (let i = 0; i < 3; i++) {"
            "      scroller.scrollTop += Math.max(520, Math.floor(scroller.clientHeight * 0.85));"
            "      await sleep(150);"
            "      harvest();"
            "    }"
            "    scroller.scrollTop = 0;"
            "  }"
            "  return Array.from(seen.entries()).map(([chat_id, label]) => ({ chat_id, label }));"
            "})()"
        )
        with contextlib.suppress(Exception):
            raw = await asyncio.wait_for(self.evaluate_js(js, session_id=sid), timeout=4.5)
            if isinstance(raw, list):
                return [x for x in raw if isinstance(x, dict) and x.get("chat_id")]
        return []

    async def delete_conversation(
        self,
        chat_id: str,
        *,
        session_id: str | None = None,
        timeout_s: float = 2.8,
    ) -> dict[str, Any]:
        """Delete ONE exact whitelisted Gemini conversation in-place (<4s ceiling, top-bar or sidebar)."""
        cid = str(chat_id or "").strip()
        if not is_valid_gemini_chat_id(cid):
            return {"deleted": False, "status": "invalid_chat_id", "chat_id": cid}

        created_tid = ""
        sid = session_id
        try:
            if sid is None and self._handler is None and self._ws is not None and self._default_session_id is None:
                created_tid = await self.create_tab("about:blank")
                sid = await self.attach_to_target(created_tid)
                await self.install_visibility_lock(session_id=sid)
                await self.activate_target(created_tid)
                await self.send(
                    "Page.navigate",
                    {"url": "https://gemini.google.com/app"},
                    session_id=sid,
                )
                await self.wait_for_page_ready(session_id=sid, timeout_s=8.0)
            else:
                sid = self._effective_session(sid)

            cid_json = json.dumps(cid, ensure_ascii=True)
            budget_ms = max(900, min(5200, int(float(timeout_s) * 1000)))
            js = (
                "(async () => {"
                "  const sleep = (ms) => new Promise((r) => setTimeout(r, ms));"
                f"  const chatId = {cid_json};"
                f"  const deadline = Date.now() + {budget_ms};"
                "  const isVisibleEl = (el) => {"
                "    if (!el || typeof el.getBoundingClientRect !== 'function') return true;"
                "    const r = el.getBoundingClientRect();"
                "    if (!r || r.width < 8 || r.height < 8) return false;"
                "    const cs = window.getComputedStyle ? window.getComputedStyle(el) : null;"
                "    return !cs || (cs.display !== 'none' && cs.visibility !== 'hidden');"
                "  };"
                "  const isCurrentChat = () => {"
                "    const p = (location.pathname || '').replace(/\\/+$/, '');"
                "    return p.endsWith('/app/' + chatId);"
                "  };"
                "  const allSidebarLinks = () => Array.from(document.querySelectorAll("
                "    'bard-sidenav a[href*=\"/app/\"], side-navigation-v2 a[href*=\"/app/\"], '"
                "    + '[data-test-id=\"all-conversations\"] a[href*=\"/app/\"], nav a[href*=\"/app/\"], a[href*=\"/app/\"]'"
                "  )).filter((a) => /\\/app\\/[a-zA-Z0-9_-]{6,}/.test(a.getAttribute('href') || ''));"
                "  const visibleSidebarLinks = () => allSidebarLinks().filter(isVisibleEl);"
                "  const findLink = () => {"
                "    return visibleSidebarLinks().find((a) => {"
                "      const h = (a.getAttribute('href') || '').split('?')[0].split('#')[0].replace(/\\/+$/, '');"
                "      return h.endsWith('/app/' + chatId);"
                "    }) || null;"
                "  };"
                "  const findAnyDomLink = () => {"
                "    return allSidebarLinks().find((a) => {"
                "      const h = (a.getAttribute('href') || '').split('?')[0].split('#')[0].replace(/\\/+$/, '');"
                "      return h.endsWith('/app/' + chatId);"
                "    }) || null;"
                "  };"
                "  const findOpenSidebarBtn = () => {"
                "    const btns = Array.from(document.querySelectorAll('button, [role=\"button\"]'));"
                "    const byAria = btns.find((b) => {"
                "      const aria = (b.getAttribute('aria-label') || '').trim();"
                "      if (/new chat|新对话|发起新对话|close|关闭|collapse|收起/i.test(aria)) return false;"
                "      return /open sidebar|展开边栏|打开边栏|main menu|主菜单|show sidebar|显示边栏/i.test(aria);"
                "    });"
                "    if (byAria) return byAria;"
                "    const fb = document.querySelector('[data-test-id=\"side-nav-menu-button\"], [data-test-id=\"side-nav-sparkle-button\"]');"
                "    if (fb && !/new chat|新对话|发起新对话|close|关闭|collapse|收起/i.test(fb.getAttribute('aria-label') || '')) return fb;"
                "    return null;"
                "  };"
                "  const findScopedRow = (link) => {"
                "    const explicit = link.closest('[data-test-id*=\"conversation\"], .conversation-items-container, .conversation-list-item, li');"
                "    if (explicit && explicit.querySelectorAll('a[href*=\"/app/\"]').length <= 1) return explicit;"
                "    let cur = link.parentElement;"
                "    let best = cur;"
                "    for (let depth = 0; depth < 3 && cur; depth++) {"
                "      if (cur.querySelectorAll('a[href*=\"/app/\"]').length > 1) break;"
                "      best = cur;"
                "      cur = cur.parentElement;"
                "    }"
                "    return best;"
                "  };"
                "  const clickDeleteInOpenMenu = async (expectDomLink) => {"
                "    let delItem = null;"
                "    const menuDl = Math.min(deadline, Date.now() + 650);"
                "    while (Date.now() < menuDl && !delItem) {"
                "      await sleep(80);"
                "      const menuItems = Array.from(document.querySelectorAll('[role=\"menuitem\"], gem-menu-item, .cdk-overlay-pane button, .mat-mdc-menu-item'));"
                "      delItem = menuItems.find((el) => {"
                "        const tid = (el.getAttribute?.('data-test-id') || '').toLowerCase();"
                "        const txt = ((el.innerText || '') + ' ' + (el.getAttribute?.('aria-label') || '')).trim();"
                "        const lines = txt.split(/\\r?\\n/).map((s) => s.trim()).filter(Boolean);"
                "        return tid.includes('delete') || lines.some((ln) => /^(delete|删除|删除对话)$/i.test(ln));"
                "      }) || null;"
                "    }"
                "    if (!delItem || typeof delItem.click !== 'function') {"
                "      document.dispatchEvent(new KeyboardEvent('keydown', { key: 'Escape', bubbles: true }));"
                "      return null;"
                "    }"
                "    delItem.click();"
                "    let confirmBtn = null;"
                "    const dlgDl = Math.min(deadline, Date.now() + 800);"
                "    while (Date.now() < dlgDl && !confirmBtn) {"
                "      await sleep(80);"
                "      const dlgBtns = Array.from(document.querySelectorAll('[role=\"dialog\"] button, [role=\"alertdialog\"] button, dialog button, mat-dialog-container button, .cdk-overlay-pane button'));"
                "      confirmBtn = dlgBtns.find((b) => {"
                "        const tid = (b.getAttribute?.('data-test-id') || '').toLowerCase();"
                "        const txt = ((b.innerText || '') + ' ' + (b.getAttribute?.('aria-label') || '')).trim();"
                "        if (/cancel|取消/i.test(txt)) return false;"
                "        return tid.includes('confirm') || tid.includes('delete') || /^(delete|confirm|删除|确认删除|确定)$/i.test(txt);"
                "      }) || null;"
                "    }"
                "    if (!confirmBtn || typeof confirmBtn.click !== 'function') return 'confirm_button_not_found';"
                "    confirmBtn.click();"
                "    const isGone = () => expectDomLink ? (!findAnyDomLink()) : (!findAnyDomLink() && !isCurrentChat());"
                "    while (Date.now() < deadline) {"
                "      await sleep(120);"
                "      if (isGone()) {"
                "        await sleep(750);"
                "        return 'deleted';"
                "      }"
                "    }"
                "    if (isGone()) {"
                "      await sleep(750);"
                "      return 'deleted';"
                "    }"
                "    return 'still_present_after_confirm';"
                "  };"
                "  if (isCurrentChat()) {"
                "    const topBtn = document.querySelector("
                "      '[data-test-id*=\"conversation-actions\"] button, button[data-test-id*=\"conversation-actions\"], '"
                "      + '[data-test-id=\"conversation-title\"], button[aria-label*=\"conversation actions\" i], '"
                "      + 'button[aria-label*=\"conversation options\" i], button[aria-label*=\"对话操作\"], button[aria-label*=\"对话选项\"], '"
                "      + 'header button[aria-label*=\"More options\" i], header button[aria-label*=\"更多选项\"]'"
                "    );"
                "    if (topBtn && !topBtn.closest('bard-sidenav, side-navigation-v2') && typeof topBtn.click === 'function') {"
                "      topBtn.click();"
                "      const topRes = await clickDeleteInOpenMenu(false);"
                "      if (topRes === 'deleted') return { deleted: true, status: 'deleted', chat_id: chatId };"
                "    }"
                "  }"
                "  let link = findLink();"
                "  if (!link && visibleSidebarLinks().length === 0 && Date.now() < deadline) {"
                "    let clickedOpen = false;"
                "    const openDl = Math.min(deadline - 250, Date.now() + 2300);"
                "    while (Date.now() < openDl && visibleSidebarLinks().length === 0) {"
                "      if (!clickedOpen) {"
                "        const openBtn = findOpenSidebarBtn();"
                "        if (openBtn && typeof openBtn.click === 'function') {"
                "          openBtn.click();"
                "          clickedOpen = true;"
                "        }"
                "      }"
                "      await sleep(120);"
                "    }"
                "    if (visibleSidebarLinks().length > 0) await sleep(100);"
                "    link = findLink();"
                "  }"
                "  if (!link && visibleSidebarLinks().length === 0) {"
                "    const bodyTxt = (document.body?.innerText || '');"
                "    if (/no recent chats|暂无最近对话|没有对话记录/i.test(bodyTxt)) {"
                "      return { deleted: false, status: 'not_found', chat_id: chatId };"
                "    }"
                "    return { deleted: false, status: 'sidebar_not_loaded', chat_id: chatId };"
                "  }"
                "  let reachedBottom = true;"
                "  if (!link && Date.now() < deadline - 450) {"
                "    let scroller = null;"
                "    const firstVis = visibleSidebarLinks()[0];"
                "    let curEl = firstVis ? firstVis.parentElement : null;"
                "    while (curEl && curEl !== document.body) {"
                "      if (curEl.scrollHeight > curEl.clientHeight + 20) { scroller = curEl; break; }"
                "      curEl = curEl.parentElement;"
                "    }"
                "    if (!scroller) {"
                "      scroller = Array.from(document.querySelectorAll('infinite-scroller, [data-test-id=\"all-conversations\"], side-navigation-v2 div, bard-sidenav div, nav')).find("
                "        (el) => el.scrollHeight > el.clientHeight + 20"
                "      ) || null;"
                "    }"
                "    if (scroller) {"
                "      reachedBottom = false;"
                "      for (let step = 0; step < 10 && !link && Date.now() < deadline - 480; step++) {"
                "        const prevTop = scroller.scrollTop;"
                "        scroller.scrollTop += Math.max(520, Math.floor(scroller.clientHeight * 0.85));"
                "        await sleep(170);"
                "        link = findLink();"
                "        if (scroller.scrollTop + scroller.clientHeight >= scroller.scrollHeight - 24 && scroller.scrollTop === prevTop) {"
                "          reachedBottom = true;"
                "          break;"
                "        }"
                "      }"
                "      if (!link && scroller.scrollTop + scroller.clientHeight >= scroller.scrollHeight - 24) {"
                "        reachedBottom = true;"
                "      }"
                "    }"
                "  }"
                "  if (!link) {"
                "    return { deleted: false, status: reachedBottom ? 'not_found' : 'not_in_loaded_window', chat_id: chatId };"
                "  }"
                "  try { link.scrollIntoView({ block: 'nearest' }); } catch (_) {}"
                "  const row = findScopedRow(link);"
                "  if (row && typeof row.dispatchEvent === 'function') {"
                "    row.dispatchEvent(new MouseEvent('mouseenter', { bubbles: true }));"
                "    row.dispatchEvent(new MouseEvent('mouseover', { bubbles: true }));"
                "    await sleep(100);"
                "  }"
                "  const moreSel = 'button[data-test-id*=\"actions\"], button[aria-label*=\"More options\" i], button[aria-label*=\"更多选项\"], button.conversation-actions-menu-button, button[aria-haspopup=\"menu\"]';"
                "  const moreBtn = row ? row.querySelector(moreSel) : null;"
                "  if (!moreBtn || typeof moreBtn.click !== 'function') {"
                "    return { deleted: false, status: 'more_button_not_found', chat_id: chatId };"
                "  }"
                "  moreBtn.click();"
                "  const sideRes = await clickDeleteInOpenMenu(true);"
                "  if (sideRes === 'deleted') return { deleted: true, status: 'deleted', chat_id: chatId };"
                "  return { deleted: false, status: sideRes || 'delete_menu_item_not_found', chat_id: chatId };"
                "})()"
            )
            res = await asyncio.wait_for(
                self.evaluate_js(js, session_id=sid),
                timeout=max(2.0, float(timeout_s) + 1.8),
            )
            if isinstance(res, dict):
                return res
            return {"deleted": False, "status": "unexpected_result", "chat_id": cid}
        except asyncio.TimeoutError:
            return {"deleted": False, "status": "timeout", "chat_id": cid}
        finally:
            if created_tid:
                with contextlib.suppress(Exception):
                    await self.close_tab(created_tid)

    async def reload_page(self, *, session_id: str | None = None) -> None:
        sid = self._effective_session(session_id)
        await self.send("Page.reload", {"ignoreCache": False}, session_id=sid)

    async def create_tab(
        self,
        url: str = "https://gemini.google.com/app",
        *,
        background: bool = False,
    ) -> str:
        params: dict[str, Any] = {"url": url}
        if background:
            params["background"] = True
        res = await self.send("Target.createTarget", params)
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
