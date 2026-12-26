"""Pure-Python websockets CDP client for dynamic model/tier control and Task Capsules."""

from __future__ import annotations

import asyncio
import contextlib
import json
import time
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from typing import Any

import httpx

from gembridge.browser.isolator import VISIBILITY_OVERRIDE_JS
from gembridge.core.models import ModelSelectionMode, TaskCapsule

# Dynamic reasoning/thinking intensity keywords ranked ascending (novel labels fall back to index)
_TIER_RANK_KEYWORDS: tuple[tuple[str, int], ...] = (
    ("none", 0),
    ("minimal", 10),
    ("low", 20),
    ("低", 20),
    ("medium", 30),
    ("balanced", 30),
    ("中", 30),
    ("high", 40),
    ("高", 40),
    ("xhigh", 50),
    ("extra", 50),
    ("max", 60),
    ("deep", 60),
    ("最高", 60),
)

_FAST_MODEL_HINTS = ("flash", "lite", "fast", "mini", "turbo", "快速")
_DEEP_MODEL_HINTS = ("pro", "thinking", "reason", "ultra", "carbon", "neon", "helium", "deep", "推理", "深度")


@dataclass(slots=True)
class DiscoveredModel:
    label: str
    thinking_tiers: list[str] = field(default_factory=list)


@dataclass(slots=True)
class AccountCapabilities:
    models: list[DiscoveredModel] = field(default_factory=list)
    active_model: str | None = None
    active_tier: str | None = None
    account_email: str | None = None


@dataclass(frozen=True, slots=True)
class CDPSelection:
    model_label: str
    thinking_tier: str | None
    mode: ModelSelectionMode
    reason: str


def _rank_tier(tier_label: str, index: int) -> tuple[int, int]:
    lower = tier_label.strip().lower()
    best = 0
    for keyword, score in _TIER_RANK_KEYWORDS:
        if keyword in lower:
            best = max(best, score)
    return best, index


def pick_highest_thinking_tier(tiers: list[str]) -> str | None:
    """Select the highest reasoning/thinking tier exposed by the model's live DOM."""
    if not tiers:
        return None
    ranked = sorted(
        enumerate(tiers),
        key=lambda item: _rank_tier(item[1], item[0]),
        reverse=True,
    )
    return ranked[0][1]


def classify_and_select_model(
    capabilities: AccountCapabilities,
    *,
    mode: ModelSelectionMode = "auto",
    task_weight: str = "deep",
    custom_model_label: str | None = None,
    custom_thinking_tier: str | None = None,
) -> CDPSelection:
    """Resolve Auto (task-weighted + max reasoning tier) or Custom explicit model/tier.

    Never supports 'follow current web model'.
    """
    if not capabilities.models:
        raise ValueError("No live Gemini Web models discovered for this account.")

    if mode == "custom":
        if not custom_model_label:
            raise ValueError("Custom mode requires an explicit custom_model_label.")
        target = next(
            (m for m in capabilities.models if m.label.lower() == custom_model_label.lower()),
            None,
        )
        if target is None:
            raise ValueError(
                f"Requested custom model {custom_model_label!r} not exposed by account DOM."
            )
        chosen_tier: str | None = None
        if target.thinking_tiers:
            if custom_thinking_tier:
                matched_tier = next(
                    (t for t in target.thinking_tiers if t.lower() == custom_thinking_tier.lower()),
                    None,
                )
                if matched_tier is None:
                    raise ValueError(
                        f"Requested tier {custom_thinking_tier!r} not available on {target.label!r}."
                    )
                chosen_tier = matched_tier
            else:
                chosen_tier = pick_highest_thinking_tier(target.thinking_tiers)
        return CDPSelection(
            model_label=target.label,
            thinking_tier=chosen_tier,
            mode="custom",
            reason="Explicit user Custom selection.",
        )

    # Auto mode: classify fast vs deep and ALWAYS choose highest available reasoning tier
    hints = _FAST_MODEL_HINTS if task_weight == "fast" else _DEEP_MODEL_HINTS
    best_model = max(
        capabilities.models,
        key=lambda m: (
            sum(1 for h in hints if h in m.label.lower()),
            len(m.thinking_tiers),
        ),
    )
    highest_tier = pick_highest_thinking_tier(best_model.thinking_tiers)
    return CDPSelection(
        model_label=best_model.label,
        thinking_tier=highest_tier,
        mode="auto",
        reason=f"Auto ({task_weight}) selected highest supported reasoning tier.",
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

    async def ensure_page_session(self, target_id: str | None = None) -> str | None:
        """Ensure an active flattened Page session exists, preferring Gemini Web tabs."""
        if target_id:
            return await self.attach_to_target(target_id)
        if self._default_session_id is not None:
            return self._default_session_id
        targets = await self.list_targets()
        pages = [t for t in targets if t.get("type") == "page" and t.get("targetId")]
        if not pages:
            return None
        preferred = next(
            (t for t in pages if "gemini.google.com" in str(t.get("url") or "").lower()),
            pages[0],
        )
        return await self.attach_to_target(str(preferred["targetId"]))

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

    async def discover_account_models(self, *, session_id: str | None = None) -> AccountCapabilities:
        """Query the live Gemini Web DOM model picker (opening menu briefly if closed)."""
        sid = self._effective_session(session_id)
        js = (
            "(async () => {"
            "  const sleep = (ms) => new Promise((r) => setTimeout(r, ms));"
            "  const menuSel = '[role=\"menuitem\"], [role=\"menuitemradio\"], [role=\"option\"], "
            "    [data-test-id*=\"model\"], [data-model-option], .mat-mdc-menu-item';"
            "  const tierSel = '[data-thinking-tier], [data-test-id*=\"thinking\"], [role=\"option\"]';"
            "  const triggerSel = 'bard-mode-switcher button, [data-test-id*=\"bard-mode-menu\"], "
            "button[aria-label*=\"model\" i], button[aria-label*=\"模型\"]';"
            "  const TRIGGER_HINT_RE = /gemini|flash|pro|ultra|thinking|helium|carbon|neon|fast|deep|2\\.|3\\.|模型|模式|推理|思考/i;"
            "  const BAD_LABELS = new Set(['upload', 'push_pin', 'edit', 'delete', 'share', 'more_vert', "
            "'mark_chat_unread', 'report', 'flag', 'content_copy', 'thumb_up', 'thumb_down', 'close', 'settings']);"
            "  const LABEL_HINT_RE = /gemini|flash|pro|ultra|thinking|helium|carbon|neon|fast|deep|2\\.|3\\.|推理|快速|思考|高级|模型/i;"
            "  let openedTrigger = null;"
            "  let items = Array.from(document.querySelectorAll(menuSel));"
            "  if (!items.length) {"
            "    const triggers = Array.from(document.querySelectorAll(triggerSel));"
            "    const trigger = triggers.find((b) => {"
            "      if (b.closest('[role=\"menu\"], nav, [role=\"navigation\"]')) return false;"
            "      if (b.getAttribute('role') === 'menuitem' || b.getAttribute('role') === 'menuitemradio') return false;"
            "      const txt = ((b.innerText || '') + ' ' + (b.getAttribute('aria-label') || '')).trim();"
            "      return TRIGGER_HINT_RE.test(txt) || Boolean(b.closest('bard-mode-switcher'));"
            "    });"
            "    if (trigger && typeof trigger.click === 'function') {"
            "      trigger.click();"
            "      openedTrigger = trigger;"
            "      await sleep(250);"
            "      items = Array.from(document.querySelectorAll(menuSel));"
            "    }"
            "  }"
            "  const seen = new Set();"
            "  const models = [];"
            "  for (const el of items) {"
            "    const rawLabel = (el.innerText || el.getAttribute('aria-label') || '').trim().split('\\n')[0].trim();"
            "    if (!rawLabel || rawLabel.length > 80 || seen.has(rawLabel.toLowerCase())) continue;"
            "    const low = rawLabel.toLowerCase();"
            "    if (BAD_LABELS.has(low)) continue;"
            "    if (!/[a-z\\u4e00-\\u9fff]/.test(low) && !/[\\u4e00-\\u9fff]/.test(rawLabel)) continue;"
            "    if (!LABEL_HINT_RE.test(rawLabel)) continue;"
            "    seen.add(low);"
            "    const tiers = Array.from(el.querySelectorAll(tierSel))"
            "      .map((t) => (t.innerText || t.getAttribute('aria-label') || '').trim())"
            "      .filter((s) => s && s.toLowerCase() !== low && !BAD_LABELS.has(s.toLowerCase()));"
            "    models.push({ label: rawLabel, thinking_tiers: Array.from(new Set(tiers)) });"
            "  }"
            "  const activeModel = document.querySelector('[data-active-model], bard-mode-switcher button')?.textContent?.trim() || null;"
            "  const activeTier = document.querySelector('[data-active-tier]')?.textContent?.trim() || null;"
            "  const acctEl = document.querySelector('a[aria-label*=\"@\"], button[aria-label*=\"@\"]');"
            "  const acctLabel = acctEl ? (acctEl.getAttribute('aria-label') || '') : '';"
            "  const em = acctLabel.match(/[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\\.[A-Za-z]{2,}/);"
            "  if (openedTrigger) {"
            "    document.dispatchEvent(new KeyboardEvent('keydown', { key: 'Escape', bubbles: true }));"
            "  }"
            "  return { models, active_model: activeModel, active_tier: activeTier, account_email: em ? em[0] : null };"
            "})()"
        )
        raw = await self.evaluate_js(js, session_id=sid) or {}
        models = [
            DiscoveredModel(
                label=str(m.get("label", "")).strip(),
                thinking_tiers=[str(t).strip() for t in (m.get("thinking_tiers") or []) if str(t).strip()],
            )
            for m in (raw.get("models") or [])
            if str(m.get("label", "")).strip()
        ]
        return AccountCapabilities(
            models=models,
            active_model=raw.get("active_model"),
            active_tier=raw.get("active_tier"),
            account_email=raw.get("account_email"),
        )

    async def select_model_and_tier(
        self,
        selection: CDPSelection,
        *,
        session_id: str | None = None,
    ) -> bool:
        """Click the selected model and thinking tier in the live Gemini Web DOM."""
        sid = self._effective_session(session_id)
        m_json = json.dumps(selection.model_label, ensure_ascii=True)
        t_json = json.dumps(selection.thinking_tier or "", ensure_ascii=True)
        js = (
            f"(async () => {{"
            f"  const sleep = (ms) => new Promise((r) => setTimeout(r, ms));"
            f"  const targetModel = {m_json}.toLowerCase();"
            f"  const targetTier = {t_json}.toLowerCase();"
            f"  const menuSel = '[role=\"menuitem\"], [role=\"menuitemradio\"], [role=\"option\"], "
            f"    [data-test-id*=\"model\"], [data-model-option], .mat-mdc-menu-item';"
            f"  const tierSel = '[data-thinking-tier], [data-test-id*=\"thinking\"], [role=\"option\"], [role=\"menuitemradio\"]';"
            f"  let opts = Array.from(document.querySelectorAll(menuSel));"
            f"  if (!opts.length) {{"
            f"    const trigger = document.querySelector('bard-mode-switcher button, button[data-test-id*=\"bard-mode-menu\"], button[aria-label*=\"model\" i], button[aria-label*=\"模型\"], button[aria-haspopup=\"menu\"]');"
            f"    if (trigger) {{ trigger.click(); await sleep(250); opts = Array.from(document.querySelectorAll(menuSel)); }}"
            f"  }}"
            f"  const m = opts.find((el) => (el.innerText || el.getAttribute('aria-label') || '').trim().toLowerCase().includes(targetModel));"
            f"  if (!m) return false;"
            f"  m.click();"
            f"  if (targetTier) {{"
            f"    await sleep(180);"
            f"    const tiers = Array.from(document.querySelectorAll(tierSel));"
            f"    const t = tiers.find((el) => (el.innerText || el.getAttribute('aria-label') || '').trim().toLowerCase().includes(targetTier));"
            f"    if (t) t.click();"
            f"  }}"
            f"  return true;"
            f"}})()"
        )
        return bool(await self.evaluate_js(js, session_id=sid))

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
            "  const sendBtn = document.querySelector("
            "    'button[aria-label*=\"Send\" i], button[aria-label*=\"发送\"], button.send-button, button[data-test-id*=\"send\"]'"
            "  );"
            "  if (sendBtn && !sendBtn.disabled) {"
            "    sendBtn.click();"
            "  } else {"
            "    box.dispatchEvent(new KeyboardEvent('keydown', {key: 'Enter', code: 'Enter', bubbles: true}));"
            "  }"
            "  return true;"
            "})()"
        )

    async def inject_task_trigger(
        self,
        capsule: TaskCapsule,
        *,
        app_name: str = "GemBridge",
        session_id: str | None = None,
    ) -> str:
        """Type ONLY the short Task Capsule trigger string into Gemini's composer."""
        sid = self._effective_session(session_id)
        trigger = capsule.short_trigger(app_name)
        js = self._composer_insert_and_send_js(trigger)
        await self.evaluate_js(js, session_id=sid)
        return trigger

    async def is_generating(self, *, session_id: str | None = None) -> bool:
        sid = self._effective_session(session_id)
        js = (
            "(() => Boolean(document.querySelector("
            "'button[aria-label*=\"Stop\" i], button[aria-label*=\"停止\"], "
            "[data-generating=\"true\"], [aria-busy=\"true\"], mat-progress-spinner, "
            ".stop-icon, [data-test-id*=\"stop\"]'"
            ")))()"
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

    async def fetch_usage_limits(self, *, session_id: str | None = None) -> dict[str, Any]:
        """Silently open Settings > Usage limits on the current Gemini tab and return text."""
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

    async def reload_page(self, *, session_id: str | None = None) -> None:
        sid = self._effective_session(session_id)
        await self.send("Page.reload", {"ignoreCache": False}, session_id=sid)

    async def create_tab(self, url: str = "https://gemini.google.com/app") -> str:
        res = await self.send("Target.createTarget", {"url": url})
        return str(res.get("targetId") or "")

    async def close_tab(self, target_id: str) -> None:
        self._target_sessions.pop(target_id, None)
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
