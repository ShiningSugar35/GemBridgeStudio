"""Zero-Tampermonkey native CDP Shadow-DOM auto-allow payload."""

from __future__ import annotations

import json
from typing import Any

PRIMARY_ALLOW_LABELS: tuple[str, ...] = ("always allow", "始终允许")
FALLBACK_ALLOW_LABELS: tuple[str, ...] = ("allow once", "允许一次", "allow", "允许", "run", "运行")


def evaluate_auto_allow_candidate(
    button_label: str,
    context_text: str,
    app_names: list[str],
    *,
    max_context_chars: int = 2500,
) -> tuple[bool, str]:
    """Python reference guard mirroring the injected JS Shadow-DOM scoping rules."""
    label = (button_label or "").strip().lower()
    if not label:
        return False, "empty_label"

    tier = ""
    if any(p in label for p in PRIMARY_ALLOW_LABELS):
        tier = "primary"
    elif any(f in label for f in FALLBACK_ALLOW_LABELS):
        tier = "fallback"
    else:
        return False, "label_not_allow"

    ctx = (context_text or "")[:max_context_chars].lower()
    normalized_apps = [a.strip().lower() for a in app_names if a and a.strip()]
    if not normalized_apps:
        return False, "empty_app_whitelist"
    if not any(app in ctx for app in normalized_apps):
        return False, "app_not_in_context"
    return True, tier


def build_auto_allow_js(
    app_names: list[str],
    *,
    poll_interval_ms: int = 600,
    max_context_chars: int = 2500,
) -> str:
    """Generate idempotent Shadow-DOM piercing JS scoped strictly to registered app names."""
    apps_json = json.dumps([a.strip().lower() for a in app_names if a.strip()], ensure_ascii=True)
    primary_json = json.dumps(list(PRIMARY_ALLOW_LABELS), ensure_ascii=True)
    fallback_json = json.dumps(list(FALLBACK_ALLOW_LABELS), ensure_ascii=True)
    poll_ms = max(200, int(poll_interval_ms))
    ctx_limit = max(200, int(max_context_chars))

    return f"""(() => {{
  if (window.__gembridgeAutoAllowInstalled) return "already_installed";
  window.__gembridgeAutoAllowInstalled = true;
  const APP_WHITELIST = {apps_json};
  const PRIMARY_LABELS = {primary_json};
  const FALLBACK_LABELS = {fallback_json};
  const MAX_CTX = {ctx_limit};
  const clickedButtons = new WeakSet();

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

  function scopedContextText(btn) {{
    let node = btn;
    let best = "";
    for (let i = 0; i < 14 && node; i++) {{
      const txt = (node.innerText || node.textContent || "").trim();
      if (txt.length > 0 && txt.length <= MAX_CTX) best = txt;
      if (txt.length > MAX_CTX) break;
      node = node.parentElement || (node.getRootNode && node.getRootNode().host) || null;
    }}
    return best.slice(0, MAX_CTX).toLowerCase();
  }}

  function matchesWhitelist(ctx) {{
    if (!APP_WHITELIST.length) return false;
    return APP_WHITELIST.some((name) => ctx.includes(name));
  }}

  function dispatchFullClick(btn) {{
    const opts = {{ bubbles: true, cancelable: true, composed: true }};
    btn.dispatchEvent(new PointerEvent("pointerdown", opts));
    btn.dispatchEvent(new MouseEvent("mousedown", opts));
    btn.dispatchEvent(new PointerEvent("pointerup", opts));
    btn.dispatchEvent(new MouseEvent("mouseup", opts));
    btn.click();
  }}

  function scanOnce() {{
    const btns = queryAllDeep(document, "button, [role='button']");
    let fallbackTarget = null;
    for (const btn of btns) {{
      if (clickedButtons.has(btn) || btn.disabled) continue;
      const label = (btn.innerText || btn.getAttribute("aria-label") || "").trim().toLowerCase();
      if (!label) continue;
      const isPrimary = PRIMARY_LABELS.some((p) => label.includes(p));
      const isFallback = !isPrimary && FALLBACK_LABELS.some((f) => label.includes(f));
      if (!isPrimary && !isFallback) continue;
      const ctx = scopedContextText(btn);
      if (!matchesWhitelist(ctx)) continue;
      if (isPrimary) {{
        clickedButtons.add(btn);
        dispatchFullClick(btn);
        return "clicked_primary";
      }}
      if (!fallbackTarget) fallbackTarget = btn;
    }}
    if (fallbackTarget) {{
      clickedButtons.add(fallbackTarget);
      dispatchFullClick(fallbackTarget);
      return "clicked_fallback";
    }}
    return "idle";
  }}

  const observer = new MutationObserver(() => scanOnce());
  if (document.documentElement) {{
    observer.observe(document.documentElement, {{ childList: true, subtree: true }});
  }}
  window.__gembridgeAutoAllowTimer = setInterval(scanOnce, {poll_ms});
  scanOnce();
  return "installed";
}})();"""


async def install_auto_allow_via_cdp(
    cdp_client: Any,
    app_names: list[str],
    *,
    poll_interval_ms: int = 600,
    max_context_chars: int = 2500,
    session_id: str | None = None,
) -> str:
    """Attach auto-allow script natively via CDP without any browser extension."""
    js = build_auto_allow_js(
        app_names,
        poll_interval_ms=poll_interval_ms,
        max_context_chars=max_context_chars,
    )
    # Target.setAutoAttach is a browser/root command; Page/Runtime commands go to Page Session.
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
