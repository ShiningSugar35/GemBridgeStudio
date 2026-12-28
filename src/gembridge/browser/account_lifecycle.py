"""Persisted pause/resume lifecycle with concise Agent handoff notifications."""

from __future__ import annotations

import contextlib
from typing import Any

PAUSE_PROMPT = (
    "【GemBridge 系统通知】当前 Gemini 账号已被用户暂停使用。请立即停止继续修改代码或调用工具。"
    "若你在执行 GemBridge 委派任务（管线1），请调用 report_task_done，status 填 \"paused\"，"
    "summary 写一两句话的当前进度后结束；若是与用户直接协作（管线2），"
    "请直接用一两句话向用户汇报当前进度后结束。"
)
RESUME_PROMPT = (
    "【GemBridge 系统通知】账号已恢复使用。请从刚才暂停处继续完成当前任务，"
    "完成后按原要求调用 report_task_done。"
)


async def pause_account(
    account_id: str, *, pool: Any, hub: Any, notice: str
) -> dict[str, Any]:
    slot = pool.slots.get(account_id)
    if slot is None:
        return {"found": False, "paused": False}
    if slot.paused:
        return {"found": True, "paused": True, "paused_tasks": [], "notified_tabs": 0}
    slot.paused = True
    if getattr(slot, "config", None) is not None:
        slot.config.paused = True
    paused_tasks = hub.task_store.pause_running_for_account(account_id, notice)
    notified = 0
    if slot.cdp_client is not None and slot.tabs:
        for tab in list(slot.tabs.values()):
            if not tab.session_id:
                continue
            with contextlib.suppress(Exception):
                if await slot.cdp_client.send_prompt_text(PAUSE_PROMPT, session_id=tab.session_id):
                    notified += 1
    return {
        "found": True,
        "paused": True,
        "paused_tasks": paused_tasks,
        "notified_tabs": notified,
    }


async def resume_account(
    account_id: str, *, pool: Any, hub: Any, scheduler: Any | None = None
) -> dict[str, Any]:
    slot = pool.slots.get(account_id)
    if slot is None:
        return {"found": False, "paused": False}
    if not slot.paused:
        return {"found": True, "paused": False, "resumed_tasks": [], "notified_tabs": 0}
    slot.paused = False
    slot.consecutive_unclaimed_handshakes = 0
    slot.needs_human = False
    slot.needs_human_reason = None
    if getattr(slot, "config", None) is not None:
        slot.config.paused = False
    notified = 0
    browser_ready = slot.cdp_client is not None and bool(slot.tabs)
    if browser_ready:
        for tab in list(slot.tabs.values()):
            if not tab.session_id:
                continue
            with contextlib.suppress(Exception):
                if await slot.cdp_client.send_prompt_text(RESUME_PROMPT, session_id=tab.session_id):
                    notified += 1
        resumed = hub.task_store.resume_paused_for_account(account_id, requeue=False)
    elif scheduler is not None:
        resumed = scheduler.requeue_paused_for_account(account_id)
    else:
        resumed = hub.task_store.resume_paused_for_account(account_id, requeue=True)
    return {
        "found": True,
        "paused": False,
        "resumed_tasks": resumed,
        "notified_tabs": notified,
        "requeued": not browser_ready,
    }
