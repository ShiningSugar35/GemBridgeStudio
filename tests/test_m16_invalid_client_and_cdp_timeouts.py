"""Regression tests for CDP command timeout, usage refresh timeout, and invalid_client isolation."""

from __future__ import annotations

import asyncio
from pathlib import Path
from typing import Any

import pytest

from gembridge.browser.cdp_client import CDPClient
from gembridge.browser.pool import MultiAccountWorkerPool
from gembridge.browser.usage import UsageSnapshot
from gembridge.browser.usage_ops import refresh_usage
from gembridge.core.models import AccountSlotConfig


async def test_cdp_send_timeout_resets_transport_and_releases_lock() -> None:
    closed: list[bool] = []

    class _HangingWS:
        async def send(self, _raw: str) -> None:
            return None

        async def recv(self) -> str:
            await asyncio.sleep(5.0)
            return "{}"

        async def close(self) -> None:
            closed.append(True)

    client = CDPClient("ws://127.0.0.1:9321/devtools/browser/test")
    client._ws = _HangingWS()
    client._target_sessions["t1"] = "s1"
    client._default_session_id = "s1"

    with pytest.raises(TimeoutError, match="timed out"):
        await client.send("Browser.getVersion", timeout_s=0.05)

    await asyncio.sleep(0)
    assert closed == [True]
    assert client._ws is None
    assert client._target_sessions == {}
    assert client._default_session_id is None
    assert not client._lock.locked()


async def test_refresh_usage_times_out_cleanly_preserving_previous_snapshot(
    tmp_path: Path, monkeypatch: Any
) -> None:
    pool = MultiAccountWorkerPool(storage_root=tmp_path / "profiles")
    slot = pool.register_account(
        AccountSlotConfig(account_id="account-2", email="a2@example.com")
    )
    slot.usage = UsageSnapshot(
        current_usage="14% used",
        weekly_limit="6% used",
        fetched_at=100.0,
        ok=True,
    )
    slot.hibernated = False

    class _HungCDP:
        async def ensure_page_session(self) -> str:
            await asyncio.sleep(5.0)
            return "s1"

    slot.cdp_client = _HungCDP()  # type: ignore[assignment]

    async def _no_heal(_slot: Any) -> None:
        return None

    monkeypatch.setattr(pool, "ensure_live_cdp", _no_heal)
    snap = await refresh_usage(pool, "account-2", wake_if_hibernated=False, timeout_s=0.05)
    assert snap.ok is False
    assert snap.current_usage == "14% used"
    assert snap.weekly_limit == "6% used"
    assert "timed out" in (snap.error or "")
