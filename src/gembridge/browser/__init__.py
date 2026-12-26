"""Cross-platform browser isolation, dynamic locator, and multi-account CDP pool."""

from gembridge.browser.auto_allow import (
    FALLBACK_ALLOW_LABELS,
    PRIMARY_ALLOW_LABELS,
    build_auto_allow_js,
    evaluate_auto_allow_candidate,
    install_auto_allow_via_cdp,
)
from gembridge.browser.cdp_client import (
    AccountCapabilities,
    CDPClient,
    CDPSelection,
    DiscoveredModel,
    classify_and_select_model,
    list_cdp_http_targets,
    pick_highest_thinking_tier,
    wait_for_cdp_debugger_url,
)
from gembridge.browser.isolator import (
    ISOLATION_LABELS,
    VISIBILITY_OVERRIDE_JS,
    DesktopIsolator,
    IsolatedProcess,
    IsolationMode,
    build_linux_xvfb_commands,
    build_startupinfo_classes,
    pointer_width_bits,
)
from gembridge.browser.pool import (
    FanoutAssignment,
    MultiAccountWorkerPool,
    RalphLoopSupervisor,
    TabSession,
    WorkerSlotState,
)
from gembridge.browser.resolver import (
    BROWSER_PRIORITY,
    BrowserBinary,
    BrowserEnvironmentResolver,
    ResolvedEnvironment,
    VerifiedProfileInfo,
)

__all__ = [
    "BROWSER_PRIORITY",
    "FALLBACK_ALLOW_LABELS",
    "ISOLATION_LABELS",
    "PRIMARY_ALLOW_LABELS",
    "VISIBILITY_OVERRIDE_JS",
    "AccountCapabilities",
    "BrowserBinary",
    "BrowserEnvironmentResolver",
    "CDPClient",
    "CDPSelection",
    "DesktopIsolator",
    "DiscoveredModel",
    "FanoutAssignment",
    "IsolatedProcess",
    "IsolationMode",
    "MultiAccountWorkerPool",
    "RalphLoopSupervisor",
    "ResolvedEnvironment",
    "TabSession",
    "VerifiedProfileInfo",
    "WorkerSlotState",
    "build_auto_allow_js",
    "build_linux_xvfb_commands",
    "build_startupinfo_classes",
    "classify_and_select_model",
    "evaluate_auto_allow_candidate",
    "install_auto_allow_via_cdp",
    "list_cdp_http_targets",
    "pick_highest_thinking_tier",
    "pointer_width_bits",
    "wait_for_cdp_debugger_url",
]
