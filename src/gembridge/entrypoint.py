"""Unified entry point for the frozen standalone GemBridge Studio executable.

Supports:
- ``GemBridge.exe`` -> native desktop window (default).
- ``GemBridge.exe -m <module> [args...]`` -> runs the module as ``python -m <module>``
  would, so Antigravity MCP entries, hooks, and CLI self-restarts keep the exact same
  command layout while pointing at the self-contained executable.
- ``GemBridge.exe <cli-command> [args...]`` -> direct CLI subcommand (serve, restart, etc.).
"""

from __future__ import annotations

import runpy
import sys
from collections.abc import Sequence

_CLI_COMMANDS = frozenset(
    {
        "serve",
        "launch",
        "restart",
        "stop",
        "status",
        "wake",
        "doctor",
        "install-agent",
    }
)


def _exit_code(code: object) -> int:
    if code is None:
        return 0
    return code if isinstance(code, int) else 1


def main(argv: Sequence[str] | None = None) -> int:
    args = list(sys.argv[1:] if argv is None else argv)

    if args and args[0] == "-m" and len(args) >= 2:
        mod = args[1]
        old_argv = list(sys.argv)
        sys.modules.pop(mod, None)
        sys.argv = [mod] + args[2:]
        try:
            runpy.run_module(mod, run_name="__main__", alter_sys=True)
            return 0
        except SystemExit as exc:
            return _exit_code(exc.code)
        finally:
            sys.argv = old_argv

    if args and args[0] in _CLI_COMMANDS:
        from gembridge.cli import main as cli_main

        try:
            return _exit_code(cli_main(args))
        except SystemExit as exc:
            return _exit_code(exc.code)

    if "--hook-pre-tool" in args:
        old_argv = list(sys.argv)
        sys.modules.pop("gembridge.integrations.antigravity", None)
        sys.argv = ["gembridge.integrations.antigravity"] + args
        try:
            runpy.run_module("gembridge.integrations.antigravity", run_name="__main__", alter_sys=True)
            return 0
        except SystemExit as exc:
            return _exit_code(exc.code)
        finally:
            sys.argv = old_argv

    from gembridge.desktop import main as desktop_main

    return _exit_code(desktop_main(args))


if __name__ == "__main__":
    raise SystemExit(main())
