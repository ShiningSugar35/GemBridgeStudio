# GemBridge Studio (`GeminiMCP`) Index Card

## Architecture Map
- `src/gembridge/core/`: Task state machine, CAS incremental snapshots & rollback, ground-truth ledger, output budget, permission policy.
- `src/gembridge/backends/`: `ExecutionBackend` adapters (`local`, agentless `ssh`, `wsl`, `docker`, `peer`).
- `src/gembridge/gateway/`: Single-port multiplexed Streamable HTTP MCP Hub + Worker endpoints, No-Auth / OAuth 2.1, `apply_changeset`, `dispatch_autonomous_mission`.
- `src/gembridge/tunnels/`: `CloudflareQuick`, `CloudflareNamed` (QUIC->HTTP/2 fallback), `Ngrok` (proxy env stripping).
- `src/gembridge/browser/`: Cross-platform `DesktopIsolator` (Win64/Win32 + Linux Xvfb), dynamic browser/cache resolver, multi-account worker pool, dynamic model/thinking CDP driver, Shadow-DOM auto-allow.
- `src/gembridge/integrations/`: Account-agnostic Antigravity Desktop/IDE/`agy` CLI plugin + generic agent MCP/hook/rule installer.
- `src/gembridge/ui/`: Zero-Node ES-Module Web Console (`<150 KB`), Windows tray, plain-language Doctor.
- `tests/`: Automated unit and integration tests.

## Lean Engineering Rules
- Keep production repo clean of scaffolding, temporary files, and secrets.
- Batch file edits and run single-pass checks (`ruff check` + targeted `pytest`).
- On Windows PowerShell 5.1, use `;` (not `&&`/`||`), CRLF for `.bat`/`.cmd`, UTF-8 with BOM for `.ps1`, and `ensure_ascii=True` for cross-process JSON.
