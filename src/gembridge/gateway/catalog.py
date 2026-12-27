"""MCP 2026 tool catalog, strict schemas, annotations, and worker/profile filtering."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Literal

ToolScope = Literal["hub", "worker", "both"]

READ_ONLY_TOOL_NAMES = frozenset(
    {
        "list_workspaces",
        "read_file",
        "list_tree",
        "search_code",
        "git_status_diff",
        "get_task_status",
        "poll_bg_task",
        "list_bg_tasks",
        "list_snapshots",
        "read_files",
        "batch_workspace_ops",
    }
)

WORKER_ONLY_TOOLS = frozenset(
    {"get_pending_task", "report_task_done", "save_task_checkpoint"}
)
HOST_ONLY_TOOLS = frozenset(
    {
        "dispatch_autonomous_mission",
        "get_task_status",
        "list_snapshots",
        "rollback_changeset",
    }
)
PROFILE_HIDDEN: dict[str, frozenset[str]] = {"dev": WORKER_ONLY_TOOLS}


@dataclass(frozen=True, slots=True)
class ToolAnnotationsSpec:
    title: str
    read_only_hint: bool
    destructive_hint: bool
    idempotent_hint: bool
    open_world_hint: bool = False

    def to_dict(self) -> dict[str, Any]:
        return {
            "title": self.title,
            "readOnlyHint": self.read_only_hint,
            "destructiveHint": self.destructive_hint,
            "idempotentHint": self.idempotent_hint,
            "openWorldHint": self.open_world_hint,
        }


@dataclass(frozen=True, slots=True)
class ToolSpec:
    name: str
    description: str
    input_schema: dict[str, Any]
    annotations: ToolAnnotationsSpec
    scope: ToolScope = "both"

    def to_mcp_dict(self) -> dict[str, Any]:
        return {
            "name": self.name,
            "description": self.description,
            "inputSchema": self.input_schema,
            "annotations": self.annotations.to_dict(),
        }


def _s(desc: str, **extra: Any) -> dict[str, Any]:
    return {"type": "string", "description": desc, **extra}


def _i(desc: str, **extra: Any) -> dict[str, Any]:
    return {"type": "integer", "description": desc, **extra}


def _num(desc: str, **extra: Any) -> dict[str, Any]:
    return {"type": "number", "description": desc, **extra}


def _b(desc: str, **extra: Any) -> dict[str, Any]:
    return {"type": "boolean", "description": desc, **extra}


def _obj(props: dict[str, Any], required: list[str] | None = None) -> dict[str, Any]:
    schema: dict[str, Any] = {
        "type": "object",
        "properties": props,
        "additionalProperties": False,
    }
    if required:
        schema["required"] = required
    return schema


def _an(title: str, *, ro: bool, destructive: bool = False, idem: bool = True) -> ToolAnnotationsSpec:
    return ToolAnnotationsSpec(
        title=title,
        read_only_hint=ro,
        destructive_hint=destructive,
        idempotent_hint=idem,
    )


def _tool(
    name: str,
    title: str,
    description: str,
    props: dict[str, Any],
    required: list[str] | None = None,
    *,
    ro: bool,
    destructive: bool = False,
    idem: bool = True,
    scope: ToolScope = "both",
) -> ToolSpec:
    return ToolSpec(
        name=name,
        description=description,
        input_schema=_obj(props, required),
        annotations=_an(title, ro=ro, destructive=destructive, idem=idem),
        scope=scope,
    )


def build_tool_catalog() -> list[ToolSpec]:
    """Return the authoritative 20-tool MCP catalog."""
    backend = _s("Optional backend id from list_workspaces; omit for primary local root.")
    tools: list[ToolSpec] = []
    tools.append(
        _tool(
            "list_workspaces",
            "List Workspaces",
            "List registered local and remote backends with workspace roots.",
            {},
            ro=True,
        )
    )
    tools.append(
        _tool(
            "read_file",
            "Read File",
            "Read UTF-8 text strictly by lines or read an image as an MCP image block; "
            "set mode='outline' for a compact symbol outline.",
            {
                "path": _s("File path relative to a workspace root."),
                "backend_id": backend,
                "start_line": _i("First 1-based line to return.", minimum=1),
                "end_line": _i("Last 1-based line to return.", minimum=1),
                "max_bytes": _i("Byte budget for this call.", minimum=256, maximum=32768),
                "show_line_numbers": _b("Prefix lines with line numbers.", default=True),
                "mode": _s("text (default) or outline (symbols only).", enum=["text", "outline"]),
                "max_symbols": _i("Maximum symbols for outline mode.", minimum=1, maximum=500),
            },
            ["path"],
            ro=True,
        )
    )
    tools.append(
        _tool(
            "list_tree",
            "List Directory Tree",
            "List directory entries up to max_depth and max_entries.",
            {
                "path": _s("Directory path.", default="."),
                "backend_id": backend,
                "max_depth": _i("Maximum depth 1-10.", minimum=1, maximum=10),
                "max_entries": _i("Maximum entries 1-500.", minimum=1, maximum=500),
                "include_hidden": _b("Include dot files and dirs.", default=False),
            },
            ro=True,
        )
    )
    tools.append(
        _tool(
            "search_code",
            "Search Code",
            "Search files (ripgrep --json first, Python fallback) respecting .gitignore.",
            {
                "query": _s("Literal text or regex to search for."),
                "path": _s("File or directory path to search.", default="."),
                "backend_id": backend,
                "regex": _b("Treat query as a regular expression.", default=False),
                "case_sensitive": _b("Case-sensitive search.", default=False),
                "max_matches": _i("Maximum matches 1-200.", minimum=1, maximum=200),
                "glob": _s("Filename glob filter, e.g. *.py."),
                "context_lines": _i("Lines of context before/after each match (0-5).", minimum=0, maximum=5),
                "include_hidden": _b("Include hidden files.", default=False),
            },
            ["query"],
            ro=True,
        )
    )
    tools.append(
        _tool(
            "git_status_diff",
            "Git Status & Diff",
            "Return bounded git status and optional diff for a workspace.",
            {
                "backend_id": backend,
                "cwd": _s("Working directory relative to a root."),
                "include_diff": _b("Include git diff output.", default=True),
                "stat_only": _b("Use diff --stat only.", default=False),
            },
            ro=True,
        )
    )
    tools.append(
        _tool(
            "batch_workspace_ops",
            "Batch Workspace Read Operations",
            "Execute up to 12 read-only ops (list_tree, search_code, read_file, git_status_diff) "
            "in 1 MCP call under a shared byte budget.",
            {
                "ops": {
                    "type": "array",
                    "description": "Ordered read-only sub-operations (1-12).",
                    "minItems": 1,
                    "maxItems": 12,
                    "items": _obj(
                        {
                            "op": _s(
                                "Read-only sub-operation kind.",
                                enum=["list_tree", "search_code", "read_file", "git_status_diff"],
                            ),
                            "backend_id": backend,
                            "path": _s("Target file or directory path."),
                            "query": _s("Search text or regex for search_code."),
                            "regex": _b("Regex search flag.", default=False),
                            "case_sensitive": _b("Case-sensitive search flag.", default=False),
                            "max_matches": _i("Maximum search matches 1-200.", minimum=1, maximum=200),
                            "glob": _s("Filename glob filter for search_code."),
                            "context_lines": _i("Context lines (0-5).", minimum=0, maximum=5),
                            "include_hidden": _b("Include dot files.", default=False),
                            "max_depth": _i("Tree depth 1-10.", minimum=1, maximum=10),
                            "max_entries": _i("Tree entries 1-500.", minimum=1, maximum=500),
                            "start_line": _i("First 1-based line for read_file.", minimum=1),
                            "end_line": _i("Last 1-based line for read_file.", minimum=1),
                            "max_bytes": _i("Per-op byte cap.", minimum=256, maximum=32768),
                            "show_line_numbers": _b("Prefix line numbers.", default=True),
                            "mode": _s("read_file mode.", enum=["text", "outline"]),
                            "max_symbols": _i("Max outline symbols.", minimum=1, maximum=500),
                            "cwd": _s("Working directory for git_status_diff."),
                            "include_diff": _b("Include git diff.", default=True),
                            "stat_only": _b("Use git diff --stat.", default=False),
                        },
                        ["op"],
                    ),
                },
                "backend_id": backend,
                "max_bytes": _i(
                    "Shared total byte budget across all sub-operations.",
                    minimum=256,
                    maximum=32768,
                    default=16384,
                ),
            },
            ["ops"],
            ro=True,
        )
    )
    tools.append(
        _tool(
            "get_task_status",
            "Get Task Status",
            "Query a task or mission status and its verified receipt.",
            {"task_id": _s("Task or mission id.")},
            ["task_id"],
            ro=True,
        )
    )
    tools.append(
        _tool(
            "get_pending_task",
            "Get Pending Task",
            "Worker-only: fetch and optionally claim the assigned pending/handoff TaskCapsule.",
            {
                "task_id": _s("Optional specific task id."),
                "claim": _b("Claim the task (sets status running); false peeks only.", default=True),
                "checkpoint_note": _s("Optional concise progress note saved to task metadata."),
            },
            ro=False,
        )
    )
    tools.append(
        _tool(
            "save_task_checkpoint",
            "Save Task Checkpoint",
            "Worker-only: record concise progress & remaining steps before a fresh-tab handoff.",
            {
                "task_id": _s("Optional task id (auto-resolved from active session if omitted)."),
                "next_steps": _s("Short handoff note describing completed work and next steps."),
            },
            ["next_steps"],
            ro=False,
            idem=True,
        )
    )
    options = {
        "type": "array",
        "description": "Atomic file operations applied in order.",
        "minItems": 1,
        "items": _obj(
            {
                "op": _s("Operation type.", enum=["write", "patch", "delete", "move"]),
                "path": _s("Source file path."),
                "destination": _s("Move target path (must not exist)."),
                "content": _s("Full content for write."),
                "patch": _s("Patch text for patch."),
                "expected_sha256": _s("Expected current sha256, or absent."),
            },
            ["op", "path"],
        ),
    }
    tools.append(
        _tool(
            "apply_changeset",
            "Apply Atomic Changeset",
            "Atomically apply write/patch/delete/move operations with per-root CAS snapshots, "
            "optimistic locks, and optional verification command.",
            {
                "operations": options,
                "backend_id": backend,
                "task_id": _s("Optional task id for receipt correlation."),
                "note": _s("Short note stored in snapshot and receipt."),
                "verify_command": _s("Command run after all edits succeed."),
                "verify_cwd": _s("Working directory for verify_command."),
                "verify_timeout_s": _num("Verify timeout in seconds.", minimum=1, maximum=600),
            },
            ["operations"],
            ro=False,
            destructive=True,
            idem=False,
        )
    )
    tools.append(
        _tool(
            "exec_command",
            "Execute Command",
            "Execute a foreground guarded command with optional explicit shell.",
            {
                "command": _s("Shell command to run."),
                "backend_id": backend,
                "cwd": _s("Working directory relative to a root."),
                "timeout_s": _num("Timeout in seconds (1-600).", minimum=1, maximum=600),
                "task_id": _s("Optional task id for ground-truth ledger."),
                "shell": _s(
                    "Shell on Windows: auto, powershell, pwsh, cmd, bash.",
                    enum=["auto", "powershell", "pwsh", "cmd", "bash"],
                    default="auto",
                ),
            },
            ["command"],
            ro=False,
            destructive=True,
            idem=False,
        )
    )
    tools.append(
        _tool(
            "rollback_changeset",
            "Rollback Changeset",
            "Atomically roll back CAS snapshot(s) created by apply_changeset.",
            {"snapshot_id": _s("Snapshot id from apply_changeset or list_snapshots."), "backend_id": backend},
            ["snapshot_id"],
            ro=False,
            destructive=True,
        )
    )
    tools.append(
        _tool(
            "report_task_done",
            "Report Task Done",
            "Worker-only: complete a delegated task and compute a <=3 KB Ground-Truth receipt.",
            {
                "task_id": _s("Task id to complete."),
                "status": _s(
                    "Outcome status.",
                    enum=["completed", "failed", "needs_human", "paused"],
                    default="completed",
                ),
                "summary": _s("Short summary of the result.", default=""),
            },
            ["task_id"],
            ro=False,
            idem=True,
        )
    )
    tools.append(
        _tool(
            "dispatch_autonomous_mission",
            "Dispatch Autonomous Mission",
            "Queue an autonomous mission for a Gemini Web worker; defaults to Chat + Temporary Chat "
            "mode and returns quota_exhausted fallback_to_host=true when no usable quota remains.",
            {
                "title": _s("Short mission title."),
                "instructions": _s("Full task instructions."),
                "backend_id": backend,
                "project_id": _s("Project/tab group id.", default="default"),
                "context_files": {
                    "type": "array",
                    "description": "Optional context file paths.",
                    "items": {"type": "string"},
                },
                "task_weight": _s("Routing weight.", enum=["fast", "deep"], default="deep"),
                "execution_mode": _s(
                    "Gemini Web mode: 'chat' (default, Temporary Chat, saves microVM quota) or 'task'.",
                    enum=["chat", "task"],
                    default="chat",
                ),
                "expected_duration_s": _num(
                    "Optional expected duration in seconds (60-1800) for adaptive supervision pacing.",
                    minimum=60,
                    maximum=1800,
                ),
                "max_turns": _i("Maximum supervision turns (1-50).", minimum=1, maximum=50, default=12),
                "acceptance_command": _s(
                    "Optional shell command enforced by report_task_done before completion is accepted (must exit 0)."
                ),
                "scope_paths": {
                    "type": "array",
                    "description": "Optional relative/absolute path prefixes this task is allowed to modify.",
                    "items": {"type": "string"},
                },
            },
            ["instructions"],
            ro=False,
            idem=False,
            scope="hub",
        )
    )
    tools.append(
        _tool(
            "start_bg_task",
            "Start Background Task",
            "Launch a long-running command in the background and return its task_id and PID.",
            {
                "command": _s("Shell command to run in background."),
                "backend_id": backend,
                "cwd": _s("Working directory relative to a root."),
                "task_id": _s("Optional custom task id (must be unique)."),
            },
            ["command"],
            ro=False,
            destructive=True,
            idem=False,
        )
    )
    tools.append(
        _tool(
            "poll_bg_task",
            "Poll Background Task",
            "Poll background task state/output from a byte cursor without blocking.",
            {
                "task_id": _s("Background task id."),
                "backend_id": backend,
                "cursor": _i("Byte cursor from previous poll.", minimum=0, default=0),
                "max_bytes": _i("Maximum output bytes per poll.", minimum=256, maximum=16384, default=6144),
            },
            ["task_id"],
            ro=True,
        )
    )
    tools.append(
        _tool(
            "cancel_bg_task",
            "Cancel Background Task",
            "Terminate a running background task and its process tree.",
            {"task_id": _s("Background task id."), "backend_id": backend},
            ["task_id"],
            ro=False,
            destructive=True,
        )
    )
    tools.append(
        _tool(
            "list_bg_tasks",
            "List Background Tasks",
            "List active and recent background task ids, states, and PIDs.",
            {"backend_id": backend},
            ro=True,
        )
    )
    tools.append(
        _tool(
            "read_files",
            "Read Multiple Files",
            "Read several text files in one call under one shared byte budget.",
            {
                "files": {
                    "type": "array",
                    "description": "Files to read in order.",
                    "minItems": 1,
                    "maxItems": 20,
                    "items": _obj(
                        {
                            "path": _s("File path."),
                            "start_line": _i("First line.", minimum=1),
                            "end_line": _i("Last line.", minimum=1),
                            "mode": {"type": "string", "enum": ["text", "outline"]},
                            "max_symbols": _i("Maximum symbols for outline mode.", minimum=1, maximum=500),
                        },
                        ["path"],
                    ),
                },
                "backend_id": backend,
                "max_bytes": _i("Shared total byte budget.", minimum=256, maximum=32768, default=8192),
                "show_line_numbers": _b("Prefix lines with line numbers.", default=True),
            },
            ["files"],
            ro=True,
        )
    )
    tools.append(
        _tool(
            "list_snapshots",
            "List Snapshots",
            "List CAS snapshots so you can pick snapshot_id for rollback_changeset.",
            {"backend_id": backend},
            ro=True,
        )
    )
    return tools


TOOL_CATALOG: tuple[ToolSpec, ...] = tuple(build_tool_catalog())


def list_tools_for_scope(
    scope: ToolScope,
    profile: str | None = None,
    is_public_alias: bool = False,
) -> list[dict[str, Any]]:
    """Return MCP Tool definitions visible on an endpoint and optional profile.

    Worker endpoints (scope='worker') and public connector alias (/mcp when not profile='dev')
    hide host-only management/snapshot tools to minimize per-turn Gemini schema token cost.
    """
    prof = (profile or "").strip().lower()
    hidden = set(PROFILE_HIDDEN.get(prof, frozenset()))
    if is_public_alias:
        hidden.add("dispatch_autonomous_mission")
    if scope == "worker" or (is_public_alias and prof != "dev"):
        hidden.update(HOST_ONLY_TOOLS)
    return [
        spec.to_mcp_dict()
        for spec in TOOL_CATALOG
        if (spec.scope == "both" or spec.scope == scope) and spec.name not in hidden
    ]


def validate_read_only_annotations(catalog: list[ToolSpec] | tuple[ToolSpec, ...] = TOOL_CATALOG) -> bool:
    """Assert that every mandated read-only tool declares readOnlyHint=True, destructiveHint=False."""
    by_name = {spec.name: spec for spec in catalog}
    for name in READ_ONLY_TOOL_NAMES:
        spec = by_name.get(name)
        if spec is None:
            return False
        if not spec.annotations.read_only_hint or spec.annotations.destructive_hint:
            return False
    return True
