"""Pydantic v2 domain models for GemBridge Studio."""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator

BackendKind = Literal["local", "ssh", "wsl", "docker", "peer"]
PermissionMode = Literal["full_auto", "workspace_only", "read_only"]
ModelSelectionMode = Literal["auto", "custom"]
ExecutionMode = Literal["auto", "chat", "task"]
QuotaAction = Literal["drain"]
TunnelMode = Literal["cloudflare_quick", "cloudflare_named", "ngrok"]
TaskStatus = Literal[
    "pending",
    "dispatched",
    "handoff_pending",
    "running",
    "paused",
    "completed",
    "failed",
    "cancelled",
    "needs_human",
]

IN_FLIGHT_TASK_STATUSES: tuple[str, ...] = ("dispatched", "handoff_pending", "running")


def utc_now_iso() -> str:
    """Return current UTC timestamp in ISO-8601 format (seconds precision)."""
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


class WorkspaceRoot(BaseModel):
    """A registered project directory exposed by an ExecutionBackend."""

    model_config = ConfigDict(extra="ignore")

    root_id: str = Field(min_length=1, description="Stable short identifier for routing.")
    path: str = Field(min_length=1, description="Absolute local or remote root directory path.")
    label: str = ""
    read_only: bool = False
    is_primary: bool = False


class SSHOptions(BaseModel):
    """Agentless asyncssh connection settings."""

    model_config = ConfigDict(extra="ignore")

    host: str = Field(min_length=1)
    port: int = Field(default=22, ge=1, le=65535)
    username: str = ""
    identity_file: str | None = None
    password_env: str | None = None
    proxy_jump: str | None = None
    known_hosts: str | None = None
    bg_base_dir: str = ".gembridge/bg"
    connect_timeout_s: float = Field(default=15.0, gt=0.0)


class WSLOptions(BaseModel):
    """WSL distribution targeting settings."""

    model_config = ConfigDict(extra="ignore")

    distro: str = Field(min_length=1)
    user: str | None = None


class DockerOptions(BaseModel):
    """Running Docker container targeting settings."""

    model_config = ConfigDict(extra="ignore")

    container: str = Field(min_length=1)
    user: str | None = None
    workdir: str | None = None


class PeerOptions(BaseModel):
    """Paired peer GemBridge Hub settings."""

    model_config = ConfigDict(extra="ignore")

    hub_url: str = Field(min_length=1)
    pairing_code: str = Field(min_length=6, max_length=6)
    token_env: str | None = None
    timeout_s: float = Field(default=30.0, gt=0.0)


class BackendConfig(BaseModel):
    """Unified configuration across all ExecutionBackend adapters."""

    model_config = ConfigDict(extra="ignore")

    backend_id: str = ""
    kind: BackendKind
    label: str = ""
    roots: list[WorkspaceRoot] = Field(default_factory=list)
    permission_mode: PermissionMode = "full_auto"
    full_access: bool = False
    ssh: SSHOptions | None = None
    wsl: WSLOptions | None = None
    docker: DockerOptions | None = None
    peer: PeerOptions | None = None


class ChangesetOperation(BaseModel):
    """A single atomic file operation within an apply_changeset batch."""

    model_config = ConfigDict(extra="ignore")

    op: Literal["write", "patch", "delete", "move"]
    path: str = Field(min_length=1)
    destination: str | None = None
    content: str | None = None
    patch: str | None = None
    expected_sha256: str | None = None


class SnapshotFileEntry(BaseModel):
    """Per-file CAS copy-on-write state before and after an operation."""

    model_config = ConfigDict(extra="ignore")

    rel_path: str
    existed_before: bool
    sha256_before: str | None = None
    size_before: int | None = None
    mode_before: int | None = None
    existed_after: bool | None = None
    sha256_after: str | None = None


class SnapshotManifest(BaseModel):
    """Metadata describing an incremental CAS snapshot for 1-click rollback."""

    model_config = ConfigDict(extra="ignore")

    snapshot_id: str = Field(min_length=1)
    task_id: str | None = None
    root_path: str
    created_at: str = Field(default_factory=utc_now_iso)
    note: str = ""
    entries: list[SnapshotFileEntry] = Field(default_factory=list)


class FileChangeRecord(BaseModel):
    """Independently verified SHA-256 change record for a touched file."""

    model_config = ConfigDict(extra="ignore")

    path: str
    action: Literal["created", "modified", "deleted", "unchanged"]
    pre_sha256: str | None = None
    post_sha256: str | None = None
    bytes_after: int | None = None


class CommandRecord(BaseModel):
    """Compact ground-truth execution record for a command invocation."""

    model_config = ConfigDict(extra="ignore")

    command: str
    exit_code: int | None
    duration_ms: int = 0
    timed_out: bool = False
    stdout_excerpt: str = ""
    stderr_excerpt: str = ""


class TaskCapsule(BaseModel):
    """Full prompt capsule fetched over MCP while CDP sends only a short trigger."""

    model_config = ConfigDict(extra="ignore")

    task_id: str = Field(min_length=1)
    project_id: str = "default"
    backend_id: str = "local"
    account_id: str | None = None
    title: str = ""
    instructions: str
    context_files: list[str] = Field(default_factory=list)
    acceptance_command: str | None = None
    scope_paths: list[str] = Field(default_factory=list)
    model_mode: ModelSelectionMode = "auto"
    selected_model: str | None = None
    task_weight: Literal["fast", "deep"] = "deep"
    execution_mode: ExecutionMode = "chat"
    expected_duration_s: float | None = Field(default=None, ge=60.0, le=1800.0)
    status: TaskStatus = "pending"
    snapshot_id: str | None = None
    created_at: str = Field(default_factory=utc_now_iso)
    updated_at: str = Field(default_factory=utc_now_iso)
    metadata: dict[str, str] = Field(default_factory=dict)

    def short_trigger_suffix(self) -> str:
        """Return the text appended after @{app_name} for initial task claim."""
        return f" 领取任务 #{self.task_id} 并调用 get_pending_task(task_id='{self.task_id}')"

    def short_trigger(self, app_name: str = "GemBridge") -> str:
        """Return a compact trigger string for CDP injection."""
        return f"@{app_name}{self.short_trigger_suffix()}"

    def handoff_trigger_suffix(self) -> str:
        """Return the text appended after @{app_name} for Fresh-Tab Baton Handoff."""
        return (
            f" 接力继续任务 #{self.task_id}，请先调用 "
            f"get_pending_task(task_id='{self.task_id}') 获取已完成变更账本与剩余目标，"
            "已落盘无误的文件严禁重复重读，切勿重复已完成工作，完成后调用 report_task_done"
        )

    def handoff_trigger(self, app_name: str = "GemBridge") -> str:
        """Return the compact Fresh-Tab Baton Handoff trigger string."""
        return f"@{app_name}{self.handoff_trigger_suffix()}"


class GroundTruthReceipt(BaseModel):
    """Verified <= 3 KB summary computed independently of LLM claims."""

    model_config = ConfigDict(extra="ignore")

    task_id: str
    status: TaskStatus
    summary: str = ""
    snapshot_id: str | None = None
    files_changed: list[FileChangeRecord] = Field(default_factory=list)
    omitted_files_count: int = 0
    commands: list[CommandRecord] = Field(default_factory=list)
    omitted_commands_count: int = 0
    generated_at: str = Field(default_factory=utc_now_iso)
    truncated: bool = False


class TunnelConfig(BaseModel):
    """Configuration for one of the three supported HTTPS tunnel modes."""

    model_config = ConfigDict(extra="ignore")

    mode: TunnelMode = "cloudflare_quick"
    hostname: str | None = None
    token: str | None = None
    token_env: str | None = None
    ngrok_domain: str | None = None
    ngrok_authtoken: str | None = None
    ngrok_authtoken_env: str | None = None
    prefer_http2: bool = False


class AccountSlotConfig(BaseModel):
    """Persistent isolated Gemini Web worker account configuration."""

    model_config = ConfigDict(extra="ignore")

    account_id: str = Field(min_length=1)
    label: str = ""
    email: str | None = None
    profile_dir: str | None = None
    cdp_port: int | None = Field(default=None, ge=1024, le=65535)
    model_mode: ModelSelectionMode = "auto"
    custom_model_label: str | None = None
    enabled: bool = True
    paused: bool = False
    needs_human: bool = False
    reserve_percent: int = Field(default=0, ge=0, le=99)
    current_reserve_percent: int = Field(default=0, ge=0, le=99)
    weekly_reserve_percent: int = Field(default=0, ge=0, le=99)
    quota_action: QuotaAction = "drain"
    usage: dict[str, Any] | None = None

    @field_validator("quota_action", mode="before")
    @classmethod
    def _coerce_drain(cls, _val: Any) -> QuotaAction:
        return "drain"


class AppConfig(BaseModel):
    """Top-level persistent GemBridge Studio configuration."""

    model_config = ConfigDict(extra="ignore")

    app_name: str = "GemBridge"
    listen_host: str = "127.0.0.1"
    listen_port: int = Field(default=18765, ge=1024, le=65535)
    permission_mode: PermissionMode = "full_auto"
    cas_max_bytes: int = Field(default=50 * 1024 * 1024, ge=1024)
    output_max_bytes: int = Field(default=6144, ge=1024, le=16384)
    idle_hibernate_s: int = Field(default=180, ge=30)
    browser_storage_dir: str | None = None
    plugin_dir: str | None = None
    tunnel: TunnelConfig = Field(default_factory=TunnelConfig)
    backends: list[BackendConfig] = Field(default_factory=list)
    accounts: list[AccountSlotConfig] = Field(default_factory=list)
    default_backend_id: str = "local"
    listen_port_locked: bool = False
    hub_key: str | None = None
    worker_keys: dict[str, str] = Field(default_factory=dict)
    model_mode: ModelSelectionMode = "auto"
    custom_model_label: str | None = None
    unlock_single_project_session_limit: bool = False
    max_concurrent_tabs_per_account: int = Field(default=5, ge=1, le=10)
    auto_delete_task_chats: bool = True

    @field_validator("auto_delete_task_chats", mode="before")
    @classmethod
    def _force_auto_cleanup(cls, _val: Any) -> bool:
        return True
