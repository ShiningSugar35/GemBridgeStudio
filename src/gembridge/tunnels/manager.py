"""Unified TunnelManager for Cloudflare Quick, Cloudflare Named (HTTP/2 fallback), and ngrok."""

from __future__ import annotations

import asyncio
import contextlib
import json
import os
import re
import shutil
import socket
from abc import ABC, abstractmethod
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import httpx

from gembridge.core.models import TunnelConfig, TunnelMode

_TRYCLOUDFLARE_RE = re.compile(r"https://[a-zA-Z0-9-]+\.trycloudflare\.com\b")
_PROXY_ENV_KEYS = frozenset({"HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY", "NO_PROXY"})

ProcessSpawner = Callable[[list[str], Mapping[str, str]], Awaitable[Any]]
UdpProbe = Callable[[], bool]


def strip_proxy_env(env: Mapping[str, str] | None = None) -> dict[str, str]:
    """Return a copy of env with HTTP/HTTPS/ALL/NO_PROXY stripped to avoid ERR_NGROK_9009."""
    source = env if env is not None else os.environ
    return {
        k: v
        for k, v in source.items()
        if k.upper() not in _PROXY_ENV_KEYS
    }


def parse_trycloudflare_url(text: str) -> str | None:
    """Extract a https://<id>.trycloudflare.com URL from cloudflared stderr/stdout."""
    match = _TRYCLOUDFLARE_RE.search(text or "")
    return match.group(0) if match else None


_NGROK_TUNNEL_HOST_RE = re.compile(
    r"https://[a-zA-Z0-9-]+(?:\.[a-zA-Z0-9-]+)*\.ngrok(?:-free)?\.(?:app|dev|io)\b"
)


def parse_ngrok_public_url(text: str) -> str | None:
    """Extract the public https:// tunnel URL from ngrok JSON/logfmt logs.

    Never matches documentation/dashboard links inside error messages (e.g. dashboard.ngrok.com).
    """
    for line in (text or "").splitlines():
        stripped = line.strip()
        if not stripped:
            continue
        if stripped.startswith("{"):
            try:
                obj = json.loads(stripped)
            except json.JSONDecodeError:
                continue
            if not isinstance(obj, dict):
                continue
            if str(obj.get("lvl") or "").lower() in ("eror", "error", "crit"):
                continue
            url = obj.get("url")
            if isinstance(url, str) and url.startswith("https://"):
                return url
            # Do not regex-scan JSON msg/err fields; they often contain dashboard.ngrok.com URLs.
            continue
        if "url=https://" in stripped:
            idx = stripped.index("url=https://") + 4
            candidate = stripped[idx:].split()[0].strip('"')
            if candidate.startswith("https://"):
                return candidate
        match = _NGROK_TUNNEL_HOST_RE.search(stripped)
        if match:
            return match.group(0)
    return None


def resolve_tunnel_binary(name: str, extra_paths: tuple[Path, ...] = ()) -> str | None:
    """Locate cloudflared or ngrok binary across PATH and common install locations."""
    found = shutil.which(name)
    if found:
        return found
    candidates = list(extra_paths)
    if os.name == "nt":
        exe = name if name.lower().endswith(".exe") else f"{name}.exe"
        local_app = os.environ.get("LOCALAPPDATA", "")
        prog = os.environ.get("ProgramFiles", "")
        candidates.extend(
            [
                Path(local_app) / "GemBridge" / "bin" / exe,
                Path(local_app) / "Microsoft" / "WinGet" / "Links" / exe,
                Path(local_app) / "cloudflared" / exe,
                Path(prog) / "cloudflared" / exe,
                Path(prog) / "ngrok" / exe,
                Path.home() / ".local" / "bin" / exe,
            ]
        )
        for letter in "CDEFGHIJKLMNOPQRSTUVWXYZ":
            drive = Path(f"{letter}:\\")
            if drive.exists():
                candidates.extend(
                    [
                        drive / "软件" / name / exe,
                        drive / "Tools" / name / exe,
                    ]
                )
    else:
        candidates.extend(
            [
                Path.home() / ".local" / "bin" / name,
                Path("/usr/local/bin") / name,
                Path("/usr/bin") / name,
            ]
        )
    for path in candidates:
        if path and path.is_file():
            return str(path)
    return None


def check_udp_quic_reachable(
    host: str = "region1.v2.argotunnel.com",
    port: int = 7844,
    timeout_s: float = 1.5,
) -> bool:
    """Lightweight UDP precheck to detect blocked QUIC/7844 networks."""
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock.settimeout(timeout_s)
    try:
        sock.connect((host, port))
        sock.send(b"\x00")
        return True
    except OSError:
        return False
    finally:
        sock.close()


async def probe_loopback_health(
    url: str,
    *,
    timeout_s: float = 5.0,
    transport: httpx.AsyncBaseTransport | None = None,
) -> bool:
    """Probe local loopback gateway health with trust_env=False so proxies never hijack it."""
    async with httpx.AsyncClient(
        timeout=timeout_s,
        trust_env=False,
        transport=transport,
    ) as client:
        try:
            resp = await client.get(url)
            return resp.status_code == 200
        except httpx.HTTPError:
            return False


async def _default_spawn(argv: list[str], env: Mapping[str, str]) -> asyncio.subprocess.Process:
    return await asyncio.create_subprocess_exec(
        *argv,
        env=dict(env),
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )


def build_cloudflare_quick_cmd(binary: str, local_url: str) -> list[str]:
    return [binary, "tunnel", "--no-autoupdate", "--url", local_url]


def build_cloudflare_named_cmd(
    binary: str,
    local_url: str,
    *,
    token: str | None = None,
    use_http2: bool = False,
) -> list[str]:
    cmd = [binary, "tunnel", "--no-autoupdate"]
    if use_http2:
        cmd.extend(["--protocol", "http2"])
    if token:
        cmd.extend(["run", "--token", token])
    else:
        cmd.extend(["--url", local_url])
    return cmd


def build_ngrok_cmd(
    binary: str,
    local_url: str,
    *,
    domain: str | None = None,
) -> list[str]:
    cmd = [binary, "http", local_url, "--log=stdout", "--log-format=json"]
    if domain:
        cmd.extend(["--url", domain])
    return cmd


@dataclass(slots=True)
class TunnelStatus:
    mode: TunnelMode
    running: bool
    public_url: str | None = None
    protocol: str | None = None
    error: str | None = None
    note: str | None = None


_CLOUDFLARED_SERVICE_RE = re.compile(
    r"service:\s*['\"]?https?://(?:127\.0\.0\.1|localhost|\[::1\]):(\d{2,5})", re.IGNORECASE
)


def detect_cloudflared_local_ports(extra_paths: tuple[Path, ...] = ()) -> list[int]:
    """Read locally-managed cloudflared ingress configs for loopback `service:` target ports."""
    candidates: list[Path] = list(extra_paths)
    home = Path.home()
    candidates += [home / ".cloudflared" / "config.yml", home / ".cloudflared" / "config.yaml"]
    if os.name == "nt":
        sysroot = Path(os.environ.get("SystemRoot", r"C:\Windows"))
        prog_data = Path(os.environ.get("ProgramData", r"C:\ProgramData"))
        candidates += [
            sysroot / "System32" / "config" / "systemprofile" / ".cloudflared" / "config.yml",
            prog_data / "cloudflared" / "config.yml",
        ]
    else:
        candidates += [
            Path("/etc/cloudflared/config.yml"),
            Path("/usr/local/etc/cloudflared/config.yml"),
        ]
    ports: set[int] = set()
    for path in candidates:
        try:
            text = path.read_text(encoding="utf-8", errors="replace")
        except OSError:
            continue
        for match in _CLOUDFLARED_SERVICE_RE.finditer(text):
            port = int(match.group(1))
            if 1024 <= port <= 65535:
                ports.add(port)
    return sorted(ports)


async def probe_existing_tunnel(
    hostname: str,
    *,
    expected_instance_id: str | None = None,
    timeout_s: float = 6.0,
    transport: httpx.AsyncBaseTransport | None = None,
) -> tuple[str, str]:
    """Check whether https://<hostname>/health already reaches THIS GemBridge instance.

    Returns (state, detail); state is one of online / wrong_port / mismatch / unreachable.
    Uses the system proxy settings (public internet), unlike loopback probes.
    """
    url = f"https://{hostname}/health"
    try:
        async with httpx.AsyncClient(
            timeout=timeout_s, follow_redirects=False, transport=transport
        ) as client:
            resp = await client.get(url)
    except httpx.HTTPError as exc:
        return "unreachable", str(exc)
    if resp.status_code == 200:
        try:
            data = resp.json()
        except ValueError:
            data = None
        if isinstance(data, dict) and data.get("service") == "gembridge":
            if expected_instance_id and data.get("instance_id") != expected_instance_id:
                return "mismatch", "该域名指向的是另一台 GemBridge 实例。"
            return "online", "ok"
        return "mismatch", "该域名指向的不是 GemBridge。"
    if resp.status_code in (502, 503, 504) or 520 <= resp.status_code <= 530:
        return "wrong_port", f"HTTP {resp.status_code}"
    return "mismatch", f"HTTP {resp.status_code}"


ReuseProbe = Callable[..., Awaitable[tuple[str, str]]]


class BaseTunnel(ABC):
    """Common lifecycle interface for GemBridge HTTPS tunnel providers."""

    def __init__(
        self,
        local_url: str,
        *,
        spawner: ProcessSpawner | None = None,
    ) -> None:
        self.local_url = local_url
        self._spawner: ProcessSpawner = spawner or _default_spawn
        self._proc: Any = None
        self.public_url: str | None = None
        self.protocol: str | None = None
        self.error: str | None = None
        self.note: str | None = None
        self.reused = False

    @property
    @abstractmethod
    def mode(self) -> TunnelMode: ...

    @abstractmethod
    async def start(self) -> TunnelStatus: ...

    async def stop(self) -> None:
        if self.reused:
            # Never stop a system-managed tunnel we merely adopted.
            self.reused = False
            self.public_url = None
            self.note = None
            return
        if self._proc is None:
            return
        with contextlib.suppress(ProcessLookupError, OSError):
            self._proc.terminate()
        wait = getattr(self._proc, "wait", None)
        if callable(wait):
            try:
                await asyncio.wait_for(wait(), timeout=3.0)
            except TimeoutError:
                with contextlib.suppress(ProcessLookupError, OSError):
                    self._proc.kill()
        self._proc = None

    def status(self) -> TunnelStatus:
        running = self.reused or (
            self._proc is not None and getattr(self._proc, "returncode", None) is None
        )
        return TunnelStatus(
            mode=self.mode,
            running=running,
            public_url=self.public_url,
            protocol=self.protocol,
            error=self.error,
            note=self.note,
        )


async def _read_lines_until_match(
    proc: Any,
    extractor: Callable[[str], str | None],
    *,
    timeout_s: float = 20.0,
) -> tuple[str | None, list[str]]:
    """Read stderr/stdout lines concurrently until extractor returns a match or timeout."""
    collected: list[str] = []

    async def _drain(stream: Any) -> str | None:
        if stream is None:
            return None
        while True:
            line = await stream.readline()
            if not line:
                return None
            decoded = line.decode("utf-8", errors="replace") if isinstance(line, bytes) else str(line)
            collected.append(decoded)
            found = extractor(decoded)
            if found:
                return found

    tasks = [
        asyncio.create_task(_drain(getattr(proc, "stderr", None))),
        asyncio.create_task(_drain(getattr(proc, "stdout", None))),
    ]
    try:
        done, pending = await asyncio.wait(
            tasks,
            timeout=timeout_s,
            return_when=asyncio.FIRST_COMPLETED,
        )
        result: str | None = None
        for task in done:
            val = task.result()
            if val:
                result = val
                break
        if result is None and pending:
            done2, _ = await asyncio.wait(pending, timeout=max(0.1, timeout_s / 2))
            for task in done2:
                val = task.result()
                if val:
                    result = val
                    break
        for task in tasks:
            if not task.done():
                task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await task
        return result, collected
    except Exception:
        for task in tasks:
            task.cancel()
        raise


class CloudflareQuickTunnel(BaseTunnel):
    """Zero-account trycloudflare.com quick tunnel."""

    def __init__(
        self,
        local_url: str,
        *,
        binary: str | None = None,
        spawner: ProcessSpawner | None = None,
        startup_timeout_s: float = 25.0,
    ) -> None:
        super().__init__(local_url, spawner=spawner)
        self.binary = binary
        self.startup_timeout_s = startup_timeout_s

    @property
    def mode(self) -> TunnelMode:
        return "cloudflare_quick"

    async def start(self) -> TunnelStatus:
        exe = self.binary or resolve_tunnel_binary("cloudflared")
        if not exe:
            self.error = "未找到 cloudflared，请点击一键安装或检查 PATH。"
            return self.status()
        cmd = build_cloudflare_quick_cmd(exe, self.local_url)
        self._proc = await self._spawner(cmd, dict(os.environ))
        url, logs = await _read_lines_until_match(
            self._proc,
            parse_trycloudflare_url,
            timeout_s=self.startup_timeout_s,
        )
        self.public_url = url
        self.protocol = "quic"
        if not url:
            self.error = f"未能从 cloudflared 输出中解析公网 URL：{''.join(logs)[-240:]}"
        return self.status()


class CloudflareNamedTunnel(BaseTunnel):
    """Named Cloudflare Tunnel with automatic QUIC -> HTTP/2 fallback."""

    def __init__(
        self,
        local_url: str,
        config: TunnelConfig,
        *,
        binary: str | None = None,
        spawner: ProcessSpawner | None = None,
        udp_probe: UdpProbe | None = None,
        reuse_probe: ReuseProbe | None = None,
        instance_id_provider: Callable[[], str | None] | None = None,
    ) -> None:
        super().__init__(local_url, spawner=spawner)
        self.config = config
        self.binary = binary
        self._udp_probe: UdpProbe = udp_probe or check_udp_quic_reachable
        self._reuse_probe: ReuseProbe = reuse_probe or probe_existing_tunnel
        self._instance_id_provider = instance_id_provider
        self.last_cmd: list[str] = []

    @property
    def mode(self) -> TunnelMode:
        return "cloudflare_named"

    def _local_port(self) -> str:
        tail = self.local_url.rsplit(":", 1)[-1].strip("/")
        return tail if tail.isdigit() else "?"

    async def start(self) -> TunnelStatus:
        self.error = None
        self.note = None
        host = (
            (self.config.hostname or "")
            .removeprefix("https://")
            .removeprefix("http://")
            .rstrip("/")
        )
        token = self.config.token or (
            os.environ.get(self.config.token_env) if self.config.token_env else None
        )
        if not token:
            # No token: never spawn a throwaway quick tunnel. Adopt an already-running system tunnel.
            if not host:
                self.error = "请填写固定域名；若由系统服务托管隧道，只需域名即可，否则请粘贴 Tunnel Token。"
                return self.status()
            instance_id = self._instance_id_provider() if self._instance_id_provider else None
            state, detail = await self._reuse_probe(host, expected_instance_id=instance_id)
            if state == "online":
                self.reused = True
                self.public_url = f"https://{host}"
                self.protocol = "system"
                self.note = "已复用系统 Cloudflare 隧道在线"
                return self.status()
            port = self._local_port()
            messages = {
                "wrong_port": (
                    f"系统 Cloudflare 隧道已连通，但它转发的本机端口没有 GemBridge 响应（当前监听 {port}，{detail}）。"
                    "请把『监听端口』改成系统隧道指向的端口并重启，或粘贴 Tunnel Token 由 GemBridge 自行启动。"
                ),
                "mismatch": f"{detail}请检查域名与端口，或粘贴 Tunnel Token。",
                "unreachable": f"无法从本机访问 https://{host}/health：{detail}。请检查网络或粘贴 Tunnel Token。",
            }
            self.error = messages.get(state, detail)
            return self.status()

        exe = self.binary or resolve_tunnel_binary("cloudflared")
        if not exe:
            self.error = "未找到 cloudflared，请先安装或下载。"
            return self.status()
        use_http2 = bool(self.config.prefer_http2) or not self._udp_probe()
        cmd = build_cloudflare_named_cmd(exe, self.local_url, token=token, use_http2=use_http2)
        self.last_cmd = cmd
        self.protocol = "http2" if use_http2 else "quic"
        self._proc = await self._spawner(cmd, dict(os.environ))
        if host:
            self.public_url = f"https://{host}"
        return self.status()


class NgrokTunnel(BaseTunnel):
    """ngrok static-domain tunnel stripping proxy env vars to avoid ERR_NGROK_9009."""

    def __init__(
        self,
        local_url: str,
        config: TunnelConfig,
        *,
        binary: str | None = None,
        spawner: ProcessSpawner | None = None,
        startup_timeout_s: float = 20.0,
    ) -> None:
        super().__init__(local_url, spawner=spawner)
        self.config = config
        self.binary = binary
        self.startup_timeout_s = startup_timeout_s
        self.last_env: dict[str, str] = {}
        self.last_cmd: list[str] = []

    @property
    def mode(self) -> TunnelMode:
        return "ngrok"

    async def start(self) -> TunnelStatus:
        self.error = None
        self.note = None
        self.public_url = None
        exe = self.binary or resolve_tunnel_binary("ngrok")
        if not exe:
            self.error = "未找到 ngrok，请先安装并登录配置 authtoken。"
            return self.status()
        clean_env = strip_proxy_env(os.environ)
        direct_token = self.config.ngrok_authtoken or (
            os.environ.get(self.config.ngrok_authtoken_env)
            if self.config.ngrok_authtoken_env
            else None
        )
        if direct_token:
            clean_env["NGROK_AUTHTOKEN"] = direct_token
        self.last_env = clean_env
        cmd = build_ngrok_cmd(exe, self.local_url, domain=self.config.ngrok_domain)
        self.last_cmd = cmd
        self._proc = await self._spawner(cmd, clean_env)
        url, logs = await _read_lines_until_match(
            self._proc,
            parse_ngrok_public_url,
            timeout_s=self.startup_timeout_s,
        )
        self.protocol = "https"
        if url:
            self.public_url = url
            return self.status()

        raw_tail = "".join(logs)[-600:].strip()
        proc_exited = getattr(self._proc, "returncode", None) is not None
        has_err = (
            "ERR_NGROK_" in raw_tail
            or '"lvl":"eror"' in raw_tail
            or '"lvl":"crit"' in raw_tail
            or '"err":' in raw_tail
        )
        if has_err and not proc_exited:
            wait = getattr(self._proc, "wait", None)
            if callable(wait):
                with contextlib.suppress(TimeoutError, OSError):
                    await asyncio.wait_for(wait(), timeout=1.5)
            proc_exited = getattr(self._proc, "returncode", None) is not None
        if not proc_exited and not has_err and self.config.ngrok_domain:
            dom = self.config.ngrok_domain.removeprefix("https://").rstrip("/")
            self.public_url = f"https://{dom}"
            return self.status()

        detail = f"：{raw_tail}" if raw_tail else ""
        self.error = f"ngrok 启动失败，未能获取公网 HTTPS 域名{detail}"
        if has_err and self._proc is not None and getattr(self._proc, "returncode", None) is None:
            await self.stop()
        return self.status()


def get_tunnel_wizard_guides() -> dict[TunnelMode, dict[str, Any]]:
    """Plain-language beginner setup guides for all three tunnel modes."""
    return {
        "cloudflare_quick": {
            "title": "Cloudflare Quick（免账号一键体验）",
            "steps": [
                "点击“启动”，系统会自动调用 cloudflared。",
                "等待生成形如 https://xxx.trycloudflare.com 的安全链接。",
                "复制生成的 MCP 地址填入 Gemini 网页端即可开始使用。",
            ],
            "note": "适合快速体验；软件重启后临时域名会变，需重新连接 MCP。",
            "links": [],
        },
        "cloudflare_named": {
            "title": "Cloudflare 固定域名（推荐）",
            "steps": [
                "在 Cloudflare Zero Trust 控制台创建 Tunnel 并绑定你的子域名。",
                "将域名和Tunnel Token填入下方。",
                "点击启动。",
            ],
            "note": "域名固定，适合长期连接。",
            "links": [
                {
                    "text": "Cloudflare Zero Trust 控制台创建 Tunnel",
                    "url": "https://one.dash.cloudflare.com/?to=/:account/networks/tunnels",
                }
            ],
        },
        "ngrok": {
            "title": "ngrok 静态域名",
            "steps": [
                "注册 ngrok 账号并进入控制台，免费领取静态域名。",
                "直接粘贴 authtoken 到下方，并填入静态域名。",
                "点击启动。",
            ],
            "note": "免费用户并发端点上限3个，月出站流量上限1GB，HTTP请求20000，速率上限4000次/分钟。",
            "links": [
                {
                    "text": "注册 ngrok 账号并进入控制台",
                    "url": "https://dashboard.ngrok.com/domains",
                }
            ],
        },
    }


class TunnelManager:
    """Unified controller switching cleanly between the three HTTPS tunnel modes."""

    def __init__(
        self,
        local_url: str,
        *,
        config: TunnelConfig | None = None,
        spawner: ProcessSpawner | None = None,
        udp_probe: UdpProbe | None = None,
        reuse_probe: ReuseProbe | None = None,
    ) -> None:
        self.local_url = local_url
        self.config = config or TunnelConfig()
        self._spawner = spawner
        self._udp_probe = udp_probe
        self._reuse_probe = reuse_probe
        self.instance_id_provider: Callable[[], str | None] | None = None
        self.active: BaseTunnel | None = None

    def _build_tunnel(self, cfg: TunnelConfig, *, binary: str | None = None) -> BaseTunnel:
        if cfg.mode == "cloudflare_quick":
            return CloudflareQuickTunnel(self.local_url, binary=binary, spawner=self._spawner)
        if cfg.mode == "cloudflare_named":
            return CloudflareNamedTunnel(
                self.local_url,
                cfg,
                binary=binary,
                spawner=self._spawner,
                udp_probe=self._udp_probe,
                reuse_probe=self._reuse_probe,
                instance_id_provider=self.instance_id_provider,
            )
        if cfg.mode == "ngrok":
            return NgrokTunnel(self.local_url, cfg, binary=binary, spawner=self._spawner)
        raise ValueError(f"Unsupported tunnel mode: {cfg.mode!r}")

    async def start(self, config: TunnelConfig | None = None, *, binary: str | None = None) -> TunnelStatus:
        await self.stop()
        if config is not None:
            self.config = config
        self.active = self._build_tunnel(self.config, binary=binary)
        return await self.active.start()

    async def stop(self) -> None:
        if self.active is not None:
            await self.active.stop()
            self.active = None

    def status(self) -> TunnelStatus:
        if self.active is None:
            return TunnelStatus(mode=self.config.mode, running=False)
        return self.active.status()

    async def check_local_gateway(
        self,
        *,
        timeout_s: float = 5.0,
        transport: httpx.AsyncBaseTransport | None = None,
    ) -> bool:
        return await probe_loopback_health(
            f"{self.local_url.rstrip('/')}/health",
            timeout_s=timeout_s,
            transport=transport,
        )
