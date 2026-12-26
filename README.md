# GemBridge Studio

轻量、零 Node 依赖、开箱即用的双向 **MCP & CDP 桥接控制台**，让本地编码 Agent（Antigravity Desktop / IDE / `agy` CLI、Cursor、Claude Code 等）与 Gemini 网页端 / 手机 App 无缝协作，把繁重的读码与多文件编码任务委派给独立的 Gemini 网页端/App 配额。

## 核心特性

- **双管道协作**
  - **管道 1（宿主 Agent → Gemini 网页端）**：在 Antigravity / Cursor / Claude Code 中使用任意宿主模型（不绑定任何特定模型），通过 `delegate_to_gemini` 或 `delegate_parallel_workers` 委派任务；GemBridge 使用短触发器（Task Capsule）驱动隔离浏览器标签页，并独立计算 `<= 3 KB` 的真实 **Ground-Truth**（预/后置 SHA-256 变更与命令退出码）回执返回宿主。
  - **管道 2（Gemini 网页端 / 手机 App → 本地或远程环境）**：在 Gemini 中直接 `@GemBridge` 调用受控工具，经公网 HTTPS 隧道访问本地多根目录、免代理 `asyncssh` 远程主机、WSL 发行版、Docker 容器或配对的另一台电脑（Peer）。
- **动态模型与推理档位（`Auto` / `Custom`）**
  - 实时通过 CDP 探测当前 Gemini 账号实际渲染的模型与推理强度档位；默认 `Auto` 按任务重量自动匹配并**始终选用最高可用推理档位**，也支持在控制台切换 `Custom` 显式锁定。
- **多账号并行与内存优化**
  - `1 Account = 1 独立持久化 Profile 目录 + 1 独立回环 CDP 端口`；同账号多项目复用标签页，同项目多任务可跨账号并行风扇展开（支持 Git worktree 分支隔离），闲置自动休眠至 `0 MB`。
- **跨平台无抢焦点后台隔离**
  - Windows 原生 64 位（自适应指针宽度兼容 32 位）`CreateDesktopW` 隐藏桌面 + 抗遮挡参数，支持一键切出可见窗口完成登录或人机验证后收回后台。
  - Linux 自动支持 `Xvfb` 虚拟显示与可见性锁定，适配桌面与无头 `agy` CLI 环境。
  - 内置原生 CDP Shadow-DOM 自动允许脚本，无需 Tampermonkey 等浏览器扩展。
- **三模式公网隧道向导**
  - `Cloudflare Quick`（免账号一键体验）
  - `Cloudflare Named`（UDP/QUIC 预检失败自动回退 HTTP/2）
  - `ngrok Static Domain`（自动剥离代理环境变量，避免 `ERR_NGROK_9009`）
- **五层安全与防中断保障**
  - 全自动工作区模式默认附带 **CAS 增量写时复制快照**（50 MB LRU 上限）与一键原子回滚。
  - 高危命令硬熔断（阻断 `format`、`mkfs`、`rm -rf /`、`diskpart`、`bcdedit` 等破坏性指令）+ 敏感信息自动脱敏。
  - 严格 MCP 2026 `ToolAnnotations`（全部只读工具声明 `readOnlyHint: true, destructiveHint: false`）+ `apply_changeset` 单次原子批量操作与乐观 SHA-256 锁。
  - `4-8 KB` 输出压缩与分页、`64 KB` 环形缓冲、`4 MB` 滚动脱敏日志（`FlightRecorder`）。
- **轻量原生桌面程序（`GemBridge.exe`）**
  - `20 KB` 原生 Windows 启动器 + 内置 Edge WebView2 桌面窗口（无黑框、无需手动输入 IP、关窗缩小至托盘、重复双击自动唤起置顶、内置一键重启）；浅色简洁标签页 UI 总计 `< 40 KB`，零 Node.js 与 Qt/PySide6 臃肿依赖。

## 快速开始

### Windows 桌面程序启动

- 双击 **`GemBridge.exe`**：直接打开无边框原生桌面窗口（顶部为自绘标题栏与更新图标，浅色标签页：`工作台` / `环境隧道` / `Agent部署` / `配置信息`），**无需打开浏览器或手动输入 IP**。
- 再次双击 `GemBridge.exe` 会自动唤起并置顶已有窗口；点击关闭按钮最小化至系统托盘；修改端口后点击 **「保存并重启生效」**（或托盘菜单）即可自动切换生效。
- **安装包**：`dist/GemBridgeStudio-Setup-<版本>.exe`（Inno Setup），安装时可自定义路径并展示 GitHub 仓库地址；支持静默升级参数。
- **自动更新**：程序每次启动在后台检查 GitHub Releases；发现新版本时标题栏右侧出现小更新图标，点击即自动下载、校验 SHA256、静默安装并重启。
- 数据与程序分离：程序目录可放在任意位置，数据根目录由程序目录下的 `gembridge.paths.json` 指向（默认 `%LOCALAPPDATA%\GemBridge`），内部按 `app/`（配置日志任务）、`browser/`（浏览器配置）、`antigravity/`（原生插件）分层；`~/.gemini/config/plugins/gembridge` 通过目录联接复用同一插件目录。
- 如需重新编译启动器或安装包：

```powershell
.\scripts\build-exe.ps1
.\scripts\build-installer.ps1
```

### 命令行启动

```powershell
# 智能启动（已在运行则直接打开控制台，未运行则后台拉起）
.venv\Scripts\python.exe -m gembridge.cli launch

# 修改端口后重启（或安全退出）
.venv\Scripts\python.exe -m gembridge.cli restart
.venv\Scripts\python.exe -m gembridge.cli stop

# 前台启动本地网关与 Web 控制台（默认 http://127.0.0.1:18765）
.venv\Scripts\python.exe -m gembridge.cli serve --open-browser

# 运行 10 项自愈体检
.venv\Scripts\python.exe -m gembridge.cli doctor

# 一键安装账号无关的 Antigravity / agy CLI 原生插件
.venv\Scripts\python.exe -m gembridge.cli install-agent --target antigravity

# 导出到 Cursor / Claude Code 项目目录
.venv\Scripts\python.exe -m gembridge.cli install-agent --target cursor --project-dir D:\path\to\project
.venv\Scripts\python.exe -m gembridge.cli install-agent --target claude --project-dir D:\path\to\project

# 查看运行状态
.venv\Scripts\python.exe -m gembridge.cli status
```

PowerShell 快捷安装脚本：

```powershell
.\scripts\install-gembridge.ps1 -Target antigravity
```

## Antigravity 与多宿主兼容性

- 插件安装至机器级目录 `~/.gemini/config/plugins/gembridge/`，同时兼容 `~/.gemini/antigravity-cli/`（Windows 与 Linux），与 Antigravity 当前登录的 Google 账号完全解耦。
- 自动合并配置前生成 `.gembridge.bak` 备份，完整保留已有 MCP 服务与 Hooks，支持干净卸载。

## 多环境后端

- **Local**：多根目录最长前缀路由 + 规范化路径包含检查（防 `..` 与软链接/Junction 逃逸）。
- **SSH**：免服务端 Agent 的 `asyncssh` + SFTP 直连，自动扫描 `~/.ssh/config`，支持 `nohup` 持久化远程后台任务。
- **WSL**：自动解析 `wsl -l -v` / `wsl -l -q`（兼容 UTF-16LE 输出）。
- **Docker**：自动发现 `docker ps` 运行中的容器。
- **Peer**：6 位随机配对码安全桥接另一台电脑的 GemBridge Hub。

## 隐私与安全边界

- **控制台仅限本机**：Web 控制台、`/static`、`/ws` 与除 `/api/peer/rpc` 外的全部 `/api/*` 带有回环守卫，凡带 `CF-Connecting-IP` / `X-Forwarded-*` 等代理头、`Host` 非本机或对端非回环地址的请求一律 `403`。公网隧道只暴露受密钥保护的 `/mcp*`、OAuth 端点与脱敏的 `/health`。
- **标准连接地址**：`https://<域名>/mcp`（OAuth 2.1 自动授权，授权页需输入 Hub 密钥作为口令）、`https://<域名>/mcp?token=<密钥>` 或 `https://<域名>/mcp/<密钥>`（免认证直连，含密钥请勿泄露）。
- **复用已有 `cloudflared` 系统服务**：固定域名模式下只填域名、不填 Token，GemBridge 会校验 `https://<域名>/health` 指向本实例后直接复用；请在控制台把「监听端口」设为系统隧道转发的端口（如 `8786`，也可用 `--port` 或环境变量 `GEMBRIDGE_PORT`）。
- 仅使用本机真实 Chrome / Edge / Chromium / Brave 浏览器并经 CDP `Browser.close` 优雅落盘 Cookie；**不破解、不伪造、不绕过**任何 Google 登录态或人机验证。遇登录过期或验证时自动暂停，提示用户在可见窗口中手动完成。
- 所有回环健康探测固定 `trust_env=False`，避免系统代理劫持 `127.0.0.1`。
- 仓库默认忽略 `.venv/`、`.env`、`.gembridge/`、缓存与临时构建产物，切勿将真实 API Key 或隧道 Token 提交至版本库。

## 仓库与发布

- GitHub：<https://github.com/ShiningSugar35/GemsBridgeStudio>
- 版本号位于 `src/gembridge/__init__.py` 与 `pyproject.toml`；发布时构建 `dist/GemBridgeStudio-Setup-<版本>.exe`，将安装包与 `.sha256` 文件上传到对应的 GitHub Release。

## 开发与测试

```powershell
pip install -e ".[dev]"
ruff check src tests
pytest -q
```
