const state = {
  overview: null,
  guides: {},
  tunnelMode: "cloudflare_quick",
  tunnelCfg: {},
  accounts: [],
  activeTasks: [],
  updateState: "idle",
};

const $ = (id) => document.getElementById(id);

function escapeHtml(value) {
  return String(value ?? "")
    .replaceAll("&", "&amp;")
    .replaceAll("<", "&lt;")
    .replaceAll(">", "&gt;")
    .replaceAll('"', "&quot;")
    .replaceAll("'", "&#39;");
}

function toast(msg) {
  const el = $("toast");
  el.textContent = msg;
  el.hidden = false;
  clearTimeout(toast._timer);
  toast._timer = setTimeout(() => { el.hidden = true; }, 3000);
}

async function api(url, opts = {}) {
  const resp = await fetch(url, {
    headers: { "Content-Type": "application/json" },
    ...opts,
  });
  const data = await resp.json().catch(() => ({}));
  if (!resp.ok) throw new Error(data.detail || `请求失败 (${resp.status})`);
  return data;
}

const bridge = () => window.pywebview?.api;

async function chooseFolder() {
  const apiObj = bridge();
  if (apiObj?.pick_folder) return await apiObj.pick_folder();
  toast("桌面版窗口支持浏览选择，当前可直接输入目录路径");
  return "";
}

function openExternal(url) {
  if (!url || !url.startsWith("https://")) return;
  const apiObj = bridge();
  if (apiObj?.open_external) {
    apiObj.open_external(url);
  } else {
    window.open(url, "_blank", "noopener,noreferrer");
  }
}

async function pickFolder(inputId) {
  const chosen = await chooseFolder();
  if (chosen) $(inputId).value = chosen;
}

const MODE_LABELS = {
  cloudflare_quick: "Cloudflare Quick",
  cloudflare_named: "Cloudflare 固定域名",
  ngrok: "ngrok 静态域名",
};

function renderUpdate(u) {
  const btn = $("btn-update");
  const label = $("update-label");
  if (!btn || !u) return;
  state.updateState = u.state || "idle";
  if (u.state === "available") {
    btn.hidden = false;
    btn.classList.remove("busy");
    btn.disabled = false;
    label.textContent = `发现新版本 v${u.latest_version || ""}`;
    btn.title = "点击下载更新并自动重启";
  } else if (u.state === "downloading" || u.state === "downloaded" || u.state === "installing") {
    btn.hidden = false;
    btn.classList.add("busy");
    btn.disabled = true;
    const pct = Math.round(Number(u.progress || 0));
    label.textContent = u.state === "downloading" ? `更新中 ${pct}%` : "安装并重启中…";
    btn.title = "正在更新";
  } else {
    btn.hidden = true;
  }
}

async function pollUpdate() {
  for (let i = 0; i < 180; i += 1) {
    await sleep(1500);
    try {
      const u = await api("/api/update/status");
      renderUpdate(u);
      if (u.state === "error") { toast(u.error || "更新失败"); return; }
    } catch (_) { return; }
  }
}

function renderOverview(data) {
  state.overview = data;
  state.activeTasks = data.active_tasks || [];
  $("stat-p1").textContent = `${data.pipelines.host_to_gemini_active} 个任务`;
  const modeLabel = MODE_LABELS[data.tunnel.mode] || data.tunnel.mode;
  const tunnelStrong = $("stat-tunnel");
  tunnelStrong.textContent = data.tunnel.running ? `${modeLabel} · 在线` : `${modeLabel} · 未启动`;
  const tunnelCard = tunnelStrong.closest(".stat-card");
  if (tunnelCard) {
    tunnelCard.classList.toggle("is-online", Boolean(data.tunnel.running));
    tunnelCard.classList.toggle("is-offline", !data.tunnel.running);
  }
  const usable = data.pipelines.accounts_usable ?? 0;
  $("stat-accounts").textContent = `当前可使用账号：${usable}个`;
  $("perm-select").value = data.permission_mode;
  if (document.activeElement !== $("listen-port")) $("listen-port").value = data.listen_port;
  if (data.update) renderUpdate(data.update);
}

function envRowButton(label, attr, value, cls) {
  return `<button class="btn small ${cls}" ${attr}="${escapeHtml(value)}">${label}</button>`;
}

function buildEnvGroup(kind, registered, discovered) {
  const rows = registered.map((r) => {
    const paths = r.full_access || !r.roots.length
      ? "整台电脑（完全访问）"
      : r.roots.map((x) => x.path).join("\n");
    const pathHtml = escapeHtml(paths).replaceAll("\n", "<br>");
    const rm = r.removable
      ? `<button class="btn small ghost" data-rm-env="${escapeHtml(r.backend_id)}">移除</button>` : "";
    return `<div class="env-row"><span class="path">${pathHtml}</span>${rm}</div>`;
  });
  for (const item of discovered) {
    rows.push(item);
  }
  if (!rows.length) rows.push(`<p class="muted">暂无${kind === "local" ? "本机" : "远程"}项目</p>`);
  return `<div class="env-card env-group">
    <div class="env-group-head"><span class="tag">${kind === "local" ? "本机" : "远程"}</span></div>
    ${rows.join("")}
  </div>`;
}

let envFullBackendId = null;
let lastSavedEnvSig = "";
let lastLocalPath = "";
let envSaving = false;
let envSaveQueued = false;

function setEnvStatus(text) {
  const el = $("env-save-status");
  if (el) el.textContent = text || "";
}

async function loadEnvironments() {
  const data = await api("/api/environments");
  const fullItem = (data.registered || []).find((r) => r.full_access === true && r.category === "local");
  envFullBackendId = fullItem ? fullItem.backend_id : null;
  const fullChk = $("add-env-full");
  const pathInput = $("add-env-path");
  const pickDirBtn = $("btn-pick-env-dir");
  if (fullChk && pathInput && pickDirBtn && $("add-env-kind").value === "local" && document.activeElement !== pathInput) {
    if (envFullBackendId) {
      if (!pathInput.disabled) lastLocalPath = pathInput.value;
      fullChk.checked = true;
      pathInput.disabled = true;
      pickDirBtn.disabled = true;
      pathInput.value = "允许完全访问";
    } else {
      fullChk.checked = false;
      if (pathInput.disabled || pathInput.value === "允许完全访问") {
        pathInput.value = lastLocalPath || "";
      }
      pathInput.disabled = false;
      pickDirBtn.disabled = false;
    }
  }
  const registered = (data.registered || []).filter((r) => !r.is_default);
  const local = registered.filter((r) => r.category === "local");
  const remote = registered.filter((r) => r.category !== "local");
  const discovered = [];
  for (const s of data.ssh_discovered || []) {
    const payload = encodeURIComponent(JSON.stringify({
      backend_id: `ssh-${s.alias}`, kind: "ssh", label: s.alias,
      roots: [{ root_id: s.alias, path: "/home" }],
      ssh: { host: s.hostname, port: s.port, username: s.user || "" },
    }));
    discovered.push(`<div class="env-row"><span class="meta">${escapeHtml(s.alias)} · ${escapeHtml(s.user ? `${s.user}@` : "")}${escapeHtml(s.hostname)}:${escapeHtml(s.port)}</span>${envRowButton("一键启用", "data-enable-env", payload, "secondary")}</div>`);
  }
  for (const w of data.wsl_discovered || []) {
    const payload = encodeURIComponent(JSON.stringify({
      backend_id: `wsl-${w.name}`, kind: "wsl", label: w.name,
      roots: [{ root_id: w.name, path: "/home" }], wsl: { distro: w.name },
    }));
    discovered.push(`<div class="env-row"><span class="meta">WSL · ${escapeHtml(w.name)} · ${escapeHtml(w.state)}</span>${envRowButton("一键启用", "data-enable-env", payload, "secondary")}</div>`);
  }
  for (const d of data.docker_discovered || []) {
    const payload = encodeURIComponent(JSON.stringify({
      backend_id: `docker-${d.name}`, kind: "docker", label: d.name,
      roots: [{ root_id: d.name, path: "/workspace" }], docker: { container: d.name },
    }));
    discovered.push(`<div class="env-row"><span class="meta">Docker · ${escapeHtml(d.name)} · ${escapeHtml(d.image)}</span>${envRowButton("一键启用", "data-enable-env", payload, "secondary")}</div>`);
  }
  const html = [];
  if (local.length) html.push(buildEnvGroup("local", local, []));
  if (remote.length || discovered.length) html.push(buildEnvGroup("remote", remote, discovered));
  if (!html.length) html.push(`<p class="muted" style="padding:6px 2px;">暂无已启用的执行环境，添加后即可使用。</p>`);
  $("env-list").innerHTML = html.join("");

  document.querySelectorAll("[data-enable-env]").forEach((btn) => {
    btn.addEventListener("click", async () => {
      try {
        const cfg = JSON.parse(decodeURIComponent(btn.dataset.enableEnv));
        await api("/api/environments", { method: "POST", body: JSON.stringify(cfg) });
        toast(`已启用 ${cfg.label}`);
        loadEnvironments();
        loadDoctor();
      } catch (err) { toast(err.message); }
    });
  });
  document.querySelectorAll("[data-rm-env]").forEach((btn) => {
    btn.addEventListener("click", async () => {
      try {
        await api(`/api/environments/${encodeURIComponent(btn.dataset.rmEnv)}`, { method: "DELETE" });
        if (btn.dataset.rmEnv === envFullBackendId) envFullBackendId = null;
        lastSavedEnvSig = "";
        toast(`已移除 ${btn.dataset.rmEnv}`);
        loadEnvironments();
        loadDoctor().catch(() => {});
      } catch (err) { toast(err.message); }
    });
  });
}

function renderTunnelGuide() {
  const g = state.guides[state.tunnelMode];
  const host = $("tunnel-host");
  const token = $("tunnel-token");
  if (g) {
    const links = Array.isArray(g.links) ? g.links : [];
    const steps = g.steps.map((step) => {
      let html = escapeHtml(step);
      for (const link of links) {
        const text = escapeHtml(link.text);
        if (!text) continue;
        const anchor = `<a href="#" class="guide-link" data-ext-url="${escapeHtml(link.url)}">${escapeHtml(link.text)}</a>`;
        html = html.split(text).join(anchor);
      }
      return `<li>${html}</li>`;
    }).join("");
    $("tunnel-guide").innerHTML = `<strong>${escapeHtml(g.title)}</strong><ol>${steps}</ol><p>${escapeHtml(g.note)}</p>`;
    document.querySelectorAll("#tunnel-guide .guide-link").forEach((a) => {
      a.addEventListener("click", (ev) => {
        ev.preventDefault();
        openExternal(a.dataset.extUrl);
      });
    });
  }
  const cfg = state.tunnelCfg || {};
  if (state.tunnelMode === "cloudflare_quick") {
    host.hidden = true;
    token.hidden = true;
  } else if (state.tunnelMode === "cloudflare_named") {
    host.hidden = false;
    token.hidden = false;
    host.placeholder = "固定域名（如 mcp.example.com）";
    token.placeholder = "Token";
  } else {
    host.hidden = false;
    token.hidden = false;
    host.placeholder = "静态域名（如 xxx.ngrok-free.app）";
    token.placeholder = "authtoken";
  }
  if (state.tunnelMode === "cloudflare_named" && cfg.hostname) host.value = cfg.hostname;
  else if (state.tunnelMode === "ngrok" && cfg.ngrok_domain) host.value = cfg.ngrok_domain;
  token.value = "";
}

async function loadTunnel() {
  const [st, guidesRes] = await Promise.all([api("/api/tunnel/status"), api("/api/tunnel/guides")]);
  state.guides = guidesRes.guides || {};
  state.tunnelCfg = st.config || {};
  state.tunnelMode = st.mode || "cloudflare_quick";
  document.querySelectorAll(".seg").forEach((btn) => {
    btn.classList.toggle("active", btn.dataset.mode === state.tunnelMode);
  });
  renderTunnelGuide();
  $("tunnel-result").textContent = st.error || "";
}

function buildTierOptions(models, selectedModelLabel, currentTier) {
  const found = (models || []).find((m) => m.label === selectedModelLabel);
  const tiers = found?.thinking_tiers || [];
  if (!tiers.length) return `<option value="">默认最高档位</option>`;
  return tiers.map((t) => `<option value="${escapeHtml(t)}" ${currentTier === t ? "selected" : ""}>${escapeHtml(t)}</option>`).join("");
}

function accountDisplayName(a) {
  const label = (a.label || "").trim();
  const generic = !label || label === a.account_id || label.startsWith("账号 ") || label === "默认 Gemini 账号" || label === "默认Gemini账号";
  if (a.email && generic) return a.email;
  return label || a.email || a.account_id;
}

async function saveAccountModel(id, silent = false) {
  const modeSel = document.querySelector(`[data-acct-mode="${id}"]`);
  const modelSel = document.querySelector(`[data-acct-model="${id}"]`);
  const tierSel = document.querySelector(`[data-acct-tier="${id}"]`);
  if (!modeSel) return;
  const mode = modeSel.value;
  const model = !modelSel?.hidden ? (modelSel.value || null) : null;
  const tier = !tierSel?.hidden ? (tierSel.value || null) : null;
  if (mode === "custom" && !model) { toast("请先探测并选择模型"); return; }
  try {
    await api(`/api/accounts/${encodeURIComponent(id)}/model-mode`, {
      method: "POST",
      body: JSON.stringify({
        model_mode: mode,
        custom_model_label: mode === "custom" ? model : null,
        custom_thinking_tier: mode === "custom" ? tier : null,
      }),
    });
    if (!silent) toast(`已更新 ${id}`);
    loadAccounts();
  } catch (err) { toast(err.message); }
}

async function loadAccounts() {
  const list = await api("/api/accounts");
  state.accounts = list;
  if (!list.length) {
    $("accounts-grid").innerHTML = "";
    return;
  }
  $("accounts-grid").innerHTML = list.map((a) => {
    const models = a.discovered_models || [];
    const activeModel = a.custom_model_label || (models[0]?.label || "");
    const modelOpts = models.length
      ? models.map((m) => `<option value="${escapeHtml(m.label)}" ${activeModel === m.label ? "selected" : ""}>${escapeHtml(m.label)}</option>`).join("")
      : `<option value="">点击探测模型</option>`;
    const tierOpts = buildTierOptions(models, activeModel, a.custom_thinking_tier);
    const customHidden = a.model_mode === "custom" ? "" : "hidden";
    const paused = !!a.paused;
    return `
      <div class="acct-card ${paused ? "acct-paused" : ""}">
        <div class="acct-top">
          <input class="acct-label" data-label="${escapeHtml(a.account_id)}" value="${escapeHtml(accountDisplayName(a))}" title="点击编辑备注名" />
          <button class="btn danger" data-del="${escapeHtml(a.account_id)}">删除</button>
        </div>
        <div class="acct-projects">正在开发的项目：${Number(a.active_projects || 0)}个</div>
        <div class="form-row">
          <select data-acct-mode="${escapeHtml(a.account_id)}">
            <option value="auto" ${a.model_mode === "auto" ? "selected" : ""}>Auto（最高推理档位）</option>
            <option value="custom" ${a.model_mode === "custom" ? "selected" : ""}>Custom（指定模型+档位）</option>
          </select>
          <select data-acct-model="${escapeHtml(a.account_id)}" ${customHidden}>${modelOpts}</select>
          <select data-acct-tier="${escapeHtml(a.account_id)}" ${customHidden}>${tierOpts}</select>
        </div>
        <div class="form-row">
          <button class="btn secondary small" data-open="${escapeHtml(a.account_id)}">进入该gemini主页</button>
          <button class="btn secondary small" data-pause="${escapeHtml(a.account_id)}" data-paused="${paused ? "1" : "0"}">${paused ? "恢复使用" : "暂停使用"}</button>
          <button class="btn ghost small" data-discover="${escapeHtml(a.account_id)}">探测模型</button>
        </div>
      </div>`;
  }).join("");

  document.querySelectorAll("[data-label]").forEach((inp) => {
    inp.addEventListener("keydown", (ev) => { if (ev.key === "Enter") inp.blur(); });
    inp.addEventListener("blur", async () => {
      const id = inp.dataset.label;
      const acct = state.accounts.find((x) => x.account_id === id);
      const next = inp.value.trim();
      if (!next || (acct && next === accountDisplayName(acct))) return;
      try {
        await api(`/api/accounts/${encodeURIComponent(id)}/label`, {
          method: "POST", body: JSON.stringify({ label: next }),
        });
      } catch (err) { toast(err.message); }
    });
  });

  document.querySelectorAll("[data-acct-mode]").forEach((sel) => {
    sel.addEventListener("change", () => {
      const id = sel.dataset.acctMode;
      const isCustom = sel.value === "custom";
      document.querySelector(`[data-acct-model="${id}"]`).hidden = !isCustom;
      document.querySelector(`[data-acct-tier="${id}"]`).hidden = !isCustom;
      saveAccountModel(id, true);
    });
  });

  document.querySelectorAll("[data-acct-model]").forEach((sel) => {
    sel.addEventListener("change", () => {
      const id = sel.dataset.acctModel;
      const acct = state.accounts.find((x) => x.account_id === id);
      const tierSel = document.querySelector(`[data-acct-tier="${id}"]`);
      tierSel.innerHTML = buildTierOptions(acct?.discovered_models || [], sel.value, null);
      saveAccountModel(id, true);
    });
  });

  document.querySelectorAll("[data-acct-tier]").forEach((sel) => {
    sel.addEventListener("change", () => saveAccountModel(sel.dataset.acctTier, true));
  });

  document.querySelectorAll("[data-discover]").forEach((btn) => {
    btn.addEventListener("click", async () => {
      const id = btn.dataset.discover;
      try {
        const res = await api(`/api/accounts/${encodeURIComponent(id)}/discover-models`, { method: "POST" });
        toast(res.models?.length ? `已探测到 ${res.models.length} 个模型` : (res.note || "未检测到模型选项"));
        loadAccounts();
      } catch (err) { toast(err.message); }
    });
  });

  document.querySelectorAll("[data-open]").forEach((btn) => {
    btn.addEventListener("click", async () => {
      try {
        const res = await api(`/api/accounts/${encodeURIComponent(btn.dataset.open)}/open-gemini`, { method: "POST" });
        if (!res.opened) toast("请先登录该账号");
      } catch (err) { toast(err.message); }
    });
  });

  document.querySelectorAll("[data-pause]").forEach((btn) => {
    btn.addEventListener("click", async () => {
      const id = btn.dataset.pause;
      const isPaused = btn.dataset.paused === "1";
      try {
        await api(`/api/accounts/${encodeURIComponent(id)}/pause`, {
          method: "POST", body: JSON.stringify({ paused: !isPaused }),
        });
        toast(isPaused ? "已恢复使用" : "已暂停使用并交接任务进度");
        loadAccounts();
        renderOverview(await api("/api/overview"));
      } catch (err) { toast(err.message); }
    });
  });

  document.querySelectorAll("[data-del]").forEach((btn) => {
    btn.addEventListener("click", async () => {
      const id = btn.dataset.del;
      if (!confirm("确定删除该 Gemini 账号？登录配置会被移除。")) return;
      try {
        await api(`/api/accounts/${encodeURIComponent(id)}`, { method: "DELETE" });
        toast("账号已删除");
        loadAccounts();
        loadDoctor();
        renderOverview(await api("/api/overview"));
      } catch (err) { toast(err.message); }
    });
  });
}

async function loadSnapshots() {
  const data = await api("/api/snapshots");
  const snaps = data.snapshots || [];
  if (!snaps.length) { $("snapshots-list").innerHTML = `<p class="muted">暂无快照记录。</p>`; return; }
  $("snapshots-list").innerHTML = snaps.map((s) => `
    <div class="list-item">
      <div class="item-meta">
        <div><strong>${escapeHtml(s.snapshot_id)}</strong>
        <small>${escapeHtml(s.note || "changeset")} · ${escapeHtml(s.file_count)} 文件 · ${escapeHtml(s.created_at)}</small></div>
      </div>
      <button class="btn small secondary" data-rollback="${escapeHtml(s.snapshot_id)}">回滚</button>
    </div>`).join("");
  document.querySelectorAll("[data-rollback]").forEach((btn) => {
    btn.addEventListener("click", async () => {
      const id = btn.dataset.rollback;
      await api(`/api/snapshots/${encodeURIComponent(id)}/rollback`, { method: "POST" });
      toast(`已回滚 ${id}`);
    });
  });
}

const FIX_LABELS = {
  choose_browser_path: "选择路径",
  choose_plugin_path: "选择路径",
  install_plugin: "安装插件",
  ensure_storage: "创建目录",
};

async function runDoctorFix(fixId) {
  if (fixId === "choose_browser_path" || fixId === "choose_plugin_path") {
    const path = await chooseFolder();
    if (!path) return;
    const target = fixId === "choose_browser_path" ? "browser" : "plugin";
    const res = await api(`/api/config/paths/${target}`, { method: "POST", body: JSON.stringify({ path }) });
    toast(target === "browser" ? `浏览器配置目录已设为 ${res.path}` : `插件目录已设为 ${res.path}`);
  } else {
    const res = await api(`/api/doctor/fix/${encodeURIComponent(fixId)}`, { method: "POST" });
    toast(res.detail || "已处理");
  }
  loadDoctor();
  loadAccounts();
}

async function loadDoctor() {
  const data = await api("/api/doctor");
  $("doctor-list").innerHTML = (data.checks || []).map((c) => `
    <div class="list-item">
      <div class="item-meta">
        <span class="dot ${escapeHtml(c.status)}"></span>
        <div><strong>${escapeHtml(c.title)}</strong><small>${escapeHtml(c.detail)}</small></div>
      </div>
      ${c.fix_action ? `<button class="btn small secondary" data-fix="${escapeHtml(c.fix_action)}">${FIX_LABELS[c.fix_action] || "处理"}</button>` : ""}
    </div>`).join("");
  document.querySelectorAll("[data-fix]").forEach((btn) => {
    btn.addEventListener("click", async () => {
      try { await runDoctorFix(btn.dataset.fix); } catch (err) { toast(err.message); }
    });
  });
}

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

async function pingHealth(base) {
  try {
    await fetch(new URL("/health", base), { mode: "no-cors", cache: "no-store" });
    return true;
  } catch (_) { return false; }
}

async function restartAndFollow() {
  const res = await api("/api/system/restart", { method: "POST", body: JSON.stringify({}) });
  toast("正在重启…");
  if (bridge()) return;
  const target = res.url;
  const samePort = new URL(target).port === location.port;
  const deadline = Date.now() + 45000;
  if (samePort) {
    while (Date.now() < deadline && (await pingHealth(target))) await sleep(400);
  }
  while (Date.now() < deadline) {
    if (await pingHealth(target)) { location.href = target; return; }
    await sleep(600);
  }
  toast("重启超时，请重新打开 GemBridge.exe");
}

async function autoSaveEnv({ silentEmpty = true } = {}) {
  const kind = $("add-env-kind").value;
  const fullChk = $("add-env-full");
  const pathInput = $("add-env-path");
  if (kind === "local" && fullChk.checked) {
    const body = { kind: "local", label: "整台电脑", full_access: true, roots: [] };
    const sig = JSON.stringify(body);
    if (envSaving || (sig === lastSavedEnvSig && envFullBackendId)) return;
    envSaving = true;
    setEnvStatus("正在自动保存…");
    try {
      const res = await api("/api/environments", { method: "POST", body: JSON.stringify(body) });
      envFullBackendId = res.backend_id || envFullBackendId;
      lastSavedEnvSig = sig;
      setEnvStatus("已自动保存并启用：整台电脑");
      await loadEnvironments().catch(() => {});
      loadDoctor().catch(() => {});
    } catch (err) {
      lastSavedEnvSig = "";
      setEnvStatus(`自动保存失败：${err.message}`);
    } finally {
      envSaving = false;
    }
    return;
  }

  const path = pathInput.value.trim();
  const host = $("add-env-host").value.trim();
  const user = $("add-env-user").value.trim();
  const port = Number($("add-env-port").value || 22);
  if (kind === "local" && !path) {
    if (!silentEmpty) setEnvStatus("请选择或填写目录路径");
    return;
  }
  if (kind === "ssh" && (!path || !host)) {
    if (!silentEmpty) setEnvStatus("请同时填写目录路径和 SSH 主机");
    return;
  }
  const body = {
    kind,
    label: path.split(/[\\/]/).filter(Boolean).pop() || kind,
    roots: [{ root_id: "main", path }],
  };
  if (kind === "ssh") {
    body.ssh = { host, port, username: user };
  }
  const sig = JSON.stringify(body);
  if (sig === lastSavedEnvSig) return;
  if (envSaving) {
    envSaveQueued = true;
    return;
  }
  envSaving = true;
  setEnvStatus("正在自动保存…");
  try {
    await api("/api/environments", { method: "POST", body: JSON.stringify(body) });
    lastSavedEnvSig = sig;
    if (kind === "local") lastLocalPath = path;
    setEnvStatus("已自动保存并启用");
    await loadEnvironments().catch(() => {});
    loadDoctor().catch(() => {});
  } catch (err) {
    lastSavedEnvSig = "";
    setEnvStatus(`自动保存失败：${err.message}`);
  } finally {
    envSaving = false;
    if (envSaveQueued) {
      envSaveQueued = false;
      setTimeout(() => { autoSaveEnv({ silentEmpty: true }).catch(() => {}); }, 0);
    }
  }
}

function wireEvents() {
  document.querySelectorAll(".tab").forEach((tab) => {
    tab.addEventListener("click", () => {
      document.querySelectorAll(".tab").forEach((t) => t.classList.remove("active"));
      document.querySelectorAll(".tab-panel").forEach((p) => p.classList.remove("active"));
      tab.classList.add("active");
      $(`tab-${tab.dataset.tab}`).classList.add("active");
    });
  });

  const kindSel = $("add-env-kind");
  const fullChk = $("add-env-full");
  const pathInput = $("add-env-path");
  const pickDirBtn = $("btn-pick-env-dir");
  kindSel.addEventListener("change", () => {
    const isSSH = kindSel.value === "ssh";
    $("add-env-host").hidden = !isSSH;
    $("add-env-user").hidden = !isSSH;
    $("add-env-port").hidden = !isSSH;
    pickDirBtn.hidden = isSSH;
    document.querySelector(".check-wrap").hidden = isSSH;
    if (isSSH) {
      if (!pathInput.disabled && pathInput.value && pathInput.value !== "允许完全访问") {
        lastLocalPath = pathInput.value;
      }
      fullChk.checked = false;
      pathInput.disabled = false;
      pickDirBtn.disabled = false;
      if (pathInput.value === "允许完全访问") pathInput.value = "";
    } else {
      const hasFull = Boolean(envFullBackendId);
      fullChk.checked = hasFull;
      pathInput.disabled = hasFull;
      pickDirBtn.disabled = hasFull;
      pathInput.value = hasFull
        ? "允许完全访问"
        : (lastLocalPath || (pathInput.value === "允许完全访问" ? "" : pathInput.value));
      lastSavedEnvSig = "";
    }
    autoSaveEnv({ silentEmpty: true });
  });
  fullChk.addEventListener("change", async () => {
    if (fullChk.checked) {
      if (!pathInput.disabled) lastLocalPath = pathInput.value;
      pathInput.value = "允许完全访问";
      pathInput.disabled = true;
      pickDirBtn.disabled = true;
      lastSavedEnvSig = "";
      await autoSaveEnv({ silentEmpty: false });
    } else {
      pathInput.disabled = false;
      pickDirBtn.disabled = false;
      pathInput.value = lastLocalPath || "";
      lastSavedEnvSig = "";
      const fullId = envFullBackendId;
      if (fullId) {
        setEnvStatus("正在自动保存…");
        try {
          await api(`/api/environments/${encodeURIComponent(fullId)}`, { method: "DELETE" });
        } catch (err) {
          fullChk.checked = true;
          pathInput.disabled = true;
          pickDirBtn.disabled = true;
          pathInput.value = "允许完全访问";
          setEnvStatus(`取消失败：${err.message}`);
          return;
        }
      }
      envFullBackendId = null;
      setEnvStatus("已取消完全访问");
      loadEnvironments().catch(() => {});
      loadDoctor().catch(() => {});
    }
  });
  pickDirBtn.addEventListener("click", async () => {
    if (fullChk.checked || pathInput.disabled) return;
    const chosen = await chooseFolder();
    if (chosen) {
      pathInput.value = chosen;
      lastLocalPath = chosen;
      await autoSaveEnv({ silentEmpty: false });
    }
  });
  for (const inputId of ["add-env-path", "add-env-host", "add-env-user", "add-env-port"]) {
    const inp = $(inputId);
    inp.addEventListener("blur", () => { autoSaveEnv({ silentEmpty: true }); });
    inp.addEventListener("keydown", (ev) => {
      if (ev.key === "Enter") {
        ev.preventDefault();
        autoSaveEnv({ silentEmpty: true });
      }
    });
  }
  $("btn-pick-export-dir").addEventListener("click", () => pickFolder("export-dir"));

  $("btn-test-env").addEventListener("click", async () => {
    if (kindSel.value === "local" && fullChk.checked) return toast("已允许完全访问整台电脑");
    try {
      const res = await api("/api/environments/test", {
        method: "POST",
        body: JSON.stringify({
          kind: kindSel.value,
          path: pathInput.value.trim() || ".",
          host: $("add-env-host").value.trim() || null,
          port: Number($("add-env-port").value || 22),
          username: $("add-env-user").value.trim() || null,
        }),
      });
      toast(res.detail);
    } catch (err) { toast(err.message); }
  });

  document.querySelectorAll(".seg").forEach((pill) => {
    pill.addEventListener("click", () => {
      state.tunnelMode = pill.dataset.mode;
      document.querySelectorAll(".seg").forEach((p) => p.classList.toggle("active", p === pill));
      renderTunnelGuide();
    });
  });

  $("perm-select").addEventListener("change", async (e) => {
    await api("/api/config/permission", { method: "POST", body: JSON.stringify({ mode: e.target.value }) });
    toast("已更新权限模式");
    renderOverview(await api("/api/overview"));
  });

  $("btn-copy-hub").addEventListener("click", async () => {
    const hubUrl = state.overview?.hub_url || "";
    const token = hubUrl.includes("/hub/") ? hubUrl.split("/hub/").pop() : hubUrl.split("/").pop();
    await navigator.clipboard.writeText(token || "");
    toast("已复制 Hub 令牌");
  });

  async function copyAndConnect(url, target, okMsg) {
    await navigator.clipboard.writeText(url || "");
    const res = await api("/api/connect/gemini", { method: "POST", body: JSON.stringify({ target }) });
    toast(res.filled ? "已复制地址并自动填入 Gemini 页面" : okMsg);
  }

  $("btn-copy-mcp").addEventListener("click", async () => {
    try { await copyAndConnect(state.overview?.mcp_url, "connector", "已复制地址并打开 Gemini Connector"); }
    catch (err) { toast(err.message); }
  });
  $("btn-copy-direct").addEventListener("click", async () => {
    try { await copyAndConnect(state.overview?.direct_url, "devmode", "已复制免认证地址并打开 Gemini Devmode"); }
    catch (err) { toast(err.message); }
  });

  $("btn-port-save").addEventListener("click", async () => {
    const port = Number($("listen-port").value);
    try {
      const res = await api("/api/config/listen", { method: "POST", body: JSON.stringify({ port }) });
      toast(res.restart_required ? `已保存端口 ${res.listen_port}，点击重启后生效` : "端口未变化");
      renderOverview(await api("/api/overview"));
    } catch (err) { toast(err.message); }
  });
  $("btn-port-restart").addEventListener("click", async () => {
    const port = Number($("listen-port").value);
    try {
      await api("/api/config/listen", { method: "POST", body: JSON.stringify({ port }) });
      await restartAndFollow();
    } catch (err) { toast(err.message); }
  });

  $("btn-tunnel-start").addEventListener("click", async () => {
    const tokenVal = $("tunnel-token").value.trim() || null;
    const hostVal = $("tunnel-host").value.trim() || null;
    const payload = {
      mode: state.tunnelMode,
      hostname: state.tunnelMode === "cloudflare_named" ? hostVal : null,
      token: state.tunnelMode === "cloudflare_named" ? tokenVal : null,
      ngrok_domain: state.tunnelMode === "ngrok" ? hostVal : null,
      ngrok_authtoken: state.tunnelMode === "ngrok" ? tokenVal : null,
    };
    try {
      const cfgRes = await api("/api/tunnel/configure", { method: "POST", body: JSON.stringify(payload) });
      state.tunnelCfg = cfgRes.config || {};
      const res = await api("/api/tunnel/start", { method: "POST" });
      $("tunnel-result").textContent = res.running ? "" : (res.error || "启动失败");
      toast(res.running ? "隧道已启动" : (res.error || "启动失败"));
      $("tunnel-token").value = "";
      loadTunnel();
      renderOverview(await api("/api/overview"));
    } catch (err) { toast(err.message); }
  });

  $("btn-tunnel-stop").addEventListener("click", async () => {
    await api("/api/tunnel/stop", { method: "POST" });
    toast("已停止隧道");
    loadTunnel();
    renderOverview(await api("/api/overview"));
  });

  $("btn-add-acct").addEventListener("click", async () => {
    const btn = $("btn-add-acct");
    if (btn.disabled) return;
    btn.disabled = true;
    try {
      const sess = await api("/api/accounts/login-session", { method: "POST" });
      toast("请在弹出的浏览器中登录 Gemini 账号");
      for (let i = 0; i < 900; i += 1) {
        await sleep(1500);
        const st = await api(`/api/accounts/login-session/${encodeURIComponent(sess.session_id)}`);
        if (st.status === "completed") {
          toast(`已添加账号 ${st.email || ""}`.trim());
          loadAccounts();
          loadDoctor();
          renderOverview(await api("/api/overview"));
          return;
        }
        if (st.status === "failed" || st.status === "closed") {
          toast(st.error || "登录未完成");
          return;
        }
      }
      toast("等待登录超时");
    } catch (err) { toast(err.message); }
    finally { btn.disabled = false; }
  });

  $("btn-rotate-key").addEventListener("click", async () => {
    await api("/api/config/rotate-key", { method: "POST", body: JSON.stringify({}) });
    toast("已重置 Hub 密钥");
    renderOverview(await api("/api/overview"));
  });

  $("btn-install-ag").addEventListener("click", async () => {
    const res = await api("/api/integrations/install", { method: "POST", body: JSON.stringify({ target: "antigravity" }) });
    $("integrate-result").textContent = res.path;
    toast("Antigravity 插件已安装");
    loadDoctor();
  });
  $("btn-export-cursor").addEventListener("click", async () => {
    const dir = $("export-dir").value.trim();
    if (!dir) return toast("请选择项目目录");
    const res = await api("/api/integrations/install", { method: "POST", body: JSON.stringify({ target: "cursor", project_dir: dir }) });
    $("integrate-result").textContent = res.path;
    toast("已导出 Cursor 配置");
  });
  $("btn-export-claude").addEventListener("click", async () => {
    const dir = $("export-dir").value.trim();
    if (!dir) return toast("请选择项目目录");
    const res = await api("/api/integrations/install", { method: "POST", body: JSON.stringify({ target: "claude", project_dir: dir }) });
    $("integrate-result").textContent = res.path;
    toast("已导出 Claude Code 配置");
  });

  $("btn-refresh-snaps").addEventListener("click", loadSnapshots);
  $("btn-refresh-doctor").addEventListener("click", loadDoctor);
}

function closeModals() {
  $("modal-backdrop").hidden = true;
  $("tasks-modal").hidden = true;
  $("accounts-modal").hidden = true;
}

function openTasksModal() {
  const rows = (state.activeTasks || []).map((t) => `<div class="task-row">${escapeHtml(t.path || "")}</div>`);
  $("tasks-list").innerHTML = rows.join("") || `<p class="muted">暂无正在开发的任务</p>`;
  $("modal-backdrop").hidden = false;
  $("tasks-modal").hidden = false;
}

async function openAccountsModal() {
  $("modal-backdrop").hidden = false;
  $("accounts-modal").hidden = false;
  $("accounts-usage-body").innerHTML = `<tr><td colspan="3">加载中…</td></tr>`;
  try {
    const res = await api("/api/accounts/refresh-usage", { method: "POST", body: JSON.stringify({}) });
    const list = res.accounts || [];
    $("accounts-usage-body").innerHTML = list.map((a) => {
      const usage = a.usage || {};
      return `<tr>
        <td>${escapeHtml(a.email || accountDisplayName(a))}</td>
        <td>${escapeHtml(usage.current_usage || "—")}</td>
        <td>${escapeHtml(usage.weekly_limit || "—")}</td>
      </tr>`;
    }).join("") || `<tr><td colspan="3">暂无账号</td></tr>`;
    renderOverview(await api("/api/overview"));
  } catch (err) {
    $("accounts-usage-body").innerHTML = `<tr><td colspan="3">—</td></tr>`;
    toast(err.message);
  }
}

function wireModals() {
  [["stat-p1-card", openTasksModal], ["stat-accounts-card", openAccountsModal]].forEach(([id, fn]) => {
    const el = $(id);
    el.addEventListener("click", () => { fn(); });
    el.addEventListener("keydown", (ev) => {
      if (ev.key === "Enter" || ev.key === " ") { ev.preventDefault(); fn(); }
    });
  });
  document.querySelectorAll("[data-close-modal]").forEach((btn) => btn.addEventListener("click", closeModals));
  $("modal-backdrop").addEventListener("click", (ev) => { if (ev.target === $("modal-backdrop")) closeModals(); });
  document.addEventListener("keydown", (ev) => { if (ev.key === "Escape") closeModals(); });
}

function wireTitlebar() {
  const apiObj = bridge();
  if (!apiObj || state.titlebarWired) return;
  state.titlebarWired = true;
  document.body.classList.add("desktop");
  document.querySelectorAll(".win-btn").forEach((btn) => {
    btn.addEventListener("click", () => {
      const act = btn.dataset.win;
      try {
        if (act === "min") apiObj.window_minimize?.();
        else if (act === "max") apiObj.window_toggle_maximize?.();
        else if (act === "close") apiObj.window_close?.();
      } catch (_) {}
    });
  });
  const bar = $("titlebar");
  bar.addEventListener("mousedown", (ev) => {
    if (
      ev.button !== 0 ||
      ev.target.closest("button, input, .win-controls, .update-btn, .pywebview-drag-region")
    ) return;
    try { apiObj.window_drag?.(); } catch (_) {}
  });
  bar.addEventListener("dblclick", (ev) => {
    if (ev.target.closest("button, input")) return;
    try { apiObj.window_toggle_maximize?.(); } catch (_) {}
  });
  document.querySelectorAll(".resize-handles i").forEach((handle) => {
    handle.addEventListener("pointerdown", (ev) => {
      if (ev.button !== 0) return;
      ev.preventDefault();
      const edge = handle.dataset.edge;
      const dpr = window.devicePixelRatio || 1;
      try { apiObj.window_begin_resize?.(edge, ev.screenX, ev.screenY, dpr); } catch (_) { return; }
      const move = (e2) => { try { apiObj.window_resize?.(e2.screenX, e2.screenY); } catch (_) {} };
      const up = () => {
        handle.removeEventListener("pointermove", move);
        window.removeEventListener("pointerup", up);
      };
      handle.addEventListener("pointermove", move);
      window.addEventListener("pointerup", up);
    });
  });
}

function connectWs() {
  const proto = location.protocol === "https:" ? "wss:" : "ws:";
  const ws = new WebSocket(`${proto}//${location.host}/ws/events`);
  ws.onmessage = (ev) => {
    try {
      const msg = JSON.parse(ev.data);
      if (msg.type === "overview") renderOverview(msg.data);
    } catch (_) {}
  };
  ws.onclose = () => setTimeout(connectWs, 4000);
}

async function checkUpdate() {
  try {
    const u = await api("/api/update/check", { method: "POST", body: JSON.stringify({}) });
    renderUpdate(u);
  } catch (_) {}
}

function wireUpdateButton() {
  const btn = $("btn-update");
  if (!btn) return;
  btn.addEventListener("click", async () => {
    if (btn.classList.contains("busy")) return;
    try {
      await api("/api/update/install", { method: "POST", body: JSON.stringify({}) });
      btn.classList.add("busy");
      btn.disabled = true;
      $("update-label").textContent = "下载中…";
      pollUpdate();
    } catch (err) { toast(err.message); }
  });
}

async function init() {
  document.addEventListener("pywebviewready", wireTitlebar);
  if (bridge()) wireTitlebar();
  const bridgeTimer = setInterval(() => {
    if (bridge()) { wireTitlebar(); clearInterval(bridgeTimer); }
  }, 250);
  setTimeout(() => clearInterval(bridgeTimer), 12000);
  wireEvents();
  wireModals();
  wireUpdateButton();
  const overview = await api("/api/overview");
  renderOverview(overview);
  if (overview.update) renderUpdate(overview.update);
  await Promise.all([loadEnvironments(), loadTunnel(), loadAccounts(), loadSnapshots(), loadDoctor()]);
  connectWs();
  checkUpdate();
}

init().catch((err) => toast(err.message));
