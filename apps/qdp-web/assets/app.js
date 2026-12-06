import { renderLakehouseView, openTableDrawer } from "/assets/views/lakehouse.js";
import { renderPipelinesView } from "/assets/views/pipelines.js";
import { renderLineageView } from "/assets/views/lineage.js";
import { renderIdeView } from "/assets/views/ide.js";
import { renderLabView } from "/assets/views/lab.js";

const NBSP = "\u00A0";
const SVG_NS = "http://www.w3.org/2000/svg";
const numFmt = new Intl.NumberFormat("zh-CN");
const pctFmt = new Intl.NumberFormat("zh-CN", { style: "percent", maximumFractionDigits: 1 });
const timeFmt = new Intl.DateTimeFormat("zh-CN", { month: "2-digit", day: "2-digit", hour: "2-digit", minute: "2-digit", second: "2-digit", hour12: false });
const ICONS = {
  ok: "M5 12.5l4.5 4.5L19 7.5",
  warn: "M12 4L3.5 19h17L12 4zm0 6v4m0 3h.01",
  danger: "M12 3a9 9 0 1 0 0 18 9 9 0 0 0 0-18zm0 5v5m0 3h.01",
  info: "M12 3a9 9 0 1 0 0 18 9 9 0 0 0 0-18zm0 8v5m0-8h.01",
  clock: "M12 4a8 8 0 1 0 0 16 8 8 0 0 0 0-16zm0 4v4.5l3 1.5",
  lock: "M7 11V8a5 5 0 0 1 10 0v3M5 11h14v9H5z",
  table: "M3 5h18v14H3zM3 10h18M9 10v9",
  shield: "M12 3l7 3v6c0 5-3.5 8-7 9-3.5-1-7-4-7-9V6l7-3zm-2.5 9.5l2 2 3.5-4",
  play: "M7 5l12 7-12 7V5z",
  copy: "M9 9h10v10H9zM5 15H4a1 1 0 0 1-1-1V4a1 1 0 0 1 1-1h10a1 1 0 0 1 1 1v1",
  download: "M12 4v11m0 0l-4-4m4 4l4-4M4 19h16",
};

export function el(tag, attrs = {}, ...children) {
  const node = document.createElement(tag);
  for (const [k, v] of Object.entries(attrs || {})) {
    if (v === null || v === undefined || v === false) continue;
    if (k === "class") node.className = v;
    else if (k === "text") node.textContent = String(v);
    else if (k === "style" && typeof v === "object") Object.assign(node.style, v);
    else if (k.startsWith("on") && typeof v === "function") node.addEventListener(k.slice(2), v);
    else node.setAttribute(k, v === true ? "" : String(v));
  }
  for (const ch of children.flat()) if (ch !== null && ch !== undefined && ch !== false) node.append(ch instanceof Node ? ch : document.createTextNode(String(ch)));
  return node;
}

export function svgIcon(name, size = 14) {
  const svg = document.createElementNS(SVG_NS, "svg");
  for (const [k, v] of [["width", size], ["height", size], ["viewBox", "0 0 24 24"], ["fill", "none"], ["aria-hidden", "true"]]) svg.setAttribute(k, String(v));
  const path = document.createElementNS(SVG_NS, "path");
  for (const [k, v] of [["d", ICONS[name] || ICONS.info], ["stroke", "currentColor"], ["stroke-width", "1.8"], ["stroke-linecap", "round"], ["stroke-linejoin", "round"]]) path.setAttribute(k, v);
  svg.append(path);
  return svg;
}

export const badge = (variant, label, icon) => el("span", { class: `badge badge-${variant}` }, icon ? svgIcon(icon, 12) : null, el("span", { text: label }));
export const fmtInt = (v) => (v === null || v === undefined ? "—" : numFmt.format(Number(v)));
export const fmtPct = (v) => (v === null || v === undefined ? "—" : pctFmt.format(Number(v)));
export const fmtTsUs = (us) => (us ? timeFmt.format(new Date(Math.floor(Number(us) / 1000))) : "—");
export const fmtTsMs = (ms) => (ms ? timeFmt.format(new Date(Number(ms))) : "—");
export function fmtBytes(bytes) {
  const n = Number(bytes || 0);
  if (n < 1024) return `${numFmt.format(n)}${NBSP}B`;
  const units = ["KB", "MB", "GB", "TB"];
  let val = n / 1024, i = 0;
  while (val >= 1024 && i < units.length - 1) { val /= 1024; i += 1; }
  return `${val.toFixed(val >= 100 ? 0 : 1)}${NBSP}${units[i]}`;
}
export function fmtDurationMs(ms) {
  if (ms === null || ms === undefined) return "—";
  const n = Number(ms);
  if (n <= 0) return `0${NBSP}ms`;
  if (n < 1000) return `${Math.round(n)}${NBSP}ms`;
  if (n < 60000) return `${(n / 1000).toFixed(1)}${NBSP}s`;
  if (n < 3600000) return `${(n / 60000).toFixed(1)}${NBSP}min`;
  return `${(n / 3600000).toFixed(1)}${NBSP}h`;
}

function authHeaders(extra = {}) {
  const tok = window.sessionStorage?.getItem("qdp-bearer-token")?.trim();
  return tok ? { ...extra, Authorization: `Bearer ${tok}` } : extra;
}

async function apiFetch(url, opts = {}) {
  const resp = await fetch(url, opts);
  const text = await resp.text();
  let data = null;
  if (text) { try { data = JSON.parse(text); } catch { if (resp.ok) throw new Error("响应格式无效（非 JSON）"); } }
  else if (resp.ok && !opts.method) throw new Error("响应格式无效（空响应体）");
  if (!resp.ok) { const err = new Error(data?.error?.message || `HTTP ${resp.status}`); err.status = resp.status; err.data = data; throw err; }
  return data;
}
export const apiJson = (url, { signal } = {}) => apiFetch(url, { headers: authHeaders({ Accept: "application/json" }), signal });
export const apiPost = (url, payload, { signal } = {}) => apiFetch(url, {
  method: "POST", headers: authHeaders({ Accept: "application/json", "Content-Type": "application/json" }),
  body: JSON.stringify(payload), signal,
});

export const stateBox = (title, copy, actionLabel, onAction) => el(
  "div", { class: "state-box" }, el("p", { class: "state-title", text: title }), el("p", { class: "state-copy", text: copy }),
  actionLabel && onAction ? el("button", { type: "button", class: "btn btn-primary", text: actionLabel, onclick: onAction }) : null,
);

export const errorBanner = (title, detail, onRetry) => el(
  "div", { class: "alert-banner", role: "alert" },
  el("div", { class: "alert-banner-content" }, svgIcon("danger", 16), el("div", {},
    el("strong", { text: title }),
    el("div", { class: "cell-sub", text: detail ? `数据加载异常，请检查后端状态后重试（详情：${detail}）` : "数据加载异常，请稍后重试。" }),
  )),
  onRetry ? el("button", { type: "button", class: "btn", text: "重新加载", onclick: onRetry }) : null,
);

const VIEWS = {
  lakehouse: { title: "Lakehouse Operations", render: (r, c, s) => renderLakehouseView(r, c, s) },
  pipelines: { title: "Pipelines", render: (r, c, s) => renderPipelinesView(r, c, s) },
  lineage: { title: "Catalog & Lineage", render: (r, c, s) => renderLineageView(r, c, s) },
  ide: { title: "Query & Indicator IDE", render: (r, c, s) => renderIdeView(r, c, s) },
  lab: { title: "Strategy Lab", render: (r, c, s) => renderLabView(r, c, s) },
};
const viewOf = (p) => (Object.hasOwn(VIEWS, p.get("view") || "") ? p.get("view") : "lakehouse");
const state = { view: "lakehouse", params: new URLSearchParams(window.location.search), returnFocus: null, returnFocusFqn: null, drawerOpen: false, drawerSeq: 0, modalOpen: false, modalReturnFocus: null, quantEnabled: true, renderSeq: 0, viewAbort: null, drawerAbort: null };
export const getParam = (k, fb = "") => state.params.get(k) ?? fb;
function nextUuid() {
  if (globalThis.crypto?.randomUUID) return globalThis.crypto.randomUUID();
  if (!globalThis.crypto?.getRandomValues) throw new Error("缺少 Web Crypto 随机数支持，无法创建隔离研究会话");
  const b = globalThis.crypto.getRandomValues(new Uint8Array(16));
  b[6] = (b[6] & 0x0f) | 0x40; b[8] = (b[8] & 0x3f) | 0x80;
  const h = Array.from(b, (x) => x.toString(16).padStart(2, "0")).join("");
  return `${h.slice(0, 8)}-${h.slice(8, 12)}-${h.slice(12, 16)}-${h.slice(16, 20)}-${h.slice(20)}`;
}
export function getResearchSessionId() {
  const fromUrl = getParam("nl_session").trim();
  if (fromUrl) { window.sessionStorage?.setItem("qdp-nl-session-id", fromUrl); return fromUrl; }
  let sid = window.sessionStorage?.getItem("qdp-nl-session-id")?.trim();
  if (!sid) { sid = nextUuid(); window.sessionStorage?.setItem("qdp-nl-session-id", sid); }
  return sid;
}
export function newResearchSession() {
  const sid = nextUuid();
  window.sessionStorage?.setItem("qdp-nl-session-id", sid);
  updateParams({ nl_session: sid, family: null, ind_hash: null }, { push: true, reload: true });
  return sid;
}
export const isQuantEnabled = () => state.quantEnabled;
export const isDrawerCurrent = (seq) => state.drawerOpen && state.drawerSeq === seq;
export const resetDrawerSignal = () => { state.drawerAbort?.abort(); state.drawerAbort = new AbortController(); return state.drawerAbort.signal; };
export const announce = (msg) => { const b = document.getElementById("live-announcer"); if (b) b.textContent = msg; };

export function updateParams(patch, { push = false, reload = true } = {}) {
  for (const [k, v] of Object.entries(patch)) { if (v === null || v === undefined || v === "") state.params.delete(k); else state.params.set(k, String(v)); }
  state.view = viewOf(state.params);
  const qs = state.params.toString();
  window.history[push ? "pushState" : "replaceState"]({}, "", `${window.location.pathname}${qs ? `?${qs}` : ""}`);
  syncNav();
  if (reload) refreshCurrentView();
}

function syncNav() {
  document.title = `${VIEWS[state.view].title} — QDP 湖仓运维台`;
  document.querySelectorAll(".nav-tab[data-nav]").forEach((a) => {
    if (a.getAttribute("data-nav") === state.view) a.setAttribute("aria-current", "page"); else a.removeAttribute("aria-current");
  });
}

function applyTheme(mode) {
  const root = document.documentElement;
  if (mode === "light" || mode === "dark") root.dataset.theme = mode; else delete root.dataset.theme;
  const dark = mode === "dark" || (mode === "system" && window.matchMedia("(prefers-color-scheme: dark)").matches);
  document.getElementById("meta-theme-color")?.setAttribute("content", dark ? "#0f141e" : "#f9fafb");
}

async function refreshReadyz(signal) {
  const roleList = document.getElementById("role-list");
  const backendBadge = document.getElementById("backend-badge");
  const syncTime = document.getElementById("last-sync");
  try {
    const resp = await fetch("/readyz", { headers: { Accept: "application/json" }, signal });
    const data = await resp.json();
    const backend = data?.database?.backend || "unknown";
    if (backendBadge) backendBadge.textContent = `${backend === "postgres" ? "PostgreSQL" : "SQLite"} (${data?.database?.ok ? "已就绪" : "异常"})`;
    if (roleList) {
      roleList.replaceChildren();
      const roles = Object.entries(data?.roles || {});
      if (!roles.length) roleList.append(badge("neutral", "无活跃角色", "clock"));
      for (const [name, info] of roles) {
        const v = !info.active ? "neutral" : info.healthy ? "ok" : "danger";
        roleList.append(badge(v, info.active ? `${name} ${info.healthy ? "正常" : "异常"}` : `${name} 停用`, v === "ok" ? "ok" : v === "danger" ? "danger" : "clock"));
      }
      const exts = data?.extensions || {};
      state.quantEnabled = Boolean(exts["qdp-quant-lab"]);
      document.querySelectorAll("[data-quant-tab]").forEach((a) => { a.hidden = !state.quantEnabled; });
      for (const [en, ei] of Object.entries(exts)) roleList.append(badge(ei.healthy ? "info" : "danger", `扩展 ${en}`, ei.healthy ? "ok" : "danger"));
    }
    if (syncTime) syncTime.textContent = `更新于 ${timeFmt.format(new Date())}`;
  } catch (err) {
    if (err?.name === "AbortError") return;
    if (backendBadge) backendBadge.textContent = "控制面离线";
    roleList?.replaceChildren(badge("danger", `就绪探针失败：${err.message}`, "danger"));
  }
}

export function showDrawer(titleText, metaNodes, bodyNode, triggerEl = null, keepSeq = null) {
  const drawer = document.getElementById("detail-drawer");
  const backdrop = document.getElementById("drawer-backdrop");
  if (!drawer || !backdrop) return 0;
  if (keepSeq !== null && (!state.drawerOpen || state.drawerSeq !== keepSeq)) return state.drawerSeq;
  if (keepSeq === null) state.drawerSeq += 1;
  if (!state.drawerOpen) {
    state.returnFocus = triggerEl || document.activeElement;
    state.returnFocusFqn = triggerEl?.getAttribute?.("data-table-fqn") || titleText;
  }
  document.getElementById("drawer-title").textContent = titleText;
  document.getElementById("drawer-meta").replaceChildren(...(metaNodes || []).filter(Boolean));
  document.getElementById("drawer-body").replaceChildren(bodyNode);
  drawer.hidden = false; backdrop.hidden = false;
  requestAnimationFrame(() => { drawer.classList.add("is-open"); backdrop.classList.add("is-open"); });
  state.drawerOpen = true;
  document.getElementById("drawer-close")?.focus();
  return state.drawerSeq;
}

export function closeDrawer({ clearParam = true } = {}) {
  if (!state.drawerOpen) return;
  state.drawerAbort?.abort();
  state.drawerAbort = null;
  state.drawerSeq += 1;
  const drawer = document.getElementById("detail-drawer");
  const backdrop = document.getElementById("drawer-backdrop");
  drawer.classList.remove("is-open"); backdrop.classList.remove("is-open");
  state.drawerOpen = false;
  window.setTimeout(() => { if (!state.drawerOpen) { drawer.hidden = true; backdrop.hidden = true; } }, 260);
  if (clearParam && state.params.has("table")) updateParams({ table: null }, { reload: false });
  let target = state.returnFocus;
  if (!target?.isConnected && state.returnFocusFqn) {
    target = [...document.querySelectorAll("button[data-table-fqn]")].find((b) => b.getAttribute("data-table-fqn") === state.returnFocusFqn) || null;
  }
  if (!target?.isConnected) target = document.getElementById("main-content");
  if (typeof target?.focus === "function") target.focus();
  state.returnFocus = null;
  state.returnFocusFqn = null;
}

export function showModal(titleText, metaNodes, bodyNode, triggerEl = null) {
  const modal = document.getElementById("promo-modal");
  const backdrop = document.getElementById("modal-backdrop");
  if (!modal || !backdrop) return;
  if (!state.modalOpen) state.modalReturnFocus = triggerEl || document.activeElement;
  document.getElementById("modal-title").textContent = titleText;
  document.getElementById("modal-meta").replaceChildren(...(metaNodes || []).filter(Boolean));
  document.getElementById("modal-body").replaceChildren(bodyNode);
  modal.hidden = false; backdrop.hidden = false;
  requestAnimationFrame(() => { modal.classList.add("is-open"); backdrop.classList.add("is-open"); });
  state.modalOpen = true;
  document.getElementById("modal-close")?.focus();
}

export function closeModal() {
  if (!state.modalOpen) return;
  const modal = document.getElementById("promo-modal");
  const backdrop = document.getElementById("modal-backdrop");
  modal.classList.remove("is-open"); backdrop.classList.remove("is-open");
  state.modalOpen = false;
  window.setTimeout(() => { if (!state.modalOpen) { modal.hidden = true; backdrop.hidden = true; } }, 260);
  const target = state.modalReturnFocus?.isConnected ? state.modalReturnFocus : document.getElementById("main-content");
  if (typeof target?.focus === "function") target.focus();
  state.modalReturnFocus = null;
}

export async function refreshCurrentView() {
  const btn = document.getElementById("btn-refresh");
  const root = document.getElementById("view-root");
  if (!root) return;
  state.viewAbort?.abort();
  const ac = new AbortController();
  state.viewAbort = ac;
  const seq = ++state.renderSeq;
  const isCurrent = () => state.renderSeq === seq && !ac.signal.aborted;
  if (btn) { btn.disabled = true; btn.classList.add("is-loading"); }
  try {
    await refreshReadyz(ac.signal);
    if (!isCurrent()) return;
    await VIEWS[state.view].render(root, isCurrent, ac.signal);
    if (!isCurrent()) return;
    const deepTable = getParam("table");
    if (state.view === "lakehouse" && deepTable) await openTableDrawer(deepTable);
    if (isCurrent()) announce(`已刷新 ${VIEWS[state.view].title} 视图`);
  } finally {
    if (btn && state.renderSeq === seq) { btn.disabled = false; btn.classList.remove("is-loading"); }
  }
}

function bootstrap() {
  const sel = document.getElementById("theme-select");
  const saved = window.localStorage.getItem("qdp-web-theme") || "system";
  if (sel) { sel.value = saved; sel.addEventListener("change", () => { window.localStorage.setItem("qdp-web-theme", sel.value); applyTheme(sel.value); }); }
  applyTheme(saved);
  window.matchMedia("(prefers-color-scheme: dark)").addEventListener("change", () => { if ((sel?.value || "system") === "system") applyTheme("system"); });
  state.view = viewOf(state.params);
  syncNav();
  document.querySelectorAll("[data-nav]").forEach((a) => a.addEventListener("click", (ev) => {
    if (ev.metaKey || ev.ctrlKey || ev.shiftKey || ev.altKey || ev.button !== 0) return;
    ev.preventDefault();
    closeDrawer({ clearParam: false });
    updateParams({ view: a.getAttribute("data-nav"), table: null, focus: null }, { push: true, reload: true });
  }));
  document.getElementById("btn-refresh")?.addEventListener("click", () => refreshCurrentView());
  document.getElementById("drawer-close")?.addEventListener("click", () => closeDrawer());
  document.getElementById("drawer-backdrop")?.addEventListener("click", () => closeDrawer());
  document.getElementById("modal-close")?.addEventListener("click", () => closeModal());
  document.getElementById("modal-backdrop")?.addEventListener("click", () => closeModal());
  document.addEventListener("keydown", (ev) => {
    if (state.modalOpen) {
      if (ev.key === "Escape") { ev.preventDefault(); closeModal(); return; }
      if (ev.key === "Tab") {
        const f = [...document.getElementById("promo-modal").querySelectorAll('button:not(:disabled), a[href], input, select, textarea, [tabindex="0"]')];
        if (!f.length) return;
        if (ev.shiftKey && document.activeElement === f[0]) { ev.preventDefault(); f[f.length - 1].focus(); }
        else if (!ev.shiftKey && document.activeElement === f[f.length - 1]) { ev.preventDefault(); f[0].focus(); }
      }
      return;
    }
    if (!state.drawerOpen) return;
    if (ev.key === "Escape") { ev.preventDefault(); closeDrawer(); return; }
    if (ev.key === "Tab") {
      const f = [...document.getElementById("detail-drawer").querySelectorAll('button:not(:disabled), a[href], input, select, [tabindex="0"]')];
      if (!f.length) return;
      if (ev.shiftKey && document.activeElement === f[0]) { ev.preventDefault(); f[f.length - 1].focus(); }
      else if (!ev.shiftKey && document.activeElement === f[f.length - 1]) { ev.preventDefault(); f[0].focus(); }
    }
  });
  window.addEventListener("popstate", () => {
    state.params = new URLSearchParams(window.location.search);
    state.view = viewOf(state.params);
    syncNav();
    if (!state.params.has("table")) closeDrawer({ clearParam: false });
    refreshCurrentView();
  });
  refreshCurrentView();
}

bootstrap();
