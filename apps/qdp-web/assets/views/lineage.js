import { announce, apiJson, badge, el, errorBanner, fmtInt, getParam, refreshCurrentView, stateBox, svgIcon, updateParams } from "/assets/app.js";

const SVG_NS = "http://www.w3.org/2000/svg";
const TITLE = "Catalog & Lineage 血缘与质量";
const NODE_W = 216, NODE_H = 52, COL_GAP = 72, ROW_GAP = 16, PAD = 24, ZMIN = 0.35, ZMAX = 2.5;
const STATUS = {
  blocked: { variant: "danger", icon: "danger", label: "质量门阻断", rank: 0 },
  degraded: { variant: "warn", icon: "warn", label: "健康告警", rank: 1 },
  healthy: { variant: "ok", icon: "ok", label: "正常", rank: 2 },
};
const statusOf = (n) => STATUS[n.status] || STATUS.degraded;
const numFmt = new Intl.NumberFormat("zh-CN", { maximumFractionDigits: 3 });
const hours = (us) => `${numFmt.format(Math.round(Number(us) / 3.6e8) / 10)} h`;
const shortName = (id) => { const p = id.split("."); return p.length > 2 ? p.slice(1).join(".") : id; };
const clip = (s, n) => (s.length > n ? `${s.slice(0, n - 1)}…` : s);
const clamp = (v, lo, hi) => Math.min(hi, Math.max(lo, v));
const linkBtn = (id, onclick) => el("button", { type: "button", class: "btn btn-link lg-link", title: id, translate: "no", onclick }, el("span", { class: "mono truncate", text: shortName(id) }));

function svg(tag, attrs = {}, text) {
  const node = document.createElementNS(SVG_NS, tag);
  for (const [k, v] of Object.entries(attrs)) if (v !== null && v !== undefined) node.setAttribute(k, String(v));
  if (text !== undefined) node.textContent = String(text);
  return node;
}

export function alertText(a) {
  if (a.kind === "FreshnessBreach") return a.last_commit_us ? `新鲜度超出 SLA：已 ${hours(a.lag_us)} 无提交，SLA ${hours(a.sla_us)}` : "新鲜度超出 SLA：从未提交";
  if (a.kind === "VolumeAnomaly") return `${a.direction === "drop" ? "行数骤降" : "行数激增"}：最近一次 ${fmtInt(a.added_rows)} 行，基线 ${fmtInt(Math.round(a.baseline_rows))} 行`;
  if (a.kind === "DistributionDrift") return `分布漂移：${a.column} 的${a.metric === "null_rate" ? "空值率" : "取值跨度"}由 ${numFmt.format(a.baseline)} 变为 ${numFmt.format(a.observed)}`;
  return "未识别的健康告警";
}
const alertsOf = (n) => [...(n.inspection_error ? ["表元数据读取失败，本周期未评估健康"] : []), ...(n.alerts || []).map(alertText)];
const gateText = (g) => !g ? "未经 WAP 审计" : g.verdict === "published" ? "已发布" : `已拒绝，${fmtInt(g.failed_rules?.length || 0)} 条断言失败`;

function layout(nodes, edges) {
  const ups = new Map(nodes.map((n) => [n.id, []])), downs = new Map(nodes.map((n) => [n.id, []]));
  for (const e of edges) if (ups.has(e.dst) && downs.has(e.src)) { ups.get(e.dst).push(e.src); downs.get(e.src).push(e.dst); }
  const layer = new Map(), stack = new Set();
  const depth = (id) => {
    if (layer.has(id)) return layer.get(id);
    if (stack.has(id)) return 0;
    stack.add(id);
    const d = ups.get(id).length ? 1 + Math.max(...ups.get(id).map(depth)) : 0;
    stack.delete(id);
    layer.set(id, d);
    return d;
  };
  const cols = [];
  for (const n of [...nodes].sort((a, b) => a.id.localeCompare(b.id))) (cols[depth(n.id)] ||= []).push(n.id);
  const dense = cols.filter(Boolean), pos = new Map();
  dense.forEach((ids, c) => ids.forEach((id, r) => pos.set(id, { x: PAD + c * (NODE_W + COL_GAP), y: PAD + r * (NODE_H + ROW_GAP), c, r })));
  const rows = Math.max(...dense.map((c) => c.length));
  return { ups, downs, cols: dense, pos, width: PAD * 2 + dense.length * (NODE_W + COL_GAP) - COL_GAP, height: PAD * 2 + rows * (NODE_H + ROW_GAP) - ROW_GAP };
}

function reach(start, adj) {
  const seen = new Set(), queue = [...adj.get(start)];
  while (queue.length) { const id = queue.shift(); if (id !== start && !seen.has(id)) { seen.add(id); queue.push(...adj.get(id)); } }
  return seen;
}

export async function renderLineageView(root, isCurrent = () => true, signal) {
  let data;
  try {
    data = await apiJson("/ext/web-ops/lineage/graph", { signal });
  } catch (err) {
    if (err?.name === "AbortError" || !isCurrent()) return;
    root.replaceChildren(el("h1", { class: "page-title", text: TITLE }), errorBanner("无法读取血缘与质量视图", err.message, refreshCurrentView));
    return;
  }
  if (!isCurrent()) return;
  const nodes = data.nodes || [], edges = data.edges || [];
  const byId = new Map(nodes.map((n) => [n.id, n]));
  const head = el("div", { class: "page-head" }, el("div", { class: "page-title-block" },
    el("h1", { class: "page-title", text: TITLE }),
    el("p", { class: "page-subtitle", text: "表级血缘拓扑叠加 WAP 质量门结论与新鲜度、行数、分布健康告警；受保护表与无主表连同其关联边一律不展示。" }),
  ));
  if (!nodes.length) {
    root.replaceChildren(head, el("section", { class: "panel" }, stateBox("当前身份下没有可见数据表", "已登记且有访问权限的表会出现在这里；受保护表需要鉴权后才会显示。", "重新加载", refreshCurrentView)));
    return;
  }
  const count = (s) => nodes.filter((n) => n.status === s).length;
  const cell = (label, value, detail) => el("div", { class: "summary-cell" }, el("span", { class: "summary-label", text: label }), el("strong", { class: "summary-value tabular", text: fmtInt(value) }), el("span", { class: "summary-detail", text: detail }));
  const summary = el("section", { class: "summary-band", "aria-label": "血缘与质量概览" },
    cell("可见数据表", nodes.length, "已登记且当前身份可访问"), cell("血缘边", edges.length, "两端均可见的表间依赖"),
    cell("质量门阻断", count("blocked"), "最近一次 WAP 审计被拒绝"), cell("健康告警", count("degraded"), "新鲜度、行数或分布异常"));

  const L = layout(nodes, edges);
  const view = { k: 1, x: 0, y: 0 };
  const vp = svg("g", { class: "lg-viewport" });
  const canvas = svg("svg", { class: "lg-canvas", role: "group", "aria-label": `血缘拓扑图，共 ${nodes.length} 张表，方向键移动，回车聚焦，Esc 清除聚焦` });
  const defs = svg("defs");
  for (const id of ["lg-arrow", "lg-arrow-hot"]) {
    const m = svg("marker", { id, class: id, viewBox: "0 0 10 10", refX: 9, refY: 5, markerWidth: 7, markerHeight: 7, orient: "auto-start-reverse" });
    m.append(svg("path", { d: "M0 0L10 5L0 10z" }));
    defs.append(m);
  }
  canvas.append(defs, vp);
  const apply = () => vp.setAttribute("transform", `translate(${view.x} ${view.y}) scale(${view.k})`);
  const box = () => canvas.getBoundingClientRect();
  const fit = (floor = ZMIN) => {
    const r = box();
    if (!r.width) return;
    view.k = clamp(Math.min((r.width - 16) / L.width, (r.height - 16) / L.height), floor, 1.2);
    view.x = Math.max(8, (r.width - L.width * view.k) / 2); view.y = Math.max(8, (r.height - L.height * view.k) / 2); apply();
  };
  const zoom = (f, cx, cy) => {
    const r = box(), nk = clamp(view.k * f, ZMIN, ZMAX), px = cx ?? r.width / 2, py = cy ?? r.height / 2;
    view.x = px - (px - view.x) * (nk / view.k); view.y = py - (py - view.y) * (nk / view.k); view.k = nk; apply();
  };
  const reveal = (id) => {
    const p = L.pos.get(id), r = box(), sx = p.x * view.k + view.x, sy = p.y * view.k + view.y;
    if (sx < 0 || sy < 0 || sx + NODE_W * view.k > r.width || sy + NODE_H * view.k > r.height) {
      view.x = r.width / 2 - (p.x + NODE_W / 2) * view.k; view.y = r.height / 2 - (p.y + NODE_H / 2) * view.k; apply();
    }
  };

  const edgeEls = edges.filter((e) => L.pos.has(e.src) && L.pos.has(e.dst)).map((e) => {
    const a = L.pos.get(e.src), b = L.pos.get(e.dst), x1 = a.x + NODE_W, y1 = a.y + NODE_H / 2, x2 = b.x - 2, y2 = b.y + NODE_H / 2, mx = (x1 + x2) / 2;
    const p = svg("path", { class: "lg-edge", d: `M${x1} ${y1}C${mx} ${y1} ${mx} ${y2} ${x2} ${y2}`, "marker-end": "url(#lg-arrow)" });
    p.append(svg("title", {}, `${e.src} 至 ${e.dst}（${e.relation}）`));
    vp.append(p);
    return { e, p };
  });
  const nodeEls = new Map();
  for (const n of nodes) {
    const p = L.pos.get(n.id), st = statusOf(n);
    const g = svg("g", { class: `lg-node lg-${n.status}`, transform: `translate(${p.x} ${p.y})`, tabindex: -1, role: "button", "data-id": n.id, "aria-pressed": "false", "aria-label": `${n.id}，${st.label}，访问级别 ${n.access_class}` });
    const icon = svgIcon(st.icon, 12);
    icon.setAttribute("x", "14"); icon.setAttribute("y", "29"); icon.setAttribute("class", "lg-icon");
    g.append(svg("title", {}, n.id), svg("rect", { class: "lg-box", width: NODE_W, height: NODE_H, rx: 6 }),
      svg("text", { class: "lg-name", x: 14, y: 21, translate: "no" }, clip(shortName(n.id), 27)), icon,
      svg("text", { class: "lg-meta", x: 31, y: 39 }, st.label), svg("text", { class: "lg-meta", x: NODE_W - 10, y: 39, "text-anchor": "end", translate: "no" }, n.access_class));
    g.addEventListener("click", () => setFocus(n.id));
    vp.append(g);
    nodeEls.set(n.id, g);
  }

  const detail = el("section", { class: "panel lg-detail", "aria-live": "polite" });
  const related = (title, ids) => el("div", { class: "lineage-col" }, el("h3", { class: "drawer-section-title", text: `${title}（${fmtInt(ids.size)}）` }),
    ids.size ? el("ul", { class: "lineage-list" }, [...ids].sort().map((id) => el("li", { class: "lineage-item" },
      linkBtn(id, () => setFocus(id, true))))) : el("p", { class: "cell-sub", text: "无可见关联表" }));
  function renderDetail(id, anc, desc) {
    const n = byId.get(id);
    if (!n) return [el("div", { class: "panel-head" }, el("h2", { class: "panel-title", text: "聚焦详情" })), stateBox("尚未聚焦任何表", "点击拓扑中的节点，或在下方健康列表中选择一张表，查看其质量门结论、健康告警与上下游路径。")];
    const st = statusOf(n), g = n.quality_gate;
    return [
      el("div", { class: "panel-head" }, el("div", { class: "panel-title-group" }, el("h2", { class: "panel-title mono lg-detail-title", translate: "no", text: n.id }), el("p", { class: "panel-desc", text: `Owner ${n.owner}` })), badge(st.variant, st.label, st.icon)),
      el("div", { class: "lg-detail-body" },
        el("dl", { class: "kv-grid" },
          ...[["访问级别", n.access_class], ["质量门", gateText(g)], ["审计批次", g?.run_id || "—"], ["发布快进耗时", g?.fast_forward_us != null ? `${fmtInt(g.fast_forward_us)} µs` : "—"]]
            .map(([k, v]) => el("div", { class: "kv-item" }, el("dt", { class: "kv-key cell-sub", text: k }), el("dd", { class: "kv-val tabular", text: v })))),
        g?.failed_rules?.length ? el("div", {}, el("h3", { class: "drawer-section-title", text: "失败断言" }), el("ul", { class: "lg-alerts" }, g.failed_rules.map((r) => el("li", { class: "mono", translate: "no", text: r })))) : null,
        el("div", {}, el("h3", { class: "drawer-section-title", text: "健康告警" }), alertsOf(n).length ? el("ul", { class: "lg-alerts" }, alertsOf(n).map((t) => el("li", { text: t }))) : el("p", { class: "cell-sub", text: "当前评估周期无告警" })),
        el("div", { class: "lineage-grid" }, related("上游来源", anc), related("下游消费", desc))),
    ];
  }

  let focusId = "", kbId = "";
  function setFocus(id, moveKb = false) {
    focusId = byId.has(id) ? id : "";
    const anc = focusId ? reach(focusId, L.ups) : new Set(), desc = focusId ? reach(focusId, L.downs) : new Set();
    for (const [nid, g] of nodeEls) {
      g.classList.toggle("is-focus", nid === focusId); g.classList.toggle("is-up", anc.has(nid)); g.classList.toggle("is-down", desc.has(nid));
      g.classList.toggle("is-dim", !!focusId && nid !== focusId && !anc.has(nid) && !desc.has(nid)); g.setAttribute("aria-pressed", String(nid === focusId));
    }
    for (const { e, p } of edgeEls) {
      const up = !!focusId && anc.has(e.src) && (e.dst === focusId || anc.has(e.dst)), down = !!focusId && desc.has(e.dst) && (e.src === focusId || desc.has(e.src));
      p.classList.toggle("is-up", up); p.classList.toggle("is-down", down); p.classList.toggle("is-dim", !!focusId && !up && !down);
      p.setAttribute("marker-end", up || down ? "url(#lg-arrow-hot)" : "url(#lg-arrow)");
    }
    detail.replaceChildren(...renderDetail(focusId, anc, desc));
    for (const row of rowEls) row.classList.toggle("row-selected", row.dataset.id === focusId);
    if (getParam("focus") !== focusId) updateParams({ focus: focusId || null }, { reload: false });
    if (focusId) { setKb(focusId, moveKb); announce(`已聚焦 ${focusId}：上游 ${anc.size} 张，下游 ${desc.size} 张`); } else announce("已清除聚焦");
  }
  function setKb(id, move = true) {
    if (!nodeEls.has(id)) return;
    nodeEls.get(kbId)?.setAttribute("tabindex", "-1");
    kbId = id; nodeEls.get(id).setAttribute("tabindex", "0");
    if (move) { reveal(id); nodeEls.get(id).focus({ preventScroll: true }); }
  }
  canvas.addEventListener("keydown", (ev) => {
    const cur = L.pos.get(kbId);
    if (!cur) return;
    const at = (c, r) => L.cols[c]?.[clamp(r, 0, (L.cols[c]?.length || 1) - 1)];
    const next = { ArrowUp: at(cur.c, cur.r - 1), ArrowDown: at(cur.c, cur.r + 1), ArrowLeft: at(cur.c - 1, cur.r), ArrowRight: at(cur.c + 1, cur.r) }[ev.key];
    if (next) { ev.preventDefault(); setKb(next); }
    else if (ev.key === "Enter" || ev.key === " ") { ev.preventDefault(); setFocus(kbId); }
    else if (ev.key === "Escape" && focusId) { ev.preventDefault(); setFocus(""); }
    else if (ev.key === "+" || ev.key === "=") zoom(1.25);
    else if (ev.key === "-") zoom(0.8);
  });
  let drag = null;
  canvas.addEventListener("pointerdown", (ev) => { if (ev.target.closest(".lg-node")) return; drag = { id: ev.pointerId, x: ev.clientX - view.x, y: ev.clientY - view.y }; canvas.setPointerCapture(ev.pointerId); });
  canvas.addEventListener("pointermove", (ev) => { if (drag?.id === ev.pointerId) { view.x = ev.clientX - drag.x; view.y = ev.clientY - drag.y; apply(); } });
  for (const t of ["pointerup", "pointercancel"]) canvas.addEventListener(t, () => { drag = null; });
  canvas.addEventListener("wheel", (ev) => { if (!ev.ctrlKey && !ev.metaKey) return; ev.preventDefault(); const r = box(); zoom(ev.deltaY < 0 ? 1.1 : 0.9, ev.clientX - r.left, ev.clientY - r.top); }, { passive: false });

  const tool = (label, icon, on) => el("button", { type: "button", class: "btn btn-icon", "aria-label": label, title: label, onclick: on }, icon);
  const glyph = (d) => { const s = svg("svg", { width: 16, height: 16, viewBox: "0 0 24 24", fill: "none", "aria-hidden": "true" }); s.append(svg("path", { d, stroke: "currentColor", "stroke-width": 1.8, "stroke-linecap": "round" })); return s; };
  const graphPanel = el("section", { class: "panel lg-graph" },
    el("div", { class: "panel-head" },
      el("div", { class: "panel-title-group" }, el("h2", { class: "panel-title", text: "表级血缘拓扑" }), el("p", { class: "panel-desc", text: "实线箭头为下游消费路径，虚线为上游来源路径；拖动画布平移，Ctrl 加滚轮缩放。" })),
      el("div", { class: "lg-tools" }, tool("缩小", glyph("M5 12h14"), () => zoom(0.8)), tool("放大", glyph("M5 12h14M12 5v14"), () => zoom(1.25)),
        el("button", { type: "button", class: "btn", text: "适配全图", onclick: () => fit() }), el("button", { type: "button", class: "btn", text: "清除聚焦", onclick: () => setFocus("") }))),
    edges.length ? null : el("p", { class: "cell-sub lg-note", text: "当前可见表之间没有登记血缘边，仅展示孤立节点。" }),
    canvas);

  const sorted = [...nodes].sort((a, b) => statusOf(a).rank - statusOf(b).rank || a.id.localeCompare(b.id));
  const rowEls = sorted.map((n) => {
    const st = statusOf(n);
    return el("tr", { "data-id": n.id, class: n.status === "blocked" ? "row-alert" : n.status === "degraded" ? "row-warn" : null },
      el("td", { class: "cell-fqn" }, linkBtn(n.id, () => { setFocus(n.id, true); canvas.scrollIntoView({ block: "nearest" }); })),
      el("td", {}, badge(st.variant, st.label, st.icon)), el("td", { class: "cell-sub", text: gateText(n.quality_gate) }),
      el("td", { class: "cell-sub" }, alertsOf(n).length ? el("ul", { class: "lg-alerts" }, alertsOf(n).map((t) => el("li", { text: t }))) : "无"));
  });
  const healthPanel = el("section", { class: "panel" },
    el("div", { class: "panel-head" }, el("div", { class: "panel-title-group" }, el("h2", { class: "panel-title", text: "质量健康列表" }), el("p", { class: "panel-desc tabular", text: `按严重程度排序，共 ${fmtInt(nodes.length)} 张可见表` }))),
    el("div", { class: "table-wrap lg-health" }, el("table", { class: "data-table" },
      el("thead", {}, el("tr", {}, ["数据表", "状态", "质量门", "健康告警"].map((h) => el("th", { scope: "col", text: h })))), el("tbody", {}, rowEls))));

  root.replaceChildren(head, summary, el("div", { class: "lg-layout" }, graphPanel, detail), healthPanel);
  fit(0.85); // 首屏保证节点文字可读，超出画布时拖动平移；“适配全图”才缩到全图。
  const wanted = getParam("focus");
  if (wanted && !byId.has(wanted)) { updateParams({ focus: null }, { reload: false }); announce("指定的表不可见或不存在，已显示全图"); }
  setKb(byId.has(wanted) ? wanted : L.cols[0][0], false);
  setFocus(byId.has(wanted) ? wanted : ""); if (byId.has(wanted)) reveal(wanted);
}
