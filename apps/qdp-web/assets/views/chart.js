import { el, fmtTsUs } from "/assets/app.js";
const priceFmt = new Intl.NumberFormat("zh-CN", { minimumFractionDigits: 2, maximumFractionDigits: 2 });
const oscFmt = new Intl.NumberFormat("zh-CN", { minimumFractionDigits: 3, maximumFractionDigits: 3 });
let colorProbe = null;
function resolveColor(token) {
  if (!colorProbe) {
    colorProbe = Object.assign(document.createElement("span"), { style: "position:fixed;width:0;height:0;overflow:hidden;pointer-events:none;visibility:hidden" });
    colorProbe.setAttribute("aria-hidden", "true"); document.body.append(colorProbe);
  }
  colorProbe.style.color = `var(${token})`; return getComputedStyle(colorProbe).color || "#000000";
}
function readTokens() {
  const cs = getComputedStyle(document.documentElement), c = (k) => resolveColor(k);
  return {
    bg: c("--surface"), border: c("--border"), muted: c("--text-muted"), up: c("--chart-up"), down: c("--chart-down"),
    lines: [c("--chart-line-1"), c("--chart-line-2"), c("--chart-line-3")], grid: c("--chart-grid"), axis: c("--chart-axis"),
    crosshair: c("--chart-crosshair"), ribbons: [c("--ribbon-bull"), c("--ribbon-range"), c("--ribbon-bear"), c("--ribbon-highvol")],
    holdoutVeil: c("--holdout-veil"), holdoutHatch: c("--holdout-hatch"), holdoutBorder: c("--holdout-border"), holdoutInk: c("--holdout-ink"),
    fontMono: cs.getPropertyValue("--font-mono").trim(), fontSans: cs.getPropertyValue("--font-sans").trim(),
  };
}
function classifyFields(candles, draft) {
  const overlays = [], subpanes = [], tags = [];
  if (!draft?.points?.length) return { overlays, subpanes, tags };
  const vis = candles.filter((c) => !c.holdout_masked && Number.isFinite(c.close)).map((c) => c.close);
  const mid = vis.length ? vis.reduce((a, b) => a + b, 0) / vis.length : 100;
  for (const f of draft.output_fields || []) {
    if (f.kind === "Tag" || f.kind === "Bool") { tags.push(f.name); continue; }
    const vals = draft.points.filter((p) => !p.holdout_masked && p.values && Number.isFinite(p.values[f.name])).map((p) => p.values[f.name]);
    const avg = vals.length ? vals.reduce((a, b) => a + b, 0) / vals.length : 0;
    (vals.length && avg > mid * 0.25 && avg < mid * 4.0 ? overlays : subpanes).push(f.name);
  }
  return { overlays, subpanes, tags };
}
function makeHatchPattern(ctx, veil, hatch) {
  const tile = Object.assign(document.createElement("canvas"), { width: 12, height: 12 }), t = tile.getContext("2d");
  t.fillStyle = veil; t.fillRect(0, 0, 12, 12); t.strokeStyle = hatch; t.lineWidth = 1.5;
  t.beginPath(); t.moveTo(-2, 10); t.lineTo(10, -2); t.moveTo(2, 14); t.lineTo(14, 2); t.stroke();
  return ctx.createPattern(tile, "repeat");
}
export function createMarketChart() {
  const readoutId = `chart-readout-${Math.random().toString(36).slice(2, 8)}`;
  const readout = el("div", { id: readoutId, class: "chart-readout", "aria-live": "polite" });
  const canvas = el("canvas", {
    class: "chart-canvas", tabindex: "0", role: "application", "aria-describedby": readoutId,
    "aria-label": "多副图 K 线、因果指标叠图、离散状态色带与留出期物理裁剪画布；聚焦后按左右方向键、Home 或 End 逐根读取行情与留出状态",
  });
  const wrap = el("div", { class: "chart-canvas-wrap" }, canvas), legend = el("div", { class: "chart-legend" });
  const root = el("div", {}, readout, wrap, legend);
  const st = { candles: [], draft: null, draftByTs: new Map(), zoom: 1, hoverIdx: -1 };
  const pointFor = (c) => (c ? st.draftByTs.get(c.timestamp_us) || null : null);
  const visibleSlice = () => {
    const n = st.candles.length;
    if (!n) return { start: 0, slice: [] };
    const start = Math.max(0, n - Math.max(24, Math.min(n, Math.round(n / st.zoom))));
    return { start, slice: st.candles.slice(start) };
  };

  function updateReadout(idx, cls) {
    readout.replaceChildren();
    const c = st.candles[idx];
    if (!c) { readout.append(el("span", { class: "cell-sub", text: "移动指针或聚焦画布后按 ← / → / Home / End 逐根查看 OHLC、指标、Tag 与留出状态。" })); return; }
    readout.append(el("span", { class: "cell-sub mono", text: `#${idx + 1}/${st.candles.length}` }), el("strong", { class: "mono", text: fmtTsUs(c.timestamp_us) }));
    if (c.holdout_masked || !Number.isFinite(c.close)) { readout.append(el("span", { class: "badge badge-warn", text: "HOLDOUT LOCKED · 服务端物理置空 (null)" })); return; }
    for (const [k, v] of [["O", c.open], ["H", c.high], ["L", c.low], ["C", c.close]]) readout.append(el("span", { class: "mono", text: `${k} ${Number.isFinite(v) ? priceFmt.format(v) : "—"}` }));
    const pt = pointFor(c);
    if (!pt || pt.holdout_masked || !pt.values) return;
    for (const f of [...cls.overlays, ...cls.subpanes]) if (Number.isFinite(pt.values[f])) readout.append(el("span", { class: "mono", translate: "no", text: `${f}=${cls.overlays.includes(f) ? priceFmt.format(pt.values[f]) : oscFmt.format(pt.values[f])}` }));
    for (const t of cls.tags) if (pt.values[t] != null) readout.append(el("span", { class: "badge badge-info mono", translate: "no", text: `${t}:${String(pt.values[t])}` }));
  }
  function renderLegend(cls, tagPal) {
    const dot = (c) => el("span", { class: `swatch-dot ${c}`, "aria-hidden": "true" });
    legend.replaceChildren(
      el("span", {}, dot("swatch-up"), "上涨 K 线"), el("span", {}, dot("swatch-down"), "下跌 K 线"),
      ...cls.overlays.map((n, i) => el("span", { class: "mono", translate: "no" }, dot(`swatch-l${(i % 2) + 1}`), n)),
      ...cls.subpanes.map((n) => el("span", { class: "mono", translate: "no" }, dot("swatch-l3"), `副图 ${n}`)),
      ...[...tagPal.keys()].map((tv) => el("span", { class: "badge badge-neutral mono", translate: "no", text: `色带 ${tv}` })),
      st.candles.some((c) => c.holdout_masked) ? el("span", {}, dot("swatch-holdout"), "留出期斜纹灰罩（服务端 null）") : null,
    );
  }
  function draw() {
    const r = wrap.getBoundingClientRect(), w = Math.max(300, Math.floor(r.width || 680)), h = Math.max(260, Math.floor(r.height || 420)), dpr = Math.max(2, window.devicePixelRatio || 2);
    if (canvas.width !== Math.floor(w * dpr) || canvas.height !== Math.floor(h * dpr)) { canvas.width = Math.floor(w * dpr); canvas.height = Math.floor(h * dpr); }
    const ctx = canvas.getContext("2d"), tk = readTokens(), { start, slice } = visibleSlice();
    ctx.setTransform(dpr, 0, 0, dpr, 0, 0); ctx.fillStyle = tk.bg; ctx.fillRect(0, 0, w, h);
    if (!slice.length) { ctx.fillStyle = tk.muted; ctx.font = `13px ${tk.fontSans}`; ctx.fillText("暂无可见 K 线数据，请从左侧目录选择行情表。", 16, 36); updateReadout(-1, { overlays: [], subpanes: [], tags: [] }); return; }
    const cls = classifyFields(st.candles, st.draft), hasSub = cls.subpanes.length > 0, padL = 12, padR = 80, padT = 26, padB = 26, plotW = Math.max(120, w - padL - padR);
    const mainH = hasSub ? Math.floor((h - padT - padB - 18) * 0.67) : (h - padT - padB), subTop = padT + mainH + 18, subH = hasSub ? Math.max(64, h - subTop - padB) : 0, stepX = plotW / slice.length, xOf = (i) => padL + (i + 0.5) * stepX;

    // 1. Discrete Tag regime color ribbons
    const tagPal = new Map();
    if (cls.tags.length && st.draft?.points) {
      let rs = -1, rv = null;
      const flush = (end) => {
        if (rs < 0 || rv === null) return;
        if (!tagPal.has(rv)) tagPal.set(rv, tk.ribbons[tagPal.size % tk.ribbons.length]);
        const x1 = padL + rs * stepX, bw = (end - rs) * stepX;
        ctx.fillStyle = tagPal.get(rv); ctx.fillRect(x1, padT, bw, mainH);
        if (bw >= 54) { ctx.fillStyle = tk.muted; ctx.font = `600 10px ${tk.fontMono}`; ctx.fillText(String(rv), x1 + 4, padT + 12); }
      };
      for (let i = 0; i < slice.length; i += 1) {
        const pt = pointFor(slice[i]), v = pt && !pt.holdout_masked && pt.values ? pt.values[cls.tags[0]] : null, lbl = v == null ? null : String(v);
        if (lbl !== rv) { flush(i); rs = lbl === null ? -1 : i; rv = lbl; }
      }
      flush(slice.length);
    }

    // 2. Price bounds & gridlines
    let pMin = Infinity, pMax = -Infinity;
    for (const c of slice) {
      if (!c.holdout_masked && Number.isFinite(c.close)) {
        pMin = Math.min(pMin, Number.isFinite(c.low) ? c.low : c.close);
        pMax = Math.max(pMax, Number.isFinite(c.high) ? c.high : c.close);
      }
      const pt = pointFor(c);
      if (pt && !pt.holdout_masked && pt.values) for (const f of cls.overlays) if (Number.isFinite(pt.values[f])) { pMin = Math.min(pMin, pt.values[f]); pMax = Math.max(pMax, pt.values[f]); }
    }
    if (!Number.isFinite(pMin) || !Number.isFinite(pMax)) { pMin = 90; pMax = 110; }
    else if (pMax <= pMin) { const d = Math.max(Math.abs(pMin) * 0.005, 1e-6); pMin -= d; pMax += d; }
    const padP = (pMax - pMin) * 0.08; pMin -= padP; pMax += padP;
    const yPrice = (v) => padT + ((pMax - v) / (pMax - pMin)) * mainH;
    ctx.strokeStyle = tk.grid; ctx.lineWidth = 1; ctx.font = `11px ${tk.fontMono}`; ctx.fillStyle = tk.axis;
    for (let g = 0; g <= 4; g += 1) {
      const y = Math.round(padT + (g / 4) * mainH) + 0.5;
      ctx.beginPath(); ctx.moveTo(padL, y); ctx.lineTo(padL + plotW, y); ctx.stroke();
      ctx.fillText(priceFmt.format(pMax - (g / 4) * (pMax - pMin)), padL + plotW + 6, y + 4);
    }

    // 3. OHLC candles & main overlays
    const bodyW = Math.max(2, Math.min(9, stepX * 0.62));
    for (let i = 0; i < slice.length; i += 1) {
      const c = slice[i];
      if (c.holdout_masked || !Number.isFinite(c.close)) continue;
      const op = Number.isFinite(c.open) ? c.open : c.close, hi = Number.isFinite(c.high) ? c.high : Math.max(op, c.close), lo = Number.isFinite(c.low) ? c.low : Math.min(op, c.close);
      const x = xOf(i), col = c.close >= op ? tk.up : tk.down, yO = yPrice(op), yC = yPrice(c.close);
      ctx.strokeStyle = col; ctx.fillStyle = col; ctx.lineWidth = 1.25;
      ctx.beginPath(); ctx.moveTo(x, yPrice(hi)); ctx.lineTo(x, yPrice(lo)); ctx.stroke();
      ctx.fillRect(x - bodyW / 2, Math.min(yO, yC), bodyW, Math.max(1.5, Math.abs(yC - yO)));
    }
    const drawSeries = (fields, yFn, colorOffset) => fields.forEach((field, fi) => {
      ctx.strokeStyle = tk.lines[(colorOffset + fi) % tk.lines.length]; ctx.lineWidth = 1.75; ctx.beginPath();
      let pen = false;
      for (let i = 0; i < slice.length; i += 1) {
        const pt = pointFor(slice[i]), v = pt && !pt.holdout_masked && pt.values ? pt.values[field] : null;
        if (!Number.isFinite(v)) { pen = false; continue; }
        if (!pen) { ctx.moveTo(xOf(i), yFn(v)); pen = true; } else ctx.lineTo(xOf(i), yFn(v));
      }
      ctx.stroke();
    });
    drawSeries(cls.overlays, yPrice, 0);

    // 4. Sub-pane oscillator
    if (hasSub) {
      ctx.strokeStyle = tk.border; ctx.lineWidth = 1;
      ctx.beginPath(); ctx.moveTo(padL, subTop - 6.5); ctx.lineTo(padL + plotW, subTop - 6.5); ctx.stroke();
      let sMin = Infinity, sMax = -Infinity;
      for (const c of slice) {
        const pt = pointFor(c);
        if (pt && !pt.holdout_masked && pt.values) for (const f of cls.subpanes) if (Number.isFinite(pt.values[f])) { sMin = Math.min(sMin, pt.values[f]); sMax = Math.max(sMax, pt.values[f]); }
      }
      if (!Number.isFinite(sMin) || !Number.isFinite(sMax)) { sMin = -1; sMax = 1; }
      else if (sMax <= sMin) { const d = Math.max(Math.abs(sMin) * 0.1, 0.5); sMin -= d; sMax += d; }
      const sp = (sMax - sMin) * 0.12; sMin -= sp; sMax += sp;
      const ySub = (v) => subTop + ((sMax - v) / (sMax - sMin)) * subH;
      if (sMin < 0 && sMax > 0) {
        const y0 = Math.round(ySub(0)) + 0.5;
        ctx.save(); ctx.setLineDash([4, 4]); ctx.strokeStyle = tk.border; ctx.beginPath(); ctx.moveTo(padL, y0); ctx.lineTo(padL + plotW, y0); ctx.stroke(); ctx.restore();
      }
      ctx.fillStyle = tk.axis; ctx.font = `10px ${tk.fontMono}`;
      ctx.fillText(oscFmt.format(sMax), padL + plotW + 6, subTop + 10); ctx.fillText(oscFmt.format(sMin), padL + plotW + 6, subTop + subH); ctx.fillText(cls.subpanes.join(" / "), padL + 4, subTop + 11);
      drawSeries(cls.subpanes, ySub, 2);
    }

    // 5. Physical Holdout Diagonal-Hatched Veil
    const fm = slice.findIndex((c) => c.holdout_masked);
    if (fm >= 0) {
      const hx = padL + fm * stepX, hw = padL + plotW - hx, th = (hasSub ? subTop + subH : padT + mainH) - padT;
      ctx.fillStyle = makeHatchPattern(ctx, tk.holdoutVeil, tk.holdoutHatch); ctx.fillRect(hx, padT, hw, th);
      ctx.save(); ctx.setLineDash([5, 4]); ctx.strokeStyle = tk.holdoutBorder; ctx.lineWidth = 1.5; ctx.beginPath(); ctx.moveTo(hx, padT); ctx.lineTo(hx, padT + th); ctx.stroke(); ctx.restore();
      const lbl = hw > 140 ? "HOLDOUT LOCKED · 服务端物理置空" : "HOLDOUT";
      ctx.font = `600 11px ${tk.fontMono}`;
      const tw = ctx.measureText(lbl).width, bx = Math.min(hx + 8, padL + plotW - tw - 14);
      ctx.fillStyle = tk.bg; ctx.fillRect(bx - 4, padT + 8, tw + 8, 20); ctx.strokeStyle = tk.holdoutBorder; ctx.lineWidth = 1; ctx.strokeRect(bx - 4, padT + 8, tw + 8, 20); ctx.fillStyle = tk.holdoutInk; ctx.fillText(lbl, bx, padT + 22);
    }

    // 6. Time axis & crosshair
    ctx.fillStyle = tk.axis; ctx.font = `10px ${tk.fontMono}`;
    const ticks = Math.max(2, Math.min(5, Math.floor(plotW / 108)));
    for (let t = 0; t < ticks; t += 1) {
      const idx = Math.min(slice.length - 1, Math.round((t * (slice.length - 1)) / Math.max(1, ticks - 1)));
      ctx.fillText(fmtTsUs(slice[idx].timestamp_us).slice(0, 11), Math.max(padL, Math.min(padL + plotW - 68, xOf(idx) - 30)), h - 8);
    }
    if (st.hoverIdx >= start && st.hoverIdx < start + slice.length) {
      const hx = xOf(st.hoverIdx - start);
      ctx.save(); ctx.setLineDash([3, 3]); ctx.strokeStyle = tk.crosshair; ctx.lineWidth = 1; ctx.beginPath(); ctx.moveTo(hx, padT); ctx.lineTo(hx, hasSub ? subTop + subH : padT + mainH); ctx.stroke(); ctx.restore();
    }
    renderLegend(cls, tagPal);
    const fi = st.hoverIdx >= 0 ? st.hoverIdx : st.candles.findLastIndex((c) => !c.holdout_masked);
    updateReadout(fi >= 0 ? fi : 0, cls);
  }
  canvas.addEventListener("pointermove", (ev) => {
    const r = canvas.getBoundingClientRect(), { start, slice } = visibleSlice();
    if (!slice.length) return;
    const pw = Math.max(120, r.width - 92), rel = Math.max(0, Math.min(pw - 1, ev.clientX - r.left - 12));
    st.hoverIdx = start + Math.min(slice.length - 1, Math.floor((rel / pw) * slice.length)); draw();
  });
  canvas.addEventListener("pointerleave", () => { if (document.activeElement !== canvas) { st.hoverIdx = -1; draw(); } });
  canvas.addEventListener("focus", () => {
    const { start, slice } = visibleSlice();
    if (!slice.length || (st.hoverIdx >= start && st.hoverIdx < start + slice.length)) return;
    const fi = st.candles.findLastIndex((c) => !c.holdout_masked); st.hoverIdx = fi >= start ? fi : start + slice.length - 1; draw();
  });
  canvas.addEventListener("keydown", (ev) => {
    const { start, slice } = visibleSlice();
    if (!slice.length) return;
    const end = start + slice.length - 1, cur = st.hoverIdx >= start && st.hoverIdx <= end ? st.hoverIdx : Math.max(start, st.candles.findLastIndex((c) => !c.holdout_masked));
    const next = ev.key === "ArrowLeft" ? Math.max(start, cur - 1) : ev.key === "ArrowRight" ? Math.min(end, cur + 1) : ev.key === "Home" ? start : ev.key === "End" ? end : null;
    if (next !== null) { ev.preventDefault(); st.hoverIdx = next; draw(); }
  });
  const resizeObs = new ResizeObserver(() => draw()); resizeObs.observe(wrap);
  const themeObs = new MutationObserver(() => { if (root.isConnected) draw(); }); themeObs.observe(document.documentElement, { attributes: true, attributeFilter: ["data-theme"] });
  return {
    root,
    setData(candles, draft) { st.candles = candles || []; st.draft = draft || null; st.draftByTs = new Map((st.draft?.points || []).map((p) => [p.timestamp_us, p])); st.hoverIdx = -1; draw(); },
    zoomIn() { st.zoom = Math.min(4, st.zoom * 1.35); draw(); }, zoomOut() { st.zoom = Math.max(1, st.zoom / 1.35); draw(); },
    resetZoom() { st.zoom = 1; draw(); }, redraw() { draw(); }, destroy() { resizeObs.disconnect(); themeObs.disconnect(); },
  };
}
