import {
  announce, apiJson, apiPost, badge, el, errorBanner, fmtInt, fmtTsUs, getParam,
  getResearchSessionId, isQuantEnabled, newResearchSession, refreshCurrentView, stateBox,
  svgIcon, updateParams,
} from "/assets/app.js";
import { createMarketChart } from "/assets/views/chart.js";

const DEFAULT_DSL = 'let fast = ema(close, 8);\nlet slow = ema(close, 21);\nlet z = rolling_zscore(close, 20);\nlet regime = if_else(fast > slow, "BULL_TREND", if_else(z < -0.5, "BEAR_TREND", "RANGE"));\nemit { ema_fast: fast, ema_slow: slow, zscore: z, regime: regime };';
const LOOKAHEAD_DSL = "let leaked = lead(close, 1);\nemit { future_close: leaked };";
const msFmt = new Intl.NumberFormat("zh-CN", { maximumFractionDigits: 1 });
const stateBadge = (s) => s === "promoted" ? badge("ok", "promoted", "ok") : s === "registered" ? badge("info", "registered", "shield") : badge("warn", s || "draft", "clock");

function renderReceiptStrip(rcpt, holdoutUs) {
  if (!rcpt) return el("div", { class: "receipt-strip" }, el("span", { text: "尚未签发 ReadReceiptV2，执行 SQL 或加载行情后将在此展示加密回执。" }));
  const sha = rcpt.ledger_entry_sha256 ? `${rcpt.ledger_entry_sha256.slice(0, 14)}…` : "—";
  const sig = rcpt.signature_hex ? `${rcpt.signature_hex.slice(0, 12)}…` : "—";
  return el("div", { class: "receipt-strip tabular" },
    badge(rcpt.verified ? "ok" : "danger", rcpt.verified ? "ReadReceiptV2 已验签" : "回执异常", rcpt.verified ? "shield" : "danger"),
    el("span", {}, "账本序号 ", el("span", { class: "receipt-hash", translate: "no", text: `#${fmtInt(rcpt.seq)}` })),
    el("span", {}, "摘要 ", el("span", { class: "receipt-hash", translate: "no", text: sha })),
    el("span", {}, "签名 ", el("span", { class: "receipt-hash", translate: "no", text: sig })),
    holdoutUs ? badge("warn", `留出截止 ${fmtTsUs(holdoutUs)}`, "lock") : null,
  );
}

function renderDiagBox(err) {
  const e = err?.data?.error;
  if (!e) return errorBanner("因果指标请求失败", err?.message || "未知错误");
  const sp = e.span ? `${e.span.start?.line}:${e.span.start?.col}–${e.span.end?.line}:${e.span.end?.col}` : "";
  return el("div", { class: "diag-box", role: "alert" },
    el("div", { class: "ind-item-head" }, el("span", { class: "diag-code", translate: "no", text: e.diagnostic_code || e.type || "ERROR" }), sp ? el("span", { class: "mono tabular", text: `位置 ${sp}` }) : null),
    el("div", { text: e.message || err.message }),
    e.remediation ? el("div", { class: "cell-sub", text: `修复建议：${e.remediation}` }) : null,
  );
}

export async function renderIdeView(root, isCurrent = () => true, signal) {
  if (!isQuantEnabled()) {
    root.replaceChildren(
      el("div", { class: "page-head" }, el("div", { class: "page-title-block" }, el("h1", { class: "page-title", text: "Query & Indicator IDE" }), el("p", { class: "page-subtitle", text: "当前运行在纯湖仓模式（未启用 quant-suite 扩展）。" }))),
      el("section", { class: "panel" }, stateBox("未启用 quant-suite 扩展", "启用 qdp-web 默认 quant-suite 特性并挂载 /ext/quant-lab 后即可使用受控 SQL 与 Causal-IR v2 研发台。", "返回湖仓运维台", () => updateParams({ view: "lakehouse" }, { push: true }))),
    );
    return;
  }
  let catalog;
  try { catalog = await apiJson("/ext/quant-lab/catalog", { signal }); } catch (err) {
    if (err?.name === "AbortError" || !isCurrent()) return;
    root.replaceChildren(el("h1", { class: "page-title", text: "Query & Indicator IDE" }), errorBanner("无法加载 IDE 目录与指标清单", err.message, refreshCurrentView));
    return;
  }
  if (!isCurrent()) return;

  const tables = catalog.tables || [];
  let selectedTable = getParam("ide_table") || tables.find((t) => t.table_fqn.includes("market") || t.table_fqn.includes("bars"))?.table_fqn || tables[0]?.table_fqn || "";
  let selectedSymbol = getParam("sym") || "BTC-PERP", studioCollapsed = getParam("studio") === "0", lastCandles = null, lastDraft = null, indicators = catalog.indicators || [];
  const sessionId = getResearchSessionId(), grid = el("div", { class: `ide-grid${studioCollapsed ? " studio-collapsed" : ""}` });
  const studioToggleBtn = el("button", { type: "button", class: "btn", text: studioCollapsed ? "展开 NL Studio" : "折叠 NL Studio" });
  const head = el("div", { class: "page-head" },
    el("div", { class: "page-title-block" }, el("h1", { class: "page-title", text: "Query & Indicator IDE" }), el("p", { class: "page-subtitle", text: "受控只读 SQL（AccessGateway + ReadReceiptV2）、多副图离散色带与留出期斜纹灰罩，以及 Causal-IR v2 三态因果指标研发台。" })),
    el("div", { class: "action-row" }, catalog.holdout_cutoff_us ? badge("warn", `留出截止 ${fmtTsUs(catalog.holdout_cutoff_us)}`, "lock") : null, studioToggleBtn),
  );

  const railList = el("ul", { class: "ide-catalog-list" }), schemaBox = el("div", {});
  const leftPanel = el("section", { class: "panel", "aria-label": "可见湖表与 PIT Schema" },
    el("div", { class: "panel-head" }, el("div", { class: "panel-title-group" }, el("h2", { class: "panel-title", text: "可见目录与 PIT 列" }), el("p", { class: "panel-desc tabular", text: `共 ${fmtInt(tables.length)} 张可见表` }))),
    tables.length ? railList : stateBox("暂无可见湖表", "登记并提交行情表后可在此查看 Schema 与 PIT 列。"), schemaBox,
  );
  function renderSchema() {
    const t = tables.find((x) => x.table_fqn === selectedTable);
    railList.replaceChildren(...tables.map((row) => el("li", {}, el("button", {
      type: "button", class: "ide-table-btn", "aria-current": String(row.table_fqn === selectedTable),
      onclick: () => { selectedTable = row.table_fqn; sqlInput.value = `SELECT * FROM ${selectedTable} WHERE symbol = '${selectedSymbol}' ORDER BY ${row.pit_time_col} ASC LIMIT 40`; renderSchema(); loadCandlesAndDraft(); },
    }, el("span", { class: "mono truncate", style: { width: "100%", fontWeight: "600", fontSize: "var(--text-xs)" }, translate: "no", title: row.table_fqn, text: row.table_fqn }),
    el("div", { class: "action-row" }, badge(row.access_class === "open" ? "ok" : row.access_class === "metered" ? "info" : "warn", row.access_class), el("span", { class: "cell-sub mono", translate: "no", text: `PIT: ${row.pit_time_col}` }))))));
    schemaBox.replaceChildren();
    if (t) schemaBox.append(el("ul", { class: "ide-schema-list" }, el("li", { class: "field-label", text: `字段结构 (${fmtInt(t.schema?.length || 0)} 列)` }), ...(t.schema || []).map((c) => el("li", { class: "ide-schema-row" }, el("span", { class: "mono truncate", translate: "no", text: c.name }), el("span", { class: "action-row" }, c.is_pit ? badge("warn", "PIT", "clock") : null, el("span", { class: "cell-sub mono", translate: "no", text: c.field_type }))))));
  }

  // Center: Multi-pane Chart + Guarded SQL
  const chart = createMarketChart(), chartReceiptSlot = el("div", {}), chartStatus = el("div", {});
  const symInput = el("input", { type: "text", class: "input-text mono", value: selectedSymbol, "aria-label": "标的符号", placeholder: "输入标的…", style: { width: "136px" }, onkeydown: (e) => { if (e.key === "Enter") { selectedSymbol = symInput.value.trim() || "BTC-PERP"; loadCandlesAndDraft(); } } });
  const loadChartBtn = el("button", { type: "button", class: "btn btn-primary", text: "加载行情与叠图", onclick: () => { selectedSymbol = symInput.value.trim() || "BTC-PERP"; loadCandlesAndDraft(); } });
  const chartPanel = el("section", { class: "panel" },
    el("div", { class: "chart-toolbar" },
      el("div", { class: "panel-title-group" }, el("h2", { class: "panel-title", text: "多副图行情画布与留出期物理灰罩" }), el("p", { class: "panel-desc", text: "主图 K 线与均线叠加 + 副图振荡器 + 背景离散 Tag 色带 + 服务端物理置空留出灰罩。" })),
      el("div", { class: "action-row" }, symInput, loadChartBtn, el("button", { type: "button", class: "btn", text: "放大", onclick: () => chart.zoomIn() }), el("button", { type: "button", class: "btn", text: "缩小", onclick: () => chart.zoomOut() }), el("button", { type: "button", class: "btn", text: "重置", onclick: () => chart.resetZoom() })),
    ),
    chartReceiptSlot, chartStatus, chart.root,
  );

  const pitCol = tables.find((x) => x.table_fqn === selectedTable)?.pit_time_col || "available_at";
  const sqlInput = el("textarea", { class: "code-editor", "aria-label": "受控只读 SQL 编辑器", spellcheck: "false", placeholder: "输入受控只读 DataFusion SQL（⌘/Ctrl+Enter 执行）…" });
  sqlInput.value = selectedTable ? `SELECT symbol, ${pitCol}, close, funding_rate FROM ${selectedTable} WHERE symbol = '${selectedSymbol}' ORDER BY ${pitCol} DESC LIMIT 12` : "SELECT 1 AS ready";
  const runSqlBtn = el("button", { type: "button", class: "btn btn-primary" }, svgIcon("play", 14), el("span", { text: "执行受控 SQL" }));
  const sqlReceiptSlot = el("div", {}), sqlResultSlot = el("div", {});
  async function executeSql() {
    runSqlBtn.disabled = true; runSqlBtn.lastChild.textContent = "执行中…";
    try {
      const res = await apiPost("/ext/quant-lab/sql/execute", { sql: sqlInput.value, nl_session_id: sessionId, limit: 50 });
      sqlReceiptSlot.replaceChildren(renderReceiptStrip(res.receipt, res.holdout_cutoff_us));
      sqlResultSlot.replaceChildren(...(res.rows?.length ? [
        el("div", { class: "table-wrap sql-table-wrap" }, el("table", { class: "data-table" }, el("thead", {}, el("tr", {}, res.columns.map((c) => el("th", { class: "mono", translate: "no", text: c })))), el("tbody", {}, res.rows.map((r) => el("tr", {}, res.columns.map((c) => el("td", { class: "mono tabular", text: r[c] == null ? "NULL" : String(r[c]) }))))))),
        el("div", { class: "pagination-bar tabular" }, el("span", { text: `显示 1–${fmtInt(res.rows.length)} / ${fmtInt(res.row_count)} 行${res.truncated ? "（已按上限截断）" : ""}（耗时 ${msFmt.format(res.elapsed_ms)} ms）` })),
      ] : [stateBox("查询返回 0 行", "尝试调整过滤条件或检查留出截止时间。")]));
      announce(`受控 SQL 执行完成，返回 ${res.row_count} 行`);
    } catch (err) { sqlResultSlot.replaceChildren(el("div", { class: "form-stack" }, errorBanner("受控 SQL 执行失败", err.message))); }
    finally { runSqlBtn.disabled = false; runSqlBtn.lastChild.textContent = "执行受控 SQL"; }
  }
  runSqlBtn.addEventListener("click", executeSql);
  sqlInput.addEventListener("keydown", (ev) => { if ((ev.metaKey || ev.ctrlKey) && ev.key === "Enter") { ev.preventDefault(); executeSql(); } });
  const sqlPanel = el("section", { class: "panel" }, el("div", { class: "panel-head" }, el("div", { class: "panel-title-group" }, el("h2", { class: "panel-title", text: "受控只读 SQL 工作台" }), el("p", { class: "panel-desc", text: "100% 穿透 AccessGateway（PIT / 留出裁剪），每次查询实时记账并签发 ReadReceiptV2。" })), runSqlBtn), el("div", { class: "form-stack" }, sqlInput), sqlReceiptSlot, sqlResultSlot);
  const indNameInput = el("input", { type: "text", class: "input-text mono", value: "trend_regime_z", "aria-label": "指标 ID", placeholder: "indicator_id…" });
  const nlPromptInput = el("input", { type: "text", class: "input-text", value: "EMA 8/21 趋势通道 + 20 周期 Z-Score + 离散体制色带", "aria-label": "自然语言描述", placeholder: "描述指标假设…" });
  const dslInput = el("textarea", { class: "code-editor code-editor-sm", "aria-label": "Causal-IR v2 表达式", spellcheck: "false" }); dslInput.value = DEFAULT_DSL;
  const draftBtn = el("button", { type: "button", class: "btn btn-primary", text: "Draft 内存叠图" }), regBtn = el("button", { type: "button", class: "btn", text: "3 轴审计并注册" });
  const studioFeedback = el("div", {}), indListNode = el("ul", { class: "ind-list" });
  function renderIndicatorList() {
    indListNode.replaceChildren(...(indicators.length ? indicators.slice(0, 8).map((it) => el("li", { class: "ind-item" },
      el("div", { class: "ind-item-head" }, el("span", { class: "mono", style: { fontWeight: "700", fontSize: "var(--text-xs)" }, translate: "no", text: `${it.indicator_id} v${it.version}` }), stateBadge(it.lifecycle_state)),
      el("div", { class: "cell-sub mono truncate", translate: "no", title: it.spec_hash, text: `hash: ${it.spec_hash.slice(0, 18)}… | warmup ${it.warmup_bars}` }),
      it.family_id ? el("div", { class: "cell-sub mono truncate", translate: "no", title: it.family_id, text: `绑定族: ${it.family_id}` }) : null,
      el("div", { class: "action-row" }, el("button", { type: "button", class: "btn btn-link", text: "载入表达式", onclick: () => { indNameInput.value = it.indicator_id; if (it.dsl_source) dslInput.value = it.dsl_source; runDraftFold(); } }), el("button", { type: "button", class: "btn btn-link", text: "送入 Strategy Lab", onclick: () => updateParams({ view: "lab", nl_session: it.nl_session_id || sessionId, ind_hash: it.spec_hash }, { push: true }) })),
    )) : [el("li", { class: "ind-item" }, el("span", { class: "cell-sub", text: "尚无已注册因果指标，运行 3 轴审计后将落库 indicator_specs。" }))]));
  }
  let loadGen = 0, loadCtrl = null, draftGen = 0;
  signal?.addEventListener("abort", () => { loadCtrl?.abort(); chart.destroy(); }, { once: true });

  async function runDraftFold(opts = {}) {
    const tbl = opts.table ?? selectedTable, sym = opts.symbol ?? selectedSymbol;
    if (!tbl) return;
    const gen = ++draftGen, expectedLoadGen = opts.loadGen ?? loadGen;
    draftBtn.disabled = true; draftBtn.textContent = "内存折叠中…"; studioFeedback.replaceChildren();
    try {
      const res = await apiPost("/ext/quant-lab/indicators/nl-draft", { name: indNameInput.value.trim() || "draft_indicator", dsl_source: dslInput.value, nl_session_id: sessionId, table_fqn: tbl, symbol: sym, limit: 240 }, { signal: opts.signal || signal });
      if (!isCurrent() || gen !== draftGen || expectedLoadGen !== loadGen) return;
      lastDraft = res; chartStatus.replaceChildren();
      if (lastCandles?.table_fqn === tbl && lastCandles.symbol === sym) chart.setData(lastCandles.candles, lastDraft);
      studioFeedback.replaceChildren(el("div", { class: "action-row tabular" }, badge("ok", `Draft fold ${msFmt.format(res.fold_elapsed_ms)} ms`, "ok"), badge("info", `预热 ${fmtInt(res.warmup_bars)} bars`, "info"), res.holdout_masked ? badge("warn", "留出期已置空", "lock") : null));
      announce(`Draft 指标内存叠图完成，耗时 ${msFmt.format(res.fold_elapsed_ms)} 毫秒`);
    } catch (err) {
      if (err?.name === "AbortError" || !isCurrent() || gen !== draftGen || expectedLoadGen !== loadGen) return;
      lastDraft = null;
      if (lastCandles?.table_fqn === tbl && lastCandles.symbol === sym) chart.setData(lastCandles.candles, null);
      chartStatus.replaceChildren(el("div", { class: "receipt-strip" }, badge("danger", "草稿编译未通过 · 已清除旧叠图与 Tag 色带", "danger"), el("span", { text: "请按右侧诊断修复表达式后重新叠图。" })));
      studioFeedback.replaceChildren(renderDiagBox(err)); announce("Causal-IR 编译未通过，已清除画布旧叠图");
    } finally { if (gen === draftGen) { draftBtn.disabled = false; draftBtn.textContent = "Draft 内存叠图"; } }
  }
  async function runRegister() {
    regBtn.disabled = true; regBtn.textContent = "3 轴审计中…"; studioFeedback.replaceChildren();
    try {
      const res = await apiPost("/ext/quant-lab/indicators/register", { indicator_id: indNameInput.value.trim() || "trend_regime_z", dsl_source: dslInput.value, nl_session_id: sessionId, nl_prompt_raw: nlPromptInput.value.trim(), audit_mode: "full" });
      studioFeedback.replaceChildren(el("div", { class: "action-row tabular" }, badge("ok", `已注册 v${res.version}（3 轴 + 检查点通过）`, "shield"), badge("info", `切点 ${fmtInt(res.causal_audit?.temporal_cutpoints_checked)}`, "ok")));
      indicators = (await apiJson("/ext/quant-lab/indicators")).indicators || []; renderIndicatorList();
      announce(`因果指标 ${res.indicator_id} 已通过 3 轴审计并注册`);
    } catch (err) { studioFeedback.replaceChildren(renderDiagBox(err)); }
    finally { regBtn.disabled = false; regBtn.textContent = "3 轴审计并注册"; }
  }
  draftBtn.addEventListener("click", () => runDraftFold()); regBtn.addEventListener("click", runRegister);
  dslInput.addEventListener("keydown", (ev) => { if ((ev.metaKey || ev.ctrlKey) && ev.key === "Enter") { ev.preventDefault(); runDraftFold(); } });
  const studioPanel = el("section", { class: "panel", "aria-label": "NL Indicator Studio", hidden: studioCollapsed },
    el("div", { class: "panel-head" }, el("div", { class: "panel-title-group" }, el("h2", { class: "panel-title", text: "NL Indicator Studio" }), el("p", { class: "panel-desc mono truncate", translate: "no", title: `nl-session-${sessionId}`, text: `会话锁族 nl-session-${sessionId.slice(0, 8)}…` })), el("button", { type: "button", class: "btn btn-link", text: "新建研究会话", onclick: () => newResearchSession() })),
    el("div", { class: "form-stack" },
      el("div", { class: "action-row" }, el("button", { type: "button", class: "btn btn-link", text: "载入合法趋势+色带", onclick: () => { dslInput.value = DEFAULT_DSL; runDraftFold(); } }), el("button", { type: "button", class: "btn btn-link", text: "测试未来函数拦截", onclick: () => { dslInput.value = LOOKAHEAD_DSL; runDraftFold(); } })),
      el("div", { class: "field-group" }, el("label", { class: "field-label", text: "指标名称 (indicator_id)" }), indNameInput),
      el("div", { class: "field-group" }, el("label", { class: "field-label", text: "研究假设描述" }), nlPromptInput),
      el("div", { class: "field-group" }, el("label", { class: "field-label", text: "Causal-IR v2 表达式（⌘/Ctrl+Enter 叠图）" }), dslInput),
      el("div", { class: "action-row" }, draftBtn, regBtn), studioFeedback,
    ),
    el("div", { class: "panel-head" }, el("h3", { class: "drawer-section-title", style: { margin: "0" }, text: `已注册指标库 (${fmtInt(indicators.length)})` })), indListNode,
  );
  studioToggleBtn.addEventListener("click", () => {
    studioCollapsed = !studioCollapsed; studioPanel.hidden = studioCollapsed; grid.classList.toggle("studio-collapsed", studioCollapsed);
    studioToggleBtn.textContent = studioCollapsed ? "展开 NL Studio" : "折叠 NL Studio"; chart.redraw();
  });

  async function loadCandlesAndDraft() {
    if (!selectedTable) return;
    loadCtrl?.abort(); loadCtrl = new AbortController();
    const myCtrl = loadCtrl, myGen = ++loadGen, tbl = selectedTable, sym = selectedSymbol;
    loadChartBtn.disabled = true; loadChartBtn.textContent = "加载中…";
    try {
      const qs = new URLSearchParams({ table_fqn: tbl, symbol: sym, nl_session_id: sessionId, limit: "240" });
      const data = await apiJson(`/ext/quant-lab/market/candles?${qs}`, { signal: myCtrl.signal });
      if (!isCurrent() || myGen !== loadGen) return;
      lastCandles = data; lastDraft = null;
      chartReceiptSlot.replaceChildren(renderReceiptStrip(data.receipt, data.holdout_cutoff_us)); chartStatus.replaceChildren();
      chart.setData(data.candles, null);
      await runDraftFold({ table: tbl, symbol: sym, loadGen: myGen, signal: myCtrl.signal });
    } catch (err) {
      if (err?.name === "AbortError" || !isCurrent() || myGen !== loadGen) return;
      chartStatus.replaceChildren(el("div", { class: "form-stack" }, errorBanner("行情 K 线加载失败", err.message, loadCandlesAndDraft)));
    } finally { if (myGen === loadGen) { loadChartBtn.disabled = false; loadChartBtn.textContent = "加载行情与叠图"; } }
  }

  renderSchema(); renderIndicatorList();
  grid.append(leftPanel, el("div", { class: "ide-col" }, chartPanel, sqlPanel), studioPanel);
  root.replaceChildren(head, grid);
  if (selectedTable) { await loadCandlesAndDraft(); if (isCurrent()) await executeSql(); }
}
