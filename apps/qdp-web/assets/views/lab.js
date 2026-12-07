import {
  announce, apiJson, apiPost, badge, el, errorBanner, fmtInt, fmtPct, fmtTsUs, getParam,
  getResearchSessionId, isQuantEnabled, newResearchSession, refreshCurrentView, showModal,
  stateBox, svgIcon, updateParams,
} from "/assets/app.js";

const SVG_NS = "http://www.w3.org/2000/svg";
const num4 = new Intl.NumberFormat("zh-CN", { minimumFractionDigits: 4, maximumFractionDigits: 4 });
const num2 = new Intl.NumberFormat("zh-CN", { minimumFractionDigits: 2, maximumFractionDigits: 2 });
const completedRunsBySession = new Map();
const verdictBadge = (v) => v === "SURVIVOR" ? badge("ok", "SURVIVOR 放行", "shield") : v === "REDUNDANT_WITH_INCUMBENT" ? badge("warn", "REDUNDANT 冗余拦截", "warn") : badge("danger", v || "REJECTED 驳回", "danger");

function renderNavSpark(navs) {
  const svg = document.createElementNS(SVG_NS, "svg");
  for (const [k, v] of [["class", "nav-curve-svg"], ["viewBox", "0 0 600 150"], ["role", "img"], ["aria-label", "Unit NAV 份额净值曲线"]]) svg.setAttribute(k, v);
  if (!navs?.length) return svg;
  let minV = 0.95, maxV = 1.05;
  for (const v of navs) if (Number.isFinite(v)) { if (v < minV) minV = v; if (v > maxV) maxV = v; }
  const yOf = (v) => 136 - ((v - minV) / Math.max(1e-6, maxV - minV)) * 120;
  const ref = document.createElementNS(SVG_NS, "line"), poly = document.createElementNS(SVG_NS, "polyline");
  for (const [k, v] of [["class", "nav-curve-ref"], ["x1", "12"], ["x2", "588"], ["y1", String(yOf(1.0))], ["y2", String(yOf(1.0))]]) ref.setAttribute(k, v);
  const stride = Math.max(1, Math.ceil(navs.length / 600)), pts = [];
  for (let i = 0; i < navs.length; i += stride) pts.push(`${(12 + (i / Math.max(1, navs.length - 1)) * 576).toFixed(1)},${yOf(navs[i]).toFixed(1)}`);
  if ((navs.length - 1) % stride !== 0) pts.push(`588.0,${yOf(navs[navs.length - 1]).toFixed(1)}`);
  poly.setAttribute("class", "nav-curve-line"); poly.setAttribute("points", pts.join(" "));
  svg.append(ref, poly); return svg;
}

function openPromotionModal(pkg, anchors, triggerEl) {
  const verifySlot = el("div", { class: "action-row" }, badge("neutral", "正在校验 ProofBundle…", "clock"));
  const payloadStr = pkg.signing_payload_canonical || JSON.stringify(pkg.proof_bundle || {}, null, 2);
  const indHashes = Array.isArray(pkg.indicator_hashes) ? pkg.indicator_hashes : [];
  const copyBtn = el("button", { type: "button", class: "btn btn-primary", onclick: () => navigator.clipboard?.writeText(payloadStr).then(() => { copyBtn.lastChild.textContent = "已复制待签名载荷"; announce("已复制规范化待签名载荷"); }, () => { copyBtn.lastChild.textContent = "请手动选择复制"; }) }, svgIcon("copy", 14), el("span", { text: "复制待签名载荷" }));
  const dlBtn = el("button", { type: "button", class: "btn", onclick: () => {
    const url = URL.createObjectURL(new Blob([JSON.stringify({ package_sha256: pkg.package_sha256, package_id: pkg.package_id, signing_domain: pkg.signing_domain || "qdp.promotion_package.v1:", signing_payload_canonical: payloadStr, trust_anchors: anchors }, null, 2)], { type: "application/json" }));
    const a = el("a", { href: url, download: `${pkg.package_id || "promotion-package"}.json` });
    document.body.append(a); a.click(); a.remove(); URL.revokeObjectURL(url);
  } }, svgIcon("download", 14), el("span", { text: "导出离线签名 JSON" }));

  const body = el("div", { class: "view-root" },
    verifySlot,
    el("div", { class: "kv-grid" }, [["package_sha256", pkg.package_sha256], ["lifecycle_stage", pkg.lifecycle_stage], ["strategy_id", pkg.strategy_id], ["trial_verdict_sha256", pkg.trial_verdict_sha256], ["strategy_code_sha256", pkg.strategy_code_sha256], ["config_sha256", pkg.config_sha256]].map(([k, v]) => el("div", { class: "kv-item" }, el("span", { class: "kv-key", text: k }), el("span", { class: "kv-val mono", translate: "no", text: v || "—" })))),
    el("section", {}, el("h3", { class: "drawer-section-title", text: `依赖因果指标哈希清单 (${fmtInt(indHashes.length)})` }), indHashes.length ? el("ul", { class: "lineage-list" }, indHashes.map((h) => el("li", { class: "lineage-item" }, el("span", { class: "mono truncate", translate: "no", title: h, text: h })))) : el("p", { class: "cell-sub", text: "未绑定自定义 L1 指标哈希。" })),
    el("section", {}, el("h3", { class: "drawer-section-title", text: "离线 Ed25519 待签名规范载荷（零私钥驻留控制面）" }), el("pre", { class: "payload-pre", translate: "no", text: payloadStr })),
    el("div", { class: "action-row" }, copyBtn, dlBtn),
  );
  showModal(pkg.package_id || "PromotionPackage", [badge("ok", pkg.lifecycle_stage || "frozen", "shield"), badge("info", "零私钥离线验签", "lock")], body, triggerEl);
  if (pkg.proof_bundle) {
    apiPost("/ext/quant-lab/cleanroom/verify-proof", { proof_bundle: pkg.proof_bundle, gate_verifying_key_hex: anchors?.gate_verifying_key_hex, judge_verifying_key_hex: anchors?.judge_verifying_key_hex }).then((vr) => {
      verifySlot.replaceChildren(badge(vr.valid ? "ok" : "danger", vr.valid ? "ProofBundle 在线验签通过" : `验签失败：${vr.error}`, vr.valid ? "shield" : "danger"), vr.valid ? badge("info", `账本链长 ${fmtInt(vr.chain_len)} · 回执 ${fmtInt(vr.receipts_count)}`, "ok") : null);
    }).catch((err) => { verifySlot.replaceChildren(badge("danger", `在线校验异常：${err.message}`, "danger")); });
  }
}

export async function renderLabView(root, isCurrent = () => true, signal) {
  if (!isQuantEnabled()) {
    root.replaceChildren(
      el("div", { class: "page-head" }, el("div", { class: "page-title-block" }, el("h1", { class: "page-title", text: "Strategy Lab" }), el("p", { class: "page-subtitle", text: "当前运行在纯湖仓模式（未启用 quant-suite 扩展）。" }))),
      el("section", { class: "panel" }, stateBox("未启用 Strategy Lab", "启用 quant-suite 扩展后即可执行受控回测、LORD++ 裁决与 PromotionPackage 冻结导出。", "返回湖仓运维台", () => updateParams({ view: "lakehouse" }, { push: true }))),
    );
    return;
  }
  let catalog, famData, promoData;
  try {
    [catalog, famData, promoData] = await Promise.all([apiJson("/ext/quant-lab/catalog", { signal }), apiJson("/ext/quant-lab/ledger/families", { signal }), apiJson("/ext/quant-lab/promotions", { signal })]);
  } catch (err) {
    if (err?.name === "AbortError" || !isCurrent()) return;
    root.replaceChildren(el("h1", { class: "page-title", text: "Strategy Lab" }), errorBanner("无法加载 Strategy Lab 账本与试验数据", err.message, refreshCurrentView));
    return;
  }
  if (!isCurrent()) return;

  const tables = catalog.tables || [], indicators = catalog.indicators || [], families = famData.families || [];
  const lord = famData.lord || { w0: 0.025, alpha_target: 0.05, current_step: 0, current_wealth: 0.025, trajectory: [] };
  const packages = promoData.packages || [], trustAnchors = promoData.trust_anchors || {}, sessionId = getResearchSessionId();
  const activeFamily = getParam("family") || families[0]?.family_id || `nl-session-${sessionId}`;
  const activeFamObj = families.find((f) => f.family_id === activeFamily) || families[0], st0 = activeFamObj?.latest_stats;
  const wealthRatio = Math.max(0, Math.min(1, lord.current_wealth / Math.max(1e-6, lord.alpha_target)));
  const head = el("div", { class: "page-head" },
    el("div", { class: "page-title-block" }, el("h1", { class: "page-title", text: "Strategy Lab 洁净室试验台" }), el("p", { class: "page-subtitle", text: "强制消费 AccessGateway ReadReceiptV2 入账 qdp-bt，经 qdp-trial-judge 计算 N_eff、DSR、LORD++ α-财富与 BigRational 正交增量。" })),
    el("div", { class: "cache-telemetry tabular" }, el("span", { class: "telemetry-chip" }, "LORD++ 步数", el("strong", { text: fmtInt(lord.current_step) })), el("span", { class: "telemetry-chip" }, "当前 α 财富", el("strong", { text: num4.format(lord.current_wealth) })), el("span", { class: "telemetry-chip" }, "冻结晋级包", el("strong", { text: fmtInt(packages.length) }))),
  );
  const summaryBand = el("section", { class: "summary-band", "aria-label": "LORD++ 财富与统计审判概览" },
    el("div", { class: "summary-cell" }, el("span", { class: "summary-label", text: "LORD++ α-财富余额" }), el("span", { class: "summary-value tabular", text: num4.format(lord.current_wealth) }), el("div", { class: "wealth-track", role: "progressbar", "aria-valuenow": String(Math.round(wealthRatio * 100)), "aria-valuemin": "0", "aria-valuemax": "100", "aria-label": "LORD++ 财富占比" }, el("div", { class: "wealth-fill", style: { transform: `scaleX(${wealthRatio.toFixed(3)})` } })), el("div", { class: "summary-detail tabular", text: `W0=${num4.format(lord.w0)} · 目标 FDR α=${num4.format(lord.alpha_target)}` })),
    el("div", { class: "summary-cell" }, el("span", { class: "summary-label", text: "有效试验数 N_eff" }), el("span", { class: "summary-value tabular", text: st0 ? num2.format(st0.n_eff) : "—" }), el("div", { class: "summary-detail tabular", text: st0 ? `同族累计 ${fmtInt(st0.trials_in_family)} 次评估` : "等待首次受控回测" })),
    el("div", { class: "summary-cell" }, el("span", { class: "summary-label", text: "Deflated Sharpe (DSR)" }), el("span", { class: "summary-value tabular", text: st0 ? fmtPct(st0.dsr) : "—" }), el("div", { class: "summary-detail tabular", text: st0 ? `阈值 ${fmtPct(st0.dsr_threshold)} · SR ${num2.format(st0.sharpe)}` : "零未记账旁路" })),
    el("div", { class: "summary-cell" }, el("span", { class: "summary-label", text: "最新洁净室裁决" }), el("div", { style: { marginTop: "4px" } }, activeFamObj?.latest_verdict ? verdictBadge(activeFamObj.latest_verdict) : badge("neutral", "尚无裁决", "clock")), el("div", { class: "summary-detail mono truncate", translate: "no", text: activeFamObj?.latest_candidate || "—" })),
  );

  // Left: Launcher + Verdict & BigRational Orthogonal Card
  const defaultTbl = tables.find((t) => t.table_fqn.includes("market") || t.table_fqn.includes("bars"))?.table_fqn || tables[0]?.table_fqn || "";
  const tblSel = el("select", { class: "select-control", "aria-label": "行情数据源表" }, tables.map((t) => el("option", { value: t.table_fqn, text: t.table_fqn, selected: t.table_fqn === defaultTbl })));
  const symInput = el("input", { type: "text", class: "input-text mono", value: "BTC-PERP", "aria-label": "回测标的" });
  const candInput = el("input", { type: "text", class: "input-text mono", value: `cand-trend-${families.reduce((a, f) => a + (f.backtest_count || 0), 0) + 1}`, "aria-label": "候选策略 ID" });
  const presetSel = el("select", { class: "select-control", "aria-label": "信号驱动方式" }, [
    ["momentum_trend", "内置：动量趋势 (momentum_trend)"], ["funding_carry", "内置：资金费率套息 (funding_carry)"],
    ["mean_reversion", "内置：均值回归 (mean_reversion)"], ["buy_and_hold", "内置：基准多头 (buy_and_hold)"],
    ...indicators.map((i) => [`ind:${i.spec_hash}`, `指标：${i.indicator_id} v${i.version}`]),
  ].map(([v, t]) => el("option", { value: v, text: t, selected: getParam("ind_hash") && v === `ind:${getParam("ind_hash")}` })));
  const runBtBtn = el("button", { type: "button", class: "btn btn-primary" }, svgIcon("play", 14), el("span", { text: "执行受控回测与审判" }));
  const btFeedback = el("div", {}), verdictPanel = el("section", { class: "panel" });
  const metricCards = (rows) => el("div", { class: "ortho-grid tabular" }, rows.map(([k, v]) => el("div", { class: "ortho-metric" }, el("span", { class: "kv-key", text: k }), el("span", { class: "kv-val mono", text: v }))));

  function renderVerdictCard(run) {
    verdictPanel.replaceChildren();
    const fmtBasis = (b) => b?.basis_mode === "active_portfolio_incumbents" ? `现役组合 (${fmtInt(b.incumbent_package_shas?.length || 0)} 包)` : (b?.basis_mode || "bootstrap_empty_active_portfolio");
    if (!run) {
      const pb = packages[0]?.proof_bundle;
      if (!pb) { verdictPanel.append(el("div", { class: "panel-head" }, el("h2", { class: "panel-title", text: "审判明细与 BigRational 正交对比卡" })), stateBox("尚未执行交互式回测", "点击上方“执行受控回测与审判”后，将实时展示 Unit NAV 曲线、N_eff / DSR / LORD++ 与精确有理数正交对比。")); return; }
      const orth = pb.orthogonal_summary, basisText = fmtBasis(packages[0]?.orthogonal_basis);
      verdictPanel.append(
        el("div", { class: "panel-head" }, el("div", { class: "panel-title-group" }, el("h2", { class: "panel-title", text: `最新冻结裁决：${pb.candidate_id}` }), el("p", { class: "panel-desc mono", translate: "no", text: `族 ${pb.family_id} · 试验 ${pb.candidate_trial_id}` })), verdictBadge(pb.verdict)),
        metricCards([["N_eff / 族内试验", `${num2.format(pb.stats_summary.n_eff)} / ${fmtInt(pb.stats_summary.trials_in_family)}`], ["DSR / 样本 Sharpe", `${fmtPct(pb.stats_summary.dsr)} / ${num2.format(pb.stats_summary.sharpe)}`], ["LORD++ α_t / 余额", `${num4.format(pb.lord_summary.alpha_t)} / ${num4.format(pb.lord_summary.wealth_after)}`], ["BigRational 正交增量", orth ? `ΔSR ${num2.format(orth.orthogonal_sharpe_delta)} · 残差 ${fmtPct(orth.residual_energy_ratio)}` : basisText], ["危机期最大相关系数", orth ? num4.format(orth.max_crisis_corr) : "—"], ["正交基准依据", orth ? (orth.exact_orthogonality_verified ? (orth.redundant ? "已验算 · 判定冗余" : "已验算 · 具备正交增量") : "未通过") : basisText]]),
      );
      return;
    }
    const freezeBtn = el("button", {
      type: "button", class: "btn btn-primary", disabled: run.verdict !== "SURVIVOR",
      text: run.verdict === "SURVIVOR" ? "组装并冻结 PromotionPackage" : "仅 SURVIVOR 允许冻结晋级包",
      onclick: async (ev) => {
        freezeBtn.disabled = true; freezeBtn.textContent = "冻结验签中…";
        try {
          const indHashes = Array.isArray(run.indicator_hashes) ? run.indicator_hashes : (run.indicator_spec_hash ? [run.indicator_spec_hash] : []);
          const pkg = await apiPost("/ext/quant-lab/promotions/freeze", { strategy_id: run.strategy_id || run.backtest.candidate_id, indicator_spec_hashes: indHashes, strategy_code_sha256: run.strategy_code_sha256, config_sha256: run.config_sha256, proof_bundle: run.proof_bundle });
          completedRunsBySession.delete(sessionId); openPromotionModal(pkg, run.trust_anchors, ev.currentTarget); await refreshCurrentView();
        } catch (err) { btFeedback.replaceChildren(errorBanner("冻结晋级包失败", err.message)); freezeBtn.disabled = false; freezeBtn.textContent = "组装并冻结 PromotionPackage"; }
      },
    });
    const orth = run.orthogonal, basisLbl = fmtBasis(run.orthogonal_basis);
    verdictPanel.append(
      el("div", { class: "panel-head" }, el("div", { class: "panel-title-group" }, el("h2", { class: "panel-title", text: `实时回测裁决：${run.backtest.candidate_id}` }), el("p", { class: "panel-desc mono", translate: "no", text: `Unit NAV ${num4.format(run.backtest.final_unit_nav)} · MaxDD ${fmtPct(run.backtest.max_drawdown)} · 费用 ${num2.format(run.backtest.total_fees_paid)}` })), verdictBadge(run.verdict)),
      renderNavSpark(run.backtest.unit_nav_series),
      metricCards([["N_eff / 族内试验", `${num2.format(run.stats.n_eff)} / ${fmtInt(run.stats.trials_in_family)}`], ["DSR / 样本 Sharpe", `${fmtPct(run.stats.dsr)} / ${num2.format(run.stats.sharpe)}`], ["LORD++ Step / 余额", `#${fmtInt(run.lord.step)} · ${num4.format(run.lord.wealth_after)}`], ["BigRational 正交 ΔSR", orth ? `${num2.format(orth.orthogonal_sharpe_delta)} (${orth.redundant ? "冗余" : "正交"})` : basisLbl]]),
      el("div", { class: "pagination-bar" }, el("span", { class: "mono cell-sub truncate", translate: "no", text: `verdict_sha256: ${run.verdict_entry_sha256}` }), freezeBtn),
    );
  }

  runBtBtn.addEventListener("click", async () => {
    runBtBtn.disabled = true; runBtBtn.lastChild.textContent = "回测记账中…"; btFeedback.replaceChildren();
    try {
      const sv = presetSel.value, isInd = sv.startsWith("ind:");
      const usedIndHash = isInd ? sv.slice(4) : null;
      const indObj = usedIndHash ? indicators.find((x) => x.spec_hash === usedIndHash) : null;
      const reqSessionId = usedIndHash ? (indObj?.nl_session_id || undefined) : sessionId;
      const res = await apiPost("/ext/quant-lab/backtests/run", { nl_session_id: reqSessionId, candidate_id: candInput.value.trim() || "cand-web", table_fqn: tblSel.value, symbol: symInput.value.trim() || "BTC-PERP", strategy_preset: isInd ? "indicator_signal" : sv, indicator_spec_hash: usedIndHash || undefined });
      const completed = { ...res, indicator_spec_hash: res.indicator_spec_hash || usedIndHash };
      completedRunsBySession.set(sessionId, completed);
      renderVerdictCard(completed); announce(`受控回测完成，裁决：${res.verdict}`); await refreshCurrentView();
    } catch (err) { btFeedback.replaceChildren(errorBanner("受控回测或洁净室审判失败", err.message)); }
    finally { runBtBtn.disabled = false; runBtBtn.lastChild.textContent = "执行受控回测与审判"; }
  });

  const launcherPanel = el("section", { class: "panel" },
    el("div", { class: "panel-head" },
      el("div", { class: "panel-title-group" }, el("h2", { class: "panel-title", text: "受控回测启动台（强制 ReadReceiptV2）" }), el("p", { class: "panel-desc mono", translate: "no", text: `绑定会话族 nl-session-${sessionId.slice(0, 8)}… · 服务端自动解析现役正交基` })),
      el("button", { type: "button", class: "btn btn-link", text: "新建研究会话", onclick: () => newResearchSession() }),
    ),
    el("div", { class: "form-stack" },
      el("div", { class: "form-row" }, el("div", { class: "field-group" }, el("label", { class: "field-label", text: "受控行情表" }), tblSel), el("div", { class: "field-group" }, el("label", { class: "field-label", text: "回测标的" }), symInput)),
      el("div", { class: "form-row" }, el("div", { class: "field-group" }, el("label", { class: "field-label", text: "候选策略 ID" }), candInput), el("div", { class: "field-group" }, el("label", { class: "field-label", text: "信号来源" }), presetSel)),
      el("div", { class: "action-row" }, runBtBtn), btFeedback,
    ),
  );

  const famSel = el("select", { class: "select-control", "aria-label": "选择试验族", onchange: (e) => updateParams({ family: e.target.value || null }) }, families.map((f) => el("option", { value: f.family_id, text: `${f.family_id} (${fmtInt(f.backtest_count)} 次)`, selected: f.family_id === activeFamily })));
  const ledgerBody = el("div", {}), ledgerPanel = el("section", { class: "panel" }, el("div", { class: "panel-head" }, el("div", { class: "panel-title-group" }, el("h2", { class: "panel-title", text: "试验族不可变哈希链账本" }), el("p", { class: "panel-desc", text: "按序展示 read_receipt → bt_attempt → bt_result → verdict 防篡改链。" })), families.length ? famSel : null), ledgerBody);
  const promoPanel = el("section", { class: "panel" },
    el("div", { class: "panel-head" }, el("div", { class: "panel-title-group" }, el("h2", { class: "panel-title", text: "冻结策略晋级包 (PromotionPackage)" }), el("p", { class: "panel-desc", text: "规范化 package_sha256、指标哈希清单、ProofBundle 校验与离线待签名载荷导出。" }))),
    packages.length ? el("div", { class: "table-wrap" }, el("table", { class: "data-table" },
      el("thead", {}, el("tr", {}, ["包 ID / 策略", "阶段", "package_sha256", "操作"].map((h, i) => el("th", { class: i === 3 ? "num-col" : "", text: h })))),
      el("tbody", {}, packages.map((pkg) => el("tr", {},
        el("td", {}, el("div", { class: "cell-fqn-main mono", translate: "no", text: pkg.package_id }), el("div", { class: "cell-sub mono", translate: "no", text: `${pkg.strategy_id} · ${fmtTsUs(pkg.created_at_us)}` })),
        el("td", {}, badge("ok", pkg.lifecycle_stage, "shield")),
        el("td", { class: "mono cell-sub", translate: "no", title: pkg.package_sha256, text: `${pkg.package_sha256.slice(0, 14)}…` }),
        el("td", { class: "num-col" }, el("button", { type: "button", class: "btn btn-link", text: "验签与导出", onclick: (ev) => openPromotionModal(pkg, trustAnchors, ev.currentTarget) })),
      ))),
    )) : stateBox("尚无冻结晋级包", "通过 SURVIVOR 裁决的候选策略可在此组装冻结为 PromotionPackage 并导出离线 Ed25519 待签名载荷。"),
  );
  renderVerdictCard(completedRunsBySession.get(sessionId));
  root.replaceChildren(head, summaryBand, el("div", { class: "lab-grid" }, el("div", { class: "ide-col" }, launcherPanel, verdictPanel), el("div", { class: "ide-col" }, ledgerPanel, promoPanel)));
  if (!families.length) { ledgerBody.replaceChildren(stateBox("尚无试验族账本记录", "运行受控回测后，MeteredTrialLedger 哈希链条目将实时呈现于此。")); return; }
  try {
    const entries = (await apiJson(`/ext/quant-lab/ledger/families/${encodeURIComponent(activeFamily)}`, { signal })).entries || [];
    if (!isCurrent()) return;
    const visible = [...entries.filter((e) => e.kind !== "read_receipt").slice(-8), ...entries.filter((e) => e.kind === "read_receipt").slice(-4)].sort((a, b) => b.seq - a.seq);
    ledgerBody.replaceChildren(visible.length ? el("div", { class: "table-wrap" }, el("table", { class: "data-table" },
      el("thead", {}, el("tr", {}, ["#", "事件类型", "候选", "裁决 / 哈希"].map((h) => el("th", { text: h })))),
      el("tbody", {}, visible.map((e) => el("tr", {}, el("td", { class: "mono tabular", text: String(e.seq) }), el("td", { class: "mono", translate: "no", text: e.phase ? `${e.kind}/${e.phase}` : e.kind }), el("td", { class: "mono cell-sub", translate: "no", text: e.candidate_id || "—" }), el("td", {}, e.verdict ? verdictBadge(e.verdict) : null, el("div", { class: "cell-sub mono", translate: "no", title: e.entry_sha256, text: `${e.entry_sha256.slice(0, 12)}…` }))))),
    )) : stateBox("该试验族尚无账本条目", "启动一次受控回测后将自动写入哈希链条目。"));
  } catch (err) { if (err?.name !== "AbortError" && isCurrent()) ledgerBody.replaceChildren(el("div", { class: "form-stack" }, errorBanner("无法读取试验族账本链", err.message))); }
}
