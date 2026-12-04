import {
  apiJson, badge, el, errorBanner, fmtDurationMs, fmtInt, fmtPct,
  fmtTsUs, getParam, refreshCurrentView, stateBox, svgIcon, updateParams,
} from "/assets/app.js";

const PAGE_SIZE = 50;
const partBadge = (s) => s === "SUCCEEDED" ? badge("ok", "SUCCEEDED", "ok")
  : s === "RUNNING" ? badge("info", "RUNNING", "info")
  : s === "RETRY_WAIT" ? badge("warn", "RETRY_WAIT", "warn")
  : s === "DEAD_LETTER" ? badge("danger", "DEAD_LETTER", "danger")
  : badge("neutral", s || "PENDING", "clock");

const summarizeCp = (cp) => {
  const entries = cp && typeof cp === "object" ? Object.entries(cp) : [];
  return entries.length ? entries.slice(0, 3).map(([k, v]) => `${k}=${typeof v === "object" ? JSON.stringify(v) : String(v)}`).join(" ") : "—";
};

function topoSortNodes(list) {
  const byId = new Map(list.map((n) => [n.node_id, n]));
  const depth = new Map();
  const calc = (id, seen = new Set()) => {
    if (depth.has(id)) return depth.get(id);
    if (seen.has(id)) return 0;
    seen.add(id);
    const ups = byId.get(id)?.upstreams || [];
    const d = ups.length ? 1 + Math.max(...ups.map((u) => calc(u, seen))) : 0;
    depth.set(id, d);
    return d;
  };
  return [...list].sort((a, b) => calc(a.node_id) - calc(b.node_id) || a.node_id.localeCompare(b.node_id));
}

export async function renderPipelinesView(root, isCurrent = () => true, signal) {
  const [reqDag, reqRun, nodeF, statusF, pq] = ["dag", "run", "node", "status", "pq"].map((k) => getParam(k));
  const page = Math.max(0, Number.parseInt(getParam("page", "0"), 10) || 0);
  const ovQs = new URLSearchParams();
  if (reqDag) ovQs.set("dag_id", reqDag);
  if (reqRun) ovQs.set("run_id", reqRun);

  let overview;
  try {
    overview = await apiJson(`/ext/web-ops/pipelines/overview${ovQs.toString() ? `?${ovQs}` : ""}`, { signal });
  } catch (err) {
    if (err?.name === "AbortError" || !isCurrent()) return;
    root.replaceChildren(el("h1", { class: "page-title", text: "Pipelines 调度与表维护" }), errorBanner("无法读取调度管线总览", err.message, refreshCurrentView));
    return;
  }
  if (!isCurrent()) return;

  const selDag = overview.selected?.dag_id || "";
  const selRun = overview.selected?.run_id || "";
  const activeDag = (overview.dags || []).find((d) => d.dag_id === selDag);
  const dagSel = el("select", { class: "select-control", "aria-label": "选择 DAG", onchange: (e) => updateParams({ dag: e.target.value || null, run: null, node: null, page: null }) }, (overview.dags || []).map((d) => el("option", { value: d.dag_id, text: d.dag_id, selected: d.dag_id === selDag })));
  const runSel = el("select", { class: "select-control", "aria-label": "选择运行批次", onchange: (e) => updateParams({ run: e.target.value || null, page: null }) }, (activeDag?.runs || []).map((r) => el("option", { value: r.run_id, text: `${r.run_id} (${fmtInt(r.counts.total)})`, selected: r.run_id === selRun })));

  const nodes = [el("div", { class: "page-head" },
    el("div", { class: "page-title-block" },
      el("h1", { class: "page-title", text: "Pipelines 调度与表维护" }),
      el("p", { class: "page-subtitle", text: "金融日历感知 DAG 拓扑、分区级栅栏租约（lease_epoch）状态矩阵与表维护互斥租约。" }),
    ),
    overview.dags?.length ? el("div", { class: "filter-bar" }, dagSel, activeDag?.runs?.length ? runSel : null) : null,
  )];

  const counts = overview.status_counts || { total: 0, pending: 0, running: 0, retry_wait: 0, succeeded: 0, dead_letter: 0 };
  if (counts.dead_letter > 0) {
    nodes.push(el("div", { class: "alert-banner", role: "alert" },
      el("div", { class: "alert-banner-content" }, svgIcon("danger", 16), el("div", {},
        el("strong", { text: `当前批次存在 ${fmtInt(counts.dead_letter)} 个 DEAD_LETTER 分区` }),
        el("div", { class: "cell-sub", text: `同时有 ${fmtInt(counts.retry_wait)} 个分区等待退避重试，下游依赖分区将保持阻塞直至修复。` }),
      )),
      el("button", { type: "button", class: "btn", text: statusF === "DEAD_LETTER" ? "显示全部分区" : "定位 DEAD_LETTER", onclick: () => updateParams({ status: statusF === "DEAD_LETTER" ? null : "DEAD_LETTER", page: null }) }),
    ));
  }

  const dagPanel = el("section", { class: "panel" }, el("div", { class: "panel-head" },
    el("div", { class: "panel-title-group" },
      el("h2", { class: "panel-title", text: selDag ? `DAG 拓扑：${selDag}` : "DAG 资产节点拓扑" }),
      el("p", { class: "panel-desc tabular", text: selRun ? `运行批次 ${selRun}，共 ${fmtInt(counts.total)} 个分区` : "尚未注册调度批次" }),
    ),
    selRun ? el("span", { class: "telemetry-chip tabular" }, "完成率", el("strong", { text: counts.total ? fmtPct(counts.succeeded / counts.total) : "0%" })) : null,
  ));
  if (!overview.nodes?.length) {
    dagPanel.append(stateBox(overview.scheduler_ready ? "暂无已规划的 DAG 运行批次" : "调度存储表尚未初始化", "通过 qdp-scheduler 注册金融日历 DAG 并调用 register_run 后，节点拓扑、上下游依赖阻塞与分区进度将实时呈现。", "刷新调度状态", refreshCurrentView));
  } else {
    const segs = [["succeeded", counts.succeeded, "SUCCEEDED"], ["running", counts.running, "RUNNING"], ["retry", counts.retry_wait, "RETRY_WAIT"], ["dead", counts.dead_letter, "DEAD_LETTER"], ["pending", counts.pending, "PENDING"]];
    dagPanel.append(el("div", { class: "dist-section" },
      el("div", { class: "dist-bar", role: "img", "aria-label": `分区状态分布：成功 ${counts.succeeded}，运行中 ${counts.running}，重试等待 ${counts.retry_wait}，死信 ${counts.dead_letter}，待运行 ${counts.pending}` },
        segs.filter(([, n]) => n > 0).map(([c, n]) => el("div", { class: `dist-seg-${c}`, style: { flex: `${n} 1 0%` } })),
      ),
      el("div", { class: "dist-legend tabular" }, segs.map(([c, n, lbl]) => el("span", { class: "dist-legend-item" }, el("span", { class: `legend-swatch dist-seg-${c}`, "aria-hidden": "true" }), el("span", { translate: "no", text: lbl }), el("strong", { text: `${fmtInt(n)} (${fmtPct(counts.total ? n / counts.total : 0)})` })))),
    ));
    dagPanel.append(el("div", { class: "dag-flow" }, topoSortNodes(overview.nodes).map((n) => {
      const nc = n.counts;
      const health = nc.dead_letter > 0 ? badge("danger", "死信阻塞", "danger") : nc.retry_wait > 0 ? badge("warn", "重试中", "warn") : nc.running > 0 ? badge("info", "运行中", "info") : (nc.total > 0 && nc.succeeded === nc.total) ? badge("ok", "全部完成", "ok") : badge("neutral", "待调度", "clock");
      return el("div", { class: "dag-node-col" },
        el("div", { class: "dag-node-head" }, el("span", { class: "dag-node-title", translate: "no", text: n.node_id }), health),
        el("div", { class: "dag-node-deps" },
          el("span", { class: "badge badge-neutral mono", translate: "no", text: n.calendar_id }),
          n.table_fqn ? el("a", { href: `?view=lakehouse&table=${encodeURIComponent(n.table_fqn)}`, class: "mono truncate", title: n.table_fqn, translate: "no", text: n.table_fqn, onclick: (ev) => { if (ev.metaKey || ev.ctrlKey || ev.shiftKey || ev.altKey || ev.button !== 0) return; ev.preventDefault(); updateParams({ view: "lakehouse", table: n.table_fqn }, { push: true, reload: true }); } }) : null,
        ),
        el("div", { class: "cell-sub", text: n.upstreams?.length ? `上游依赖：${n.upstreams.join("、")}` : "根节点（无上游依赖）" }),
        el("div", { class: "dag-node-metrics tabular" },
          [["完成", `${fmtInt(nc.succeeded)}/${fmtInt(nc.total)}`], ["运行 / 重试", `${fmtInt(nc.running)} / ${fmtInt(nc.retry_wait)}`], ["阻塞 / 死信", `${fmtInt(n.blocked_partitions)} / ${fmtInt(nc.dead_letter)}`]].map(([k, v]) => el("div", { class: "dag-metric-item" }, el("span", { class: "cell-sub", text: k }), el("span", { class: "dag-metric-val", text: v }))),
        ),
        el("button", { type: "button", class: "btn btn-link", text: nodeF === n.node_id ? "取消节点筛选" : "筛选该节点分区", onclick: () => updateParams({ node: nodeF === n.node_id ? null : n.node_id, page: null }) }),
      );
    })));
  }
  nodes.push(dagPanel);

  if (selDag && selRun) {
    const pQs = new URLSearchParams({ dag_id: selDag, run_id: selRun, limit: String(PAGE_SIZE), offset: String(page * PAGE_SIZE) });
    if (nodeF) pQs.set("node_id", nodeF);
    if (statusF) pQs.set("status", statusF);
    if (pq) pQs.set("q", pq);

    const partPanel = el("section", { class: "panel" }, el("div", { class: "panel-head" },
      el("div", { class: "panel-title-group" }, el("h2", { class: "panel-title", text: "分区级租约矩阵" }), el("p", { class: "panel-desc", text: "异常分区（DEAD_LETTER / RETRY_WAIT / RUNNING）自动置顶，实时呈现 lease_epoch 与租期剩余。" })),
      el("div", { class: "filter-bar" },
        el("select", { class: "select-control", "aria-label": "按节点筛选分区", onchange: (e) => updateParams({ node: e.target.value || null, page: null }) }, [["", "全部节点"], ...(overview.nodes || []).map((n) => [n.node_id, n.node_id])].map(([v, t]) => el("option", { value: v, text: t, selected: nodeF === v }))),
        el("select", { class: "select-control", "aria-label": "按分区状态筛选", onchange: (e) => updateParams({ status: e.target.value || null, page: null }) }, [["", "全部状态"], ...["DEAD_LETTER", "RETRY_WAIT", "RUNNING", "PENDING", "SUCCEEDED"].map((s) => [s, s])].map(([v, t]) => el("option", { value: v, text: t, selected: statusF === v }))),
        el("input", { type: "search", class: "input-text", value: pq, placeholder: "搜索分区键或租约持有者…", "aria-label": "搜索分区", autocomplete: "off", spellcheck: "false", onkeydown: (e) => { if (e.key === "Enter") updateParams({ pq: e.target.value.trim() || null, page: null }); }, onchange: (e) => updateParams({ pq: e.target.value.trim() || null, page: null }) }),
      ),
    ));
    try {
      const pData = await apiJson(`/ext/web-ops/pipelines/partitions?${pQs}`, { signal });
      if (!isCurrent()) return;
      if (!pData.partitions.length) partPanel.append(stateBox("当前筛选下无匹配分区", "尝试清除节点、状态或关键词筛选条件以查看该批次全部分区记录。", nodeF || statusF || pq ? "重置分区筛选" : null, nodeF || statusF || pq ? () => updateParams({ node: null, status: null, pq: null, page: null }) : null));
      else {
        const tbody = el("tbody", {}, pData.partitions.map((p) => el("tr", { class: p.status === "DEAD_LETTER" ? "row-alert" : p.status === "RETRY_WAIT" ? "row-warn" : "" },
          el("td", {}, el("div", { class: "cell-fqn-main mono", translate: "no", text: p.partition_key }), el("div", { class: "cell-sub mono", translate: "no", text: p.node_id })),
          el("td", {}, partBadge(p.status)),
          el("td", { class: "mono", translate: "no", text: p.lease_owner || "—" }),
          el("td", { class: "num-col mono", text: fmtInt(p.lease_epoch) }),
          el("td", { class: "num-col", text: `${fmtInt(p.attempt)} / ${fmtInt(p.max_attempts)}` }),
          el("td", {}, p.last_error ? el("div", { class: "cell-error", text: p.last_error }) : p.checkpoint_error ? el("div", { class: "cell-error", text: "检查点不可解析" }) : el("div", { class: "cell-sub mono", text: p.rows_written ? `写入 ${fmtInt(p.rows_written)} 行` : summarizeCp(p.checkpoint) })),
          el("td", { class: "num-col" }, p.status === "RUNNING" ? (p.lease_expired ? badge("danger", "租约已过期", "danger") : el("div", { text: fmtDurationMs(p.lease_remaining_ms) })) : el("div", { text: "—" }), el("div", { class: "cell-sub mono", text: fmtTsUs(p.heartbeat_at_us || p.updated_at_us) })),
        )));
        partPanel.append(el("div", { class: "table-wrap" }, el("table", { class: "data-table" },
          el("thead", {}, el("tr", {}, ["分区键 / 节点", "状态", "lease_owner", "lease_epoch", "尝试", "检查点 / 异常诊断", "租约剩余 / 心跳"].map((h, i) => el("th", { class: i === 3 || i === 4 || i === 6 ? "num-col" : "", text: h })))),
          tbody,
        )));
        const end = pData.offset + pData.partitions.length;
        partPanel.append(el("div", { class: "pagination-bar tabular" },
          el("span", { text: `显示第 ${fmtInt(pData.offset + 1)}–${fmtInt(end)} 条，共 ${fmtInt(pData.total)} 条分区记录` }),
          el("div", { class: "filter-bar" },
            el("button", { type: "button", class: "btn", text: "上一页", disabled: page <= 0, onclick: () => updateParams({ page: page - 1 }) }),
            el("button", { type: "button", class: "btn", text: "下一页", disabled: end >= pData.total, onclick: () => updateParams({ page: page + 1 }) }),
          ),
        ));
      }
    } catch (err) {
      if (err?.name === "AbortError" || !isCurrent()) return;
      partPanel.append(errorBanner("无法读取分区租约矩阵", err.message, refreshCurrentView));
    }
    nodes.push(partPanel);
  }

  const leases = overview.maintenance_leases || [];
  const maintPanel = el("section", { class: "panel" }, el("div", { class: "panel-head" },
    el("div", { class: "panel-title-group" }, el("h2", { class: "panel-title", text: "自动表维护互斥租约记录" }), el("p", { class: "panel-desc", text: "展示 AutoMaintenanceTrigger 持有的单表互斥压实 / 快照清理租约与心跳代际。" })),
    el("span", { class: "telemetry-chip tabular" }, "活跃租约", el("strong", { text: fmtInt(leases.filter((l) => l.active).length) })),
  ));
  if (!leases.length) {
    maintPanel.append(stateBox(
      overview.scheduler_ready ? "暂无表维护互斥租约记录" : "调度存储未初始化",
      overview.scheduler_ready ? "当表满足小文件比例、Manifest 数或快照保留阈值并触发自动维护时，租约与心跳会记录在此。" : "尚未初始化 qdp-scheduler 调度存储表，请先完成调度存储初始化。",
    ));
  } else {
    maintPanel.append(el("div", { class: "table-wrap" }, el("table", { class: "data-table" },
      el("thead", {}, el("tr", {}, ["目标湖表", "租约持有者", "epoch", "状态", "剩余租期", "最近心跳"].map((h, i) => el("th", { class: i === 2 || i >= 4 ? "num-col" : "", text: h })))),
      el("tbody", {}, leases.map((l) => el("tr", {},
        el("td", { class: "cell-fqn" }, el("span", { class: "cell-fqn-main truncate", title: l.table_fqn, translate: "no", text: l.table_fqn })),
        el("td", { class: "mono", translate: "no", text: l.lease_owner }),
        el("td", { class: "num-col mono", text: fmtInt(l.lease_epoch) }),
        el("td", {}, l.active ? badge("info", "维护持有中", "info") : badge("ok", "已释放 / 结束", "ok")),
        el("td", { class: "num-col", text: l.active ? fmtDurationMs(l.remaining_ms) : "—" }),
        el("td", { class: "num-col mono", text: fmtTsUs(l.heartbeat_at_us) }),
      ))),
    )));
  }
  nodes.push(maintPanel);
  if (isCurrent()) root.replaceChildren(...nodes);
}
