import {
  apiJson, badge, el, errorBanner, fmtBytes, fmtDurationMs, fmtInt, fmtPct,
  fmtTsMs, fmtTsUs, getParam, isDrawerCurrent, refreshCurrentView, resetDrawerSignal,
  showDrawer, stateBox, svgIcon, updateParams,
} from "/assets/app.js";

const streamBadge = (st) => st === "HEALTHY" ? badge("ok", "Healthy", "ok")
  : (st === "BACKFILLING" || st === "CATCHING_UP") ? badge("warn", "CatchingUp", "clock")
  : (st === "DATA_DEGRADED" || st === "ERROR") ? badge("danger", st === "DATA_DEGRADED" ? "DataDegraded" : "Error", "danger")
  : badge("neutral", st || "INIT", "info");

const accessBadge = (c) => c === "open" ? badge("ok", "open", "ok") : c === "metered" ? badge("info", "metered", "info") : badge("warn", c || "protected", "lock");

function sortTables(rows, key) {
  const list = [...rows];
  if (key === "small_ratio") list.sort((a, b) => b.small_file_ratio - a.small_file_ratio || b.small_file_count - a.small_file_count);
  else if (key === "cas_conflict") list.sort((a, b) => b.cas_conflict_rate - a.cas_conflict_rate || b.cas_conflicts - a.cas_conflicts);
  else if (key === "snapshots") list.sort((a, b) => b.snapshot_count - a.snapshot_count);
  else if (key === "wal") list.sort((a, b) => b.wal_active_bytes - a.wal_active_bytes || b.wal_active_segments - a.wal_active_segments);
  return list;
}

async function fetchStreams(streamFilter, signal) {
  if (!streamFilter) {
    const res = await apiJson("/api/v1/streams?limit=1000", { signal });
    return { ...res, matched_total: res.summary?.total_streams ?? (res.watermarks?.length || 0) };
  }
  if (streamFilter === "degraded") {
    const [sumRes, deg, err] = await Promise.all([
      apiJson("/api/v1/streams?limit=1", { signal }),
      apiJson("/api/v1/streams?limit=1000&state=DATA_DEGRADED", { signal }),
      apiJson("/api/v1/streams?limit=1000&state=ERROR", { signal }),
    ]);
    return {
      ...sumRes,
      watermarks: [...(deg.watermarks || []), ...(err.watermarks || [])],
      matched_total: (deg.summary?.total_streams || 0) + (err.summary?.total_streams || 0),
    };
  }
  const [sumRes, filtered] = await Promise.all([
    apiJson("/api/v1/streams?limit=1", { signal }),
    apiJson(`/api/v1/streams?limit=1000&state=${encodeURIComponent(streamFilter)}`, { signal }),
  ]);
  return { ...sumRes, watermarks: filtered.watermarks || [], matched_total: filtered.summary?.total_streams || 0 };
}

export async function renderLakehouseView(root, isCurrent = () => true, signal) {
  const [ns, access, q, streamFilter, sortKey] = ["ns", "access", "q", "stream_state", "sort"].map((k) => getParam(k));
  const tblQs = new URLSearchParams();
  if (ns) tblQs.set("namespace", ns);
  if (access) tblQs.set("access_class", access);
  if (q) tblQs.set("q", q);

  const [streamsRes, tablesRes, commitsRes] = await Promise.allSettled([
    fetchStreams(streamFilter, signal),
    apiJson(`/ext/web-ops/lakehouse/tables${tblQs.toString() ? `?${tblQs}` : ""}`, { signal }),
    apiJson("/api/v1/maintenance/commits?limit=200", { signal }),
  ]);
  if (!isCurrent()) return;

  const cache = tablesRes.status === "fulfilled" ? tablesRes.value.query_cache : null;
  const nodes = [el("div", { class: "page-head" },
    el("div", { class: "page-title-block" },
      el("h1", { class: "page-title", text: "Lakehouse Operations" }),
      el("p", { class: "page-subtitle", text: "实时流摄取水位线、对象存储 1 分钟 WAL 积压、Iceberg 表压实滞后与 CAS 提交健康。" }),
    ),
    cache ? el("div", { class: "cache-telemetry" },
      el("span", { class: "telemetry-chip tabular" }, "L1 缓存命中", el("strong", { text: cache.l1_hit_ratio === null ? `${fmtInt(cache.l1_hits)} 次` : `${fmtPct(cache.l1_hit_ratio)} (${fmtInt(cache.l1_hits)})` })),
      el("span", { class: "telemetry-chip tabular" }, "剪枝 Manifest / 文件", el("strong", { text: `${fmtInt(cache.manifests_pruned)} / ${fmtInt(cache.data_files_pruned)}` })),
      el("span", { class: "telemetry-chip tabular" }, "对象存储读量", el("strong", { text: fmtBytes(cache.object_store_bytes_read) })),
    ) : null,
  )];

  if (streamsRes.status === "rejected" && tablesRes.status === "rejected") {
    nodes.push(errorBanner("湖仓控制面遥测加载失败", `${streamsRes.reason.message}；${tablesRes.reason.message}`, refreshCurrentView));
    root.replaceChildren(...nodes);
    return;
  }

  const streamsData = streamsRes.status === "fulfilled" ? streamsRes.value : null;
  const tablesData = tablesRes.status === "fulfilled" ? tablesRes.value : null;
  const commitsData = commitsRes.status === "fulfilled" ? commitsRes.value : null;
  const sSum = streamsData?.summary || null;
  const tSum = tablesData?.summary || null;
  const cSum = commitsData?.summary || null;
  const degradedCount = sSum ? (sSum.state_counts?.DATA_DEGRADED || 0) + (sSum.state_counts?.ERROR || 0) : 0;
  const casRate = cSum && cSum.total_cas_attempts > 0 ? cSum.cas_conflicts / cSum.total_cas_attempts : 0;

  nodes.push(el("section", { class: "summary-band", "aria-label": "湖仓核心健康指标" },
    el("div", { class: "summary-cell" }, el("span", { class: "summary-label", text: "实时流健康" }), el("span", { class: "summary-value tabular", text: sSum ? `${fmtInt(sSum.state_counts?.HEALTHY || 0)} / ${fmtInt(sSum.total_streams)}` : "—" }), el("div", { class: "summary-detail tabular" }, sSum ? [degradedCount > 0 ? badge("danger", `${fmtInt(degradedCount)} 条降级`, "danger") : badge("ok", "零降级流", "ok"), el("span", { text: `缺口 ${fmtInt(sSum.open_gap_count)}` })] : badge("danger", "流遥测不可用", "danger"))),
    el("div", { class: "summary-cell" }, el("span", { class: "summary-label", text: "WAL 未压实积压" }), el("span", { class: "summary-value tabular", text: sSum ? fmtBytes(sSum.total_active_wal_bytes) : "—" }), el("div", { class: "summary-detail tabular" }, sSum ? el("span", { text: `活跃段 ${fmtInt(sSum.total_active_wal_segments)} 个` }) : badge("danger", "WAL 遥测不可用", "danger"))),
    el("div", { class: "summary-cell" }, el("span", { class: "summary-label", text: "可见湖表与压实" }), el("span", { class: "summary-value tabular", text: tSum ? `${fmtInt(tSum.visible_tables)} 表` : "—" }), el("div", { class: "summary-detail tabular" }, tSum ? [tSum.inspection_errors > 0 ? badge("danger", `${fmtInt(tSum.inspection_errors)} 表元数据异常`, "danger") : tSum.tables_needing_compaction > 0 ? badge("warn", `${fmtInt(tSum.tables_needing_compaction)} 表待压实`, "warn") : badge("ok", "文件健康", "ok"), el("span", { text: `快照 ${fmtInt(tSum.total_snapshots)}` })] : badge("danger", "目录遥测不可用", "danger"))),
    el("div", { class: "summary-cell" }, el("span", { class: "summary-label", text: "提交与 CAS 冲突" }), el("span", { class: "summary-value tabular", text: cSum ? fmtPct(casRate) : "—" }), el("div", { class: "summary-detail tabular" }, cSum ? el("span", { text: `提交 ${fmtInt(cSum.total_commits)} 次，冲突 ${fmtInt(cSum.cas_conflicts)} 次` }) : badge("danger", "提交遥测不可用", "danger"))),
  ));
  if (commitsRes.status === "rejected") nodes.push(errorBanner("提交与 CAS 遥测接口异常", commitsRes.reason.message, refreshCurrentView));

  const degradedRows = (streamsData?.watermarks || []).filter((w) => w.health_state === "DATA_DEGRADED" || w.health_state === "ERROR");
  if (degradedCount > 0) {
    const f = degradedRows[0];
    nodes.push(el("div", { class: "alert-banner", role: "alert" },
      el("div", { class: "alert-banner-content" }, svgIcon("danger", 16), el("div", {},
        el("strong", { text: `检测到 ${fmtInt(degradedCount)} 条流处于降级或错误状态` }),
        el("div", { class: "cell-sub mono", text: f ? `${f.venue}:${f.symbol} (${f.interval_code}) 缺口 ${fmtInt(f.open_gap_count)}${f.last_error_redacted ? `：${f.last_error_redacted}` : ""}` : "点击右侧筛选按钮查看全部异常流详情。" }),
      )),
      el("button", { type: "button", class: "btn", text: streamFilter === "degraded" ? "显示全部流" : "仅看异常流", onclick: () => updateParams({ stream_state: streamFilter === "degraded" ? null : "degraded" }) }),
    ));
  }

  const streamSelect = el("select", { class: "select-control", "aria-label": "按流状态筛选", onchange: (e) => updateParams({ stream_state: e.target.value || null }) },
    [["", "全部流状态"], ["degraded", "仅异常 / 降级"], ["HEALTHY", "Healthy"], ["BACKFILLING", "CatchingUp / Backfilling"]].map(([v, t]) => el("option", { value: v, text: t, selected: streamFilter === v })),
  );
  const streamPanel = el("section", { class: "panel" }, el("div", { class: "panel-head" },
    el("div", { class: "panel-title-group" }, el("h2", { class: "panel-title", text: "实时流摄取水位线与 WAL 积压" }), el("p", { class: "panel-desc", text: "按交易所、标的与周期追踪权威封存水位线、开放缺口及对象存储未入湖段。" })),
    el("div", { class: "filter-bar" }, streamSelect),
  ));
  if (streamsRes.status === "rejected") streamPanel.append(errorBanner("流水位线接口异常", streamsRes.reason.message, refreshCurrentView));
  else {
    const wms = streamsData.watermarks || [];
    if (!wms.length) streamPanel.append(stateBox(sSum.total_streams ? "当前筛选下无匹配流" : "暂无实时流摄取水位线", sSum.total_streams ? "切换流状态筛选条件以查看所有活跃采集分片。" : "当 qdp-ingest 启动并写入 stream_watermarks 后，水位线与滞后会实时显示在此。", streamFilter ? "清除流筛选" : null, streamFilter ? () => updateParams({ stream_state: null }) : null));
    else {
      const tbody = el("tbody", {}, wms.map((w) => {
        const isDeg = w.health_state === "DATA_DEGRADED" || w.health_state === "ERROR";
        return el("tr", { class: isDeg ? "row-alert" : w.health_state === "BACKFILLING" ? "row-warn" : "" },
          el("td", {}, el("div", { class: "cell-fqn-main truncate", title: `${w.venue}:${w.symbol}`, translate: "no", text: `${w.venue}:${w.symbol}` })),
          el("td", { class: "mono", translate: "no", text: w.interval_code }),
          el("td", {}, streamBadge(w.health_state)),
          el("td", { class: "num-col mono", text: fmtTsUs(w.sealed_upto_us) }),
          el("td", { class: "num-col", text: fmtDurationMs(w.seal_lag_ms) }),
          el("td", { class: "num-col", text: `${fmtInt(w.open_gap_count)} / ${fmtInt(w.reconnect_count_24h)} / ${fmtInt(w.ws_mismatch_count_24h)}` }),
          el("td", { class: isDeg ? "cell-error" : "cell-sub", text: w.last_error_redacted || "正常" }),
        );
      }));
      streamPanel.append(el("div", { class: "table-wrap" }, el("table", { class: "data-table" },
        el("thead", {}, el("tr", {}, ["交易所与标的", "周期", "状态", "sealed_upto", "封存滞后", "缺口 / 重连 / 偏差", "最近诊断"].map((h, i) => el("th", { class: i >= 3 && i <= 5 ? "num-col" : "", text: h })))),
        tbody,
      )));
      if ((streamsData.matched_total || 0) > wms.length) {
        streamPanel.append(el("div", { class: "pagination-bar tabular" }, el("span", { text: `仅显示前 ${fmtInt(wms.length)} 条，共 ${fmtInt(streamsData.matched_total)} 条匹配流` })));
      }
    }
  }
  nodes.push(streamPanel);

  const isAuth = Boolean(tablesData?.authenticated);
  const accessOpts = [["", "全部访问级别"], ["open", "open"], ["metered", "metered"]];
  if (isAuth) accessOpts.push(["protected", "protected"]);
  const mkSel = (label, param, val, opts) => el("select", { class: "select-control", "aria-label": label, onchange: (e) => updateParams({ [param]: e.target.value || null }) }, opts.map(([v, t]) => el("option", { value: v, text: t, selected: val === v })));
  const searchInput = el("input", {
    type: "search", class: "input-text", value: q, placeholder: "搜索表名或归属者…", "aria-label": "搜索湖表", autocomplete: "off", spellcheck: "false",
    onkeydown: (e) => { if (e.key === "Enter") updateParams({ q: e.target.value.trim() || null }); },
    onchange: (e) => updateParams({ q: e.target.value.trim() || null }),
  });
  const tablePanel = el("section", { class: "panel" }, el("div", { class: "panel-head" },
    el("div", { class: "panel-title-group" }, el("h2", { class: "panel-title", text: "湖表目录、小文件率与 CAS 提交健康" }), el("p", { class: "panel-desc", text: "仅呈现当前身份可见表（未授权请求不暴露 protected 表）；点击任一表展开快照时间线与血缘。" })),
    el("div", { class: "filter-bar" },
      mkSel("按命名空间筛选", "ns", ns, [["", "全部命名空间"], ...(tablesData?.namespaces || []).map((n) => [n, n])]),
      mkSel("按访问级别筛选", "access", isAuth || access !== "protected" ? access : "", accessOpts),
      mkSel("湖表排序方式", "sort", sortKey, [["", "排序：名称"], ["small_ratio", "排序：小文件率优先"], ["cas_conflict", "排序：CAS 冲突率优先"], ["snapshots", "排序：快照数优先"], ["wal", "排序：WAL 积压优先"]]),
      searchInput,
    ),
  ));
  if (tablesRes.status === "rejected") tablePanel.append(errorBanner("湖表健康聚合接口异常", tablesRes.reason.message, refreshCurrentView));
  else {
    const rows = sortTables(tablesData.tables || [], sortKey);
    const hasFilter = Boolean(ns || access || q);
    if (!rows.length) {
      const unauthProt = !isAuth && access === "protected";
      tablePanel.append(stateBox(
        unauthProt ? "protected 级别湖表需授权身份" : hasFilter ? "无符合筛选条件的可见湖表" : "目录中尚无可见湖表",
        unauthProt ? "当前为未授权会话，protected 级别表默认隐身；请清除访问级别筛选或通过授权网关访问。" : hasFilter ? "尝试放宽命名空间、访问级别或关键词筛选条件。" : "当数据表注册至 catalog_table_owners 并完成 Iceberg 提交后，将在此呈现健康指标。",
        hasFilter ? "重置筛选条件" : "刷新目录",
        hasFilter ? () => updateParams({ ns: null, access: null, q: null }) : refreshCurrentView,
      ));
    } else {
      const activeTable = getParam("table");
      const tbody = el("tbody", {}, rows.map((t) => el("tr", { class: activeTable === t.table_fqn ? "row-selected" : "" },
        el("td", { class: "cell-fqn" }, el("span", { class: "cell-fqn-main truncate", title: t.table_fqn, translate: "no", text: t.table_fqn }), el("div", { class: "cell-sub", text: `${t.table_owner} / ${t.license_class}${t.is_stream_table ? " / 流表" : ""}` })),
        el("td", {}, accessBadge(t.access_class)),
        el("td", { class: "num-col", text: fmtInt(t.snapshot_count) }),
        el("td", { class: "num-col" }, t.inspection_error ? badge("danger", "元数据异常", "danger") : [el("div", { text: `${fmtInt(t.small_file_count)} / ${fmtInt(t.data_file_count)} (${fmtPct(t.small_file_ratio)})` }), t.needs_compaction ? el("div", {}, badge("warn", "待压实", "warn")) : el("div", { class: "cell-sub", text: fmtBytes(t.total_data_bytes) })]),
        el("td", { class: "num-col", text: t.wal_active_segments > 0 ? `${fmtInt(t.wal_active_segments)} 段 (${fmtBytes(t.wal_active_bytes)})` : "0 段" }),
        el("td", { class: "num-col" }, el("div", { text: fmtPct(t.cas_conflict_rate) }), el("div", { class: "cell-sub", text: `${fmtInt(t.cas_conflicts)} / ${fmtInt(t.cas_attempts)} 次` })),
        el("td", { class: "num-col" }, el("button", { type: "button", class: "btn btn-link", "data-table-fqn": t.table_fqn, text: "详情与血缘", "aria-label": `查看 ${t.table_fqn} 的快照与血缘`, onclick: (ev) => { updateParams({ table: t.table_fqn }, { push: true, reload: false }); openTableDrawer(t.table_fqn, ev.currentTarget); } })),
      )));
      tablePanel.append(el("div", { class: "table-wrap" }, el("table", { class: "data-table" },
        el("thead", {}, el("tr", {}, ["湖表 FQN", "级别", "快照", "小文件 / 总文件", "WAL 积压", "CAS 冲突率", "操作"].map((h, i) => el("th", { class: i >= 2 ? "num-col" : "", text: h })))),
        tbody,
      )));
    }
  }
  nodes.push(tablePanel);
  root.replaceChildren(...nodes);
}

export async function openTableDrawer(tableFqn, triggerEl = null) {
  const signal = resetDrawerSignal();
  const seq = showDrawer(tableFqn, [badge("neutral", "加载中…", "clock")], el("div", { class: "skeleton-grid" }, el("div", { class: "skeleton-bar" }), el("div", { class: "skeleton-bar" })), triggerEl);
  const enc = encodeURIComponent(tableFqn);
  try {
    const [detail, lineage] = await Promise.all([
      apiJson(`/ext/web-ops/lakehouse/table-detail?table_fqn=${enc}`, { signal }),
      apiJson(`/api/v1/lineage?node_kind=table&node_id=${enc}&direction=both&max_depth=4`, { signal }),
    ]);
    if (!isDrawerCurrent(seq)) return;
    const renderHops = (title, hops) => el("div", { class: "lineage-col" },
      el("h3", { class: "drawer-section-title", text: `${title} (${fmtInt(hops.length)})` }),
      hops.length ? el("ul", { class: "lineage-list" }, hops.map((h) => el("li", { class: "lineage-item" }, el("span", { class: "mono truncate", title: h.id, translate: "no", text: h.id }), el("span", { class: "badge badge-neutral tabular", text: `${h.kind} H${h.depth}` })))) : el("p", { class: "cell-sub", text: "无可见关联节点" }),
    );
    const snapRows = (detail.snapshots || []).slice(0, 12).map((s) => el("tr", {}, el("td", { class: "mono tabular", text: String(s.snapshot_id) }), el("td", { class: "mono", text: s.operation }), el("td", { class: "num-col", text: fmtInt(s.sequence_number) }), el("td", { class: "num-col", text: fmtTsMs(s.timestamp_ms) })));
    const schemaRows = (detail.schema || []).map((f) => el("tr", {}, el("td", { class: "mono", translate: "no", text: f.name }), el("td", { class: "mono cell-sub", translate: "no", text: f.field_type }), el("td", { class: "num-col", text: f.required ? "必填" : "可空" })));
    const body = el("div", { class: "view-root" },
      el("div", { class: "kv-grid" },
        [["当前快照 ID", detail.current_snapshot_id ? String(detail.current_snapshot_id) : "—"], ["快照总数", fmtInt(detail.snapshot_count)], ["PIT 时间列", detail.pit_time_col], ["数据许可", detail.license_class]].map(([k, v]) => el("div", { class: "kv-item" }, el("span", { class: "kv-key", text: k }), el("span", { class: "kv-val mono tabular", translate: "no", text: v }))),
      ),
      el("section", {}, el("h3", { class: "drawer-section-title", text: "可见血缘拓扑" }), el("div", { class: "lineage-grid" }, renderHops("上游来源", lineage.upstream?.hops || []), renderHops("下游消费", lineage.downstream?.hops || []))),
      el("section", {}, el("h3", { class: "drawer-section-title", text: "最近快照时间线" }), snapRows.length ? el("div", { class: "table-wrap" }, el("table", { class: "data-table" }, el("thead", {}, el("tr", {}, ["Snapshot ID", "操作", "序号", "提交时间"].map((h, i) => el("th", { class: i >= 2 ? "num-col" : "", text: h })))), el("tbody", {}, snapRows))) : el("p", { class: "cell-sub", text: "尚无快照提交记录。" })),
      el("section", {}, el("h3", { class: "drawer-section-title", text: `表结构 (${fmtInt(schemaRows.length)} 列)` }), el("div", { class: "table-wrap" }, el("table", { class: "data-table" }, el("thead", {}, el("tr", {}, ["字段名", "类型", "约束"].map((h, i) => el("th", { class: i === 2 ? "num-col" : "", text: h })))), el("tbody", {}, schemaRows)))),
    );
    showDrawer(detail.table_fqn, [accessBadge(detail.access_class), badge("neutral", detail.table_owner, "table"), detail.is_stream_table ? badge("info", "Stream Table", "info") : null], body, triggerEl, seq);
  } catch (err) {
    if (err?.name === "AbortError" || !isDrawerCurrent(seq)) return;
    showDrawer(tableFqn, [badge("danger", "加载失败", "danger")], errorBanner("无法读取表详情与血缘", err.message, () => openTableDrawer(tableFqn, triggerEl)), triggerEl, seq);
  }
}
