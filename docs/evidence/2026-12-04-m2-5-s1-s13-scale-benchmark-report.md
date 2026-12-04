---
type: evidence
owner: quant-data-platform
author: claude-code/opus-5.5
updated: 2026-12-04
sources:
  - ./2026-12-04-m2-5-s1-s13-scale-benchmark.json
  - ../adr/0002-big-data-lakehouse-first-architecture.md
  - "git:quant-data-platform@63eea213c4b83b481f60ce4bb5ccfe81918a88b8"
  - https://github.com/TomXiaoYZ/quant-data-platform/issues/35
confidence: verified
---
# M2-5 S1–S13 规模基准报告

本报告供 M2 收口评审使用。它把 [ADR-0002](../adr/0002-big-data-lakehouse-first-architecture.md)“质量场景”表里 S1–S13 的 Draft 阈值，对照 `qdp bench --profile scale` 在真实引擎上的实测值，并给出对 D7 首期包络（1–5 TB、2 个查询节点、≤ 5 万行/s 流写、Flight ≥ 1 GB/s、p99 < 2 s）的外推与复现方法。原始数据见同目录 [JSON](./2026-12-04-m2-5-s1-s13-scale-benchmark.json)，本文只做解读。

## 结论

- **13 项全部达标**，证据 JSON 记录 `all_passed=true`，`qdp bench` 以退出码 0 结束。13 项可按本报告的实测值转 Accepted；ADR 文本不在本卡改动预算内，状态转换由评审在 ADR 上落笔。
- 第 2 轮相对第 1 轮有两处实质改动：
  - S2 改按冷读计放大，并把 manifest 裁剪写进硬门禁。
  - `qdp-lake` 写路径限定了行组大小与在途上传缓冲，S5 峰值 RSS 增量从最高 550.6 MiB 降到 117–191 MiB。
- 全部场景都在真实引擎上运行：SQLite WAL 目录、`file://` 对象存储、`SqlLakeCommitter`、`qdp-query`（DataFusion）、Flight SQL、Iceberg REST、`qdp-scheduler`、`qdp-quality`、`qdp-access`，没有任何 mock。

## 运行环境与口径

| 项 | 值 |
|---|---|
| 代码版本 | `63eea213c4b83b481f60ce4bb5ccfe81918a88b8`，工作区干净（`git_dirty=false`） |
| 构建 | `release` |
| 主机 | macOS，Apple M6，12 逻辑核，32 GiB；工具链为 x86_64-apple-darwin，经 Rosetta 运行 |
| 目录 / 对象存储 | `sqlite-wal` / `file://`（本地 NVMe） |
| 总耗时 | 4 分 58 秒（含 S1 73 s、S4 188 s） |

口径说明：

- 每个场景在独立子进程里运行，所以 S5、S10 的 RSS 互不污染。JSON 不含路径、主机名或连接串，契约测试会逐项校验。
- 本机工具链经 Rosetta 运行时，release 构建默认会对 build-script 产物做 strip，导致 proc-macro 动态库损坏（`mis-aligned LINKEDIT string pool`）。因此本机构建需加环境变量 `CARGO_PROFILE_RELEASE_BUILD_OVERRIDE_STRIP=none`。这个变量不改变被测代码，Linux CI 不受影响。
- `ci` 档（< 45 s）与 `scale` 档共用同一套场景代码，只是规模参数不同。`ci` 档在 SQLite 与 PG16 两个目录后端上都已 13/13 通过，并由契约测试 `crates/qdp/tests/scale_envelope_contract.rs` 守护。

## 逐项对照

| 场景 | Draft 阈值 | 实测（scale 档） | 判定 |
|---|---|---|---|
| S1 元数据可扩展性 | `metadata.json` < 1 MB；提交 p95 < 1 s（本地） | 1 万次提交后 `metadata.json` 峰值 95,826 B（终值 30,017 B）；提交 p50 1.8 ms，p95 2.4 ms，p99 2.6 ms | 达标 |
| S2 读放大 | ≤ 3× | 冷读 1.22×（读 179,004 B / 命中 146,569 B）；manifest 命中 1/120，数据文件命中 1/21 | 达标 |
| S3 并发正确性 | 0 丢失；冲突 100% 显式 | 48 轮覆写与追加并发，0 行丢失，0 行多余，48 次冲突全部显式报错 | 达标 |
| S4 回补吞吐 | 随 N 近线性增长 | 2,520 分区：N=1 为 1,063 个/min，N=4 为 4,247 个/min，N=16 为 15,130 个/min；0 重复，0 丢失，0 死信 | 达标 |
| S5 写内存 | 峰值 RSS < 512 MB | 峰值 RSS 增量 117.0 MiB，总量 132.7 MiB；0 残留文件，0 丢行 | 达标 |
| S6 流式 RPO | ≤ 1 分钟 | 写入 1,440 分钟后宿主崩溃：已封存 1,439 行全部读回，RPO 60 s，0 重复 | 达标（贴阈值） |
| S7 结果吞吐 | ≥ 1,000 万行/s | Flight SQL DoGet 50,069,504 行（2 列），1.61 亿行/s，ID 校验和一致 | 达标 |
| S8 可观测性 | MTTD ≤ 2 个调度周期 | 96 次试验全部检出，最坏 1 个周期，平均 0.51 个周期，0 误报 | 达标 |
| S9 读计量完整性 | 回执覆盖率 100% | 3 个入口共 400 次读取，覆盖率 100%，0 孤儿账本条目 | 达标 |
| S10 Scale-down | 常驻 < 1.5 GB；冷启动 < 3 s | 5 角色同进程：冷启动到首个查询 10.1 ms，常驻 46.1 MiB | 达标 |
| S11 票据防伪 | 100% 拒绝 | 7 类篡改共 1,776 张票据全部拒绝；48 张合法对照票据全部放行 | 达标 |
| S12 凭据隔离 | 100% 返回 403；0 凭据 | 268 次 `loadTable` 全部返回 403；0 次下发凭据；开放表正常返回 200 | 达标 |
| S13 流表元数据 | `metadata.json` < 256 KB | 72 h × 15 min 共 288 次入湖，`metadata.json` 峰值 204,642 B，0 丢行 | 达标（余量 20%） |

## 场景细节与 1–5 TB 外推

### S1 元数据可扩展性

- **实测**：单表 1 万次 `FastAppend`，每 100 次提交执行一轮 expire 与 rewrite，共 100 轮维护。保留 33 个快照、32 条元数据日志。`metadata.json` 峰值 95,826 B。维护轮本身的 p95 为 823 ms，不计入提交 p95。
- **外推**：`metadata.json` 的大小由保留快照数与日志条数决定，与数据量无关。到 1–5 TB，只要维护节奏不变，大小仍有界。提交 p95 由目录 CAS 与 manifest 写入决定，本地为毫秒级。GCS 上每次提交需 3–4 次对象写往返（约 50–150 ms 每次），按此估算 p95 仍在 `< 3 s` 内。这一点尚未在 GCS 上实测。

### S2 读放大

- **夹具**：10 年共 2,520 个交易日，每日 16 个标的的分钟线合写成一个文件，按 `(symbol, event_time)` 排序，每文件 6,240 行、约 146 KB。共 2,520 个数据文件、369 MB，按月分 120 次提交。建完后做一次常态维护 `expire_snapshots`：过期 112 个快照，保留 8 个，`metadata.json` 从约 120 KB 收敛到 8,436 B。
- **实测**：查询单标的单日，返回 390 行。
  - 冷读用全新引擎，`metadata.json`、manifest list、manifest 与数据文件的读取字节全部计入：共 9 次读、179,004 B，命中文件 146,569 B，放大 1.22×。
  - manifest 裁剪掉 119/120，数据文件在命中的月 manifest 内裁剪掉 20/21。
  - 热读（元数据已进 L1）查同日另一标的，放大 0.863×，只作参考。
- **门禁**：头条值改为冷读放大。冷、热两次查询的 `manifests_kept == 1`、`data_files_kept == 1` 与返回 390 行都进入硬门禁。若 manifest list 的分区摘要（field 507）裁剪退化，即使热读被 L1 掩盖，冷读也会直接判红。
- **局限**：单日文件只有 6,240 行，每列只有一个数据页（parquet 默认每页 2 万行）。所以第三级 PageIndex 页内裁剪在本夹具上没有发生，读到的是命中文件 2 个投影列的整列。这使放大值偏保守。
- **外推**：D7 单日分区为 MB 级文件，元数据固定开销（约 50 KB）占比会更小，冷读放大会趋近列投影比例。

### S3 并发正确性

- **实测**：每轮两个写者同时对同一分区分别覆写与追加，共 48 轮。每轮恰好一方提交成功，另一方收到显式冲突错误，读回行数守恒。
- **外推**：正确性由目录 CAS 保证，与数据量无关。

### S4 回补吞吐

- **实测**：2,520 个 NYSE 日分区，每分区模拟 50 ms 计算，按租约认领并以 CAS 记账。N 从 1 到 4 吞吐提升 3.99 倍，从 4 到 16 提升 3.56 倍，最小步进比 3.56，0 重复提交。“重复提交”是两个非负量之和：重复执行的分区次数，加上 worker 确认数与目录成功数之差的绝对值，两者不会互相抵消。
- **口径**：调度器记账跑在 SQLite WAL 上，单写锁是 N=16 时偏离线性的主因。PG16 后端在 `ci` 档同样通过。
- **外推**：D7 回补的瓶颈会转到对象存储带宽，这与 ADR 措辞“直到对象存储带宽瓶颈”一致。以 1 GB/s 带宽、单分区 0.4–2 GB 估算，5 TB 全量回补约需 1.5–3 小时。

### S5 写内存

- **实测**：一个 `RollingPartitionedWriter` 写入 2,148,865,416 B Arrow 输入（29,032,448 行，每批 65,536 行），生成 11 个 Parquet 文件，共 1,485,370,624 B。文件滚动阈值为引擎默认的 128 MiB。写入速度 148 MiB/s，0 残留暂存文件，0 丢行。峰值 RSS 增量 117.0 MiB，基线 15.6 MiB。
- **改动**：第 1 轮 8 次运行在 313.7–550.6 MiB 之间，其中 2 次超过阈值。根因是 parquet-rs 默认每个行组 1 Mi 行，编码器、字典、压缩上下文与 PageIndex 在一个行组内整体驻留。第 2 轮在 `qdp-lake` 写路径上做了两处限定：
  - 行组上限 65,536 行或 64 MiB，先到先切。
  - `object_store` 上传缓冲每块 10 MiB（高于 S3 分段下限 5 MiB），在途并发由 8 降到 2。
- **复测分布**：用正式证据所在提交的同一 release 构建，单场景另测 5 次，峰值 RSS 增量分别为 130.1、128.7、130.7、191.1、163.9 MiB。加上正式运行，6 次全部落在 117–191 MiB。行组上限取 131,072 行时为 191–303 MiB，因此选 65,536 行。
- **代价**：文件数由 8 个增至 11 个，因为行组变小后压缩率略降；写入耗时约 14 s，与第 1 轮的 9–10 s 相比略长。
- **外推**：单写者峰值与表总量无关。按每个写者预留 256 MiB 估算，4 GB 的 Tier 1 VM 可同时运行约 8 个分区写者。Linux 上的 RSS 尚未实测。

### S6 流式 RPO

- **实测**：连续写入 1,440 分钟，期间已有 95 次湖折叠，然后模拟宿主丢失。1 分钟 WAL 段中已封存的 1,439 行全部读回，最后 1 分钟（未封存）丢失，所以 RPO 正好 60 s，0 重复。
- **外推**：RPO 由 WAL 封存粒度决定，与吞吐和数据量无关。在 5 万行/s 的 D7 上限下，丢失窗口最多 300 万行，均为可从上游重放的未封存数据。

### S7 结果吞吐

- **实测**：release 构建，经本机回环网络拉取 50,069,504 行，耗时 0.310 s，吞吐 1.61 亿行/s。debug 构建只设 100 万行/s 的下限，仅用于 CI 冒烟。
- **口径**：查询只投影 `id, close` 两列（Int64 + Float64，每行 16 B），折合有效 Arrow 载荷约 2.58 GB/s。数据源是网关里的 DataFusion `MemTable`，由同一个 131,072 行批次重复 382 次组成。因此本值只衡量 Flight SQL 的规划、编码、gRPC 传输、解码与回执签发，不含磁盘或对象存储扫描。
- **外推**：回环网络不受网卡限制。D7 局域网场景下，Flight ≥ 1 GB/s 是更严的上界：若按每行约 40 B 的宽投影估算，相当于约 2,500 万行/s，仍高于 1,000 万行/s 阈值。需在两节点局域网上带湖表扫描复测。

### S8 可观测性

- **实测**：SLA 为 1 h，检查周期为 SLA/2；96 次试验在周期内取不同相位，然后停止供数。全部检出，最坏 1 个周期，0 误报，共评估 289 次。
- **外推**：MTTD 只取决于检查周期与 SLA 的比例，与表规模无关。

### S9 读计量完整性

- **实测**：通过 `plan_query`、ScanTask 与 Flight SQL 三个入口共读取 400 次，分属 4 个试验族。每次读取都对应一条 `ReadReceiptV2` 账本条目，没有孤儿条目。
- **外推**：回执与读取同步写入，覆盖率与规模无关。账本写入量与查询次数成正比，与数据量无关。

### S10 Scale-down

- **实测**：serve、query、ingest、etl、maintainer 5 个角色同进程启动：运行时启动 1.4 ms，就绪 3.0 ms，首个查询（390 行）完成于 10.1 ms，常驻 RSS 46.1 MiB。
- **口径**：本机为 32 GiB 主机，没有限制在 4 GB VM 内，冷启动也不含容器拉起时间。
- **外推**：常驻内存主要来自 DataFusion 内存池与 L1 缓存配置，空载时与数据量无关。加载 1–5 TB 表时会增加 manifest 缓存，可按 S5 的写入预留叠加估算。

### S11 票据防伪

- **实测**：7 类攻击共 1,776 张票据：信封字节翻转 768、载荷位翻转 768、过期 48、外来密钥伪造 48、MAC 替换 48、主体重放 48、线上篡改 48。全部被拒绝；48 张合法对照票据全部放行。
- **外推**：验签成本为每张票据一次常数时间运算，与规模无关。

### S12 凭据隔离

- **实测**：对 `metered` 表的 `loadTable` 请求共 268 次（包括带 `X-Iceberg-Access-Delegation` 头的请求），全部返回 403，响应中 0 次下发凭据。开放表 `loadTable` 正常返回 200 并带元数据。
- **口径**：另有 134 次对 `/credentials` 端点的探测，统一返回 405（端点不存在）。这部分计入“0 凭据”，不计入 403 比例。
- **外推**：鉴权判定与数据量无关。

### S13 流表元数据

- **实测**：72 h × 15 min 共 288 次入湖折叠，每小时执行一次流表维护，每 24 h 重写一次，并回收 WAL 段（回收 4,260 段，剩 60 段）。`metadata.json` 峰值 204,642 B，读回 4,320 行，0 丢行。
- **口径**：`StreamMaintenancePolicy` 默认快照保留 72 h，正好覆盖整个试验窗口，所以本次没有过期任何快照（`expired_snapshots = 0`），293 个快照全部保留，属于最坏包络。`metadata.json` 压在 256 KiB 内靠的是元数据日志截断（保留 16 条）与每日重写，而不是快照过期。
- **外推**：在保留策略不变时大小有界。余量只有 20%：如果把保留快照数或分区规格演进次数加倍，需要复测。

## 复现命令

在仓库根目录执行。`--profile ci` 不到 45 s，`--profile scale` 约 5–6 分钟（另加首次 release 构建时间）。

```bash
# 完整 scale 档（本报告 JSON 的生成命令）
cargo run --release -p qdp -- bench --profile scale \
  --json-out docs/evidence/2026-12-04-m2-5-s1-s13-scale-benchmark.json

# 单场景复测，例如 S5；同时输出 Markdown 摘要
cargo run --release -p qdp -- bench --profile scale --scenario S5 \
  --json-out /tmp/s5.json --md-out /tmp/s5.md

# CI 档，SQLite 目录
cargo run -p qdp -- bench --profile ci

# CI 档，PG16 目录：连接串只经环境变量传入，不写在命令行或输出里
QDP_BENCH_CATALOG_URL="$PG_ADMIN_URL" cargo run -p qdp -- bench --profile ci

# 契约测试：CI 档端到端，并校验已提交证据 JSON 的 schema 与 13 项阈值
cargo test -p qdp --test scale_envelope_contract

# 仅在 x86_64 工具链经 Rosetta 运行的 macOS 上需要
export CARGO_PROFILE_RELEASE_BUILD_OVERRIDE_STRIP=none
```

任一场景未达标时，`qdp bench` 以退出码 1 退出；参数错误时退出码为 2。

## 待办与边界

- 本基准只测了单机、本地 NVMe 与 SQLite 目录。GCS 上的提交延迟、两节点局域网 Flight 吞吐、4 GB VM 限额，以及 Linux 上的 S5 RSS，都只做了推算，需要在 M3 部署形态上复测。
- 契约测试 `scale_evidence_artifact_matches_schema_and_all_s1_to_s13_thresholds` 要求已提交证据 13/13 达标。重新录制后若任一场景未达标，测试会失败。
