---
type: evidence
owner: quant-data-platform
author: claude-code/opus-5.5
updated: 2026-12-04
sources:
  - ./2026-12-04-m2-5-s1-s13-scale-benchmark.json
  - ../adr/0002-big-data-lakehouse-first-architecture.md
  - "git:quant-data-platform@f7416fc9582d9813f751b998765ff64c41d3dd57"
  - https://github.com/TomXiaoYZ/quant-data-platform/issues/35
confidence: verified
---
# M2-5 S1–S13 规模基准报告

本报告供 M2 收口评审使用。它把 [ADR-0002](../adr/0002-big-data-lakehouse-first-architecture.md)“质量场景”表里 S1–S13 的 Draft 阈值，对照 `qdp bench --profile scale` 在真实引擎上的实测值，并给出对 D7 首期包络（1–5 TB、2 个查询节点、≤ 5 万行/s 流写、Flight ≥ 1 GB/s、p99 < 2 s）的外推与复现方法。原始数据见同目录 [JSON](./2026-12-04-m2-5-s1-s13-scale-benchmark.json)，本文只做解读。

## 结论

- **12 项达标，1 项未达标**。S5 单分区 2 GiB 滚动写的峰值 RSS 增量实测 550.6 MiB，超过 `< 512 MB` 阈值。证据 JSON 如实记录 `all_passed=false`，`qdp bench` 以非零码退出。
- 未达标的根因落在 `qdp-lake` 写路径与宿主分配器，不在本卡的改动范围内。建议 S5 保持 Draft，由 `qdp-lake` 后续卡收敛写缓冲后重测；其余 12 项可按本报告的实测值转 Accepted。ADR 文本不在本卡改动预算内，状态转换由评审在 ADR 上落笔。
- 全部场景都在真实引擎上运行：SQLite WAL 目录、`file://` 对象存储、`SqlLakeCommitter`、`qdp-query`（DataFusion）、Flight SQL、Iceberg REST、`qdp-scheduler`、`qdp-quality`、`qdp-access`，没有任何 mock。

## 运行环境与口径

| 项 | 值 |
|---|---|
| 代码版本 | `f7416fc9582d9813f751b998765ff64c41d3dd57`，工作区干净（`git_dirty=false`） |
| 构建 | `release` |
| 主机 | macOS，Apple M6，12 逻辑核，32 GiB；工具链为 x86_64-apple-darwin，经 Rosetta 运行 |
| 目录 / 对象存储 | `sqlite-wal` / `file://`（本地 NVMe） |
| 总耗时 | 5 分 29 秒（含 S1 97 s、S4 187 s） |

口径说明：

- 每个场景在独立子进程里运行，所以 S5、S10 的 RSS 互不污染。JSON 不含路径、主机名或连接串，契约测试会逐项校验。
- 本机工具链经 Rosetta 运行时，release 构建默认会对 build-script 产物做 strip，导致 proc-macro 动态库损坏（`mis-aligned LINKEDIT string pool`）。因此本机构建需加环境变量 `CARGO_PROFILE_RELEASE_BUILD_OVERRIDE_STRIP=none`。这个变量不改变被测代码，Linux CI 不受影响。
- `ci` 档（< 45 s）与 `scale` 档共用同一套场景代码，只是规模参数不同。`ci` 档在 SQLite 与 PG16 两个目录后端上都已 13/13 通过，并由契约测试 `crates/qdp/tests/scale_envelope_contract.rs` 守护。

## 逐项对照

| 场景 | Draft 阈值 | 实测（scale 档） | 判定 |
|---|---|---|---|
| S1 元数据可扩展性 | `metadata.json` < 1 MB；提交 p95 < 1 s（本地） | 1 万次提交后 `metadata.json` 峰值 95,815 B（终值 30,001 B）；提交 p50 2.3 ms，p95 5.3 ms，p99 8.3 ms | 达标 |
| S2 读放大 | ≤ 3× | 热读 0.908×（读 21,460 B / 命中 23,624 B）；冷读 8.33×（见下文） | 达标（热读口径） |
| S3 并发正确性 | 0 丢失；冲突 100% 显式 | 48 轮覆写与追加并发，0 行丢失，0 行多余，48 次冲突全部显式报错 | 达标 |
| S4 回补吞吐 | 随 N 近线性增长 | 2,520 分区：N=1 为 17.8 个/s，N=4 为 70.8 个/s，N=16 为 265.7 个/s；0 重复，0 丢失，0 死信 | 达标 |
| S5 写内存 | 峰值 RSS < 512 MB | 峰值 RSS 增量 550.6 MiB，总量 566.7 MiB；0 残留文件，0 丢行 | **未达标** |
| S6 流式 RPO | ≤ 1 分钟 | 写入 1,440 分钟后宿主崩溃：已封存 1,439 行全部读回，RPO 60 s，0 重复 | 达标（贴阈值） |
| S7 结果吞吐 | ≥ 1,000 万行/s | Flight SQL DoGet 50,069,504 行，1.30 亿行/s，ID 校验和一致 | 达标 |
| S8 可观测性 | MTTD ≤ 2 个调度周期 | 96 次试验全部检出，最坏 1 个周期，平均 0.51 个周期，0 误报 | 达标 |
| S9 读计量完整性 | 回执覆盖率 100% | 3 个入口共 400 次读取，覆盖率 100%，0 孤儿账本条目 | 达标 |
| S10 Scale-down | 常驻 < 1.5 GB；冷启动 < 3 s | 5 角色同进程：冷启动到首个查询 11.2 ms，常驻 46.5 MiB | 达标 |
| S11 票据防伪 | 100% 拒绝 | 7 类篡改共 1,776 张票据全部拒绝；48 张合法对照票据全部放行 | 达标 |
| S12 凭据隔离 | 100% 返回 403；0 凭据 | 268 次 `loadTable` 全部返回 403；0 次下发凭据；开放表正常返回 200 | 达标 |
| S13 流表元数据 | `metadata.json` < 256 KB | 72 h × 15 min 共 288 次入湖，`metadata.json` 峰值 204,602 B，0 丢行 | 达标（余量 20%） |

## 场景细节与 1–5 TB 外推

### S1 元数据可扩展性

- **实测**：单表 1 万次 `FastAppend`，每 100 次提交执行一轮 expire 与 rewrite，共 100 轮维护。保留 33 个快照、32 条元数据日志。`metadata.json` 峰值 95,815 B。维护轮本身的 p95 为 1,136 ms，不计入提交 p95。
- **外推**：`metadata.json` 的大小由保留快照数与日志条数决定，与数据量无关。到 1–5 TB，只要维护节奏不变，大小仍有界。提交 p95 由目录 CAS 与 manifest 写入决定，本地为毫秒级。GCS 上每次提交需 3–4 次对象写往返（约 50–150 ms 每次），按此估算 p95 仍在 `< 3 s` 内。这一点尚未在 GCS 上实测。

### S2 读放大

- **实测**：10 年 × 2,520 个交易日 × 4 个标的的分钟线，共 10,080 个数据文件、238 MB。查询单标的单日：manifest 裁剪掉 119/120，数据文件裁剪掉 83/84，返回 390 行。
- **口径**：头条值为热读（元数据已进 L1 缓存），即读取字节 / 命中文件字节 = 0.908×，因为列投影只读了命中文件的一部分页。冷读需额外读取 `metadata.json`、manifest list 与 manifest，共 196,932 B 对 23,651 B，为 8.33×。
- **外推**：冷读的额外开销是固定的几百 KB 元数据，不随命中数据增长。D7 真实单日分区为 MB 级文件，冷读放大会快速收敛到 1–2×。评审若坚持按冷读计，本基准的小文件夹具会高估放大。

### S3 并发正确性

- **实测**：每轮两个写者同时对同一分区分别覆写与追加，共 48 轮。每轮恰好一方提交成功，另一方收到显式冲突错误，读回行数守恒。
- **外推**：正确性由目录 CAS 保证，与数据量无关。

### S4 回补吞吐

- **实测**：2,520 个 NYSE 日分区，每分区模拟 50 ms 计算，按租约认领并以 CAS 记账。N 从 1 到 4 吞吐提升 3.98 倍，从 4 到 16 提升 3.75 倍，最小步进比 3.75，0 重复提交。
- **口径**：调度器记账跑在 SQLite WAL 上，单写锁是 N=16 时偏离线性的主因。PG16 后端在 `ci` 档同样通过。
- **外推**：D7 回补的瓶颈会转到对象存储带宽，这与 ADR 措辞“直到对象存储带宽瓶颈”一致。以 1 GB/s 带宽、单分区 0.4–2 GB 估算，5 TB 全量回补约需 1.5–3 小时。

### S5 写内存（未达标）

- **实测**：一个 `RollingPartitionedWriter` 写入 2,148,865,416 B Arrow 输入（29,032,448 行，每批 65,536 行），生成 8 个 Parquet 文件，共 1,026,961,658 B。文件滚动阈值为引擎默认的 128 MiB。写入速度 117 MiB/s，0 残留暂存文件，0 丢行。峰值 RSS 增量 550.6 MiB，基线 16.1 MiB。
- **复测分布**（同一构建，默认配置，单场景运行）：除正式运行的 550.6 MiB 外，另测 7 次，分别为 523.9、374.3、337.9、417.9、348.9、313.7、382.0 MiB。8 次中有 2 次超过阈值。
- **敏感性**（诊断用临时改动，未提交）：把滚动阈值改为 16 MiB 时为 258.0、371.4、196.7 MiB；64 MiB 时为 476.4 MiB；512 MiB 时为 427.3 MiB。RSS 并不随滚动阈值单调变化。
- **判断**：
  - 峰值不随输入总量线性增长。写入约 7 s 后进入 450–550 MiB 的平台，说明内存是有界的。
  - 平台高度由两部分叠加：Parquet 行组编码缓冲（默认每组 1M 行），以及 macOS 系统分配器保留的已释放页。后者带来超过 ±100 MiB 的抖动。
  - Linux 生产形态下，RSS 读自 `/proc/self/status` 的 `VmHWM`，分配器也不同，数值可能更低，但本次没有在 Linux 上实测。
  - 要稳定达到 `< 512 MB`，需要在 `qdp-lake` 写路径上限定行组行数或字节，并按缓冲字节触发滚动。这超出本卡的改动预算。
- **外推**：单写者峰值与表总量无关。按 D7 的 2 个查询节点估算，每个写者都需预留约 600 MiB。在 4 GB 的 Tier 1 VM 上，同时只能安全运行约 3 个并发分区写者。

### S6 流式 RPO

- **实测**：连续写入 1,440 分钟，期间已有 95 次湖折叠，然后模拟宿主丢失。1 分钟 WAL 段中已封存的 1,439 行全部读回，最后 1 分钟（未封存）丢失，所以 RPO 正好 60 s，0 重复。
- **外推**：RPO 由 WAL 封存粒度决定，与吞吐和数据量无关。在 5 万行/s 的 D7 上限下，丢失窗口最多 300 万行，均为可从上游重放的未封存数据。

### S7 结果吞吐

- **实测**：release 构建，经本机回环网络拉取 50,069,504 行，耗时 0.386 s，吞吐 1.30 亿行/s。debug 构建只设 100 万行/s 的下限，仅用于 CI 冒烟。
- **外推**：回环网络不受网卡限制。D7 局域网场景下，Flight ≥ 1 GB/s 是更严的上界：按每行约 40 B 列存估算，相当于约 2,500 万行/s，仍高于 1,000 万行/s 阈值。需在两节点局域网上复测。

### S8 可观测性

- **实测**：SLA 为 1 h，检查周期为 SLA/2；96 次试验在周期内取不同相位，然后停止供数。全部检出，最坏 1 个周期，0 误报，共评估 289 次。
- **外推**：MTTD 只取决于检查周期与 SLA 的比例，与表规模无关。

### S9 读计量完整性

- **实测**：通过 `plan_query`、ScanTask 与 Flight SQL 三个入口共读取 400 次，分属 4 个试验族。每次读取都对应一条 `ReadReceiptV2` 账本条目，没有孤儿条目。
- **外推**：回执与读取同步写入，覆盖率与规模无关。账本写入量与查询次数成正比，与数据量无关。

### S10 Scale-down

- **实测**：serve、query、ingest、etl、maintainer 5 个角色同进程启动：运行时启动 1.6 ms，就绪 3.2 ms，首个查询（390 行）完成于 11.2 ms，常驻 RSS 46.5 MiB。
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

- **实测**：72 h × 15 min 共 288 次入湖折叠，含快照过期与 WAL 段回收（回收 4,260 段，剩 60 段）。`metadata.json` 峰值 204,602 B，读回 4,320 行，0 丢行。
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

# 契约测试：CI 档端到端，并校验已提交证据 JSON 的 schema、阈值与已声明未达标项
cargo test -p qdp --test scale_envelope_contract

# 仅在 x86_64 工具链经 Rosetta 运行的 macOS 上需要
export CARGO_PROFILE_RELEASE_BUILD_OVERRIDE_STRIP=none
```

任一场景未达标时，`qdp bench` 以退出码 1 退出；参数错误时退出码为 2。

## 待办与边界

- 本基准只测了单机、本地 NVMe 与 SQLite 目录。GCS 上的提交延迟、两节点局域网 Flight 吞吐、4 GB VM 限额，以及 Linux 上的 S5 RSS，都只做了推算，需要在 M3 部署形态上复测。
- 契约测试把 S5 列为已声明未达标项（`SCALE_MISSES`）。重新录制证据后，如果 S5 达标或出现新的未达标项，测试都会失败，必须同步更新该列表与本报告。
