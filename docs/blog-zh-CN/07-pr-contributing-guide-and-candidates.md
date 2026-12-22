# 07 · `apache/iceberg-rust` 核心背景速览与高价值可提 PR 实战选题手册

> **编写日期**：2026-12-22  
> **适用仓库**：`apache/iceberg-rust`（Rust 官方实现，本地路径：`/usr/local/google/home/warrenzhu/github/iceberg-rust`）  
> **与本分支已有文档的关系**：你之前的 `study-guide` 分支已经整理了一套非常扎实的 7 篇系统教程（[`00-why-apache-iceberg.md`](./00-why-apache-iceberg.md) ～ [`06-production-tuning-pitfalls-and-faq.md`](./06-production-tuning-pitfalls-and-faq.md) 及 [`glossary.md`](./glossary.md)）。本文作为**第 07 篇实战篇**，先用一页纸把写 PR 必懂的核心背景与代码地图串起来，再直接给出 **6 个已实查「0 Open PR（完全无人认领）」的高价值 PR 候选**，帮你无缝切入贡献！

---

## 第一章：写 `iceberg-rust` PR 必懂的背景知识与代码地图

### 1.1 一分钟看懂 `iceberg-rust` 的 4 层核心架构
`iceberg-rust` 是 Apache 官方的 Rust 版 Iceberg SDK + 查询引擎集成库（DataFusion / Ray / Python），workspace 结构非常干净：

```text
crates/
├── iceberg/                          # 核心库（相当于 Java 版的 iceberg-api + iceberg-core + iceberg-parquet）
│   ├── src/spec/                     # 规范数据结构：Schema, PartitionSpec, Snapshot, ManifestList, Manifest, NameMapping
│   ├── src/io/                       # 存储抽象 FileIO（底层基于 Apache OpenDAL，支持 S3/GCS/ADLS/本地盘）
│   ├── src/catalog/                  # Catalog trait（元数据指针的原子读写）
│   ├── src/scan/                     # 扫描规划：plan_files() 读 Manifest 做分区 & 列统计裁剪，产出 FileScanTask 流
│   ├── src/arrow/reader/             # ArrowReader：把 FileScanTask 交给 parquet-rs 解码成 Arrow RecordBatch，并做 DeleteFilter（MoR）
│   ├── src/writer/                   # 写路径：ParquetWriter / DataFileWriter / PartitionSplitter
│   └── src/transaction/              # 事务提交：FastAppend / MergingSnapshotProducer / UpdateSchemaAction
├── catalog/                          # 各种 Catalog 实现（rest, glue, hms, memory, s3tables, sql）
└── integrations/
    └── datafusion/                   # DataFusion 集成：IcebergTableProvider / IcebergTableScan (ExecutionPlan)
```

### 1.2 提 PR 最常打交道的 6 个核心术语（大白话版）
1. **`NameMapping`（列名映射）**：老的 Parquet 文件写入时没有 Iceberg 的数字列 ID（`field_id`），只有列名。读取时需要靠 `NameMapping` 把 Parquet 里的列名翻译回 Iceberg 的 `field_id`，这样就算列重命名也不会读错。
2. **`FileScanTask`（单文件扫描任务）**：`TableScan::plan_files()` 的产出物，打包了“要读哪个 Parquet 数据文件 + 投影哪些列 + 过滤谓词 + 这个文件关联了哪些 Delete File”。分布式引擎可以把 `FileScanTask` 序列化发给不同 Worker 并行读。
3. **`RowFilter`（Parquet 行级过滤下推）**：把过滤条件塞进 `parquet-rs` 解码器内部，先只解码条件涉及的 1 列，过滤掉 99% 不满足的行，再延迟解码其余列（Late Materialization）。但如果某批数据统计信息已经证明 **100% 满足条件**，装 `RowFilter` 反而白白多做逐行计算。
4. **Position Delete vs Equality Delete（MoR 删除补丁）**：
   - **Position Delete**：记录 `(文件路径, 行号)`，读时直接跳过对应行号；
   - **Equality Delete**：记录“凡是 `id = 42` 的行都删掉”，读时必须在 `DeleteFilter` 里把 Equality Delete 文件构建成哈希表，对每个数据批做哈希探测过滤——**这也是目前最大的 CPU 热点之一**！
5. **Eager Scan Planning（急切扫描规划）**：在 DataFusion 的 `TableProvider::scan()` 阶段就提前跑 `plan_files()` 读 Manifest 和关联 Delete File，以便给优化器提供精确统计信息；但如果优化器反复调同一个 `scan()`，没有缓存就会重复扫 Manifest。
6. **Dynamic Filter / Runtime Filter（运行时动态过滤）**：DataFusion 56+ 里 `HashJoinExec` Build 侧算完小表后会动态生成一个 `DynamicFilterPhysicalExpr`（比如 `l_partkey IN [10, 500]`），下推给 Probe 侧的 `IcebergTableScan`，直接在读 Parquet RowGroup 前就跳过 95% 无关数据！

---

## 第二章：精选 6 个「无人认领（0 Open PR）」高价值 PR 候选

以下全部经 2026-12-22 实查 `apache/iceberg-rust` Open Issues 与 Open PRs，**确认 0 个冲突 PR**（已自动过滤掉已有在途 PR 的 `#3847`/`#4001`/`#4034`/`#2152`/`#3977`/`#3825`）：

| 推荐序 | Issue | 类型 | 预估工作量 | 为什么强烈推荐你做 |
|---:|---|---|---:|---|
| **1（破冰首选）** | **`#3944`** | `perf(reader)` | **半天–1 天** | 极小、极干净的 `O(N*M) → O(N)` 性能修复，秒过 Review 攒首单信任 |
| **2（核心性能）** | **`#3370`** | `perf(deletes)` | **2–3 天** | 维护者在 `#2961` Review 亲自拆出的 follow-up！用 `arrow::row::RowConverter` 消灭逐行分配 |
| **3（核心性能）** | **`#3850`** | `perf(deletes)` | **2–3 天** | 同为 `#2961` 维护者拆出的 follow-up！跨 `FileScanTask` 缓存合并后的 Equality Delete 集合 |
| **4（17% 读提速）** | **`#3613`** | `perf(reader)` | **3–4 天** | 统计信息证明全文件命中时跳过 `RowFilter` 逐行计算，原型实测直接提速 **17%** |
| **5（DataFusion 缓存）** | **`#2963`** | `iceberg-datafusion` | **3–5 天** | 避免 DataFusion 优化期重复跑 `plan_files()`，等价扫描复用规划结果 |
| **6（重量级王牌）** | **`#2376`** | `feat(datafusion)` | **1–2 周** | **你的绝对主场！** 把 DataFusion 动态过滤（`DynamicFilterPhysicalExpr`）下推到 `IcebergTableScan` |

---

### 候选 1（破冰首选）：`#3944` — 消除嵌套字段 `NameMapping` 的线性查找
- **Issue 链接**：`https://github.com/apache/iceberg-rust/issues/3944`
- **大白话痛点**：之前的 PR `#3269` 把顶层字段的 `NameMapping` 查找改成了 `HashMap`（`O(1)`），但 `crates/iceberg/src/arrow/reader/projection.rs` 里遇到嵌套的 `Struct` / `List` / `Map` 子字段时，依然在 `find_mapped_field` 里用线性遍历逐个比对，宽嵌套 Schema 下复杂度退化为 `O(N × M)`。
- **大概怎么修**：递归遍历每一层 `MappedFields` 时构建/复用按名称索引的 `HashMap`（或为 `MappedFields` 增加按需索引），并补齐宽嵌套 Struct/List/Map 的单测与微基准。
- **推荐理由**：改动集中在一个文件、零架构争议、1 天内可发高质量 PR 破冰！

### 候选 2（维护者点名要的 perf）：`#3370` — 用 `arrow::row::RowConverter` 向量化 Equality Delete 探测
- **Issue 链接**：`https://github.com/apache/iceberg-rust/issues/3370`
- **大白话痛点**：当前 Equality Delete 虽然改成了哈希查找，但每来一个 `RecordBatch`，都要对每个 key 列把整列转成 `Vec<Option<Literal>>`，再逐行包装成结构体去查 HashSet——海量堆内存分配与逐行拷贝！
- **大概怎么修**：直接用 `arrow::row::RowConverter` 把 delete 侧和 data 侧的 key 列一次性编码成紧凑的连续字节行（`Rows`），用 `&[u8]` 切片直接做零分配哈希探测！
- **推荐理由**：维护者在 `#2961` Review 线程里亲自拆出来的任务，方向 100% 获认可，合入把握极高。

### 候选 3（同源 perf 连击）：`#3850` — 跨 `FileScanTask` 缓存合并后的 Equality Delete 集合
- **Issue 链接**：`https://github.com/apache/iceberg-rust/issues/3850`
- **大白话痛点**：一个扫描里 1,000 个数据文件往往共享同一组 5 个 Equality Delete File。现在 `DeleteFilter::build_equality_delete_sets` 在每个 `FileScanTask` 里都要把最大的集合 `clone` 出来再把其余 4 个 `union` 一遍——同样工作白做 1,000 遍！
- **大概怎么修**：在共享的 `DeleteFilter` / 缓存上下文里，按「排序后的 delete file ID 列表 + equality_ids」作为 Key，用 `OnceCell` / 并发缓存只合并一次，返回 `Arc<MergedEqualityDeleteSet>` 给所有引用同一组删除文件的任务复用（与你在 Sail 里做的 Broadcast Cache 思路完全一致！）。

### 候选 4（实测 17% 读提速）：`#3613` — 统计信息证明“全命中”时跳过 Parquet `RowFilter` 逐行计算
- **Issue 链接**：`https://github.com/apache/iceberg-rust/issues/3613`
- **大白话痛点**：查 `WHERE ts >= '2026-01-01' AND ts < '2026-02-01'` 时，绝大多数文件的 `[min, max]` 完全落在 1 月份内部（即**100% 的行都必然满足条件**），但 `ArrowReader` 依然给每个文件装上 Parquet `RowFilter`，把几百万行逐行算一遍表达式！原型实测跳过这个无用过滤直接让读盘提速 **17%**。
- **大概怎么修**：利用 Iceberg 已有的 `StrictMetricsEvaluator`（严格指标评估器——专门判断“统计信息是否能证明**所有行一定为真**”），对单个文件或 RowGroup 判定 `ROWS_MUST_MATCH` 时直接跳过安装对应谓词的 `RowFilter`（注意 NULL / NaN / 类型边界必须严格守住，不能误判）。

### 候选 5（DataFusion 规划加速）：`#2963` — 缓存 `iceberg-datafusion` 的等价 `plan_files()` 结果
- **Issue 链接**：`https://github.com/apache/iceberg-rust/issues/2963`
- **大白话痛点**：DataFusion 优化器在查询规划过程中可能多次调用同一张表的 `TableProvider::scan()`，每次都会重跑一遍 `plan_files()`（重读 Manifest + 绑定谓词 + 关联 Delete File）。
- **大概怎么修**：在 `IcebergTableProvider` 内按 `(snapshot_id, projection, filters, limit)` 做轻量并发缓存（注意 `limit` / 过滤器顺序归一化与内存上限）。

### 候选 6（重量级王牌 · 你的最强主场）：`#2376` — DataFusion 运行时动态过滤（Dynamic Filter）下推到 `IcebergTableScan`
- **Issue 链接**：`https://github.com/apache/iceberg-rust/issues/2376`
- **大白话痛点**：在 DataFusion 里跑 TPC-H `lineitem ⋈ part` 时，`HashJoinExec` Build 侧生成的运行时动态过滤器（`DynamicFilterPhysicalExpr`）传不到 `IcebergTableScan`，导致 60 亿行 `lineitem` 无法裁剪 RowGroup 和跳过无关页。
- **大概怎么修**：给 `IcebergTableScan` 实现 DataFusion 56 的 `gather_filters_for_pushdown` / `handle_child_pushdown_result`，把 `DynamicFilterPhysicalExpr` 透传到 `ArrowReader` / Parquet `RowFilter` 与 RowGroup 裁剪器中！
- **推荐理由**：你刚刚在 Sail 上把这套机制打穿，直接降维打击，做成后就是你在 `apache/iceberg-rust` 的代表作！

---

## 第三章：推荐推进节奏
1. **第 1 周（速通破冰）**：先把 **`#3944`**（半天）和 **`#3370`**（2–3 天）发出去，迅速拿 2 个高质量 perf Merge；
2. **第 2 周（顺手连击）**：趁热把同模块的 **`#3850`** 和 **`#3613`**（17% 读提速）拿下；
3. **第 3–4 周（亮出王牌）**：发 **`#2376`**（DataFusion Dynamic Filter 下推）或 **`#2963`**，直接建立 `iceberg-datafusion` 领域的核心影响力！
