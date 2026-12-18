# 01 三层元数据树、不可变快照与乐观并发写入：如何在 S3 上凭空变出 ACID 事务

## 一、前置背景知识（零门槛）

如果你习惯了 MySQL 或 PostgreSQL，会觉得 **ACID 事务** 和 **快照隔离** 是理所当然的：应用开一个 `BEGIN`，写 100 行数据，执行 `COMMIT`，之后其他连接要么看到全部 100 行，要么 1 行都看不到；正在跑的慢报表查询也不会被新写入干扰。

但在云对象存储（S3 / GCS / OSS）上，传统数据库赖以生存的三大底座——**原地覆写的数据页、预写日志（WAL）、单机或共识协议锁管理器**——全都不存在。对象存储只有极简的语义：

- **单对象不可变**：只能完整上传一个新对象，不能打开一个 512 MiB 文件原地改写中间几字节；
- **无跨对象原子性**：S3 保证单次 `PutObject` 要么完整成功、要么失败，但绝不保证“同时上传 20 个 Parquet 文件一起生效”。

那么，Apache Iceberg 究竟靠什么魔术，在如此简陋的底座上实现了数据库级的 **ACID 事务**、**多版本并发控制（MVCC）**、**快照隔离（Snapshot Isolation）** 和 **毫秒级时间旅行（Time Travel）**？

答案脱胎于 **Git** 与 **持久化数据结构（Persistent Data Structures）** 的经典思想：

> **所有文件和元数据节点一经写盘永不修改（Immutable）；每次写事务只在后台静默写出新增的数据文件和少量新元数据节点，并复用未变更的历史子树；最后，仅仅通过一次原子的单指针切换（Compare-And-Swap，简称 CAS），让整张表瞬间从旧版本跳变到新版本。**

把 Iceberg 想象成对象存储上的 Git：
- 你往仓库里提交代码时，Git 绝不会覆盖历史 commit 的 blob（文件内容对象）和 tree（目录树对象），而是写出新的 blob/tree，最后原子移动 `refs/heads/main` 指针；
- 正在 `git checkout` 旧提交的人完全不受影响，因为旧提交指向的所有对象纹丝不动；
- 如果两个同事同时 `git push`，后推的人会被服务器拒绝（Non-Fast-Forward，非快进冲突，表示远端已有新提交），拉取最新提交重新变基（Rebase）后再推一次即可。

这就是 Iceberg **乐观并发控制（OCC）+ 不可变元数据树** 的灵魂。

### 为什么三种文件格式缺一不可：JSON vs Avro vs Parquet

很多初学者第一次翻开 Iceberg 表的 S3 目录，会疑惑：“为什么一张表同时用了 JSON、Avro 和 Parquet 三种格式，不能全用 JSON 或全用 Parquet 吗？”

因为三种格式针对的是截然不同的数据规模和读写模式：

| 层级 | 格式 | 典型大小 | 读写模式 | 为什么选它？ |
| :--- | :--- | :--- | :--- | :--- |
| **TableMetadata** | **JSON**（可选 Gzip 压缩） | 几 KB – 数 MB | 每次加载表读 1 个文件，人类/跨语言调试频繁 | 极易被任意语言与 HTTP REST Catalog 服务端解析，结构清晰、可读性好 |
| **ManifestList / ManifestFile** | **Avro**（二进制行式） | 几十 KB – 几 MB | 顺序流式全量读取每条文件记录 | 比 JSON 紧凑 5–10 倍、解析速度快一个数量级；相比列式 Parquet，它极适合按行流式读取“路径 + 分区 + 统计”记录，且自带 Schema 支持演进 |
| **DataFile / DeleteFile** | **Parquet**（二进制列式） | 128 MiB – 512 MiB | 只读查询涉及的少数列（列裁剪）+ 压缩存储 | 列式编码（字典/RLE 游程编码/Zstd 现代压缩算法）带来 5–15 倍压缩比，支持 Row Group（行组）/ Page Index（页级索引）/ Bloom Filter 内部裁剪 |

---

## 二、现有方案的痛点与竞品对比

为了在对象存储上精确追踪一张百万文件大表的状态，业界主要有三条技术路线：

1. **Hive 目录扫描模式**：不维护文件清单，每次查询现场调用 S3 `LIST` 扫目录。结果是无事务、慢如蜗牛、并发读写必然互相踩踏。
2. **Delta Lake 线性事务日志模式**：维护 `_delta_log/00000000000000000000.json`、`00000000000000000001.json`（20 位补零编号）递增日志，记录每次提交“增删了哪些文件”，每 10 次提交合并写出一份全量 Parquet Checkpoint。
   - **优点**：实现简洁，小表与中小规模写入上手极快；
   - **瓶颈**：当表拥有 100 万个数据文件且高频提交时，每次生成 Checkpoint 都需要重写覆盖大量活跃文件状态，元数据写放大随文件总数线性增长。
3. **Apache Iceberg 三层不可变元数据树（外加底层数据文件）**：把表状态拆成 **三层元数据（TableMetadata -> ManifestList -> ManifestFile）+ 数据层（DataFile / DeleteFile）**。
   - **核心优势**：假设表里有 100 万个数据文件，均匀分布在 200 个 Manifest File 里（每个约 5,000 条记录）。当你新追加 10 个 Parquet 文件时，**完全不需要碰那 200 个历史 Manifest**，只需写出 1 个仅含 10 条记录的新 Manifest（几 KB）、1 个包含 201 条指针的新 ManifestList（约 50 KB）和新的 `metadata.json`——元数据写放大**与底层数据文件总数彻底解耦**（仅与活跃 Manifest 数量及未过期快照数量线性相关）！

```text
  [Catalog 指针] "orders" ─► v2.metadata.json (最新表元数据)
                                    │
             ┌──────────────────────┴──────────────────────┐
             ▼                                             ▼
    Snapshot S1 (seq=1)                           Snapshot S2 (seq=2)
             │                                             │
             ▼                                             ▼
    ManifestList L1                               ManifestList L2
    ├─ M1 (2026-01)                               ├─ M1 (直接复用!)
    └─ M2 (2026-02)                               ├─ M2 (直接复用!)
                                                  └─ M3 (本次新增)
                                                        │
                                                        ▼
                                                  ManifestFile M3
                                                  ├─ part-01.parquet
                                                  └─ part-02.parquet
```

---

## 三、核心数据结构深潜（直接看透内部实现）

不需要翻开几万行 Rust 源码，下面把 `iceberg-rust`（`v0.10.1`）中支撑三层元数据树的四个核心结构体彻底拆解清楚。每一个字段的存在，背后都有一条硬核的工程理由。

### 3.1 顶层总档案：`TableMetadata`

每张表在某一版本的全局定义，全部保存在 `vN.metadata.json` 中，对应 `iceberg-rust` 的 `TableMetadata` 结构体：

| 核心字段 | 类型 / 语义 | 工程作用 |
| :--- | :--- | :--- |
| `format_version` | `V1` / `V2` / `V3` | 决定启用的协议能力：V1 为基础分析表，V2 引入 `sequence_number` 与 MoR Delete Files，V3 引入 Deletion Vector、Row Lineage（行级血缘，为每行赋予全局唯一稳定 ID）与默认值 |
| `table_uuid` | `Uuid`（全局唯一标识） | 表的全局唯一身份。防止“表被删后重建同名表”导致旧客户端误写 |
| `location` | `String` | 表根存储 URI（统一资源定位路径，如 `s3://bucket/warehouse/db/orders`） |
| `last_sequence_number` | `i64` | 表级序列号高水位（V2+ 每次提交递增；V1 恒为 0）。具体某条 Delete 能否作用于某数据文件，由各自 `ManifestEntry` 上的数据序列号判定 |
| `last_updated_ms` | `i64` | 元数据最后更新的毫秒时间戳 |
| `last_column_id` / `last_partition_id` | `i32` / `i32` | 已分配的最大列 ID 与分区字段 ID，新增时严格递增、永不复用 |
| `schemas` / `current_schema_id` | `HashMap<i32, SchemaRef>` / `i32` | **保留所有历史版本 Schema**！旧快照和历史文件仍需按各自 `schema_id` 解码 |
| `partition_specs` / `default_spec` | `HashMap<i32, PartitionSpecRef>` / `PartitionSpecRef` | **保留所有历史分区规范**！支持分区策略原地演进而不重写旧数据 |
| `sort_orders` / `default_sort_order_id` | `HashMap<i64, SortOrderRef>` / `i64` | 历史与默认的表级排序规范（写入端排序提示） |
| `current_snapshot_id` / `snapshots` | `Option<i64>` / `HashMap<i64, SnapshotRef>` | 当前 `main` 分支快照指针，以及所有尚未过期的历史快照集合 |
| `snapshot_log` / `metadata_log` | `Vec<SnapshotLog>` / `Vec<MetadataLog>` | 记录每次快照切换的时间戳，用于 `AS OF TIMESTAMP` 时间旅行和旧元数据垃圾回收 |
| `refs` | `HashMap<String, SnapshotReference>` | Git 风格的分支（Branch）与标签（Tag）引用表，默认包含 `"main"` |
| `properties` | `HashMap<String, String>` | 表级配置（如 `commit.retry.*`、`write.parquet.*`、`history.expire.*`） |
| `statistics` / `partition_statistics` / `encryption_keys` / `next_row_id` | 统计 / 加密 / V3 行血缘 | 指向 Puffin（Iceberg 专用的二进制统计与索引容器文件）表统计与分区统计文件、表加密密钥，以及 V3 行级血缘（Row Lineage）自增 ID |

### 3.2 快照节点：`Snapshot`

每次成功提交数据变更，都会在 `TableMetadata.snapshots` 里追加一个不可变的 `Snapshot`：

- `snapshot_id: i64`：表内唯一的快照编号；
- `parent_snapshot_id: Option<i64>`：指向上一个快照，串联成完整的快照血缘链（首个快照为 `None`）；
- `sequence_number: i64`：本次提交拿到的单调递增序列号（V1 表固定为 `0`）；
- `timestamp_ms: i64`：快照生成的毫秒时间戳；
- `manifest_list: String`：指向该快照专属 `ManifestList` Avro 文件的完整路径；
- `summary: Summary`：包含操作类型（`Append` / `Replace` / `Overwrite` / `Delete`）及本次增删文件数、行数、字节数等摘要；
- `schema_id: Option<SchemaId>`：写入该快照时生效的 Schema ID；
- `row_range: Option<SnapshotRowRange>`：V3 行级血缘范围。值得一提的是，`iceberg-rust` 刻意把规范里的 `first_row_id` 和 `added_rows` 打包进一个 `Option<SnapshotRowRange>`，在编译期彻底杜绝了“一个有值、另一个为空”的非法状态。

### 3.3 目录索引条目：`ManifestFile`（存储在 ManifestList 中）

顺着 `Snapshot.manifest_list` 读入 Avro 文件，里面是一组 `ManifestFile` 记录，每条记录代表一个底层 Manifest 文件的“浓缩名片”：

- `manifest_path` / `manifest_length`：Manifest Avro 文件的路径与字节大小；
- `partition_spec_id`：该 Manifest 记录的文件所使用的分区规范编号；
- `content: ManifestContentType`：明确区分该 Manifest 追踪的是 **数据文件（`Data = 0`）** 还是 **删除文件（`Deletes = 1`）**；
- `sequence_number` / `min_sequence_number` / `added_snapshot_id`：该 Manifest 在写出 ManifestList 时分配的提交序列号、其中所有存活文件的最小数据序列号，以及添加它的快照 ID；
- `added_files_count` / `existing_files_count` / `deleted_files_count`（及对应的行数统计）：当表不存在活跃 Delete 文件时，无需打开 Manifest 即可秒级回答 `COUNT(*)` 类元数据汇总；
- `partitions: Option<Vec<FieldSummary>>`：**第一级裁剪的核武器**！记录该 Manifest 中所有文件的分区字段下界（`lower_bound`）、上界（`upper_bound`）、是否含 `null` 与 `NaN`（浮点数“非数字”特殊值）。扫描时如果分区范围不相交，连这个 Manifest 文件本身都不用下载；
- `key_metadata` / `first_row_id`：分别用于加密 Manifest 密钥元数据与 V3 行级血缘。

### 3.4 文件清单条目：`ManifestEntry` 与 `DataFile`（存储在 ManifestFile 中）

打开通过第一级裁剪的 Manifest Avro 文件，里面是一条条 `ManifestEntry`：

- `status: ManifestStatus`：标记文件在本次 Manifest 中的生命周期状态——`Added(1)`（本快照新加）、`Existing(0)`（继承自旧快照的存活文件）、`Deleted(2)`（本快照逻辑删除，供增量读取和快照过期清理追踪）；
- `snapshot_id: Option<i64>`、`sequence_number: Option<i64>`（数据序列号）与 `file_sequence_number: Option<i64>`（文件序列号）：
  - **数据序列号 vs 文件序列号**：前者代表文件内数据的逻辑生效时间（Compaction 重写时必须继承旧基文件的起始数据序列号，防止并发 Equality Delete 失效，详见第 04 章），后者代表物理文件被加入表的时刻；
  - **继承机制（`inherit_data`）**：当写入器在提交前写出新 Manifest 时，还不知道最终 CAS 成功时的 `snapshot_id` 和 `sequence_number`。规范允许状态为 **`Added`** 的条目将这两个字段留空（`None`），读取时直接从父级 `ManifestFile`（在写出 ManifestList 时赋值）继承——这使得 OCC 冲突重试时，已写好的 Manifest 文件无需重写即可直接复用！
- `data_file: DataFile`：真正的文件档案，包含：
  - `content`（`Data` / `PositionDeletes` / `EqualityDeletes`）、`file_path`、`file_format`、`partition`（精确分区元组）；
  - `record_count`、`file_size_in_bytes`（读取 Parquet Footer 时直接拿它算偏移，省去一次 S3 `HEAD` 请求）；
  - `column_sizes`、`value_counts`、`null_value_counts`、`nan_value_counts`、`lower_bounds`、`upper_bounds`：**全部以 `column_id`（即 Field ID）为 Key 的列级统计映射**，这是第二级文件裁剪的直接依据；
  - `split_offsets`（Parquet Row Group 偏移）、`equality_ids`（等值删除主键列 ID）、`sort_order_id`，以及 V3 删除向量专用的 `referenced_data_file`、`content_offset`、`content_size_in_bytes` 与 `first_row_id`。

---

## 四、写入管线与 OCC 乐观并发提交全链路追踪

理解了数据结构后，我们把一次完整的“数据写入 -> 原子提交 -> 冲突重试”全过程串起来。在 `iceberg-rust` 中，写路径清晰解耦为两个阶段：**无状态的四层文件写出管线**，和 **带重试状态的事务提交引擎**。

### 4.1 四层可组合的 Writer 架构

业务写入场景千差万别：有的表不分区，有的批处理输入已按分区排好序，有的流式输入完全乱序，有的还要写 Delete 文件。`iceberg-rust` 没有写一个臃肿的巨型 `TableWriter`，而是用泛型 Trait 搭出了四层正交积木：

```text
  [第 4 层：分区路由层 PartitioningWriter]
   ├── UnpartitionedWriter (未分区表，直接透传)
   ├── ClusteredWriter     (输入按分区排序：仅 1 个活跃 Writer)
   └── FanoutWriter        (乱序流：HashMap<Struct, Writer>)
            │
            ▼
  [第 3 层：逻辑文件层 IcebergWriter]
   ├── DataFileWriter           (标记 DataContentType::Data)
   ├── PositionDeleteFileWriter (写出位置删除文件)
   └── EqualityDeleteFileWriter (写出等值删除文件)
            │
            ▼
  [第 2 层：滚动切分层 RollingFileWriter]
   └── 超 write.target-file-size-bytes (默认 512 MiB) 自动滚动切分
            │
            ▼
  [第 1 层：物理格式层 FileWriter]
   └── ParquetWriter (封装 AsyncArrowWriter；应用 write.parquet.*；
                      关闭时从 Footer 提取 Min/Max/Null/NaN 统计)
```

两个工程选型细节值得牢记：
- **`ClusteredWriter` vs `FanoutWriter`**：在批处理（例如 DataFusion 写入前加按分区键排序）中，使用 `ClusteredWriter` 可让任意时刻内存里只保留 1 个 Parquet 写入缓冲区（`parquet_writer` 会读取 `write.parquet.row-group-size-bytes`，默认 128 MiB），显著降低 OOM 风险；而在乱序流写入时无法等待全局排序，则使用 `FanoutWriter`（注：表属性 `write.datafusion.fanout.enabled` 默认 `true`，供 DataFusion 写入路径读取切换，核心库 Writer 需调用方显式构造），代价是内存占用与同时活跃的分区数成正比。
- **统计信息在写盘瞬间零额外 IO 采集**：`ParquetWriter` 在 `close()` 时直接从刚生成的 `ParquetMetaData` 提取每列的 `lower_bounds` / `upper_bounds` / `null_value_counts` / `column_sizes`，配合 `NanValueCountVisitor` 统计浮点 `NaN`，直接装进 `DataFile`。**整个数据写出阶段完全不碰 Catalog，哪怕进程突然崩溃，表元数据毫发无损。**

### 4.2 `Transaction`、`TableCommit` 与 OCC 原子提交协议

拿到写入器返回的 `Vec<DataFile>` 后，进入事务提交阶段。`Transaction` 允许在**单次原子提交中串联多个 Action**（`iceberg-rust` v0.10.1 已原生支持 `fast_append()`、`update_schema()`、`update_table_properties()`、`update_location()`、`update_statistics()`、`replace_sort_order()`、`upgrade_table_version()` 与 `expire_snapshots()`）。

不同 Catalog 在接口层都接收统一的 `TableCommit`，但底层**谁写 `metadata.json`、原子性从哪来**截然不同：
- **REST Catalog**：客户端只通过 HTTP `POST` 发送 `requirements + updates`，**由服务端校验断言、写出新 `metadata.json` 并原子切换指针**；
- **Glue / SQL / S3Tables / Memory**：**由客户端先将新 `metadata.json` 写到对象存储**，再向后端发起条件指针更新（Glue `VersionId`、SQL `UPDATE ... WHERE metadata_location = old`、S3 Tables `version_token`）；注：`iceberg-rust` v0.10.1 中 `HmsCatalog::update_table` 尚未实现（返回 `FeatureUnsupported`）。

`TableCommit` 由两大声明式列表组成：

- **`requirements: Vec<TableRequirement>`（CAS 的 “Compare”）**：前置断言列表，任一不满足则拒绝提交。最核心的包括：
  - `UuidMatch`：校验表 UUID，防止删表重建同名表；
  - `RefSnapshotIdMatch { r#ref: "main", snapshot_id: S1 }`：断言 `main` 分支仍停留在 `S1`（检测并发写入冲突的哨兵）；
  - `CurrentSchemaIdMatch` / `LastAssignedFieldIdMatch` / `DefaultSpecIdMatch`：防止 Schema 或分区并发演进竞态。
- **`updates: Vec<TableUpdate>`（CAS 的 “Swap”）**：按序应用的声明式变更列表，例如 `AddSnapshot(S2)` + `SetSnapshotRef("main" -> S2)`。

### 4.3 一步步追踪并发冲突与指数退避重试

假设 Writer A 和 Writer B 同时读取了快照 `S1`（`v1.metadata.json`），各自向 S3 写完了一批新的 Parquet 文件：

```text
  Writer A (S1)       Catalog (当前=S1)       Writer B (S1)
    │                        │                      │
    ├─ 1. 写 Parquet+M_A+L_A │                      ├─ 1. 写 Parquet+M_B
    │     (对外不可见)        │                      │     +L_B (不可见)
    ├─ 2. POST TableCommit   │                      │
    │     req: main==S1 ────►│                      │
    │     upd: AddSnap(S2)   ├─ main==S1? 通过!      │
    │                        ├─ 原子切 main -> S2   │
    │  ◄── 3. 200 OK (S2) ───┤                      │
    │                        │ ◄── 2. POST Commit ──┤
    │                        │     req: main==S1    │
    │                        ├─ 失败!(当前已是 S2)   │
    │                        ├── 3. 409 Conflict ──►│ (retryable)
    │                        │                      ├─ 4. 指数退避
    │                        │                      ├─ 5. load=S2
    │                        │                      ├─ 6. 复用 M_B
    │                        │                      │     重写 L_B'
    │                        │ ◄── 7. 重新 POST ────┤
    │                        │     req: main==S2    │
    │                        ├─ 通过! 切 main -> S3 │
    │                        ├── 8. 200 OK (S3) ───►│
```

仔细看第 6 步，这正是 `iceberg-rust` 里 `TransactionAction::State` 设计的精妙之处：
- **不需要重算也不需要重新上传 Parquet 数据文件**；
- **甚至连新写的 Manifest File `M_B` 都不需要重写**！因为 `FastAppendAction` 的重试状态 `State` 缓存了已写出的 `M_B`（且里面条目的 `snapshot_id` 与 `sequence_number` 留空以等待继承），重试时只需要读取 `S2` 的 ManifestList，把 `M_B` 追加进去生成一个几十 KB 的新 ManifestList `L_B'`，把断言更新为 `main == S2`，再次发起 CAS 即可毫秒级成功！

`iceberg-rust` 使用 `backon`（Rust 异步重试与退避库）实现带随机抖动（Jitter）的指数退避重试，参数直接由表属性控制：

| 表属性名 | 默认值 | 含义与作用 |
| :--- | :--- | :--- |
| `commit.retry.num-retries` | `4` | 遇到可重试冲突（如 REST `409 Conflict`）时的最大重试次数（含首次提交共最多 **5 次尝试**，退避序列约 `100 -> 200 -> 400 -> 800 ms` 叠加随机抖动） |
| `commit.retry.min-wait-ms` | `100`（100 ms） | 首次重试的最小等待间隔 |
| `commit.retry.max-wait-ms` | `60000`（1 分钟） | 退避间隔上限，防止单次睡眠过久 |
| `commit.retry.total-timeout-ms` | `1800000`（30 分钟） | 整个提交重试循环的总超时阈值 |

> **关键细节 1：多 Action 事务的 `merge_requirements` 去重**
> 如果一个事务串联了两次 `fast_append()`，两次动作都会生成对 `main` 分支的 `RefSnapshotIdMatch` 断言。Catalog 校验的是提交前表的**初始基线状态**，因此 `Transaction::merge_requirements` 对同一目标（如同一个 `main` 分支）只保留**第一条**基线断言（`main == S1`），避免第二个动作基于事务本地中间态生成的断言导致必败冲突。
>
> **关键细节 2：超越简单追加的冲突校验与“未知提交状态”**
> - **Append vs Overwrite/Delete 冲突校验**：纯 `FastAppend` 彼此无写写冲突，遇 `409` 可安全基于最新快照重试；但 `Overwrite` / `Delete` / `Merge` 必须按表的隔离级别（默认 `serializable` 可串行化隔离，或 `snapshot` 快照隔离）重校验期间并发快照是否改动了重叠数据，以防写偏斜（Write Skew）。
> - **提交超时 / 5xx（HTTP 服务端错误，如 `CommitStateUnknown`）**：若提交请求因网络超时或服务端 `500/502/504` 返回未知状态，客户端 **严禁删除刚写的 Parquet 文件，也不可盲目重试**（服务端可能已提交成功），而应重新 `load_table` 确认目标快照是否已落盘；真正失败废弃的中间 `L_B` 等文件由后台孤儿文件清理任务回收。

---

## 五、不可变快照的三大杀手级副产品

因为每一代快照及其指向的所有文件都不可变，Iceberg 几乎“免费”获得了三项传统数据湖梦寐以求的企业级能力：

### 5.1 毫秒级时间旅行（Time Travel）与 PB 级瞬时回滚

- **时间旅行**：通过 `table.scan().snapshot_id(S1)` 或按时间戳定位历史快照（遍历 `snapshot_log` 找到小于等于目标时间的最新快照），你可以随时重现“昨天凌晨 02:00 财务结账那一刻的精确表视图”，用于模型训练可复现性审计或线上 Bug 排查。
- **瞬时回滚（Rollback）**：如果某个上线脚本写坏了 10 TB 数据，传统数仓只能从备份恢复数小时；在 Iceberg 里，只需把 `main` 分支的 `SnapshotReference` 指针原子拨回上一个健康快照 `S_prev`，**无需拷贝或删除 1 字节数据，毫秒级完成 PB 级大表回滚**！

### 5.2 Git 风格的分支（Branch）、标签（Tag）与 WAP 质量门禁

借助 `TableMetadata.refs`，Iceberg 支持零拷贝的分支与标签：
- **Tag（标签）**：给月度财务封账快照或年度审计快照打一个 `tag = "fy2026_q1"`，并配置独立的长保留期，即使主分支滚动清理日常快照，该标签指向的数据文件也会被垃圾回收器安全保护。
- **Branch（分支）与 WAP（Write-Audit-Publish）模式**：
  1. **Write**：离线 ETL 任务不直接往 `main` 分支写，而是拉出一个临时分支 `audit_20260601` 写入今日数据（注：`iceberg-rust` v0.10.1 的 `fast_append` 目前默认写入 `main` 分支，多分支 WAP 写入需配合 Spark/Flink 等支持分支提交的引擎）；
  2. **Audit**：数据质量引擎在 `audit_20260601` 上运行完整性校验（行数波动、主键唯一性、空值率检查），此时线上 BI 报表读 `main` 完全不受影响；
  3. **Publish**：校验通过后，若 `main` 仍是 `audit_20260601` 的祖先，可原子 Fast-Forward（快进合并，直接前移主分支指针）到主分支（否则需 Cherry-pick 遴选单个快照变更或重校验）；若校验失败，直接丢弃分支即可，脏数据永远不会流入生产！每个分支/标签均可独立配置 `max-ref-age-ms`、`min-snapshots-to-keep` 与 `max-snapshot-age-ms` 保留策略。

### 5.3 读不阻塞写、写不阻塞读的快照隔离

正在扫描快照 `S1` 的 30 分钟长查询，只读 `S1` 引用的不可变 Manifest 与 Parquet；期间并发的 Flink 任务可以毫无阻塞地推进到 `S2`、`S3`、`S4`。读写彻底无锁隔离，既没有脏读（Dirty Read），也没有不可重复读（Non-Repeatable Read）。

---

## 六、性能收益与适用边界

### 核心收益

- **写临界区被压缩到毫秒级**：即便数据写入持续 30 分钟、上传了 50 GB Parquet，真正的并发临界区也只有最后那一次几 KB 的 Catalog CAS 请求。
- **元数据增量复用**：无论表有 1 万还是 100 万个数据文件，`FastAppend` 每次提交只写 1 个新 Manifest、1 个新 ManifestList 和 1 个新 `metadata.json`，元数据写入量与底层数据文件总数无关（仅与活跃 Manifest 数和未过期快照数线性相关）。

### 适用边界与避坑提醒

1. **必须定期运行快照过期（`ExpireSnapshots`）与孤儿文件清理（`RemoveOrphanFiles`）**
   不可变快照的代价是旧文件不会自动消失。如果每分钟提交 1 次且从不清理，一个月就会累积 43,200 个快照——不仅 `metadata.json` 会膨胀到几十 MB 拖慢每次 `load_table()`，而且一旦表存在覆盖写（Overwrite）、删除或 Compaction，被替换掉的旧数据文件因仍被老快照引用而无法物理回收，导致 S3 存储费持续攀升。生产环境必须定期调度 `ExpireSnapshotsAction`（默认保留 `history.expire.max-snapshot-age-ms = 5 天`、`history.expire.min-snapshots-to-keep = 1`），并配合 `write.metadata.previous-versions-max`（默认 `100`）与 `write.metadata.delete-after-commit.enabled`（默认 `false`）清理历史 `metadata.json`，再用 Spark 等维护引擎按安全窗口清理崩溃任务留下的孤儿 Parquet 文件。
2. **高并发写入的 CAS 冲突风暴**
   虽然无冲突的 `Append` 可以自动重试，但如果 50 个任务每秒都在同时往同一张表提交，默认 4 次重试很快会被打穿。遇到此类场景，应当适当调大 `commit.retry.num-retries`（例如 10–20），更重要的是拉长微批提交间隔（例如从 1 秒聚合到 30–60 秒），或者在上游汇聚后再批量提交。
3. **`FastAppend` 累积的 Manifest 碎片**
   Java 版 Iceberg 默认使用 `MergeAppend`（`commit.manifest-merge.enabled = true`，当小 Manifest 数达到 `commit.manifest.min-count-to-merge = 100` 时自动合并），而 `iceberg-rust` v0.10.1 目前仅提供 `FastAppendAction`（每次都追加 1 个新 Manifest 而不合并旧 Manifest）。持续几千次后，ManifestList 里会挂着几千个微型 Manifest，拖慢扫描规划，必须定期通过 Spark 等维护任务执行 **Manifest Rewrite**（合并为约 8 MiB 的健康 Manifest），详见第 06 章。

下一章，我们将聚焦元数据树中另外两项彻底超越 Hive 的王牌设计：**隐藏分区（Hidden Partitioning）** 与 **基于全局唯一 Field ID 的 Schema 演进**。
