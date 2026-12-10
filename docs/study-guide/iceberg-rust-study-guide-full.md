# Apache Iceberg-rust 原理与源码导读（完整单页版）

> 本文件由分章文档自动汇总，方便在 GitHub 浏览器中一页到底连续阅读。需要离线或 Kindle 阅读可下载 [iceberg-rust-study-guide-zh-CN.epub](iceberg-rust-study-guide-zh-CN.epub)。

## 目录

- [Apache Iceberg-rust 深度解析指南](#part-0)
- [第 1 章：Iceberg 表规范与三级元数据树](#part-1)
- [第 2 章：Catalog、FileIO 与 OpenDAL 抽象](#part-2)
- [第 3 章：表扫描、两级裁剪与 Merge-on-Read 删除文件](#part-3)
- [第 4 章：写入器、事务 API 与乐观并发控制](#part-4)
- [第 5 章：DataFusion 集成边界、生态权衡与 Rust 设计启示](#part-5)
- [术语表（Glossary）](#part-6)

---

<a id="part-0"></a>

## Apache Iceberg-rust 深度解析指南

> 基于 `apache/iceberg-rust` 源码（`v0.10.1`，commit `70d169c`，Rust Edition 2024）编写。所有架构分析、文件路径、行号与代码片段均逐行核对自本地克隆仓库。

## 为什么是 Apache Iceberg？

过去十年，大数据架构经历了从“数仓（Data Warehouse）与数据湖（Data Lake）割裂”走向“湖仓一体（Lakehouse）”的演进。在对象存储（S3、GCS、OSS、ADLS）成为事实上的低成本海量存储底座之后，传统的 Hive 表格式暴露出越来越多的结构性痛点：目录即分区的模式导致 `LIST` 操作极其缓慢、无法提供跨文件的 ACID 事务保证、修改列或变更分区方案往往意味着整表重写、多引擎并发读写极易产生脏读或文件丢失。

**Apache Iceberg** 正是为了解决这些问题而生的开放表格式（Open Table Format）。它不绑定任何计算引擎，也不取代 Parquet、ORC、Avro 等底层文件格式，而是在对象存储与计算引擎（Spark、DataFusion、Flink、Trino、DuckDB 等）之间插入了一层**不可变、树状组织的元数据层**：

- **ACID 事务与快照隔离（Snapshot Isolation）**：每次写入通过原子替换元数据指针生成新快照，读写互不阻塞，支持时间旅行（Time Travel）与回滚。
- **隐藏分区（Hidden Partitioning）与分区演进**：查询只需写业务列过滤条件，引擎自动推导分区裁剪谓词；分区策略可以原地演进，无需重写历史数据。
- **基于 Field ID 的 Schema 演进**：列的新增、删除、重命名、类型拓宽（如 `int -> long`）全部通过全局唯一 `field_id` 追踪，彻底告别按列名或位置匹配导致的错位风险。
- **多引擎共享同一份数据**：无论是用 Flink 实时写入、Spark 离线加工，还是用 DataFusion / Trino 交互式查询，所有引擎都遵循同一套表规范，读写同一份 Parquet 文件。

而 **Apache Iceberg-rust**（`iceberg-rust`）则是 Apache 官方维护的 Rust 原生实现。借助 Rust 的零成本抽象、无 GC 内存管理、强类型系统以及 Arrow / Parquet / OpenDAL 生态，它正在成为新一代原生数据引擎（DataFusion、RisingWave、StarRocks、PyIceberg 底层加速等）接入 Iceberg 生态的核心基石。

---

## 本系列阅读路线图

本指南采用**“先讲透原理，再逐行导读核心源码”**的结构，共 5 篇正文章节 + 1 份术语表，建议按顺序阅读：

| 章节 | 文件 | 核心主题 | 适合解决什么问题 |
| --- | --- | --- | --- |
| 第 1 章 | [01-iceberg-table-spec-and-metadata-tree.md](./01-iceberg-table-spec-and-metadata-tree.md) | 表规范与三级元数据树 | 理解 Hive 表的缺陷、Iceberg 元数据树结构、Field ID 与隐藏分区 |
| 第 2 章 | [02-catalog-io-and-opendal-abstraction.md](./02-catalog-io-and-opendal-abstraction.md) | Catalog、FileIO 与 OpenDAL 抽象 | 理解 Catalog 职责、OpenDAL 存储适配、原子提交协议（CAS） |
| 第 3 章 | [03-table-scan-manifest-pruning-and-delete-files.md](./03-table-scan-manifest-pruning-and-delete-files.md) | 表扫描、两级裁剪与 Delete Files | 理解 `plan_files()` 如何跳过 99% 无关文件、Arrow 流式读取与 MoR 合并删除 |
| 第 4 章 | [04-writer-transactions-and-optimistic-concurrency.md](./04-writer-transactions-and-optimistic-concurrency.md) | 写入器、事务 API 与乐观并发控制 | 理解分层 Writer 组合设计、`Transaction` 重试循环与并发冲突解决 |
| 第 5 章 | [05-datafusion-integration-and-lessons-learned.md](./05-datafusion-integration-and-lessons-learned.md) | DataFusion 集成边界与架构启示 | 理解引擎集成边界、Iceberg 与 Delta Lake 权衡、Rust API 设计经验 |
| 附录 | [glossary.md](./glossary.md) | 湖仓与 Rust 术语表 | 快速查阅 Snapshot、Manifest、MoR/CoW、OCC、OpenDAL 等核心概念 |

---

## Workspace Crate 布局全景

打开仓库根目录的 `Cargo.toml`（`Cargo.toml:18-29`），可以看到 `iceberg-rust` 采用清晰的多 Crate Workspace 结构，将核心表规范、Catalog 实现、对象存储后端、缓存扩展与语言绑定彻底解耦：

| Crate 路径 | Crate 名称 | 核心职责 |
| --- | --- | --- |
| `crates/iceberg` | `iceberg` | 核心库：表规范（`spec`）、表达式与裁剪（`expr`）、扫描（`scan`）、Arrow 读取（`arrow`）、写入器（`writer`）、事务（`transaction`）、内存 Catalog 与 `FileIO` 抽象 |
| `crates/storage/opendal` | `iceberg-storage-opendal` | 基于 Apache OpenDAL 的 `Storage` / `StorageFactory` 实现，统一对接 S3、GCS、OSS、ADLS、HDFS、HuggingFace、本地文件与内存存储 |
| `crates/catalog/rest` | `iceberg-catalog-rest` | Iceberg REST Catalog 客户端实现（支持 OAuth2、AWS SigV4 与会话上下文） |
| `crates/catalog/glue` | `iceberg-catalog-glue` | AWS Glue Catalog 实现 |
| `crates/catalog/hms` | `iceberg-catalog-hms` | Apache Hive Metastore（Thrift）Catalog 实现 |
| `crates/catalog/sql` | `iceberg-catalog-sql` | 基于 `sqlx` 的关系型数据库 Catalog 实现（SQLite / PostgreSQL 等） |
| `crates/catalog/s3tables` | `iceberg-catalog-s3tables` | AWS S3 Tables 专用 Catalog 实现 |
| `crates/catalog/loader` | `iceberg-catalog-loader` | 按配置动态加载不同 Catalog 的统一入口与兼容测试套件 |
| `crates/integrations/cache-moka` | `iceberg-cache-moka` | 基于 `moka` 的 Manifest / ManifestList 内存缓存实现 |
| `crates/property-macro` | `iceberg-property-macro` | 表属性解析过程宏（`#[derive(Properties)]`） |
| `bindings/python` | Python 绑定 | 基于 PyO3 的 Python 扩展绑定 |

### 核心 `crates/iceberg/src/` 模块地图

```text
crates/iceberg/src/
├── spec/          # 表规范数据结构：TableMetadata, Snapshot, ManifestList, Manifest, DataFile, Schema, PartitionSpec
├── catalog/       # Catalog / SessionCatalog trait, TableCommit, TableRequirement, TableUpdate, MemoryCatalog
├── io/            # FileIO, Storage / StorageFactory trait, ObjectCache, 本地/内存内置存储
├── expr/          # 逻辑/绑定谓词表达式，以及用于 Manifest/Metrics/RowGroup/BloomFilter 裁剪的 Visitor
├── scan/          # TableScan, TableScanBuilder, PlanContext, FileScanTask 流式规划管线
├── delete_file_index.rs / delete_vector.rs  # Delete 文件索引与 V3 Deletion Vector（Roaring Bitmap）
├── arrow/         # ArrowReader, CachingDeleteFileLoader, DeleteFilter, Schema/RecordBatch 转换
├── writer/        # FileWriter (ParquetWriter, RollingFileWriter), DataFileWriter, FanoutWriter, ClusteredWriter
├── transaction/   # Transaction, FastAppendAction, UpdateSchemaAction, ExpireSnapshotsAction, OCC 重试
├── cow_rewrite/   # Copy-on-Write 文件重写规划与执行
├── inspect/       # 元数据检查表（snapshots, manifests, history）
└── encryption/    # 表级与 Parquet 模块化加密（KMS / EncryptionManager）
```

> **版本说明**：在早期版本中 `iceberg-datafusion` 曾位于 `crates/integrations/datafusion/` 下，而在本指南对应的 `v0.10.1`（`70d169c`）中，DataFusion 集成已从主仓库拆出独立维护，主仓库的 `crates/integrations/` 当前聚焦于通用基础设施扩展（如 `cache-moka`）。第 5 章将结合 `iceberg` 核心 crate 真实暴露的引擎对接 API，详细拆解 DataFusion 等查询引擎是如何与 `iceberg-rust` 协作的。


---

<a id="part-1"></a>

## 第 1 章：Iceberg 表规范与三级元数据树

## 1.1 背景：为什么传统 Hive 表在对象存储上频频失效？

在 Hadoop HDFS 时代，Apache Hive 定义了一套极其直观的表组织方式：**目录即分区，文件即数据**。一个按天分区的表在文件系统中看起来就像 `/warehouse/orders/dt=2025-01-01/part-0001.parquet`。每次查询时，引擎先向 Hive Metastore（HMS）查询有哪些分区目录，再去文件系统里列出每个目录下的所有文件，然后把它们交给计算节点读取。

这套模式在本地 HDFS 上运行良好，但迁移到 S3、GCS、OSS 等云对象存储后，几乎每一个设计假设都开始崩塌：

1. **`LIST` 操作延迟高且费用昂贵**：对象存储没有真正的“目录”，`LIST` 本质上是按前缀扫描全局键值索引。当一个表有数万个分区、数百万个文件时，光是在查询计划阶段遍历目录就可能耗时数十秒甚至数分钟，而且云厂商还会按请求次数计费。
2. **缺乏原子重命名与事务隔离**：HDFS 的目录 `rename` 是原子的，而对象存储的“重命名”其实是“复制对象 + 删除原对象”。写入任务在写到一半时崩溃，或者读写并发执行时，读者极易看到半成品文件，产生脏读或作业失败。
3. **分区列暴露且难以演进**：Hive 强制用户把分区值作为显式物理列（如 `dt`）存进目录路径。如果查询语句只写了 `WHERE event_time >= '2025-01-01 00:00:00'` 而漏写了 `AND dt >= '2025-01-01'`，引擎就会触发灾难性的全表扫描；更糟的是，如果业务增长需要把“按天分区”改成“按小时分区”，几乎只能新建表并全量重写历史数据。
4. **按列名或位置绑定导致的 Schema 演进陷阱**：在 Hive 中删除一列再新增一个同名列，旧 Parquet 文件里的老数据可能会“诈尸”重新出现在新列中。

Apache Iceberg 的破局思路非常彻底：**放弃用文件系统目录作为表的唯一真相来源（Source of Truth），改用一套不可变、带版本号的显式文件清单树来精确追踪表的每一个状态。**

---

## 1.2 三级元数据树：把“找文件”变成 O(1) 指针跳转与树剪枝

在 Iceberg 中，表的状态不再靠扫描目录推断，而是通过一条清晰的指针链组织成三层元数据树：

```text
Catalog（保存当前 metadata.json 路径，提供原子指针切换）
   │
   ▼
[第 1 层] TableMetadata (vN.metadata.json)
   │  记录表 UUID、Schema 列表、PartitionSpec 列表、SortOrder、所有历史 Snapshot
   │  current_snapshot_id ──► Snapshot (snapshot_id, sequence_number, manifest_list 路径)
   │
   ▼
[第 2 层] ManifestList (snap-<id>.avro)
   │  每个 Snapshot 对应一个 ManifestList 文件
   │  内部包含多条 ManifestFile 记录（每条记录保存一个 Manifest 的路径、增删文件数、分区值上下界摘要）
   │
   ▼
[第 3 层] ManifestFile (<uuid>-m0.avro)
   │  内部包含多条 ManifestEntry 记录（状态：ADDED / EXISTING / DELETED）
   │  每条 Entry 包裹一个 DataFile（数据文件或 Delete 文件的路径、行数、各列 lower_bounds / upper_bounds、null_value_counts）
   │
   ▼
[数据层] 不可变的 Parquet / ORC / Avro 数据文件与 Delete 文件
```

这种三层设计带来了三个立竿见影的工程收益：

| 元数据层级 | 物理格式 | 核心存储内容 | 工程作用 |
| --- | --- | --- | --- |
| TableMetadata | JSON | 表级全局配置、历史 Schema/PartitionSpec、所有有效 Snapshot 索引 | 快速获取当前快照与历史快照，支持时间旅行与表演进 |
| ManifestList | Avro | 单个 Snapshot 包含的所有 ManifestFile 列表及其分区值范围摘要 | 允许写操作复用未变更的 ManifestFile（无需每次重写全部元数据），并在读阶段完成第一级分区裁剪 |
| ManifestFile | Avro | 具体 DataFile / DeleteFile 的路径、分区元组、列级统计信息（Min/Max/Null/NaN 计数） | 无需向对象存储发送 `LIST` 请求，直接基于列统计信息完成第二级文件裁剪 |

---

## 1.3 核心源码导读：元数据树的数据结构

### 1.3.1 顶层入口：`TableMetadata`

在 `iceberg-rust` 中，整张表的元数据定义在 `crates/iceberg/src/spec/table_metadata.rs:70-142`。注意它不仅支持 V1/V2 规范，还已经内置了 V3 规范的 Row Lineage（`next_row_id`）与表加密密钥（`encryption_keys`）：

```rust
// crates/iceberg/src/spec/table_metadata.rs:70-142
pub struct TableMetadata {
    /// 表格式版本（V1 / V2 / V3）
    pub(crate) format_version: FormatVersion,
    /// 表的全局唯一 UUID
    pub(crate) table_uuid: Uuid,
    /// 表的根存储路径（如 s3://bucket/warehouse/db/tbl）
    pub(crate) location: String,
    /// 表当前最高的单调递增序列号（用于确定 Delete 文件与 Data 文件的先后关系）
    pub(crate) last_sequence_number: i64,
    /// 最后更新时间戳（毫秒）
    pub(crate) last_updated_ms: i64,
    /// 已分配的最大列 ID，新增列时在此基础上递增，绝不复用旧 ID
    pub(crate) last_column_id: i32,
    /// 历史所有 Schema 的映射表（schema_id -> Arc<Schema>）
    pub(crate) schemas: HashMap<i32, SchemaRef>,
    /// 当前生效的 schema_id
    pub(crate) current_schema_id: i32,
    /// 历史所有分区规范的映射表（spec_id -> Arc<PartitionSpec>）
    pub(crate) partition_specs: HashMap<i32, PartitionSpecRef>,
    /// 写入器默认使用的分区规范
    pub(crate) default_spec: PartitionSpecRef,
    /// 默认分区规范对应的分区元组类型
    pub(crate) default_partition_type: StructType,
    /// 已分配的最大分区字段 ID
    pub(crate) last_partition_id: i32,
    /// 表级属性（例如 commit.retry.num-retries、write.parquet.* 等）
    pub(crate) properties: HashMap<String, String>,
    /// 当前 main 分支指向的快照 ID（空表时为 None）
    pub(crate) current_snapshot_id: Option<i64>,
    /// 所有尚未过期的有效快照（snapshot_id -> Arc<Snapshot>）
    pub(crate) snapshots: HashMap<i64, SnapshotRef>,
    /// 快照变更历史日志（用于按时间戳做 Time Travel）
    pub(crate) snapshot_log: Vec<SnapshotLog>,
    /// 历史 metadata.json 文件位置日志
    pub(crate) metadata_log: Vec<MetadataLog>,
    /// 历史排序规范列表
    pub(crate) sort_orders: HashMap<i64, SortOrderRef>,
    /// 默认排序规范 ID
    pub(crate) default_sort_order_id: i64,
    /// 分支（branch）与标签（tag）引用表，默认包含 "main"
    pub(crate) refs: HashMap<String, SnapshotReference>,
    /// 表统计文件（如 Puffin）与分区统计文件
    pub(crate) statistics: HashMap<i64, StatisticsFile>,
    pub(crate) partition_statistics: HashMap<i64, PartitionStatisticsFile>,
    /// 表加密密钥映射
    pub(crate) encryption_keys: HashMap<String, EncryptedKey>,
    /// V3 Row Lineage 下一个待分配的行 ID
    pub(crate) next_row_id: u64,
}
```

这里的 `HashMap<i32, SchemaRef>` 与 `HashMap<i32, PartitionSpecRef>` 揭示了一个关键设计：**旧版本的 Schema 和 PartitionSpec 不会因为表演进而被覆盖删除**。因为历史快照和尚未重写的旧数据文件仍然依赖旧的 `schema_id` 和 `spec_id` 来正确解码。

### 1.3.2 快照节点：`Snapshot`

每一个成功提交的事务都会在 `TableMetadata.snapshots` 中追加一个不可变的 `Snapshot`（`crates/iceberg/src/spec/snapshot.rs:83-120`）：

```rust
// crates/iceberg/src/spec/snapshot.rs:83-120
#[derive(Debug, PartialEq, Eq, Clone, TypedBuilder)]
#[builder(field_defaults(setter(prefix = "with_")))]
pub struct Snapshot {
    /// 唯一快照 ID
    pub(crate) snapshot_id: i64,
    /// 父快照 ID，构成快照血缘链（首个快照为 None）
    #[builder(default = None)]
    pub(crate) parent_snapshot_id: Option<i64>,
    /// 单调递增序列号，决定 Delete 文件能作用于哪些更早写入的数据文件
    pub(crate) sequence_number: i64,
    /// 快照创建时间戳（毫秒）
    pub(crate) timestamp_ms: i64,
    /// 指向该快照专属 ManifestList（Avro）的文件路径
    #[builder(setter(into))]
    pub(crate) manifest_list: String,
    /// 操作摘要（包含 Operation::Append / Replace / Overwrite / Delete 及统计指标）
    pub(crate) summary: Summary,
    /// 创建该快照时表的 current_schema_id
    #[builder(setter(strip_option(fallback = schema_id_opt)), default = None)]
    pub(crate) schema_id: Option<SchemaId>,
    /// 加密密钥 ID
    #[builder(default)]
    pub(crate) encryption_key_id: Option<String>,
    /// V3 行级血缘范围（将 first_row_id 与 added_rows 打包在一个 Option 中，用类型系统杜绝半填状态）
    pub(crate) row_range: Option<SnapshotRowRange>,
}
```

值得留意注释中作者的一段精彩说明（`crates/iceberg/src/spec/snapshot.rs:115-118`）：Java 实现把 `first_row_id` 和 `added_rows` 拆成两个可空字段，必须在运行时反复检查“是否一个为空而另一个非空”；而 `iceberg-rust` 用 `Option<SnapshotRowRange>` 在编译期就消除了非法状态。这是典型的 Rust 类型驱动设计。

### 1.3.3 ManifestList 条目：`ManifestFile`

顺着 `Snapshot.manifest_list` 路径读取 Avro 文件，就会得到一组 `ManifestFile` 记录（`crates/iceberg/src/spec/manifest_list/manifest_file.rs:27-106`）：

```rust
// crates/iceberg/src/spec/manifest_list/manifest_file.rs:27-106 (节选核心字段)
pub struct ManifestFile {
    /// Manifest Avro 文件的路径
    pub manifest_path: String,
    /// Manifest 文件字节大小
    pub manifest_length: i64,
    /// 写入该 Manifest 时使用的分区规范 ID
    pub partition_spec_id: i32,
    /// 区分该 Manifest 追踪的是数据文件（Data = 0）还是删除文件（Deletes = 1）
    pub content: ManifestContentType,
    /// 该 Manifest 加入表时的序列号
    pub sequence_number: i64,
    /// 该 Manifest 中所有存活文件的最小数据序列号
    pub min_sequence_number: i64,
    /// 添加该 Manifest 的快照 ID
    pub added_snapshot_id: i64,
    /// ADDED / EXISTING / DELETED 文件数与行数统计
    pub added_files_count: Option<u32>,
    pub existing_files_count: Option<u32>,
    pub deleted_files_count: Option<u32>,
    pub added_rows_count: Option<u64>,
    pub existing_rows_count: Option<u64>,
    pub deleted_rows_count: Option<u64>,
    /// 每个分区字段的摘要（是否含 null/NaN、下界 lower_bound、上界 upper_bound）
    /// 第一级分区裁剪直接读取这里的摘要，不命中则连 Manifest 文件本身都无需下载
    pub partitions: Option<Vec<FieldSummary>>,
    pub key_metadata: Option<Vec<u8>>,
    pub first_row_id: Option<u64>,
}
```

### 1.3.4 Manifest 条目与数据文件：`ManifestEntry` 与 `DataFile`

只有通过了 `ManifestFile.partitions` 第一级裁剪的 Manifest 才会被真正读取。每个 Manifest 内部由多条 `ManifestEntry` 组成（`crates/iceberg/src/spec/manifest/entry.rs:38-66`），用于追踪文件的生命周期（`Added` / `Existing` / `Deleted`），而每条 Entry 的核心载荷就是 `DataFile`（`crates/iceberg/src/spec/manifest/data_file.rs:38-145`）：

```rust
// crates/iceberg/src/spec/manifest/entry.rs:38-66
pub struct ManifestEntry {
    /// 文件状态：Existing(0) / Added(1) / Deleted(2)
    pub status: ManifestStatus,
    /// 添加或删除该文件的快照 ID；为 None 时从所属 ManifestFile 继承
    pub snapshot_id: Option<i64>,
    /// 数据序列号；为 None 且状态为 Added 时从所属 ManifestFile 继承
    pub sequence_number: Option<i64>,
    /// 文件序列号
    pub file_sequence_number: Option<i64>,
    /// 实际的文件路径、分区元组与列级统计信息
    pub data_file: DataFile,
}
```

注意 `ManifestEntry::inherit_data`（`crates/iceberg/src/spec/manifest/entry.rs:107-120`）：当写入器写入新的 Manifest 时，往往还不知道最终提交分配到的 `snapshot_id` 和 `sequence_number`（因为在乐观并发重试时可能变），所以可以把这两个字段留空，读取时直接从父级 `ManifestFile` 继承——这让 Manifest 文件在 OCC 冲突重试时无需重写即可直接复用！

再看 `DataFile` 中最核心的裁剪武器——以 `column_id` 为键的列级统计信息（`crates/iceberg/src/spec/manifest/data_file.rs:38-145`）：

```rust
// crates/iceberg/src/spec/manifest/data_file.rs:38-145 (节选核心字段)
pub struct DataFile {
    /// 文件内容类型：Data / PositionDeletes / EqualityDeletes
    pub(crate) content: DataContentType,
    /// 完整 URI 路径（含 scheme，如 s3://...）
    pub(crate) file_path: String,
    /// 物理格式：Avro / Orc / Parquet / Puffin
    pub(crate) file_format: DataFileFormat,
    /// 该文件对应的分区值元组
    pub(crate) partition: Struct,
    /// 文件内记录总数（对于 Deletion Vector 则是被删行数）
    pub(crate) record_count: u64,
    /// 文件总字节数（读取 Parquet Footer 时可直接用于计算偏移，省去一次 HEAD/stat 请求）
    pub(crate) file_size_in_bytes: u64,
    /// 各列磁盘占用、总值数、Null 数、NaN 数（全部以 column_id 为 key）
    pub(crate) column_sizes: HashMap<i32, u64>,
    pub(crate) value_counts: HashMap<i32, u64>,
    pub(crate) null_value_counts: HashMap<i32, u64>,
    pub(crate) nan_value_counts: HashMap<i32, u64>,
    /// 各列的最小值与最大值（以 column_id 为 key，用于第二级文件裁剪）
    pub(crate) lower_bounds: HashMap<i32, Datum>,
    pub(crate) upper_bounds: HashMap<i32, Datum>,
    /// Parquet Row Group 切分偏移量
    pub(crate) split_offsets: Option<Vec<i64>>,
    /// 仅当 content == EqualityDeletes 时有效：指明哪些列 ID 参与等值删除匹配
    pub(crate) equality_ids: Option<Vec<i32>>,
    /// 排序规范 ID
    pub(crate) sort_order_id: Option<i32>,
}
```

---

## 1.4 Schema 演进：为什么全靠全局唯一的 Field ID？

在 Iceberg 中，每一列（包括嵌套 Struct、List 元素、Map 的 Key 和 Value）在创建时都会分配一个永不复用的整数 `field_id`（保存在 `TableMetadata.last_column_id` 中单调递增）。无论是 Parquet 文件头里的 `PARQUET:field_id`，还是 `DataFile` 里的 `lower_bounds` / `upper_bounds`，**底层存储一律认 ID 不认名字**。

打开 `crates/iceberg/src/spec/schema/mod.rs:64-81`，可以看到 `Schema` 在内存中预先构建了多张双向索引表：

```rust
// crates/iceberg/src/spec/schema/mod.rs:64-81
pub struct Schema {
    r#struct: StructType,
    schema_id: SchemaId,
    highest_field_id: i32,
    identifier_field_ids: HashSet<i32>,

    alias_to_id: BiHashMap<String, i32>,
    /// 通过 field_id O(1) 查找列定义（读 Parquet、做裁剪时的核心索引）
    id_to_field: HashMap<i32, NestedFieldRef>,

    /// 大小写敏感与不敏感的列名到 field_id 映射（用于 SQL 谓词绑定）
    name_to_id: HashMap<String, i32>,
    // None 表示多个列转小写后发生重名冲突
    lowercase_name_to_id: HashMap<String, Option<i32>>,
    id_to_name: HashMap<i32, String>,

    /// 通过 field_id O(1) 访问嵌套结构中的字段值
    field_id_to_accessor: HashMap<i32, Arc<StructAccessor>>,
}
```

有了这套机制，所有常见 Schema 演进都可以做成**零数据重写的纯元数据操作**：

| 演进操作 | 底层机制 | 是否需要重写旧数据文件 |
| --- | --- | --- |
| 重命名列（Rename） | 修改 `name_to_id` 中该 `field_id` 对应的名字，ID 不变 | 否 |
| 新增列（Add） | 分配新 `field_id = last_column_id + 1`，旧文件缺少该 ID 时读取端补 `NULL` 或 V3 默认值 | 否 |
| 删除列（Drop） | 从新 Schema 中移除该 `field_id`；即使后续新增同名列，也会获得新 ID，绝不会误读旧数据 | 否 |
| 类型拓宽（Promote） | 如 `int -> long`、`float -> double`，读取端按新 Schema 自动做安全类型提升 | 否 |
| 调整列顺序（Reorder） | 仅改变 `StructType` 字段顺序，`field_id` 映射不受影响 | 否 |

---

## 1.5 隐藏分区（Hidden Partitioning）与分区演进

Hive 的另一个顽疾是把分区逻辑泄露给了业务查询者。Iceberg 引入了**隐藏分区**：分区不再是一个需要用户手动维护的额外列，而是定义在业务源列（`source_id`）上的一个**确定性变换函数（`Transform`）**。

在 `crates/iceberg/src/spec/partition.rs:39-73` 中，每个 `PartitionSpec` 由一组 `PartitionField` 组成：

```rust
// crates/iceberg/src/spec/partition.rs:39-73
pub struct PartitionField {
    /// 指向 Schema 中的源业务列 ID（例如 event_ts 的 field_id）
    pub source_id: i32,
    /// 分区字段自身的唯一 ID（V2 中跨所有 PartitionSpec 全局唯一，起始于 1000）
    pub field_id: i32,
    /// 分区字段名（例如 event_ts_day）
    pub name: String,
    /// 作用在源列上的变换函数
    pub transform: Transform,
}

pub struct PartitionSpec {
    /// 分区规范 ID（分区演进时会递增生成新的 spec_id）
    spec_id: i32,
    /// 该规范下的所有分区字段
    fields: Vec<PartitionField>,
}
```

而 `Transform` 枚举（`crates/iceberg/src/spec/transform.rs:55-140`）定义了 Iceberg 支持的全部标准分区变换：

```rust
// crates/iceberg/src/spec/transform.rs:55-140 (精简注释)
pub enum Transform {
    /// 原值透传（例如按 country、region 直接分区）
    Identity,
    /// 对源值计算 32-bit Murmur3 哈希后取模 N，打散高基数列（如 user_id）
    Bucket(u32),
    /// 截断到指定宽度 W（字符串取前 W 个 UTF-8 码点，整数按 W 向下对齐）
    Truncate(u32),
    /// 从 date / timestamp 提取距离 1970 年的年/月/日/小时序数
    Year,
    Month,
    Day,
    Hour,
    /// 恒返回 null，用于在 V1 表中逻辑删除某个历史分区字段
    Void,
    /// 无法识别的自定义变换占位符
    Unknown,
}
```

隐藏分区最精妙之处在于**查询时的自动谓词投影（Predicate Projection）**：
假设表定义了对 `event_ts` 列的 `Day` 分区变换。当用户执行 `SELECT * FROM events WHERE event_ts >= '2025-03-01 10:00:00'` 时，用户完全不需要知道表的分区策略。`iceberg-rust` 会自动调用 `Transform` 将 `event_ts >= 2025-03-01 10:00:00` 投影成对应的分区谓词 `event_ts_day >= 2025-03-01`，再去比对 `ManifestFile.partitions` 和 `DataFile.partition`。

更重要的是，当业务数据量暴涨、需要把 `Day` 分区改成 `Hour` 分区时，只需向 `TableMetadata.partition_specs` 中追加一个新的 `PartitionSpec`（比如 `spec_id = 1`）并设为 `default_spec`：
- 历史数据文件仍然记录 `spec_id = 0`（按天分区），原封不动；
- 新写入的数据文件自动使用 `spec_id = 1`（按小时分区）；
- 查询扫描时，`TableScan` 会根据每个 Manifest 的 `partition_spec_id` 分别投影出对应的分区过滤条件，无缝同时裁剪新旧两代分区的数据！

下一章我们将深入元数据树之上的协调层与之下的存储层：看看 `Catalog`、`FileIO` 与 Apache OpenDAL 如何联手实现跨云存储访问与无锁并发的原子提交。


---

<a id="part-2"></a>

## 第 2 章：Catalog、FileIO 与 OpenDAL 抽象

第 1 章我们看到，Iceberg 把整张表的状态浓缩进了一个不可变的 `vN.metadata.json` 文件。但这立刻引出了两个核心工程问题：

1. **谁来记住“当前最新版本的 `metadata.json` 到底是哪一个”，并在多个写入者同时提交时保证原子切换？** —— 这就是 **Catalog** 的职责。
2. **元数据文件和 Parquet 数据文件可能存放在 S3、GCS、OSS、ADLS、HDFS 甚至本地磁盘上，核心引擎如何用同一套代码读写这些差异巨大的存储系统？** —— 这就是 **FileIO 与 OpenDAL** 的职责。

本章将逐层剖析这两大抽象，并追踪一次原子提交在源码中如何落地。

---

## 2.1 Catalog 层：表目录与原子指针管理者

在 Iceberg 架构中，Catalog 扮演着两重角色：
- **命名空间与表目录（Namespace & Table Directory）**：管理多级 `NamespaceIdent`（如 `prod.analytics`）以及表名到当前 `metadata_location` 的映射。
- **线性一致性协调者（Atomic Pointer Swap）**：虽然对象存储本身通常不提供跨文件事务，但 Iceberg 只需要一个极轻量的原语——**比较并交换（Compare-And-Swap, CAS）**，把表的当前元数据指针从 `v1.metadata.json` 原子更新为 `v2.metadata.json`。只要 Catalog 后端（如 REST 服务、Glue、HMS、PostgreSQL）支持原子条件更新，整张表就拥有了 ACID 事务能力。

在 `crates/iceberg/src/catalog/mod.rs:57-132`，`Catalog` trait 定义了统一的异步接口：

```rust
// crates/iceberg/src/catalog/mod.rs:57-132 (节选核心方法)
#[async_trait]
pub trait Catalog: Debug + Sync + Send {
    /// 命名空间管理
    async fn list_namespaces(&self, parent: Option<&NamespaceIdent>) -> Result<Vec<NamespaceIdent>>;
    async fn create_namespace(&self, namespace: &NamespaceIdent, properties: HashMap<String, String>) -> Result<Namespace>;
    async fn get_namespace(&self, namespace: &NamespaceIdent) -> Result<Namespace>;
    async fn namespace_exists(&self, namespace: &NamespaceIdent) -> Result<bool>;
    async fn update_namespace(&self, namespace: &NamespaceIdent, properties: HashMap<String, String>) -> Result<()>;
    async fn drop_namespace(&self, namespace: &NamespaceIdent) -> Result<()>;

    /// 表生命周期管理
    async fn list_tables(&self, namespace: &NamespaceIdent) -> Result<Vec<TableIdent>>;
    async fn create_table(&self, namespace: &NamespaceIdent, creation: TableCreation) -> Result<Table>;
    async fn load_table(&self, table: &TableIdent) -> Result<Table>;
    async fn drop_table(&self, table: &TableIdent) -> Result<()>;
    async fn purge_table(&self, table: &TableIdent) -> Result<()>;
    async fn table_exists(&self, table: &TableIdent) -> Result<bool>;
    async fn rename_table(&self, src: &TableIdent, dest: &TableIdent) -> Result<()>;
    async fn register_table(&self, table: &TableIdent, metadata_location: String) -> Result<Table>;
    async fn unregister_table(&self, table: &TableIdent) -> Result<Table>;

    /// 原子提交表变更的核心入口
    async fn update_table(&self, commit: TableCommit) -> Result<UpdateTableResult>;
}
```

与此同时，`CatalogBuilder` trait（`crates/iceberg/src/catalog/mod.rs:135-200`）允许用户以依赖注入的方式为任意 Catalog 装配三大基础设施：
- `with_storage_factory(Arc<dyn StorageFactory>)`：指定底层存储驱动（例如 OpenDAL S3）；
- `with_kms_client_factory(Arc<dyn KmsClientFactory>)`：为加密表注入密钥管理客户端；
- `with_runtime(Runtime)`：注入自定义 Tokio 运行时，隔离 IO 与 CPU 线程池。

### `iceberg-rust` 内置的 6 种 Catalog 实现对比

| Catalog 实现 | 所在 Crate | 原子提交机制 | 典型适用场景 |
| --- | --- | --- | --- |
| `MemoryCatalog` | `crates/iceberg` | 进程内 `Mutex` 锁住命名空间状态树 | 单元测试、本地原型验证 |
| `RestCatalog` / `RestSessionCatalog` | `crates/catalog/rest` | 向 REST 服务端发送 `POST` 提交请求，由服务端校验 `requirements` 并返回 `200 OK` 或 `409 Conflict` | 生产推荐标准（Polaris、Tabular、Unity Catalog、Lakekeeper 等） |
| `GlueCatalog` | `crates/catalog/glue` | 利用 AWS Glue 表版本条件更新（`VersionId`） | AWS 云原生数据湖 |
| `HmsCatalog` | `crates/catalog/hms` | 基于 Hive Metastore Thrift `alter_table` 与锁机制 | 存量 Hadoop/Hive 集群平滑演进 |
| `SqlCatalog` | `crates/catalog/sql` | 关系型数据库事务 + `WHERE metadata_location = ?` 条件更新 | 轻量自建部署（SQLite / PostgreSQL） |
| `S3TablesCatalog` | `crates/catalog/s3tables` | AWS S3 Tables 托管 API 原子更新 | AWS 全托管 Iceberg 表格桶 |

---

## 2.2 原子提交协议：`TableRequirement` + `TableUpdate`

一次表更新（无论是追加数据文件、修改 Schema，还是过期旧快照）在提交给 Catalog 时，都被统一封装为 `TableCommit`（`crates/iceberg/src/catalog/mod.rs:386-397`）：

```rust
// crates/iceberg/src/catalog/mod.rs:386-397
#[derive(Debug, TypedBuilder)]
#[builder(build_method(vis = "pub(crate)"))]
pub struct TableCommit {
    /// 目标表标识（namespace + table_name）
    ident: TableIdent,
    /// 前置断言列表：任一条件不满足则本次提交必须失败（CAS 的 "Compare"）
    requirements: Vec<TableRequirement>,
    /// 元数据变更列表：按顺序应用到当前表元数据（CAS 的 "Swap"）
    updates: Vec<TableUpdate>,
}
```

这套设计直接源自 Iceberg REST Catalog 规范，把“乐观并发校验”抽象成了声明式的 `TableRequirement`（`crates/iceberg/src/catalog/mod.rs:489-548`）与 `TableUpdate`（`crates/iceberg/src/catalog/mod.rs:551-620`）：

- **常见 `TableRequirement`（前置断言）**：
  - `NotExist`（`assert-create`）：断言表尚不存在；
  - `UuidMatch`（`assert-table-uuid`）：断言表 UUID 一致，防止表被删后重建同名表导致误写；
  - `RefSnapshotIdMatch`（`assert-ref-snapshot-id`）：断言 `main` 分支当前指向的快照 ID 仍等于事务开始时看到的快照 ID——这是检测并发写入冲突最核心的断言；
  - `LastAssignedFieldIdMatch` / `CurrentSchemaIdMatch` / `LastAssignedPartitionIdMatch` / `DefaultSpecIdMatch`：保护 Schema 与分区演进不发生竞态。
- **常见 `TableUpdate`（声明式变更）**：
  - `AddSnapshot` + `SetSnapshotRef`：追加新快照并将 `main` 分支指针拨到新快照；
  - `AddSchema` + `SetCurrentSchema`：演进表 Schema；
  - `AddSpec` + `SetDefaultSpec`：演进分区规范；
  - `UpgradeFormatVersion`、`AddSortOrder`、`RemoveSnapshots` 等。

### 两种提交落地方式：客户端写元数据 vs 服务端托管提交

对比 `MemoryCatalog` 和 `RestSessionCatalog` 的 `update_table` 实现，可以清楚看到两种典型的 Catalog 提交模式：

**模式一：客户端构造并写出新 `metadata.json`，再原子切换指针**（以 `MemoryCatalog` 为例，`crates/iceberg/src/catalog/memory/catalog.rs:425-459`）：

```rust
// crates/iceberg/src/catalog/memory/catalog.rs:425-459
async fn update_table(&self, commit: TableCommit) -> Result<UpdateTableResult> {
    // 1. 获取互斥锁，加载当前最新表状态
    let mut root_namespace_state = self.root_namespace_state.lock().await;
    let current_table = self
        .load_table_from_locked_state(commit.identifier(), &root_namespace_state)
        .await?;
    let base_metadata = current_table.metadata_ref();

    // 2. 校验全部 TableRequirement 并依次应用 TableUpdate，生成新版本 TableMetadata 与新路径
    let staged_table = commit.apply(current_table)?;

    // 3. 将新的 metadata.json 持久化写入对象存储
    let metadata_location =
        MetadataLocation::from_str(staged_table.metadata_location_result()?)?;
    staged_table
        .metadata()
        .write_to(staged_table.file_io(), &metadata_location)
        .await?;

    // 4. 原子切换 Catalog 中的元数据指针
    let updated_table = root_namespace_state.commit_table_update(staged_table)?;
    drop(root_namespace_state);

    // 5. 按配置清理过期的历史 metadata.json 文件
    delete_removed_metadata_files(
        updated_table.file_io(),
        &base_metadata,
        updated_table.metadata(),
    )
    .await;

    Ok(UpdateTableResult::builder()
        .metadata_location(metadata_location.to_string())
        .metadata(updated_table.metadata_ref())
        .build())
}
```

**模式二：REST Catalog 把 `requirements` + `updates` 通过 HTTP POST 发给服务端**（`crates/catalog/rest/src/catalog.rs:1326-1361`）：

```rust
// crates/catalog/rest/src/catalog.rs:1326-1361 (节选)
let request = HttpRequest::build(
    client
        .http_client
        .request(Method::POST, client.table_endpoint(commit.identifier()))
        .json(&CommitTableRequest {
            identifier: Some(commit.identifier().clone()),
            requirements: commit.take_requirements(),
            updates: commit.take_updates(),
        }),
)?;

client.invalidate_table(context, commit.identifier());
let http_response = client.query_catalog(context, request).await?;

let response: CommitTableResponse = match http_response.status() {
    StatusCode::OK => deserialize_catalog_response(http_response)?,
    StatusCode::CONFLICT => {
        // 关键点：409 Conflict 被标记为 retryable(true)，触发上层 Transaction 自动拉取最新快照并重试！
        return Err(Error::new(
            ErrorKind::CatalogCommitConflicts,
            "CatalogCommitConflicts, one or more requirements failed. The client may retry.",
        )
        .with_retryable(true));
    }
    // ...
};
```

注意 `StatusCode::CONFLICT` 分支上的 `.with_retryable(true)`——这个小小的标记正是串联起第 4 章 `Transaction` 乐观并发自动重试机制的枢纽。

---

## 2.3 FileIO 与 Storage 分层抽象

为了让 `iceberg` 核心 crate 保持轻量且不强制绑定任何特定云厂商 SDK，`iceberg-rust` 将存储访问拆成了三层：

1. **`FileIO`（门面层）**：位于 `crates/iceberg/src/io/file_io.rs:63-70`，对外暴露简洁的文件读写删接口，内部持有 `StorageConfig`、`Arc<dyn StorageFactory>` 以及一个延迟初始化的 `OnceLock<Arc<dyn Storage>>`。
2. **`Storage` 与 `StorageFactory`（Trait 抽象层）**：位于 `crates/iceberg/src/io/storage/mod.rs:70-142`，定义后端必须实现的原语。核心库仅内置零外部重依赖的 `LocalFsStorage`（`file://`）和 `MemoryStorage`（`memory://`）。
3. **`iceberg-storage-opendal`（云存储实现层）**：独立 crate `crates/storage/opendal/`，基于 Apache OpenDAL 统一适配 S3、GCS、OSS、ADLS、HDFS、HuggingFace 等全部主流云存储。

先看 `FileIO` 的结构体设计（`crates/iceberg/src/io/file_io.rs:62-70`）：

```rust
// crates/iceberg/src/io/file_io.rs:62-70
#[derive(Clone, Debug)]
pub struct FileIO {
    /// 存储配置属性（例如 endpoint、region、凭据、超时参数）
    config: StorageConfig,
    /// 创建 Storage 实例的工厂（支持通过 typetag 跨进程序列化）
    factory: Arc<dyn StorageFactory>,
    /// 延迟初始化并缓存的 Storage 实例，首次 IO 时才真正构建连接池
    storage: Arc<OnceLock<Arc<dyn Storage>>>,
}
```

这里有两个非常巧妙的分布式工程考量：
- **延迟初始化（`OnceLock`）**：创建 `FileIO` 时不会立刻建立网络连接或拉取云端凭据，只有真正执行文件读写时才触发 `factory.build(&self.config)`。
- **跨进程可序列化（`typetag::serde`）**：在分布式查询引擎（如 Spark / Ballista / DataFusion 分布式集群）中，Coordinator 规划出 `FileScanTask` 后需要把 `FileIO` 序列化发给 Worker 节点执行。`FileIO::serialize_all()`（`crates/iceberg/src/io/file_io.rs:130-135`）只序列化 `config` 和带有 `#[typetag::serde]` 的 `factory`，跳过不可序列化的底层连接池 `storage`；Worker 反序列化后再懒加载重建自己的 `Storage` 实例！

再看 `Storage` trait 的核心原语（`crates/iceberg/src/io/storage/mod.rs:70-105`）：

```rust
// crates/iceberg/src/io/storage/mod.rs:70-105
#[async_trait]
#[typetag::serde(tag = "type")]
pub trait Storage: Debug + Send + Sync {
    async fn exists(&self, path: &str) -> Result<bool>;
    async fn metadata(&self, path: &str) -> Result<FileMetadata>;
    async fn read(&self, path: &str) -> Result<Bytes>;
    /// 返回支持随机 Range 读取的 FileRead，用于 Parquet 按需读取 Footer 和 Column Chunk
    async fn reader(&self, path: &str) -> Result<Box<dyn FileRead>>;
    async fn write(&self, path: &str, bs: Bytes) -> Result<()>;
    async fn writer(&self, path: &str) -> Result<Box<dyn FileWrite>>;
    async fn delete(&self, path: &str) -> Result<()>;
    async fn delete_prefix(&self, path: &str) -> Result<()>;
    /// 流式批量删除（用于快照过期时高效批量清理上千个孤儿文件）
    async fn delete_stream(&self, paths: BoxStream<'static, String>) -> Result<()>;
    fn new_input(&self, path: &str) -> Result<InputFile>;
    fn new_output(&self, path: &str) -> Result<OutputFile>;
}
```

---

## 2.4 Apache OpenDAL 集成：`iceberg-storage-opendal`

为什么 `iceberg-rust` 选择 **Apache OpenDAL** 而不是自己逐一封装各家云厂商的 SDK？
1. **一套 `Operator` 覆盖全云存储**：OpenDAL 原生支持 S3、GCS、OSS、ADLS、HDFS、HuggingFace 等数十种存储服务，且全部通过 Cargo feature 按需编译（`crates/storage/opendal/src/lib.rs:51-111`），避免用户引入不需要的庞大依赖。
2. **统一的中间件层（Layer）**：OpenDAL 的 `TimeoutLayer` 与 `RetryLayer` 让所有云存储后端共享一致的超时与带抖动（Jitter）指数退避重试策略（`crates/storage/opendal/src/lib.rs:137-205`），默认单次 IO 超时 10 秒。
3. **支持多前缀凭证路由（`PrefixedStorage`）**：在 REST Catalog 下发按路径作用域隔离的临时凭证（Vended Credentials）时，`OpenDalStorageFactory::build` 通过 `PrefixedStorage::build` 自动根据文件路径前缀选择对应的存储凭证与 `Operator`。

以下是 `OpenDalStorageFactory` 的核心实现（`crates/storage/opendal/src/lib.rs:233-287`）：

```rust
// crates/storage/opendal/src/lib.rs:233-287 (节选)
#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum OpenDalStorageFactory {
    #[cfg(feature = "opendal-memory")]
    Memory,
    #[cfg(feature = "opendal-fs")]
    Fs,
    #[cfg(feature = "opendal-s3")]
    S3 {
        /// 可选的自定义 AWS 凭据加载器（进程局部状态，序列化时会显式拒绝以防误用）
        customized_credential_load: Option<CustomAwsCredentialLoader>,
    },
    #[cfg(feature = "opendal-gcs")]
    Gcs,
    #[cfg(feature = "opendal-hdfs-native")]
    HdfsNative,
    #[cfg(feature = "opendal-oss")]
    Oss,
    #[cfg(feature = "opendal-azdls")]
    Azdls,
    #[cfg(feature = "opendal-hf")]
    Hf,
}

#[typetag::serde(name = "OpenDalStorageFactory")]
impl StorageFactory for OpenDalStorageFactory {
    fn build(&self, config: &StorageConfig) -> Result<Arc<dyn Storage>> {
        // 自动包装 PrefixedStorage，支持按路径前缀隔离不同临时凭证
        PrefixedStorage::build(config, |config| self.build_storage(config))
    }
}
```

至此，我们已经把 Iceberg 的“元数据树”和“目录与存储底座”全部打通。下一章，我们将进入读路径的核心战场：看看一条带过滤条件的 SQL 查询进来后，`TableScan` 是如何层层剪枝、流式并发读取 Parquet，并把 Merge-on-Read 删除文件精准合并进去的。


---

<a id="part-3"></a>

## 第 3 章：表扫描、两级裁剪与 Merge-on-Read 删除文件

如果说第 1 章的元数据树是 Iceberg 的“骨架”，那么本章要剖析的读路径就是它的“引擎”。在一张拥有数十万个 Parquet 文件的百 TB 级大表上，为什么一条带 `WHERE` 条件的查询能在几百毫秒内只读几个文件就返回结果？当表里存在流式写入产生的删除标记（Delete Files）时，读取器又如何在不重写全表的前提下精确过滤掉被删除的行？

在 `iceberg-rust` 中，整个读路径被清晰地拆分为两个阶段：
1. **规划阶段（Scan Planning）**：`TableScan::plan_files()` 异步遍历元数据树，执行**两级裁剪**并匹配关联的 Delete 文件，最终产出一个流式的 `FileScanTaskStream`。
2. **执行阶段（Arrow Reading）**：`ArrowReader::read()` 并发消费 `FileScanTaskStream`，通过 Parquet Footer 预取、Row Group / Page Index / Bloom Filter 下推过滤以及 `DeleteFilter` 合并删除，输出标准的 Arrow `RecordBatch` 流。

---

## 3.1 `TableScan::plan_files()`：全异步流水线与两级裁剪

在传统实现中，表扫描往往先把所有 Manifest 全部加载进内存，再逐个遍历过滤，最后一次性返回巨大的任务列表——这会导致首字节延迟（TTFB）很高且内存峰值陡增。

`iceberg-rust` 在 `TableScan::plan_files()` 中采用了一套基于有界异步通道（`futures::channel::mpsc`）的**流式并发流水线**，并将 IO 密集型任务（拉取 Manifest Avro 文件）和 CPU 密集型任务（谓词求值与文件裁剪）分别调度到 `runtime.io()` 和 `runtime.cpu()` 上执行：

```text
Snapshot.manifest_list
   │
   ▼ [第 1 级裁剪] ManifestEvaluator（基于 ManifestFile.partitions 摘要跳过整个 Manifest）
   │
   ▼ [IO 线程池] 并发下载存活的 Manifest Avro 文件（concurrency_limit_manifest_files）
   │
   ├──► Delete Manifest 分支 ──► [CPU 线程池] 过滤 Delete Entry ──► 填充 DeleteFileIndex
   │
   └──► Data Manifest 分支   ──► [CPU 线程池] 第 2 级裁剪：
                                   1) ExpressionEvaluator（按 DataFile.partition 精确裁剪）
                                   2) InclusiveMetricsEvaluator（按 lower_bounds / upper_bounds / null_counts 裁剪）
                                   3) 从 DeleteFileIndex 查询适用于该数据文件的 Delete 列表
                                   ▼
                                 输出 FileScanTaskStream
```

打开 `crates/iceberg/src/scan/mod.rs:453-593`，可以看到这段流水线调度代码极其工整：

```rust
// crates/iceberg/src/scan/mod.rs:453-522 (节选核心骨架)
impl TableScan {
    /// 返回流式的 FileScanTaskStream，调用方可边规划边开始读取 Parquet
    pub async fn plan_files(&self) -> Result<FileScanTaskStream> {
        self.plan_data_files(|ctx| ctx.into_file_scan_task()).await
    }

    async fn plan_data_files<T, F, Fut>(
        &self,
        build_result: F,
    ) -> Result<BoxStream<'static, Result<T>>>
    // ...
    {
        let Some(plan_context) = self.plan_context.as_ref() else {
            return Ok(Box::pin(futures::stream::empty()));
        };

        // 为数据条目、删除条目与最终任务分别创建有界通道，提供天然背压（Backpressure）
        let (manifest_entry_data_ctx_tx, manifest_entry_data_ctx_rx) =
            channel(concurrency_limit_manifest_files);
        let (manifest_entry_delete_ctx_tx, manifest_entry_delete_ctx_rx) =
            channel(concurrency_limit_manifest_files);
        let (planned_file_tx, planned_file_rx) = channel(concurrency_limit_manifest_entries);

        // 后台异步构建 DeleteFileIndex，数据任务在组装前会等待该索引就绪
        let (delete_file_idx, delete_file_tx) = DeleteFileIndex::new(self.runtime.clone());

        let manifest_list = plan_context.get_manifest_list().await?;

        // 第 1 级裁剪：在 ManifestList 层直接用分区摘要过滤掉不匹配的 ManifestFile
        let manifest_file_contexts = plan_context.build_manifest_file_contexts(
            manifest_list,
            manifest_entry_data_ctx_tx,
            delete_file_idx.clone(),
            manifest_entry_delete_ctx_tx,
        )?;

        // 在 IO 运行时上并发下载通过第 1 级裁剪的 Manifest 文件并推送 Entry
        rt.io().spawn(async move {
            let result = futures::stream::iter(manifest_file_contexts)
                .try_for_each_concurrent(concurrency_limit_manifest_files, |ctx| async move {
                    ctx.fetch_manifest_and_stream_manifest_entries().await
                })
                .await;
            if let Err(error) = result {
                let _ = channel_for_manifest_error.send(Err(error)).await;
            }
        });
        // ... 随后在 rt.cpu() 上分别并发处理 Delete Entry 流与 Data Entry 流
    }
}
```

### 第 1 级裁剪：`ManifestEvaluator`

在下载任何 Manifest Avro 文件之前，`PlanContext` 会先将用户的表列谓词（如 `event_ts >= '2025-03-01'`）通过 `InclusiveProjection` 投影为分区谓词，再交给 `ManifestEvaluator::eval`（`crates/iceberg/src/expr/visitors/manifest_evaluator.rs:69-92`）去比对 `ManifestFile.partitions` 中的每个 `FieldSummary`（`contains_null`、`contains_nan`、`lower_bound`、`upper_bound`）。如果返回 `Ok(false)`（`ROWS_CANNOT_MATCH`），整个 Manifest 文件直接跳过，连一次对象存储 `GET` 请求都不发。

### 第 2 级裁剪：`ExpressionEvaluator` + `InclusiveMetricsEvaluator`

当一个数据 Manifest 被下载并解包出存活的 `ManifestEntry`（`is_alive() == true`）后，CPU 线程池会执行 `TableScan::process_data_manifest_entry`（`crates/iceberg/src/scan/mod.rs:648-703`），连续进行两道文件级精筛：

```rust
// crates/iceberg/src/scan/mod.rs:665-702
if let Some(ref bound_predicates) = manifest_entry_context.bound_predicates {
    let BoundPredicates {
        snapshot_bound_predicate,
        partition_bound_predicate,
    } = bound_predicates.as_ref();

    let expression_evaluator_cache =
        manifest_entry_context.expression_evaluator_cache.as_ref();

    let expression_evaluator = expression_evaluator_cache.get(
        manifest_entry_context.partition_spec_id,
        partition_bound_predicate,
    )?;

    // 2a. 按该 DataFile 精确的 partition 元组裁剪
    if !expression_evaluator.eval(manifest_entry_context.manifest_entry.data_file())? {
        return Ok(());
    }

    // 2b. 按该 DataFile 的列级统计信息（lower_bounds / upper_bounds / null_value_counts）裁剪
    if !InclusiveMetricsEvaluator::eval(
        snapshot_bound_predicate,
        manifest_entry_context.manifest_entry.data_file(),
        false,
    )? {
        return Ok(());
    }
}

// 通过全部裁剪，关联 DeleteFileIndex 并发送 FileScanTask
planned_file_tx
    .send(Ok(build_result(manifest_entry_context).await?))
    .await?;
```

进入 `InclusiveMetricsEvaluator`（`crates/iceberg/src/expr/visitors/inclusive_metrics_evaluator.rs:45-120`），它遵循严格的**保守剪枝（Inclusive Pruning）**原则：只有 100% 确定文件内不可能存在满足条件的行时才返回 `ROWS_CANNOT_MATCH`（`false`），一旦统计信息缺失或遇到 `NaN` 等不确定情况则一律返回 `ROWS_MIGHT_MATCH`（`true`），绝不误删有效数据：

| 裁剪层级 | 执行器 | 依赖元数据 | 典型跳过效果 |
| --- | --- | --- | --- |
| 第 1 级（Manifest 级） | `ManifestEvaluator` | `ManifestFile.partitions` 分区上下界摘要 | 跳过无关时间/分区范围的整批 Manifest，省去元数据下载 |
| 第 2a 级（文件分区级） | `ExpressionEvaluator` | `DataFile.partition` 精确分区值 | 在混合分区 Manifest 中跳过不匹配分区的数据文件 |
| 第 2b 级（文件统计级） | `InclusiveMetricsEvaluator` | `DataFile` 的 `lower_bounds` / `upper_bounds` / `null_counts` / `nan_counts` | 对非分区列（如 `order_id = 42`）也能跳过绝大部分 Parquet 文件 |
| 第 3 级（Parquet 内部） | `ArrowReader`（RowGroup / PageIndex / BloomFilter） | Parquet Footer、Offset/Column Index、Bloom Filter | 在打开的文件内部继续跳过无关 Row Group 与 Data Page |

---

## 3.2 `FileScanTask` 与 `ArrowReader` 流式读取

经过两级裁剪并关联好删除文件后，每个需要读取的数据文件会被封装成一个**完全自包含、可跨网络序列化**的 `FileScanTask`（`crates/iceberg/src/scan/task.rs:43-157`）。注意它直接携带了：
- `file_size_in_bytes`（用于读取 Parquet Footer 时直接算偏移，省去一次 `HEAD` 请求）；
- `schema` 与 `project_field_ids`（列裁剪后的目标 `field_id` 列表）；
- `predicate`（剩余过滤谓词，用于下推到 Parquet Row Group 与行过滤）；
- `deletes: Vec<FileScanTaskDeleteFile>`（需合并到该数据文件的删除文件列表）；
- `partition` 与 `partition_spec`（对 `Identity` 分区列可直接用分区常量合成，无需从 Parquet 读取）；
- `name_mapping`（兼容历史无 `field_id` 的旧 Parquet 文件）。

拿到 `FileScanTaskStream` 后，`ArrowReader::read`（`crates/iceberg/src/arrow/reader/pipeline.rs:65-115`）将其转化为并发的 Arrow `RecordBatch` 流：

```rust
// crates/iceberg/src/arrow/reader/pipeline.rs:65-115 (节选)
impl ArrowReader {
    /// 消费 FileScanTaskStream 并返回包含 RecordBatch 流与扫描指标的 ScanResult
    pub fn read(self, tasks: FileScanTaskStream) -> Result<ScanResult> {
        let concurrency_limit_data_files = self
            .options
            .data_file_concurrency_limit()
            .expect("reader construction sets concurrency")
            .max(1);
        let scan_metrics = ScanMetrics::new();

        let task_reader = FileScanTaskReader {
            batch_size: self.options.batch_size(),
            file_io: self.file_io,
            delete_file_loader: self
                .delete_file_loader
                .with_scan_metrics(scan_metrics.clone()),
            row_group_filtering_enabled: self.options.row_group_filtering_enabled(),
            row_selection_enabled: self.options.row_selection_enabled(),
            bloom_filter_enabled: self.options.bloom_filter_enabled(),
            parquet_read_options: self.options.parquet_options().clone(),
            scan_metrics: scan_metrics.clone(),
            runtime: self.runtime,
        };

        // 并发度 > 1 时使用 try_buffer_unordered + try_flatten_unordered 并发拉取多个 Parquet 文件
        let stream: ArrowRecordBatchStream = if concurrency_limit_data_files == 1 {
            Box::pin(tasks.and_then(move |task| task_reader.clone().process(task)).try_flatten())
        } else {
            Box::pin(
                tasks
                    .map_ok(move |task| task_reader.clone().process(task))
                    .try_buffer_unordered(concurrency_limit_data_files)
                    .try_flatten_unordered(concurrency_limit_data_files),
            )
        };

        Ok(ScanResult::new(stream, scan_metrics))
    }
}
```

在底层 IO 优化上，`crates/iceberg/src/arrow/reader/mod.rs:25-35` 定义了三组与 DataFusion / `object_store` 对齐的默认参数：
- `DEFAULT_METADATA_SIZE_HINT = 512 KiB`：单次后缀预取 Parquet Footer，避免两次往返；
- `DEFAULT_RANGE_COALESCE_BYTES = 1 MiB`：间隔小于 1 MiB 的相邻列块 Range 请求自动合并，大幅降低 S3 请求次数；
- `DEFAULT_RANGE_FETCH_CONCURRENCY = 10`：单文件内最多并发拉取 10 个合并后的字节区间。

---

## 3.3 Merge-on-Read：Position Deletes、Equality Deletes 与 V3 Deletion Vector

在高频实时更新/删除场景下，如果每次 `DELETE` 或 `UPDATE` 都把整个 256 MiB 的 Parquet 文件重写一遍（即 Copy-on-Write, CoW），写入放大会高到不可接受。因此 Iceberg V2 引入了 **Merge-on-Read（MoR，读时合并）**：写入时只追加体积很小的 **Delete File**，真正查询时再由读取器把被删掉的行过滤掉。

Iceberg 规范包含三种删除形态，`iceberg-rust` 的 `DeleteFileIndex`（`crates/iceberg/src/delete_file_index.rs:56-65`）已全部原生索引支持：

```rust
// crates/iceberg/src/delete_file_index.rs:56-65
struct PopulatedDeleteFileIndex {
    /// 未分区表的全局等值删除文件
    global_equality_deletes: Vec<Arc<DeleteFileContext>>,
    /// 按分区元组索引的等值删除文件（Equality Deletes）
    eq_deletes_by_partition: HashMap<Struct, Vec<Arc<DeleteFileContext>>>,
    /// 按分区元组索引的位置删除文件（Position Deletes）
    pos_deletes_by_partition: HashMap<Struct, Vec<Arc<DeleteFileContext>>>,
    /// 精确绑定到单个数据文件路径的位置删除文件（通过 referenced_data_file 或 file_path 上下界相等推断）
    pos_deletes_by_path: HashMap<String, Vec<Arc<DeleteFileContext>>>,
    /// V3 Deletion Vector（基于 Puffin + Roaring Bitmap，每个数据文件在单快照下至多一个，优先级高于旧位置删除文件）
    dvs_by_referenced_data_file: HashMap<String, Arc<DeleteFileContext>>,
}
```

三种删除机制的语义与读取开销对比如下：

| 删除类型 | 文件内容 | 匹配规则（Sequence Number） | 读取端应用方式 |
| --- | --- | --- | --- |
| Position Deletes（位置删除） | `(file_path, pos)` 二元组 | `delete_seq >= data_seq` | 合并进按文件路径索引的 `DeleteVector`（Roaring64Bitmap），直接下推为 Parquet `RowSelection` 跳过对应行号 |
| Equality Deletes（等值删除） | 指定 `equality_ids` 列的键值（如 `id = 1001`） | `delete_seq > data_seq`（严格大于，避免误删同快照新插入的同主键行） | 加载后编译成等价的逻辑过滤谓词，在 `RecordBatch` 层面执行行级反选过滤 |
| V3 Deletion Vector（DV） | Puffin 文件中的压缩位图 | `referenced_data_file` 精确指向单个数据文件 | 直接加载为 `DeleteVector`，取代该文件的历史 Position Delete 文件 |

### 避免惊群效应：`DeleteFilter` 的单飞加载（Single-Flight Loading）

在生产环境中，一个分区级的 Position Delete 文件往往同时被几十个数据文件引用。如果 16 个并发读取 `FileScanTask` 的异步任务同时发现需要这个 Delete 文件，如果不加协调就会向 S3 发起 16 次重复下载！

`crates/iceberg/src/arrow/delete_filter.rs:33-119` 展示了一个非常教科书级别的 Rust 异步并发设计：

```rust
// crates/iceberg/src/arrow/delete_filter.rs:33-56
enum EqDelState {
    Loading(Arc<Notify>),
    Loaded(Predicate),
}

enum PosDelState {
    /// 已有某个任务正在加载该位置删除文件，其余任务挂在 PosDelAttempt 上等待完成或失败
    Loading(Arc<PosDelAttempt>),
    /// 已完全加载并合并进 delete_vectors，后续查询零阻塞同步读取
    Loaded,
}

struct DeleteFileFilterState {
    delete_vectors: HashMap<String, Arc<Mutex<DeleteVector>>>,
    equality_deletes: HashMap<String, EqDelState>,
    positional_deletes: HashMap<String, PosDelState>,
}
```

配合 `PosDelLoadGuard`（RAII 守卫）：
- 第一个请求该删除文件的任务拿到 `PosDelLoadAction::Load(guard)` 负责下载并合并；
- 其余并发任务拿到 `PosDelLoadAction::WaitFor(wait)`，在锁外异步等待 `OwnedNotified`，绝不重复下载；
- 如果加载任务中途 Panic 或被取消，`PosDelLoadGuard` 的 `Drop` 实现会自动清除 `Loading` 状态并唤醒所有等待者，彻底杜绝死锁。

读路径已经彻底剖析完毕。下一章我们将转向写路径，看看 `iceberg-rust` 如何通过分层组合的 Writer 写出 Parquet 数据文件，又如何借助 `Transaction` API 和指数退避乐观并发控制（OCC）把变更安全原子地提交到 Catalog。


---

<a id="part-4"></a>

## 第 4 章：写入器、事务 API 与乐观并发控制

理解了 Iceberg 如何高效“读”之后，我们来看它如何安全高效地“写”。在对象存储上向湖仓表写入数据，天然分为两个解耦的阶段：

1. **数据文件写出阶段（Data Writing）**：计算节点把内存中的 Arrow `RecordBatch` 按分区规则路由、按目标文件大小切分滚动、编码为 Parquet 文件并写入对象存储，同时顺手收集每列的 Min/Max/Null/NaN 统计信息，产出 `Vec<DataFile>`。此时表元数据完全未变，即使写入任务崩溃，也不会污染表状态。
2. **事务提交阶段（Transaction Commit）**：通过 `Transaction` API 把 `Vec<DataFile>` 打包写入新的 Manifest Avro 文件与 ManifestList，组装 `TableRequirement` + `TableUpdate` 发给 Catalog 做原子切换；如果期间有其他写入者抢先提交导致冲突，则自动拉取最新快照、重新应用变更并重试。

本章将沿着这两条主线，逐层拆解 `crates/iceberg/src/writer/` 与 `crates/iceberg/src/transaction/` 的核心源码。

---

## 4.1 分层可组合的 Writer 架构

数据写入在不同场景下的需求千差万别：有时写未分区表，有时写已按分区排好序的批处理流（只需保持 1 个活跃文件句柄），有时写乱序的实时流（需要同时向几十个分区扇出写入），有时还要写 Position Delete 或 Equality Delete 文件。

如果把这些逻辑全耦合进一个庞大的 `TableWriter` 类里，很快就会变成难以维护的巨石。`iceberg-rust` 在 `crates/iceberg/src/writer/mod.rs:20-39` 采用了**四层积木式组合架构**：

```text
[第 4 层：分区路由层 PartitioningWriter]
   ├── UnpartitionedWriter（未分区表）
   ├── ClusteredWriter（输入已按分区排序，内存中仅维护 1 个活跃 Writer，低内存占用）
   └── FanoutWriter（乱序输入，HashMap<Struct, Writer> 同时维护多个活跃分区 Writer）
          │
          ▼ 持有内层 IcebergWriterBuilder
[第 3 层：逻辑文件层 IcebergWriter]
   ├── DataFileWriter（为产出文件标记 DataContentType::Data 与 partition 元组）
   ├── PositionDeleteFileWriter（产出位置删除文件）
   └── EqualityDeleteFileWriter（产出等值删除文件）
          │
          ▼ 持有 RollingFileWriter
[第 2 层：滚动切分层 RollingFileWriter]
   └── 监控已写入字节数，超过目标大小阈值（如 512 MiB）自动关闭当前文件并滚动开启新文件
          │
          ▼ 持有物理 FileWriterBuilder
[第 1 层：物理格式层 FileWriter]
   └── ParquetWriter（封装 parquet::arrow::AsyncArrowWriter，写入时同步采集列统计信息）
```

### 第 1 层：`ParquetWriterBuilder`

在 `crates/iceberg/src/writer/file_writer/parquet_writer.rs:62-100`，`ParquetWriterBuilder` 负责对接 `parquet-rs`，它有两个非常贴心的工程细节：
- `ParquetWriterBuilder::from_table_properties` 会自动把表属性中的 `write.parquet.*`（压缩算法、Row Group 大小、字典编码等）翻译为 `WriterProperties`，无需调用方手动搬运；
- 关闭文件时，直接从 `ParquetMetaData` 的每个 `ColumnChunkMetaData` 提取 `lower_bounds` / `upper_bounds` / `null_value_counts` / `column_sizes`，并结合 `NanValueCountVisitor` 统计浮点 `NaN` 计数，直接填进 `DataFileBuilder`——这就是第 3 章 `InclusiveMetricsEvaluator` 赖以裁剪的数据来源！

### 第 3 层：`DataFileWriter`

`DataFileWriter`（`crates/iceberg/src/writer/base_writer/data_file_writer.rs:67-113`）极其轻量，它把物理写和滚动切分全部委托给 `RollingFileWriter`，只在 `close()` 时把 Iceberg 的逻辑语义（`DataContentType::Data`、`partition` 元组、`partition_spec_id`）贴到每个生成的 `DataFile` 上：

```rust
// crates/iceberg/src/writer/base_writer/data_file_writer.rs:67-113
pub struct DataFileWriter<B: FileWriterBuilder, L: LocationGenerator, F: FileNameGenerator> {
    inner: Option<RollingFileWriter<B, L, F>>,
    partition_key: Option<PartitionKey>,
}

#[async_trait::async_trait]
impl<B, L, F> IcebergWriter for DataFileWriter<B, L, F>
where
    B: FileWriterBuilder,
    L: LocationGenerator,
    F: FileNameGenerator,
{
    async fn write(&mut self, batch: RecordBatch) -> Result<()> {
        if let Some(writer) = self.inner.as_mut() {
            writer.write(&self.partition_key, &batch).await
        } else {
            Err(Error::new(ErrorKind::Unexpected, "Writer is not initialized!"))
        }
    }

    async fn close(&mut self) -> Result<Vec<DataFile>> {
        if let Some(writer) = self.inner.take() {
            writer
                .close()
                .await?
                .into_iter()
                .map(|mut res| {
                    // 标记为数据文件并绑定所属分区元组与分区规范 ID
                    res.content(DataContentType::Data);
                    if let Some(pk) = self.partition_key.as_ref() {
                        res.partition(pk.data().clone());
                        res.partition_spec_id(pk.spec().spec_id());
                    }
                    res.build()
                        .map_err(|e| invalid_data!("Failed to build data file: {e}"))
                })
                .collect()
        } else {
            Err(Error::new(ErrorKind::Unexpected, "Data file writer has been closed."))
        }
    }
}
```

### 第 4 层：`FanoutWriter` vs `ClusteredWriter`

对于分区表写入，`FanoutWriter`（`crates/iceberg/src/writer/partitioning/fanout_writer.rs:42-115`）内部维护了一张 `HashMap<Struct, B::R>`，遇到新分区值时懒创建对应的内层 Writer：

```rust
// crates/iceberg/src/writer/partitioning/fanout_writer.rs:42-115 (节选)
pub struct FanoutWriter<B, I = DefaultInput, O = DefaultOutput>
where
    B: IcebergWriterBuilder<I, O>,
    O: IntoIterator + FromIterator<<O as IntoIterator>::Item>,
    <O as IntoIterator>::Item: Clone,
{
    inner_builder: B,
    /// 以分区元组 Struct 为 key，为每个活跃分区维持一个独立的内层 Writer
    partition_writers: HashMap<Struct, B::R>,
    output: Vec<<O as IntoIterator>::Item>,
    _phantom: PhantomData<I>,
}

#[async_trait]
impl<B, I, O> PartitioningWriter<I, O> for FanoutWriter<B, I, O>
// ...
{
    async fn write(&mut self, partition_key: PartitionKey, input: I) -> Result<()> {
        let writer = self.get_or_create_writer(&partition_key).await?;
        writer.write(input).await
    }

    async fn close(mut self) -> Result<O> {
        // 统一关闭所有分区 Writer，汇总所有产出的 DataFile
        for (_, mut writer) in self.partition_writers {
            self.output.extend(writer.close().await?);
        }
        Ok(O::from_iter(self.output))
    }
}
```

两类分区写入器的选型权衡非常清晰：

| 分区写入器 | 输入排序要求 | 内存占用 | 适用场景 |
| --- | --- | --- | --- |
| `ClusteredWriter` | 必须按分区键聚簇排序（乱序会报错） | 低（任意时刻仅 1 个活跃 Parquet Writer 缓冲） | Spark / DataFusion 批处理写入（前置 Sort 算子） |
| `FanoutWriter` | 无需排序，支持任意乱序 | 与同时活跃的分区数成正比 | Kafka / Flink 等实时流式写入 |

---

## 4.2 `Transaction` API 与有状态 Action 设计

拿到写入器返回的 `Vec<DataFile>` 后，就需要通过 `Transaction`（`crates/iceberg/src/transaction/mod.rs:86-197`）将其原子提交到表中。

在当前 `v0.10.1` 代码库中，`Transaction` 已经原生支持组合以下多种原子操作（`crates/iceberg/src/transaction/mod.rs:158-196`）：
- `fast_append()`（`FastAppendAction`）：快速追加数据文件（只写一个新的 Manifest，不合并重写历史 Manifest，写入延迟最低）；
- `update_schema()`（`UpdateSchemaAction`）：基于 Field ID 的列演进；
- `update_table_properties()` / `update_location()` / `update_statistics()` / `replace_sort_order()` / `upgrade_table_version()`；
- `expire_snapshots()`（`ExpireSnapshotsAction`）：过期历史快照。

> **源码现状说明**：Iceberg 规范中的 `Operation::Overwrite` 枚举已定义在 `crates/iceberg/src/spec/snapshot.rs:47`，且 `crates/iceberg/src/cow_rewrite/` 已实现了 Copy-on-Write 重写规划与执行模块；但面向用户的 `Transaction::overwrite()` 顶层便捷方法在当前 `v0.10.1` 尚未直接暴露在 `Transaction` 上，当前最成熟的数据提交动作是 `fast_append()`，底层由 `SimpleSnapshotProducer` / `MergingSnapshotProducer`（`crates/iceberg/src/transaction/snapshot/`）驱动。

`Transaction` 允许用户在**单次原子提交中串联多个 Action**（例如先 `update_schema` 再 `fast_append`）。为此，`crates/iceberg/src/transaction/action.rs:40-80` 引入了一个非常精巧的 `TransactionAction` trait：

```rust
// crates/iceberg/src/transaction/action.rs:40-67 (节选)
#[async_trait]
pub(crate) trait TransactionAction: Clone + Send + Sync + 'static {
    /// 单次逻辑执行在 OCC 重试期间持久保留的私有状态（例如已写出的新 Manifest 缓存）
    type State: Send + Sync + 'static;

    fn new_state(&self) -> Self::State;

    /// 基于当前事务本地视角的 table 生成本轮尝试的 ActionCommit（updates + requirements）
    async fn commit(&self, state: &mut Self::State, table: &Table) -> Result<ActionCommit>;
}
```

为什么要专门区分**不可变的 Action 意图**与**可变的重试持久状态 `State`**？
答案就在下一节的乐观并发重试里：当 `FastAppendAction` 第一次尝试提交时，它已经把新增的 `DataFile` 写进了一个 Manifest Avro 文件（且留空了 `snapshot_id` 和 `sequence_number` 以利用第 1 章提到的继承机制）。如果提交遇到并发冲突需要重试，借助 `State`（`SimpleSnapshotProducer`），重试时可以直接复用之前已经写好的新 Manifest 文件，只需基于最新快照重新生成一个极轻量的 `ManifestList` 即可，大幅降低重试开销！

---

## 4.3 乐观并发控制（OCC）重试与快照隔离

多个计算引擎同时往同一张 Iceberg 表写数据时，并不需要分布式锁（悲观锁）。Iceberg 采用的是**乐观并发控制（Optimistic Concurrency Control, OCC）**：

1. **假设无冲突**：每个写入者各自独立把 Parquet 数据文件写到对象存储的唯一 UUID 路径上，互不干扰。
2. **提交时检验（Validate & Commit）**：`Transaction::do_commit` 加载最新表元数据，按序重放所有 Action 生成 `TableRequirement`（如 `RefSnapshotIdMatch { ref: "main", snapshot_id: old_snap_id }`）和 `TableUpdate`（如 `AddSnapshot` + `SetSnapshotRef`），发送给 `catalog.update_table(table_commit)`。
3. **冲突自动退避重试**：如果另一位写入者抢先一步把 `main` 推进到了 `other_snap_id`，Catalog 返回带 `retryable = true` 的 `CatalogCommitConflicts` 错误；外层 `backon` 指数退避重试器捕获该错误，等待带抖动的延迟后重新调用 `do_commit`，拉取最新表元数据重新基于 `other_snap_id` 构造新快照再次提交！

来看 `Transaction::commit` 与 `do_commit` 的完整实现（`crates/iceberg/src/transaction/mod.rs:202-283`）：

```rust
// crates/iceberg/src/transaction/mod.rs:202-283 (节选核心逻辑)
pub async fn commit(self, catalog: &dyn Catalog) -> Result<Table> {
    if self.table.readonly() {
        return Err(Error::new(
            ErrorKind::PreconditionFailed,
            "Cannot modify a read-only table",
        )
        .with_context("table", self.table.identifier().to_string()));
    }

    if self.actions.is_empty() {
        return Ok(self.table);
    }

    // 从表属性读取 commit.retry.* 参数，构建带随机抖动（jitter）的指数退避策略
    let table_props = self.table.metadata().table_properties();
    let backoff = Self::build_backoff(table_props)?;
    let tx = self;

    // 仅当错误标记为 retryable()（如 REST 409 Conflict）时自动重试
    (|mut tx: Transaction| async {
        let result = tx.do_commit(catalog).await;
        (tx, result)
    })
    .retry(backoff)
    .sleep(tokio::time::sleep)
    .context(tx)
    .when(|e| e.retryable())
    .await
    .1
}

async fn do_commit(&mut self, catalog: &dyn Catalog) -> Result<Table> {
    // 1. 每次尝试前先向 Catalog 刷新最新表状态
    let refreshed = catalog.load_table(self.table.identifier()).await?;
    if self.table.metadata() != refreshed.metadata()
        || self.table.metadata_location() != refreshed.metadata_location()
    {
        // 本地基线已过期，切换到最新基线重新应用事务动作
        self.table = refreshed.clone();
    }

    let mut current_table = self.table.clone();
    let mut existing_updates: Vec<TableUpdate> = vec![];
    let mut existing_requirements: Vec<TableRequirement> = vec![];

    // 2. 在事务本地视图上依次执行每个 Action，合并去重 requirements
    for entry in self.actions.iter_mut() {
        let action_commit = entry.commit(&current_table).await?;
        current_table = Self::apply(
            current_table,
            action_commit,
            &mut existing_updates,
            &mut existing_requirements,
        )?;
    }

    // 3. 打包成 TableCommit 提交给 Catalog 执行原子 CAS
    let table_commit = TableCommit::builder()
        .ident(self.table.identifier().to_owned())
        .updates(existing_updates)
        .requirements(existing_requirements)
        .build();

    let result = catalog.update_table(table_commit).await?;
    Ok(self
        .table
        .clone()
        .with_metadata(result.metadata_ref())?
        .with_metadata_location(result.metadata_location().to_string()))
}
```

### 快照隔离（Snapshot Isolation）是如何自然成立的？

由于所有数据文件、Manifest、ManifestList 和 `metadata.json` 一经写入即**不可变**：
- **读不阻塞写**：正在扫描快照 S1 的查询任务永远只读 S1 指向的不可变文件，哪怕并发写入已经把表推进到 S2、S3，旧查询也完全不受影响，看到的是绝对一致的 S1 视图。
- **写不阻塞读**：新写入者在提交完成前的全部文件对读者不可见；一旦 Catalog 原子切换指针指向 S2，新发起的查询立刻看到完整的新快照，绝不会出现“只看到一半文件”的脏读现象。
- **多动作要求去重（`merge_requirements`）**：注意 `crates/iceberg/src/transaction/mod.rs:133-156`，当一个事务包含多个 Action 时，Catalog 检验的是提交前的基线状态，因此 `merge_requirements` 对同一目标（如同一个 `main` 分支）只保留**第一条**基线断言，避免后续 Action 基于事务内中间态生成的断言误判冲突。

下一章作为本系列的收官之章，我们将把视野拉高到整个湖仓生态：探讨 `iceberg-rust` 如何为 Apache DataFusion 等查询引擎提供集成边界、对比 Iceberg 与 Delta Lake 的架构权衡，并总结 `iceberg-rust` 值得借鉴的 Rust 系统工程实践。


---

<a id="part-5"></a>

## 第 5 章：DataFusion 集成边界、生态权衡与 Rust 设计启示

前四章我们走完了 `iceberg-rust` 从表规范、Catalog/OpenDAL、扫描裁剪到事务写入的全链路。作为收官之章，本章将回答三个架构级问题：

1. **查询引擎（以 Apache DataFusion 为代表）是如何与 `iceberg-rust` 对接的？**
2. **在湖仓一体表格式选型中，Apache Iceberg 与 Delta Lake 的核心权衡是什么？**
3. **通读 `iceberg-rust` 源码后，有哪些值得在大型 Rust 系统项目中复用的 API 设计经验？**

---

## 5.1 `iceberg-rust` 与 DataFusion 的集成边界

> **仓库结构说明**：在早期的 `iceberg-rust` 版本中，`iceberg-datafusion` 曾作为子 crate 存放在 `crates/integrations/datafusion/`；而在本指南分析的 `v0.10.1`（commit `70d169c`）中，`crates/integrations/` 下已仅保留通用缓存扩展 `cache-moka`（`crates/integrations/cache-moka/src/lib.rs`），DataFusion 集成被解耦出主仓库独立演进，以避免 `iceberg` 核心库被上游查询引擎高频发版牵制。

尽管独立发版，但翻看 `crates/iceberg/src/` 的源码注释与公开 API（例如 `crates/iceberg/src/scan/task.rs:125-128` 明确提到 DataFusion 的有序扫描优化器，`crates/iceberg/src/arrow/reader/mod.rs:33-35` 明确对齐 DataFusion 的 `ParquetOptions::metadata_size_hint`），可以清晰地看到 `iceberg` 核心库为 DataFusion（以及任何基于 Arrow 的原生查询引擎）精心设计的**标准集成契约**：

```text
SQL 查询 (SELECT id, amount FROM orders WHERE ts >= '2025-03-01')
   │
   ▼ [DataFusion 逻辑规划层]
IcebergTableProvider (实现 datafusion::catalog::TableProvider)
   ├── schema()                   ──► iceberg::arrow::schema_to_arrow_schema(table.metadata().current_schema())
   ├── supports_filters_pushdown()──► 将 DataFusion Expr 转换为 iceberg::expr::Predicate
   └── scan(projection, filters)  ──► 构造 IcebergTableScan (ExecutionPlan)
          │
          ▼ [DataFusion 物理执行层]
IcebergTableScan (实现 datafusion::physical_plan::ExecutionPlan)
   ├── execute(partition, ctx)
   │     1) table.scan()
   │             .select(projected_column_names)   // 列裁剪下推
   │             .with_filter(iceberg_predicate)   // 谓词下推（驱动两级元数据裁剪 + Parquet 过滤）
   │             .build()?.plan_files().await?     // 生成 FileScanTaskStream
   │     2) table.reader_builder().build()
   │             .read(file_scan_task_stream)?     // 返回 ArrowRecordBatchStream
   │     3) 包装为 DataFusion SendableRecordBatchStream 向上游算子流式吐出 RecordBatch
```

这背后体现了一条极为清晰的职责边界：

| 层次 | DataFusion 负责 | `iceberg-rust` 负责 |
| --- | --- | --- |
| 语法与逻辑优化 | SQL 解析、Join 重排、聚合/窗口算子、公共子表达式消除 | 提供 `Table::metadata()`、Arrow Schema 映射与 `Predicate` 表达式模型 |
| 物理计划与裁剪 | 将投影列下标与过滤表达式下推给 `TableProvider::scan` | 在 `TableScan::plan_files()` 中执行 ManifestList / Manifest 两级裁剪并关联 Delete 文件 |
| 数据读取与解码 | 多分区并发调度、内存池限额、算子流水线执行 | 通过 `ArrowReader` 执行 Parquet Range 合并读取、RowGroup/BloomFilter 过滤、MoR 删除合并与 Schema 演进投影 |
| 元数据检查与缓存 | 将系统表（如 `tbl$snapshots`）暴露为可查询视图 | `crates/iceberg/src/inspect/` 直接生成元数据表的 Arrow 流；`crates/integrations/cache-moka/` 提供 `ObjectCacheProvide` 缓存 Manifest |

### 源码印证 1：`Table` 入口与可插拔缓存（`crates/iceberg/src/table.rs` & `cache-moka`）

对于 DataFusion 这类常驻服务进程而言，如果每条查询都重新从 S3 下载 Avro Manifest 文件，元数据延迟将成为瓶颈。`iceberg-rust` 通过 `TableBuilder`（`crates/iceberg/src/table.rs:37-120`）内置了元数据缓存开关与大小配置，并通过 `crates/integrations/cache-moka/src/lib.rs:42-90` 提供了基于 `moka` 的并发缓存实现：

```rust
// crates/integrations/cache-moka/src/lib.rs:42-90 (节选)
/// 使用 Moka 为 Manifest 与 ManifestList 提供默认 32 MiB 内存缓存
pub struct MokaObjectCacheProvider {
    manifest_cache: MokaObjectCache<String, Arc<Manifest>>,
    manifest_list_cache: MokaObjectCache<String, Arc<ManifestList>>,
}

impl ObjectCacheProvide for MokaObjectCacheProvider {
    fn manifest_cache(&self) -> &dyn ObjectCache<String, Arc<Manifest>> {
        &self.manifest_cache
    }

    fn manifest_list_cache(&self) -> &dyn ObjectCache<String, Arc<ManifestList>> {
        &self.manifest_list_cache
    }
}
```

因为 Iceberg 的所有 Manifest 和 ManifestList 文件都是**不可变的（Immutable）**，缓存键直接用文件路径即可，**天然不存在缓存失效与一致性难题**！

### 源码印证 2：面向查询优化器的物理排序透传（`crates/iceberg/src/scan/task.rs:121-139`）

细读 `FileScanTask` 的字段设计，会发现它不仅传递了路径和谓词，还特意区分了 `sort_order_id: Option<i32>` 和 `sort_order: Option<SortOrderRef>`（`crates/iceberg/src/scan/task.rs:121-139`）。正如源码注释所述，这正是为了让 DataFusion 的有序扫描优化器能够识别底层 Parquet 文件的物理排序属性，从而在满足条件时直接消除上游昂贵的 `SortExec` 算子。

---

## 5.2 架构权衡：Apache Iceberg vs Delta Lake

在开放湖仓表格式领域，Apache Iceberg 与 Delta Lake 是最主流的两大方案。从底层元数据架构出发，两者的设计哲学差异非常鲜明：

| 维度 | Apache Iceberg | Delta Lake |
| --- | --- | --- |
| 元数据组织形态 | **三层树状快照**（`metadata.json` -> `ManifestList` -> `ManifestFile`） | **线性事务日志**（`_delta_log/00000N.json` + 定期 Parquet Checkpoint） |
| 目录与原子提交依赖 | 强依赖 **Catalog**（REST / Glue / HMS / SQL）做指针 CAS，对象存储本身无需特殊条件写 | 早期依赖对象存储的 `PUT-if-absent`（如 S3 条件写或 DynamoDB 锁），近年也逐步引入 Catalog Managed Commits |
| 分区机制 | 原生**隐藏分区（Hidden Partitioning）**与原地分区演进，用户无需感知物理分区列 | 传统 Hive 风格显式分区，近年通过 **Liquid Clustering** 弱化静态分区需求 |
| 行级删除（MoR） | V2 Position / Equality Deletes；V3 引入基于 Puffin 的 **Deletion Vector** | 较早引入基于 Roaring Bitmap 的 **Deletion Vector（DV）** |
| 元数据裁剪扩展性 | 树状分层摘要（ManifestList -> Manifest），大表增量提交只需复用未变子树，避免重写大 Checkpoint | 需定期把累积 JSON 合并为 Parquet Checkpoint，高并发小提交时日志回放压力较大 |
| 生态与引擎中立性 | Apache 顶级项目，REST Catalog 规范被 Snowflake、AWS、Google BigQuery、Spark、Flink、Trino、DataFusion 广泛采纳 | 与 Databricks / Spark 生态结合最紧密，UniForm 正致力于向 Iceberg 元数据兼容 |

**选型直觉**：
- 如果你需要**多计算引擎真正平等地共享同一份湖仓表**（例如 Flink 写 + Spark 加工 + DataFusion/Trino/BigQuery 查），或者业务存在频繁的**分区策略演进**与**跨云 Catalog 治理**，Apache Iceberg 的规范中立性与树状元数据设计优势非常明显。
- 如果团队深度绑定 Spark/Databricks 生态、偏好极简的零外部 Catalog 部署（仅靠对象存储条件写落地），Delta Lake 的日志模型则上手更直接。

---

## 5.3 从 `iceberg-rust` 学到的 5 条 Rust 系统设计启示

通读 `iceberg-rust` 的核心代码，它不仅是一份规范实现，更是现代异步 Rust 工程实践的优秀范本：

1. **用类型系统消灭非法状态（Make Illegal States Unrepresentable）**
   在 `Snapshot`（`crates/iceberg/src/spec/snapshot.rs:114-119`）中，将 `first_row_id` 与 `added_rows` 合并为一个 `Option<SnapshotRowRange>`，在编译期根除了 Java 实现中必须用大量 `if/else` 防御的“半空状态”。在 `DeleteFileIndexState`（`crates/iceberg/src/delete_file_index.rs:40-53`）中，用枚举清晰建模 `Populating` / `Populated(Box<...>)` / `Failed(Box<Error>)`，并主动对大变体 `Box` 装箱以控制枚举栈内存大小。

2. **IO 与 CPU 运行时显式隔离（`Runtime::io()` vs `Runtime::cpu()`）**
   在 `TableScan::plan_files()`（`crates/iceberg/src/scan/mod.rs:512-590`）中，下载 Avro Manifest 文件被派发到 `rt.io()`，而谓词求值与裁剪计算被派发到 `rt.cpu()`。在混合负载的数据系统里，这是防止高密度的反序列化/表达式计算饿死网络 IO 协程的关键手段。

3. **基于 `Notify` + RAII 守卫的无惊群单飞加载**
   `DeleteFilter`（`crates/iceberg/src/arrow/delete_filter.rs:33-119`）使用 `RwLock` + `tokio::sync::Notify` + `PosDelLoadGuard`（`Drop` 自动清理）实现了极其稳健的异步单飞去重：既防止了并发任务重复下载同一个 Delete 文件，又保证了即使加载任务被中途取消（Cancel Safety），等待者也能被唤醒而不会永久挂起。

4. **以 `StorageFactory` + `typetag` + `OnceLock` 解耦“可序列化配置”与“运行时资源”**
   `FileIO`（`crates/iceberg/src/io/file_io.rs:63-149`）把轻量可序列化的 `StorageConfig` / `StorageFactory` 和不可序列化的重量级连接池 `OnceLock<Arc<dyn Storage>>` 分离。这使得 `FileIO` 和 `FileScanTask` 既能在单机进程内高效复用连接，又能轻松序列化后分发到分布式 Worker 节点。

5. **正交组合优于继承（Builder + Trait 积木）**
   `writer` 模块用 `FileWriter` -> `RollingFileWriter` -> `DataFileWriter` -> `FanoutWriter`/`ClusteredWriter` 四层泛型组合，无需任何虚表动态分发（Zero-cost Static Dispatch），就能自由拼装出任意物理格式、滚动策略与分区策略的写入管线。

---

至此，Apache Iceberg-rust 的五章深度解析已全部完成。如在阅读过程中需要快速回查某个湖仓或 Rust 专有名词，请随时翻阅附录 [glossary.md](./glossary.md)。


---

<a id="part-6"></a>

## 术语表（Glossary）

本术语表用通俗中文解释本指南涉及的核心 **湖仓一体 / Apache Iceberg** 概念以及关键的 **Rust 工程术语**，方便阅读各章源码时随时对照查阅。

---

## 一、湖仓一体与 Apache Iceberg 核心术语

| 术语 | 中文释义与工程作用 | 对应源码参考 |
| --- | --- | --- |
| **Lakehouse（湖仓一体）** | 在低成本云对象存储（数据湖）之上引入开放表格式，从而提供 ACID 事务、Schema 演进与高性能索引（数据仓库能力）的新一代数据架构。 | — |
| **TableMetadata（表元数据）** | Iceberg 三级元数据树的顶层 JSON 文件（`vN.metadata.json`），记录表 UUID、所有历史 Schema/PartitionSpec、表属性以及所有有效快照。 | `crates/iceberg/src/spec/table_metadata.rs` |
| **Snapshot（快照）** | 表在某一时刻的完整、不可变状态视图。每次数据提交都会生成一个带唯一 `snapshot_id` 和单调递增 `sequence_number` 的新快照，是实现快照隔离与时间旅行的基础。 | `crates/iceberg/src/spec/snapshot.rs` |
| **Time Travel（时间旅行）** | 指定某个历史 `snapshot_id` 或时间戳来读取表在过去某一时刻的数据状态，常用于审计复现与误操作回滚。 | `crates/iceberg/src/scan/mod.rs` |
| **ManifestList（清单列表）** | 每个 Snapshot 指向的一个 Avro 文件，内部列出该快照包含的所有 `ManifestFile` 及其分区值上下界摘要，用于第一级分区裁剪与跨快照复用未变更 Manifest。 | `crates/iceberg/src/spec/manifest_list/` |
| **Manifest / ManifestFile（清单文件）** | 不可变的 Avro 文件，记录一批 `DataFile` 或 `DeleteFile` 的路径、状态（`ADDED` / `EXISTING` / `DELETED`）、分区元组与各列统计信息（`lower_bounds`、`upper_bounds`、`null_value_counts` 等）。 | `crates/iceberg/src/spec/manifest/` |
| **Field ID（列唯一编号）** | Iceberg 为 Schema 中每个字段（含嵌套字段）分配的永不复用的全局整数 ID。底层 Parquet 与列统计均绑定 Field ID 而非列名，使列重命名、增删与类型拓宽无需重写历史数据。 | `crates/iceberg/src/spec/schema/mod.rs` |
| **Hidden Partitioning（隐藏分区）** | 将分区定义为源业务列上的确定性变换函数（如 `Day(event_ts)`、`Bucket(16, user_id)`）。查询时用户只需过滤业务列，引擎自动推导分区谓词；分区策略可原地演进，无需重写老数据。 | `crates/iceberg/src/spec/partition.rs`、`transform.rs` |
| **Catalog（目录服务）** | 管理命名空间与表到当前 `metadata.json` 路径的映射，并提供原子比较并交换（CAS）能力，是 Iceberg ACID 事务的线性一致性协调者（如 REST、Glue、HMS、SQL、S3Tables）。 | `crates/iceberg/src/catalog/mod.rs` |
| **TableRequirement / TableUpdate** | 原子提交协议 `TableCommit` 的两大组成：`TableRequirement` 声明提交必须满足的前置断言（如当前快照 ID 匹配），`TableUpdate` 描述要应用的元数据变更动作。 | `crates/iceberg/src/catalog/mod.rs` |
| **OCC（Optimistic Concurrency Control，乐观并发控制）** | 写入时不加分布式锁，先各自写出不可变数据文件，提交时由 Catalog 校验前置断言；若遇并发冲突则刷新最新快照并按指数退避自动重试。 | `crates/iceberg/src/transaction/mod.rs` |
| **Snapshot Isolation（快照隔离）** | 事务隔离级别之一：读操作只看到查询开始时对应快照的不可变文件，读写互不阻塞，彻底消除脏读与不可重复读。 | `crates/iceberg/src/transaction/mod.rs` |
| **CoW（Copy-on-Write，写时复制）** | 更新或删除数据时直接重写受影响的整个数据文件。优点是读取性能最好、无需读时合并；缺点是高频小更新场景写入放大严重。 | `crates/iceberg/src/cow_rewrite/` |
| **MoR（Merge-on-Read，读时合并）** | 更新或删除时不重写原数据文件，而是追加轻量的 Delete File，查询读取时再把删除记录合并过滤掉。适合流式近实时更新与高频 CDC 场景。 | `crates/iceberg/src/arrow/delete_filter.rs` |
| **Position Delete（位置删除）** | 一种 MoR 删除文件，记录被删行的 `(file_path, row_position)` 二元组，读取端将其合并为位图并直接跳过对应行号。 | `crates/iceberg/src/delete_file_index.rs` |
| **Equality Delete（等值删除）** | 一种 MoR 删除文件，记录被删行的主键值（按 `equality_ids` 列匹配），写入端无需先查找旧行所在文件位置，但读取端过滤成本高于位置删除。 | `crates/iceberg/src/delete_file_index.rs` |
| **Deletion Vector（DV，删除向量）** | Iceberg V3 引入的紧凑位置删除结构，基于 Puffin 文件与 Roaring Bitmap 存储单个数据文件的被删行号集合，单快照下每个数据文件至多对应一个 DV，大幅降低小删除文件碎片。 | `crates/iceberg/src/delete_vector.rs`、`puffin/` |
| **Inclusive Pruning（保守裁剪）** | 文件裁剪的安全原则：只有 100% 证明某文件不可能包含满足谓词的行时才跳过；一旦统计信息缺失或存在 `NaN` 等不确定因素，必须保守保留该文件，绝不漏数据。 | `crates/iceberg/src/expr/visitors/inclusive_metrics_evaluator.rs` |
| **FileIO / OpenDAL** | `FileIO` 是 `iceberg-rust` 的统一文件访问门面；Apache OpenDAL 是统一的数据访问层，让 `iceberg-storage-opendal` 用同一套接口无缝对接 S3、GCS、OSS、ADLS、HDFS 等云存储。 | `crates/iceberg/src/io/file_io.rs`、`crates/storage/opendal/` |
| **Apache Arrow / RecordBatch** | 跨语言内存列式数据标准。`RecordBatch` 是 Arrow 中一批列向量的集合，是 `iceberg-rust` 读写器与 DataFusion 等原生计算引擎之间零拷贝交换数据的核心载体。 | `crates/iceberg/src/arrow/` |

---

## 二、Rust 工程与并发术语

| 术语 | 中文释义与在本项目中的典型用法 |
| --- | --- |
| **Trait / `#[async_trait]`** | Rust 的接口抽象机制。`Catalog`、`Storage`、`IcebergWriter` 等核心扩展点均定义为 Trait，借助 `async_trait` 宏支持动态分发（`dyn Catalog`、`dyn Storage`）下的异步方法。 |
| **`Arc<T>`（原子引用计数）** | 线程安全的共享所有权智能指针。`SchemaRef`（`Arc<Schema>`）、`TableMetadataRef`（`Arc<TableMetadata>`）在多线程扫描与缓存间零拷贝共享不可变元数据。 |
| **`OnceLock<T>`** | 标准库提供的线程安全单次延迟初始化容器。`FileIO` 用 `Arc<OnceLock<Arc<dyn Storage>>>` 实现存储客户端的按需懒加载与跨线程缓存。 |
| **`typetag::serde`** | 允许对 Trait Object（如 `Arc<dyn StorageFactory>`）进行自动多态序列化与反序列化的 Rust 生态宏，使 `FileIO` 能跨进程发送到分布式 Worker 节点重建。 |
| **RAII Guard（作用域守卫）** | 利用 Rust 的 `Drop` trait 在对象离开作用域时自动执行清理逻辑。例如 `PosDelLoadGuard` 确保加载位置删除文件的任务即使中途失败或被取消，也会释放加载标记并唤醒等待协程。 |
| **Backpressure（背压）** | 通过有界通道（`futures::channel::mpsc::channel(capacity)`）限制上游生产速度。`TableScan::plan_files()` 用有界通道串联 Manifest 读取与任务输出，防止规划速度远快于消费速度导致内存溢出。 |
| **Single-Flight（单飞去重）** | 多个并发请求同时需要加载同一份外部资源时，只放行第一个请求去执行真实 IO，其余请求通过 `tokio::sync::Notify` 挂起等待结果共享，避免惊群效应。 |
| **Exponential Backoff with Jitter（带抖动指数退避）** | 重试间隔按指数倍增（如 100ms -> 200ms -> 400ms）并叠加随机扰动，避免大量并发冲突的写入者在同一毫秒再次撞车（由 `backon` crate 实现）。 |
| **Workspace / Feature Flag** | Cargo 的多包管理与条件编译机制。`iceberg-storage-opendal` 用 `opendal-s3`、`opendal-gcs` 等 feature 按需编译云存储后端，避免引入冗余依赖。 |

