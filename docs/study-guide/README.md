> **零门槛先修**：如果直接读源码较吃力，建议先读 [原理与架构设计博客系列（通俗入门版）](../blog-zh-CN/README.md) · [原理博客单页版](../blog-zh-CN/iceberg-rust-blog-full.md) · [原理博客 EPUB](../blog-zh-CN/iceberg-rust-blog-zh-CN.epub)

> **在线阅读**：[单页完整版 Markdown（浏览器直接预览）](iceberg-rust-study-guide-full.md) · [Kindle EPUB 下载（2:1 等宽字体）](iceberg-rust-study-guide-zh-CN.epub)

# Apache Iceberg-rust 深度解析指南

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
