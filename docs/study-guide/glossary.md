# 术语表（Glossary）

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
