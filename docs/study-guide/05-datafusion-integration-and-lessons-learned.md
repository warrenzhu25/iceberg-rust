# 第 5 章：DataFusion 集成边界、生态权衡与 Rust 设计启示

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
