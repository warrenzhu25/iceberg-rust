# 第 3 章：表扫描、两级裁剪与 Merge-on-Read 删除文件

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
