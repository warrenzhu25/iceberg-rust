# 第 4 章：写入器、事务 API 与乐观并发控制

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
