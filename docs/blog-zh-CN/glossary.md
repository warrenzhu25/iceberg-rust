# 附录：Apache Iceberg 与 iceberg-rust 核心术语表（Glossary）

本术语表按架构层级将全书涉及的 **湖仓一体、Apache Iceberg 表规范、查询裁剪、事务与删除模型、云存储与 Rust 工程实践** 核心术语分为五大类，每条均提供“中英文对照 + 通俗释义 + 真实工程例子 + 对应章节”，方便阅读正文或面试复习时随时速查。

---

## 一、湖仓架构与三层元数据树

### 1. Lakehouse（湖仓一体）
- **通俗释义**：在廉价、开放的云对象存储（数据湖，如 S3 + Parquet）之上，引入一层严格规范的开放表格式（如 Apache Iceberg），从而在不绑定单一云厂商的前提下，提供传统数据仓库的 ACID 事务、版本控制、Schema 演进与高性能索引。
- **典型例子**：Flink 实时写入 S3 上的 Iceberg 表，同时由 DataFusion、Spark 和 Snowflake 共享查询，全程 0 数据搬迁。
- **参考章节**：第 00 章、第 05 章

### 2. TableMetadata（表元数据 / `metadata.json`）
- **通俗释义**：Iceberg 三层元数据树的顶层 JSON 文件（如 `v42.metadata.json`），是整张表的“总档案”。保存表 UUID、格式版本（V1/V2/V3）、全部历史 Schema 与 PartitionSpec、表属性、所有有效 Snapshot 列表、分支/标签引用表 `refs` 以及当前生效的 `current_snapshot_id`。
- **典型例子**：执行列重命名或回滚表版本时，只需生成一个新的 `v43.metadata.json` 并由 Catalog 原子切换指针即可生效。
- **参考章节**：第 01 章、第 02 章

### 3. Snapshot（快照）
- **通俗释义**：表在某一逻辑时刻的完整、不可变状态视图。每次成功提交数据变更都会生成一个带有表内唯一 `snapshot_id`（以及 V2+ 单调递增 `sequence_number`）的新快照，指向唯一的 `ManifestList` 文件。
- **典型例子**：通过 `table.scan().snapshot_id(S1)` 读取昨天凌晨 02:00 的快照视图，完全不受今日新写入干扰。
- **参考章节**：第 01 章

### 4. ManifestList（清单列表）
- **通俗释义**：每个快照对应唯一一个 Avro 二进制文件（规范命名为 `snap-<snapshot_id>-<attempt>-<uuid>.avro`），相当于快照的“总目录索引”。记录该快照包含哪些 `ManifestFile`、每个 Manifest 追踪的是数据还是删除文件、以及每个 Manifest 内部数据的分区值上下界摘要（`partitions: Vec<FieldSummary>`）。
- **典型例子**：新追加 10 个 Parquet 文件时，新快照的 ManifestList 直接复用历史 200 个未变更的 Manifest 指针，只需挂载 1 个新 Manifest。
- **参考章节**：第 01 章、第 03 章

### 5. Manifest / ManifestFile（清单文件）
- **通俗释义**：不可变的 Avro 二进制文件，内部包含多条 `ManifestEntry`（状态分为 `ADDED` / `EXISTING` / `DELETED`）。每条 Entry 包裹一个 `DataFile`，精确记录底层 Parquet/Delete 文件的路径、字节大小、行数、分区元组和以 `field_id` 为键的列级统计信息。
- **典型例子**：扫描 `order_id = 987654321` 时，引擎直接读 Manifest 中的 `lower_bounds`/`upper_bounds`，跳过 99% 无关 Parquet 文件。
- **参考章节**：第 01 章、第 03 章

### 6. Time Travel（时间旅行）与 Rollback（瞬时回滚）
- **通俗释义**：借助历史不可变快照，按 `snapshot_id` 或时间戳读取表在过去任意保留时刻的精确状态（时间旅行）；或把 `main` 分支指针原子拨回历史健康快照（毫秒级回滚 PB 级大表）。
- **典型例子**：ETL 脚本写错 10 TB 数据后，将 `main` 指向前一个快照，1 秒内恢复线上报表。
- **参考章节**：第 01 章

### 7. Branch & Tag / WAP（分支、标签与写-审-发模式）
- **通俗释义**：`TableMetadata.refs` 支持 Git 风格的零拷贝分支（Branch，可变指针）与标签（Tag，固定快照引用）。WAP（Write-Audit-Publish）利用临时分支先写入、再做质量审计、通过后原子 Fast-Forward 合并到 `main`。
- **典型例子**：日终对账前先写入 `audit_20260601` 分支，校验行数和金额无误后再原子发布到 `main`。
- **参考章节**：第 01 章、第 06 章

---

## 二、分区策略与 Schema 演进

### 8. Hidden Partitioning（隐藏分区）
- **通俗释义**：不要求用户手动维护冗余物理分区列（如 `dt`），而是将分区定义为业务源列（`source_id`）上的确定性变换函数（`Transform`，如 `day(event_time)`、`bucket(64, user_id)`）。查询时引擎自动将业务列过滤条件投影成分区过滤条件。
- **典型例子**：用户只写 `WHERE event_time >= '2026-06-01 08:00:00'`，引擎自动推导出 `event_time_day >= 2026-06-01` 并跳过历史分区。
- **参考章节**：第 02 章

### 9. Partition Evolution（原地分区演进）
- **通俗释义**：因为 `TableMetadata.partition_specs` 永久保留历史所有 `spec_id`，且每个 Manifest 记录自身所用的 `partition_spec_id`，修改分区策略（如从按月改为按天）只需追加新 `PartitionSpec` 并设为默认，旧数据无需重写 1 字节。
- **典型例子**：表前两年按 `month(event_time)`（`spec_id=0`）存放，第三年切为 `day(event_time)`（`spec_id=1`），跨年查询自动按各自 `spec_id` 分别裁剪。
- **参考章节**：第 02 章

### 10. Field ID（全局唯一列编号）
- **通俗释义**：表内每一个字段（含嵌套 `Struct`、`List` 元素、`Map` 键值）创建时分配的永不复用的全局递增整数 ID（记录在 `last_column_id`）。Parquet 文件头（`PARQUET:field_id`）与 Manifest 列统计全部认 ID 不认名字，彻底根除“删后重建同名列导致僵尸数据复活”。
- **典型例子**：把 `user_name` 重命名为 `customer_name` 时 `field_id` 不变，纯元数据操作 0 毫秒完成。
- **参考章节**：第 02 章

### 11. NameMapping（`schema.name-mapping.default`）
- **通俗释义**：用于零拷贝纳管历史无 `PARQUET:field_id` 的旧 Parquet 文件的回退映射表，将旧文件中的物理列名翻译成 Iceberg 表的 `field_id`。
- **典型例子**：把 50 TB 存量 Hive Parquet 原地注册为 Iceberg 表时，配置 `NameMapping` 即可免重写直接读取。
- **参考章节**：第 02 章、第 06 章

### 12. Object Storage Layout（`write.object-storage.enabled`）
- **通俗释义**：在写入新 Parquet 文件路径时自动插入 20 位二进制哈希切分成的四级前缀目录，把原本集中在单一分区目录前缀下的并发请求打散到大量 S3 前缀上，有效缓解 AWS S3 单前缀 `503 SlowDown` 限流。
- **典型例子**：将路径从 `/data/dt=2026-06-01/f1.parquet` 打散为 `/data/0110/1010/0011/11101000/dt=2026-06-01/f1.parquet`。
- **参考章节**：第 02 章、第 06 章

---

## 三、扫描规划与多级剪枝

### 13. Scan Planning（扫描规划）与 `FileScanTask`
- **通俗释义**：在真正下载 Parquet 数据前，由 `TableScan::plan_files()` 异步遍历元数据树、执行 L1（ManifestList）与 L2（DataFile）元数据裁剪并关联 Delete 文件，产出的一组自包含、可跨网络序列化的读取任务单元 `FileScanTask`（后续 L3 RowGroup 与 L4 PageIndex/行级过滤在 `ArrowReader` 内执行）。
- **典型例子**：分布式查询的 Coordinator 规划出 120 个 `FileScanTask`，序列化分发给 12 台 Worker 并行拉取 Parquet。
- **参考章节**：第 03 章、第 05 章

### 14. Inclusive Pruning（保守裁剪）与 `InclusiveMetricsEvaluator`
- **通俗释义**：文件级裁剪的安全铁律——宁可错留、绝不错杀。只有数学上 100% 证明文件内不可能存在满足谓词的行（例如查询值小于 `lower_bound` 或大于 `upper_bound`，或全列为空）时才跳过；统计缺失或遇 `NaN` 不确定边界时一律保守保留。
- **典型例子**：文件 `order_id` 范围为 `[100, 500]`，查 `order_id = 999` 直接跳过；查 `order_id = 300` 则保留交由下层精滤。
- **参考章节**：第 03 章

### 15. Zone Map（区间摘要）与 Bloom Filter（布隆过滤器）
- **通俗释义**：Zone Map 记录数据块/文件的 `[min, max]` 区间，配合排序数据剪枝效率极高；Bloom Filter 是紧凑的哈希位数组，专门克制随机无序高基数列（如随机 UUIDv4）的点查——它**零漏报（无 False Negative）**，只要判定“不存在”就 100% 不存在，但存在极小概率误报（False Positive），在 Iceberg 中需按列显式开启 `write.parquet.bloom-filter-enabled.column.<col>=true`。
- **典型例子**：按 `event_time` 排序靠 Zone Map 裁剪，对随机 `trace_id` 点查则开启 Parquet Bloom Filter 跳过绝大部分无关 Row Group。
- **参考章节**：第 03 章

### 16. Range Coalescing（区间合并）与 Footer 预取
- **通俗释义**：`ArrowReader` 针对云对象存储高 RTT 特性的 IO 优化。利用已知的 `file_size_in_bytes` 一步发起 `512 KiB` 后缀预取拿 Footer（省去 `HEAD` 请求）；并将间隔小于 `1 MiB`（`DEFAULT_RANGE_COALESCE_BYTES`）的相邻列块 Range GET 合并为单次连续请求。
- **典型例子**：宽表投影查询中相邻的多个小列块合并为少量连续 Range GET，大幅削减 S3 请求次数与尾延迟。
- **参考章节**：第 03 章、第 06 章

---

## 四、事务提交、CoW/MoR 与删除文件

### 17. OCC（Optimistic Concurrency Control，乐观并发控制）与 CAS
- **通俗释义**：写入时不加分布式悲观锁，各 Writer 独立上传不可变 Parquet 到唯一 UUID 路径；提交时打包 `TableCommit`（前置断言 `TableRequirement` + 变更列表 `TableUpdate`）发给 Catalog 做原子比较并交换（CAS）。若冲突（REST `409 Conflict`），拉取最新快照并按带抖动指数退避自动重试。
- **典型例子**：Writer A 与 B 同时追加数据，B 遇 `409` 后直接复用已写好的 Parquet 与 Manifest，仅重写几十 KB ManifestList 后重试成功。
- **参考章节**：第 01 章、第 05 章

### 18. Snapshot Isolation（快照隔离）
- **通俗释义**：事务隔离级别之一。由于数据文件与元数据文件一经写盘即不可变，读操作只访问查询开始时对应快照的文件，与并发写入完全互不阻塞，彻底消除脏读与不可重复读。
- **典型例子**：30 分钟长报表查询稳稳读取快照 `S10`，期间 Flink 已无阻塞推进到 `S40`。
- **参考章节**：第 01 章

### 19. Copy-on-Write（CoW，写时复制）vs Merge-on-Read（MoR，读时合并）
- **通俗释义**：在不可变对象存储上实现 `UPDATE`/`DELETE` 的两条路线。CoW 重写整个受影响的数据文件（高写放大、零读放大）；MoR 不动旧文件而追加微型 Delete 文件，查询时动态合并过滤（低写放大、可控读放大）。
- **典型例子**：月度 GDPR 批量删数走 CoW；Flink 实时 CDC 入湖走 MoR + 每小时后台 Compaction。
- **参考章节**：第 04 章、第 06 章

### 20. Position Delete、Equality Delete 与 V3 Deletion Vector（DV）
- **通俗释义**：Iceberg 的三种 MoR 删除载体。Position Delete 存 `(file_path, row_pos)`，读快但写前需定位行号；Equality Delete 只存主键值（`equality_ids`），流式写入极快但读放大高；V3 Deletion Vector 用 Puffin 内的 Roaring Bitmap 存储，单快照下每个 DataFile 至多 1 个 DV，彻底消灭删除小文件碎片。
- **典型例子**：Flink CDC 消费 Kafka 删除事件直接写 Equality Delete；后台 Compaction 将其消化或转为 V3 DV。
- **参考章节**：第 04 章

### 21. Sequence Number（单调递增序列号）
- **通俗释义**：由 `TableMetadata.last_sequence_number` 每次提交递增分配的逻辑时钟，用于精确界定 Delete 文件与 Data 文件的先后因果：Position Delete 要求 `delete_seq >= data_seq`，Equality Delete 要求严格 `delete_seq > data_seq`（防止同快照 `UPDATE` 误杀新插入行）。
- **典型例子**：`seq=11` 的 Equality Delete 只会删掉 `seq=10` 的旧行，绝不误杀 `seq=12` 重新插入的同主键新行。
- **参考章节**：第 01 章、第 04 章

### 22. Compaction、Expire Snapshots 与 Orphan File Cleanup
- **通俗释义**：开放湖仓的三大后台维护任务：Compaction 合并小文件并消化 Delete 文件（支持 Bin-Packing / Sort / Z-Order）；Expire Snapshots 清理过期快照并物理释放被取代文件；Orphan File Cleanup 按安全时间窗口（通常 `>= 3` 天）清理崩溃任务留下的未提交孤儿文件。
- **典型例子**：流式表每小时 Bin-Packing 合并小文件，每天清理超过 2 天的历史快照，每周清理超过 3 天的孤儿文件。
- **参考章节**：第 06 章

---

## 五、Catalog、存储抽象与 Rust 系统工程术语

### 23. REST Catalog 与 Credential Vending（凭证自动下发）
- **通俗释义**：Iceberg 跨引擎互操作的标准 HTTP/JSON 目录协议（如 Apache Polaris、Lakekeeper、AWS S3 Tables）。Credential Vending 允许 Catalog 在校验用户 RBAC 权限后，向计算引擎动态下发仅针对目标表路径且短期过期的临时云存储凭证。
- **典型例子**：DataFusion 向 Polaris 出示 OAuth2 Token，拿到仅限 `s3://bkt/orders/*` 且 15 分钟过期的 STS 临时凭证直读 S3。
- **参考章节**：第 05 章

### 24. `FileIO` / Apache OpenDAL / `PrefixedStorage`
- **通俗释义**：`FileIO` 是 `iceberg-rust` 的统一文件访问门面；Apache OpenDAL 是跨云统一数据访问层（按 Cargo Feature 适配 S3/GCS/OSS/ADLS/HDFS，`iceberg-storage-opendal` 为其装配了 `TimeoutLayer`（`io_timeout` 10 秒 / 控制超时 60 秒）与带抖动 `RetryLayer`）；`PrefixedStorage` 根据文件路径前缀自动路由到对应的临时凭证 `Operator`。
- **典型例子**：一条 SQL 同时 `JOIN` 表 A 和表 B，`PrefixedStorage` 自动为两张表的路径分别使用各自的 Vended Credentials。
- **参考章节**：第 05 章

### 25. Apache Arrow / `RecordBatch`
- **通俗释义**：跨语言内存列式数据标准。`RecordBatch` 是 Arrow 中一批列向量的零拷贝内存块，是 `iceberg-rust` 与 DataFusion、RisingWave、PyIceberg/Polars 之间交换数据的统一载体。
- **典型例子**：`ArrowReader` 直接将 Parquet 解码为 `RecordBatch` 异步流，零拷贝移交给 DataFusion 执行聚合计算。
- **参考章节**：第 00 章、第 03 章、第 05 章

### 26. Single-Flight（单飞去重）与 RAII Guard
- **通俗释义**：当多个并发异步任务同时请求加载同一外部资源（如同一个分区级 Delete 文件）时，只放行第一个任务执行下载，其余任务在锁外异步等待 `tokio::sync::Notify` 共享结果；配合 RAII `Drop` 守卫（`PosDelLoadGuard`），即使首个任务中途取消或 Panic 也会清理状态并唤醒等待者，彻底杜绝死锁。
- **典型例子**：16 路并发读取同一分区的 Parquet 文件，共享同一个 Delete 文件仅触发 1 次 S3 下载。
- **参考章节**：第 04 章、第 05 章

### 27. Backpressure（背压）与 IO/CPU 运行时隔离
- **通俗释义**：通过有界异步通道（`futures::channel::mpsc`）限制上游生产速率，防止快速 Manifest 规划撑爆下游内存；同时将网络 IO 调度在 `rt.io()`、将 Avro/Parquet 解码与表达式裁剪调度在 `rt.cpu()`，防止 CPU 密集任务饿死网络协程。
- **典型例子**：`TableScan::plan_files()` 用三级有界通道串联 Manifest 拉取、裁剪和 `FileScanTaskStream` 输出，实现低内存流式扫描。
- **参考章节**：第 03 章、第 05 章、第 06 章

### 28. `OnceLock` + `typetag::serde`
- **通俗释义**：`OnceLock<T>` 提供线程安全的单次延迟初始化；`typetag::serde` 允许对 Trait Object（如 `Arc<dyn StorageFactory>`）做多态序列化。两者结合让 `FileIO` 在本地复用连接池的同时，还能序列化发往分布式 Worker 节点按需懒重建连接池。
- **典型例子**：分布式执行引擎将 `FileScanTask` 连同 `FileIO` 序列化发给远程节点，节点收到后首次读 S3 时自动初始化 OpenDAL `Operator`。
- **参考章节**：第 05 章
