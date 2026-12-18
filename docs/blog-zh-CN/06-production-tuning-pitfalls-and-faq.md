# 06 生产调优、表维护实战、排错指南与十大架构 FAQ

## 一、生产级表维护与容量规划（开放湖仓的“必修课”）

在 Snowflake 或 BigQuery 这样的封闭数仓里，后台维护是黑盒自动完成的；但在自建 Apache Iceberg 湖仓中，**不可变文件 + 不可变快照** 的设计意味着所有垃圾和碎片都会在对象存储里永久堆积——除非你建立起规范的四大维护例程：

| 维护任务 | 核心作用 | `iceberg-rust` v0.10.1 原生支持现状 |
| :--- | :--- | :--- |
| **1. Data File Compaction** | 合并小文件、融合 MoR Delete、排序/Z-Order | 内核已有 `cow_rewrite` 模块；全自动分布式调度目前仍依赖 Spark (`rewrite_data_files`) 或托管服务 |
| **2. Manifest Rewrite / MergeAppend** | 合并碎片 Manifest，加速扫描规划 | v0.10.1 仅提供 `FastAppendAction`；Manifest 重写需通过 Spark (`rewrite_manifests`) 或托管服务 |
| **3. Expire Snapshots** | 过期历史快照并物理释放被取代文件 | **已原生支持**（`Transaction::expire_snapshots()` / `ExpireSnapshotsAction`） |
| **4. Remove Orphan Files** | 按安全窗口清理崩溃任务遗留的孤儿文件 | 目前需通过 Spark (`remove_orphan_files`) 或外部维护任务执行 |

### 1.1 小文件灾难的定量分析与 Compaction 策略

**为什么小文件是湖仓头号杀手？**
假设一个 Flink 实时入湖任务每 30 秒做一次 Checkpoint 提交，表有 16 个活跃分区，每个分区产出 1 个 500 KiB 的 Parquet 文件：
- 每天产出：`2,880 × 16 = 46,080` 个小文件（总大小约 **22 GiB**，即 `22,500 MiB ≈ 21.97 GiB`）；
- 一个月产出：**138 万个小文件**！
- 后果：每次查询哪怕只查 1 天数据，都要打开 46,080 个 Parquet Footer，S3 请求费飙升，Parquet 列式字典压缩率大幅下降，扫描规划耗时从几百毫秒恶化到数十秒。

**Compaction（数据文件重写）的三档策略**：
1. **Bin-Packing（装箱合并，最廉价）**：只把同分区内大量数百 KiB 到 20 MiB 的小文件简单拼装成目标大小（`write.target-file-size-bytes`，生产推荐 **128 MiB – 512 MiB**），顺带把挂在上面的 Position/Equality Delete 永久融合进新基文件。CPU 开销最低，适合每小时高频调度。
2. **Sort Compaction（排序重写，性价比最高）**：合并时按高频过滤列（例如 `(tenant_id, event_time)`）做全局范围排序，极大收窄每个文件的 `[lower_bound, upper_bound]`，大幅提升第 2 级 `InclusiveMetricsEvaluator` 剪枝率。适合每天低峰期调度。
3. **Z-Order / Hilbert 聚类重写（多维过滤利器）**：当业务同时高频按 2–3 个正交列（如 `user_id` + `region` + `merchant_id`）过滤时，按空间填充曲线多维聚类。CPU 开销最高，适合核心宽表按天/周调度。

**MoR 与 CoW 表的 Compaction 节奏建议**：
- **纯追加流式表**：每 1–6 小时对最近活跃分区跑一次 Bin-Packing，每晚对前一天冷分区跑一次 Sort Compaction；
- **MoR 高频 CDC 表（尤其含 Equality Delete）**：**必须更激进**！建议设置告警阈值：单分区 Delete 文件数超过 20–50 个，或 Delete 行数占基文件行数超过 5%–10% 时，立刻触发针对该分区的局部 Compaction。

### 1.2 Manifest Rewrite（清单文件重写）

很多团队只做了数据文件 Compaction，却忘了 Manifest 本身也会碎片化。
如果流式写入使用 `FastAppendAction` 每分钟提交一次，一天就会往 ManifestList 里追加 1,440 个只有几 KB 的微型 Manifest 文件。哪怕数据文件已经合并，扫描规划仍要向 S3 发起 1,440 次小 GET 请求！
- **健康目标**：将小 Manifest 合并重写为每个约 **8 MiB**（默认目标大小），同时按分区范围聚簇排列，让第 1 级 `ManifestEvaluator` 能够整块跳过无关 Manifest。
- **调度频率**：高频写入表建议每 6–24 小时执行一次。

### 1.3 快照过期（`ExpireSnapshotsAction`）

不清理历史快照会导致两个严重后果：第一，Compaction 替换掉的旧数据文件和旧 Delete 文件因为仍被老快照引用而 **永远无法物理删除**，S3 账单每个月翻倍；第二，`metadata.json` 里的 `snapshots` 数组不断膨胀到几十 MB，每次 `load_table()` 都要下载并解析几十 MB JSON。

在 `iceberg-rust` 中，`Transaction::expire_snapshots()` 遵循以下核心表属性：
- `history.expire.max-snapshot-age-ms`：默认 **5 天**（`432,000,000 ms`）；高频流式表（每分钟提交）建议缩短至 **1–2 天**，或者配合按条数截断；
- `history.expire.min-snapshots-to-keep`：默认 **`1`**（生产建议设为 **`5–10`**，保留最近若干个回滚安全点）；
- `history.expire.max-ref-age-ms`：默认 `i64::MAX`（永不自动过期显式创建的 Branch/Tag）；月度审计快照可打 Tag 长期保护，主分支日常快照放心滚动清理；
- `gc.enabled`：默认 **`true`**。若设为 `false`，**`ExpireSnapshots` 与 `RemoveOrphanFiles` 会被直接拒绝执行**（在 `iceberg-rust` v0.10.1 中会直接报错 `Cannot expire snapshots: gc.enabled is false`，Java 参考实现亦同），以防误删跨表共享的底层文件（常用于原地 `snapshot` 迁移后仍与 Hive 共享文件的表）。
- 历史 `metadata.json` 同样会随提交堆积：配合 `write.metadata.previous-versions-max`（默认 `100`）与 `write.metadata.delete-after-commit.enabled`（默认 `false`）可自动清理陈旧的 `vN.metadata.json`（开启 `gzip` 压缩后文件名为 `*.gz.metadata.json`）。

### 1.4 孤儿文件清理（Remove Orphan Files）—— 切忌踩中“误删在途写入”大坑！

当一个写入任务已经把 20 个 Parquet 文件上传到 S3，却在最后发起 Catalog CAS 提交前发生 OOM 崩溃或网络断连，这 20 个文件从未被任何快照引用，就成了 **孤儿文件（Orphan Files）**，`ExpireSnapshots` 根本看不见它们。

清理孤儿文件的逻辑是“扫描表目录所有文件，减去所有存活快照和元数据引用的文件，删除差集”。**但这里隐藏着一条致命红线**：

> **严禁把孤儿文件清理的时间阈值（`older_than`）设得过短（如 10 分钟或 1 小时）！**
> 原因：如果此时正好有一个慢速大任务正在往 S3 写 Parquet（已经写了 2 小时，还没来得及提交到 Catalog），这些在途文件在当前 `metadata.json` 里同样“未被引用”。如果你把清理阈值设成 1 小时，清理任务会直接把正在运行的正常任务的文件给删掉，导致其提交成功后整张表彻底损坏！
> **生产铁律**：孤儿文件清理的 `older_than` 安全窗口必须严格大于最长写任务的运行时间，通常设为 **3 天（72 小时）及以上**。同时务必注意三类高危坑：URI Scheme（协议前缀，如 `s3://` vs `s3a://`）不一致可能导致误判所有文件都是孤儿、跨表共享底层文件（如 `snapshot` 迁移表），以及必须排除 `metadata/` 目录下的 Puffin 统计文件。

---

## 二、核心配置参数与调优矩阵

以下汇总了 `iceberg-rust`（`v0.10.1`）与 Iceberg 规范中最关键的生产级配置旋钮，全部对照源码默认值核实：

### 2.1 表级属性（`TableProperties`）调优矩阵

| 配置项（Property Key） | 默认值 | 生产调优建议与工程影响 |
| :--- | :--- | :--- |
| `write.target-file-size-bytes` | `536870912` (512 MiB) | 宽表/批量分析保持 256–512 MiB；高并发点查/小内存引擎可调至 **128–256 MiB** 以提高并行度 |
| `write.parquet.compression-codec` | `zstd` | 强烈推荐保持 **Zstd**（级别 1–3）：压缩比远超 Snappy（传统快速压缩算法），解压速度极快，大幅省 S3 存储与带宽 |
| `write.parquet.row-group-size-bytes` | `134217728` (128 MiB) | 点查密集型表可适当调小至 **32–64 MiB**，提升 Row Group 剪枝颗粒度，减少无效解码 |
| `write.parquet.page-size-bytes` / `page-row-limit` | `1 MiB` / `20,000` 行 | 控制 Page Index 精度；高选择性点查可保持默认或略降 `page-row-limit` |
| `write.parquet.dict-size-bytes` | `2 MiB` | 低基数字符串列受益极大；高基数列会自动回退普通编码 |
| `write.parquet.content-defined-chunking.enabled` | `false` | 开启后按内容边界切分数据页（默认块大小 256 KiB–1 MiB），利于底层支持块级去重的存储 |
| `write.metadata.compression-codec` | `none` | 当表快照多、`metadata.json` 超过数 MB 时，强烈建议开启 **`gzip`**，体积大幅缩减 |
| `write.metadata.previous-versions-max` / `delete-after-commit.enabled` | `100` / `false` | 开启 `delete-after-commit.enabled=true` 可随提交自动清理超出保留数的旧 `metadata.json` |
| `write.object-storage.enabled` | `false` | **高并发大表建议开启 `true`**（配合 `partitioned-paths`）用 20 位二进制哈希前缀打散 S3 请求，缓解 `503 SlowDown` |
| `write.datafusion.fanout.enabled` | `true` | DataFusion 批处理已按分区排序时设为 `false` 切到 `ClusteredWriter`（注意：输入未按分区聚簇时 `ClusteredWriter` 会直接报错） |
| `commit.retry.num-retries` / `total-timeout-ms` | `4` / `1,800,000 ms` | 多作业并发写同一张表时调大重试次数至 **10–20**，配合上游拉长提交间隔 |
| `commit.retry.min-wait-ms` / `max-wait-ms` | `100 ms` / `60,000 ms` | 高争用表可微调 `min-wait-ms` 至 `200–500 ms`，降低退避抖动期的无效冲突 |
| `history.expire.max-snapshot-age-ms` | `5 天` | 高频流表调低至 **1–2 天**；合规审计表按需求调整并配合 Tag |
| `schema.name-mapping.default` | 无 | 零拷贝纳管历史无 `field_id` 老 Parquet 时必配 |

### 2.2 读取器、缓存与存储/Catalog 层调优

| 组件与参数 | 默认值 | 调优建议 |
| :--- | :--- | :--- |
| `ArrowReader` Footer 预取 (`DEFAULT_METADATA_SIZE_HINT`) | `512 KiB` | 覆盖 99% 普通表 Footer；若为 500+ 列超宽表且 Footer 达数 MB，可调大至 **1–2 MiB** 避免二次拉取 |
| `ArrowReader` Range 合并 (`DEFAULT_RANGE_COALESCE_BYTES`) | `1 MiB` | 云对象存储（S3/GCS/OSS）下保持 1 MiB 极佳；本地 NVMe SSD（高速固态硬盘）可缩小至 64–128 KiB 减少无效读取 |
| `ArrowReader` 单文件并发 (`DEFAULT_RANGE_FETCH_CONCURRENCY`) | `10` | 配合 `data_file_concurrency_limit` 共同控制总并发连接数，避免把机器网卡或文件句柄打满 |
| `MokaObjectCacheProvider` 缓存容量 | `32 MiB` | 常驻分析服务（如 DataFusion 集群）强烈建议扩容至 **256 MiB – 2 GiB**，命中率接近 100% |
| OpenDAL `TimeoutLayer` / `RetryLayer` | 单次 IO 超时 `10 s` | 跨区域或高峰期大文件写入可适当放宽超时至 30 s，保留默认带抖动指数退避 |
| REST Catalog 鉴权与重试 | OAuth2 / AWS SigV4 | 生产必开 **Credential Vending** + 短生命周期临时 Token；确保网络代理/负载均衡不吞掉 `409 Conflict` 状态码 |

---

## 三、可观测性与五大典型生产故障排错手册

在 `iceberg-rust` 中，`ArrowReader::read()` 返回包含 `ScanMetrics`（提供 `bytes_read()` 统计本次扫描从对象存储读取的数据与删除文件总字节数）的 `ScanResult`，同时 `inspect` 模块直接暴露 `snapshots`、`manifests`、`history` 等元数据系统表（完整 `files` 表可配合 Spark/Java 查询）。当线上出现性能劣化或报错时，按下面五张处方逐一排查：

### 故障 1：写入频繁报 `CatalogCommitConflicts` / HTTP `409 Conflict` 重试风暴

- **现象**：写入任务延迟飙升，日志大量出现 `409 Conflict` 重试，最终耗尽 `commit.retry.num-retries` 失败。
- **根因**：过多并发 Writer（例如 30 个 Flink/Spark 作业或微服务实例）在极短间隔内同时向同一张表的 `main` 分支发起 CAS 提交；或者存在大体积重写任务与高频流写入争抢同一分区。
- **排查手段**：查询 `snapshots` 系统表，统计最近 1 小时内的提交频率（commits/min）与 `operation` 分布。
- **根治方案**：
  1. 短期：调大 `commit.retry.num-retries`（如 16）与 `commit.retry.min-wait-ms`（如 250 ms）；
  2. 长期：把流式提交间隔从 1–5 秒拉长到 **30–60 秒**；如果多个上游微服务直写，改为先写 Kafka 再由单个聚合流作业统一提交。

### 故障 2：查询扫描规划（`plan_files()`）耗时数秒甚至数十秒，还没开始读 Parquet

- **现象**：实际命中的 Parquet 数据文件只有 3 个，但整个查询耗时 15 秒，火焰图（CPU 热点剖析图）显示时间全花在下载和反序列化 Avro Manifest 上。
- **根因**：
  1. 长期使用 `FastAppend` 且从未运行 Manifest Rewrite，导致 ManifestList 挂着几千个微型 Manifest；
  2. 表发生过分区演进，但查询条件无法投影到旧 `spec_id`，导致必须打开所有历史 Manifest；
  3. 常驻服务没有挂载 `MokaObjectCacheProvider`（或默认 32 MiB 太小导致缓存抖动淘汰）。
- **排查手段**：查询 `manifests` 系统表，检查 Manifest 总数、平均 `length` 以及 `added_data_files_count` 是否极小（如 < 5）。
- **根治方案**：立即执行 **Manifest Rewrite** 将数千小 Manifest 合并为数十个 ~8 MiB 大 Manifest；在常驻查询引擎中启用并调大 `MokaObjectCacheProvider`。

### 故障 3：开启 MoR 后查询越来越慢，甚至读取节点频繁 OOM

- **现象**：一张数据量仅 500 GB 的 CDC 表，两周前查询只要 1 秒，现在要跑 2 分钟甚至直接 OOM 崩溃。
- **根因**：上游 Flink 写入了海量 **Equality Delete** 文件，却没有配套后台 Compaction。导致读取器每次扫描都要把海量待删主键加载进内存构造过滤谓词/哈希表（粗略估算，1,000 万条 `int64` 主键放进哈希集合含开销就要吃掉 **300–500 MB** 内存！），且被迫把原本未选中的主键列也全部从 Parquet 解码出来。
- **排查手段**：通过 Spark/Java 查询 `files` 系统表，按 `content` 整数值（`0` = Data、`1` = PositionDeletes、`2` = EqualityDeletes）统计文件数与总 `record_count`。
- **根治方案**：紧急对受影响分区跑一次 **Compaction** 永久融合所有 Delete 文件；长期建立“Delete 文件数/行数占比”监控告警与自动触发合并；若要从根源摆脱 Equality Delete，需写入端具备“主键 -> 行位置”索引（改写 Position Delete 或 V3 Deletion Vector），或依赖高频后台 Compaction 将其解析为 DV/重写基文件（注意 V3 表已废弃新增 V2 Position Delete，统一使用 DV）。

### 故障 4：Schema 演进或纳管历史 Parquet 后，整列查出全 `NULL` 或类型报错

- **现象**：纳管历史老 Parquet 文件，或者重命名列后，历史分区某列全部变成 `NULL`。
- **根因**：
  1. 历史 Parquet 文件由老版 Hive/Spark 写出，内部缺少 `PARQUET:field_id`，在通过 `add_files` / `fast_append().add_data_files(...)` 纳管时未配置 `schema.name-mapping.default`；
  2. 配置了 `NameMapping` 后，在重命名表列时错误地覆盖删掉了旧物理列名，而不是往别名列表 `names` 里追加新名。
- **排查手段**：抽查一个老 Parquet 文件的 Schema Metadata，确认是否存在 `field_id`；检查 `TableMetadata.properties["schema.name-mapping.default"]`。
- **根治方案**：补全或修正 `schema.name-mapping.default`，在 `names` 数组中同时保留老物理列名与新逻辑列名，例如 `[{"field-id": 1, "names": ["old_user_id", "customer_id"]}]`。

### 故障 5：高峰期云存储大量报 `503 SlowDown` / IO 超时

- **现象**：OpenDAL 日志出现大量 `503 SlowDown` 重试，甚至触发 10 秒 `TimeoutLayer` 报错。
- **根因**：表未开启对象存储打散布局，几百个并发读取/写入任务集中轰炸同一个热点分区前缀（如 `/data/dt=2026-06-01/`），触发 AWS S3 单前缀 3,500 PUT/s 或 5,500 GET/s 物理限流。
- **根治方案**：在表属性中开启 **`write.object-storage.enabled = true`**，让新写入文件按二进制哈希前缀均匀打散；同时合理控制 `ArrowReader` 的 `data_file_concurrency_limit` 与 `range_fetch_concurrency`，避免单节点过度并发冲击。

---

## 四、十大深度工程与架构面试 FAQ（硬核直答）

### Q1：Apache Iceberg、Delta Lake 和 Apache Hudi 到底该怎么选？

- **选 Apache Iceberg**：需要**多引擎真正平等共享同一份数据**（如 Flink 写 + Spark 加工 + DataFusion/Trino/Snowflake/BigQuery 查）、需要摆脱单一云/数仓厂商锁定、需要灵活的隐藏分区演进与 REST Catalog 跨团队治理。它是目前行业开放生态的最大公约数。
- **选 Delta Lake**：团队深度绑定 Databricks / Spark 全家桶，偏好极其简洁的 Liquid Clustering 与开箱即用的商业托管体验（如今也可通过 Delta UniForm 自动生成 Iceberg 兼容元数据）。
- **选 Apache Hudi**：以 Flink/Spark 高频流式 Upsert（分钟级甚至秒级）为核心场景，且团队熟悉 Hudi 的内置索引与时间线运维体系。

### Q2：Iceberg V1、V2、V3 三个格式版本的核心差异是什么？生产该用哪个？

- **V1（历史基线）**：仅支持基础不可变分析表（追加与整分区覆盖），无 `sequence_number`，无行级 Delete 文件。**新表不要再建 V1**。
- **V2（当前生产绝对主力）**：引入单调递增的 `sequence_number`、行级 MoR 删除（Position Delete + Equality Delete）、更严格的分区 ID 管理。所有主流引擎（Spark、Flink、Trino、Snowflake、DataFusion、`iceberg-rust`）已 100% 成熟支持。
- **V3（下一代演进）**：引入 **Deletion Vector（Puffin + Roaring Bitmap，单文件至多 1 个 DV，废弃新增 V2 Position Delete）**、**Row Lineage（行级血缘 `first_row_id` / `next_row_id`）**、列默认值（`initial-default` / `write-default`）、纳秒时间戳、Variant 半结构化类型、`unknown` 类型、地理空间类型、多参数变换与表级加密密钥。`iceberg-java`（1.8+）率先落地 V3，`iceberg-rust` 也已迅速跟进在内核实现关键 V3 结构（如 DV、Row Lineage 与加密原语），待你使用的全部上下游引擎均支持 V3 后即可平滑升级。

### Q3：`iceberg-rust` 相比 `iceberg-java` 和 PyIceberg，目前的成熟度与核心差距在哪里？

- **`iceberg-java`**：诞生最早、最全面，拥有最完整的写事务算子、各种维护 Procedure（Compaction、Rewrite Manifests、Orphan Cleanup）、复杂 Merge-Into 与全套 Spark/Flink 连接器；缺点是强绑定 JVM，启动慢、内存重、非 JVM 引擎无法直接嵌入。
- **`iceberg-rust`**：在 **表规范（V1/V2 及多项 V3 核心能力）、多 Catalog（REST/Glue/HMS/SQL/S3Tables）、OpenDAL 全云存储、流式多级裁剪、ArrowReader（含 V2/V3 MoR 删除合并）、四层可组合 Writer 与 OCC FastAppend/Schema 演进/快照过期** 上已经非常扎实，启动速度与内存效率显著优于 JVM；差距在于部分高级写事务便捷接口（如顶层 `Transaction::overwrite()` / `row_delta()` 封装）及重型分布式表维护算子仍在持续补齐。
- **PyIceberg**：纯 Python 实现，对数据科学家和轻量脚本极友好，但在海量 Manifest 解析和大规模数据扫描上受限于 Python 性能——未来趋势正是通过 `iceberg-rust` 的 PyO3 绑定（`pyiceberg-core`）将重计算下沉到 Rust。

### Q4：`FastAppend` 和 `MergeAppend` 有什么区别？分别什么时候用？

- **`FastAppend`**：每次提交只把本次新写的 `DataFile` 写进 1 个全新的独立 Manifest 文件，**绝不读取和合并旧 Manifest**。优点是提交延迟最低、OCC 冲突重试最轻量；缺点是高频调用会产生大量微型 Manifest 碎片。适合实时流式写入（配合后台定期 Manifest Rewrite）。`iceberg-rust` v0.10.1 目前原生提供的是 `FastAppendAction`。
- **`MergeAppend`**：Java 版默认提交方式（`commit.manifest-merge.enabled = true`，当小 Manifest 数达到 `commit.manifest.min-count-to-merge = 100` 时按目标 `commit.manifest.target-size-bytes = 8 MiB` 自动合并）。优点是始终保持 Manifest 数量紧凑；缺点是每次提交延迟稍高、重试开销略大。适合低频批处理（小时级/天级）。

### Q5：AWS S3 已经支持强一致性（Strong Read-After-Write）和条件写（`If-None-Match` / `If-Match`）了，为什么 Iceberg 还需要 Catalog？

这是个极好的深度题！S3 的 `If-None-Match`（创建防覆盖）与 2024 年 11 月新增的 `If-Match`（按 ETag 对象版本校验标识条件覆写）确实能实现“单表单文件 CAS”，但生产级 Catalog 承担了远超“防覆盖”的四大职责：
1. **命名空间与表发现**：管理成千上万张表的逻辑层次（`catalog.db.table`）、表重命名与权限目录；
2. **细粒度安全与 Credential Vending**：按表/按列做 RBAC 鉴权，动态下发短期受限 S3 凭证，而不是把整桶密钥交给客户端；
3. **跨表原子事务（Multi-Table Transactions）**：在单次原子提交中同时更新表 A 和表 B，纯对象存储单对象条件写无法做到；
4. **服务端治理与加速**：统一审计日志、指标收集、服务端扫描规划与统一自动维护触发。

### Q6：既然隐藏分区这么好，为什么还需要 `SortOrder`（排序规范）？

因为隐藏分区只能做 **粗粒度切分**（比如按天分区，每天仍有 200 个 512 MiB 文件，共 **100 GiB**）；你绝不能把 `user_id` 或 `order_id` 做成 `Identity` 分区（会爆炸出百万小文件）。
**分区解决“跨天跳过 99%”，`SortOrder`（配合全局范围分区排序写入或 Sort Compaction）解决“在当天 200 个文件内部再跳过 99%”**！只有跨文件全局范围排序后，当天 200 个文件的 `[min, max]` 区间才会互不重叠，第 2 级 `InclusiveMetricsEvaluator` 就能直接把扫描量从 100 GiB 压到 512 MiB。两者是互补而非替代关系。

### Q7：Equality Delete 写入这么快，为什么很多大厂架构师仍然极力劝阻滥用它？

因为 **Equality Delete 只是把写入成本转嫁给了未来的所有读者，而且是乘数级放大**！写 1 次可能只需要几十毫秒，但随后 1,000 次分析查询都要被迫额外读取主键列、把所有未合并的 Equality Delete 加载进内存做逐行过滤（1,000 万条 `int64` 待删键即可吃掉 300–500 MB 内存）。除非你配套了极其严格的高频 Compaction（把 Equality Delete 快速转化为干净基文件或借助主键索引改写为 V3 DV），否则线上大概率会在几周后遭遇查询延迟雪崩与 OOM。

### Q8：如何实现零脏数据的“写-审-发（WAP）”数据质量门禁？

利用 Iceberg 原生的 **Branch（分支）** 能力（注：`iceberg-rust` v0.10.1 的 `fast_append` 默认提交到 `main`，多分支 WAP 写入目前需配合 Spark/Flink 等支持分支提交的引擎）：
1. 离线任务在 `TableMetadata.refs` 上拉出一个分支（如 `audit_20260601`），将今日数据全部提交到该分支；
2. 线上 BI 和业务服务继续读取 `main` 分支，**完全看不到未审计数据**；
3. 数据质量平台在 `audit_20260601` 上运行全量规则校验（主键唯一性、空值率、环比波动）；
4. 校验通过后，若 `main` 仍是 `audit_20260601` 的祖先，通过一次 Catalog CAS 将 `main` 原子 Fast-Forward 到该快照（若期间有流式任务推进了 `main`，则需 Cherry-pick 或重校验）；校验不通过则直接报警并丢弃分支，**0 数据拷贝、0 生产污染**。

### Q9：如果业务需要把现有 100 TiB 的 Hive Parquet 表迁移到 Iceberg，必须全量拷贝数据吗？

**完全不需要！** 标准做法是 **原地零拷贝迁移（In-Place Migration）**：
1. 停止旧 Hive 写入任务，并行扫描现有 Hive 分区与 Parquet Footer（注意：读取海量文件 Footer 收集列统计仍需一定的规划耗时，并非瞬时），提取路径、大小、行数和列级 Min/Max，生成 Iceberg 的 Manifest、ManifestList 和初始 `v1.metadata.json`；
2. 在表属性中配置 `schema.name-mapping.default`（`NameMapping`），让老 Parquet 文件无需重写即可按列名映射到标准 `field_id`；若过渡期仍与旧 Hive 表共享底层文件，务必设置 **`gc.enabled = false`** 防止误删共享数据文件；
3. 将新表注册进 REST Catalog。整个过程不拷贝、不修改 1 字节存量 Parquet 数据。

### Q10：为什么 `iceberg-rust` 在扫描规划时要刻意把 `rt.io()` 和 `rt.cpu()` 拆成两个运行时？

在异步 Rust（Tokio）中，默认多线程运行时假设每个异步任务都会频繁 `.await` 让出线程。但在数据引擎里，**下载 S3 Avro 文件是纯异步网络 IO**，而 **解压 Avro/Parquet 与递归执行 `InclusiveMetricsEvaluator` 是同步 CPU 密集型计算**。如果混在同一个 Tokio 线程池里，几十个并发解压任务会瞬间占满全部 Worker 线程，导致网络回包协程得不到调度、心跳超时甚至触发假性 `TimeoutLayer` 报错。显式拆分 `rt.io()` 与 `rt.cpu()` 并用有界 `mpsc` 通道串联，是高吞吐 Rust 数据系统避免尾部延迟毛刺的黄金法则。
