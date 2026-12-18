# 03 扫描规划与四级漏斗剪枝：如何在读 1 字节 Parquet 前跳过 99% 的数据

## 一、前置背景知识（零门槛）

假设你在 AWS S3 上存了一张约 100 TiB（约 97.7 TiB，500,000 个平均 200 MiB）的电商订单表。现在运营同事发起一条极常见的点查 SQL：

`SELECT user_id, amount, status FROM orders WHERE event_time >= '2026-06-01' AND order_id = 987654321`

我们先算一笔硬核的物理账：
- **如果不做任何剪枝（全表扫描）**：读取 100 TB 数据，即使集群有 10 GB/s 的极限 S3 吞吐，也需要 **10,000 秒（近 3 小时）**；单次查询的 S3 GET 请求费 + 计算节点开销就能烧掉几十美元。
- **如果只做按天分区裁剪（如传统 Hive）**：假设 `2026-06-01` 当天有 2,000 个 Parquet 文件（约 400 GB）。引擎必须逐个向 S3 发起至少 2,000 次 `GET` 请求读取 Parquet Footer，再扫完所有可能的文件，耗时仍在数十秒甚至数分钟。
- **在 Apache Iceberg + `iceberg-rust` 上**：整条查询往往在 **300–800 毫秒** 内就能返回结果，实际从 S3 下载的数据量可能不到 **10 MB**！

秘诀在于 **扫描规划（Scan Planning）** 与 **四级漏斗剪枝（Multi-Level Pruning）**。

用“在 10 层超大图书馆找编号 `987654321` 的书”来类比：
1. 先看大厅总导览牌，锁定在“6 楼”，直接跳过 9 层楼（**第 1 级：ManifestList 裁剪**）；
2. 上 6 楼扫一眼每个书架侧面的编号区间牌（`[100000000, 200000000]` 等），直接跳过 998 个不沾边的书架（**第 2 级：ManifestFile 统计裁剪**）；
3. 走到仅剩的 1 个目标书架，抽出目标书，翻开书末目录索引（Parquet Footer / Page Index / Bloom Filter），直接定位到第 138 页（**第 3 级：Parquet 内部块裁剪**）；
4. 只读第 138 页的 3 列信息，精确比对出那一行（**第 4 级：列裁剪 + Arrow 向量化过滤**）。

### 两个必懂的底层概念：Zone Map 与 Bloom Filter

在进入源码级流水线之前，先花 30 秒统一两个分析型数据库最常用的剪枝数据结构：

1. **区间摘要（Zone Map / Min-Max Statistics）**
   对一个文件或一个数据块（Row Group），记录每一列的最小值 `min`、最大值 `max`、总行数 `value_count`、空值数 `null_count` 和浮点 `nan_count`。只要查询条件 `x = 500` 满足 `500 < min` 或 `500 > max`，就能 **数学上 100% 确定该块绝无匹配行**，直接跳过！
2. **布隆过滤器（Bloom Filter）**
   一个极其紧凑的位数组 + 多个哈希函数。把一个数据块里某列出现过的所有值（比如 10 万个随机分布的 `user_uuid`）映射进几百 KB 的位数组。查询 `user_uuid = 'abc'` 时：
   - 如果 Bloom Filter 说 **“不存在”**，那 **100% 一定不存在**（零漏报），立刻跳过整个 Row Group；
   - 如果它说 **“可能存在”**，有极小概率误报（False Positive），那就正常读进来做精确比对。它专门克制“数据随机无序导致 Min/Max 区间失效”的场景。

---

## 二、现有方案的痛点与竞品对比

为什么传统数据湖很难把剪枝做到亚秒级？

1. **Hive 只能做到目录级粗裁剪**：Hive 既不知道每个 Parquet 文件的大小，也不知道非分区列（如 `order_id`）的 Min/Max。即使缩小到了某一天，也必须把当天几千个 Parquet 文件逐个打开读 Footer，在 S3 上发起几千次高延迟小 GET 请求。
2. **中心统计库容易滞后且成为瓶颈**：传统数仓或 HMS 把表统计塞进中心 MySQL，不仅颗粒度粗（表级/分区级），而且依赖人工定时跑 `ANALYZE TABLE`，数据刚写入还没来得及分析，优化器就已经做出糟糕的执行计划。
3. **Iceberg 的分布式内嵌统计**：如第 01 章所述，`ParquetWriter` 在写盘瞬间顺手把每个文件的精确列统计（`lower_bounds` / `upper_bounds` / `null_value_counts` / `nan_value_counts`）写进 **Manifest File**，并把整个 Manifest 的分区范围汇总写进 **Manifest List**。**统计信息随原子快照一起生效，100% 永不滞后，且随对象存储水平无限扩展。**

| 剪枝能力对比 | Hive 目录表 | 裸 Parquet + S3 | Apache Iceberg (`iceberg-rust`) |
| :--- | :--- | :--- | :--- |
| **找文件是否需要 S3 `LIST`** | 需要（极慢且收费） | 需要（极慢且收费） | **完全不需要**（直读 Avro 清单） |
| **非分区列文件级过滤** | 必须打开每个文件 Footer | 必须打开每个文件 Footer | **仅读 Manifest 即可跳过 99% 文件** |
| **打开 Parquet 是否需 `HEAD` 查大小** | 通常需要 | 需要 | **不需要**（`DataFile.file_size_in_bytes` 已知） |
| **统计信息一致性** | 依赖人工 `ANALYZE`，易过期 | 无全局汇总 | **随每次原子提交同步更新，与快照严格一致** |
| **零命中查询的数据扫描量** | 扫描整个目标分区 | 扫描全表 Footer | **0 字节 Parquet 扫描，纯元数据秒返空集** |

---

## 三、核心设计原理：四级漏斗剪枝全链路

在 `iceberg-rust` 中，整个读路径被清晰拆为两大阶段：**规划阶段（`TableScan::plan_files()`）** 与 **执行阶段（`ArrowReader::read()`）**。一条带 `WHERE` 条件的查询进来后，会依次穿过四道层层收窄的漏斗：

```text
  SQL 过滤: event_time >= '2026-06-01' AND order_id = 987654321
                                │
  ┌─────────────────────────────▼─────────────────────────────┐
  │ 第 1 级：ManifestList 裁剪 (ManifestEvaluator)            │
  │ 依据：ManifestFile.partitions 分区上下界摘要               │
  │ 效果：500 个 Manifest -> 瞬间剔除 495 个，仅下载 5 个！    │
  └─────────────────────────────┬─────────────────────────────┘
                                │ [rt.io()] 并发拉取 5 个 Avro
  ┌─────────────────────────────▼─────────────────────────────┐
  │ 第 2 级：ManifestFile 裁剪 (rt.cpu() 并发执行)            │
  │ 2a. ExpressionEvaluator      -> 按 DataFile.partition 筛  │
  │ 2b. InclusiveMetricsEvaluator -> 按 order_id Min/Max 筛   │
  │ 效果：10,000 个 Parquet -> 剔除 9,998 个，仅剩 2 个！      │
  └─────────────────────────────┬─────────────────────────────┘
                                │ 关联 DeleteFileIndex -> Task 流
  ┌─────────────────────────────▼─────────────────────────────┐
  │ 第 3 级：Parquet 内部裁剪 (ArrowReader)                   │
  │ 1) 512 KiB 后缀预取 Footer（无需 HEAD 请求）              │
  │ 2) Row Group Min/Max + Bloom Filter + Page Index 跳块     │
  │ 3) 相邻列块 Range 合并 (1 MiB 阈值) + 10 路并发拉取       │
  └─────────────────────────────┬─────────────────────────────┘
                                │ 仅解码投影列 (Column Pruning)
  ┌─────────────────────────────▼─────────────────────────────┐
  │ 第 4 级：向量化精确过滤 + MoR 删除合并 (DeleteFilter)      │
  │ 在 Arrow RecordBatch 上应用残余谓词与 Delete，产出结果流   │
  └───────────────────────────────────────────────────────────┘
```

### 3.1 第 1 级裁剪：`ManifestEvaluator`

在下载任何 Manifest Avro 文件之前，`PlanContext` 先读取快照对应的唯一 `ManifestList`。对于其中每条 `ManifestFile`：
1. 根据该 `ManifestFile.partition_spec_id` 找到对应的 `PartitionSpec`（完美兼容分区演进后的多代 Spec！）；
2. 用 `InclusiveProjection` 把用户的业务列谓词投影成分区谓词；
3. 将分区谓词交给 `ManifestEvaluator::eval`，逐字段比对 `ManifestFile.partitions` 中的 `FieldSummary`（`contains_null`、`contains_nan`、`lower_bound`、`upper_bound`）。

只要返回 `Ok(false)`（`ROWS_CANNOT_MATCH`），**整个 Manifest 文件直接被扔掉，连一次 S3 GET 请求都不发**。

### 3.2 第 2 级裁剪：`ExpressionEvaluator` + `InclusiveMetricsEvaluator`

通过第 1 级的 Manifest 会被下载并解包出所有存活条目（`ManifestEntry::is_alive() == true`，即排除 `Deleted` 状态）。紧接着，每条数据文件记录会经过两道 CPU 精筛：

- **第 2a 级（`ExpressionEvaluator`）**：直接用该 `DataFile.partition` 的精确分区元组去求值分区谓词（专门剔除混合分区 Manifest 中不匹配的单个文件）。
- **第 2b 级（`InclusiveMetricsEvaluator`）**：直接用用户的**原始业务列谓词**去比对 `DataFile` 的列级统计信息。

`InclusiveMetricsEvaluator` 严格恪守 **保守裁剪（Inclusive Pruning）** 原则——**宁可错留，绝不错杀**。只有数学上 100% 证明文件里不可能存在满足条件的行时才返回 `ROWS_CANNOT_MATCH`（跳过），否则一律返回 `ROWS_MIGHT_MATCH`（保留给下层精滤）。下表展示了它对各类典型谓词的精确判定逻辑：

| 谓词类型 | 判定文件可跳过的充要条件（`ROWS_CANNOT_MATCH`） | 保守退避边界（必须保留） |
| :--- | :--- | :--- |
| `col IS NULL` | `null_value_counts[id] == 0` | 缺少 `null_value_counts` 统计 |
| `col IS NOT NULL` | `null_value_counts[id] == value_counts[id]`（全列皆空） | 缺少统计信息 |
| `col IS NAN` | `nan_value_counts[id] == 0` | 缺少 `nan_value_counts`（浮点列） |
| `col = V` | `V < lower_bound` 或 `V > upper_bound` 或 全列为 NULL | 缺少上下界，或 `V` 落在 `[lower, upper]` 区间内 |
| `col > V` | `upper_bound <= V` 或 全列为 NULL | 缺少 `upper_bound` 或 `upper_bound > V` |
| `col < V` | `lower_bound >= V` 或 全列为 NULL | 缺少 `lower_bound` 或 `lower_bound < V` |
| `col IN (V1, V2, ...)` | 集合中**所有**元素均小于 `lower_bound` 或大于 `upper_bound` | 只要有任意一个元素落入区间，或集合过大超阈值 |
| `col STARTS WITH 'abc'` | 字符串 `upper_bound < 'abc'` 或截断前缀不重叠 | 字符串前缀截断边界需严格向上取整比较 |

> **两个极易忽略的统计细节**：
> 1. **浮点 `NaN` 陷阱**：在 IEEE 754（国际浮点数标准）中 `NaN` 不参与常规大小比较。如果一个 Parquet 文件的浮点列里混进了 `NaN`，Writer 不能把它算进 `lower_bounds`/`upper_bounds`；因此当 `nan_value_counts > 0` 时，某些涉及浮点比较的规则必须格外小心，绝不能误判。
> 2. **字符串上下界截断（Metrics Truncation）**：如果某列存的是 10 KB 的长 JSON 文本，直接把完整字符串塞进 Manifest 的 `lower_bound`/`upper_bound` 会让 Manifest 体积暴涨百倍。因此 Iceberg 默认只对前 100 列采集统计，且对字符串上下界按 **16 字节** 做前缀截断（`upper_bound` 截断后会把最后一个字符加 1，保证依然是严格上界，绝不漏数据）。

### 3.3 第 3 级裁剪：`ArrowReader` 的 Parquet IO 极致优化

经过前两级，原本 50 万个文件往往已经缩减到屈指可数的几个 `FileScanTask`。但 `iceberg-rust` 在打开这几个 Parquet 文件时，依然榨干了对象存储 IO 的每一毫秒：

1. **零 `HEAD` 请求 + 单次 512 KiB 后缀预取**
   传统读 Parquet 要发 3 次 S3 请求：先 `HEAD` 问文件多大 -> 再 `GET` 末尾 8 字节拿 Footer 长度 -> 再 `GET` 完整 Footer。
   而 `FileScanTask` 早已从 Manifest 拿到了精确的 `file_size_in_bytes`，配合 `DEFAULT_METADATA_SIZE_HINT = 512 KiB`，直接**一步到位发起一次尾部 512 KiB Range GET（HTTP 字节区间读取请求）**，绝大多数 Parquet 文件的 Footer 和 Page Index 在一次 RTT（网络往返时延）内全部到手！
2. **Row Group + Page Index + Bloom Filter 三重内部过滤**
   `ArrowReaderOptions` 默认支持开启 `row_group_filtering_enabled`、`row_selection_enabled`（基于 Parquet Offset/Column Index 页偏移与页级统计索引跳页）与 `bloom_filter_enabled`。即使一个 512 MiB 文件里有 4 个 Row Group，如果只有第 3 个 Row Group 的第 5 个 Page 可能命中 `order_id = 987654321`，引擎就只下载那几百 KB 的压缩页！
3. **Range Coalescing（区间合并）与并发拉取**
   假设查询选了 5 个列，它们在物理文件里相隔不远。如果发起 5 次小 Range GET，网络 RTT 叠加很浪费。`iceberg-rust` 对齐了 DataFusion 的经验参数：
   - **`DEFAULT_RANGE_COALESCE_BYTES = 1 MiB`**：只要相邻两个目标列块的间隙小于 1 MiB，直接合并成 1 次连续 Range GET，显著削减 S3 请求次数与尾延迟；
   - **`DEFAULT_RANGE_FETCH_CONCURRENCY = 10`**：单个 Parquet 文件内最多 10 路并发拉取合并后的字节区间。
4. **Identity 分区列零 IO 合成**
   如果表按 `country`（`Identity`）分区，且查询选了 `country` 列，因为 `FileScanTask` 已经携带了精确的 `partition` 元组，读取器可以直接在内存中合成常量列，连该列的 Parquet 列块都省得读了。

### 3.4 算一笔单文件内的微账：512 MiB Parquet 为什么实际只读约 2 MiB？

假设经过前两级剪枝后，查询落在了 1 个 512 MiB 的宽表 Parquet 文件（含 60 列、4 个 128 MiB Row Group，每列块平均约 2.1 MiB、拆分为约 50 个 Data Page），而 SQL 只选了 3 列并按 `order_id = 987654321` 过滤：
1. **列裁剪（Column Pruning）**：60 列只读 3 列，单 Row Group 读取量从 128 MiB 骤降至约 **6.4 MiB**；
2. **Row Group 裁剪**：通过 Footer 中 4 个 Row Group 的 `order_id` Min/Max（或 Bloom Filter）剔除 3 个无关 Row Group，只剩 1 个 Row Group；
3. **Page Index 跳页（`RowSelection`）**：在剩余 1 个 Row Group 中，Offset/Column Index 精准锁定 `order_id = 987654321` 只可能落在目标页（约 20,000 行），其余约 49 页直接跳过，3 列实际读取量压低至约 **200 KiB – 1 MiB**；
4. **Range 合并**：由于 3 个选中列块之间相隔超过 1 MiB 合并阈值（各自独立发起 Range GET），加上 512 KiB Footer 预取，**整个 512 MiB 文件只需约 4 次 S3 Range GET、总传输量不到 2 MiB，耗时不到 80 毫秒！**

---

## 四、`iceberg-rust` 的异步流式并发架构（为什么它不 OOM 且 TTFB 极低）

部分早期实现（如早期 PyIceberg 扫描器）在规划大表时，会先把所有 Manifest 读完、把全部 `FileScanTask` 一次性收集进内存列表再返回。这种“批式规划”有两大硬伤：
- **首字节延迟（TTFB）极差**：哪怕只需要 `LIMIT 100`，也得干等整个表规划完；
- **内存峰值飙升**：超宽表 + 几十万任务直接吃掉数 GB 内存。

`iceberg-rust` 在 `TableScan::plan_files()` 中打造了一套教科书级的 **全异步流式并发流水线**：

```text
  ManifestList
       │
       ▼ [第 1 级裁剪] 过滤出存活的 ManifestFileContext 列表
       │
  [rt.io() 线程池] 并发下载 Avro (受 manifest 并发上限控制)
       │
       ├─► 有界 mpsc (Delete 流) -> [rt.cpu()] 填充 DeleteFileIndex
       │
       └─► 有界 mpsc (Data 流)   -> [rt.cpu()] 第 2 级裁剪 + 关联删除
                                       │
                                       ▼ 有界 mpsc (天然背压)
                               FileScanTaskStream
                                       │
                                       ▼
  [ArrowReader::read()]  try_buffer_unordered + try_flatten_unordered
                                       │
                                       ▼
                     ArrowRecordBatchStream (边规划、边读盘、边计算!)
```

> **图注（首次出现术语速览）**：
> - **`mpsc`（Multi-Producer, Single-Consumer）**：多生产者单消费者异步通道，设定容量上限（有界）后可自动实现背压限流。
> - **`try_buffer_unordered` / `try_flatten_unordered`**：Rust 异步流并发组合算子，支持并发拉取多个分片并在任一分片完成时立刻向下游输出。

这套流水线蕴含了四个极为精湛的工程设计：

1. **IO 线程池与 CPU 线程池显式隔离（`rt.io()` vs `rt.cpu()`）**
   网络下载 Avro Manifest 放在 `rt.io()`，而耗 CPU 的 Avro 反序列化与 `InclusiveMetricsEvaluator` 表达式求值放在 `rt.cpu()`。这防止了密集的 CPU 解析计算长时间霸占 Tokio（Rust 主流异步运行时）IO Worker 线程，导致其他 S3 网络回包超时。
2. **有界通道提供天然背压（Backpressure）**
   数据流、删除流与最终任务流之间全部通过有界 `futures::channel::mpsc::channel` 连接。如果下游计算引擎（如 DataFusion）消费较慢，通道满后会自动反压暂停上游继续疯狂下载 Manifest，将常驻内存稳稳钉死在低水位。
3. **自包含、可跨网络序列化的 `FileScanTask`**
   每个 `FileScanTask` 都打包了读取该分片所需的全部扫描元数据：`file_path`、`file_size_in_bytes`、`schema`、`project_field_ids`、`predicate`、`deletes`、`partition`、`name_mapping` 与 `sort_order`。单机引擎可以直接喂给 `ArrowReader` 多线程消费；分布式引擎（如 Ballista 分布式 DataFusion 引擎）只需把 `FileScanTask` 连同可序列化的 `FileIO`（携带存储配置与临时凭证）分发给 Worker 节点即可并行执行，Worker 不再需要访问 Catalog！
4. **不可变元数据天然适配零失效缓存（`MokaObjectCacheProvider`）**
   由于 ManifestList 和 ManifestFile 一经写入就 **永不修改**，以文件路径作为缓存 Key 根本不存在“缓存脏数据”或“缓存失效通知”问题！`iceberg-rust` 在 `crates/integrations/cache-moka`（包名 `iceberg-cache-moka`）中内置了默认 **32 MiB** 的并发内存缓存，常驻查询服务在连续执行多条分析 SQL 时，连 Manifest Avro 文件都不用再从 S3 下载，扫描规划直接缩短到 **几毫秒**。

### 4.1 表达式绑定（Bind）与残余谓词（Residual Predicate）优化

在进入 `TableScan::plan_files()` 之前，用户传入的逻辑谓词（例如 `Reference("Order_ID") == 987654321`）首先要经过 **表达式绑定（`Predicate::bind`）**：
1. **大小写敏感控制（`case_sensitive`）**：查阅 `Schema` 的 `name_to_id` 或 `lowercase_name_to_id`，把字符串列名解析为确定的 `field_id` 与强类型字面量（`Datum`），同时把 `NOT (a AND b)` 等否定表达式通过德摩根定律（De Morgan's Laws）下推为 **否定范式（NNF，Negation Normal Form）**（`rewrite_not`，让 `NOT` 只出现在叶子谓词上），极大简化后续求值器逻辑；
2. **缺失列与分区残余谓词化简（Residual Evaluation）**：对于旧 Parquet 中缺失的新增列，读取管线通过 `residual_for_missing_fields` 提前按 `NULL`/默认值化简谓词；对于已由分区裁剪保证恒为 `True` 的条件，残余求值将其化简，避免在数百万行 Arrow `RecordBatch` 上重复执行冗余的逐行比对！

---

## 五、性能收益与适用边界（什么时候剪枝会彻底失效？）

### 它能带来什么？

在时间过滤 + 排序键/租户键查询的典型 OLAP 场景下，四级漏斗剪枝通常能削减 **95% 到 99.9%** 的 S3 数据读取量，把原本需要几十节点集群跑几分钟的查询，压缩到单机 Rust 服务亚秒级完成，同时将云上 S3 流量和 API 费用降低一到两个数量级。

### 剪枝失效的三大典型陷阱与解法

再聪明的求值器也绕不开信息论的物理极限，生产中以下三种情况会让文件级剪枝退化为全表扫描：

1. **陷阱一：数据完全随机乱序，导致所有文件的 `[min, max]` 重叠**
   - **现象**：表有 1,000 个文件，但写入时 `user_id` 完全随机。结果每个文件的 `min(user_id) ≈ 1`、`max(user_id) ≈ 100,000,000`。当你查询 `user_id = 42` 时，42 落在了所有 1,000 个文件的区间里，`InclusiveMetricsEvaluator` 只能全部放行！
   - **解法**：在写入或后台定期 Compaction 时，按高频过滤列配置 **SortOrder**（例如先按 `tenant_id`、再按 `event_time` 排序）；如果同时有 2–3 个高频过滤维度，则使用 **Z-Order / Hilbert 空间填充曲线** 聚类，把每个文件的 Min/Max 区间压缩到极窄且互不重叠。
2. **陷阱二：高基数无序字符串（如随机 UUIDv4）点查**
   - **现象**：UUIDv4（完全随机生成的全局唯一标识）本身毫无顺序，Min/Max 几乎必然覆盖全空间（而按时间戳前缀有序的 UUIDv7 或单调自增 ID 则对 Min/Max 剪枝极其友好）。
   - **解法**：为高基数点查列在写 Parquet 时按列开启 **Bloom Filter**（`write.parquet.bloom-filter-enabled.column.<col>=true`，默认关闭），并在读取端保持 `ArrowReaderOptions::bloom_filter_enabled = true`，利用第 3 级布隆过滤器在 Row Group 层面拦截掉绝大部分无关数据块。
3. **陷阱三：海量小文件压垮扫描规划阶段**
   - **现象**：流式作业每 5 秒写一个 100 KB 的 Parquet 文件，一个月产生 50 万个小文件、挂在 5,000 个小 Manifest 上。哪怕剪枝率高达 99%，光解析 5,000 个 Manifest 和并发打开剩余的 5,000 个小文件，规划与 RTT 开销依然极其惨烈。
   - **解法**：定期执行后台 **Data File Compaction**（合并小文件至 128–512 MiB）和 **Manifest Rewrite**（合并碎片 Manifest），这是维持剪枝性能的生命线（详见第 06 章）。

下一章，我们将攻克湖仓架构里最具挑战性的硬骨头：当对象存储文件不可变时，如何优雅实现行级 `UPDATE` 与 `DELETE`？我们将彻底算清 **写时复制（CoW）** 与 **读时合并（MoR）** 的账本，并深入 `iceberg-rust` 的 `DeleteFileIndex` 与单飞去重加载器 `DeleteFilter`。
