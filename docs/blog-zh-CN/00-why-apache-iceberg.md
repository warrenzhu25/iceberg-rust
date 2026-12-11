# 00 为什么需要 Apache Iceberg 与 iceberg-rust：Hive 目录表的五大噩梦与 Lakehouse 三国杀

## 一、前置背景知识（零门槛）

如果你平时主要写 Web 后端，对数据库的理解大概停留在 MySQL 或 PostgreSQL。在离线分析与大数据领域，过去二十年经历了三个阶段，用生活中的“档案管理”就能一眼看懂：

1. **数据仓库**（Data Warehouse，如 Snowflake、Redshift、BigQuery）
   像一座 **五星级精装档案馆**。你把结构化数据按严格表格格式交进去，它提供完整的 SQL、ACID 事务、权限管控和极速分析。缺点是存储和计算强绑定、价格昂贵，而且数据锁死在厂商私有格式里，想用外部 AI 框架直接读几乎不可能。
2. **数据湖**（Data Lake，如直接往 S3/HDFS 扔 Parquet/JSON 文件）
   像一个 **超便宜的毛坯大仓库**。对象存储（如 AWS S3）每 TB 只要几十块钱，什么文件都能往里塞，Spark、Python、DuckDB 谁都能直接读。但它没有“表”的概念，也没有事务和锁，久而久之就变成了没人敢动的 **数据沼泽**（Data Swamp）。
3. **湖仓一体**（Lakehouse，以 Apache Iceberg 为代表）
   核心思路非常朴素：**数据依然以开放格式（如 Parquet）廉价地存在 S3 里，但在 S3 和计算引擎之间，加上一层“开放表格式”元数据规范**。这样一来，毛坯大仓库瞬间拥有了五星级档案馆的 ACID 事务、版本回滚、Schema 演进和极速查询能力，同时还不被任何一家云厂商绑定。

```text
  [数据仓库]  私有引擎 + 私有存储  --> 好用、有事务，但贵且厂商锁定
  [数据湖]    多引擎   + S3 裸文件 --> 便宜、开放，但无事务、极易混乱
  [湖仓一体]  多引擎   + 开放表格式(Iceberg) + S3/Parquet --> 兼得开放低成本与 ACID
```

---

## 二、现有方案的痛点与竞品对比

### Hive 目录表的五大噩梦

在 Iceberg 出现之前，大数据界默认使用 **Apache Hive 表格式**。Hive 的设计非常直白：**一个文件夹就是一张表，子文件夹就是分区**（例如 `/orders/dt=2026-01-01/part-001.parquet`）。这套设计在早期本地 HDFS 时代很管用，但搬到云端对象存储 S3 之后，暴露出五个致命噩梦：

1. **目录列表性能灾难**：S3 本质上是扁平的 KV 存储，没有真正的“文件夹”。每次查询都要调用昂贵的 `LIST` API 递归扫描成千上万个分区前缀，还没开始读数据，光找文件就花了几分钟。
2. **没有跨文件 ACID 事务**：S3 不支持原子的目录重命名（`rename` 实际是拷贝加删除）。任务写到一半挂掉，就会留下一堆半成品脏文件，并发读的查询立刻读出错误结果。
3. **无法安全修改历史数据**：想更新或删除其中一行？Hive 只能把整个分区文件夹重算并暴力覆盖，期间其他查询要么报错，要么读到一半新一半旧的数据。
4. **Schema 演进如同走钢丝**：Hive 靠“列的位置”或“列名”匹配文件。一旦重命名列、删掉再加一个同名列，历史 Parquet 文件里的旧数据就会莫名其妙复活或错位。
5. **统计信息滞后且粗糙**：引擎想知道哪些文件包含 `user_id = 42`，只能靠人工定期跑 `ANALYZE TABLE` 更新中心库，稍微漏跑一次就会触发全表扫描。

### Lakehouse 三国杀：Iceberg vs Delta Lake vs Hudi

为了解决 Hive 的痛点，业界诞生了三大开放表格式。它们都把数据存在 Parquet 里，都用元数据日志追踪文件，但架构基因截然不同：

| 对比维度 | Hive 目录表 | Apache Iceberg | Delta Lake | Apache Hudi |
| :--- | :--- | :--- | :--- | :--- |
| **元数据组织方式** | 目录遍历 + Metastore 分区列表 | **三层不可变元数据树**（JSON + Avro） | 扁平 JSON 事务日志 + Parquet Checkpoint | 时间线 Timeline 日志 + 索引文件 |
| **跨引擎中立性** | 强绑定 Hive Metastore | **极高**（原生中立规范 + REST Catalog） | 早期强绑定 Spark/Databricks，现借 UniForm 补齐 | 早期偏 Spark/Flink，独立生态较重 |
| **隐藏分区与演进** | 不支持（改分区需重写） | **原生支持**（原地演进无需重写） | 后期引入 Liquid Clustering 替代 | 支持，但配置复杂度高 |
| **实时 Upsert 基因** | 几乎不支持 | CoW + MoR（Positional/Equality Delete + V3 DV） | CoW + Deletion Vectors | **原生偏重流式 Upsert**（内置索引） |
| **行业事实标准趋势** | 逐步淘汰 | **多引擎开放生态最大公约数**（Snowflake/AWS/Google/Spark/Flink 全面拥抱） | Databricks 生态首选 | 流式写入特定场景常用 |

**为什么 Iceberg 赢得了跨引擎互操作**？核心在于两点：第一，Iceberg 从第一天起就只定义“严格、引擎无关的开放表规范”，不偏袒任何单一计算引擎；第二，它的 **三层元数据树** 天然适合大规模并发剪枝，配合标准化的 **REST Catalog** 协议，让 AWS S3 Tables、Snowflake、BigQuery、Spark、Flink、Trino、DuckDB 可以真正读写同一份表。

---

## 三、核心设计原理与架构权衡

### 为什么需要 `iceberg-rust`，而不是只用 Java 版？

Apache Iceberg 最早由 Netflix 用 Java 编写，长期以来 JVM 实现是唯一参考标准。但在过去几年，数据基础设施正在发生一场深刻的技术栈迁移：**新一代高性能分析与流处理引擎不再基于 JVM，而是基于 Rust 和 C++**（例如 Apache DataFusion、RisingWave、StarRocks、DuckDB，以及 Python 生态的 PyIceberg）。

如果这些非 JVM 引擎想读写 Iceberg 表，过去只有两条笨办法：要么在进程里硬塞一个沉重的 JVM（通过 JNI 通信，序列化开销巨大、GC 抖动难控），要么每个引擎自己重新把 Iceberg 规范实现一遍（极易出现 Subtle Bug 和规范分裂）。

`iceberg-rust` 的使命，就是为整个非 JVM 世界提供一个 **Apache 官方维护、零 GC、原生兼容 Arrow 生态的高性能底座**：

```text
                ┌─────────────────────────────────────────────┐
                │          新一代非 JVM 数据生态               │
                │  DataFusion / RisingWave / PyIceberg / CLI  │
                └──────────────────────┬──────────────────────┘
                                       │  零拷贝 Arrow RecordBatch
                ┌──────────────────────▼──────────────────────┐
                │            Apache iceberg-rust              │
                │  Spec(规范) │ Catalog(REST/Glue) │ Scan/Write│
                └──────────────────────┬──────────────────────┘
                                       │  Apache OpenDAL
                ┌──────────────────────▼──────────────────────┐
                │       S3 / GCS / OSS / ADLS / Local FS      │
                └─────────────────────────────────────────────┘
```

### 关键架构权衡

1. **规范完全对齐 vs 语言特性发挥**
   `iceberg-rust` 必须在字节级严格遵循 Iceberg V1/V2/V3 规范，确保 Java Spark 写的表能被 Rust DataFusion 毫秒级正确读出。同时，它在内部放弃了 JVM 风格的阻塞 IO 与庞大继承体系，全面采用异步流（Async Stream）、Apache Arrow 零拷贝内存布局以及 OpenDAL 统一存储抽象。
2. **模块化 Crate 拆分 vs 开箱即用**
   为了避免把所有云厂商 SDK 和数据库驱动全打包进核心库，`iceberg-rust` 把核心表规范、OpenDAL 存储层、REST/Glue/HMS/SQL 等不同 Catalog 拆成了独立 Crate。代价是初期集成需要显式拼装组件，收益是极低的编译体积与极清晰的依赖边界。

---

## 四、性能收益与适用边界

### 它能带来什么？

- **告别 JVM 启动与 GC 停顿**：在 Serverless 函数、边缘计算、CLI 工具或高密度容器里，Rust 原生客户端启动只需几毫秒，内存占用比 JVM 降低一个数量级，延迟曲线极其平稳。
- **端到端 Arrow 零拷贝**：读取 Parquet 后直接产出 Arrow `RecordBatch`，无缝喂给 DataFusion 执行引擎或通过 PyO3 交给 Python（PyIceberg / Polars），省去了繁琐的行式反序列化。
- **真正的多引擎共享一份数据**：Flink 实时写入、Spark 离线加工、Rust 引擎低延迟查询，不再需要来回倒腾 ETL 数据拷贝。

### 它的适用边界在哪里？

- **不是低延迟 OLTP 数据库**：Iceberg 是面向分析与批量/微批湖仓设计的，每次提交都要在对象存储写元数据文件并做一次 Catalog 原子更新。每秒几千次的单行事务更新请继续用 PostgreSQL 或 TiDB。
- **生态成熟度仍在快速追赶 JVM**：相比诞生更早的 `iceberg-java`，`iceberg-rust` 在核心读写、Catalog、扫描剪枝、事务提交上已非常扎实，但部分高级表维护任务（如全自动智能 Compaction 调度）仍需要上层引擎或运维平台配合。

---

## 五、下一步看源码

如果你想对照真实仓库看看 `iceberg-rust` 如何通过 Cargo Workspace 划分核心库、Catalog 与存储层，可以继续阅读：

- 源码全景地图：[../study-guide/README.md](../study-guide/README.md)
- 表规范与三级元数据树源码导读：[../study-guide/01-iceberg-table-spec-and-metadata-tree.md](../study-guide/01-iceberg-table-spec-and-metadata-tree.md)
