# Apache Iceberg-rust 原理与架构设计（完整单页版）

> 本文件由分章原理博客自动汇总，适合在 GitHub 浏览器中一页到底连续阅读。需要离线或 Kindle 阅读可下载 [iceberg-rust-blog-zh-CN.epub](iceberg-rust-blog-zh-CN.epub)；理解原理后可继续阅读 [源码导读系列](../study-guide/README.md)。

## 目录

- [Apache Iceberg 与 iceberg-rust 原理与架构设计：从零读懂现代湖仓一体表格式](#part-0)
- [00 为什么需要 Apache Iceberg 与 iceberg-rust：Hive 目录表的五大噩梦与 Lakehouse 三国杀](#part-1)
- [01 三层元数据树与不可变快照：如何在对象存储 S3 上实现 ACID 事务与时间旅行](#part-2)
- [02 隐藏分区与无痛 Schema 演进：为什么用 Field ID 彻底告别“改列名丢数据”](#part-3)
- [03 扫描规划与多级剪枝：如何在读任何 Parquet 之前就跳过 99% 的数据文件](#part-4)
- [04 写时复制 CoW 与读时合并 MoR：位置删除、等值删除与实时更新的工程权衡](#part-5)
- [05 REST Catalog、OpenDAL 存储抽象与 DataFusion 联动：跨引擎开放生态的终局与边界](#part-6)

---

<a id="part-0"></a>

## Apache Iceberg 与 iceberg-rust 原理与架构设计：从零读懂现代湖仓一体表格式

> 面向普通软件工程师的原理与架构设计系列。不需要提前了解数据湖、Hive Metastore、Avro Manifest、写时复制与读时合并，也不需要熟悉 Rust——在打开源码之前，先把每一层的“为什么”和“怎么权衡”讲透。

---

## 为什么要先看这组原理博客？

如果你曾经写过业务系统、用过 MySQL，或者把日志存进过 AWS S3，你可能会对“数据湖（Data Lake）”和“湖仓一体（Lakehouse）”这些词既耳熟又困惑：

- 把 Parquet 文件直接丢进 S3 文件夹不就能查了吗，为什么还需要一层 **表格式**（Table Format）？
- 对象存储 S3 连原子重命名目录都不支持，Apache Iceberg 是怎么在上面实现数据库级 ACID 事务和时间旅行的？
- 为什么传统大数据表改个列名、换个按天分区策略就要整表重写，而 Iceberg 只需要改几 KB 元数据就能瞬间生效？
- 同样是写一行更新或删除，为什么引擎要纠结 Copy-on-Write 还是 Merge-on-Read？
- 既然已经有了成熟的 Java 版 Apache Iceberg，为什么整个生态还在全力投入 Rust 原生实现 `iceberg-rust`？

直接一头扎进几万行 Rust 源码，很容易迷失在 Avro 序列化、异步流组合和各种 Trait 抽象里。本系列博客旨在充当 **源码前的原理导游**：用生活化的类比、清晰的 ASCII 架构图和横向竞品对比，先把 Apache Iceberg 的核心协议与 `iceberg-rust` 的工程取舍讲明白。

---

## 阅读路线图

本系列共 6 篇，每篇都严格遵循同一条认知路径：零门槛前置背景、现有方案痛点与竞品对比、核心设计原理与架构权衡、性能收益与适用边界，最后给出源码阅读入口。

| 章节 | 文件 | 核心主题 | 你将搞懂的问题 |
| :--- | :--- | :--- | :--- |
| 第 00 篇 | [00-why-apache-iceberg.md](00-why-apache-iceberg.md) | 为什么需要 Apache Iceberg 与 iceberg-rust | 数仓、数据湖与湖仓的演进；Hive 目录表的五大噩梦；Iceberg vs Delta Lake vs Hudi；为什么需要 Rust 原生实现 |
| 第 01 篇 | [01-metadata-tree-and-acid-snapshots.md](01-metadata-tree-and-acid-snapshots.md) | 三层元数据树与不可变快照 | `metadata.json -> Manifest List -> Manifest -> Parquet` 如何运作；S3 上如何靠乐观并发 CAS 实现 ACID 与时间旅行 |
| 第 02 篇 | [02-hidden-partitioning-and-schema-evolution.md](02-hidden-partitioning-and-schema-evolution.md) | 隐藏分区与无痛 Schema 演进 | 为什么分区列不需要暴露给业务查询；如何原地修改分区策略；Field ID 如何彻底终结“改列名丢数据” |
| 第 03 篇 | [03-scan-planning-and-pruning.md](03-scan-planning-and-pruning.md) | 扫描规划与多级剪枝 | 查询一条 SQL 前如何通过 Manifest、统计信息与 Parquet 元数据做多级剪枝，实现跳过 99% 数据文件 |
| 第 04 篇 | [04-cow-vs-mor-and-delete-files.md](04-cow-vs-mor-and-delete-files.md) | 写时复制 CoW 与读时合并 MoR | 对象存储文件不可变的前提下如何做 Update/Delete；Positional Delete、Equality Delete 与 V3 Deletion Vector 的工程权衡 |
| 第 05 篇 | [05-rest-catalog-opendal-and-tradeoffs.md](05-rest-catalog-opendal-and-tradeoffs.md) | REST Catalog、OpenDAL 与 DataFusion 联动 | 为什么 REST Catalog 成为跨引擎互操作的终局；OpenDAL 如何统一云存储；`iceberg-rust` 生态拼图与适用边界 |

---

## 全链路全景图（先建立直觉）

贯穿本系列的核心主线，就是 Iceberg 如何在“只读不可变、按对象存储”的 S3 之上，通过一层轻量的树状元数据，把一堆散落的 Parquet 文件变成一张支持多引擎并发 ACID 读写的现代数据库表：

```text
  Spark / Flink / DataFusion / Trino / RisingWave / PyIceberg
                             │
                             ▼  [第 05 篇] REST Catalog (原子 CAS 指针)
                     metadata.json (表元数据 + 当前快照指针)
                             │
                             ▼  [第 01 篇] Snapshot (不可变快照 / 时间旅行)
                     Manifest List (Avro：记录分区范围摘要)
                             │
                             ▼  [第 02/03 篇] Manifest File (Avro：单文件统计信息)
           ┌─────────────────┴─────────────────┐
           ▼                                   ▼
     Data Files (Parquet)               Delete Files (Positional / Equality)
     [第 03 篇 多级剪枝读取]             [第 04 篇 CoW vs MoR 读时合并]
           └─────────────────┬─────────────────┘
                             ▼  [第 05 篇] OpenDAL 统一对象存储抽象
                    S3 / GCS / OSS / ADLS / HDFS
```

读完这 6 篇后，你可以无缝衔接配套的源码导读 [../study-guide/README.md](../study-guide/README.md)，带着清晰的架构地图逐层验证 `iceberg-rust` 的每一处代码实现。


---

<a id="part-1"></a>

## 00 为什么需要 Apache Iceberg 与 iceberg-rust：Hive 目录表的五大噩梦与 Lakehouse 三国杀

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


---

<a id="part-2"></a>

## 01 三层元数据树与不可变快照：如何在对象存储 S3 上实现 ACID 事务与时间旅行

## 一、前置背景知识（零门槛）

如果你习惯了 MySQL，可能会觉得“事务”是理所当然的事：开一个 `BEGIN`，写几行数据，`COMMIT` 之后别人要么全看见、要么全看不见。但如果我们把数据放到 AWS S3 这样的 **对象存储**（Object Storage）上，游戏规则就彻底变了：

- **文件不可原地修改**：你不能像操作本地磁盘那样，把 S3 上一个 100 MB 的文件打开，只改写中间的第 50 字节。每次修改都必须上传一个全新的文件对象。
- **没有跨文件原子操作**：S3 可以保证“上传单个文件要么完整成功、要么失败”，但绝不保证“同时上传 10 个文件一起生效”。

那么，Iceberg 是如何在如此简陋的对象存储之上，凭空变出数据库级 **ACID 事务** 和 **时间旅行**（Time Travel）的呢？

答案借鉴了 Git 和函数式数据结构的经典思想：**写时新建不可变文件，最后只用一次原子的指针切换（Compare-And-Swap，简称 CAS）完成提交**。就像 Git 每次 `commit` 不会覆盖旧的文件对象，而是生成一个新的树对象，最后把 `main` 分支指针原子地指向最新提交一样。

---

## 二、现有方案的痛点与竞品对比

为了在对象存储上追踪一张表包含哪些文件，业界主要有三种元数据组织思路：

1. **Hive 目录扫描模式**：根本不记录文件列表，每次查询现场去 S3 枚举文件夹。结果是无事务、慢如蜗牛、并发读写必然踩踏。
2. **Delta Lake 扁平日志模式**：维护一个 `_delta_log/` 目录，每次提交写一个递增编号的 JSON 文件（`00001.json`、`00002.json`），记录“加了哪些文件、删了哪些文件”，每 10 次提交合并出一个 Parquet Checkpoint。这套设计简单直观，但在超大规模表（百万级文件、高频写入）下，回放日志与重写 Checkpoint 的开销会越来越显著。
3. **Apache Iceberg 三层不可变元数据树**：把表状态拆成 **表元数据 -> Manifest List -> Manifest File -> Data File** 四级指针结构（JSON + Avro + Parquet）。每次提交只新增少量变化的叶子节点，**大量未改动的历史 Manifest 文件可以直接被新快照复用**。

| 对比维度 | Hive 目录表 | Delta Lake 事务日志 | Apache Iceberg 三层树 |
| :--- | :--- | :--- | :--- |
| **提交原子性保障** | 无 | 依赖存储层 Put-If-Absent 或协调服务 | **Catalog 层的原子 CAS 指针替换** |
| **百万文件提交开销** | 极慢（目录重命名） | 需定期重写全量 Checkpoint | **增量复用未变更的 Manifest 文件** |
| **时间旅行能力** | 不支持 | 支持（受日志清理周期限制） | **原生支持任意历史 Snapshot 与分支/标签** |
| **元数据跨引擎解析** | 依赖 Hive Metastore | JSON + Parquet | **标准 JSON + Avro**（自带 Schema） |

---

## 三、核心设计原理与架构权衡

### 三层元数据树长什么样？

要彻底看懂 Iceberg，记住下面这张自顶向下的树状图就够了。整张表在任意时刻的完整状态，由一个 **不可变快照**（Snapshot）唯一定义：

```text
  [Catalog 指针]  table "orders" ---> v2.metadata.json (当前最新元数据)
                                            │
         ┌──────────────────────────────────┴──────────────────────────────────┐
         ▼                                                                     ▼
   Snapshot S1 (历史快照)                                                Snapshot S2 (当前快照)
         │                                                                     │
         ▼                                                                     ▼
   Manifest List L1 (Avro)                                               Manifest List L2 (Avro)
   ├─ M1 (分区 2026-01)                                                  ├─ M1 (直接复用！无需重写)
   └─ M2 (分区 2026-02)                                                  ├─ M2 (直接复用！无需重写)
                                                                         └─ M3 (本次新增 2026-03)
                                                                               │
                                                                               ▼
                                                                         Manifest File M3 (Avro)
                                                                         ├─ part-01.parquet (行数/最大最小值)
                                                                         └─ part-02.parquet (行数/最大最小值)
```

这三层文件各司其职，缺一不可：

1. **Table Metadata**（`metadata.json`）：表的“总档案”。记录表当前的 Schema、历史 Schema 列表、分区规范、所有存活的 Snapshot 列表，以及当前生效的 `current-snapshot-id`。
2. **Manifest List**（Avro 文件）：每个快照对应唯一一个 Manifest List，相当于“目录索引”。它不直接列数据文件，而是列出本快照包含哪些 Manifest File，并顺带记录每个 Manifest 里数据的 **分区上下界摘要**。
3. **Manifest File**（Avro 文件）：真正的“文件清单”。每条记录对应一个底层 Parquet 数据文件（或 Delete 文件），保存它的完整路径、文件大小、行数，以及 **每一列的最小值、最大值和空值计数**。

为什么用 Avro 而不是 JSON 存 Manifest？因为 JSON 是纯文本，几万个文件条目解析极慢且体积大；Avro 是紧凑的二进制行式格式，自带 Schema、支持压缩，顺序反序列化速度极快，非常适合做元数据清单。

### 乐观并发控制（OCC）与原子 CAS 提交

当两个计算任务（比如 Spark 任务 A 和 Flink 任务 B）同时往同一张表写数据时，没有分布式锁，怎么保证不互相覆盖？Iceberg 采用经典的 **乐观并发控制**（Optimistic Concurrency Control）：

```text
  Writer A (基于 v1 读取)                       Catalog (当前指针 = v1)
     │                                               │
     ├─ 1. 直接把新 Parquet + M3 + L2 + v2.json      │
     │     全部写到 S3（此时对外完全不可见！）         │
     │                                               │
     ├─ 2. 发起原子 CAS 请求：                        │
     │     "如果当前指针还是 v1，就改成 v2" ---------> │
     │                                               ├─ 检查：当前 == v1 ?
     │                                               ├─ 是！原子更新指针 = v2
     │  <------------ 3. 提交成功 --------------------┤
```

如果此时 Writer B 也基于 `v1` 写完了一堆文件，并发起 `"如果当前还是 v1，就改成 v2_B"` 的 CAS 请求，Catalog 会立刻拒绝它。接下来就是 Iceberg 极其优雅的地方：

- Writer B **不需要重新计算或重新上传 Parquet 数据文件**！
- 它只需重新拉取最新的 `v2.metadata.json`，检查自己的变更与 A 是否有逻辑冲突（例如两个纯粹的 `APPEND` 写入互不冲突）。
- 如果无冲突，Writer B 只需基于 `v2` 轻量地生成新的 Manifest List 和 `v3.metadata.json`，把已经传到 S3 的数据文件挂载上去，再次发起 CAS 请求即可瞬间成功。

### 关键架构权衡

1. **只靠指针切换实现快照隔离**（Snapshot Isolation）
   正在读取 `S1` 的慢查询完全不需要加锁，因为新写入只追加新文件、生成 `S2`，绝不修改 `S1` 引用的任何文件。代价是旧文件不能立刻删除，必须等异步清理任务（`ExpireSnapshots`）在确认无读者后再回收。
2. **提交瓶颈收敛到极轻量的 Catalog CAS**
   把几十 GB 数据写入和几 KB 元数据提交彻底解耦。即便写入过程持续半小时，真正的临界区也只有最后那一次毫秒级的 Catalog CAS 更新。

---

## 四、性能收益与适用边界

### 它能带来什么？

- **零开销的时间旅行与回滚**：因为历史快照和旧数据文件都原封不动保留着，你可以随时执行 `AS OF SNAPSHOT S1` 查询昨天某个时间点的数据；如果上线脚本写坏了表，只需一条命令把 `current-snapshot-id` 指针拨回上一个快照，**毫秒级回滚整张 PB 级大表**。
- **零拷贝分支与标签**（Branching & Tagging）：就像 Git 一样，你可以基于当前快照拉出一个 `audit_branch` 做数据质量校验（WAP：Write-Audit-Publish 模式），验证通过后再原子 Fast-Forward 合并到主分支，全程不拷贝任何一份 Parquet 数据。
- **高频增量提交的元数据复用**：由于 Manifest File 是不可变且可复用的，哪怕表里有 100 万个数据文件，一次新写入通常只需写 1 个小 Manifest 和 1 个 Manifest List，元数据写放大被控制在极低水平。

### 它的适用边界在哪里？

- **元数据膨胀与快照过期运维**：如果每分钟提交一次且从不清理，几周后就会累积数万个快照与大量过期文件，不仅占 S3 存储费，还会让 `metadata.json` 膨胀到几十 MB，拖慢每次加载。生产环境必须定期调度 `ExpireSnapshots` 和 `RemoveOrphanFiles`（清理失败任务留下的孤儿文件）。
- **超高并发写入的 CAS 冲突风暴**：虽然无冲突的追加可以自动重试，但如果几十个任务每秒都在同时向同一张表提交，CAS 冲突重试率会急剧上升。此时应拉长微批提交间隔，或由上游聚合后再批量提交。

---

## 五、下一步看源码

如果你想在 `iceberg-rust` 源码中亲眼看到 `TableMetadata`、`Snapshot`、`ManifestList` 的数据结构定义，以及乐观并发事务重试循环的实现细节，可以继续阅读：

- 表规范与三级元数据树源码导读：[../study-guide/01-iceberg-table-spec-and-metadata-tree.md](../study-guide/01-iceberg-table-spec-and-metadata-tree.md)
- 写入器、事务 API 与乐观并发控制源码导读：[../study-guide/04-writer-transactions-and-optimistic-concurrency.md](../study-guide/04-writer-transactions-and-optimistic-concurrency.md)


---

<a id="part-3"></a>

## 02 隐藏分区与无痛 Schema 演进：为什么用 Field ID 彻底告别“改列名丢数据”

## 一、前置背景知识（零门槛）

在分析型表设计里，有两个几乎所有数据工程师都踩过的深坑：**分区**（Partitioning）和 **表结构变更**（Schema Evolution）。

先说 **分区**。假设你有一张十亿行的订单表，每条订单都有一个时间戳 `event_time`。如果你把所有数据混在一起存，查询“昨天一天的订单”就得把整张表从头扫到尾。于是大家发明了分区：按日期把数据拆开放进不同的组（比如每天一组），查询昨天的数据时，只读昨天那一组，直接跳过其他 364 天。

再说 **Schema 演进**。业务永远在变：今天给订单表加一个 `coupon_id` 列，明天把 `price` 从 32 位整数扩成 64 位长整数，后天发现 `user_name` 命名不规范想改成 `customer_name`。在传统关系型数据库（如 MySQL）里，一个 `ALTER TABLE` 就能解决；但在存着几万个不可变 Parquet 文件的数据湖里，改表结构却是一场噩梦——你不可能每次改个列名就把 100 TB 历史文件全部重写一遍。

Apache Iceberg 用两个极具巧思的设计，彻底驯服了这两头怪兽：**隐藏分区**（Hidden Partitioning）和 **基于 Field ID 的 Schema 演进**。

---

## 二、现有方案的痛点与竞品对比

### 传统 Hive 物理分区的两大坑

在 Hive 表里，分区被硬编码成了 **物理目录名**（例如 `/events/dt=2026-01-01/`），而且必须额外建一个冗余的分区列 `dt`：

1. **业务 SQL 极易踩坑导致全表扫描**：表里明明已经有 `event_time` 字段，但分析师查询时如果只写 `WHERE event_time >= '2026-01-01 00:00:00'`，忘记额外补上一句 `AND dt >= '2026-01-01'`，Hive 引擎根本不知道 `dt` 和 `event_time` 的关系，直接触发全表扫描，把集群打爆。
2. **分区策略一旦定死就无法更改**：一开始数据量小，你按“月”分区；半年后业务暴涨，按月分区单个目录太大，想改成按“天”甚至按“小时”分区。在 Hive 里，**唯一的办法是建一张新表，把历史几年的数据全部重新 ETL 倒腾一遍，并通知所有下游改表名和 SQL**。

### 传统 Schema 演进的“僵尸数据”悲剧

传统 Parquet/Hive 表通常按 **列名** 或 **列序号** 映射数据。来看一个真实生产中屡见不鲜的灾难场景：

- 第 1 天：表有列 `a`（用户年龄），写入了 100 个 Parquet 文件。
- 第 2 天：业务删掉了列 `a`（由于不能重写历史文件，只从元数据里移除了 `a`）。
- 第 3 天：另一位同事新增了一个也叫 `a` 的列（这次代表商品评分）。
- 查询时：按列名一匹配，历史 100 个文件里的“用户年龄”瞬间复活，伪装成了“商品评分”混进报表！这种 **僵尸数据复活**（Zombie Data）极其隐蔽，往往几个月后才被财务对账发现。

| 能力对比 | Hive 目录表 | 早期 Delta Lake | Apache Iceberg |
| :--- | :--- | :--- | :--- |
| **用户是否需手写分区列过滤** | 必须手写，漏写就全表扫 | 早期需要，现推 Liquid Clustering | **不需要**（隐藏分区自动推导） |
| **中途修改分区粒度**（月改天） | 必须建新表并重写全量历史 | 需重写或迁移聚类方式 | **元数据级原地演进，零数据重写** |
| **重命名列 / 删后重建同名列** | 极易错位或复活僵尸数据 | 需开启 Column Mapping 才安全 | **原生强制全局唯一 Field ID** |

---

## 三、核心设计原理与架构权衡

### 隐藏分区：把“分区推导函数”写进表元数据

Iceberg 的解法非常直白：**不要让用户自己维护冗余分区列，而是把“从源列计算分区值的转换函数（Transform）”记录在表元数据里**。

例如，建表时只需声明“对 `event_time` 做 `day(event_time)` 转换”作为分区规范。当用户查询时，照常写最自然的业务 SQL：

```text
  用户 SQL:  WHERE event_time >= '2026-03-01 08:00:00'
                     │
                     ▼  Iceberg 引擎自动查阅 PartitionSpec: day(event_time)
  自动推导:  partition_day >= '2026-03-01'
                     │
                     ▼  直接用该条件裁剪 Manifest List 与 Manifest
  精准命中:  只读取 2026-03-01 及之后的文件，业务方完全无需感知分区列！
```

Iceberg 内置了一组可逆或保序的常用 Transform：`identity`（原值）、`year` / `month` / `day` / `hour`（时间截断）、`bucket[N]`（哈希分桶）以及 `truncate[W]`（前缀截断）。

更妙的是 **分区演进**（Partition Evolution）：因为每个 Manifest 文件都记录了自己使用的是哪一版 `spec_id`（分区规范编号），当你把分区从 `month(event_time)` 改为 `day(event_time)` 时：

```text
  表元数据 PartitionSpecs:
    ├─ spec_id = 0 : month(event_time)  <-- 历史 Manifest M1/M2 继续沿用
    └─ spec_id = 1 : day(event_time)    <-- 从今天起新写的 Manifest M3 使用新规范

  查询规划时：引擎按各自 Manifest 的 spec_id 分别推导裁剪条件，
             历史数据与新数据无缝拼接，全程无需重写 1 字节旧文件！
```

### Field ID：每一列独一无二的“身份证号”

为了根治 Schema 演进的乱象，Iceberg 规定：**表里的每一个字段（包括嵌套 Struct、List、Map 里的子字段）在创建时都会分配一个全局递增、永不复用的整数 `field_id`**。哪怕是在底层的 Parquet 文件里，也会把对应的 `field_id` 写入文件元数据。

再来看前面那个“删掉 `a` 再新建 `a`”的案例，在 Iceberg 里会发生什么：

```text
  第 1 天:  a (field_id = 1, 含义: 年龄)  --> 写入旧 Parquet (列标记 id=1)
  第 2 天:  删除列 a                      --> id=1 永久退役，永不再分配
  第 3 天:  新增列 a (field_id = 2, 含义: 评分) --> 写入新 Parquet (列标记 id=2)

  查询新列 a (id=2) 时：
    - 读旧 Parquet：找不到 id=2，自动补 NULL（绝不把 id=1 的年龄混进来！）
    - 读新 Parquet：精准匹配 id=2，正常返回评分
```

同理，重命名列 `user_name -> customer_name` 时，`field_id` 依然是 `3`，因此只需要在 `metadata.json` 里改一个字符串映射，**0 毫秒完成 PB 级大表的列重命名**。常见的安全演进（新增列、删除列、重命名、调整列顺序、`int -> long`、`float -> double`、`decimal` 扩精度）全部是纯元数据操作。

### 关键架构权衡

1. **元数据复杂度换取零数据重写**
   允许同一张表同时存在多个历史 `schema_id` 和 `spec_id`，意味着查询引擎在规划扫描和读取文件时，必须做按 `field_id` 的动态投影与类型提升（Type Promotion），以及按 `spec_id` 分组的裁剪计算。Iceberg 选择把这份复杂度封装在表格式库（如 `iceberg-rust`）内部，把极简的体验留给用户。
2. **牺牲目录可读性换取高吞吐对象存储**
   在 S3 上，按传统 `/dt=2026-01-01/` 目录存放容易触发对象存储前缀热点限流。Iceberg 的文件布局完全由 Manifest 记录，甚至支持开启对象哈希前缀打散（Object Storage Layout），不再依赖人类肉眼逛目录来理解分区，代价是运维排查必须通过元数据表或工具，而不是简单 `aws s3 ls`。

---

## 四、性能收益与适用边界

### 它能带来什么？

- **彻底杜绝“漏写分区条件”引发的集群事故**：无论业务方怎么写时间范围查询，引擎自动完成分区裁剪，把误扫全表的风险降为零。
- **敏捷响应业务变化**：随着数据量从 GB 长到 PB，你可以随时调整分区粒度或增删改列，不再需要停服迁移或耗费巨额算力做全表回刷。
- **嵌套结构同样安全演进**：相比很多只保护顶层列的方案，Iceberg 给 JSON 风格的嵌套结构体子字段也分配了 `field_id`，复杂埋点日志表也能放心演进。

### 它的适用边界在哪里？

- **并非所有类型变更都能零成本完成**：只有安全的“向上拓宽”（如 `int -> long`、`float -> double`）可以纯改元数据；如果你想把 `string` 改成 `int`，或者把 `long` 缩窄成 `int`，这会破坏历史数据的语义，Iceberg 会直接拒绝，仍需通过重写数据解决。
- **分区演进不等于自动整理旧数据**：把分区从按月改成按天后，**今天之前的数据依然按月存放**。如果历史查询经常按天精确过滤旧数据，旧分区里的扫描范围依然偏大，需要按需对冷数据做一次离线重写（Rewrite Data Files）。
- **不是所有函数都能下推裁剪**：隐藏分区依赖内置 Transform 的单调性或确定性。如果在 SQL 里对列包了一层复杂自定义函数（例如 `WHERE lower(cast(event_time as string)) LIKE '2026%'`），引擎依然无法推导分区范围。

---

## 五、下一步看源码

如果你想看看 `iceberg-rust` 如何在代码中定义 `Schema`、`NestedField`（`field_id`）、`PartitionSpec` 与 `Transform`，以及它们是如何完成投影映射的，可以继续阅读：

- 表规范、Field ID 与隐藏分区源码导读：[../study-guide/01-iceberg-table-spec-and-metadata-tree.md](../study-guide/01-iceberg-table-spec-and-metadata-tree.md)
- 湖仓核心术语速查表：[../study-guide/glossary.md](../study-guide/glossary.md)


---

<a id="part-4"></a>

## 03 扫描规划与多级剪枝：如何在读任何 Parquet 之前就跳过 99% 的数据文件

## 一、前置背景知识（零门槛）

假设你在 S3 上存了一张 100 TB 的用户行为表，里面躺着 50 万个 Parquet 文件。现在你执行一条很普通的 SQL：

`SELECT user_id, amount FROM orders WHERE event_time >= '2026-06-01' AND order_id = 987654321`

如果引擎老老实实把 50 万个文件一个个从 S3 拉下来打开看，哪怕带宽拉满也得跑上半小时，还要花掉一大笔云上流量和计算费。而现代湖仓引擎往往只需要 **不到 1 秒** 就能返回结果，秘诀就在于 **扫描规划**（Scan Planning）与 **多级剪枝**（Multi-Level Pruning）。

用一个生活类比就能秒懂：你要在一座 10 层楼的图书馆里找一本编号 `987654321` 的书。你绝不会从 1 楼第一排开始逐本翻看，而是：
1. 先看大厅导览牌，锁定在“6 楼”（跳过 9 层楼）；
2. 上 6 楼看每个书架侧面的编号区间标签，跳过所有不包含 `987654321` 的书架；
3. 走到目标书架，只抽出对应的那一本书，直接翻到目标页码。

Iceberg 的扫描规划干的正是这件事：**在真正向 S3 发起任何 Parquet 数据读取之前，先利用元数据树里的统计摘要，层层排除掉 99% 甚至 100% 不可能命中的文件**。

---

## 二、现有方案的痛点与竞品对比

为什么传统数据湖很难把剪枝做到极致？

1. **Hive 只能做到目录级粗剪枝**：Hive 只知道分区目录名（比如 `dt=2026-06-01`），对非分区列（比如 `order_id`）一无所知。如果某一天有 1 万个 Parquet 文件，Hive 只能把这 1 万个文件全部打开，逐个读它们的 Parquet Footer 才能判断有没有命中。在 S3 上发起 1 万次小范围 HTTP GET 请求，光网络延迟就会拖垮整个查询。
2. **集中式统计库容易过期且扩展性差**：传统数仓或 Hive Metastore 把统计信息存在中心关系型数据库（如 MySQL）里。文件数一上百万，Metastore 自己先被压垮，而且必须靠定时任务手工刷新统计，经常滞后。
3. **Iceberg 的分布式内嵌统计**：每次写入 Parquet 文件时，Writer 会顺手把该文件的行数、空值数、以及每列的最小值和最大值（Min/Max）写进对应的 **Manifest File**，并把整个 Manifest 的分区范围汇总写进 **Manifest List**。统计信息跟着快照走，**永远 100% 精确，永远不会过期，且无需中心数据库扛压**。

| 剪枝能力对比 | Hive 目录表 | 裸 Parquet + S3 | Apache Iceberg |
| :--- | :--- | :--- | :--- |
| **过滤前是否需要 S3 LIST** | 需要（极慢） | 需要（极慢） | **完全不需要** |
| **非分区列文件级过滤** | 必须打开每个 Parquet Footer | 必须打开每个 Parquet Footer | **读 Manifest 即可跳过无关文件**（0 字节数据扫描） |
| **统计信息新鲜度** | 依赖手工 ANALYZE，易滞后 | 无全局汇总 | **随每次原子提交自动更新，严格一致** |
| **极端零命中场景开销** | 仍需扫描整个分区文件 | 需扫描所有文件 Footer | **纯元数据判断后直接返回空集** |

---

## 三、核心设计原理与架构权衡

### Iceberg 的四级漏斗剪枝管线

在 `iceberg-rust` 中，当你带着一个查询过滤条件（Predicate）发起一次 `TableScan` 时，数据会像经过一个层层收窄的漏斗，把无关数据拦在最外层：

```text
  查询条件: event_time >= '2026-06-01' AND order_id = 987654321
                              │
  ┌───────────────────────────▼───────────────────────────┐
  │ 第 1 级：Manifest List 剪枝（分区级摘要）               │
  │ 对比每个 Manifest 的分区上下界                         │
  │ 500 个 Manifest ──> 瞬间排除 495 个，仅剩 5 个！       │
  └───────────────────────────┬───────────────────────────┘
                              │  并发异步拉取 5 个 Avro Manifest
  ┌───────────────────────────▼───────────────────────────┐
  │ 第 2 级：Manifest File 剪枝（单文件级 Min/Max 统计）    │
  │ 检查每个 DataFile 的分区值 + order_id [lower, upper]   │
  │ 10,000 个 Parquet ──> 排除 9,998 个，仅剩 2 个！       │
  └───────────────────────────┬───────────────────────────┘
                              │  生成轻量 FileScanTask 流
  ┌───────────────────────────▼───────────────────────────┐
  │ 第 3 级：Parquet Row Group & Page Index 剪枝           │
  │ 读入目标 Parquet Footer，按 Row Group Min/Max 和       │
  │ Bloom Filter 进一步跳过文件内部无关数据块              │
  └───────────────────────────┬───────────────────────────┘
                              │  仅读取所需列的压缩页（列裁剪）
  ┌───────────────────────────▼───────────────────────────┐
  │ 第 4 级：行级精确求值 + 合并 Delete 文件               │
  │ 在 Arrow RecordBatch 上做向量化过滤，产出最终结果      │
  └───────────────────────────────────────────────────────┘
```

仔细看第 1 级和第 2 级，它们有一个共同特点：**完全没有碰任何 Parquet 数据文件**！哪怕这张表有 100 TB，如果第 2 级剪枝发现没有任何文件的 `[min_order_id, max_order_id]` 区间包含 `987654321`，整个查询在读取几百 KB 元数据后就会直接结束——实现真正的 **0 字节 S3 数据扫描**。

### 严格求值（Strict）与包容求值（Inclusive）的精妙之处

很多初学者会问：Manifest 里只有 `min` 和 `max`，万一一个文件的 `order_id` 范围是 `[100, 1000]`，查询条件是 `order_id = 500`，虽然 500 落在区间内，但文件里其实不一定真有 500 啊？

这正是 Iceberg 表达式求值器的严谨之处：
- **宁可错留，绝不错杀**（Inclusive Metrics Evaluator）：在文件级剪枝时，只要“可能包含”满足条件的行（例如 `500` 在 `[100, 1000]` 之间），就必须保留该文件交给下层精确过滤；只有数学上 **100% 确定不可能包含**（例如 `500 < min` 或 `500 > max`，或者整列全是 `NULL` 而查询要求 `IS NOT NULL`）时，才会果断剪掉。
- **把过滤条件反向翻译成分区条件**（Projection）：前面第 02 篇提到的隐藏分区，在这里发挥威力。求值器会自动把 `event_time >= '2026-06-01 08:00:00'` 投影成包容分区条件 `day(event_time) >= '2026-06-01'`，从而在第一层 Manifest List 就拦掉绝大部分无关月份。

### 关键架构权衡

1. **流式并发规划（Streaming Planning）vs 一次性全量加载**
   如果一张表有几千个 Manifest，把所有 `FileScanTask` 全部算完塞进内存再开始读数据，不仅首字节延迟（TTFB）高，还容易 OOM。`iceberg-rust` 采用基于 Rust 异步流的并发规划：一边并发下载并解析 Manifest，一边把通过剪枝的 `FileScanTask` 源源不断吐给下游的 Arrow Reader，做到 **边规划、边读取、边计算**。
2. **元数据统计粒度 vs Manifest 体积膨胀**
   如果一张宽表有 1,000 列，为每一列都记录长达几 KB 的字符串 `min/max`，会导致 Manifest 文件暴涨，反而拖慢规划阶段。因此 Iceberg 默认只为前 100 列记录统计，并对字符串上下界做前缀截断（例如默认截断到 16 字节），在“剪枝精度”和“元数据大小”之间取得精妙平衡。

---

## 四、性能收益与适用边界

### 它能带来什么？

- **数量级的 I/O 削减与成本下降**：在时间范围过滤、租户 ID 隔离查询或按排序键点查的场景下，多级剪枝常常能跳过 95% 到 99.9% 的 Parquet 文件，让原本需要集群跑几分钟的查询，在单机 Rust 进程里亚秒级完成。
- **元数据缓存放大加速效果**：由于 Manifest List 和 Manifest File 都是 **不可变文件**，它们天然是缓存的绝佳对象。配合内存缓存（如 `iceberg-rust` 中的 Moka 缓存），同一张表的连续分析查询甚至连 Manifest 都不必重新从 S3 下载。
- **天然适配分布式调度**：扫描规划的产出是一组彼此独立的 `FileScanTask`（包含文件路径、偏移范围和关联的 Delete 文件）。单机引擎可以直接多线程消费，分布式引擎则可以把这些任务均匀派发给几十台 Worker 并行读取。

### 它的适用边界在哪里？

- **数据完全乱序时 Min/Max 剪枝会失效**：如果写入数据时 `order_id` 是完全随机分布的，每个文件里的 `min` 都是 1、`max` 都是 10 亿，那么几乎所有文件都会落入 `[min, max]` 区间，文件级剪枝退化为全表扫描。**想发挥剪枝威力，写入或定期 Compaction 时必须配合按常用查询列排序**（Sorting / Z-Order）。
- **小文件灾难会拖垮规划阶段**：如果实时流式作业每 5 秒就写一个 100 KB 的小 Parquet 文件，一个月就会产生 50 万个碎片文件。哪怕剪枝很准，光解析庞大的 Manifest 清单和并发打开海量小文件，开销依然极其高昂。定期运行 **文件合并**（Compaction）把小文件合成 128 MB 到 512 MB 的大文件，是湖仓稳定运行的必修课。

---

## 五、下一步看源码

如果你想看看 `iceberg-rust` 如何把逻辑表达式绑定到 Schema，如何实现 `InclusiveMetricsEvaluator` 与异步流式 `plan_files()`，可以继续阅读：

- 表扫描、两级裁剪与 Delete Files 源码导读：[../study-guide/03-table-scan-manifest-pruning-and-delete-files.md](../study-guide/03-table-scan-manifest-pruning-and-delete-files.md)


---

<a id="part-5"></a>

## 04 写时复制 CoW 与读时合并 MoR：位置删除、等值删除与实时更新的工程权衡

## 一、前置背景知识（零门槛）

前面我们一直强调一个铁律：**对象存储 S3 上的 Parquet 文件是不可变的**。

这在只做日志追加（`INSERT`）的场景下非常美好。但真实业务永远逃不开 `UPDATE` 和 `DELETE`：
- 欧盟 GDPR 法规要求彻底删除某个用户的全部历史记录；
- 电商订单状态从“待支付”变成了“已发货”，需要通过 CDC（变更数据捕获，如 Debezium + Flink）实时同步到数据湖；
- 数据管道写错了几条脏数据，需要原地修正。

既然底层的 500 MB Parquet 文件不能原地抹掉其中 1 行，那表格式该怎么实现行级更新和删除呢？业界沉淀出了两条截然相反的技术路线：

1. **写时复制**（Copy-on-Write，简称 CoW）
   像 **重印整页书**：哪怕这一页只改了一个错别字，也把包含这一行的整个 500 MB Parquet 文件读出来，改完那一行后，写出一个全新的 500 MB Parquet 文件，并在新快照里用新文件替换旧文件。
2. **读时合并**（Merge-on-Read，简称 MoR）
   像 **贴一张勘误便利贴**：完全不动原来的 500 MB 大文件，只在旁边写一个几 KB 的小“删除标记文件”（Delete File）记录“第 10523 行作废”，如果是更新再顺手追加一行新数据。等有人查询时，读取引擎再把原文件和“便利贴”在内存里动态合并，过滤掉被删的行。

---

## 二、现有方案的痛点与竞品对比

CoW 和 MoR 本质上是在 **写放大**（Write Amplification）和 **读放大**（Read Amplification）之间做拔河：

- **纯 CoW 的痛点**：对于每分钟都在高频同步 MySQL 订单变更的流式作业来说，每次只改 50 行却要反复重写几十 GB 的历史 Parquet 文件，CPU 和 S3 写入成本直接爆炸，写入延迟动辄几十分钟。
- **纯 MoR 的痛点**：写起来像飞一样快，但如果半年都不做清理，一个大文件旁边贴了 200 张“勘误便利贴”，每次查询都要先把所有便利贴加载到内存做比对，查询延迟会被严重拖慢。

三大湖仓格式在这个问题上殊途同归，但实现机制各有侧重：

| 对比维度 | Apache Iceberg | Delta Lake | Apache Hudi |
| :--- | :--- | :--- | :--- |
| **默认支持模式** | **同时支持 CoW 与 MoR**（按表/操作自由切换） | CoW 为主，借 Deletion Vectors 实现 MoR | 建表时需二选一（CoW 表或 MoR 表） |
| **MoR 删除机制** | **Positional Delete + Equality Delete + V3 Deletion Vector** | Deletion Vector（Roaring Bitmap 位图） | Avro 增量日志文件（Delta Log） |
| **流式无索引删除能力** | **极强**（Equality Delete 无需先查旧行号） | 写入删除前通常需定位行位置 | 依赖内置索引定位记录 |
| **模式切换灵活性** | **极高**（同一张表可随时按操作混用 CoW/MoR） | 较高 | 建表后切换表类型成本高 |

---

## 三、核心设计原理与架构权衡

### CoW vs MoR 数据流全景对比

假设我们要删除 `file_A.parquet` 中的第 42 行（`order_id = 10086`）：

```text
  [策略 A：Copy-on-Write (写时复制)]
    读取 file_A.parquet (500 MB) ──> 过滤掉第 42 行 ──> 写出 file_A_v2.parquet (499.9 MB)
    新快照：移除 file_A，挂载 file_A_v2
    => 写入极重（写 500 MB），查询极快（直接读 1 个干净文件，零合并开销）

  [策略 B：Merge-on-Read (读时合并)]
    不动 file_A.parquet (500 MB) ──> 仅写出 delete_01.parquet (2 KB: "file_A 第 42 行已删")
    新快照：同时保留 file_A + 挂载 delete_01
    => 写入极轻（只写 2 KB），查询时在内存中合并过滤（略微增加读取开销）
```

### Iceberg 的三种“勘误便利贴”：Positional、Equality 与 V3 Deletion Vector

在 MoR 模式下，Iceberg 非常细致地设计了三种删除文件，分别应对不同的写入场景：

1. **位置删除**（Positional Delete，V2 规范）
   内容非常简单，只有两列：`(file_path, row_position)`，精确指明“某个文件的第 N 行已被删除”。
   - **优点**：读取速度极快！扫描引擎只需用指针顺序跳过对应行号，不需要反序列化或比对业务列的值。
   - **缺点**：写入者在写删除文件之前，必须先找到“那条数据到底在哪个文件的第几行”，这要求写入前先查一遍表。
2. **等值删除**（Equality Delete，V2 规范）
   只记录业务主键条件，例如 `order_id = 10086`（同样通过 `field_id` 标识列）。它代表“所有早于本次提交的数据文件里，只要 `order_id == 10086` 的行全部作废”。
   - **优点**：**流式写入的神器**！Flink 收到一条 Kafka 删除消息时，根本不需要去 S3 反查该订单藏在哪个文件，直接把 `order_id = 10086` 写进一个极小的 Equality Delete 文件即可，延迟低至秒级。
   - **缺点**：读取代价最高。查询引擎必须把 Equality Delete 里的所有待删主键加载成哈希集合，然后对旧数据文件逐行做 Hash Probe 过滤，并且必须把对应的主键列从 Parquet 里读出来（哪怕用户的 `SELECT` 里根本没选这一列）。
3. **删除向量**（Deletion Vector，V3 规范）
   Iceberg V3 引入的新利器，用高度压缩的 **Roaring Bitmap 位图** 取代传统的 Positional Delete 文件，并且规定每个数据文件最多只关联一个合并后的 Deletion Vector。相比 V2 散落的多个 Positional Delete 文件，它把查询时的内存占用和合并开销又压低了一个数量级。

### Sequence Number：防止“误杀新数据”的时间戳锁

如果一个流式作业先删掉了 `order_id = 10086`（写了一个 Equality Delete），一分钟后业务又重新插入了一条同 ID 的新订单，怎么保证那张旧的 Equality Delete 不会把新插入的行也错删了？

Iceberg 给每次提交分配一个单调递增的 **序列号**（Sequence Number）：
- 旧数据文件的 `seq = 10`；
- Equality Delete 文件的 `seq = 11`；
- 新插入数据文件的 `seq = 12`。

读取引擎在合并时严格遵守一条铁律：**只把序列号严格大于数据文件的 Delete 文件应用到该数据文件上**（对于 Positional Delete 则是大于等于）。因此 `seq = 11` 的删除只作用于 `seq = 10` 的旧文件，绝不会误伤 `seq = 12` 的新数据！

### 关键架构权衡

1. **更新即删除加插入**
   在 Iceberg MoR 里没有单独的“原地更新文件”，一次 `UPDATE` 等于原子提交“1 条 Delete 记录 + 1 条新 Data 记录”，靠同一个快照的原子提交保证读者要么看到旧行，要么看到新行，绝不会看到中间态。
2. **CoW 与 MoR 不是非此即彼，而是生命周期协同**
   最佳工程实践往往是 **写入走 MoR，后台异步转 CoW**：前台 Flink 流式写入用 MoR 换取秒级新鲜度，后台定期跑 Compaction（重写数据文件），把零散的 Delete 文件永久融合进新的干净 Parquet 文件中，既保住了写入低延迟，又把读放大控制在健康水位。

---

## 四、性能收益与适用边界

### 它能带来什么？

- **按业务场景精细调优**：对于每天只跑一次的离线批量修正（如 GDPR 月度合规清理），选择 **CoW**，换取之后 99% 分析查询的极致零开销读取；对于 Flink 实时 CDC 入湖、秒级可见的业务，选择 **MoR**，写入吞吐提升数十倍。
- **读取端的智能裁剪与缓存**：在 `iceberg-rust` 中，扫描规划阶段会精准匹配与每个 `DataFile` 分区相交、且序列号满足条件的 Delete 文件，绝不会把整张表的所有 Delete 文件都塞给单个读取任务；同时配合 Delete File 缓存，避免同一个删除文件被重复下载。

### 它的适用边界在哪里？

- **长期不 Compaction 会导致严重的 MoR 读放大**：如果开了 MoR（尤其是 Equality Delete）却忘了配置后台合并任务，几个月后查询性能会断崖式下跌，甚至因为内存中要加载庞大的待删主键哈希表而触发 OOM。
- **Delete 文件本身也会制造小文件问题**：高频流式写入每分钟生成几个 Delete 文件，同样需要纳入后台维护体系定期合并和过期清理。

---

## 五、下一步看源码

如果你想在 `iceberg-rust` 源码中看看 Delete File 索引、Sequence Number 过滤规则、Arrow `DeleteFilter` 合并流水线，以及 CoW 重写规划器是如何实现的，可以继续阅读：

- 表扫描与 Delete Files 读时合并源码导读：[../study-guide/03-table-scan-manifest-pruning-and-delete-files.md](../study-guide/03-table-scan-manifest-pruning-and-delete-files.md)
- 写入器与事务提交源码导读：[../study-guide/04-writer-transactions-and-optimistic-concurrency.md](../study-guide/04-writer-transactions-and-optimistic-concurrency.md)


---

<a id="part-6"></a>

## 05 REST Catalog、OpenDAL 存储抽象与 DataFusion 联动：跨引擎开放生态的终局与边界

## 一、前置背景知识（零门槛）

前面四篇我们把 Iceberg 表内部的“引擎盖”彻底掀开了：三层元数据树、乐观并发 CAS、隐藏分区、Field ID、多级剪枝以及 CoW/MoR。但在真实生产环境里，光有表格式规范还不够，你立刻会遇到三个非常现实的工程问题：

1. **谁来保管每张表最新的 `metadata.json` 指针并执行原子 CAS**？
   这就是 **Catalog**（元数据目录）的职责。你可以把它理解成数据湖的“总登记处”：它记住 `sales.orders` 这张表现在指向 S3 上的哪个 `metadata.json`，并负责权限校验和并发提交仲裁。
2. **云存储五花八门，代码怎么才能写一次就跑在所有云上**？
   AWS 用 S3、Google Cloud 用 GCS、阿里云用 OSS、Azure 用 ADLS、本地开发用文件系统。如果表格式库为每家云各写一套读写逻辑，维护成本会瞬间失控。在 `iceberg-rust` 里，这个问题由 **Apache OpenDAL**（Open Data Access Layer）彻底解决——它用一套统一的 Rust 异步接口，屏蔽了所有底层对象存储的差异。
3. **Iceberg 只管存和找文件，谁来执行 SQL 的 `JOIN`、`GROUP BY` 和复杂计算**？
   这就是计算引擎（如 **Apache DataFusion**、Spark、Flink、Trino、RisingWave）的工作。表格式库负责把表解析成带裁剪信息的 Arrow 数据流，计算引擎负责把数据流算成最终结果。

---

## 二、现有方案的痛点与竞品对比

### 为什么 REST Catalog 成了跨引擎互操作的终局？

在早期的 Iceberg 生态里，Catalog 种类极其碎片化：AWS 用户用 Glue、Hadoop 老用户用 Hive Metastore（Thrift 协议）、小团队用 PostgreSQL JDBC、还有人直接用文件系统目录。这种“百花齐放”带来了灾难性的互操作壁垒：

- **客户端重度绑定语言与驱动**：Hive Metastore 强依赖笨重的 Java Thrift 客户端；JDBC 驱动在 Rust 和 Python 里完全没法复用。每多一种新语言（Rust/Python/C++），就得把 Glue、HMS、Nessie、JDBC 全部重写一遍。
- **服务端零进化空间**：老式 Catalog 只是一个傻瓜 KV 存储（把 `table_name -> metadata_path` 存进数据库），把权限鉴权、凭证下发、服务端规划、多表事务全部推给了客户端，根本没法做精细化的企业级治理。

于是，Apache Iceberg 社区推出了 **REST Catalog 开放规范**：不再关心服务端底层是 MySQL、FoundationDB 还是云厂商专有系统，**统一只暴露一套标准 HTTP/JSON REST API**。

| 对比维度 | 传统 Hive Metastore (HMS) | 云厂商私有 Catalog (Glue 等) | Apache Iceberg REST Catalog |
| :--- | :--- | :--- | :--- |
| **通信协议** | Thrift RPC（偏重 JVM 生态） | 各家私有 SDK 与鉴权体系 | **标准 HTTP/JSON + OpenAPI 规范** |
| **多语言接入成本** | 非 JVM 语言接入极痛苦 | 每个语言需维护独立 SDK 适配 | **极低**（任何语言写一个 HTTP 客户端即可） |
| **细粒度安全与凭证下发** | 弱（客户端常需持有整桶 S3 密钥） | 绑定单一云 IAM | **支持 Credential Vending**（按表临时下发受限 Token） |
| **服务端智能扩展** | 几乎无 | 仅限自家云内 | **支持服务端扫描规划、多表原子提交、指标上报** |

如今，无论是开源的 Apache Polaris、Lakekeeper（Rust 编写）、Unity Catalog，还是商业云服务 AWS S3 Tables、Snowflake Open Catalog，全部收敛到了同一个标准接口——**REST Catalog**。

---

## 三、核心设计原理与架构权衡

### `iceberg-rust` + OpenDAL + DataFusion 的三层解耦架构

把整套现代 Rust 湖仓栈拼起来，你会看到一张极其干净、没有任何冗余胶水层的架构图：

```text
  ┌──────────────────────────────────────────────────────────────────────┐
  │  用户 SQL / 流处理 / Python 分析脚本                                   │
  └───────────────────────────────────┬──────────────────────────────────┘
                                      │
  ┌───────────────────────────────────▼──────────────────────────────────┐
  │  计算引擎层：Apache DataFusion / RisingWave / PyIceberg               │
  │  负责：SQL 解析、逻辑优化、Hash Join、聚合计算、多核并行调度            │
  └───────────────────┬──────────────────────────────▲───────────────────┘
                      │ 1. 下推过滤谓词 & 投影列       │ 4. 返回 Arrow RecordBatch 流
  ┌───────────────────▼──────────────────────────────┴───────────────────┐
  │  表格式内核：Apache iceberg-rust                                      │
  │  ├─ Catalog 适配：REST Catalog (OAuth2/SigV4) / Glue / HMS / SQL     │
  │  ├─ 扫描规划器：Manifest 剪枝 + Delete 文件匹配 -> FileScanTask       │
  │  └─ Arrow 读写器：Parquet 解码 + MoR 合并 + 乐观并发事务提交          │
  └───────────────────────────────────┬──────────────────────────────────┘
                                      │ 2. 统一异步读/写/范围拉取 (FileIO)
  ┌───────────────────────────────────▼──────────────────────────────────┐
  │  统一存储访问层：Apache OpenDAL                                       │
  │  屏蔽协议差异、重试、签名、并发分片上传                                 │
  └──────────┬──────────────┬──────────────┬──────────────┬──────────────┘
             ▼              ▼              ▼              ▼
          AWS S3        Google GCS     Aliyun OSS     Local / HDFS
```

这套分层设计背后有三个非常精准的架构权衡：

1. **计算与表格式彻底解耦**（不把 DataFusion 写死在核心库里）
   在 `iceberg-rust` 的演进中，核心库故意保持“只认 Apache Arrow，不绑定特定查询引擎”。DataFusion 集成作为独立模块对接核心库暴露的扫描规划与流式读取接口。这意味着 DataFusion、RisingWave、StarRocks 甚至你自研的 Rust 微服务，都可以零负担地接入同一套 Iceberg 内核，而不用拖着整个 SQL 优化器一起编译。
2. **用 OpenDAL 做薄抽象层，换取全云覆盖与极致性能**
   `iceberg-rust` 定义了极简的 `FileIO` / `Storage` 接口，默认后端直接委托给 Apache OpenDAL。相比自己维护 S3/GCS/OSS 客户端，OpenDAL 不仅开箱支持数十种存储后端，还内置了 Rust 原生零拷贝流式读取、自动重试和按字节范围拉取（Range Read，读 Parquet Footer 和指定列页的关键能力）。
3. **REST Catalog 凭证自动下发（Credential Vending）解耦权限**
   过去最头疼的是：为了防止分析引擎越权读别人的 S3 文件，管理员得维护极其复杂的桶策略。借助 REST Catalog 的 Credential Vending，查询引擎只需向 Catalog 出示用户身份，Catalog 校验权限后，动态下发一个 **只针对这张表路径、15 分钟后自动过期** 的临时 S3 凭证给 `FileIO` / OpenDAL，既安全又彻底解放运维。

---

## 四、性能收益与适用边界

### 这套开放生态的终局价值是什么？

- **彻底告别厂商锁定**（Zero Vendor Lock-in）：数据是开放的 Parquet，表元数据是开放的 Iceberg 规范，目录接口是开放的 REST Catalog，内存交换是开放的 Apache Arrow。你可以今天用 Flink 写入、明天用 DataFusion 做亚秒级嵌入式分析、后天用 Snowflake 做 BI 报表，全链路不迁移 1 字节数据。
- **极致的端到端原生性能**：从 OpenDAL 异步拉取 S3 字节流，到 `iceberg-rust` 多级剪枝与 Arrow 解码，再到 DataFusion 向量化执行，全链路纯 Rust、无 GC、零序列化拷贝，让轻量级单机容器也能吞吐数十 GB 级湖仓数据。
- **跨语言复用红利**：借助 PyO3，Python 生态的 PyIceberg 可以逐步把耗时的 Manifest 解析、表达式剪枝和 Parquet 扫描下沉到 `iceberg-rust` 执行，让数据科学家写着 Python 却享受 Rust 的速度。

### 坦诚看待它的适用边界

- **开放意味着运维责任需要有人接手**：传统封闭数仓（如 Snowflake）把小文件合并（Compaction）、快照过期（ExpireSnapshots）、孤儿文件清理（RemoveOrphanFiles）和排序聚类全包在黑盒里自动完成了。自建开放 Iceberg 湖仓时，**这些表维护任务不会自己跑**——你需要借助托管目录服务（如 S3 Tables / Polaris 生态）或自建定时维护调度，否则半年后存储费用和查询延迟都会失控。
- **跨引擎治理仍需统一目录守门**：如果团队里允许某个脚本绕过 Catalog 直接去 S3 删文件，或者不同引擎混用不同的 Catalog 配置指向同一路径，依然会破坏表一致性。所有读写入口统一收敛到 REST Catalog，是生产落地的底线原则。
- **选型建议**：如果你需要超低延迟高并发点查（OLTP），请用 MySQL/PostgreSQL；如果你完全只用单一云厂商全家桶且不介意锁定，直接用托管数仓可能最省心；但只要你需要 **海量低成本存储 + 多引擎（批/流/AI/交互式）共享数据 + 摆脱厂商锁定**，Apache Iceberg 与 `iceberg-rust` 就是当下最坚实的架构基石。

---

## 五、下一步看源码

如果你想在 `iceberg-rust` 源码中深入查看 `Catalog` trait、REST Catalog 客户端、OpenDAL `FileIO` 实现，以及核心库如何向 DataFusion 等计算引擎暴露对接边界，可以继续阅读：

- Catalog、FileIO 与 OpenDAL 抽象源码导读：[../study-guide/02-catalog-io-and-opendal-abstraction.md](../study-guide/02-catalog-io-and-opendal-abstraction.md)
- DataFusion 集成边界与架构启示源码导读：[../study-guide/05-datafusion-integration-and-lessons-learned.md](../study-guide/05-datafusion-integration-and-lessons-learned.md)

