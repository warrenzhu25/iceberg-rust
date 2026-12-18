# Apache Iceberg-rust 原理与架构设计（完整单页版）

> 本文件由分章原理博客自动汇总，适合在 GitHub 浏览器中一页到底连续阅读。需要离线或 Kindle 阅读可下载 [iceberg-rust-blog-zh-CN.epub](iceberg-rust-blog-zh-CN.epub)；理解原理后可继续阅读 [源码导读系列](../study-guide/README.md)。

## 目录

- [Apache Iceberg 与 iceberg-rust 原理与架构设计：独立成书的现代湖仓内核指南](#part-0)
- [00 为什么需要 Apache Iceberg 与 iceberg-rust：从对象存储物理限制到 Lakehouse 三国杀](#part-1)
- [01 三层元数据树、不可变快照与乐观并发写入：如何在 S3 上凭空变出 ACID 事务](#part-2)
- [02 隐藏分区、原地分区演进与 Field ID：如何零数据重写搞定 PB 级表演进](#part-3)
- [03 扫描规划与四级漏斗剪枝：如何在读 1 字节 Parquet 前跳过 99% 的数据](#part-4)
- [04 写时复制 CoW 与读时合并 MoR：删除文件、Sequence Number 与单飞合并引擎](#part-5)
- [05 REST Catalog、OpenDAL 存储抽象与 DataFusion 联动：现代 Rust 湖仓生态全景](#part-6)
- [06 生产调优、表维护实战、排错指南与十大架构 FAQ](#part-7)
- [附录：Apache Iceberg 与 iceberg-rust 核心术语表（Glossary）](#part-8)

---

<a id="part-0"></a>

## Apache Iceberg 与 iceberg-rust 原理与架构设计：独立成书的现代湖仓内核指南

> 一本面向普通软件工程师、数据工程师与系统架构师的 **完全自包含（Standalone）技术专著**。不需要提前了解数据湖、Hive Metastore（传统大数据表的元数据中心）、Avro（行式二进制格式）Manifest（数据文件清单）、写时复制与读时合并，也不需要翻开几万行 Rust 源码——单凭阅读本书（或导出的 Kindle EPUB），你就能从第一性原理到生产调优，彻底掌握 Apache Iceberg 表格式规范与 `iceberg-rust` 的核心架构、内部数据结构、算法流水线与工程权衡。

---

## 本书能为你彻底解决哪些疑问？

如果你写过后端业务系统、用过 MySQL，或者把日志存进过 AWS S3（亚马逊云对象存储），面对“湖仓一体（Lakehouse，兼具数据湖廉价开放存储与数据仓库事务分析能力的架构）”时往往会被一连串硬核问题卡住：

- 把 Parquet（开放列式存储文件格式）直接扔进 S3 文件夹不就能查了吗，为什么对象存储的四条物理定律逼出了 **开放表格式**？
- 对象存储连原子重命名目录都不支持，Apache Iceberg 怎么靠 `metadata.json`（表级元数据）-> `ManifestList`（清单列表）-> `Manifest`（文件清单）-> `DataFile`（数据文件）三层树和一次 **CAS（Compare-And-Swap，比较并交换）指针切换** 变出 ACID（原子性、一致性、隔离性、持久性）事务与 PB 级毫秒回滚？
- 为什么传统表改个列名会触发“僵尸数据复活”、换个分区粒度要全表重算，而 Iceberg 靠 **隐藏分区（Hidden Partitioning，由引擎自动按规则推导分区）** 与 **全局唯一 Field ID（字段编号）** 0 字节重写就能原地演进？
- 一张 100 TB、50 万文件的表，怎么通过 **四级漏斗剪枝（逐层过滤无关文件与数据块）**、**512 KiB Footer（Parquet 文件尾部元数据区）预取** 和 **IO/CPU 隔离流式规划**，在读 1 字节 Parquet 前跳过 99% 的数据？
- 文件不可变的前提下如何做行级 `UPDATE` / `DELETE`？**CoW（写时复制）vs MoR（读时合并）** 的 26 万倍写放大账本怎么算？Position Delete（按文件与行号删除）、Equality Delete（按列值条件删除）、V3 Deletion Vector（V3 规范的紧凑位图删除向量）与 `Sequence Number`（单调递增的提交序列号）如何协同？
- **REST Catalog（基于 HTTP REST 的统一元数据目录，支持 Credential Vending 临时凭证签发）**、**Apache OpenDAL（统一数据访问层库，屏蔽各云存储差异）** 与 **Apache DataFusion（Rust 开源 SQL 查询引擎）** 如何拼出零厂商锁定的现代 Rust 湖仓栈？
- 真正上生产后，小文件合并、Manifest 重写、快照过期、孤儿文件安全窗口、`409`（HTTP 并发提交冲突）重试风暴与 S3 `503`（请求速率超限）限流到底怎么调、怎么查？

---

## 全书阅读路线图（7 章正文 + 核心术语表）

全书共 **7 章 + 1 份分类术语表**，每章坚持 **零门槛前置背景 -> 竞品痛点与定量对比 -> 内部数据结构与流程深潜 -> 性能收益与适用边界** 的叙事脉络，直接把内部核心结构体、默认配置值和真实数量级账本摊开讲透：

| 章节 | 文件 | 核心主题 | 你将彻底掌握的内容 |
| :--- | :--- | :--- | :--- |
| 第 00 章 | [00-why-apache-iceberg.md](00-why-apache-iceberg.md) | 为什么需要 Apache Iceberg 与 iceberg-rust | 对象存储物理四定律；Hive 目录表五大噩梦（带数量级账本）；Iceberg vs Delta Lake vs Hudi（三大主流开放表格式）三国杀；`iceberg-rust` 模块化架构与非 JVM（Java 虚拟机）生态定位 |
| 第 01 章 | [01-metadata-tree-and-acid-snapshots.md](01-metadata-tree-and-acid-snapshots.md) | 三层元数据树、不可变快照与乐观并发写入 | JSON（文本元数据）/Avro/Parquet 分工；`TableMetadata`/`Snapshot`（表在某一时刻的不可变状态）/`ManifestFile`/`ManifestEntry`/`DataFile` 拆解；四层可组合 Writer；OCC（乐观并发控制）+ CAS 冲突重试与 `TransactionAction::State`；时间旅行（Time Travel，回溯历史版本）与分支/WAP（Write-Audit-Publish，先写审计再发布） |
| 第 02 章 | [02-hidden-partitioning-and-schema-evolution.md](02-hidden-partitioning-and-schema-evolution.md) | 隐藏分区、原地分区演进与 Field ID | 全部标准 `Transform`（分区转换函数）与 Inclusive/Strict（宽松/严格）谓词投影数学；多 `spec_id`（分区规范版本编号）共存原地演进；对象存储哈希前缀防热点；全局唯一 Field ID、`Schema`（表结构定义）双向索引与 `NameMapping`（列名到 Field ID 的兼容映射）存量迁移 |
| 第 03 章 | [03-scan-planning-and-pruning.md](03-scan-planning-and-pruning.md) | 扫描规划与四级漏斗剪枝 | Zone Map（数据块列值最小/最大范围摘要）与 Bloom Filter（布隆过滤器）；ManifestList -> ManifestFile -> Parquet -> Arrow（列式内存格式）四级漏斗剪枝；`InclusiveMetricsEvaluator` 精确规则；`TableScan` 异步流式背压、IO/CPU 隔离与 Moka（Rust 高性能内存缓存） |
| 第 04 章 | [04-cow-vs-mor-and-delete-files.md](04-cow-vs-mor-and-delete-files.md) | 写时复制 CoW 与读时合并 MoR | CoW vs MoR 写放大（WA）/读放大（RA）定量账本；Position Delete、Equality Delete 与 V3 Deletion Vector；`Sequence Number` 代数规则；`DeleteFileIndex` 五维索引与 `DeleteFilter` 单飞加载（Single-Flight，并发复用同一次加载） |
| 第 05 章 | [05-rest-catalog-opendal-and-tradeoffs.md](05-rest-catalog-opendal-and-tradeoffs.md) | REST Catalog、OpenDAL 与 DataFusion 联动 | 六种 Catalog 对比；REST Catalog 与 Credential Vending；`FileIO`（统一文件读写层，`OnceLock` 单次延迟初始化 + `typetag` trait 序列化）与 OpenDAL `PrefixedStorage`；DataFusion 对接契约与 5 条 Rust 系统设计范式 |
| 第 06 章 | [06-production-tuning-pitfalls-and-faq.md](06-production-tuning-pitfalls-and-faq.md) | 生产调优、表维护实战、排错指南与十大 FAQ | 四大表维护支柱（Compaction 小文件合并 / Manifest Rewrite / ExpireSnapshots 过期快照清理 / Orphan Cleanup 孤儿文件清理安全窗口）；全量参数调优矩阵；五大故障排错处方；十大高频架构/面试深水题 |
| 附录 | [glossary.md](glossary.md) | 核心术语表（Glossary） | 28 个高频湖仓与 Rust 系统工程术语，分类汇总中英文对照、通俗释义、工程例子与章节索引 |

---

## 按角色推荐阅读路径

- **后端 / 分布式系统工程师（从零入坑湖仓）**：按顺序通读 `00 -> 01 -> 02 -> 03 -> 04 -> 05 -> 06`，遇到陌生缩写随时翻阅 [glossary.md](glossary.md)。
- **数据平台工程师 / DBA（数据库管理员，关注生产落地与排障）**：重点精读 `01`（快照与提交）、`04`（CoW/MoR 权衡）与 `06`（四大维护任务、参数矩阵与五大故障处方）。
- **架构师 / 技术面试备战**：速览 `00`（湖仓三国杀）、`02`（隐藏分区与 Field ID）、`04`（Sequence Number 与 DV）、`05`（REST Catalog 终局）及 `06` 末尾的十大硬核 FAQ。

---

## 全链路架构全景图

贯穿全书的核心主线，就是 Apache Iceberg 与 `iceberg-rust` 如何在不可变对象存储之上，用极轻量的树状元数据与分层解耦组件，把散落的 Parquet 文件变成支持多引擎并发 ACID 读写的现代湖仓底座：

```text
  Spark / Flink / DataFusion / Trino / RisingWave / PyIceberg
                     │
                     ▼  [05] REST Catalog (CAS + Credential Vending)
             vN.metadata.json (表元数据 + 当前快照指针)
                     │
                     ▼  [01] Snapshot (不可变快照 / 时间旅行 / 分支)
             ManifestList (Avro：分区上下界摘要)
                     │
                     ▼  [02/03] ManifestFile (Avro：单文件列统计)
        ┌────────────┴────────────┐
        ▼                         ▼
  Data Files (Parquet)      Delete Files (Pos / Eq / V3 DV)
  [03 四级漏斗剪枝读取]      [04 CoW vs MoR 单飞合并]
        └────────────┬────────────┘
                     ▼  [05] FileIO + Apache OpenDAL
             AWS S3 / GCS / OSS / ADLS / HDFS
```

> **图注（首次出现术语速览）**：
> - **Spark / Flink / Trino / RisingWave / PyIceberg**：主流湖仓计算引擎与客户端，分别覆盖离线批处理（Spark）、流计算（Flink、Rust 流数据库 RisingWave）、交互式 SQL（Trino）和 Python 生态（PyIceberg）。
> - **Pos / Eq / V3 DV**：分别是 Position Delete、Equality Delete 与 V3 Deletion Vector 的缩写，统称删除文件（Delete Files）。
> - **GCS / OSS / ADLS / HDFS**：分别是 Google Cloud Storage、阿里云对象存储、Azure Data Lake Storage（微软云数据湖存储）与 Hadoop 分布式文件系统。


---

<a id="part-1"></a>

## 00 为什么需要 Apache Iceberg 与 iceberg-rust：从对象存储物理限制到 Lakehouse 三国杀

## 一、前置背景知识（零门槛）

如果你平时主要写 Web 后端或分布式微服务，对存储系统的直觉大概率来自两类基础设施：一类是 MySQL、PostgreSQL 这样的关系型数据库（给你完整的 ACID 事务、二级索引和毫秒级点查）；另一类是 AWS S3、Google Cloud Storage（GCS）或阿里云 OSS 这样的对象存储（便宜到几乎可以无限存日志和图片）。

但在离线分析、实时数仓和 AI 数据工程领域，数据规模动辄几十 TB 甚至几十 PB。过去二十年，分析型数据架构经历了三次大的代际演进。用“管理档案”作类比，三代架构的取舍一目了然：

1. **数据仓库（Data Warehouse，如 Snowflake、BigQuery、Redshift）**
   像一座 **五星级精装托管档案馆**。你把结构化数据通过 SQL 交进去，它自动帮你做列式压缩、分区排序、ACID 事务、权限审计和极速查询。代价有两个：第一，**贵**（计算与存储通常强绑定或溢价高）；第二，**厂商锁定（Vendor Lock-in）**——数据锁死在私有存储格式里，外部的 Spark、Flink、PyTorch 或自研 Rust 服务想直接读底层文件，要么读不了，要么必须付昂贵的导出流量费。
2. **数据湖（Data Lake，如直接把 Parquet / JSON / CSV 扔进 S3 或 HDFS）**
   像一个 **极其便宜的毛坯大仓库**。对象存储（如 S3 Standard）每 TB 每月只要约 23 美元，开放列式格式 Parquet 谁都能读，Spark、DuckDB、Python Pandas、PyTorch 都能直接接管。但它致命的缺陷是没有“表”的逻辑抽象，没有事务隔离、没有锁、没有版本回滚，写着写着就变成了没人敢删、也没人敢信的 **数据沼泽（Data Swamp）**。
3. **湖仓一体（Lakehouse，以 Apache Iceberg 为代表）**
   核心思想极其克制：**数据依然以开放的 Parquet 文件廉价地存在 S3 里，但在“裸文件”与“计算引擎”之间，加一层严格规范、引擎无关的开放表格式（Open Table Format）元数据层**。这层轻量元数据把一堆散落的不可变文件，瞬间升级成一张支持 ACID 事务、时间旅行、Schema 演进和多级剪枝的现代数据库表。

```text
  [数据仓库]  私有引擎  +  私有存储格式
              => 有 ACID 与高性能，但贵且被单厂商锁定

  [数据湖]    多引擎    +  S3 裸 Parquet 文件
              => 便宜、开放，但无事务、极易脏读与失控

  [湖仓一体]  多引擎    +  开放表格式 (Iceberg)  +  S3 / Parquet
              => 廉价开放存储 + 数据库级 ACID + 跨引擎共享同一份数据
```

### 读懂 Iceberg 的第一课：对象存储的物理规则

要真正理解为什么 Iceberg 长成今天这样，必须先忘掉本地 POSIX（类 Unix 标准文件系统接口，如 Linux 的 ext4 / XFS）文件系统的直觉，记住云对象存储（S3 / GCS / OSS）的四条铁律：

1. **扁平的 Key-Value 空间，没有真正的“目录”**
   你在 S3 控制台看到的 `s3://bucket/orders/dt=2026-01-01/part-001.parquet`，底层并不是一棵目录树，而是一张巨大的分布式 **有序键索引（Sorted Key Index）**，完整的路径字符串就是 Key。所谓的“列出某个目录”（`ListObjectsV2`），本质是在分布式索引上按前缀扫描，每次最多返回 1,000 个 Key。
2. **对象完全不可变（Immutable）**
   你不能打开 S3 上一个 256 MiB 的 Parquet 文件，只修改第 100 KB 处的 4 个字节。任何修改都必须上传一个全新的对象，或者完整覆写整个 Key。
3. **没有原子的跨文件操作，也没有原子的目录 `rename`**
   本地 Linux 上 `mv /tmp/dir /data/dir` 只是改一下父目录的 inode（索引节点）指针，耗时微秒级且原子；但在 S3 上“重命名一个包含 1,000 个文件的目录”，实际是发起 1,000 次计费的 `CopyObject` 再批量调用 `DeleteObjects`（S3 删除本身免费且支持单次批量删 1,000 个 Key）——不仅产生 1,000 次 COPY 请求费，更致命的是**非原子**：中途崩溃就会留下一半旧数据、一半新数据的灾难现场。（注：即便 AWS S3 在 2024 年新增了单对象条件写 `If-None-Match`（对象不存在时才写入） / `If-Match`（仅当对象版本标识匹配时才覆盖），也只能保护单文件防覆盖，仍无法实现跨多文件原子目录替换或统一多表治理，因此 Iceberg 依然以 Catalog CAS 为核心协调层。）
4. **单次 HTTP 往返延迟高，但大块顺序吞吐极高**
   从 S3 读 1 KB 数据（首字节延迟 TTFB 往往要 15–50 ms）和读 4 MiB 数据耗时相差不大；同时，单个前缀还有请求速率上限（以 AWS S3 为例，单个分区前缀默认 3,500 PUT/COPY/POST/DELETE 次/秒、5,500 GET/HEAD 次/秒，超过就报 `503 SlowDown`）。

**整套 Apache Iceberg 的架构设计，本质上都是在围绕这四条对象存储物理定律做最优解。**

---

## 二、现有方案的痛点与竞品对比

### Hive 目录表的五大噩梦（带真实数量级账本）

在 Iceberg 诞生之前，大数据界默认使用 **Apache Hive 表格式**。Hive 的设计诞生于本地 HDFS 时代，逻辑简单粗暴：**一个文件夹是一张表，子文件夹是分区，文件位置即表的真相（Source of Truth）**。把这套设计直接搬到 S3 上，立刻暴露出五个致命噩梦：

1. **目录列表性能与费用灾难**
   假设一张大型日志表保存 3 年数据，按天和业务线两级分区，共有 10,000 个分区，每个分区 100 个 Parquet 文件，总计 1,000,000 个文件。
   - 哪怕按单一顶层前缀扁平枚举，S3 `ListObjectsV2` 单次最多返回 1,000 个对象，也至少需要 **1,000 次 API 调用**；而真实 Hive 引擎通常是先查 Hive Metastore（HMS）拿到 10,000 个分区目录，再 **逐分区发起 `LIST`**，实际调用次数高达 **10,000 次以上**！还没读 1 字节数据，光找文件就要耗掉数十秒甚至数分钟，顺带把 HMS 后端 MySQL 和 S3 配额双双打爆。
2. **缺乏跨文件 ACID 事务，读写并发必然踩踏**
   当 Spark 离线任务正在重写昨天分区（`INSERT OVERWRITE`）时，它必须先删旧文件、再把新文件拷贝进来。在这个长达数分钟的窗口里，任何并发查询要么读到“删了一半的残缺数据”，要么直接抛出 `FileNotFoundException`。如果写入任务在 80% 进度时发生内存溢出（OOM）崩溃，留下的半成品脏文件会直接污染生产报表。
3. **无法安全做行级更新与删除**
   想响应欧盟数据隐私法规（GDPR）删除某一个用户过去三年的全部记录？对一张按天分区的表，Hive 只能把这三年涉及的 1,095 个分区全部读出来、过滤掉这一个用户、再把几百 TB 数据全量重写覆盖一遍。
4. **Schema 演进如同走钢丝**
   Hive 与早期 Parquet 读取器默认按 **列名** 或 **列序号** 映射字段。如果你先删掉旧列 `score`（早期存整数 0–100），三个月后又新增一个也叫 `score` 的列（新业务存浮点数 0.0–1.0），历史 Parquet 文件里的旧列会在查询时瞬间“诈尸”，混进新列里导致静默数据损坏。
5. **统计信息滞后且中心库扛不住**
   想知道哪个文件包含 `order_id = 987654321`？Hive 只知道分区目录名，对非分区列的分布一无所知。想靠统计信息加速，必须人工定期跑昂贵的 `ANALYZE TABLE COMPUTE STATISTICS` 把汇总结果塞进中心 HMS 数据库，不仅经常滞后，而且根本无法细化到单文件级别的列 Min/Max。

### Lakehouse 三国杀：Apache Iceberg vs Delta Lake vs Apache Hudi

为了终结 Hive 的五大噩梦，业界在 2017–2019 年间相继推出了三大开放湖仓表格式：Netflix 开源的 **Apache Iceberg**、Databricks 开源的 **Delta Lake**，以及 Uber 开源的 **Apache Hudi**。

三者的共同点是“底层都用不可变列式文件（主要是 Parquet），都把文件清单从目录扫描收归到显式元数据里”；但它们的元数据拓扑和架构基因截然不同：

| 对比维度 | Hive 目录表 | Apache Iceberg | Delta Lake | Apache Hudi |
| :--- | :--- | :--- | :--- | :--- |
| **元数据拓扑结构** | 目录遍历 + HMS 分区表 | **三层不可变元数据树**（JSON + Avro） | **线性事务日志**（JSON + Parquet Checkpoint 全量检查点） | **时间线（Timeline）** + 元数据表/索引 |
| **原子提交机制** | 无（依赖伪 rename） | **Catalog 层原子 CAS 指针切换** | 早期靠存储层 `PUT-if-absent`（不存在才创建的原子写） / 锁，现增 Catalog Managed Commits | Timeline 状态机 + 锁提供者（ZK 分布式协调服务 / HMS / AWS DynamoDB） |
| **隐藏分区与分区演进** | 不支持（改分区需全表重写） | **原生核心特性**（多 `spec_id` 共存，零重写） | 传统显式分区，现主打 **Liquid Clustering（自适应动态聚类）** | 支持分区与索引，配置组合较复杂 |
| **Schema 演进安全机制** | 按列名/位置（易踩坑） | **原生强制全局唯一 Field ID** | 需开启 Column Mapping（列 ID 映射）才启用 ID 映射 | 基于 Avro Schema 演进规则 |
| **行级更新与删除** | 几乎不支持 | CoW + MoR（位置/等值删除 + V3 删除向量，详见第 04 章） | CoW + Deletion Vector（Roaring Bitmap 位图） | **原生偏重流式 Upsert（更新或插入）**（建表二选一 CoW/MoR + 日志块） |
| **跨引擎中立性与生态** | 绑定 HMS | **行业最大公约数**（Spark/Flink/Trino/Snowflake/BigQuery/AWS S3 Tables/DataFusion） | Databricks/Spark 生态最强，借 UniForm（多格式元数据兼容层）兼容 Iceberg | Flink/Spark 流式 CDC（数据库变更捕获）入湖常见 |

**为什么 Apache Iceberg 最终赢得了“跨引擎互操作事实标准”？**

核心在于三点架构远见：
1. **彻底的引擎中立性**：Iceberg 从第一天起就只定义“字节级精确、独立于任何执行引擎的开放表规范”，不偏袒 Spark 也不绑定某家云厂商。
2. **三层树状元数据天然适合超大规模扩展**：相比线性日志需要定期重写庞大的全量 Checkpoint，Iceberg 的三层树（`TableMetadata -> ManifestList -> ManifestFile`）让每次增量提交只需新增 1 个极小的 Manifest，**复用 99% 未改动的历史 Manifest 子树**，同时在读阶段直接提供两级分区与列统计剪枝。
3. **REST Catalog 协议统一了入口**：当 Snowflake、AWS S3 Tables、Google BigQuery、Databricks（通过 Unity Catalog / UniForm）、Apache Polaris 与 Lakekeeper 全部对齐到同一套标准 HTTP REST Catalog API 时，跨引擎共享同一份湖仓表真正从口号变成了现实。

---

## 三、核心设计原理与架构权衡

### 为什么生态需要 `iceberg-rust`，而不是只用成熟的 `iceberg-java`？

Apache Iceberg 最早由 Netflix 用 Java 实现，长期以来 `iceberg-java` 是唯一的官方参考实现。如果你只用 Spark 和 Flink，Java 版已经非常成熟。但过去五年，数据基础设施底层正在发生一场深刻的技术栈重构：**新一代高性能分析引擎、流计算引擎和本地分析工具不再基于 JVM，而是基于 Rust 和 C++**——典型代表包括 Apache DataFusion、RisingWave、GreptimeDB、DuckDB（以及 BE 后端为 C++ 的 StarRocks），外加 Python 数据科学栈（PyIceberg、Polars 数据框引擎、Ray 分布式计算框架）。

在 `iceberg-rust` 出现之前，这些非 JVM 引擎想读写 Iceberg 表，面临极其尴尬的二选一：

1. **通过 JNI（Java 本地接口）在进程里硬塞一个 JVM**：
   - 启动一次 JVM 动辄耗时数百毫秒到数秒，在 Serverless（无服务器弹性函数）、短命 CLI（命令行工具）或高密度微服务容器里完全不可接受；
   - 内存被切成“堆外原生内存 + JVM 堆内存”两份，数据在 Parquet/Arrow 与 JVM 对象之间来回序列化拷贝，吞吐腰斩，还要承受不可预测的垃圾回收停顿（GC Stop-The-World）。
2. **每个引擎自己从头照着规范手写一遍 Iceberg 解析器**：
   - Iceberg 规范包含复杂的 Field ID 嵌套映射、Inclusive/Strict 谓词投影、V1/V2/V3 兼容、Sequence Number 删除语义和 OCC 冲突重试。各家各自重写不仅人力浪费，极易出现细微的规范偏差（Subtle Bug），最终导致“引擎 A 写的表，引擎 B 读出错误结果”的生态分裂。

`iceberg-rust` 的定位非常清晰：**成为整个非 JVM 世界的 Apache 官方参考内核——零 GC、全异步、原生基于 Apache Arrow 内存布局，并能同时服务 Rust 引擎与 Python（通过 PyO3 跨语言绑定框架构建的 `pyiceberg-core` 为 PyIceberg 及上层 Polars 加速核心路径）**。

```text
  ┌──────────────────────────────────────────────────────────────┐
  │                 非 JVM 现代数据与 AI 生态                     │
  │  DataFusion │ RisingWave │ PyIceberg (借 pyiceberg-core)     │
  └──────────────────────────────┬───────────────────────────────┘
                                 │  Arrow RecordBatch 异步流
  ┌──────────────────────────────▼───────────────────────────────┐
  │                     Apache iceberg-rust                      │
  │  ┌─────────────┐  ┌──────────────────┐  ┌─────────────────┐  │
  │  │ iceberg 核心 │  │ iceberg-catalog-*│  │ integrations    │  │
  │  │ Spec / Expr │  │ REST / Glue /HMS │  │ cache-moka      │  │
  │  │ Scan /Write │  │ SQL / S3Tables   │  │ (Manifest 缓存) │  │
  │  │ Transaction │  │                  │  │                 │  │
  │  └─────────────┘  └──────────────────┘  └─────────────────┘  │
  └──────────────────────────────┬───────────────────────────────┘
                                 │  FileIO / Storage Trait
  ┌──────────────────────────────▼───────────────────────────────┐
  │           iceberg-storage-opendal (基于 Apache OpenDAL)       │
  └──────────┬──────────────┬──────────────┬──────────────┬──────┘
             ▼              ▼              ▼              ▼
          AWS S3       Google GCS     Aliyun OSS    ADLS / HDFS/FS
```

> **图注（首次出现术语速览）**：
> - **Arrow `RecordBatch`**：Apache Arrow 的内存数据批次结构，把若干行按列连续存放在内存中，便于向量化计算与零拷贝交接。
> - **Glue / S3Tables**：分别是 AWS 托管的元数据目录服务（AWS Glue）与原生托管 Iceberg 表服务（AWS S3 Tables）。
> - **Trait**：Rust 语言的接口抽象机制，类似 Java 的 Interface，用于解耦核心逻辑与具体存储实现；图末 **FS** 指本地文件系统（File System）。

### `iceberg-rust` 的模块化 Workspace 设计

在 `iceberg-rust`（以 `v0.10.1` 为基准）的代码组织中，开发者刻意没有把所有功能塞进一个巨型包，而是通过 Cargo Workspace（Rust 多包统一工作空间）拆分成职责极其正交的独立 Crate（Rust 编译单元与库包）：

| 模块路径 | Crate 名称 | 核心职责 | 设计意图 |
| :--- | :--- | :--- | :--- |
| `crates/iceberg` | `iceberg` | 表规范（V1/V2/V3）、表达式与裁剪求值器、扫描规划、Arrow 读写器、Writer 管线、事务 OCC、CoW 重写、元数据表检查 | 核心库零云厂商重依赖，仅内置 `LocalFsStorage`、`MemoryStorage` 与 `MemoryCatalog` |
| `crates/storage/opendal` | `iceberg-storage-opendal` | 基于 Apache OpenDAL 适配 S3、GCS、OSS、ADLS、HDFS、HuggingFace | 用 Cargo Feature（编译期可选特性开关，如 `opendal-s3`）按需编译，避免引入无用 SDK（软件开发工具包） |
| `crates/catalog/rest` | `iceberg-catalog-rest` | 标准 REST Catalog 客户端（OAuth2 授权协议、SigV4 请求签名、Vended Credentials 临时凭证、409 重试信号） | 跨引擎互操作的首选生产 Catalog |
| `crates/catalog/{glue,hms,sql,s3tables}` | `iceberg-catalog-*` | AWS Glue、Hive Metastore Thrift（跨语言 RPC 通信协议）、SQLx（Rust 异步 SQL 驱动，支持 SQLite/PostgreSQL）、AWS S3 Tables | 兼容存量生态与云原生托管服务 |
| `crates/integrations/cache-moka` | `iceberg-cache-moka` | 基于 Moka 的 Manifest / ManifestList 内存缓存（默认 32 MiB） | 可插拔加速常驻查询服务的扫描规划 |
| `bindings/python` | `pyiceberg_core_rust` (`pyiceberg-core`) | 基于 PyO3 向 Python 生态暴露原生 Rust 加速模块 | 为 PyIceberg 及上层 Polars 提供原生核心加速 |

注意一个非常值得学习的架构演进：**早期 `iceberg-datafusion` 曾放在主仓库内，但在 `v0.10.1` 中已解耦出主仓库独立演进**。原因很现实——DataFusion 发版频率极高且依赖树庞大，如果绑死在 `iceberg-rust` 主仓库里，每次 DataFusion 升级都会拖住核心库发版，也会强迫只需要读写 Iceberg 的流处理引擎（如 RisingWave）被无关依赖牵连。核心库只认标准 **Apache Arrow `RecordBatch`**，把引擎集成留给外围适配层，这是极其成熟的解耦边界。

### 核心架构权衡

1. **规范严格对齐 vs 发挥 Rust 语言优势**
   `iceberg-rust` 必须在字节级严格对齐 V1/V2（以及正在逐步落地的 V3）规范，确保 Spark 写的表能被 DataFusion 正确读出，`iceberg-rust` 提交的快照能被 Trino 和 Snowflake 立刻识别。但在进程内架构上，它彻底抛弃了 Java 的阻塞 IO 与深层继承，全面拥抱：
   - **类型系统消灭非法状态**：用 Rust 枚举和组合结构体在编译期杜绝半空字段；
   - **全异步流式管线（Async Stream + Backpressure 背压，下游消费慢时自动限速上游）**：边规划 Manifest、边读取 Parquet、边向下游吐 Arrow `RecordBatch`，不再需要先把百万任务全装进堆内存；
   - **IO 与 CPU 运行时隔离**：把网络下载放进 `runtime.io()`，把 Avro/Parquet 解码与谓词裁剪放进 `runtime.cpu()`，防止计算密集型任务饿死网络协程。
2. **显式拼装组件 vs 开箱即用全家桶**
   拆分成核心库 + 独立 Storage Crate + 独立 Catalog Crate 的代价，是业务代码初始化时需要显式注入 `StorageFactory`（如 `OpenDalStorageFactory::S3`）和 `CatalogBuilder`；换来的收益是极小的二进制体积、极快的增量编译速度，以及极其清晰的依赖边界（你甚至可以轻松插拔自定义存储或企业内部 KMS 密钥管理服务加密客户端）。

---

## 四、性能收益与适用边界

### 它能带来什么？

1. **显著的资源与延迟优化**
   - **告别冷启动与 GC 停顿**：原生 Rust 二进制启动时间在毫秒级，常驻内存占用显著低于同等 JVM 服务且无 GC 停顿，P99（99% 请求的尾延迟）延迟曲线更为平稳，特别适合 Serverless 查询节点、嵌入式分析工具和高密度容器部署。
   - **Arrow 内存零拷贝交接**：`parquet-rs`（Rust 官方 Parquet 读写库）将列块解码（以及必要的类型提升/删除过滤）为 Arrow `RecordBatch` 后，在移交给 DataFusion 执行 Join（表连接）/Aggregation（聚合计算）或通过 Arrow C Data Interface（跨语言零拷贝内存标准接口）交给 Python 时，**只需传递缓冲区指针而无需行式反序列化拷贝**。
2. **一套数据，多引擎平等共享**
   Flink 实时流式写入订单变更、Spark 离线跑 T+1（次日离线批处理）特征加工、DataFusion/Rust 微服务做亚秒级交互式查询、Snowflake/BigQuery 出管理层 BI（商业智能）报表——全部指向 S3 上同一份 Iceberg 表，彻底省掉传统数仓里每天来回倒腾数据的 ETL（抽取-转换-加载）管道与多份存储账单。
3. **跨云自由与极低存储成本**
   依托 Apache OpenDAL，同一套业务代码只需改几行配置就能在 AWS S3、GCS、OSS 和本地文件系统之间无缝切换，真正做到数据主权掌握在自己手里。

### 坦诚看待它的适用边界

任何架构都有物理边界，选型前必须把以下三条红线划清楚：

1. **Iceberg 不是低延迟 OLTP（联机事务处理）数据库**
   Iceberg 为分析型扫描（OLAP，联机分析处理）和批量/微批写入设计。每一次提交都要在对象存储写不可变的元数据文件（Manifest、ManifestList、`metadata.json`），并向 Catalog 发起一次网络 CAS 请求，单次提交延迟通常在几十到几百毫秒；为了避免元数据碎片与 CAS 冲突，生产流式表通常建议将提交间隔控制在 **30–60 秒**（单表不建议长期超过每秒 1 次高频提交）。如果你的业务需要每秒几千次单行点改点查（如电商扣库存、账户余额转账），请坚定使用 PostgreSQL、MySQL 或 TiDB。
2. **开放格式意味着“表维护”不再是免费黑盒**
   在封闭数仓里，厂商在后台悄悄帮你合并小文件、清理过期快照、做数据聚类排序；而在自建开放 Iceberg 湖仓里，**这些运维动作不会自动发生**。你必须规划定期的 Compaction、Snapshot Expiration 和 Orphan File Cleanup（第 06 章会给出完整的生产运维手册与参数矩阵）。
3. **`iceberg-rust` 与 `iceberg-java` 的成熟度差异**
   在核心表规范（V1/V2 及大量 V3 特性）、多 Catalog 支持、两级流式裁剪、MoR 删除读取、分层 Writer 和 OCC 事务提交上，`iceberg-rust` 已经非常扎实；但相比沉淀近十年的 `iceberg-java`，它在高级表维护算子（如全自动 Z-Order 多维聚类排序 Compaction、孤儿文件清理、复杂 Merge-Into 条件合并写入规划器）方面仍在快速补齐，目前生产中常见的组合是“核心读写与低延迟查询用 `iceberg-rust`，重型离线维护任务结合 Spark/托管 Catalog（如 AWS S3 Tables / Polaris）协同完成”。

---

## 五、全书导读：接下来你将彻底掌握什么？

读完这一章，你已经建立起“为什么对象存储逼出了湖仓一体，以及为什么非 JVM 生态需要 `iceberg-rust`”的顶层视角。接下来的每一章，我们都将直接掀开引擎盖，不靠“请自行阅读源码”敷衍，而是把核心数据结构、算法流程和真实工程参数全部讲透：

- **第 01 章**：深入三层元数据树（`TableMetadata` -> `ManifestList` -> `ManifestFile` -> `DataFile`），拆解 OCC 乐观并发提交、CAS 重试与四层可组合 Writer 管线；
- **第 02 章**：彻底搞懂隐藏分区的谓词投影数学、分区原地演进，以及全局唯一 Field ID 如何终结“僵尸数据复活”；
- **第 03 章**：追踪 `TableScan::plan_files()` 与 `ArrowReader` 的四级漏斗剪枝、IO/CPU 运行时隔离与 Moka 元数据缓存；
- **第 04 章**：算清 CoW 与 MoR 的写放大/读放大账本，拆解 Position Delete、Equality Delete、V3 Deletion Vector 与 `DeleteFilter` 单飞加载；
- **第 05 章**：打通 REST Catalog（Credential Vending）、OpenDAL 存储抽象与 DataFusion 集成契约；
- **第 06 章**：生产级表维护、配置调优矩阵、故障排错手册与十大架构面试高频难题。


---

<a id="part-2"></a>

## 01 三层元数据树、不可变快照与乐观并发写入：如何在 S3 上凭空变出 ACID 事务

## 一、前置背景知识（零门槛）

如果你习惯了 MySQL 或 PostgreSQL，会觉得 **ACID 事务** 和 **快照隔离** 是理所当然的：应用开一个 `BEGIN`，写 100 行数据，执行 `COMMIT`，之后其他连接要么看到全部 100 行，要么 1 行都看不到；正在跑的慢报表查询也不会被新写入干扰。

但在云对象存储（S3 / GCS / OSS）上，传统数据库赖以生存的三大底座——**原地覆写的数据页、预写日志（WAL）、单机或共识协议锁管理器**——全都不存在。对象存储只有极简的语义：

- **单对象不可变**：只能完整上传一个新对象，不能打开一个 512 MiB 文件原地改写中间几字节；
- **无跨对象原子性**：S3 保证单次 `PutObject` 要么完整成功、要么失败，但绝不保证“同时上传 20 个 Parquet 文件一起生效”。

那么，Apache Iceberg 究竟靠什么魔术，在如此简陋的底座上实现了数据库级的 **ACID 事务**、**多版本并发控制（MVCC）**、**快照隔离（Snapshot Isolation）** 和 **毫秒级时间旅行（Time Travel）**？

答案脱胎于 **Git** 与 **持久化数据结构（Persistent Data Structures）** 的经典思想：

> **所有文件和元数据节点一经写盘永不修改（Immutable）；每次写事务只在后台静默写出新增的数据文件和少量新元数据节点，并复用未变更的历史子树；最后，仅仅通过一次原子的单指针切换（Compare-And-Swap，简称 CAS），让整张表瞬间从旧版本跳变到新版本。**

把 Iceberg 想象成对象存储上的 Git：
- 你往仓库里提交代码时，Git 绝不会覆盖历史 commit 的 blob（文件内容对象）和 tree（目录树对象），而是写出新的 blob/tree，最后原子移动 `refs/heads/main` 指针；
- 正在 `git checkout` 旧提交的人完全不受影响，因为旧提交指向的所有对象纹丝不动；
- 如果两个同事同时 `git push`，后推的人会被服务器拒绝（Non-Fast-Forward，非快进冲突，表示远端已有新提交），拉取最新提交重新变基（Rebase）后再推一次即可。

这就是 Iceberg **乐观并发控制（OCC）+ 不可变元数据树** 的灵魂。

### 为什么三种文件格式缺一不可：JSON vs Avro vs Parquet

很多初学者第一次翻开 Iceberg 表的 S3 目录，会疑惑：“为什么一张表同时用了 JSON、Avro 和 Parquet 三种格式，不能全用 JSON 或全用 Parquet 吗？”

因为三种格式针对的是截然不同的数据规模和读写模式：

| 层级 | 格式 | 典型大小 | 读写模式 | 为什么选它？ |
| :--- | :--- | :--- | :--- | :--- |
| **TableMetadata** | **JSON**（可选 Gzip 压缩） | 几 KB – 数 MB | 每次加载表读 1 个文件，人类/跨语言调试频繁 | 极易被任意语言与 HTTP REST Catalog 服务端解析，结构清晰、可读性好 |
| **ManifestList / ManifestFile** | **Avro**（二进制行式） | 几十 KB – 几 MB | 顺序流式全量读取每条文件记录 | 比 JSON 紧凑 5–10 倍、解析速度快一个数量级；相比列式 Parquet，它极适合按行流式读取“路径 + 分区 + 统计”记录，且自带 Schema 支持演进 |
| **DataFile / DeleteFile** | **Parquet**（二进制列式） | 128 MiB – 512 MiB | 只读查询涉及的少数列（列裁剪）+ 压缩存储 | 列式编码（字典/RLE 游程编码/Zstd 现代压缩算法）带来 5–15 倍压缩比，支持 Row Group（行组）/ Page Index（页级索引）/ Bloom Filter 内部裁剪 |

---

## 二、现有方案的痛点与竞品对比

为了在对象存储上精确追踪一张百万文件大表的状态，业界主要有三条技术路线：

1. **Hive 目录扫描模式**：不维护文件清单，每次查询现场调用 S3 `LIST` 扫目录。结果是无事务、慢如蜗牛、并发读写必然互相踩踏。
2. **Delta Lake 线性事务日志模式**：维护 `_delta_log/00000000000000000000.json`、`00000000000000000001.json`（20 位补零编号）递增日志，记录每次提交“增删了哪些文件”，每 10 次提交合并写出一份全量 Parquet Checkpoint。
   - **优点**：实现简洁，小表与中小规模写入上手极快；
   - **瓶颈**：当表拥有 100 万个数据文件且高频提交时，每次生成 Checkpoint 都需要重写覆盖大量活跃文件状态，元数据写放大随文件总数线性增长。
3. **Apache Iceberg 三层不可变元数据树（外加底层数据文件）**：把表状态拆成 **三层元数据（TableMetadata -> ManifestList -> ManifestFile）+ 数据层（DataFile / DeleteFile）**。
   - **核心优势**：假设表里有 100 万个数据文件，均匀分布在 200 个 Manifest File 里（每个约 5,000 条记录）。当你新追加 10 个 Parquet 文件时，**完全不需要碰那 200 个历史 Manifest**，只需写出 1 个仅含 10 条记录的新 Manifest（几 KB）、1 个包含 201 条指针的新 ManifestList（约 50 KB）和新的 `metadata.json`——元数据写放大**与底层数据文件总数彻底解耦**（仅与活跃 Manifest 数量及未过期快照数量线性相关）！

```text
  [Catalog 指针] "orders" ─► v2.metadata.json (最新表元数据)
                                    │
             ┌──────────────────────┴──────────────────────┐
             ▼                                             ▼
    Snapshot S1 (seq=1)                           Snapshot S2 (seq=2)
             │                                             │
             ▼                                             ▼
    ManifestList L1                               ManifestList L2
    ├─ M1 (2026-01)                               ├─ M1 (直接复用!)
    └─ M2 (2026-02)                               ├─ M2 (直接复用!)
                                                  └─ M3 (本次新增)
                                                        │
                                                        ▼
                                                  ManifestFile M3
                                                  ├─ part-01.parquet
                                                  └─ part-02.parquet
```

---

## 三、核心数据结构深潜（直接看透内部实现）

不需要翻开几万行 Rust 源码，下面把 `iceberg-rust`（`v0.10.1`）中支撑三层元数据树的四个核心结构体彻底拆解清楚。每一个字段的存在，背后都有一条硬核的工程理由。

### 3.1 顶层总档案：`TableMetadata`

每张表在某一版本的全局定义，全部保存在 `vN.metadata.json` 中，对应 `iceberg-rust` 的 `TableMetadata` 结构体：

| 核心字段 | 类型 / 语义 | 工程作用 |
| :--- | :--- | :--- |
| `format_version` | `V1` / `V2` / `V3` | 决定启用的协议能力：V1 为基础分析表，V2 引入 `sequence_number` 与 MoR Delete Files，V3 引入 Deletion Vector、Row Lineage（行级血缘，为每行赋予全局唯一稳定 ID）与默认值 |
| `table_uuid` | `Uuid`（全局唯一标识） | 表的全局唯一身份。防止“表被删后重建同名表”导致旧客户端误写 |
| `location` | `String` | 表根存储 URI（统一资源定位路径，如 `s3://bucket/warehouse/db/orders`） |
| `last_sequence_number` | `i64` | 表级序列号高水位（V2+ 每次提交递增；V1 恒为 0）。具体某条 Delete 能否作用于某数据文件，由各自 `ManifestEntry` 上的数据序列号判定 |
| `last_updated_ms` | `i64` | 元数据最后更新的毫秒时间戳 |
| `last_column_id` / `last_partition_id` | `i32` / `i32` | 已分配的最大列 ID 与分区字段 ID，新增时严格递增、永不复用 |
| `schemas` / `current_schema_id` | `HashMap<i32, SchemaRef>` / `i32` | **保留所有历史版本 Schema**！旧快照和历史文件仍需按各自 `schema_id` 解码 |
| `partition_specs` / `default_spec` | `HashMap<i32, PartitionSpecRef>` / `PartitionSpecRef` | **保留所有历史分区规范**！支持分区策略原地演进而不重写旧数据 |
| `sort_orders` / `default_sort_order_id` | `HashMap<i64, SortOrderRef>` / `i64` | 历史与默认的表级排序规范（写入端排序提示） |
| `current_snapshot_id` / `snapshots` | `Option<i64>` / `HashMap<i64, SnapshotRef>` | 当前 `main` 分支快照指针，以及所有尚未过期的历史快照集合 |
| `snapshot_log` / `metadata_log` | `Vec<SnapshotLog>` / `Vec<MetadataLog>` | 记录每次快照切换的时间戳，用于 `AS OF TIMESTAMP` 时间旅行和旧元数据垃圾回收 |
| `refs` | `HashMap<String, SnapshotReference>` | Git 风格的分支（Branch）与标签（Tag）引用表，默认包含 `"main"` |
| `properties` | `HashMap<String, String>` | 表级配置（如 `commit.retry.*`、`write.parquet.*`、`history.expire.*`） |
| `statistics` / `partition_statistics` / `encryption_keys` / `next_row_id` | 统计 / 加密 / V3 行血缘 | 指向 Puffin（Iceberg 专用的二进制统计与索引容器文件）表统计与分区统计文件、表加密密钥，以及 V3 行级血缘（Row Lineage）自增 ID |

### 3.2 快照节点：`Snapshot`

每次成功提交数据变更，都会在 `TableMetadata.snapshots` 里追加一个不可变的 `Snapshot`：

- `snapshot_id: i64`：表内唯一的快照编号；
- `parent_snapshot_id: Option<i64>`：指向上一个快照，串联成完整的快照血缘链（首个快照为 `None`）；
- `sequence_number: i64`：本次提交拿到的单调递增序列号（V1 表固定为 `0`）；
- `timestamp_ms: i64`：快照生成的毫秒时间戳；
- `manifest_list: String`：指向该快照专属 `ManifestList` Avro 文件的完整路径；
- `summary: Summary`：包含操作类型（`Append` / `Replace` / `Overwrite` / `Delete`）及本次增删文件数、行数、字节数等摘要；
- `schema_id: Option<SchemaId>`：写入该快照时生效的 Schema ID；
- `row_range: Option<SnapshotRowRange>`：V3 行级血缘范围。值得一提的是，`iceberg-rust` 刻意把规范里的 `first_row_id` 和 `added_rows` 打包进一个 `Option<SnapshotRowRange>`，在编译期彻底杜绝了“一个有值、另一个为空”的非法状态。

### 3.3 目录索引条目：`ManifestFile`（存储在 ManifestList 中）

顺着 `Snapshot.manifest_list` 读入 Avro 文件，里面是一组 `ManifestFile` 记录，每条记录代表一个底层 Manifest 文件的“浓缩名片”：

- `manifest_path` / `manifest_length`：Manifest Avro 文件的路径与字节大小；
- `partition_spec_id`：该 Manifest 记录的文件所使用的分区规范编号；
- `content: ManifestContentType`：明确区分该 Manifest 追踪的是 **数据文件（`Data = 0`）** 还是 **删除文件（`Deletes = 1`）**；
- `sequence_number` / `min_sequence_number` / `added_snapshot_id`：该 Manifest 在写出 ManifestList 时分配的提交序列号、其中所有存活文件的最小数据序列号，以及添加它的快照 ID；
- `added_files_count` / `existing_files_count` / `deleted_files_count`（及对应的行数统计）：当表不存在活跃 Delete 文件时，无需打开 Manifest 即可秒级回答 `COUNT(*)` 类元数据汇总；
- `partitions: Option<Vec<FieldSummary>>`：**第一级裁剪的核武器**！记录该 Manifest 中所有文件的分区字段下界（`lower_bound`）、上界（`upper_bound`）、是否含 `null` 与 `NaN`（浮点数“非数字”特殊值）。扫描时如果分区范围不相交，连这个 Manifest 文件本身都不用下载；
- `key_metadata` / `first_row_id`：分别用于加密 Manifest 密钥元数据与 V3 行级血缘。

### 3.4 文件清单条目：`ManifestEntry` 与 `DataFile`（存储在 ManifestFile 中）

打开通过第一级裁剪的 Manifest Avro 文件，里面是一条条 `ManifestEntry`：

- `status: ManifestStatus`：标记文件在本次 Manifest 中的生命周期状态——`Added(1)`（本快照新加）、`Existing(0)`（继承自旧快照的存活文件）、`Deleted(2)`（本快照逻辑删除，供增量读取和快照过期清理追踪）；
- `snapshot_id: Option<i64>`、`sequence_number: Option<i64>`（数据序列号）与 `file_sequence_number: Option<i64>`（文件序列号）：
  - **数据序列号 vs 文件序列号**：前者代表文件内数据的逻辑生效时间（Compaction 重写时必须继承旧基文件的起始数据序列号，防止并发 Equality Delete 失效，详见第 04 章），后者代表物理文件被加入表的时刻；
  - **继承机制（`inherit_data`）**：当写入器在提交前写出新 Manifest 时，还不知道最终 CAS 成功时的 `snapshot_id` 和 `sequence_number`。规范允许状态为 **`Added`** 的条目将这两个字段留空（`None`），读取时直接从父级 `ManifestFile`（在写出 ManifestList 时赋值）继承——这使得 OCC 冲突重试时，已写好的 Manifest 文件无需重写即可直接复用！
- `data_file: DataFile`：真正的文件档案，包含：
  - `content`（`Data` / `PositionDeletes` / `EqualityDeletes`）、`file_path`、`file_format`、`partition`（精确分区元组）；
  - `record_count`、`file_size_in_bytes`（读取 Parquet Footer 时直接拿它算偏移，省去一次 S3 `HEAD` 请求）；
  - `column_sizes`、`value_counts`、`null_value_counts`、`nan_value_counts`、`lower_bounds`、`upper_bounds`：**全部以 `column_id`（即 Field ID）为 Key 的列级统计映射**，这是第二级文件裁剪的直接依据；
  - `split_offsets`（Parquet Row Group 偏移）、`equality_ids`（等值删除主键列 ID）、`sort_order_id`，以及 V3 删除向量专用的 `referenced_data_file`、`content_offset`、`content_size_in_bytes` 与 `first_row_id`。

---

## 四、写入管线与 OCC 乐观并发提交全链路追踪

理解了数据结构后，我们把一次完整的“数据写入 -> 原子提交 -> 冲突重试”全过程串起来。在 `iceberg-rust` 中，写路径清晰解耦为两个阶段：**无状态的四层文件写出管线**，和 **带重试状态的事务提交引擎**。

### 4.1 四层可组合的 Writer 架构

业务写入场景千差万别：有的表不分区，有的批处理输入已按分区排好序，有的流式输入完全乱序，有的还要写 Delete 文件。`iceberg-rust` 没有写一个臃肿的巨型 `TableWriter`，而是用泛型 Trait 搭出了四层正交积木：

```text
  [第 4 层：分区路由层 PartitioningWriter]
   ├── UnpartitionedWriter (未分区表，直接透传)
   ├── ClusteredWriter     (输入按分区排序：仅 1 个活跃 Writer)
   └── FanoutWriter        (乱序流：HashMap<Struct, Writer>)
            │
            ▼
  [第 3 层：逻辑文件层 IcebergWriter]
   ├── DataFileWriter           (标记 DataContentType::Data)
   ├── PositionDeleteFileWriter (写出位置删除文件)
   └── EqualityDeleteFileWriter (写出等值删除文件)
            │
            ▼
  [第 2 层：滚动切分层 RollingFileWriter]
   └── 超 write.target-file-size-bytes (默认 512 MiB) 自动滚动切分
            │
            ▼
  [第 1 层：物理格式层 FileWriter]
   └── ParquetWriter (封装 AsyncArrowWriter；应用 write.parquet.*；
                      关闭时从 Footer 提取 Min/Max/Null/NaN 统计)
```

两个工程选型细节值得牢记：
- **`ClusteredWriter` vs `FanoutWriter`**：在批处理（例如 DataFusion 写入前加按分区键排序）中，使用 `ClusteredWriter` 可让任意时刻内存里只保留 1 个 Parquet 写入缓冲区（`parquet_writer` 会读取 `write.parquet.row-group-size-bytes`，默认 128 MiB），显著降低 OOM 风险；而在乱序流写入时无法等待全局排序，则使用 `FanoutWriter`（注：表属性 `write.datafusion.fanout.enabled` 默认 `true`，供 DataFusion 写入路径读取切换，核心库 Writer 需调用方显式构造），代价是内存占用与同时活跃的分区数成正比。
- **统计信息在写盘瞬间零额外 IO 采集**：`ParquetWriter` 在 `close()` 时直接从刚生成的 `ParquetMetaData` 提取每列的 `lower_bounds` / `upper_bounds` / `null_value_counts` / `column_sizes`，配合 `NanValueCountVisitor` 统计浮点 `NaN`，直接装进 `DataFile`。**整个数据写出阶段完全不碰 Catalog，哪怕进程突然崩溃，表元数据毫发无损。**

### 4.2 `Transaction`、`TableCommit` 与 OCC 原子提交协议

拿到写入器返回的 `Vec<DataFile>` 后，进入事务提交阶段。`Transaction` 允许在**单次原子提交中串联多个 Action**（`iceberg-rust` v0.10.1 已原生支持 `fast_append()`、`update_schema()`、`update_table_properties()`、`update_location()`、`update_statistics()`、`replace_sort_order()`、`upgrade_table_version()` 与 `expire_snapshots()`）。

不同 Catalog 在接口层都接收统一的 `TableCommit`，但底层**谁写 `metadata.json`、原子性从哪来**截然不同：
- **REST Catalog**：客户端只通过 HTTP `POST` 发送 `requirements + updates`，**由服务端校验断言、写出新 `metadata.json` 并原子切换指针**；
- **Glue / SQL / S3Tables / Memory**：**由客户端先将新 `metadata.json` 写到对象存储**，再向后端发起条件指针更新（Glue `VersionId`、SQL `UPDATE ... WHERE metadata_location = old`、S3 Tables `version_token`）；注：`iceberg-rust` v0.10.1 中 `HmsCatalog::update_table` 尚未实现（返回 `FeatureUnsupported`）。

`TableCommit` 由两大声明式列表组成：

- **`requirements: Vec<TableRequirement>`（CAS 的 “Compare”）**：前置断言列表，任一不满足则拒绝提交。最核心的包括：
  - `UuidMatch`：校验表 UUID，防止删表重建同名表；
  - `RefSnapshotIdMatch { r#ref: "main", snapshot_id: S1 }`：断言 `main` 分支仍停留在 `S1`（检测并发写入冲突的哨兵）；
  - `CurrentSchemaIdMatch` / `LastAssignedFieldIdMatch` / `DefaultSpecIdMatch`：防止 Schema 或分区并发演进竞态。
- **`updates: Vec<TableUpdate>`（CAS 的 “Swap”）**：按序应用的声明式变更列表，例如 `AddSnapshot(S2)` + `SetSnapshotRef("main" -> S2)`。

### 4.3 一步步追踪并发冲突与指数退避重试

假设 Writer A 和 Writer B 同时读取了快照 `S1`（`v1.metadata.json`），各自向 S3 写完了一批新的 Parquet 文件：

```text
  Writer A (S1)       Catalog (当前=S1)       Writer B (S1)
    │                        │                      │
    ├─ 1. 写 Parquet+M_A+L_A │                      ├─ 1. 写 Parquet+M_B
    │     (对外不可见)        │                      │     +L_B (不可见)
    ├─ 2. POST TableCommit   │                      │
    │     req: main==S1 ────►│                      │
    │     upd: AddSnap(S2)   ├─ main==S1? 通过!      │
    │                        ├─ 原子切 main -> S2   │
    │  ◄── 3. 200 OK (S2) ───┤                      │
    │                        │ ◄── 2. POST Commit ──┤
    │                        │     req: main==S1    │
    │                        ├─ 失败!(当前已是 S2)   │
    │                        ├── 3. 409 Conflict ──►│ (retryable)
    │                        │                      ├─ 4. 指数退避
    │                        │                      ├─ 5. load=S2
    │                        │                      ├─ 6. 复用 M_B
    │                        │                      │     重写 L_B'
    │                        │ ◄── 7. 重新 POST ────┤
    │                        │     req: main==S2    │
    │                        ├─ 通过! 切 main -> S3 │
    │                        ├── 8. 200 OK (S3) ───►│
```

仔细看第 6 步，这正是 `iceberg-rust` 里 `TransactionAction::State` 设计的精妙之处：
- **不需要重算也不需要重新上传 Parquet 数据文件**；
- **甚至连新写的 Manifest File `M_B` 都不需要重写**！因为 `FastAppendAction` 的重试状态 `State` 缓存了已写出的 `M_B`（且里面条目的 `snapshot_id` 与 `sequence_number` 留空以等待继承），重试时只需要读取 `S2` 的 ManifestList，把 `M_B` 追加进去生成一个几十 KB 的新 ManifestList `L_B'`，把断言更新为 `main == S2`，再次发起 CAS 即可毫秒级成功！

`iceberg-rust` 使用 `backon`（Rust 异步重试与退避库）实现带随机抖动（Jitter）的指数退避重试，参数直接由表属性控制：

| 表属性名 | 默认值 | 含义与作用 |
| :--- | :--- | :--- |
| `commit.retry.num-retries` | `4` | 遇到可重试冲突（如 REST `409 Conflict`）时的最大重试次数（含首次提交共最多 **5 次尝试**，退避序列约 `100 -> 200 -> 400 -> 800 ms` 叠加随机抖动） |
| `commit.retry.min-wait-ms` | `100`（100 ms） | 首次重试的最小等待间隔 |
| `commit.retry.max-wait-ms` | `60000`（1 分钟） | 退避间隔上限，防止单次睡眠过久 |
| `commit.retry.total-timeout-ms` | `1800000`（30 分钟） | 整个提交重试循环的总超时阈值 |

> **关键细节 1：多 Action 事务的 `merge_requirements` 去重**
> 如果一个事务串联了两次 `fast_append()`，两次动作都会生成对 `main` 分支的 `RefSnapshotIdMatch` 断言。Catalog 校验的是提交前表的**初始基线状态**，因此 `Transaction::merge_requirements` 对同一目标（如同一个 `main` 分支）只保留**第一条**基线断言（`main == S1`），避免第二个动作基于事务本地中间态生成的断言导致必败冲突。
>
> **关键细节 2：超越简单追加的冲突校验与“未知提交状态”**
> - **Append vs Overwrite/Delete 冲突校验**：纯 `FastAppend` 彼此无写写冲突，遇 `409` 可安全基于最新快照重试；但 `Overwrite` / `Delete` / `Merge` 必须按表的隔离级别（默认 `serializable` 可串行化隔离，或 `snapshot` 快照隔离）重校验期间并发快照是否改动了重叠数据，以防写偏斜（Write Skew）。
> - **提交超时 / 5xx（HTTP 服务端错误，如 `CommitStateUnknown`）**：若提交请求因网络超时或服务端 `500/502/504` 返回未知状态，客户端 **严禁删除刚写的 Parquet 文件，也不可盲目重试**（服务端可能已提交成功），而应重新 `load_table` 确认目标快照是否已落盘；真正失败废弃的中间 `L_B` 等文件由后台孤儿文件清理任务回收。

---

## 五、不可变快照的三大杀手级副产品

因为每一代快照及其指向的所有文件都不可变，Iceberg 几乎“免费”获得了三项传统数据湖梦寐以求的企业级能力：

### 5.1 毫秒级时间旅行（Time Travel）与 PB 级瞬时回滚

- **时间旅行**：通过 `table.scan().snapshot_id(S1)` 或按时间戳定位历史快照（遍历 `snapshot_log` 找到小于等于目标时间的最新快照），你可以随时重现“昨天凌晨 02:00 财务结账那一刻的精确表视图”，用于模型训练可复现性审计或线上 Bug 排查。
- **瞬时回滚（Rollback）**：如果某个上线脚本写坏了 10 TB 数据，传统数仓只能从备份恢复数小时；在 Iceberg 里，只需把 `main` 分支的 `SnapshotReference` 指针原子拨回上一个健康快照 `S_prev`，**无需拷贝或删除 1 字节数据，毫秒级完成 PB 级大表回滚**！

### 5.2 Git 风格的分支（Branch）、标签（Tag）与 WAP 质量门禁

借助 `TableMetadata.refs`，Iceberg 支持零拷贝的分支与标签：
- **Tag（标签）**：给月度财务封账快照或年度审计快照打一个 `tag = "fy2026_q1"`，并配置独立的长保留期，即使主分支滚动清理日常快照，该标签指向的数据文件也会被垃圾回收器安全保护。
- **Branch（分支）与 WAP（Write-Audit-Publish）模式**：
  1. **Write**：离线 ETL 任务不直接往 `main` 分支写，而是拉出一个临时分支 `audit_20260601` 写入今日数据（注：`iceberg-rust` v0.10.1 的 `fast_append` 目前默认写入 `main` 分支，多分支 WAP 写入需配合 Spark/Flink 等支持分支提交的引擎）；
  2. **Audit**：数据质量引擎在 `audit_20260601` 上运行完整性校验（行数波动、主键唯一性、空值率检查），此时线上 BI 报表读 `main` 完全不受影响；
  3. **Publish**：校验通过后，若 `main` 仍是 `audit_20260601` 的祖先，可原子 Fast-Forward（快进合并，直接前移主分支指针）到主分支（否则需 Cherry-pick 遴选单个快照变更或重校验）；若校验失败，直接丢弃分支即可，脏数据永远不会流入生产！每个分支/标签均可独立配置 `max-ref-age-ms`、`min-snapshots-to-keep` 与 `max-snapshot-age-ms` 保留策略。

### 5.3 读不阻塞写、写不阻塞读的快照隔离

正在扫描快照 `S1` 的 30 分钟长查询，只读 `S1` 引用的不可变 Manifest 与 Parquet；期间并发的 Flink 任务可以毫无阻塞地推进到 `S2`、`S3`、`S4`。读写彻底无锁隔离，既没有脏读（Dirty Read），也没有不可重复读（Non-Repeatable Read）。

---

## 六、性能收益与适用边界

### 核心收益

- **写临界区被压缩到毫秒级**：即便数据写入持续 30 分钟、上传了 50 GB Parquet，真正的并发临界区也只有最后那一次几 KB 的 Catalog CAS 请求。
- **元数据增量复用**：无论表有 1 万还是 100 万个数据文件，`FastAppend` 每次提交只写 1 个新 Manifest、1 个新 ManifestList 和 1 个新 `metadata.json`，元数据写入量与底层数据文件总数无关（仅与活跃 Manifest 数和未过期快照数线性相关）。

### 适用边界与避坑提醒

1. **必须定期运行快照过期（`ExpireSnapshots`）与孤儿文件清理（`RemoveOrphanFiles`）**
   不可变快照的代价是旧文件不会自动消失。如果每分钟提交 1 次且从不清理，一个月就会累积 43,200 个快照——不仅 `metadata.json` 会膨胀到几十 MB 拖慢每次 `load_table()`，而且一旦表存在覆盖写（Overwrite）、删除或 Compaction，被替换掉的旧数据文件因仍被老快照引用而无法物理回收，导致 S3 存储费持续攀升。生产环境必须定期调度 `ExpireSnapshotsAction`（默认保留 `history.expire.max-snapshot-age-ms = 5 天`、`history.expire.min-snapshots-to-keep = 1`），并配合 `write.metadata.previous-versions-max`（默认 `100`）与 `write.metadata.delete-after-commit.enabled`（默认 `false`）清理历史 `metadata.json`，再用 Spark 等维护引擎按安全窗口清理崩溃任务留下的孤儿 Parquet 文件。
2. **高并发写入的 CAS 冲突风暴**
   虽然无冲突的 `Append` 可以自动重试，但如果 50 个任务每秒都在同时往同一张表提交，默认 4 次重试很快会被打穿。遇到此类场景，应当适当调大 `commit.retry.num-retries`（例如 10–20），更重要的是拉长微批提交间隔（例如从 1 秒聚合到 30–60 秒），或者在上游汇聚后再批量提交。
3. **`FastAppend` 累积的 Manifest 碎片**
   Java 版 Iceberg 默认使用 `MergeAppend`（`commit.manifest-merge.enabled = true`，当小 Manifest 数达到 `commit.manifest.min-count-to-merge = 100` 时自动合并），而 `iceberg-rust` v0.10.1 目前仅提供 `FastAppendAction`（每次都追加 1 个新 Manifest 而不合并旧 Manifest）。持续几千次后，ManifestList 里会挂着几千个微型 Manifest，拖慢扫描规划，必须定期通过 Spark 等维护任务执行 **Manifest Rewrite**（合并为约 8 MiB 的健康 Manifest），详见第 06 章。

下一章，我们将聚焦元数据树中另外两项彻底超越 Hive 的王牌设计：**隐藏分区（Hidden Partitioning）** 与 **基于全局唯一 Field ID 的 Schema 演进**。


---

<a id="part-3"></a>

## 02 隐藏分区、原地分区演进与 Field ID：如何零数据重写搞定 PB 级表演进

## 一、前置背景知识（零门槛）

在分析型表设计里，有两个几乎所有数据工程师都踩过、甚至为此熬夜救火的深坑：**分区（Partitioning）** 与 **表结构变更（Schema Evolution）**。

先看 **分区**。假设你有一张 100 亿行的订单表 `orders`，每行都有一个业务下单时间 `event_time`。如果你把这 100 亿行混在一起放进 10,000 个 Parquet 文件里，哪怕你只想查“昨天一天的订单”，引擎也得把过去三年的 10,000 个文件全翻一遍。于是大家发明了分区：按日期把数据切开放进不同的组（比如每天一组），查昨天时直接跳过其他 1,094 天。

再看 **Schema 演进**。业务需求永远在变：今天给订单表加一个 `coupon_id` 列，明天把 `amount` 从 32 位整数扩成 64 位长整数，后天发现 `user_name` 命名不规范想改成 `customer_name`，或者把某个废弃列删掉。在 MySQL 里，一条 `ALTER TABLE` 就能解决；但在 S3 上躺着 50,000 个不可变 Parquet 文件的数据湖里，改表结构却是一场噩梦——你绝不可能每次改个列名就把 100 TB 历史数据全量重写一遍。

Apache Iceberg 用两项极其优雅的设计，彻底驯服了这两头怪兽：**隐藏分区（Hidden Partitioning）** 与 **全局唯一 Field ID**。

---

## 二、现有方案的痛点与竞品对比

### 传统 Hive 物理分区的三大死穴

在 Hive 表中，分区被硬编码成了 **物理目录名**（例如 `/warehouse/orders/dt=2026-01-01/part-0001.parquet`），而且你必须在表结构里额外建一个冗余的物理分区列 `dt`：

1. **业务 SQL 极易漏写分区条件，直接打爆集群**
   表里明明已经有业务列 `event_time`（时间戳），但因为 Hive 不知道 `dt` 和 `event_time` 之间的数学推导关系，分析师只要写了：
   `SELECT COUNT(*) FROM orders WHERE event_time >= '2026-06-01 00:00:00'`
   而忘记在后面补一句丑陋的 `AND dt >= '2026-06-01'`，引擎就会瞬间触发全表扫描，把 3 年的 100 TB 数据全拉进集群内存，直接把在线分析集群拖垮。
2. **分区粒度一旦定死就再也改不了**
   建表第一年数据量小，你按月分区（`ym=2025-01`）；第二年业务暴涨 50 倍，单月分区膨胀到 20 TB，想改成按天（`dt`）甚至按小时（`hr`）分区。在 Hive 里，**唯一的办法是建一张新表 `orders_v2`，写一个昂贵的 ETL 任务把历史几年数据全部重算倒腾一遍，再协调几十个下游团队逐一改表名和 SQL**。
3. **固定目录前缀极易触发 S3 热点限流**
   在 AWS S3 上，单个前缀默认限流 **3,500 PUT/s、5,500 GET/s**。当几百个 Spark/Flink 并发节点同时往今天的同一个目录 `/orders/dt=2026-06-01/` 疯狂写文件或读文件时，极易收到大量 `503 SlowDown` 限流错误，导致任务雪崩。

### 传统 Schema 演进的“僵尸数据复活”悲剧

传统 Hive 和裸 Parquet 表通常靠 **列名（By Name）** 或 **列位置序号（By Position）** 去对齐表定义与底层 Parquet 文件里的列。来看一个真实生产中屡见不鲜的致命事故：

```text
  第 1 天: 表有列 score (整数 0~100，代表用户信用分)
           => 写出 500 个历史 Parquet 文件，列名为 "score"

  第 2 天: 业务下线信用分，执行 DROP COLUMN score
           => 不能重写 500 个旧文件，仅从表元数据移除 "score"

  第 3 天: 新业务上线商品满意度，执行 ADD COLUMN score
           => 新写的 Parquet 文件里也包含名为 "score" 的列

  第 4 天: 财务查询 SELECT AVG(score) FROM orders
           => 引擎按列名匹配，把旧文件里的“信用分”混进“满意度”！
              历史僵尸数据 (Zombie Data) 复活，静默污染报表！
```

### 横向对比：Hive vs Delta Lake vs Apache Iceberg

| 对比维度 | Hive 目录表 | Delta Lake | Apache Iceberg |
| :--- | :--- | :--- | :--- |
| **用户是否需手写分区列过滤** | 必须手写，漏写即全表扫描 | 早期需手写；现推 **Liquid Clustering** 替代静态分区 | **完全不需要**（隐藏分区自动投影谓词） |
| **中途修改分区策略（月改天）** | 建新表 + 全量历史 ETL 重写 | 传统分区需重写；Liquid Clustering 支持增量切换 | **纯元数据原地演进，0 字节历史重写** |
| **重命名列 / 删后重建同名列** | 极易错位或复活僵尸数据 | 需显式开启 Column Mapping（`name` 或 `id` 模式） | **从第一天起强制全局唯一 Field ID** |
| **嵌套 Struct（结构体）/List（列表）/Map（映射）演进** | 极其脆弱 | 开启 Column Mapping 后支持 | **所有嵌套子字段均分配独立 Field ID** |
| **S3 前缀打散防热点** | 不支持（路径强绑定分区值） | 支持随机前缀 | **支持 `write.object-storage.enabled` 哈希前缀** |

---

## 三、隐藏分区（Hidden Partitioning）的内部原理

Iceberg 解决分区难题的思路非常干脆：**不要让用户自己维护冗余分区列，而是把“从业务源列计算分区值的确定性变换函数（Transform）”作为一等公民写进表元数据 `PartitionSpec` 里。**

### 3.1 `PartitionSpec` 与 `PartitionField` 结构

在 `iceberg-rust` 中，表元数据里可以同时保存多代 `PartitionSpec`（按 `spec_id` 索引），每个 `PartitionSpec` 包含一组 `PartitionField`：

- `source_id: i32`：指向表 Schema 中源业务列的 `field_id`（例如 `event_time` 的 `field_id = 3`）；
- `field_id: i32`：分区字段自身的唯一 ID（V2 规范中跨所有 `PartitionSpec` 全局唯一，**从 `1000` 开始单调递增**，与数据列 ID 空间完全隔离）；
- `name: String`：分区字段名（例如 `event_time_day`）；
- `transform: Transform`：作用在源列上的标准变换函数。

### 3.2 Iceberg 的全部内置 `Transform` 一览

`iceberg-rust` 在 `Transform` 枚举中实现了规范定义的全部标准变换，每一个都有严格的跨语言字节级定义（确保 Java、Rust、Python 算出的分区值 100% 一致）：

| Transform | 作用逻辑与底层细节 | 典型适用场景 | 谓词投影支持 |
| :--- | :--- | :--- | :--- |
| `Identity` | 原值透传（不做变换） | 低基数维度列（`country`、`region`、`tenant_id`） | `=`, `!=`, `<`, `<=`, `>`, `>=`, `IN` |
| `Year` / `Month` / `Day` / `Hour` | 将 `date` / `timestamp` 截断为距离 `1970-01-01`（Epoch）的年/月/日/小时整数序数 | 时序日志、订单流水、埋点事件（最常用） | **保序单调**：支持全部范围比较与等值比较 |
| `Bucket(N)` | 对源值计算 **32-bit Murmur3（高速非加密哈希算法）** 哈希，掩码去符号位后取模 `N`：`(murmur3_32(v) & 0x7FFFFFFF) % N` | 高基数列（`user_id`、`order_id`）均匀打散分桶 | **仅支持 `=` 和 `IN`**（哈希不保序，范围查询无法裁剪） |
| `Truncate(W)` | 字符串截断到前 `W` 个 UTF-8 码点（Unicode 字符单元）；整数按宽度 `W` 向下对齐 `v - ((v % W) + W) % W` | 前缀路由（如邮编前缀、URL 前缀、固定步长数值区间） | **保序单调**：支持范围比较与 `STARTS WITH` |
| `Void` | 恒返回 `NULL` | V1 表中逻辑“删除”旧分区字段的占位符（V2 可直接从新 Spec 移除） | 不可裁剪 |

### 3.3 隐藏分区的灵魂：自动谓词投影（Predicate Projection）

当用户写下最自然的业务 SQL：
`SELECT * FROM orders WHERE event_time >= '2026-03-01 08:30:00' AND event_time < '2026-03-03 00:00:00'`

用户完全不知道、也不需要知道表是按 `day(event_time)` 分区的。`iceberg-rust` 的扫描规划器会自动调用 `InclusiveProjection`，利用 `Day` 变换的单调性，把业务列谓词自动翻译成分区谓词：

```text
  业务列谓词:
    event_time >= '2026-03-01 08:30:00'
    AND event_time < '2026-03-03 00:00:00'
                      │
                      ▼  查阅 PartitionSpec: day(event_time)
  InclusiveProjection 自动推导:
    - event_time >= '03-01 08:30:00' -> event_time_day >= 2026-03-01
    - event_time <  '03-03 00:00:00' -> event_time_day <= 2026-03-02
      (00:00:00 减 1 微秒落在 03-02 23:59:59.999999，天序数=03-02)
                      │
                      ▼  裁剪 ManifestList 与 Manifest
  精准命中: 仅读 2026-03-01 与 03-02 两天数据，跳过 1,000+ 天！
```

### 3.4 两个最容易被忽略的 Transform 边界细节

很多工程师自研裁剪逻辑时，往往在以下两个数学细节上栽跟头，而 Iceberg 规范给出了极其严密的跨语言定义：

1. **负整数的 `Truncate(W)` 必须向负无穷对齐，不能向零截断**
   在 C/Rust/Java 中，`-1 % 10 == -1`。如果直接做 `-1 - (-1 % 10)` 会得到 `0`，导致 `-1` 和 `+1` 被错误归进同一个桶 `[0, 9]`！Iceberg 规范强制采用欧几里得余数公式：`v - (((v % W) + W) % W)`。代入 `v = -1, W = 10`：`(((-1 % 10) + 10) % 10) = 9`，结果 `-1 - 9 = -10`，严格保证 `Truncate(10)` 在正负数全值域内单调不减，从而支撑安全的范围谓词投影。
2. **`Bucket(N)` 的跨语言字节序与类型拓宽兼容性**
   为了让 Java Spark、Rust `iceberg-rust` 和 Python PyIceberg 对同一个 `user_id = 10086` 算出完全相同的分桶号，规范严格规定了每种类型的字节编码（例如 **`int` 和 `long` 一律先转为 64 位小端序 Little-Endian 8 字节**，再跑 Murmur3 x86 32-bit 哈希，种子为 `0`，最后 `(hash & 0x7FFFFFFF) % N`）。之所以把 `int` 按 8 字节 `long` 哈希，是因为当你把列从 `int` 拓宽成 `long` 时，历史行的分桶号 **绝对不会改变**！注意 `Bucket` 不支持 `float`、`double` 和 `boolean` 类型；而 `Truncate(W)` 对 `decimal` 作用于其无标度整数值（unscaled value），对 `binary` 截断为前 `W` 字节。

**为什么要特别区分“包容投影（Inclusive）”和“严格投影（Strict）”？**

来看一个极易踩坑的边界例子：假设条件是 `event_time > '2026-03-01 08:30:00'`。
- **包容投影（Inclusive）** 问的是：“哪些分区 **可能** 包含满足条件的行？”答案是 `event_time_day >= 2026-03-01`（因为 `03-01` 当天 08:30 之后的行满足条件，必须保留 `03-01` 分区）。它用于扫描规划阶段 **安全跳过不可能命中的文件**（而 `NOT` 表达式会先经 `rewrite_not` 推到叶子再做包容投影）。
- **严格投影（Strict）** 问的是：“哪些分区里的 **每一行都 100% 必然** 满足条件？”答案是 `event_time_day >= 2026-03-02`（`03-02` 整天都大于 `03-01 08:30`，而 `03-01` 只有部分满足）。它主要用于 **纯元数据删除（Metadata-Only Delete）**（例如 `DELETE FROM orders WHERE event_time > '2026-03-01 08:30:00'` 时，可直接整文件移除 `03-02` 及之后的全部文件，无需读盘重写）以及证明某文件整文件命中而跳过行级过滤。

---

## 四、分区演进（Partition Evolution）与对象存储路径打散

### 4.1 零重写原地演进：多 `spec_id` 共存机制

因为 Iceberg 的表元数据用 `HashMap<i32, PartitionSpecRef>` 永久保留所有历史分区规范，且每个 `ManifestFile` 记录自己写入时的 `partition_spec_id`（其下 `DataFile` 在读取时继承该 `spec_id`），所以修改分区策略变成了一个 **纯元数据操作、0 字节历史数据重写**：

```text
  TableMetadata.partition_specs:
   ├─ spec_id = 0 : [ month(event_time) ]  <─ 2024~2025 历史 Manifest
   ├─ spec_id = 1 : [ day(event_time)   ]  <─ 2026-01~05 Manifest
   └─ spec_id = 2 : [ hour(event_time)  ]  <─ 2026-06 起默认 Spec

  查询 WHERE event_time >= '2025-12-15' AND event_time < '2026-06-02':
   - spec_id=0: month >= '2025-12' AND month <= '2026-06'
   - spec_id=1: day   >= '2025-12-15' AND day <= '2026-06-01'
   - spec_id=2: hour  >= '2025-12-15T00' AND hour <= '2026-06-01T23'

  三代不同粒度分区文件在同一条 SQL 里无缝拼接、各自精准裁剪！
```

（注：在 V1 表中删除旧分区字段时，必须原地替换为 `void` 变换占位以保持位置不变；V2 起可直接从新 `PartitionSpec` 中移除，且分区字段 ID 永不复用。）

### 4.2 缓解 S3 前缀热点：`write.object-storage.enabled`

既然分区值已经精确记录在 Manifest Avro 里，文件路径就不再需要承担“表达分区”的职责。对于高并发写入表，Iceberg 规范提供了对象存储打散布局属性：
- `write.object-storage.enabled = true`（默认 `false`）
- `write.object-storage.partitioned-paths = true`（默认 `true`）

开启后（如 `iceberg-java` 1.7+ 实现，以及 `iceberg-rust` v0.10.1 的 `cow_rewrite` 写入路径已校验该属性），LocationGenerator 会对文件名计算 **20 位二进制哈希并切分为四级前缀目录**（例如 `s3://bucket/orders/data/0110/1010/0011/11101000/event_time_day=2026-06-01/00001-uuid.parquet`）。这把原本集中轰炸同一个 S3 前缀的数万次并发 PUT/GET 请求均匀打散到大量前缀上，大幅缓解 `503 SlowDown` 限流瓶颈。

> **架构权衡**：开启对象存储打散布局的代价，是人类不能再通过 `aws s3 ls s3://bucket/orders/data/dt=2026-06-01/` 肉眼数文件了。但在 Iceberg 体系里，排查表文件本就应该查元数据系统表（如 `orders.files`、`orders.partitions`），用机器可读性换取十倍以上的云存储并发吞吐是完全值得的。

---

## 五、基于 Field ID 的无痛 Schema 演进

### 5.1 全局唯一 Field ID 的铁律

为了彻底终结前面提到的“僵尸数据复活”悲剧，Iceberg 制定了一条不可动摇的铁律：

> **表里的每一个字段——不仅是顶层列，还包括嵌套 `Struct` 里的每个子字段、`List` 的元素（`element`）、`Map` 的键（`key`）和值（`value`）——在诞生那一刻都会从 `TableMetadata.last_column_id` 分配一个全局唯一、永不复用的整数 `field_id`。**

底层 Parquet 文件的 Schema 元数据里会写入对应的 `PARQUET:field_id`；`DataFile` 里的 `lower_bounds`、`upper_bounds`、`null_value_counts` 全部以 `field_id` 为 Key。**底层引擎永远认 ID 不认名字！**

再回看“删掉 `score` 再新建 `score`”的案例，在 Iceberg 中会发生什么：

```text
  第 1 天: score (id=5, 信用分)  -> 写旧 Parquet (PARQUET:field_id=5)
  第 2 天: DROP COLUMN score     -> id=5 永久退役，永不再分配
  第 3 天: ADD  COLUMN score     -> 分配新 id=6，写新 Parquet

  第 4 天查询 SELECT score FROM orders (绑定到当前 id=6):
    - 读旧 Parquet (仅有 id=5，无 id=6): 自动补 NULL，绝不混入旧数据!
    - 读新 Parquet (存在 id=6):          精准返回商品满意度!
```

#### 5.1.1 嵌套复杂类型的 Field ID 分配实例

很多表格式只保护顶层列，一旦碰到埋点日志里常见的嵌套 `Struct` / `List` / `Map` 就束手无策。Iceberg 为嵌套结构的每一个节点都分配了独立的 `field_id`，举个真实电商订单表的分配例子：

```text
  id=1 : order_id (long, required)
  id=2 : customer (struct)
           ├─ id=5 : name (string)
           └─ id=6 : city (string)
  id=3 : items (list)
           └─ id=7 : element (struct)
                       ├─ id=8 : sku (string)
                       └─ id=9 : price (decimal(10, 2))
  id=4 : tags (map)
           ├─ id=10: key   (string)
           └─ id=11: value (string)
```

假设半年后业务想把 `customer.city` 改名为 `customer.shipping_city`，再给 `items` 的每个商品元素加一个 `discount` 字段：
- `customer.city` 改名后 `field_id` 依然是 `6`，0 毫秒元数据变更；
- `items[].discount` 从 `last_column_id = 11` 递增拿到 `id = 12`，读取历史订单时该子字段自动补 `NULL`（或 V3 默认值 `0.0`），无需重写任何历史埋点文件！

### 5.2 `iceberg-rust` 中的 `Schema` 内存双向索引

为了在查询绑定、裁剪求值和 Parquet 投影时达到 O(1) 速度，`iceberg-rust` 的 `Schema` 结构体在构造时就会预编译六张核心索引表：

- `id_to_field: HashMap<i32, NestedFieldRef>`：按 `field_id` O(1) 查字段定义（读 Parquet、做统计裁剪的核心路径）；
- `name_to_id: HashMap<String, i32>`：大小写敏感的列名到 `field_id` 映射；
- `lowercase_name_to_id: HashMap<String, Option<i32>>`：大小写不敏感查找（注意值类型是 `Option<i32>`——如果表里同时存在 `Amount` 和 `amount`，转小写冲突时会标记为 `None`，在 SQL 不区分大小写绑定时立刻报歧义错误，而不是静默猜错！）；
- `id_to_name: HashMap<i32, String>`：反查当前逻辑列名；
- `field_id_to_accessor: HashMap<i32, Arc<StructAccessor>>`：按 `field_id` O(1) 访问嵌套结构体成员（`Arc` 为 Rust 原子引用计数共享指针）；
- `identifier_field_ids: HashSet<i32>`：表的主键/标识列 ID 集合（常用于 Equality Delete 与 Upsert）。

### 5.3 安全演进 vs 危险演进全矩阵

并非所有 Schema 变更都能零重写完成，以下是 Iceberg 规范允许与禁止的完整边界：

| 演进操作 | 是否允许零重写 | 底层处理机制 |
| :--- | :--- | :--- |
| **新增列（Add）** | 允许 | 分配新 `field_id`；读旧文件自动补 `NULL`（V3 支持 `initial-default` 默认值，新写入支持 `write-default`） |
| **删除列（Drop）** | 允许 | 从新 Schema 移除 `field_id`；历史 Parquet 文件无需触碰，扫描投影直接跳过 |
| **重命名列（Rename）** | 允许 | 新版 `Schema` 中同一 `field_id` 对应的 `NestedField.name` 改变，派生索引随之重建，纯元数据变更生效 |
| **调整列顺序（Reorder）** | 允许 | 只改变 `StructType` 字段排列顺序，ID 映射不变 |
| **类型拓宽（Promote）** | 允许 | 仅限无损拓宽：`int -> long`、`float -> double`、`decimal(P, S) -> decimal(P', S)`（`P' > P` 且小数位 `S` 不变），以及 V3 新增的 `date -> timestamp / timestamp_ns`（纳秒时间戳）；读取端解码 Arrow 时自动做安全类型提升 |
| **可选性放宽** | 允许 | `required -> optional`（非空改可空）安全允许 |
| **类型缩窄或跨族转换** | **禁止** | 如 `long -> int`、`double -> float`、`string -> int` 会破坏历史数据语义，必须显式新建列并回刷数据 |
| **可空改非空** | **禁止** | `optional -> required` 可能因历史文件含 `NULL` 导致读取崩溃 |

### 5.4 存量迁移救星：`schema.name-mapping.default`（`NameMapping`）

工程实践中经常遇到一个现实问题：“我手里有 50 TB 过去用 Spark/Hive 写的老 Parquet 文件，里面根本没有写 `PARQUET:field_id`，能零拷贝直接注册成 Iceberg 表吗？”

可以！Iceberg 专门设计了表属性 `schema.name-mapping.default`（对应 `iceberg-rust` 中的 `NameMapping`）。当你通过 Spark 的 `add_files` / `migrate`（或在 `iceberg-rust` 中解析 Parquet Footer 构造 `DataFile` 后通过 `fast_append().add_data_files(...)` 追加，注：`register_table` 仅用于注册已有的 `metadata.json`，不能直接注册裸 Parquet）把历史老 Parquet 纳管进 Iceberg 时，读取器遇到缺少 `PARQUET:field_id` 的文件，会自动回退查阅 `NameMapping`，把历史列名翻译成标准 `field_id`；而从纳管那一天起新写出的所有 Parquet 文件都会带上规范的 `PARQUET:field_id`。

> **关键机制：别名列表（`names`）**
> `NameMapping` 的每条映射保存的是一个 **列名列表**（例如 `{"field-id": 1, "names": ["user_id", "customer_id"]}`）。当对已纳管的表执行列重命名时，正确的演进方式是往该条目的 `names` 列表里 **追加** 新名字而 **保留** 旧物理列名——切忌覆盖删掉旧物理列名，否则历史老 Parquet 文件立刻读出全 `NULL`！

### 5.5 V3 默认值机制：`initial-default` 与 `write-default` 的精妙拆分

在 V1/V2 规范中，新增一列后，读取旧文件时缺失列只能补 `NULL`。这在不少业务场景里很别扭——比如给订单表加一个 `currency`（币种）列，历史所有老订单其实都是 `"USD"`，而今天起新订单默认想填 `"EUR"`。

Iceberg V3 把列默认值拆成了两个截然不同的字段，彻底解决了这个历史语义难题：
- **`initial-default`（初始默认值，不可变）**：一旦该列创建时写入，永远锁定不变。读取 **不包含该 `field_id` 的历史 Parquet 文件** 时，读取器自动用 `initial-default`（`"USD"`）填充，且无需重写历史数据；
- **`write-default`（写入默认值，可随时演进）**：当写入引擎向表插入数据却未显式提供该列值时，自动填入当前的 `write-default`（例如今天改成了 `"EUR"`）。

这两个默认值分离后，历史文件的读取语义永远稳定、绝不会因为你后来修改了新数据的默认值而被篡改，再次体现了 Iceberg“元数据精细建模换取零重写”的设计哲学。

---

## 六、性能收益与适用边界

### 核心收益

- **彻底消灭“漏写分区条件”引发的集群事故**：无论业务方怎么写时间过滤条件，隐藏分区自动完成谓词投影与裁剪。
- **随业务规模平滑演进，告别停服迁移**：数据量从 10 GB 长到 1 PB，随时原地把 `month` 分区演进成 `day` 再演进成 `hour`，随时加列改名，0 停机、0 重算成本。
- **复杂半结构化日志表的福音**：嵌套 Struct / List / Map 里的每一层子字段都有独立 `field_id`，前端埋点 JSON Schema 每周变十次也能安全演进。

### 适用边界与避坑提醒

1. **分区演进不会自动整理历史冷数据**
   把分区从 `month` 改成 `day` 后，**今天之前的文件依然是按月存放的**。如果业务经常高频按单天精确查询三年前的冷数据，老分区依然会扫描整月数据。此时可以按需通过 Spark 的 `rewrite_data_files`（或自研重写作业）对热点历史月份跑一次离线整理，把冷数据按新 `spec_id` 重新组织。
2. **自定义表达式会破坏隐藏分区裁剪**
   隐藏分区依赖内置 `Transform` 的数学性质。如果分析师写成 `WHERE date_format(event_time, '%Y-%m-%d') = '2026-06-01'` 或 `WHERE event_time + INTERVAL 8 HOUR >= ...`，引擎无法把黑盒函数反向投影成 `day(event_time)` 条件，裁剪会失效。**最佳实践**：永远直接对原始列做范围比较（`event_time >= ... AND event_time < ...`）。
3. **警惕 `Bucket(N)` 与 `Identity` 的高基数陷阱**
   - 切忌对高基数列（如 `user_id` 有 1 亿个不同值）使用 `Identity` 分区，那会瞬间制造出 1 亿个小文件直接压垮 Manifest 和内存；高基数列必须用 `Bucket(N)`（例如 `Bucket(64)` 或 `Bucket(256)`）。
   - 同时记住 `Bucket(N)` 只支持 `=` 和 `IN` 裁剪，不支持 `<` / `>` 范围裁剪。

下一章，我们将进入读路径的核心引擎：看看一条 SQL 进来后，`iceberg-rust` 的 `TableScan` 和 `ArrowReader` 如何通过 **四级漏斗剪枝** 与 **异步流式规划**，在读 1 字节 Parquet 之前就跳过 99% 的数据文件。


---

<a id="part-4"></a>

## 03 扫描规划与四级漏斗剪枝：如何在读 1 字节 Parquet 前跳过 99% 的数据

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


---

<a id="part-5"></a>

## 04 写时复制 CoW 与读时合并 MoR：删除文件、Sequence Number 与单飞合并引擎

## 一、前置背景知识（零门槛）

前三章我们反复强调了一条对象存储铁律：**S3 上的 Parquet 文件一旦写完就完全不可变**。

在纯日志追加（`INSERT`）的场景下，这再完美不过。但只要进入真实业务系统，你立刻就会撞上行级 `UPDATE` 和 `DELETE` 的刚需：

- **合规删除（GDPR / CCPA 等欧美数据隐私法规）**：法规要求在 30 天内彻底抹除某位用户过去三年的全部行为与交易记录；
- **实时 CDC 同步（Change Data Capture）**：上游 MySQL / PostgreSQL 订单表每秒产生数百条状态变更（“待支付 -> 已支付 -> 已退款”），需要通过 Debezium（开源数据库变更捕获组件）+ Flink 实时同步进湖仓；
- **数据修正（Backfill / Correction）**：发现昨天写入的 50 条结算记录金额有误，需要原地订正。

既然 S3 上一个 512 MiB 的 Parquet 文件不能原地抹掉其中的第 10,523 行，表格式该如何实现行级更新与删除？整个数据库与湖仓界沉淀出了两条截然相反的技术路线：

1. **写时复制（Copy-on-Write，简称 CoW）**
   像 **重印整页书**：哪怕这一页只改了一个错别字，也把包含这一行的整个 512 MiB Parquet 文件完整读出来，在内存里删改那一行，再写出一个全新的 512 MiB Parquet 文件，并在新快照里把旧文件替换掉。
2. **读时合并（Merge-on-Read，简称 MoR）**
   像 **贴一张勘误便利贴**：完全不动原来的 512 MiB 大文件，只在旁边写一个几 KB 的微型“删除标记文件”（Delete File）记录“某某文件的第 10,523 行作废”（如果是 `UPDATE`，再顺手追加一行新数据）。等有人查询时，读取引擎再把原文件和“便利贴”在内存里动态合并，精准过滤掉被删的行。

### 算一笔硬核的数量级账本：写放大 vs 读放大

假设一个高频订单 CDC 同步任务，每分钟收到 **100 条订单更新**，这 100 条订单随机散落在过去一周的 **50 个 512 MiB Parquet 文件** 里：

| 指标 | 纯 Copy-on-Write (CoW) | 纯 Merge-on-Read (MoR) | 数量级差距 |
| :--- | :--- | :--- | :--- |
| **每分钟必须重写的物理数据量** | 50 × 512 MiB = **25 GiB** | 约 **100 KiB**（Delete + 新行） | **约 26 万倍写放大差距！** |
| **一天（1,440 分钟）累计写入量** | **约 35.2 TiB / 天**（S3 与计算费爆炸） | **约 141 MiB / 天** | 写成本天壤之别 |
| **单次提交耗时与数据可见性延迟** | 单次重写耗时数十秒 – 数分钟 | **提交耗时为秒级**；可见性延迟 ≈ 提交间隔（如 30 s） | 实时性天壤之别 |
| **单次查询读取时的额外合并开销** | **0**（数据文件永远干净） | 需加载关联的 Delete 文件并在内存过滤 | 随未合并 Delete 数量累积上升 |

这笔账一目了然：**CoW 把成本全部压在写路径（极高写放大、零读放大），MoR 把成本推迟到读路径（极低写放大、可控读放大）**。

---

## 二、现有方案的痛点与竞品对比

在三大开放湖仓表格式中，CoW 与 MoR 的设计思路各有侧重：

| 对比维度 | Apache Iceberg | Delta Lake | Apache Hudi |
| :--- | :--- | :--- | :--- |
| **CoW / MoR 切换粒度** | **表级/操作级自由混用**（同一张表可写时走 MoR，后台走 CoW） | CoW 为主，开启 Deletion Vectors 即具备 MoR 能力 | **建表时二选一**（CoW 表或 MoR 表，后期切换表类型成本高） |
| **MoR 物理删除格式** | **V2 Position Delete + Equality Delete + V3 Deletion Vector** | **Deletion Vector**（基于 Roaring Bitmap 位图） | Avro/Parquet 日志块（Log Files） |
| **无索引流式直接删除** | **原生支持**（Equality Delete 无需先反查旧行号） | 写 DV 前通常需先定位目标文件路径与行号 | 依赖内置索引（Bloom / HBase 分布式键值库 / Bucket / Record Index）定位记录 |
| **读时合并生态复杂度** | 读取器需支持 3 种删除形态与 Sequence Number 规则 | 读取器只需支持 Roaring Bitmap DV，实现相对简洁 | 读取器需合并 Parquet 基文件 + Avro 增量日志 |

Apache Iceberg 的独到之处在于 **极致的灵活性**：你不需要在建表第一天就赌死自己是 CoW 表还是 MoR 表——同一个表可以白天由 Flink 以 MoR 模式秒级接入 CDC 变更，夜里由后台 Compaction 任务按 CoW 模式重写成干净的大 Parquet 文件；甚至可以配置 `DELETE` 走 MoR、`UPDATE` 走 CoW，按操作类型精细权衡。

---

## 三、核心设计原理：Iceberg 的三种“勘误便利贴”

为了兼顾“批处理改写”和“流式无状态接入”两类截然不同的上游写入器，Iceberg 规范非常细致地设计了三种 Delete 机制，分别对应 V2 与 V3 规范：

```text
  场景：删除 file_A.parquet (512 MiB) 中的第 42 行 (order_id=10086)

  [1. V2 Position Delete (位置删除)]
    内容：按 (file_path, pos) 排序 -> (".../file_A.parquet", 42)
    读法：加载为 RoaringTreemap -> 下推给 Parquet RowSelection 跳过!

  [2. V2 Equality Delete (等值删除)]
    内容：只记主键列 -> (order_id = 10086)，附带 equality_ids = [1]
    读法：编译为过滤谓词/哈希集合，在 Arrow RecordBatch 上逐行反选!

  [3. V3 Deletion Vector (删除向量 / DV)]
    内容：Puffin 中的压缩 Roaring Bitmap，单快照每 DataFile 至多 1 个
    读法：直接加载为 DeleteVector，彻底取代零散的 Position Delete!
```

> **图注（首次出现术语速览）**：**`RoaringTreemap`** 是 64 位压缩位图数据结构，能用极小内存存储海量被删行号，并直接转换为 Parquet `RowSelection` 在解码阶段跳过被删行（详见第 3.4 节）。

### 3.1 Position Deletes（位置删除，V2）

- **结构**：包含两个保留 `field_id` 的固定语义列——`file_path`（`id = 2147483546`，被删行所在数据文件的完整路径）和 `pos`（`id = 2147483545`，从 0 开始的 64 位行号），外加可选的被删旧行 `row` 列；规范要求文件内按 `(file_path, pos)` 严格升序排列。
- **优点**：**读取极快**！读取器根本不需要把被删行的业务列从 Parquet 里解码出来比对；直接把所有需要跳过的行号塞进一个 64 位 Roaring 位图（Rust 中为 `roaring::RoaringTreemap`，封装在 `DeleteVector` 里），翻转后变成 Parquet 的 `RowSelection`，底层 `parquet-rs` 甚至可以跳过整页全部被删的数据页！
- **缺点**：**写入前必须先查（Read-Before-Write）**。写入器必须先扫描旧数据文件，定位到 `order_id = 10086` 到底藏在哪个文件的第几行，才能写出 `(file_path, pos)`。这在批处理引擎（Spark / DataFusion `DELETE FROM`）里很容易做到，但在无状态流式引擎里成本极高。

### 3.2 Equality Deletes（等值删除，V2）

- **结构**：只存储业务主键列（在 `DataFile.equality_ids` 中记录参与匹配的 `field_id` 列表，例如 `[1]` 代表 `order_id`），每一行代表一个待删除的键值（注意规范中 Equality Delete 的 `NULL` 匹配 `NULL`）。
- **优点**：**流式 CDC 写入的神器**！当 Flink 从 Kafka（分布式消息队列）收到一条 Debezium `DELETE { order_id: 10086 }` 消息时，**完全不需要去 S3 反查旧文件**，直接把 `10086` 刷进一个几 KB 的 Equality Delete 文件即可，写入端状态内存占用极低。
- **缺点**：**读取代价最高**。
  1. **强制投影主键列**：哪怕用户的 SQL 是 `SELECT SUM(amount) FROM orders`（根本没选 `order_id`），读取器也**被迫把 `order_id` 列从 Parquet 里完整读出来**，才能和 Equality Delete 做等值比对；
  2. **逐行过滤与内存压力**：读取器必须加载所有适用于该数据文件的 Equality Delete，将其编译成过滤谓词或哈希表，对每一个 Arrow `RecordBatch` 做行级过滤。如果长期不 Compaction，堆积了数百万条 Equality Delete，查询时极易 OOM。

### 3.3 Deletion Vectors（删除向量 / DV，V3）

V2 的 Position Delete 在高频小更新下仍有一个痛点：如果一个 512 MiB 的热点 Parquet 文件在一天内被零星删除了 50 次，就会挂着 50 个散落的微型 Position Delete 文件，读它之前要发 50 次小 IO。

**Iceberg V3 引入了 Deletion Vector（DV）**（类似 Delta Lake 的 DV）：
- 物理上以带 CRC（循环冗余校验）的便携 64 位 **Roaring Bitmap** 二进制块（Blob 类型 `deletion-vector-v1`）存放在 **Puffin** 文件中（多个数据文件的 DV 可以打包进同一个 Puffin 文件，靠 `content_offset` 和 `content_size_in_bytes` 精确定位）；
- 规范强制两条黄金不变量：**在任意单个快照下，每个数据文件最多只允许关联 1 个 Deletion Vector**，且 **V3 表禁止再新增 V2 Position Delete 文件**！新产生删除时，写入器把旧 DV 与新删行号做一次微秒级位图并集（Bitwise OR），生成唯一的新 DV 替换旧 DV，彻底消灭位置删除小文件碎片。

### 3.4 `RoaringTreemap` 如何把位置删除变成零拷贝 `RowSelection`？

在 `iceberg-rust` 中，无论是 V2 的 Position Delete 还是 V3 的 Deletion Vector，最终都会在内存中汇合为统一的 `DeleteVector`（底层由 `roaring::RoaringTreemap` 驱动）。

为什么行业不约而同选择了 **Roaring Bitmap**？
假设一个 512 MiB Parquet 文件包含 5,000,000 行，其中随机删除了 10,000 行：
- 如果用普通 `HashSet<u64>` 存这 10,000 个行号，至少占用 160–240 KB 内存且伴随哈希冲突；
- 如果用普通稠密位图（1 bit / 行），无论删 1 行还是删 100 万行都要固定吃掉 625 KB；
- 而 64 位 **`RoaringTreemap`** 用高 32 位选择对应的 32 位 `RoaringBitmap`，其内部再按高 16 位分桶（每桶 65,536 行）：稀疏桶用紧凑的 `u16` 有序数组（仅 2 字节/行），稠密桶用 8 KB 位图，连续删除段用行程编码（Run-Length Encoding）。存 10,000 个被删行号只需 **约 20 KB**，且能直接迭代生成 Parquet 的 `RowSelection`（例如 `select(42) -> skip(1) -> select(1038) -> skip(2) ...`），在解码阶段就把被删行直接越过，完全不分配多余的 Arrow 内存！

### 3.5 MoR 模式下的原子 `UPDATE` 语义

很多人会问：“Iceberg 里有 Delete File，那有没有专门的 Update File？”
答案是 **没有**！在 Iceberg MoR 规范中，一次行级 `UPDATE` 等价于 **在同一个原子快照（同一个 `sequence_number`）内同时提交 1 条删除记录 + 1 条新数据记录**：
- 读者如果在提交前读旧快照，看到旧行；
- 读者如果在提交后读新快照，旧行被 Delete 屏蔽、新行从新 DataFile 读出，**绝不可能出现“旧行已删、新行未到”或“同时读出两条重复主键”的中间态**。

---

## 四、Sequence Number 代数：如何防止“旧删除误杀新插入”？

来看一个流式 CDC 里天天都在发生的经典场景：
1. 10:00，写入一条订单 `order_id = 10086, amount = 50`（落入 `data_1.parquet`）；
2. 10:01，用户取消订单，Flink 写了一个 Equality Delete `order_id = 10086`（落入 `eq_del_1.parquet`）；
3. 10:02，系统重试或用户重新生成同 ID 订单 `order_id = 10086, amount = 80`（落入 `data_2.parquet`）。

**致命问题来了**：查询时 `data_1`、`eq_del_1` 和 `data_2` 都在当前快照里。读取器怎么知道 `eq_del_1` 只能删掉 `data_1` 里的旧行，而 **绝不能误杀 `data_2` 里刚插入的新行**？

答案就是第 01 章埋下的伏笔——每次事务提交时由 `TableMetadata.last_sequence_number` 分配的 **单调递增序列号（Sequence Number）**：

```text
  时间线与序列号：
    seq = 10 : data_1.parquet   (order_id = 10086, amount = 50)
    seq = 11 : eq_del_1.parquet (DELETE WHERE order_id = 10086)
    seq = 12 : data_2.parquet   (order_id = 10086, amount = 80)

  读取器匹配铁律（在 DeleteFileIndex 中严格强制）：
    - Equality Delete 适用条件：delete_seq >  data_seq  (严格大于！)
        -> 对 data_1 (11 > 10)：命中！删掉旧行 (amount = 50)
        -> 对 data_2 (11 > 12 为假)：跳过！完好保留新行 (amount = 80)

    - Position Delete 适用条件：delete_seq >= data_seq  (大于等于！)
```

**为什么要把 Equality Delete 定成严格大于（`>`），而把 Position Delete 定成大于等于（`>=`）？**

想清楚这个细节，你就彻底吃透了 Iceberg V2 的事务语义：
- **为什么 Equality Delete 必须严格 `>`？**
  在 MoR 模式下，一次 `UPDATE` 是在 **同一个快照（同一个 `sequence_number = 15`）** 里同时原子提交“1 条 Equality Delete（`id = 10086`）+ 1 条新 Data File（`id = 10086, 新值`）”。如果规则是 `>=`，那么 `seq = 15` 的 Equality Delete 就会把自己同快照刚写的新行也一并杀掉！因此必须严格 `delete_seq > data_seq`，保证只杀历史旧文件、绝不杀同快照新行。
- **为什么 Position Delete 允许 `>=`？**
  因为 Position Delete 精确指定了 `(file_path, pos)`！典型场景是 Flink 在同一个 Checkpoint 周期内先向 `data_X.parquet` 写入了某主键的一行，随后在同一批次内又收到该主键的更新/删除——Flink 会把针对同批次新文件的删除转化为指向 `data_X.parquet` 精确行号的 Position Delete，在同一个快照下安全提交而绝不误伤其他新文件。

### 4.1 Compaction 必须继承起始序列号（`data_sequence_number` vs `file_sequence_number`）

这是一个极高阶的正确性细节：**当后台 Compaction 在快照 `S10`（`seq = 10`）上开始重写旧数据文件，而期间 Flink 并发提交了一个 `seq = 11` 的 Equality Delete 时，Compaction 最后在 `seq = 12` 提交重写后的新文件，新文件应该标 `data_sequence_number = 12` 还是 `10`？**

答案是 **必须标起始快照的 `data_sequence_number = 10`**（同时 `file_sequence_number = 12`，对应 Java 的 `use-starting-sequence-number`）：
- 如果错误地把新数据文件标成了 `12`，那么并发提交的 `seq = 11` 的 Equality Delete 会因为 `11 > 12` 为假而被跳过，**原本已删除的订单会在 Compaction 后离奇复活！**
- 保留 `data_sequence_number = 10` 后，`11 > 10` 依然成立，并发删除继续精准生效！这就是第 01 章中 `ManifestEntry` 刻意拆出 `sequence_number`（数据序列号）和 `file_sequence_number`（文件序列号）的根本原因。

---

## 五、`iceberg-rust` 内部实现：索引、单飞去重加载与 CoW 重写

在不翻源码的情况下，我们把 `iceberg-rust` 读路径与写路径上处理删除的三大核心组件剖析清楚。

### 5.1 五维精确路由：`DeleteFileIndex`

在一张有 10 万个数据文件、5,000 个删除文件的大表上，扫描规划阶段绝不能把所有 5,000 个删除文件一股脑全塞给每一个 `FileScanTask`。`iceberg-rust` 在 `TableScan::plan_files()` 中后台异步构建 `DeleteFileIndex`，按五种精细粒度建立内存索引：

1. `global_equality_deletes`：在**无分区规范（Unpartitioned Spec）**下写入的全局等值删除文件——即便表后续演进成了分区表，这类全局删除也作用于所有分区的数据文件；
2. `eq_deletes_by_partition: HashMap<Struct, Vec<...>>`：按分区元组哈希分桶的等值删除文件（注：`iceberg-rust` v0.10.1 当前仅以分区元组 `Struct` 为键，跨不同 `spec_id` 的同结构元组需注意演进前先 Compaction）；
3. `pos_deletes_by_partition: HashMap<Struct, Vec<...>>`：按分区元组分桶的通用位置删除文件；
4. `pos_deletes_by_path: HashMap<String, Vec<...>>`：精确绑定到单个数据文件路径的位置删除文件（如果 Delete 文件的 `referenced_data_file` 明确指定了目标路径，或者其 `file_path` 列的 `lower_bound == upper_bound`，直接走 O(1) 精确路径索引！）；
5. `dvs_by_referenced_data_file: HashMap<String, Arc<...>>`：V3 Deletion Vector 精确映射表。**当某数据文件存在 V3 DV 时，索引直接优先返回该 DV，自动屏蔽旧版位置删除文件。**

除此之外，`DeleteFileIndex` 在为某个 `DataFile` 匹配删除列表时，还会做一次 **列范围重叠剪枝**：如果某个 Equality Delete 文件的 `order_id` `[lower_bound, upper_bound]` 与目标 `DataFile` 的 `order_id` `[lower_bound, upper_bound]` 毫无交集，哪怕它们在同一个分区且序列号满足条件，也会在规划阶段直接剔除！

### 5.2 消灭惊群效应：`DeleteFilter` 的单飞加载（Single-Flight Loading）

生产环境中有一个极其隐蔽的性能杀手：**同一个分区级 Position Delete 或 Equality Delete 文件，往往同时被 50 个数据文件引用**。当 `ArrowReader` 以 16 路并发读取这 50 个 `FileScanTask` 时，如果不做协调，16 个异步协程会在同一毫秒冲向 S3 发起 16 次完全重复的下载与解码（惊群效应，Thundering Herd）！

`iceberg-rust` 在 `DeleteFilter` 中实现了一个极为经典的异步 **Single-Flight（单飞去重）+ RAII（资源获取即初始化，对象离开作用域自动清理）防死锁状态机**：

```text
  16 个并发 Task 同时需要加载 delete_01.parquet
                    │
                    ▼ 获取 RwLock 检查 positional_deletes["delete_01"]
        ┌───────────┴───────────┐
        ▼                       ▼
  [第 1 个到达的 Task]     [其余 15 个 Task]
   状态设为 Loading         发现状态已是 Loading
   拿到 PosDelLoadGuard     拿到 WaitFor(OwnedNotified)
        │                       │
        ▼ (释放锁后下载 S3)      ▼ (在锁外零占用异步挂起)
   下载 Parquet 并合并进         .await 等待唤醒
   DeleteVector 位图            │
        │                       │
        ▼ 写入状态 Loaded       │
   唤醒所有等待者 ─────────────►┤
                                ▼ 被唤醒后零阻塞共享结果!

  [Cancel Safety]: 若首个 Task 中途取消或 Panic，
  PosDelLoadGuard 的 Drop 会自动清理 Loading 并唤醒等待者，绝不死锁!
```

> **图注（首次出现术语速览）**：
> - **`RwLock`**：读写锁，允许多个读并发，写时独占。
> - **`OwnedNotified` / `Cancel Safety` / `Panic` / `Drop`**：分别是 Tokio 异步事件通知句柄、异步任务中途取消时的安全保障、Rust 运行时异常崩溃以及对象离开作用域时自动触发的析构清理函数。

### 5.3 CoW 重写引擎：`cow_rewrite`

在写路径上，`iceberg-rust` 在 `crates/iceberg/src/cow_rewrite/` 中已经内置了 Copy-on-Write 重写规划与执行模块：它能够接收过滤条件，扫描受影响的旧数据文件，过滤掉被删除或更新的行，利用第 01 章介绍的 `DataFileWriter` 写出干净的新 Parquet 文件，并生成对应的新增/删除文件清单供事务提交。

> **现状透明度说明**：在 `v0.10.1` 中，底层的 `cow_rewrite` 模块与 `PositionDeleteFileWriter` / `EqualityDeleteFileWriter` 均已完备，但面向终端用户的顶层 `Transaction::overwrite()` / `row_delta()` 便捷封装仍在演进补齐中；而在读路径上，V2 Position/Equality Delete 与 V3 Deletion Vector 的规划、裁剪与合并均已全链路打通。

### 5.4 Equality Delete 的分区作用域陷阱与演进兼容

在生产中落地 Equality Delete 时，有一个极易踩坑的架构约束：**Equality Delete 文件只作用于同分区（相同 `partition_spec_id` 且相同 `partition` 元组）的数据文件**（除非表本身未分区，落入 `global_equality_deletes`）。

这意味着什么？
1. 如果你建表时按 `day(event_time)` 分区，而上游 Flink 收到的 Kafka 删除消息 **只包含主键 `order_id`，不包含 `event_time`**，Flink 根本不知道这条历史订单落在哪一天的分区里！如果盲目把删除记录写进“今天”的分区，它永远删不掉“昨天”分区里的旧订单！
2. 正确解法只有两种：要么在 CDC 消息里携带完整的分区键（如 Debezium `before` 镜像中的 `event_time`），要么将表按主键做 `Bucket(N)` 分区（不按时间分区），让同一主键的增删改永远路由到同一个桶内。
3. 更进一步，若表发生过 **分区演进**（例如从 `spec_id = 0` 的按月分区切换到 `spec_id = 1` 的按天分区），新 Spec 下写出的 Equality Delete 同样无法自动跨 Spec 匹配老分区文件，因此在启用 Equality Delete 的表上做分区演进前，务必先完成历史热分区的 Compaction。

---

## 六、工程权衡与生命周期协同：CoW + MoR 混合最佳实践

初学者最常问的一个架构问题是：“我的表到底应该选 CoW 还是 MoR？”

成熟的湖仓架构师的回答永远是：**它们不是非此即彼的二选一，而是同一张表在不同时间阶段上的生命周期协同！**

```text
  [白天 / 实时写入：走 MoR]
    Flink CDC -> 每 30 秒提交：新 DataFile + 微型 Delete (提交耗时秒级)
                                   │
                                   ▼ (每小时 / 单分区 Delete 超阈值)
  [后台 / 异步整理：后台重写 (Rewrite)]
    Compaction -> 读基文件 + 合并所有 Delete -> 写 512 MiB 干净 Parquet
                  原子 Replace 替换旧基文件与 Delete 文件
                                   │
                                   ▼
  [历史 / 冷数据查询：享受纯 CoW 零合并开销的极致读取性能!]
```

（注：具体写入模式通过表属性 `write.delete.mode`、`write.update.mode` 与 `write.merge.mode` 配置，可选 `copy-on-write` 或 `merge-on-read`，由 Spark/Flink 等写入引擎读取生效。）

### 选型决策速查表

| 业务场景 | 推荐写入策略 | 原因与配套动作 |
| :--- | :--- | :--- |
| **月度 GDPR 合规删数 / T+1 离线批量订正** | **Copy-on-Write (CoW)** | 更新频率极低，写一次换取后面 99.9% 分析查询的零合并开销 |
| **BI 看板底层表（读极其密集，写为小时级批任务）** | **Copy-on-Write (CoW)** | 保证交互式查询 P99 延迟极低且稳定 |
| **Flink 实时 CDC 入湖（秒级/分钟级可见）** | **Merge-on-Read (MoR)** | 避免 26 万倍写放大；**必须**配套每小时/每数小时的后台 Compaction |
| **高频流式更新 + 偶尔批处理修正混合表** | **表默认 MoR + 后台定期 Compaction** | 兼得秒级数据新鲜度与长期健康查询性能；有条件优先升级 **V3 Deletion Vector** |

### 必须警惕的适用边界

- **严禁“开了 MoR 却不配 Compaction”**：尤其是 Flink 写 Equality Delete 的表，如果连续运行几周不合并，查询时可能要加载上百万条待删主键并强制读取主键列，查询延迟会从 1 秒恶化到几十分钟甚至直接 OOM。
- **Delete 文件本身也需要合并与过期**：Compaction 用干净新文件替换掉旧数据和旧 Delete 后，老的 Delete 文件依然会被历史快照引用，必须配合 `ExpireSnapshots` 定期清理，才能真正释放 S3 存储空间。

下一章，我们将跳出单表内部，把整个现代 Rust 湖仓生态拼图完整连起来：深入剖析 **REST Catalog（含 Credential Vending）**、**Apache OpenDAL 统一存储层** 以及 **Apache DataFusion 集成契约**。


---

<a id="part-6"></a>

## 05 REST Catalog、OpenDAL 存储抽象与 DataFusion 联动：现代 Rust 湖仓生态全景

## 一、前置背景知识（零门槛）

前四章我们把一张 Iceberg 表内部的全部核心机制彻底掀开了：三层不可变元数据树、OCC 乐观并发提交、隐藏分区、Field ID、四级漏斗剪枝与 CoW/MoR 删除合并。

但在真实的生产环境里，光有表格式规范还跑不起来，你立刻会遇到三个绕不开的系统级集成问题：

1. **谁来保管成千上万张表最新的 `metadata.json` 指针，并仲裁并发提交与访问权限？**
   这就是 **Catalog（元数据目录服务）** 的职责。你可以把它看作整个数据湖的“总登记处与交通警”：它管理 `prod.sales.orders -> s3://.../v42.metadata.json` 的映射，执行原子 CAS 指针切换，并校验谁有权读、谁有权写。
2. **公有云对象存储五花八门，表格式内核如何用同一套代码通吃所有云？**
   生产数据可能同时分布在 AWS S3、Google GCS、阿里云 OSS、Azure ADLS、自建 MinIO（开源 S3 兼容对象存储）/HDFS 与本地开发磁盘上。在 `iceberg-rust` 中，这个问题由 **FileIO + Apache OpenDAL** 彻底解决——用一层极薄的异步抽象屏蔽所有底层存储协议、鉴权签名与重试细节。
3. **Iceberg 只管“存数据、管版本、找文件”，谁来执行 SQL 的 `JOIN`、`GROUP BY`、窗口函数和复杂算子？**
   这就是 **计算引擎**（如 **Apache DataFusion**、Spark、Flink、Trino、RisingWave、DuckDB）的职责。表格式库把表解析成经过剪枝和删除合并的 **Apache Arrow `RecordBatch` 异步流**，计算引擎直接零拷贝接手执行向量化计算。

---

## 二、为什么 REST Catalog 成了跨引擎互操作的终局？

### 早期 Catalog 碎片化的噩梦

在 Iceberg 发展的早期，Catalog 实现极其分裂：AWS 用户用 Glue、Hadoop 存量集群用 Hive Metastore（Thrift RPC）、小团队用 PostgreSQL JDBC（Java 数据库连接标准接口）、还有人直接用文件系统目录。这种碎片化在多语言湖仓时代造成了灾难性的互操作壁垒：

1. **生态重度依赖 JVM 与厚重驱动**：虽然 Hive Metastore 的 Thrift RPC 协议本身跨语言，但其锁语义、历史 Hive jar（Java 归档包）与 SerDe（Hive 序列化/反序列化器）生态深度绑定 JVM，JDBC 驱动也几乎只能跑在 JVM 上；每多出现一种新语言（Rust、Python、C++），社区就得把 Glue、HMS、JDBC、Nessie（支持 Git 风格多表版本控制的目录服务）全部从头重写并维护一遍。
2. **客户端承担过多脏活，服务端零治理空间**：传统 Catalog 只是一个傻瓜 KV（键值）存储（把表名映射到文件路径）。这意味着：
   - 客户端必须直接持有整桶 S3 的高权限 AccessKey/SecretKey（安全审计噩梦）；
   - 元数据合并、提交重试、多表原子事务、表指标上报全部散落在不同版本的客户端里，无法在服务端统一管控和升级。

### REST Catalog 开放规范的破局之道

为了终结这种混乱，Apache Iceberg 社区制定了标准化的 **REST Catalog OpenAPI（标准 REST 接口描述规范）规范**：**不管服务端底层用 PostgreSQL、FoundationDB（分布式强一致事务键值库）还是云厂商自研分布式库，对外全部只暴露一套标准的 HTTP/JSON REST API！**

| 对比维度 | Hive Metastore (HMS) | 云厂商私有 Catalog (Glue 等) | Apache Iceberg REST Catalog |
| :--- | :--- | :--- | :--- |
| **通信协议** | Thrift RPC（锁与生态偏重 JVM） | 各家私有 SDK 与 IAM（身份与访问管理）体系 | **标准 HTTP/JSON + OpenAPI** |
| **多语言接入成本** | 非 JVM 接入极其痛苦 | 每语言需维护独立云 SDK | **极低**（任何语言写 HTTP 客户端即可） |
| **安全模型与凭证管理** | 弱（常需下发整桶密钥） | 强绑定单一云 IAM | **Credential Vending**（按表路径下发短期受限 Token） |
| **服务端高级演进能力** | 几乎无 | 仅限自家云生态 | **服务端扫描规划、多表原子提交、统一审计与指标上报** |
| **代表开源/商业实现** | Apache Hive | AWS Glue | **Apache Polaris、Lakekeeper (Rust)、Unity Catalog、AWS S3 Tables、Snowflake Open Catalog** |

### 杀手级企业特性：Credential Vending（凭证自动下发）

在传统数据湖里，权限管控最令人崩溃的地方在于：**Catalog 管一套表权限，S3 桶策略又管一套路径 IAM 权限，两者极易脱节**。如果为了省事给分析引擎一个宽泛的 S3 只读角色，员工就能绕过 Catalog 直接下载敏感表文件。

REST Catalog 的 **Credential Vending（凭证售卖/动态下发）** 完美终结了这个问题：

```text
  计算引擎 (iceberg-rust)       REST Catalog (Polaris)         AWS S3
            │                             │                      │
            ├─ 1. GET /tables/orders      │                      │
            │     (带 OAuth2 Token) ─────►│                      │
            │                             ├─ 2. 校验 RBAC 权限    │
            │                             ├─ 3. 向 STS 申请凭证   │
            │                             │     限 orders/*, 15m │
            │  ◄── 4. 返回 TableMetadata  │                      │
            │         + Vended Creds ─────┤                      │
            │                             │                      │
            ├─ 5. PrefixedStorage 挂载临时凭证                    │
            │     直接 Range GET 读取 Parquet ──────────────────►│
            │  ◄──────── 6. 返回 Parquet 字节流 ─────────────────┤
```

> **图注（首次出现术语速览）**：**RBAC** 指基于角色的访问控制（Role-Based Access Control）；**STS** 指云安全令牌服务（Security Token Service），用于按需签发带有效期与路径限制的临时云凭证。

整个过程中，客户端先通过 `GET /v1/config` 获取服务端的 `defaults`/`overrides` 配置与 `prefix`，加载表时在请求头携带 `X-Iceberg-Access-Delegation: vended-credentials`，服务端返回 `TableMetadata` 与带 `prefix` 字段的 `storage-credentials` 数组（长查询超过 15 分钟 STS 有效期时可通过 `GET .../tables/{t}/credentials` 续期）。客户端本地不需要配置任何长期 S3 密钥，拿到的临时凭证精确锁定在单张表的路径前缀内且自动过期，既满足最小权限原则，又免除了手工维护成百上千条 S3 Bucket Policy 的痛苦。

---

## 三、`iceberg-rust` 的 Catalog 与 FileIO/OpenDAL 内部架构

### 3.1 `Catalog` 与 `CatalogBuilder`：六种实现一视同仁

在 `iceberg-rust` 中，所有目录实现都统一实现了异步的 `Catalog` trait（包含命名空间 CRUD 增删改查、表生命周期管理、以及核心原子提交入口 `update_table(&self, commit: TableCommit)`），并通过 `CatalogBuilder` 支持统一依赖注入：
- `with_storage_factory(Arc<dyn StorageFactory>)`：注入底层存储工厂；
- `with_kms_client_factory(Arc<dyn KmsClientFactory>)`：为加密表（AES-GCM，带认证的高速对称加密算法）注入 KMS 密钥客户端；
- `with_runtime(Runtime)`：注入自定义 IO / CPU 隔离的 Tokio 运行时。

`iceberg-rust` 内置了 6 种 Catalog 实现，覆盖了从单元测试到多云生产的全部形态：

| Catalog 实现 | 所在 Crate | 原子 CAS 落地机制 | 典型适用场景 |
| :--- | :--- | :--- | :--- |
| `MemoryCatalog` | `iceberg` | 进程内 `Mutex`（互斥锁）锁住状态树 + 客户端写 `metadata.json` | 单元测试、本地原型 |
| `RestCatalog` / `RestSessionCatalog` | `iceberg-catalog-rest` | `POST` 发送 `requirements + updates`，服务端校验返回 `200` 或 `409 Conflict`（标记 `retryable=true`） | **生产首选标准**（Polaris、Lakekeeper、Unity、Tabular 等） |
| `GlueCatalog` | `iceberg-catalog-glue` | AWS Glue `VersionId` 乐观条件更新 | AWS 存量 Glue 数据湖 |
| `HmsCatalog` | `iceberg-catalog-hms` | 读取与 DDL（数据定义语言，如建表/改表）走 Hive Metastore Thrift（注：`v0.10.1` 中 `update_table` 尚未实现，返回 `FeatureUnsupported`） | 存量 Hadoop/Hive 只读兼容与过渡 |
| `SqlCatalog` | `iceberg-catalog-sql` | 关系库事务 + `WHERE metadata_location = ?` 条件更新 | 轻量级自建（SQLite / PostgreSQL） |
| `S3TablesCatalog` | `iceberg-catalog-s3tables` | AWS S3 Tables `UpdateTableMetadataLocation` API + `version_token` 乐观条件更新 | AWS 全托管表格桶 |

### 3.2 `FileIO`、`StorageFactory` 与 Apache OpenDAL 的三层解耦

为了避免把 AWS SDK、GCP（谷歌云）SDK、Azure SDK 全塞进核心 `iceberg` crate，`iceberg-rust` 把文件访问拆成了三层极简抽象：

1. **门面层 `FileIO`**：仅持有三个字段——`config: StorageConfig`、`factory: Arc<dyn StorageFactory>` 和 `storage: Arc<OnceLock<Arc<dyn Storage>>>`。
2. **Trait 抽象层 `Storage` / `StorageFactory`**：定义 `read`、`reader`（支持随机 Range GET）、`write`、`writer`、`delete`、`delete_stream`（流式批量删孤儿文件）等核心原语。核心库仅自带零外部依赖的 `LocalFsStorage` 与 `MemoryStorage`。
3. **云存储实现层 `iceberg-storage-opendal`**：依托 **Apache OpenDAL**，通过 Cargo Feature Flag（`opendal-s3`、`opendal-gcs`、`opendal-oss`、`opendal-azdls`、`opendal-hdfs-native`、`opendal-hf`）按需编译云后端。

这套设计隐藏着三个极其巧妙的分布式工程细节：

- **延迟初始化（`OnceLock`）**：构造 `FileIO` 时不会立刻建立 HTTP 连接池或拉取云凭据，直到第一次真正发生文件读写才触发 `factory.build(&self.config)`。
- **跨进程可序列化（`typetag::serde`）**：在分布式查询集群中，Coordinator 规划出 `FileScanTask` 后需要把 `FileIO` 序列化发给 Worker 节点。`FileIO` 序列化时 **只序列化轻量的 `config` 和带 `#[typetag::serde]` 标记的 `factory`**，自动跳过不可序列化的底层连接池 `storage`；Worker 收到反序列化后，按需懒加载建立自己的连接池！
- **`PrefixedStorage` + OpenDAL 统一中间件层**：
  - `OpenDalStorageFactory::build` 会自动包一层 `PrefixedStorage`，根据文件路径前缀把 IO 请求路由到对应的临时 Vended Credentials `Operator`（完美支撑同一查询同时读多张不同权限表！）；
  - 所有云存储后端由 `iceberg-storage-opendal` 统一装配 OpenDAL 的可选中间件：`TimeoutLayer`（将单次 IO 步骤超时 `io_timeout` 设为默认 **10 秒**，可通过 `opendal.io-timeout-ms` 调整；OpenDAL 另有一个整操作控制超时 `timeout` 默认 60 秒）与 `RetryLayer`（带抖动指数退避自动重试瞬时网络抖动与 S3 `503` 限流）。

---

## 四、计算引擎联动：`iceberg-rust` + Apache DataFusion 集成契约

把整套现代 Rust 湖仓栈纵向拼起来，你会看到一张极其清爽、零胶水序列化拷贝的分层架构：

```text
  ┌────────────────────────────────────────────────────────────────┐
  │                 用户 SQL / 流式计算 / Python 分析               │
  └───────────────────────────────┬────────────────────────────────┘
                                  │
  ┌───────────────────────────────▼────────────────────────────────┐
  │      计算引擎层：Apache DataFusion / RisingWave / PyIceberg     │
  │      SQL 解析 │ 逻辑优化 │ Hash Join │ 聚合窗口 │ 多核调度      │
  └──────────────┬────────────────────────────────▲────────────────┘
                 │ 1. 下推投影列 + Predicate       │ 4. Arrow 流
  ┌──────────────▼────────────────────────────────┴────────────────┐
  │                   表格式内核：Apache iceberg-rust               │
  │ ├─ Catalog: REST (OAuth2/SigV4/Vended) / Glue / HMS / SQL      │
  │ ├─ Scan:    L1/L2 元数据裁剪 + DeleteFileIndex -> Task 流       │
  │ ├─ Reader:  L3/L4 Parquet 裁剪 + Range 合并 + DeleteFilter     │
  │ └─ Inspect: 系统元数据表 (snapshots / manifests / history)     │
  └───────────────────────────────┬────────────────────────────────┘
                                  │ 2. FileIO / PrefixedStorage
  ┌───────────────────────────────▼────────────────────────────────┐
  │            统一存储访问层：Apache OpenDAL (Timeout + Retry)     │
  └─────────┬─────────────┬─────────────┬─────────────┬────────────┘
            ▼             ▼             ▼             ▼
         AWS S3      Google GCS    Aliyun OSS    ADLS / HDFS / FS
```

### DataFusion 与 `iceberg-rust` 的标准对接契约

尽管在 `v0.10.1` 中 DataFusion 适配层已解耦出主仓库独立发版，但 `iceberg-rust` 核心库处处为 DataFusion（以及任何 Arrow 原生引擎）预留了精准的对接钩子：

1. **逻辑规划桥接（`TableProvider`）**：
   - `schema()`：调用 `iceberg::arrow::schema_to_arrow_schema` 把当前 Iceberg `Schema` 映射为 Arrow `Schema`；
   - `supports_filters_pushdown()`：为每个过滤表达式返回 `TableProviderFilterPushDown`（通常返回 `Inexact`，确保 DataFusion 在上层仍会精确复核过滤条件，因为 Iceberg 文件裁剪是保守的）；真正的 `Expr -> iceberg::expr::Predicate` 转换发生在 `scan()` 阶段；
   - `scan(projection, filters)`：构造物理执行计划节点 `IcebergTableScan`。
2. **物理执行桥接（`ExecutionPlan`）**：
   - 调用 `table.scan().select(projected_cols).with_filter(predicate).build()?.plan_files().await?` 拿到流式 `FileScanTaskStream`；
   - 交给 `table.reader_builder().build().read(tasks)?` 产出的 `ArrowRecordBatchStream`，包装成 DataFusion 的 `SendableRecordBatchStream` 直接接入上游 Filter / Join / Aggregate 算子。
3. **物理排序属性透传（辅助消除全量重排）**：
   `FileScanTask` 携带了 `sort_order_id` 与 `sort_order: Option<SortOrderRef>`。注意单个文件内部有序并不等于拼接流全局有序，且 Iceberg 的 `sort_order_id` 本质是写入端提示（且需 MoR 删除过滤保持行序）；但在满足单分区单文件等前提下，DataFusion 可借此声明分区内有序性，用更轻量的 `SortPreservingMergeExec` 替代昂贵的全量 `SortExec`。
4. **内置元数据检查表（`inspect` 模块）**：
   无需写脚本手工解包 Avro，`iceberg-rust` v0.10.1 的 `inspect` 模块可直接把 `snapshots`、`manifests`、`history` 等元数据系统表转化为标准 Arrow `RecordBatch` 流（更多表如 `files` 可配合 Spark/Java 查看），让运维和 DBA 直接用 SQL 检查表的健康度。

### 4.1 主流 REST Catalog 服务端选型速览

如果你准备在生产环境中为 `iceberg-rust` 选配一个 REST Catalog 服务端，当前社区和云厂商生态主要有三类成熟选择：

| 服务端方案 | 技术栈与定位 | 核心亮点 | 适用团队 |
| :--- | :--- | :--- | :--- |
| **Apache Polaris** | Java（Snowflake 开源并捐赠给 Apache） | 原生深度支持 Iceberg REST 规范、细粒度 RBAC 与 Credential Vending，社区活跃度极高 | 中大型团队自建统一多引擎湖仓 |
| **Lakekeeper** | **纯 Rust 编写**（PostgreSQL 后端） | 单二进制轻量部署、毫秒级响应、极低内存占用，与 `iceberg-rust` / DataFusion 组成纯 Rust 湖仓栈 | 偏好轻量运维、云原生容器部署的团队 |
| **AWS S3 Tables / Snowflake Open Catalog / Unity Catalog** | 全托管云服务 | 免运维高可用，部分自带全自动后台 Compaction 与快照过期 | 希望把表维护黑盒托管给云厂商的团队 |

### 4.2 分布式执行端到端串联追踪

为了把 Catalog、`FileIO`、OpenDAL 和计算引擎彻底融会贯通，来看一条分布式 SQL（例如在 10 台 DataFusion Worker 上执行 `SELECT tenant_id, SUM(amount) FROM prod.orders WHERE event_time >= '2026-06-01' GROUP BY tenant_id`）的完整生命周期：

1. **Coordinator 鉴权与加载表**：通过 `RestCatalog::load_table("prod.orders")` 向 Polaris 发起 HTTP GET，拿到 `TableMetadata` 以及附带的 15 分钟有效 Vended Credentials；`OpenDalStorageFactory` 自动将其装配进 `PrefixedStorage`；
2. **Coordinator 流式扫描规划**：调用 `table.scan().select(["tenant_id", "amount"]).with_filter(pred).build()?.plan_files()`，热节点直接命中 Moka 内存缓存，毫秒级剪枝产出 80 个 `FileScanTask`；
3. **跨网络分发任务**：Coordinator 将 80 个 `FileScanTask` 连同可序列化的 `FileIO`（含 `StorageConfig`（注意其中携带短期临时 Vended Credentials，须通过加密内网 RPC 传输）和 `typetag` 标记的 `OpenDalStorageFactory`，不含连接池）切分下发给 10 台 Worker（每台 8 个任务）；
4. **Worker 懒初始化并发读取**：每台 Worker 反序列化出 `FileIO` 后，首次读 S3 时通过 `OnceLock` 懒构建各自的 OpenDAL `Operator`，并发执行 512 KiB Footer 预取、1 MiB Range 合并与 `DeleteFilter` 单飞去重，产出 Arrow `RecordBatch` 流；
5. **本地局部聚合 + Shuffle 汇总**：各 Worker 在本地完成局部 `SUM(amount)`，仅将极小的聚合中间结果通过 Shuffle（分布式节点间按 Key 重分布数据）汇总返回用户——全链路无需 S3 `LIST` 请求，也不需要在集群各节点分发长期云密钥。

### 4.3 企业级表加密与元数据缓存失效策略

在金融、医疗与多租户 SaaS（软件即服务）场景中，仅靠云存储服务端加密（SSE-S3）往往不够，合规要求实现 **客户端端到端加密（Iceberg Table Encryption）**。按照 Iceberg 加密规范：
- 数据文件采用 **Parquet Modular Encryption（模块化列加密）**，Manifest 与 ManifestList 采用 **AES-GCM Stream 格式（AGS1）**；
- 在表属性中配置 `encryption.key-id`（主密钥 ID）与 `encryption.data-key-length`（默认 16 字节即 AES-128，可选 AES-256），并在 `CatalogBuilder` 中通过 `with_kms_client_factory` 注入企业 KMS 客户端；密钥元数据保存在文件级 `key_metadata` 与 V3 表级 `encryption_keys` 中。`iceberg-rust` v0.10.1 已在 `crates/iceberg/src/encryption/` 实现了核心的 `AesGcmCipher`、AES-GCM 流与 KMS 抽象原语。

此外，`RestSessionCatalog` 在 `update_table` 发起 `POST` 提交前会调用 `client.invalidate_table(context, ident)` 清理本地表会话缓存（注：若在 `POST` 在途期间有并发 `load_table`，极端情况下仍可能短暂缓存旧版本，生产高一致场景应结合刷新或版本校验）。

### 4.4 值得复用的 5 条 `iceberg-rust` Rust 系统工程范式

即使你不写表格式，通读 `iceberg-rust` 的架构也能提炼出 5 条极高价值的 Rust 大型系统设计经验：

1. **用类型系统消灭非法状态（Make Illegal States Unrepresentable）**：用 `Option<SnapshotRowRange>` 打包 V3 的 `first_row_id` 与 `added_rows`，在编译期根除“半填状态”；用 `DeleteFileIndexState` 枚举清晰建模 `Populating / Populated(Box<...>) / Failed(Box<Error>)`，并用 `Box`（Rust 堆内存智能指针）装箱大变体控制栈帧体积。
2. **IO 与 CPU 运行时显式隔离**：`TableScan` 把 S3 网络拉取放进 `rt.io()`，把 Avro/Parquet 解码与表达式裁剪放进 `rt.cpu()`，防止计算密集型协程饿死网络心跳与超时检测。
3. **`RwLock` + `Notify` + RAII 守卫实现取消安全的 Single-Flight**：`DeleteFilter` 的 `PosDelLoadGuard` 确保并发任务不重复下载同一 Delete 文件，且即便加载协程被外部 Cancel 或 Panic，`Drop` 仍会可靠唤醒全部等待者。
4. **`StorageFactory` + `typetag` + `OnceLock` 解耦配置与运行时连接池**：让 `FileIO` 既能在进程内高效复用 HTTP 连接池，又能无缝序列化跨网络发往分布式 Worker。
5. **正交 Trait 泛型组合优于深层继承**：四层 Writer（`FileWriter -> RollingFileWriter -> DataFileWriter -> FanoutWriter/ClusteredWriter`）通过泛型静态分发自由拼装，避免庞大的基类继承层次。

---

## 五、开放生态的终局价值与选型边界

### 开放湖仓的长期红利

- **真正告别厂商锁定（Zero Vendor Lock-in）**：文件是开放的 Parquet，表元数据是开放的 Iceberg，目录协议是开放的 REST Catalog，内存交换是开放的 Apache Arrow。你可以今天用 Flink 实时写入、明天用 DataFusion/Rust 做亚秒级微服务查询、后天用 Snowflake 或 BigQuery 跑全公司 BI，全程 **0 字节数据搬迁**。
- **跨语言统一内核（PyO3 红利）**：借助 `bindings/python`，Python 数据科学栈（PyIceberg / Polars）可以把耗时的 Manifest 解析、裁剪求值与 Parquet 扫描逐步下沉到 `iceberg-rust`，既保留 Python 的开发效率，又拿满 Rust 的原生吞吐。

### 生产落地的三条底线原则

1. **所有读写必须统一收敛到 Catalog 守门**：严禁任何外部脚本绕过 Catalog 直接去 S3 删文件或手工覆盖目录，也严禁不同引擎混用不同的 Catalog 实例（例如一边用 Glue、一边用 HMS）指向同一 S3 路径，否则必然触发脑裂（Split-Brain）与数据丢失。
2. **明确表维护责任归属**：自建 REST Catalog（如开源 Polaris / Lakekeeper）虽然自由度最高，但必须配套定期运行的 Compaction、Snapshot Expiration 和 Orphan File Cleanup；如果团队规模小、不想投入专职平台运维，优先考虑自带全托管表维护的服务（如 AWS S3 Tables 等托管 Iceberg 服务）。
3. **不盲目“一湖包打天下”**：OLTP 高并发点查点改继续交给 PostgreSQL/MySQL；海量分析、流批一体、AI 训练数据集版本管理与多引擎共享，才是 Apache Iceberg + `iceberg-rust` 的主场。

至此，我们已经完整走通了 Apache Iceberg 与 `iceberg-rust` 的全部核心原理。但在真实生产环境中，“懂原理”和“稳运行”之间还隔着一整套运维、调优和排障经验——下一章（第 06 章），我们将直接给出 **生产级表维护手册、配置调优矩阵、五大故障排错指南以及十大高频架构/面试深水题**。


---

<a id="part-7"></a>

## 06 生产调优、表维护实战、排错指南与十大架构 FAQ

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


---

<a id="part-8"></a>

## 附录：Apache Iceberg 与 iceberg-rust 核心术语表（Glossary）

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

