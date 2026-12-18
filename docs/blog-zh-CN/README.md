> **在线阅读**：[单页完整版 Markdown（浏览器直接预览）](iceberg-rust-blog-full.md) · [Kindle EPUB 下载（2:1 等宽字体）](iceberg-rust-blog-zh-CN.epub) · [进阶：源码导读系列](../study-guide/README.md)

# Apache Iceberg 与 iceberg-rust 原理与架构设计：独立成书的现代湖仓内核指南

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
