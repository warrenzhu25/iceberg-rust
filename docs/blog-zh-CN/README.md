> **在线阅读**：[单页完整版 Markdown（浏览器直接预览）](iceberg-rust-blog-full.md) · [Kindle EPUB 下载（2:1 等宽字体）](iceberg-rust-blog-zh-CN.epub) · [进阶：源码导读系列](../study-guide/README.md)

# Apache Iceberg 与 iceberg-rust 原理与架构设计：独立成书的现代湖仓内核指南

> 一本面向普通软件工程师、数据工程师与系统架构师的 **完全自包含（Standalone）技术专著**。不需要提前了解数据湖、Hive Metastore、Avro Manifest、写时复制与读时合并，也不需要翻开几万行 Rust 源码——单凭阅读本书（或导出的 Kindle EPUB），你就能从第一性原理到生产调优，彻底掌握 Apache Iceberg 表格式规范与 `iceberg-rust` 的核心架构、内部数据结构、算法流水线与工程权衡。

---

## 本书能为你彻底解决哪些疑问？

如果你写过后端业务系统、用过 MySQL，或者把日志存进过 AWS S3，面对“湖仓一体（Lakehouse）”时往往会被一连串硬核问题卡住：

- 把 Parquet 直接扔进 S3 文件夹不就能查了吗，为什么对象存储的四条物理定律逼出了 **开放表格式**？
- 对象存储连原子重命名目录都不支持，Apache Iceberg 怎么靠 `metadata.json -> ManifestList -> Manifest -> DataFile` 三层树和一次 **CAS 指针切换** 变出 ACID 事务与 PB 级毫秒回滚？
- 为什么传统表改个列名会触发“僵尸数据复活”、换个分区粒度要全表重算，而 Iceberg 靠 **隐藏分区** 与 **全局唯一 Field ID** 0 字节重写就能原地演进？
- 一张 100 TB、50 万文件的表，怎么通过 **四级漏斗剪枝**、**512 KiB Footer 预取** 和 **IO/CPU 隔离流式规划**，在读 1 字节 Parquet 前跳过 99% 的数据？
- 文件不可变的前提下如何做行级 `UPDATE` / `DELETE`？**CoW vs MoR** 的 26 万倍写放大账本怎么算？Position Delete、Equality Delete、V3 Deletion Vector 与 `Sequence Number` 如何协同？
- **REST Catalog（Credential Vending）**、**Apache OpenDAL** 与 **Apache DataFusion** 如何拼出零厂商锁定的现代 Rust 湖仓栈？
- 真正上生产后，小文件合并、Manifest 重写、快照过期、孤儿文件安全窗口、`409` 重试风暴与 S3 `503` 限流到底怎么调、怎么查？

---

## 全书阅读路线图（7 章正文 + 核心术语表）

全书共 **7 章 + 1 份分类术语表**，每章坚持 **零门槛前置背景 -> 竞品痛点与定量对比 -> 内部数据结构与流程深潜 -> 性能收益与适用边界** 的叙事脉络，直接把内部核心结构体、默认配置值和真实数量级账本摊开讲透：

| 章节 | 文件 | 核心主题 | 你将彻底掌握的内容 |
| :--- | :--- | :--- | :--- |
| 第 00 章 | [00-why-apache-iceberg.md](00-why-apache-iceberg.md) | 为什么需要 Apache Iceberg 与 iceberg-rust | 对象存储物理四定律；Hive 目录表五大噩梦（带数量级账本）；Iceberg vs Delta Lake vs Hudi 三国杀；`iceberg-rust` 模块化架构与非 JVM 生态定位 |
| 第 01 章 | [01-metadata-tree-and-acid-snapshots.md](01-metadata-tree-and-acid-snapshots.md) | 三层元数据树、不可变快照与乐观并发写入 | JSON/Avro/Parquet 分工；`TableMetadata`/`Snapshot`/`ManifestFile`/`ManifestEntry`/`DataFile` 拆解；四层可组合 Writer；OCC + CAS 冲突重试与 `TransactionAction::State`；时间旅行与分支/WAP |
| 第 02 章 | [02-hidden-partitioning-and-schema-evolution.md](02-hidden-partitioning-and-schema-evolution.md) | 隐藏分区、原地分区演进与 Field ID | 全部标准 `Transform` 与 Inclusive/Strict 谓词投影数学；多 `spec_id` 共存原地演进；对象存储哈希前缀防热点；全局唯一 Field ID、`Schema` 双向索引与 `NameMapping` 存量迁移 |
| 第 03 章 | [03-scan-planning-and-pruning.md](03-scan-planning-and-pruning.md) | 扫描规划与四级漏斗剪枝 | Zone Map 与 Bloom Filter；ManifestList -> ManifestFile -> Parquet -> Arrow 四级漏斗剪枝；`InclusiveMetricsEvaluator` 精确规则；`TableScan` 异步流式背压、IO/CPU 隔离与 Moka 缓存 |
| 第 04 章 | [04-cow-vs-mor-and-delete-files.md](04-cow-vs-mor-and-delete-files.md) | 写时复制 CoW 与读时合并 MoR | CoW vs MoR 写放大/读放大定量账本；Position Delete、Equality Delete 与 V3 Deletion Vector；`Sequence Number` 代数规则；`DeleteFileIndex` 五维索引与 `DeleteFilter` 单飞加载 |
| 第 05 章 | [05-rest-catalog-opendal-and-tradeoffs.md](05-rest-catalog-opendal-and-tradeoffs.md) | REST Catalog、OpenDAL 与 DataFusion 联动 | 六种 Catalog 对比；REST Catalog 与 Credential Vending；`FileIO`（`OnceLock` + `typetag`）与 OpenDAL `PrefixedStorage`；DataFusion 对接契约与 5 条 Rust 系统设计范式 |
| 第 06 章 | [06-production-tuning-pitfalls-and-faq.md](06-production-tuning-pitfalls-and-faq.md) | 生产调优、表维护实战、排错指南与十大 FAQ | 四大表维护支柱（Compaction / Manifest Rewrite / ExpireSnapshots / Orphan Cleanup 安全窗口）；全量参数调优矩阵；五大故障排错处方；十大高频架构/面试深水题 |
| 附录 | [glossary.md](glossary.md) | 核心术语表（Glossary） | 28 个高频湖仓与 Rust 系统工程术语，分类汇总中英文对照、通俗释义、工程例子与章节索引 |

---

## 按角色推荐阅读路径

- **后端 / 分布式系统工程师（从零入坑湖仓）**：按顺序通读 `00 -> 01 -> 02 -> 03 -> 04 -> 05 -> 06`，遇到陌生缩写随时翻阅 [glossary.md](glossary.md)。
- **数据平台工程师 / DBA（关注生产落地与排障）**：重点精读 `01`（快照与提交）、`04`（CoW/MoR 权衡）与 `06`（四大维护任务、参数矩阵与五大故障处方）。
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
