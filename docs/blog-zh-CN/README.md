> **在线阅读**：[单页完整版 Markdown（浏览器直接预览）](iceberg-rust-blog-full.md) · [Kindle EPUB 下载（2:1 等宽字体）](iceberg-rust-blog-zh-CN.epub) · [进阶：源码导读系列](../study-guide/README.md)

# Apache Iceberg 与 iceberg-rust 原理与架构设计：从零读懂现代湖仓一体表格式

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
