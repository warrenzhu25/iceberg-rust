# 04 写时复制 CoW 与读时合并 MoR：位置删除、等值删除与实时更新的工程权衡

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
