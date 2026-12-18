# 04 写时复制 CoW 与读时合并 MoR：删除文件、Sequence Number 与单飞合并引擎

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
