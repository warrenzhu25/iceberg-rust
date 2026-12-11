# 01 三层元数据树与不可变快照：如何在对象存储 S3 上实现 ACID 事务与时间旅行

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
