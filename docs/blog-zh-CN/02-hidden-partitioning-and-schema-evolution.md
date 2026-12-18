# 02 隐藏分区、原地分区演进与 Field ID：如何零数据重写搞定 PB 级表演进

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
