# 第 1 章：Iceberg 表规范与三级元数据树

## 1.1 背景：为什么传统 Hive 表在对象存储上频频失效？

在 Hadoop HDFS 时代，Apache Hive 定义了一套极其直观的表组织方式：**目录即分区，文件即数据**。一个按天分区的表在文件系统中看起来就像 `/warehouse/orders/dt=2025-01-01/part-0001.parquet`。每次查询时，引擎先向 Hive Metastore（HMS）查询有哪些分区目录，再去文件系统里列出每个目录下的所有文件，然后把它们交给计算节点读取。

这套模式在本地 HDFS 上运行良好，但迁移到 S3、GCS、OSS 等云对象存储后，几乎每一个设计假设都开始崩塌：

1. **`LIST` 操作延迟高且费用昂贵**：对象存储没有真正的“目录”，`LIST` 本质上是按前缀扫描全局键值索引。当一个表有数万个分区、数百万个文件时，光是在查询计划阶段遍历目录就可能耗时数十秒甚至数分钟，而且云厂商还会按请求次数计费。
2. **缺乏原子重命名与事务隔离**：HDFS 的目录 `rename` 是原子的，而对象存储的“重命名”其实是“复制对象 + 删除原对象”。写入任务在写到一半时崩溃，或者读写并发执行时，读者极易看到半成品文件，产生脏读或作业失败。
3. **分区列暴露且难以演进**：Hive 强制用户把分区值作为显式物理列（如 `dt`）存进目录路径。如果查询语句只写了 `WHERE event_time >= '2025-01-01 00:00:00'` 而漏写了 `AND dt >= '2025-01-01'`，引擎就会触发灾难性的全表扫描；更糟的是，如果业务增长需要把“按天分区”改成“按小时分区”，几乎只能新建表并全量重写历史数据。
4. **按列名或位置绑定导致的 Schema 演进陷阱**：在 Hive 中删除一列再新增一个同名列，旧 Parquet 文件里的老数据可能会“诈尸”重新出现在新列中。

Apache Iceberg 的破局思路非常彻底：**放弃用文件系统目录作为表的唯一真相来源（Source of Truth），改用一套不可变、带版本号的显式文件清单树来精确追踪表的每一个状态。**

---

## 1.2 三级元数据树：把“找文件”变成 O(1) 指针跳转与树剪枝

在 Iceberg 中，表的状态不再靠扫描目录推断，而是通过一条清晰的指针链组织成三层元数据树：

```text
Catalog（保存当前 metadata.json 路径，提供原子指针切换）
   │
   ▼
[第 1 层] TableMetadata (vN.metadata.json)
   │  记录表 UUID、Schema 列表、PartitionSpec 列表、SortOrder、所有历史 Snapshot
   │  current_snapshot_id ──► Snapshot (snapshot_id, sequence_number, manifest_list 路径)
   │
   ▼
[第 2 层] ManifestList (snap-<id>.avro)
   │  每个 Snapshot 对应一个 ManifestList 文件
   │  内部包含多条 ManifestFile 记录（每条记录保存一个 Manifest 的路径、增删文件数、分区值上下界摘要）
   │
   ▼
[第 3 层] ManifestFile (<uuid>-m0.avro)
   │  内部包含多条 ManifestEntry 记录（状态：ADDED / EXISTING / DELETED）
   │  每条 Entry 包裹一个 DataFile（数据文件或 Delete 文件的路径、行数、各列 lower_bounds / upper_bounds、null_value_counts）
   │
   ▼
[数据层] 不可变的 Parquet / ORC / Avro 数据文件与 Delete 文件
```

这种三层设计带来了三个立竿见影的工程收益：

| 元数据层级 | 物理格式 | 核心存储内容 | 工程作用 |
| --- | --- | --- | --- |
| TableMetadata | JSON | 表级全局配置、历史 Schema/PartitionSpec、所有有效 Snapshot 索引 | 快速获取当前快照与历史快照，支持时间旅行与表演进 |
| ManifestList | Avro | 单个 Snapshot 包含的所有 ManifestFile 列表及其分区值范围摘要 | 允许写操作复用未变更的 ManifestFile（无需每次重写全部元数据），并在读阶段完成第一级分区裁剪 |
| ManifestFile | Avro | 具体 DataFile / DeleteFile 的路径、分区元组、列级统计信息（Min/Max/Null/NaN 计数） | 无需向对象存储发送 `LIST` 请求，直接基于列统计信息完成第二级文件裁剪 |

---

## 1.3 核心源码导读：元数据树的数据结构

### 1.3.1 顶层入口：`TableMetadata`

在 `iceberg-rust` 中，整张表的元数据定义在 `crates/iceberg/src/spec/table_metadata.rs:70-142`。注意它不仅支持 V1/V2 规范，还已经内置了 V3 规范的 Row Lineage（`next_row_id`）与表加密密钥（`encryption_keys`）：

```rust
// crates/iceberg/src/spec/table_metadata.rs:70-142
pub struct TableMetadata {
    /// 表格式版本（V1 / V2 / V3）
    pub(crate) format_version: FormatVersion,
    /// 表的全局唯一 UUID
    pub(crate) table_uuid: Uuid,
    /// 表的根存储路径（如 s3://bucket/warehouse/db/tbl）
    pub(crate) location: String,
    /// 表当前最高的单调递增序列号（用于确定 Delete 文件与 Data 文件的先后关系）
    pub(crate) last_sequence_number: i64,
    /// 最后更新时间戳（毫秒）
    pub(crate) last_updated_ms: i64,
    /// 已分配的最大列 ID，新增列时在此基础上递增，绝不复用旧 ID
    pub(crate) last_column_id: i32,
    /// 历史所有 Schema 的映射表（schema_id -> Arc<Schema>）
    pub(crate) schemas: HashMap<i32, SchemaRef>,
    /// 当前生效的 schema_id
    pub(crate) current_schema_id: i32,
    /// 历史所有分区规范的映射表（spec_id -> Arc<PartitionSpec>）
    pub(crate) partition_specs: HashMap<i32, PartitionSpecRef>,
    /// 写入器默认使用的分区规范
    pub(crate) default_spec: PartitionSpecRef,
    /// 默认分区规范对应的分区元组类型
    pub(crate) default_partition_type: StructType,
    /// 已分配的最大分区字段 ID
    pub(crate) last_partition_id: i32,
    /// 表级属性（例如 commit.retry.num-retries、write.parquet.* 等）
    pub(crate) properties: HashMap<String, String>,
    /// 当前 main 分支指向的快照 ID（空表时为 None）
    pub(crate) current_snapshot_id: Option<i64>,
    /// 所有尚未过期的有效快照（snapshot_id -> Arc<Snapshot>）
    pub(crate) snapshots: HashMap<i64, SnapshotRef>,
    /// 快照变更历史日志（用于按时间戳做 Time Travel）
    pub(crate) snapshot_log: Vec<SnapshotLog>,
    /// 历史 metadata.json 文件位置日志
    pub(crate) metadata_log: Vec<MetadataLog>,
    /// 历史排序规范列表
    pub(crate) sort_orders: HashMap<i64, SortOrderRef>,
    /// 默认排序规范 ID
    pub(crate) default_sort_order_id: i64,
    /// 分支（branch）与标签（tag）引用表，默认包含 "main"
    pub(crate) refs: HashMap<String, SnapshotReference>,
    /// 表统计文件（如 Puffin）与分区统计文件
    pub(crate) statistics: HashMap<i64, StatisticsFile>,
    pub(crate) partition_statistics: HashMap<i64, PartitionStatisticsFile>,
    /// 表加密密钥映射
    pub(crate) encryption_keys: HashMap<String, EncryptedKey>,
    /// V3 Row Lineage 下一个待分配的行 ID
    pub(crate) next_row_id: u64,
}
```

这里的 `HashMap<i32, SchemaRef>` 与 `HashMap<i32, PartitionSpecRef>` 揭示了一个关键设计：**旧版本的 Schema 和 PartitionSpec 不会因为表演进而被覆盖删除**。因为历史快照和尚未重写的旧数据文件仍然依赖旧的 `schema_id` 和 `spec_id` 来正确解码。

### 1.3.2 快照节点：`Snapshot`

每一个成功提交的事务都会在 `TableMetadata.snapshots` 中追加一个不可变的 `Snapshot`（`crates/iceberg/src/spec/snapshot.rs:83-120`）：

```rust
// crates/iceberg/src/spec/snapshot.rs:83-120
#[derive(Debug, PartialEq, Eq, Clone, TypedBuilder)]
#[builder(field_defaults(setter(prefix = "with_")))]
pub struct Snapshot {
    /// 唯一快照 ID
    pub(crate) snapshot_id: i64,
    /// 父快照 ID，构成快照血缘链（首个快照为 None）
    #[builder(default = None)]
    pub(crate) parent_snapshot_id: Option<i64>,
    /// 单调递增序列号，决定 Delete 文件能作用于哪些更早写入的数据文件
    pub(crate) sequence_number: i64,
    /// 快照创建时间戳（毫秒）
    pub(crate) timestamp_ms: i64,
    /// 指向该快照专属 ManifestList（Avro）的文件路径
    #[builder(setter(into))]
    pub(crate) manifest_list: String,
    /// 操作摘要（包含 Operation::Append / Replace / Overwrite / Delete 及统计指标）
    pub(crate) summary: Summary,
    /// 创建该快照时表的 current_schema_id
    #[builder(setter(strip_option(fallback = schema_id_opt)), default = None)]
    pub(crate) schema_id: Option<SchemaId>,
    /// 加密密钥 ID
    #[builder(default)]
    pub(crate) encryption_key_id: Option<String>,
    /// V3 行级血缘范围（将 first_row_id 与 added_rows 打包在一个 Option 中，用类型系统杜绝半填状态）
    pub(crate) row_range: Option<SnapshotRowRange>,
}
```

值得留意注释中作者的一段精彩说明（`crates/iceberg/src/spec/snapshot.rs:115-118`）：Java 实现把 `first_row_id` 和 `added_rows` 拆成两个可空字段，必须在运行时反复检查“是否一个为空而另一个非空”；而 `iceberg-rust` 用 `Option<SnapshotRowRange>` 在编译期就消除了非法状态。这是典型的 Rust 类型驱动设计。

### 1.3.3 ManifestList 条目：`ManifestFile`

顺着 `Snapshot.manifest_list` 路径读取 Avro 文件，就会得到一组 `ManifestFile` 记录（`crates/iceberg/src/spec/manifest_list/manifest_file.rs:27-106`）：

```rust
// crates/iceberg/src/spec/manifest_list/manifest_file.rs:27-106 (节选核心字段)
pub struct ManifestFile {
    /// Manifest Avro 文件的路径
    pub manifest_path: String,
    /// Manifest 文件字节大小
    pub manifest_length: i64,
    /// 写入该 Manifest 时使用的分区规范 ID
    pub partition_spec_id: i32,
    /// 区分该 Manifest 追踪的是数据文件（Data = 0）还是删除文件（Deletes = 1）
    pub content: ManifestContentType,
    /// 该 Manifest 加入表时的序列号
    pub sequence_number: i64,
    /// 该 Manifest 中所有存活文件的最小数据序列号
    pub min_sequence_number: i64,
    /// 添加该 Manifest 的快照 ID
    pub added_snapshot_id: i64,
    /// ADDED / EXISTING / DELETED 文件数与行数统计
    pub added_files_count: Option<u32>,
    pub existing_files_count: Option<u32>,
    pub deleted_files_count: Option<u32>,
    pub added_rows_count: Option<u64>,
    pub existing_rows_count: Option<u64>,
    pub deleted_rows_count: Option<u64>,
    /// 每个分区字段的摘要（是否含 null/NaN、下界 lower_bound、上界 upper_bound）
    /// 第一级分区裁剪直接读取这里的摘要，不命中则连 Manifest 文件本身都无需下载
    pub partitions: Option<Vec<FieldSummary>>,
    pub key_metadata: Option<Vec<u8>>,
    pub first_row_id: Option<u64>,
}
```

### 1.3.4 Manifest 条目与数据文件：`ManifestEntry` 与 `DataFile`

只有通过了 `ManifestFile.partitions` 第一级裁剪的 Manifest 才会被真正读取。每个 Manifest 内部由多条 `ManifestEntry` 组成（`crates/iceberg/src/spec/manifest/entry.rs:38-66`），用于追踪文件的生命周期（`Added` / `Existing` / `Deleted`），而每条 Entry 的核心载荷就是 `DataFile`（`crates/iceberg/src/spec/manifest/data_file.rs:38-145`）：

```rust
// crates/iceberg/src/spec/manifest/entry.rs:38-66
pub struct ManifestEntry {
    /// 文件状态：Existing(0) / Added(1) / Deleted(2)
    pub status: ManifestStatus,
    /// 添加或删除该文件的快照 ID；为 None 时从所属 ManifestFile 继承
    pub snapshot_id: Option<i64>,
    /// 数据序列号；为 None 且状态为 Added 时从所属 ManifestFile 继承
    pub sequence_number: Option<i64>,
    /// 文件序列号
    pub file_sequence_number: Option<i64>,
    /// 实际的文件路径、分区元组与列级统计信息
    pub data_file: DataFile,
}
```

注意 `ManifestEntry::inherit_data`（`crates/iceberg/src/spec/manifest/entry.rs:107-120`）：当写入器写入新的 Manifest 时，往往还不知道最终提交分配到的 `snapshot_id` 和 `sequence_number`（因为在乐观并发重试时可能变），所以可以把这两个字段留空，读取时直接从父级 `ManifestFile` 继承——这让 Manifest 文件在 OCC 冲突重试时无需重写即可直接复用！

再看 `DataFile` 中最核心的裁剪武器——以 `column_id` 为键的列级统计信息（`crates/iceberg/src/spec/manifest/data_file.rs:38-145`）：

```rust
// crates/iceberg/src/spec/manifest/data_file.rs:38-145 (节选核心字段)
pub struct DataFile {
    /// 文件内容类型：Data / PositionDeletes / EqualityDeletes
    pub(crate) content: DataContentType,
    /// 完整 URI 路径（含 scheme，如 s3://...）
    pub(crate) file_path: String,
    /// 物理格式：Avro / Orc / Parquet / Puffin
    pub(crate) file_format: DataFileFormat,
    /// 该文件对应的分区值元组
    pub(crate) partition: Struct,
    /// 文件内记录总数（对于 Deletion Vector 则是被删行数）
    pub(crate) record_count: u64,
    /// 文件总字节数（读取 Parquet Footer 时可直接用于计算偏移，省去一次 HEAD/stat 请求）
    pub(crate) file_size_in_bytes: u64,
    /// 各列磁盘占用、总值数、Null 数、NaN 数（全部以 column_id 为 key）
    pub(crate) column_sizes: HashMap<i32, u64>,
    pub(crate) value_counts: HashMap<i32, u64>,
    pub(crate) null_value_counts: HashMap<i32, u64>,
    pub(crate) nan_value_counts: HashMap<i32, u64>,
    /// 各列的最小值与最大值（以 column_id 为 key，用于第二级文件裁剪）
    pub(crate) lower_bounds: HashMap<i32, Datum>,
    pub(crate) upper_bounds: HashMap<i32, Datum>,
    /// Parquet Row Group 切分偏移量
    pub(crate) split_offsets: Option<Vec<i64>>,
    /// 仅当 content == EqualityDeletes 时有效：指明哪些列 ID 参与等值删除匹配
    pub(crate) equality_ids: Option<Vec<i32>>,
    /// 排序规范 ID
    pub(crate) sort_order_id: Option<i32>,
}
```

---

## 1.4 Schema 演进：为什么全靠全局唯一的 Field ID？

在 Iceberg 中，每一列（包括嵌套 Struct、List 元素、Map 的 Key 和 Value）在创建时都会分配一个永不复用的整数 `field_id`（保存在 `TableMetadata.last_column_id` 中单调递增）。无论是 Parquet 文件头里的 `PARQUET:field_id`，还是 `DataFile` 里的 `lower_bounds` / `upper_bounds`，**底层存储一律认 ID 不认名字**。

打开 `crates/iceberg/src/spec/schema/mod.rs:64-81`，可以看到 `Schema` 在内存中预先构建了多张双向索引表：

```rust
// crates/iceberg/src/spec/schema/mod.rs:64-81
pub struct Schema {
    r#struct: StructType,
    schema_id: SchemaId,
    highest_field_id: i32,
    identifier_field_ids: HashSet<i32>,

    alias_to_id: BiHashMap<String, i32>,
    /// 通过 field_id O(1) 查找列定义（读 Parquet、做裁剪时的核心索引）
    id_to_field: HashMap<i32, NestedFieldRef>,

    /// 大小写敏感与不敏感的列名到 field_id 映射（用于 SQL 谓词绑定）
    name_to_id: HashMap<String, i32>,
    // None 表示多个列转小写后发生重名冲突
    lowercase_name_to_id: HashMap<String, Option<i32>>,
    id_to_name: HashMap<i32, String>,

    /// 通过 field_id O(1) 访问嵌套结构中的字段值
    field_id_to_accessor: HashMap<i32, Arc<StructAccessor>>,
}
```

有了这套机制，所有常见 Schema 演进都可以做成**零数据重写的纯元数据操作**：

| 演进操作 | 底层机制 | 是否需要重写旧数据文件 |
| --- | --- | --- |
| 重命名列（Rename） | 修改 `name_to_id` 中该 `field_id` 对应的名字，ID 不变 | 否 |
| 新增列（Add） | 分配新 `field_id = last_column_id + 1`，旧文件缺少该 ID 时读取端补 `NULL` 或 V3 默认值 | 否 |
| 删除列（Drop） | 从新 Schema 中移除该 `field_id`；即使后续新增同名列，也会获得新 ID，绝不会误读旧数据 | 否 |
| 类型拓宽（Promote） | 如 `int -> long`、`float -> double`，读取端按新 Schema 自动做安全类型提升 | 否 |
| 调整列顺序（Reorder） | 仅改变 `StructType` 字段顺序，`field_id` 映射不受影响 | 否 |

---

## 1.5 隐藏分区（Hidden Partitioning）与分区演进

Hive 的另一个顽疾是把分区逻辑泄露给了业务查询者。Iceberg 引入了**隐藏分区**：分区不再是一个需要用户手动维护的额外列，而是定义在业务源列（`source_id`）上的一个**确定性变换函数（`Transform`）**。

在 `crates/iceberg/src/spec/partition.rs:39-73` 中，每个 `PartitionSpec` 由一组 `PartitionField` 组成：

```rust
// crates/iceberg/src/spec/partition.rs:39-73
pub struct PartitionField {
    /// 指向 Schema 中的源业务列 ID（例如 event_ts 的 field_id）
    pub source_id: i32,
    /// 分区字段自身的唯一 ID（V2 中跨所有 PartitionSpec 全局唯一，起始于 1000）
    pub field_id: i32,
    /// 分区字段名（例如 event_ts_day）
    pub name: String,
    /// 作用在源列上的变换函数
    pub transform: Transform,
}

pub struct PartitionSpec {
    /// 分区规范 ID（分区演进时会递增生成新的 spec_id）
    spec_id: i32,
    /// 该规范下的所有分区字段
    fields: Vec<PartitionField>,
}
```

而 `Transform` 枚举（`crates/iceberg/src/spec/transform.rs:55-140`）定义了 Iceberg 支持的全部标准分区变换：

```rust
// crates/iceberg/src/spec/transform.rs:55-140 (精简注释)
pub enum Transform {
    /// 原值透传（例如按 country、region 直接分区）
    Identity,
    /// 对源值计算 32-bit Murmur3 哈希后取模 N，打散高基数列（如 user_id）
    Bucket(u32),
    /// 截断到指定宽度 W（字符串取前 W 个 UTF-8 码点，整数按 W 向下对齐）
    Truncate(u32),
    /// 从 date / timestamp 提取距离 1970 年的年/月/日/小时序数
    Year,
    Month,
    Day,
    Hour,
    /// 恒返回 null，用于在 V1 表中逻辑删除某个历史分区字段
    Void,
    /// 无法识别的自定义变换占位符
    Unknown,
}
```

隐藏分区最精妙之处在于**查询时的自动谓词投影（Predicate Projection）**：
假设表定义了对 `event_ts` 列的 `Day` 分区变换。当用户执行 `SELECT * FROM events WHERE event_ts >= '2025-03-01 10:00:00'` 时，用户完全不需要知道表的分区策略。`iceberg-rust` 会自动调用 `Transform` 将 `event_ts >= 2025-03-01 10:00:00` 投影成对应的分区谓词 `event_ts_day >= 2025-03-01`，再去比对 `ManifestFile.partitions` 和 `DataFile.partition`。

更重要的是，当业务数据量暴涨、需要把 `Day` 分区改成 `Hour` 分区时，只需向 `TableMetadata.partition_specs` 中追加一个新的 `PartitionSpec`（比如 `spec_id = 1`）并设为 `default_spec`：
- 历史数据文件仍然记录 `spec_id = 0`（按天分区），原封不动；
- 新写入的数据文件自动使用 `spec_id = 1`（按小时分区）；
- 查询扫描时，`TableScan` 会根据每个 Manifest 的 `partition_spec_id` 分别投影出对应的分区过滤条件，无缝同时裁剪新旧两代分区的数据！

下一章我们将深入元数据树之上的协调层与之下的存储层：看看 `Catalog`、`FileIO` 与 Apache OpenDAL 如何联手实现跨云存储访问与无锁并发的原子提交。
