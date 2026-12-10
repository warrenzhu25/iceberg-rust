# 第 2 章：Catalog、FileIO 与 OpenDAL 抽象

第 1 章我们看到，Iceberg 把整张表的状态浓缩进了一个不可变的 `vN.metadata.json` 文件。但这立刻引出了两个核心工程问题：

1. **谁来记住“当前最新版本的 `metadata.json` 到底是哪一个”，并在多个写入者同时提交时保证原子切换？** —— 这就是 **Catalog** 的职责。
2. **元数据文件和 Parquet 数据文件可能存放在 S3、GCS、OSS、ADLS、HDFS 甚至本地磁盘上，核心引擎如何用同一套代码读写这些差异巨大的存储系统？** —— 这就是 **FileIO 与 OpenDAL** 的职责。

本章将逐层剖析这两大抽象，并追踪一次原子提交在源码中如何落地。

---

## 2.1 Catalog 层：表目录与原子指针管理者

在 Iceberg 架构中，Catalog 扮演着两重角色：
- **命名空间与表目录（Namespace & Table Directory）**：管理多级 `NamespaceIdent`（如 `prod.analytics`）以及表名到当前 `metadata_location` 的映射。
- **线性一致性协调者（Atomic Pointer Swap）**：虽然对象存储本身通常不提供跨文件事务，但 Iceberg 只需要一个极轻量的原语——**比较并交换（Compare-And-Swap, CAS）**，把表的当前元数据指针从 `v1.metadata.json` 原子更新为 `v2.metadata.json`。只要 Catalog 后端（如 REST 服务、Glue、HMS、PostgreSQL）支持原子条件更新，整张表就拥有了 ACID 事务能力。

在 `crates/iceberg/src/catalog/mod.rs:57-132`，`Catalog` trait 定义了统一的异步接口：

```rust
// crates/iceberg/src/catalog/mod.rs:57-132 (节选核心方法)
#[async_trait]
pub trait Catalog: Debug + Sync + Send {
    /// 命名空间管理
    async fn list_namespaces(&self, parent: Option<&NamespaceIdent>) -> Result<Vec<NamespaceIdent>>;
    async fn create_namespace(&self, namespace: &NamespaceIdent, properties: HashMap<String, String>) -> Result<Namespace>;
    async fn get_namespace(&self, namespace: &NamespaceIdent) -> Result<Namespace>;
    async fn namespace_exists(&self, namespace: &NamespaceIdent) -> Result<bool>;
    async fn update_namespace(&self, namespace: &NamespaceIdent, properties: HashMap<String, String>) -> Result<()>;
    async fn drop_namespace(&self, namespace: &NamespaceIdent) -> Result<()>;

    /// 表生命周期管理
    async fn list_tables(&self, namespace: &NamespaceIdent) -> Result<Vec<TableIdent>>;
    async fn create_table(&self, namespace: &NamespaceIdent, creation: TableCreation) -> Result<Table>;
    async fn load_table(&self, table: &TableIdent) -> Result<Table>;
    async fn drop_table(&self, table: &TableIdent) -> Result<()>;
    async fn purge_table(&self, table: &TableIdent) -> Result<()>;
    async fn table_exists(&self, table: &TableIdent) -> Result<bool>;
    async fn rename_table(&self, src: &TableIdent, dest: &TableIdent) -> Result<()>;
    async fn register_table(&self, table: &TableIdent, metadata_location: String) -> Result<Table>;
    async fn unregister_table(&self, table: &TableIdent) -> Result<Table>;

    /// 原子提交表变更的核心入口
    async fn update_table(&self, commit: TableCommit) -> Result<UpdateTableResult>;
}
```

与此同时，`CatalogBuilder` trait（`crates/iceberg/src/catalog/mod.rs:135-200`）允许用户以依赖注入的方式为任意 Catalog 装配三大基础设施：
- `with_storage_factory(Arc<dyn StorageFactory>)`：指定底层存储驱动（例如 OpenDAL S3）；
- `with_kms_client_factory(Arc<dyn KmsClientFactory>)`：为加密表注入密钥管理客户端；
- `with_runtime(Runtime)`：注入自定义 Tokio 运行时，隔离 IO 与 CPU 线程池。

### `iceberg-rust` 内置的 6 种 Catalog 实现对比

| Catalog 实现 | 所在 Crate | 原子提交机制 | 典型适用场景 |
| --- | --- | --- | --- |
| `MemoryCatalog` | `crates/iceberg` | 进程内 `Mutex` 锁住命名空间状态树 | 单元测试、本地原型验证 |
| `RestCatalog` / `RestSessionCatalog` | `crates/catalog/rest` | 向 REST 服务端发送 `POST` 提交请求，由服务端校验 `requirements` 并返回 `200 OK` 或 `409 Conflict` | 生产推荐标准（Polaris、Tabular、Unity Catalog、Lakekeeper 等） |
| `GlueCatalog` | `crates/catalog/glue` | 利用 AWS Glue 表版本条件更新（`VersionId`） | AWS 云原生数据湖 |
| `HmsCatalog` | `crates/catalog/hms` | 基于 Hive Metastore Thrift `alter_table` 与锁机制 | 存量 Hadoop/Hive 集群平滑演进 |
| `SqlCatalog` | `crates/catalog/sql` | 关系型数据库事务 + `WHERE metadata_location = ?` 条件更新 | 轻量自建部署（SQLite / PostgreSQL） |
| `S3TablesCatalog` | `crates/catalog/s3tables` | AWS S3 Tables 托管 API 原子更新 | AWS 全托管 Iceberg 表格桶 |

---

## 2.2 原子提交协议：`TableRequirement` + `TableUpdate`

一次表更新（无论是追加数据文件、修改 Schema，还是过期旧快照）在提交给 Catalog 时，都被统一封装为 `TableCommit`（`crates/iceberg/src/catalog/mod.rs:386-397`）：

```rust
// crates/iceberg/src/catalog/mod.rs:386-397
#[derive(Debug, TypedBuilder)]
#[builder(build_method(vis = "pub(crate)"))]
pub struct TableCommit {
    /// 目标表标识（namespace + table_name）
    ident: TableIdent,
    /// 前置断言列表：任一条件不满足则本次提交必须失败（CAS 的 "Compare"）
    requirements: Vec<TableRequirement>,
    /// 元数据变更列表：按顺序应用到当前表元数据（CAS 的 "Swap"）
    updates: Vec<TableUpdate>,
}
```

这套设计直接源自 Iceberg REST Catalog 规范，把“乐观并发校验”抽象成了声明式的 `TableRequirement`（`crates/iceberg/src/catalog/mod.rs:489-548`）与 `TableUpdate`（`crates/iceberg/src/catalog/mod.rs:551-620`）：

- **常见 `TableRequirement`（前置断言）**：
  - `NotExist`（`assert-create`）：断言表尚不存在；
  - `UuidMatch`（`assert-table-uuid`）：断言表 UUID 一致，防止表被删后重建同名表导致误写；
  - `RefSnapshotIdMatch`（`assert-ref-snapshot-id`）：断言 `main` 分支当前指向的快照 ID 仍等于事务开始时看到的快照 ID——这是检测并发写入冲突最核心的断言；
  - `LastAssignedFieldIdMatch` / `CurrentSchemaIdMatch` / `LastAssignedPartitionIdMatch` / `DefaultSpecIdMatch`：保护 Schema 与分区演进不发生竞态。
- **常见 `TableUpdate`（声明式变更）**：
  - `AddSnapshot` + `SetSnapshotRef`：追加新快照并将 `main` 分支指针拨到新快照；
  - `AddSchema` + `SetCurrentSchema`：演进表 Schema；
  - `AddSpec` + `SetDefaultSpec`：演进分区规范；
  - `UpgradeFormatVersion`、`AddSortOrder`、`RemoveSnapshots` 等。

### 两种提交落地方式：客户端写元数据 vs 服务端托管提交

对比 `MemoryCatalog` 和 `RestSessionCatalog` 的 `update_table` 实现，可以清楚看到两种典型的 Catalog 提交模式：

**模式一：客户端构造并写出新 `metadata.json`，再原子切换指针**（以 `MemoryCatalog` 为例，`crates/iceberg/src/catalog/memory/catalog.rs:425-459`）：

```rust
// crates/iceberg/src/catalog/memory/catalog.rs:425-459
async fn update_table(&self, commit: TableCommit) -> Result<UpdateTableResult> {
    // 1. 获取互斥锁，加载当前最新表状态
    let mut root_namespace_state = self.root_namespace_state.lock().await;
    let current_table = self
        .load_table_from_locked_state(commit.identifier(), &root_namespace_state)
        .await?;
    let base_metadata = current_table.metadata_ref();

    // 2. 校验全部 TableRequirement 并依次应用 TableUpdate，生成新版本 TableMetadata 与新路径
    let staged_table = commit.apply(current_table)?;

    // 3. 将新的 metadata.json 持久化写入对象存储
    let metadata_location =
        MetadataLocation::from_str(staged_table.metadata_location_result()?)?;
    staged_table
        .metadata()
        .write_to(staged_table.file_io(), &metadata_location)
        .await?;

    // 4. 原子切换 Catalog 中的元数据指针
    let updated_table = root_namespace_state.commit_table_update(staged_table)?;
    drop(root_namespace_state);

    // 5. 按配置清理过期的历史 metadata.json 文件
    delete_removed_metadata_files(
        updated_table.file_io(),
        &base_metadata,
        updated_table.metadata(),
    )
    .await;

    Ok(UpdateTableResult::builder()
        .metadata_location(metadata_location.to_string())
        .metadata(updated_table.metadata_ref())
        .build())
}
```

**模式二：REST Catalog 把 `requirements` + `updates` 通过 HTTP POST 发给服务端**（`crates/catalog/rest/src/catalog.rs:1326-1361`）：

```rust
// crates/catalog/rest/src/catalog.rs:1326-1361 (节选)
let request = HttpRequest::build(
    client
        .http_client
        .request(Method::POST, client.table_endpoint(commit.identifier()))
        .json(&CommitTableRequest {
            identifier: Some(commit.identifier().clone()),
            requirements: commit.take_requirements(),
            updates: commit.take_updates(),
        }),
)?;

client.invalidate_table(context, commit.identifier());
let http_response = client.query_catalog(context, request).await?;

let response: CommitTableResponse = match http_response.status() {
    StatusCode::OK => deserialize_catalog_response(http_response)?,
    StatusCode::CONFLICT => {
        // 关键点：409 Conflict 被标记为 retryable(true)，触发上层 Transaction 自动拉取最新快照并重试！
        return Err(Error::new(
            ErrorKind::CatalogCommitConflicts,
            "CatalogCommitConflicts, one or more requirements failed. The client may retry.",
        )
        .with_retryable(true));
    }
    // ...
};
```

注意 `StatusCode::CONFLICT` 分支上的 `.with_retryable(true)`——这个小小的标记正是串联起第 4 章 `Transaction` 乐观并发自动重试机制的枢纽。

---

## 2.3 FileIO 与 Storage 分层抽象

为了让 `iceberg` 核心 crate 保持轻量且不强制绑定任何特定云厂商 SDK，`iceberg-rust` 将存储访问拆成了三层：

1. **`FileIO`（门面层）**：位于 `crates/iceberg/src/io/file_io.rs:63-70`，对外暴露简洁的文件读写删接口，内部持有 `StorageConfig`、`Arc<dyn StorageFactory>` 以及一个延迟初始化的 `OnceLock<Arc<dyn Storage>>`。
2. **`Storage` 与 `StorageFactory`（Trait 抽象层）**：位于 `crates/iceberg/src/io/storage/mod.rs:70-142`，定义后端必须实现的原语。核心库仅内置零外部重依赖的 `LocalFsStorage`（`file://`）和 `MemoryStorage`（`memory://`）。
3. **`iceberg-storage-opendal`（云存储实现层）**：独立 crate `crates/storage/opendal/`，基于 Apache OpenDAL 统一适配 S3、GCS、OSS、ADLS、HDFS、HuggingFace 等全部主流云存储。

先看 `FileIO` 的结构体设计（`crates/iceberg/src/io/file_io.rs:62-70`）：

```rust
// crates/iceberg/src/io/file_io.rs:62-70
#[derive(Clone, Debug)]
pub struct FileIO {
    /// 存储配置属性（例如 endpoint、region、凭据、超时参数）
    config: StorageConfig,
    /// 创建 Storage 实例的工厂（支持通过 typetag 跨进程序列化）
    factory: Arc<dyn StorageFactory>,
    /// 延迟初始化并缓存的 Storage 实例，首次 IO 时才真正构建连接池
    storage: Arc<OnceLock<Arc<dyn Storage>>>,
}
```

这里有两个非常巧妙的分布式工程考量：
- **延迟初始化（`OnceLock`）**：创建 `FileIO` 时不会立刻建立网络连接或拉取云端凭据，只有真正执行文件读写时才触发 `factory.build(&self.config)`。
- **跨进程可序列化（`typetag::serde`）**：在分布式查询引擎（如 Spark / Ballista / DataFusion 分布式集群）中，Coordinator 规划出 `FileScanTask` 后需要把 `FileIO` 序列化发给 Worker 节点执行。`FileIO::serialize_all()`（`crates/iceberg/src/io/file_io.rs:130-135`）只序列化 `config` 和带有 `#[typetag::serde]` 的 `factory`，跳过不可序列化的底层连接池 `storage`；Worker 反序列化后再懒加载重建自己的 `Storage` 实例！

再看 `Storage` trait 的核心原语（`crates/iceberg/src/io/storage/mod.rs:70-105`）：

```rust
// crates/iceberg/src/io/storage/mod.rs:70-105
#[async_trait]
#[typetag::serde(tag = "type")]
pub trait Storage: Debug + Send + Sync {
    async fn exists(&self, path: &str) -> Result<bool>;
    async fn metadata(&self, path: &str) -> Result<FileMetadata>;
    async fn read(&self, path: &str) -> Result<Bytes>;
    /// 返回支持随机 Range 读取的 FileRead，用于 Parquet 按需读取 Footer 和 Column Chunk
    async fn reader(&self, path: &str) -> Result<Box<dyn FileRead>>;
    async fn write(&self, path: &str, bs: Bytes) -> Result<()>;
    async fn writer(&self, path: &str) -> Result<Box<dyn FileWrite>>;
    async fn delete(&self, path: &str) -> Result<()>;
    async fn delete_prefix(&self, path: &str) -> Result<()>;
    /// 流式批量删除（用于快照过期时高效批量清理上千个孤儿文件）
    async fn delete_stream(&self, paths: BoxStream<'static, String>) -> Result<()>;
    fn new_input(&self, path: &str) -> Result<InputFile>;
    fn new_output(&self, path: &str) -> Result<OutputFile>;
}
```

---

## 2.4 Apache OpenDAL 集成：`iceberg-storage-opendal`

为什么 `iceberg-rust` 选择 **Apache OpenDAL** 而不是自己逐一封装各家云厂商的 SDK？
1. **一套 `Operator` 覆盖全云存储**：OpenDAL 原生支持 S3、GCS、OSS、ADLS、HDFS、HuggingFace 等数十种存储服务，且全部通过 Cargo feature 按需编译（`crates/storage/opendal/src/lib.rs:51-111`），避免用户引入不需要的庞大依赖。
2. **统一的中间件层（Layer）**：OpenDAL 的 `TimeoutLayer` 与 `RetryLayer` 让所有云存储后端共享一致的超时与带抖动（Jitter）指数退避重试策略（`crates/storage/opendal/src/lib.rs:137-205`），默认单次 IO 超时 10 秒。
3. **支持多前缀凭证路由（`PrefixedStorage`）**：在 REST Catalog 下发按路径作用域隔离的临时凭证（Vended Credentials）时，`OpenDalStorageFactory::build` 通过 `PrefixedStorage::build` 自动根据文件路径前缀选择对应的存储凭证与 `Operator`。

以下是 `OpenDalStorageFactory` 的核心实现（`crates/storage/opendal/src/lib.rs:233-287`）：

```rust
// crates/storage/opendal/src/lib.rs:233-287 (节选)
#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum OpenDalStorageFactory {
    #[cfg(feature = "opendal-memory")]
    Memory,
    #[cfg(feature = "opendal-fs")]
    Fs,
    #[cfg(feature = "opendal-s3")]
    S3 {
        /// 可选的自定义 AWS 凭据加载器（进程局部状态，序列化时会显式拒绝以防误用）
        customized_credential_load: Option<CustomAwsCredentialLoader>,
    },
    #[cfg(feature = "opendal-gcs")]
    Gcs,
    #[cfg(feature = "opendal-hdfs-native")]
    HdfsNative,
    #[cfg(feature = "opendal-oss")]
    Oss,
    #[cfg(feature = "opendal-azdls")]
    Azdls,
    #[cfg(feature = "opendal-hf")]
    Hf,
}

#[typetag::serde(name = "OpenDalStorageFactory")]
impl StorageFactory for OpenDalStorageFactory {
    fn build(&self, config: &StorageConfig) -> Result<Arc<dyn Storage>> {
        // 自动包装 PrefixedStorage，支持按路径前缀隔离不同临时凭证
        PrefixedStorage::build(config, |config| self.build_storage(config))
    }
}
```

至此，我们已经把 Iceberg 的“元数据树”和“目录与存储底座”全部打通。下一章，我们将进入读路径的核心战场：看看一条带过滤条件的 SQL 查询进来后，`TableScan` 是如何层层剪枝、流式并发读取 Parquet，并把 Merge-on-Read 删除文件精准合并进去的。
