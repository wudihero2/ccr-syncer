# Doris Binlog Consumer - Rust 改造計畫

## 目標

用 Rust 重寫 Doris binlog 消費核心，打造一個通用的 **Doris CDC (Change Data Capture)** 工具，不綁定目標端，可以將 binlog 事件輸出到任意 sink（Kafka、PostgreSQL、stdout JSON、webhook 等）。

---

## Phase 0: 本地測試環境 (docker-compose)

### 0.1 環境架構

```
┌─────────────────────────────────────────┐
│            docker-compose               │
│                                         │
│  ┌─────────┐  ┌─────────┐  ┌────────┐  │
│  │ Doris FE │  │ Doris BE │  │ Kafka  │  │  (可選 sink)
│  │  :9030   │  │  :9060   │  │ :9092  │  │
│  │  :9020   │  │  :8040   │  │        │  │
│  └─────────┘  └─────────┘  └────────┘  │
│                                         │
│  ┌──────────────────────────────────┐   │
│  │  doris-cdc (Rust binary)        │   │
│  │  讀取 FE binlog → sink          │   │
│  └──────────────────────────────────┘   │
└─────────────────────────────────────────┘
```

### 0.2 docker-compose.yml 要點

```yaml
services:
  doris-fe:
    image: apache/doris:fe-2.1  # 2.1+ 才有完整 binlog 支援
    ports:
      - "9030:9030"   # MySQL protocol
      - "9020:9020"   # Thrift RPC (GetBinlog 入口)
      - "8030:8030"   # HTTP
    environment:
      - FE_SERVERS=fe1:doris-fe:9010
      - FE_ID=1
    volumes:
      - ./docker/fe.conf:/opt/apache-doris/fe/conf/fe.conf

  doris-be:
    image: apache/doris:be-2.1
    ports:
      - "9060:9060"   # Thrift RPC
      - "8040:8040"   # HTTP
    environment:
      - FE_SERVERS=fe1:doris-fe:9010
      - BE_ADDR=doris-be:9050
    volumes:
      - ./docker/be.conf:/opt/apache-doris/be/conf/be.conf
    depends_on:
      - doris-fe

  # 可選: Kafka 作為 sink 測試目標
  kafka:
    image: bitnami/kafka:3.7
    ports:
      - "9092:9092"
    environment:
      - KAFKA_CFG_NODE_ID=0
      - KAFKA_CFG_PROCESS_ROLES=controller,broker
      - KAFKA_CFG_CONTROLLER_QUORUM_VOTERS=0@kafka:9093
      - KAFKA_CFG_LISTENERS=PLAINTEXT://:9092,CONTROLLER://:9093
      - KAFKA_CFG_ADVERTISED_LISTENERS=PLAINTEXT://kafka:9092
      - KAFKA_CFG_CONTROLLER_LISTENER_NAMES=CONTROLLER
```

### 0.3 Doris 配置

**fe.conf** - 關鍵設定：
```properties
enable_feature_binlog = true
binlog_ttl_second = 3600
```

**be.conf**：
```properties
enable_feature_binlog = true
```

### 0.4 初始化腳本 (init.sql)

```sql
-- 建立測試 DB 並啟用 binlog
CREATE DATABASE IF NOT EXISTS cdc_test;
ALTER DATABASE cdc_test SET PROPERTIES ("binlog.enable" = "true");

-- 建立測試表
CREATE TABLE cdc_test.users (
    id       INT         NOT NULL,
    name     VARCHAR(64) NOT NULL,
    email    VARCHAR(128),
    updated  DATETIME    DEFAULT CURRENT_TIMESTAMP
) UNIQUE KEY(id)
DISTRIBUTED BY HASH(id) BUCKETS 1
PROPERTIES (
    "replication_num" = "1",
    "binlog.enable"   = "true"
);
```

### 0.5 驗收標準

- [ ] `docker-compose up -d` 能正常啟動 FE + BE
- [ ] `mysql -h127.0.0.1 -P9030 -uroot` 可連線
- [ ] 執行 init.sql 後，INSERT 資料能產生 binlog
- [ ] 用現有 Go 版 `cmd/get_binlog` 工具確認能拿到 binlog（驗證環境正確）

---

## Phase 1: Rust 專案骨架與 Thrift Codegen

### 1.1 專案結構

```
doris-cdc/
├── Cargo.toml
├── build.rs                    # thrift codegen (若需要)
├── thrift/                     # 從 ccr-syncer 複製必要的 .thrift 檔案
│   ├── FrontendService.thrift
│   ├── Status.thrift
│   └── Types.thrift
├── src/
│   ├── main.rs                 # CLI 入口 (clap)
│   ├── config.rs               # 連線配置
│   ├── rpc/
│   │   ├── mod.rs
│   │   ├── client.rs           # Thrift FE client (GetBinlog)
│   │   └── generated/          # thrift codegen 輸出
│   ├── binlog/
│   │   ├── mod.rs
│   │   ├── types.rs            # BinlogType enum
│   │   ├── record.rs           # Record trait + 反序列化分發
│   │   ├── upsert.rs           # Upsert record
│   │   ├── ddl.rs              # DDL records (create/drop/alter...)
│   │   └── consumer.rs         # polling loop
│   ├── checkpoint/
│   │   ├── mod.rs              # CheckpointStore trait
│   │   ├── file.rs             # File backend (開發用)
│   │   ├── redis.rs            # Redis backend
│   │   └── db.rs               # MySQL/PG/SQLite via sqlx
│   ├── sink/
│   │   ├── mod.rs              # Sink trait
│   │   ├── stdout.rs           # JSON stdout (開發/調試用)
│   │   ├── kafka.rs            # Kafka producer
│   │   └── webhook.rs          # HTTP POST
│   └── error.rs                # 統一錯誤型別
└── tests/
    └── integration/
        └── test_get_binlog.rs  # 整合測試 (需要 docker 環境)
```

### 1.2 核心 dependencies

```toml
[dependencies]
# Thrift RPC
volo-thrift = "0.10"          # 或 thrift = "0.17" (Apache 官方)
pilota = "0.11"               # volo 的序列化層

# 序列化
serde = { version = "1", features = ["derive"] }
serde_json = "1"

# Async runtime
tokio = { version = "1", features = ["full"] }

# CLI
clap = { version = "4", features = ["derive"] }

# Logging
tracing = "0.1"
tracing-subscriber = "0.3"

# Sink: Kafka
rdkafka = { version = "0.36", features = ["cmake-build"], optional = true }

# Sink: HTTP
reqwest = { version = "0.12", features = ["json"], optional = true }

# Checkpoint backends
sqlx = { version = "0.8", features = ["runtime-tokio", "any", "sqlite", "mysql", "postgres"], optional = true }
redis = { version = "0.27", features = ["tokio-comp"], optional = true }

# Misc
chrono = { version = "0.4", features = ["serde"] }

# Error handling
thiserror = "2"
anyhow = "1"

[features]
default = ["sink-stdout", "checkpoint-file"]
sink-stdout = []
sink-kafka = ["rdkafka"]
sink-webhook = ["reqwest"]
checkpoint-file = []
checkpoint-db = ["sqlx"]
checkpoint-redis = ["redis"]
```

### 1.3 Thrift Codegen 策略

有兩條路：

| 方案 | 說明 | 建議 |
|------|------|------|
| **volo-thrift** (字節跳動) | 高效能 async thrift，Rust 生態最活躍 | 推薦，效能好 |
| **apache thrift** (官方) | 成熟但 Rust binding 偏舊 | 備選 |

只需要 codegen 以下 thrift 檔案（最小集合）：
- `FrontendService.thrift` — GetBinlog / LockBinlog
- `Status.thrift` — TStatusCode
- `Types.thrift` — TNetworkAddress 等基礎型別

**不需要** 全部 28 個 thrift 檔案，只需 FE 讀取端。

### 1.4 驗收標準

- [ ] `cargo build` 通過
- [ ] Thrift codegen 成功產生 `TGetBinlogRequest` / `TGetBinlogResult` 等結構
- [ ] 能建立到 Doris FE :9020 的 Thrift 連線

---

## Phase 2: GetBinlog RPC Client

### 2.1 連線配置

```rust
#[derive(Debug, Clone, Deserialize)]
pub struct DorisConfig {
    pub host: String,
    pub thrift_port: u16,       // 預設 9020
    pub user: String,
    pub password: String,
    pub database: String,
    pub table: Option<String>,  // None = DB 級別同步
}
```

### 2.2 核心 RPC 實作

```rust
pub struct FeClient {
    inner: /* volo-thrift client */,
    config: DorisConfig,
}

impl FeClient {
    /// 送出 GetBinlog 請求
    pub async fn get_binlog(
        &self,
        prev_commit_seq: i64,
        batch_size: i64,
    ) -> Result<GetBinlogResult> {
        let req = TGetBinlogRequest {
            user: Some(self.config.user.clone()),
            passwd: Some(self.config.password.clone()),
            db: Some(self.config.database.clone()),
            table: self.config.table.clone(),
            prev_commit_seq: Some(prev_commit_seq),
            num_acquired: Some(batch_size),
            ..Default::default()
        };
        let resp = self.inner.get_binlog(req).await?;
        Ok(resp)
    }
}
```

### 2.3 Master Redirect & Retry

參考現有 Go 實作 (`fe.go:235-397`)：

```rust
impl FeClient {
    async fn call_with_retry<F, R>(&self, f: F) -> Result<R>
    where
        F: Fn(&ThriftClient) -> Future<Output = Result<R>>,
    {
        // 1. 嘗試當前 master
        // 2. 如果回傳 NOT_MASTER → 取 master_address 重連
        // 3. 如果連線失敗 → 輪詢 frontends 列表
        // 4. 最多重試 N 次
    }
}
```

重試策略：
- `NOT_MASTER` → 立即重連新 master
- 連線錯誤 → 100ms delay 後嘗試下一個 FE
- 最大重試次數: FE 節點數 * 2

### 2.4 驗收標準

- [ ] 能成功呼叫 `GetBinlog` 並印出回應
- [ ] master redirect 正確運作
- [ ] 處理 `BINLOG_TOO_NEW_COMMIT_SEQ`（無新資料）不 panic

---

## Phase 3: Binlog 反序列化

### 3.1 BinlogType 列舉

```rust
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(i32)]
pub enum BinlogType {
    Upsert = 0,
    AddPartition = 1,
    CreateTable = 2,
    DropPartition = 3,
    DropTable = 4,
    AlterJob = 5,
    ModifyTableAddOrDropColumns = 6,
    Dummy = 7,
    AlterDatabaseProperty = 8,
    ModifyTableProperty = 9,
    Barrier = 10,
    ModifyPartitions = 11,
    ReplacePartitions = 12,
    TruncateTable = 13,
    RenameTable = 14,
    RenameColumn = 15,
    ModifyComment = 16,
    ModifyViewDef = 17,
    ReplaceTable = 18,
    ModifyTableAddOrDropInvertedIndices = 19,
    IndexChangeJob = 20,
    RenameRollup = 21,
    RenamePartition = 22,
    DropRollup = 23,
    RecoverInfo = 24,
    ModifyDistributionBucketNum = 25,
    ModifyDistributionType = 26,
    Unknown(i32),
}
```

### 3.2 Record Trait

```rust
/// 所有 binlog record 的共同介面
pub trait Record: std::fmt::Debug + Send + Sync {
    fn record_type(&self) -> BinlogType;
    fn table_id(&self) -> i64;

    /// 轉成通用 JSON Value，供 sink 使用
    fn to_json(&self) -> serde_json::Value;
}
```

### 3.3 反序列化分發

```rust
/// 從 TBinlog 解析出具體 Record
pub fn deserialize_binlog(binlog: &TBinlog) -> Result<Box<dyn Record>> {
    let data = binlog.data.as_deref().unwrap_or("");
    let binlog_type = BinlogType::from(binlog.r#type);

    match binlog_type {
        BinlogType::Upsert        => Ok(Box::new(serde_json::from_str::<Upsert>(data)?)),
        BinlogType::CreateTable    => Ok(Box::new(serde_json::from_str::<CreateTable>(data)?)),
        BinlogType::DropTable      => Ok(Box::new(serde_json::from_str::<DropTable>(data)?)),
        BinlogType::AddPartition   => Ok(Box::new(serde_json::from_str::<AddPartition>(data)?)),
        BinlogType::DropPartition  => Ok(Box::new(serde_json::from_str::<DropPartition>(data)?)),
        BinlogType::AlterJob       => Ok(Box::new(serde_json::from_str::<AlterJobV2>(data)?)),
        // ... 其餘類型
        BinlogType::Dummy          => Ok(Box::new(Dummy)),
        BinlogType::Unknown(n)     => Ok(Box::new(UnknownRecord { type_id: n, raw: data.to_string() })),
    }
}
```

### 3.4 關鍵 Record 結構 (對照 Go 版)

**Upsert** — 最重要，代表資料變更：
```rust
#[derive(Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Upsert {
    pub commit_seq: i64,
    pub txn_id: i64,
    pub time_stamp: i64,
    pub label: String,
    pub db_id: i64,
    /// key = table_id (字串形式), value = TableRecord
    pub table_records: HashMap<String, TableRecord>,
    #[serde(default)]
    pub stids: Vec<i64>,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct TableRecord {
    #[serde(default)]
    pub partition_records: Vec<PartitionRecord>,
    #[serde(default)]
    pub index_ids: Vec<i64>,
    #[serde(default)]
    pub delta_rows: HashMap<String, i64>,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PartitionRecord {
    pub partition_id: i64,
    #[serde(default)]
    pub range: Option<String>,
    pub version: i64,
    #[serde(default)]
    pub is_temp_partition: bool,
    #[serde(default)]
    pub stid: i64,
}
```

**CreateTable：**
```rust
#[derive(Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct CreateTable {
    pub db_id: i64,
    pub table_id: i64,
    pub sql: String,
    #[serde(default)]
    pub db_name: Option<String>,
    #[serde(default)]
    pub table_name: Option<String>,
}
```

**DropTable：**
```rust
#[derive(Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct DropTable {
    pub db_id: i64,
    pub table_id: i64,
    pub table_name: String,
    #[serde(default)]
    pub is_view: bool,
    #[serde(default)]
    pub raw_sql: Option<String>,
}
```

**AlterJobV2：**
```rust
#[derive(Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct AlterJobV2 {
    #[serde(rename = "type")]
    pub job_type: String,    // "SCHEMA_CHANGE" | "ROLLUP"
    pub db_id: i64,
    pub table_id: i64,
    pub table_name: String,
    pub job_id: i64,
    pub job_state: String,   // "PENDING" | "WAITING_TXN" | "RUNNING" | "FINISHED" | "CANCELLED"
    pub raw_sql: String,
}
```

### 3.5 第一階段只需實作的類型

優先順序（覆蓋 90%+ 場景）：

1. **Upsert** — 資料變更，最頻繁
2. **CreateTable / DropTable** — DDL 基本操作
3. **AddPartition / DropPartition** — 分區變更
4. **AlterJobV2** — Schema change
5. **Dummy / Barrier** — 控制類型（簡單處理即可）

其餘類型先用 `UnknownRecord` 保留 raw JSON，不阻擋主流程。

### 3.6 驗收標準

- [ ] 所有優先類型能正確 deserialize（單元測試 + 真實 binlog JSON）
- [ ] Unknown 類型不會 panic，保留原始資料
- [ ] `Record::to_json()` 輸出格式一致

---

## Phase 4: Consumer (Polling Loop)

### 4.1 核心 Loop

```rust
pub struct BinlogConsumer {
    client: FeClient,
    sink: Box<dyn Sink>,
    commit_seq: i64,           // 持久化的消費位點
    batch_size: i64,           // 預設 16
    poll_interval: Duration,   // 預設 3s
}

impl BinlogConsumer {
    pub async fn run(&mut self) -> Result<()> {
        loop {
            match self.client.get_binlog(self.commit_seq, self.batch_size).await {
                Ok(resp) => match resp.status_code() {
                    StatusCode::Ok => {
                        for binlog in resp.binlogs {
                            let record = deserialize_binlog(&binlog)?;
                            let event = BinlogEvent {
                                commit_seq: binlog.commit_seq,
                                timestamp: binlog.timestamp,
                                binlog_type: record.record_type(),
                                db_id: binlog.db_id,
                                table_ids: binlog.table_ids.clone(),
                                record,
                            };
                            self.sink.emit(event).await?;
                        }
                        self.commit_seq = resp.next_commit_seq;
                        self.save_checkpoint()?;
                        continue; // 有資料就繼續拉，不等 interval
                    }
                    StatusCode::BinlogTooNewCommitSeq => {
                        // 已追上最新，等待下一個 poll
                        tokio::time::sleep(self.poll_interval).await;
                    }
                    StatusCode::BinlogTooOldCommitSeq => {
                        // commit_seq 太舊，binlog 已被 GC
                        return Err(Error::BinlogGarbageCollected(self.commit_seq));
                    }
                    StatusCode::BinlogDisable => {
                        return Err(Error::BinlogNotEnabled);
                    }
                    other => {
                        tracing::warn!(?other, "unexpected status, retrying...");
                        tokio::time::sleep(self.poll_interval).await;
                    }
                },
                Err(e) => {
                    tracing::error!(?e, "RPC error, retrying...");
                    tokio::time::sleep(self.poll_interval).await;
                }
            }
        }
    }
}
```

### 4.2 Checkpoint 持久化

> **現有 Go 版的做法：** 不是存 file，而是透過 `storage.DB` interface 存到資料庫。
> 目前已實作三種 backend：**SQLite**、**MySQL**、**PostgreSQL**。
> 資料表為 `progresses`，以 `job_name` 為 primary key，`progress` 欄位存 JSON。
> Persist 邏輯是 busy loop retry 直到成功（`job_progress.go:436-475`）。
>
> **問題：** 單一 backend 就是單點。SQLite 綁定本地磁碟，MySQL/PG 掛了就寫不進去。
> 且 Persist 採無限重試，阻塞整個 consumer loop。

**Rust 版改造：抽象 CheckpointStore trait，支援多種 backend**

```rust
/// Checkpoint 資料
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Checkpoint {
    pub consumer_id: String,
    pub database: String,
    pub table: Option<String>,
    pub commit_seq: i64,
    pub updated_at: chrono::DateTime<chrono::Utc>,
}

/// Checkpoint 儲存後端抽象
#[async_trait]
pub trait CheckpointStore: Send + Sync {
    async fn load(&self, consumer_id: &str) -> Result<Option<Checkpoint>>;
    async fn save(&self, checkpoint: &Checkpoint) -> Result<()>;
}
```

**計畫支援的 backend：**

| Backend | 適用場景 | 說明 |
|---------|---------|------|
| **File (JSON)** | 開發/單機 | 最簡單，`./checkpoints/{id}.json` |
| **SQLite** | 單機生產 | 對齊現有 Go 版行為 |
| **Redis** | 分散式/低延遲 | `SET cdc:checkpoint:{id} <json> EX 86400` |
| **Kafka** (`__consumer_offsets` 風格) | Kafka sink 場景 | 把 offset 提交到 Kafka 自身，天然 exactly-once |
| **MySQL / PostgreSQL** | 對齊現有 Go 版 | 也可以寫到目標 DB，checkpoint 和資料在同一個 transaction |

```rust
// File backend（開發用）
pub struct FileCheckpointStore { dir: PathBuf }

// Redis backend
pub struct RedisCheckpointStore { client: redis::Client, prefix: String }

// DB backend（MySQL/PG/SQLite via sqlx）
pub struct DbCheckpointStore { pool: sqlx::AnyPool, table: String }
```

**配置方式：**
```toml
[checkpoint]
type = "redis"                    # file | sqlite | redis | mysql | postgres
# type-specific config:
url = "redis://localhost:6379"
prefix = "doris-cdc"
```

**Persist 策略改進（vs Go 版的 busy loop）：**
- 寫入失敗時 bounded retry（最多 3 次 + exponential backoff）
- 超過重試上限 → emit metric + log error，但不阻塞 consumer
- 下一批 binlog 處理完會再次嘗試 persist（覆蓋更新的 seq）
- 最壞情況：重啟後重複消費少量 binlog（at-least-once 語義，sink 端需冪等）

### 4.3 Graceful Shutdown

```rust
tokio::select! {
    result = consumer.run() => { /* 處理錯誤 */ }
    _ = tokio::signal::ctrl_c() => {
        consumer.save_checkpoint()?;
        tracing::info!("shutting down, checkpoint saved");
    }
}
```

### 4.4 驗收標準

- [ ] 能持續消費 binlog，INSERT/UPDATE/DDL 都能正確輸出
- [ ] 重啟後從 checkpoint 繼續消費，不重複不遺漏
- [ ] Ctrl+C 正確保存 checkpoint
- [ ] `BINLOG_TOO_NEW_COMMIT_SEQ` 時正確等待而非報錯

---

## Phase 5: Sink 抽象與實作

### 5.1 Sink Trait

```rust
/// 統一的輸出事件
#[derive(Debug, Serialize)]
pub struct BinlogEvent {
    pub commit_seq: i64,
    pub timestamp: i64,
    pub binlog_type: BinlogType,
    pub db_id: i64,
    pub table_ids: Vec<i64>,
    pub record: Box<dyn Record>,
}

#[async_trait]
pub trait Sink: Send + Sync {
    /// 發送一筆 binlog 事件到目標
    async fn emit(&self, event: BinlogEvent) -> Result<()>;

    /// 批次 flush（可選）
    async fn flush(&self) -> Result<()> { Ok(()) }

    /// 關閉連線
    async fn close(&self) -> Result<()> { Ok(()) }
}
```

### 5.2 Stdout Sink (開發調試)

```rust
pub struct StdoutSink {
    pretty: bool,
}

#[async_trait]
impl Sink for StdoutSink {
    async fn emit(&self, event: BinlogEvent) -> Result<()> {
        let json = if self.pretty {
            serde_json::to_string_pretty(&event)?
        } else {
            serde_json::to_string(&event)?  // NDJSON, 一行一筆
        };
        println!("{}", json);
        Ok(())
    }
}
```

用途：`doris-cdc --sink stdout | jq .` 即時觀察 binlog 事件流。

### 5.3 Kafka Sink

```rust
pub struct KafkaSink {
    producer: FutureProducer,
    topic: String,
}

#[async_trait]
impl Sink for KafkaSink {
    async fn emit(&self, event: BinlogEvent) -> Result<()> {
        let key = format!("{}:{}", event.db_id, event.table_ids.first().unwrap_or(&0));
        let payload = serde_json::to_string(&event)?;
        self.producer
            .send(
                FutureRecord::to(&self.topic)
                    .key(&key)
                    .payload(&payload),
                Duration::from_secs(5),
            )
            .await
            .map_err(|(e, _)| Error::KafkaSend(e))?;
        Ok(())
    }
}
```

### 5.4 Webhook Sink

```rust
pub struct WebhookSink {
    client: reqwest::Client,
    url: String,
}

#[async_trait]
impl Sink for WebhookSink {
    async fn emit(&self, event: BinlogEvent) -> Result<()> {
        self.client
            .post(&self.url)
            .json(&event)
            .send()
            .await?
            .error_for_status()?;
        Ok(())
    }
}
```

### 5.5 驗收標準

- [ ] Stdout sink: `doris-cdc --sink stdout` 能印出 NDJSON 事件流
- [ ] Kafka sink: 事件正確到達 Kafka topic，可用 `kafka-console-consumer` 驗證
- [ ] Webhook sink: 能 POST 到測試 HTTP server
- [ ] Sink 錯誤不會導致 consumer crash（重試 or 跳過策略）

---

## Phase 6: CLI 入口

### 6.1 使用方式

```bash
# 基本用法 - stdout 輸出
doris-cdc \
  --host 127.0.0.1 \
  --thrift-port 9020 \
  --user root \
  --password "" \
  --database cdc_test \
  --sink stdout

# 指定表 + 從特定 commit_seq 開始
doris-cdc \
  --host 127.0.0.1 \
  --thrift-port 9020 \
  --user root \
  --database cdc_test \
  --table users \
  --from-seq 0 \
  --sink stdout --pretty

# Kafka 輸出
doris-cdc \
  --host 127.0.0.1 \
  --thrift-port 9020 \
  --user root \
  --database cdc_test \
  --sink kafka \
  --kafka-brokers localhost:9092 \
  --kafka-topic doris-cdc-events

# Webhook 輸出
doris-cdc \
  --host 127.0.0.1 \
  --thrift-port 9020 \
  --user root \
  --database cdc_test \
  --sink webhook \
  --webhook-url http://localhost:8080/events
```

### 6.2 設定檔支援 (可選)

```toml
# doris-cdc.toml
[source]
host = "127.0.0.1"
thrift_port = 9020
user = "root"
password = ""
database = "cdc_test"

[consumer]
batch_size = 16
poll_interval_secs = 3
checkpoint_dir = "./checkpoints"

[sink]
type = "kafka"

[sink.kafka]
brokers = "localhost:9092"
topic = "doris-cdc-events"
```

---

## 實作順序總覽

```
Phase 0  docker-compose 測試環境
  │
  ▼
Phase 1  Rust 專案骨架 + thrift codegen
  │
  ▼
Phase 2  FeClient (GetBinlog RPC + retry)
  │       此時可執行: 連到 docker Doris, 拉到 raw TBinlog
  │
  ▼
Phase 3  Binlog 反序列化 (Record trait + 各類型 struct)
  │       此時可執行: 拉 binlog + 解析成 Rust struct
  │
  ▼
Phase 4  Consumer polling loop + checkpoint
  │       此時可執行: 持續消費 + 重啟恢復
  │
  ▼
Phase 5  Sink 抽象 (stdout → kafka → webhook)
  │       此時可執行: 完整 CDC pipeline
  │
  ▼
Phase 6  CLI 打磨 + 設定檔
         成品: doris-cdc binary
```

---

## 附錄 A: 現有 Go 程式碼參考對照

| Rust 模組 | 對應 Go 原始碼 | 說明 |
|-----------|---------------|------|
| `rpc/client.rs` | `pkg/rpc/fe.go` | Thrift client + retry |
| `binlog/types.rs` | `FrontendService.thrift` L1006-1140 | BinlogType enum |
| `binlog/record.rs` | `pkg/ccr/record/record.go` | Record trait |
| `binlog/upsert.rs` | `pkg/ccr/record/upsert.go` | Upsert 反序列化 |
| `binlog/ddl.rs` | `pkg/ccr/record/create_table.go` 等 | DDL records |
| `binlog/consumer.rs` | `pkg/ccr/job.go` L3895-3960 | Polling loop |
| `checkpoint/mod.rs` | `pkg/ccr/job_progress.go` + `pkg/storage/db.go` | Checkpoint 持久化 |
| `checkpoint/db.rs` | `pkg/storage/mysql.go`, `sqlite.go`, `postgresql.go` | DB backend |
| `config.rs` | `pkg/ccr/base/spec.go` | 連線配置 |

## 附錄 B: Doris Binlog 限制與注意事項

1. **必須啟用 binlog** — DB 和 Table 層級都要設定 `binlog.enable = true`
2. **Binlog 有 TTL** — 預設會被 GC，需要用 `LockBinlog` 或調大 `binlog_ttl_second`
3. **只有 Polling** — Doris 不提供 push/streaming 介面
4. **UPSERT 的 data 欄位不包含實際行資料** — 只包含 txnId、partition、version 等 metadata；實際行資料需要透過 BE 的 `IngestBinlog` 或 snapshot 取得
5. **Thrift port 預設 9020** — 不是 MySQL port 9030
6. **Doris 2.1+ 建議** — 更早版本的 binlog 功能不完整
