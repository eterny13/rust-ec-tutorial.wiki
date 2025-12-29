# RustでつくるスケーラブルなECバックエンド (Modular Monorepo & Clean Architecture)

このチュートリアルでは、Rustを用いてECサイト（E-commerce）のバックエンドシステムを構築します。
単なる機能実装にとどまらず、**「Effective Rust」** な記述、関数型プログラミングのエッセンス（代数型など）、**クリーンアーキテクチャ**、そしてKafkaを用いた非同期メッセージングによるスケーラビリティの確保に焦点を当てます。

## ターゲット読者
- 他の言語（Java, Go, C++など）でバックエンド開発の経験がある方
- Rustの基本構文は知っているが、実践的なアプリケーション設計や非同期処理のベストプラクティスを学びたい方

## 技術スタック
- **言語**: Rust (Edition 2021)
- **Webフレームワーク**: actix-web
- **DB**: MySQL (or MariaDB)
- **非同期ランタイム**: Tokio (actix-web依存)
- **メッセージング**: Apache Kafka
- **コンテナ**: Docker & Docker Compose

## プロジェクト構成（モノレポ + クリーンアーキテクチャ）

```
rust-practice-ec/
├── Cargo.toml                    # ワークスペース定義
├── docker-compose.yml            # インフラ（MySQL, Kafka）
└── src/
    ├── order/                    # 注文サービス
    │   ├── Cargo.toml
    │   └── src/
    │       ├── main.rs           # エントリーポイント
    │       ├── domain/           # ドメイン層（エンティティ、値オブジェクト）
    │       ├── service/          # サービス層（ユースケース）
    │       ├── datasource/       # データソース層（リポジトリ実装）
    │       └── controller/       # コントローラー層（HTTPハンドラ）
    ├── inventory/                # 在庫サービス
    │   └── ...（同様の構成）
    └── payment/                  # 決済サービス
        └── ...（同様の構成）
```

> [!NOTE]
> **モジュラーモノリス的アプローチ**: 各サービスは独立したクレート（パッケージ）として構成されていますが、1つのリポジトリで管理します。将来的にマイクロサービスとして分離する際にも、この構成なら容易に対応できます。

## チュートリアルの構成

### Module 1: プロジェクトのセットアップとアーキテクチャ設計
- Cargo Workspaceによるモノレポ構成
- クリーンアーキテクチャの各層の責務
- Docker Composeによるインフラ構築（MySQL, Kafka, Zookeeper）

### Module 2: ドメイン層の実装
- **Algebraic Data Types (ADTs)**: Enumを用いた無効な状態の排除
- New Type Pattern とトレイトによる振る舞いの抽象化
- ドメインエンティティとビジネスルール
- **テストコードの作成と実行**

### Module 3: データソース層の実装
- 非同期DB接続（`sqlx`）
- Connection Poolの管理とブロッキング回避
- Repositoryパターンによる永続化の抽象化
- **テストコードの作成と実行**

### Module 4: サービス層の実装
- ユースケースの実装
- トレイトを用いた依存性の注入
- エラーハンドリング
- **テストコードの作成と実行**

### Module 5: コントローラー層の実装 (Actix-web)
- リクエストハンドリングとDTO
- エラーハンドリングのミドルウェア化
- **サーバー起動の確認**
- **テストコードの作成と実行**

### Module 6: Kafkaによる非同期メッセージング
- イベント駆動アーキテクチャ（EDA）
- Producer/Consumerの実装

---

# Module 1: プロジェクトのセットアップとアーキテクチャ設計

このモジュールでは、開発環境の構築と、クリーンアーキテクチャに基づいたプロジェクト構造を作成します。

## 1.1 クリーンアーキテクチャの概要

各サービスは以下の4層で構成されます。依存の向きは **外側から内側へ一方向** です。

```
┌─────────────────────────────────────────────┐
│           Controller層 (HTTP)               │  ← 外側（フレームワーク依存）
├─────────────────────────────────────────────┤
│           Service層 (Use Cases)             │
├─────────────────────────────────────────────┤
│           Datasource層 (Repository実装)     │
├─────────────────────────────────────────────┤
│           Domain層 (Entities)               │  ← 内側（純粋なビジネスロジック）
└─────────────────────────────────────────────┘
```

### 各層の責務

| 層 | 責務 | 依存先 |
|---|---|---|
| **Domain** | エンティティ、値オブジェクト、ドメインロジック、リポジトリトレイト（インターフェース） | なし（純粋） |
| **Service** | ユースケース、ビジネスオーケストレーション | Domain層のみ |
| **Datasource** | リポジトリトレイトの具体的な実装（MySQL, Kafkaなど） | Domain層のみ |
| **Controller** | HTTPリクエスト/レスポンスの変換、ルーティング | Service層, Domain層 |

> [!TIP]
> **Effective Rust**: Domain層はフレームワーク（actix-web）や外部ライブラリ（sqlx）に依存しないように保ちます。これにより、ドメインロジックのテストが容易になり、フレームワークの変更にも影響を受けません。

## 1.2 Cargo Workspaceの構築

### Task: ワークスペースの作成

ルートの `Cargo.toml` を以下のように定義してください。

```toml
[workspace]
members = [
    "src/order",
    "src/inventory",
    "src/payment",
]
resolver = "2"

# ワークスペース全体で共有する依存関係
[workspace.dependencies]
# Web Framework
actix-web = "4"
actix-rt = "2"

# Async Runtime
tokio = { version = "1", features = ["full"] }
async-trait = "0.1"

# Database
sqlx = { version = "0.7", features = ["runtime-tokio-rustls", "mysql", "macros", "chrono", "uuid"] }

# Serialization
serde = { version = "1", features = ["derive"] }
serde_json = "1"

# Error Handling
thiserror = "1"
anyhow = "1"

# Logging
tracing = "0.1"
tracing-subscriber = { version = "0.3", features = ["env-filter"] }

# Utility
uuid = { version = "1", features = ["v4", "serde"] }
chrono = { version = "0.4", features = ["serde"] }
dotenv = "0.15"

# Kafka
rdkafka = { version = "0.36", features = ["cmake-build"] }

# Testing
mockall = "0.11"
```

> [!TIP]
> **`workspace.dependencies`** を使うことで、各サービスで同じバージョンのライブラリを使用でき、依存関係の管理が簡潔になります。各サービスの `Cargo.toml` では `{ workspace = true }` と書くだけです。

### Task: 各サービスの Cargo.toml

各サービス（例: `src/order/Cargo.toml`）は以下のように定義します。

```toml
[package]
name = "order"
version = "0.1.0"
edition = "2021"

[[bin]]
name = "order"
path = "src/main.rs"

[dependencies]
actix-web = { workspace = true }
tokio = { workspace = true }
async-trait = { workspace = true }
sqlx = { workspace = true }
serde = { workspace = true }
serde_json = { workspace = true }
thiserror = { workspace = true }
uuid = { workspace = true }
chrono = { workspace = true }
dotenv = { workspace = true }
tracing = { workspace = true }
tracing-subscriber = { workspace = true }

[dev-dependencies]
mockall = { workspace = true }
```

### Task: ディレクトリ構造の作成

各サービス内にクリーンアーキテクチャの層を作成します。

```bash
# Order サービス
mkdir -p src/order/src/{domain,service,datasource,controller}

# Inventory サービス  
mkdir -p src/inventory/src/{domain,service,datasource,controller}

# Payment サービス
mkdir -p src/payment/src/{domain,service,datasource,controller}
```

## 1.3 Docker Composeによるインフラ構築

### Task: docker-compose.yml の作成

以下の要件を満たす `docker-compose.yml` をルートディレクトリに作成してください。

1.  **MySQL 8.0**:
    - データ永続化のためにVolumeマウントを行うこと。
    - 初期データベース作成用の環境変数を設定すること。
2.  **Zookeeper & Kafka**:
    - サービス間の通信が可能になるよう、ポート設定（例: 9092）に注意してください。

**ヒント:** 各サービスで論理的に異なるデータベース（Schemas）を使用します（例: `order_db`, `inventory_db`, `payment_db`）。

```yaml
version: '3.8'
services:
  mysql:
    image: mysql:8.0
    environment:
      MYSQL_ROOT_PASSWORD: rootpassword
      MYSQL_USER: ecuser
      MYSQL_PASSWORD: ecpassword
    ports:
      - "3306:3306"
    volumes:
      - mysql_data:/var/lib/mysql
      - ./init-db.sql:/docker-entrypoint-initdb.d/init.sql
    healthcheck:
      test: ["CMD", "mysqladmin", "ping", "-h", "localhost"]
      timeout: 20s
      retries: 10

  zookeeper:
    image: confluentinc/cp-zookeeper:7.4.0
    environment:
      ZOOKEEPER_CLIENT_PORT: 2181

  kafka:
    image: confluentinc/cp-kafka:7.4.0
    depends_on:
      - zookeeper
    ports:
      - "9092:9092"
    environment:
      KAFKA_BROKER_ID: 1
      KAFKA_ZOOKEEPER_CONNECT: zookeeper:2181
      KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://localhost:9092
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1

volumes:
  mysql_data:
```

### Task: 初期化SQLの作成

```sql
-- init-db.sql
CREATE DATABASE IF NOT EXISTS order_db;
CREATE DATABASE IF NOT EXISTS inventory_db;
CREATE DATABASE IF NOT EXISTS payment_db;

GRANT ALL PRIVILEGES ON order_db.* TO 'ecuser'@'%';
GRANT ALL PRIVILEGES ON inventory_db.* TO 'ecuser'@'%';
GRANT ALL PRIVILEGES ON payment_db.* TO 'ecuser'@'%';
```

---

# Module 2: ドメイン層の実装

ドメイン層は最も内側の層であり、外部ライブラリに依存しない純粋なビジネスロジックを記述します。

## 2.1 ディレクトリ構成

```
src/order/src/domain/
├── mod.rs              # モジュール定義
├── order.rs            # Orderエンティティ
├── order_id.rs         # OrderId値オブジェクト
├── order_status.rs     # OrderStatus列挙型
├── order_item.rs       # OrderItemエンティティ
├── order_error.rs      # ドメインエラー
└── order_repository.rs # リポジトリトレイト（インターフェース）
```

## 2.2 New Type Pattern による型安全性

IDや数量などを単なる `String` や `i32` で扱うと、取り違えのバグが発生しやすくなります。

### Task: 値オブジェクトの作成

`src/order/src/domain/order_id.rs`:

```rust
use serde::{Deserialize, Serialize};

/// 注文を一意に識別するID
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct OrderId(String);

impl OrderId {
    pub fn new(id: impl Into<String>) -> Self {
        Self(id.into())
    }

    pub fn generate() -> Self {
        Self(uuid::Uuid::new_v4().to_string())
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl From<String> for OrderId {
    fn from(s: String) -> Self {
        Self(s)
    }
}

impl std::fmt::Display for OrderId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.0)
    }
}
```

同様に `CustomerId`, `ProductId` なども作成してください。

> [!TIP]
> **Effective Rust**: `impl Into<String>` を使うことで、`&str` と `String` の両方を受け付けるAPIを簡潔に書けます。

## 2.3 Algebraic Data Types (ADTs) で状態を表現する

Rustの `enum` は直和型（Sum Type）であり、「無効な状態」をコンパイルレベルで排除できます。

### Task: 注文ステータスの定義

`src/order/src/domain/order_status.rs`:

```rust
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum OrderStatus {
    /// 支払い待ち
    PendingPayment,
    /// 支払い失敗（理由を含む）
    PaymentFailed(String),
    /// 支払い完了
    Paid,
    /// 発送済み（追跡番号を含む）
    Shipped { tracking_number: String },
    /// 配達完了
    Delivered,
    /// キャンセル済み
    Cancelled,
}

impl OrderStatus {
    /// この状態でアイテム追加が可能かどうか
    pub fn can_add_item(&self) -> bool {
        matches!(self, OrderStatus::PendingPayment)
    }

    /// この状態でキャンセル可能かどうか
    pub fn can_cancel(&self) -> bool {
        matches!(self, OrderStatus::PendingPayment | OrderStatus::Paid)
    }
}
```

このように、**各状態に必要なデータのみを持たせる**ことで、 `Option<String>` を多用する「nullチェック地獄」から解放されます。

## 2.4 ドメインエンティティの実装

### Task: Orderエンティティの作成

`src/order/src/domain/order.rs`:

```rust
use crate::domain::{
    CustomerId, OrderId, OrderItem, OrderStatus, OrderError
};
use chrono::{DateTime, Utc};

#[derive(Debug, Clone)]
pub struct Order {
    id: OrderId,
    customer_id: CustomerId,
    items: Vec<OrderItem>,
    status: OrderStatus,
    created_at: DateTime<Utc>,
    updated_at: DateTime<Utc>,
}

impl Order {
    /// 新しい注文を作成
    pub fn new(customer_id: CustomerId) -> Self {
        let now = Utc::now();
        Self {
            id: OrderId::generate(),
            customer_id,
            items: Vec::new(),
            status: OrderStatus::PendingPayment,
            created_at: now,
            updated_at: now,
        }
    }

    /// アイテムを追加（PendingPayment状態でのみ可能）
    pub fn add_item(&mut self, item: OrderItem) -> Result<(), OrderError> {
        if !self.status.can_add_item() {
            return Err(OrderError::InvalidStateTransition {
                current: format!("{:?}", self.status),
                action: "add_item".to_string(),
            });
        }
        self.items.push(item);
        self.updated_at = Utc::now();
        Ok(())
    }

    /// 合計金額を計算
    pub fn total_amount(&self) -> u64 {
        self.items.iter().map(|item| item.subtotal()).sum()
    }

    /// 支払い完了にする
    pub fn mark_as_paid(&mut self) -> Result<(), OrderError> {
        match &self.status {
            OrderStatus::PendingPayment => {
                self.status = OrderStatus::Paid;
                self.updated_at = Utc::now();
                Ok(())
            }
            _ => Err(OrderError::InvalidStateTransition {
                current: format!("{:?}", self.status),
                action: "mark_as_paid".to_string(),
            }),
        }
    }

    // Getters
    pub fn id(&self) -> &OrderId { &self.id }
    pub fn customer_id(&self) -> &CustomerId { &self.customer_id }
    pub fn items(&self) -> &[OrderItem] { &self.items }
    pub fn status(&self) -> &OrderStatus { &self.status }
}
```

### Task: ドメインエラーの定義

`src/order/src/domain/order_error.rs`:

```rust
use thiserror::Error;

#[derive(Debug, Error)]
pub enum OrderError {
    #[error("Invalid state transition: cannot {action} when status is {current}")]
    InvalidStateTransition { current: String, action: String },

    #[error("Order not found: {0}")]
    NotFound(String),

    #[error("Validation error: {0}")]
    ValidationError(String),
}
```

> [!TIP]
> **Effective Rust**: `thiserror` クレートを使うと、`std::error::Error` トレイトの実装を簡潔に書けます。ドメイン層で使用するのは `thiserror` のみで、`anyhow` はアプリケーション層で使用します。

## 2.5 リポジトリトレイト（インターフェース）の定義

**重要**: リポジトリの「インターフェース（トレイト）」はドメイン層に配置し、「実装」はデータソース層に配置します。

### Task: リポジトリトレイトの作成

`src/order/src/domain/order_repository.rs`:

```rust
use async_trait::async_trait;
use crate::domain::{Order, OrderId, OrderError};

/// 注文の永続化を抽象化するトレイト
/// 具体的な実装（MySQL, PostgreSQLなど）はDatasource層で行う
#[async_trait]
pub trait OrderRepository: Send + Sync {
    /// IDで注文を検索
    async fn find_by_id(&self, id: &OrderId) -> Result<Option<Order>, OrderError>;
    
    /// 注文を保存（新規作成または更新）
    async fn save(&self, order: &Order) -> Result<(), OrderError>;
    
    /// 顧客IDで注文一覧を取得
    async fn find_by_customer_id(&self, customer_id: &str) -> Result<Vec<Order>, OrderError>;
}
```

> [!NOTE]
> `async_trait` クレートは、トレイト内で非同期関数を定義するために必要です。`Send + Sync` を付けることで、マルチスレッド環境でも安全に使用できます。

### Step: テストコードの作成と実行

**ドメインロジックを実装したら、すぐにテストを書いて検証しましょう。**

`src/order/src/domain/order_test.rs`:

```rust
#[cfg(test)]
mod tests {
    use super::*;
    use crate::domain::{CustomerId, OrderItem, ProductId, OrderStatus};

    #[test]
    fn test_new_order_has_pending_payment_status() {
        let order = Order::new(CustomerId::new("customer-1"));
        
        assert!(matches!(order.status(), OrderStatus::PendingPayment));
        assert!(order.items().is_empty());
    }

    #[test]
    fn test_add_item_when_pending_payment() {
        let mut order = Order::new(CustomerId::new("customer-1"));
        let item = OrderItem::new(
            ProductId::new("product-1"),
            2,
            1000,
        );

        let result = order.add_item(item);

        assert!(result.is_ok());
        assert_eq!(order.items().len(), 1);
    }

    #[test]
    fn test_add_item_fails_when_paid() {
        let mut order = Order::new(CustomerId::new("customer-1"));
        order.mark_as_paid().unwrap(); // 状態を変更

        let item = OrderItem::new(
            ProductId::new("product-1"),
            1,
            500,
        );

        let result = order.add_item(item);

        assert!(result.is_err());
    }

    #[test]
    fn test_total_amount_calculation() {
        let mut order = Order::new(CustomerId::new("customer-1"));
        order.add_item(OrderItem::new(ProductId::new("p1"), 2, 1000)).unwrap();
        order.add_item(OrderItem::new(ProductId::new("p2"), 3, 500)).unwrap();

        // 2 * 1000 + 3 * 500 = 3500
        assert_eq!(order.total_amount(), 3500);
    }

    #[test]
    fn test_order_status_transitions() {
        let status = OrderStatus::Shipped {
            tracking_number: "TRACK123".to_string(),
        };

        match status {
            OrderStatus::Shipped { tracking_number } => {
                assert_eq!(tracking_number, "TRACK123");
            }
            _ => panic!("Expected Shipped status"),
        }
    }
}
```

#### テストの実行

```bash
# Order サービスのテストを実行
cargo test -p order

# 特定のテスト関数のみ実行
cargo test -p order test_add_item_when_pending_payment

# テストの出力を表示
cargo test -p order -- --nocapture

# 全ワークスペースのテストを実行
cargo test --workspace
```

> [!TIP]
> **Effective Rust**: テストは `#[cfg(test)]` で囲むのがRustの慣習です。本番ビルドには含まれません。AAA（Arrange-Act-Assert）パターンでテストを構造化すると読みやすくなります。

---

# Module 3: データソース層の実装

データソース層では、ドメイン層で定義したリポジトリトレイトを具体的な技術（MySQL）を使って実装します。

## 3.1 ディレクトリ構成

```
src/order/src/datasource/
├── mod.rs
├── order_repository_db.rs    # MySQLを使ったリポジトリ実装
└── order_record.rs           # DBレコードとドメインモデルの変換
```

## 3.2 sqlx のセットアップ

`sqlx` は純粋な非同期ドライバであり、**コンパイル時のSQL検証機能**が強力です。

### Task: Connection Pool の管理

`src/order/src/datasource/mod.rs`:

```rust
use sqlx::mysql::MySqlPoolOptions;
use sqlx::MySqlPool;

pub mod order_repository_db;
pub mod order_record;

/// Connection Pool を作成
pub async fn create_pool(database_url: &str) -> Result<MySqlPool, sqlx::Error> {
    MySqlPoolOptions::new()
        .max_connections(20)  // 負荷に応じて調整
        .connect(database_url)
        .await
}
```

> [!WARNING]
> **Blocking vs Non-Blocking**: DBクエリはI/Oバウンドな操作です。同期的なドライバを使うとクエリ待ちでスレッドがブロックされ、性能が劣化します。`sqlx` のような非同期ドライバを使うことで、少数のスレッドで数千のリクエストを捌けます。

## 3.3 DBレコードとドメインモデルの変換

### Task: レコード構造体の定義

`src/order/src/datasource/order_record.rs`:

```rust
use sqlx::FromRow;
use chrono::{DateTime, Utc};

/// DBから取得した行をマッピングするための構造体
#[derive(Debug, FromRow)]
pub struct OrderRecord {
    pub id: String,
    pub customer_id: String,
    pub status: String,
    pub total_amount: i64,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, FromRow)]
pub struct OrderItemRecord {
    pub id: String,
    pub order_id: String,
    pub product_id: String,
    pub quantity: i32,
    pub unit_price: i64,
}
```

## 3.4 リポジトリの実装

### Task: MySQLリポジトリの実装

`src/order/src/datasource/order_repository_db.rs`:

```rust
use async_trait::async_trait;
use sqlx::MySqlPool;
use crate::domain::{Order, OrderId, OrderError, OrderRepository};
use super::order_record::OrderRecord;

pub struct OrderRepositoryDb {
    pool: MySqlPool,
}

impl OrderRepositoryDb {
    pub fn new(pool: MySqlPool) -> Self {
        Self { pool }
    }
}

#[async_trait]
impl OrderRepository for OrderRepositoryDb {
    async fn find_by_id(&self, id: &OrderId) -> Result<Option<Order>, OrderError> {
        let record = sqlx::query_as::<_, OrderRecord>(
            r#"
            SELECT id, customer_id, status, total_amount, created_at, updated_at
            FROM orders
            WHERE id = ?
            "#
        )
        .bind(id.as_str())
        .fetch_optional(&self.pool)
        .await
        .map_err(|e| OrderError::Infrastructure(e.to_string()))?;

        match record {
            Some(rec) => {
                // TODO: レコードからドメインモデルへの変換
                todo!("Convert OrderRecord to Order")
            }
            None => Ok(None),
        }
    }

    async fn save(&self, order: &Order) -> Result<(), OrderError> {
        sqlx::query(
            r#"
            INSERT INTO orders (id, customer_id, status, total_amount, created_at, updated_at)
            VALUES (?, ?, ?, ?, ?, ?)
            ON DUPLICATE KEY UPDATE
                status = VALUES(status),
                total_amount = VALUES(total_amount),
                updated_at = VALUES(updated_at)
            "#
        )
        .bind(order.id().as_str())
        .bind(order.customer_id().as_str())
        .bind(format!("{:?}", order.status()))
        .bind(order.total_amount() as i64)
        .bind(order.created_at())
        .bind(order.updated_at())
        .execute(&self.pool)
        .await
        .map_err(|e| OrderError::Infrastructure(e.to_string()))?;

        Ok(())
    }

    async fn find_by_customer_id(&self, customer_id: &str) -> Result<Vec<Order>, OrderError> {
        // TODO: 実装
        todo!()
    }
}
```

### Step: テストコードの作成と実行

リポジトリ層のテストでは、実際のDBを使った統合テストが有効です。

```rust
#[cfg(test)]
mod tests {
    use super::*;

    async fn get_test_pool() -> MySqlPool {
        let database_url = std::env::var("TEST_DATABASE_URL")
            .expect("TEST_DATABASE_URL must be set");
        MySqlPool::connect(&database_url).await.unwrap()
    }

    #[tokio::test]
    async fn test_save_and_find_order() {
        // Arrange
        let pool = get_test_pool().await;
        let repo = OrderRepositoryDb::new(pool);
        
        let order = Order::new(CustomerId::new("customer-1"));

        // Act
        repo.save(&order).await.expect("Failed to save order");
        let found = repo.find_by_id(order.id()).await.expect("Failed to find order");

        // Assert
        assert!(found.is_some());
        assert_eq!(found.unwrap().id(), order.id());
    }
}
```

#### テストの実行

```bash
# Docker ComposeでテストDBを起動
docker compose up -d mysql

# 環境変数を設定してテスト実行
TEST_DATABASE_URL="mysql://ecuser:ecpassword@localhost:3306/order_db" cargo test -p order

# DB統合テストは直列実行推奨（競合回避）
cargo test -p order -- --test-threads=1
```

> [!WARNING]
> **統合テストの注意点**: DBを使うテストは互いに干渉しないよう、テストごとにユニークなIDを使用するか、テスト後にクリーンアップしてください。

---

# Module 4: サービス層の実装

サービス層では、ユースケース（ビジネスロジックのオーケストレーション）を実装します。

## 4.1 ディレクトリ構成

```
src/order/src/service/
├── mod.rs
├── order_service.rs       # 注文のユースケース
└── order_service_error.rs # サービス層のエラー
```

## 4.2 依存性の注入（DI）

サービス層はリポジトリに依存しますが、**具体的な実装（MySQL）ではなく、トレイト（インターフェース）に依存**します。

### Task: サービスの実装

`src/order/src/service/order_service.rs`:

```rust
use std::sync::Arc;
use crate::domain::{
    CustomerId, Order, OrderError, OrderId, OrderItem, OrderRepository,
};

pub struct OrderService<R: OrderRepository> {
    repository: Arc<R>,
}

impl<R: OrderRepository> OrderService<R> {
    pub fn new(repository: Arc<R>) -> Self {
        Self { repository }
    }

    /// 新しい注文を作成
    pub async fn create_order(&self, customer_id: CustomerId) -> Result<Order, OrderError> {
        let order = Order::new(customer_id);
        self.repository.save(&order).await?;
        Ok(order)
    }

    /// 注文にアイテムを追加
    pub async fn add_item_to_order(
        &self,
        order_id: &OrderId,
        item: OrderItem,
    ) -> Result<Order, OrderError> {
        let mut order = self.repository
            .find_by_id(order_id)
            .await?
            .ok_or_else(|| OrderError::NotFound(order_id.to_string()))?;

        order.add_item(item)?;
        self.repository.save(&order).await?;
        
        Ok(order)
    }

    /// 注文を取得
    pub async fn get_order(&self, order_id: &OrderId) -> Result<Option<Order>, OrderError> {
        self.repository.find_by_id(order_id).await
    }
}
```

> [!TIP]
> **Effective Rust**: ジェネリクス `<R: OrderRepository>` を使うことで、テスト時にはモックリポジトリを、本番時にはMySQLリポジトリを注入できます。これが「依存性逆転の原則」のRust流実装です。

### Step: テストコードの作成と実行（モックを使用）

サービス層のテストでは、`mockall` を使ってリポジトリをモックします。

```rust
#[cfg(test)]
mod tests {
    use super::*;
    use mockall::predicate::*;
    use crate::domain::OrderRepository;

    // モックの自動生成
    mockall::mock! {
        pub OrderRepo {}
        
        #[async_trait::async_trait]
        impl OrderRepository for OrderRepo {
            async fn find_by_id(&self, id: &OrderId) -> Result<Option<Order>, OrderError>;
            async fn save(&self, order: &Order) -> Result<(), OrderError>;
            async fn find_by_customer_id(&self, customer_id: &str) -> Result<Vec<Order>, OrderError>;
        }
    }

    #[tokio::test]
    async fn test_create_order_success() {
        // Arrange
        let mut mock_repo = MockOrderRepo::new();
        mock_repo
            .expect_save()
            .times(1)
            .returning(|_| Ok(()));

        let service = OrderService::new(Arc::new(mock_repo));

        // Act
        let result = service.create_order(CustomerId::new("customer-1")).await;

        // Assert
        assert!(result.is_ok());
        let order = result.unwrap();
        assert!(matches!(order.status(), OrderStatus::PendingPayment));
    }

    #[tokio::test]
    async fn test_add_item_to_non_existent_order() {
        // Arrange
        let mut mock_repo = MockOrderRepo::new();
        mock_repo
            .expect_find_by_id()
            .returning(|_| Ok(None)); // 注文が見つからない

        let service = OrderService::new(Arc::new(mock_repo));
        let order_id = OrderId::new("non-existent");
        let item = OrderItem::new(ProductId::new("p1"), 1, 1000);

        // Act
        let result = service.add_item_to_order(&order_id, item).await;

        // Assert
        assert!(matches!(result, Err(OrderError::NotFound(_))));
    }
}
```

#### テストの実行

```bash
# サービス層のテストを実行
cargo test -p order

# 特定のテストのみ
cargo test -p order test_create_order_success
```

---

# Module 5: コントローラー層の実装 (Actix-web)

コントローラー層では、HTTPリクエスト/レスポンスの変換とルーティングを担当します。

## 5.1 ディレクトリ構成

```
src/order/src/controller/
├── mod.rs
├── order_controller.rs    # HTTPハンドラ
├── request/               # リクエストDTO
│   ├── mod.rs
│   └── order_request.rs
└── response/              # レスポンスDTO
    ├── mod.rs
    └── order_response.rs
```

## 5.2 DTO (Data Transfer Object) の定義

APIの入力/出力はドメインモデルを直接使わず、DTOを定義します。

### Task: リクエストDTOの作成

`src/order/src/controller/request/order_request.rs`:

```rust
use serde::Deserialize;

#[derive(Debug, Deserialize)]
pub struct CreateOrderRequest {
    pub customer_id: String,
}

#[derive(Debug, Deserialize)]
pub struct AddItemRequest {
    pub product_id: String,
    pub quantity: u32,
    pub unit_price: u64,
}
```

### Task: レスポンスDTOの作成

`src/order/src/controller/response/order_response.rs`:

```rust
use serde::Serialize;
use crate::domain::Order;

#[derive(Debug, Serialize)]
pub struct OrderResponse {
    pub id: String,
    pub customer_id: String,
    pub status: String,
    pub total_amount: u64,
    pub items: Vec<OrderItemResponse>,
}

#[derive(Debug, Serialize)]
pub struct OrderItemResponse {
    pub product_id: String,
    pub quantity: u32,
    pub unit_price: u64,
}

impl From<&Order> for OrderResponse {
    fn from(order: &Order) -> Self {
        Self {
            id: order.id().to_string(),
            customer_id: order.customer_id().to_string(),
            status: format!("{:?}", order.status()),
            total_amount: order.total_amount(),
            items: order.items().iter().map(|i| OrderItemResponse {
                product_id: i.product_id().to_string(),
                quantity: i.quantity(),
                unit_price: i.unit_price(),
            }).collect(),
        }
    }
}
```

## 5.3 ハンドラの実装

### Task: コントローラーの実装

`src/order/src/controller/order_controller.rs`:

```rust
use actix_web::{web, HttpResponse, Result};
use std::sync::Arc;
use crate::domain::OrderRepository;
use crate::service::OrderService;
use super::request::{CreateOrderRequest, AddItemRequest};
use super::response::OrderResponse;

/// 注文を作成
pub async fn create_order<R: OrderRepository + 'static>(
    service: web::Data<Arc<OrderService<R>>>,
    body: web::Json<CreateOrderRequest>,
) -> Result<HttpResponse> {
    let customer_id = body.customer_id.clone().into();
    
    match service.create_order(customer_id).await {
        Ok(order) => {
            let response: OrderResponse = (&order).into();
            Ok(HttpResponse::Created().json(response))
        }
        Err(e) => {
            Ok(HttpResponse::InternalServerError().json(format!("{}", e)))
        }
    }
}

/// 注文を取得
pub async fn get_order<R: OrderRepository + 'static>(
    service: web::Data<Arc<OrderService<R>>>,
    path: web::Path<String>,
) -> Result<HttpResponse> {
    let order_id = path.into_inner().into();
    
    match service.get_order(&order_id).await {
        Ok(Some(order)) => {
            let response: OrderResponse = (&order).into();
            Ok(HttpResponse::Ok().json(response))
        }
        Ok(None) => Ok(HttpResponse::NotFound().finish()),
        Err(e) => Ok(HttpResponse::InternalServerError().json(format!("{}", e))),
    }
}
```

## 5.4 メインエントリーポイント

### Task: main.rs の実装

`src/order/src/main.rs`:

```rust
use actix_web::{web, App, HttpServer};
use std::sync::Arc;

mod domain;
mod service;
mod datasource;
mod controller;

use datasource::{create_pool, order_repository_db::OrderRepositoryDb};
use service::OrderService;
use controller::order_controller;

#[actix_web::main]
async fn main() -> std::io::Result<()> {
    // 環境変数の読み込み
    dotenv::dotenv().ok();
    
    // ロガーの初期化
    tracing_subscriber::fmt::init();

    let database_url = std::env::var("DATABASE_URL")
        .expect("DATABASE_URL must be set");

    // Connection Pool の作成
    let pool = create_pool(&database_url)
        .await
        .expect("Failed to create pool");

    // 依存関係の組み立て（DI）
    let repository = Arc::new(OrderRepositoryDb::new(pool));
    let service = Arc::new(OrderService::new(repository));

    tracing::info!("Starting Order Service on 0.0.0.0:8080");

    HttpServer::new(move || {
        App::new()
            .app_data(web::Data::new(service.clone()))
            .service(
                web::scope("/api/v1")
                    .route("/orders", web::post().to(order_controller::create_order::<OrderRepositoryDb>))
                    .route("/orders/{id}", web::get().to(order_controller::get_order::<OrderRepositoryDb>))
            )
    })
    .bind("0.0.0.0:8080")?
    .run()
    .await
}
```

### Step: サーバー起動の確認

**Controller実装後は、必ずサーバーが正常に起動するか確認しましょう。**

#### 1. 環境変数の設定

プロジェクトルートに `.env` ファイルを作成します。

```bash
# .env
DATABASE_URL=mysql://ecuser:ecpassword@localhost:3306/order_db
RUST_LOG=info
```

#### 2. 依存サービスの起動

```bash
# MySQLを起動
docker compose up -d mysql

# MySQLが起動完了するまで待機
docker compose logs -f mysql
```

#### 3. サーバーの起動

```bash
# Order Serviceを起動
cargo run -p order
```

期待される出力:
```
Starting Order Service on 0.0.0.0:8080
```

#### 4. ヘルスチェック

別のターミナルからリクエストを送信して動作確認します。

```bash
# 注文を作成
curl -X POST http://localhost:8080/api/v1/orders \
  -H "Content-Type: application/json" \
  -d '{"customer_id": "customer-1"}'

# 注文を取得
curl http://localhost:8080/api/v1/orders/{order_id}
```

#### 5. トラブルシューティング

起動に失敗した場合のチェックポイント:

- **DB接続エラー**: `DATABASE_URL` が正しいか、MySQLが起動しているか確認
- **ポート競合**: 8080ポートが他のプロセスで使用されていないか確認
- **コンパイルエラー**: `cargo check -p order` でエラーを確認

```bash
# ポートの使用状況を確認
lsof -i :8080

# 詳細なログを有効化
RUST_LOG=debug cargo run -p order
```

> [!TIP]
> **Effective Rust**: 開発中は `cargo watch` を使うと、ファイル変更時に自動で再コンパイル・再起動してくれます。`cargo install cargo-watch` 後、`cargo watch -x 'run -p order'` で実行できます。

### Step: Controller層のテストコード作成と実行

Actix-webにはテスト用のユーティリティが用意されています。

```rust
#[cfg(test)]
mod tests {
    use super::*;
    use actix_web::{test, App, web};

    #[actix_web::test]
    async fn test_create_order_endpoint() {
        // TODO: モックサービスを使ったテスト
        let app = test::init_service(
            App::new()
                .route("/api/v1/orders", web::post().to(|| async {
                    HttpResponse::Created().json(serde_json::json!({
                        "id": "order-1",
                        "customer_id": "customer-1",
                        "status": "PendingPayment"
                    }))
                }))
        ).await;

        let req = test::TestRequest::post()
            .uri("/api/v1/orders")
            .set_json(serde_json::json!({
                "customer_id": "customer-1"
            }))
            .to_request();

        let resp = test::call_service(&app, req).await;

        assert!(resp.status().is_success());
    }
}
```

#### テストの実行

```bash
# Controller層のテストを実行
cargo test -p order

# すべてのワークスペースメンバーのテストを実行
cargo test --workspace
```

---

# Module 6: Kafkaによる非同期メッセージング

サービス間の連携には、HTTP（同期）ではなくメッセージング（非同期）を優先します。

## 6.1 イベントの定義

各サービスで発生するドメインイベントを定義します。

`src/order/src/domain/order_event.rs`:

```rust
use serde::{Deserialize, Serialize};
use chrono::{DateTime, Utc};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum OrderEvent {
    OrderCreated {
        order_id: String,
        customer_id: String,
        created_at: DateTime<Utc>,
    },
    OrderPaid {
        order_id: String,
        total_amount: u64,
        paid_at: DateTime<Utc>,
    },
}
```

## 6.2 Kafka Producer の実装

`src/order/src/datasource/kafka_publisher.rs`:

```rust
use rdkafka::config::ClientConfig;
use rdkafka::producer::{FutureProducer, FutureRecord};
use std::time::Duration;
use crate::domain::OrderEvent;

pub struct KafkaEventPublisher {
    producer: FutureProducer,
    topic: String,
}

impl KafkaEventPublisher {
    pub fn new(brokers: &str, topic: &str) -> Self {
        let producer: FutureProducer = ClientConfig::new()
            .set("bootstrap.servers", brokers)
            .set("message.timeout.ms", "5000")
            .create()
            .expect("Producer creation error");

        Self {
            producer,
            topic: topic.to_owned(),
        }
    }

    pub async fn publish(&self, event: &OrderEvent) -> Result<(), String> {
        let payload = serde_json::to_string(event)
            .map_err(|e| e.to_string())?;
        
        let key = match event {
            OrderEvent::OrderCreated { order_id, .. } => order_id.clone(),
            OrderEvent::OrderPaid { order_id, .. } => order_id.clone(),
        };

        let record = FutureRecord::to(&self.topic)
            .payload(&payload)
            .key(&key);

        self.producer
            .send(record, Duration::from_secs(5))
            .await
            .map_err(|(e, _)| e.to_string())?;

        Ok(())
    }
}
```

---

# Module 7: 在庫サービスの実装

このモジュールでは、在庫管理サービスを実装します。注文サービスからのイベントを受け取り、在庫の引当・解放を行います。

> [!NOTE]
> **学習方針**: 在庫サービスのドメインモデルやリポジトリはインターフェースのみを提示し、具体的な実装は学習者が考える形式とします。Kafka連携部分のみ詳細なコード例を提供します。

## 7.1 プロジェクトセットアップ

在庫サービスのディレクトリ構成を作成します。

```bash
mkdir -p inventory/src/{domain,service,datasource,controller}
```

`inventory/Cargo.toml`:

```toml
[package]
name = "inventory"
version = "0.1.0"
edition = "2021"

[[bin]]
name = "inventory"
path = "src/main.rs"

[dependencies]
actix-web = { workspace = true }
tokio = { workspace = true }
async-trait = { workspace = true }
sqlx = { workspace = true }
serde = { workspace = true }
serde_json = { workspace = true }
thiserror = { workspace = true }
uuid = { workspace = true }
chrono = { workspace = true }
dotenv = { workspace = true }
tracing = { workspace = true }
tracing-subscriber = { workspace = true }
rdkafka = { workspace = true }

[dev-dependencies]
mockall = { workspace = true }
```

## 7.2 ドメイン層の設計（インターフェース）

### Task: 在庫エンティティの設計

以下のインターフェースを参考に、在庫ドメインを実装してください。

`inventory/src/domain/inventory.rs`:

```rust
use serde::{Deserialize, Serialize};

/// 商品の在庫を管理するエンティティ
/// 
/// 【ヒント】
/// - available_quantity: 販売可能な在庫数
/// - reserved_quantity: 引当済み（注文確定待ち）の在庫数
/// - 引当時は available から reserved へ移動
/// - 決済完了時は reserved を減らす
/// - 決済失敗時は reserved を available に戻す（補償）
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Inventory {
    pub product_id: ProductId,
    pub available_quantity: u32,
    pub reserved_quantity: u32,
}

impl Inventory {
    /// 在庫を引き当てる
    /// 
    /// 【課題】以下の仕様を実装してください：
    /// - available_quantity が quantity 以上あれば引当成功
    /// - 成功時: available を減らし、reserved を増やす
    /// - 失敗時: InsufficientStock エラーを返す
    pub fn reserve(&mut self, quantity: u32) -> Result<(), InventoryError> {
        todo!("在庫引当ロジックを実装してください")
    }

    /// 引当を解放する（補償トランザクション用）
    /// 
    /// 【課題】以下の仕様を実装してください：
    /// - reserved から available に quantity 分戻す
    pub fn release(&mut self, quantity: u32) -> Result<(), InventoryError> {
        todo!("在庫解放ロジックを実装してください")
    }

    /// 在庫を確定する（決済完了時）
    /// 
    /// 【課題】以下の仕様を実装してください：
    /// - reserved から quantity 分を減らす（出荷準備完了）
    pub fn confirm(&mut self, quantity: u32) -> Result<(), InventoryError> {
        todo!("在庫確定ロジックを実装してください")
    }
}
```

### Task: 在庫エラーの定義

```rust
use thiserror::Error;

#[derive(Debug, Error)]
pub enum InventoryError {
    #[error("Insufficient stock for product {product_id}: requested {requested}, available {available}")]
    InsufficientStock {
        product_id: String,
        requested: u32,
        available: u32,
    },

    #[error("Product not found: {0}")]
    ProductNotFound(String),

    #[error("Infrastructure error: {0}")]
    Infrastructure(String),
}
```

### Task: リポジトリトレイトの設計

```rust
use async_trait::async_trait;

/// 在庫永続化のインターフェース
/// 
/// 【ヒント】
/// - find_by_product_id: 商品IDで在庫を検索
/// - save: 在庫情報を保存（更新時に楽観的ロックを検討）
#[async_trait]
pub trait InventoryRepository: Send + Sync {
    async fn find_by_product_id(&self, product_id: &ProductId) 
        -> Result<Option<Inventory>, InventoryError>;
    
    async fn save(&self, inventory: &Inventory) 
        -> Result<(), InventoryError>;
}
```

## 7.3 Kafkaイベントの処理（詳細実装）

注文サービスからのイベントを受信し、在庫を操作します。

### Task: イベント定義

`inventory/src/domain/inventory_event.rs`:

```rust
use serde::{Deserialize, Serialize};
use chrono::{DateTime, Utc};

/// 在庫サービスが発行するイベント
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum InventoryEvent {
    /// 在庫引当成功
    InventoryReserved {
        order_id: String,
        product_id: String,
        quantity: u32,
        reserved_at: DateTime<Utc>,
    },
    /// 在庫引当失敗
    InventoryFailed {
        order_id: String,
        product_id: String,
        reason: String,
        failed_at: DateTime<Utc>,
    },
    /// 在庫解放（補償）
    InventoryReleased {
        order_id: String,
        product_id: String,
        quantity: u32,
        released_at: DateTime<Utc>,
    },
}

/// 注文サービスから受信するイベント
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum OrderEvent {
    OrderCreated {
        order_id: String,
        customer_id: String,
        product_id: String,
        quantity: u32,
        created_at: DateTime<Utc>,
    },
    OrderCancelled {
        order_id: String,
    },
}

/// 決済サービスから受信するイベント
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum PaymentEvent {
    PaymentCompleted {
        order_id: String,
        payment_id: String,
        amount: u64,
    },
    PaymentFailed {
        order_id: String,
        reason: String,
    },
}
```

### Task: Kafka Consumer の実装

`inventory/src/datasource/kafka_consumer.rs`:

```rust
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{Consumer, StreamConsumer};
use rdkafka::message::Message;
use futures::StreamExt;
use std::sync::Arc;
use crate::domain::{OrderEvent, PaymentEvent};
use crate::service::InventoryService;

pub struct KafkaEventConsumer {
    consumer: StreamConsumer,
}

impl KafkaEventConsumer {
    pub fn new(brokers: &str, group_id: &str, topics: &[&str]) -> Self {
        let consumer: StreamConsumer = ClientConfig::new()
            .set("group.id", group_id)
            .set("bootstrap.servers", brokers)
            .set("enable.auto.commit", "true")
            .set("auto.offset.reset", "earliest")
            .create()
            .expect("Consumer creation failed");

        consumer
            .subscribe(topics)
            .expect("Failed to subscribe to topics");

        Self { consumer }
    }

    /// イベントループを開始
    /// 
    /// 注文イベントと決済イベントを受信し、適切な処理を行う
    pub async fn start<R: crate::service::InventoryRepository>(
        &self,
        inventory_service: Arc<InventoryService<R>>,
        event_publisher: Arc<crate::datasource::KafkaEventPublisher>,
    ) {
        let mut stream = self.consumer.stream();

        while let Some(result) = stream.next().await {
            match result {
                Ok(message) => {
                    if let Some(payload) = message.payload() {
                        let payload_str = String::from_utf8_lossy(payload);
                        
                        // トピックに基づいてイベントを振り分け
                        match message.topic() {
                            "order-events" => {
                                self.handle_order_event(
                                    &payload_str,
                                    &inventory_service,
                                    &event_publisher,
                                ).await;
                            }
                            "payment-events" => {
                                self.handle_payment_event(
                                    &payload_str,
                                    &inventory_service,
                                    &event_publisher,
                                ).await;
                            }
                            _ => {
                                tracing::warn!("Unknown topic: {}", message.topic());
                            }
                        }
                    }
                }
                Err(e) => {
                    tracing::error!("Kafka error: {}", e);
                }
            }
        }
    }

    async fn handle_order_event<R: crate::service::InventoryRepository>(
        &self,
        payload: &str,
        service: &Arc<InventoryService<R>>,
        publisher: &Arc<crate::datasource::KafkaEventPublisher>,
    ) {
        match serde_json::from_str::<OrderEvent>(payload) {
            Ok(OrderEvent::OrderCreated { order_id, product_id, quantity, .. }) => {
                tracing::info!("Processing OrderCreated: {}", order_id);
                
                match service.reserve_inventory(&product_id, quantity).await {
                    Ok(_) => {
                        // 在庫引当成功イベントを発行
                        let event = crate::domain::InventoryEvent::InventoryReserved {
                            order_id,
                            product_id,
                            quantity,
                            reserved_at: chrono::Utc::now(),
                        };
                        if let Err(e) = publisher.publish(&event).await {
                            tracing::error!("Failed to publish InventoryReserved: {}", e);
                        }
                    }
                    Err(e) => {
                        // 在庫引当失敗イベントを発行
                        let event = crate::domain::InventoryEvent::InventoryFailed {
                            order_id,
                            product_id,
                            reason: e.to_string(),
                            failed_at: chrono::Utc::now(),
                        };
                        if let Err(e) = publisher.publish(&event).await {
                            tracing::error!("Failed to publish InventoryFailed: {}", e);
                        }
                    }
                }
            }
            Ok(OrderEvent::OrderCancelled { order_id }) => {
                tracing::info!("Processing OrderCancelled: {}", order_id);
                // 【課題】注文キャンセル時の在庫解放を実装してください
            }
            Err(e) => {
                tracing::error!("Failed to parse OrderEvent: {}", e);
            }
        }
    }

    async fn handle_payment_event<R: crate::service::InventoryRepository>(
        &self,
        payload: &str,
        service: &Arc<InventoryService<R>>,
        publisher: &Arc<crate::datasource::KafkaEventPublisher>,
    ) {
        match serde_json::from_str::<PaymentEvent>(payload) {
            Ok(PaymentEvent::PaymentCompleted { order_id, .. }) => {
                tracing::info!("Processing PaymentCompleted: {}", order_id);
                // 【課題】決済完了時の在庫確定を実装してください
                // ヒント: service.confirm_inventory() を呼び出す
            }
            Ok(PaymentEvent::PaymentFailed { order_id, reason }) => {
                tracing::info!("Processing PaymentFailed: {} - {}", order_id, reason);
                // 【課題】決済失敗時の在庫解放（補償）を実装してください
                // ヒント: service.release_inventory() を呼び出す
            }
            Err(e) => {
                tracing::error!("Failed to parse PaymentEvent: {}", e);
            }
        }
    }
}
```

### Task: Kafka Publisher の実装

`inventory/src/datasource/kafka_publisher.rs`:

```rust
use rdkafka::config::ClientConfig;
use rdkafka::producer::{FutureProducer, FutureRecord};
use std::time::Duration;
use crate::domain::InventoryEvent;

pub struct KafkaEventPublisher {
    producer: FutureProducer,
    topic: String,
}

impl KafkaEventPublisher {
    pub fn new(brokers: &str, topic: &str) -> Self {
        let producer: FutureProducer = ClientConfig::new()
            .set("bootstrap.servers", brokers)
            .set("message.timeout.ms", "5000")
            .create()
            .expect("Producer creation error");

        Self {
            producer,
            topic: topic.to_owned(),
        }
    }

    pub async fn publish(&self, event: &InventoryEvent) -> Result<(), String> {
        let payload = serde_json::to_string(event)
            .map_err(|e| e.to_string())?;
        
        let key = match event {
            InventoryEvent::InventoryReserved { order_id, .. } => order_id.clone(),
            InventoryEvent::InventoryFailed { order_id, .. } => order_id.clone(),
            InventoryEvent::InventoryReleased { order_id, .. } => order_id.clone(),
        };

        let record = FutureRecord::to(&self.topic)
            .payload(&payload)
            .key(&key);

        self.producer
            .send(record, Duration::from_secs(5))
            .await
            .map_err(|(e, _)| e.to_string())?;

        tracing::info!("Published event: {:?}", event);
        Ok(())
    }
}
```

## 7.4 サービス層の設計（インターフェース）

```rust
use std::sync::Arc;

pub struct InventoryService<R: InventoryRepository> {
    repository: Arc<R>,
}

impl<R: InventoryRepository> InventoryService<R> {
    pub fn new(repository: Arc<R>) -> Self {
        Self { repository }
    }

    /// 在庫を引き当てる
    /// 
    /// 【課題】以下の仕様を実装してください：
    /// 1. リポジトリから在庫を取得
    /// 2. 在庫エンティティの reserve() を呼び出し
    /// 3. リポジトリに保存
    pub async fn reserve_inventory(
        &self,
        product_id: &str,
        quantity: u32,
    ) -> Result<(), InventoryServiceError> {
        todo!("在庫引当サービスを実装してください")
    }

    /// 在庫を解放する（補償トランザクション）
    pub async fn release_inventory(
        &self,
        product_id: &str,
        quantity: u32,
    ) -> Result<(), InventoryServiceError> {
        todo!("在庫解放サービスを実装してください")
    }

    /// 在庫を確定する（決済完了時）
    pub async fn confirm_inventory(
        &self,
        product_id: &str,
        quantity: u32,
    ) -> Result<(), InventoryServiceError> {
        todo!("在庫確定サービスを実装してください")
    }
}
```

## 7.5 メインエントリーポイント

`inventory/src/main.rs`:

```rust
use std::sync::Arc;
use tokio::task;

mod domain;
mod service;
mod datasource;

use datasource::{create_pool, InventoryRepositoryDb, KafkaEventConsumer, KafkaEventPublisher};
use service::InventoryService;

#[tokio::main]
async fn main() -> std::io::Result<()> {
    dotenv::dotenv().ok();
    tracing_subscriber::fmt::init();

    let database_url = std::env::var("DATABASE_URL")
        .expect("DATABASE_URL must be set");
    let kafka_brokers = std::env::var("KAFKA_BROKERS")
        .unwrap_or_else(|_| "localhost:9092".to_string());

    // DB接続プール作成
    let pool = create_pool(&database_url)
        .await
        .expect("Failed to create pool");

    // 依存関係の組み立て
    let repository = Arc::new(InventoryRepositoryDb::new(pool));
    let service = Arc::new(InventoryService::new(repository));
    let publisher = Arc::new(KafkaEventPublisher::new(&kafka_brokers, "inventory-events"));

    // Kafkaコンシューマを開始
    let consumer = KafkaEventConsumer::new(
        &kafka_brokers,
        "inventory-service",
        &["order-events", "payment-events"],
    );

    tracing::info!("Starting Inventory Service - Kafka Consumer");

    // イベントループを開始（ブロッキング）
    consumer.start(service, publisher).await;

    Ok(())
}
```

---

# Module 8: 決済サービスの実装

決済サービスは外部の決済APIと連携し、注文の支払いを処理します。

## 8.1 ドメイン層の設計（インターフェース）

### Task: 決済エンティティの設計

`payment/src/domain/payment.rs`:

```rust
use serde::{Deserialize, Serialize};
use chrono::{DateTime, Utc};

/// 決済の状態
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum PaymentStatus {
    /// 処理中
    Pending,
    /// 完了
    Completed,
    /// 失敗（理由を含む）
    Failed(String),
    /// 返金済み
    Refunded,
}

/// 決済エンティティ
/// 
/// 【ヒント】
/// - order_id との1対1関係（1注文1決済）
/// - 外部決済API（Stripe, PayPay等）との連携を抽象化
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Payment {
    pub id: PaymentId,
    pub order_id: String,
    pub amount: u64,
    pub status: PaymentStatus,
    pub external_transaction_id: Option<String>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

impl Payment {
    /// 新しい決済を作成
    pub fn new(order_id: String, amount: u64) -> Self {
        let now = Utc::now();
        Self {
            id: PaymentId::generate(),
            order_id,
            amount,
            status: PaymentStatus::Pending,
            external_transaction_id: None,
            created_at: now,
            updated_at: now,
        }
    }

    /// 決済成功としてマーク
    /// 
    /// 【課題】以下の仕様を実装してください：
    /// - Pending 状態からのみ Completed に遷移可能
    /// - external_transaction_id を設定
    pub fn mark_as_completed(
        &mut self,
        transaction_id: String,
    ) -> Result<(), PaymentError> {
        todo!("決済完了ロジックを実装してください")
    }

    /// 決済失敗としてマーク
    pub fn mark_as_failed(
        &mut self,
        reason: String,
    ) -> Result<(), PaymentError> {
        todo!("決済失敗ロジックを実装してください")
    }
}
```

### Task: 外部決済APIのトレイト定義

```rust
use async_trait::async_trait;

/// 外部決済サービスとの連携を抽象化
/// 
/// 【ヒント】
/// 本番環境では Stripe, PayPay, GMO などの実装を注入
/// テスト時にはモック実装を注入
#[async_trait]
pub trait PaymentGateway: Send + Sync {
    /// 決済を処理
    async fn process_payment(
        &self,
        amount: u64,
        currency: &str,
        metadata: PaymentMetadata,
    ) -> Result<PaymentGatewayResponse, PaymentGatewayError>;

    /// 返金を処理
    async fn refund(
        &self,
        transaction_id: &str,
        amount: u64,
    ) -> Result<RefundResponse, PaymentGatewayError>;
}

#[derive(Debug)]
pub struct PaymentMetadata {
    pub order_id: String,
    pub customer_id: String,
}

#[derive(Debug)]
pub struct PaymentGatewayResponse {
    pub transaction_id: String,
    pub status: String,
}

#[derive(Debug)]
pub struct RefundResponse {
    pub refund_id: String,
    pub status: String,
}

#[derive(Debug, thiserror::Error)]
pub enum PaymentGatewayError {
    #[error("Payment declined: {0}")]
    Declined(String),
    
    #[error("Network error: {0}")]
    NetworkError(String),
    
    #[error("Invalid request: {0}")]
    InvalidRequest(String),
}
```

## 8.2 Kafkaイベントの処理（詳細実装）

### Task: 決済イベント定義

`payment/src/domain/payment_event.rs`:

```rust
use serde::{Deserialize, Serialize};
use chrono::{DateTime, Utc};

/// 決済サービスが発行するイベント
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum PaymentEvent {
    PaymentCompleted {
        order_id: String,
        payment_id: String,
        amount: u64,
        transaction_id: String,
        completed_at: DateTime<Utc>,
    },
    PaymentFailed {
        order_id: String,
        payment_id: String,
        reason: String,
        failed_at: DateTime<Utc>,
    },
    PaymentRefunded {
        order_id: String,
        payment_id: String,
        amount: u64,
        refunded_at: DateTime<Utc>,
    },
}
```

### Task: 決済リクエストハンドラ（REST API）

`payment/src/controller/payment_controller.rs`:

```rust
use actix_web::{web, HttpResponse, Result};
use std::sync::Arc;
use crate::service::PaymentService;
use serde::Deserialize;

#[derive(Debug, Deserialize)]
pub struct ProcessPaymentRequest {
    pub order_id: String,
    pub amount: u64,
    pub customer_id: String,
}

/// 決済を処理
/// 
/// POST /api/v1/payments
pub async fn process_payment<R, G>(
    service: web::Data<Arc<PaymentService<R, G>>>,
    body: web::Json<ProcessPaymentRequest>,
) -> Result<HttpResponse>
where
    R: crate::domain::PaymentRepository + 'static,
    G: crate::domain::PaymentGateway + 'static,
{
    match service.process_payment(
        body.order_id.clone(),
        body.amount,
        body.customer_id.clone(),
    ).await {
        Ok(payment) => {
            Ok(HttpResponse::Ok().json(serde_json::json!({
                "payment_id": payment.id.to_string(),
                "status": format!("{:?}", payment.status),
            })))
        }
        Err(e) => {
            Ok(HttpResponse::BadRequest().json(serde_json::json!({
                "error": e.to_string(),
            })))
        }
    }
}
```

### Task: 決済サービス層

```rust
use std::sync::Arc;
use crate::domain::{Payment, PaymentRepository, PaymentGateway, PaymentMetadata, PaymentEvent};
use crate::datasource::KafkaEventPublisher;

pub struct PaymentService<R: PaymentRepository, G: PaymentGateway> {
    repository: Arc<R>,
    gateway: Arc<G>,
    event_publisher: Arc<KafkaEventPublisher>,
}

impl<R: PaymentRepository, G: PaymentGateway> PaymentService<R, G> {
    pub fn new(
        repository: Arc<R>,
        gateway: Arc<G>,
        event_publisher: Arc<KafkaEventPublisher>,
    ) -> Self {
        Self { repository, gateway, event_publisher }
    }

    /// 決済を処理し、結果に応じてイベントを発行
    pub async fn process_payment(
        &self,
        order_id: String,
        amount: u64,
        customer_id: String,
    ) -> Result<Payment, PaymentServiceError> {
        // 1. 決済エンティティを作成
        let mut payment = Payment::new(order_id.clone(), amount);
        self.repository.save(&payment).await?;

        // 2. 外部決済APIを呼び出し
        let metadata = PaymentMetadata { order_id: order_id.clone(), customer_id };
        
        match self.gateway.process_payment(amount, "JPY", metadata).await {
            Ok(response) => {
                // 3a. 決済成功
                payment.mark_as_completed(response.transaction_id.clone())?;
                self.repository.save(&payment).await?;

                // 4a. 成功イベントを発行
                let event = PaymentEvent::PaymentCompleted {
                    order_id,
                    payment_id: payment.id.to_string(),
                    amount,
                    transaction_id: response.transaction_id,
                    completed_at: chrono::Utc::now(),
                };
                self.event_publisher.publish(&event).await
                    .map_err(|e| PaymentServiceError::EventPublish(e))?;

                Ok(payment)
            }
            Err(e) => {
                // 3b. 決済失敗
                payment.mark_as_failed(e.to_string())?;
                self.repository.save(&payment).await?;

                // 4b. 失敗イベントを発行
                let event = PaymentEvent::PaymentFailed {
                    order_id,
                    payment_id: payment.id.to_string(),
                    reason: e.to_string(),
                    failed_at: chrono::Utc::now(),
                };
                self.event_publisher.publish(&event).await
                    .map_err(|e| PaymentServiceError::EventPublish(e))?;

                Err(PaymentServiceError::Gateway(e))
            }
        }
    }
}
```

---

# Module 9: Sagaパターンによるサービス間連携

このモジュールでは、注文→在庫→決済の一連のフローをSagaパターンで実装します。

## 9.1 Sagaパターンとは

分散トランザクションを管理するパターンの一つで、各サービスがローカルトランザクションを実行し、失敗時には補償トランザクション（Rollback相当）を実行します。

```
┌─────────────────────────────────────────────────────────────────────┐
│                         Saga: 注文処理                               │
├─────────────────────────────────────────────────────────────────────┤
│                                                                      │
│   [1] 注文作成          [2] 在庫引当          [3] 決済処理           │
│   OrderService    →    InventoryService  →   PaymentService         │
│        ↓                      ↓                     ↓                │
│   OrderCreated         InventoryReserved     PaymentCompleted       │
│                                                     ↓                │
│                                                注文確定 ✓            │
│                                                                      │
│   ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ 失敗時の補償 ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─           │
│                                                                      │
│   [C1] 注文キャンセル  [C2] 在庫解放                                  │
│   OrderCancelled  ←   InventoryReleased                             │
│                                                                      │
└─────────────────────────────────────────────────────────────────────┘
```

## 9.2 注文サービスのイベント発行（強化版）

注文作成時と状態遷移時にイベントを発行します。

`order/src/service/order_service.rs` (追加):

```rust
use crate::datasource::KafkaEventPublisher;
use crate::domain::OrderEvent;

pub struct OrderService<R: OrderRepository> {
    repository: Arc<R>,
    event_publisher: Arc<KafkaEventPublisher>,
}

impl<R: OrderRepository> OrderService<R> {
    pub fn new(repository: Arc<R>, event_publisher: Arc<KafkaEventPublisher>) -> Self {
        Self { repository, event_publisher }
    }

    /// 商品付きで注文を作成（イベント発行付き）
    pub async fn create_order_with_product(
        &self,
        customer_id: CustomerId,
        product_id: ProductId,
        quantity: u32,
        unit_price: u64,
    ) -> Result<Order, OrderServiceError> {
        // 1. 注文を作成
        let mut order = Order::new(customer_id.clone());
        let product = Product::new_with_id(product_id.clone(), "Product", unit_price, quantity);
        order.add_product(product)?;
        
        // 2. ステータスを「在庫確認中」に設定
        order.set_status(OrderStatus::AwaitingInventory);
        self.repository.save(&order).await?;

        // 3. OrderCreatedイベントを発行
        let event = OrderEvent::OrderCreated {
            order_id: order.id().to_string(),
            customer_id: customer_id.to_string(),
            product_id: product_id.to_string(),
            quantity,
            created_at: chrono::Utc::now(),
        };
        
        self.event_publisher.publish(&event).await
            .map_err(|e| OrderServiceError::EventPublish(e))?;

        tracing::info!("Order created and event published: {}", order.id());
        Ok(order)
    }
}
```

## 9.3 注文サービスのイベント受信

在庫・決済サービスからのイベントを受信し、注文ステータスを更新します。

`order/src/datasource/order_event_consumer.rs`:

```rust
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{Consumer, StreamConsumer};
use rdkafka::message::Message;
use futures::StreamExt;
use std::sync::Arc;
use crate::service::OrderService;
use serde::Deserialize;

#[derive(Debug, Deserialize)]
#[serde(tag = "type")]
pub enum IncomingEvent {
    InventoryReserved { order_id: String, product_id: String },
    InventoryFailed { order_id: String, reason: String },
    PaymentCompleted { order_id: String, payment_id: String },
    PaymentFailed { order_id: String, reason: String },
}

pub struct OrderEventConsumer {
    consumer: StreamConsumer,
}

impl OrderEventConsumer {
    pub fn new(brokers: &str, group_id: &str) -> Self {
        let consumer: StreamConsumer = ClientConfig::new()
            .set("group.id", group_id)
            .set("bootstrap.servers", brokers)
            .set("enable.auto.commit", "true")
            .set("auto.offset.reset", "earliest")
            .create()
            .expect("Consumer creation failed");

        consumer
            .subscribe(&["inventory-events", "payment-events"])
            .expect("Failed to subscribe");

        Self { consumer }
    }

    pub async fn start<R: crate::service::OrderRepository>(
        &self,
        service: Arc<OrderService<R>>,
    ) {
        let mut stream = self.consumer.stream();

        while let Some(result) = stream.next().await {
            match result {
                Ok(message) => {
                    if let Some(payload) = message.payload() {
                        let payload_str = String::from_utf8_lossy(payload);
                        self.handle_event(&payload_str, &service).await;
                    }
                }
                Err(e) => tracing::error!("Kafka error: {}", e),
            }
        }
    }

    async fn handle_event<R: crate::service::OrderRepository>(
        &self,
        payload: &str,
        service: &Arc<OrderService<R>>,
    ) {
        // イベントタイプをパース（簡易版）
        if payload.contains("InventoryReserved") {
            #[derive(Deserialize)]
            struct Event { order_id: String }
            if let Ok(e) = serde_json::from_str::<Event>(payload) {
                tracing::info!("Inventory reserved for order: {}", e.order_id);
                // 注文ステータスを更新: AwaitingInventory → InventoryReserved
                if let Err(err) = service.update_status(
                    &e.order_id,
                    crate::domain::OrderStatus::InventoryReserved,
                ).await {
                    tracing::error!("Failed to update order status: {}", err);
                }
            }
        } else if payload.contains("InventoryFailed") {
            #[derive(Deserialize)]
            struct Event { order_id: String, reason: String }
            if let Ok(e) = serde_json::from_str::<Event>(payload) {
                tracing::warn!("Inventory failed for order: {} - {}", e.order_id, e.reason);
                // 注文ステータスを更新: → InventoryFailed
                if let Err(err) = service.update_status(
                    &e.order_id,
                    crate::domain::OrderStatus::InventoryFailed(e.reason),
                ).await {
                    tracing::error!("Failed to update order status: {}", err);
                }
            }
        } else if payload.contains("PaymentCompleted") {
            #[derive(Deserialize)]
            struct Event { order_id: String }
            if let Ok(e) = serde_json::from_str::<Event>(payload) {
                tracing::info!("Payment completed for order: {}", e.order_id);
                // 注文ステータスを更新: → Paid
                if let Err(err) = service.update_status(
                    &e.order_id,
                    crate::domain::OrderStatus::Paid,
                ).await {
                    tracing::error!("Failed to update order status: {}", err);
                }
            }
        } else if payload.contains("PaymentFailed") {
            #[derive(Deserialize)]
            struct Event { order_id: String, reason: String }
            if let Ok(e) = serde_json::from_str::<Event>(payload) {
                tracing::warn!("Payment failed for order: {} - {}", e.order_id, e.reason);
                // 注文ステータスを更新: → PaymentFailed
                // ※ 在庫サービスも PaymentFailed を受信して補償トランザクション実行
                if let Err(err) = service.update_status(
                    &e.order_id,
                    crate::domain::OrderStatus::PaymentFailed(e.reason),
                ).await {
                    tracing::error!("Failed to update order status: {}", err);
                }
            }
        }
    }
}
```

## 9.4 注文ステータスの拡張

Sagaパターンをサポートするため、OrderStatusを拡張します。

`order/src/domain/order_status.rs` (拡張):

```rust
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum OrderStatus {
    /// 注文作成直後、在庫確認待ち
    AwaitingInventory,
    /// 在庫引当済み、決済待ち
    InventoryReserved,
    /// 在庫不足で失敗
    InventoryFailed(String),
    /// 決済待ち（互換性のため残す）
    PendingPayment,
    /// 決済失敗
    PaymentFailed(String),
    /// 決済完了
    Paid,
    /// 発送済み
    Shipped { tracking_id: String },
    /// 配達完了
    Delivered,
    /// キャンセル済み
    Cancelled,
}
```

## 9.5 全体フロー図

```
┌──────────┐       ┌─────────────┐       ┌───────────────┐       ┌────────────┐
│  Client  │       │   Order     │       │   Inventory   │       │  Payment   │
│          │       │   Service   │       │   Service     │       │  Service   │
└────┬─────┘       └──────┬──────┘       └───────┬───────┘       └─────┬──────┘
     │                    │                      │                     │
     │ POST /orders       │                      │                     │
     │ {product_id,qty}   │                      │                     │
     │───────────────────>│                      │                     │
     │                    │                      │                     │
     │                    │ save(AwaitingInv)    │                     │
     │                    │──────────────────>   │                     │
     │                    │                      │                     │
     │                    │ [Kafka] OrderCreated │                     │
     │                    │──────────────────────>                     │
     │                    │                      │                     │
     │ 202 Accepted       │                      │                     │
     │<───────────────────│                      │                     │
     │                    │                      │                     │
     │                    │                      │ reserve()           │
     │                    │                      │─────────────>       │
     │                    │                      │                     │
     │                    │ [Kafka] InventoryReserved                  │
     │                    │<──────────────────────                     │
     │                    │                      │                     │
     │                    │ update(InvReserved)  │                     │
     │                    │                      │                     │
     │                    │                      │                     │
     │ POST /payments     │                      │                     │
     │ {order_id, amount} │                      │                     │
     │─────────────────────────────────────────────────────────────────>
     │                    │                      │                     │
     │                    │                      │                     │ process()
     │                    │                      │                     │──────────>
     │                    │                      │                     │
     │                    │ [Kafka] PaymentCompleted                   │
     │                    │<───────────────────────────────────────────│
     │                    │                      │                     │
     │                    │                      │ [Kafka] PaymentCompleted
     │                    │                      │<────────────────────│
     │                    │                      │                     │
     │                    │ update(Paid)         │ confirm()           │
     │                    │                      │                     │
     │ 200 OK             │                      │                     │
     │<─────────────────────────────────────────────────────────────────
     │                    │                      │                     │
```

## 9.6 テスト戦略

### ユニットテスト（モック使用）

```rust
#[cfg(test)]
mod tests {
    use super::*;
    use mockall::predicate::*;

    #[tokio::test]
    async fn test_order_creation_publishes_event() {
        // Arrange
        let mut mock_repo = MockOrderRepository::new();
        mock_repo.expect_save().returning(|_| Ok(()));

        let mut mock_publisher = MockEventPublisher::new();
        mock_publisher
            .expect_publish()
            .times(1)
            .returning(|_| Ok(()));

        let service = OrderService::new(
            Arc::new(mock_repo),
            Arc::new(mock_publisher),
        );

        // Act
        let result = service.create_order_with_product(
            CustomerId::new("c1"),
            ProductId::new("p1"),
            2,
            1000,
        ).await;

        // Assert
        assert!(result.is_ok());
    }
}
```

### 統合テスト（Docker Compose使用）

```bash
# 全サービスを起動
docker compose up -d

# 注文を作成
curl -X POST http://localhost:8080/api/v1/orders \
  -H "Content-Type: application/json" \
  -d '{"customer_id": "c1", "product_id": "p1", "quantity": 2}'

# 注文ステータスを確認（AwaitingInventory → InventoryReserved）
curl http://localhost:8080/api/v1/orders/{order_id}

# 決済を実行
curl -X POST http://localhost:8081/api/v1/payments \
  -H "Content-Type: application/json" \
  -d '{"order_id": "{order_id}", "amount": 2000, "customer_id": "c1"}'

# 最終ステータスを確認（Paid）
curl http://localhost:8080/api/v1/orders/{order_id}
```

---

# おわりに

このチュートリアルを通して、クリーンアーキテクチャに基づいたRust ECバックエンドのプロトタイプを構築しました。

## サマリー

| 層 | 責務 | テスト方法 |
|---|---|---|
| **Domain** | エンティティ、ビジネスルール | 純粋なユニットテスト |
| **Service** | ユースケース | モックを使ったユニットテスト |
| **Datasource** | DB操作、外部API | 統合テスト |
| **Controller** | HTTP変換 | Actix-webのテストユーティリティ |

## Module別まとめ

| Module | 内容 | ポイント |
|--------|------|---------|
| 1-5 | 注文サービス基盤 | クリーンアーキテクチャ、DI |
| 6 | Kafka基礎 | Producer実装 |
| 7 | 在庫サービス | Consumer、在庫引当ロジック |
| 8 | 決済サービス | 外部API連携、Gateway抽象化 |
| 9 | Sagaパターン | 分散トランザクション、補償 |

## 次のステップ

1. **分散トレーシング**: `tracing`, `opentelemetry` を導入
2. **べき等性**: イベント再処理に対応した設計
3. **デッドレターキュー**: 処理失敗イベントの管理
4. **サーキットブレーカー**: 外部API障害への耐性
5. **デプロイ**: `cargo build --release` で最適化されたバイナリを作成

Rustでの開発はコンパイラとの対話です。エラーメッセージは厳格ですが、それを乗り越えた先には堅牢で高速なシステムが待っています。

Happy Coding! 🦀
