[AU_Housing_DE_v3_README(1).md](https://github.com/user-attachments/files/27010958/AU_Housing_DE_v3_README.1.md)
# 🏠 AU Housing Data Engineering Platform v3.0

> **End-to-end lakehouse platform cho dữ liệu bất động sản Úc.**  
> Senior · Production-Grade · 16 Weeks · 2025

---

## Table of Contents

1. [Project Overview](#1-project-overview)
2. [What's New in v3.0](#2-whats-new-in-v30)
3. [System Architecture](#3-system-architecture)
4. [Data Flow](#4-data-flow)
5. [Full Tech Stack](#5-full-tech-stack)
6. [Partitioning Strategy & Storage](#6-partitioning-strategy--storage)
7. [Debezium CDC](#7-debezium-cdc)
8. [Kafka KRaft](#8-kafka-kraft)
9. [Schema Registry](#9-schema-registry)
10. [Redis — Cache & Pub/Sub & Invalidation](#10-redis--cache--pubsub--invalidation)
11. [OpenLineage + Marquez](#11-openlineage--marquez)
12. [Security & PII](#12-security--pii)
13. [Data Quality — Write-Audit-Publish](#13-data-quality--write-audit-publish)
14. [FinOps — Cloud Cost Optimization](#14-finops--cloud-cost-optimization)
15. [Terraform IaC](#15-terraform-iac)
16. [Monitoring & Alerting](#16-monitoring--alerting)
17. [Testing Strategy](#17-testing-strategy)
18. [Project Structure](#18-project-structure)
19. [dbt Models](#19-dbt-models)
20. [Roadmap — 16 Weeks](#20-roadmap--16-weeks)
21. [KPIs & Success Metrics](#21-kpis--success-metrics)
22. [Risk & Mitigation](#22-risk--mitigation)

---

## 1. Project Overview

AU Housing DE Platform thu thập và xử lý dữ liệu bất động sản toàn quốc Úc từ nhiều nguồn: Domain.com.au, ABS, RBA, OpenStreetMap, data.gov.au và Bureau of Meteorology.

v3.0 là **final stack** với đầy đủ observability (logs + metrics + lineage), schema governance, real-time CDC, caching layer, IaC — và bổ sung **Iceberg Partitioning**, **WAP Data Quality**, **PII Masking**, **FinOps** để đạt chuẩn Senior Production-Grade.

### Data Sources

| Source | Nội dung | Method | Tần suất |
|--------|----------|--------|----------|
| Domain.com.au API | Listings, sold prices, auction results | REST API → PostgreSQL → Debezium CDC | Real-time |
| ABS Data API | Property Price Index, CPI, population | REST API batch | Monthly |
| RBA | Cash rate, mortgage rates history | CSV download | Monthly |
| OpenStreetMap | Suburb boundaries, school zones, POIs | GeoJSON bulk download | Weekly |
| data.gov.au | Postcode mapping, LGA boundaries | CSV download | Quarterly |
| Bureau of Meteorology | Weather data — seasonal demand signals | BOM API / CSV | Daily |

---

## 2. What's New in v3.0

| Feature | Mô tả |
|---------|-------|
| 🔗 **OpenLineage + Marquez** | Auto data lineage từ Airflow, Spark, dbt. Visual lineage graph toàn pipeline. |
| 📋 **Schema Registry** | Confluent Schema Registry (free). Avro schema validation, backward-compatible evolution. |
| ⚡ **Kafka KRaft** | ZooKeeper removed. Kafka 3.7+ tự quản lý metadata. Nhẹ hơn 512MB RAM. |
| 🔴 **Redis + Debezium** | CDC real-time, Redis cache/Pub/Sub alerts + cache invalidation via Streaming. |
| 🏗️ **Terraform IaC** | AWS ap-southeast-2: S3, RDS WAL-enabled, IAM, Secrets Manager. |
| 🗂️ **Iceberg Partitioning** | Hidden partitioning theo `state + months()`. Nightly compaction job chống Small Files. |
| 🔒 **PII Masking** | dbt tags PII columns + Doris Masking Policy. Role-based access control. |
| ✅ **Write-Audit-Publish** | WAP pattern với Iceberg branching — chặn data xấu trước khi vào Silver. |
| 💰 **FinOps** | S3 Lifecycle → Glacier, Spot Instances cho Spark Batch (tiết kiệm ~70%). |

---

## 3. System Architecture

```
① Sources          ② Ingest                    ③ Store
─────────────────  ──────────────────────────   ──────────────────────────
Domain API         Debezium CDC                 🥉 Bronze Iceberg
ABS / RBA    ───►  Kafka KRaft          ───►    🥈 Silver Iceberg
OpenStreetMap      Schema Registry              🥇 Gold Iceberg
data.gov.au        Spark Streaming              Redis Cache
BOM Weather        Airflow DAGs                 MinIO (S3)
PostgreSQL OpsDB   Python clients

④ Process & Observe                ⑤ Serve & IaC
───────────────────────────────    ─────────────────────────
PySpark ETL                        Apache Doris
dbt (dbt-spark)                    FastAPI REST
Great Expectations (WAP)           Redis Pub/Sub
OpenLineage + Marquez              Metabase BI
Prometheus + Grafana               Terraform → AWS Sydney
```

---

## 4. Data Flow

```
── REAL-TIME (CDC) ──────────────────────────────────────────────────────
Domain API ──► Python ──► PostgreSQL ──► Debezium ──► Schema Registry
                                                              │
                                                     Kafka KRaft Topics
                                              housing.public.listings
                                              housing.public.sales
                                                              │
                                                    Spark Streaming ──► OpenLineage
                                                              │
                                                   Bronze Iceberg (partitioned)
                                                              │
── BATCH (Daily 2AM AEST) ───────────────────────────────────┤
ABS / RBA / OSM / BOM ──► Airflow DAG ──► PySpark ──► OpenLineage
                                                    ──► WAP Check (GE)
                                                              │ PASS
                                                     Silver Iceberg (MERGE INTO)
                                                              │
                                                         dbt build ──► OpenLineage
                                                              │
                                                     Gold Iceberg ──► Apache Doris

── SERVING ──────────────────────────────────────────────────────────────
FastAPI ──► Redis Cache ──► Response (3ms)
        ──► Doris query ──► Redis ──► Response (first: 800ms)
Debezium price drop ──► Redis Pub/Sub ──► WebSocket alert
Spark Streaming CDC update ──► Redis Invalidate key

── LINEAGE (Auto-captured) ──────────────────────────────────────────────
OpenLineage captures từ: Airflow tasks + Spark jobs + dbt runs
Marquez UI: visual graph toàn bộ pipeline end-to-end
```

---

## 5. Full Tech Stack

| Category | Technology | Vai trò | Status |
|----------|-----------|---------|--------|
| Data Lineage | OpenLineage + Marquez | Auto-capture lineage từ Airflow, Spark, dbt | ★ NEW |
| Schema Governance | Confluent Schema Registry | Avro validation, evolution, backward-compat | ★ NEW |
| Message Broker | Kafka KRaft 3.7+ | Event streaming không cần ZooKeeper | ★ Updated |
| CDC | Debezium 2.5+ | Capture DB changes từ PostgreSQL WAL real-time | ★ NEW |
| Cache & Messaging | Redis 7 | API cache, Pub/Sub alerts, rate limiting, invalidation | ★ NEW |
| IaC | Terraform (Level 1) | AWS ap-southeast-2: S3, RDS, IAM, Secrets Manager | ★ NEW |
| Stream Processing | Spark Structured Streaming | Consume Kafka CDC topics, write Bronze Iceberg | Existing |
| Orchestration | Apache Airflow 2.x | DAG scheduling, SLA, retry, OpenLineage integration | Existing |
| CI/CD | Jenkins | Test → dbt compile → Docker build → Deploy DAGs | Existing |
| Storage Format | Apache Iceberg | ACID, time travel, schema evolution, partitioning | Existing |
| Object Storage | MinIO (S3-compatible) | Bronze / Silver / Gold zones | Existing |
| Batch Processing | PySpark | Bronze→Silver ETL, suburb enrichment, dedup | Existing |
| Transformation | dbt (dbt-spark) | SQL Gold models, tests, docs, OpenLineage emit | Existing |
| OLAP Serving | Apache Doris | Sub-second dashboard queries, MPP columnar + masking | Existing |
| Operational DB | PostgreSQL 15 | Landing zone + CDC source (WAL enabled) | Existing |
| Data Quality | Great Expectations | WAP pattern: Write-Audit-Publish trước Silver | Existing |
| Monitoring | Prometheus + Grafana | Pipeline health, CDC lag, Redis hit rate | Existing |
| API | FastAPI + Swagger | REST endpoints, auto OpenAPI docs, WebSocket alerts | Existing |

---

## 6. Partitioning Strategy & Storage

> **"Cách bạn lưu dữ liệu quan trọng bằng cái bạn lưu."**

### Hidden Partitioning với Apache Iceberg

Với dữ liệu BĐS Úc, chiến lược partition theo `state + months(listed_at)` là tối ưu:

- **`state`** — cardinality thấp (8 states: NSW, VIC, QLD...), giúp query theo bang cực nhanh
- **`months(listed_at)`** — Hidden Partition của Iceberg: tự động extract tháng từ timestamp, query không cần biết partition key

```sql
-- Iceberg DDL — Silver layer
CREATE TABLE silver.listings (
  listing_id    BIGINT,
  state         STRING,
  postcode      STRING,
  suburb        STRING,
  asking_price  DECIMAL(15,2),
  bedrooms      INT,
  property_type STRING,
  listed_at     TIMESTAMP,
  _is_deleted   BOOLEAN,
  _cdc_op       STRING
)
USING iceberg
PARTITIONED BY (
  state,
  months(listed_at)   -- Hidden Partition: tự động, query transparent
)
TBLPROPERTIES (
  'write.target-file-size-bytes' = '134217728',  -- 128MB target
  'write.distribution-mode'      = 'hash'
);
```

### Small Files Problem & Compaction

Spark Streaming ghi liên tục → hàng nghìn file nhỏ → query chậm, S3 API cost tăng.

**Giải pháp: Airflow DAG compaction chạy nightly**

```python
# dags/iceberg_compaction.py
@dag(schedule_interval="0 3 * * *")  # 3AM AEST mỗi ngày
def iceberg_nightly_compaction():

    @task
    def compact_silver_listings():
        spark.sql("""
            CALL catalog.system.rewrite_data_files(
                table   => 'silver.listings',
                options => map(
                    'target-file-size-bytes', '134217728',
                    'min-file-size-bytes',    '33554432'
                )
            )
        """)

    @task
    def expire_old_snapshots():
        spark.sql("""
            CALL catalog.system.expire_snapshots(
                table              => 'silver.listings',
                older_than         => TIMESTAMP '2025-01-01 00:00:00',
                retain_last        => 5
            )
        """)

    compact_silver_listings() >> expire_old_snapshots()
```

---

## 7. Debezium CDC

### Tại sao cần CDC cho Housing?

Domain API poll mỗi 15 phút có thể miss events — listing bị sold, giá giảm, listing withdrawn. Debezium đọc PostgreSQL WAL logs → capture **mọi thay đổi** ngay khi xảy ra, latency <500ms.

### Kafka Topics

```
# Debezium auto-creates: {server}.{schema}.{table}
housing.public.listings       # INSERT/UPDATE/DELETE trên listings
housing.public.sales          # sold transactions
housing.public.auctions       # auction results
housing.public.price_history  # price changes
```

### CDC Event — price drop

```json
{
  "op": "u",
  "before": { "asking_price": 950000, "status": "active" },
  "after":  { "asking_price": 899000, "status": "active" },
  "ts_ms":  1714012800000
}
// → Price dropped $51K → alert via Redis Pub/Sub
```

### Debezium Connector Config

```json
{
  "name": "housing-postgres-connector",
  "config": {
    "connector.class":      "io.debezium.connector.postgresql.PostgresConnector",
    "database.hostname":    "postgres-housing",
    "database.user":        "debezium_ro",
    "database.dbname":      "housing_ops",
    "database.server.name": "housing",
    "table.include.list":   "public.listings,public.sales,public.auctions",
    "plugin.name":          "pgoutput",
    "slot.name":            "housing_debezium_slot",
    "key.converter":   "io.confluent.kafka.serializers.KafkaAvroSerializer",
    "value.converter": "io.confluent.kafka.serializers.KafkaAvroSerializer",
    "key.converter.schema.registry.url":   "http://schema-registry:8081",
    "value.converter.schema.registry.url": "http://schema-registry:8081"
  }
}
```

---

## 8. Kafka KRaft

Kafka KRaft mode (Kafka 3.3+) — Kafka tự quản lý metadata bằng Raft consensus. **Không cần ZooKeeper.** Tiết kiệm ~512MB RAM, giảm 1 container, future-proof.

```yaml
# docker-compose.yml
kafka:
  image: apache/kafka:3.7.0
  environment:
    KAFKA_NODE_ID:            1
    KAFKA_PROCESS_ROLES:      broker,controller
    KAFKA_LISTENERS:          PLAINTEXT://0.0.0.0:9092,CONTROLLER://0.0.0.0:9093
    KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://kafka:9092
    KAFKA_CONTROLLER_QUORUM_VOTERS: 1@kafka:9093
    KAFKA_CONTROLLER_LISTENER_NAMES: CONTROLLER
    KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1
    CLUSTER_ID: "MkU3OEVBNTcwNTJENDM2Qk"
  ports: ["9092:9092"]
  # ZooKeeper: ← REMOVED hoàn toàn
```

---

## 9. Schema Registry

### Tại sao cần Schema Registry?

Không có Schema Registry: Domain đổi field `asking_price` thành `listingPrice` → Spark consumer crash ngay, pipeline down. Với Schema Registry: schema mới được validate, backward compatibility được enforce.

### Avro Schema

```json
{
  "type":      "record",
  "name":      "ListingEvent",
  "namespace": "au.housing.listings",
  "fields": [
    { "name": "listing_id",     "type": "string" },
    { "name": "suburb",         "type": "string" },
    { "name": "asking_price",   "type": "long"   },
    { "name": "bedrooms",       "type": "int"    },
    { "name": "property_type",  "type": "string" },
    { "name": "op",             "type": "string" },
    { "name": "ts_ms",          "type": "long"   }
  ]
}
```

### Compatibility Mode — Tại sao chọn `BACKWARD` thay vì `FULL`?

| Mode | Consumer đọc schema cũ? | Producer ghi schema cũ? | Phù hợp khi |
|------|------------------------|------------------------|-------------|
| `BACKWARD` | ✅ Consumer mới đọc được message cũ | ❌ Không bắt buộc | Consumer deploy trước producer |
| `FORWARD` | ❌ | ✅ Producer cũ ghi được, consumer mới đọc | Producer deploy trước consumer |
| `FULL` | ✅ | ✅ An toàn cả 2 chiều | Zero-risk, rolling deployment |

**Dự án này dùng `BACKWARD` vì:**

- Deployment pattern của pipeline là **consumer (Spark) deploy trước, producer (Debezium) deploy sau** — BACKWARD là đủ và ít restrictive hơn FULL.
- `FULL` an toàn hơn nhưng **khó maintain hơn**: mọi thay đổi schema đều phải backward **và** forward compatible đồng thời, tức là không được xoá field cũ ngay cả khi đã deprecated — với data BĐS thay đổi thường xuyên (Domain hay đổi API), điều này tạo ra schema bloat theo thời gian.
- **Khi nào nên đổi sang `FULL`:** Nếu có nhiều team độc lập vừa produce vừa consume cùng topic, không kiểm soát được thứ tự deploy → `FULL` là lựa chọn an toàn hơn.

```bash
# Set compatibility per-subject (không đổi global)
curl -X PUT http://schema-registry:8081/config/housing.public.listings-value \
  -H "Content-Type: application/json" \
  -d '{"compatibility": "BACKWARD"}'

# Test trước khi register schema mới
curl -X POST http://schema-registry:8081/compatibility/subjects/housing.public.listings-value/versions/latest \
  -d @new-schema.avsc
# → {"is_compatible": true}
```

---

## 10. Redis — Cache, Pub/Sub & Invalidation

| Use Case | Redis Structure | TTL | Benefit |
|----------|----------------|-----|---------|
| Suburb stats cache | String (JSON) | 30 phút | Doris 800ms → Redis 3ms |
| Price drop alerts | Pub/Sub | No TTL | Real-time WebSocket push |
| Domain API rate limit | Counter + EXPIRE | 1 phút | Không vượt 500 calls/day |
| Recent listings | Sorted Set | 1 giờ | Top 20 listings mới nhất |

```python
# redis_housing.py
import redis, json
r = redis.Redis(host="redis", port=6379, decode_responses=True)

# 1. Cache — 800ms → 3ms
def get_suburb_stats(suburb: str):
    key    = f"housing:suburb:{suburb}:stats"
    cached = r.get(key)
    if cached:
        return json.loads(cached)
    result = doris.query(f"SELECT * FROM mart_suburb_trends WHERE suburb='{suburb}'")
    r.setex(key, 1800, json.dumps(result))
    return result

# 2. Price drop Pub/Sub
def publish_price_drop(listing_id: str, old_price: int, new_price: int):
    r.publish("housing:price:drops", json.dumps({
        "listing_id": listing_id,
        "drop_pct":   round((old_price - new_price) / old_price * 100, 1),
        "new_price":  new_price
    }))
```

### Cache Invalidation via Spark Streaming

Khi CDC update Doris, Redis cache bị stale. Spark Streaming tự động invalidate:

```python
# spark_jobs/cache_invalidator.py
def invalidate_cache(batch_df, batch_id):
    updated = (
        batch_df
        .filter(col("op").isin(["u", "d"]))
        .select("listing_id", "state")
        .collect()
    )
    pipe = r.pipeline()
    for row in updated:
        pipe.delete(f"housing:listing:{row.listing_id}")
        pipe.delete(f"housing:suburb:{row.state}:stats")
    pipe.execute()

df.writeStream \
  .foreachBatch(invalidate_cache) \
  .option("checkpointLocation", CHECKPOINT_PATH) \
  .start()
```

---

## 11. OpenLineage + Marquez

Auto-capture lineage từ Airflow, Spark, dbt — không cần code thêm.

```
# airflow.cfg
[lineage]
backend              = openlineage.airflow.OpenLineageBackend
OPENLINEAGE_URL      = http://marquez:5000
OPENLINEAGE_NAMESPACE = au-housing-pipeline

# Spark listener
spark = SparkSession.builder \
    .config("spark.extraListeners", "io.openlineage.spark.agent.OpenLineageSparkListener") \
    .config("spark.openlineage.url", "http://marquez:5000") \
    .getOrCreate()
```

### Lineage Graph (Marquez UI)

```
Domain API (source)
  └──► listings_raw (PostgreSQL)
         └──► housing.public.listings (Kafka topic)
                └──► bronze.listings_cdc (Iceberg)
                       └──► silver.listings (Iceberg — WAP validated)
                              └──► stg_listings (dbt)
                                     └──► int_suburb_metrics (dbt)
                                            └──► mart_suburb_trends (dbt)
                                                   └──► suburb_trends (Doris)
                                                          └──► /suburb-stats (FastAPI)
```

---

## 12. Security & PII

Dữ liệu BĐS chứa thông tin nhạy cảm: tên chủ nhà, số điện thoại agent, địa chỉ chính xác.

### dbt — Đánh dấu PII columns

```yaml
# models/silver/schema.yml
models:
  - name: stg_listings
    columns:
      - name: agent_phone
        meta:
          pii: true
          masking_policy: phone_mask
        tags: ["pii", "sensitive"]

      - name: owner_name
        meta:
          pii: true
          masking_policy: name_mask
        tags: ["pii", "gdpr"]
```

### Apache Doris — Dynamic Column Masking

```sql
-- Tạo masking policy
CREATE MASKING POLICY phone_mask AS (val STRING) RETURNS STRING ->
  CASE
    WHEN CURRENT_ROLE() IN ('analyst')
    THEN CONCAT(LEFT(val, 4), '****', RIGHT(val, 2))
    ELSE val
  END;

-- Áp dụng vào column
ALTER TABLE silver.listings
  MODIFY COLUMN agent_phone
  WITH MASKING POLICY phone_mask;

-- Role-based: analyst thấy 0412**56, engineer thấy full
```

### Terraform — IAM Least Privilege

```hcl
# Chỉ cho phép đọc/ghi S3, không có quyền delete
resource "aws_iam_role" "pipeline" {
  inline_policy {
    policy = jsonencode({ Statement = [{
      Effect   = "Allow"
      Action   = ["s3:GetObject", "s3:PutObject", "s3:ListBucket"]
      Resource = ["${aws_s3_bucket.bronze.arn}/*", "${aws_s3_bucket.silver.arn}/*"]
    }]})
  }
}
```

---

## 13. Data Quality — Write-Audit-Publish

> **Vấn đề:** Nếu Great Expectations chạy sau khi đã ghi vào Silver, data xấu đã "nhiễm" vào production.

**Giải pháp: WAP pattern với Iceberg table branching.**

```
WRITE → audit_branch → AUDIT (Great Expectations) → PASS? → PUBLISH (fast_forward to main)
                                                   → FAIL? → DROP branch, raise alert
```

```python
# spark_jobs/wap_silver.py
def write_audit_publish(df, table):

    # 1. WRITE — ghi vào audit branch, không ảnh hưởng main
    spark.sql(f"ALTER TABLE {table} CREATE BRANCH audit_branch")
    df.writeTo(table).option("branch", "audit_branch").append()

    # 2. AUDIT — Great Expectations check trên audit branch
    context = ge.get_context()
    result  = context.run_checkpoint(
        checkpoint_name = "silver_listings_check",
        batch_request   = {
            "datasource_name":    "iceberg",
            "data_connector_name": "audit_branch"
        }
    )

    # 3. PUBLISH — chỉ merge nếu 100% pass
    if result["success"]:
        spark.sql(f"""
            CALL catalog.system.fast_forward('{table}', 'main', 'audit_branch')
        """)
        logger.info("WAP: Published to main ✓")
    else:
        spark.sql(f"ALTER TABLE {table} DROP BRANCH audit_branch")
        raise DataQualityException(f"GE checkpoint failed: {result}")
```

---

## 14. FinOps — Cloud Cost Optimization

> AWS Sydney (ap-southeast-2) là region đắt nhất APAC. Senior engineer phải biết tối ưu cost.

### S3 Lifecycle Rules

Tự động chuyển data cũ sang storage tier rẻ hơn:

```hcl
# terraform/s3_lifecycle.tf
resource "aws_s3_bucket_lifecycle_configuration" "housing" {
  rules = [
    {
      id     = "bronze-to-glacier"
      status = "Enabled"
      filter = { prefix = "bronze/" }
      transitions = [{ days = 90, storage_class = "GLACIER" }]
    },
    {
      id     = "silver-to-ia"
      filter = { prefix = "silver/" }
      transitions = [{ days = 30, storage_class = "STANDARD_IA" }]
    }
  ]
}
# Bronze: $0.023/GB → $0.004/GB (Glacier) — tiết kiệm 82%
```

### Spot Instances cho Spark Batch

```hcl
# EMR Cluster với Spot cho Core nodes
resource "aws_emr_cluster" "spark_batch" {
  master_instance_group {
    instance_type = "m5.xlarge"   # On-demand — tránh job bị kill
  }
  core_instance_group {
    instance_type  = "m5.2xlarge"
    instance_count = 4
    bid_price      = "0.15"       # Spot — tiết kiệm ~70%
  }
}
# Airflow schedule: 2AM–5AM AEST — thấp điểm, Spot interruption rate thấp nhất
```

### Cost Summary

| Component | Strategy | Tiết kiệm ước tính |
|-----------|----------|-------------------|
| Bronze S3 data (>90 ngày) | Glacier tier | ~82% storage cost |
| Silver S3 data (>30 ngày) | Standard-IA | ~45% storage cost |
| Spark Batch jobs | Spot Instances | ~70% compute cost |
| Kafka (dev/staging) | Stop cluster ngoài giờ | ~60% dev cost |

---

## 15. Terraform IaC

Level 1 — viết code, `terraform plan` để validate, không cần deploy thật cho portfolio.

```hcl
# terraform/modules/main.tf
provider "aws" { region = "ap-southeast-2" }

# S3 — Bronze / Silver / Gold
resource "aws_s3_bucket" "bronze" { bucket = "au-housing-bronze-${var.environment}" }
resource "aws_s3_bucket" "silver" { bucket = "au-housing-silver-${var.environment}" }
resource "aws_s3_bucket" "gold"   { bucket = "au-housing-gold-${var.environment}"   }

# RDS PostgreSQL — WAL enabled cho Debezium
resource "aws_db_instance" "operational" {
  engine               = "postgres"
  engine_version       = "15.4"
  instance_class       = "db.t3.micro"
  parameter_group_name = aws_db_parameter_group.cdc_enabled.name
  password             = data.aws_secretsmanager_secret_version.db_pass.secret_string
}

resource "aws_db_parameter_group" "cdc_enabled" {
  family = "postgres15"
  parameter { name = "rds.logical_replication" value = "1"       }
  parameter { name = "wal_level"               value = "logical" }
}

# Secrets Manager — không hardcode credentials
resource "aws_secretsmanager_secret" "db_password"    { name = "au-housing/postgres/password" }
resource "aws_secretsmanager_secret" "domain_api_key" { name = "au-housing/domain-api/key"    }
```

---

## 16. Monitoring & Alerting

Prometheus + Grafana là nền tảng — nhưng **chỉ nhìn dashboard không đủ cho production**. Alert phải tự bắn về Slack/Telegram khi có vấn đề.

### Prometheus Alert Rules

```yaml
# infra/monitoring/alert_rules.yml
groups:
  - name: au_housing_pipeline
    rules:

      # CDC lag > 5 phút → pipeline có thể bị treo
      - alert: CDCLagTooHigh
        expr: debezium_connector_lag_seconds > 300
        for: 2m
        labels:
          severity: critical
        annotations:
          summary: "CDC lag {{ $value }}s — Debezium có thể bị stuck"
          runbook: "https://wiki/runbooks/cdc-lag"

      # Redis memory > 80% → sắp bị evict keys
      - alert: RedisMemoryHigh
        expr: redis_memory_used_bytes / redis_memory_max_bytes > 0.8
        for: 5m
        labels:
          severity: warning
        annotations:
          summary: "Redis memory {{ $value | humanizePercentage }} — nguy cơ evict cache"

      # Kafka consumer lag > 10k messages
      - alert: KafkaConsumerLagHigh
        expr: kafka_consumer_lag_sum > 10000
        for: 3m
        labels:
          severity: warning
        annotations:
          summary: "Kafka lag {{ $value }} messages — Spark Streaming đang chậm"

      # WAP Data Quality fail
      - alert: DataQualityFailed
        expr: increase(ge_checkpoint_failures_total[10m]) > 0
        labels:
          severity: critical
        annotations:
          summary: "Great Expectations checkpoint FAIL — data xấu bị chặn tại WAP"

      # Airflow DAG fail
      - alert: AirflowDAGFailed
        expr: airflow_dag_run_failed > 0
        labels:
          severity: high
        annotations:
          summary: "DAG {{ $labels.dag_id }} thất bại"
```

### Alertmanager → Slack/Telegram

```yaml
# infra/monitoring/alertmanager.yml
global:
  slack_api_url: "${SLACK_WEBHOOK_URL}"

route:
  receiver: "slack-critical"
  group_by: ["alertname", "severity"]
  group_wait:      30s
  group_interval:  5m
  repeat_interval: 1h

  routes:
    - match:
        severity: critical
      receiver: "slack-critical"
    - match:
        severity: warning
      receiver: "telegram-warning"

receivers:
  - name: "slack-critical"
    slack_configs:
      - channel: "#au-housing-alerts"
        title: "🚨 {{ .GroupLabels.alertname }}"
        text: |
          *Severity:* {{ .CommonLabels.severity }}
          *Summary:* {{ .CommonAnnotations.summary }}
          *Runbook:* {{ .CommonAnnotations.runbook }}
        send_resolved: true

  - name: "telegram-warning"
    webhook_configs:
      - url: "http://telegram-bot:8080/alert"
        send_resolved: true
```

### Grafana Dashboards

| Dashboard | Panels chính |
|-----------|-------------|
| Pipeline Health | DAG success rate, task duration, SLA breach heatmap |
| CDC Monitoring | Debezium lag (giây), WAL slot size, events/sec per table |
| Kafka | Consumer lag per topic, throughput, partition distribution |
| Redis | Hit rate %, memory usage, evicted keys/sec, Pub/Sub msgs |
| Data Quality | WAP pass/fail rate, GE suite results, failed expectations |
| Cost | S3 storage per layer (Bronze/Silver/Gold), EMR Spot savings |

---

## 17. Testing Strategy

> Senior engineer không chỉ viết code — viết test để **đảm bảo code không vỡ khi thay đổi**.

### Unit Test PySpark với pytest-spark

Test các transformation logic phức tạp mà không cần cluster thật:

```python
# tests/unit/test_bronze_to_silver.py
import pytest
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, LongType
from transformation.bronze_to_silver.dedup import dedup_listings
from transformation.bronze_to_silver.cdc    import apply_cdc_op

@pytest.fixture(scope="session")
def spark():
    return (
        SparkSession.builder
        .master("local[2]")
        .appName("au-housing-unit-tests")
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        .getOrCreate()
    )

@pytest.fixture
def listing_schema():
    return StructType([
        StructField("listing_id",   StringType(), False),
        StructField("asking_price", LongType(),   True),
        StructField("op",           StringType(), True),
        StructField("ts_ms",        LongType(),   True),
    ])

class TestCDCOpHandling:
    def test_delete_op_sets_is_deleted_flag(self, spark, listing_schema):
        """CDC delete event phải set _is_deleted = True"""
        data = [("L001", 900000, "d", 1714012800000)]
        df   = spark.createDataFrame(data, listing_schema)

        result = apply_cdc_op(df)

        assert result.filter("listing_id = 'L001'").first()["_is_deleted"] == True

    def test_update_op_keeps_latest_price(self, spark, listing_schema):
        """Khi có 2 update cho cùng listing, giữ lại cái mới nhất"""
        data = [
            ("L001", 950000, "u", 1714012800000),
            ("L001", 899000, "u", 1714012900000),  # mới hơn
        ]
        df     = spark.createDataFrame(data, listing_schema)
        result = dedup_listings(df, partition_by="listing_id", order_by="ts_ms")

        assert result.count() == 1
        assert result.first()["asking_price"] == 899000

    def test_price_drop_detection(self, spark):
        """Price drop > 5% phải được flag"""
        from transformation.bronze_to_silver.price_drop import detect_price_drops
        data = [
            ("L001", 950000, 899000),  # drop 5.4% → flag
            ("L002", 800000, 785000),  # drop 1.9% → skip
        ]
        schema = StructType([
            StructField("listing_id", StringType(), False),
            StructField("old_price",  LongType(),   True),
            StructField("new_price",  LongType(),   True),
        ])
        df     = spark.createDataFrame(data, schema)
        result = detect_price_drops(df, threshold=0.05)

        flagged = [r["listing_id"] for r in result.collect()]
        assert "L001" in flagged
        assert "L002" not in flagged
```

### API Contract Testing với FastAPI TestClient

Đảm bảo API endpoints không vỡ contract khi refactor:

```python
# tests/contract/test_api_contracts.py
import pytest
from fastapi.testclient import TestClient
from unittest.mock       import patch, MagicMock
from serving.api.main    import app

client = TestClient(app)

class TestSuburbStatsContract:
    """Contract: /suburb-stats/{suburb} phải luôn trả đúng schema này"""

    EXPECTED_KEYS = {"suburb", "median_price", "listing_count",
                     "price_growth_pct", "clearance_rate", "last_updated"}

    def test_response_schema_stable(self):
        """Response schema không được thay đổi — breaking change cho consumers"""
        with patch("serving.api.routes.get_suburb_stats") as mock:
            mock.return_value = {
                "suburb":          "Surry Hills",
                "median_price":    1250000,
                "listing_count":   42,
                "price_growth_pct": 3.2,
                "clearance_rate":  0.78,
                "last_updated":    "2025-04-01T00:00:00Z",
            }
            response = client.get("/suburb-stats/Surry Hills")

        assert response.status_code == 200
        assert self.EXPECTED_KEYS.issubset(response.json().keys()), \
            f"Missing keys: {self.EXPECTED_KEYS - response.json().keys()}"

    def test_cache_miss_still_returns_200(self):
        """Nếu Redis miss, vẫn phải trả 200 từ Doris — không được raise 500"""
        with patch("serving.api.redis.cache.get_suburb_stats", return_value=None), \
             patch("serving.api.doris.query_suburb_stats") as mock_doris:
            mock_doris.return_value = {"suburb": "Newtown", "median_price": 1100000,
                                       "listing_count": 30, "price_growth_pct": 1.5,
                                       "clearance_rate": 0.72, "last_updated": "2025-04-01T00:00:00Z"}
            response = client.get("/suburb-stats/Newtown")

        assert response.status_code == 200

    def test_invalid_suburb_returns_404(self):
        with patch("serving.api.routes.get_suburb_stats", return_value=None):
            response = client.get("/suburb-stats/FakeSuburb99")
        assert response.status_code == 404

class TestPriceAlertsWebSocket:
    def test_price_drop_event_format(self):
        """WebSocket message phải có đủ fields cho frontend"""
        REQUIRED_FIELDS = {"listing_id", "drop_pct", "new_price", "suburb"}
        with client.websocket_connect("/ws/price-alerts") as ws:
            # simulate a publish
            ws.send_json({"listing_id": "L001", "drop_pct": 5.4,
                          "new_price": 899000, "suburb": "Surry Hills"})
            data = ws.receive_json()
        assert REQUIRED_FIELDS.issubset(data.keys())
```

### Jenkins CI — Test Pipeline

```groovy
// Jenkinsfile
pipeline {
    stages {
        stage('Unit Tests — PySpark') {
            steps {
                sh 'pytest tests/unit/ -v --tb=short --junitxml=reports/unit.xml'
            }
        }
        stage('Contract Tests — FastAPI') {
            steps {
                sh 'pytest tests/contract/ -v --tb=short --junitxml=reports/contract.xml'
            }
        }
        stage('dbt compile + test') {
            steps {
                sh 'dbt compile && dbt test --store-failures'
            }
        }
        stage('Integration Tests') {
            when { branch 'main' }
            steps {
                sh 'pytest tests/integration/ -v --timeout=120'
            }
        }
    }
    post {
        always {
            junit 'reports/*.xml'
        }
    }
}
```

### Test Coverage Map

| Layer | Test type | Tool | Mục tiêu |
|-------|-----------|------|----------|
| PySpark transformations | Unit test | `pytest-spark` | CDC ops, dedup, price drop logic |
| FastAPI endpoints | Contract test | `TestClient` | Response schema, status codes |
| dbt models | Data test | `dbt test` | Not null, unique, referential integrity |
| Pipeline end-to-end | Integration | `pytest` + Docker | Kafka → Iceberg → Doris |
| Schema compatibility | CI check | Schema Registry API | Mỗi PR thay đổi Avro schema |

---

## 18. Project Structure

```
au-housing-platform/
├── ingestion/
│   ├── api_clients/          # Domain, ABS, RBA, OSM, BOM
│   ├── cdc/                  # ★ Debezium configs
│   │   ├── housing-connector.json
│   │   └── postgres-setup.sql    # WAL + publication setup
│   └── kafka_producers/
├── transformation/
│   ├── bronze_to_silver/     # PySpark + OpenLineage + WAP
│   │   ├── wap_silver.py     # ★ Write-Audit-Publish
│   │   └── cache_invalidator.py  # ★ Redis invalidation
│   └── silver_to_gold/
├── dbt/
│   ├── models/
│   │   ├── staging/
│   │   ├── intermediate/
│   │   └── marts/
│   ├── tests/
│   └── macros/
├── orchestration/
│   └── dags/
│       ├── dag_cdc_monitor.py     # Monitor CDC health + lag
│       ├── dag_batch_ingest.py
│       ├── dag_spark_etl.py
│       ├── dag_dbt_run.py
│       └── dag_iceberg_compaction.py  # ★ Nightly compaction
├── serving/
│   ├── api/                  # FastAPI + Swagger
│   ├── redis/                # ★ Cache + Pub/Sub + Invalidation
│   │   ├── cache.py
│   │   ├── pubsub.py
│   │   └── invalidator.py    # ★ NEW
│   └── doris/                # DDL, materialized views
├── lineage/                  # ★ OpenLineage + Marquez configs
│   ├── marquez-docker.yml
│   └── openlineage-config.yml
├── schema-registry/          # ★ Avro schemas per topic
│   ├── listings-event.avsc
│   └── sales-event.avsc
├── infra/
│   ├── docker/               # docker-compose.yml
│   ├── jenkins/              # Jenkinsfile
│   ├── terraform/            # ★ IaC Level 1 + FinOps
│   │   ├── main.tf
│   │   ├── variables.tf
│   │   ├── outputs.tf
│   │   ├── s3_lifecycle.tf   # ★ FinOps
│   │   └── modules/
│   │       ├── storage/
│   │       ├── database/
│   │       ├── networking/
│   │       ├── iam/
│   │       └── secrets/
│   └── monitoring/           # Prometheus + Grafana
├── tests/
│   ├── unit/                     # ★ pytest-spark unit tests
│   │   ├── test_cdc_ops.py       # CDC op (c/u/d) handling
│   │   ├── test_dedup.py         # Deduplication logic
│   │   └── test_price_drop.py    # Price drop detection
│   ├── contract/                 # ★ FastAPI contract tests
│   │   ├── test_api_contracts.py # Response schema stability
│   │   └── test_websocket.py     # WebSocket message format
│   ├── integration/              # End-to-end pipeline tests
│   └── conftest.py               # Shared SparkSession fixture
└── config/                   # YAML per environment
```

---

## 19. dbt Models

| Model | Layer | Grain | Mô tả |
|-------|-------|-------|-------|
| `stg_listings` | Staging | 1 listing/snapshot | Raw Domain listings — chuẩn hoá schema, cast types, **PII tags** |
| `stg_sales` | Staging | 1 transaction | Sold transactions, deduplicated |
| `stg_rba_rates` | Staging | Monthly | RBA cash rate history |
| `stg_bom_weather` | Staging | Daily/city | BOM weather per capital city |
| `int_suburb_metrics` | Intermediate | Suburb/week | Median price, count, avg DOM |
| `int_property_enriched` | Intermediate | Listing | Join với GeoJSON, school zones, transport |
| `int_price_drops` | Intermediate | Listing/event | ★ CDC before/after: listings giảm giá >5% |
| `dim_suburb` | Mart | Suburb (SCD2) | Suburb, postcode, state, lat/lng, LGA |
| `dim_property_type` | Mart | Type | House, unit, townhouse, land |
| `fact_listings` | Mart | Listing/day | Price, beds, baths, suburb FK |
| `fact_sales` | Mart | Transaction | Sold price, method, days on market |
| `mart_suburb_trends` | Mart | Suburb/week | Median price, growth %, clearance rate |
| `mart_price_drops` | Mart | Suburb/week | ★ Price drop events, drop %, suburb |

---

## 20. Roadmap — 16 Weeks

| Phase | Tuần | Mục tiêu | Tech |
|-------|------|----------|------|
| **P0** | Week 1 | Docker Compose — tất cả services up | Kafka KRaft, Schema Registry, Marquez, MinIO, Doris, Airflow |
| **P1a** | Week 2 | API Ingest → PostgreSQL + WAL | Python clients, PostgreSQL WAL, Avro Schemas |
| **P1b** | Week 3 | Debezium CDC Setup + DLQ | Debezium, Kafka topics, Schema validation |
| **P1c** | Week 4 | Spark Streaming CDC Consumer → Bronze | Spark Streaming, Iceberg Bronze partitioned, OpenLineage |
| **P2** | Wk 5–6 | Bronze → Silver với **WAP** | PySpark, Great Expectations WAP, Iceberg MERGE, Redis invalidation |
| **P3** | Wk 7–9 | dbt Gold + Apache Doris + **PII masking** | dbt, Doris masking policy, Metabase, OpenLineage |
| **P4a** | Wk 10–11 | FastAPI + Redis Cache + Pub/Sub | Redis cache, Pub/Sub, WebSocket, cache invalidator |
| **P4b** | Week 12 | Terraform + **FinOps** + Monitoring | Terraform S3 Lifecycle, Spot Instances, Prometheus, Grafana |
| **P5** | Wk 13–14 | DQ + **Nightly Compaction** + Lineage review | GE suites, Iceberg compaction DAG, Marquez verify, Jenkins CI |
| **P6** | Wk 15–16 | Hardening + Portfolio | Secrets Manager, load testing, README, demo video, GitHub |

---

## 21. KPIs & Success Metrics

| Metric | Target |
|--------|--------|
| CDC Event Latency | < 500ms |
| Schema Registry Compatibility | 100% |
| Redis Cache Hit Rate | > 80% |
| Pipeline Success Rate | > 99% |
| API Response P95 (cached) | < 10ms |
| Doris Query P95 | < 2 giây |
| Data Freshness | < 30 phút |
| DQ Pass Rate (WAP) | > 99.5% |
| Lineage Coverage | 100% tables |
| Terraform Plan Errors | 0 |
| Iceberg Avg File Size | > 64MB (sau compaction) |
| PII Columns Tagged | 100% |
| PySpark Unit Test Coverage | > 80% transformation logic |
| API Contract Test Pass Rate | 100% trước mỗi merge |

---

## 22. Risk & Mitigation

| Risk | Severity | Mitigation |
|------|----------|-----------|
| Debezium replication slot bloat | HIGH | Monitor WAL slot lag, auto-drop inactive slots, disk alert >5GB |
| Schema Registry backward compat break | HIGH | Enforce BACKWARD mode, test schema changes trong CI |
| Redis memory đầy | MEDIUM | `maxmemory-policy allkeys-lru`, monitor >80%, alert |
| Marquez lineage missing events | MEDIUM | OpenLineage transport retry, verify lineage coverage mỗi tuần |
| Domain API rate limit | HIGH | Redis rate limiter, exponential backoff, rotate API keys |
| Kafka KRaft metadata corruption | MEDIUM | Regular metadata backup, monitor controller health |
| Iceberg small files | MEDIUM | **Nightly compaction Airflow DAG** (mục 6) |
| Terraform state conflict | MEDIUM | S3 backend + DynamoDB state locking |
| dbt model failures | LOW | Jenkins CI: `dbt compile + test` trước mỗi merge |
| PySpark logic regression | MEDIUM | **pytest-spark unit tests** cho CDC ops, dedup, price drop (mục 17) |
| FastAPI breaking change | MEDIUM | **Contract tests** với TestClient — chặn merge nếu schema thay đổi (mục 17) |
| Cache stale sau CDC update | MEDIUM | **Spark Streaming cache invalidator** (mục 10) |
| Data xấu vào Silver | HIGH | **WAP pattern** với Iceberg branching (mục 13) |
| PII data leak | HIGH | **dbt PII tags + Doris Masking Policy** (mục 12) |
| AWS Sydney cost overrun | MEDIUM | **S3 Lifecycle + Spot Instances** (mục 14) |

---

## Final Stack v3.0

```
Domain API → PostgreSQL → Debezium → Schema Registry → Kafka KRaft
→ Spark Streaming → Bronze Iceberg (partitioned)
→ PySpark + WAP (Great Expectations) → Silver Iceberg
→ dbt → Gold Iceberg → Apache Doris (PII masking)
→ Redis (cache + pub/sub + invalidation) → FastAPI

Airflow · Jenkins (pytest-spark + contract tests) · Terraform (FinOps) · OpenLineage + Marquez · Grafana + Alertmanager (Slack/Telegram)
```

---

*AU Housing DE Platform v3.0 · Senior · Production-Grade · 16 Weeks · 2025*
