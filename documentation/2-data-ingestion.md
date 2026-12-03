# Domain 2 — Data Ingestion & Acquisition (12%)

> Since the Oct 2026 guide, *Data Sharing and Federation* is folded into this domain: OpenSharing (formerly Delta Sharing), Clean Rooms and Lakehouse Federation all live here.

## 2.1 Formats and sources

| Source | API | Notes |
|---|---|---|
| Cloud storage / volumes | Auto Loader `format('cloudFiles')` + `cloudFiles.format` = `json`, `csv`, `parquet`, `avro`, `orc`, `text`, `binaryFile` | Incremental, exactly-once file discovery; schema inference/evolution |
| Kafka | `format('kafka')`, `kafka.bootstrap.servers`, `subscribe` | `key`/`value` are **binary** → `cast('string')` + `from_json` or `parse_json` |
| Kinesis | `format('kinesis')`, `streamName`, `region` | |
| Pub/Sub | `format('pubsub')` | |
| Delta | `spark.readStream.table(...)` | Append-only by default; `skipChangeCommits` or CDF for updates/deletes |
| Iceberg | UC managed Iceberg tables (`USING ICEBERG`) or Iceberg reads (UniForm) on Delta | External engines read via the Iceberg REST catalog |

```python
(spark.readStream.format("kafka")
   .option("kafka.bootstrap.servers", brokers)
   .option("subscribe", "orders")
   .option("startingOffsets", "earliest")      # only used when there is no checkpoint
   .load()
   .select(from_json(col("value").cast("string"), schema).alias("d")).select("d.*"))
```

- Huge directories: use **file notification mode** / managed file events instead of directory listing.
- Rate limits: `cloudFiles.maxFilesPerTrigger`, `cloudFiles.maxBytesPerTrigger`, Kafka `maxOffsetsPerTrigger`.
- Auto Loader vs `COPY INTO`: Auto Loader for continuous/high-volume discovery; `COPY INTO` for simple idempotent batch loads of thousands of files.

## 2.2 Incremental CDC pipelines (Delta / Iceberg targets)

- In pipelines: **AUTO CDC** into a streaming table (see Domain 1.7).
- Between Delta tables: enable **Change Data Feed** and read `readChangeFeed`; columns `_change_type` (`insert`, `update_preimage`, `update_postimage`, `delete`), `_commit_version`, `_commit_timestamp`.
- A plain Delta stream source fails on update/delete commits → `skipChangeCommits = true` (ignore them) or use CDF (process them).
- Order changes with a strictly increasing sequence (LSN), not second-precision timestamps.

## 2.3 Lakeflow Connect database connectors (SQL Server, MySQL, PostgreSQL)

```text
Source DB ──► Ingestion gateway (classic compute, runs continuously)
               └─ snapshots + change logs staged in a UC volume
                    ──► Ingestion pipeline (serverless, scheduled) ──► streaming tables (SCD 1 default / SCD 2)
```

| Source | Prerequisite |
|---|---|
| SQL Server | **Change tracking** or **CDC** enabled on database/tables |
| MySQL | Binary logging, `binlog_format = ROW`, `binlog_row_image = FULL`, enough binlog retention |
| PostgreSQL | `wal_level = logical`, publication + replication slot |

- SQL Server also offers **integrated CDC**: a single pipeline that references a UC connection, with no separate gateway.
- Credentials stored in a Unity Catalog **connection**; destination tables are governed by UC.

## 2.4 OpenSharing (formerly Delta Sharing) and Clean Rooms

| | Databricks-to-Databricks (D2D) | Databricks-to-Open (D2O) |
|---|---|---|
| Recipient | UC-enabled Databricks workspace | Any platform (pandas, Spark, Power BI, …) |
| Identity | Recipient metastore **sharing identifier** | Bearer token via activation link (credential file) or **OIDC federation** |
| Shareable | Tables, views, volumes, notebooks, models, … | Mainly tables (and views/volumes where supported) |

```sql
-- provider
CREATE SHARE partner_share;
ALTER SHARE partner_share ADD TABLE sales.gold.orders WITH HISTORY;  -- enables time travel/streaming
CREATE RECIPIENT partner USING ID 'aws:us-west-2:<metastore-uuid>'; -- D2D
GRANT SELECT ON SHARE partner_share TO RECIPIENT partner;
-- recipient (D2D)
CREATE CATALOG partner_data USING SHARE provider_name.partner_share;
```

- No data copy; recipients get only short-lived, read-only, table-scoped cloud tokens or pre-signed URLs, never standing storage credentials.
- `WITH HISTORY` is the default for tables added from DBR 16.2+ (and always for `ADD SCHEMA`). Enable CDF before sharing if recipients need `table_changes()`.
- **Clean Rooms**: privacy-safe collaboration. Collaborators add data to a clean room; only **approved notebooks** run; parties see agreed outputs, not each other's raw data. Built on sharing, runs on serverless.

## 2.5 Lakehouse Federation

```sql
CREATE CONNECTION pg_conn TYPE postgresql
  OPTIONS (host 'db.example.com', port '5432',
           user secret('fed', 'pg_user'), password secret('fed', 'pg_pwd'));
CREATE FOREIGN CATALOG pg_app USING CONNECTION pg_conn OPTIONS (database 'app');
GRANT USE CATALOG ON CATALOG pg_app TO analysts;
GRANT USE SCHEMA, SELECT ON SCHEMA pg_app.public TO analysts;
```

- Privileges: `CREATE CONNECTION` (metastore), `USE CONNECTION`, `CREATE FOREIGN CATALOG` (connection) + `CREATE CATALOG` (metastore).
- **Connection-level credentials**: users never see them; access is controlled by UC grants and audited.
- Queries are pushed down to the source. Great for exploration and light, ad hoc access; for heavy recurring analytics **ingest** instead (e.g. Lakeflow Connect) to avoid loading the source.
