# Domain 5 — Cost & Performance Optimization (15%)

> Official training named in the exam guide: instructor-led *Advanced Data Engineering with Databricks*; self-paced *Databricks Performance Optimization*. Courses are in [Databricks Academy](https://academy.databricks.com). See also the [AI Prep Guide](https://www.databricks.com/sites/default/files/2026-06/ai-prep-guide-any-databricks-certification.pdf) and practise hands-on in [Databricks Free Edition](https://www.databricks.com/learn/free-edition).

## 5.1 Managed tables + Predictive Optimization + Liquid Clustering

- **UC managed tables**: Databricks manages files and lifecycle → enables Predictive Optimization, automatic cleanup after `DROP` (after retention), and future optimizations.
- **Predictive Optimization** (UC managed Delta and Iceberg tables; on by default): automatically runs `OPTIMIZE`, `VACUUM`, `ANALYZE` (stats) when worthwhile.
  `ALTER CATALOG|SCHEMA|TABLE x ENABLE|DISABLE|INHERIT PREDICTIVE OPTIMIZATION`; history in `system.storage.predictive_optimization_operations_history`.
- **Liquid Clustering**: `CLUSTER BY (cols)`; change keys with `ALTER TABLE … CLUSTER BY` without rewriting; `OPTIMIZE` clusters new data incrementally. Run `OPTIMIZE … FULL` after first enabling clustering or changing keys to recluster existing data.

## 5.2 Choosing the technique

| Access pattern | Technique |
|---|---|
| Frequent small UPDATE/DELETE/MERGE across big files | **Deletion vectors** (`delta.enableDeletionVectors = true`) — mark rows instead of rewriting files |
| Known filter/join columns | **Liquid Clustering** on those columns (max 4 keys) |
| Unknown / evolving patterns, managed table | **`CLUSTER BY AUTO`** (keys chosen by Predictive Optimization) |
| Very large table (~100 TB+) with a natural coarse grain | Partitioning by date *may* help (≥ ~1 GB per partition); try Liquid Clustering first |

- Deleted rows with DVs stay in files until rewritten (`OPTIMIZE`, `REORG TABLE … APPLY (PURGE)`), then `VACUUM` removes old files.
- Liquid Clustering is **incompatible** with partitioning and Z-ORDER on the same table.

## 5.3 Caching

The exam guide says **Delta cache**; current docs call the same feature the **disk cache**. The objective is about repeated reads of the same data.

| | Disk (Delta) cache | Spark cache (`df.cache()`, `CACHE TABLE`) |
|---|---|---|
| What | Copies of remote Parquet/Delta **files** on worker local SSD | Result of a specific **DataFrame plan** |
| How | Automatic on cache-accelerated instance types, or `spark.databricks.io.cache.enabled` | Explicit, manual unpersist |
| Staleness | Stays consistent (files are immutable; new files are read) | Can serve stale data until recomputed |

SQL warehouses also have a **query result cache**: identical query + unchanged data = instant result.

## 5.4 Change Data Feed

```sql
ALTER TABLE silver.orders SET TBLPROPERTIES (delta.enableChangeDataFeed = true);  -- not retroactive
SELECT * FROM table_changes('silver.orders', 12, 20);                             -- versions or timestamps
```
```python
spark.readStream.option("readChangeFeed", "true").option("startingVersion", 12).table("silver.orders")
```
Process only the changed rows downstream (MERGE into Gold) instead of rescanning the whole table.

## 5.5 Query profile

| Look at | Signal | Fix |
|---|---|---|
| Scan: files/bytes pruned vs read | Most files read for a selective filter | Cluster on the filter column, run OPTIMIZE, ensure stats |
| Join node type | SortMergeJoin with a tiny side | Broadcast hint / fresh stats / AQE |
| Shuffle bytes | Huge exchanges | Broadcast, pre-aggregate, filter earlier |
| Spill | Memory pressure | More partitions/parallelism, fix skew, bigger workers |
| Photon vs non-Photon operators | Fallback to non-Photon | Avoid unsupported UDFs/expressions |

Serverless and SQL warehouses have **no Spark UI** → use query history + query profile.

## 5.6 Liquid Clustering vs partitioning / Z-ORDER

- New tables: **Liquid Clustering** (or `CLUSTER BY AUTO`).
- Size guidance: < 1 TB → don't partition; 1–100 TB → Liquid Clustering; ≥ 100 TB → partitioning may help (low-cardinality column, ≥ 1 GB per partition). Never partition by high-cardinality IDs.
- DBR 18.1+: convert a partitioned table with `ALTER TABLE … REPLACE PARTITIONED BY WITH CLUSTER BY (…)`.
- Over-partitioned small tables (e.g. 50 GB split by country × day) → tiny files, slow → remove partitioning, cluster instead.
- Z-ORDER is a legacy `OPTIMIZE … ZORDER BY` option: not incremental; changing keys means rewriting.
- Cost levers beyond layout: job compute vs all-purpose, serverless (no idle), autoscaling, spot instances, pools, right-sized SQL warehouses with auto-stop, Photon.
