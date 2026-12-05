# Domain 9 — Data Modeling (5%)

> Official training named in the exam guide: instructor-led *Advanced Data Engineering with Databricks*; self-paced *Databricks Performance Optimization* (9.1). Courses are in [Databricks Academy](https://academy.databricks.com). See also the [AI Prep Guide](https://www.databricks.com/sites/default/files/2026-06/ai-prep-guide-any-databricks-certification.pdf) and practise hands-on in [Databricks Free Edition](https://www.databricks.com/learn/free-edition).

## 9.1 Scalable table layouts (Delta / Iceberg)

1. **Partition by grain** only when the table is very large (Databricks: < 1 TB never; 1–100 TB prefer Liquid Clustering; ~100 TB+ may benefit) and has a coarse, low-cardinality column that matches lifecycle/queries (usually date). Each partition should hold ≥ ~1 GB.
2. **Cluster by access pattern**: Liquid Clustering on the columns used in filters and joins (fact: `(sale_date, product_id)`; dimension: its join key). Use `CLUSTER BY AUTO` when patterns are unknown.
   Liquid clustering cannot be combined with partitioning or ZORDER on the same table; choose one.
3. **Keep files balanced**: optimized writes + auto compaction for frequent small writes (streaming), `OPTIMIZE` (or Predictive Optimization on managed tables).

```sql
CREATE TABLE gold.fact_sales (...) CLUSTER BY (sale_date, product_id);
ALTER TABLE gold.fact_sales SET TBLPROPERTIES (
  'delta.autoOptimize.optimizeWrite' = 'true',
  'delta.autoOptimize.autoCompact'   = 'true');
CREATE TABLE gold.events_iceberg (...) USING ICEBERG CLUSTER BY (event_date);  -- UC managed Iceberg
```

## 9.2 Dimensional models, materialized views, metric views

- **Star schema**: facts (measures + foreign keys) and conformed dimensions (surrogate keys, often SCD Type 2 via AUTO CDC).
- Surrogate keys: `id BIGINT GENERATED ALWAYS AS IDENTITY`. PK/FK constraints are **informational** (not enforced). Add `RELY` to let the optimizer use them.
- **Materialized views** pre-compute expensive aggregates for dashboards and refresh incrementally where possible.
- **Unity Catalog metric views** define governed, reusable business metrics (dimensions + measures) once, for dashboards, Genie and SQL:

```sql
CREATE VIEW gold.sales_metrics WITH METRICS LANGUAGE YAML AS $$
version: 1.1
source: gold.fact_sales
dimensions:
  - name: region
    expr: region
  - name: order_month
    expr: date_trunc('MONTH', sale_date)
measures:
  - name: net_revenue
    expr: SUM(gross_amount - discount)
$$;

SELECT region, MEASURE(net_revenue) FROM gold.sales_metrics GROUP BY region;
```
