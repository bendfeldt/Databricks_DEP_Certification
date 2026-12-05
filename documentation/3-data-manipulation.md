# Domain 3 — Data Manipulation (12%)

> Official training named in the exam guide: instructor-led *Advanced Data Engineering with Databricks*; self-paced *Advanced Techniques with Apache Spark™ Declarative Pipeline* (3.4). Courses are in [Databricks Academy](https://academy.databricks.com). See also the [AI Prep Guide](https://www.databricks.com/sites/default/files/2026-06/ai-prep-guide-any-databricks-certification.pdf) and practise hands-on in [Databricks Free Edition](https://www.databricks.com/learn/free-edition).

## 3.1 Window functions, joins, aggregations

```python
from pyspark.sql import Window, functions as F
w = Window.partitionBy("customer_id").orderBy(F.col("updated_at").desc())
latest = df.withColumn("rn", F.row_number().over(w)).filter("rn = 1").drop("rn")
```

```sql
SELECT store_id, sale_date,
       SUM(amount) OVER (PARTITION BY store_id ORDER BY sale_date
                         ROWS BETWEEN 6 PRECEDING AND CURRENT ROW) AS rolling_7d,
       LAG(amount) OVER (PARTITION BY store_id ORDER BY sale_date)  AS prev_day
FROM sales
QUALIFY ROW_NUMBER() OVER (PARTITION BY store_id ORDER BY sale_date DESC) <= 30;
```

| Function | 90, 90, 85 |
|---|---|
| `row_number` | 1, 2, 3 |
| `rank` | 1, 1, 3 |
| `dense_rank` | 1, 1, 2 |

- Join strategies: **broadcast hash** (small side ≤ threshold, `F.broadcast(dim)` / `/*+ BROADCAST(d) */`), **sort-merge** (two large sides, shuffle both), **shuffled hash**. AQE can switch to broadcast at runtime and split skewed partitions.
- `pivot('quarter', ['Q1','Q2','Q3','Q4'])`: list the values to avoid an extra pass.

## 3.2 VARIANT

```sql
CREATE TABLE events (id BIGINT, v VARIANT);
INSERT INTO events SELECT id, parse_json(payload) FROM raw;      -- try_parse_json for bad JSON
SELECT v:user.id::int                              AS user_id,      -- path + cast
       variant_get(v, '$.user.id', 'int')          AS same,
       try_variant_get(v, '$.price', 'decimal(10,2)') AS price,    -- NULL instead of error
       schema_of_variant(v)                        AS inferred
FROM events;
SELECT e.value FROM events, LATERAL variant_explode(v:items) AS e; -- arrays/objects → rows
```

- Binary encoding: much faster than re-parsing JSON strings, schema-flexible.
- Auto Loader: `.option('singleVariantColumn', 'data')` ingests each record into one VARIANT column (no schema-evolution restarts).
- Limitations: VARIANT columns can't be clustering, partition or Z-order keys, and aren't comparable/orderable.

## 3.3 AI functions

| Function | Use |
|---|---|
| `ai_query(endpoint, request [, returnType, responseFormat, failOnError])` | Call any model serving endpoint (custom, foundation, external) from SQL/PySpark, at batch scale |
| `ai_classify(text, array(labels))` | Classify into given labels |
| `ai_extract(text, array(entities))` | Extract entities |
| `ai_analyze_sentiment`, `ai_summarize`, `ai_translate`, `ai_fix_grammar`, `ai_similarity`, `ai_gen` | Task-specific, Databricks-managed models |
| `ai_mask(text, array('person','email',…))` | Redact entities (useful for PII) |
| `ai_parse_document(content)` | Parse PDFs/images (binary) into structured content |

- `failOnError => false` returns a struct `{result, errorMessage}` so bad rows don't abort the query → route errors to a quarantine table.
- `responseFormat` / `returnType` → structured, parseable output.

## 3.4 Expectations

| Python | SQL | Effect on violating rows |
|---|---|---|
| `@dp.expect(name, cond)` | `CONSTRAINT n EXPECT (cond)` | Kept; metric recorded (warn) |
| `@dp.expect_or_drop` | `... ON VIOLATION DROP ROW` | Dropped; metric recorded |
| `@dp.expect_or_fail` | `... ON VIOLATION FAIL UPDATE` | Flow fails, nothing committed |
| `@dp.expect_all*(dict)` | — | Apply many rules at once |

Quarantine pattern: apply rules with `expect_all_or_drop` to the clean table, and write the **inverse** (`NOT(rule1 AND rule2 …)`) to a quarantine table. Metrics land in the event log (`flow_progress` → `data_quality.expectations`).

## 3.5 MERGE and deduplication

```sql
MERGE WITH SCHEMA EVOLUTION INTO silver.orders t
USING (SELECT * FROM updates QUALIFY ROW_NUMBER() OVER (PARTITION BY order_id ORDER BY ts DESC) = 1) s
ON t.order_id = s.order_id
WHEN MATCHED AND s.op = 'DELETE' THEN DELETE
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
WHEN NOT MATCHED BY SOURCE AND t.order_date < current_date() - 365 THEN DELETE;
```

- "Multiple source rows matched" → deduplicate the source first.
- Insert-only MERGE (`WHEN NOT MATCHED THEN INSERT`) deduplicates against the target; add a time-range predicate on the target to prune files.
- Idempotent appends in `foreachBatch`: `.option('txnAppId', query_id).option('txnVersion', batch_id)`.
