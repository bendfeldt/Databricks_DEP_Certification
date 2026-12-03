# Domain 1 — Developing Code for Data Processing using Python and SQL (23%)

> The heaviest domain. Expect scenario questions on bundle project layout, dependency troubleshooting, UDF choice, Lakeflow (Spark Declarative) Pipelines, AUTO CDC, Structured Streaming and Lakeflow Jobs control flow.
> Naming: *Lakeflow Pipelines* = Lakeflow Spark Declarative Pipelines (formerly DLT). *Declarative Automation Bundles* = formerly Databricks Asset Bundles (DABs). *AUTO CDC* = formerly `APPLY CHANGES`.

## 1.1 Python project structure for bundles

```text
my_project/
├── databricks.yml          # bundle name, variables, targets (dev/staging/prod), include
├── resources/
│   ├── ingest_job.yml      # one file per job / pipeline
│   └── silver_pipeline.yml
├── src/my_project/         # importable package (business logic)
│   ├── __init__.py
│   └── transforms.py
├── notebooks/              # thin entry points that import src/
├── tests/                  # pytest unit tests
└── pyproject.toml          # package metadata + pinned dependencies
```

```yaml
# databricks.yml
bundle: { name: sales_etl }
include: [resources/*.yml]          # merge all resource files
artifacts:
  default:
    type: whl
    build: uv build --wheel         # or: python -m build --wheel
variables:
  catalog: { default: dev_cat }
targets:
  dev:  { mode: development, default: true }
  prod:
    mode: production
    variables: { catalog: prod_cat }
    run_as: { service_principal_name: "<sp-application-id>" }
```

- Keep logic in **pure functions** (`DataFrame -> DataFrame`) inside the package; notebooks/entry points only wire I/O.
- Reference the built wheel from tasks: `libraries: [{whl: ../dist/*.whl}]` (classic) or serverless `environments[].spec.dependencies: [../dist/*.whl]`.
- `databricks bundle init <template>` scaffolds a standard project; custom templates enforce org conventions.

## 1.2 Dependency troubleshooting

| Symptom | Likely cause | Fix |
|---|---|---|
| `ModuleNotFoundError` on serverless | Library was a cluster library / init script on classic | Declare it in the task's **serverless environment** (Environment panel or `environments` in job/bundle). Serverless has **no init scripts or cluster libraries**. |
| Version conflict with pre-installed package | Pin incompatible with the runtime / environment version | Align pins with the environment version, or choose a newer environment version |
| Build errors installing `.tar.gz` | Source dist needs a compiler | Pre-build a **wheel** in CI and install that |
| Works in dev, fails in prod | Unpinned dependency resolved differently | Pin exact versions / lock file / ship a wheel |
| Pipeline can't import package | Installed on another compute | Declare in the pipeline's **Environment settings** (pinned versions; wheels can come from UC volumes). Don't install or reload at runtime. |

- Store internal wheels in a **Unity Catalog volume** (`/Volumes/...`) and grant `READ VOLUME` — not DBFS root.

## 1.3 UDFs

| Type | How | When |
|---|---|---|
| SQL UDF | `CREATE FUNCTION f(x INT) RETURNS INT RETURN x + 1` | Fastest: **inlined** into the plan (Catalyst/Photon). **Required** for row filters / column masks (wrap Python logic in a SQL UDF). |
| Python UDF | `@udf('string')` | Row-at-a-time, serialization overhead. Last resort. |
| Pandas UDF | `@pandas_udf('double') def f(s: pd.Series) -> pd.Series` | Vectorized via Arrow; numeric/numpy logic on large data. |
| Grouped pandas | `df.groupBy(k).applyInPandas(fn, schema)` | Custom logic per group (e.g. per-device model fit). |
| UC Python function | `CREATE FUNCTION ... LANGUAGE PYTHON AS $$ ... $$` | Governed, shareable Python logic usable from SQL warehouses. |

- Unity Catalog functions are persisted, discoverable and governed with `EXECUTE`. Session UDFs (`spark.udf.register`) are not.

## 1.4 Production streaming pipelines (Lakeflow Pipelines + Auto Loader)

```python
from pyspark import pipelines as dp

@dp.table(comment="Raw orders", table_properties={"pipelines.reset.allowed": "false"})
def bronze_orders():
    return (spark.readStream.format("cloudFiles")
            .option("cloudFiles.format", "json")
            .load("/Volumes/sales/landing/orders"))
```

```sql
CREATE OR REFRESH STREAMING TABLE bronze_orders
AS SELECT * FROM STREAM read_files('/Volumes/sales/landing/orders', format => 'json');
```

- Pipelines manage checkpoints and schema locations for you.
- **Triggered** mode: process available data, then stop (cost-efficient). **Continuous**: always on, lowest latency.
- **Development** (UI Run now on triggered pipelines): reuses the cluster, no retries. **Production** (Jobs/API/continuous): restarts on recoverable errors, retries, shuts the cluster down after the run.
- `pipelines.reset.allowed = false` protects tables whose source can't be replayed (e.g. Kafka with short retention) from full refresh.
- Auto Loader schema evolution modes: `addNewColumns` (default when no schema is provided; stop once, then continue), `addNewColumnsWithTypeWidening`, `rescue`, `failOnNewColumns`, `none` (default when a schema is provided). Unparseable values go to `_rescued_data`.

## 1.5 Lakeflow Jobs via UI, API, CLI

| Action | REST (2.2) | CLI |
|---|---|---|
| Create job | `POST /jobs/create` | `databricks jobs create --json @job.json` |
| Run existing job | `POST /jobs/run-now` (`job_id`, `job_parameters`) | `databricks jobs run-now <job_id>` (waits unless `--no-wait`) |
| One-off run (no saved job) | `POST /jobs/runs/submit` | `databricks jobs submit` |
| Run status | `GET /jobs/runs/get` | `databricks jobs get-run <run_id>` |
| Task output / error | `GET /jobs/runs/get-output` | `databricks jobs get-run-output <run_id>` |
| Repair | `POST /jobs/runs/repair` | `databricks jobs repair-run <run_id>` |

- Use **job compute** or **serverless jobs** rather than all-purpose clusters for production (cheaper, isolated).
- Triggers: schedule (Quartz cron), **file arrival** (UC volume / external location), **table update**, continuous.
- Job parameters propagate to all tasks: `dbutils.widgets.get('env')` or `{{job.parameters.env}}`.

## 1.6 Streaming table vs. materialized view

| | Streaming table | Materialized view |
|---|---|---|
| Processing | Each input row processed **once**, incrementally | Result always **consistent with current source** |
| Best for | Append-only ingestion, low latency, high volume | Aggregations, joins with changing dimensions, sources with updates/deletes |
| Source changes (updates/deletes) | Not reflected in already-processed rows | Reflected on next refresh |
| Refresh | Incremental streaming | Incremental when possible (serverless), otherwise full recompute |

Rule of thumb: **ingest with streaming tables, serve/aggregate with materialized views**.

## 1.7 AUTO CDC (formerly APPLY CHANGES)

```sql
CREATE OR REFRESH STREAMING TABLE dim_customers;
CREATE FLOW customers_cdc AS AUTO CDC INTO dim_customers
FROM stream(bronze_customers_cdc)
KEYS (customer_id)
APPLY AS DELETE WHEN op = 'DELETE'
SEQUENCE BY lsn
COLUMNS * EXCEPT (op, lsn)
STORED AS SCD TYPE 2
TRACK HISTORY ON address, tier;
```

```python
dp.create_streaming_table("dim_customers")
dp.create_auto_cdc_flow(target="dim_customers", source="bronze_customers_cdc",
    keys=["customer_id"], sequence_by=col("lsn"),
    apply_as_deletes=expr("op = 'DELETE'"), except_column_list=["op", "lsn"],
    stored_as_scd_type=2, track_history_column_list=["address", "tier"])
```

- `SEQUENCE BY` is mandatory and resolves **out-of-order** events. Use a strictly increasing value (LSN) or a struct of `(ts, lsn)`.
- SCD 1 = overwrite in place; SCD 2 = history with `__START_AT` / `__END_AT` (current row: `__END_AT IS NULL`).
- Only full snapshots available? Use **AUTO CDC FROM SNAPSHOT**: Python `create_auto_cdc_from_snapshot_flow`, SQL `CREATE FLOW ... AS AUTO CDC INTO ... FROM SNAPSHOT (query)`.

## 1.8 Structured Streaming vs. Spark Declarative Pipelines

| Choose declarative pipelines when… | Choose Structured Streaming when… |
|---|---|
| Many tables with dependencies, quality rules, standard sources/sinks | Custom stateful logic (`transformWithState`), unusual sinks, multi-system side effects in `foreachBatch` |
| You want managed checkpoints, retries, infra, lineage, event log | You need low-level control over triggers, checkpoints, state store |
| Team prefers SQL / declarative definitions | Team is comfortable operating streaming code |

Exactly-once needs: **replayable source + checkpoint + transactional sink (Delta)**.

## 1.9 Control flow in Lakeflow Jobs

```yaml
tasks:
  - task_key: validate
    notebook_task: { notebook_path: ../src/validate.py }   # sets taskValues 'bad_rows'
  - task_key: is_clean
    depends_on: [{ task_key: validate }]
    condition_task: { op: EQUAL_TO, left: "{{tasks.validate.values.bad_rows}}", right: "0" }
  - task_key: publish
    depends_on: [{ task_key: is_clean, outcome: "true" }]
  - task_key: per_country
    depends_on: [{ task_key: is_clean, outcome: "true" }]
    for_each_task:
      inputs: "{{tasks.validate.values.countries}}"
      concurrency: 10
      task:
        task_key: ingest_country
        notebook_task: { notebook_path: ../src/ingest.py, base_parameters: { country: "{{input}}" } }
```

- Condition ops: `EQUAL_TO`, `NOT_EQUAL`, `GREATER_THAN`, `GREATER_THAN_OR_EQUAL`, `LESS_THAN`, `LESS_THAN_OR_EQUAL`.
- `run_if`: `ALL_SUCCESS` (default), `AT_LEAST_ONE_SUCCESS`, `NONE_FAILED`, `ALL_DONE`, `AT_LEAST_ONE_FAILED`, `ALL_FAILED`.
- Task values: `dbutils.jobs.taskValues.set(key, value)` / `.get(taskKey=..., key=..., default=...)`; small JSON values, scoped to one run.
- `{{...}}` = run-time dynamic value references (e.g. `{{job.start_time.iso_date}}`); `${...}` = bundle deploy-time substitution.

## 1.10 Structured Streaming stateful semantics

- Triggers: default (back-to-back micro-batches), `processingTime='1 minute'`, `availableNow=True` (process everything then stop), continuous.
- Output modes: `append` (finalized rows; needs watermark for aggregations), `update`, `complete`.
- `withWatermark('ts', '30 minutes')` bounds state and lets windows be finalized; later data may be dropped.
- Deduplication: `withWatermark(...).dropDuplicatesWithinWatermark(['id'])`.
- Stream-static join: each micro-batch reads the latest Delta snapshot of the static side; no retroactive updates.
- `foreachBatch(fn)` → run MERGE or multi-sink writes per batch; make extra appends idempotent with `txnAppId` + `txnVersion`.
- Changing stateful logic (grouping keys, aggregations) is incompatible with an existing checkpoint.

## 1.11 Testing

```python
from pyspark.testing import assertDataFrameEqual, assertSchemaEqual

def test_clean(spark):
    df = spark.createDataFrame([(1, " A ")], "id int, name string")
    expected = spark.createDataFrame([(1, "a")], "id int, name string")
    assertDataFrameEqual(clean(df), expected)
```

- Unit tests (pytest, small in-memory DataFrames) in CI on every PR; integration tests after deploying to a dev/staging target; prod deploy last.
- **Databricks Connect** runs local pytest/IDE code against remote Databricks compute.

## 1.12 Choosing compute and configuration

| Need | Setting |
|---|---|
| Fast startup for time-sensitive or ad hoc job/pipeline runs | Serverless **performance-optimized** mode (the default) |
| Cheapest scheduled batch that can wait 4–6 min to start | Serverless **standard** mode: turn off *Performance optimized* on the job (also available for pipelines) |
| Notebook task hits OOM | **High memory** in the notebook's Environment side pane (notebook tasks only) |
| Non-idempotent task that must run at most once | Uncheck **Enable serverless auto-optimization (may include additional retries)** in the retry policy |
| Reproducible runs | Explicitly select the **environment version**; dependencies in requirements.txt format; wheels/projects from workspace files or UC volumes |
| Streaming on serverless | `Trigger.AvailableNow` only (no time-based intervals); bound batches with `maxFilesPerTrigger` / `maxBytesPerTrigger` |
| Init scripts, compute policies, runs longer than 7 days | Stay on **classic jobs compute** |

- Native wheels are architecture-specific; prefer pure-Python `py3-none-any` wheels, or ship both `x86_64` and `aarch64` variants with a `platform_machine` marker.
- Custom environment specs can be exported as YAML and reused (Base environment → Custom), and admins can publish workspace base environments.
