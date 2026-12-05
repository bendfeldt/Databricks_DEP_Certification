# Domain 1 — Developing Code for Data Processing using Python and SQL (23%)

> The heaviest domain. Expect scenario questions on bundle project layout, dependency troubleshooting, UDF choice, Lakeflow (Spark Declarative) Pipelines, AUTO CDC, Structured Streaming and Lakeflow Jobs control flow.
> Naming: *Lakeflow Pipelines* = Lakeflow Spark Declarative Pipelines (formerly DLT); the guide also calls the framework *Apache Spark™ Declarative Pipelines*. *Declarative Automation Bundles* = formerly Databricks Asset Bundles (DABs). *AUTO CDC* = formerly `APPLY CHANGES`.
>
> Official training named in the exam guide: instructor-led *Advanced Data Engineering with Databricks*; self-paced *Advanced Techniques with Apache Spark™ Declarative Pipeline* (1.4, 1.6-1.8) and *Automated Deployment with Declarative Automation Bundles* (1.1, 1.2). Courses are in [Databricks Academy](https://academy.databricks.com). See also the [AI Prep Guide](https://www.databricks.com/sites/default/files/2026-06/ai-prep-guide-any-databricks-certification.pdf) and practise hands-on in [Databricks Free Edition](https://www.databricks.com/learn/free-edition).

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


- Default templates: `default-python` (job + ETL pipeline, needs uv), `default-sql`, `default-minimal`, `dbt-sql`, `default-scala`, `mlops-stacks`, **`pydabs`** (resources defined in **Python** instead of YAML).
- Python-defined resources: install `databricks-bundles` in the venv and add to `databricks.yml`:
```yaml
python:
  venv_path: .venv
  resources: ['resources:load_resources']        # function returning Resources
  mutators:  ['mutators:add_email_notifications'] # @job_mutator, runs on every job (YAML or Python); exception aborts deploy
```
Source: https://docs.databricks.com/aws/en/dev-tools/bundles/python/ , https://docs.databricks.com/aws/en/dev-tools/bundles/templates

## 1.2 Dependency troubleshooting

| Symptom | Likely cause | Fix |
|---|---|---|
| `ModuleNotFoundError` on serverless | Library was a cluster library / init script on classic | Declare it in the task's **serverless environment** (Environment panel or `environments` in job/bundle). Serverless has **no init scripts or cluster libraries**. |
| Version conflict with pre-installed package | Pin incompatible with the runtime / environment version | Align pins with the environment version, or choose a newer environment version |
| Build errors installing `.tar.gz` | Source dist needs a compiler | Pre-build a **wheel** in CI and install that |
| Works in dev, fails in prod | Unpinned dependency resolved differently | Pin exact versions / lock file / ship a wheel |
| Pipeline can't import package | Installed on another compute | Declare in the pipeline's **Environment settings** (pinned versions; wheels can come from UC volumes). Don't install or reload at runtime. |

- Store internal wheels in a **Unity Catalog volume** (`/Volumes/...`) and grant `READ VOLUME` — not DBFS root.


| Context | Where dependencies go | Gotchas |
|---|---|---|
| Serverless job (bundle) | `environments: [{environment_key: default, spec: {environment_version: '4', dependencies: [...]}}]` + task `environment_key` | `environment_key` is **required** for Python script, Python wheel and dbt tasks on serverless; task `libraries` are **not supported for notebook tasks** (use the notebook environment / `%pip`) |
| Classic job (bundle) | task `libraries: [{whl: ...}, {requirements: ./requirements.txt}]` | DBFS-root libraries deprecated/disabled (DBR 15.1+) → workspace files or UC volumes |
| Pipeline | `environment: {dependencies: [...]}` (UI: Settings → Pipeline environment) | Python & SQL only: **no JVM libraries**; no `dbutils.library.restartPython()`; serverless pipelines: no init scripts. Pin Python/library set with a pipeline **environment version** (Beta) |
| uv project | `pyproject.toml` + pipeline `environment.dependencies: ['--editable ${workspace.file_path}']`; `artifacts: {type: whl, build: uv build --wheel}` | Private repos on serverless: pre-signed URLs in environment settings |
Sources: https://docs.databricks.com/aws/en/dev-tools/bundles/examples , https://docs.databricks.com/aws/en/dev-tools/bundles/library-dependencies , https://docs.databricks.com/aws/en/ldp/developer/external-dependencies , https://docs.databricks.com/aws/en/compute/serverless/limitations

## 1.3 UDFs

| Type | How | When |
|---|---|---|
| SQL UDF | `CREATE FUNCTION f(x INT) RETURNS INT RETURN x + 1` | Fastest: **inlined** into the plan (Catalyst/Photon). **Required** for row filters / column masks (wrap Python logic in a SQL UDF). |
| Python UDF | `@udf('string')` | Row-at-a-time, serialization overhead. Last resort. |
| Pandas UDF | `@pandas_udf('double') def f(s: pd.Series) -> pd.Series` | Vectorized via Arrow; numeric/numpy logic on large data. |
| Grouped pandas | `df.groupBy(k).applyInPandas(fn, schema)` | Custom logic per group (e.g. per-device model fit). |
| UC Python function | `CREATE FUNCTION ... LANGUAGE PYTHON AS $$ ... $$` | Governed, shareable Python logic usable from SQL warehouses. |

- Unity Catalog functions are persisted, discoverable and governed with `EXECUTE`. Session UDFs (`spark.udf.register`) are not.


| pandas UDF type hint | Use |
|---|---|
| `pd.Series -> pd.Series` | Vectorized scalar transform |
| `Iterator[pd.Series] -> Iterator[pd.Series]` (or `Iterator[Tuple[pd.Series, ...]]`) | **Expensive one-time init per batch stream** (e.g. load an ML model once) |
| `pd.Series -> scalar` | Aggregate in `groupBy`/`select`/window; **no partial aggregation**, whole group in memory |

**Batch Unity Catalog Python UDF** (governed, vectorized; serverless, pro/serverless SQL warehouses, DBR 16.3+):
```sql
CREATE FUNCTION cat.sch.bmi(w DOUBLE, h DOUBLE) RETURNS DOUBLE LANGUAGE PYTHON
PARAMETER STYLE PANDAS HANDLER 'handler'
ENVIRONMENT (dependencies = '["simplejson==3.19.3"]', environment_version = '6')
AS $$
def handler(it):
  for w, h in it:
    yield w / h ** 2          # must return same number of rows as input
$$;
```
- `ENVIRONMENT` installs PyPI / UC-volume / URL deps per function. With `environment_version` ≥ 6, callers need only `EXECUTE` (no `READ VOLUME` on the dependency volume).
- On serverless, PySpark UDFs run in sandboxes with a fixed 1 GiB memory limit (not configurable).
Sources: https://docs.databricks.com/aws/en/udf/pandas , https://docs.databricks.com/aws/en/udf/python-batch-udf , https://docs.databricks.com/aws/en/udf/unity-catalog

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


| Auto Loader option | Default | Exam point |
|---|---|---|
| `cloudFiles.inferColumnTypes` | `false` | JSON/CSV columns inferred as **strings** unless `true` |
| `cloudFiles.schemaHints` | — | Force types for known columns while inferring the rest |
| `cloudFiles.includeExistingFiles` | `true` | Evaluated only on first start; changing later has no effect |
| `cloudFiles.useManagedFileEvents` | `false` | File-events discovery on an external location with file events enabled (notification-level performance, no listing) |
| `cloudFiles.cleanSource` | `OFF` | `DELETE` / `MOVE` processed files (DBR 16.4+) |
Source: https://docs.databricks.com/aws/en/ingestion/cloud-object-storage/auto-loader/options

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


- Standalone MV/ST scheduling: `SCHEDULE EVERY 1 HOUR` | `SCHEDULE CRON '0 0 0 * * ?' AT TIME ZONE 'UTC'` | `TRIGGER ON UPDATE [AT MOST EVERY INTERVAL 5 MINUTES]` (refresh when upstream Delta tables/MVs/STs change; min 1 min; ≤ 10 upstream sources; shared tables not supported).
- MV `REFRESH POLICY` (DBR 17.3+): `AUTO` (default, cost model picks) · `INCREMENTAL` (incremental when possible, else full) · `INCREMENTAL STRICT` (refresh **fails** with `MATERIALIZED_VIEW_NOT_INCREMENTALIZABLE` if it can't be incremental) · `FULL`. Check first with `EXPLAIN CREATE MATERIALIZED VIEW`.
- Incremental refresh needs **serverless**; enable **row tracking** (+ deletion vectors) on sources. Full recompute forced by: non-deterministic functions outside a single-table `WHERE` (e.g. `current_date()` in `SELECT`), `SUM/AVG` over FLOAT/DOUBLE (cast to DECIMAL), sources in volumes/external locations/foreign catalogs.
Sources: https://docs.databricks.com/aws/en/sql/language-manual/sql-ref-syntax-ddl-create-materialized-view , https://docs.databricks.com/aws/en/sql/language-manual/sql-ref-syntax-ddl-create-materialized-view-refresh-policy , https://docs.databricks.com/aws/en/ldp/incremental-refresh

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


| Clause | Meaning |
|---|---|
| `IGNORE NULL UPDATES [ON cols \| * EXCEPT (...)]` | Partial updates: NULL in the change record keeps the existing target value (default: overwrite with NULL) |
| `COLUMNS TO UPDATE col` | Per-record array of columns to update, allows explicit NULLs; can't combine with `IGNORE NULL UPDATES` |
| `APPLY AS TRUNCATE WHEN cond` | Truncate whole target; **SCD 1 only** |
| `TRACK HISTORY ON cols` | SCD 2: only these columns create new versions; others update the current row in place (default `*`) |
| `STORED AS` | Default **SCD TYPE 1**; SCD 1 target has no `__START_AT/__END_AT` |
| `SEQUENCE BY struct(a, b)` | Tie-break on multiple columns; must be sortable |
| `FROM SNAPSHOT (...) [WITH VERSION (...)]` | No `SEQUENCE BY`/`WHERE`; diffs successive snapshots |
Source: https://docs.databricks.com/aws/en/sql/language-manual/sql-ref-syntax-ddl-create-streaming-table-auto-cdc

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


- For each over query results: Inputs = `{{tasks.sales_by_year.output.rows}}` (upstream **SQL task**; ≤ 1,000 rows / 48 KB), nested task params `{{input.sales_year}}`. Scalar: `{{tasks.t.output.first_row.<alias>}}`.
- Other dynamic refs for conditions: `{{tasks.t.result_state}}` (`success`, `failed`, …), `{{tasks.t.error_code}}`, `{{job.trigger.type}}`, `{{job.repair_count}}`, `{{tasks.alert_t.output.alert_state}}` (`UNKNOWN`/`OK`/`TRIGGERED`).
- Task values set inside a For each iteration resolve to a JSON **array** ordered by iteration.
Source: https://docs.databricks.com/aws/en/jobs/dynamic-value-references

## 1.10 Structured Streaming stateful semantics

- Triggers: default (back-to-back micro-batches), `processingTime='1 minute'`, `availableNow=True` (process everything then stop), continuous.
- Output modes: `append` (finalized rows; needs watermark for aggregations), `update`, `complete`.
- `withWatermark('ts', '30 minutes')` bounds state and lets windows be finalized; later data may be dropped.
- Deduplication: `withWatermark(...).dropDuplicatesWithinWatermark(['id'])`.
- Stream-static join: each micro-batch reads the latest Delta snapshot of the static side; no retroactive updates.
- `foreachBatch(fn)` → run MERGE or multi-sink writes per batch; make extra appends idempotent with `txnAppId` + `txnVersion`.
- Changing stateful logic (grouping keys, aggregations) is incompatible with an existing checkpoint.


- Default output mode is **append**. Stream-stream **joins support append only**; complete mode only for aggregations (poor at scale → prefer a materialized view).
- **Delta sink supports append and complete, NOT update** → for upsert-style aggregates into Delta use `foreachBatch` + `MERGE`.
- Append + watermark delay of 1 h ⇒ results emitted ≥ 1 h late; update mode = one write per changed key per trigger.
- Checkpoint = offsets + commits (+ state) → exactly-once. **One checkpoint per query** (never share).
- Safe to change on restart: filters, rate limits (`maxFilesPerTrigger`, `maxOffsetsPerTrigger`), trigger interval, Kafka output topic. **New checkpoint needed**: number/type of sources (unless source naming/evolution is on), Kafka topics / Auto Loader path, grouping keys or aggregates, dedup keys, stream-stream join keys/type, state schema, file-sink output path.
Sources: https://docs.databricks.com/aws/en/structured-streaming/output-mode , https://docs.databricks.com/aws/en/structured-streaming/checkpoints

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


```python
from pyspark.testing import assertDataFrameEqual, assertSchemaEqual

def dedupe(df): return df.dropDuplicates(["id"])
def add_total(df, rate): return df.withColumn("total", df.amount * (1 + rate))

out = raw.transform(dedupe).transform(add_total, rate=0.21)   # chain pure DataFrame->DataFrame functions
assertSchemaEqual(out.schema, expected.schema)                  # schema only (ignoreNullable=True by default)
assertDataFrameEqual(out, expected, checkRowOrder=False, rtol=1e-5)  # row order ignored by default; float tolerance
```
- `assertDataFrameEqual` also accepts pandas / pandas-on-Spark DataFrames or lists of `Row`. PySpark 4.0 adds `ignoreColumnOrder`, `ignoreColumnName`, `ignoreColumnType`, `showOnlyDiff`.
- Pipeline code: **pipeline unit-testing framework (Beta)** in the Lakeflow Pipelines Editor: `TestPipeline.active().run(test_spark, {...})` redirects name-based table reads/writes to a temp schema; assert on `status.is_success`, `status.flow_info`, `status.event_log`.
Sources: https://docs.databricks.com/aws/en/pyspark/reference/classes/dataframe/transform , https://docs.databricks.com/aws/en/ldp/unit-testing , PySpark 4.0 `pyspark/testing/utils.py`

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

- Mode is a **job-level** setting (`performance_target: STANDARD | PERFORMANCE_OPTIMIZED`, default `PERFORMANCE_OPTIMIZED`) in Jobs API/bundles/Terraform; CLI `databricks jobs run-now <id> --performance-target STANDARD`. `runs/submit` also takes `performance_target`. Mixed urgency → split into separate jobs (Run Job task).
- Standard mode = same price per DBU, **fewer DBUs**, ~4–6 min start, slower scale-up. Keep performance-optimized for file-arrival/table-update triggers, jobs every few minutes, short jobs, manual "Run now". Not applicable to interactive notebooks or classic compute.
- Pipelines use the mode of the **job that runs them**; manual pipeline updates and built-in continuous mode are always performance-optimized.
- Environment version unset on a saved job ⇒ latest version **at job creation**, then fixed; `runs/submit` / `dbutils.notebook.run()` without a version ⇒ latest at each run (can drift). Environment versions supported for 3 years.
- High memory: REPL (driver Python) memory 16 GB → 32 GB; doesn't change Spark session memory; higher DBU rate; Public Preview.
- Serverless max runtime 7 days (not retried); no Spark UI, Spark logs, compute event logs, instance pools, Container Services.
Sources: https://docs.databricks.com/aws/en/compute/serverless/performance-modes , https://docs.databricks.com/aws/en/compute/serverless/dependencies , https://docs.databricks.com/aws/en/compute/serverless/best-practices , https://docs.databricks.com/aws/en/compute/serverless/limitations
