# Domain 4 — Monitoring and Alerting (10%)

> Official training named in the exam guide: instructor-led *Advanced Data Engineering with Databricks*; self-paced *Advanced Techniques with Apache Spark™ Declarative Pipeline* (4.3 event logs). Courses are in [Databricks Academy](https://academy.databricks.com). See also the [AI Prep Guide](https://www.databricks.com/sites/default/files/2026-06/ai-prep-guide-any-databricks-certification.pdf) and practise hands-on in [Databricks Free Edition](https://www.databricks.com/learn/free-edition).

## 4.1 System tables

| Table | Use |
|---|---|
| `system.billing.usage` | DBU usage per SKU, workspace, `usage_metadata` (job_id, pipeline_id, warehouse_id…), `custom_tags` |
| `system.billing.list_prices` | List price per SKU over time → cost = `usage_quantity × pricing.default` |
| `system.access.audit` | Who did what (GRANTs, logins, table access, job changes) |
| `system.access.table_lineage` / `column_lineage` | Read/write lineage |
| `system.compute.clusters`, `node_types`, `node_timeline` | Cluster config history; per-node CPU/memory utilization |
| `system.lakeflow.jobs`, `job_tasks`, `job_run_timeline`, `job_task_run_timeline`, `pipelines` | Job/pipeline metadata and run history (long-term) |
| `system.query.history` | SQL warehouse / serverless query metrics (duration, queue time, bytes read) |
| `system.storage.predictive_optimization_operations_history` | What Predictive Optimization ran |

```sql
SELECT u.usage_metadata.job_id, SUM(u.usage_quantity * p.pricing.default) AS usd
FROM system.billing.usage u
JOIN system.billing.list_prices p
  ON u.sku_name = p.sku_name
 AND u.usage_start_time >= p.price_start_time
 AND (p.price_end_time IS NULL OR u.usage_start_time < p.price_end_time)
WHERE u.usage_date >= date_trunc('month', add_months(current_date(), -1))
  AND u.usage_date <  date_trunc('month', current_date())
  AND u.usage_metadata.job_id IS NOT NULL
GROUP BY 1 ORDER BY usd DESC;
```

## 4.2 REST API, CLI, SDK

```python
from itertools import islice
from databricks.sdk import WorkspaceClient
w = WorkspaceClient()                                   # auth from env / config profile
for r in islice(w.jobs.list_runs(job_id=4711), 25):     # list_runs pages automatically
    print(r.run_id, r.state.life_cycle_state, r.state.result_state)
for e in w.pipelines.list_pipeline_events(pipeline_id="..."):
    print(e.timestamp, e.event_type, e.message)
```

- CLI: `databricks jobs list-runs --job-id 4711 -o json | jq ...`; `-o json` for scripting.
- Automation should authenticate as a **service principal with OAuth M2M**, not a personal token.

## 4.3 Pipeline event log

```sql
SELECT timestamp,
       details:flow_progress.data_quality.expectations AS expectations
FROM event_log(TABLE(main.sales.silver_orders))          -- or event_log('<pipeline-id>')
WHERE event_type = 'flow_progress';
```

| `event_type` | Tells you |
|---|---|
| `update_progress` | Update state: QUEUED → RUNNING → COMPLETED / FAILED |
| `flow_progress` | Per-flow status, rows, backlog, **expectation metrics** |
| `planning_information` | MV refresh technique (incremental vs full recompute) and why |
| `cluster_resources` | Autoscaling decisions |
| `user_action` | Who started/edited/stopped the pipeline |

- Publish the event log to a **Unity Catalog table** (pipeline settings) for dashboards/alerts across pipelines.

## 4.4 Lakehouse alerts

- A SQL **alert** = query + condition + schedule + notification destinations (email, Slack, Teams, webhook, PagerDuty).
- Typical sources: business KPIs (gold tables, metric views), data quality (event log), cost (`system.billing`), query health (`system.query.history`), audit/security (`system.access.audit`), AI agent quality (agent evaluation/monitoring tables).
- Alert evaluations resolve to OK / TRIGGERED / ERROR.
- **Job branching**: run an alert as a job task, then an If/else condition task on its result to route to remediation.
- Duration alerts for jobs: `health` rules (`RUN_DURATION_SECONDS > N`) + `on_duration_warning_threshold_exceeded` notifications (run continues). Timeouts cancel.


```yaml
tasks:
  - task_key: check_freshness
    alert_task: {alert_id: "<alert-id>", warehouse_id: "<pro-or-serverless-wh>"}  # needs a current (non-legacy) SQL alert + CAN RUN on it
  - task_key: is_triggered
    depends_on: [{task_key: check_freshness}]
    condition_task: {op: EQUAL_TO, left: "{{tasks.check_freshness.output.alert_state}}", right: "TRIGGERED"}
  - task_key: remediate
    depends_on: [{task_key: is_triggered, outcome: "true"}]
```
- Alert task status is **Succeeded whether or not the condition triggered** (Failed only on evaluation errors), so branch on `output.alert_state`. Task can override alert query parameters (scalar values, e.g. `{{job.parameters.x}}`); alert's own schedule is unaffected.
- Current alerts own their query (no reuse of saved queries); states OK / TRIGGERED / ERROR (no UNKNOWN).
- **Data quality monitoring** (UC, serverless): **anomaly detection** per schema (table **freshness** + **completeness**) with alert rules per catalog/schema (needs `MANAGE`), and **data profiling** (formerly Lakehouse Monitoring: stats, drift, inference tables, custom metrics).
Sources: https://docs.databricks.com/aws/en/jobs/tasks/alert , https://docs.databricks.com/aws/en/jobs/dynamic-value-references , https://docs.databricks.com/aws/en/sql/user/alerts/ , https://docs.databricks.com/aws/en/data-governance/unity-catalog/data-quality-monitoring/ , https://docs.databricks.com/aws/en/data-governance/unity-catalog/data-quality-monitoring/anomaly-detection/alerts

## 4.5 Jobs UI and Jobs API

- Jobs UI: runs matrix (task status/duration across runs), run timeline/Gantt, task output and logs, notifications.
- Run history in UI/API is kept for **60 days**; use `system.lakeflow.*` for longer analysis.
- `jobs/runs/list` (filter by time), `jobs/runs/get` (state, task runs), `jobs/runs/get-output` (error, trace, notebook exit value).
- Streaming: `query.lastProgress` / `StreamingQueryListener`; backlog = Auto Loader `numFilesOutstanding`/`numBytesOutstanding`, Kafka offsets behind latest.
