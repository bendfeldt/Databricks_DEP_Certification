# Domain 8 — Debugging and Deploying (10%)

> Official training named in the exam guide: instructor-led *Advanced Data Engineering with Databricks*; self-paced *Databricks Performance Optimization* (8.1) and *Automated Deployment with Declarative Automation Bundles* (8.3, 8.4). Courses are in [Databricks Academy](https://academy.databricks.com). See also the [AI Prep Guide](https://www.databricks.com/sites/default/files/2026-06/ai-prep-guide-any-databricks-certification.pdf) and practise hands-on in [Databricks Free Edition](https://www.databricks.com/learn/free-edition).

## 8.1 Choosing a diagnostic source

| Question | Source |
|---|---|
| Why is one stage slow? Skew? Spill? GC? | **Spark UI** (Stages: task duration/shuffle read distribution; Executors; SQL/DataFrame tab) |
| Driver OOM, Python exceptions, stack traces | **Driver logs** (stdout/stderr/log4j) |
| Cluster won't start, terminated, autoscaling | **Compute event log** (+ init script logs) |
| Slow SQL / serverless query | **Query history + query profile** |
| Trends across runs, cost, who changed what | **System tables** (`lakeflow`, `billing`, `access.audit`, `query.history`) |
| Pipeline failures and data quality | **Pipeline event log** |

Skew signature: max task duration ≫ median, and one task with a huge shuffle read. Fixes: AQE skew join (`spark.sql.adaptive.skewJoin.enabled`), salting, broadcasting, filtering hot keys.


- **Serverless** notebooks/jobs: no Spark UI, no Spark logs (client-side application logs only), no compute event logs → use the **query profile** (job run → Timeline → statement) and **Query history** filtered by task run. Job run page logs mix output from multiple tasks; **serverless log delivery to a UC volume** (Beta, env version 5+, jobs only) organizes logs per task run.
Sources: https://docs.databricks.com/aws/en/compute/serverless/limitations , https://docs.databricks.com/aws/en/jobs/run-serverless-jobs , https://docs.databricks.com/aws/en/compute/serverless/log-delivery

## 8.2 Repair runs and parameter overrides

- **Repair run** re-runs only failed tasks (and their dependents), reusing successful results, inside the same run. It is cheaper than starting the whole job again.
- Repairs accept **new parameter values** (job parameter overrides) for a one-off fix.
- API: `POST /api/2.2/jobs/runs/repair {"run_id": 9001, "rerun_all_failed_tasks": true}` or `rerun_tasks: [...]`.
- Prevent manual repairs for transient errors with task **retries** (`max_retries`, `min_retry_interval_millis`, `retry_on_timeout`).

## 8.3 Declarative Automation Bundles

```bash
databricks bundle init                      # from a template
databricks bundle validate -t staging       # check configuration
databricks bundle deploy   -t staging       # create/update resources
databricks bundle run      -t staging etl   # run job/pipeline by resource key
databricks bundle summary  -t staging
databricks bundle destroy  -t dev
databricks bundle generate job --existing-job-id 123   # export existing job to YAML
databricks bundle deployment bind etl 123              # link a resource key to an existing job
```

| | `mode: development` | `mode: production` |
|---|---|---|
| Names | Prefixed `[dev <user>]` | As defined |
| Schedules/triggers | Paused | Active |
| Identity | Deploying user | Use `run_as` service principal |
| Checks | Relaxed (concurrent runs allowed) | Stricter validation |

- Variables: `variables:` with defaults → override per target, `--var="catalog=prod_cat"`, or `BUNDLE_VAR_catalog`. Substitutions: `${var.catalog}`, `${bundle.target}`, `${workspace.current_user.short_name}`, `${resources.jobs.etl.id}`.
- CI auth: service principal via **OAuth workload identity federation** (e.g. GitHub OIDC) or an OAuth secret in CI secrets. Never a personal token in the repo.

## 8.4 Git folders (formerly Repos)

- Workspace folders backed by a remote repo: clone, branch, commit/push, pull, merge/rebase, resolve conflicts. Supports GitHub, GitLab, Azure DevOps, Bitbucket, and others.
- Workflow: each engineer works in a **personal Git folder on a feature branch**, opens a PR, and CI tests. After merge, CI updates the **production Git folder** (`databricks repos update <id> --branch main`, run as a service principal). For full resource deployment (jobs, pipelines), use bundles.
- Lock down production folders and jobs so only the CI service principal can change them, which prevents drift from ad hoc hotfixes.
