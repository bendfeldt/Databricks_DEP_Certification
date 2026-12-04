# Databricks Data Engineer Professional — Exam Review

![Exam trainer](image.png)

Practice questions, study notes and an interactive browser-based trainer for the **[Databricks Certified Data Engineer Professional](https://www.databricks.com/learn/certification/data-engineer-professional)** certification.

It is a companion to [DE_associate_databricks](https://github.com/AlejandroSPosada/DE_associate_databricks) and uses the **same question JSON format**, so the two banks are interchangeable.

## The exam at a glance

| | |
|---|---|
| Exam guide | Published **9 Oct 2026** (9 domains) |
| Questions | 60 scored, multiple choice (unscored items may be added) |
| Time | 120 minutes |
| Fee | USD 200 |
| Code in questions | Python and SQL |
| Recommended experience | 1+ year of hands-on data engineering on Databricks |
| Validity | 2 years |

> Databricks asks candidates to re-check the exam guide about two weeks before their exam. The certification page has lagged behind the PDF guide before. This repo follows the 9 Oct 2026 PDF.

## Features

- **Exam trainer (`quiz.html`)**: open it in a browser. No server, install or file picking needed; the bank is preloaded from `questions/bundle.js`.
  - **Study mode**: click a domain or subtopic and answer. The trainer then shows whether you were right, marks the correct option, explains every option, and links to the official Databricks documentation page that confirms the answer.
  - **Exam simulation**: 60 questions drawn in proportion to the official domain weights, a 120-minute timer, flag-for-review, a question navigator and a per-domain score report. As on the real exam, answers are revealed only after you submit; the review then shows the correct option and the documentation link for every question.
  - **Mistakes mode**: replays every question you last answered wrong.
  - Options are shuffled on every attempt. Progress is saved in your browser (localStorage). Keyboard: `A`–`D` / `1`–`4`, `Enter`/`→`, `←`, `F` to flag.
  - **Load JSON files…** also accepts any bank in this format, including the Associate repo's `questions/*.json`.
- **Question bank (`questions/`)**: 1,000 exam-style questions in 46 subtopic files: 22 for each of the 45 official objectives, plus 10 for the supporting MERGE topic (3.5). Every question has an explanation for every option and a `fuente` link to the official documentation.
  - Only generally available behaviour is tested. Questions that depended on Beta or Private Preview features were removed during review.
  - Each question was fact-checked against docs.databricks.com by independent reviewers.
  - Distractors are plausible, real Databricks features applied wrongly. Answer length and position do not give away the correct option: it is the longest in about LONGEST_PCT of questions and the shortest in about SHORTEST_PCT, against 25% by chance.
- **Study notes (`documentation/`)**: one condensed guide per domain, with tables, syntax and decision rules.
- **Validator (`tools/build_bank.py`)**: checks every question and rebuilds the bundle. It also runs in GitHub Actions.

## Syllabus (official domains and weights)

| # | Domain | Weight |
|---|---|---|
| 1 | Developing Code for Data Processing using Python and SQL | 23% |
| 2 | Data Ingestion & Acquisition | 12% |
| 3 | Data Manipulation | 12% |
| 4 | Monitoring and Alerting | 10% |
| 5 | Cost & Performance Optimization | 15% |
| 6 | Ensuring Data Security and Compliance | 8% |
| 7 | Data Governance | 5% |
| 8 | Debugging and Deploying | 10% |
| 9 | Data Modeling | 5% |

### 1. Developing Code for Data Processing using Python and SQL — 23%
- **1.1** Scalable Python project structures for Declarative Automation Bundles (formerly DABs)
- **1.2** Troubleshooting dependency conflicts & installation failures (PyPI, wheels, source archives) on serverless, pipelines and bundles
- **1.3** UDFs — Pandas, Python, SQL and Unity Catalog functions
- **1.4** Production streaming pipelines with Lakeflow Pipelines and Auto Loader
- **1.5** Creating and automating ETL with Lakeflow Jobs via UI, API and CLI
- **1.6** Streaming table vs. materialized view
- **1.7** AUTO CDC APIs (formerly APPLY CHANGES) — SCD Type 1 & 2
- **1.8** Spark Structured Streaming vs. Spark Declarative Pipelines
- **1.9** Lakeflow Jobs control flow — If/Else, For Each, task values
- **1.10** Structured Streaming stateful semantics — watermarks, output modes, foreachBatch, checkpoints
- **1.11** Unit & integration tests — `assertDataFrameEqual`, `assertSchemaEqual`, `DataFrame.transform`
- **1.12** Choosing compute & configuration — serverless environments, performance mode, high memory, auto-optimization

### 2. Data Ingestion & Acquisition — 12%
- **2.1** Delta, Parquet, JSON, Iceberg, CSV and binary from Kafka / Kinesis / Pub/Sub and cloud storage
- **2.2** Incremental CDC pipelines with Delta or Iceberg targets
- **2.3** Lakeflow Connect CDC from SQL Server, MySQL, PostgreSQL
- **2.4** OpenSharing (formerly Delta Sharing; D2D & Databricks-to-Open) and Clean Rooms
- **2.5** Lakehouse Federation — connections, foreign catalogs, UC permissions

### 3. Data Manipulation — 12%
- **3.1** Window functions, joins, aggregations
- **3.2** VARIANT (`parse_json`, `variant_get`, path extraction)
- **3.3** AI functions (`ai_query`, task-specific functions)
- **3.4** Expectations — warn, drop, fail, quarantine
- **3.5** *(supporting)* MERGE, upserts and deduplication

### 4. Monitoring and Alerting — 10%
- **4.1** System tables (billing, compute, access, lakeflow)
- **4.2** REST API / CLI / SDK monitoring
- **4.3** Pipeline event logs
- **4.4** Lakehouse alerts (metrics, quality, cost, query health, audit, AI agent quality, job branching)
- **4.5** Lakeflow Jobs UI & Jobs API

### 5. Cost & Performance Optimization — 15%
- **5.1** UC managed tables, Predictive Optimization, Liquid Clustering
- **5.2** Deletion vectors, Liquid Clustering, `CLUSTER BY AUTO`
- **5.3** Disk (Delta) cache vs. Spark cache
- **5.4** Change Data Feed
- **5.5** Query profile — data skipping, join strategies, shuffle, spill
- **5.6** Liquid Clustering vs. partitioning / Z-ORDER

### 6. Ensuring Data Security and Compliance — 8%
- **6.1** Least-privilege ACLs
- **6.2** ABAC with governed tags
- **6.3** Anonymization & pseudonymization
- **6.4** PII detection & masking across batch and streaming
- **6.5** Purging for retention and GDPR right-to-erasure

### 7. Data Governance — 5%
- **7.1** Tags and comments for discoverability
- **7.2** Permission inheritance model

### 8. Debugging and Deploying — 10%
- **8.1** Spark UI, cluster logs, system tables, query profiles
- **8.2** Job repair and parameter overrides
- **8.3** Declarative Automation Bundles deployment
- **8.4** Git folders (formerly Repos) CI/CD

### 9. Data Modeling — 5%
- **9.1** Delta/Iceberg table layouts — partitioning, clustering, compaction
- **9.2** Dimensional models, materialized views, metric views

The full syllabus is also in `temario.json` / `temario.txt`.

## How to use

1. Clone or download this repository.
2. Open `quiz.html` in your browser.
3. Choose **Study**, **Exam** or **Mistakes**, or click any domain or subtopic in the sidebar.

## Repository layout

```text
quiz.html               interactive trainer (self-contained, no dependencies)
questions/<n.m>.json    one file per subtopic
questions/bundle.js     generated bundle loaded by quiz.html
documentation/*.md      study notes per domain
temario.json / .txt     syllabus with domain weights
tools/build_bank.py     validator + bundle builder
```

## Adding questions

Add an object to `questions/<subtopic>.json`:

```json
{
  "pregunta": "Question stem (Markdown: `code` and fenced code blocks are rendered)",
  "opciones": [
    { "texto_opcion": "Option text", "es_correcta": true,  "explicacion": "Why it is right" },
    { "texto_opcion": "Option text", "es_correcta": false, "explicacion": "Why it is wrong" }
  ],
  "tags": ["1.7", "AUTO CDC"],
  "fuente": ["https://docs.databricks.com/aws/en/ldp/cdc"]
}
```

`tags[0]` must be the subtopic number, and `fuente` must list 1-3 official documentation URLs, the first being the page that proves the correct answer. Then run:

```bash
python3 tools/build_bank.py
```

## Naming changes to know

| Old name | Name used in the 2026 guide / docs |
|---|---|
| Delta Live Tables (DLT) | Lakeflow (Spark) Declarative Pipelines |
| Databricks Workflows | Lakeflow Jobs |
| Databricks Asset Bundles (DABs) | Declarative Automation Bundles |
| `APPLY CHANGES INTO` / `apply_changes` | `AUTO CDC` / `create_auto_cdc_flow` |
| Delta Sharing | OpenSharing |
| Repos | Git folders |
| Delta cache | Disk cache |

## Disclaimer

This is an independent study resource. It is not affiliated with or endorsed by Databricks, and it does not contain real exam questions. Product behaviour changes often, so verify details against the [Databricks documentation](https://docs.databricks.com/).
