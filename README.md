# Databricks Data Engineer Professional — Exam Review

![Exam trainer](image.png)

Practice questions, study notes and an interactive browser-based trainer for the **[Databricks Certified Data Engineer Professional](https://www.databricks.com/learn/certification/data-engineer-professional)** certification.

It is a companion to [DE_associate_databricks](https://github.com/AlejandroSPosada/DE_associate_databricks) and uses the **same question JSON format**, so the two banks are interchangeable.

## The exam at a glance

Source: the [official exam guide (9 Oct 2026)](https://www.databricks.com/sites/default/files/2026-10/Databricks-Certified-Data-Engineer-Professional-Exam-Guide-9-Oct-2026.pdf) and the [certification page](https://www.databricks.com/learn/certification/data-engineer-professional).

| | |
|---|---|
| Exam guide | Published **9 Oct 2026** (9 sections) |
| Scored questions | **60**, multiple choice (one correct answer) |
| Unscored questions | May be included. They are not identified, do not affect your score, and their time is already included in the limit |
| Time | 120 minutes |
| Passing score | Not published (set statistically by Databricks and may change) |
| Fee | USD 200 plus applicable taxes; each retake costs the full fee |
| Retakes | Allowed after a 14-day wait, no limit on attempts (certification page FAQ) |
| Delivery | Online proctored or test center |
| Languages | English (exam guide). The certification page also lists Japanese, Portuguese (BR) and Korean |
| Test aids | None allowed |
| Code in questions | Primarily Python and SQL |
| Prerequisites | None required; related training highly recommended |
| Recommended experience | One year of hands-on experience with the data engineering tasks in the exam outline |
| Validity | 2 years. To recertify, pass the current live exam |

> Databricks asks candidates to re-check the exam guide about two weeks before their exam. In Dec 2026 the certification page still showed an older 10-domain breakdown (with *Data Sharing and Federation* as its own domain) and, in its FAQ, "59 scored questions". The 9 Oct 2026 PDF guide is the authoritative outline, and this repo follows it.

## Recommended preparation (from the exam guide)

- **Instructor-led**: Advanced Data Engineering with Databricks.
- **Self-paced** in [Databricks Academy](https://academy.databricks.com):
  - Advanced Techniques with Apache Spark™ Declarative Pipeline: Domains 1 (1.4, 1.6-1.8), 2.2, 3.4, 4.3
  - Databricks Data Privacy: Domains 6 and 7
  - Databricks Performance Optimization: Domain 5, 8.1, 9.1
  - Automated Deployment with Declarative Automation Bundles: 1.1, 1.2, 8.3, 8.4
- **[AI Prep Guide (any Databricks exam)](https://www.databricks.com/sites/default/files/2026-06/ai-prep-guide-any-databricks-certification.pdf)**, recommended in the exam guide: prime your AI chatbot with the exam guide PDF, build a table of renamed products (see [Naming changes](#naming-changes-to-know)), study one section at a time (orient, diagnose, deep dive, practice, repair) and verify every claim on docs.databricks.com.
- **Hands-on practice**: the guide expects practical skills. Use the AI Prep Guide's "Step 5 — Hands-on minimum" prompt to get 6-10 tasks mapped to the objectives, and build each one in [Databricks Free Edition](https://www.databricks.com/learn/free-edition).
- **[Databricks documentation](https://docs.databricks.com)**: the guide names it the most current, authoritative source. Every question in this bank links to the page that proves its answer.

## Features

- **Exam trainer (`quiz.html`)**: open it in a browser. No server, install or file picking needed; the bank is preloaded from `questions/bundle.js`.
  - **Study mode**: click a domain or subtopic and answer. The trainer then shows whether you were right, marks the correct option, explains every option, and links to the official Databricks documentation page that confirms the answer.
  - **Exam simulation**: 60 questions drawn in proportion to the official domain weights (14 / 7 / 7 / 6 / 9 / 5 / 3 / 6 / 3 for Sections 1-9), a 120-minute timer, flag-for-review, a question navigator and a per-domain score report. As on the real exam, there is no feedback while you answer; after you submit, the review shows the correct option and the documentation link for every question.
  - **Mistakes mode**: replays every question you last answered wrong.
  - Options are shuffled on every attempt. Progress is saved in your browser (localStorage). Keyboard: `A`–`D` / `1`–`4`, `Enter`/`→`, `←`, `F` to flag.
  - **Load JSON files…** also accepts any bank in this format, including the Associate repo's `questions/*.json`.
- **Question bank (`questions/`)**: 1,000 exam-style questions in 46 subtopic files: 22 for each of the 45 official objectives, plus 10 for the supporting MERGE topic (3.5). Every question has an explanation for every option and a `fuente` link to the official documentation.
  - **Difficulty matches the real exam.** Questions are calibrated to the 10 official sample questions in the exam guide: a short scenario, then "which approach fits?", testing the recommended, mainstream use of each feature rather than trivia such as exact config keys, limits or version numbers. Each objective mixes about 25% straightforward, 55% sample-level and 20% harder-but-fair questions (multi-constraint scenarios, troubleshooting, short code snippets).
  - Only generally available and Public Preview behaviour is tested; nothing depends on Beta or Private Preview features.
  - Each question was fact-checked against docs.databricks.com by independent reviewers.
  - Distractors are plausible, real Databricks features applied wrongly. Answer length does not give away the correct option: it is noticeably longer than every other option in under 1% of questions, and the shortest in about 8%.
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
- **1.1** Scalable Python project structures for Declarative Automation Bundles (modular development, CI/CD integration)
- **1.2** Troubleshooting dependency conflicts & installation failures (PyPI, local wheels, source archives) on serverless, pipelines and bundles
- **1.3** User-Defined Functions — Pandas, Python, SQL and Unity Catalog functions
- **1.4** Production-ready streaming pipelines with Lakeflow Pipelines and Auto Loader
- **1.5** Creating and automating ETL with Lakeflow Jobs via UI, API and CLI
- **1.6** Streaming table vs. materialized view (latency, cost, refresh requirements)
- **1.7** AUTO CDC APIs (formerly APPLY CHANGES) in Lakeflow Pipelines — SCD Type 1 & Type 2 via stored_as_scd_type
- **1.8** Spark Structured Streaming vs. Apache Spark Declarative Pipelines for scalable ETL under operational constraints
- **1.9** Lakeflow Jobs control flow — If/Else conditions and For Each loops (task values as supporting detail)
- **1.10** Structured Streaming stateful semantics — watermarks, output modes, foreachBatch, checkpoints, exactly-once recovery
- **1.11** Unit & integration tests — assertDataFrameEqual, assertSchemaEqual, DataFrame.transform, test frameworks
- **1.12** Choosing compute & configuration — serverless environments, dependencies, performance mode, high-memory notebook tasks, auto-optimization (disallow retries)

### 2. Data Ingestion & Acquisition — 12%
- **2.1** Ingesting Delta, Parquet, JSON, Iceberg, CSV and binary data from message buses (Kafka, Kinesis, Pub/Sub) and cloud storage
- **2.2** Incremental CDC pipelines in Lakeflow Pipelines with Delta or Iceberg targets
- **2.3** Lakeflow Connect CDC ingestion from SQL Server, MySQL and PostgreSQL
- **2.4** OpenSharing (Databricks-to-Databricks & Databricks-to-Open) and Clean Rooms for privacy-preserving collaboration
- **2.5** Lakehouse Federation with governance across supported sources — connections, foreign catalogs, UC permissions, connection-level credentials

### 3. Data Manipulation — 12%
- **3.1** Advanced transformations — window functions, joins, aggregations in Spark SQL & PySpark
- **3.2** Modeling and querying semi-structured data with the VARIANT type (parse_json, variant_get, path extraction)
- **3.3** AI functions (ai_query and task-specific functions) for model inference in data pipelines — enrichment & classification
- **3.4** Data quality expectations in Lakeflow Pipelines — quarantine, drop or fail on bad records (warn is the default)
- **3.5** *(supporting, not an official objective)* MERGE, upserts and deduplication at scale

### 4. Monitoring and Alerting — 10%
- **4.1** System tables (billing, compute, access, lakeflow) for cost analysis, auditing and workload monitoring
- **4.2** REST API, CLI and SDK for monitoring and analyzing jobs and pipelines
- **4.3** Pipeline event logs for pipeline health and data quality
- **4.4** Lakehouse alerts — governed business metrics, data quality & anomaly signals, usage & cost, SQL warehouse/query health, audit & security events, AI agent quality, Lakeflow Job branching
- **4.5** Lakeflow Jobs UI & Jobs API for job status and performance metrics

### 5. Cost & Performance Optimization — 15%
- **5.1** UC managed tables, Predictive Optimization and Liquid Clustering to reduce maintenance overhead
- **5.2** Choosing Delta optimizations for a table access pattern — deletion vectors, Liquid Clustering, CLUSTER BY AUTO
- **5.3** Caching — Delta (disk) cache for repeated reads of the same data (Spark cache as contrast)
- **5.4** Change Data Feed — row-level changes (updates/deletes) for efficient incremental downstream processing
- **5.5** Query profile — data-skipping inefficiencies, join strategies, shuffle (spill as supporting detail)
- **5.6** Liquid Clustering vs. partitioning / Z-ORDER by table size and query pattern

### 6. Ensuring Data Security and Compliance — 8%
- **6.1** Least-privilege ACLs on Unity Catalog securables and workspace resources
- **6.2** ABAC policies with governed tags — row filters and column masks at scale
- **6.3** Anonymization & pseudonymization of confidential data — hashing, tokenization, suppression, generalization (column masks & related UC features)
- **6.4** Compliant pipelines with PII detection and masking across batch and streaming, using Unity Catalog features
- **6.5** Data purging for retention & deletion policies (GDPR right-to-erasure / right-to-be-forgotten) with Delta Lake and Unity Catalog

### 7. Data Governance — 5%
- **7.1** Unity Catalog tags and comments as metadata on securable objects for discoverability
- **7.2** Unity Catalog permission inheritance model across catalogs, schemas and objects

### 8. Debugging and Deploying — 10%
- **8.1** Diagnostics with Spark UI, cluster logs, system tables and query profiles to troubleshoot errors
- **8.2** Analyzing errors and remediating failed job runs — job repair and parameter overrides
- **8.3** Deploying resources with Declarative Automation Bundles (formerly DABs)
- **8.4** Git-based CI/CD with Databricks Git folders (formerly Repos) to deploy notebooks and code

### 9. Data Modeling — 5%
- **9.1** Scalable Delta/Iceberg table layouts — partitioning mapped to data grain, clustering aligned to relationship access patterns, balanced file sizes via compaction
- **9.2** Dimensional models — Materialized Views for pre-computed aggregation, Unity Catalog Metric Views for governed, reusable metrics

The full syllabus is also in `temario.json` / `temario.txt`; `temario.json` stores each objective word for word from the exam guide (`objetivo_guia`). The guide lists Section 1 objectives in a different order: its 10th, 11th and 12th objectives are 1.12 (compute), 1.11 (tests) and 1.10 (stateful streaming) here.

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

| Old name | Name used in the 9 Oct 2026 guide | Notes |
|---|---|---|
| Delta Live Tables (DLT) | Lakeflow Pipelines; Apache Spark™ Declarative Pipelines | Docs: Lakeflow Spark Declarative Pipelines |
| Databricks Workflows / Jobs | Lakeflow Jobs | |
| Databricks Asset Bundles (DABs) | Declarative Automation Bundles | The certification page still says "Asset Bundles" |
| `APPLY CHANGES INTO` / `apply_changes` | AUTO CDC APIs | `AUTO CDC INTO` / `create_auto_cdc_flow` |
| Delta Sharing (Databricks-to-Databricks / open sharing) | OpenSharing (D2D and Databricks-to-Open) | |
| Repos | Git folders | |
| Delta cache | Delta cache (unchanged in the guide) | Docs call it the disk cache |
| Databricks SQL alerts | Lakehouse alerts | |
| Lakehouse Monitoring | (not named in the guide) | Docs: data quality monitoring (data profiling, anomaly detection) |

## Disclaimer

This is an independent study resource. It is not affiliated with or endorsed by Databricks, and it does not contain real exam questions. Product behaviour changes often, so verify details against the [Databricks documentation](https://docs.databricks.com/).
