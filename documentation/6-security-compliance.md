# Domain 6 — Ensuring Data Security and Compliance (8%)

> Official training named in the exam guide: instructor-led *Advanced Data Engineering with Databricks*; self-paced *Databricks Data Privacy*. Courses are in [Databricks Academy](https://academy.databricks.com). See also the [AI Prep Guide](https://www.databricks.com/sites/default/files/2026-06/ai-prep-guide-any-databricks-certification.pdf) and practise hands-on in [Databricks Free Edition](https://www.databricks.com/learn/free-edition).

## 6.1 Least-privilege access control

| Need | Grant |
|---|---|
| Read all tables of one schema | `USE CATALOG` on catalog + `USE SCHEMA`, `SELECT` on schema |
| Write to a table | + `MODIFY` |
| Create tables | + `CREATE TABLE` on schema |
| Call a function | `EXECUTE` |
| Read/write files in a volume | `READ VOLUME` / `WRITE VOLUME` |
| See metadata only | `BROWSE` |
| Manage grants without ownership | `MANAGE` |

- Grant to **groups**, not individuals. Run production jobs as **service principals** (`run_as`).
- Workspace object ACLs:
  - Jobs: `CAN VIEW` < `CAN MANAGE RUN` (run/cancel) < `CAN EDIT` (edit settings) < `CAN MANAGE`, plus `IS OWNER`.
  - Clusters: `CAN ATTACH TO` < `CAN RESTART` < `CAN MANAGE`.
  - Notebooks/folders: `CAN READ` < `CAN RUN` < `CAN EDIT` < `CAN MANAGE`.
- Secrets: `dbutils.secrets.get(scope, key)` (redacted in output); secret ACLs `READ`/`WRITE`/`MANAGE`.

## 6.2 ABAC with governed tags

- **Governed tags**: account-level tag definitions with allowed values and controlled assignment, so they are a trustworthy policy input.
- **ABAC policies** (catalog/schema level) apply a **row filter** or **column mask** UDF to every table/column that matches a tag condition, **including future tables**.
- Grants decide *whether* you can read; policies decide *what* you see. Policies can exclude principals (e.g. `privacy_admins`).

```sql
CREATE FUNCTION gov.sec.mask_email(e STRING) RETURN '***@' || split_part(e, '@', 2);
-- ABAC policy: mask every column tagged pii=email in catalog `main`
CREATE POLICY mask_emails ON CATALOG main
  COLUMN MASK gov.sec.mask_email
  TO `account users` EXCEPT `privacy_admins`
  FOR TABLES
  MATCH COLUMNS has_tag_value('pii', 'email') AS c ON COLUMN c;
```

Per-table alternative (doesn't scale): `ALTER TABLE t SET ROW FILTER f ON (region)`, `ALTER TABLE t ALTER COLUMN ssn SET MASK m`.

## 6.3 Anonymization vs pseudonymization

| Technique | Example | Re-identifiable? | Joinable? |
|---|---|---|---|
| Keyed hashing | `sha2(concat(lower(email), secret_salt), 256)` | Not directly (pseudonymous) | Yes (deterministic) |
| Tokenization | Random token + mapping in a secured vault table | Yes, by authorized users via the vault | Yes |
| Suppression | Drop/NULL the value or record | No | No |
| Generalization | Age → 30–39, ZIP → first 3 digits | Lower risk | Coarse |
| Masking | `'***-**-' || right(ssn, 4)` via column mask | Depends on the viewer | — |

Pseudonymized data is still personal data under GDPR; anonymized data is not.

## 6.4 Compliant pipelines (batch and streaming)

- **Detect**: Unity Catalog data classification scans tables and tags sensitive columns. Combine it with ABAC so new PII is masked automatically.
- **Transform**: redact free text in the flow (`ai_mask`, regex), hash/tokenize identifiers when building Silver. This works the same in streaming and batch code.
- **Restrict**: Bronze is readable only by the pipeline service principal and data stewards; Gold carries no direct identifiers; masks/ABAC cover what remains.
- **Audit**: `system.access.audit`, lineage tables.


- **Data Classification** (UC, serverless, LLM-assisted): enable per catalog (owner or `MANAGE`); background job scans **incrementally** so new tables/data are classified automatically. Results in `system.data_classification.results` (includes sample values; account admin only by default).
- **Automatic tagging** applies system governed tags `class.*` (e.g. `class.email_address`) to all existing and future detections; first backfill within ~24 h. Needs `USE CATALOG`, `APPLY TAG` on catalog + `ASSIGN` on the tag. View columns aren't auto-tagged by default.
- Pair with ABAC: policy condition `has_tag('class.email_address') OR has_tag('class.phone_number')` → mask every detected PII column, including future ones.
Source: https://docs.databricks.com/aws/en/data-governance/unity-catalog/data-classification

## 6.5 Purging (retention, right to erasure)

```sql
DELETE FROM silver.customers WHERE customer_id = 42;   -- logical delete
REORG TABLE silver.customers APPLY (PURGE);             -- rewrite files with deletion vectors
VACUUM silver.customers;                                -- physically remove files older than retention
```

- Retention: `delta.deletedFileRetentionDuration` (default 7 days) is how long removed files stay for time travel. Databricks recommends ≥ 7 days; VACUUM with a shorter retention requires disabling `spark.databricks.delta.retentionDurationCheck.enabled`. `delta.logRetentionDuration` governs log history.
- Propagate deletes to **every derived table**: use CDF or a deletion-request table plus `MERGE … WHEN MATCHED THEN DELETE`, then VACUUM each one.
- Streams reading tables that receive deletes: `skipChangeCommits` (then handle deletes downstream explicitly).
- **Crypto-shredding**: with tokenization, delete the customer's vault mapping (and VACUUM it). Downstream tokens can no longer be re-identified.
