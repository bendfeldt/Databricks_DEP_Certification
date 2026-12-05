# Domain 7 — Data Governance (5%)

> Official training named in the exam guide: instructor-led *Advanced Data Engineering with Databricks*; self-paced *Databricks Data Privacy*. Courses are in [Databricks Academy](https://academy.databricks.com). See also the [AI Prep Guide](https://www.databricks.com/sites/default/files/2026-06/ai-prep-guide-any-databricks-certification.pdf) and practise hands-on in [Databricks Free Edition](https://www.databricks.com/learn/free-edition).

## 7.1 Tags and comments

```sql
COMMENT ON TABLE sales.gold.orders IS 'One row per order line; refreshed hourly';
ALTER TABLE sales.gold.orders ALTER COLUMN net_amount COMMENT 'Amount after discounts, EUR';
ALTER TABLE sales.gold.orders SET TAGS ('domain' = 'sales', 'tier' = 'gold');
ALTER TABLE sales.gold.orders ALTER COLUMN email SET TAGS ('pii' = 'email');
ALTER TABLE sales.gold.orders UNSET TAGS ('tier');

SELECT * FROM main.information_schema.column_tags WHERE tag_name = 'pii';
-- also: catalog_tags, schema_tags, table_tags, volume_tags
```

- Comments and tags power **Catalog Explorer search** and discovery. **AI-generated comments** suggest descriptions that owners review.
- Tags can be set on catalogs, schemas, tables, views, volumes, columns, and more. **Governed tags** restrict allowed values and who can assign them, which makes them usable for ABAC.

## 7.2 Permission inheritance

```text
metastore
 └── catalog      GRANT on catalog  → inherited by all current AND future schemas/objects
      └── schema   GRANT on schema   → inherited by all current AND future tables/views/volumes/functions
           └── table / view / volume / function
```

- To read a table you need `USE CATALOG` + `USE SCHEMA` on the parents + `SELECT` on the table (or inherited from above).
- Owners have all privileges on their objects and can grant them. Transfer ownership to groups (`ALTER TABLE t OWNER TO data_eng`).
- `MANAGE` lets a principal manage grants without owning the object. `ALL PRIVILEGES` does not include `MANAGE`.
- `BROWSE` lets users discover metadata without reading data.
- Check effective access: `SHOW GRANTS ON TABLE t`, `SHOW GRANTS \`user@x\` ON SCHEMA s`.
