# Databricks notebook source
# MAGIC %md
# MAGIC # 03 · Create the monitoring views
# MAGIC
# MAGIC Creates the Unity Catalog views the **Lakebase fleet monitoring** dashboard reads. It only issues
# MAGIC `CREATE OR REPLACE VIEW`, so it is safe to re-run at any time.
# MAGIC
# MAGIC | View | Source | Grain | Used by the dashboard for |
# MAGIC |---|---|---|---|
# MAGIC | `v_lakebase_cost` | `system.billing.usage` × `system.billing.list_prices` | project × hour × cost type | Compute cost, storage cost |
# MAGIC | `v_lakebase_cost_dashboard` | `v_lakebase_cost` | project × hour × cost type, zero-filled per day | Cost tiles and charts, filterable by project and date |
# MAGIC | `v_billing_status` | `v_lakebase_cost` | one row | Billing data freshness note |
# MAGIC | `v_compute_samples` | `metrics_samples` (notebook 02) | project × sample | CU utilization, database load |
# MAGIC | `v_latency_by_op` | `query_latency` (notebook 02) | project × operation | P95 latency by operation |
# MAGIC | `cdf_commits` | `DESCRIBE HISTORY` of each CDF history table (table, rewritten each run) | table × Delta version | commit time for the CDF latency |
# MAGIC | `cdf_events` | every CDF history table (Lakebase CDF) + `cdf_commits` | replicated change | base for the CDF views |
# MAGIC | `cdf_events_window` | `cdf_events` | replicated change in the measurement window | CDF views below |
# MAGIC | `v_cdf_latency_distribution` | `cdf_events_window` | project × percentile (P0 to P100) | CDF replication latency distribution |
# MAGIC | `v_cdf_latency_by_table` | `cdf_events_window` | project × replicated table | CDF latency by table |
# MAGIC | `v_project_summary` | all of the above | project | KPI tiles and the detail table |
# MAGIC
# MAGIC **Time scope.** Cost covers everything billed since each project was created. Utilization and query
# MAGIC latency (`v_compute_samples`, `v_latency_by_op`) show the **latest load-test run**. CDF replication latency
# MAGIC covers the latest load-test run for projects that have one, and the last `cdf_lookback_days` days for the
# MAGIC others (projects registered by notebook 00).
# MAGIC
# MAGIC **Requirements.** `SELECT` on `system.billing.usage` and `system.billing.list_prices`. Billing records reach
# MAGIC the system table a few hours after the usage happens, so the cost of a brand-new project is empty at first.

# COMMAND ----------

dbutils.widgets.text("catalog", "main", "UC catalog")
dbutils.widgets.text("monitoring_schema", "lakebase_monitoring", "UC schema for monitoring tables")
dbutils.widgets.text("cdf_lookback_days", "7", "CDF latency window (days) for projects without a load test")

LOOKBACK_DAYS = int(dbutils.widgets.get("cdf_lookback_days"))
CATALOG = dbutils.widgets.get("catalog")
MON_SCHEMA = dbutils.widgets.get("monitoring_schema")
MON = f"{CATALOG}.{MON_SCHEMA}"

projects = [r.asDict() for r in spark.table(f"{MON}.projects").orderBy("project_id").collect()]
print([p["project_id"] for p in projects])

# COMMAND ----------

# MAGIC %md
# MAGIC ## Cost, from the billing system tables
# MAGIC Lakebase usage is recorded in `system.billing.usage` with `billing_origin_product = 'LAKEBASE'`:
# MAGIC
# MAGIC | `usage_type` | Unit | What it is | `product_features.lakebase` |
# MAGIC |---|---|---|---|
# MAGIC | `COMPUTE_TIME` | DBU | Compute of each endpoint, in 10-minute records | `compute_type` |
# MAGIC | `STORAGE_SPACE` | DSU | Storage of each branch, in hourly records | `storage_type` |
# MAGIC
# MAGIC Each record carries the project in `usage_metadata.project_id`. That value is the project **UID**, not the
# MAGIC project name, which is why notebook 01 stores `project_uid` in the registry. Usage is priced with
# MAGIC `system.billing.list_prices` (`pricing.effective_list.default`), so the amounts are **list price in USD**
# MAGIC and do not reflect negotiated discounts or commitments.

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE VIEW {MON}.v_lakebase_cost AS
SELECT p.project_id,
       u.usage_date,
       date_trunc('HOUR', u.usage_start_time) AS usage_hour,
       CASE u.usage_type WHEN 'COMPUTE_TIME' THEN 'Compute' WHEN 'STORAGE_SPACE' THEN 'Storage' ELSE u.usage_type END AS cost_type,
       coalesce(u.product_features.lakebase.compute_type, u.product_features.lakebase.storage_type) AS usage_detail,
       u.sku_name,
       u.usage_unit,
       CAST(sum(u.usage_quantity) AS DOUBLE) AS usage_quantity,
       CAST(sum(u.usage_quantity * lp.pricing.effective_list.default) AS DOUBLE) AS list_cost_usd
FROM system.billing.usage u
JOIN {MON}.projects p
  ON u.usage_metadata.project_id = p.project_uid AND u.workspace_id = p.workspace_id
LEFT JOIN system.billing.list_prices lp
  ON u.sku_name = lp.sku_name AND u.cloud = lp.cloud AND u.usage_unit = lp.usage_unit
 AND u.usage_end_time >= lp.price_start_time
 AND (lp.price_end_time IS NULL OR u.usage_end_time < lp.price_end_time)
WHERE u.billing_origin_product = 'LAKEBASE'
GROUP BY ALL
""")

# Cost in the shape the dashboard reads: hourly billed cost, plus one zero-cost row per project, day and cost
# type. The zero rows make every project appear with $0 for periods with no billing records, so the dashboard's
# project and date filters never produce empty tiles.
spark.sql(f"""
CREATE OR REPLACE VIEW {MON}.v_lakebase_cost_dashboard AS
WITH billed AS (
  SELECT project_id, usage_date, usage_hour, cost_type,
         sum(usage_quantity) AS usage_quantity, sum(list_cost_usd) AS list_cost_usd
  FROM {MON}.v_lakebase_cost
  GROUP BY project_id, usage_date, usage_hour, cost_type
),
bounds AS (
  SELECT p.project_id,
         least(coalesce(min(b.usage_date), to_date(p.registered_at)), current_date()) AS first_day
  FROM {MON}.projects p LEFT JOIN billed b USING (project_id)
  GROUP BY p.project_id, p.registered_at
),
zero AS (
  SELECT project_id, day AS usage_date, CAST(day AS TIMESTAMP) AS usage_hour, cost_type,
         CAST(0 AS DOUBLE) AS usage_quantity, CAST(0 AS DOUBLE) AS list_cost_usd
  FROM bounds
  LATERAL VIEW explode(sequence(first_day, current_date())) d AS day
  LATERAL VIEW explode(array('Compute', 'Storage')) t AS cost_type
)
SELECT project_id, usage_date, usage_hour, cost_type, usage_quantity, list_cost_usd,
       CASE WHEN cost_type = 'Compute' THEN list_cost_usd END AS compute_cost_usd,
       CASE WHEN cost_type = 'Storage' THEN list_cost_usd END AS storage_cost_usd
FROM (SELECT * FROM billed UNION ALL SELECT * FROM zero)
""")

# One row that says how fresh the billing data is, so an empty cost chart is never ambiguous.
spark.sql(f"""
CREATE OR REPLACE VIEW {MON}.v_billing_status AS
SELECT CASE
         WHEN count(*) = 0 THEN 'No billing records yet for these projects. Usage reaches system.billing.usage a few hours after it happens.'
         ELSE concat('Billing records available through ', date_format(max(usage_hour) + INTERVAL 1 HOUR, 'yyyy-MM-dd HH:mm'), ' UTC')
       END AS billing_status,
       count(DISTINCT project_id) AS projects_with_billing,
       coalesce(sum(list_cost_usd), 0) AS total_list_cost_usd
FROM {MON}.v_lakebase_cost
""")

display(spark.sql(f"""
SELECT project_id, cost_type, usage_unit, round(sum(usage_quantity), 4) AS usage_quantity,
       round(sum(list_cost_usd), 4) AS list_cost_usd, min(usage_hour) AS first_hour, max(usage_hour) AS last_hour
FROM {MON}.v_lakebase_cost GROUP BY ALL ORDER BY 1, 2
"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ## CDF replication latency
# MAGIC [Lakebase Change Data Feed](https://docs.databricks.com/aws/en/oltp/projects/lakebase-cdf) captures every insert, update and delete from the Postgres write-ahead
# MAGIC log and stores it as a new row in a Unity Catalog managed Delta table, **batched and flushed every ~15 seconds**.
# MAGIC Replication latency is the time from when the feed received a committed change until the Delta commit that
# MAGIC made it visible in the table.
# MAGIC
# MAGIC `cdf_events` unions every CDF history table. They come from `cdf_tables`, which notebook 00 fills with
# MAGIC every history table of every CDF configuration of the monitored projects; without it (the demo), each
# MAGIC project's `lb_orders_history` table is used. For each replicated change:
# MAGIC
# MAGIC | Column | Definition |
# MAGIC |---|---|
# MAGIC | `cdf_received_at` | The feed's `_timestamp` column: when the Postgres transaction was committed and the feed received the change, before it is processed |
# MAGIC | `commit_version` | `_metadata.row_commit_version`: the Delta version that committed the row (needs row tracking, enabled by notebook 01) |
# MAGIC | `delta_committed_at` | Commit time of that version, from `DESCRIBE HISTORY`: when the change became visible to readers |
# MAGIC | `replication_latency_s` | `delta_committed_at − cdf_received_at` |
# MAGIC
# MAGIC Commit times come from `cdf_commits`, a snapshot of `DESCRIBE HISTORY` for each table, rewritten on every run
# MAGIC of this notebook (a view cannot call `DESCRIBE HISTORY`). Only versions written by the feed
# MAGIC (`wal2delta.append`) are kept, so rows written before row tracking was enabled, which carry the backfill
# MAGIC version, have no latency. Tables you add to a CDF configuration are picked up the next time notebook 00
# MAGIC and this notebook run.

# COMMAND ----------

from pyspark.sql import functions as F

def quote(*parts):
    return ".".join(f"`{p}`" for p in parts)


registered = {p["project_id"] for p in projects}
cdf_tables = []  # (project_id, source table, history table)
if spark.catalog.tableExists(f"{MON}.cdf_tables"):  # monitoring only: every table of every CDF configuration
    for r in spark.table(f"{MON}.cdf_tables").collect():
        if r["project_id"] in registered:
            cdf_tables.append((r["project_id"], r["source_table"], quote(r["uc_catalog"], r["uc_schema"], r["history_table"]), r["history_table"]))
    # two history tables of one project can come from same-named source tables (other schemas, or _history_1):
    # label those by history table so every (project, table) pair is unique
    seen = {}
    for pid, source, _, _ in cdf_tables:
        seen[(pid, source)] = seen.get((pid, source), 0) + 1
    cdf_tables = [(pid, source if seen[(pid, source)] == 1 else hist, table) for pid, source, table, hist in cdf_tables]
else:  # the demo: the orders table notebook 01 replicates in each project
    for p in projects:
        if p["uc_schema"] and spark.catalog.tableExists(f"{p['uc_catalog']}.{p['uc_schema']}.lb_orders_history"):
            cdf_tables.append((p["project_id"], "orders", quote(p["uc_catalog"], p["uc_schema"], "lb_orders_history")))
print(f"{len(cdf_tables)} CDF history tables")


def row_tracking_enabled(table):
    props = {r["key"]: r["value"] for r in spark.sql(f"SHOW TBLPROPERTIES {table}").collect()}
    return props.get("delta.enableRowTracking") == "true"


# Delta commit time of every version the feed wrote
commits = spark.createDataFrame([], "project_id string, table_name string, version long, committed_at timestamp")
for pid, source, table in cdf_tables:
    commits = commits.unionByName(
        spark.sql(f"DESCRIBE HISTORY {table}")
        .where("operation = 'wal2delta.append'")
        .select(
            F.lit(pid).alias("project_id"),
            F.lit(source).alias("table_name"),
            F.col("version").cast("long"),
            F.col("timestamp").alias("committed_at"),
        )
    )
commits.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{MON}.cdf_commits")

selects = []
for pid, source, table in cdf_tables:
    version = "_metadata.row_commit_version" if row_tracking_enabled(table) else "CAST(NULL AS BIGINT)"
    if version.startswith("CAST"):
        print(f"{table}: row tracking is off, so its changes have no latency. Re-run notebook 00 (or 01) to enable it.")
    selects.append(f"""
    SELECT '{pid}' AS project_id, '{source}' AS table_name, _pg_change_type AS change_type, CAST(_pg_lsn AS STRING) AS pg_lsn,
           to_timestamp(concat(date_format(_timestamp, "yyyy-MM-dd'T'HH:mm:ss.SSSSSS"), 'Z')) AS cdf_received_at,
           {version} AS commit_version
    FROM {table}""")

if not selects:  # no project has the CDF table: keep the view (the dashboard reads it) but empty
    selects.append("""
    SELECT CAST(NULL AS STRING) AS project_id, CAST(NULL AS STRING) AS table_name, CAST(NULL AS STRING) AS change_type,
           CAST(NULL AS STRING) AS pg_lsn, CAST(NULL AS TIMESTAMP) AS cdf_received_at,
           CAST(NULL AS BIGINT) AS commit_version
    WHERE false""")

spark.sql(f"""
CREATE OR REPLACE VIEW {MON}.cdf_events AS
SELECT e.project_id, e.table_name, e.change_type, e.pg_lsn, e.cdf_received_at, e.commit_version,
       c.committed_at AS delta_committed_at,
       (unix_micros(c.committed_at) - unix_micros(e.cdf_received_at)) / 1e6 AS replication_latency_s
FROM ({' UNION ALL '.join(selects)}) e
LEFT JOIN {MON}.cdf_commits c
  ON c.project_id = e.project_id AND c.table_name = e.table_name AND c.version = e.commit_version
""")

display(spark.sql(f"""
SELECT project_id, table_name, change_type, count(*) AS events, count(replication_latency_s) AS events_with_latency,
       round(percentile_approx(replication_latency_s, 0.50), 2) AS p50_latency_s,
       round(percentile_approx(replication_latency_s, 0.95), 2) AS p95_latency_s,
       round(max(replication_latency_s), 2) AS max_latency_s
FROM {MON}.cdf_events GROUP BY ALL ORDER BY 1, 2
"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Performance views (latest load-test run)
# MAGIC `cu_utilization` is the **database load divided by the vCPUs allocated to the compute**, capped at 100%.
# MAGIC Database load is the rate of change of `pg_stat_database.active_time`: seconds of statement execution per
# MAGIC second of wall clock, i.e. the average number of busy sessions.

# COMMAND ----------

LATEST = f"(SELECT max(run_id) FROM {MON}.metrics_samples)"

# CDF changes with a latency, in the measurement window: the latest load-test run of the project when it has
# one, otherwise the last LOOKBACK_DAYS days (projects registered by notebook 00 have no load test)
spark.sql(f"""
CREATE OR REPLACE VIEW {MON}.cdf_events_window AS
SELECT e.*
FROM {MON}.cdf_events e
LEFT JOIN (
  SELECT project_id, min(sampled_at) AS run_started_at
  FROM {MON}.metrics_samples WHERE run_id = {LATEST} GROUP BY project_id
) r USING (project_id)
WHERE e.replication_latency_s IS NOT NULL
  AND e.cdf_received_at >= coalesce(r.run_started_at, current_timestamp() - INTERVAL {LOOKBACK_DAYS} DAYS)
""")

spark.sql(f"""
CREATE OR REPLACE VIEW {MON}.v_compute_samples AS
WITH s AS (
  SELECT m.*, p.min_cu, p.max_cu,
         lag(m.sampled_at)     OVER (PARTITION BY m.project_id ORDER BY m.sampled_at) AS prev_ts,
         lag(m.active_time_ms) OVER (PARTITION BY m.project_id ORDER BY m.sampled_at) AS prev_active_ms
  FROM {MON}.metrics_samples m
  JOIN {MON}.projects p USING (project_id)
  WHERE m.run_id = {LATEST}
),
d AS (
  SELECT *, (unix_micros(sampled_at) - unix_micros(prev_ts)) / 1e6 AS interval_s
  FROM s WHERE prev_ts IS NOT NULL
)
SELECT run_id, project_id, sampled_at,
       -- 10-second bucket shared by all projects, so their series line up on the same x values in charts
       timestamp_seconds(floor(unix_seconds(sampled_at) / 10) * 10) AS ts,
       num_cpus AS allocated_vcpu, min_cu, max_cu,
       (active_time_ms - prev_active_ms) / 1000 / interval_s AS db_load,
       least(1.0, (active_time_ms - prev_active_ms) / 1000 / interval_s / num_cpus) AS cu_utilization,
       storage_bytes / power(1024, 3) AS storage_gb,
       cdf_lag_bytes / power(1024, 2) AS cdf_lag_mb,
       connections, cdf_status
FROM d
""")

spark.sql(f"""
CREATE OR REPLACE VIEW {MON}.v_latency_by_op AS
SELECT run_id, project_id, phase, op, count(*) AS operations, sum(rows) AS rows,
       percentile_approx(latency_ms, 0.50) AS p50_ms,
       percentile_approx(latency_ms, 0.95) AS p95_ms,
       percentile_approx(latency_ms, 0.99) AS p99_ms,
       max(latency_ms) AS max_ms
FROM {MON}.query_latency
WHERE run_id = {LATEST}
GROUP BY ALL
""")

# Latency distribution per project as 101 quantile points (P0, P1, ... P100). A box plot over these points
# shows the true median, quartiles and range without sending hundreds of thousands of rows to the dashboard.
QUANTILES = ", ".join(f"{i / 100:.2f}" for i in range(101))  # 0.00, 0.01, ... 1.00

spark.sql(f"""
CREATE OR REPLACE VIEW {MON}.v_cdf_latency_distribution AS
SELECT project_id, pct AS percentile, latency_s AS replication_latency_s
FROM (
  SELECT project_id,
         percentile_approx(replication_latency_s, array({QUANTILES}), 10000) AS quantiles
  FROM {MON}.cdf_events_window
  GROUP BY project_id
)
LATERAL VIEW posexplode(quantiles) q AS pct, latency_s
""")

spark.sql(f"""
CREATE OR REPLACE VIEW {MON}.v_cdf_latency_by_table AS
SELECT project_id, table_name, count(*) AS cdf_events,
       percentile_approx(replication_latency_s, 0.50) AS p50_latency_s,
       percentile_approx(replication_latency_s, 0.95) AS p95_latency_s,
       percentile_approx(replication_latency_s, 0.99) AS p99_latency_s,
       max(replication_latency_s) AS max_latency_s,
       max(cdf_received_at) AS last_change_at
FROM {MON}.cdf_events_window
GROUP BY project_id, table_name
""")

spark.sql(f"""
CREATE OR REPLACE VIEW {MON}.v_project_summary AS
WITH compute AS (
  SELECT project_id, max(run_id) AS run_id, max(max_cu) AS max_cu, max(allocated_vcpu) AS peak_allocated_vcpu,
         avg(cu_utilization) AS avg_cu_utilization, max(cu_utilization) AS peak_cu_utilization,
         max(db_load) AS peak_db_load,
         max_by(storage_gb, sampled_at) AS storage_gb,
         max(cdf_lag_mb) AS peak_cdf_lag_mb
  FROM {MON}.v_compute_samples GROUP BY project_id
),
lat AS (
  SELECT project_id,
         percentile_approx(CASE WHEN phase = 'read' THEN latency_ms END, 0.95) AS p95_read_ms,
         percentile_approx(CASE WHEN op = 'update_row' THEN latency_ms END, 0.95) AS p95_update_ms,
         percentile_approx(CASE WHEN op = 'insert_batch' THEN latency_ms END, 0.95) AS p95_insert_batch_ms,
         sum(CASE WHEN op = 'insert_batch' THEN rows END) AS rows_ingested,
         count(*) AS operations
  FROM {MON}.query_latency WHERE run_id = {LATEST} GROUP BY project_id
),
cdf AS (
  SELECT project_id, count(*) AS cdf_events,
         percentile_approx(replication_latency_s, 0.50) AS p50_cdf_latency_s,
         percentile_approx(replication_latency_s, 0.95) AS p95_cdf_latency_s,
         max(replication_latency_s) AS max_cdf_latency_s
  FROM {MON}.cdf_events_window
  GROUP BY project_id
),
cost AS (
  SELECT project_id,
         sum(CASE WHEN cost_type = 'Compute' THEN list_cost_usd END) AS compute_cost_usd,
         sum(CASE WHEN cost_type = 'Storage' THEN list_cost_usd END) AS storage_cost_usd,
         sum(CASE WHEN cost_type = 'Compute' THEN usage_quantity END) AS compute_dbus,
         sum(CASE WHEN cost_type = 'Storage' THEN usage_quantity END) AS storage_dsus,
         max(usage_hour) AS billed_through
  FROM {MON}.v_lakebase_cost GROUP BY project_id
)
SELECT p.project_id, c.run_id, p.min_cu, p.max_cu,
       -- 0 means nothing has been billed yet; v_billing_status says how fresh the billing data is
       coalesce(b.compute_cost_usd, 0) AS compute_cost_usd, coalesce(b.storage_cost_usd, 0) AS storage_cost_usd,
       coalesce(b.compute_dbus, 0) AS compute_dbus, coalesce(b.storage_dsus, 0) AS storage_dsus, b.billed_through,
       c.avg_cu_utilization, c.peak_cu_utilization, c.peak_db_load, c.peak_allocated_vcpu, c.storage_gb, c.peak_cdf_lag_mb,
       l.p95_read_ms, l.p95_update_ms, l.p95_insert_batch_ms, l.rows_ingested, l.operations,
       f.cdf_events, f.p50_cdf_latency_s, f.p95_cdf_latency_s, f.max_cdf_latency_s
FROM {MON}.projects p
LEFT JOIN compute c USING (project_id)
LEFT JOIN lat l USING (project_id)
LEFT JOIN cdf f USING (project_id)
LEFT JOIN cost b USING (project_id)
""")

display(spark.table(f"{MON}.v_project_summary").orderBy("project_id"))

# COMMAND ----------

import json

VIEWS = ["v_lakebase_cost", "v_lakebase_cost_dashboard", "v_billing_status", "cdf_commits", "cdf_events", "cdf_events_window", "v_compute_samples", "v_latency_by_op", "v_cdf_latency_distribution", "v_cdf_latency_by_table", "v_project_summary"]
row_counts = {v: spark.table(f"{MON}.{v}").count() for v in VIEWS}
print(row_counts)
dbutils.notebook.exit(json.dumps(row_counts))
