# Databricks notebook source
# MAGIC %md
# MAGIC # 00 · Register existing Lakebase projects (monitoring only)
# MAGIC
# MAGIC Use this notebook instead of notebooks 01 and 02 when you already run Lakebase Autoscaling projects
# MAGIC and only want the monitoring views and dashboard. It is **read-only on Lakebase**: it reads project
# MAGIC metadata and CDF configurations through the Lakebase API, never connects to Postgres, and creates
# MAGIC nothing in your projects.
# MAGIC
# MAGIC | Step | What it does |
# MAGIC |---|---|
# MAGIC | 1 | Resolve the projects to monitor: the ids in `existing_projects`, or every project in the workspace when it is `*` |
# MAGIC | 2 | Write the project registry to `<catalog>.<monitoring_schema>.projects`, the same table notebook 01 writes. It stores each project's `project_uid`, the key `system.billing.usage` uses in `usage_metadata.project_id` |
# MAGIC | 3 | Create the empty load-test tables (`query_latency`, `metrics_samples`) if they do not exist yet, so notebook 03 can create every view |
# MAGIC | 4 | Find every [Lakebase Change Data Feed](https://docs.databricks.com/aws/en/oltp/projects/lakebase-cdf) (CDF) configuration of every branch and database, and every history table it writes in Unity Catalog. Write them to `<catalog>.<monitoring_schema>.cdf_tables`, so notebook 03 measures replication latency for all of them |
# MAGIC
# MAGIC Re-running it replaces both registries with the current projects and CDF tables, so a table you add
# MAGIC to a CDF configuration shows up on the dashboard after the next run.
# MAGIC
# MAGIC **Row tracking.** Replication latency is measured up to the Delta commit of each change, which needs
# MAGIC `delta.enableRowTracking` on the history table. With `enable_row_tracking = true` (the default) step 4
# MAGIC turns it on for history tables that do not have it; the feed keeps writing normally. Only changes
# MAGIC written after it is on get a latency. Set it to `false` to leave your tables untouched; tables without
# MAGIC row tracking are still listed but show no latency.

# COMMAND ----------

dbutils.widgets.text("catalog", "main", "UC catalog")
dbutils.widgets.text("monitoring_schema", "lakebase_monitoring", "UC schema for monitoring tables")
dbutils.widgets.text("existing_projects", "*", "Project ids, separated by spaces or commas, or * for all")
dbutils.widgets.dropdown("enable_row_tracking", "true", ["true", "false"], "Enable row tracking on CDF history tables")

CATALOG = dbutils.widgets.get("catalog")
MON_SCHEMA = dbutils.widgets.get("monitoring_schema")
MON = f"{CATALOG}.{MON_SCHEMA}"
EXISTING = dbutils.widgets.get("existing_projects").strip()
ENABLE_ROW_TRACKING = dbutils.widgets.get("enable_row_tracking").strip().lower() == "true"

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1 · Resolve the projects
# MAGIC The Lakebase REST API is called directly (`/api/2.0/postgres/...`), as in notebook 01.

# COMMAND ----------

import re
from datetime import datetime, timezone

from databricks.sdk import WorkspaceClient
from databricks.sdk.errors import DatabricksError

w = WorkspaceClient()
API = "/api/2.0/postgres"
WORKSPACE_ID = str(w.get_workspace_id())


def api(method, path, **kw):
    return w.api_client.do(method, f"{API}/{path}", **kw)


def list_all(path, key):
    items, token = [], None
    while True:
        resp = api("GET", path, query={"page_token": token} if token else None)
        items += resp.get(key, [])
        token = resp.get("next_page_token")
        if not token:
            return items


def project_id_of(project):
    return project["name"].split("/", 1)[1]


if EXISTING in ("", "*"):
    projects = list_all("projects", "projects")
else:
    # ids separated by spaces or commas (the CLI's --var splits on commas, so spaces are easier to pass)
    projects = [api("GET", f"projects/{pid}") for pid in re.split(r"[\s,]+", EXISTING) if pid]

if not projects:
    raise ValueError("No Lakebase projects found. Set existing_projects to your project ids, or check that the job identity can see them.")
print([project_id_of(p) for p in projects])

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2 · Project registry
# MAGIC Cost only needs `project_uid` and `workspace_id`. The read-write endpoint of the default branch is
# MAGIC recorded too (host and autoscaling limits) when it can be found; it is left empty otherwise.

# COMMAND ----------


def default_endpoint(project_id):
    """Read-write endpoint of the project's default branch, or None."""
    try:
        branches = list_all(f"projects/{project_id}/branches", "branches")
        branch = next((b for b in branches if (b.get("status") or {}).get("default")), None)
        branch = branch or next((b for b in branches if b["name"].endswith("/branches/production")), None)
        if branch is None:
            return None
        eps = list_all(f"{branch['name']}/endpoints", "endpoints")
        return next((e for e in eps if e["status"]["endpoint_type"] == "ENDPOINT_TYPE_READ_WRITE"), None)
    except (DatabricksError, KeyError) as e:
        print(f"{project_id}: no endpoint details ({e})")
        return None


rows = []
for p in projects:
    pid = project_id_of(p)
    ep = default_endpoint(pid)
    st = (ep or {}).get("status", {})
    rows.append(
        (
            pid,
            p["uid"],
            WORKSPACE_ID,
            (ep or {}).get("name"),
            (ep or {}).get("uid"),
            (st.get("hosts") or {}).get("host"),
            None,  # database_name: not needed for monitoring only
            None,  # uc_catalog / uc_schema: only set for projects with this repo's CDF table (notebook 01)
            None,
            float(st["autoscaling_limit_min_cu"]) if "autoscaling_limit_min_cu" in st else None,
            float(st["autoscaling_limit_max_cu"]) if "autoscaling_limit_max_cu" in st else None,
            datetime.now(timezone.utc),
        )
    )

schema = (
    "project_id string, project_uid string, workspace_id string, endpoint_name string, endpoint_uid string, "
    "host string, database_name string, "
    "uc_catalog string, uc_schema string, min_cu double, max_cu double, registered_at timestamp"
)
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {MON}")
(
    spark.createDataFrame(rows, schema)
    .write.mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(f"{MON}.projects")
)
display(spark.table(f"{MON}.projects"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3 · Load-test tables
# MAGIC Notebook 03 also creates the performance views, which read the load-test tables. Without a load test
# MAGIC they stay empty, so the utilization, latency and CDF sections of the dashboard show no data.

# COMMAND ----------

spark.sql(f"""CREATE TABLE IF NOT EXISTS {MON}.query_latency (
  run_id string, project_id string, phase string, op string, started_at timestamp, latency_ms double, rows int)""")
spark.sql(f"""CREATE TABLE IF NOT EXISTS {MON}.metrics_samples (
  run_id string, project_id string, sampled_at timestamp, num_cpus double, storage_bytes long, db_size_bytes long,
  connections int, xact_commit long, active_time_ms double, cdf_lag_bytes double, cdf_status string)""")
print(f"Registered {len(rows)} projects in {MON}.projects")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4 · CDF tables
# MAGIC Each CDF configuration belongs to one database of one branch and replicates one Postgres schema
# MAGIC (`postgres_schema`) into one Unity Catalog schema (`catalog`.`schema`). The feed writes one history table
# MAGIC per replicated Postgres table, named `lb_<table>_history` (`_history_1` and so on on a name clash), with the columns `_pg_change_type`, `_pg_lsn` and
# MAGIC `_timestamp`. Every table in the target schema that matches that shape is registered.

# COMMAND ----------

import re

CDF_COLUMNS = {"_pg_change_type", "_pg_lsn", "_timestamp"}
HISTORY_NAME = re.compile(r"^lb_(.+?)_history(?:_\d+)?$")  # _1, _2... when two source tables map to one name


def quote(*parts):
    return ".".join(f"`{p}`" for p in parts)


def cdf_configs(project_id):
    """Every CDF configuration of every branch and database of the project."""
    found = []
    for branch in list_all(f"projects/{project_id}/branches", "branches"):
        try:
            databases = list_all(f"{branch['name']}/databases", "databases")
        except DatabricksError as e:
            print(f"{branch['name']}: cannot list databases ({e})")
            continue
        for db in databases:
            try:
                configs = list_all(f"{db['name']}/cdf-configs", "cdf_configs")
            except DatabricksError as e:  # e.g. a configuration whose target catalog was dropped
                print(f"{db['name']}: cannot read CDF configurations ({e})")
                continue
            for c in configs:
                found.append((branch, db, c))
    return found


def history_tables(catalog, schema):
    try:
        names = [r["tableName"] for r in spark.sql(f"SHOW TABLES IN {quote(catalog, schema)}").collect()]
    except Exception as e:  # schema missing or not visible to the job identity
        print(f"{catalog}.{schema}: cannot list tables ({e})")
        return []
    tables = []
    for name in names:
        m = HISTORY_NAME.match(name)
        if m and CDF_COLUMNS <= set(spark.table(quote(catalog, schema, name)).columns):
            tables.append((name, m.group(1)))
    return tables


def row_tracking(table):
    props = {r["key"]: r["value"] for r in spark.sql(f"SHOW TBLPROPERTIES {table}").collect()}
    if props.get("delta.enableRowTracking") == "true":
        return True, "already enabled"
    if not ENABLE_ROW_TRACKING:
        return False, "off (enable_row_tracking = false)"
    try:
        spark.sql(f"ALTER TABLE {table} SET TBLPROPERTIES ('delta.enableRowTracking' = 'true')")
        return True, "enabled"
    except Exception as e:  # e.g. no MODIFY on the table
        return False, f"could not enable ({str(e).splitlines()[0]})"


cdf_rows = []
for p in projects:
    pid = project_id_of(p)
    for branch, db, cfg in cdf_configs(pid):
        for name, source in history_tables(cfg["catalog"], cfg["schema"]):
            tracked, note = row_tracking(quote(cfg["catalog"], cfg["schema"], name))
            print(f"{pid} {cfg['catalog']}.{cfg['schema']}.{name}: row tracking {note}")
            cdf_rows.append(
                (
                    pid,
                    branch["name"].rsplit("/", 1)[1],
                    (db.get("status") or {}).get("postgres_database") or db["name"].rsplit("/", 1)[1],
                    cfg.get("postgres_schema"),
                    source,
                    cfg["name"],
                    cfg["catalog"],
                    cfg["schema"],
                    name,
                    tracked,
                    datetime.now(timezone.utc),
                )
            )

(
    spark.createDataFrame(
        cdf_rows,
        "project_id string, branch string, postgres_database string, postgres_schema string, source_table string, "
        "cdf_config string, uc_catalog string, uc_schema string, history_table string, row_tracking boolean, "
        "registered_at timestamp",
    )
    .write.mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(f"{MON}.cdf_tables")
)
display(spark.table(f"{MON}.cdf_tables"))
print(f"Registered {len(cdf_rows)} CDF history tables in {MON}.cdf_tables")
