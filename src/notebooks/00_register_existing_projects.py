# Databricks notebook source
# MAGIC %md
# MAGIC # 00 · Register existing Lakebase projects (monitoring only)
# MAGIC
# MAGIC Use this notebook instead of notebooks 01 and 02 when you already run Lakebase Autoscaling projects
# MAGIC and only want the monitoring views and dashboard. It is **read-only on Lakebase**: it reads project
# MAGIC metadata through the Lakebase API, never connects to Postgres, and creates nothing in your projects.
# MAGIC
# MAGIC | Step | What it does |
# MAGIC |---|---|
# MAGIC | 1 | Resolve the projects to monitor: the ids in `existing_projects`, or every project in the workspace when it is `*` |
# MAGIC | 2 | Write the project registry to `<catalog>.<monitoring_schema>.projects`, the same table notebook 01 writes. It stores each project's `project_uid`, the key `system.billing.usage` uses in `usage_metadata.project_id` |
# MAGIC | 3 | Create the empty load-test tables (`query_latency`, `metrics_samples`) if they do not exist yet, so notebook 03 can create every view |
# MAGIC
# MAGIC Re-running it replaces the registry with the current list of projects.

# COMMAND ----------

dbutils.widgets.text("catalog", "main", "UC catalog")
dbutils.widgets.text("monitoring_schema", "lakebase_monitoring", "UC schema for monitoring tables")
dbutils.widgets.text("existing_projects", "*", "Project ids, comma-separated, or * for all")

CATALOG = dbutils.widgets.get("catalog")
MON_SCHEMA = dbutils.widgets.get("monitoring_schema")
MON = f"{CATALOG}.{MON_SCHEMA}"
EXISTING = dbutils.widgets.get("existing_projects").strip()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1 · Resolve the projects
# MAGIC The Lakebase REST API is called directly (`/api/2.0/postgres/...`), as in notebook 01.

# COMMAND ----------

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
    projects = [api("GET", f"projects/{pid.strip()}") for pid in EXISTING.split(",") if pid.strip()]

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
