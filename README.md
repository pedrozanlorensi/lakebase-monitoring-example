# Lakebase Monitoring Example

## Already running Lakebase? Monitor your existing projects

If you already have Lakebase Autoscaling projects and only want the monitoring views and dashboard, use the
`lakebase_monitoring_existing` job instead of the full demo. It is read-only on Lakebase: it reads your
projects' metadata and CDF configurations through the Lakebase API, never connects to Postgres, and does not
create projects, tables, CDF configurations or test data.

```bash
databricks bundle deploy \
  --var catalog=<catalog> \
  --var monitoring_schema=<schema> \
  --var warehouse_id=<sql-warehouse-id> \
  --var "existing_projects=<project-id-1> <project-id-2>"

databricks bundle run lakebase_monitoring_existing \
  --var catalog=<catalog> \
  --var monitoring_schema=<schema> \
  --var warehouse_id=<sql-warehouse-id> \
  --var "existing_projects=<project-id-1> <project-id-2>"
```

Separate the project ids with spaces (the CLI splits `--var` values on commas). Leave out `existing_projects` (or set it to `*`) to monitor every project the job can see in the workspace. Pass the same variables to `deploy` and `run`: the job keeps the values of the last deploy.
Then open the **Lakebase fleet monitoring** dashboard.

| | |
| --- | --- |
| **What you get** | Storage cost and compute cost per project, from `system.billing`, and CDF replication latency for every table your CDF configurations replicate, per project and per table, with the project and billing date filters |
| **What stays empty** | CU utilization and P95 query latency. In this repo they are measured by the load test, so they only exist for the demo projects |
| **What it writes** | To `<catalog>.<schema>`: the `projects` and `cdf_tables` registries, two empty load-test tables and the monitoring views. Use a schema of its own, because the job replaces both registries. It also turns on Delta row tracking on CDF history tables that do not have it (see below) |
| **When to re-run** | To refresh CDF replication latency, and when you add projects or CDF tables. Cost is a view over the system tables, so it stays current on its own. Each run ends by refreshing the dashboard, so it shows the new numbers right away. The job has an hourly schedule, paused by default (see [Refreshing the dashboard](#refreshing-the-dashboard)) |
| **Needs** | `SELECT` on `system.billing.usage` and `system.billing.list_prices`, permission to view the projects, `SELECT` on the CDF history tables (`MODIFY` to turn on row tracking), a SQL warehouse, serverless compute, and Databricks CLI 0.281.0 or later |

### CDF replication latency on your own tables

The job lists every CDF configuration of every branch and database of the monitored projects, and every
history table (`lb_<table>_history`) each one writes in Unity Catalog. Replication latency is the time from
when the feed received a committed change (`_timestamp`) to the Delta commit that made it visible. It covers
the last 7 days of changes; change it with `--var cdf_lookback_days=<days>`.

- **Adding a table.** CDF replicates every current and future table of the Postgres schema it is configured
  for. A new table syncs once it has `REPLICA IDENTITY FULL` and at least one row (see
  [Lakebase Change Data Feed](https://docs.databricks.com/aws/en/oltp/projects/lakebase-cdf)). Then re-run the
  job, or let the schedule do it, and the table appears in the dashboard's *CDF replication latency by table*
  section. Tables in a new schema need a new CDF configuration first; the job finds it on its next run.
- **Row tracking.** Measuring up to the Delta commit needs `delta.enableRowTracking` on the history table. The
  job turns it on where it is off; the feed keeps writing normally, and only changes written after that get a
  latency. To leave your tables untouched, deploy and run with `--var enable_row_tracking=false`; tables without
  row tracking are listed but show no latency.

### Refreshing the dashboard

Cost is always current: it is a view over the billing system tables, so opening or refreshing the dashboard is
enough. Everything else updates when the job runs. Each run picks up new projects and CDF tables, refreshes
CDF replication latency, and ends by refreshing the dashboard. There are two ways to run it.

**On demand.** Run the job again with the same variables, or open the job in **Jobs & Pipelines** and click
**Run now**:

```bash
databricks bundle run lakebase_monitoring_existing \
  --var catalog=<catalog> \
  --var monitoring_schema=<schema> \
  --var warehouse_id=<sql-warehouse-id> \
  --var "existing_projects=<project-id-1> <project-id-2>"
```

**Every hour.** The job has an hourly schedule that is paused by default. Turn it on by deploying again with
`refresh_schedule=UNPAUSED`:

```bash
databricks bundle deploy \
  --var catalog=<catalog> \
  --var monitoring_schema=<schema> \
  --var warehouse_id=<sql-warehouse-id> \
  --var "existing_projects=<project-id-1> <project-id-2>" \
  --var refresh_schedule=UNPAUSED
```

Deploy with `refresh_schedule=PAUSED` to turn it off again. To run it more or less often, change
`quartz_cron_expression` in [`resources/lakebase_monitoring_existing.job.yml`](resources/lakebase_monitoring_existing.job.yml) and deploy again.
Pass the same variables on every deploy: the scheduled runs use the values from the last deploy.

`bundle deploy` also deploys the demo job (`lakebase_monitoring`), but it does nothing until you run it. To
remove everything, run `databricks bundle destroy` with the same variables and drop `<catalog>.<schema>`.
Nothing needs to be deleted in Lakebase.

## The full demo

**How do you monitor many Lakebase projects from one place?** A team that runs one Lakebase project can
open its Monitoring page. A platform team that runs five, or fifty, needs the same five answers for the
whole fleet, side by side: *what does storage cost, what does compute cost, how busy is each compute, how
fast are queries, and how far behind is change data feed replication?*

This repo is one Databricks build that answers them. It creates a small fleet of Lakebase Autoscaling
projects with [Lakebase Change Data Feed](https://docs.databricks.com/aws/en/oltp/projects/lakebase-cdf) (CDF) enabled, runs a write and read load test against all of
them, and puts the five metrics on a single AI/BI dashboard. Cost comes from the billing system tables;
nothing is estimated. All data is synthetic and generated by the load test; no customer data is used.

It deploys as a Declarative Automation Bundle: one job, three notebooks, one dashboard. The bundle also includes the monitoring-only job described above.

## The five metrics

| Metric | Source | Scope |
| --- | --- | --- |
| **Storage cost** | `system.billing.usage` × `system.billing.list_prices` | Billed since each project was created, list price |
| **Compute cost** | `system.billing.usage` × `system.billing.list_prices` | Billed since each project was created, list price |
| **CU utilization** | Database load ÷ allocated vCPUs, sampled in each project | Latest load-test run |
| **P95 query latency** | Client-side timing of every statement | Latest load-test run |
| **CDF replication latency** | CDF history tables in Unity Catalog: when the feed received each committed change vs. the Delta commit that made it visible | Latest load-test run |

## The journey in 4 steps

| # | Step | What it does here | Where |
| --- | --- | --- | --- |
| 1 | **Lakebase projects** | Creates N Autoscaling projects (Postgres 17, 0.5 to 4 CU), an `orders` table in each, and a CDF config that replicates it to Unity Catalog | [`src/notebooks/01_create_lakebase_projects.py`](src/notebooks/01_create_lakebase_projects.py) |
| 2 | **Load test** | Per project, in parallel: 100,000 rows ingested, 20,000 reads, 5,000 updates, 500 deletes; times every statement and samples each project every 5 seconds | [`src/notebooks/02_load_test.py`](src/notebooks/02_load_test.py) |
| 3 | **Monitoring views** | Unity Catalog views that join billing system tables, load-test results and CDF history into one model | [`src/notebooks/03_create_monitoring_views.py`](src/notebooks/03_create_monitoring_views.py) |
| 4 | **AI/BI dashboard** | Fleet view of the five metrics, with a Lakebase project filter and a billing date range filter for cost | [`src/dashboards/`](src/dashboards/) |
| 5 | **Dashboard refresh** | Last job task: refreshes the dashboard on the SQL warehouse once the views are rebuilt | [`resources/lakebase_monitoring.job.yml`](resources/lakebase_monitoring.job.yml) |

## Architecture

```mermaid
flowchart LR
    JOB["Lakeflow Job<br/>1. Create projects<br/>2. Load test<br/>3. Monitoring views"]
    LB[("Lakebase projects<br/>public.orders in each")]
    BILL["Billing system tables<br/>system.billing"]

    subgraph UC["Unity Catalog"]
        direction TB
        HIST["CDF history tables"]
        RES["Load-test results"]
        VIEWS["Monitoring views"]
        HIST --> VIEWS
        RES --> VIEWS
    end

    DASH["AI/BI dashboard<br/>Lakebase fleet monitoring"]

    JOB -->|"creates and load-tests"| LB
    JOB -->|"latency and utilization"| RES
    LB -.->|"Change Data Feed<br/>every ~15 s"| HIST
    BILL -->|"compute and storage cost"| VIEWS
    VIEWS --> DASH
```

## How each metric is defined

**Storage cost and compute cost.** Lakebase usage is recorded in `system.billing.usage` with
`billing_origin_product = 'LAKEBASE'`.

| `usage_type` | Unit | Record | Detail in `product_features.lakebase` |
| --- | --- | --- | --- |
| `COMPUTE_TIME` | DBU | One per endpoint every 10 minutes | `compute_type` |
| `STORAGE_SPACE` | DSU | One per branch every hour | `storage_type` |

Each record identifies the project in `usage_metadata.project_id`. That value is the project **UID**, not
its name, so notebook 01 stores the UID in a registry table and the cost view joins on it. Usage is
multiplied by `pricing.effective_list.default` from `system.billing.list_prices`, so amounts are list price
in USD and do not include negotiated discounts.

**CU utilization.** Database load divided by the vCPUs allocated to the compute, capped at 100%. Database
load is the rate of change of `pg_stat_database.active_time`: seconds of statement execution per second of
wall clock, which is the average number of sessions executing a statement. Allocated vCPUs come from
`neon_utils.num_cpus()`.

**P95 query latency.** The 95th percentile of each statement's client-side latency, from just before the
statement is sent to just after its result is fetched. It includes the network round trip between the job
compute and the Lakebase endpoint.

**CDF replication latency.** [Lakebase Change Data Feed](https://docs.databricks.com/aws/en/oltp/projects/lakebase-cdf) captures every insert, update and delete
from the Postgres write-ahead log and stores it as a new row in a Unity Catalog managed Delta table, batched
and flushed every ~15 seconds. Replication latency here is the time from when the feed received a committed
change until the change was visible in the Delta table:

| | Column | Why this one |
| --- | --- | --- |
| **Start** | The history table's `_timestamp` | It is set when the Postgres transaction is committed and the feed receives the change. Row columns such as `created_at` are set when the statement runs, which can be long before the commit in a multi-statement transaction |
| **End** | Commit time of the Delta version that wrote the row: `DESCRIBE HISTORY` timestamp for the row's `_metadata.row_commit_version` | The feed writes the Parquet file first and commits the Delta transaction after. The change is only visible to readers at the commit, so the file modification time would understate the latency |

`_metadata.row_commit_version` needs Delta row tracking, which notebook 01 enables on each history table.
Rows written before it was enabled carry the backfill version instead of their real commit, so they have no
latency. Every change type (insert, update pre- and post-image, delete) gets a latency.

## Measured results

From a run on 2026-11-26 with 5 projects, each autoscaling between 0.5 and 4 CU.

| Stage | Result |
| --- | --- |
| Projects | 5 projects created with the table and CDF config; the feed reported `STREAMING` on all 5 |
| Ingest | 500,000 rows (100,000 per project) in 500-row batches; P95 batch latency 146 to 162 ms |
| Reads | P95 across all reads about 12 ms per project; by type: point lookup 9.7 to 9.9 ms, index lookup 10.0 to 10.2 ms, range scan 12.5 to 13.4 ms, aggregate 15.3 to 16.2 ms |
| Updates and deletes | P95 4.9 to 6.3 ms for single-row updates, 4.7 to 6.3 ms for single-row deletes |
| CDF replication | Rerun on 2026-12-08 with the commit-based definition: 552,500 change events replicated (inserts, update pre- and post-images, deletes), all with a latency; from receipt by the feed to the Delta commit: median 4.2 to 10.7 s and P95 8.3 to 12.2 s per project, worst single event 15.5 s, in line with the ~15-second batches. The Delta commit came 0.4 s (median) to 1.0 s (P95) after the data file was written |
| CU utilization | 19% to 21% average per project over the run |
| Cost | First 14 hours, 5 projects, list price: $15.62 compute (60.07 DBUs) and $0.0024 storage. View totals matched the raw `system.billing.usage` rows, and every usage record matched exactly one list price |

## Decisions

| Decision | Trade-off accepted |
| --- | --- |
| Cost from `system.billing`, never estimated | Billing records arrive a few hours after the usage, so a new project shows $0 at first; the dashboard states how fresh the billing data is |
| List price (`pricing.effective_list`) | Not the invoiced amount for accounts with negotiated pricing |
| One Unity Catalog schema per project for CDF | Every project replicates a table with the same name, so they cannot share a schema; a `cdf_events` view unions them |
| Row tracking on the CDF history tables | Needed for `_metadata.row_commit_version`, the only way to tie a row to its Delta commit. It adds a table feature the feed's tables do not have by default; the feed kept writing normally with it enabled |
| Delta commit times in a table (`cdf_commits`) | A view cannot call `DESCRIBE HISTORY`, so notebook 03 snapshots it on every run; CDF latency is current as of the last run, like the other performance views |
| Latency measured at the client | Includes the network round trip, which is what an application sees; server-side statement statistics are saved separately in `pg_stat_statements_snapshot` |
| CU utilization sampled inside each project | Covers the load-test window only; it does not depend on any preview feature |
| Views, not materialized tables | The dashboard always reads current billing data; every refresh queries the system tables |

## Run it

Deploy the bundle, then run the job. The job runs the three notebooks in order.

```bash
databricks bundle deploy \
  --var catalog=<catalog> \
  --var warehouse_id=<sql-warehouse-id> \
  --var project_prefix=<prefix>

databricks bundle run lakebase_monitoring \
  --var catalog=<catalog> \
  --var warehouse_id=<sql-warehouse-id> \
  --var project_prefix=<prefix>
```

Then open the **Lakebase fleet monitoring** dashboard. To run the load test again without touching the
projects:

```bash
databricks bundle run lakebase_monitoring --only load_test,create_monitoring_views \
  --var catalog=<catalog> --var warehouse_id=<sql-warehouse-id> --var project_prefix=<prefix>
```

| Variable | Default | Meaning |
| --- | --- | --- |
| `catalog` | `main` | Catalog for the monitoring schema and the CDF history schemas |
| `monitoring_schema` | `lakebase_monitoring` | Schema for the monitoring tables and views |
| `project_prefix` | `lb-monitoring-demo` | Projects are named `<prefix>-01`, `<prefix>-02`, ... |
| `num_projects` | `5` | Number of projects |
| `warehouse_id` | none, required | SQL warehouse used by the dashboard |
| `existing_projects` | `*` | Monitoring-only job: project ids to monitor, separated by spaces, or `*` for all |
| `enable_row_tracking` | `true` | Monitoring-only job: turn on Delta row tracking on CDF history tables, which CDF latency needs |
| `cdf_lookback_days` | `7` | Days of CDF changes the latency covers, for projects without a load test |
| `refresh_schedule` | `PAUSED` | Monitoring-only job: hourly schedule, `PAUSED` or `UNPAUSED` |

The notebooks also run on their own: each takes the same values as widgets.

**Needs:** Unity Catalog, serverless compute, a SQL warehouse, Lakebase Autoscaling with Lakebase Change Data Feed,
`SELECT` on `system.billing.usage` and `system.billing.list_prices`, a catalog that does not use default
storage, and Databricks CLI 0.281.0 or later.

## Things to know

- **Billing data lags.** Right after the first run the cost tiles show $0 and a status row says no billing
  records exist yet. They fill in on their own, because `v_lakebase_cost` is a view over the system tables.
- **Performance views show the latest run.** Cost covers everything billed since the projects were created;
  utilization, latency and replication cover the most recent load-test run.
- **Every run adds data.** Each load-test run appends another 100,000 rows to every project.
- **The projects keep running.** The `production` branch suspends after 24 hours of inactivity by default,
  so the projects bill until they are deleted.
- **Lakebase telemetry system tables.** Workspaces with the *Lakebase Observability in System Tables*
  preview also get compute and database telemetry in the `system.lakebase` schema. This example does not
  depend on it.

## Clean up

```bash
databricks bundle destroy --var catalog=<catalog> --var warehouse_id=<sql-warehouse-id>

for i in 01 02 03 04 05; do
  databricks postgres delete-project projects/<prefix>-$i
done
```

Then drop the Unity Catalog schemas: `<catalog>.<monitoring_schema>` and one schema per project (the project
id with hyphens replaced by underscores).
