# Services — Polaris Catalog Audit

## Workflows (workflow JSON v1, DAG factory)
| Workflow | Schedule | Tasks | Notes |
|---|---|---|---|
| `polaris_audit` | `50 * * * *` (Q4:A) | 1. `polaris_audit_brz_load` → `bronze/bronze_ingestion.py` (retries 1, 300 s, timeout 1800 s); 2. `polaris_audit_load` → `silver/silver_processing.py`, `runs_after` task 1 (retries 1, 300 s, timeout 2400 s) | Minute 50 keeps it apart from `starrocks_audit` (20) on the single host; one Spark container per run |
| `polaris_deploy` | manual | `polaris_audit_brz_create` → `deploy/deploy_bronze_tables.py` | Once per environment before the first `polaris_audit` run |
| Gold views | `REFRESH ASYNC START('… 00:05:00') EVERY (INTERVAL 1 HOUR)` | — | Deployed by the platform's MV deployment from `materialized_views/polaris/`, as for `starrocks` |

## Runs
- **Airflow** (prod `audit-main`, uat `audit-uat`): the run token logs in to StarRocks as `srv-audit-writer`; Spark writes the environment's namespace.
- **Jupyter** (dev, or a developer checking uat/prod read-only): the user's own StarRocks login (LDAP password prompt) and Polaris token; needs the audit developer group.
- All environments pull the same Polaris stream into their own bronze tables (one Polaris instance).

## Orchestration rules
- Bronze before silver (`runs_after`); silver reads only what bronze committed.
- Each task handles the three sources in a fixed order (`catalog_event`, `scan_report`, `commit_report`); a source's failure is logged with its name, the remaining sources still run, and the task then fails, so Airflow shows the failure and retries (Q3:A, RESILIENCY-05).
- Re-runs are safe: bronze re-reads the lookback; silver dedups by source id and its checkpoint skips processed bronze snapshots.
- Catch-up: a missed run is caught up by the next one, as long as the gap is under the 30 days of the platform purge (P7).

## Platform services used
| Service | How |
|---|---|
| StarRocks FE + JDBC catalog `polaris_audit` (P5) | Bronze reads `polaris_audit.audit_export.<view>` with `lakehouse_starrocks.connect()` |
| Polaris (Iceberg REST) | Spark reads and writes the audit namespace; StarRocks views read silver |
| RustFS | Iceberg data and streaming checkpoints (`s3ckpt://`) |
| Airflow, Jenkins | Scheduling; CI (`audit/audit_ci`) unchanged |
