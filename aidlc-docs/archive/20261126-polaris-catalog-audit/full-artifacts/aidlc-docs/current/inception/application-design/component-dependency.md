# Component Dependencies — Polaris Catalog Audit

## Data flow
```text
Spark (Jupyter, Airflow), StarRocks --Iceberg REST--> Polaris 1.8.0
  --listener (buffered) / metrics reporter (P1)--> polaris-db: events, scan_metrics_report, commit_metrics_report (30 days, P7)
  --views (P2): realm filter, names, jsonb as text--> audit_export.polaris_events, polaris_scan_reports, polaris_commit_reports
  --TLS, login polaris_audit_reader (P3, P4)--> StarRocks JDBC catalog polaris_audit (P5; grants P6)
  --polaris_audit at :50, task 1 C3 (lakehouse_starrocks.connect(), watermark - 30 min)--> polaris_catalog_event_pg_brz, polaris_scan_report_pg_brz, polaris_commit_report_pg_brz
  --task 2 C4 (availableNow, C1 enrichment, insert-only MERGE)--> polaris_catalog_event, polaris_scan_report, polaris_commit_report
  --views refresh at :05 (C5)--> mv_polaris_table_read_day, _table_write_day, _catalog_change, _principal_day (masked only)
```

## Dependency matrix
| From | Depends on | Kind |
|---|---|---|
| C2, C3, C4 | C1 | import |
| C1 | `notebooks/common/audit_sql.py` (unchanged) | import |
| C2, C3, C4 | `notebooks/common/job_runtime`, `cli`, `config_loader` | import |
| C3 | `lakehouse_starrocks.connect()` (workload Python set) and P5, P6 | runtime |
| C3 | config `polaris_audit_source` (new key in `configs/*.yml`, value `polaris_audit.audit_export`) | config |
| C4 | C3's bronze tables; config `checkpoint_path` | data |
| C5 | C4's silver tables | data |
| P2 | Polaris schema version 6 (`events`, reports, `entities`) | data, platform |

## AD-1 Exposure contract (platform → product)
StarRocks names `polaris_audit.audit_export.<view>`. Each view: every source column except `realm_id` (filtered to the platform's realm), `jsonb` columns as text (JSON), plus names resolved from `entities` with LEFT JOIN (null once the entity is purged), ids kept.

| View | Source | Added columns |
|---|---|---|
| `polaris_events` | `events` | `catalog_name` (from `catalog_id`, which is text in `events`) |
| `polaris_scan_reports` | `scan_metrics_report` | `catalog_name`, `namespace_name` (dotted path), `table_name` |
| `polaris_commit_reports` | `commit_metrics_report` | `catalog_name`, `namespace_name`, `table_name` |

`timestamp_ms` stays `bigint` epoch milliseconds (the pull's watermark column). A Polaris schema upgrade changes the views, not the product, as long as these columns stay. A removed or renamed column is a contract change for both intents.

## AD-2 Bronze (product)
| Table | Id column | Partition |
|---|---|---|
| `polaris_catalog_event_pg_brz` | `event_id` | `days(event_time)` |
| `polaris_scan_report_pg_brz` | `report_id` | `days(event_time)` |
| `polaris_commit_report_pg_brz` | `report_id` | `days(event_time)` |
Columns: `<id> STRING, event_time TIMESTAMP (UTC, from timestamp_ms), payload STRING (canonical JSON of the view row), copied_at TIMESTAMP, copy_task STRING` (Q2:A). Names follow `<project>_<entity>_<source>_brz`, source `pg` (Polaris's Postgres).

## AD-3 Silver and AD-4 Gold (product)
Silver `polaris_catalog_event`, `polaris_scan_report`, `polaris_commit_report`, partitioned by `event_date`, merge keys `(<id>, event_date)`; columns set in Functional Design. Gold as in [services.md](services.md); no view reads `payload` or `filter_expression`.

## Coupling notes
- The product never sees Polaris's internal tables, ids-to-names logic lives in the platform's views (Q1:A).
- `audit_sql` is a dependency of C1, not the other way round; changing `audit_sql` re-runs both sources' tests.
