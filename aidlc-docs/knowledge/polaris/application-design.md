# Application Design — `polaris` subproject (Polaris catalog audit)

Every Polaris catalog call and every Iceberg table read and write reported to Polaris, landed twice a day in the `audit` product. Current since 2026-11-30; history: the [Polaris Catalog Audit intent archive](../../archive/20261126-polaris-catalog-audit/intent-summary.md). Functional design: [`functional-design/catalog-audit.md`](functional-design/catalog-audit.md). Platform side: `opensource-lakehouse-infra` intent `20261126-polaris-audit-capture` (`docs/reference/polaris.md#audit-capture`).

## Flow
```text
Polaris 1.8.0 --persisted by the platform (events: all types except CHECK_EXISTS_TABLE; scan and commit reports), 30 days-->
  StarRocks JDBC catalog polaris_audit.audit_export.{polaris_events, polaris_scan_reports, polaris_commit_reports}
  --polaris_audit at 10:50 and 22:50, task 1 bronze/bronze_ingestion.py (per source: watermark - 30 min)--> polaris_catalog_event_pg_brz,
     polaris_scan_report_pg_brz, polaris_commit_report_pg_brz
  --task 2 silver/silver_processing.py (availableNow per table, insert-only merge)--> polaris_catalog_event,
     polaris_scan_report, polaris_commit_report
  --views refresh at 11:05 and 23:05--> mv_polaris_table_read_day, _table_write_day, _catalog_change, _principal_day (no payloads, properties, metadata or filters)
```

## Source contract (AD-1, owned by the platform)
Three Postgres views in Polaris's database, read as `polaris_audit_reader` over TLS (`verify-full`): every source column except `realm_id` (realm `lakehouse` only), `jsonb` as JSON text, `catalog_name`, `namespace_name` (dotted path) and `table_name` resolved from Polaris's entities (null once purged); `timestamp_ms` is epoch milliseconds. `events.catalog_id` already holds the catalog name. Reaching the views needs `USAGE` on the catalog and `SELECT` on `audit_export` (`platform_sources.polaris_audit`). A Polaris schema upgrade is absorbed in the views.

## Components
| Component | Location | Responsibility |
|---|---|---|
| Shared logic | `notebooks/common/polaris_audit.py` | Sources and contracts, view-row → bronze, bronze → silver per source, actors, scope, operation categories, secret redaction, Iceberg filter masking; reuses `audit_sql` (`actor_type`, `infer_scope`, `canonical_json`, `to_int`, `SECRET_KEY`) unchanged |
| Bronze deploy | `deploy/deploy_bronze_tables.py`, workflow `polaris_deploy` (manual) | Creates or checks the three bronze tables (Iceberg v2, Parquet, `days(event_time)`); never alters |
| Bronze ingestion | `bronze/bronze_ingestion.py`, task `polaris_audit_brz_load` | Per source in order on one connection (`lakehouse_starrocks.connect()`): watermark minus `lookback_minutes` (default 30, max 43200), chunks of 20000; a failing source doesn't stop the others but fails the task |
| Silver | `silver/silver_processing.py`, task `polaris_audit_load` | Per bronze table: `availableNow` stream, checkpoint `<checkpoint_path>/polaris/<silver table>`, enrichment as a Python UDF (`polaris_audit.silver_row`) over the micro-batch DataFrame, dedup by id with a window, insert-only MERGE; same failure rule |
| Gold | `materialized_views/polaris/*.sql` | Four twice-a-day views partitioned by `event_date`, reading silver only |

## Decisions
- **Exposure through platform-owned views** (AD-1): the product never sees Polaris's tables; ids-to-names and realm filtering happen in the platform.
- **Bronze** holds the view row as canonical JSON (`payload`), so new Polaris columns never break the pull.
- **Two tasks, three sources each** (one Spark container); 10:50 and 22:50 keep it apart from the other loads (one source per hour).
- **One stream for every environment** (one Polaris): prod and uat in Airflow as `srv-audit-writer`, dev in Jupyter as the user.
- **Privacy**: full filters, properties and payloads only in silver (owners, developers); views never select them; Iceberg already sends filters sanitized and silver masks them again.
- **Retention**: nothing deletes bronze or silver rows; Polaris keeps 30 days, so gaps longer than that can't be recovered.
- **Semantic model:** `semantic_models/polaris/polaris.yml` (`audit_polaris`): the three silver tables with no relationships (a report's `request_id` isn't its catalog event's); calls counted on `phase = 'after'`; 18 metrics; `payload`, `properties`, `metadata` and `filter_expression` left out.

## Verified
2026-11-30: uat (14,316 events, 198 scans, 67 commits; ids distinct) and production (15,266 events, 403 scans, 85 commits); four views active in both. Spark reports scans and commits (`srv-audit-writer`, engine `spark`); StarRocks reports scans as `service-account-srv-starrocks`.
