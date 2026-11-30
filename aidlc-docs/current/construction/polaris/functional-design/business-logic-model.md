# Business Logic Model — `polaris` (catalog-audit)

Rules: [business-rules.md](business-rules.md). Entities: [domain-entities.md](domain-entities.md). Components: Application Design C1–C5.

## Flow
```text
polaris_audit.audit_export.{polaris_events, polaris_scan_reports, polaris_commit_reports}   (platform, 30 days)
  --polaris_audit at :50, task polaris_audit_brz_load (bronze_ingestion.py)--> *_pg_brz          (PR-1 to PR-6)
  --task polaris_audit_load (silver_processing.py), availableNow per table--> polaris_catalog_event,
     polaris_scan_report, polaris_commit_report                                                  (PR-10 to PR-27)
  --StarRocks async views at :05--> mv_polaris_table_read_day, _table_write_day, _catalog_change, _principal_day (PR-30)
```

## C1 `notebooks/common/polaris_audit.py` (pure)
1. `SOURCES`, `BRONZE_COLUMNS`, `SILVER_COLUMNS[source]`, `SILVER_KEY_COLUMNS[source]` (PR-1, PR-2, entities).
2. `source_view(config, source)`: validated name (PR-1).
3. `ms_to_utc`, `utc_to_ms` (PR-2, PR-3).
4. `source_to_bronze(row, source, copied_at, loader) -> tuple | None`: `None` for PR-5 rows.
5. `split_event_type`, `operation_category` (PR-15, PR-16); `polaris_actor_type` (PR-11); `scope_of` (PR-12); `event_object` (PR-17); `redact_secrets` (PR-14); `mask_filter` (PR-25); `field_list` (PR-21); `engine_of` (PR-19).
6. `enrich_catalog_event`, `enrich_scan_report`, `enrich_commit_report` (id, event_time, payload, copied_at, copy_task) → silver dict; `ENRICHERS`.

## C2 deploy
For each source: `ensure_bronze_table` creates or checks (same as `starrocks/deploy`).

## C3 bronze ingestion
For each source in order: watermark → since ms → query → chunks → `source_to_bronze` → append; counts `rows`, `skipped`, `chunks`, `first_event`, `last_event`; one JSON log record per source and a summary; failures collected and raised after the loop (PR-4).

## C4 silver processing
For each source in order: ensure the silver table; stream bronze `availableNow` with the source's checkpoint; per micro-batch: collect to the driver in chunks, enrich, `deduplicate` by id (earliest `copied_at`), insert-only MERGE on the key; counts per source; failures collected and raised after the loop.

## C5 gold
Four SQL files as the StarRocks source's (`${mv_database}`, `${catalog}`, `${namespace}` placeholders), PR-30. `mv_polaris_catalog_change` groups events by `request_id`, `event_date`, operation fields: `min(event_time)`, `max(phase = 'after')` as `completed`.

## Failure behavior
| Failure | Effect |
|---|---|
| Source unreachable (catalog, login, TLS) | that source fails; others run; task fails, Airflow retries once (PR-4) |
| Row without id or time | skipped and counted (PR-5) |
| Malformed payload field | the column is null (PR-13) |
| Missing bronze or silver contract mismatch | the source fails with the deploy hint (PR-27) |
| Gap > 30 days | rows lost; visible as a gap in `event_date` (PR-6) |
