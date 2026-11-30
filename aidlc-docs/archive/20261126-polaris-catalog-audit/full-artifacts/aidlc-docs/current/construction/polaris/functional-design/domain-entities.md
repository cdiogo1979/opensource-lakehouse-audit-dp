# Domain Entities — `polaris` (catalog-audit)

## Bronze (PR-2), one per source
`<id> STRING, event_time TIMESTAMP, payload STRING, copied_at TIMESTAMP, copy_task STRING` — `polaris_catalog_event_pg_brz` (`event_id`), `polaris_scan_report_pg_brz` (`report_id`), `polaris_commit_report_pg_brz` (`report_id`).

## Silver `polaris_catalog_event` (key `event_id`, `event_date`)
| Column | Type | Rule |
|---|---|---|
| `event_id` | STRING | id |
| `event_time`, `event_date` | TIMESTAMP, DATE | PR-2, PR-10 |
| `request_id` | STRING | pairs phases |
| `event_type`, `phase`, `operation`, `operation_category` | STRING | PR-15, PR-16 |
| `principal`, `actor_type` | STRING | PR-11 |
| `resource_type`, `resource_identifier` | STRING | source |
| `catalog_name`, `namespace`, `object_name` | STRING | PR-17 |
| `data_product`, `environment` | STRING | PR-12 |
| `table_uuid`, `table_location` | STRING | PR-18 |
| `table_format_version` | INT | PR-18 |
| `table_snapshot_id` | BIGINT | PR-18 |
| `properties` | STRING (JSON) | PR-14, PR-18 |
| `payload` | STRING | PR-13 |
| `first_copied_at`, `loaded_at` | TIMESTAMP | PR-20 |
| `copy_task` | STRING | bronze |

## Silver `polaris_scan_report` (key `report_id`, `event_date`)
`report_id, event_time, event_date, request_id, principal, actor_type, engine, engine_version, iceberg_version, catalog_name, namespace, table_name, table_id (BIGINT), data_product, environment, snapshot_id (BIGINT), schema_id (INT), filter_expression, filter_masked, projected_fields (ARRAY<STRING>), projected_field_count (INT), result_data_files, result_delete_files, total_file_size_bytes, total_data_manifests, scanned_data_manifests, skipped_data_manifests, total_delete_manifests, scanned_delete_manifests, skipped_delete_manifests, skipped_data_files, skipped_delete_files, planning_duration_ms (BIGINT each), metadata (STRING JSON), payload, first_copied_at, loaded_at, copy_task`.

## Silver `polaris_commit_report` (key `report_id`, `event_date`)
`report_id, event_time, event_date, request_id, principal, actor_type, engine, engine_version, iceberg_version, catalog_name, namespace, table_name, table_id, data_product, environment, snapshot_id, sequence_number, operation, added_data_files, removed_data_files, total_data_files, added_delete_files, removed_delete_files, total_delete_files, added_records, removed_records, total_records, added_file_size_bytes, removed_file_size_bytes, total_file_size_bytes, duration_ms (BIGINT each), attempts (INT), metadata, payload, first_copied_at, loaded_at, copy_task`.

## Gold
Four views (PR-30) over the silver tables; none exposes `payload`, `properties`, `metadata` or `filter_expression`.

## Relationships
- A catalog event's `BEFORE_` and `AFTER_` rows share `request_id`; a scan or commit report's `request_id` is the REST request that sent it (usually not the event's).
- Silver rows reference tables by `catalog_name` + `namespace` + `table_name` (names as of the report; `table_id` and `table_uuid` survive renames).

## PBT-01 properties (Partial: pure functions)
| Function | Property |
|---|---|
| `mask_filter` | idempotent; output has no quoted value except `ref(name="…")` arguments; column references and operators preserved in order; total on arbitrary text |
| `ms_to_utc` / `utc_to_ms` | round trip for any millisecond instant in range |
| `source_to_bronze` → `enrich_*` | the id and `event_time` survive; enrichment total on arbitrary JSON payloads (never raises) |
| `operation_category`, `split_event_type` | total; `split_event_type` round trip (`phase` + `operation` rebuilds the type) |
| `polaris_actor_type` | equals `audit_sql.actor_type` after removing `service-account-` |
| `redact_secrets` | idempotent; no secret-named key keeps its value; other keys unchanged |
