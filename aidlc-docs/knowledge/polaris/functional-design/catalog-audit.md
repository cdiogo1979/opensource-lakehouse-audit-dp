# Functional Design — `catalog-audit` (Polaris audit: bronze, silver, gold)

Consolidated current design of the `polaris` subproject's pipeline: rules, entities, algorithms, failure behavior and tested properties. Architecture: [`../application-design.md`](../application-design.md). History: the [Polaris Catalog Audit intent archive](../../../archive/20261126-polaris-catalog-audit/intent-summary.md). StarRocks-source rules referenced as `BR-n` are in [`../../starrocks/functional-design/query-audit.md`](../../starrocks/functional-design/query-audit.md).

# Rules
## Sources and bronze
- **PR-1** Sources (AD-1), read through `lakehouse_starrocks.connect()` from `<polaris_audit_source>.<view>` (config `polaris_audit_source`, default `polaris_audit.audit_export`, two plain identifiers):

| Source | View | Id | Bronze | Silver |
|---|---|---|---|---|
| `catalog_event` | `polaris_events` | `event_id` | `polaris_catalog_event_pg_brz` | `polaris_catalog_event` |
| `scan_report` | `polaris_scan_reports` | `report_id` | `polaris_scan_report_pg_brz` | `polaris_scan_report` |
| `commit_report` | `polaris_commit_reports` | `report_id` | `polaris_commit_report_pg_brz` | `polaris_commit_report` |

- **PR-2** Bronze columns (AD-2): `<id> STRING, event_time TIMESTAMP, payload STRING, copied_at TIMESTAMP, copy_task STRING`; Iceberg v2, Parquet, partitioned by `days(event_time)`. `event_time` = `timestamp_ms` as naive UTC (millisecond precision). `payload` = the view row as canonical JSON (sorted keys, no extra whitespace; `audit_sql.canonical_json`); integers stay numbers, nulls stay `null`.
- **PR-3** Pull: per source, the bronze watermark (newest `event_time`) minus `lookback_minutes` (0 to 43200, default 30) as epoch milliseconds; `SELECT * FROM <view> WHERE timestamp_ms >= %s ORDER BY timestamp_ms` (the only parameter, bound by the driver); an empty bronze table reads every row. Chunks of 20000 rows; `copy_task = 'bronze_ingestion'`, `copied_at` = the run's start (UTC). Re-read rows are expected (PR-20).
- **PR-4** The three sources run in a fixed order (`catalog_event`, `scan_report`, `commit_report`) on one connection, always closed; a source that fails is logged by name, the others still run, and the task then fails (AD-3).
- **PR-5** A row without a non-empty id or with a `timestamp_ms` that isn't an integer is not appended to bronze; the run counts it as `skipped` and continues (it can't be keyed or ordered).
- **PR-6** Gaps longer than the platform purge (30 days) can't be recovered (FR-1.4).

## Silver: common
- **PR-10** `event_date` = date of `event_time` (UTC). Silver tables are partitioned by `event_date`.
- **PR-11** Principal: `principal` = `principal_name` trimmed (case kept); `actor_type` = `audit_sql.actor_type` (BR-6) of the principal **without a leading `service-account-`** prefix; so `service-account-srv-starrocks` and `root` are `platform_service`, `srv-<product>-writer` `product_writer`, a Keycloak username `person`, empty `unknown` (Q4:A).
- **PR-12** Scope: `data_product`, `environment` = `audit_sql.infer_scope(catalog_name, namespace)` (BR-7), namespace taken as its first level (`a.b` → `a`).
- **PR-13** `payload` in silver = the bronze payload unchanged. Columns read from it are matched by exact name; a value of the wrong type becomes null and never fails the run.
- **PR-14** Silver never holds credentials: the views carry none (checked live), and a key of `properties` or `metadata` matching the secret pattern of `audit_sql` (`password`, `secret`, `token`, `credential`, `access_key`, `private_key`) has its value replaced by `***`, recursively, before the row is written (defense in depth).

## Silver: catalog events
- **PR-15** `phase` = `before` / `after` from the `BEFORE_` / `AFTER_` prefix of `event_type`; `operation` = the rest (`LOAD_TABLE`). Another prefix: `phase = null`, `operation = event_type`.
- **PR-16** `operation_category` (Q5:A), first match wins:
  - `config`: `GET_CONFIG`;
  - `write`: `UPDATE_TABLE`, `COMMIT_TRANSACTION`;
  - `ddl`: `CREATE_`, `DROP_`, `RENAME_`, `REGISTER_` followed by `TABLE`, `VIEW`, `NAMESPACE` or `GENERIC_TABLE`; `REPLACE_VIEW`; `UPDATE_NAMESPACE_PROPERTIES`;
  - `admin`: any operation naming `CATALOG` (but not `CATALOG_ROLES` listings), `PRINCIPAL`, `ROLE`, `GRANT`, `POLICY`, or `ROTATE_CREDENTIALS`, `RESET_CREDENTIALS`, except `LIST_`/`GET_` reads of them, which are `read`;
  - `read`: `LOAD_`, `REFRESH_`, `CHECK_EXISTS_`, `LIST_`, `GET_`, `SEND_NOTIFICATION`, `ATTEMPT_TASK`, `LIMIT_REQUEST_RATE`;
  - `other`: anything else.
- **PR-17** Object: `namespace` = `properties.namespace` if present, else for resource types `TABLE`, `VIEW`, `GENERIC_TABLE` the `resource_identifier` up to its last `.`, for `NAMESPACE` the whole identifier; `object_name` = `properties.table_name` or `properties.view_name`, else the part after the last `.` (tables and views only). Realm-level events (`resource_type = REALM`) have neither.
- **PR-18** Extracted from `properties` when present: `table_uuid`, `table_location`, `table_format_version` (int), `table_snapshot_id` (from `table_current_snapshot_id`, int). `properties` (the whole object, PR-14 applied) stays as JSON text.

## Silver: scan and commit reports
- **PR-19** Common columns: `catalog_name`, `namespace` (`namespace_name`), `table_name`, `table_id`, `snapshot_id`, `request_id`, `engine` = `metadata.engine-name` (or `starrocks` when absent and the principal is `service-account-srv-starrocks`, else null), `engine_version` = `metadata.engine-version`, `iceberg_version` = `metadata.iceberg-version`. Counters as BIGINT (null when missing).
- **PR-21** Scans: `filter_expression` as sent (silver only); `filter_masked` = `mask_filter(filter_expression)` (PR-25); `projected_fields` = `projected_field_names` split on `,`, trimmed, empty parts dropped (ARRAY<STRING>); `projected_field_count`; result files and bytes; data and delete manifests total, scanned, skipped; skipped files; `planning_duration_ms`.
- **PR-22** Commits: `operation` (`append`, `overwrite`, `delete`, `replace`), sequence number, data and delete files added, removed, total, records added, removed, total, file size bytes added, removed, total, `duration_ms`, `attempts`.

## Filter masking (`mask_filter`, Q3:A)
- **PR-25** A tokenizer over the Iceberg expression text: a double-quoted string directly after `ref(name=` (column reference) is kept; every other double- or single-quoted string, and every bare number (optional sign, digits, decimal point, exponent) not part of an identifier, becomes `?`; `in (...)` and `not in (...)` lists made only of literals collapse to `in (?)` / `not in (?)`; everything else (operators, `and`, `or`, `not`, `not_null`, `is_null`, parentheses, whitespace) is kept as is, with runs of whitespace collapsed to one space. `true` and `false` are kept. `None` stays `None`; an unterminated string is masked to the end.
- **PR-26** `filter_masked` never contains a quoted value other than column references, and masking a masked filter changes nothing (idempotent).

## Keys and loading
- **PR-20** Silver dedups each micro-batch by id (keeping the earliest `copied_at` as `first_copied_at`) and merges insert-only on (`<id>`, `event_date`) (BR-32 pattern); replays insert nothing twice.
- **PR-27** Streams: `availableNow`, checkpoint `<checkpoint_path>/polaris/<silver table>` (AD-6); enrichment as a Python UDF over the micro-batch DataFrame (since 2026-12-02; formerly on the driver in chunks of 20000), dedup by window, nothing counted. A missing bronze table fails the source with "bronze table <name> not found: run the polaris_deploy workflow first".

## Gold (FR-5)
- **PR-30** Four StarRocks async views in `${mv_database}`, refreshed every 12 hours from 11:05 (AD-4; hourly from minute 5 before 2026-12-22), partitioned by `event_date`, reading silver only; no view selects `payload`, `properties`, `metadata` or `filter_expression` (NFR-4):
  - `mv_polaris_table_read_day`: per `event_date`, `environment`, `data_product`, `catalog_name`, `namespace`, `table_name`, `principal`, `actor_type`, `engine`: scans, result data files, bytes scanned (sum of `total_file_size_bytes`), planning time;
  - `mv_polaris_table_write_day`: per `event_date`, `environment`, `data_product`, `catalog_name`, `namespace`, `table_name`, `principal`, `actor_type`, `operation`: commits, records added and removed, data files added and removed, bytes added and removed;
  - `mv_polaris_catalog_change`: `ddl` and `admin` events, one row per call: `event_date`, first `event_time`, `request_id`, `principal`, `actor_type`, `operation`, `operation_category`, `resource_type`, `catalog_name`, `namespace`, `object_name`, `data_product`, `environment`, `completed` (an `after` row exists);
  - `mv_polaris_principal_day`: per `event_date`, `principal`, `actor_type`, `data_product`, `environment`, `operation_category`: calls (`after` rows), attempts (`before` rows), incomplete (attempts minus calls, at least 0). Found in uat (2026-11-30): some operations record only their `AFTER_` event (`LOAD_TABLE`: 2,265 `AFTER_`, no `BEFORE_`), so `incomplete` reflects only operations that record both phases (documented limit).
- **PR-31** Analysts see only these views (product file, MV database `read`).

## Environments and retention
- **PR-40** Every environment (prod and uat in Airflow, dev in Jupyter) pulls the same Polaris stream into its own bronze (one Polaris).
- **PR-41** Nothing deletes bronze or silver rows (FR-7).

# Entities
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

# Flow and failure behavior
## Flow
```text
polaris_audit.audit_export.{polaris_events, polaris_scan_reports, polaris_commit_reports}   (platform, 30 days)
  --polaris_audit at 10:50 and 22:50, task polaris_audit_brz_load (bronze_ingestion.py)--> *_pg_brz          (PR-1 to PR-6)
  --task polaris_audit_load (silver_processing.py), availableNow per table--> polaris_catalog_event,
     polaris_scan_report, polaris_commit_report                                                  (PR-10 to PR-27)
  --StarRocks async views at 11:05 and 23:05--> mv_polaris_table_read_day, _table_write_day, _catalog_change, _principal_day (PR-30)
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
For each source in order: ensure the silver table; stream bronze `availableNow` with the source's checkpoint; per micro-batch (a DataFrame, nothing collected): enrich with the `silver_row` UDF, `deduplicate` by id (earliest `copied_at`), insert-only MERGE on the key; counts per source; failures collected and raised after the loop.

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
