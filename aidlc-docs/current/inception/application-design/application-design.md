# Application Design — Spark Lineage Audit

Consolidates [components.md](components.md), [component-methods.md](component-methods.md), [services.md](services.md), [component-dependency.md](component-dependency.md). Plan answers Q1–Q4: all A.

## Decisions
| Id | Decision |
|---|---|
| AD-1 | Source contract owned by the platform: bucket `lakehouse-lineage`, one compact JSON event per object `<product>/<env>/<yyyy-mm-dd>/<root-run-id>/<epoch-ms>.json`, 30 days; read through `platform_sources.spark_lineage` (S3A reader key for that bucket only). Config key `lineage_source: "s3a://lakehouse-lineage/"` |
| AD-2 | Bronze `lineage_openlineage_event_s3_brz`: a file stream (`wholetext`, `availableNow`, `maxFileAge` 31 days so a catch-up after a gap isn't skipped), key and event fields parsed by Spark SQL (no driver collect, so the job's own lineage shows bucket → bronze); invalid files kept with `parse_error` |
| AD-3 | Silver `lineage_run` (field-wise upsert on `run_id`), `lineage_dataset` (coalescing upsert on run, direction, dataset), `lineage_column` (insert-only on the full edge key); `event_date` = the day from the object key of the first event, write-once |
| AD-4 | Three `availableNow` streams on bronze, one checkpoint per silver table under `<checkpoint_path>/lineage/` |
| AD-5 | Dataset resolution: catalog from the `catalog` facet, namespace and table from the `symlinks` `TABLE` identifier, else from the storage path `<warehouse>/<namespace>/<table>`; an input equal to an output of the same run is `self_reference` |
| AD-6 | Gold: `mv_lineage_table_edge_day` (without `self_reference`), `mv_lineage_column_edge`, `mv_lineage_run_day`; names, counts and states only |
| AD-7 | `lineage_audit` at minute 5, views at minute 15; manual `lineage_deploy` |
| AD-8 | `notebooks/common/lineage_audit.py`, reusing `audit_sql` and `polaris_audit` helpers unchanged |

## Security compliance (this stage)
- SECURITY-06: read-only reader key, scoped to the lineage bucket by the platform; granted to the writer, owners and developers only.
- SECURITY-12: no credential in this repository; the key is set by the platform's session builder.
- SECURITY-03: logs carry counts and names only, never event content.
- SECURITY-05: object keys and events are parsed defensively; invalid input is kept as data with an error and never executed (SQL text is stored, redacted, never run).
- SECURITY-11 misuse cases:
  - SQL text with literals reaching analysts: stays in silver, redacted; gold carries no SQL;
  - a forged event written with a product's write key: limited to that product's own prefix by the platform; the object key's product and environment are kept beside the event's namespace, so a mismatch is visible.
- SECURITY-15: a failing stream doesn't stop the others; the run fails at the end.
- N/A: -01 (platform: internal network, as all data traffic), -02, -04, -07, -08 (no endpoint), -09, -10 (no new package), -13, -14.

No blocking finding.
