# Component Methods — Polaris Catalog Audit

Signatures and purpose only; rules come in Functional Design. Python 3.10, type hints as in `audit_sql`.

## C1 `notebooks/common/polaris_audit.py`
| Signature | Purpose |
|---|---|
| `SOURCES: tuple[Source, ...]` | The three sources: name (`catalog_event`, `scan_report`, `commit_report`), export view, id column (`event_id` / `report_id`), bronze table, silver table |
| `BRONZE_COLUMNS: dict[str, tuple]` | Per source: `(<id>, STRING), (event_time, TIMESTAMP), (payload, STRING), (copied_at, TIMESTAMP), (copy_task, STRING)` |
| `SILVER_COLUMNS: dict[str, tuple]`, `SILVER_KEY_COLUMNS` | Silver contracts per source; merge keys `(<id>, event_date)` |
| `source_view(config, source) -> str` | `<polaris_audit_source>.<view>`, checked against a plain-identifier pattern (SECURITY-05) |
| `ms_to_utc(ms: int) -> datetime` / `utc_to_ms(dt) -> int` | Epoch milliseconds ↔ naive UTC |
| `source_to_bronze(row: Mapping, source, copied_at, loader) -> tuple` | View row → bronze tuple (canonical JSON payload) |
| `enrich_catalog_event(event_id, event_time, payload, copied_at, copy_task) -> dict` | Bronze → silver `polaris_catalog_event` row |
| `enrich_scan_report(...) -> dict` | Bronze → silver `polaris_scan_report` row (includes `filter_masked`) |
| `enrich_commit_report(...) -> dict` | Bronze → silver `polaris_commit_report` row |
| `ENRICHERS: dict[str, Callable]` | Source name → enricher |
| `mask_filter(expression: str | None) -> str | None` | Iceberg expression with every literal replaced by `?`, column references kept |
| `field_names(text: str | None) -> list[str]` | Projected field names → list |
| `scope_of(catalog_name, namespace_name) -> Scope` | Data product and environment, via `audit_sql.infer_scope` |

## C2 `deploy/deploy_bronze_tables.py`
| Signature | Purpose |
|---|---|
| `qualified_table(config, source) -> str`, `table_location(config, source) -> str` | `<catalog>.<namespace>.<bronze table>` and its storage path |
| `create_table_sql(config, source) -> str` | Iceberg v2, Parquet, `days(event_time)` |
| `ensure_bronze_table(spark, config, source) -> str` | `created` / `exists`; raises `ValueError` on a different schema |
| `deploy(spark, config) -> list[dict]` | All three; one log record each |

## C3 `bronze/bronze_ingestion.py`
| Signature | Purpose |
|---|---|
| `TASK_ARGS_DEFINITION = {"lookback_minutes": {"default": "30"}}`; `check_arguments(args) -> int` | 0 to 43200 (30 days) |
| `bronze_watermark(spark, config, source) -> datetime | None` | Newest `event_time`; raises if the table is missing |
| `pull_query(view, since_ms) -> tuple[str, tuple]` | Parameterized `SELECT * … WHERE timestamp_ms >= %s ORDER BY timestamp_ms` |
| `fetch_rows(connection, sql, params, size) -> Iterator[dict]` | Chunked read (20000) |
| `ingest_source(spark, config, connection, source, lookback, now) -> dict` | One source; counts |
| `process(spark, config, lookback, connect=open_connection) -> list[dict]` | All sources, connection closed in `finally`; raises after the loop if any source failed |

## C4 `silver/silver_processing.py`
| Signature | Purpose |
|---|---|
| `ensure_silver_table(spark, config, source) -> str` | Create or check silver (partitioned by `event_date`) |
| `checkpoint_location(config, source) -> str` | `<checkpoint_path>/polaris/<silver table>` |
| `merge_batch(spark, config, source, batch_df, batch_id) -> dict` | Enrich on the driver in chunks, dedup, insert-only MERGE |
| `process_source(spark, config, source) -> dict` | One `availableNow` stream |
| `process(spark, config) -> list[dict]` | All sources; raises after the loop if any failed |

## C5 views
`mv_polaris_table_read_day`, `mv_polaris_table_write_day`, `mv_polaris_catalog_change`, `mv_polaris_principal_day` — `${mv_database}`, `${catalog}`, `${namespace}` placeholders as the StarRocks views.
