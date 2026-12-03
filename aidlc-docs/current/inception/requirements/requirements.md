# Requirements — Audit Semantic Models (`20261203-audit-semantic-models`)

**Request:** "lets create the semantic models for the audit data products. for now propose one model per source".

**Basis:** the TPC-H model in `opensource-lakehouse-sample-dp` (intent `20261130-tpch-semantic-model`, PR #7/#8):
- an Apache Ossie `0.3.0.dev0` document, core spec only;
- production sources, rewritten per environment by the platform;
- a pinned Ossie schema and repository tests.

The platform deployer (infra `20261130-metabase-semantic-model`, paused) will deploy all models. This intent only adds the model files and their tests.

## Decisions (recommended options, taken under the standing instruction; change any at approval)

| # | Question | Decision | Alternatives |
|---|---|---|---|
| D1 | Which tables are modelled? | **The silver tables and the two lineage gold tables**, for owners and developers (who read the namespace) and an AI agent acting for them. | The production views `mv_*` (the analysts' masked surface), or both, as two models per source. |
| D2 | What about columns that hold raw or sensitive text? | **Leave them out of the model:** `payload`, `sql_text`, the lineage `sql`, `conf`, `command`, `extra`, `properties`, `metadata` and `filter_expression`. The masked forms stay: `sql_masked`, `filter_masked`, `conf_argument_names`. The model is not access control; this keeps prompts and answers on masked data. Copy metadata (`first_copied_at`, `loaded_at`, `copy_task`, `source_loaded_at`) is a hidden field. | Model every column, with sensitive ones hidden. |
| D3 | Is bronze modelled? | **No.** Bronze holds raw payloads, and silver holds every bronze row parsed. | — |
| D4 | What are the files and model names? | `semantic_models/<project>/<project>.yml`, with models `audit_starrocks`, `audit_polaris`, `audit_airflow` and `audit_lineage`. Sources are `lakehouse.audit_lh.<table>`. The pinned `semantic_models/ossie-schema.json` is the same file as in the sample repository. | — |
| D5 | Cross-source joins (lineage ↔ Polaris `app-id`, lineage ↔ Airflow task, `copy_task`, principals)? | **Not modelled for now:** Ossie relationships stay inside one document. Each model's `ai_context.instructions` names the joins to the other sources in text. A combined `audit` model is a later intent. | One combined model now. |
| D6 | Where do examples come from? | The README's checked queries for that source, plus about three new ones per model. New queries are run against production, read-only, before the PR, by the user or with the user's permission. | — |

Every model describes the shared dimensions the same way:
- `data_product` and `environment` (for lineage: `product`, `environment`, `catalog`);
- `actor_type` (`person`, `product_writer`, `platform_service`, `scheduler`, `unknown`);
- `event_date`, as the time dimension.

## Proposed models

### R-1 `audit_starrocks`: who queries what in StarRocks

**Datasets:**
- `starrocks_audit_event`: one row per statement, login or logout. Key `event_key`.
- `starrocks_audit_table_access`: one row per statement and table it names. Key: `event_key`, `ref_catalog`, `ref_database`, `ref_table`.

**Relationship:** table access → event on `event_key`, many to one.

**Metrics:**
- **Queries:** queries, failed queries, failure rate, distinct users.
- **Cost:** scanned rows, scanned bytes, returned rows.
- **Time:** total, average and longest query time; CPU time; peak memory.
- **Logins:** logins, failed logins.
- **Table access:** table accesses, distinct tables, distinct readers per table.

**Example questions:**
- Who read a table?
- What are the slowest queries?
- What are the queries and failures per product and environment?
- What are the failed logins per user and client?
- Which tables are never read?

### R-2 `audit_polaris`: catalog calls, table reads and writes

**Datasets:**
- `polaris_catalog_event`: one row per `BEFORE_` or `AFTER_` event. Key `event_id`.
- `polaris_scan_report`: one row per Iceberg scan. Key `report_id`.
- `polaris_commit_report`: one row per Iceberg commit. Key `report_id`.

**Relationships:** none. A report's `request_id` is not its catalog event's. The ai_context says how to group by table (catalog, namespace, table name) across datasets.

**Metrics:**
- **Catalog calls:** calls, catalog changes (`ddl` and `admin`).
- **Scans:** scans, result data files, bytes scanned, skipped manifests, average planning time.
- **Commits:** commits, records added and removed, bytes added and removed, files added, average commit duration, commits needing more than one attempt.

**Example questions:**
- Who wrote a table?
- Who created or dropped tables last week?
- Which tables are scanned most, and by which engine?
- What is the growth of a table's records over time?

### R-3 `audit_airflow`: how the pipelines ran

**Datasets:**
- `airflow_dag_run`: one row per run. Key `dag_run_id`; unique key `dag_id`, `run_id`.
- `airflow_task_attempt`: one row per task try. Key: `dag_id`, `run_id`, `task_id`, `map_index`, `try_number`.
- `airflow_audit_log`: one row per audit log entry. Key `log_id`.

**Relationships:** both on `dag_id`, `run_id`, many to one:
- task attempt → DAG run;
- audit log → DAG run (only set for run-scoped entries).

**Metrics:**
- **Runs:** runs, failed runs, failure rate; average and longest duration; average queue time and delay.
- **Tries:** tries, failed tries, retried tries, tasks never run (upstream failed), average task duration.
- **Audit log:** user actions, CLI commands.

**Example questions:**
- Which runs failed, and in which tasks?
- What is the success rate per workflow and product?
- Which tasks retry most?
- How late do scheduled runs start?
- Who triggered runs by hand?

### R-4 `audit_lineage`: where data comes from

**Datasets:**
- `lineage_run`: one row per OpenLineage run (application or action). Key `run_id`.
- `lineage_dataset`: one row per run, direction and dataset.
- `lineage_column`: one row per run, column edge and transformation.
- `lineage_table_latest`: gold, one row per table written. Key: `catalog`, `namespace`, `table_name`.
- `lineage_column_latest`: gold, one row per column of those tables.

**Relationships:** all many to one:
- dataset → run and column → run, on `run_id`;
- latest column → latest table, on catalog, namespace and table;
- latest table → run, on `last_run_id` = `run_id`.

**Metrics:**
- **Runs:** application runs, failed runs, average and longest duration.
- **Datasets:** tables read, tables written, rows written, bytes written.
- **Columns:** column edges.
- **Latest lineage:** tables written, writes, average inputs per table.

**Example questions:**
- What does a workflow write, and from which tables?
- Where does each column of a table come from?
- What is the Spark time per Airflow DAG?
- Which tables have no upstream?

## Technical requirements

- **TR-1:** Four Ossie `0.3.0.dev0` documents as above. Every modelled column is a field with a display name, a description from the functional designs, and a data type. Code values are listed (event types, categories, actor types, states). Synonyms are given for the business words.
- **TR-2:** Keys and relationships are checked against production, read-only: keys unique, and every relationship's `from` rows resolve, or the exceptions are stated in the model, e.g. audit log rows without a run.
- **TR-3:** All metric SQL and all examples are run against production, read-only, before the PR.
- **TR-4:** Tests check:
  - each file against the pinned schema;
  - that the datasets are exactly the silver and gold tables of their subproject;
  - that the D2 columns are absent;
  - the model's fields against the silver schemas in code, where a schema exists in code (lineage `SILVER_SCHEMA`; the deploy contracts);
  - the example SQL reads only the model's tables.

  `jsonschema` is added to `requirements-dev.txt`.
- **TR-5:** The README gets a "Semantic models" section, and each subproject section points to its model. The knowledge docs record the models at closure.
- **TR-6:** Every file passes the Ossie validator (`validation/validate.py`).
- **TR-7 (2026-12-03, user decision):** The checks against data (keys, joins, metrics, examples) are run by hand for this intent; they are not part of the build or a deploy for now ("lets leave the build out for now"). The same model file is meant to feed both the BI tool model and the AI agent later. CI keeps the file tests (TR-4). A Jenkins StarRocks credential was considered and not adopted (PR code could read data through it; models can reference columns not yet deployed).

## Extensions
- **Security baseline:** enabled. No secrets. Raw text columns are left out (D2). Production checks are read-only.
- **Resiliency:** no (PoC).
- **Property-based testing:** no (data files, no new logic).

- **TR-8 (2026-12-03, user decision "lets quickly do 2"):** Remove the duplicate rows the production checks found in the StarRocks silver tables (987 events and 105 table accesses loaded twice on 2026-12-02 11:18 by two concurrent catch-up runs). Production is written only by the product writer in Airflow, so this is a manual, confirmed ops workflow `starrocks_remove_duplicates` (`ops/ops_remove_duplicates.py`, shared logic `notebooks/common/dedup_tables.py`). It rewrites only the `event_date` partitions that hold a duplicate key, keeps one row per key (events: the earliest `loaded_at`), in one commit per table, with no driver-side collects or counts, and is a no-op without duplicates. The cause, the DAG factory not limiting concurrent runs, is a separate platform fix.
