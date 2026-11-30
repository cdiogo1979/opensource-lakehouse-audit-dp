# Application Design Plan — Polaris Catalog Audit

Intent `20261126-polaris-catalog-audit`. Inputs: [requirements.md](../requirements/requirements.md), [execution-plan.md](execution-plan.md), canonical `aidlc-docs/knowledge/opensource-lakehouse/application-design.md`, `aidlc-docs/knowledge/starrocks/application-design.md` and `functional-design/query-audit.md` (the pattern this subproject follows).

## Facts (probe P-1 and the `starrocks` subproject)
- Source tables in Polaris's Postgres (schema version 6): `events`, `scan_metrics_report`, `commit_metrics_report`; they carry `realm_id` and `catalog_id` (an id, not the catalog name), `timestamp_ms` (epoch milliseconds), and `events.additional_properties` is `jsonb`.
- The `starrocks` subproject's pattern: a bronze pull through `lakehouse_starrocks.connect()` from the watermark minus a lookback, JSON payload bronze, an `availableNow` silver stream with insert-only merge, hourly StarRocks views over silver, one Spark container per DAG run (`runs_after`).
- `starrocks_audit` runs at minute 20, its views refresh at 35.
- Iceberg scan filters are Iceberg expression strings (for example `ref(name="customer_id") == 42`): column names are quoted, so the StarRocks SQL tokenizer in `audit_sql` would mask them as string literals.

## Plan
- [x] Answer the design questions below (all A, 2026-11-26)
- [x] Analyze the answers for ambiguity; follow-up questions if needed (none: every answer is a single listed option, consistent with the requirements)
- [x] Generate `components.md` (component definitions and responsibilities)
- [x] Generate `component-methods.md` (signatures; business rules come in Functional Design)
- [x] Generate `services.md` (workflows and orchestration, the platform side)
- [x] Generate `component-dependency.md` (dependencies, data flow, the exposure contract)
- [x] Generate `application-design.md` (consolidated), with the Security and Resiliency compliance for this stage (SECURITY-06, -11; RESILIENCY-01 dependency map)
- [x] Validate completeness and consistency against FR-1 to FR-7 and NFR-1 to NFR-8

## Question 1
What should the platform expose through the StarRocks JDBC catalog (the cross-repository contract)?

A) Three Postgres views in a dedicated schema (for example `audit_export.polaris_events`, `polaris_scan_reports`, `polaris_commit_reports`), owned by the platform: they filter the platform's realm, add the catalog name (looked up from Polaris's entities inside the view, so the read-only login never sees those tables), convert `jsonb` to text, and keep the source columns otherwise. The login sees only these views; a Polaris schema upgrade is absorbed in the views

B) The three raw tables as they are; the product filters the realm, and the catalog id is resolved some other way

C) Other (please describe after [Answer]: tag below)

[Answer]: A

## Question 2
What shape should the three bronze tables have?

A) As the StarRocks source: typed keys (source id, `event_time` UTC from `timestamp_ms`) plus the whole source row as canonical JSON `payload`, plus `copied_at`, `copy_task`; silver parses the payload, so new Polaris columns never break the pull

B) Typed columns mirroring the source views

C) Other (please describe after [Answer]: tag below)

[Answer]: A

## Question 3
How should the work be split into notebooks and tasks?

A) One bronze notebook that pulls the three sources in turn and one silver notebook that processes the three streams in turn (two tasks, one Spark session each, like `starrocks_audit`); a failing source fails the task after the others are done

B) One notebook per source and layer (six tasks), for isolation, at the cost of six Spark start-ups per run

C) Other (please describe after [Answer]: tag below)

[Answer]: A

## Question 4
How should it be scheduled?

A) A separate workflow `polaris_audit` at minute 50 (no overlap with `starrocks_audit` at 20 on the single host), views refreshing at minute 5; plus a manual `polaris_deploy` workflow for the bronze tables

B) Add the tasks to `starrocks_audit` (one DAG for the whole product)

C) A separate workflow at minute 20, in parallel with `starrocks_audit`

D) Other (please describe after [Answer]: tag below)

[Answer]: A

## Question 5
Where should the Polaris-specific pure logic (source contracts, row mapping, the Iceberg filter masker) live?

A) A new module `notebooks/common/polaris_audit.py`, importing the source-neutral helpers of `audit_sql` (`actor_type`, `infer_scope`, `utc_naive`, `canonical_json`, `deduplicate`, `chunked`, `ddl_columns`) unchanged; `audit_sql` stays the StarRocks module

B) Move the source-neutral helpers out of `audit_sql` into a new `notebooks/common/audit_common.py` used by both sources (touches the `starrocks` code and tests)

C) Inside the polaris notebooks

D) Other (please describe after [Answer]: tag below)

[Answer]: A

## Question 6
How should silver read bronze incrementally?

A) As the StarRocks source: Structured Streaming `availableNow` per bronze table, checkpoint `<checkpoint_path>/polaris/<silver table>`, driver-side enrichment in chunks, insert-only MERGE by source id

B) Batch MERGE over a bronze event-time window each run, no checkpoint

C) Other (please describe after [Answer]: tag below)

[Answer]: A

## Question 7
Should dev have a synthetic sample generator (like `starrocks/ops/ops_generate_sample_events.py`)?

A) No: dev pulls the real stream (one Polaris instance); tests use fixtures

B) Yes: an `ops/` notebook writing synthetic events and reports to the dev bronze tables

C) Other (please describe after [Answer]: tag below)

[Answer]: A
