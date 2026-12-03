# Intent Summary: Spark Lineage Audit

## Intent
Spark Lineage Audit (`20261202-spark-lineage-audit`)

## Objective
Fourth source of the audit data product: the OpenLineage events of every Spark session (table and column lineage) from the platform's lineage bucket, landed hourly as bronze, silver and incrementally updated latest-lineage gold tables; plus, across all four subprojects, DataFrame-only silver jobs, full task names in copy_task and manual reset workflows.

## Date
2026-12-02

## Scope
This repository's lineage subproject (bronze, silver, gold tables, views, workflows, config, tests, docs); changes to the starrocks, polaris and airflow subprojects (DataFrame-only silver with Python UDFs, copy_task, reset workflows, streams skip delete snapshots). Platform side in opensource-lakehouse-infra intent 20261202-spark-openlineage-capture (PR #10); TPC-H silver in opensource-lakehouse-sample-dp intent 20261202-tpch-silver-lineage. PRs here: #14 to #17, #19, #21 into uat; #16 trigger docs; #18 and #20 to main. Out of scope: upstream lineage of bronze jobs built from fetched or generated rows; Jupyter.

## Units / workstreams
lineage (one unit), all silver jobs DataFrame-only, paired platform intent 20261202-spark-openlineage-capture, paired sample intent 20261202-tpch-silver-lineage

## Major requirements
- FR-1 to FR-4: bronze from the lineage bucket (file stream), silver runs, datasets and column lineage (idempotent), gold views, access as the product.
- FR-5 (Build and Test): consolidated gold tables with the latest lineage per table and per column, incrementally updated (user: tables, not StarRocks views).
- FR-6 (Build and Test): copy_task with the full Airflow task name in all four subprojects; manual reset workflows for a fresh load (run by the user for lineage and airflow in uat).
- Silver jobs DataFrame-only in every subproject (no collect, RDD, counts or cache); Python rules as UDFs (user decision).

## Architecture and design decisions
- AD-1 source contract owned by the platform; AD-2 bronze as a file stream parsed by Spark SQL; AD-3/AD-4 three silver tables with their own streams and checkpoints; AD-5 dataset resolution and self_reference; AD-7 lineage_audit at :05, views at :15.
- Gold as Iceberg tables recomputed for changed tables only (watermark from silver commit times, delete markers for gone columns).
- A write is an output with Spark's row count; stream reads and create_table are not writes.

## Implementation decisions
- notebooks/common/spark_frames.py: UDFs from importable modules, window dedup, MERGE from temp views; job_runtime.ship_package for Jupyter workers.
- Per-table event schemas (SILVER_SCHEMA) and a join for column inputs (production ran out of memory on events with ~39,000 column sources).
- No caching of micro-batches: caching keeps column lineage but drops the source table from OpenLineage's inputs (tested).
- Reset: DELETE FROM + expire_snapshots + checkpoint deletion, confirmed by the environment's name; silver streams skip delete snapshots.

## Deviations
- AD-8 planned polaris_audit helper reuse; only audit_sql is used.
- Gold edge views stay empty for jobs whose sources OpenLineage didn't report until the platform's column lineage extension (2026-12-02); now TPC-H shows bronze sources.
- View refresh START was set in the future (2026-12-03); fixed in PR #21 after production verification.

## Verification
construction/build-and-test/build-and-test-summary.md: 502 unit tests and 14 Spark tests; code quality and validator pass; real-Spark runs (701 events identical to the first implementation; production bucket copy within a 1 GB driver); uat and production: TPC-H silver tables show their bronze table and every column from bronze in the gold tables (user confirmed). PR #21 (view refresh start) awaits promotion at closure.

## Canonical documents updated
- aidlc-docs/knowledge/lineage/application-design.md
- aidlc-docs/knowledge/lineage/functional-design/spark-lineage.md
- aidlc-docs/knowledge/opensource-lakehouse/application-design.md
- aidlc-docs/knowledge/starrocks/application-design.md
- aidlc-docs/knowledge/starrocks/functional-design/query-audit.md
- aidlc-docs/knowledge/polaris/application-design.md
- aidlc-docs/knowledge/polaris/functional-design/catalog-audit.md
- aidlc-docs/knowledge/airflow/application-design.md
- aidlc-docs/knowledge/airflow/functional-design/job-audit.md

## Superseded decisions
- Driver-side silver processing (toLocalIterator, chunks of 20000, createDataFrame) replaced by DataFrame-only processing with UDFs.
- Python reference functions for lineage silver rows (run_row, dataset_rows, column_rows, combine_*) replaced by Spark SQL; their behaviour moved to tests/spark.
- copy_task 'bronze_ingestion' replaced by the Airflow task name (rows loaded before 2026-12-02 keep the old value unless reset).
- Latest-lineage StarRocks views (validated in StarRocks) replaced by gold Iceberg tables at the user's request.
- Row counts in silver and gold logs removed (Spark metrics and table history hold them).

## Archived artifacts
- aidlc-docs/archive/20261202-spark-lineage-audit/full-artifacts/aidlc-docs/current/construction/build-and-test/build-and-test-summary.md
- aidlc-docs/archive/20261202-spark-lineage-audit/full-artifacts/aidlc-docs/current/construction/lineage/code/code-summary.md
- aidlc-docs/archive/20261202-spark-lineage-audit/full-artifacts/aidlc-docs/current/construction/lineage/functional-design/business-logic-model.md
- aidlc-docs/archive/20261202-spark-lineage-audit/full-artifacts/aidlc-docs/current/construction/lineage/functional-design/business-rules.md
- aidlc-docs/archive/20261202-spark-lineage-audit/full-artifacts/aidlc-docs/current/construction/lineage/functional-design/domain-entities.md
- aidlc-docs/archive/20261202-spark-lineage-audit/full-artifacts/aidlc-docs/current/construction/plans/lineage-code-generation-plan.md
- aidlc-docs/archive/20261202-spark-lineage-audit/full-artifacts/aidlc-docs/current/construction/plans/lineage-functional-design-plan.md
- aidlc-docs/archive/20261202-spark-lineage-audit/full-artifacts/aidlc-docs/current/inception/application-design/application-design.md
- aidlc-docs/archive/20261202-spark-lineage-audit/full-artifacts/aidlc-docs/current/inception/application-design/component-dependency.md
- aidlc-docs/archive/20261202-spark-lineage-audit/full-artifacts/aidlc-docs/current/inception/application-design/component-methods.md
- aidlc-docs/archive/20261202-spark-lineage-audit/full-artifacts/aidlc-docs/current/inception/application-design/components.md
- aidlc-docs/archive/20261202-spark-lineage-audit/full-artifacts/aidlc-docs/current/inception/application-design/services.md
- aidlc-docs/archive/20261202-spark-lineage-audit/full-artifacts/aidlc-docs/current/inception/plans/application-design-plan.md
- aidlc-docs/archive/20261202-spark-lineage-audit/full-artifacts/aidlc-docs/current/inception/plans/execution-plan.md
- aidlc-docs/archive/20261202-spark-lineage-audit/full-artifacts/aidlc-docs/current/inception/requirements/requirements.md
- aidlc-docs/archive/20261202-spark-lineage-audit/full-artifacts/notebooks/common/lineage_audit.py
- aidlc-docs/archive/20261202-spark-lineage-audit/full-artifacts/notebooks/common/spark_frames.py
- aidlc-docs/archive/20261202-spark-lineage-audit/full-artifacts/notebooks/common/reset_tables.py
- aidlc-docs/archive/20261202-spark-lineage-audit/full-artifacts/notebooks/workload/lineage/bronze/bronze_ingestion.py
- aidlc-docs/archive/20261202-spark-lineage-audit/full-artifacts/notebooks/workload/lineage/silver/silver_processing.py
- aidlc-docs/archive/20261202-spark-lineage-audit/full-artifacts/notebooks/workload/lineage/gold/gold_processing.py
- aidlc-docs/archive/20261202-spark-lineage-audit/full-artifacts/notebooks/workload/lineage/deploy/deploy_bronze_tables.py
- aidlc-docs/archive/20261202-spark-lineage-audit/full-artifacts/workflows/lineage/lineage_audit.json
- aidlc-docs/archive/20261202-spark-lineage-audit/full-artifacts/workflows/lineage/lineage_deploy.json

## Archive
- Full artifacts and audit snapshot: `aidlc-docs/archive/20261202-spark-lineage-audit/full-artifacts/`
