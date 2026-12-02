# Audit Archive Pointer

The complete audit history through intent `20261130-airflow-job-audit` is preserved at `aidlc-docs/archive/20261130-airflow-job-audit/full-artifacts/aidlc-docs/current/audit.md`.

## Intent Closure: 20261130-airflow-job-audit
**Archive**: `aidlc-docs/archive/20261130-airflow-job-audit`
**Summary**: `aidlc-docs/archive/20261130-airflow-job-audit/intent-summary.md`

## Intent Start: 20261202-spark-lineage-audit
**Timestamp**: 2026-12-02T09:30:00Z
**User Input**: "start an intent with 1" (the audit product does bronze and silver of the platform's lineage events) / "Subproject: lineage" (Recommended)
**AI Response**: "Opened on branch spark-lineage-audit from main, paired with infra 20261202-spark-openlineage-capture. requirements.md: FR-1 bronze from the lineage bucket (file stream), FR-2 silver lineage_run, lineage_dataset, lineage_column (idempotent), FR-3 gold views (table and column lineage, runs), FR-4 access."
**Context**: INCEPTION - Requirements Analysis; awaiting approval.
**User**: cdiogo1979
**Email**: cdiogo@gmail.com

---

## Requirements approval, Workflow Planning, Application Design
**Timestamp**: 2026-12-02T15:00:00Z
**User Input**: "go ahead with the audit intent , i will merge once the intent is closed so that there is a single merge from the branch"
**AI Response**: "Requirements approved and refined with the source contract verified by the platform's Build and Test (object layout with the root run ID, two job levels, parent.root, catalog and symlinks facets, snapshot IDs; collected-row and foreachBatch MERGE sources not captured, hence self_reference). Workflow Planning under the standing instruction: Application Design and Functional Design executed, Units/NFR/Infrastructure skipped. Application Design plan Q1-Q4 answered with the recommended options: file stream bronze parsed by Spark SQL, field-wise run upsert, three silver streams, minute 5 / views minute 15. Artifacts: components L1-L8, methods, services, dependencies, application-design AD-1..AD-8 with Security compliance (no blocking finding). Both PRs are merged by the user after closure."
**Context**: INCEPTION - Application Design; awaiting approval.
**User**: cdiogo1979
**Email**: cdiogo@gmail.com

---

## Application Design approval and Functional Design
**Timestamp**: 2026-12-02T15:20:00Z
**User Input**: "approve and continue"
**AI Response**: "Application Design approved. Functional Design plan Q1-Q4 answered with the recommended options under the standing instruction (run level from jobType APPLICATION; column edges without a transformation kept with empty type; gold column edges per day; event_date from the object key, write-once). Generated business-rules LR-1 to LR-23, domain-entities with properties P-1 to P-7, business-logic-model F1-F5."
**Context**: CONSTRUCTION - Functional Design; awaiting approval.
**User**: cdiogo1979
**Email**: cdiogo@gmail.com

---

## Functional Design approval; Code Generation
**Timestamp**: 2026-12-02T16:10:00Z
**User Input**: "approve and continue"
**AI Response**: "Functional Design approved. Code generated: lineage_audit.py, the three notebooks, two workflows, three views, config key, tests (489 passed on Python 3.14 and 3.10), README and AGENTS.md. A real-Spark smoke run on 699 real event files found and fixed two defects (event times with 1-2 fraction digits refused by Python 3.10; floating-point duration in the MERGE breaking replay identity); after the fixes the replay is identical. Finding: all current inputs are self_reference, so gold edge views stay empty until jobs read their sources as tables."
**Context**: CONSTRUCTION - Code Generation; awaiting approval.
**User**: cdiogo1979
**Email**: cdiogo@gmail.com

---

## Code Generation approval; Build and Test start
**Timestamp**: 2026-12-02T16:20:00Z
**User Input**: "approve and continue"
**AI Response**: "Code Generation approved. Branch pushed and PR opened into uat; after the user's merge, the user runs audit-uat-lineage_deploy and audit-uat-lineage_audit, and the tables are checked against the bucket."
**Context**: CONSTRUCTION - Build and Test.
**User**: cdiogo1979
**Email**: cdiogo@gmail.com

---

## Build and Test: change requests (copy task, fresh load, latest lineage)
**Timestamp**: 2026-12-02T16:45:00Z
**User Input**: "is it possible that the copy task in the table includes the full job name not just task name ?"
**AI Response**: "Yes: recommended a platform variable LAKEHOUSE_JOB_NAME=<dag_id>.<task_id> per task and a shared copy_task() helper used by all four bronze notebooks."
**Context**: CONSTRUCTION - Build and Test (before the uat merge).
**User**: cdiogo1979
**Email**: cdiogo@gmail.com

---

## Build and Test: change requests implemented
**Timestamp**: 2026-12-02T17:40:00Z
**User Input**: "go ahead with all four and the delete the existing data for a fresh load . furthermore can have  cosolidated gold tables, one per column and one per table with the "latest" lineage info?" / "the gold should be a table not an mv from starrocks , so it gets incrementaly updated" / "proceed"
**AI Response**: "Requirements FR-5 (gold tables, incremental) and FR-6 (copy_task, reset) added; rules LR-24 to LR-28. Platform: LAKEHOUSE_JOB_NAME (PR #10). Audit: copy_task in four bronze notebooks; reset ops notebook and manual workflow per subproject (confirm=<environment>, DELETE + expire_snapshots + checkpoints); silver streams skip delete snapshots; gold_processing.py with lineage_table_latest and lineage_column_latest (latest-views SQL first validated in StarRocks, then replaced by tables as requested). 519 tests pass; real-Spark smoke run of gold, incremental reruns and reset with fresh reload identical. The deletion itself is run by the user through the reset workflows after the uat merge."
**Context**: CONSTRUCTION - Build and Test.
**User**: cdiogo1979
**Email**: cdiogo@gmail.com

---

## Build and Test: reset trigger instructions
**Timestamp**: 2026-12-02T18:00:00Z
**User Input**: "audit-uat-lineage_reset failed"
**AI Response**: "The run's task_args held {"task_args": {...}} (the full configuration entered into the trigger form's task_args field, so wrapped twice); the platform refused it in create_cluster and nothing was deleted. The instructions in the four reset workflows, notebooks and README now give the form-field value and the raw-JSON form separately (PR into uat)."
**Context**: CONSTRUCTION - Build and Test.
**User**: cdiogo1979
**Email**: cdiogo@gmail.com

---

## DataFrame-only rewrite, no counts, column lineage
**Timestamp**: 2026-12-02T19:45:00Z
**User Input**: "colecting to pandas and then creating a dataframe is not the desired process, also it should be read as rdd , stick to dataframe" / (scope) "All audit silvers + TPC-H", "Spark built-ins, UDFs if needed (Recommended)" / "openlineage should be able to pick column lineage , check why that is not the case" / "go with option 1 and finish the rewrite" / "doing counts on dataframes being processed , is highly inificnent (spark is lazy and cause the execution to be done multiple times). Check where you are doing that . for elt jobs dont care about number of rows read and written , wither they are part of spark metrics/table hostory or they should not be calculated"
**AI Response**: "All four silver jobs rewritten DataFrame-only (lineage in Spark SQL; starrocks, polaris, airflow with their Python rules as UDFs); counts, collects and caches removed from silver, gold and reset; tests/spark added (runtime image). Platform: OpenLineage column lineage extension (opensource-lakehouse-infra PR #10). TPC-H silver follows in the sample product."
**Context**: CONSTRUCTION - Build and Test changes.
**User**: cdiogo1979
**Email**: cdiogo@gmail.com

---

## Production: lineage silver out of memory
**Timestamp**: 2026-12-02T19:10:00Z
**User Input**: "merged both , this task is failing http://localhost:8085/dags/audit-main-lineage_audit/runs/scheduled__2026-12-02T17:05:00+00:00/tasks/submit_lineage_load"
**AI Response**: "OutOfMemoryError with the 1 GB driver on production's first lineage silver run (2,851 events, 179 MB; the lineage bronze job's own events were 10.9 MB each because a file stream names every file it reads). Fixed here: each silver table parses only its own fields (SILVER_SCHEMA: column lineage only for lineage_column), and column inputs are resolved by a join instead of a per-row search over all datasets. Reproduced on a copy of the production bucket with a 1 GB driver: run 885, dataset 5,297, column 278,440 rows, all within 1 GB; identical rows to the original implementation on the comparison set. Platform: LineageBucketInputs transformer stops the large events (opensource-lakehouse-infra PR #10)."
**Context**: DEPLOY - production verification.
**User**: cdiogo1979
**Email**: cdiogo@gmail.com

---

## Production: lineage views not refreshing
**Timestamp**: 2026-12-02T19:15:00Z
**User Input**: "tcph seems lienage seems to be fine in uat but not in main , is there a pr missing??"
**AI Response**: "No PR missing: production TPC-H events carry bronze column lineage, and audit-main-lineage_audit loaded them (bronze, silver, gold succeeded since 18:45). The three mv_lineage_* views had REFRESH ASYNC START('2026-12-03 00:15:00'), a future start, so StarRocks filled them only at creation (prod last refresh 17:35/18:50, uat 12:20). Start set to 2026-12-02 00:15:00; a test now refuses any view whose refresh starts in the future. The changed files make the platform rebuild the views on the next deploy."
**Context**: DEPLOY - production verification.
**User**: cdiogo1979
**Email**: cdiogo@gmail.com

---
