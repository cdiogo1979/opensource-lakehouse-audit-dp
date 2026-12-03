# Functional Design Plan — `lineage`

Input: requirements FR-1 to FR-4; Application Design AD-1 to AD-8; live events in `lakehouse-lineage` (2026-12-02: 112 `default/uat` events from `default-uat-tpch_medallion`, 246 `audit` events from the scheduled audit DAGs).

Live facts:
- application events: `jobType.jobType` = `APPLICATION`, `spark_applicationDetails` (application ID, app name, user), parent = the Airflow task, `parent.root` = the same task;
- action events: job `<app name>.<action>.<table>`, `jobType` `SQL_JOB` or `JOB`, parent = the application run, `parent.root` = the Airflow task; `sql` on SQL actions;
- datasets: `catalog.name` = Polaris catalog, `symlinks` `<namespace>.<table>` type `TABLE`, `version.datasetVersion` = snapshot ID, `outputStatistics` / `inputStatistics`, `columnLineage.fields.<field>.inputFields[]` with `transformations[]` (`type`, `subtype`, `description`, `masking`);
- `foreachBatch` MERGE: the target is input and output of the same event.

Answered with the recommended options under the user's standing instruction:

## Q1 Run level
A) `application` when `job.facets.jobType.jobType` is `APPLICATION`, else `action` (Recommended)
B) From the job name (no `.` → application)

[Answer]: A

## Q2 Column edges without a transformation
A) Kept, with empty-string type and subtype in the key, so the insert-only key is never null (Recommended)
B) Dropped

[Answer]: A

## Q3 Gold column edges
A) Per day (`mv_lineage_column_edge_day`, partitioned like every gold view); "current" edges are the latest days (Recommended)
B) One unpartitioned view of current edges

[Answer]: A

## Q4 Silver partition
A) `event_date` = the day in the object key (UTC day of the session or task start), write-once (Recommended)
B) The event time's day per event

[Answer]: A
