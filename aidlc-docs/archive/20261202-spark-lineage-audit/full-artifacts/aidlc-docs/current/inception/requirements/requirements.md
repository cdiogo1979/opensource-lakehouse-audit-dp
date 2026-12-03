# Requirements — Spark Lineage Audit (`20261202-spark-lineage-audit`)

Paired with the platform intent `20261202-spark-openlineage-capture`, whose FR-2 to FR-4 are this intent's source contract, verified against live events on 2026-12-02 (platform Build and Test):
- bucket `lakehouse-lineage`, one compact JSON event per object `<product>/<environment>/<yyyy-mm-dd UTC>/<root-run-id>/<epoch-ms>.json` (the folder is the Airflow task attempt's run ID, or a new one per Jupyter session), kept 30 days, read through `platform_sources.spark_lineage` with the S3A reader key that `create_spark_session` sets;
- job namespace `lakehouse.<product>.<environment>`; two job levels per Spark application: the application job `<app name>` (parent: the Airflow task `<dag_id>.<task_id>`) and one job per action `<app name>.<action>.<table>` (parent: the application job); `run.facets.parent.root` names the Airflow task on both;
- `spark_applicationDetails` (application ID, app name, user) on application events; `jobType`, and `sql` on SQL actions;
- datasets: namespace `s3://<bucket>`, name = storage path `<warehouse>/<namespace>/<table>`; facets `catalog` (`name` = Polaris catalog), `symlinks` (`<namespace>.<table>`), `version` (the Iceberg snapshot ID), `schema`, `columnLineage`, `inputStatistics` / `outputStatistics`;
- event types START, RUNNING, COMPLETE (FAIL and ABORT possible).

Platform findings that shape this intent: collected-row sources (`createDataFrame`) have no input dataset, and a `foreachBatch` `MERGE` shows only its target as input (with identity column lineage from the target itself). That covers the TPC-H bronze and silver jobs and this product's own jobs. User decisions:
- option 1, a normal bronze and silver like the other audit sources;
- subproject `lineage`;
- column-level lineage wanted.

## FR-1 Bronze
1. **Ingest:** a new subproject `lineage`. Bronze `lineage_openlineage_event_s3_brz` appends every event file: the raw event JSON, its object key, the product, environment and day from the key, the event time, type and run ID, `copied_at` and `copy_task`. It's created by a `deploy/` notebook and filled by a Spark file stream on the bucket (`availableNow`, checkpoint `<checkpoint_path>/lineage/<source>`), which processes only new files. A file that isn't a valid event is kept with its key and a parse error, never dropped silently.
2. **Scope:** every product and environment (one platform bucket); every environment of the audit product pulls the same stream, as for its other sources.
3. **Catch-up:** gaps up to the bucket's 30 days are caught up; older events are gone.

## FR-2 Silver
1. **`lineage_run`:** one row per Spark run (OpenLineage run id) at its latest state:
   - job namespace and name, product, environment;
   - level (application or action), the parent run, and the root: the Airflow DAG and task from `parent.root` (none for Jupyter);
   - Spark application ID (the join to the Polaris reports) and app name, start, end, final state.
2. **`lineage_dataset`:** one row per run, dataset and direction (input or output): the dataset namespace and name, resolved to catalog, namespace and table from the `catalog` and `symlinks` facets (else from the storage path), the Iceberg snapshot ID, and row and file counts. An input that is also the run's output (the `foreachBatch` `MERGE` target) is flagged `self_reference`, so gold can leave it out of edges.
3. **`lineage_column`:** one row per run, output column and input column (column lineage), with the transformation type, subtype and description when OpenLineage gives them; edges from a `self_reference` input are flagged likewise.
4. **Idempotency:** silver tolerates repeated, out-of-order and partial events (START, RUNNING, COMPLETE, FAIL); merges are idempotent.

## FR-3 Gold (StarRocks views, as the other subprojects)
- **Table lineage:** edges between tables (input → output) per day, with job and run counts, without `self_reference` edges.
- **Column lineage:** current edges (input column → output column).
- **Runs:** runs per job and day with their state.

The views are designed for the semantic model and the AI agent to use later.

## FR-5 Latest lineage, gold tables (added 2026-12-02 during Build and Test)
User: "can have consolidated gold tables, one per column and one per table with the "latest" lineage info" / "the gold should be a table not an mv from starrocks , so it gets incrementaly updated".
1. **`lineage_table_latest`** (Iceberg): one row per table Spark wrote data to, with its latest write and that write's input tables.
2. **`lineage_column_latest`** (Iceberg): one row per column of each such table, with the input columns and transformations of the latest run that reported lineage for it.
3. **Incremental**: a run recomputes only the tables whose silver rows changed since the gold table's watermark, and merges them.

## FR-6 Copy task and fresh load (added 2026-12-02, all four subprojects)
User: "go ahead with all four and the delete the existing data for a fresh load".
1. **`copy_task`**: every bronze row records the Airflow task `<dag_id>.<task_id>` (from the platform's `LAKEHOUSE_JOB_NAME`, platform PR #10), or `jupyter.<notebook>`.
2. **Reset**: a manual, irreversible workflow `<project>_reset` per subproject empties its tables and checkpoints, confirmed by the task argument `confirm=<environment>`; the next load reloads what each source still holds (StarRocks 7 days, Polaris and lineage 30 days, Airflow everything). Run by the user in uat, then prod.

## FR-4 Access
As the product today: owners and developers read the namespace; analysts read only the prod MV database views.

## Non-functional requirements
- **Security:** event content (SQL text, Spark properties) stays in silver, with secret values redacted as in the other subprojects; gold shows names only. The reader key comes from the platform and never appears in code, logs or tables.
- **Testing:**
  - example and Hypothesis tests for the event parsing;
  - notebook tests with fakes;
  - uat and prod checks against events from real runs.

## Out of scope
- Changing jobs so that their sources appear (TPC-H silver, this product's own silver): a follow-up per product.
- Jupyter-specific attribution beyond the namespace's `dev` environment and the app's user name.
