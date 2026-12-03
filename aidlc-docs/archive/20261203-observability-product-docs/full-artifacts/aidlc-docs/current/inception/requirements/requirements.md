# Requirements — Observability Product Docs (`20261203-observability-product-docs`)

User: "create a small intent, to focus on updating the documentation of the platform focusing on the obervability . also enrich the documentation of the observability data product as needed". Paired with opensource-lakehouse-infra `20261203-observability-docs`.

The README documents each subproject separately (starrocks, polaris, airflow, lineage); it has no overview of the product, no "how do I answer this question", and no guidance on joining sources.

## FR-1 Product overview (top of the README)
1. What the product answers (who read or changed which table, which runs failed and why, where a column comes from) and for whom (owners, developers, analysts through the production views).
2. One diagram of the four sources, from the platform's capture through bronze, silver and gold, with schedules (minutes 5, 20, 35, 50; views).
3. A table catalog: every bronze, silver and gold table and view per subproject, with grain and retention, in one place.

## FR-2 Using the data
1. Where to query: StarRocks catalogs per environment (`lakehouse`, `lakehouse_uat`, `lakehouse_dev` with `audit_lh*`), the MV databases for analysts, Jupyter; who sees what.
2. Example queries for typical questions, checked against real data: who queried or changed a table, failed runs and tasks, slow queries, what a job reads and writes, column lineage of a table, recent writes to a table.
3. Joining sources: Spark application ID (lineage runs and Polaris reports), Airflow DAG and task (lineage roots and task tries), `copy_task`, principals and actor types, snapshot IDs.
4. Each audit environment holds every product's records; `catalog` / `environment` columns tell them apart.

## FR-3 Operating the product
Schedules and catch-up windows per source (source retention), first deployment, the reset workflows, reprocessing a table, the known limits in one list (lineage of bronze jobs built from fetched rows, view refresh, sleep-related failures).

## FR-4 Consistency
Subproject sections reviewed against the code and corrected; links to the platform's new observability reference.

## Non-functional
Documentation only; no secrets, passwords or unmasked SQL text in examples; examples run before they are published.
