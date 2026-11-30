# Requirement Verification Questions — Polaris Catalog Audit

Intent `20261126-polaris-catalog-audit`. Context: probe P-1 in `aidlc-state.md`. Polaris 1.8.0 can persist catalog events and the Iceberg scan and commit reports into its own Postgres database (tables `events`, `scan_metrics_report`, `commit_metrics_report`, already present, unused). Product code can't reach that database today. Answer with a letter after `[Answer]:`; choose the last option (Other) and describe if none fits.

## Question 1
Which Polaris data should the audit product capture?

A) All three: catalog events (creates, renames, drops, loads, grants as Polaris records them), scan reports (who read which table, snapshot, filter, columns, files and bytes) and commit reports (who wrote, operation, files and records added or removed)

B) Catalog events only

C) Scan and commit reports only

D) Other (please describe after [Answer]: tag below)

[Answer]: A

## Question 2
How should the audit product read them? (Polaris's database is reachable from the StarRocks FE, not from Spark runs or Jupyter.)

A) A StarRocks JDBC catalog over a read-only Postgres user that sees only the three tables, created by the platform; the bronze task reads it with the existing `lakehouse_starrocks.connect()`, and `platform_sources` gets a `polaris_audit` source for the grants (same pattern as the StarRocks source)

B) A direct read-only Postgres connection from workload code: a new platform helper, the Polaris database exposed on the `data-access` network, its own credentials

C) The platform copies the rows into a StarRocks internal staging table on a schedule; the bronze task reads that

D) Other (please describe after [Answer]: tag below)

[Answer]: A

## Question 3
Polaris keeps these rows forever in its own database unless something removes them. What retention should the platform apply there?

A) Delete rows older than 7 days on a platform schedule (as the StarRocks staging table); the audit product keeps everything in Iceberg

B) 30 days

C) No deletion in Polaris's database

D) Other (please describe after [Answer]: tag below)

[Answer]: B

## Question 4
What should this intent deliver in this repository?

A) A `polaris` subproject: bronze pull, silver (events, scans, commits), and masked gold views (table reads per user and day through Spark, writes per table, catalog changes), plus a cross-engine view of table access from StarRocks and Spark together

B) The same, without the cross-engine view (later intent)

C) Bronze and silver only; gold later

D) Other (please describe after [Answer]: tag below)

[Answer]: B

## Question 5
Scan reports can include a filter expression with literal values (for example `customer_id = 42`). How should it be handled?

A) Like SQL text: full filter for owners and developers in silver; gold shows only the projected columns and a masked filter (literals as `?`)

B) Never store the filter expression

C) Store it everywhere

D) Other (please describe after 