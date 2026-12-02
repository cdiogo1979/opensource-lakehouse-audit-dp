# Services — Spark Lineage Audit

No new service. The workflow `lineage_audit` runs in the platform's Airflow: one Spark container per run, the reader key for `lakehouse-lineage` mounted by the platform because `data-products/audit.yaml` reads `spark_lineage`, and set by `create_spark_session` as the S3A key of that bucket only. StarRocks refreshes the gold views from the silver Iceberg tables.
