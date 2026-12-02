# Code Generation Plan — `lineage`

- [x] 1. L1 `notebooks/common/lineage_audit.py`: contracts, object keys, event times, runs, datasets, columns, reductions
- [x] 2. L2 `notebooks/workload/lineage/deploy/deploy_bronze_tables.py`
- [x] 3. L3 `notebooks/workload/lineage/bronze/bronze_ingestion.py` (file stream, Spark SQL fields)
- [x] 4. L4 `notebooks/workload/lineage/silver/silver_processing.py` (three streams, field-wise run merge, coalescing dataset merge, insert-only columns)
- [x] 5. L6 `workflows/lineage/lineage_audit.json` (:05), `lineage_deploy.json`
- [x] 6. L5 `materialized_views/lineage/mv_lineage_{table_edge_day,column_edge_day,run_day}.sql` (:15)
- [x] 7. L7 `configs/{dev,uat,prod}.yml`: `lineage_source`
- [x] 8. L8 tests `tests/lineage/` (`lineage_testing.py` loader, synthetic events, examples, Hypothesis properties P-1 to P-7, notebooks with fakes, workflows and views); `tests/airflow` schedule test updated for four loads
- [x] 9. Real-Spark smoke run of the three notebooks on 701 real event files (runtime image, local Iceberg catalog)
- [x] 10. `README.md` (layout, `lineage` subproject), `AGENTS.md` (subproject list, test loader)
- [x] 11. Code summary
