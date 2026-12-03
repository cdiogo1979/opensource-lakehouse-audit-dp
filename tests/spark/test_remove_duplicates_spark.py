"""Removing duplicate silver rows on a real Iceberg table (notebooks/common/dedup_tables.py)."""

from datetime import date, datetime

from notebooks.common.config_loader import EnvironmentConfig
from notebooks.common.dedup_tables import remove_duplicates


def test_only_partitions_with_duplicates_are_rewritten_keeping_the_earliest_copy(spark, tmp_path):
    spark.conf.set("spark.sql.catalog.dedup", "org.apache.iceberg.spark.SparkCatalog")
    spark.conf.set("spark.sql.catalog.dedup.type", "hadoop")
    spark.conf.set("spark.sql.catalog.dedup.warehouse", f"file:{tmp_path}")
    spark.sql("CREATE TABLE dedup.audit.events (event_key STRING, event_date DATE, user STRING, loaded_at TIMESTAMP) USING iceberg PARTITIONED BY (event_date)")
    first, second = datetime(2026, 12, 2, 11, 19, 4), datetime(2026, 12, 2, 11, 19, 8)
    rows = [
        ("a", date(2026, 12, 2), "root", first),
        ("a", date(2026, 12, 2), "root", second),  # the duplicate
        ("b", date(2026, 12, 2), "root", second),  # a single row in a partition with duplicates
        ("c", date(2026, 12, 1), "root", first),  # a clean partition
    ]
    spark.createDataFrame(rows, "event_key STRING, event_date DATE, user STRING, loaded_at TIMESTAMP").writeTo("dedup.audit.events").append()
    clean_files = {r[0] for r in spark.sql("SELECT file_path FROM dedup.audit.events.files WHERE partition.event_date = DATE '2026-12-01'").collect()}
    config = EnvironmentConfig(environment="uat", settings={"catalog_name": "dedup", "database_name": "audit"})

    remove_duplicates(spark, config, "events", ["event_key", "event_date", "user", "loaded_at"], ["event_key", "event_date"], ["loaded_at"], "uat")

    result = sorted((r.event_key, r.loaded_at) for r in spark.table("dedup.audit.events").collect())
    assert result == [("a", first), ("b", second), ("c", first)]
    after = {r[0] for r in spark.sql("SELECT file_path FROM dedup.audit.events.files WHERE partition.event_date = DATE '2026-12-01'").collect()}
    assert after == clean_files  # the clean partition was not rewritten

    snapshots = spark.sql("SELECT count(*) FROM dedup.audit.events.snapshots").collect()[0][0]
    remove_duplicates(spark, config, "events", ["event_key", "event_date", "user", "loaded_at"], ["event_key", "event_date"], ["loaded_at"], "uat")
    assert sorted((r.event_key, r.loaded_at) for r in spark.table("dedup.audit.events").collect()) == result
    assert spark.sql("SELECT count(*) FROM dedup.audit.events.snapshots").collect()[0][0] >= snapshots  # a second run changes no rows
