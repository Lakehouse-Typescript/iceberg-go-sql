import os
import sys

from pyspark.sql import SparkSession

warehouse, snapshot_ms, *phase = sys.argv[1:]
spark = (
    SparkSession.builder.master("local[2]")
    .appName("Iceberg Go SQL interoperability")
    .config("spark.jars", os.environ["SPARK_ICEBERG_JAR"])
    .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
    .config("spark.sql.catalog.local", "org.apache.iceberg.spark.SparkCatalog")
    .config("spark.sql.catalog.local.type", "hadoop")
    .config("spark.sql.catalog.local.warehouse", warehouse)
    .config("spark.sql.session.timeZone", "UTC")
    .config("spark.ui.enabled", "false")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")
try:
    if phase == ["verify"]:
        rows = spark.sql("SELECT id, kind, source FROM local.db.events ORDER BY id").collect()
        assert [(r.id, r.kind, r.source) for r in rows] == [
            (1, "go", None), (3, "updated", "spark")
        ]
    else:
        assert not phase
        rows = spark.sql("SELECT id, kind FROM local.db.events ORDER BY id").collect()
        assert [(r.id, r.kind) for r in rows] == [(1, "go"), (2, "go")]
        count = spark.sql(f"SELECT COUNT(*) FROM local.db.events TIMESTAMP AS OF {snapshot_ms}").first()[0]
        assert count == 2
        spark.sql("ALTER TABLE local.db.events ADD COLUMN source STRING")
        spark.sql(
            "INSERT INTO local.db.events VALUES "
            "(3, 'spark', TIMESTAMP '2025-01-03 12:00:00', 'spark')"
        )
        seconds = (int(snapshot_ms) + 999) // 1000
        count = spark.sql(f"SELECT COUNT(*) FROM local.db.events TIMESTAMP AS OF {seconds}").first()[0]
        assert count == 2
finally:
    spark.stop()
