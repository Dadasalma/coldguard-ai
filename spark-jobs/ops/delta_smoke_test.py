import argparse
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, StringType, StructField, StructType, TimestampType


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--out", required=True)
    parser.add_argument("--app-name", default="ColdGuard-Delta-Smoke")
    args = parser.parse_args()

    spark = (
        SparkSession.builder.appName(args.app_name)
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .getOrCreate()
    )

    schema = StructType([
        StructField("event_id", StringType(), False),
        StructField("truck_id", StringType(), False),
        StructField("event_time", TimestampType(), False),
        StructField("temperature_c", DoubleType(), False),
        StructField("source", StringType(), False),
    ])
    now = datetime.now(timezone.utc).replace(tzinfo=None)
    df = spark.createDataFrame(
        [
            ("smoke-001", "TRUCK-MA-001", now, 3.5, "delta_smoke"),
            ("smoke-002", "TRUCK-MA-042", now, 8.1, "delta_smoke"),
        ],
        schema=schema,
    ).withColumn("ingested_at", F.current_timestamp())

    out = Path(args.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(str(out))
    readback = spark.read.format("delta").load(str(out))
    count = readback.count()
    distinct = readback.select("event_id").distinct().count()
    assert count == 2 and distinct == 2, f"unexpected smoke-table state: count={count}, distinct={distinct}"
    print(f"DELTA_SMOKE_OK path={out} rows={count} distinct_event_ids={distinct}")
    spark.stop()


if __name__ == "__main__":
    main()
