from datetime import datetime, timedelta, timezone
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, IntegerType, StringType, StructField, StructType, TimestampType

spark = (
    SparkSession.builder.appName("ColdGuard-Gold-Materialize")
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    .config("spark.sql.shuffle.partitions", "2")
    .getOrCreate()
)

base_ts = datetime(2026, 12, 21, 8, 0, tzinfo=timezone.utc)
rows = []
shipments = [
    ("SHP-2026-001", "TRUCK-MA-010", "evfwg", 2.8, 0.0, 120),
    ("SHP-2026-002", "TRUCK-MA-042", "evfwg", 11.4, 0.65, 240),  # primary anomaly scenario
    ("SHP-2026-003", "TRUCK-MA-018", "evfwe", 3.5, 0.05, 180),
    ("SHP-2026-004", "TRUCK-MA-042", "evfwg", 10.2, 0.50, 210),
    ("SHP-2026-005", "TRUCK-MA-021", "ey415", 4.1, 0.10, 150),
    ("SHP-2026-006", "TRUCK-MA-033", "evfwg", 3.1, 0.0, 135),
    ("SHP-2026-007", "TRUCK-MA-042", "evfwe", 9.8, 0.45, 195),
    ("SHP-2026-008", "TRUCK-MA-010", "ey415", 2.4, 0.0, 110),
    ("SHP-2026-009", "TRUCK-MA-018", "evfwg", 8.9, 0.40, 200),
    ("SHP-2026-010", "TRUCK-MA-021", "evfwg", 3.8, 0.08, 160),
    ("SHP-2026-011", "TRUCK-MA-033", "evfwe", 9.5, 0.55, 225),
    ("SHP-2026-012", "TRUCK-MA-010", "evfwg", 2.9, 0.0, 140),
]

for idx, (shp, truck, geo, base_temp, anom_rate, dur) in enumerate(shipments):
    for k in range(6):
        is_anom = 1 if (k / 6.0) < anom_rate else 0
        temp = base_temp + (3.2 if is_anom else -0.6 * (k % 2))
        ts = base_ts + timedelta(minutes=idx * 30 + k * 15)
        rows.append((
            f"evt-{idx:02d}-{k:02d}",
            f"SEN-{truck[-3:]}",
            truck,
            shp,
            ts,
            float(round(temp, 2)),
            float(80.0 + (k % 5)),
            33.5731,
            -7.5898,
            geo,
            int(dur),
            is_anom,
        ))

schema = StructType([
    StructField("event_id", StringType(), False),
    StructField("sensor_id", StringType(), False),
    StructField("truck_id", StringType(), False),
    StructField("shipment_id", StringType(), False),
    StructField("event_time", TimestampType(), False),
    StructField("temperature", DoubleType(), False),
    StructField("humidity", DoubleType(), False),
    StructField("latitude", DoubleType(), False),
    StructField("longitude", DoubleType(), False),
    StructField("geohash_p5", StringType(), False),
    StructField("duration_minutes", IntegerType(), False),
    StructField("is_thermal_anomaly", IntegerType(), False),
])

fact_tel = (
    spark.createDataFrame(rows, schema=schema)
    .withColumn("ingested_at", F.current_timestamp())
    .withColumn("date_key", F.date_format("event_time", "yyyyMMdd").cast("int"))
)
fact_tel.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save("lakehouse/silver/telemetry")
fact_tel.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save("lakehouse/gold/fact_telemetry")

fact_ship = fact_tel.groupBy("shipment_id", "truck_id", "geohash_p5", "date_key").agg(
    F.round(F.avg("temperature"), 2).alias("avg_temp_c"),
    F.round(F.min("temperature"), 2).alias("min_temp_c"),
    F.round(F.max("temperature"), 2).alias("max_temp_c"),
    F.count("event_id").alias("telemetry_count"),
    F.sum("is_thermal_anomaly").alias("anomaly_count"),
    F.max("duration_minutes").alias("duration_minutes"),
).withColumn(
    "excursion_rate",
    F.round(F.col("anomaly_count") / F.greatest(F.col("telemetry_count"), F.lit(1)), 4),
)
fact_ship.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save("lakehouse/gold/fact_shipments")

fact_risk = fact_ship.select(
    "shipment_id",
    "truck_id",
    "geohash_p5",
    "date_key",
    "avg_temp_c",
    "max_temp_c",
    "excursion_rate",
    "anomaly_count",
    "duration_minutes",
    F.when((F.col("max_temp_c") > 8.0) & (F.col("anomaly_count") >= 2), 1).otherwise(0).alias("high_spoilage_risk_label"),
    F.lit("synthetic_rule_v1").alias("label_origin"),
)
fact_risk.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save("lakehouse/gold/fact_spoilage_risk")

fact_tel.select("truck_id").distinct().withColumn("truck_sk", F.sha2("truck_id", 256)).write.format("delta").mode("overwrite").save("lakehouse/gold/dim_truck")
fact_tel.select("date_key", F.to_date("event_time").alias("full_date")).distinct().write.format("delta").mode("overwrite").save("lakehouse/gold/dim_date")
fact_tel.select(F.col("geohash_p5").alias("geo_zone_id")).distinct().write.format("delta").mode("overwrite").save("lakehouse/gold/dim_geo_zone")

print("Gold tables written: fact_telemetry, fact_shipments, fact_spoilage_risk, dim_truck, dim_date, dim_geo_zone")
spark.stop()