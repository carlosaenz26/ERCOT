from pyspark import pipelines as dp
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

from ercot_ingest.pipeline_conf import fq_name

spark = SparkSession.builder.getOrCreate()
TABLE = fq_name(spark, "silver_schema", "rt_fuel_mix")

PAYLOAD = T.StructType(
    [
        T.StructField("day", T.StringType()),
        T.StructField("timestamp", T.StringType()),
        T.StructField("fuel", T.StringType()),
        T.StructField("gen", T.DoubleType()),
        T.StructField("hsl", T.DoubleType()),
        T.StructField("seasonalCapacity", T.DoubleType()),
        T.StructField("lastUpdated", T.StringType()),
    ]
)


@dp.table(
    name=TABLE,
    comment="5-minute generation by fuel, including Power Storage.",
    cluster_by=["interval_start", "fuel"],
    table_properties={"quality": "silver", "delta.enableRowTracking": "true"},
)
@dp.expect_or_drop("has_fuel", "fuel IS NOT NULL")
def rt_fuel_mix():
    payload = F.from_json(F.col("payload_json"), PAYLOAD)
    return (
        spark.readStream.table("landing_events")
        .filter("dataset_id = 'rt_fuel_mix'")
        .select("extract_id", "source", "extracted_at", payload.alias("p"))
        .select(
            F.to_timestamp(F.col("p.timestamp")).alias("interval_start"),
            (F.to_timestamp(F.col("p.timestamp")) + F.expr("INTERVAL 5 MINUTES")).alias(
                "interval_end"
            ),
            F.col("p.fuel").alias("fuel"),
            F.col("p.gen").alias("generation_mw"),
            F.col("p.hsl").alias("hsl_mw"),
            F.col("p.seasonalCapacity").alias("seasonal_capacity_mw"),
            F.col("p.lastUpdated").alias("source_last_updated"),
            F.col("source"),
            F.col("extract_id"),
            F.col("extracted_at"),
        )
    )
