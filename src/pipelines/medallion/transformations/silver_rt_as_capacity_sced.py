from pyspark import pipelines as dp
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

from ercot_ingest.pipeline_conf import fq_name

spark = SparkSession.builder.getOrCreate()
TABLE = fq_name(spark, "silver_schema", "rt_as_capacity_sced")

PAYLOAD = T.StructType(
    [
        T.StructField("SCEDTimestamp", T.StringType()),
        T.StructField("RepeatedHourFlag", T.StringType()),
        T.StructField("ASType", T.StringType()),
        T.StructField("AncillaryType", T.StringType()),
        T.StructField("MCPC", T.DoubleType()),
        T.StructField("ClearingPrice", T.DoubleType()),
    ]
)


@dp.table(
    name=TABLE,
    comment="RTC+B real-time capacity clearing prices by SCED interval (NP6-332-CD).",
    cluster_by=["interval_start", "as_type"],
    table_properties={"quality": "silver", "delta.enableRowTracking": "true"},
)
@dp.expect_or_drop("has_as_type", "as_type IS NOT NULL")
def rt_as_capacity_sced():
    payload = F.from_json(F.col("payload_json"), PAYLOAD)
    return (
        spark.readStream.table("landing_events")
        .filter("dataset_id = 'rt_as_capacity_sced'")
        .select("extract_id", "source", "extracted_at", payload.alias("p"))
        .select(
            F.to_timestamp(F.col("p.SCEDTimestamp")).alias("interval_start"),
            (
                F.to_timestamp(F.col("p.SCEDTimestamp")) + F.expr("INTERVAL 5 MINUTES")
            ).alias("interval_end"),
            F.coalesce(F.col("p.ASType"), F.col("p.AncillaryType")).alias("as_type"),
            F.coalesce(F.col("p.MCPC"), F.col("p.ClearingPrice")).alias("mcpc_usd_mw"),
            F.col("p.RepeatedHourFlag").alias("repeated_hour_flag"),
            F.lit("USD/MW").alias("unit"),
            F.col("source"),
            F.col("extract_id"),
            F.col("extracted_at"),
        )
    )
