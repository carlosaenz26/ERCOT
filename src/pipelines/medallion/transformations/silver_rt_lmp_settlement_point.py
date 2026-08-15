from pyspark import pipelines as dp
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

from ercot_ingest.pipeline_conf import fq_name

spark = SparkSession.builder.getOrCreate()
TABLE = fq_name(spark, "silver_schema", "rt_lmp_settlement_point")

PAYLOAD = T.StructType(
    [
        T.StructField("SCEDTimestamp", T.StringType()),
        T.StructField("RepeatedHourFlag", T.StringType()),
        T.StructField("SettlementPoint", T.StringType()),
        T.StructField("SettlementPointType", T.StringType()),
        T.StructField("Location", T.StringType()),
        T.StructField("LocationType", T.StringType()),
        T.StructField("LMP", T.DoubleType()),
    ]
)


@dp.table(
    name=TABLE,
    comment="5-minute SCED LMPs at settlement points (NP6-788-CD).",
    cluster_by=["interval_start", "settlement_point"],
    table_properties={"quality": "silver", "delta.enableRowTracking": "true"},
)
@dp.expect_or_drop("has_point", "settlement_point IS NOT NULL")
@dp.expect_or_drop("has_lmp", "lmp_usd_mwh IS NOT NULL")
def rt_lmp_settlement_point():
    payload = F.from_json(F.col("payload_json"), PAYLOAD)
    return (
        spark.readStream.table("landing_events")
        .filter("dataset_id = 'rt_lmp_settlement_point'")
        .select(
            "extract_id",
            "source",
            "extracted_at",
            payload.alias("p"),
        )
        .select(
            F.to_timestamp(F.col("p.SCEDTimestamp")).alias("interval_start"),
            (
                F.to_timestamp(F.col("p.SCEDTimestamp")) + F.expr("INTERVAL 5 MINUTES")
            ).alias("interval_end"),
            F.coalesce(F.col("p.SettlementPoint"), F.col("p.Location")).alias(
                "settlement_point"
            ),
            F.coalesce(F.col("p.SettlementPointType"), F.col("p.LocationType")).alias(
                "settlement_point_type"
            ),
            F.col("p.LMP").alias("lmp_usd_mwh"),
            F.col("p.RepeatedHourFlag").alias("repeated_hour_flag"),
            F.lit("USD/MWh").alias("unit"),
            F.col("source"),
            F.col("extract_id"),
            F.col("extracted_at"),
        )
    )
