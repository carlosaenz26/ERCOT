from pyspark import pipelines as dp
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

from ercot_ingest.pipeline_conf import fq_name

spark = SparkSession.builder.getOrCreate()
TABLE = fq_name(spark, "silver_schema", "dam_spp")

PAYLOAD = T.StructType(
    [
        T.StructField("deliveryDate", T.StringType()),
        T.StructField("DeliveryDate", T.StringType()),
        T.StructField("hourEnding", T.StringType()),
        T.StructField("HourEnding", T.StringType()),
        T.StructField("settlementPoint", T.StringType()),
        T.StructField("SettlementPoint", T.StringType()),
        T.StructField("settlementPointType", T.StringType()),
        T.StructField("SettlementPointType", T.StringType()),
        T.StructField("settlementPointPrice", T.DoubleType()),
        T.StructField("SettlementPointPrice", T.DoubleType()),
        T.StructField("DSTFlag", T.StringType()),
    ]
)


@dp.table(
    name=TABLE,
    comment="Day-ahead hourly settlement point prices (NP4-190-CD).",
    cluster_by=["interval_start", "settlement_point"],
    table_properties={"quality": "silver", "delta.enableRowTracking": "true"},
)
@dp.expect_or_drop("has_point", "settlement_point IS NOT NULL")
def dam_spp():
    payload = F.from_json(F.col("payload_json"), PAYLOAD)
    hour_raw = F.coalesce(F.col("p.hourEnding"), F.col("p.HourEnding"))
    hour = F.when(
        F.length(hour_raw) >= 3, F.substring(hour_raw, 1, 2).cast("int")
    ).otherwise(hour_raw.cast("int"))
    delivery = F.coalesce(F.col("p.deliveryDate"), F.col("p.DeliveryDate"))
    start = F.to_timestamp(delivery) + (hour - F.lit(1)) * F.expr("INTERVAL 1 HOURS")
    return (
        spark.readStream.table("landing_events")
        .filter("dataset_id = 'dam_spp'")
        .select("extract_id", "source", "extracted_at", payload.alias("p"))
        .select(
            start.alias("interval_start"),
            (start + F.expr("INTERVAL 1 HOURS")).alias("interval_end"),
            F.coalesce(F.col("p.settlementPoint"), F.col("p.SettlementPoint")).alias(
                "settlement_point"
            ),
            F.coalesce(
                F.col("p.settlementPointType"), F.col("p.SettlementPointType")
            ).alias("settlement_point_type"),
            F.coalesce(
                F.col("p.settlementPointPrice"), F.col("p.SettlementPointPrice")
            ).alias("spp_usd_mwh"),
            F.col("p.DSTFlag").alias("dst_flag"),
            F.col("source"),
            F.col("extract_id"),
            F.col("extracted_at"),
        )
    )
