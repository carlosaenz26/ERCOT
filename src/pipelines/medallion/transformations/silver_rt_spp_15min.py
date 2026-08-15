from pyspark import pipelines as dp
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

from ercot_ingest.pipeline_conf import fq_name

spark = SparkSession.builder.getOrCreate()
TABLE = fq_name(spark, "silver_schema", "rt_spp_15min")

PAYLOAD = T.StructType(
    [
        T.StructField("deliveryDate", T.StringType()),
        T.StructField("DeliveryDate", T.StringType()),
        T.StructField("deliveryHour", T.IntegerType()),
        T.StructField("DeliveryHour", T.IntegerType()),
        T.StructField("deliveryInterval", T.IntegerType()),
        T.StructField("DeliveryInterval", T.IntegerType()),
        T.StructField("settlementPointName", T.StringType()),
        T.StructField("SettlementPointName", T.StringType()),
        T.StructField("settlementPointType", T.StringType()),
        T.StructField("SettlementPointType", T.StringType()),
        T.StructField("settlementPointPrice", T.DoubleType()),
        T.StructField("SettlementPointPrice", T.DoubleType()),
        T.StructField("DSTFlag", T.StringType()),
    ]
)


@dp.table(
    name=TABLE,
    comment="15-minute real-time settlement point prices (NP6-905-CD).",
    cluster_by=["interval_start", "settlement_point"],
    table_properties={"quality": "silver", "delta.enableRowTracking": "true"},
)
@dp.expect_or_drop("has_point", "settlement_point IS NOT NULL")
def rt_spp_15min():
    payload = F.from_json(F.col("payload_json"), PAYLOAD)
    hour = F.coalesce(F.col("p.deliveryHour"), F.col("p.DeliveryHour"))
    interval = F.coalesce(F.col("p.deliveryInterval"), F.col("p.DeliveryInterval"))
    delivery = F.coalesce(F.col("p.deliveryDate"), F.col("p.DeliveryDate"))
    start = (
        F.to_timestamp(delivery)
        + (hour - F.lit(1)) * F.expr("INTERVAL 1 HOURS")
        + (interval - F.lit(1)) * F.expr("INTERVAL 15 MINUTES")
    )
    return (
        spark.readStream.table("landing_events")
        .filter("dataset_id = 'rt_spp_15min'")
        .select("extract_id", "source", "extracted_at", payload.alias("p"))
        .select(
            start.alias("interval_start"),
            (start + F.expr("INTERVAL 15 MINUTES")).alias("interval_end"),
            F.coalesce(
                F.col("p.settlementPointName"), F.col("p.SettlementPointName")
            ).alias("settlement_point"),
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
