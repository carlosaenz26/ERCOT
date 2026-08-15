from pyspark import pipelines as dp
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

from ercot_ingest.pipeline_conf import fq_name

spark = SparkSession.builder.getOrCreate()
TABLE = fq_name(spark, "silver_schema", "rt_load_supply_demand")

PAYLOAD = T.StructType(
    [
        T.StructField("epoch", T.LongType()),
        T.StructField("demand", T.DoubleType()),
        T.StructField("forecast", T.IntegerType()),
        T.StructField("capacity", T.DoubleType()),
        T.StructField("available", T.DoubleType()),
        T.StructField("lastUpdated", T.StringType()),
    ]
)


@dp.table(
    name=TABLE,
    comment="5-minute ERCOT system demand and capacity from the public dashboard.",
    cluster_by=["interval_start"],
    table_properties={"quality": "silver", "delta.enableRowTracking": "true"},
)
@dp.expect_or_drop("has_demand", "demand_mw IS NOT NULL")
def rt_load_supply_demand():
    payload = F.from_json(F.col("payload_json"), PAYLOAD)
    return (
        spark.readStream.table("landing_events")
        .filter("dataset_id = 'rt_load_supply_demand'")
        .select("extract_id", "source", "extracted_at", payload.alias("p"))
        .select(
            F.to_timestamp(F.from_unixtime(F.col("p.epoch") / 1000)).alias(
                "interval_end"
            ),
            (
                F.to_timestamp(F.from_unixtime(F.col("p.epoch") / 1000))
                - F.expr("INTERVAL 5 MINUTES")
            ).alias("interval_start"),
            F.col("p.demand").alias("demand_mw"),
            F.col("p.capacity").alias("committed_capacity_mw"),
            F.col("p.available").alias("available_capacity_mw"),
            (F.col("p.forecast") == 1).alias("is_forecast"),
            F.col("p.lastUpdated").alias("source_last_updated"),
            F.col("source"),
            F.col("extract_id"),
            F.col("extracted_at"),
        )
    )
