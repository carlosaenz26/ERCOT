from pyspark import pipelines as dp
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

from ercot_ingest.pipeline_conf import fq_name

spark = SparkSession.builder.getOrCreate()
TABLE = fq_name(spark, "silver_schema", "rt_energy_storage")

PAYLOAD = T.StructType(
    [
        T.StructField("timestamp", T.StringType()),
        T.StructField("totalCharging", T.DoubleType()),
        T.StructField("totalDischarging", T.DoubleType()),
        T.StructField("netOutput", T.DoubleType()),
        T.StructField("dstFlag", T.StringType()),
        T.StructField("dayPart", T.StringType()),
    ]
)


@dp.table(
    name=TABLE,
    comment="System-wide ESR charging, discharging, and net output.",
    cluster_by=["interval_start"],
    table_properties={"quality": "silver", "delta.enableRowTracking": "true"},
)
@dp.expect_or_drop("has_timestamp", "interval_start IS NOT NULL")
def rt_energy_storage():
    payload = F.from_json(F.col("payload_json"), PAYLOAD)
    return (
        spark.readStream.table("landing_events")
        .filter("dataset_id = 'rt_energy_storage'")
        .select("extract_id", "source", "extracted_at", payload.alias("p"))
        .select(
            F.to_timestamp(F.col("p.timestamp")).alias("interval_start"),
            (F.to_timestamp(F.col("p.timestamp")) + F.expr("INTERVAL 5 MINUTES")).alias(
                "interval_end"
            ),
            F.col("p.totalCharging").alias("charging_mw"),
            F.col("p.totalDischarging").alias("discharging_mw"),
            F.col("p.netOutput").alias("net_output_mw"),
            F.col("p.dstFlag").alias("dst_flag"),
            F.col("p.dayPart").alias("day_part"),
            F.col("source"),
            F.col("extract_id"),
            F.col("extracted_at"),
        )
    )
