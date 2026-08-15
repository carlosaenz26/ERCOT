from pyspark import pipelines as dp
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from ercot_ingest.pipeline_conf import fq_name

spark = SparkSession.builder.getOrCreate()
TABLE = fq_name(spark, "gold_schema", "market_latest")
LMP = fq_name(spark, "silver_schema", "rt_lmp_settlement_point")
LOAD = fq_name(spark, "silver_schema", "rt_load_supply_demand")
ESR = fq_name(spark, "silver_schema", "rt_energy_storage")


@dp.materialized_view(
    name=TABLE,
    comment="Latest ERCOT market snapshot for BESS dispatch features (hubs + system load + ESR).",
    cluster_by=["as_of"],
)
def market_latest():
    hubs = (
        spark.read.table(LMP)
        .filter("settlement_point_type IN ('HU', 'AH', 'SH', 'Trading Hub')")
        .groupBy("settlement_point")
        .agg(
            F.max("interval_start").alias("interval_start"),
            F.max_by("lmp_usd_mwh", "interval_start").alias("lmp_usd_mwh"),
        )
    )
    load = (
        spark.read.table(LOAD)
        .filter("is_forecast = false OR is_forecast IS NULL")
        .orderBy(F.desc("interval_start"))
        .limit(1)
        .select(
            F.col("interval_start").alias("load_interval_start"),
            "demand_mw",
            "committed_capacity_mw",
            "available_capacity_mw",
        )
    )
    esr = (
        spark.read.table(ESR)
        .orderBy(F.desc("interval_start"))
        .limit(1)
        .select(
            F.col("interval_start").alias("esr_interval_start"),
            "charging_mw",
            "discharging_mw",
            "net_output_mw",
        )
    )
    return hubs.crossJoin(load).crossJoin(esr).withColumn("as_of", F.current_timestamp())
