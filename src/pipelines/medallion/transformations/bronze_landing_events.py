from pyspark import pipelines as dp
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from ercot_ingest.pipeline_conf import landing_uri

spark = SparkSession.builder.getOrCreate()


@dp.table(
    name="landing_events",
    comment="Append-only ERCOT extracts from the landing volume. payload_json is the source record.",
    cluster_by=["dataset_id", "extracted_at"],
    table_properties={
        "quality": "bronze",
        "delta.enableChangeDataFeed": "true",
        "delta.enableRowTracking": "true",
    },
)
@dp.expect("has_dataset", "dataset_id IS NOT NULL")
@dp.expect("has_payload", "payload_json IS NOT NULL")
def landing_events():
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "json")
        .option("cloudFiles.inferColumnTypes", "true")
        .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
        .option("cloudFiles.includeExistingFiles", "true")
        .option("rescuedDataColumn", "_rescued_data")
        .option("multiLine", "false")
        .load(landing_uri(spark))
        .withColumn("ingest_file_path", F.col("_metadata.file_path"))
    )
