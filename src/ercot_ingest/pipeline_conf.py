from pyspark.sql import SparkSession


def conf(spark: SparkSession, key: str, default: str | None = None) -> str:
    value = spark.conf.get(key, default)
    if value is None:
        raise ValueError(f"Missing pipeline configuration: {key}")
    return value


def fq_name(spark: SparkSession, layer_key: str, table: str) -> str:
    return f"{conf(spark, 'catalog')}.{conf(spark, layer_key)}.{table}"


def landing_uri(spark: SparkSession) -> str:
    return conf(spark, "landing_uri")
