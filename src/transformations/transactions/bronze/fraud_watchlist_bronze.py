import pyspark.sql.functions as F
from databricks.sdk.runtime import spark
from pyspark import pipelines as dp
from pyspark.sql.dataframe import DataFrame

CATALOG = spark.conf.get("finstream.catalog")


@dp.table(
    name=f"{CATALOG}.bronze.fraud_watchlist_streaming",
    comment="Fraud Watchlist raw stream data ingested to bronze layer",
)
def fraud_Watchlist_bronze() -> DataFrame:

    streaming_df = (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "json")
        .option("cloudFiles.inferColumnTypes", "true")
        .option("multiline", "true")
        .load(f"/Volumes/{CATALOG}/source/fraud_watchlist")
    )

    parsed_streaming_df = streaming_df.select(
        F.col("watchlist_id"),
        F.col("watch_type"),
        F.col("entity_id"),
        F.col("risk_level"),
        F.col("action"),
        F.col("reason_code"),
        F.col("reason_description"),
        F.col("status"),
        F.col("effective_from"),
        F.col("reported_by"),
        F.col("reported_source"),
        F.col("country"),
        F.col("city"),
        F.col("_rescued_data"),
        F.current_timestamp().alias("ingestion_timestamp"),
        F.col("_metadata.file_path").alias("source_file"),
    )

    return parsed_streaming_df
