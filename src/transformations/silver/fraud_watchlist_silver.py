from pyspark import pipelines as dp 
from pyspark.sql.dataframe import DataFrame
import json
import pyspark.sql.functions as F
from pyspark.sql.types import * 


@dp.table(
     name = "finstream_dev.silver.fraud_watchlist_streaming",
     comment = "Transaction data processe to silver layer from bronze"
)
@dp.expect_or_drop("valid_watchlist_id", "watchlist_id IS NOT NULL")
@dp.expect("valid_entity_id", "entity_id IS NOT NULL")
def fraud_watchlist_silver() -> DataFrame:

    bronze_streaming_df = spark.readStream.table("finstream_dev.bronze.fraud_watchlist_streaming")

    transformed_streaming_df = bronze_streaming_df.select(
               F.upper(F.col("watchlist_id")).alias("watchlist_id"),
               F.col("watch_type"),
               F.col("entity_id"),
               F.upper(F.col("risk_level")).alias("risk_level"),
               F.col("action"),
               F.col("reason_code"),
               F.col("reason_description"),
               F.col("status"),
               F.to_timestamp(F.date_format(F.col("effective_from"),"dd-MMM-yyyy HH:mm:ss"), "dd-MMM-yyyy HH:mm:ss").alias("effective_from"),
               F.col("reported_by"),
               F.col("reported_source"),
               F.col("country"),
               F.col("city"),
               F.col("ingestion_timestamp"),
               F.current_timestamp().alias("silver_ingestion_timestamp"),
               F.col("source_file")

     )

    return transformed_streaming_df
