from pyspark import pipelines as dp 
from pyspark.sql.dataframe import DataFrame
import json
import pyspark.sql.functions as F


@dp.table(
     name = "finstream_dev.bronze.transactions_streaming",
     comment = "Transaction raw stream data ingested to broze layer from kafka"
)
def transactions_bronze() -> DataFrame:

    kafka_connection_json = dbutils.secrets.get(
    scope = "finstream-scope",
    key = "kafka_connection_details"
     )

    kafka_config = json.loads(kafka_connection_json)

    BOOTSTRAP_SERVERS=kafka_config["bootstrap_server"]
    API_KEY=kafka_config["api_key"]
    API_SECRET=kafka_config["api_secret"]
    TOPIC_NAME=kafka_config["topic"]

    jaas_config = f'kafkashaded.org.apache.kafka.common.security.plain.PlainLoginModule required username="{API_KEY}" password="{API_SECRET}";'


    streaming_df = (spark.readStream.format("kafka")
                .option("kafka.bootstrap.servers", BOOTSTRAP_SERVERS)
                .option("subscribe", TOPIC_NAME)
                .option("kafka.security.protocol", "SASL_SSL")
                .option("kafka.sasl.mechanism", "PLAIN")
                .option("kafka.sasl.jaas.config", jaas_config)
                .option("startingOffsets", "earliest")
                .load()
     )

    parsed_streaming_df = streaming_df.select(
               F.col("key").cast("string"),
               F.col("value").cast("string"),
               F.col("topic"),
               F.col("partition"),
               F.col("offset"),
               F.col("timestamp"),
               F.col("timestampType"),
               F.current_timestamp().alias("ingestion_timestamp"),
               F.lit("kafka").alias("source")

     )

    return parsed_streaming_df
