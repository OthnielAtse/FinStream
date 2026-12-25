# Databricks notebook source
import json

from pyspark.sql.functions import col

kafka_connection_json = dbutils.secrets.get(
    scope="finstream-scope", key="kafka_connection_details"
)

kafka_config = json.loads(kafka_connection_json)

# COMMAND ----------

BOOTSTRAP_SERVERS = kafka_config["bootstrap_server"]
API_KEY = kafka_config["api_key"]
API_SECRET = kafka_config["api_secret"]
TOPIC_NAME = kafka_config["topic"]

# COMMAND ----------

jaas_config = f'kafkashaded.org.apache.kafka.common.security.plain.PlainLoginModule required username="{API_KEY}" password="{API_SECRET}";'

# COMMAND ----------

# MAGIC %md
# MAGIC # kafka Batch processing

# COMMAND ----------

sample_batch = (
    spark.read.format("kafka")
    .option("kafka.bootstrap.servers", BOOTSTRAP_SERVERS)
    .option("subscribe", TOPIC_NAME)
    .option("kafka.security.protocol", "SASL_SSL")
    .option("kafka.sasl.mechanism", "PLAIN")
    .option("kafka.sasl.jaas.config", jaas_config)
    .option("startingOffsets", "earliest")
    .load()
)

# COMMAND ----------

sample_batch.count()

# COMMAND ----------

display(sample_batch)

# COMMAND ----------
parsed_batch = sample_batch.select(
    col("key").cast("string"),
    col("value").cast("string"),
    col("topic"),
    col("partition"),
    col("offset"),
    col("timestamp"),
    col("timestampType"),
)

# COMMAND ----------

display(parsed_batch)

# COMMAND ----------

# MAGIC %md
# MAGIC # 2. Kafka Streaming processing

# COMMAND ----------

streaming_df = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", BOOTSTRAP_SERVERS)
    .option("subscribe", TOPIC_NAME)
    .option("kafka.security.protocol", "SASL_SSL")
    .option("kafka.sasl.mechanism", "PLAIN")
    .option("kafka.sasl.jaas.config", jaas_config)
    .option("startingOffsets", "earliest")
    .load()
)


# COMMAND ----------

parsed_streaming_df = streaming_df.select(
    col("key").cast("string"),
    col("value").cast("string"),
    col("topic"),
    col("partition"),
    col("offset"),
    col("timestamp"),
    col("timestampType"),
)

# COMMAND ----------

streaming_query = (
    parsed_streaming_df.writeStream.format("delta")
    .outputMode("Append")
    .option(
        "checkpointLocation", "/Volumes/finstream_dev/source/transactions/checpoint/"
    )
    .trigger(availableNow=True)
    .toTable("finstream_dev.bronze.transactions_streaming_test")
)

print("Query Started with query id : ", streaming_query.id)

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from finstream_dev.bronze.transactions_streaming_test limit 10
