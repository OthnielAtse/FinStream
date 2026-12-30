import pyspark.sql.functions as F
from databricks.sdk.runtime import spark
from pyspark import pipelines as dp

CATALOG = spark.conf.get("finstream.catalog")


@dp.temporary_view
def watchlist_events():

    return (
        spark.readStream.table(f"{CATALOG}.silver.fraud_watchlist_streaming")
        .filter(F.col("watch_type") == "CARD")
        .select(
            "watchlist_id",
            "entity_id",
            "watch_type",
            "risk_level",
            "action",
            "status",
            "reason_code",
            "reason_description",
            "effective_from",
            "reported_by",
            "reported_source",
            "country",
            "city",
        )
    )


dp.create_streaming_table(
    name=f"{CATALOG}.gold.watchlist_state",
    comment="Historical active periods of cards in the fraud watchlist",
)

dp.create_auto_cdc_flow(
    target=f"{CATALOG}.gold.watchlist_state",
    source="watchlist_events",
    keys=["entity_id"],
    sequence_by=F.col("effective_from"),
    apply_as_deletes=F.expr("action = 'REMOVE'"),
    except_column_list=["action"],
    stored_as_scd_type="2",
)
