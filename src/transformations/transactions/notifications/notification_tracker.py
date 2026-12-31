from databricks.sdk.runtime import spark
from delta.tables import DeltaTable
from pyspark.sql import functions as F


def ensure_notification_table(catalog: str) -> str:
    """Create the notification tracking table if it does not exist."""

    table_name = f"{catalog}.gold.email_notification_status"

    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS {table_name} (
            alert_id STRING,
            alert_type STRING,
            customer_email STRING,
            status STRING,
            attempt_count INT,
            sent_at TIMESTAMP,
            last_attempt_at TIMESTAMP,
            error_message STRING,
            updated_at TIMESTAMP
        )
        USING DELTA
        """
    )

    return table_name


def get_sent_alert_ids(table_name: str, alert_ids: list[str]) -> set[str]:
    """Return alert IDs whose notifications have already been sent."""

    if not alert_ids:
        return set()

    recent_attempt_threshold = F.current_timestamp() - F.expr("INTERVAL 10 MINUTES")
    return {
        row.alert_id
        for row in (
            spark.table(table_name)
            .filter(
                (F.col("status") == "SENT")
                & (
                    (F.col() == "IN_PROGRESS")
                    & (F.col("last_attempt_at") >= recent_attempt_threshold)
                )
                & F.col("alert_id").isin(alert_ids)
            )
            .select("alert_id")
            .distinct()
            .collect()
        )
    }


def update_notification_status(
    table_name: str,
    notifications: list[dict],
    new_attempt: bool = False,
) -> None:
    """Insert or update notification tracking records."""

    if not notifications:
        return

    source_df = spark.createDataFrame(notifications)

    attempt_count_update = (
        "target.attempt_count + 1" if new_attempt else "target.attempt_count"
    )

    (
        DeltaTable.forName(spark, table_name)
        .alias("target")
        .merge(
            source_df.alias("source"),
            "target.alert_id = source.alert_id",
        )
        .whenMatchedUpdate(
            set={
                "alert_type": "source.alert_type",
                "customer_email": "source.customer_email",
                "status": "source.status",
                "attempt_count": attempt_count_update,
                "sent_at": "source.sent_at",
                "last_attempt_at": "source.last_attempt_at",
                "error_message": "source.error_message",
                "updated_at": "source.updated_at",
            }
        )
        .whenNotMatchedInsertAll()
        .execute()
    )
