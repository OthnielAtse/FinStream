import pyspark.sql.functions as F


def load_customer_cards(spark, catalog: str) -> list[str]:
    """Load distinct customer card numbers from the Silver customers table."""

    if not catalog or not catalog.strip():
        raise ValueError("Catalog must not be empty.")

    customers_df = spark.read.table(f"{catalog}.silver.customers")

    cards_df = (
        customers_df.select("card_number")
        .where(F.col("card_number").isNotNull() & (F.trim(F.col("card_number")) != ""))
        .distinct()
    )

    cards = [row["card_number"].strip() for row in cards_df.collect()]

    if not cards:
        raise ValueError(f"No customer cards found in {catalog}.silver.customers")

    return cards
