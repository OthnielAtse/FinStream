# Databricks notebook source
# DBTITLE 1,Generate fraud watchlist events

from transformations.watchlist_generator.config import GeneratorConfig
from transformations.watchlist_generator.run_generator import run_generator

# Retrieve catalog from Databricks job parameter
dbutils.widgets.text("catalog", "finstream_dev", "Catalog")

catalog = dbutils.widgets.get("catalog")

if not catalog or not catalog.strip():
    raise ValueError("The 'catalog' parameter must be provided.")

print(f"Using catalog: {catalog}")

# Configure the watchlist generator
config = GeneratorConfig(
    environment="databricks",
    catalog=catalog,
    interval_seconds=5,
    random_seed=42,
)

# Start continuous generation
run_generator(config)
