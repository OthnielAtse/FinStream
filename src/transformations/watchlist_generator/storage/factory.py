from transformations.watchlist_generator.storage.base import BaseStorage
from transformations.watchlist_generator.storage.local_storage import LocalStorage


def create_storage(environment: str) -> BaseStorage:
    """Create the storage backend for the selected environment."""

    if environment == "local":
        return LocalStorage()

    if environment == "databricks":
        from transformations.watchlist_generator.storage.databricks_storage import (
            DatabricksStorage,
        )

        return DatabricksStorage()

    raise ValueError(f"Unsupported storage environment: {environment}")
