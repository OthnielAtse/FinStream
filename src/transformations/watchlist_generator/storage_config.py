from dataclasses import dataclass
from pathlib import Path


@dataclass(frozen=True)
class StorageConfig:
    """Define paths used by the watchlist generator."""

    events_directory: str
    state_file: str


def create_storage_config(
    environment: str,
    catalog: str | None = None,
) -> StorageConfig:
    """Build storage paths according to the execution environment."""

    if environment == "local":
        project_root = Path(__file__).resolve().parents[3]
        source_directory = project_root / "data" / "source"

    elif environment == "databricks":
        if not catalog or not catalog.strip():
            raise ValueError("A catalog must be provided for Databricks storage.")

        source_directory = Path(f"/Volumes/{catalog}/source")

    else:
        raise ValueError(f"Unsupported storage environment: {environment}")

    return StorageConfig(
        events_directory=str(source_directory / "fraud_watchlist"),
        state_file=str(source_directory / "fraud_watchlist_state" / "card_states.json"),
    )
