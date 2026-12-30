from pathlib import Path

import pytest

from transformations.watchlist_generator.storage_config import (
    create_storage_config,
)


def test_local_storage_config():
    config = create_storage_config("local")

    project_root = Path(__file__).resolve().parents[1]
    source_directory = project_root / "data" / "source"

    assert config.events_directory == str(source_directory / "fraud_watchlist")

    assert config.state_file == str(
        source_directory / "fraud_watchlist_state" / "card_states.json"
    )


def test_databricks_storage_config():
    config = create_storage_config(
        environment="databricks",
        catalog="finstream_dev",
    )

    assert config.events_directory == ("/Volumes/finstream_dev/source/fraud_watchlist")

    assert config.state_file == (
        "/Volumes/finstream_dev/source/fraud_watchlist_state/card_states.json"
    )


def test_databricks_requires_catalog():
    with pytest.raises(ValueError, match="catalog"):
        create_storage_config("databricks")


def test_unknown_environment():
    with pytest.raises(ValueError, match="Unsupported"):
        create_storage_config("unknown")
