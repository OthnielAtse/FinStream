import json
from unittest.mock import MagicMock, patch

import pytest

from transformations.watchlist_generator.storage import databricks_storage
from transformations.watchlist_generator.storage.databricks_storage import (
    DatabricksStorage,
)


@pytest.fixture
def storage():
    return DatabricksStorage()


def test_exists_returns_true_when_file_exists(storage):
    mock_dbutils = MagicMock()

    mock_file = MagicMock()
    mock_file.name = "WL000001.json"

    mock_dbutils.fs.ls.return_value = [mock_file]

    with patch.object(
        databricks_storage,
        "dbutils",
        mock_dbutils,
    ):
        result = storage.exists(
            "/Volumes/finstream_dev/source/fraud_watchlist/WL000001.json"
        )

    assert result is True


def test_exists_returns_false_when_file_does_not_exist(storage):
    mock_dbutils = MagicMock()
    mock_dbutils.fs.ls.return_value = []

    with patch.object(
        databricks_storage,
        "dbutils",
        mock_dbutils,
    ):
        result = storage.exists(
            "/Volumes/finstream_dev/source/fraud_watchlist/WL000001.json"
        )

    assert result is False


def test_write_json_creates_file_without_overwriting(storage):
    mock_dbutils = MagicMock()
    mock_dbutils.fs.ls.return_value = []

    file_path = "/Volumes/finstream_dev/source/fraud_watchlist/WL000001.json"
    event = {
        "watchlist_id": "WL000001",
        "action": "ADD",
    }

    with patch.object(
        databricks_storage,
        "dbutils",
        mock_dbutils,
    ):
        storage.write_json(file_path, event)

    mock_dbutils.fs.mkdirs.assert_any_call(
        "/Volumes/finstream_dev/source/fraud_watchlist"
    )

    mock_dbutils.fs.put.assert_called_once_with(
        file_path,
        json.dumps(event, indent=2, ensure_ascii=False),
        overwrite=False,
    )


def test_read_json_returns_dictionary(storage):
    mock_dbutils = MagicMock()

    event = {
        "watchlist_id": "WL000001",
        "action": "ADD",
    }

    mock_dbutils.fs.head.return_value = json.dumps(event)

    file_path = "/Volumes/finstream_dev/source/fraud_watchlist/WL000001.json"

    with patch.object(
        databricks_storage,
        "dbutils",
        mock_dbutils,
    ):
        result = storage.read_json(file_path)

    mock_dbutils.fs.head.assert_called_once_with(
        file_path,
        10_000_000,
    )

    assert result == event


def test_read_json_rejects_non_object_content(storage):
    mock_dbutils = MagicMock()
    mock_dbutils.fs.head.return_value = json.dumps(["ADD", "REMOVE"])

    file_path = "/Volumes/finstream_dev/source/fraud_watchlist/invalid.json"

    with patch.object(
        databricks_storage,
        "dbutils",
        mock_dbutils,
    ):
        with pytest.raises(
            ValueError,
            match="JSON file must contain a JSON object",
        ):
            storage.read_json(file_path)


def test_replace_json_overwrites_existing_file(storage):
    mock_dbutils = MagicMock()

    file_path = "/Volumes/finstream_dev/source/fraud_watchlist_state/card_states.json"
    states = {
        "CARD-001": {
            "status": "ACTIVE",
            "risk_level": "HIGH",
        }
    }

    with patch.object(
        databricks_storage,
        "dbutils",
        mock_dbutils,
    ):
        storage.replace_json(file_path, states)

    mock_dbutils.fs.mkdirs.assert_called_once_with(
        "/Volumes/finstream_dev/source/fraud_watchlist_state"
    )

    mock_dbutils.fs.put.assert_called_once_with(
        file_path,
        json.dumps(states, indent=2, ensure_ascii=False),
        overwrite=True,
    )


def test_list_files_returns_sorted_file_paths(storage):
    mock_dbutils = MagicMock()

    directory = "/Volumes/finstream_dev/source/fraud_watchlist"

    mock_file_2 = MagicMock()
    mock_file_2.path = f"{directory}/WL000002.json"
    mock_file_2.isDir.return_value = False

    mock_file_1 = MagicMock()
    mock_file_1.path = f"{directory}/WL000001.json"
    mock_file_1.isDir.return_value = False

    mock_directory = MagicMock()
    mock_directory.path = f"{directory}/archive/"
    mock_directory.isDir.return_value = True

    mock_dbutils.fs.ls.return_value = [
        mock_file_2,
        mock_directory,
        mock_file_1,
    ]

    with patch.object(
        databricks_storage,
        "dbutils",
        mock_dbutils,
    ):
        result = storage.list_files(directory)

    assert result == [
        f"{directory}/WL000001.json",
        f"{directory}/WL000002.json",
    ]


def test_list_files_returns_empty_list(storage):
    mock_dbutils = MagicMock()
    mock_dbutils.fs.ls.return_value = []

    directory = "/Volumes/finstream_dev/source/fraud_watchlist"

    with patch.object(
        databricks_storage,
        "dbutils",
        mock_dbutils,
    ):
        result = storage.list_files(directory)

    assert result == []


def test_write_json_raises_error_when_file_already_exists(storage):
    mock_dbutils = MagicMock()

    mock_file = MagicMock()
    mock_file.name = "WL000001.json"

    mock_dbutils.fs.ls.return_value = [mock_file]

    file_path = "/Volumes/finstream_dev/source/fraud_watchlist/WL000001.json"

    event = {
        "watchlist_id": "WL000001",
        "action": "ADD",
    }

    with patch.object(
        databricks_storage,
        "dbutils",
        mock_dbutils,
    ):
        with pytest.raises(FileExistsError, match="WL000001.json"):
            storage.write_json(file_path, event)

    mock_dbutils.fs.put.assert_not_called()
