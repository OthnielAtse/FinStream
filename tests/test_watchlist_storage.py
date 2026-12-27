import json

import pytest

from transformations.watchlist_generator.storage.base import BaseStorage
from transformations.watchlist_generator.storage.factory import create_storage
from transformations.watchlist_generator.storage.local_storage import LocalStorage


def test_base_storage_cannot_be_instantiated():
    with pytest.raises(TypeError):
        BaseStorage()


@pytest.fixture
def storage():
    return LocalStorage()


def test_write_and_read_json(storage, tmp_path):
    file_path = tmp_path / "events" / "WL000001.json"
    event = {"watchlist_id": "WL000001", "action": "ADD"}

    storage.write_json(str(file_path), event)

    assert storage.read_json(str(file_path)) == event


def test_write_json_does_not_overwrite_existing_file(storage, tmp_path):
    file_path = tmp_path / "WL000001.json"

    storage.write_json(str(file_path), {"action": "ADD"})

    with pytest.raises(FileExistsError):
        storage.write_json(str(file_path), {"action": "REMOVE"})


def test_replace_json_overwrites_existing_file(storage, tmp_path):
    file_path = tmp_path / "card_states.json"

    storage.write_json(str(file_path), {"card1": {"status": "ACTIVE"}})
    storage.replace_json(str(file_path), {"card1": {"status": "INACTIVE"}})

    assert storage.read_json(str(file_path)) == {"card1": {"status": "INACTIVE"}}


def test_exists(storage, tmp_path):
    file_path = tmp_path / "WL000001.json"

    assert not storage.exists(str(file_path))

    storage.write_json(str(file_path), {"action": "ADD"})

    assert storage.exists(str(file_path))


def test_list_files(storage, tmp_path):
    storage.write_json(str(tmp_path / "WL000002.json"), {"action": "ADD"})
    storage.write_json(str(tmp_path / "WL000001.json"), {"action": "ADD"})

    files = storage.list_files(str(tmp_path))

    assert files == [
        str(tmp_path / "WL000001.json"),
        str(tmp_path / "WL000002.json"),
    ]


def test_list_files_returns_empty_for_missing_directory(storage, tmp_path):
    assert storage.list_files(str(tmp_path / "missing")) == []


def test_read_json_rejects_non_object_content(storage, tmp_path):
    file_path = tmp_path / "invalid.json"
    file_path.write_text(json.dumps(["ADD", "REMOVE"]), encoding="utf-8")

    with pytest.raises(ValueError, match="JSON file must contain a JSON object"):
        storage.read_json(str(file_path))


def test_factory_creates_local_storage():
    storage = create_storage("local")

    assert isinstance(storage, LocalStorage)


def test_factory_rejects_unknown_environment():
    with pytest.raises(ValueError, match="Unsupported storage environment"):
        create_storage("unknown")
