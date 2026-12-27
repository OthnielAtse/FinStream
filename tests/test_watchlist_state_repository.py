import pytest

from transformations.watchlist_generator.state_repository import (
    StateRepository,
)
from transformations.watchlist_generator.storage.local_storage import (
    LocalStorage,
)


@pytest.fixture
def repository(tmp_path):
    storage = LocalStorage()
    file_path = str(tmp_path / "state" / "card_states.json")

    return StateRepository(storage, file_path)


@pytest.fixture
def sample_states():
    return {
        "5008514036965665": {
            "status": "ACTIVE",
            "last_watchlist_id": "WL000001",
            "last_action": "ADD",
            "risk_level": "HIGH",
            "last_updated": "2026-12-26T18:00:00+00:00",
        }
    }


def test_state_file_does_not_exist_initially(repository):
    assert repository.exists() is False


def test_load_returns_empty_dict_when_file_does_not_exist(repository):
    assert repository.load() == {}


def test_save_creates_parent_directory_and_file(
    repository,
    sample_states,
):
    repository.save(sample_states)

    assert repository.exists() is True


def test_save_and_load_preserve_states(repository, sample_states):
    repository.save(sample_states)

    loaded_states = repository.load()

    assert loaded_states == sample_states


def test_load_rejects_invalid_json(repository):
    repository.storage.replace_json(
        repository.file_path,
        {},
    )

    with open(repository.file_path, "w", encoding="utf-8") as file:
        file.write("{invalid json")

    with pytest.raises(ValueError, match="Invalid state file"):
        repository.load()


def test_load_rejects_non_object_json(repository):
    from pathlib import Path

    path = Path(repository.file_path)
    path.parent.mkdir(parents=True, exist_ok=True)

    path.write_text(
        '["invalid", "structure"]',
        encoding="utf-8",
    )

    with pytest.raises(ValueError, match="JSON object"):
        repository.load()


def test_save_rejects_non_dictionary_states(repository):
    with pytest.raises(TypeError, match="dictionary"):
        repository.save([])
