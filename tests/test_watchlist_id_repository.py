import pytest

from transformations.watchlist_generator.state_repository import (
    StateRepository,
)
from transformations.watchlist_generator.storage.local_storage import (
    LocalStorage,
)


def test_first_watchlist_id_is_one(tmp_path):
    repository = StateRepository(
        LocalStorage(),
        str(tmp_path / "card_states.json"),
    )

    assert repository.allocate_watchlist_id() == "WL000001"


def test_watchlist_id_increments(tmp_path):
    repository = StateRepository(
        LocalStorage(),
        str(tmp_path / "card_states.json"),
    )

    assert repository.allocate_watchlist_id() == "WL000001"
    assert repository.allocate_watchlist_id() == "WL000002"
    assert repository.allocate_watchlist_id() == "WL000003"


def test_watchlist_id_persists_after_restart(tmp_path):
    file_path = str(tmp_path / "card_states.json")
    storage = LocalStorage()

    repository = StateRepository(storage, file_path)

    repository.allocate_watchlist_id()
    repository.allocate_watchlist_id()

    restarted_repository = StateRepository(storage, file_path)

    assert restarted_repository.allocate_watchlist_id() == "WL000003"


def test_watchlist_id_supports_more_than_six_digits(tmp_path):
    file_path = str(tmp_path / "card_states.json")
    storage = LocalStorage()

    storage.write_json(
        file_path,
        {"_metadata": {"last_watchlist_id": 999999}},
    )

    repository = StateRepository(storage, file_path)

    assert repository.allocate_watchlist_id() == "WL1000000"


def test_ensure_last_watchlist_id_updates_counter(tmp_path):
    repository = StateRepository(
        LocalStorage(),
        str(tmp_path / "card_states.json"),
    )

    repository.ensure_last_watchlist_id(10)

    assert repository.get_last_watchlist_id() == 10


def test_ensure_last_watchlist_id_does_not_decrease_counter(tmp_path):
    repository = StateRepository(
        LocalStorage(),
        str(tmp_path / "card_states.json"),
    )

    repository.allocate_watchlist_id()
    repository.allocate_watchlist_id()

    repository.ensure_last_watchlist_id(1)

    assert repository.get_last_watchlist_id() == 2


def test_ensure_last_watchlist_id_rejects_negative_value(tmp_path):
    repository = StateRepository(
        LocalStorage(),
        str(tmp_path / "card_states.json"),
    )

    with pytest.raises(ValueError):
        repository.ensure_last_watchlist_id(-1)
