import pytest

from transformations.watchlist_generator.event_repository import (
    EventRepository,
)
from transformations.watchlist_generator.state_recovery import (
    rebuild_state,
)
from transformations.watchlist_generator.state_repository import (
    StateRepository,
)
from transformations.watchlist_generator.storage.local_storage import (
    LocalStorage,
)


def create_event(
    watchlist_id,
    card_number,
    action,
    status,
    risk_level="HIGH",
):
    return {
        "watchlist_id": watchlist_id,
        "entity_id": card_number,
        "action": action,
        "status": status,
        "risk_level": risk_level,
        "effective_from": "2026-12-27T00:00:00+00:00",
    }


@pytest.fixture
def repositories(tmp_path):
    storage = LocalStorage()

    event_repository = EventRepository(
        storage,
        str(tmp_path / "fraud_watchlist"),
    )

    state_repository = StateRepository(
        storage,
        str(tmp_path / "fraud_watchlist_state" / "card_states.json"),
    )

    return event_repository, state_repository


def test_rebuild_empty_state(repositories):
    event_repository, state_repository = repositories

    state_manager = rebuild_state(
        event_repository,
        state_repository,
    )

    assert state_manager.states == {}
    assert state_repository.get_last_watchlist_id() == 0


def test_rebuild_state_from_events(repositories):
    event_repository, state_repository = repositories

    event_repository.save_event(create_event("WL000001", "12345", "ADD", "ACTIVE"))
    event_repository.save_event(create_event("WL000002", "67890", "ADD", "ACTIVE"))
    event_repository.save_event(create_event("WL000003", "12345", "REMOVE", "INACTIVE"))

    state_manager = rebuild_state(
        event_repository,
        state_repository,
    )

    assert state_manager.get_card_status("12345") == "INACTIVE"
    assert state_manager.get_card_status("67890") == "ACTIVE"
    assert state_repository.get_last_watchlist_id() == 3


def test_rebuild_replaces_stale_snapshot(repositories):
    event_repository, state_repository = repositories

    event_repository.save_event(create_event("WL000001", "12345", "ADD", "ACTIVE"))

    state_repository.save(
        {
            "99999": {
                "status": "ACTIVE",
                "last_watchlist_id": "WL000099",
                "last_action": "ADD",
                "risk_level": "HIGH",
                "last_updated": "2026-12-26T00:00:00+00:00",
            }
        }
    )

    state_manager = rebuild_state(
        event_repository,
        state_repository,
    )

    persisted_states = state_repository.load()

    assert "99999" not in persisted_states
    assert state_manager.get_card_status("12345") == "ACTIVE"
    assert "12345" in persisted_states


def test_rebuild_rejects_invalid_transition(repositories):
    event_repository, state_repository = repositories

    event_repository.save_event(create_event("WL000001", "12345", "ADD", "ACTIVE"))
    event_repository.save_event(create_event("WL000002", "12345", "ADD", "ACTIVE"))

    with pytest.raises(ValueError, match="WL000002"):
        rebuild_state(
            event_repository,
            state_repository,
        )
