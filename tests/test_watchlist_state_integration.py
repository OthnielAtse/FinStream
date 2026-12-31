from transformations.watchlist_generator.state_manager import (
    WatchlistStateManager,
)
from transformations.watchlist_generator.state_repository import (
    StateRepository,
)
from transformations.watchlist_generator.storage.local_storage import (
    LocalStorage,
)


def test_state_persists_across_manager_restart(tmp_path):
    repository = StateRepository(
        LocalStorage(),
        str(tmp_path / "card_states.json"),
    )

    add_event = {
        "watchlist_id": "WL000001",
        "entity_id": "5008514036965665",
        "action": "ADD",
        "status": "ACTIVE",
        "risk_level": "HIGH",
        "effective_from": "2026-12-26T18:00:00+00:00",
    }

    # First execution
    manager = WatchlistStateManager(initial_states=repository.load())

    manager.apply_event(add_event)
    repository.save(manager.get_all_states())

    # Simulate application restart
    restored_manager = WatchlistStateManager(initial_states=repository.load())

    state = restored_manager.get_card_state("5008514036965665")

    assert state["status"] == "ACTIVE"
    assert state["risk_level"] == "HIGH"
    assert state["last_watchlist_id"] == "WL000001"


def test_state_can_be_updated_after_restart(tmp_path):
    repository = StateRepository(
        LocalStorage(),
        str(tmp_path / "card_states.json"),
    )

    add_event = {
        "watchlist_id": "WL000001",
        "entity_id": "5008514036965665",
        "action": "ADD",
        "status": "ACTIVE",
        "risk_level": "HIGH",
        "effective_from": "2026-12-26T18:00:00+00:00",
    }

    remove_event = {
        "watchlist_id": "WL000002",
        "entity_id": "5008514036965665",
        "action": "REMOVE",
        "status": "INACTIVE",
        "risk_level": "HIGH",
        "effective_from": "2026-12-26T18:05:00+00:00",
    }

    manager = WatchlistStateManager()

    manager.apply_event(add_event)
    repository.save(manager.get_all_states())

    # Restart
    manager = WatchlistStateManager(initial_states=repository.load())

    manager.apply_event(remove_event)
    repository.save(manager.get_all_states())

    # Verify persisted state
    restored_manager = WatchlistStateManager(initial_states=repository.load())

    state = restored_manager.get_card_state("5008514036965665")

    assert state["status"] == "INACTIVE"
    assert state["risk_level"] == "HIGH"
    assert state["last_watchlist_id"] == "WL000002"
