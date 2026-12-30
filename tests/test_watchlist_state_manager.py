import pytest

from transformations.watchlist_generator.state_manager import (
    WatchlistStateManager,
)


@pytest.fixture
def manager():
    return WatchlistStateManager()


@pytest.fixture
def add_event():
    return {
        "watchlist_id": "WL000001",
        "entity_id": "5008514036965665",
        "action": "ADD",
        "status": "ACTIVE",
        "risk_level": "HIGH",
        "effective_from": "2026-12-26T18:00:00+00:00",
    }


@pytest.fixture
def remove_event():
    return {
        "watchlist_id": "WL000002",
        "entity_id": "5008514036965665",
        "action": "REMOVE",
        "status": "INACTIVE",
        "risk_level": "HIGH",
        "effective_from": "2026-12-26T18:05:00+00:00",
    }


def test_new_card_is_inactive(manager):
    state = manager.get_card_state("5008514036965665")

    assert state["status"] == "INACTIVE"
    assert state["risk_level"] is None
    assert state["last_watchlist_id"] is None


def test_add_event_activates_card(manager, add_event):
    manager.apply_event(add_event)

    state = manager.get_card_state(add_event["entity_id"])

    assert state["status"] == "ACTIVE"
    assert state["risk_level"] == "HIGH"
    assert state["last_watchlist_id"] == "WL000001"


def test_remove_event_deactivates_card(
    manager,
    add_event,
    remove_event,
):
    manager.apply_event(add_event)
    manager.apply_event(remove_event)

    state = manager.get_card_state(add_event["entity_id"])

    assert state["status"] == "INACTIVE"
    assert state["risk_level"] == "HIGH"
    assert state["last_watchlist_id"] == "WL000002"


def test_cannot_add_already_active_card(manager, add_event):
    manager.apply_event(add_event)

    with pytest.raises(ValueError, match="already active"):
        manager.apply_event(add_event)


def test_cannot_remove_inactive_card(manager, remove_event):
    with pytest.raises(ValueError, match="inactive"):
        manager.apply_event(remove_event)


def test_remove_must_preserve_risk_level(
    manager,
    add_event,
    remove_event,
):
    manager.apply_event(add_event)

    remove_event["risk_level"] = "LOW"

    with pytest.raises(ValueError, match="preserve the risk level"):
        manager.apply_event(remove_event)


def test_get_all_states_returns_copy(manager, add_event):
    manager.apply_event(add_event)

    states = manager.get_all_states()
    states[add_event["entity_id"]]["status"] = "INACTIVE"

    assert manager.get_card_status(add_event["entity_id"]) == "ACTIVE"
