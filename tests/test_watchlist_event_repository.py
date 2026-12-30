import pytest

from transformations.watchlist_generator.event_repository import (
    EventRepository,
)
from transformations.watchlist_generator.storage.local_storage import (
    LocalStorage,
)


@pytest.fixture
def repository(tmp_path):
    storage = LocalStorage()

    events_directory = str(tmp_path / "source" / "fraud_watchlist")

    return EventRepository(
        storage=storage,
        events_directory=events_directory,
    )


def make_event(watchlist_id: str) -> dict:
    return {
        "watchlist_id": watchlist_id,
        "watch_type": "CARD",
        "entity_id": "5008514036965665",
        "risk_level": "HIGH",
        "action": "ADD",
        "reason_code": "PHISHING",
        "reason_description": "Card details compromised.",
        "status": "ACTIVE",
        "effective_from": "2026-12-27T00:00:00+00:00",
        "reported_by": "Fraud Team",
        "reported_source": "External Feed",
        "country": "India",
        "city": "Mumbai",
    }


def test_save_event(repository):
    event = make_event("WL000001")

    repository.save_event(event)

    assert repository.exists("WL000001")


def test_event_does_not_get_overwritten(repository):
    event = make_event("WL000001")
    repository.save_event(event)

    modified_event = make_event("WL000001")
    modified_event["risk_level"] = "CRITICAL"

    with pytest.raises(FileExistsError):
        repository.save_event(modified_event)


def test_exists_returns_false_for_unknown_event(repository):
    assert repository.exists("WL000001") is False


def test_load_events(repository):
    repository.save_event(make_event("WL000001"))
    repository.save_event(make_event("WL000002"))

    events = repository.load_events()

    assert len(events) == 2
    assert events[0]["watchlist_id"] == "WL000001"
    assert events[1]["watchlist_id"] == "WL000002"


def test_load_events_sorts_by_numeric_id(repository):
    repository.save_event(make_event("WL000010"))
    repository.save_event(make_event("WL000002"))
    repository.save_event(make_event("WL000001"))

    events = repository.load_events()

    assert [event["watchlist_id"] for event in events] == [
        "WL000001",
        "WL000002",
        "WL000010",
    ]


@pytest.mark.parametrize(
    "watchlist_id",
    [
        "",
        "INVALID",
        "WLABCDEF",
        "WL123",
        None,
    ],
)
def test_invalid_watchlist_id(repository, watchlist_id):
    with pytest.raises(ValueError):
        repository.exists(watchlist_id)


def test_save_event_requires_watchlist_id(repository):
    event = make_event("WL000001")
    del event["watchlist_id"]

    with pytest.raises(ValueError):
        repository.save_event(event)


def test_load_events_rejects_mismatched_filename(repository):
    event = make_event("WL000002")

    repository.storage.write_json(
        f"{repository.events_directory}/WL000001.json",
        event,
    )

    with pytest.raises(ValueError, match="Watchlist ID mismatch"):
        repository.load_events()
