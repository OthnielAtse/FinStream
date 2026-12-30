import pytest

from transformations.watchlist_generator.event_generator import (
    WatchlistEventGenerator,
)
from transformations.watchlist_generator.event_repository import (
    EventRepository,
)
from transformations.watchlist_generator.event_service import (
    WatchlistEventService,
)
from transformations.watchlist_generator.state_manager import (
    WatchlistStateManager,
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


@pytest.fixture
def service(tmp_path):
    storage = LocalStorage()

    event_repository = EventRepository(
        storage,
        str(tmp_path / "fraud_watchlist"),
    )

    state_repository = StateRepository(
        storage,
        str(tmp_path / "state" / "card_states.json"),
    )

    cards = ["12345"]

    event_generator = WatchlistEventGenerator(
        customer_cards=cards,
        random_seed=42,
    )

    state_manager = WatchlistStateManager()

    return WatchlistEventService(
        customer_cards=cards,
        event_generator=event_generator,
        state_manager=state_manager,
        state_repository=state_repository,
        event_repository=event_repository,
    )


def test_generate_and_save_add_event(service):
    event = service.generate_and_save_event()

    assert event["watchlist_id"] == "WL000001"
    assert event["action"] == "ADD"
    assert event["status"] == "ACTIVE"

    assert service.state_manager.get_card_status("12345") == "ACTIVE"

    assert service.event_repository.exists("WL000001")


def test_generate_remove_after_add(service):
    first_event = service.generate_and_save_event()
    second_event = service.generate_and_save_event()

    assert first_event["action"] == "ADD"
    assert second_event["action"] == "REMOVE"

    assert second_event["watchlist_id"] == "WL000002"

    assert service.state_manager.get_card_status("12345") == "INACTIVE"


def test_watchlist_id_increments(service):
    first_event = service.generate_and_save_event()
    second_event = service.generate_and_save_event()
    third_event = service.generate_and_save_event()

    assert first_event["watchlist_id"] == "WL000001"
    assert second_event["watchlist_id"] == "WL000002"
    assert third_event["watchlist_id"] == "WL000003"


def test_state_is_not_updated_when_event_save_fails(service, monkeypatch):
    def failing_save(event):
        raise OSError("Storage unavailable")

    monkeypatch.setattr(
        service.event_repository,
        "save_event",
        failing_save,
    )

    with pytest.raises(OSError, match="Storage unavailable"):
        service.generate_and_save_event()

    assert service.state_manager.get_card_status("12345") == "INACTIVE"
    assert service.state_repository.get_last_watchlist_id() == 1


def test_service_resumes_after_restart(tmp_path):
    storage = LocalStorage()

    events_directory = str(tmp_path / "fraud_watchlist")
    state_file = str(tmp_path / "fraud_watchlist_state" / "card_states.json")

    event_repository = EventRepository(
        storage,
        events_directory,
    )

    state_repository = StateRepository(
        storage,
        state_file,
    )

    cards = ["12345"]

    # First execution
    first_service = WatchlistEventService(
        customer_cards=cards,
        event_generator=WatchlistEventGenerator(cards),
        state_manager=WatchlistStateManager(),
        state_repository=state_repository,
        event_repository=event_repository,
    )

    first_service.generate_and_save_event()
    first_service.generate_and_save_event()

    assert first_service.state_manager.get_card_status("12345") == "INACTIVE"

    # Simulate application restart
    recovered_manager = rebuild_state(
        event_repository,
        state_repository,
    )

    second_service = WatchlistEventService(
        customer_cards=cards,
        event_generator=WatchlistEventGenerator(cards),
        state_manager=recovered_manager,
        state_repository=state_repository,
        event_repository=event_repository,
    )

    # Generate a new event after recovery
    third_event = second_service.generate_and_save_event()

    assert third_event["watchlist_id"] == "WL000003"
    assert third_event["action"] == "ADD"
    assert third_event["status"] == "ACTIVE"

    assert second_service.state_manager.get_card_status("12345") == "ACTIVE"
