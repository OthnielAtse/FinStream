import sys
from types import ModuleType
from unittest.mock import MagicMock

import pytest

from transformations.watchlist_generator import run_generator as generator_module
from transformations.watchlist_generator.config import GeneratorConfig
from transformations.watchlist_generator.event_repository import EventRepository
from transformations.watchlist_generator.event_service import WatchlistEventService
from transformations.watchlist_generator.run_generator import (
    create_event_service,
    create_repositories,
    initialize_state,
    load_customer_cards,
    run_generation_loop,
)
from transformations.watchlist_generator.state_manager import WatchlistStateManager
from transformations.watchlist_generator.state_repository import StateRepository
from transformations.watchlist_generator.storage.local_storage import LocalStorage

# ---------------------------------------------------------------------
# load_customer_cards
# ---------------------------------------------------------------------


def test_load_customer_cards_local():
    config = GeneratorConfig(environment="local")

    cards = load_customer_cards(config)

    assert len(cards) == 10
    assert "TEST-CARD-0001" in cards
    assert "TEST-CARD-0010" in cards


def test_load_customer_cards_databricks(monkeypatch):
    config = GeneratorConfig(
        environment="databricks",
        catalog="finstream_dev",
    )

    mock_spark = MagicMock()
    expected_cards = ["CARD-001", "CARD-002"]

    mock_runtime = MagicMock()
    mock_runtime.spark = mock_spark

    mock_loader = MagicMock(return_value=expected_cards)

    monkeypatch.setitem(
        sys.modules,
        "databricks.sdk.runtime",
        mock_runtime,
    )

    mock_customer_loader = ModuleType(
        "transformations.watchlist_generator.customer_loader"
    )
    mock_customer_loader.load_customer_cards = mock_loader
    monkeypatch.setitem(
        sys.modules,
        "transformations.watchlist_generator.customer_loader",
        mock_customer_loader,
    )

    cards = load_customer_cards(config)

    assert cards == expected_cards
    mock_loader.assert_called_once_with(mock_spark, "finstream_dev")


def test_load_customer_cards_unsupported_environment():
    config = GeneratorConfig.__new__(GeneratorConfig)

    object.__setattr__(config, "environment", "unknown")
    object.__setattr__(config, "catalog", None)

    with pytest.raises(
        ValueError,
        match="Unsupported environment",
    ):
        load_customer_cards(config)


# ---------------------------------------------------------------------
# create_repositories
# ---------------------------------------------------------------------


def test_create_repositories_local():
    config = GeneratorConfig(environment="local")

    event_repository, state_repository = create_repositories(config)

    assert isinstance(event_repository, EventRepository)
    assert isinstance(state_repository, StateRepository)

    assert event_repository.events_directory.endswith("data/source/fraud_watchlist")

    assert state_repository.file_path.endswith(
        "data/source/fraud_watchlist_state/card_states.json"
    )


# ---------------------------------------------------------------------
# initialize_state
# ---------------------------------------------------------------------


def test_initialize_state_restores_events(tmp_path):
    storage = LocalStorage()

    event_repository = EventRepository(
        storage=storage,
        events_directory=str(tmp_path / "events"),
    )

    state_repository = StateRepository(
        storage=storage,
        file_path=str(tmp_path / "state" / "card_states.json"),
    )

    event = {
        "watchlist_id": "WL000001",
        "watch_type": "CARD",
        "entity_id": "TEST-CARD-0001",
        "risk_level": "HIGH",
        "action": "ADD",
        "reason_code": "SUSPICIOUS_ACTIVITY",
        "reason_description": "Suspicious activity detected",
        "status": "ACTIVE",
        "effective_from": "2026-12-27T00:00:00+00:00",
        "reported_by": "SYSTEM",
        "reported_source": "FinStream",
        "country": "FR",
        "city": "Paris",
    }

    event_repository.save_event(event)

    state_manager = initialize_state(
        event_repository,
        state_repository,
    )

    assert isinstance(state_manager, WatchlistStateManager)
    assert state_manager.get_card_status("TEST-CARD-0001") == "ACTIVE"

    assert state_repository.load()["TEST-CARD-0001"]["risk_level"] == "HIGH"


# ---------------------------------------------------------------------
# create_event_service
# ---------------------------------------------------------------------


def test_create_event_service(tmp_path):
    config = GeneratorConfig(
        environment="local",
        random_seed=123,
    )

    storage = LocalStorage()

    event_repository = EventRepository(
        storage=storage,
        events_directory=str(tmp_path / "events"),
    )

    state_repository = StateRepository(
        storage=storage,
        file_path=str(tmp_path / "state" / "card_states.json"),
    )

    state_manager = initialize_state(
        event_repository,
        state_repository,
    )

    customer_cards = ["CARD-001", "CARD-002"]

    service = create_event_service(
        config=config,
        customer_cards=customer_cards,
        state_manager=state_manager,
        event_repository=event_repository,
        state_repository=state_repository,
    )

    assert isinstance(service, WatchlistEventService)
    assert service.customer_cards == customer_cards
    assert service.state_manager is state_manager
    assert service.event_repository is event_repository
    assert service.state_repository is state_repository


# ---------------------------------------------------------------------
# run_generation_loop
# ---------------------------------------------------------------------


class FakeEventService:
    def __init__(self):
        self.generated_events = 0

    def generate_and_save_event(self):
        self.generated_events += 1

        return {
            "watchlist_id": f"WL{self.generated_events:06d}",
            "entity_id": "CARD-001",
            "action": "ADD",
            "status": "ACTIVE",
        }


def test_run_generation_loop_generates_expected_events(monkeypatch):
    service = FakeEventService()
    sleep_calls = []

    monkeypatch.setattr(
        generator_module.time,
        "sleep",
        lambda interval: sleep_calls.append(interval),
    )

    run_generation_loop(
        event_service=service,
        interval_seconds=2,
        max_events=3,
    )

    assert service.generated_events == 3
    assert sleep_calls == [2, 2]


def test_run_generation_loop_generates_one_event_without_sleep(monkeypatch):
    service = FakeEventService()

    sleep_mock = MagicMock()

    monkeypatch.setattr(
        generator_module.time,
        "sleep",
        sleep_mock,
    )

    run_generation_loop(
        event_service=service,
        interval_seconds=2,
        max_events=1,
    )

    assert service.generated_events == 1
    sleep_mock.assert_not_called()


def test_run_generation_loop_continuous_until_interrupted(monkeypatch):
    service = FakeEventService()
    sleep_calls = []

    def fake_sleep(interval):
        sleep_calls.append(interval)

        if len(sleep_calls) == 3:
            raise KeyboardInterrupt

    monkeypatch.setattr(
        generator_module.time,
        "sleep",
        fake_sleep,
    )

    with pytest.raises(KeyboardInterrupt):
        run_generation_loop(
            event_service=service,
            interval_seconds=5,
        )

    assert service.generated_events == 3
    assert sleep_calls == [5, 5, 5]


# ---------------------------------------------------------------------
# run_generator
# ---------------------------------------------------------------------


def test_run_generator_orchestrates_components(monkeypatch):
    config = GeneratorConfig(environment="local")

    customer_cards = ["CARD-001", "CARD-002"]
    state_manager = object()
    event_repository = object()
    state_repository = object()
    expected_event_service = object()

    monkeypatch.setattr(
        generator_module,
        "load_customer_cards",
        lambda config: customer_cards,
    )

    monkeypatch.setattr(
        generator_module,
        "create_repositories",
        lambda config: (event_repository, state_repository),
    )

    monkeypatch.setattr(
        generator_module,
        "initialize_state",
        lambda event_repo, state_repo: state_manager,
    )

    monkeypatch.setattr(
        generator_module,
        "create_event_service",
        lambda **kwargs: expected_event_service,
    )

    def fake_loop(event_service, interval_seconds):
        assert event_service is expected_event_service
        assert interval_seconds == config.interval_seconds

    monkeypatch.setattr(
        generator_module,
        "run_generation_loop",
        fake_loop,
    )

    generator_module.run_generator(config)


def test_run_generator_handles_keyboard_interrupt(monkeypatch):
    config = GeneratorConfig(environment="local")

    monkeypatch.setattr(
        generator_module,
        "load_customer_cards",
        lambda config: ["CARD-001"],
    )

    monkeypatch.setattr(
        generator_module,
        "create_repositories",
        lambda config: (object(), object()),
    )

    monkeypatch.setattr(
        generator_module,
        "initialize_state",
        lambda event_repo, state_repo: object(),
    )

    monkeypatch.setattr(
        generator_module,
        "create_event_service",
        lambda **kwargs: object(),
    )

    monkeypatch.setattr(
        generator_module,
        "run_generation_loop",
        lambda **kwargs: (_ for _ in ()).throw(KeyboardInterrupt),
    )

    generator_module.run_generator(config)


# ---------------------------------------------------------------------
# main
# ---------------------------------------------------------------------


def test_main_builds_config_and_starts_generator(monkeypatch):
    captured = {}

    monkeypatch.setenv("GENERATOR_ENVIRONMENT", "local")
    monkeypatch.setenv("GENERATOR_INTERVAL_SECONDS", "10")
    monkeypatch.setenv("GENERATOR_RANDOM_SEED", "123")
    monkeypatch.setenv("GENERATOR_CATALOG", "")

    def fake_run_generator(config):
        captured["config"] = config

    monkeypatch.setattr(
        generator_module,
        "run_generator",
        fake_run_generator,
    )

    generator_module.main()

    config = captured["config"]

    assert config.environment == "local"
    assert config.catalog == ""
    assert config.interval_seconds == 10
    assert config.random_seed == 123


def test_main_uses_default_environment_variables(monkeypatch):
    captured = {}

    monkeypatch.delenv("GENERATOR_ENVIRONMENT", raising=False)
    monkeypatch.delenv("GENERATOR_CATALOG", raising=False)
    monkeypatch.delenv("GENERATOR_INTERVAL_SECONDS", raising=False)
    monkeypatch.delenv("GENERATOR_RANDOM_SEED", raising=False)

    monkeypatch.setattr(
        generator_module,
        "run_generator",
        lambda config: captured.update(config=config),
    )

    generator_module.main()

    config = captured["config"]

    assert config.environment == "local"
    assert config.catalog is None
    assert config.interval_seconds
