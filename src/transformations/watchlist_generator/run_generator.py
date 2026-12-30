import os
import time
from pathlib import Path

from transformations.watchlist_generator.config import GeneratorConfig
from transformations.watchlist_generator.event_generator import (
    WatchlistEventGenerator,
)
from transformations.watchlist_generator.event_repository import EventRepository
from transformations.watchlist_generator.event_service import (
    WatchlistEventService,
)
from transformations.watchlist_generator.state_manager import (
    WatchlistStateManager,
)
from transformations.watchlist_generator.state_recovery import rebuild_state
from transformations.watchlist_generator.state_repository import StateRepository
from transformations.watchlist_generator.storage.base import BaseStorage
from transformations.watchlist_generator.storage.factory import create_storage
from transformations.watchlist_generator.storage_config import (
    StorageConfig,
    create_storage_config,
)


def load_customer_cards(config: GeneratorConfig) -> list[str]:
    """Load customer cards from the configured environment."""

    if config.environment == "local":
        from transformations.watchlist_generator.local_customer_loader import (
            load_customer_cards as load_local_cards,
        )

        project_root = Path(__file__).resolve().parents[3]
        customer_file = project_root / "data" / "source" / "customers_test.csv"

        return load_local_cards(customer_file)

    if config.environment == "databricks":
        from databricks.sdk.runtime import spark

        from transformations.watchlist_generator.customer_loader import (
            load_customer_cards as load_databricks_cards,
        )

        if not config.catalog:
            raise ValueError("A catalog must be provided for Databricks.")

        return load_databricks_cards(spark, config.catalog)

    raise ValueError(f"Unsupported environment: {config.environment}")


def create_repositories(
    config: GeneratorConfig,
) -> tuple[EventRepository, StateRepository]:
    """Create storage and repositories for the configured environment."""

    storage: BaseStorage = create_storage(config.environment)

    storage_config: StorageConfig = create_storage_config(
        environment=config.environment,
        catalog=config.catalog,
    )

    event_repository = EventRepository(
        storage=storage,
        events_directory=storage_config.events_directory,
    )

    state_repository = StateRepository(
        storage=storage,
        file_path=storage_config.state_file,
    )

    return event_repository, state_repository


def initialize_state(
    event_repository: EventRepository,
    state_repository: StateRepository,
) -> WatchlistStateManager:
    """Restore the current watchlist state from event history."""

    return rebuild_state(
        event_repository=event_repository,
        state_repository=state_repository,
    )


def create_event_service(
    config: GeneratorConfig,
    customer_cards: list[str],
    state_manager: WatchlistStateManager,
    event_repository: EventRepository,
    state_repository: StateRepository,
) -> WatchlistEventService:
    """Create the watchlist event service."""

    event_generator = WatchlistEventGenerator(
        customer_cards=customer_cards,
        random_seed=config.random_seed,
    )

    return WatchlistEventService(
        customer_cards=customer_cards,
        event_generator=event_generator,
        state_manager=state_manager,
        state_repository=state_repository,
        event_repository=event_repository,
        random_seed=config.random_seed,
    )


def run_generation_loop(
    event_service: WatchlistEventService,
    interval_seconds: float,
    max_events: int | None = None,
) -> None:
    """Generate watchlist events continuously."""

    generated_events = 0

    while max_events is None or generated_events < max_events:
        event = event_service.generate_and_save_event()

        print(
            f"Generated event {event['watchlist_id']} "
            f"for card {event['entity_id']}: "
            f"{event['action']} -> {event['status']}"
        )

        generated_events += 1

        if max_events is None or generated_events < max_events:
            time.sleep(interval_seconds)


def run_generator(config: GeneratorConfig) -> None:
    """Initialize and run the watchlist generator."""

    print(f"Starting watchlist generator in {config.environment} environment...")

    # 1. Load customer cards
    customer_cards = load_customer_cards(config)

    # 2. Create repositories
    event_repository, state_repository = create_repositories(config)

    # 3. Restore the current state
    state_manager = initialize_state(
        event_repository,
        state_repository,
    )

    # 4. Create the event service
    event_service = create_event_service(
        config=config,
        customer_cards=customer_cards,
        state_manager=state_manager,
        event_repository=event_repository,
        state_repository=state_repository,
    )

    print(f"Loaded {len(customer_cards)} customer cards.")
    print("Watchlist generator is running. Press Ctrl+C to stop.")

    # 5. Start continuous generation
    try:
        run_generation_loop(
            event_service=event_service,
            interval_seconds=config.interval_seconds,
        )
    except KeyboardInterrupt:
        print("\nWatchlist generator stopped by user.")


def main() -> None:
    """Build the generator configuration and start execution."""

    environment = os.getenv("GENERATOR_ENVIRONMENT", "local")
    catalog = os.getenv("GENERATOR_CATALOG")

    try:
        interval_seconds = float(os.getenv("GENERATOR_INTERVAL_SECONDS", "5"))
        random_seed = int(os.getenv("GENERATOR_RANDOM_SEED", "42"))

    except ValueError as exc:
        raise ValueError(
            "Invalid generator configuration. "
            "GENERATOR_INTERVAL_SECONDS must be numeric and "
            "GENERATOR_RANDOM_SEED must be an integer."
        ) from exc

    config = GeneratorConfig(
        environment=environment,
        catalog=catalog,
        interval_seconds=interval_seconds,
        random_seed=random_seed,
    )

    run_generator(config)


if __name__ == "__main__":
    main()
