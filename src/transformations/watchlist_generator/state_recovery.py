from transformations.watchlist_generator.event_repository import (
    EventRepository,
)
from transformations.watchlist_generator.state_manager import (
    WatchlistStateManager,
)
from transformations.watchlist_generator.state_repository import (
    StateRepository,
)


def rebuild_state(
    event_repository: EventRepository,
    state_repository: StateRepository,
) -> WatchlistStateManager:
    """Rebuild the current card states from persisted events."""

    events = event_repository.load_events()

    state_manager = WatchlistStateManager()

    for event in events:
        try:
            state_manager.apply_event(event)
        except (KeyError, ValueError) as exc:
            raise ValueError(
                f"Unable to rebuild state from event "
                f"{event.get('watchlist_id', 'UNKNOWN')}: {exc}"
            ) from exc

    last_watchlist_id = max(
        (int(event["watchlist_id"][2:]) for event in events),
        default=0,
    )

    state_repository.ensure_last_watchlist_id(last_watchlist_id)

    state_repository.save(state_manager.states)

    return state_manager
