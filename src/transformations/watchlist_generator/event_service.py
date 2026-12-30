import random

from transformations.watchlist_generator.event_generator import (
    WatchlistEventGenerator,
)
from transformations.watchlist_generator.event_repository import (
    EventRepository,
)
from transformations.watchlist_generator.state_manager import (
    WatchlistStateManager,
)
from transformations.watchlist_generator.state_repository import (
    StateRepository,
)


class WatchlistEventService:
    """Coordinate watchlist event generation and persistence."""

    def __init__(
        self,
        customer_cards: list[str],
        event_generator: WatchlistEventGenerator,
        state_manager: WatchlistStateManager,
        state_repository: StateRepository,
        event_repository: EventRepository,
        random_seed: int = 42,
    ) -> None:
        if not customer_cards:
            raise ValueError("Customer cards must not be empty.")

        self.customer_cards = customer_cards
        self.event_generator = event_generator
        self.state_manager = state_manager
        self.state_repository = state_repository
        self.event_repository = event_repository
        self.random = random.Random(random_seed)

    def generate_and_save_event(self) -> dict:
        """Generate, persist, and apply one watchlist event."""

        card_number = self.random.choice(self.customer_cards)

        card_state = self.state_manager.get_card_state(card_number)

        watchlist_id = self.state_repository.allocate_watchlist_id()

        event = self.event_generator.generate_event(
            card_number=card_number,
            current_status=card_state["status"],
            current_risk_level=card_state["risk_level"],
            watchlist_id=watchlist_id,
        )

        self.event_repository.save_event(event)

        self.state_manager.apply_event(event)

        self.state_repository.save(self.state_manager.states)

        return event
