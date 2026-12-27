from copy import deepcopy


class WatchlistStateManager:
    """Manage the current state of cards in the fraud watchlist."""

    def __init__(self, initial_states: dict | None = None) -> None:
        self.states = deepcopy(initial_states) if initial_states is not None else {}

    def get_card_state(self, card_number: str) -> dict:
        """Return the current state of a card."""

        if card_number not in self.states:
            return {
                "status": "INACTIVE",
                "last_watchlist_id": None,
                "last_action": None,
                "risk_level": None,
                "last_updated": None,
            }

        return deepcopy(self.states[card_number])

    def get_card_status(self, card_number: str) -> str:
        """Return the current status of a card."""

        return self.get_card_state(card_number)["status"]

    def apply_event(self, event: dict) -> None:
        """Apply a watchlist event to the card state."""

        card_number = event["entity_id"]
        action = event["action"]
        status = event["status"]
        risk_level = event["risk_level"]

        if action == "ADD":
            if self.get_card_status(card_number) != "INACTIVE":
                raise ValueError("Cannot ADD an already active card.")

            if status != "ACTIVE":
                raise ValueError("ADD event must produce ACTIVE status.")

        elif action == "REMOVE":
            current_state = self.get_card_state(card_number)

            if current_state["status"] != "ACTIVE":
                raise ValueError("Cannot REMOVE an inactive card.")

            if status != "INACTIVE":
                raise ValueError("REMOVE event must produce INACTIVE status.")

            if risk_level != current_state["risk_level"]:
                raise ValueError("REMOVE event must preserve the risk level.")

        else:
            raise ValueError(f"Unsupported watchlist action: {action}")

        self.states[card_number] = {
            "status": status,
            "last_watchlist_id": event["watchlist_id"],
            "last_action": action,
            "risk_level": risk_level,
            "last_updated": event["effective_from"],
        }

    def get_all_states(self) -> dict:
        """Return all current card states."""

        return deepcopy(self.states)
