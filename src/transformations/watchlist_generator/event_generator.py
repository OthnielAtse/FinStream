import random
from datetime import datetime, timezone


class WatchlistEventGenerator:
    """Generate realistic fraud watchlist events."""

    RISK_LEVELS = ["LOW", "MEDIUM", "HIGH", "CRITICAL"]

    REASONS = {
        "PHISHING": "Card details compromised through phishing.",
        "ACCOUNT_TAKEOVER": "Unauthorized access to customer account.",
        "LOST_CARD": "Customer reported a lost card.",
        "STOLEN_CARD": "Customer reported a stolen card.",
        "VELOCITY_FRAUD": "Unusual transaction frequency detected.",
        "SUSPICIOUS_ACTIVITY": "Suspicious card activity detected.",
        "COMPROMISED_DEVICE": "Card associated with a compromised device.",
    }

    REPORTERS = [
        "SOC",
        "AML Team",
        "Fraud Team",
        "Customer Care",
    ]

    SOURCES = [
        "Manual",
        "External Feed",
        "AML",
        "CRM",
    ]

    LOCATIONS = {
        "India": [
            "Hyderabad",
            "Pune",
            "Delhi",
            "Chennai",
            "Bengaluru",
            "Mumbai",
        ],
    }

    def __init__(
        self,
        customer_cards: list[str],
        random_seed: int = 42,
    ) -> None:
        if not customer_cards:
            raise ValueError("Customer cards must not be empty.")

        self.customer_cards = {
            card.strip() for card in customer_cards if card and card.strip()
        }

        if not self.customer_cards:
            raise ValueError("No valid customer cards provided.")

        self.random = random.Random(random_seed)

    def generate_event(
        self,
        card_number: str,
        current_status: str,
        watchlist_id: str,
        current_risk_level: str | None = None,
    ) -> dict:
        """Generate one valid ADD or REMOVE event."""

        if not isinstance(watchlist_id, str) or not watchlist_id.strip():
            raise ValueError("A valid watchlist ID must be provided.")

        if card_number not in self.customer_cards:
            raise ValueError("Unknown customer card.")

        if current_status not in {"ACTIVE", "INACTIVE"}:
            raise ValueError("Invalid card status.")

        if current_status == "ACTIVE":
            if current_risk_level not in self.RISK_LEVELS:
                raise ValueError("An active card must have a valid risk level.")

            action = "REMOVE"
            new_status = "INACTIVE"
            risk_level = current_risk_level

        else:
            action = "ADD"
            new_status = "ACTIVE"
            risk_level = self.random.choice(self.RISK_LEVELS)

        reason_code = self.random.choice(list(self.REASONS.keys()))

        country = self.random.choice(list(self.LOCATIONS.keys()))

        city = self.random.choice(self.LOCATIONS[country])

        return {
            "watchlist_id": watchlist_id,
            "watch_type": "CARD",
            "entity_id": card_number,
            "risk_level": risk_level,
            "action": action,
            "reason_code": reason_code,
            "reason_description": self.REASONS[reason_code],
            "status": new_status,
            "effective_from": datetime.now(timezone.utc).isoformat(),
            "reported_by": self.random.choice(self.REPORTERS),
            "reported_source": self.random.choice(self.SOURCES),
            "country": country,
            "city": city,
        }
