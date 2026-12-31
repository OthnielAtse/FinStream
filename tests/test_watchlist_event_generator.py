import pytest

from transformations.watchlist_generator.event_generator import (
    WatchlistEventGenerator,
)


@pytest.fixture
def generator():
    return WatchlistEventGenerator(
        customer_cards=["5008514036965665"],
        random_seed=42,
    )


def test_generate_add_event(generator):
    event = generator.generate_event(
        card_number="5008514036965665",
        current_status="INACTIVE",
        watchlist_id="WL000001",
    )

    assert event["action"] == "ADD"
    assert event["status"] == "ACTIVE"
    assert event["risk_level"] in generator.RISK_LEVELS


def test_generate_remove_event_preserves_risk_level(generator):
    event = generator.generate_event(
        card_number="5008514036965665",
        current_status="ACTIVE",
        watchlist_id="WL000002",
        current_risk_level="HIGH",
    )

    assert event["action"] == "REMOVE"
    assert event["status"] == "INACTIVE"
    assert event["risk_level"] == "HIGH"


def test_generate_event_rejects_unknown_card(generator):
    with pytest.raises(ValueError, match="Unknown customer card"):
        generator.generate_event(
            card_number="UNKNOWN_CARD",
            current_status="INACTIVE",
            watchlist_id="WL000003",
        )


def test_generate_event_rejects_invalid_status(generator):
    with pytest.raises(ValueError, match="Invalid card status"):
        generator.generate_event(
            card_number="5008514036965665",
            current_status="PENDING",
            watchlist_id="WL000004",
        )


def test_generate_remove_event_requires_risk_level(generator):
    with pytest.raises(ValueError, match="risk level"):
        generator.generate_event(
            card_number="5008514036965665",
            current_status="ACTIVE",
            watchlist_id="WL000005",
        )


def test_generate_event_uses_provided_watchlist_id(generator):
    event = generator.generate_event(
        card_number="5008514036965665",
        current_status="INACTIVE",
        watchlist_id="WL000123",
    )

    assert event["watchlist_id"] == "WL000123"
