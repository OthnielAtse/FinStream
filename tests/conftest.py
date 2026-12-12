from __future__ import annotations

from types import SimpleNamespace

import pytest
from models import Transaction
from utils import utc_now_iso


@pytest.fixture
def sample_customer() -> SimpleNamespace:
    return SimpleNamespace(
        customer_id="CUST000001",
        trusted_device_id="DEV0001",
        customer_segment="Regular",
        country="India",
        preferred_country="India",
        preferred_spending_min=100.0,
        preferred_spending_max=1000.0,
        card_number="4111111111111111",
    )


@pytest.fixture
def sample_merchant() -> SimpleNamespace:
    return SimpleNamespace(
        merchant_id="MER0001",
        merchant_name="Test Grocery",
        merchant_category="Grocery",
        city="Delhi",
        country="India",
        merchant_risk="LOW",
        is_blacklisted=False,
    )


@pytest.fixture
def transaction_factory():
    def build_transaction(**overrides: object) -> Transaction:
        values: dict[str, object] = {
            "transaction_id": "TXN0000001",
            "customer_id": "CUST000001",
            "card_number": "4111111111111111",
            "merchant_id": "MER0001",
            "merchant_name": "Test Grocery",
            "merchant_category": "Grocery",
            "amount": 100.0,
            "currency": "INR",
            "transaction_type": "PURCHASE",
            "payment_channel": "POS",
            "device_id": "DEV0001",
            "city": "Delhi",
            "country": "India",
            "transaction_timestamp": utc_now_iso(),
            "is_international": False,
            "fraud_score": 0,
            "fraud_reason": "NORMAL",
        }
        values.update(overrides)
        return Transaction(**values)

    return build_transaction
