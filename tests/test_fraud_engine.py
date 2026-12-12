from fraud_engine import FraudEngine
from utils import utc_now_iso


def test_normal_transaction_has_zero_score(
    sample_customer, sample_merchant, transaction_factory
):
    transaction = transaction_factory()
    score, reason = FraudEngine(fraud_percentage=0, seed=1).evaluate(
        transaction, sample_customer, sample_merchant
    )

    assert (score, reason) == (0, "NORMAL")


def test_high_value_transaction_is_flagged(
    sample_customer, sample_merchant, transaction_factory
):
    transaction = transaction_factory(amount=100_001)
    score, reason = FraudEngine(fraud_percentage=0, seed=1).evaluate(
        transaction, sample_customer, sample_merchant
    )

    assert (score, reason) == (40, "HIGH_VALUE_TRANSACTION")


def test_forced_fraud_selects_highest_impact_reason(
    sample_customer, sample_merchant, transaction_factory
):
    sample_merchant.merchant_risk = "HIGH"
    sample_merchant.is_blacklisted = True
    score, reason = FraudEngine(fraud_percentage=1, seed=1).evaluate(
        transaction_factory(),
        sample_customer,
        sample_merchant,
        force_fraud=True,
    )

    assert (score, reason) == (85, "BLACKLISTED_MERCHANT")


def test_sixth_recent_transaction_triggers_velocity_rule(
    sample_customer, sample_merchant, transaction_factory
):
    engine = FraudEngine(fraud_percentage=0, seed=1)
    for _ in range(5):
        engine.evaluate(
            transaction_factory(transaction_timestamp=utc_now_iso()),
            sample_customer,
            sample_merchant,
        )

    score, reason = engine.evaluate(
        transaction_factory(transaction_timestamp=utc_now_iso()),
        sample_customer,
        sample_merchant,
    )

    assert (score, reason) == (45, "VELOCITY_FRAUD")
