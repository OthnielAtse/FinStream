from fraud_engine import FraudEngine
from transaction_generator import TransactionGenerator


def test_transaction_generator_creates_valid_transaction(
    sample_customer, sample_merchant
):
    generator = TransactionGenerator(
        customers=[sample_customer],
        merchants=[sample_merchant],
        fraud_engine=FraudEngine(fraud_percentage=0, seed=1),
        random_seed=42,
        transactions_per_second=5,
    )

    transaction = generator.generate_transaction()

    assert transaction.transaction_id == "TXN0000001"
    assert transaction.customer_id == sample_customer.customer_id
    assert transaction.merchant_id == sample_merchant.merchant_id
    assert transaction.amount > 0
    assert transaction.fraud_reason == "NORMAL"
    assert transaction.fraud_score == 0
