from dataclasses import replace
from pathlib import Path

import config
import pytest
from config import Settings, load_settings, validate_settings


@pytest.fixture
def required_environment(monkeypatch):
    monkeypatch.setattr(config, "load_dotenv", lambda *args, **kwargs: None)
    monkeypatch.setenv("BOOTSTRAP_SERVERS", "broker.example:9092")
    monkeypatch.setenv("API_KEY", "test-key")
    monkeypatch.setenv("API_SECRET", "test-secret")
    for name in (
        "TOPIC_NAME",
        "TRANSACTIONS_PER_SECOND",
        "FRAUD_PERCENTAGE",
        "TOTAL_CUSTOMERS",
        "TOTAL_MERCHANTS",
        "RANDOM_SEED",
    ):
        monkeypatch.delenv(name, raising=False)


def test_load_settings_uses_defaults(required_environment, tmp_path):
    settings = load_settings(tmp_path)

    assert settings.bootstrap_servers == "broker.example:9092"
    assert settings.topic_name == "credit_card_transactions"
    assert settings.transactions_per_second == 5
    assert settings.fraud_percentage == 0.08
    assert settings.total_customers == 1000
    assert settings.total_merchants == 200
    assert settings.random_seed == 42
    assert settings.base_dir == tmp_path


def test_load_settings_reads_repository_root_dotenv_by_default(
    required_environment, monkeypatch
):
    loaded_paths = []
    monkeypatch.setattr(
        config,
        "load_dotenv",
        lambda path, override: loaded_paths.append((path, override)),
    )

    load_settings()

    assert loaded_paths == [(Path(__file__).resolve().parents[1] / ".env", False)]


def test_load_settings_reads_environment_overrides(
    required_environment, monkeypatch, tmp_path
):
    monkeypatch.setenv("TOPIC_NAME", "test-transactions")
    monkeypatch.setenv("TRANSACTIONS_PER_SECOND", "12")
    monkeypatch.setenv("FRAUD_PERCENTAGE", "0.25")

    settings = load_settings(tmp_path)

    assert settings.topic_name == "test-transactions"
    assert settings.transactions_per_second == 12
    assert settings.fraud_percentage == 0.25


def test_load_settings_requires_kafka_credentials(monkeypatch, tmp_path):
    monkeypatch.setattr(config, "load_dotenv", lambda *args, **kwargs: None)
    for name in ("BOOTSTRAP_SERVERS", "API_KEY", "API_SECRET"):
        monkeypatch.delenv(name, raising=False)

    with pytest.raises(ValueError, match="BOOTSTRAP_SERVERS, API_KEY, API_SECRET"):
        load_settings(tmp_path)


def valid_settings() -> Settings:
    return Settings(
        bootstrap_servers="broker.example:9092",
        api_key="test-key",
        api_secret="test-secret",
        topic_name="transactions",
        transactions_per_second=5,
        fraud_percentage=0.08,
        total_customers=10,
        total_merchants=5,
        random_seed=42,
        base_dir=Path("."),
    )


@pytest.mark.parametrize(
    ("field", "value", "message"),
    [
        ("transactions_per_second", 0, "TRANSACTIONS_PER_SECOND must be positive"),
        ("fraud_percentage", 1.1, "FRAUD_PERCENTAGE must be between 0 and 1"),
        ("total_customers", 0, "TOTAL_CUSTOMERS must be positive"),
        ("total_merchants", 0, "TOTAL_MERCHANTS must be positive"),
    ],
)
def test_validate_settings_rejects_invalid_values(field, value, message):
    with pytest.raises(ValueError, match=message):
        validate_settings(replace(valid_settings(), **{field: value}))
