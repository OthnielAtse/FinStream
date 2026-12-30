import pytest

from transformations.watchlist_generator.config import GeneratorConfig


def test_local_configuration():
    config = GeneratorConfig(
        environment="local",
        interval_seconds=2,
        random_seed=123,
    )

    assert config.environment == "local"
    assert config.catalog is None
    assert config.interval_seconds == 2
    assert config.random_seed == 123


def test_databricks_configuration():
    config = GeneratorConfig(
        environment="databricks",
        catalog="finstream_dev",
    )

    assert config.environment == "databricks"
    assert config.catalog == "finstream_dev"
    assert config.interval_seconds == 5.0


def test_invalid_environment():
    with pytest.raises(ValueError, match="Unsupported environment"):
        GeneratorConfig(environment="production")


def test_databricks_requires_catalog():
    with pytest.raises(ValueError, match="catalog"):
        GeneratorConfig(environment="databricks")


def test_interval_must_be_positive():
    with pytest.raises(ValueError, match="positive"):
        GeneratorConfig(
            environment="local",
            interval_seconds=0,
        )


def test_random_seed_must_be_integer():
    with pytest.raises(ValueError, match="integer"):
        GeneratorConfig(
            environment="local",
            random_seed="invalid",
        )


def test_configuration_is_immutable():
    config = GeneratorConfig(environment="local")

    with pytest.raises(AttributeError):
        config.environment = "databricks"
