import pytest

from transformations.watchlist_generator.local_customer_loader import (
    load_customer_cards,
)


def test_load_customer_cards(tmp_path):
    csv_file = tmp_path / "customers.csv"

    csv_file.write_text(
        "card_number\nCARD003\nCARD001\nCARD002\n",
        encoding="utf-8",
    )

    cards = load_customer_cards(csv_file)

    assert cards == ["CARD001", "CARD002", "CARD003"]


def test_load_customer_cards_removes_duplicates(tmp_path):
    csv_file = tmp_path / "customers.csv"

    csv_file.write_text(
        "card_number\nCARD001\nCARD001\nCARD002\n",
        encoding="utf-8",
    )

    cards = load_customer_cards(csv_file)

    assert cards == ["CARD001", "CARD002"]


def test_load_customer_cards_file_not_found(tmp_path):
    with pytest.raises(FileNotFoundError):
        load_customer_cards(tmp_path / "missing.csv")


def test_load_customer_cards_missing_column(tmp_path):
    csv_file = tmp_path / "customers.csv"

    csv_file.write_text(
        "customer_id\n123\n",
        encoding="utf-8",
    )

    with pytest.raises(ValueError, match="card_number"):
        load_customer_cards(csv_file)


def test_load_customer_cards_empty_file(tmp_path):
    csv_file = tmp_path / "customers.csv"

    csv_file.write_text(
        "card_number\n",
        encoding="utf-8",
    )

    with pytest.raises(ValueError, match="No valid customer cards"):
        load_customer_cards(csv_file)
