import csv
from pathlib import Path


def load_customer_cards(file_path: str | Path) -> list[str]:
    """Load distinct customer card numbers from a local CSV file."""

    path = Path(file_path)

    if not path.is_file():
        raise FileNotFoundError(f"Customer CSV file not found: {path}")

    with path.open(
        mode="r",
        encoding="utf-8",
        newline="",
    ) as file:
        reader = csv.DictReader(file)

        if not reader.fieldnames or "card_number" not in reader.fieldnames:
            raise ValueError("Customer CSV must contain a 'card_number' column.")

        cards = {
            row["card_number"].strip()
            for row in reader
            if row.get("card_number") and row["card_number"].strip()
        }

    if not cards:
        raise ValueError(f"No valid customer cards found in {path}.")

    return sorted(cards)
