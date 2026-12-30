import json

from transformations.watchlist_generator.storage.base import BaseStorage


class StateRepository:
    """Persist card states and watchlist ID metadata."""

    METADATA_KEY = "_metadata"
    LAST_ID_KEY = "last_watchlist_id"

    def __init__(
        self,
        storage: BaseStorage,
        file_path: str,
    ) -> None:
        self.storage = storage
        self.file_path = file_path

    def exists(self) -> bool:
        """Check whether the state file exists."""

        return self.storage.exists(self.file_path)

    def _load_document(self) -> dict:
        """Load the complete document, including metadata."""

        if not self.exists():
            return {self.METADATA_KEY: {self.LAST_ID_KEY: 0}}

        try:
            data = self.storage.read_json(self.file_path)

        except json.JSONDecodeError as exc:
            raise ValueError(f"Invalid state file: {self.file_path}") from exc

        metadata = data.setdefault(
            self.METADATA_KEY,
            {self.LAST_ID_KEY: 0},
        )

        if not isinstance(metadata, dict):
            raise ValueError("Invalid state metadata.")

        last_id = metadata.get(self.LAST_ID_KEY)

        if not isinstance(last_id, int) or isinstance(last_id, bool) or last_id < 0:
            raise ValueError("Invalid last_watchlist_id metadata.")

        return data

    def _save_document(self, data: dict) -> None:
        """Replace the state document using the configured storage backend."""

        self.storage.replace_json(self.file_path, data)

    def load(self) -> dict:
        """Load card states without exposing metadata."""

        data = self._load_document()

        return {key: value for key, value in data.items() if key != self.METADATA_KEY}

    def save(self, states: dict) -> None:
        """Persist card states while preserving metadata."""

        if not isinstance(states, dict):
            raise TypeError("States must be a dictionary.")

        if self.METADATA_KEY in states:
            raise ValueError("Card states cannot contain the metadata key.")

        data = self._load_document()

        metadata = data[self.METADATA_KEY]

        data = {
            self.METADATA_KEY: metadata,
            **states,
        }

        self._save_document(data)

    def get_last_watchlist_id(self) -> int:
        """Return the last allocated watchlist ID number."""

        data = self._load_document()

        return data[self.METADATA_KEY][self.LAST_ID_KEY]

    def allocate_watchlist_id(self) -> str:
        """Allocate and persist the next watchlist ID."""

        data = self._load_document()

        last_id = data[self.METADATA_KEY][self.LAST_ID_KEY]
        next_id = last_id + 1

        data[self.METADATA_KEY][self.LAST_ID_KEY] = next_id

        self._save_document(data)

        return f"WL{next_id:06d}"

    def ensure_last_watchlist_id(self, minimum_id: int) -> None:
        """Ensure the ID counter is at least the provided value."""

        if (
            not isinstance(minimum_id, int)
            or isinstance(minimum_id, bool)
            or minimum_id < 0
        ):
            raise ValueError("minimum_id must be a non-negative integer.")

        data = self._load_document()
        metadata = data[self.METADATA_KEY]

        current_id = metadata[self.LAST_ID_KEY]

        if minimum_id > current_id:
            metadata[self.LAST_ID_KEY] = minimum_id
            self._save_document(data)
