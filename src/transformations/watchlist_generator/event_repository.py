import re

from transformations.watchlist_generator.storage.base import BaseStorage


class EventRepository:
    """Persist and retrieve fraud watchlist events."""

    def __init__(
        self,
        storage: BaseStorage,
        events_directory: str,
    ) -> None:
        self.storage = storage
        self.events_directory = events_directory

    @staticmethod
    def _validate_watchlist_id(watchlist_id: str) -> None:
        """Validate the watchlist ID format."""

        if not isinstance(watchlist_id, str) or not re.fullmatch(
            r"WL\d{6,}",
            watchlist_id,
        ):
            raise ValueError(f"Invalid watchlist ID: {watchlist_id}")

    def _get_event_path(self, watchlist_id: str) -> str:
        """Build the path associated with an event ID."""

        self._validate_watchlist_id(watchlist_id)

        return f"{self.events_directory}/{watchlist_id}.json"

    def exists(self, watchlist_id: str) -> bool:
        """Check whether an event already exists."""

        return self.storage.exists(self._get_event_path(watchlist_id))

    def save_event(self, event: dict) -> None:
        """Persist an event without overwriting an existing one."""

        if not isinstance(event, dict):
            raise TypeError("Event must be a dictionary.")

        watchlist_id = event.get("watchlist_id")
        event_path = self._get_event_path(watchlist_id)

        self.storage.write_json(event_path, event)

    def load_events(self) -> list[dict]:
        """Load all persisted watchlist events."""

        files = self.storage.list_files(self.events_directory)
        events = []

        for file_path in files:
            if not file_path.endswith(".json"):
                continue

            event = self.storage.read_json(file_path)

            watchlist_id = event.get("watchlist_id")

            if watchlist_id is None:
                raise ValueError(f"Missing watchlist_id in event file: {file_path}")

            self._validate_watchlist_id(watchlist_id)

            expected_id = file_path.rsplit("/", 1)[-1].removesuffix(".json")

            if watchlist_id != expected_id:
                raise ValueError(f"Watchlist ID mismatch in file: {file_path}")

            events.append(event)

        return sorted(
            events,
            key=lambda event: int(event["watchlist_id"][2:]),
        )
