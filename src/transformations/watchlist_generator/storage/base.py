from abc import ABC, abstractmethod
from typing import Any


class BaseStorage(ABC):
    """Define the common interface for file storage backends."""

    @abstractmethod
    def exists(self, file_path: str) -> bool:
        """Check whether a file exists."""
        raise NotImplementedError

    @abstractmethod
    def read_json(self, file_path: str) -> dict[str, Any]:
        """Read a JSON file."""
        raise NotImplementedError

    @abstractmethod
    def write_json(
        self,
        file_path: str,
        data: dict[str, Any],
    ) -> None:
        """Create a JSON file without overwriting an existing file."""
        raise NotImplementedError

    @abstractmethod
    def replace_json(
        self,
        file_path: str,
        data: dict[str, Any],
    ) -> None:
        """Replace an existing JSON file."""
        raise NotImplementedError

    @abstractmethod
    def list_files(self, directory: str) -> list[str]:
        """List files in a directory."""
        raise NotImplementedError
