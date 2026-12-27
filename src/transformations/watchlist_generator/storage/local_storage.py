import json
import os
import tempfile
from pathlib import Path
from typing import Any

from .base import BaseStorage


class LocalStorage(BaseStorage):
    """Implement JSON file storage on the local filesystem."""

    def exists(self, file_path: str) -> bool:
        return Path(file_path).is_file()

    def read_json(self, file_path: str) -> dict[str, Any]:
        path = Path(file_path)

        with path.open("r", encoding="utf-8") as file:
            data = json.load(file)

        if not isinstance(data, dict):
            raise ValueError("JSON file must contain a JSON object.")

        return data

    def write_json(
        self,
        file_path: str,
        data: dict[str, Any],
    ) -> None:
        path = Path(file_path)
        path.parent.mkdir(parents=True, exist_ok=True)

        with path.open("x", encoding="utf-8") as file:
            json.dump(data, file, indent=2, ensure_ascii=False)

    def replace_json(
        self,
        file_path: str,
        data: dict[str, Any],
    ) -> None:
        path = Path(file_path)
        path.parent.mkdir(parents=True, exist_ok=True)

        temp_path = None

        try:
            with tempfile.NamedTemporaryFile(
                mode="w",
                encoding="utf-8",
                dir=path.parent,
                suffix=".tmp",
                delete=False,
            ) as temp_file:
                temp_path = Path(temp_file.name)

                json.dump(
                    data,
                    temp_file,
                    indent=2,
                    ensure_ascii=False,
                )

                temp_file.flush()
                os.fsync(temp_file.fileno())

            os.replace(temp_path, path)

        finally:
            if temp_path is not None and temp_path.exists():
                temp_path.unlink()

    def list_files(self, directory: str) -> list[str]:
        path = Path(directory)

        if not path.is_dir():
            return []

        return sorted(str(file) for file in path.iterdir() if file.is_file())
