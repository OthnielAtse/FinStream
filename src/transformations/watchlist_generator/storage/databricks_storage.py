import json
from typing import Any

from databricks.sdk.runtime import dbutils

from .base import BaseStorage


class DatabricksStorage(BaseStorage):
    """Implement JSON file storage on Databricks Volumes."""

    def exists(self, file_path: str) -> bool:
        parent = file_path.rsplit("/", 1)[0]
        filename = file_path.rsplit("/", 1)[-1]

        dbutils.fs.mkdirs(parent)

        entries = dbutils.fs.ls(parent)

        return any(item.name.rstrip("/") == filename for item in entries)

    def read_json(self, file_path: str) -> dict[str, Any]:
        content = dbutils.fs.head(file_path, 10_000_000)
        data = json.loads(content)

        if not isinstance(data, dict):
            raise ValueError("JSON file must contain a JSON object.")

        return data

    def write_json(
        self,
        file_path: str,
        data: dict[str, Any],
    ) -> None:
        parent = file_path.rsplit("/", 1)[0]
        dbutils.fs.mkdirs(parent)

        if self.exists(file_path):
            raise FileExistsError(file_path)

        content = json.dumps(data, indent=2, ensure_ascii=False)

        dbutils.fs.put(file_path, content, overwrite=False)

    def replace_json(
        self,
        file_path: str,
        data: dict[str, Any],
    ) -> None:
        parent = file_path.rsplit("/", 1)[0]
        dbutils.fs.mkdirs(parent)

        content = json.dumps(data, indent=2, ensure_ascii=False)

        dbutils.fs.put(file_path, content, overwrite=True)

    def list_files(self, directory: str) -> list[str]:
        dbutils.fs.mkdirs(directory)

        entries = dbutils.fs.ls(directory)

        return sorted(entry.path for entry in entries if not entry.isDir())
