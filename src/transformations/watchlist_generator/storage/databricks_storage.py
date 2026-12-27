import json
from typing import Any

from .base import BaseStorage

dbutils = None


def _get_dbutils():
    """Load Databricks utilities only when needed."""
    global dbutils

    if dbutils is None:
        from databricks.sdk.runtime import dbutils as runtime_dbutils

        dbutils = runtime_dbutils

    return dbutils


class DatabricksStorage(BaseStorage):
    """Implement JSON file storage on Databricks Volumes."""

    def exists(self, file_path: str) -> bool:
        utils = _get_dbutils()

        parent = file_path.rsplit("/", 1)[0]
        filename = file_path.rsplit("/", 1)[-1]

        utils.fs.mkdirs(parent)

        entries = utils.fs.ls(parent)

        return any(item.name.rstrip("/") == filename for item in entries)

    def read_json(self, file_path: str) -> dict[str, Any]:
        utils = _get_dbutils()

        content = utils.fs.head(file_path, 10_000_000)
        data = json.loads(content)

        if not isinstance(data, dict):
            raise ValueError("JSON file must contain a JSON object.")

        return data

    def write_json(
        self,
        file_path: str,
        data: dict[str, Any],
    ) -> None:
        utils = _get_dbutils()

        parent = file_path.rsplit("/", 1)[0]
        utils.fs.mkdirs(parent)

        if self.exists(file_path):
            raise FileExistsError(file_path)

        content = json.dumps(data, indent=2, ensure_ascii=False)

        utils.fs.put(file_path, content, overwrite=False)

    def replace_json(
        self,
        file_path: str,
        data: dict[str, Any],
    ) -> None:
        utils = _get_dbutils()

        parent = file_path.rsplit("/", 1)[0]
        utils.fs.mkdirs(parent)

        content = json.dumps(data, indent=2, ensure_ascii=False)

        utils.fs.put(file_path, content, overwrite=True)

    def list_files(self, directory: str) -> list[str]:
        utils = _get_dbutils()

        utils.fs.mkdirs(directory)

        entries = utils.fs.ls(directory)

        return sorted(entry.path for entry in entries if not entry.isDir())
