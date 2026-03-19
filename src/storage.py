"""Blob storage abstractions."""

from abc import ABC, abstractmethod
from pathlib import Path


class BlobStorage(ABC):
    """Abstract email body storage."""

    @abstractmethod
    def read_text(self, relative_path: str) -> str:
        """Read a text blob by path."""


class LocalBlobStorage(BlobStorage):
    """Filesystem-backed blob storage."""

    def __init__(self, root_path: Path | str) -> None:
        """Initialize storage with a root directory."""
        self._root_path = Path(root_path).resolve()

    def read_text(self, relative_path: str) -> str:
        """Read a UTF-8 blob from the local filesystem."""
        candidate = Path(relative_path)
        if candidate.is_absolute():
            raise ValueError("Blob path must be relative to the configured blob root.")

        resolved_path = (self._root_path / candidate).resolve()
        try:
            resolved_path.relative_to(self._root_path)
        except ValueError as exc:
            raise ValueError("Blob path must stay inside the configured blob root.") from exc

        return resolved_path.read_text(encoding="utf-8")
