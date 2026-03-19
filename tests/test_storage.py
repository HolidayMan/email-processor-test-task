"""Unit tests for blob storage."""

import pytest

from src.storage import LocalBlobStorage


@pytest.mark.unit
def test_local_blob_storage_reads_text(tmp_path) -> None:
    """Local blob storage should read a file under the root."""
    blobs_root = tmp_path / "blobs"
    email_dir = blobs_root / "emails"
    email_dir.mkdir(parents=True)
    (email_dir / "body.txt").write_text("Hello from blob storage", encoding="utf-8")

    storage = LocalBlobStorage(blobs_root)

    assert storage.read_text("emails/body.txt") == "Hello from blob storage"


@pytest.mark.unit
def test_local_blob_storage_rejects_path_traversal(tmp_path) -> None:
    """Local blob storage should reject paths that leave the root."""
    storage = LocalBlobStorage(tmp_path / "blobs")

    with pytest.raises(ValueError, match="blob root"):
        storage.read_text("../secret.txt")
