from __future__ import annotations

from oracle.persistence.blob_store import BlobStore


def test_blob_store_is_content_addressed(tmp_path) -> None:  # type: ignore[no-untyped-def]
    store = BlobStore(tmp_path)

    first = store.put_bytes(b"hello")
    second = store.put_bytes(b"hello")

    assert first == second
    assert store.get_bytes(first) == b"hello"
