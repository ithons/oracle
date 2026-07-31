from __future__ import annotations

import pytest

from oracle.persistence.blob_store import BlobIntegrityError, BlobStore


def test_blob_store_is_content_addressed(tmp_path) -> None:  # type: ignore[no-untyped-def]
    store = BlobStore(tmp_path)

    first = store.put_bytes(b"hello")
    second = store.put_bytes(b"hello")

    assert first == second
    assert store.get_bytes(first) == b"hello"


def test_blob_store_rejects_tampered_bytes(tmp_path) -> None:  # type: ignore[no-untyped-def]
    store = BlobStore(tmp_path)
    digest = store.put_bytes(b"trusted")
    store._path_for(digest).write_bytes(b"tampered")

    with pytest.raises(BlobIntegrityError, match="content integrity"):
        store.get_bytes(digest)


def test_blob_store_rejects_tampered_json(tmp_path) -> None:  # type: ignore[no-untyped-def]
    store = BlobStore(tmp_path)
    digest = store.put_json({"trusted": True})
    store._path_for(digest).write_text('{"trusted": false}', encoding="utf-8")

    with pytest.raises(BlobIntegrityError, match="content integrity"):
        store.get_json(digest)

    with pytest.raises(BlobIntegrityError, match="content integrity"):
        store.put_json({"trusted": True})

    with pytest.raises(BlobIntegrityError, match="content integrity"):
        store.byte_count(digest)
