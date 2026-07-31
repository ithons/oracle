from __future__ import annotations

import os
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import BinaryIO

import pytest

import oracle.persistence.blob_store as blob_store_module
from oracle.core.hashing import sha256_bytes
from oracle.persistence.blob_store import BlobIntegrityError, BlobStore


def test_blob_store_is_content_addressed(tmp_path: Path) -> None:
    store = BlobStore(tmp_path)

    first = store.put_bytes(b"hello")
    second = store.put_bytes(b"hello")

    assert first == second
    assert store.get_bytes(first) == b"hello"
    assert list(tmp_path.rglob(".blob-*.tmp")) == []


def test_blob_store_concurrent_writers_share_one_blob(tmp_path: Path) -> None:
    store = BlobStore(tmp_path)
    content = b"shared content" * 1024

    with ThreadPoolExecutor(max_workers=8) as executor:
        digests = list(executor.map(store.put_bytes, [content] * 32))

    assert len(set(digests)) == 1
    assert store.get_bytes(digests[0]) == content
    assert list(tmp_path.rglob(".blob-*.tmp")) == []


def test_blob_store_cleans_partial_temporary_write(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    store = BlobStore(tmp_path)

    def interrupt_after_prefix(file: BinaryIO, content: bytes) -> None:
        assert file.write(content[:3]) == 3
        raise OSError("injected write interruption")

    monkeypatch.setattr(blob_store_module, "_write_all", interrupt_after_prefix)

    with pytest.raises(OSError, match="write interruption"):
        store.put_bytes(b"content that must not be published")

    assert list(tmp_path.rglob(".blob-*.tmp")) == []
    assert [path for path in tmp_path.rglob("*") if path.is_file()] == []


def test_blob_store_cleans_temporary_file_when_publication_fails(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    store = BlobStore(tmp_path)

    def fail_publication(source: Path, destination: Path) -> bool:
        raise PermissionError("injected publication failure")

    monkeypatch.setattr(blob_store_module, "_publish_without_replacement", fail_publication)

    with pytest.raises(PermissionError, match="publication failure"):
        store.put_bytes(b"content")

    assert list(tmp_path.rglob(".blob-*.tmp")) == []
    assert [path for path in tmp_path.rglob("*") if path.is_file()] == []


def test_blob_store_never_replaces_corrupt_existing_target(tmp_path: Path) -> None:
    store = BlobStore(tmp_path)
    content = b"trusted"
    digest = sha256_bytes(content)
    target = store._path_for(digest)
    target.parent.mkdir(parents=True)
    target.write_bytes(b"corrupt")

    with pytest.raises(BlobIntegrityError, match="content integrity"):
        store.put_bytes(content)

    assert target.read_bytes() == b"corrupt"
    assert list(tmp_path.rglob(".blob-*.tmp")) == []


def test_blob_store_rejects_symlink_target(tmp_path: Path) -> None:
    store = BlobStore(tmp_path / "blobs")
    content = b"trusted"
    digest = sha256_bytes(content)
    target = store._path_for(digest)
    source = tmp_path / "symlink-source"
    source.write_bytes(content)
    target.parent.mkdir(parents=True)
    try:
        target.symlink_to(source)
    except (NotImplementedError, OSError):
        pytest.skip("symlinks are unavailable on this platform")

    with pytest.raises(BlobIntegrityError, match="regular file"):
        store.get_bytes(digest)
    with pytest.raises(BlobIntegrityError, match="regular file"):
        store.put_bytes(content)

    assert target.is_symlink()


def test_blob_store_rejects_non_regular_target(tmp_path: Path) -> None:
    store = BlobStore(tmp_path)
    content = b"trusted"
    digest = sha256_bytes(content)
    target = store._path_for(digest)
    target.mkdir(parents=True)

    with pytest.raises(BlobIntegrityError, match="regular file"):
        store.get_bytes(digest)
    with pytest.raises(BlobIntegrityError, match="regular file"):
        store.put_bytes(content)

    assert target.is_dir()


def test_blob_store_rejects_path_replacement_during_read(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    store = BlobStore(tmp_path)
    digest = store.put_bytes(b"trusted")
    target = store._path_for(digest)
    replacement = tmp_path / "replacement"
    replacement.write_bytes(b"trusted")
    original_lstat = Path.lstat
    target_lstat_calls = 0

    def replace_before_final_check(path: Path) -> os.stat_result:
        nonlocal target_lstat_calls
        if path == target:
            target_lstat_calls += 1
            if target_lstat_calls == 3:
                replacement.replace(target)
        return original_lstat(path)

    monkeypatch.setattr(Path, "lstat", replace_before_final_check)

    with pytest.raises(BlobIntegrityError, match="changed while it was read"):
        store.get_bytes(digest)


def test_blob_store_rejects_tampered_bytes(tmp_path: Path) -> None:
    store = BlobStore(tmp_path)
    digest = store.put_bytes(b"trusted")
    store._path_for(digest).write_bytes(b"tampered")

    with pytest.raises(BlobIntegrityError, match="content integrity"):
        store.get_bytes(digest)


def test_blob_store_rejects_tampered_json(tmp_path: Path) -> None:
    store = BlobStore(tmp_path)
    digest = store.put_json({"trusted": True})
    store._path_for(digest).write_text('{"trusted": false}', encoding="utf-8")

    with pytest.raises(BlobIntegrityError, match="content integrity"):
        store.get_json(digest)

    with pytest.raises(BlobIntegrityError, match="content integrity"):
        store.put_json({"trusted": True})

    with pytest.raises(BlobIntegrityError, match="content integrity"):
        store.byte_count(digest)
