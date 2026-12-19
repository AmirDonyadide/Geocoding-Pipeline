"""Synthetic kernel claims exercise reuse without changing any filesystem flag."""

import os
import sys
from pathlib import Path
from array import array
from types import SimpleNamespace

import pytest

from safe_geocoding_pipeline.preprocessing.stages import (
    s12_b2_catalog as catalog,
    s12_b2_contract as b,
    s12a_registered_original as registered,
    s12_retrieval_contract as contract,
)


def reader(path: Path, *, immutable: bool = True) -> tuple[catalog.Catalog, list[bool]]:
    identity = registered.file_identity(path.lstat())
    calls: list[bool] = []

    def check() -> None:
        b.require(
            registered.file_identity(path.lstat()) == identity, "S12A_ORIGINAL_IDENTITY"
        )

    def digest() -> str:
        calls.append(True)
        return b.sha(path.read_bytes()).hex()

    obj = object.__new__(catalog.Catalog)
    obj._immutable_hash = None
    original = SimpleNamespace(
        path=path,
        check_identity=check,
        immutable_hash_scope=lambda: immutable,
        charge_hash=lambda: None,
        hash_file=digest,
    )
    setattr(obj, "_original", original)
    return obj, calls


def test_scope_is_per_reader_and_full_hash_stays_authoritative(tmp_path: Path) -> None:
    path = tmp_path / "catalog.sqlite"
    path.write_bytes(b"fictional content")
    first, hashes = reader(path)
    assert first._hash(path) == first._hash(path)
    assert len(hashes) == 1
    second, fresh_hashes = reader(path)
    assert second._hash(path) == first._hash(path)
    assert len(fresh_hashes) == 1


def test_ordinary_read_only_file_never_implies_immutability(tmp_path: Path) -> None:
    path = tmp_path / "catalog.sqlite"
    path.write_bytes(b"fictional content")
    path.chmod(0o400)
    obj, hashes = reader(path, immutable=False)
    obj._hash(path)
    obj._hash(path)
    assert len(hashes) == 2
    assert (
        registered.kernel_immutable(path, registered.file_identity(path.lstat()))
        is False
    )


@pytest.mark.parametrize("mutation", ["same_size", "replacement", "touch"])
def test_reuse_rejects_late_identity_and_content_changes(
    tmp_path: Path, mutation: str
) -> None:
    path = tmp_path / "catalog.sqlite"
    path.write_bytes(b"fictional content")
    obj, hashes = reader(path)
    obj._hash(path)
    before = path.stat()
    if mutation == "same_size":
        path.write_bytes(b"altered contents!")
        os.utime(path, ns=(before.st_atime_ns, before.st_mtime_ns))
    elif mutation == "replacement":
        replacement = tmp_path / "new"
        replacement.write_bytes(path.read_bytes())
        replacement.replace(path)
    else:
        os.utime(path, ns=(before.st_atime_ns, before.st_mtime_ns + 1))
    with pytest.raises(contract.Stage12Error, match="S12A_ORIGINAL_IDENTITY"):
        obj._hash(path)
    assert len(hashes) == 1


@pytest.mark.parametrize("flag", [0, 0x10, 0x00100000])
def test_linux_checks_verity_flag_from_the_opened_original(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, flag: int
) -> None:
    import fcntl

    path = tmp_path / "catalog.sqlite"
    path.write_bytes(b"fixture")
    identity = registered.file_identity(path.stat())
    monkeypatch.setattr(sys, "platform", "linux")

    def ioctl(fd: int, request: int, flags: array[int], mutate: bool) -> None:
        assert registered.file_identity(os.fstat(fd)) == identity
        assert request == (0x80006601 | (flags.itemsize << 16)) and mutate is True
        flags[0] = flag

    monkeypatch.setattr(fcntl, "ioctl", ioctl)
    assert registered.kernel_immutable(path, identity) is (flag == 0x00100000)


def test_unsupported_kernel_or_changed_descriptor_does_not_enable_reuse(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import fcntl

    path = tmp_path / "catalog.sqlite"
    path.write_bytes(b"fixture")
    identity = registered.file_identity(path.stat())
    monkeypatch.setattr(sys, "platform", "linux")

    def unavailable(*args: object) -> None:
        raise OSError("unsupported filesystem")

    monkeypatch.setattr(fcntl, "ioctl", unavailable)
    assert registered.kernel_immutable(path, identity) is False
    path.write_bytes(b"different")
    with pytest.raises(contract.Stage12Error, match="S12A_ORIGINAL_IDENTITY"):
        registered.kernel_immutable(path, identity)


def test_no_user_scope_enables_reuse_by_default() -> None:
    original = object.__new__(registered.RegisteredOriginal)
    original.reuse_hashes = False
    assert original.immutable_hash_scope() is False


def test_loss_of_kernel_proof_forces_another_full_hash(tmp_path: Path) -> None:
    path = tmp_path / "catalog.sqlite"
    path.write_bytes(b"first")
    obj, hashes = reader(path)
    expected = obj._hash(path)
    setattr(obj._original, "immutable_hash_scope", lambda: False)
    assert obj._hash(path) == expected
    assert len(hashes) == 2
    setattr(obj._original, "immutable_hash_scope", lambda: True)
    assert obj._hash(path) == expected
    assert obj._hash(path) == expected
    assert len(hashes) == 3


def test_mutation_during_first_hash_never_populates_the_cache(tmp_path: Path) -> None:
    path = tmp_path / "catalog.sqlite"
    path.write_bytes(b"first")
    obj, _ = reader(path)

    def race() -> str:
        path.write_bytes(b"other")
        return b.sha(b"first").hex()

    setattr(obj._original, "hash_file", race)
    with pytest.raises(contract.Stage12Error, match="S12A_ORIGINAL_IDENTITY"):
        obj._hash(path)
    assert obj._immutable_hash is None


def test_digest_is_not_reused_for_another_path(tmp_path: Path) -> None:
    path = tmp_path / "catalog.sqlite"
    path.write_bytes(b"first")
    obj, hashes = reader(path)
    obj._hash(path)
    another = tmp_path / "another.sqlite"
    another.write_bytes(b"other")
    with pytest.raises(contract.Stage12Error, match="S12A_ORIGINAL_READ_ONLY"):
        obj._hash(another)
    assert len(hashes) == 1
