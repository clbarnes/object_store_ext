from datetime import datetime
from pathlib import Path
from typing import Protocol
from zipfile import ZIP_DEFLATED, ZipFile

import obspec
import pytest
from obspec.exceptions import NotFoundError, PreconditionError
from obstore.store import LocalStore
from obstore_zip import ZipStore


class Reads(
    obspec.Get,
    obspec.GetAsync,
    obspec.Head,
    obspec.HeadAsync,
    obspec.GetRange,
    obspec.GetRangeAsync,
    obspec.GetRanges,
    obspec.GetRangesAsync,
    obspec.List,
    obspec.ListAsync,
    obspec.ListWithDelimiter,
    obspec.ListWithDelimiterAsync,
    Protocol,
):
    pass


@pytest.fixture
def inner(tmp_path: Path) -> LocalStore:
    with ZipFile(tmp_path / "data.zip", "w") as archive:
        archive.writestr("dir/a", b"hello")
        archive.writestr("dir/b", b"world", compress_type=ZIP_DEFLATED)
    return LocalStore(prefix=str(tmp_path))


@pytest.fixture
def store(inner: LocalStore) -> ZipStore:
    return ZipStore(
        inner,
        "data.zip",
        modified_since=datetime.fromisoformat("2000-01-01T00:00:00+00:00"),
    )


@pytest.mark.parametrize("comment", ["", "archive comment"])
def test_archive_metadata(tmp_path: Path, comment: str) -> None:
    path = tmp_path / "metadata.zip"
    with ZipFile(path, "w") as archive:
        archive.writestr("file", b"hello")
        archive.comment = comment.encode()
    store = ZipStore(LocalStore(prefix=str(tmp_path)), path.name)
    assert store.archive_size() is None
    assert store.archive_comment() is None
    assert not store.is_prepared
    store.prepare()
    assert store.archive_size() == path.stat().st_size
    assert store.archive_comment() == comment


def test_reads(store: ZipStore) -> None:
    reader: Reads = store
    assert not store.is_prepared
    result = reader.get("dir/a", options={"range": {"suffix": 3}})
    assert store.is_prepared
    assert result.range == (2, 5)
    assert result.meta == reader.head("dir/a")
    assert bytes(result.buffer()) == b"llo"
    assert b"".join(reader.get("dir/b")) == b"world"
    assert reader.get_range("dir/a", start=1, length=2) == b"el"
    assert reader.get_ranges("dir/b", starts=[0, 3], ends=[2, 5]) == [b"wo", b"ld"]
    assert next(reader.list(offset="dir/a"))[0]["path"] == "dir/b"
    assert reader.list_with_delimiter()["common_prefixes"] == ["dir"]


@pytest.mark.asyncio
async def test_read_only_buffers(store: ZipStore) -> None:
    download = await store.get_async("dir/a")
    chunks = [chunk async for chunk in download]
    assert b"".join(chunks) == b"hello"
    for chunk in chunks:
        assert not isinstance(chunk, bytes)
        assert memoryview(chunk).readonly
    ranges = await store.get_ranges_async("dir/a", starts=[0], ends=[5])
    for data in (
        *ranges,
        store.get_range("dir/a", start=0, end=5),
        await store.get_range_async("dir/a", start=0, end=5),
        store.get("dir/a").buffer(),
        await (await store.get_async("dir/a")).buffer_async(),
    ):
        assert not isinstance(data, bytes)
        view = memoryview(data)
        assert view.readonly
        assert view == b"hello"


def test_errors(store: ZipStore, inner: LocalStore) -> None:
    with pytest.raises(NotFoundError):
        store.head("missing")
    with pytest.raises(PreconditionError):
        ZipStore(inner, "data.zip", etag="wrong").prepare()
    with pytest.raises(PreconditionError):
        store.get("dir/a", options={"if_match": "wrong"})


@pytest.mark.asyncio
async def test_async(store: ZipStore) -> None:
    result = await store.get_async("dir/b")
    assert bytes(await result.buffer_async()) == b"world"
    stream = await store.get_async("dir/a")
    assert b"".join([chunk async for chunk in stream]) == b"hello"
    assert await store.get_range_async("dir/b", start=1, end=3) == b"or"
    assert [len(batch) async for batch in store.list_async("dir")] == [2]
