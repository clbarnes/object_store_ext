"""Read-only obspec access to ZIP archives."""

import datetime

import obspec
from obstore.store import ObjectStore

class ZipStore:
    def __init__(
        self,
        store: ObjectStore,
        location: str,
        *,
        etag: str | None = ...,
        modified_since: datetime.datetime | None = ...,
        unmodified_since: datetime.datetime | None = ...,
    ) -> None: ...
    @property
    def is_prepared(self) -> bool: ...
    def prepare(self) -> None: ...
    async def prepare_async(self) -> None: ...
    head = obspec.Head.head
    head_async = obspec.HeadAsync.head_async
    get = obspec.Get.get
    get_async = obspec.GetAsync.get_async
    get_range = obspec.GetRange.get_range
    get_range_async = obspec.GetRangeAsync.get_range_async
    get_ranges = obspec.GetRanges.get_ranges
    get_ranges_async = obspec.GetRangesAsync.get_ranges_async
    list_with_delimiter = obspec.ListWithDelimiter.list_with_delimiter
    list_with_delimiter_async = obspec.ListWithDelimiterAsync.list_with_delimiter_async
    list = obspec.List.list
    list_async = obspec.ListAsync.list_async
