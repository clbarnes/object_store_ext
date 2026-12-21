"""Read-only obspec access to ZIP archives."""

import datetime

import obspec
from obstore.store import ObjectStore

class ZipStore:
    """Read files in a ZIP archive without downloading the entire archive.

    The first read or listing prepares the archive automatically.
    """

    def __init__(
        self,
        store: ObjectStore,
        location: str,
        *,
        etag: str | None = ...,
        modified_since: datetime.datetime | None = ...,
        unmodified_since: datetime.datetime | None = ...,
    ) -> None:
        """Open the archive at `location` within `store` without performing I/O.

        Conditions are checked during preparation. Use `etag` to require a matching
        archive ETag (`"*"` matches any ETag). `modified_since` requires a later
        modification time; `unmodified_since` requires a modification time at or
        before the given time. Both must be timezone-aware. If `etag` is set,
        `unmodified_since` is ignored.
        """

    @property
    def is_prepared(self) -> bool:
        """Whether the archive's central directory has been successfully cached."""

    def prepare(self) -> None:
        """Check the archive conditions and cache the central directory.

        Repeated calls after successful preparation perform no I/O.
        """

    async def prepare_async(self) -> None:
        """Asynchronously check the archive conditions and cache the central directory.

        Shares the cached result with `prepare()` and concurrent callers.
        """

    def archive_size(self) -> int | None:
        """Return the size of the ZIP file in bytes, not the sum of its entries' sizes.

        Returns `None` before preparation without triggering I/O.
        """

    def archive_comment(self) -> str | None:
        """Return the archive comment, or an empty string if the archive has no comment.

        Returns `None` before preparation without triggering I/O.
        """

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
