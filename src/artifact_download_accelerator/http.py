from __future__ import annotations

from dataclasses import dataclass
from urllib import request


@dataclass(frozen=True)
class RemoteFileInfo:
    url: str
    final_size: int | None
    accepts_ranges: bool
    etag: str | None


def probe(url: str) -> RemoteFileInfo:
    req = request.Request(url, method="HEAD")
    try:
        with request.urlopen(req, timeout=30) as response:
            headers = response.headers
    except Exception:
        req = request.Request(url, method="GET")
        req.add_header("Range", "bytes=0-0")
        with request.urlopen(req, timeout=30) as response:
            headers = response.headers
    length = headers.get("Content-Length")
    accepts_ranges = (headers.get("Accept-Ranges", "").lower() == "bytes") or (headers.get("Content-Range") is not None)
    return RemoteFileInfo(
        url=url,
        final_size=int(length) if length and str(length).isdigit() else None,
        accepts_ranges=accepts_ranges,
        etag=headers.get("ETag"),
    )
