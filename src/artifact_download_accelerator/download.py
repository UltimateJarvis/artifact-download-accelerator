from __future__ import annotations

import json
import math
import threading
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from urllib import request

from .http import probe
from .state import ChunkState, DownloadState, StateStore

DEFAULT_CHUNK_SIZE = 4 * 1024 * 1024
DEFAULT_CONCURRENCY = 4


class DownloadError(RuntimeError):
    pass


def download_file(url: str, output_path: Path, *, json_output: bool = False, chunk_size: int = DEFAULT_CHUNK_SIZE, concurrency: int = DEFAULT_CONCURRENCY) -> dict:
    output_path.parent.mkdir(parents=True, exist_ok=True)
    store = StateStore(output_path)
    resumed = store.exists()
    state = store.load() if resumed else _create_state(url, output_path, chunk_size)

    if state.accepts_ranges and state.final_size is not None:
        _download_parallel(state, store, concurrency)
        _assemble_file(state, output_path)
        download_mode = "parallel_ranges"
    else:
        _download_single_stream(state, store, output_path)
        download_mode = "single_stream"

    _verify(state, output_path)
    store.delete()

    result = {
        "status": "succeeded",
        "url": url,
        "output_path": str(output_path),
        "final_size": output_path.stat().st_size,
        "accepts_ranges": state.accepts_ranges,
        "chunk_count": len(state.chunks),
        "download_mode": download_mode,
        "resumed": resumed if download_mode == "parallel_ranges" else False,
    }
    if json_output:
        print(json.dumps(result, indent=2))
    else:
        print(f"Downloaded {output_path} ({result['final_size']} bytes)")
    return result


def _create_state(url: str, output_path: Path, chunk_size: int) -> DownloadState:
    info = probe(url)
    chunks: list[ChunkState] = []
    if info.accepts_ranges and info.final_size is not None:
        count = math.ceil(info.final_size / chunk_size)
        for index in range(count):
            start = index * chunk_size
            end = min(info.final_size - 1, start + chunk_size - 1)
            chunks.append(
                ChunkState(
                    index=index,
                    start=start,
                    end=end,
                    temp_path=str(output_path.with_name(output_path.name + f".part{index}")),
                )
            )
    return DownloadState(
        url=url,
        output_path=str(output_path),
        final_size=info.final_size,
        etag=info.etag,
        accepts_ranges=info.accepts_ranges,
        chunk_size=chunk_size,
        chunks=chunks,
    )


def _download_parallel(state: DownloadState, store: StateStore, concurrency: int) -> None:
    lock = threading.Lock()

    def worker(chunk: ChunkState) -> None:
        temp_path = Path(chunk.temp_path)
        if temp_path.exists():
            existing = temp_path.stat().st_size
            expected = chunk.end - chunk.start + 1
            if existing == expected:
                chunk.completed = True
                chunk.bytes_written = existing
                with lock:
                    store.save(state)
                return
        req = request.Request(state.url)
        req.add_header("Range", f"bytes={chunk.start}-{chunk.end}")
        with request.urlopen(req, timeout=60) as response, temp_path.open("wb") as handle:
            while True:
                block = response.read(1024 * 256)
                if not block:
                    break
                handle.write(block)
        chunk.bytes_written = temp_path.stat().st_size
        expected = chunk.end - chunk.start + 1
        chunk.completed = chunk.bytes_written == expected
        if not chunk.completed:
            raise DownloadError(f"chunk_incomplete:{chunk.index}")
        with lock:
            store.save(state)

    with ThreadPoolExecutor(max_workers=max(1, concurrency)) as pool:
        list(pool.map(worker, state.chunks))


def _assemble_file(state: DownloadState, output_path: Path) -> None:
    with output_path.open("wb") as final_handle:
        for chunk in sorted(state.chunks, key=lambda c: c.index):
            temp_path = Path(chunk.temp_path)
            with temp_path.open("rb") as part:
                while True:
                    block = part.read(1024 * 256)
                    if not block:
                        break
                    final_handle.write(block)
    for chunk in state.chunks:
        temp = Path(chunk.temp_path)
        if temp.exists():
            temp.unlink()


def _download_single_stream(state: DownloadState, store: StateStore, output_path: Path) -> None:
    temp_path = output_path.with_name(output_path.name + ".partial")
    if temp_path.exists():
        temp_path.unlink()
    req = request.Request(state.url)
    with request.urlopen(req, timeout=60) as response, temp_path.open("wb") as handle:
        while True:
            block = response.read(1024 * 256)
            if not block:
                break
            handle.write(block)
    temp_path.replace(output_path)
    store.save(state)


def _verify(state: DownloadState, output_path: Path) -> None:
    if not output_path.exists():
        raise DownloadError("output_missing")
    actual = output_path.stat().st_size
    if state.final_size is not None and actual != state.final_size:
        raise DownloadError(f"size_mismatch:{actual}:{state.final_size}")
    if state.chunks:
        incomplete = [chunk.index for chunk in state.chunks if not chunk.completed]
        if incomplete:
            raise DownloadError(f"incomplete_chunks:{incomplete}")
