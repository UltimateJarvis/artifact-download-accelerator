from __future__ import annotations

import json
from pathlib import Path
from urllib.error import HTTPError

import pytest

from artifact_download_accelerator.download import download_file
from artifact_download_accelerator.http import RemoteFileInfo
from artifact_download_accelerator.state import ChunkState, DownloadState, StateStore


class _FakeResponse:
    def __init__(self, data: bytes, headers: dict[str, str] | None = None):
        self._data = data
        self._offset = 0
        self.headers = headers or {}

    def read(self, size: int = -1) -> bytes:
        if size < 0:
            size = len(self._data) - self._offset
        chunk = self._data[self._offset : self._offset + size]
        self._offset += len(chunk)
        return chunk

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        return False


def test_ranged_chunked_resume_reuses_completed_chunks(monkeypatch, tmp_path, capsys):
    data = (b"a" * 1024) + (b"b" * 1024) + (b"c" * 1024)
    output = tmp_path / "file.bin"
    state = DownloadState(
        url="http://example.test/file.bin",
        output_path=str(output),
        final_size=len(data),
        etag=None,
        accepts_ranges=True,
        chunk_size=1024,
        chunks=[
            ChunkState(index=0, start=0, end=1023, temp_path=str(output.with_name("file.bin.part0")), completed=True, bytes_written=1024),
            ChunkState(index=1, start=1024, end=2047, temp_path=str(output.with_name("file.bin.part1")), completed=False, bytes_written=0),
            ChunkState(index=2, start=2048, end=3071, temp_path=str(output.with_name("file.bin.part2")), completed=False, bytes_written=0),
        ],
    )
    Path(state.chunks[0].temp_path).write_bytes(data[:1024])
    StateStore(output).save(state)

    def fake_probe(url: str) -> RemoteFileInfo:
        return RemoteFileInfo(url=url, final_size=len(data), accepts_ranges=True, etag=None)

    def fake_urlopen(req, timeout=60):
        headers = getattr(req, "headers", {})
        range_header = headers.get("Range") or headers.get("range")
        if not range_header:
            raise AssertionError("Expected ranged request")
        spec = range_header.split("=", 1)[1]
        start_s, end_s = spec.split("-", 1)
        start, end = int(start_s), int(end_s)
        return _FakeResponse(data[start : end + 1], headers={"Content-Length": str(end - start + 1)})

    monkeypatch.setattr("artifact_download_accelerator.download.probe", fake_probe)
    monkeypatch.setattr("artifact_download_accelerator.download.request.urlopen", fake_urlopen)

    result = download_file("http://example.test/file.bin", output, json_output=True, chunk_size=1024, concurrency=1)
    assert output.read_bytes() == data
    assert result["chunk_count"] == 3
    assert not any(tmp_path.glob("*.part*"))
    assert not output.with_suffix(output.suffix + ".artifact-state.json").exists()
    payload = json.loads(capsys.readouterr().out)
    assert payload["status"] == "succeeded"
    assert payload["resumed"] is True


def test_single_stream_partial_restarts_cleanly(monkeypatch, tmp_path, capsys):
    output = tmp_path / "single.bin"
    partial = output.with_name(output.name + ".partial")
    partial.write_bytes(b"stale-partial")
    data = b"fresh-complete-response"

    def fake_probe(url: str) -> RemoteFileInfo:
        return RemoteFileInfo(url=url, final_size=len(data), accepts_ranges=False, etag=None)

    def fake_urlopen(req, timeout=60):
        return _FakeResponse(data, headers={"Content-Length": str(len(data))})

    monkeypatch.setattr("artifact_download_accelerator.download.probe", fake_probe)
    monkeypatch.setattr("artifact_download_accelerator.download.request.urlopen", fake_urlopen)

    result = download_file("http://example.test/single.bin", output, json_output=True)
    assert output.read_bytes() == data
    assert result["accepts_ranges"] is False
    payload = json.loads(capsys.readouterr().out)
    assert payload["resumed"] is False
    assert not partial.exists()


def test_json_output_reports_mode_fields(monkeypatch, tmp_path, capsys):
    output = tmp_path / "mode.bin"
    data = b"12345678"

    def fake_probe(url: str) -> RemoteFileInfo:
        return RemoteFileInfo(url=url, final_size=len(data), accepts_ranges=False, etag=None)

    def fake_urlopen(req, timeout=60):
        return _FakeResponse(data, headers={"Content-Length": str(len(data))})

    monkeypatch.setattr("artifact_download_accelerator.download.probe", fake_probe)
    monkeypatch.setattr("artifact_download_accelerator.download.request.urlopen", fake_urlopen)

    download_file("http://example.test/mode.bin", output, json_output=True)
    payload = json.loads(capsys.readouterr().out)
    assert payload["download_mode"] == "single_stream"
    assert payload["chunk_count"] == 0
