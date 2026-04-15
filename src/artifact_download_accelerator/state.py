from __future__ import annotations

import json
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Any


@dataclass
class ChunkState:
    index: int
    start: int
    end: int
    temp_path: str
    completed: bool = False
    bytes_written: int = 0


@dataclass
class DownloadState:
    url: str
    output_path: str
    final_size: int | None
    etag: str | None
    accepts_ranges: bool
    chunk_size: int
    chunks: list[ChunkState] = field(default_factory=list)


class StateStore:
    def __init__(self, output_path: Path) -> None:
        self.output_path = output_path
        self.state_path = output_path.with_suffix(output_path.suffix + ".artifact-state.json")

    def exists(self) -> bool:
        return self.state_path.exists()

    def load(self) -> DownloadState:
        payload = json.loads(self.state_path.read_text(encoding="utf-8"))
        payload["chunks"] = [ChunkState(**chunk) for chunk in payload.get("chunks", [])]
        return DownloadState(**payload)

    def save(self, state: DownloadState) -> None:
        payload: dict[str, Any] = asdict(state)
        self.state_path.parent.mkdir(parents=True, exist_ok=True)
        self.state_path.write_text(json.dumps(payload, indent=2), encoding="utf-8")

    def delete(self) -> None:
        if self.state_path.exists():
            self.state_path.unlink()
