from __future__ import annotations

import argparse
from pathlib import Path

from .download import download_file


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="artifact", description="Reliable artifact downloader")
    sub = parser.add_subparsers(dest="command", required=True)

    download = sub.add_parser("download", help="Download a file")
    download.add_argument("url")
    download.add_argument("-o", "--output", required=True)
    download.add_argument("--json", action="store_true")
    download.add_argument("--chunk-size", type=int, default=4 * 1024 * 1024)
    download.add_argument("--concurrency", type=int, default=4)
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)

    if args.command == "download":
        download_file(
            args.url,
            Path(args.output),
            json_output=args.json,
            chunk_size=args.chunk_size,
            concurrency=args.concurrency,
        )
        return 0
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
