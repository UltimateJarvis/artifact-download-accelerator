# Artifact Download Accelerator

CLI-first downloader for large files with:
- parallel ranged downloads when supported
- automatic resume using local state
- single-stream fallback when range requests are unavailable
- human-readable or JSON output

## Install locally

```sh
py -m pip install -e .
```

## Usage

```sh
artifact download <url> -o <output_path>
artifact download <url> -o <output_path> --json
```

## Example

```sh
artifact download https://example.com/big-file.zip -o downloads/big-file.zip
```
