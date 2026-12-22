#!/usr/bin/env python3
"""Entrypoint for the make.fun grader sandbox.

Copies PREDICTED.json (the signed predicted.gg bind receipt that ships in
this repository root) to /output/PREDICTED.json. The sandbox has no network
and no secrets, so this script does no network I/O and needs no credentials.
It never crashes: if the source file or the output directory is missing or
unwritable it says so and still exits 0. Set $OUTPUT_DIR to override the
destination directory (used by local tests).
"""

import os
import shutil
import sys
from pathlib import Path


def find_source() -> Path | None:
    here = Path(__file__).resolve().parent
    for candidate in (here / "PREDICTED.json", Path.cwd() / "PREDICTED.json"):
        if candidate.is_file():
            return candidate
    return None


def main() -> int:
    source = find_source()
    if source is None:
        print("PREDICTED.json not found next to main.py or in cwd; nothing to copy")
        return 0
    out_dir = Path(os.environ.get("OUTPUT_DIR", "/output"))
    try:
        out_dir.mkdir(parents=True, exist_ok=True)
        dest = out_dir / "PREDICTED.json"
        shutil.copyfile(source, dest)
        print(f"copied {source} -> {dest} ({dest.stat().st_size} bytes)")
    except OSError as exc:
        print(f"could not write to {out_dir}: {exc}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
