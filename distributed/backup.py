"""Offline/online SQLite snapshot helper; destination is never overwritten."""

import argparse
import json
import os
import sqlite3
from contextlib import closing
from pathlib import Path


def backup(source, destination):
    source = Path(source).resolve()
    destination = Path(destination).resolve()
    if not source.is_file() or source == destination:
        raise ValueError("source must exist and differ from destination")
    # Reserve the destination atomically; do not overwrite prior backups.
    fd = os.open(destination, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
    os.close(fd)
    try:
        with (
            closing(sqlite3.connect(source.as_uri() + "?mode=ro", uri=True)) as src,
            closing(sqlite3.connect(destination)) as dst,
        ):
            src.backup(dst)
            rows = dst.execute("PRAGMA integrity_check").fetchall()
            if rows != [("ok",)]:
                raise RuntimeError("backup integrity check failed")
            if dst.execute("PRAGMA foreign_key_check").fetchone():
                raise RuntimeError("backup foreign key check failed")
    except BaseException:
        destination.unlink(missing_ok=True)
        raise
    return {"ok": True, "bytes": destination.stat().st_size, "destination": str(destination)}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source")
    parser.add_argument("destination")
    args = parser.parse_args()
    print(json.dumps(backup(args.source, args.destination), indent=2))


if __name__ == "__main__":
    main()
