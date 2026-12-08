#!/usr/bin/env python3
"""Read-only integrity and reclaimable-space report for a SQLite copy.

The source is opened with SQLite's immutable read-only URI. VACUUM INTO writes
only a temporary report artifact; the supplied source database is never
modified. Use this against a stopped, byte-for-byte copy of the Master DB.
"""

from __future__ import annotations

import argparse
import json
import os
import sqlite3
import tempfile
from pathlib import Path
from urllib.parse import quote


def quote_identifier(value: str) -> str:
    return '"' + value.replace('"', '""') + '"'


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("database_copy", type=Path, help="path to a copied SQLite database")
    parser.add_argument("--vacuum-output", type=Path, help="optional VACUUM INTO output path")
    args = parser.parse_args()

    source = args.database_copy.expanduser().resolve(strict=True)
    if not source.is_file() or source.stat().st_size == 0:
        parser.error("database_copy must be a non-empty regular file")
    uri = "file:" + quote(os.fspath(source), safe="/") + "?mode=ro&immutable=1"
    report: dict[str, object] = {
        "source": str(source),
        "source_bytes": source.stat().st_size,
    }
    try:
        conn = sqlite3.connect(uri, uri=True)
        conn.row_factory = sqlite3.Row
        report["integrity_check"] = [row[0] for row in conn.execute("PRAGMA integrity_check")]
        report["foreign_key_violations"] = [dict(row) for row in conn.execute("PRAGMA foreign_key_check")]

        status_counts: dict[str, dict[str, int]] = {}
        tables = [row[0] for row in conn.execute(
            "SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%' ORDER BY name"
        )]
        for table in tables:
            columns = {row[1].lower() for row in conn.execute(f"PRAGMA table_info({quote_identifier(table)})")}
            status_column = next((name for name in ("status", "state") if name in columns), None)
            if status_column is None:
                continue
            counts = {"QUARANTINED": 0, "DELETED": 0}
            for value, count in conn.execute(
                f"SELECT UPPER(CAST({quote_identifier(status_column)} AS TEXT)), COUNT(*) "
                f"FROM {quote_identifier(table)} GROUP BY 1"
            ):
                if value in counts:
                    counts[value] = count
            if any(counts.values()):
                status_counts[table] = counts
        report["status_counts"] = status_counts
        report["sqlite_page_size"] = conn.execute("PRAGMA page_size").fetchone()[0]
        report["sqlite_page_count"] = conn.execute("PRAGMA page_count").fetchone()[0]
        report["sqlite_freelist_count"] = conn.execute("PRAGMA freelist_count").fetchone()[0]

        vacuum_output = args.vacuum_output
        temporary_output = None
        if vacuum_output is None:
            fd, name = tempfile.mkstemp(prefix="velox-sqlite-vacuum-", suffix=".db")
            os.close(fd)
            os.unlink(name)
            temporary_output = Path(name)
            vacuum_output = temporary_output
        else:
            vacuum_output = vacuum_output.expanduser().resolve()
            if vacuum_output.exists():
                parser.error("vacuum output already exists; choose a new path")
            vacuum_output.parent.mkdir(parents=True, exist_ok=True)

        try:
            # VACUUM INTO produces a separate compacted artifact; the source
            # handle is read-only and the source file is never rewritten.
            conn.execute("VACUUM INTO ?", (os.fspath(vacuum_output),))
            report["vacuum_output_bytes"] = vacuum_output.stat().st_size
            report["reclaimable_bytes_estimate"] = max(
                0, source.stat().st_size - vacuum_output.stat().st_size
            )
            if args.vacuum_output is not None:
                report["vacuum_output"] = str(vacuum_output)
        finally:
            conn.close()
            if temporary_output is not None:
                temporary_output.unlink(missing_ok=True)
                Path(str(temporary_output) + "-journal").unlink(missing_ok=True)

    except sqlite3.Error as exc:
        print(json.dumps({"ok": False, "error": str(exc), "report": report}, indent=2))
        return 2

    report["ok"] = report["integrity_check"] == ["ok"] and not report["foreign_key_violations"]
    print(json.dumps(report, indent=2, ensure_ascii=False))
    return 0 if report["ok"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
