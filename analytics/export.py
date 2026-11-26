"""Snapshot Postgres -> Parquet (events.parquet, predictions.parquet).

Path: Postgres COPY -> CSV -> DuckDB read_csv -> Parquet. This needs no pyarrow and no DuckDB extension.
Timestamps are exported as naive UTC (TIMESTAMP) so analytics never depends on session time zones.
Each run overwrites the previous snapshot; files are replaced atomically so readers never see a partial file.
"""
import os
import tempfile
from pathlib import Path

import duckdb
import psycopg

from common.config import Settings
from common.db import connect

COLUMNS = {
    "events": {"event_id": "VARCHAR", "event_type": "VARCHAR", "user_id": "VARCHAR", "session_id": "VARCHAR",
               "ts": "TIMESTAMP", "page": "VARCHAR", "device": "VARCHAR", "country": "VARCHAR"},
    "predictions": {"session_id": "VARCHAR", "model_version": "VARCHAR", "score": "DOUBLE",
                    "predicted_at": "TIMESTAMP"},
}
SOURCES = {
    "events": ("SELECT event_id, event_type, user_id, session_id, ts AT TIME ZONE 'UTC' AS ts, page, "
               "props->>'device' AS device, props->>'country' AS country FROM events ORDER BY ts, event_id"),
    "predictions": ("SELECT session_id, model_version, score, predicted_at AT TIME ZONE 'UTC' AS predicted_at "
                    "FROM predictions ORDER BY predicted_at, id"),
}


def sql_path(p: Path) -> str:
    return p.as_posix().replace("'", "''")


def export(s: Settings, out_dir: str | Path) -> dict[str, int]:
    """Write one Parquet file per table into out_dir. Returns row counts."""
    out = Path(out_dir)
    out.mkdir(parents=True, exist_ok=True)
    counts = {}
    with connect(s) as pg, tempfile.TemporaryDirectory() as tmp:
        pg.isolation_level = psycopg.IsolationLevel.REPEATABLE_READ
        csvs = {name: Path(tmp) / f"{name}.csv" for name in SOURCES}
        with pg.transaction():  # one snapshot, so predictions always match the exported events
            for name, sql in SOURCES.items():
                with open(csvs[name], "wb") as f, \
                        pg.cursor().copy(f"COPY ({sql}) TO STDOUT WITH (FORMAT csv, HEADER true)") as cp:
                    for chunk in cp:
                        f.write(bytes(chunk))
        con = duckdb.connect()
        for name, cols in COLUMNS.items():
            spec = ", ".join(f"'{c}': '{t}'" for c, t in cols.items())
            part, final = out / f".{name}.parquet.tmp", out / f"{name}.parquet"
            con.execute(f"COPY (SELECT * FROM read_csv('{sql_path(csvs[name])}', header=true, "
                        f"columns={{{spec}}})) TO '{sql_path(part)}' (FORMAT parquet)")
            os.replace(part, final)
            counts[name] = con.execute(f"SELECT count(*) FROM read_parquet('{sql_path(final)}')").fetchone()[0]
    return counts
