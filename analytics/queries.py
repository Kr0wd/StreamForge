"""DuckDB analytics over the Parquet snapshot written by analytics.export.

Date ranges are half-open [start, end); either bound may be None. Naive datetimes are taken as UTC.
- funnel / conversion_by filter on the session's start time (its first event).
- hourly_counts filters on event time.
A session "reaches" a funnel stage if it has at least one event of that type.
"""
from datetime import datetime, timezone
from pathlib import Path

import duckdb

from analytics.export import sql_path

STAGES = ["page_view", "product_view", "add_to_cart", "checkout", "purchase"]
DIMENSIONS = ("device", "country", "segment")
LOW, HIGH = 0.10, 0.25  # segment cut-offs on the latest model score; no score -> 'unscored'


def _utc(dt: datetime | None) -> datetime | None:
    if dt is None or dt.tzinfo is None:
        return dt
    return dt.astimezone(timezone.utc).replace(tzinfo=None)


def _where(col: str, start, end) -> tuple[str, list]:
    cond, params = [], []
    if start is not None:
        cond.append(f"{col} >= ?")
        params.append(_utc(start))
    if end is not None:
        cond.append(f"{col} < ?")
        params.append(_utc(end))
    return ("WHERE " + " AND ".join(cond) if cond else ""), params


def _dicts(cur) -> list[dict]:
    names = [d[0] for d in cur.description]
    return [dict(zip(names, row)) for row in cur.fetchall()]


def _ratio(a: int, b: int) -> float | None:
    return round(a / b, 4) if b else None


class Analytics:
    def __init__(self, data_dir: str | Path):
        d = Path(data_dir)
        for name in ("events", "predictions"):
            if not (d / f"{name}.parquet").exists():
                raise FileNotFoundError(f"{d / (name + '.parquet')} not found; run `python -m analytics export`")
        ev, pr = sql_path(d / "events.parquet"), sql_path(d / "predictions.parquet")
        flags = ", ".join(f"bool_or(event_type = '{t}') AS has_{t}" for t in STAGES)
        self.con = duckdb.connect()
        self.con.execute(f"""
            CREATE VIEW events AS SELECT * FROM read_parquet('{ev}');
            CREATE VIEW sessions AS
            WITH agg AS (
                SELECT session_id, min(ts) AS start_ts, count(*) AS n_events,
                       coalesce(arg_min(device, ts), 'unknown') AS device,
                       coalesce(arg_min(country, ts), 'unknown') AS country, {flags}
                FROM events GROUP BY session_id),
            pred AS (SELECT session_id, arg_max(score, predicted_at) AS score
                     FROM read_parquet('{pr}') GROUP BY session_id)
            SELECT agg.*, pred.score,
                   CASE WHEN pred.score IS NULL THEN 'unscored' WHEN pred.score < {LOW} THEN 'low'
                        WHEN pred.score < {HIGH} THEN 'medium' ELSE 'high' END AS segment
            FROM agg LEFT JOIN pred USING (session_id)""")

    def funnel(self, start=None, end=None) -> list[dict]:
        """Sessions reaching each stage, the rate vs the previous stage, and the rate vs the first stage."""
        where, params = _where("start_ts", start, end)
        counts = self.con.execute(
            "SELECT " + ", ".join(f"count(*) FILTER (WHERE has_{t})" for t in STAGES) + f" FROM sessions {where}",
            params).fetchone()
        return [{"stage": t, "sessions": n,
                 "step_rate": _ratio(n, counts[i - 1]) if i else None,
                 "overall_rate": _ratio(n, counts[0])} for i, (t, n) in enumerate(zip(STAGES, counts))]

    def hourly_counts(self, start=None, end=None) -> list[dict]:
        """Events per UTC hour in total and by type. Hours with no events are omitted."""
        where, params = _where("ts", start, end)
        by_type = ", ".join(f"count(*) FILTER (WHERE event_type = '{t}') AS {t}" for t in STAGES)
        return _dicts(self.con.execute(
            f"SELECT date_trunc('hour', ts) AS hour, count(*) AS total, {by_type} "
            f"FROM events {where} GROUP BY 1 ORDER BY 1", params))

    def conversion_by(self, dimension: str, start=None, end=None) -> list[dict]:
        """Sessions, purchasing sessions and conversion rate per device / country / segment."""
        if dimension not in DIMENSIONS:  # the name is interpolated into SQL: whitelist only
            raise ValueError(f"dimension must be one of {DIMENSIONS}, got {dimension!r}")
        where, params = _where("start_ts", start, end)
        rows = _dicts(self.con.execute(
            f"SELECT {dimension} AS key, count(*) AS sessions, count(*) FILTER (WHERE has_purchase) AS conversions "
            f"FROM sessions {where} GROUP BY 1 ORDER BY sessions DESC, key", params))
        return [{**r, "rate": _ratio(r["conversions"], r["sessions"])} for r in rows]
