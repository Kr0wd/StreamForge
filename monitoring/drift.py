"""Interim data-drift check (Population Stability Index) over the Parquet snapshot.

Phase 8 replaces the engine with Evidently; the entrypoint stays so the Airflow DAG does not change.

Reference = all sessions except the latest N; current = the latest N sessions (by start time).
Features: device, country, session-length bucket. PSI rule of thumb: <0.1 stable, 0.1-0.25 moderate,
>0.25 major. Exit code 1 only when drift is detected; too little data is reported, not an error.

Usage (repo root): python -m monitoring.drift [--dir data/parquet] [--current-sessions 1000] [--threshold 0.25]
"""
import argparse
import json
import math
from collections import Counter

from analytics.queries import Analytics


def bucket(n_events: int) -> str:
    return "1" if n_events == 1 else "2" if n_events == 2 else "3-4" if n_events <= 4 else "5+"


def psi(ref: Counter, cur: Counter, eps: float = 1e-4) -> float:
    """sum((cur% - ref%) * ln(cur% / ref%)); eps floors empty categories so the log is defined."""
    rt, ct = sum(ref.values()), sum(cur.values())
    total = 0.0
    for k in set(ref) | set(cur):
        r, c = max(ref[k] / rt, eps), max(cur[k] / ct, eps)
        total += (c - r) * math.log(c / r)
    return total


def check(data_dir, current_sessions: int = 1000, threshold: float = 0.25, min_sessions: int = 50) -> dict:
    rows = Analytics(data_dir).con.execute(
        "SELECT device, country, n_events FROM sessions ORDER BY start_ts, session_id").fetchall()
    ref, cur = rows[:-current_sessions], rows[-current_sessions:]
    out = {"n_reference": len(ref), "n_current": len(cur), "threshold": threshold}
    if len(ref) < min_sessions or len(cur) < min_sessions:
        return {**out, "status": "insufficient_data", "psi": {}}
    cols = {"device": lambda r: r[0], "country": lambda r: r[1], "session_length": lambda r: bucket(r[2])}
    scores = {name: round(psi(Counter(map(f, ref)), Counter(map(f, cur))), 4) for name, f in cols.items()}
    return {**out, "status": "drift" if max(scores.values()) > threshold else "ok", "psi": scores}


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description="PSI data-drift check on the Parquet snapshot")
    ap.add_argument("--dir", default="data/parquet")
    ap.add_argument("--current-sessions", type=int, default=1000)
    ap.add_argument("--threshold", type=float, default=0.25)
    a = ap.parse_args(argv)
    result = check(a.dir, a.current_sessions, a.threshold)
    print(json.dumps(result))
    return 1 if result["status"] == "drift" else 0


if __name__ == "__main__":
    raise SystemExit(main())
