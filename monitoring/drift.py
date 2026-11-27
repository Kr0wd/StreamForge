"""Data-drift check (Evidently, PSI method) over the Parquet snapshot.

Reference = all sessions except the latest N; current = the latest N sessions (by start time).
Features: device, country, session-length bucket (missing values count as "unknown"). PSI rule of thumb: <0.1 stable, 0.1-0.25 moderate,
>0.25 major. Exit code 1 only when drift is detected; too little data is reported, not an error.

Usage (repo root): python -m monitoring.drift [--dir data/parquet] [--current-sessions 1000] [--threshold 0.25]
"""
import argparse
import json
import warnings

import pandas as pd
from evidently import DataDefinition, Dataset, Report
from evidently.metrics import ValueDrift

from analytics.queries import Analytics


def bucket(n_events: int) -> str:
    return "1" if n_events == 1 else "2" if n_events == 2 else "3-4" if n_events <= 4 else "5+"


def check(data_dir, current_sessions: int = 1000, threshold: float = 0.25, min_sessions: int = 50) -> dict:
    rows = Analytics(data_dir).con.execute(
        "SELECT device, country, n_events FROM sessions ORDER BY start_ts, session_id").fetchall()
    ref, cur = rows[:-current_sessions], rows[-current_sessions:]
    out = {"n_reference": len(ref), "n_current": len(cur), "threshold": threshold}
    if len(ref) < min_sessions or len(cur) < min_sessions:
        return {**out, "status": "insufficient_data", "psi": {}}
    df = pd.DataFrame(rows, columns=["device", "country", "n_events"])
    df["session_length"] = df.pop("n_events").map(bucket)
    df = df.fillna("unknown").astype(str)
    cols = list(df.columns)
    dd = DataDefinition(categorical_columns=cols)
    with warnings.catch_warnings():  # scipy/numpy noise from Evidently's internals
        warnings.simplefilter("ignore")
        snap = Report([ValueDrift(column=c, method="psi", threshold=threshold) for c in cols]).run(
            Dataset.from_pandas(df.iloc[len(ref):], data_definition=dd),
            Dataset.from_pandas(df.iloc[:len(ref)], data_definition=dd))
    scores = {m["config"]["column"]: round(float(m["value"]), 4) for m in snap.dict()["metrics"]}
    return {**out, "status": "drift" if max(scores.values()) > threshold else "ok", "psi": scores}


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description="Evidently PSI data-drift check on the Parquet snapshot")
    ap.add_argument("--dir", default="data/parquet")
    ap.add_argument("--current-sessions", type=int, default=1000)
    ap.add_argument("--threshold", type=float, default=0.25)
    a = ap.parse_args(argv)
    result = check(a.dir, a.current_sessions, a.threshold)
    print(json.dumps(result))
    return 1 if result["status"] == "drift" else 0


if __name__ == "__main__":
    raise SystemExit(main())
