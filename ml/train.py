"""Train and evaluate the conversion model from events in Postgres.

Usage (repo root): python -m ml.train [--test-frac 0.25] [--out models/model.joblib]

Row = one session, observed at its PREDICTION_EVENTS-th event; label = the session later has a purchase.
Split is temporal (earliest sessions train, latest test) so the model is never scored on its own past.
Deterministic: same data -> same model and metrics.
"""
import argparse
import os
from datetime import datetime, timezone

import joblib
import numpy as np
from psycopg.types.json import Jsonb
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import average_precision_score, log_loss, roc_auc_score
from sklearn.pipeline import make_pipeline
from sklearn.preprocessing import StandardScaler

from common.config import Settings, load_dotenv
from common.db import apply_schema, connect
from ml.features import FEATURES, PREDICTION_EVENTS, fetch_prefixes, vectorize


def build_dataset(conn):
    """-> (X, y, t0) ordered by session start time t0. Sessions short of the prediction point are skipped."""
    buyers = {r[0] for r in conn.execute("SELECT DISTINCT session_id FROM events WHERE event_type = 'purchase'")}
    rows = []
    for sid, prefix in fetch_prefixes(conn).items():
        v = vectorize(prefix)
        if v is None or any(r[0] == "purchase" for r in prefix[:PREDICTION_EVENTS]):
            continue  # not yet predictable / label already known at the prediction point
        rows.append((min(r[1] for r in prefix), sid, v, sid in buyers))
    rows.sort(key=lambda r: (r[0], r[1]))
    return (np.array([r[2] for r in rows]), np.array([r[3] for r in rows], dtype=int),
            [r[0] for r in rows])


def fit_evaluate(X, y, t0, test_frac: float = 0.25):
    """Temporal split on already time-ordered rows. Returns (fitted pipeline, metrics dict)."""
    cut = int(len(y) * (1 - test_frac))
    Xtr, ytr, Xte, yte = X[:cut], y[:cut], X[cut:], y[cut:]
    if len(set(ytr)) < 2 or len(set(yte)) < 2:
        raise ValueError(f"need both classes in train and test (train={set(ytr)}, test={set(yte)}); "
                         "generate more data")
    pipe = make_pipeline(StandardScaler(), LogisticRegression(max_iter=1000)).fit(Xtr, ytr)
    p = pipe.predict_proba(Xte)[:, 1]
    prior = np.full(len(yte), ytr.mean())
    metrics = {
        "n_train": int(cut), "n_test": int(len(yte)),
        "pos_rate_train": float(ytr.mean()), "pos_rate_test": float(yte.mean()),
        "roc_auc": float(roc_auc_score(yte, p)),
        "avg_precision": float(average_precision_score(yte, p)),
        "log_loss": float(log_loss(yte, p)),
        # baseline: always predict the training base rate (AUC 0.5, AP = test positive rate)
        "baseline_avg_precision": float(yte.mean()), "baseline_log_loss": float(log_loss(yte, prior)),
        "train_from": t0[0].isoformat(), "train_to": t0[cut - 1].isoformat(),
        "test_from": t0[cut].isoformat(), "test_to": t0[-1].isoformat(),
        "prediction_events": PREDICTION_EVENTS,
    }
    return pipe, metrics


def train(s: Settings, test_frac: float = 0.25, out: str | None = None) -> dict:
    out = out or s.model_path
    with connect(s, autocommit=True) as conn:
        apply_schema(conn)
        X, y, t0 = build_dataset(conn)
        pipe, metrics = fit_evaluate(X, y, t0, test_frac)
        version = "lr-" + datetime.now(timezone.utc).strftime("%Y%m%d%H%M%S")
        os.makedirs(os.path.dirname(out) or ".", exist_ok=True)
        joblib.dump({"version": version, "features": FEATURES, "pipeline": pipe}, out)
        conn.execute("INSERT INTO models (version, feature_names, metrics, artifact_path) VALUES (%s, %s, %s, %s)",
                     (version, Jsonb(FEATURES), Jsonb(metrics), out))
    return {"version": version, **metrics}


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--test-frac", type=float, default=0.25)
    ap.add_argument("--out", default=None)
    load_dotenv()
    a = ap.parse_args()
    for k, v in train(Settings(), a.test_frac, a.out).items():
        print(f"{k}: {v}")
