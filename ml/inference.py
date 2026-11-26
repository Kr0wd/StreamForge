"""Load a trained model bundle and score sessions inside the processor's transaction."""
import os

import joblib
import numpy as np

from ml.features import FEATURES, fetch_prefixes, vectorize

INSERT_PREDICTION = ("INSERT INTO predictions (session_id, model_version, score) VALUES (%s, %s, %s) "
                     "ON CONFLICT (session_id, model_version) DO NOTHING")


class Model:
    def __init__(self, bundle: dict):
        if bundle["features"] != FEATURES:
            raise ValueError("model was trained with a different feature set; retrain it")
        self.version, self.pipeline = bundle["version"], bundle["pipeline"]

    @classmethod
    def load(cls, path: str) -> "Model | None":
        """None if no model file exists. The file is unpickled: only load artifacts you trained."""
        return cls(joblib.load(path)) if os.path.exists(path) else None

    def predict_sessions(self, conn, session_ids) -> int:
        """Score sessions that reached the prediction point and have no prediction from this model yet.

        Runs on `conn` so the caller controls the transaction. Returns the number of predictions written.
        """
        vecs = {sid: v for sid, rows in fetch_prefixes(conn, session_ids, self.version).items()
                if (v := vectorize(rows)) is not None}
        if not vecs:
            return 0
        scores = self.pipeline.predict_proba(np.array(list(vecs.values())))[:, 1]
        with conn.cursor() as cur:
            cur.executemany(INSERT_PREDICTION, [(sid, self.version, float(p)) for sid, p in zip(vecs, scores)])
        return len(vecs)
