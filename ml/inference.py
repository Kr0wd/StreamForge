"""Load a trained model bundle and score sessions inside the processor's transaction.

Source order (load_model): MLflow registry alias `champion` -> local model file -> None (inference off).
"""
import logging
import os
import tempfile
from glob import glob

import joblib
import numpy as np

from common.config import Settings
from ml.features import FEATURES, fetch_prefixes, vectorize

log = logging.getLogger(__name__)
MODEL_NAME, ALIAS = "conversion", "champion"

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

    @classmethod
    def from_registry(cls, uri: str) -> "Model":
        """Load the approved (`champion`) registry version. Raises if the server, alias or artifact is missing.

        The artifact is the joblib bundle written by ml.train: only load registries you control.
        """
        import mlflow
        import mlflow.artifacts
        os.environ.setdefault("MLFLOW_HTTP_REQUEST_MAX_RETRIES", "1")  # fail fast so we can fall back
        os.environ.setdefault("MLFLOW_HTTP_REQUEST_TIMEOUT", "10")
        mlflow.set_tracking_uri(uri)
        mv = mlflow.MlflowClient(uri).get_model_version_by_alias(MODEL_NAME, ALIAS)
        with tempfile.TemporaryDirectory() as tmp:  # pin to the resolved version, not the moving alias
            d = mlflow.artifacts.download_artifacts(artifact_uri=f"models:/{MODEL_NAME}/{mv.version}", dst_path=tmp)
            bundle = joblib.load(glob(os.path.join(d, "*.joblib"))[0])
        return cls({**bundle, "version": f"{MODEL_NAME}-v{mv.version}"})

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


def load_model(s: Settings) -> Model | None:
    """Latest approved registry model; falls back to the local file if the registry cannot serve one."""
    if s.mlflow_uri:
        try:
            return Model.from_registry(s.mlflow_uri)
        except Exception as e:  # server down, no approved version, incompatible features...
            log.warning("registry model unavailable (%s: %s); falling back to local %s",
                        type(e).__name__, e, s.model_path)
    return Model.load(s.model_path)
