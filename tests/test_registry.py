import logging
from dataclasses import replace
from datetime import datetime, timedelta, timezone

import joblib
import numpy as np
import pytest
from mlflow import MlflowClient

from common.config import Settings
from common.db import connect
from ml.features import FEATURES
from ml.inference import ALIAS, MODEL_NAME, Model, load_model
from ml.train import approved, fit_evaluate, register, train
from processor.processor import Processor
from simulator.generator import Generator
from simulator.publish import publish

T0 = datetime(2026, 1, 1, tzinfo=timezone.utc)


@pytest.fixture
def uri(tmp_path):
    return (tmp_path / "mlruns").as_uri()  # file-backed registry: isolated, no server needed


@pytest.fixture
def trained(tmp_path):
    """(pipeline, metrics, local joblib path, X) from synthetic data with real signal."""
    rng = np.random.default_rng(0)
    X = rng.normal(size=(600, len(FEATURES)))
    y = (X[:, 1] + 0.5 * rng.normal(size=600) > 0.8).astype(int)
    pipe, m = fit_evaluate(X, y, [T0 + timedelta(minutes=i) for i in range(600)])
    path = str(tmp_path / "local.joblib")
    joblib.dump({"version": "lr-local", "features": FEATURES, "pipeline": pipe}, path)
    return pipe, m, path, X


def test_approval_gate(trained):
    m = trained[1]
    assert approved(m)
    assert not approved({**m, "log_loss": m["baseline_log_loss"] + 0.01})
    assert not approved({**m, "avg_precision": m["baseline_avg_precision"]})


def test_register_logs_run_and_sets_champion(trained, uri):
    pipe, m, path, X = trained
    reg = register(path, pipe, m, uri)
    assert reg["approved"] and reg["model_version"] == 1

    c = MlflowClient(uri)
    run = c.get_run(reg["run_id"])
    assert run.data.params["prediction_events"] == "3" and run.data.params["n_features"] == str(len(FEATURES))
    assert run.data.metrics["roc_auc"] == pytest.approx(m["roc_auc"])
    assert run.data.metrics["n_test"] == m["n_test"]
    assert str(c.get_model_version_by_alias(MODEL_NAME, ALIAS).version) == "1"  # int on file store, str on server

    loaded = Model.from_registry(uri)
    assert loaded.version == "conversion-v1"
    assert np.allclose(loaded.pipeline.predict_proba(X), pipe.predict_proba(X))


def test_alias_moves_to_newest_approved_version(trained, uri):
    pipe, m, path, _ = trained
    register(path, pipe, m, uri)
    register(path, pipe, m, uri)
    assert Model.from_registry(uri).version == "conversion-v2"


def test_unapproved_version_is_registered_but_not_loaded(trained, uri):
    pipe, m, path, _ = trained
    register(path, pipe, m, uri)  # v1 approved -> champion
    bad = {**m, "log_loss": m["baseline_log_loss"] + 0.1}
    reg = register(path, pipe, bad, uri)  # v2 fails the gate
    assert not reg["approved"] and reg["model_version"] == 2
    assert Model.from_registry(uri).version == "conversion-v1"  # champion unchanged


def test_load_model_falls_back_to_local_file(trained, uri, caplog):
    _, _, path, _ = trained
    s = replace(Settings(), mlflow_uri=uri, model_path=path)  # registry empty: no champion yet
    with caplog.at_level(logging.WARNING):
        m = load_model(s)
    assert m.version == "lr-local" and "registry model unavailable" in caplog.text

    dead = replace(s, mlflow_uri="http://127.0.0.1:1")  # unreachable server
    assert load_model(dead).version == "lr-local"


def test_load_model_disabled_or_missing(tmp_path):
    s = replace(Settings(), mlflow_uri="", model_path=str(tmp_path / "nope.joblib"))
    assert load_model(s) is None


def test_load_model_prefers_registry(trained, uri):
    pipe, m, path, _ = trained
    register(path, pipe, m, uri)
    assert load_model(replace(Settings(), mlflow_uri=uri, model_path=path)).version == "conversion-v1"


# ---- integration: train registers; the processor serves the registry model ---------------------
def test_processor_serves_registry_model(env, uri):
    s = replace(env, mlflow_uri=uri)
    publish(Generator(7, T0, dup_rate=0.02, malformed_rate=0.01), 6000, 0, s)
    Processor(s).run(once=True, batch_size=200)

    info = train(s)  # also logs + registers + promotes (metrics beat baseline)
    assert info["mlflow"]["approved"] and info["mlflow"]["model_version"] == 1
    with connect(s) as c:
        versions = {r[0] for r in c.execute("select version from models")}
    assert {info["version"], "conversion-v1"} == versions

    p = Processor(s)
    assert p.model.version == "conversion-v1"  # registry wins over the local file that also exists
    publish(Generator(8, T0 + timedelta(days=30), dup_rate=0.02, malformed_rate=0.01), 800, 0, s)
    p.run(once=True, batch_size=100)
    with connect(s) as c:
        rows = c.execute("select model_version, count(*) from predictions group by 1").fetchall()
    assert len(rows) == 1 and rows[0][0] == "conversion-v1" and rows[0][1] > 0
