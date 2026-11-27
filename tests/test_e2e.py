"""Isolated end-to-end run on a throwaway DB/topics/registry: simulator -> Kafka -> processor -> Postgres ->
train (+MLflow file registry) -> Parquet -> DuckDB -> Evidently -> HTTP API. Deterministic (seeded)."""
import json
import threading
from dataclasses import replace
from datetime import datetime, timezone
from http.server import ThreadingHTTPServer
from urllib.request import urlopen

import pytest

from analytics.export import export
from api.server import make_handler
from common.config import Settings
from ml.train import train
from processor.processor import Processor, reconcile
from simulator.generator import Generator
from simulator.publish import publish


def test_pipeline_end_to_end(env, tmp_path):
    s = replace(env, mlflow_uri=(tmp_path / "mlruns").as_uri())
    sent = 6000
    publish(Generator(7, datetime(2026, 1, 1, tzinfo=timezone.utc), dup_rate=0.02, malformed_rate=0.01), sent, 0, s)
    Processor(s).run(once=True, batch_size=200)
    r = reconcile(s)
    assert r["ok"] and r["sent"] == sent == r["stored"] + r["duplicate"] + r["rejected"]

    info = train(s)
    assert info["roc_auc"] > 0.5 and info["mlflow"]["approved"]
    parquet = tmp_path / "parquet"
    assert export(s, parquet)["events"] == r["stored"]

    srv = ThreadingHTTPServer(("127.0.0.1", 0), make_handler(s, parquet))
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    try:
        def api(p):
            with urlopen(f"http://127.0.0.1:{srv.server_port}{p}") as resp:
                return json.load(resp)
        sm = api("/api/summary")
        assert (sm["stored"], sm["duplicate"], sm["rejected"]) == (r["stored"], r["duplicate"], r["rejected"])
        assert api("/api/funnel")[0]["sessions"] > 0
        assert api("/api/model")["latest"]["metrics"]["roc_auc"] == pytest.approx(info["roc_auc"])
        assert api("/api/drift")["status"] in ("ok", "drift")
        assert api("/health") == {"status": "ok"}
    finally:
        srv.shutdown()


def test_config_validation_rejects_placeholders_and_bad_endpoints():
    ok = replace(Settings(), pg_password="s3cret", pg_port=5432, kafka_bootstrap="k:9092", mlflow_uri="")
    ok.validate()
    for bad in (replace(ok, pg_password="change_me"), replace(ok, pg_port=0),
                replace(ok, kafka_bootstrap="nohostport"), replace(ok, mlflow_uri="ftp://x")):
        with pytest.raises(RuntimeError, match="invalid configuration"):
            bad.validate()
