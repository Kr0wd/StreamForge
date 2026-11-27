import json
import threading
from http.server import ThreadingHTTPServer
from urllib.error import HTTPError
from urllib.request import urlopen

from psycopg.types.json import Jsonb

from api.server import handle, make_handler
from common.db import apply_schema, connect
from tests.test_drift import reference, write_sessions


def test_analytics_endpoints_from_snapshot(tmp_path):
    write_sessions(tmp_path, reference(120))
    st, f = handle("/api/funnel", {}, None, tmp_path)  # these routes never touch Postgres
    assert st == 200 and f[0]["stage"] == "page_view" and f[0]["sessions"] == 120
    q = {"start": ["2026-01-01T00:00:00"], "end": ["2026-01-01T01:00:00"]}
    st, h = handle("/api/hourly", q, None, tmp_path)
    assert st == 200 and sum(r["total"] for r in h) > 0
    st, seg = handle("/api/segments", {}, None, tmp_path)
    assert st == 200 and set(seg) == {"device", "country", "segment"} and seg["segment"][0]["key"] == "unscored"
    st, d = handle("/api/drift", {"current_sessions": ["50"]}, None, tmp_path)
    assert st == 200 and d["status"] == "ok" and d["n_current"] == 50


def test_errors_are_explicit(tmp_path):
    assert handle("/api/funnel", {}, None, tmp_path / "missing")[0] == 503
    write_sessions(tmp_path, [])
    assert handle("/api/funnel", {"start": ["nope"]}, None, tmp_path)[0] == 400
    assert handle("/api/drift", {"threshold": ["x"]}, None, tmp_path)[0] == 400
    assert handle("/api/nope", {}, None, tmp_path)[0] == 404
    st, f = handle("/api/funnel", {}, None, tmp_path)  # empty snapshot is valid: all zeros
    assert st == 200 and all(r["sessions"] == 0 for r in f)
    assert handle("/api/hourly", {}, None, tmp_path) == (200, [])


def test_summary_model_and_http(env, tmp_path):
    with connect(env) as c:
        apply_schema(c)
        c.execute("INSERT INTO processing_counts VALUES ('t','stored',7),('t','duplicate',2),('t','rejected',1)")
        m = {"avg_precision": .5, "baseline_avg_precision": .2, "log_loss": .3, "baseline_log_loss": .5, "roc_auc": .8}
        c.execute("INSERT INTO models (version, feature_names, metrics, artifact_path) VALUES ('v1', %s, %s, 'x')",
                  (Jsonb([]), Jsonb(m)))
    write_sessions(tmp_path, reference(60))
    st, sm = handle("/api/summary", {}, env, tmp_path)
    assert st == 200 and (sm["received"], sm["stored"], sm["duplicate"], sm["rejected"]) == (10, 7, 2, 1)
    st, md = handle("/api/model", {}, env, tmp_path)
    assert md["latest"]["version"] == "v1" and md["latest"]["approved"] is True
    srv = ThreadingHTTPServer(("127.0.0.1", 0), make_handler(env, tmp_path))
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    try:
        base = f"http://127.0.0.1:{srv.server_port}"
        assert json.load(urlopen(base + "/api/funnel"))[0]["sessions"] == 60
        try:
            urlopen(base + "/api/nope")
            raise AssertionError("expected 404")
        except HTTPError as e:
            assert e.code == 404
    finally:
        srv.shutdown()
