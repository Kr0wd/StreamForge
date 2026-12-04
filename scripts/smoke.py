"""End-to-end smoke test against a RUNNING stack (docker compose --profile core --profile ml --profile app up -d).

Publishes a seeded batch, waits for the processor to account for every message, re-exports Parquet and checks
that the API (and the dashboard it serves) reflects it. Counts are compared as deltas, so existing data is untouched.
Kafka -> processor -> Postgres -> (MLflow champion) -> DuckDB/Parquet -> Evidently -> API -> dashboard.

Run from repo root: python -m scripts.smoke [--count 500] [--api http://127.0.0.1:8000] [--mlflow http://127.0.0.1:5000]
Exit 0 only if every check passes.
"""
import argparse
import json
import sys
import time
import urllib.request

from analytics.export import export
from common.config import Settings, load_dotenv
from simulator.generator import Generator
from simulator.publish import publish


def get(url: str, timeout: float = 10):
    with urllib.request.urlopen(url, timeout=timeout) as r:
        body = r.read()
        return r.status, (json.loads(body) if r.headers.get_content_type() == "application/json" else body.decode())


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--count", type=int, default=500)
    ap.add_argument("--api", default="http://127.0.0.1:8000")
    ap.add_argument("--mlflow", default="http://127.0.0.1:5000")
    ap.add_argument("--timeout", type=int, default=120)
    a = ap.parse_args()
    load_dotenv()
    s = Settings()
    s.validate()
    fails: list[str] = []

    def check(name: str, ok: bool, detail: str = "") -> None:
        print(f"[{'PASS' if ok else 'FAIL'}] {name} {detail}")
        if not ok:
            fails.append(name)

    check("api health", get(a.api + "/health")[0] == 200)
    check("mlflow health", get(a.mlflow + "/health")[0] == 200)
    before = get(a.api + "/api/summary")[1]

    res = publish(Generator(1234, None), a.count, 0, s)  # start=None -> events stamped "now"
    check("kafka publish", res["delivered"] == a.count, f"delivered={res['delivered']}/{a.count}")

    deadline, after = time.time() + a.timeout, before
    while time.time() < deadline:
        after = get(a.api + "/api/summary")[1]
        if after["received"] - before["received"] >= a.count:
            break
        time.sleep(2)
    d = {k: after[k] - before[k] for k in ("received", "stored", "duplicate", "rejected")}
    check("processor accounts for every message", d["received"] == a.count, str(d))
    check("received = stored + duplicate + rejected", d["received"] == d["stored"] + d["duplicate"] + d["rejected"])
    check("event rows grew by stored", after["event_rows"] - before["event_rows"] == d["stored"])

    export(s, "data/parquet")  # the Airflow DAG does this daily; the smoke test does not wait for it
    check("api sees new snapshot", get(a.api + "/api/summary")[1]["snapshot_at"] != before["snapshot_at"])
    funnel = get(a.api + "/api/funnel")[1]
    check("funnel has sessions", funnel[0]["sessions"] > 0 and funnel[0]["stage"] == "page_view")
    check("hourly has events", len(get(a.api + "/api/hourly")[1]) > 0)
    seg = get(a.api + "/api/segments")[1]
    check("segments by device/country/segment", all(seg[k] for k in ("device", "country", "segment")))
    model = get(a.api + "/api/model")[1]["latest"]
    check("model metrics from registry table", model is not None and "roc_auc" in model["metrics"],
          model["version"] if model else "")
    drift = get(a.api + "/api/drift")[1]
    check("evidently drift status", drift["status"] in ("ok", "drift", "insufficient_data"), drift["status"])
    code, html = get(a.api + "/")
    check("dashboard served", code == 200 and 'id="root"' in html)
    print("FAILED: " + ", ".join(fails) if fails else "ALL PASSED")
    return 1 if fails else 0


if __name__ == "__main__":
    sys.exit(main())
