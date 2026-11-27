"""Read-only JSON API for the dashboard. All numbers come from the existing modules:
analytics.queries (Parquet snapshot), monitoring.drift (Evidently), Postgres (processing counts, model metrics).
Serves the built dashboard (dashboard/dist) when present. Stdlib only; one thread per request.

Usage (repo root): python -m api [--host 127.0.0.1] [--port 8000] [--dir data/parquet]
Binds 127.0.0.1 by default (use --host 0.0.0.0 only behind a trusted network/port mapping); read-only, GET only.
Endpoints: /health /api/summary /api/funnel /api/hourly /api/segments /api/model /api/drift
Query: start, end (ISO, UTC) for funnel/hourly/segments; current_sessions, threshold for drift.
"""
import argparse
import json
import mimetypes
import sys
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlparse

import psycopg

from analytics.queries import DIMENSIONS, Analytics
from common.config import Settings, load_dotenv
from common.db import connect
from ml.train import approved
from monitoring.drift import check

DIST = Path(__file__).resolve().parent.parent / "dashboard" / "dist"


class ApiError(Exception):
    def __init__(self, status: int, msg: str):
        super().__init__(msg)
        self.status = status


def _num(q, name, cast, default):
    try:
        return cast(q[name][0]) if name in q else default
    except ValueError:
        raise ApiError(400, f"invalid {name}")


def _range(q):
    return _num(q, "start", datetime.fromisoformat, None), _num(q, "end", datetime.fromisoformat, None)


def summary(s, d, q):
    with connect(s) as c:
        counts = dict(c.execute("SELECT kind, sum(n)::bigint FROM processing_counts GROUP BY kind").fetchall())
        rows = c.execute("SELECT count(*), max(ingested_at) FROM events").fetchone()
        scored = c.execute("SELECT count(DISTINCT session_id) FROM predictions").fetchone()[0]
    snap = Path(d) / "events.parquet"
    return {"received": sum(counts.values()),
            **{k: int(counts.get(k, 0)) for k in ("stored", "duplicate", "rejected")},
            "event_rows": rows[0], "last_ingested_at": rows[1], "scored_sessions": scored,
            "snapshot_at": datetime.fromtimestamp(snap.stat().st_mtime, timezone.utc) if snap.exists() else None}


def segments(s, d, q):
    an, (a, b) = Analytics(d), _range(q)
    return {dim: an.conversion_by(dim, a, b) for dim in DIMENSIONS}


def model(s, d, q):
    with connect(s) as c:
        rows = c.execute("SELECT version, trained_at, metrics FROM models ORDER BY trained_at DESC LIMIT 5").fetchall()
    out = [{"version": v, "trained_at": t, "metrics": m,
            "approved": "baseline_log_loss" in m and approved(m)} for v, t, m in rows]
    return {"latest": out[0] if out else None, "history": out}


def drift(s, d, q):
    Analytics(d)  # raises FileNotFoundError (-> 503) when no snapshot exists
    return check(d, _num(q, "current_sessions", int, 1000), _num(q, "threshold", float, 0.25))


ROUTES = {
    "/api/summary": summary,
    "/api/funnel": lambda s, d, q: Analytics(d).funnel(*_range(q)),
    "/api/hourly": lambda s, d, q: Analytics(d).hourly_counts(*_range(q)),
    "/api/segments": segments, "/api/model": model, "/api/drift": drift,
}


def handle(path: str, query: dict, s: Settings, data_dir) -> tuple[int, object]:
    fn = ROUTES.get(path)
    if fn is None:
        return 404, {"error": "not found"}
    try:
        return 200, fn(s, data_dir, query)
    except ApiError as e:
        return e.status, {"error": str(e)}
    except FileNotFoundError:
        return 503, {"error": "No analytics snapshot yet. Run `python -m analytics export`."}
    except psycopg.OperationalError:
        return 503, {"error": "Database unavailable."}
    except Exception as e:  # keep serving the other panels; details go to the log, not to the client
        print(f"api error on {path}: {type(e).__name__}: {e}", file=sys.stderr)
        return 500, {"error": "Internal error."}


def make_handler(s: Settings, data_dir):
    class H(BaseHTTPRequestHandler):
        def _send(self, status, body: bytes, ctype="application/json"):
            self.send_response(status)
            self.send_header("Content-Type", ctype)
            self.send_header("Content-Length", str(len(body)))
            self.send_header("X-Content-Type-Options", "nosniff")
            self.send_header("X-Frame-Options", "DENY")
            self.send_header("Referrer-Policy", "no-referrer")
            self.send_header("Content-Security-Policy", "default-src 'self'; style-src 'self' 'unsafe-inline'")
            if ctype == "application/json":
                self.send_header("Cache-Control", "no-store")
            self.end_headers()
            self.wfile.write(body)

        def do_GET(self):
            u = urlparse(self.path)
            if u.path == "/health":  # liveness only: no DB, no data
                return self._send(200, b'{"status": "ok"}')
            if u.path.startswith("/api/"):
                status, data = handle(u.path, parse_qs(u.query), s, data_dir)
                return self._send(status, json.dumps(data, default=str).encode())
            f = (DIST / u.path.lstrip("/")).resolve()
            if not (f.is_file() and DIST.resolve() in f.parents):  # SPA fallback; never escape dist/
                f = DIST / "index.html"
            if not f.is_file():
                return self._send(404, b"dashboard not built: cd dashboard && npm run build", "text/plain")
            self._send(200, f.read_bytes(), mimetypes.guess_type(f.name)[0] or "application/octet-stream")

        def log_message(self, *a):
            pass

    return H


def main() -> int:
    ap = argparse.ArgumentParser(description="StreamForge dashboard API")
    ap.add_argument("--host", default="127.0.0.1")
    ap.add_argument("--port", type=int, default=8000)
    ap.add_argument("--dir", default="data/parquet")
    a = ap.parse_args()
    load_dotenv()
    s = Settings()
    s.validate()
    print(f"http://{a.host}:{a.port}", flush=True)
    ThreadingHTTPServer((a.host, a.port), make_handler(s, a.dir)).serve_forever()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
