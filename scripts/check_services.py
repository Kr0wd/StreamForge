"""Verify Postgres + Kafka are reachable and set up. Exit 0 only if both pass.

Run from repo root: python -m scripts.check_services
"""
import sys

from common.config import Settings, load_dotenv
from common.db import connect
from common.kafka import list_topics

load_dotenv()
s = Settings()
ok = True
try:
    with connect(s, connect_timeout=5) as c:
        tables = {r[0] for r in c.execute(
            "select table_name from information_schema.tables where table_schema='public'")}
    missing = {"events", "session_features", "predictions"} - tables
    print("postgres: OK" if not missing else f"postgres: missing tables {missing}")
    ok &= not missing
except Exception as e:
    print(f"postgres: FAIL {e}")
    ok = False
try:
    missing = {s.topic_raw, s.topic_dlq} - list_topics(s)
    print("kafka: OK" if not missing else f"kafka: missing topics {missing}")
    ok &= not missing
except Exception as e:
    print(f"kafka: FAIL {e}")
    ok = False
sys.exit(0 if ok else 1)
