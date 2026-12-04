"""Integration tests: skipped automatically when Postgres/Kafka are not running."""
import uuid

import pytest

from common.config import Settings
from common.db import apply_schema, connect
from common.kafka import list_topics


@pytest.fixture(scope="module")
def conn():
    try:
        c = connect(Settings(), connect_timeout=3)
    except Exception as e:
        pytest.skip(f"postgres unavailable: {e}")
    yield c
    c.close()


@pytest.mark.integration
def test_schema_idempotent_and_dedup(conn):
    apply_schema(conn)
    apply_schema(conn)  # second run must not fail
    eid = uuid.uuid4()
    sql = ("insert into events(event_id,event_type,user_id,session_id,ts,page) "
           "values (%s,'product_view','u','s',now(),'/') on conflict do nothing")
    assert conn.execute(sql, (eid,)).rowcount == 1
    assert conn.execute(sql, (eid,)).rowcount == 0  # duplicate ignored
    conn.rollback()


@pytest.mark.integration
def test_kafka_topics():
    s = Settings()
    try:
        topics = list_topics(s, timeout=3)
    except Exception as e:
        pytest.skip(f"kafka unavailable: {e}")
    assert {s.topic_raw, s.topic_dlq} <= topics
