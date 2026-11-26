import json
import time
import uuid
from dataclasses import replace
from datetime import datetime, timezone

import psycopg
import pytest
from confluent_kafka import TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic

from common.config import Settings
from common.db import connect
from common.kafka import consumer
from processor import processor as mod
from processor.processor import Processor, classify, reconcile
from simulator.generator import Generator
from simulator.publish import publish

START = datetime(2026, 1, 1, tzinfo=timezone.utc)


def ev(**over):
    d = {"event_id": str(uuid.uuid4()), "event_type": "page_view", "user_id": "u1", "session_id": "s1",
         "ts": "2026-01-01T00:00:00+00:00", "page": "/", "props": {}}
    d.update(over)
    return json.dumps(d).encode()


# ---- unit: classification -------------------------------------------------------------------
def test_classify_valid():
    e, reason = classify(ev())
    assert e is not None and reason is None


@pytest.mark.parametrize("value,needle", [
    (None, "empty"), (b"", "empty"),
    (b'{"event_id": "trunc', "json"),
    (ev(event_type="nope"), "event_type"),
    (ev(user_id=""), "user_id"),
    (ev(ts="2026-01-01T00:00:00"), "timezone"),
    (ev(user_id="a\u0000b"), "NUL"),
    (b"\xff\xfe", ""),
])
def test_classify_rejects_with_reason(value, needle):
    e, reason = classify(value)
    assert e is None and reason and needle in reason


def test_classify_missing_field_names_it():
    d = json.loads(ev())
    del d["session_id"]
    assert "session_id" in classify(json.dumps(d).encode())[1]


# ---- integration: isolated database + topics per test ----------------------------------------
@pytest.fixture
def env():
    s0, tag = Settings(), uuid.uuid4().hex[:8]
    s = replace(s0, pg_db=f"sf_test_{tag}", topic_raw=f"test.raw.{tag}", topic_dlq=f"test.dlq.{tag}")
    admin = AdminClient({"bootstrap.servers": s.kafka_bootstrap})
    try:
        pg = connect(s0, autocommit=True, connect_timeout=3)
        for f in admin.create_topics([NewTopic(s.topic_raw, 3, 1), NewTopic(s.topic_dlq, 3, 1)]).values():
            f.result(10)
    except Exception as e:
        pytest.skip(f"services unavailable: {e}")
    pg.execute(f'CREATE DATABASE "{s.pg_db}"')
    yield s
    admin.delete_topics([s.topic_raw, s.topic_dlq])
    pg.execute(f'DROP DATABASE "{s.pg_db}" WITH (FORCE)')
    pg.close()


def read_all(s, topic):
    c = consumer("t-" + uuid.uuid4().hex, s)
    tps = [TopicPartition(topic, p, 0) for p in range(3)]
    want = sum(c.get_watermark_offsets(tp, timeout=10)[1] for tp in tps)
    c.assign(tps)
    got, deadline = [], time.monotonic() + 30
    while len(got) < want and time.monotonic() < deadline:
        m = c.poll(1)
        if m and not m.error():
            got.append(m.value())
    c.close()
    assert len(got) == want
    return got


def q(s, sql):
    with connect(s) as c:
        return c.execute(sql).fetchall()


def test_end_to_end_reconciles_and_resumes(env):
    s = env
    gen = Generator(11, START, dup_rate=0.1, malformed_rate=0.1)
    publish(gen, 500, 0, s)
    Processor(s).run(once=True, batch_size=7)  # small batches: duplicates span batch boundaries

    r = reconcile(s)
    assert r == {"sent": 500, "stored": gen.stats["valid"], "duplicate": gen.stats["duplicate"],
                 "rejected": gen.stats["malformed"], "event_rows": gen.stats["valid"], "ok": True}
    assert q(s, "select count(*), count(distinct event_id) from events") == [(r["stored"], r["stored"])]

    # sessions: totals agree with stored events
    assert q(s, "select sum(event_count) from session_features") == [(r["stored"],)]
    assert q(s, "select count(*) from session_features") == q(s, "select count(distinct session_id) from events")

    # DLQ: one record per rejected message, each with a reason and its source topic
    dlq = [json.loads(v) for v in read_all(s, s.topic_dlq)]
    assert len(dlq) == gen.stats["malformed"]
    assert all(d["reason"] and d["source"]["topic"] == s.topic_raw for d in dlq)

    # restart with nothing new: no change (offsets persisted in Postgres)
    Processor(s).run(once=True)
    assert reconcile(s) == r

    # more traffic after restart: only the new messages are processed
    gen2 = Generator(12, START, dup_rate=0.1, malformed_rate=0.1)
    publish(gen2, 200, 0, s)
    Processor(s).run(once=True)
    r2 = reconcile(s)
    assert r2["ok"] and r2["sent"] == 700
    assert r2["rejected"] == gen.stats["malformed"] + gen2.stats["malformed"]
    assert len(read_all(s, s.topic_dlq)) == r2["rejected"]


def test_transient_db_failure_is_retried_without_double_counting(env, monkeypatch):
    s = env
    gen = Generator(21, START, dup_rate=0.1, malformed_rate=0.1)
    publish(gen, 300, 0, s)
    orig, calls = Processor._write_batch, {"n": 0}

    def flaky(self, *a):
        calls["n"] += 1
        if calls["n"] == 2:
            raise psycopg.OperationalError("injected")
        return orig(self, *a)

    monkeypatch.setattr(Processor, "_write_batch", flaky)
    monkeypatch.setattr(mod.time, "sleep", lambda _s: None)
    Processor(s).run(once=True, batch_size=50)
    assert calls["n"] > 6  # 300 msgs / 50 = at least 6 batches, plus the retried one
    r = reconcile(s)
    assert r["ok"] and (r["stored"], r["duplicate"], r["rejected"]) == (
        gen.stats["valid"], gen.stats["duplicate"], gen.stats["malformed"])
    assert len(read_all(s, s.topic_dlq)) == gen.stats["malformed"]  # retry did not re-emit DLQ records


def test_failed_transaction_rolls_back_everything(env, monkeypatch):
    """A batch that fails mid-transaction leaves no events, counters or offsets behind."""
    s = env
    publish(Generator(31, START), 20, 0, s)
    monkeypatch.setattr(mod, "ADD_COUNT", "INSERT INTO nonexistent VALUES (%s, %s, %s)")
    with pytest.raises(psycopg.errors.UndefinedTable):
        Processor(s).run(once=True)  # events are inserted first, then this statement fails
    monkeypatch.undo()
    assert q(s, "select count(*) from events") == [(0,)]
    assert q(s, "select count(*) from consumer_offsets") == [(0,)]
    Processor(s).run(once=True)  # restart recovers cleanly
    r = reconcile(s)
    assert r["ok"] and r["stored"] == 20
