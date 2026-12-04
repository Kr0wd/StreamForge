import json
import time
import uuid
from collections import Counter
from dataclasses import replace
from datetime import datetime, timezone
from itertools import islice

import pytest
from confluent_kafka import TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic

from common.config import Settings
from common.kafka import consumer
from common.schemas import parse_event
from simulator.generator import Generator
from simulator.publish import publish

START = datetime(2026, 1, 1, tzinfo=timezone.utc)
FUNNEL = ["page_view", "product_view", "add_to_cart", "checkout", "purchase"]


def take(n, **kw):
    kw.setdefault("start", START)
    return list(islice(Generator(**kw).messages(), n))


def test_valid_events_match_schema_and_funnel_order():
    msgs = take(3000, seed=1)
    seen: dict[str, list[str]] = {}
    for m in msgs:
        e = parse_event(m.value)
        assert e.session_id == m.key
        seen.setdefault(e.session_id, []).append(e.event_type)
    assert {t for s in seen.values() for t in s} == set(FUNNEL)  # all five types occur
    for types in seen.values():
        ranks = [FUNNEL.index(t) for t in types]
        assert ranks == sorted(ranks)  # funnel never goes backwards
        assert types[0] == "page_view"


def test_reproducible_and_seed_sensitive():
    assert take(500, seed=7, dup_rate=.1, malformed_rate=.1) == take(500, seed=7, dup_rate=.1, malformed_rate=.1)
    assert take(50, seed=7) != take(50, seed=8)


def test_duplicates_are_exact_replays():
    msgs = take(2000, seed=2, dup_rate=0.2)
    valid = {m.value for m in msgs if m.kind == "valid"}
    dups = [m for m in msgs if m.kind == "duplicate"]
    assert 300 < len(dups) < 500  # ~20% of 2000
    assert all(d.value in valid for d in dups)
    ids = [parse_event(m.value).event_id for m in msgs]
    assert len(set(ids)) == len(valid)  # duplicates add no new event_ids


def test_malformed_all_rejected_by_schema():
    msgs = take(2000, seed=3, malformed_rate=0.1)
    bad = [m for m in msgs if m.kind == "malformed"]
    assert 130 < len(bad) < 270
    for m in bad:
        with pytest.raises(ValueError):
            parse_event(m.value)
    for m in msgs:
        if m.kind == "valid":
            parse_event(m.value)


def test_rates_validated():
    with pytest.raises(ValueError):
        Generator(1, dup_rate=0.7, malformed_rate=0.5)


def _summary(drift):
    ev = [json.loads(m.value) for m in take(20000, seed=4, drift=drift)]
    sessions = {e["session_id"] for e in ev}
    purchases = sum(e["event_type"] == "purchase" for e in ev)
    carts = sum(e["event_type"] == "add_to_cart" for e in ev)
    mobile = sum(e["props"]["device"] == "mobile" for e in ev) / len(ev)
    prices = [e["props"]["price"] for e in ev if e["event_type"] == "product_view"]
    return carts / len(sessions), purchases / len(sessions), mobile, sum(prices) / len(prices)


def test_drift_shifts_distributions():
    base, drift = _summary(False), _summary(True)
    assert drift[0] < base[0] * 0.7   # cart rate per session drops
    assert drift[1] < base[1] * 0.7   # purchase rate drops
    assert drift[2] > base[2] + 0.2   # more mobile
    assert drift[3] > base[3] * 1.3   # higher prices


@pytest.mark.integration
def test_publish_and_consume_roundtrip():
    s0 = Settings()
    topic = f"test.raw.{uuid.uuid4().hex[:8]}"  # isolated topic: never pollutes events.raw
    s = replace(s0, topic_raw=topic)
    admin = AdminClient({"bootstrap.servers": s.kafka_bootstrap})
    try:
        for f in admin.create_topics([NewTopic(topic, 3, 1)]).values():
            f.result(10)
    except Exception as e:
        pytest.skip(f"kafka unavailable: {e}")
    try:
        gen = Generator(5, START, dup_rate=0.1, malformed_rate=0.1)
        res = publish(gen, 300, rate=0, s=s)
        assert res["delivered"] == 300 and not res["failed"] and not res["unflushed"]

        c = consumer("t-" + topic, s)
        c.assign([TopicPartition(topic, p, 0) for p in range(3)])
        got = []
        deadline = time.monotonic() + 30
        while len(got) < 300 and time.monotonic() < deadline:
            m = c.poll(1)
            if m and not m.error():
                got.append(m.value())
        c.close()
        assert len(got) == 300
        kinds = Counter()
        for v in got:
            try:
                parse_event(v)
                kinds["ok"] += 1
            except ValueError:
                kinds["bad"] += 1
        assert kinds["bad"] == gen.stats["malformed"]
        assert kinds["ok"] == gen.stats["valid"] + gen.stats["duplicate"]
    finally:
        admin.delete_topics([topic])
