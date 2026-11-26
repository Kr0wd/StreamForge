"""events.raw -> validate -> dedupe -> Postgres, rejects -> events.dlq.

Delivery semantics
- Offsets and counters live in Postgres and are committed in the same transaction as the events,
  so Postgres state is exactly-once across crashes/restarts (no Kafka consumer-group commits).
- The DLQ is written (and flushed) *before* that transaction, so it is at-least-once: a crash in
  between re-emits that batch's rejects. Rejects are never lost.
- shortcut: manual partition assignment => exactly one processor instance per topic; use a
  consumer group + rebalance-safe offset handling to scale out.
"""
import json
import time

import psycopg
from confluent_kafka import KafkaException, TopicPartition
from psycopg.types.json import Jsonb
from pydantic import ValidationError

from common.config import Settings
from common.db import apply_schema, connect
from common.kafka import consumer, producer
from common.schemas import Event, parse_event
from ml.inference import load_model

INSERT_EVENT = ("INSERT INTO events (event_id, event_type, user_id, session_id, ts, page, props) "
                "VALUES (%s, %s, %s, %s, %s, %s, %s) ON CONFLICT (event_id) DO NOTHING")

# Recomputed from the events table, so it is correct under duplicates, replays and out-of-order arrival.
UPSERT_SESSIONS = """
INSERT INTO session_features (session_id, user_id, event_count, page_views, cart_adds, duration_s, updated_at)
SELECT session_id, min(user_id), count(*),
       count(*) FILTER (WHERE event_type = 'page_view'),
       count(*) FILTER (WHERE event_type = 'add_to_cart'),
       EXTRACT(EPOCH FROM max(ts) - min(ts))::float8, now()
FROM events WHERE session_id = ANY(%s) GROUP BY session_id
ON CONFLICT (session_id) DO UPDATE SET
    user_id = EXCLUDED.user_id, event_count = EXCLUDED.event_count, page_views = EXCLUDED.page_views,
    cart_adds = EXCLUDED.cart_adds, duration_s = EXCLUDED.duration_s, updated_at = EXCLUDED.updated_at
"""
ADD_COUNT = ("INSERT INTO processing_counts (topic, kind, n) VALUES (%s, %s, %s) "
             "ON CONFLICT (topic, kind) DO UPDATE SET n = processing_counts.n + EXCLUDED.n")
SET_OFFSET = ("INSERT INTO consumer_offsets (topic, partition, next_offset) VALUES (%s, %s, %s) "
              "ON CONFLICT (topic, partition) DO UPDATE SET next_offset = EXCLUDED.next_offset")

MAX_WRITE_ATTEMPTS = 5


def classify(value: bytes | None) -> tuple[Event | None, str | None]:
    """Return (event, None) if valid, else (None, rejection reason)."""
    if not value:
        return None, "empty message"
    if b"\\u0000" in value:  # valid JSON, but Postgres text/jsonb cannot store NUL
        return None, "contains NUL character"
    try:
        return parse_event(value), None
    except ValidationError as e:
        return None, "; ".join(f"{'.'.join(map(str, x['loc'])) or 'json'}: {x['msg']}" for x in e.errors())[:500]
    except ValueError as e:
        return None, str(e)[:500]


class Processor:
    def __init__(self, s: Settings | None = None, group: str = "processor"):
        self.s = s or Settings()
        self.cons = consumer(group, self.s)
        self.prod = producer(self.s)
        self.conn = self._connect()
        # None => inference disabled (no approved registry model and no local model file).
        # Loaded once at startup: a newly approved model needs a processor restart.
        self.model = load_model(self.s)

    def _connect(self) -> psycopg.Connection:
        conn = connect(self.s, autocommit=True)
        apply_schema(conn)
        return conn

    def _partitions(self) -> list[int]:
        return sorted(self.cons.list_topics(self.s.topic_raw, timeout=10).topics[self.s.topic_raw].partitions)

    def _send_dlq(self, rejects: list[tuple]) -> None:
        failed = []
        for m, reason in rejects:
            body = {"reason": reason,
                    "source": {"topic": m.topic(), "partition": m.partition(), "offset": m.offset()},
                    "payload": (m.value() or b"").decode("utf-8", "replace")}
            self.prod.produce(self.s.topic_dlq, json.dumps(body).encode(), key=m.key(),
                              on_delivery=lambda err, _m: err and failed.append(err))
        if self.prod.flush(30) or failed:
            raise RuntimeError(f"DLQ publish failed ({failed[:1] or 'flush timeout'}); batch not committed")

    def _write_batch(self, events: list[Event], n_rejected: int, offsets: dict[int, int]) -> dict:
        with self.conn.transaction():
            new_sessions, dup = set(), 0
            for e in events:
                cur = self.conn.execute(INSERT_EVENT, (e.event_id, e.event_type, e.user_id, e.session_id,
                                                       e.ts, e.page, Jsonb(e.props)))
                if cur.rowcount == 1:
                    new_sessions.add(e.session_id)
                else:
                    dup += 1
            stored = len(events) - dup
            if new_sessions:
                self.conn.execute(UPSERT_SESSIONS, (list(new_sessions),))
                if self.model:  # same transaction: an event and its session's prediction commit together
                    self.model.predict_sessions(self.conn, new_sessions)
            for kind, n in (("stored", stored), ("duplicate", dup), ("rejected", n_rejected)):
                if n:
                    self.conn.execute(ADD_COUNT, (self.s.topic_raw, kind, n))
            for p, nxt in offsets.items():
                self.conn.execute(SET_OFFSET, (self.s.topic_raw, p, nxt))
        return {"stored": stored, "duplicate": dup, "rejected": n_rejected}

    def _write_with_retry(self, *args) -> dict:
        for attempt in range(1, MAX_WRITE_ATTEMPTS + 1):
            try:
                return self._write_batch(*args)
            except psycopg.OperationalError:  # connection loss, deadlock, serialization
                if attempt == MAX_WRITE_ATTEMPTS:
                    raise
                time.sleep(min(0.2 * 2 ** attempt, 5))
                if self.conn.closed or self.conn.broken:
                    self.conn = self._connect()

    def run(self, once: bool = False, batch_size: int = 100) -> None:
        """Process forever, or with once=True until caught up with the end offsets at start."""
        topic = self.s.topic_raw
        saved = dict(self.conn.execute("SELECT partition, next_offset FROM consumer_offsets WHERE topic = %s",
                                       (topic,)))
        nxt, end = {}, {}
        for p in self._partitions():
            lo, hi = self.cons.get_watermark_offsets(TopicPartition(topic, p), timeout=10)
            nxt[p], end[p] = max(saved.get(p, lo), lo), hi
        self.cons.assign([TopicPartition(topic, p, o) for p, o in nxt.items()])
        try:
            while not (once and all(nxt[p] >= end[p] for p in nxt)):
                msgs = self.cons.consume(batch_size, 1.0)
                events, rejects = [], []
                offsets: dict[int, int] = {}
                for m in msgs:
                    if m.error():
                        raise KafkaException(m.error())
                    offsets[m.partition()] = m.offset() + 1
                    ev, reason = classify(m.value())
                    if ev:
                        events.append(ev)
                    else:
                        rejects.append((m, reason))
                if not msgs:
                    continue
                if rejects:
                    self._send_dlq(rejects)
                self._write_with_retry(events, len(rejects), offsets)
                nxt.update(offsets)
        finally:
            self.cons.close()


def reconcile(s: Settings | None = None) -> dict:
    """Compare what is in the topic with what the processor accounted for.

    sent = sum(high - low watermark); processed = stored + duplicate + rejected.
    Assumes the topic has not been truncated since processing began.
    """
    s = s or Settings()
    c = consumer("reconcile", s)
    try:
        parts = c.list_topics(s.topic_raw, timeout=10).topics[s.topic_raw].partitions
        sent = 0
        for p in parts:
            lo, hi = c.get_watermark_offsets(TopicPartition(s.topic_raw, p), timeout=10)
            sent += hi - lo
    finally:
        c.close()
    with connect(s) as conn:
        counts = dict(conn.execute("SELECT kind, n FROM processing_counts WHERE topic = %s", (s.topic_raw,)))
        rows = conn.execute("SELECT count(*) FROM events").fetchone()[0]
        all_stored = conn.execute("SELECT coalesce(sum(n), 0) FROM processing_counts WHERE kind = 'stored'"
                                  ).fetchone()[0]
    r = {"sent": sent, **{k: counts.get(k, 0) for k in ("stored", "duplicate", "rejected")}, "event_rows": rows}
    r["ok"] = sent == r["stored"] + r["duplicate"] + r["rejected"] and rows == all_stored
    return r
