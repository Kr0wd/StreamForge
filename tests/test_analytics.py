"""Fixture: 8 sessions / 26 events over two days, with hand-computed expected values (see comments)."""
import uuid
from datetime import datetime, timezone

import duckdb
import pytest
from psycopg.types.json import Jsonb

from analytics.export import COLUMNS, export, sql_path
from analytics.queries import Analytics
from common.db import apply_schema, connect

D1, D2 = datetime(2026, 1, 1), datetime(2026, 1, 2)  # naive == UTC


def at(day, hhmm):
    h, m = map(int, hhmm.split(":"))
    return day.replace(hour=h, minute=m)


PV, PD, CT, CO, PU = "page_view", "product_view", "add_to_cart", "checkout", "purchase"
SESSIONS = {  # id: (device, country, day, [(event_type, "HH:MM")])
    "s1": ("mobile", "US", D1, [(PV, "10:05"), (PD, "10:10"), (CT, "10:20"), (CO, "10:30"), (PU, "10:40")]),
    "s2": ("mobile", "US", D1, [(PV, "10:15"), (PD, "10:50"), (CT, "11:05")]),
    "s3": ("desktop", "GB", D1, [(PV, "10:25"), (PD, "11:10")]),
    "s4": ("desktop", "GB", D1, [(PV, "11:20"), (PD, "11:25"), (CT, "11:30"), (CO, "11:35"), (PU, "11:45")]),
    "s5": ("tablet", "DE", D1, [(PV, "11:50")]),
    "s6": ("mobile", "DE", D2, [(PV, "09:00"), (PD, "09:05"), (CT, "09:10"), (CO, "09:15")]),
    "s7": ("desktop", "US", D2, [(PV, "09:30"), (PD, "09:40"), (CT, "09:50"), (CO, "10:00"), (PU, "10:05")]),
    "s8": ("mobile", "US", D2, [(PV, "12:00")]),
}
# s1 has an older prediction from another model: the latest one (0.40) must win. s5 is never scored.
PREDS = [("s1", "m1", 0.01, at(D1, "09:00")), ("s1", "m2", 0.40, at(D1, "12:00")), ("s2", "m2", 0.30, at(D1, "12:00")),
         ("s3", "m2", 0.05, at(D1, "12:00")), ("s4", "m2", 0.12, at(D1, "12:00")), ("s6", "m2", 0.20, at(D2, "12:00")),
         ("s7", "m2", 0.26, at(D2, "12:00")), ("s8", "m2", 0.02, at(D2, "13:00"))]


def event_rows():
    return [(str(uuid.uuid5(uuid.NAMESPACE_DNS, f"{sid}-{i}")), et, f"u-{sid}", sid, at(day, hhmm), "/", dev, ctry)
            for sid, (dev, ctry, day, evs) in SESSIONS.items() for i, (et, hhmm) in enumerate(evs)]


def write_parquet(d, events, preds):
    con = duckdb.connect()
    for name, rows in (("events", events), ("predictions", preds)):
        cols = COLUMNS[name]
        con.execute(f"CREATE TABLE {name} ({', '.join(f'{c} {t}' for c, t in cols.items())})")
        if rows:
            con.executemany(f"INSERT INTO {name} VALUES ({', '.join('?' * len(cols))})", rows)
        con.execute(f"COPY {name} TO '{sql_path(d / (name + '.parquet'))}' (FORMAT parquet)")


def check_all(an):
    """The expected values, derived by hand from SESSIONS/PREDS."""
    # funnel: sessions with pv=8, pd=6 (s1-4,6,7), cart=5 (s1,2,4,6,7), checkout=4 (s1,4,6,7), purchase=3 (s1,4,7)
    f = an.funnel()
    assert [r["stage"] for r in f] == [PV, PD, CT, CO, PU]
    assert [r["sessions"] for r in f] == [8, 6, 5, 4, 3]
    assert [r["step_rate"] for r in f] == [None, 0.75, 0.8333, 0.8, 0.75]
    assert [r["overall_rate"] for r in f] == [1.0, 0.75, 0.625, 0.5, 0.375]
    assert [r["sessions"] for r in an.funnel(D1, D2)] == [5, 4, 3, 2, 2]  # day 1 only: s1-s5
    # half-open: s1 starts 10:05 (in), s2 starts 10:15 (== end, out)
    assert [r["sessions"] for r in an.funnel(at(D1, "10:05"), at(D1, "10:15"))] == [1, 1, 1, 1, 1]

    # hourly counts: 26 events in 5 non-empty hours
    h = an.hourly_counts()
    assert [(r["hour"], r["total"]) for r in h] == [
        (at(D1, "10:00"), 8), (at(D1, "11:00"), 8), (at(D2, "09:00"), 7), (at(D2, "10:00"), 2), (at(D2, "12:00"), 1)]
    assert sum(r["total"] for r in h) == 26
    assert {k: h[0][k] for k in (PV, PD, CT, CO, PU)} == {PV: 3, PD: 2, CT: 1, CO: 1, PU: 1}
    assert {k: h[1][k] for k in (PV, PD, CT, CO, PU)} == {PV: 2, PD: 2, CT: 2, CO: 1, PU: 1}
    assert [r["total"] for r in an.hourly_counts(D2)] == [7, 2, 1]
    assert [r["total"] for r in an.hourly_counts(start=at(D1, "11:00"), end=at(D2, "09:00"))] == [8]

    def conv(dim, *rng):
        return [(r["key"], r["sessions"], r["conversions"], r["rate"]) for r in an.conversion_by(dim, *rng)]

    assert conv("device") == [("mobile", 4, 1, 0.25), ("desktop", 3, 2, 0.6667), ("tablet", 1, 0, 0.0)]
    assert conv("country") == [("US", 4, 2, 0.5), ("DE", 2, 0, 0.0), ("GB", 2, 1, 0.5)]
    # segments: high >=0.25 (s1 .40, s2 .30, s7 .26) / medium [.10,.25) (s4, s6) / low (s3, s8) / s5 unscored
    assert conv("segment") == [("high", 3, 2, 0.6667), ("low", 2, 0, 0.0), ("medium", 2, 1, 0.5), ("unscored", 1, 0, 0.0)]
    assert conv("device", D2) == [("mobile", 2, 0, 0.0), ("desktop", 1, 1, 1.0)]
    with pytest.raises(ValueError):
        an.conversion_by("device; DROP TABLE events")


def test_queries_match_expected_values(tmp_path):
    write_parquet(tmp_path, event_rows(), PREDS)
    check_all(Analytics(tmp_path))


def test_timezone_aware_range_is_converted_to_utc(tmp_path):
    write_parquet(tmp_path, event_rows(), PREDS)
    aware = datetime(2026, 1, 2, tzinfo=timezone.utc)
    assert [r["total"] for r in Analytics(tmp_path).hourly_counts(aware)] == [7, 2, 1]


def test_empty_dataset_and_empty_range(tmp_path):
    empty = tmp_path / "empty"
    empty.mkdir()
    write_parquet(empty, [], [])
    full = tmp_path / "full"
    full.mkdir()
    write_parquet(full, event_rows(), PREDS)
    for an, rng in ((Analytics(empty), ()), (Analytics(full), (datetime(2030, 1, 1), datetime(2030, 2, 1)))):
        assert [r["sessions"] for r in an.funnel(*rng)] == [0] * 5
        assert all(r["step_rate"] is None and r["overall_rate"] is None for r in an.funnel(*rng))
        assert an.hourly_counts(*rng) == []
        assert all(an.conversion_by(d, *rng) == [] for d in ("device", "country", "segment"))


def test_missing_export_is_a_clear_error(tmp_path):
    with pytest.raises(FileNotFoundError, match="analytics export"):
        Analytics(tmp_path)


# ---- Postgres -> Parquet -> DuckDB gives the same answers as the hand-built Parquet ----------------
def load_postgres(s):
    with connect(s, autocommit=True) as c:
        apply_schema(c)
        for eid, et, uid, sid, ts, page, dev, ctry in event_rows():
            c.execute("INSERT INTO events (event_id, event_type, user_id, session_id, ts, page, props) "
                      "VALUES (%s, %s, %s, %s, %s, %s, %s)",
                      (eid, et, uid, sid, ts.replace(tzinfo=timezone.utc), page, Jsonb({"device": dev, "country": ctry})))
        for sid, ver, score, at_ in PREDS:
            c.execute("INSERT INTO predictions (session_id, model_version, score, predicted_at) VALUES (%s, %s, %s, %s)",
                      (sid, ver, score, at_.replace(tzinfo=timezone.utc)))


def test_export_roundtrip_matches_expected_values(env, tmp_path):
    load_postgres(env)
    out = tmp_path / "pq"
    assert export(env, out) == {"events": 26, "predictions": 8}
    assert sorted(p.name for p in out.iterdir()) == ["events.parquet", "predictions.parquet"]  # no temp leftovers
    check_all(Analytics(out))
    assert export(env, out) == {"events": 26, "predictions": 8}  # re-export replaces the snapshot, no growth


def test_export_empty_database(env, tmp_path):
    with connect(env, autocommit=True) as c:
        apply_schema(c)
    assert export(env, tmp_path) == {"events": 0, "predictions": 0}
    assert Analytics(tmp_path).hourly_counts() == []
