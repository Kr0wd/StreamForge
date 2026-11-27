import json
from datetime import datetime, timedelta

import duckdb

from analytics.export import COLUMNS, sql_path
from monitoring.drift import bucket, check, main

T0 = datetime(2026, 1, 1)


def write_sessions(d, sessions):
    """sessions: [(device, country, n_events)] in start order -> events/predictions parquet."""
    con = duckdb.connect()
    for name in ("events", "predictions"):
        con.execute(f"CREATE TABLE {name} ({', '.join(f'{c} {t}' for c, t in COLUMNS[name].items())})")
    rows = [f"('{i}-{k}', 'page_view', 'u', 's{i:04d}', TIMESTAMP '{T0 + timedelta(minutes=i, seconds=k)}', '/', '{dev}', '{ctry}')"
            for i, (dev, ctry, n) in enumerate(sessions) for k in range(n)]  # literals we generate: one fast INSERT
    if rows:
        con.execute("INSERT INTO events VALUES " + ", ".join(rows))
    for name in ("events", "predictions"):
        con.execute(f"COPY {name} TO '{sql_path(d / (name + '.parquet'))}' (FORMAT parquet)")


def reference(n=300):  # 50/50 mobile/desktop, US/GB, 2-event sessions
    return [("mobile" if i % 2 else "desktop", "US" if i % 4 < 2 else "GB", 2) for i in range(n)]


def test_bucket():
    assert [bucket(n) for n in (1, 2, 3, 4, 5, 40)] == ["1", "2", "3-4", "3-4", "5+", "5+"]


def test_stable_traffic_is_ok(tmp_path):
    write_sessions(tmp_path, reference(400))
    r = check(tmp_path, current_sessions=100)
    assert (r["status"], r["n_reference"], r["n_current"]) == ("ok", 300, 100)
    assert max(r["psi"].values()) < 0.1


def test_shifted_traffic_is_drift_and_exit_code_is_1(tmp_path, capsys):
    write_sessions(tmp_path, reference(300) + [("mobile", "US", 5)] * 100)  # all-mobile, longer sessions
    r = check(tmp_path, current_sessions=100)
    assert r["status"] == "drift" and all(v > 0.25 for v in r["psi"].values())
    assert main(["--dir", str(tmp_path), "--current-sessions", "100"]) == 1
    assert json.loads(capsys.readouterr().out)["status"] == "drift"


def test_threshold_is_configurable(tmp_path):
    write_sessions(tmp_path, reference(300) + [("mobile", "US", 2)] * 100)
    assert check(tmp_path, 100, threshold=0.25)["status"] == "drift"
    assert check(tmp_path, 100, threshold=50)["status"] == "ok"


def test_insufficient_or_empty_data_is_reported_not_an_error(tmp_path, capsys):
    write_sessions(tmp_path, reference(60))  # 60 sessions, current window 50 -> only 10 reference
    assert check(tmp_path, current_sessions=50)["status"] == "insufficient_data"
    empty = tmp_path / "empty"
    empty.mkdir()
    write_sessions(empty, [])
    assert main(["--dir", str(empty)]) == 0
    assert json.loads(capsys.readouterr().out)["status"] == "insufficient_data"


def test_missing_values_are_handled(tmp_path):
    con = duckdb.connect()
    write_sessions(tmp_path, reference(400))
    con.execute(f"CREATE TABLE e AS SELECT * FROM '{sql_path(tmp_path / 'events.parquet')}'")
    con.execute("UPDATE e SET device = NULL, country = NULL WHERE session_id LIKE 's03%'")  # latest sessions
    con.execute(f"COPY e TO '{sql_path(tmp_path / 'events.parquet')}' (FORMAT parquet)")
    r = check(tmp_path, current_sessions=100)
    assert r["status"] == "drift" and r["psi"]["device"] > 0.25  # "unknown" is a new category
