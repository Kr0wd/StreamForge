"""Session features for conversion prediction.

Prediction point: the moment a session has produced its PREDICTION_EVENTS-th event.
Leakage rule: features use ONLY those first events (ordered by ts, event_id). vectorize() slices
the prefix itself, so passing later events (e.g. the eventual purchase) cannot change the output.
Training and online inference both go through fetch_prefixes() + vectorize(), so they cannot drift.
"""
PREDICTION_EVENTS = 3
DEVICES = ["mobile", "desktop", "tablet"]
COUNTRIES = ["US", "GB", "DE", "FR", "IN", "BR"]
FEATURES = (["n_page_view", "n_product_view", "n_add_to_cart", "n_checkout",
             "distinct_pages", "elapsed_s", "price"]
            + [f"device_{d}" for d in DEVICES] + [f"country_{c}" for c in COUNTRIES])

PREFIX_SQL = """
SELECT session_id, event_type, ts, page, props FROM (
    SELECT session_id, event_type, ts, page, props,
           row_number() OVER (PARTITION BY session_id ORDER BY ts, event_id) AS rn
    FROM events {where}
) t WHERE rn <= %s ORDER BY session_id, rn
"""


def fetch_prefixes(conn, session_ids=None, skip_version=None) -> dict[str, list[tuple]]:
    """First PREDICTION_EVENTS events per session as (event_type, ts, page, props) tuples.

    session_ids: restrict to these sessions. skip_version: skip sessions already predicted by it.
    """
    where, params = [], []
    if session_ids is not None:
        where.append("session_id = ANY(%s)")
        params.append(list(session_ids))
    if skip_version is not None:
        where.append("NOT EXISTS (SELECT 1 FROM predictions p "
                     "WHERE p.session_id = events.session_id AND p.model_version = %s)")
        params.append(skip_version)
    sql = PREFIX_SQL.format(where=("WHERE " + " AND ".join(where)) if where else "")
    out: dict[str, list[tuple]] = {}
    for sid, et, ts, page, props in conn.execute(sql, params + [PREDICTION_EVENTS]):
        out.setdefault(sid, []).append((et, ts, page, props))
    return out


def vectorize(rows: list[tuple]) -> list[float] | None:
    """Feature vector in FEATURES order, or None if the session has not reached the prediction point."""
    if len(rows) < PREDICTION_EVENTS:
        return None
    rows = sorted(rows, key=lambda r: r[1])[:PREDICTION_EVENTS]  # stable: ties keep input order
    count = lambda t: float(sum(r[0] == t for r in rows))
    first = rows[0][3] or {}
    price = next((r[3]["price"] for r in rows if r[3] and "price" in r[3]), 0.0)
    return [count("page_view"), count("product_view"), count("add_to_cart"), count("checkout"),
            float(len({r[2] for r in rows})), (rows[-1][1] - rows[0][1]).total_seconds(), float(price),
            *[float(first.get("device") == d) for d in DEVICES],
            *[float(first.get("country") == c) for c in COUNTRIES]]
