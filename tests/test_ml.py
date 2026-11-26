from datetime import datetime, timedelta, timezone

import numpy as np
import pytest

from common.db import connect
from ml.features import FEATURES, PREDICTION_EVENTS, fetch_prefixes, vectorize
from ml.inference import Model
from ml.train import fit_evaluate, train
from processor.processor import Processor
from simulator.generator import Generator
from simulator.publish import publish

T0 = datetime(2026, 1, 1, tzinfo=timezone.utc)
PROPS = {"device": "mobile", "country": "DE"}


def row(i, etype, page="/", props=None):
    return (etype, T0 + timedelta(seconds=10 * i), page, props if props is not None else PROPS)


PREFIX = [row(0, "page_view", "/"), row(1, "product_view", "/product/p1", {**PROPS, "price": 42.5}),
          row(2, "add_to_cart", "/cart", {**PROPS, "price": 42.5})]


# ---- unit: features ---------------------------------------------------------------------------
def test_vectorize_known_values():
    v = dict(zip(FEATURES, vectorize(PREFIX)))
    assert v["n_page_view"] == 1 and v["n_product_view"] == 1 and v["n_add_to_cart"] == 1
    assert v["n_checkout"] == 0 and v["distinct_pages"] == 3 and v["elapsed_s"] == 20 and v["price"] == 42.5
    assert v["device_mobile"] == 1 and v["device_desktop"] == 0 and v["country_DE"] == 1 and v["country_US"] == 0
    assert len(vectorize(PREFIX)) == len(FEATURES)


def test_no_leakage_later_events_cannot_change_features():
    later = [row(3, "checkout", "/checkout"), row(4, "purchase", "/order/confirmation", {**PROPS, "amount": 42.5})]
    assert vectorize(PREFIX + later) == vectorize(PREFIX)
    assert vectorize(list(reversed(PREFIX + later))) == vectorize(PREFIX)  # input order irrelevant
    assert not any("purchase" in f or "amount" in f for f in FEATURES)


def test_not_ready_before_prediction_point():
    assert vectorize(PREFIX[: PREDICTION_EVENTS - 1]) is None


def test_unknown_categories_encode_as_zeros():
    v = dict(zip(FEATURES, vectorize([row(i, "page_view", props={"device": "tv", "country": "ZZ"}) for i in range(3)])))
    assert sum(v[f] for f in FEATURES if f.startswith(("device_", "country_"))) == 0


# ---- unit: training ---------------------------------------------------------------------------
def synthetic(n=600, seed=0):
    rng = np.random.default_rng(seed)
    X = rng.normal(size=(n, len(FEATURES)))
    y = (X[:, 1] + 0.5 * rng.normal(size=n) > 0.8).astype(int)  # signal in feature 1 only
    return X, y, [T0 + timedelta(minutes=i) for i in range(n)]


def test_fit_evaluate_split_signal_and_reproducibility():
    X, y, t = synthetic()
    pipe, m = fit_evaluate(X, y, t, 0.25)
    assert (m["n_train"], m["n_test"]) == (450, 150)
    assert m["train_to"] < m["test_from"]  # temporal: train strictly earlier than test
    assert m["roc_auc"] > 0.8 and m["avg_precision"] > m["baseline_avg_precision"]
    assert m["log_loss"] < m["baseline_log_loss"]
    pipe2, m2 = fit_evaluate(X, y, t, 0.25)
    assert m == m2 and np.array_equal(pipe.predict_proba(X), pipe2.predict_proba(X))


def test_fit_evaluate_rejects_single_class():
    X, y, t = synthetic()
    with pytest.raises(ValueError, match="both classes"):
        fit_evaluate(X, np.zeros_like(y), t)


# ---- integration: simulator -> Kafka -> processor -> Postgres -> train -> online inference ------
def q(s, sql, *a):
    with connect(s) as c:
        return c.execute(sql, a).fetchall()


def test_train_then_online_inference(env):
    s = env
    publish(Generator(7, T0, dup_rate=0.02, malformed_rate=0.01), 8000, 0, s)
    Processor(s).run(once=True, batch_size=200)  # no model file yet: inference disabled
    assert Processor(s).model is None and q(s, "select count(*) from predictions") == [(0,)]

    info = train(s)
    assert Model.load(s.model_path).version == info["version"]
    assert q(s, "select count(*) from models where version = %s", info["version"]) == [(1,)]
    print("METRICS", {k: (round(v, 4) if isinstance(v, float) else v) for k, v in info.items()})
    assert info["roc_auc"] > 0.6 and info["avg_precision"] > info["baseline_avg_precision"]

    old = {r[0] for r in q(s, "select session_id from session_features")}
    publish(Generator(8, T0 + timedelta(days=30), dup_rate=0.02, malformed_rate=0.01), 1500, 0, s)
    p = Processor(s)
    assert p.model.version == info["version"]
    p.run(once=True, batch_size=100)

    eligible = {r[0] for r in q(s, "select session_id from session_features where event_count >= %s",
                                PREDICTION_EVENTS)} - old
    preds = q(s, "select session_id, model_version, score from predictions")
    assert eligible and {r[0] for r in preds} == eligible   # exactly the new, eligible sessions; none twice
    assert len(preds) == len(eligible)
    assert all(r[1] == info["version"] and 0 <= r[2] <= 1 for r in preds)

    # online scores equal an offline recompute from stored events (train/serve consistency)
    with connect(s) as c:
        pre = fetch_prefixes(c, [r[0] for r in preds])
    offline = p.model.pipeline.predict_proba(np.array([vectorize(pre[r[0]]) for r in preds]))[:, 1]
    assert np.allclose(offline, [r[2] for r in preds])

    # reprocessing is a no-op: no new predictions
    Processor(s).run(once=True)
    assert q(s, "select count(*) from predictions") == [(len(preds),)]
