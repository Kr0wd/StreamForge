import json
import uuid

import pytest

from common.schemas import parse_event


def ev(**over):
    d = {"event_id": str(uuid.uuid4()), "event_type": "product_view", "user_id": "u1",
         "session_id": "s1", "ts": "2026-01-01T00:00:00+00:00", "page": "/home"}
    d.update(over)
    return json.dumps(d)


def test_valid():
    e = parse_event(ev())
    assert e.event_type == "product_view" and e.props == {}


@pytest.mark.parametrize("over", [
    {"event_type": "bogus"}, {"event_id": "not-a-uuid"}, {"user_id": ""},
    {"extra": 1}, {"ts": "garbage"},
])
def test_invalid(over):
    with pytest.raises(ValueError):
        parse_event(ev(**over))


def test_naive_ts_rejected():
    with pytest.raises(ValueError):
        parse_event(ev(ts="2026-01-01T00:00:00"))


def test_malformed_json():
    with pytest.raises(ValueError):
        parse_event(b"{not json")
