import time
from collections import Counter
from itertools import islice

from common.config import Settings
from common.kafka import producer


def publish(gen, count: int, rate: float = 0, s: Settings | None = None) -> Counter:
    """Publish `count` messages from `gen` to s.topic_raw at `rate` msg/s (0 = unthrottled).

    Returns broker-confirmed 'delivered' and 'failed' counts.
    """
    s = s or Settings()
    p = producer(s)
    res: Counter = Counter()

    def on_delivery(err, _msg):
        res["failed" if err else "delivered"] += 1

    t0 = time.monotonic()
    for i, m in enumerate(islice(gen.messages(), count)):
        if rate > 0:
            time.sleep(max(0.0, t0 + i / rate - time.monotonic()))
        while True:
            try:
                p.produce(s.topic_raw, m.value, key=m.key, on_delivery=on_delivery)
                break
            except BufferError:  # local queue full: let delivery reports drain
                p.poll(0.5)
        p.poll(0)
    if p.flush(30):
        res["unflushed"] = p.flush(0)
    return res
