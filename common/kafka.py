from confluent_kafka import Consumer, Producer
from confluent_kafka.admin import AdminClient

from common.config import Settings


def producer(s: Settings | None = None) -> Producer:
    return Producer({"bootstrap.servers": (s or Settings()).kafka_bootstrap, "enable.idempotence": True})


def consumer(group: str, s: Settings | None = None) -> Consumer:
    return Consumer({"bootstrap.servers": (s or Settings()).kafka_bootstrap, "group.id": group,
                     "auto.offset.reset": "earliest", "enable.auto.commit": False})


def list_topics(s: Settings | None = None, timeout: float = 10) -> set[str]:
    return set(AdminClient({"bootstrap.servers": (s or Settings()).kafka_bootstrap})
               .list_topics(timeout=timeout).topics)
