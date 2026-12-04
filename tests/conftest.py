import sys
import uuid
from dataclasses import replace
from pathlib import Path

import pytest
from confluent_kafka.admin import AdminClient, NewTopic

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from common.config import Settings, load_dotenv  # noqa: E402
from common.db import connect  # noqa: E402

load_dotenv()


@pytest.fixture
def env(tmp_path):
    """Settings pointing at a throwaway database, topics and model path; skips if services are down."""
    s0, tag = Settings(), uuid.uuid4().hex[:8]
    s = replace(s0, pg_db=f"sf_test_{tag}", topic_raw=f"test.raw.{tag}", topic_dlq=f"test.dlq.{tag}",
                model_path=str(tmp_path / "model.joblib"), mlflow_uri="")  # tests opt in to a registry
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


def pytest_collection_modifyitems(items):
    for item in items:  # every test that needs the live services takes the `env` fixture
        if "env" in item.fixturenames:
            item.add_marker(pytest.mark.integration)
