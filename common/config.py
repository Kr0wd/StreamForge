import os
from dataclasses import dataclass, field


def _env(name: str, default: str | None = None) -> str:
    v = os.environ.get(name, default)
    if v is None:
        raise RuntimeError(f"missing required env var {name}")
    return v


@dataclass(frozen=True)
class Settings:
    pg_user: str = field(default_factory=lambda: _env("POSTGRES_USER"))
    pg_password: str = field(default_factory=lambda: _env("POSTGRES_PASSWORD"))
    pg_db: str = field(default_factory=lambda: _env("POSTGRES_DB"))
    pg_host: str = field(default_factory=lambda: _env("POSTGRES_HOST", "localhost"))
    pg_port: int = field(default_factory=lambda: int(_env("POSTGRES_PORT", "5432")))
    kafka_bootstrap: str = field(default_factory=lambda: _env("KAFKA_BOOTSTRAP", "localhost:9092"))
    topic_raw: str = field(default_factory=lambda: _env("TOPIC_RAW", "events.raw"))
    topic_dlq: str = field(default_factory=lambda: _env("TOPIC_DLQ", "events.dlq"))
    model_path: str = field(default_factory=lambda: _env("MODEL_PATH", "models/model.joblib"))
    mlflow_uri: str = field(default_factory=lambda: _env("MLFLOW_TRACKING_URI", ""))  # "" = registry disabled

    def problems(self) -> list[str]:
        """Config errors worth refusing to start for (placeholder secrets, malformed endpoints)."""
        out = []
        if self.pg_password in ("", "change_me"):
            out.append("POSTGRES_PASSWORD is empty or still the 'change_me' placeholder")
        if not 0 < self.pg_port < 65536:
            out.append(f"POSTGRES_PORT out of range: {self.pg_port}")
        if ":" not in self.kafka_bootstrap:
            out.append(f"KAFKA_BOOTSTRAP must be host:port, got {self.kafka_bootstrap!r}")
        if self.mlflow_uri and not self.mlflow_uri.startswith(("http://", "https://", "file:")):
            out.append(f"MLFLOW_TRACKING_URI must be http(s):// or file:, got {self.mlflow_uri!r}")
        return out

    def validate(self) -> None:
        if (p := self.problems()):
            raise RuntimeError("invalid configuration: " + "; ".join(p))

    @property
    def pg_dsn(self) -> str:
        return (f"host={self.pg_host} port={self.pg_port} dbname={self.pg_db} "
                f"user={self.pg_user} password={self.pg_password}")


def load_dotenv(path: str = ".env") -> None:
    """Minimal .env loader; real environment variables win."""
    if not os.path.exists(path):
        return
    with open(path, encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if line and not line.startswith("#") and "=" in line:
                k, v = line.split("=", 1)
                os.environ.setdefault(k.strip(), v.strip())
