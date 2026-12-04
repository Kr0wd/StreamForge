"""Usage (repo root): python -m processor [--once] [--batch-size 100]"""
import argparse

from common.config import Settings, load_dotenv
from processor.processor import Processor, reconcile


def main() -> int:
    a = argparse.ArgumentParser(description="Consume events.raw into Postgres")
    a.add_argument("--once", action="store_true", help="exit after catching up, then print reconciliation")
    a.add_argument("--batch-size", type=int, default=100)
    args = a.parse_args()
    load_dotenv()
    s = Settings()
    s.validate()  # fail fast, before any Kafka/Postgres connection
    p = Processor(s)
    print(f"inference: {p.model.version if p.model else 'disabled (no model at ' + s.model_path + ')'}")
    p.run(once=args.once, batch_size=args.batch_size)
    if args.once:
        r = reconcile(s)
        print(r)
        return 0 if r["ok"] else 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
