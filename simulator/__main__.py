"""Usage (repo root): python -m simulator --count 1000 --rate 100 --seed 42 [--drift]"""
import argparse
import random
from datetime import datetime

from common.config import Settings, load_dotenv
from simulator.generator import Generator
from simulator.publish import publish


def main() -> int:
    a = argparse.ArgumentParser(description="Publish simulated website events to Kafka")
    a.add_argument("--count", type=int, default=1000, help="total messages to publish")
    a.add_argument("--rate", type=float, default=100, help="messages/second (0 = unthrottled)")
    a.add_argument("--dup-rate", type=float, default=0.02)
    a.add_argument("--malformed-rate", type=float, default=0.01)
    a.add_argument("--seed", type=int, default=None, help="default: random (printed)")
    a.add_argument("--start", type=datetime.fromisoformat, default=None,
                   help="ISO start time with tz (default: now); fix it for fully reproducible output")
    a.add_argument("--drift", action="store_true", help="shift funnel/device/price distributions")
    args = a.parse_args()

    load_dotenv()
    seed = args.seed if args.seed is not None else random.randrange(2**32)
    gen = Generator(seed, args.start, args.dup_rate, args.malformed_rate, args.drift)
    res = publish(gen, args.count, args.rate, Settings())
    print(f"seed={seed} drift={args.drift} generated={dict(gen.stats)} broker={dict(res)}")
    return 0 if res["delivered"] == args.count else 1


if __name__ == "__main__":
    raise SystemExit(main())
