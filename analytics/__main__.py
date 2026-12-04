"""Usage (repo root):
  python -m analytics export [--out data/parquet]
  python -m analytics report [--dir data/parquet] [--start ISO] [--end ISO]
"""
import argparse
from datetime import datetime

from analytics.export import export
from analytics.queries import DIMENSIONS, Analytics
from common.config import Settings, load_dotenv


def show(title: str, rows: list[dict]) -> None:
    print(f"\n== {title}")
    for r in rows or [{"": "(no data)"}]:
        print("  " + "  ".join(f"{k}={v}" for k, v in r.items()))


def main() -> int:
    ap = argparse.ArgumentParser(description="Parquet export and DuckDB analytics")
    sub = ap.add_subparsers(dest="cmd", required=True)
    e = sub.add_parser("export")
    e.add_argument("--out", default="data/parquet")
    r = sub.add_parser("report")
    r.add_argument("--dir", default="data/parquet")
    r.add_argument("--start", type=datetime.fromisoformat, default=None, help="inclusive, ISO (naive = UTC)")
    r.add_argument("--end", type=datetime.fromisoformat, default=None, help="exclusive, ISO (naive = UTC)")
    a = ap.parse_args()
    load_dotenv()
    if a.cmd == "export":
        s = Settings()
        s.validate()
        print(export(s, a.out))
        return 0
    an = Analytics(a.dir)
    show("funnel", an.funnel(a.start, a.end))
    show("hourly events", an.hourly_counts(a.start, a.end))
    for dim in DIMENSIONS:
        show(f"conversion by {dim}", an.conversion_by(dim, a.start, a.end))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
