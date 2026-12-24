from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "streaming"))

from bronze_silver_pipeline import build_spark  # noqa: E402


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--paths", required=True, help="Comma-separated Delta paths")
    parser.add_argument("--sample", type=int, default=0)
    args = parser.parse_args()

    spark = build_spark("ColdGuard-Delta-Stats", 1)
    out = {}
    for raw in args.paths.split(","):
        path = raw.strip()
        if not path:
            continue
        delta_log = Path(path) / "_delta_log"
        if not delta_log.exists():
            out[path] = {"exists": False}
            continue
        df = spark.read.format("delta").load(path)
        count = df.count()
        entry = {
            "exists": True,
            "count": count,
            "schema": [(f.name, f.dataType.simpleString()) for f in df.schema.fields],
        }
        if args.sample > 0:
            entry["sample"] = [row.asDict(recursive=True) for row in df.limit(args.sample).collect()]
        out[path] = entry
    print("DELTA_STATS " + json.dumps(out, sort_keys=True, default=str))
    spark.stop()


if __name__ == "__main__":
    main()
