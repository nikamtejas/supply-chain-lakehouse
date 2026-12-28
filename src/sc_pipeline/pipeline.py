"""Run the pipeline end to end, or a single layer.

    python -m sc_pipeline.pipeline --layer all --source data/sample/shipments_sample.csv --local
"""
from __future__ import annotations

import argparse
import json
import logging
import os
from pathlib import Path

from sc_pipeline.bronze import ingest
from sc_pipeline.config import load_config
from sc_pipeline.gold import marts
from sc_pipeline.silver import transform
from sc_pipeline.spark import get_spark

log = logging.getLogger("sc_pipeline")


def main(argv: list[str] | None = None) -> list[dict]:
    parser = argparse.ArgumentParser()
    parser.add_argument("--layer", choices=["bronze", "silver", "gold", "all"], default="all")
    parser.add_argument("--source", help="override landing path for bronze")
    parser.add_argument("--local", action="store_true", help="write to ./lakehouse instead of ADLS")
    args = parser.parse_args(argv)

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    if args.local:
        os.environ.setdefault("SC_BASE_PATH", str(Path("lakehouse").resolve()))

    cfg = load_config()
    spark = get_spark()
    steps = ["bronze", "silver", "gold"] if args.layer == "all" else [args.layer]

    results = []
    for step in steps:
        if step == "bronze":
            res = ingest.run(spark, cfg, args.source)
        elif step == "silver":
            res = transform.run(spark, cfg)
        else:
            res = marts.run(spark, cfg)
        log.info("%s done: %s", step, json.dumps(res, default=str))
        results.append(res)
    return results


if __name__ == "__main__":
    main()
