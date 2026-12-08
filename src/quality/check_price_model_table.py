"""Run the BQ2 price-model verification on the current Gold tables without the full Gold verification.

Run: .\scripts\run_spark.ps1 src\quality\check_price_model_table.py
"""

from __future__ import annotations

import json
import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from src.common.spark_session import build_spark_session, ensure_gold_namespace
from src.gold.verify_price_model import verify_price_model


def main() -> None:
    spark = build_spark_session("CheckPriceModelTable")
    gold = ensure_gold_namespace(spark)
    checks, metrics = verify_price_model(spark, gold)
    print(json.dumps({"checks": checks, "metrics": metrics, "failed": sorted(name for name, ok in checks.items() if not ok)},
                     ensure_ascii=False, indent=2, default=str))
    spark.stop()
    raise SystemExit(0 if all(checks.values()) else 1)


if __name__ == "__main__":
    main()
