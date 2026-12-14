"""BQ4 scores: the chance that the asking price of a listing on the last crawl is cut within HORIZON_DAYS days.

``gold.fact_reprice_score``: one row per listing of the last crawl of each site (the grain of
``fact_listing_snapshot`` on that date), with the model's probability, the rank among the scored listings
(0–100), the level (1 = high: top 20%, 2 = medium: next 30%, 3 = low), the rank of a typical listing of the
same site, and how far each group of inputs moves the rank (EXPLAIN in reprice_rules.py).

The scores come from src/quality/bq4_reprice_model.py (scikit-learn, in the Airflow worker). Before loading,
this job checks that they belong to this build: the model report is PASS, it read the export of the current
``fact_listing_snapshot`` (same SHA-256 as recorded by build_reprice_snapshot.py, same rows, same last date), and
the scores file has the SHA-256 the model recorded.
"""

from __future__ import annotations

import csv
import json
import sys
from datetime import datetime, timezone
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from src.common.atomic_io import file_sha256
from src.gold import reprice_rules as R
from src.gold.gold_common import write_summary

GROUPS = list(R.EXPLAIN)
SCORE_COLUMNS = ["source_id", "snapshot_date", "model_name", "cut_probability", "rank_pct", "typical_rank_pct", "reprice_level",
                 "level_label", *[f"contrib_{g}" for g in GROUPS]]


def read_scores(path: Path) -> list[tuple]:
    rows = []
    with path.open(encoding="utf-8", newline="") as handle:
        for r in csv.DictReader(handle):
            rows.append((r["source_id"], r["snapshot_date"], r["model_name"], float(r["cut_probability"]), float(r["rank_pct"]),
                         int(r["typical_rank_pct"]), int(r["reprice_level"]), r["level_label"],
                         *[int(r[f"contrib_{g}"]) for g in GROUPS]))
    return rows


def score_frame(spark, snapshots, rows: list[tuple], built_at: datetime):
    """The rows of fact_reprice_score (not written): the scores with the keys of their snapshot."""
    from pyspark.sql import functions as F
    from pyspark.sql import types as T

    schema = T.StructType([
        T.StructField("source_id", T.StringType(), False), T.StructField("snapshot_date", T.StringType(), False),
        T.StructField("model_name", T.StringType(), False), T.StructField("cut_probability", T.DoubleType(), False),
        T.StructField("rank_pct", T.DoubleType(), False), T.StructField("typical_rank_pct", T.IntegerType(), False),
        T.StructField("reprice_level", T.IntegerType(), False), T.StructField("level_label", T.StringType(), False),
        *[T.StructField(f"contrib_{g}", T.IntegerType(), False) for g in GROUPS],
    ])
    scores = spark.createDataFrame(rows, schema).withColumn("snapshot_date", F.to_date("snapshot_date"))
    keys = snapshots.select("source_id", "snapshot_date", "date_key", "source_key", "location_key", "property_category_key", "area_band_key")
    return (
        scores.join(keys, ["source_id", "snapshot_date"], "inner")
        .select("source_id", "snapshot_date", "date_key", "source_key", "location_key", "property_category_key", "area_band_key",
                *SCORE_COLUMNS[2:], F.lit(built_at).alias("score_built_at"))
    )


def main() -> None:
    from pyspark.sql import functions as F

    from src.common.spark_session import build_spark_session, ensure_gold_namespace, write_iceberg_table

    spark = build_spark_session("GoldRepriceScore")
    gold = ensure_gold_namespace(spark)
    started_at = datetime.now(timezone.utc)

    report = json.loads((PROJECT_ROOT / R.MODEL_REPORT).read_text(encoding="utf-8"))
    snapshot_summary = json.loads((PROJECT_ROOT / "docs/validation" / R.SNAPSHOT_SUMMARY).read_text(encoding="utf-8"))
    snapshots = spark.table(f"{gold}.fact_listing_snapshot")
    stats = snapshots.agg(F.count("*").alias("rows"), F.max("snapshot_date").alias("last")).first()
    export_sha = file_sha256(PROJECT_ROOT / R.SNAPSHOT_EXPORT)
    scores_path = PROJECT_ROOT / R.SCORES_EXPORT
    checks = {
        "model_report_pass": report.get("status") == "PASS",
        "model_read_current_snapshot_export": (report.get("input", {}).get("sha256") == export_sha == snapshot_summary["export"]["sha256"]
                                               and report["input"]["rows"] == int(stats["rows"])
                                               and report["input"]["max_snapshot_date"] == str(stats["last"])),
        "scores_file_unchanged": file_sha256(scores_path) == report.get("scores_file", {}).get("sha256"),
    }
    if not all(checks.values()):
        spark.stop()
        raise RuntimeError("BQ4 scores do not belong to this build: " + ", ".join(k for k, v in checks.items() if not v))

    rows = read_scores(scores_path)
    write_iceberg_table(score_frame(spark, snapshots, rows, started_at), f"{gold}.fact_reprice_score")
    written = spark.table(f"{gold}.fact_reprice_score")
    count = written.count()
    checks["every_score_matches_a_snapshot"] = count == len(rows) == report["scores_file"]["rows"]
    summary = {
        "started_at": started_at.isoformat(),
        "finished_at": datetime.now(timezone.utc).isoformat(),
        "model_name": report.get("chosen_model"),
        "mean_roc_auc": report.get("mean_roc_auc", {}).get(report.get("chosen_model")),
        "rows": count,
        "crawl_dates": sorted(str(r["snapshot_date"]) for r in written.select("snapshot_date").distinct().collect()),
        "by_level": {str(r["level_label"]): int(r["count"]) for r in written.groupBy("level_label").count().orderBy("level_label").collect()},
        "inputs": {"snapshot_export_sha256": export_sha, "scores_sha256": report["scores_file"]["sha256"]},
        "checks": checks,
        "status": "PASS" if all(checks.values()) else "FAIL",
    }
    write_summary("gold_reprice_score_summary.json", summary)
    spark.stop()
    if summary["status"] != "PASS":
        raise RuntimeError("Reprice score checks failed: " + ", ".join(k for k, v in checks.items() if not v))


if __name__ == "__main__":
    main()
