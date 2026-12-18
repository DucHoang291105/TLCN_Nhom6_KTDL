"""Distribution of asking price / HCM 2026 state land price and proposed Channel 2 thresholds.

Run: .\scripts\run_spark.ps1 src\quality\land_price_ratio_study.py
Write the threshold file: .\scripts\run_spark.ps1 src\quality\land_price_ratio_study.py --write-thresholds
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from src.common.spark_session import build_spark_session, ensure_gold_namespace, ensure_silver_namespace
from src.gold.land_price_rules import ELIGIBLE_CATEGORIES, normalize_vn_key

REPORT_PATH = PROJECT_ROOT / "docs/validation/land_price_ratio_study.json"
THRESHOLDS_PATH = PROJECT_ROOT / "config/land_price_thresholds.json"
QUANTILES = [0.01, 0.05, 0.25, 0.5, 0.75, 0.95, 0.99]
QUANTILE_NAMES = ["p1", "p5", "p25", "p50", "p75", "p95", "p99"]
OUTER_DISTRICTS = frozenset({"cu chi", "hoc mon", "binh chanh", "nha be", "can gio"})
INNER_DISTRICTS = frozenset({
    "1", "3", "4", "5", "6", "7", "8", "10", "11", "12", "binh thanh", "go vap", "phu nhuan",
    "tan binh", "tan phu", "binh tan", "thu duc",
})
SAMPLE_PER_FLAG = 10
SAMPLE_FLAGS = ("BELOW_STATE_PRICE", "LOW_OUTLIER", "HIGH_OUTLIER")


def region_of(district):
    key = normalize_vn_key(district)
    if key in OUTER_DISTRICTS:
        return "NGOAI_THANH"
    if key in INNER_DISTRICTS:
        return "NOI_THANH"
    return "KHAC"


def quantile_dict(values):
    return {name: (round(float(v), 4) if v is not None else None) for name, v in zip(QUANTILE_NAMES, values or [])}


def main() -> None:
    from pyspark.sql import functions as F

    parser = argparse.ArgumentParser()
    parser.add_argument("--write-thresholds", action="store_true")
    args = parser.parse_args()

    spark = build_spark_session("LandPriceRatioStudy")
    try:
        gold = ensure_gold_namespace(spark)
        silver = ensure_silver_namespace(spark)
        check = spark.table(f"{gold}.fact_listing_check")
        category = spark.table(f"{gold}.dim_property_category").select("property_category_key", "model_category")
        feature = spark.table(f"{silver}.listing_feature").select("source_id", "title_has_frontage")
        region_udf = F.udf(region_of, "string")
        base = (
            check.join(category, "property_category_key", "left")
            .join(feature, "source_id", "left")
            .withColumn("region", region_udf("district_name_model"))
            .filter(F.col("model_category").isin(*sorted(ELIGIBLE_CATEGORIES)))
        ).cache()
        has_ratio = base.filter("land_price_ratio IS NOT NULL AND land_price_ratio > 0").cache()

        scope = {
            "eligible_category_rows": base.count(),
            "rows_with_ratio": has_ratio.count(),
            "by_category": {
                row["model_category"]: {"rows": int(row["rows"]), "with_ratio": int(row["with_ratio"])}
                for row in base.groupBy("model_category").agg(
                    F.count("*").alias("rows"),
                    F.sum(F.when(F.col("land_price_ratio") > 0, 1).otherwise(0)).alias("with_ratio"),
                ).collect()
            },
            "by_match_level": {
                str(row["land_ref_level"]): int(row["n"])
                for row in base.groupBy("land_ref_level").agg(F.count("*").alias("n")).collect()
            },
        }

        def summarize(frame, keys):
            rows = frame.groupBy(*keys).agg(
                F.count("*").alias("n"),
                F.percentile_approx("land_price_ratio", QUANTILES, 100000).alias("q"),
                F.avg((F.col("land_price_ratio") < 1).cast("double")).alias("share_below_1"),
            ).collect()
            out = {}
            for row in rows:
                name = "|".join(str(row[k]) for k in keys)
                out[name] = {"n": int(row["n"]), "share_below_1": round(float(row["share_below_1"]), 4),
                             **quantile_dict(row["q"])}
            return dict(sorted(out.items()))

        distribution = {
            "by_category": summarize(has_ratio, ["model_category"]),
            "by_category_and_region": summarize(has_ratio, ["model_category", "region"]),
            "by_category_and_match_level": summarize(has_ratio, ["model_category", "land_ref_level"]),
        }
        frontage = summarize(
            has_ratio.withColumn("frontage_title", F.coalesce(F.col("title_has_frontage").cast("string"), F.lit("null"))),
            ["model_category", "frontage_title"],
        )

        precise = has_ratio.filter(F.col("land_ref_level").isin("DUONG", "PHUONG"))
        proposal = {}
        for row in precise.groupBy("model_category").agg(
            F.count("*").alias("n"),
            F.percentile_approx("land_price_ratio", [0.05, 0.95], 100000).alias("q"),
        ).collect():
            proposal[row["model_category"]] = {"p5": round(float(row["q"][0]), 4), "p95": round(float(row["q"][1]), 4)}
        proposal_rows = {row["model_category"]: int(row["n"]) for row in precise.groupBy("model_category").agg(F.count("*").alias("n")).collect()}

        cross = {}
        if "price_position" in base.columns:
            for row in has_ratio.filter("land_price_flag IS NOT NULL").groupBy("price_position", "land_price_flag").agg(F.count("*").alias("n")).collect():
                cross[f"{row['price_position']}|{row['land_price_flag']}"] = int(row["n"])
        residual = {}
        if "model_residual_pct" in base.columns:
            for row in has_ratio.filter("land_price_flag IS NOT NULL AND model_residual_pct IS NOT NULL").groupBy("land_price_flag").agg(
                F.count("*").alias("n"), F.avg("model_residual_pct").alias("mean"),
                F.percentile_approx("model_residual_pct", 0.5, 100000).alias("median"),
            ).collect():
                residual[row["land_price_flag"]] = {"n": int(row["n"]), "mean": round(float(row["mean"]), 4), "median": round(float(row["median"]), 4)}
        flag_counts = {str(row["land_price_flag"]): int(row["n"]) for row in has_ratio.groupBy("land_price_flag").agg(F.count("*").alias("n")).collect()}

        sample_columns = [c for c in ("source_id", "ad_url", "title", "model_category", "district_name_model", "ward",
                                      "price_per_m2", "land_ref_price_per_m2", "land_ref_level", "land_price_ratio",
                                      "land_price_flag") if c in base.columns]
        sample = []
        for flag in SAMPLE_FLAGS:
            picked = (has_ratio.filter(F.col("land_price_flag") == flag)
                      .orderBy(F.xxhash64(F.lit(42), F.col("source_id")))
                      .select(*sample_columns).limit(SAMPLE_PER_FLAG).collect())
            sample.extend({c: (None if row[c] is None else (round(row[c], 4) if isinstance(row[c], float) else row[c])) for c in sample_columns} for row in picked)

        report = {
            "scope": scope,
            "distribution": distribution,
            "by_frontage_in_title": frontage,
            "proposed_thresholds_from_street_and_ward_matches": proposal,
            "proposed_thresholds_rows": proposal_rows,
            "flag_counts_with_current_thresholds": flag_counts,
            "cross_price_position_by_land_flag": dict(sorted(cross.items())),
            "model_residual_by_land_flag": residual,
            "manual_check_sample": sample,
            "note": "ratio = asking price per m2 / median residential land price per m2 at the matched level; thresholds use DUONG and PHUONG matches only",
        }
        REPORT_PATH.write_text(json.dumps(report, ensure_ascii=False, indent=2, sort_keys=True) + "\n", encoding="utf-8")
        if args.write_thresholds:
            THRESHOLDS_PATH.write_text(json.dumps({"thresholds": proposal}, ensure_ascii=False, indent=2, sort_keys=True) + "\n", encoding="utf-8")
        print(json.dumps({k: report[k] for k in ("scope", "proposed_thresholds_from_street_and_ward_matches", "flag_counts_with_current_thresholds")},
                         ensure_ascii=False, indent=2))
        print(json.dumps(distribution["by_category"], ensure_ascii=False, indent=2))
        print(json.dumps(distribution["by_category_and_region"], ensure_ascii=False, indent=2))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
