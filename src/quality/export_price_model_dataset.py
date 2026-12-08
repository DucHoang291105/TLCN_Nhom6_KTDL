from __future__ import annotations

import csv
import json
import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from src.gold.gold_common import FLAG_COLUMNS

OUTPUT_FILE = PROJECT_ROOT / "outputs/exports/price_model_dataset.csv"

COLUMNS = [
    "source_id", "source", "model_category", "property_category_key", "province_name", "district_name", "location_key",
    "location_level", "ward", "distance_to_center_km", "area", "rooms", "price", "price_per_m2", "area_band_key",
    "room_band_key", *FLAG_COLUMNS, "title", "scraped_at", "first_seen_date", "last_seen_date", "observation_count",
    "split", "is_outlier_trimmed", "predicted_price_per_m2", "model_price_per_m2", "baseline_price_per_m2", "residual_pct",
]


def main() -> None:
    from pyspark.sql import functions as F

    from src.common.spark_session import build_spark_session, ensure_gold_namespace, ensure_silver_namespace

    spark = build_spark_session("ExportPriceModelDataset")
    gold, silver = ensure_gold_namespace(spark), ensure_silver_namespace(spark)

    listings = spark.table(f"{gold}.fact_listing").filter("is_dup_representative")
    sources = spark.table(f"{gold}.dim_source").select("source_key", "source")
    categories = spark.table(f"{gold}.dim_property_category").select("property_category_key", "model_category")
    locations = spark.table(f"{gold}.dim_location").select(
        "location_key", "province_name", "district_name", F.col("location_level").alias("location_level")
    )
    wards = spark.table(f"{silver}.listing_location").select("source_id", "ward")
    lifecycle = spark.table(f"{gold}.fact_listing_lifecycle").select(
        "source_id", "first_seen_date", "last_seen_date", "observation_count"
    )
    model = spark.table(f"{gold}.fact_listing_price_model").select(
        "source_id", "split", "is_outlier_trimmed", "predicted_price_per_m2", "model_price_per_m2",
        "baseline_price_per_m2", "residual_pct",
    )

    joined = (
        listings.join(F.broadcast(sources), "source_key", "left")
        .join(F.broadcast(categories), "property_category_key", "left")
        .join(F.broadcast(locations), "location_key", "left")
        .join(wards, "source_id", "left")
        .join(lifecycle, "source_id", "left")
        .join(model, "source_id", "left")
        .select(*COLUMNS)
        .orderBy("source_id")
    )

    OUTPUT_FILE.parent.mkdir(parents=True, exist_ok=True)
    rows_written = 0
    with OUTPUT_FILE.open("w", encoding="utf-8-sig", newline="") as handle:
        writer = csv.writer(handle)
        writer.writerow(COLUMNS)
        for row in joined.toLocalIterator():
            writer.writerow(["" if value is None else value for value in row])
            rows_written += 1

    in_model = joined.filter(F.col("split").isNotNull()).count()
    by_split = {str(r["split"]): r["count"] for r in joined.groupBy("split").count().collect()}
    first_seen = joined.agg(F.min("first_seen_date").alias("first"), F.max("first_seen_date").alias("last")).first()
    by_first_seen = {str(r["first_seen_date"]): r["count"] for r in joined.groupBy("first_seen_date").count().orderBy("first_seen_date").collect()}

    summary = {
        "output_file": str(OUTPUT_FILE.relative_to(PROJECT_ROOT)).replace("\\", "/"),
        "rows_written": rows_written,
        "rows_with_price_model": in_model,
        "rows_by_split": by_split,
        "first_seen_range": {"first": str(first_seen["first"]), "last": str(first_seen["last"])},
        "rows_by_first_seen_date": by_first_seen,
    }
    print(json.dumps(summary, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
