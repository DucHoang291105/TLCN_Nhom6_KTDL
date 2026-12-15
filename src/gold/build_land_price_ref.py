"""Build Gold Iceberg reference table for HCM City 2026 Land Price Table (NQ 87/2025/NQ-HĐND)."""

from __future__ import annotations

import csv
import json
import sys
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from src.gold.land_price_rules import LAND_PRICE_RESOLUTION, normalize_vn_key

CSV_PATH = ROOT / "config/land_price_hcm_2026.csv"
TABLE_SCHEMA = (
    "land_price_row_id INT, appendix STRING, zone_group STRING, ward_name STRING, "
    "ward_name_norm STRING, stt INT, street_name STRING, street_name_norm STRING, "
    "segment_from STRING, segment_to STRING, residential_price_vnd_m2 BIGINT, "
    "commercial_price_vnd_m2 BIGINT, industrial_price_vnd_m2 BIGINT, "
    "cong_bao_issue STRING, source_pdf STRING, page_number INT"
)


def load_land_price_rows(csv_path: Path = CSV_PATH) -> list[tuple]:
    if not csv_path.is_file():
        raise FileNotFoundError(f"Missing land price reference CSV: {csv_path}")
    rows: list[tuple] = []
    with csv_path.open(encoding="utf-8-sig", newline="") as fh:
        for raw in csv.DictReader(fh):
            ward = (raw.get("ward_name") or "").strip()
            street = (raw.get("street_name") or "").strip()
            res = int(raw["residential_price_vnd_m2"]) if (raw.get("residential_price_vnd_m2") or "").strip() else None
            com = int(raw["commercial_price_vnd_m2"]) if (raw.get("commercial_price_vnd_m2") or "").strip() else None
            ind = int(raw["industrial_price_vnd_m2"]) if (raw.get("industrial_price_vnd_m2") or "").strip() else None
            stt = int(raw["stt"]) if (raw.get("stt") or "").strip() else None
            rows.append(
                (
                    int(raw["land_price_row_id"]),
                    (raw.get("appendix") or "").strip(),
                    (raw.get("zone_group") or "").strip(),
                    ward,
                    normalize_vn_key(ward),
                    stt,
                    street,
                    normalize_vn_key(street),
                    (raw.get("segment_from") or "").strip(),
                    (raw.get("segment_to") or "").strip(),
                    res,
                    com,
                    ind,
                    (raw.get("cong_bao_issue") or "").strip(),
                    (raw.get("source_pdf") or "").strip(),
                    int(raw["page_number"]),
                )
            )
    return rows


def main() -> None:
    from pyspark.sql import functions as F

    from src.common.atomic_io import write_json_atomic
    from src.common.spark_session import build_spark_session, ensure_gold_namespace, write_iceberg_table

    spark = build_spark_session("GoldLandPriceRef")
    try:
        gold = ensure_gold_namespace(spark)
        rows = load_land_price_rows(CSV_PATH)
        df = spark.createDataFrame(rows, schema=TABLE_SCHEMA)
        write_iceberg_table(df, f"{gold}.dim_land_price_hcm_2026")

        stats = df.filter("residential_price_vnd_m2 IS NOT NULL").agg(
            F.count("*").alias("residential_rows"),
            F.min("residential_price_vnd_m2").alias("min_vnd_m2"),
            F.percentile_approx("residential_price_vnd_m2", 0.5).alias("median_vnd_m2"),
            F.max("residential_price_vnd_m2").alias("max_vnd_m2"),
        ).first()
        appendix_counts = Counter(r[1] for r in rows)
        summary = {
            "generated_at": datetime.now(timezone.utc).isoformat(),
            "resolution": LAND_PRICE_RESOLUTION,
            "table": f"{gold}.dim_land_price_hcm_2026",
            "total_rows": len(rows),
            "unique_wards": len({r[3] for r in rows}),
            "rows_by_appendix": dict(sorted(appendix_counts.items())),
            "residential_rows": int(stats["residential_rows"]),
            "residential_min_vnd_m2": int(stats["min_vnd_m2"]),
            "residential_median_vnd_m2": int(stats["median_vnd_m2"]),
            "residential_max_vnd_m2": int(stats["max_vnd_m2"]),
        }
        for out_dir in (ROOT / "outputs/validation", ROOT / "docs/validation"):
            write_json_atomic(out_dir / "gold_land_price_ref_summary.json", summary)
        print(json.dumps(summary, ensure_ascii=False, indent=2))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
