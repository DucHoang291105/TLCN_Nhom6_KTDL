from __future__ import annotations

import math
import random
import re
import sys
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path
from statistics import median
from typing import Any

PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from src.gold.gold_common import write_summary

ACCENTED_PATTERNS = {
    "cat_lo": re.compile(r"cắt\s+lỗ"),
    "ban_gap": re.compile(r"bán\s+gấp"),
    "ngop": re.compile(r"\bng[ộợ]p\b"),
    "can_tien": re.compile(r"kẹt\s+tiền|cần\s+tiền|cần\s+vốn"),
    "ban_nhanh": re.compile(r"bán\s+nhanh|bán\s+lẹ"),
}
PLAIN_PATTERNS = {
    "cat_lo": re.compile(r"\bcat\s+lo\b"),
    "ban_gap": re.compile(r"\bban\s+gap\b"),
    "ngop": re.compile(r"\bngop\b"),
    "can_tien": re.compile(r"\bket\s+tien\b|\bcan\s+tien\b(?!\s+nghi)|\bcan\s+von\b"),
    "ban_nhanh": re.compile(r"\bban\s+nhanh\b|\bban\s+le\b"),
}
PRIMARY_CLAIMS = ("cat_lo", "ban_gap", "ngop")
SECONDARY_CLAIMS = ("can_tien", "ban_nhanh")
REPORTED_GROUPS = (*PRIMARY_CLAIMS, "any_primary", *SECONDARY_CLAIMS)
ASSESSED_POSITIONS = ("duoi_p25", "p25_p75", "tren_p75")
MIN_STRATUM_ROWS = 30
SAMPLE_SEED = 20261206
SAMPLE_SIZE = 40
Z95 = 1.96


def claim_flags(title: str | None) -> dict[str, bool]:
    text = (title or "").lower()
    plain_only = text.isascii()
    flags = {
        name: bool(ACCENTED_PATTERNS[name].search(text) or (plain_only and PLAIN_PATTERNS[name].search(text)))
        for name in ACCENTED_PATTERNS
    }
    flags["any_primary"] = any(flags[name] for name in PRIMARY_CLAIMS)
    flags["any_claim"] = flags["any_primary"] or any(flags[name] for name in SECONDARY_CLAIMS)
    return flags


def wilson_interval(successes: int, total: int) -> tuple[float, float]:
    if total == 0:
        return (math.nan, math.nan)
    p = successes / total
    denominator = 1 + Z95 ** 2 / total
    centre = (p + Z95 ** 2 / (2 * total)) / denominator
    half = Z95 * math.sqrt(p * (1 - p) / total + Z95 ** 2 / (4 * total ** 2)) / denominator
    return (centre - half, centre + half)


def share_difference(k1: int, n1: int, k2: int, n2: int) -> dict[str, Any]:
    if n1 == 0 or n2 == 0:
        return {"difference": None, "ci95": None}
    p1, p2 = k1 / n1, k2 / n2
    l1, u1 = wilson_interval(k1, n1)
    l2, u2 = wilson_interval(k2, n2)
    low = (p1 - p2) - math.sqrt((p1 - l1) ** 2 + (u2 - p2) ** 2)
    high = (p1 - p2) + math.sqrt((u1 - p1) ** 2 + (p2 - l2) ** 2)
    return {"difference": round(p1 - p2, 6), "ci95": [round(low, 6), round(high, 6)]}


def mean_difference(first: list[float], second: list[float]) -> dict[str, Any]:
    if len(first) < 2 or len(second) < 2:
        return {"difference": None, "ci95": None}
    mean_a, mean_b = sum(first) / len(first), sum(second) / len(second)
    var_a = sum((v - mean_a) ** 2 for v in first) / (len(first) - 1)
    var_b = sum((v - mean_b) ** 2 for v in second) / (len(second) - 1)
    error = math.sqrt(var_a / len(first) + var_b / len(second))
    difference = mean_a - mean_b
    return {"difference": round(difference, 6), "ci95": [round(difference - Z95 * error, 6), round(difference + Z95 * error, 6)]}


def position_shares(rows: list[dict[str, Any]]) -> dict[str, Any]:
    n = len(rows)
    below = sum(1 for row in rows if row["position"] == "duoi_p25")
    above = sum(1 for row in rows if row["position"] == "tren_p75")
    ratios = [row["price_ratio"] for row in rows]
    return {
        "n": n,
        "below_p25": below,
        "above_p75": above,
        "share_below_p25": round(below / n, 6) if n else None,
        "share_above_p75": round(above / n, 6) if n else None,
        "median_price_ratio": round(median(ratios), 6) if ratios else None,
    }


def expected_below_share(claim_rows: list[dict[str, Any]], clean_rows: list[dict[str, Any]]) -> dict[str, Any]:
    clean_by_category: dict[Any, list[int]] = defaultdict(lambda: [0, 0])
    for row in clean_rows:
        counts = clean_by_category[row["category"]]
        counts[0] += int(row["position"] == "duoi_p25")
        counts[1] += 1
    claim_by_category: dict[Any, int] = defaultdict(int)
    for row in claim_rows:
        claim_by_category[row["category"]] += 1
    covered = 0
    expected = 0.0
    for category, count in claim_by_category.items():
        below, total = clean_by_category.get(category, (0, 0))
        if total >= MIN_STRATUM_ROWS:
            covered += count
            expected += count * below / total
    if covered == 0:
        return {"covered_claim_rows": 0, "expected_share_below_p25": None}
    observed = sum(1 for row in claim_rows if row["position"] == "duoi_p25" and clean_by_category.get(row["category"], (0, 0))[1] >= MIN_STRATUM_ROWS)
    return {
        "covered_claim_rows": covered,
        "observed_share_below_p25": round(observed / covered, 6),
        "expected_share_below_p25": round(expected / covered, 6),
        "observed_minus_expected": round(observed / covered - expected / covered, 6),
    }


def group_comparison(claim_rows: list[dict[str, Any]], clean_rows: list[dict[str, Any]]) -> dict[str, Any]:
    claim, clean = position_shares(claim_rows), position_shares(clean_rows)
    log_ratio = mean_difference([math.log(r["price_ratio"]) for r in claim_rows], [math.log(r["price_ratio"]) for r in clean_rows])
    return {
        "with_claim": claim,
        "without_claim": clean,
        "share_below_p25_difference": share_difference(claim["below_p25"], claim["n"], clean["below_p25"], clean["n"]),
        "share_above_p75_difference": share_difference(claim["above_p75"], claim["n"], clean["above_p75"], clean["n"]),
        "mean_log_price_ratio_difference": log_ratio,
        "category_standardised": expected_below_share(claim_rows, clean_rows),
    }


def residual_comparison(rows: list[dict[str, Any]], name: str) -> dict[str, Any]:
    scored = [row for row in rows if row.get("split") == "test" and row.get("residual_log") is not None]
    claim = [row["residual_log"] for row in scored if row["flags"][name]]
    clean = [row["residual_log"] for row in scored if not row["flags"]["any_claim"]]
    return {
        "test_rows_with_claim": len(claim),
        "test_rows_without_claim": len(clean),
        "mean_residual_log_with_claim": round(sum(claim) / len(claim), 6) if claim else None,
        "mean_residual_log_without_claim": round(sum(clean) / len(clean), 6) if clean else None,
        "difference": mean_difference(claim, clean),
    }


def summarise(rows: list[dict[str, Any]]) -> dict[str, Any]:
    for row in rows:
        row["flags"] = claim_flags(row.get("title"))
    assessed = [row for row in rows if row.get("position") in ASSESSED_POSITIONS and row.get("price_ratio") and row["price_ratio"] > 0]
    clean = [row for row in assessed if not row["flags"]["any_claim"]]
    prevalence = {name: sum(1 for row in rows if row["flags"][name]) for name in (*REPORTED_GROUPS, "any_claim")}
    by_group = {name: group_comparison([row for row in assessed if row["flags"][name]], clean) for name in REPORTED_GROUPS}
    by_source: dict[str, Any] = {}
    for source in sorted({row["source"] for row in rows if row.get("source")}):
        source_rows = [row for row in rows if row["source"] == source]
        source_assessed = [row for row in assessed if row["source"] == source]
        claim = [row for row in source_assessed if row["flags"]["any_primary"]]
        by_source[source] = {
            "listings": len(source_rows),
            "with_primary_claim": sum(1 for row in source_rows if row["flags"]["any_primary"]),
            "assessed_with_primary_claim": len(claim),
            **({"comparison": group_comparison(claim, [row for row in source_assessed if not row["flags"]["any_claim"]])} if len(claim) >= MIN_STRATUM_ROWS else {}),
        }
    flagged = sorted((row for row in rows if row["flags"]["any_primary"]), key=lambda row: str(row["source_id"]))
    sample = random.Random(SAMPLE_SEED).sample(flagged, min(SAMPLE_SIZE, len(flagged)))
    return {
        "listings": len(rows),
        "assessed_listings": len(assessed),
        "listings_with_claim": prevalence,
        "share_with_primary_claim": round(prevalence["any_primary"] / len(rows), 6) if rows else None,
        "comparison_by_claim": by_group,
        "comparison_by_source_primary_claim": by_source,
        "model_residual_primary_claim": residual_comparison(rows, "any_primary"),
        "manual_check_sample": [
            {"source_id": row["source_id"], "source": row.get("source"), "title": row.get("title"), "price_position": row.get("position")}
            for row in sorted(sample, key=lambda row: str(row["source_id"]))
        ],
    }


def main() -> None:
    from src.common.spark_session import build_spark_session, ensure_gold_namespace

    spark = build_spark_session("GoldTitleClaimCheck")
    gold = ensure_gold_namespace(spark)
    started_at = datetime.now(timezone.utc)

    sources = spark.table(f"{gold}.dim_source").select("source", "source_key")
    categories = spark.table(f"{gold}.dim_property_category").select("property_category_key", "category_label")
    listings = spark.table(f"{gold}.fact_listing").filter("is_dup_representative").select(
        "source_id", "source_key", "property_category_key", "title"
    )
    assessment = spark.table(f"{gold}.fact_listing_price_assessment").select("source_id", "price_position", "price_ratio")
    model = spark.table(f"{gold}.fact_listing_price_model").filter("NOT is_outlier_trimmed").select("source_id", "split", "residual_log")
    frame = (
        listings.join(sources, "source_key", "left")
        .join(categories, "property_category_key", "left")
        .join(assessment, "source_id", "left")
        .join(model, "source_id", "left")
    )
    rows = [
        {
            "source_id": row["source_id"], "source": row["source"], "category": row["category_label"], "title": row["title"],
            "position": row["price_position"], "price_ratio": row["price_ratio"], "split": row["split"], "residual_log": row["residual_log"],
        }
        for row in frame.collect()
    ]
    summary = {
        "started_at": started_at.isoformat(),
        "finished_at": datetime.now(timezone.utc).isoformat(),
        "inputs": ["lakehouse.gold.fact_listing", "lakehouse.gold.fact_listing_price_assessment", "lakehouse.gold.fact_listing_price_model"],
        "scope": "representative sale listings; title wording compared with the published peer-group position",
        "claim_patterns": {name: pattern.pattern for name, pattern in ACCENTED_PATTERNS.items()},
        **summarise(rows),
        "interpretation": [
            "A title claim is a wording found in the title, not evidence that the owner is selling at a loss.",
            "Peer-group position compares asking prices per m2 with similar listings; it is not a transaction price.",
            "Confidence intervals are normal approximations on listings treated as independent.",
            "category_standardised compares claim listings with listings without claims in the same category.",
        ],
        "status": "PASS",
    }
    write_summary("title_claim_check.json", summary)
    spark.stop()


if __name__ == "__main__":
    main()
