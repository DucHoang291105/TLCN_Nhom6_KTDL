"""Independent checks of the BQ3 amenity tables (called by verify_gold).

- ``dim_amenity`` holds exactly the places in ``config/amenity_poi.csv``.
- ``fact_listing_amenity`` covers every representative listing with
  coordinates in the provinces with amenities; uncovered listings carry no
  amenity values, covered ones carry all of them, and the flags agree with
  the counts and the radii.
- Nearest distances and counts are recomputed by brute force (every place of
  the province, no grid) on a deterministic 5% sample of listings.
- ``is_choice_frontier`` is re-derived with a separately written dominance
  test: no frontier listing is beaten by another frontier listing, and every
  other listing is beaten by one of them (dominance is transitive, so this is
  equivalent to comparing with every listing of the group).
- ``agg_amenity_premium`` groups have >= 5 listings on each side and the gap
  matches the two medians.
"""

from __future__ import annotations

from collections import defaultdict
from typing import Any

from src.gold.amenities import (
    KIND_ORDER,
    KINDS,
    PROVINCE_BOXES,
    SEARCH_RADIUS_M,
    haversine_m,
    load_pois,
)
from src.gold.gold_rules import MIN_PEER_GROUP_SIZE

SAMPLE_MODULO = 20  # crc32(source_id) % 20 == 0: a 5% sample, the same on every run


def _beats(a: dict[str, Any], b: dict[str, Any]) -> bool:
    """a is at least as good as b on every criterion and strictly better on one."""
    pairs = [(b["price"], a["price"]), (a["area"], b["area"]), (b["road_km"], a["road_km"]),
             *[(a[f"gan_{k}"], b[f"gan_{k}"]) for k in KIND_ORDER]]
    return all(x >= y for x, y in pairs) and any(x > y for x, y in pairs)


def _group_mismatches(entry) -> int:
    """Wrong labels in one (place, category, area band, budget band) group."""
    _, rows = entry
    members = [{"price": r["price"], "area": r["area"], "road_km": r["road_km"], "frontier": r["is_choice_frontier"],
                **{f"gan_{k}": int(r[f"gan_{k}"]) for k in KIND_ORDER}} for r in rows]
    frontier = [m for m in members if m["frontier"]]
    if not frontier:
        return len(members)
    wrong = sum(1 for m in frontier if any(f is not m and _beats(f, m) for f in frontier))
    return wrong + sum(1 for m in members if not m["frontier"] and not any(_beats(f, m) for f in frontier))


def verify_amenities(spark, silver: str, gold: str) -> tuple[dict[str, bool], dict[str, Any]]:
    from pyspark.sql import functions as F

    checks: dict[str, bool] = {}
    metrics: dict[str, Any] = {}
    pois = load_pois()
    dim = spark.table(f"{gold}.dim_amenity")
    dim_ids = {r["amenity_id"] for r in dim.select("amenity_id").collect()}
    checks["amenity_dim_matches_config"] = dim_ids == {p["amenity_id"] for p in pois} and dim.count() == len(pois)

    amenity = spark.table(f"{gold}.fact_listing_amenity")
    locations = spark.table(f"{gold}.dim_location").select("location_key", "province_name")
    coords = spark.table(f"{silver}.listing_location").filter("lat IS NOT NULL AND lon IS NOT NULL").select("source_id")
    expected = (spark.table(f"{gold}.fact_listing").filter("is_dup_representative").select("source_id", "location_key")
                .join(coords, "source_id").join(locations, "location_key").filter(F.col("province_name").isin(list(PROVINCE_BOXES))))
    metrics["amenity_listings"] = amenity.count()
    metrics["amenity_covered_listings"] = amenity.filter("is_covered").count()
    checks["amenity_covers_listings"] = (metrics["amenity_listings"] == expected.count()
                                         and amenity.select("source_id").exceptAll(expected.select("source_id")).count() == 0)

    value_columns = [*[f"{k}_m" for k in KIND_ORDER], *[f"n_{k}" for k in KIND_ORDER], *[f"gan_{k}" for k in KIND_ORDER], "so_tien_ich"]
    flag_columns = [*[f"n_{k}" for k in KIND_ORDER], *[f"gan_{k}" for k in KIND_ORDER], "so_tien_ich"]
    uncovered_with_values = amenity.filter("NOT is_covered").filter(" OR ".join(f"{c} IS NOT NULL" for c in value_columns)).count()
    covered_without_flags = amenity.filter("is_covered").filter(" OR ".join(f"{c} IS NULL" for c in flag_columns)).count()
    checks["amenity_uncovered_unknown"] = uncovered_with_values == 0 and covered_without_flags == 0

    inconsistent = " OR ".join([
        *[f"gan_{k} <> (n_{k} > 0)" for k in KIND_ORDER],
        *[f"(n_{k} > 0 AND ({k}_m IS NULL OR {k}_m > {KINDS[k]['radius_m'] + 1}))" for k in KIND_ORDER],
        "so_tien_ich <> " + " + ".join(f"CAST(gan_{k} AS INT)" for k in KIND_ORDER),
    ])
    metrics["amenity_flag_inconsistencies"] = amenity.filter("is_covered").filter(inconsistent).count()
    checks["amenity_flags_match_counts"] = metrics["amenity_flag_inconsistencies"] == 0

    by_province: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for p in pois:
        by_province[p["province_name"]].append(p)
    sample = (amenity.filter("is_covered").filter(F.crc32(F.col("source_id")) % SAMPLE_MODULO == 0)
              .select("source_id", "province_name", "lat", "lon", *value_columns).collect())
    mismatches = 0
    for r in sample:
        nearest = {k: None for k in KIND_ORDER}
        counts = {k: 0 for k in KIND_ORDER}
        for p in by_province[r["province_name"]]:
            d = haversine_m(r["lat"], r["lon"], p["lat"], p["lon"])
            k = p["kind"]
            if d <= SEARCH_RADIUS_M and (nearest[k] is None or d < nearest[k]):
                nearest[k] = d
            if d <= KINDS[k]["radius_m"]:
                counts[k] += 1
        for k in KIND_ORDER:
            stored = r[f"{k}_m"]
            expected_m = None if nearest[k] is None else round(nearest[k])
            if stored != expected_m or r[f"n_{k}"] != counts[k]:
                mismatches += 1
                break
    metrics["amenity_sample_listings"] = len(sample)
    metrics["amenity_sample_mismatches"] = mismatches
    checks["amenity_nearest_recomputed_sample"] = len(sample) > 0 and mismatches == 0

    # Checked group by group on the executors with _beats, written apart from amenities._dominates.
    commute = spark.table(f"{gold}.fact_listing_commute")
    flags = amenity.filter("is_covered").select("source_id", *[f"gan_{k}" for k in KIND_ORDER])
    rows = commute.join(flags, "source_id", "left").select(
        "destination_id", "property_category_key", "area_band_key", "price_band_key", "price", "area", "road_km",
        "is_choice_frontier", *[f"gan_{k}" for k in KIND_ORDER])
    label_without_amenity = rows.filter("(gan_cho IS NULL) <> (is_choice_frontier IS NULL)").count()
    wrong = (rows.filter("gan_cho IS NOT NULL").rdd
             .map(lambda r: ((r["destination_id"], r["property_category_key"], r["area_band_key"], r["price_band_key"]), r))
             .groupByKey().map(_group_mismatches).collect())
    metrics["choice_groups"] = len(wrong)
    metrics["choice_label_mismatch"] = sum(wrong) + label_without_amenity
    checks["choice_frontier_recomputed"] = len(wrong) > 0 and metrics["choice_label_mismatch"] == 0

    premium = spark.table(f"{gold}.agg_amenity_premium")
    metrics["amenity_premium_groups"] = premium.count()
    checks["amenity_premium_groups_min_size"] = metrics["amenity_premium_groups"] > 0 and premium.filter(
        f"n_gan < {MIN_PEER_GROUP_SIZE} OR n_xa < {MIN_PEER_GROUP_SIZE} OR abs(chenh_pct - (gia_m2_gan / gia_m2_xa - 1)) > 1e-6").count() == 0
    return checks, metrics
