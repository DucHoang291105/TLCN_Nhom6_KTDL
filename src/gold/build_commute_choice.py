"""BQ3 by place of work or study – which listing to choose: price, commute, amenities.

A buyer who works or studies at a place chooses a listing, not a district:
within budget and size, as close as possible by road, and near a market, a
school and a hospital. This job measures, for every representative sale
listing with coordinates:

- the road distance and free-flow minutes to each named place of work/study
  in its province (OSRM, ``config/commute_road_distance.csv``);
- the nearest market/supermarket, school/kindergarten and hospital
  (OpenStreetMap, ``config/amenity_poi.csv``, rules in ``amenities.py``).

Outputs (BQ3):

- ``dim_amenity``: the OpenStreetMap places used (one row per OSM object).
- ``fact_listing_amenity``: per listing, nearest distance of each kind (within
  3 km), how many lie within the walking radius, the "near" flags and their sum.
- ``fact_listing_commute``: listing × place, road km/minutes, ring and
  ``is_choice_frontier``: no other listing for the same place, category, area
  band and budget band is cheaper-or-equal, at least as large, no farther by
  road and near at least the same amenities (strictly better on one).
- ``agg_amenity_premium``: district × category × area band × amenity kind,
  median price per m² of listings near vs not near (>= 5 listings each side).

Earlier BQ3 versions, kept as supporting tables (BQ1 maps use the centroids):

- ``agg_commute_district``: destination × district × property category × area
  band, with the commute distance, the estimated cost at a common target area
  (median of the districts' median areas in that comparison), and
  ``is_commute_efficient`` – no other district is both no farther and no more
  expensive.
- ``agg_commute_substitution``: for a buyer heading to a destination who looks
  at an origin district, the cheaper districts whose commute is at most
  COMMUTE_TOLERANCE_KM longer. Cost, similarity and group-size rules are the
  ones of ``agg_area_substitution`` (same target area = origin median area).
- ``fact_listing_commute`` (road network): one row per representative sale
  listing with coordinates × named place of work/study in its province, with
  the OpenStreetMap road distance and free-flow minutes of its 0.01° grid cell
  (``config/commute_road_distance.csv``, see ``commute_road.py``), the
  straight-line distance and the road ring (<5, 5–10, 10–15, 15–20, 20–30,
  ≥30 km). Cells without a precomputed route are left out and counted.
- ``agg_commute_district`` also carries ``road_km`` / ``road_min`` (median over
  the district's listings for that place, needs MIN_CENTROID_LISTINGS) and
  ``is_road_frontier``: no other district is both no farther by road and no
  more expensive at the same target area.

The computation runs on the driver: a few thousand groups.
"""

from __future__ import annotations

import statistics
import sys
from datetime import datetime, timezone
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from src.gold.amenities import (
    KIND_ORDER, KINDS, PROVINCE_BOXES, SEARCH_RADIUS_M, build_index, choice_frontier_ids, covered, load_pois, near_flags, nearby,
)
from src.gold.amenities import OSM_SOURCE as AMENITY_SOURCE
from src.gold.gold_common import representatives, write_summary
from src.gold.gold_rules import (
    COMMUTE_TOLERANCE_KM, FEATURE_FLAGS, MAX_FLAG_SHARE_GAP, MIN_CENTROID_LISTINGS, MIN_PEER_GROUP_SIZE,
    MIN_SUBSTITUTION_SIMILARITY, commute_allowed, commute_efficient_keys, cost_at_target_area, feature_similarity,
    load_destinations, max_flag_share_gap,
)
from src.gold.commute_road import GRID, OSRM_SOURCE, RINGS, load_road_distances, ring_sql
from src.silver.build_location import haversine_km

CHOICE_KEYS = ["destination_id", "property_category_key", "area_band_key", "price_band_key"]


def amenity_tables(spark, gold: str, coords):
    """``dim_amenity`` and ``fact_listing_amenity`` for representative listings with coordinates."""

    from pyspark.sql import functions as F
    from pyspark.sql import types as T

    pois = load_pois()
    dim = spark.createDataFrame(
        [(p["amenity_id"], p["kind"], KINDS[p["kind"]]["label"], p["osm_tag"], p["name"] or None, p["lat"], p["lon"], p["province_name"])
         for p in pois],
        "amenity_id string, amenity_kind string, amenity_label string, osm_tag string, name string, lat double, lon double, province_name string")
    index = spark.sparkContext.broadcast(build_index(pois))
    locations = spark.table(f"{gold}.dim_location").select("location_key", "province_name")
    listings = (
        representatives(spark, gold).select("source_id", "location_key").join(coords, "source_id").join(locations, "location_key")
        .filter(F.col("province_name").isin(list(PROVINCE_BOXES))).select("source_id", "province_name", "lat", "lon")
    )

    def rows(partition):
        idx = index.value
        for r in partition:
            lat, lon = float(r["lat"]), float(r["lon"])
            if not covered(lat, lon, r["province_name"]):
                yield (r["source_id"], r["province_name"], lat, lon, False, *([None] * (3 * len(KIND_ORDER) + 1)))
                continue
            found = nearby(lat, lon, idx)
            flags = near_flags(found)
            yield (r["source_id"], r["province_name"], lat, lon, True,
                   *(found[k][0] for k in KIND_ORDER), *(found[k][1] for k in KIND_ORDER), *flags, sum(flags))

    schema = T.StructType([
        T.StructField("source_id", T.StringType(), False), T.StructField("province_name", T.StringType(), False),
        T.StructField("lat", T.DoubleType(), False), T.StructField("lon", T.DoubleType(), False),
        T.StructField("is_covered", T.BooleanType(), False),
        *[T.StructField(f"{k}_m", T.IntegerType(), True) for k in KIND_ORDER],
        *[T.StructField(f"n_{k}", T.IntegerType(), True) for k in KIND_ORDER],
        *[T.StructField(f"gan_{k}", T.BooleanType(), True) for k in KIND_ORDER],
        T.StructField("so_tien_ich", T.IntegerType(), True),
    ])
    return dim, spark.createDataFrame(listings.rdd.mapPartitions(rows), schema)


def choice_group(entry):
    """Choice frontier of one (place, category, area band, budget band) group."""

    key, rows = entry
    items = [{"id": r["source_id"], "price": r["price"], "area": r["area"], "road_km": r["road_km"],
              "near": tuple(int(r[f"gan_{k}"]) for k in KIND_ORDER)} for r in rows]
    frontier = choice_frontier_ids(items)
    return [(item["id"], key[0], item["id"] in frontier) for item in items]


def amenity_premium(spark, gold: str, amenity):
    """Median price per m² near vs not near each amenity kind, inside district × category × area band."""

    from functools import reduce

    from pyspark.sql import functions as F

    districts = spark.table(f"{gold}.dim_location").filter("location_level = 'DISTRICT'").select("location_key", "province_name", "district_name")
    base = (
        representatives(spark, gold).filter("price_per_m2 > 0 AND property_category_key <> -1 AND area_band_key <> -1")
        .select("source_id", "location_key", "property_category_key", "area_band_key", "price_per_m2")
        .join(amenity.filter("is_covered").select("source_id", *[f"gan_{k}" for k in KIND_ORDER]), "source_id")
        .join(districts, "location_key")
    )
    keys = ["location_key", "province_name", "district_name", "property_category_key", "area_band_key"]
    parts = []
    for kind in KIND_ORDER:
        parts.append(
            base.groupBy(*keys).agg(
                F.expr(f"count_if(gan_{kind})").cast("long").alias("n_gan"),
                F.expr(f"count_if(NOT gan_{kind})").cast("long").alias("n_xa"),
                F.expr(f"percentile(CASE WHEN gan_{kind} THEN price_per_m2 END, 0.5)").alias("gia_m2_gan"),
                F.expr(f"percentile(CASE WHEN NOT gan_{kind} THEN price_per_m2 END, 0.5)").alias("gia_m2_xa"),
            )
            .filter((F.col("n_gan") >= MIN_PEER_GROUP_SIZE) & (F.col("n_xa") >= MIN_PEER_GROUP_SIZE))
            .withColumn("amenity_kind", F.lit(kind)).withColumn("amenity_label", F.lit(KINDS[kind]["label"]))
        )
    return reduce(lambda a, b: a.unionByName(b), parts).select(
        *keys, "amenity_kind", "amenity_label", "n_gan", "n_xa", "gia_m2_gan", "gia_m2_xa",
        F.round(F.col("gia_m2_gan") / F.col("gia_m2_xa") - 1, 6).alias("chenh_pct"),
    )


def road_commute(spark, gold: str, coords, named: list[dict]):
    """Listings × named destinations in the same province, with the precomputed road distance of their grid cell."""

    from pyspark.sql import functions as F
    from pyspark.sql import types as T

    road = spark.createDataFrame(
        [(r["destination_id"], r["lat_idx"], r["lon_idx"], r["road_km"], r["road_min"]) for r in load_road_distances()],
        T.StructType([T.StructField("destination_id", T.StringType(), False), T.StructField("lat_idx", T.IntegerType(), False),
                      T.StructField("lon_idx", T.IntegerType(), False), T.StructField("road_km", T.DoubleType(), False),
                      T.StructField("road_min", T.DoubleType(), False)]))
    places = spark.createDataFrame(
        [(d["destination_id"], d["destination_name"], d["province_name"], float(d["lat"]), float(d["lon"])) for d in named],
        "destination_id string, destination_name string, province_name string, destination_lat double, destination_lon double")
    locations = spark.table(f"{gold}.dim_location").select("location_key", "province_name", "district_name")
    listings = (
        spark.table(f"{gold}.fact_listing").filter("is_dup_representative AND price > 0 AND area > 0")
        .select("source_id", "location_key", "property_category_key", "area_band_key", "price_band_key", "price", "area", "price_per_m2")
        .join(coords, "source_id").join(locations, "location_key")
        .withColumn("lat_idx", F.floor(F.col("lat") * GRID + 0.5).cast("int"))
        .withColumn("lon_idx", F.floor(F.col("lon") * GRID + 0.5).cast("int"))
    )
    rad = F.lit(3.141592653589793 / 180)
    dlat, dlon = (F.col("destination_lat") - F.col("lat")) * rad, (F.col("destination_lon") - F.col("lon")) * rad
    straight = 2 * 6371.0088 * F.asin(F.sqrt(F.sin(dlat / 2) ** 2
                                            + F.cos(F.col("lat") * rad) * F.cos(F.col("destination_lat") * rad) * F.sin(dlon / 2) ** 2))
    candidates = listings.join(F.broadcast(places), "province_name")
    commute = (
        candidates.join(F.broadcast(road), ["destination_id", "lat_idx", "lon_idx"], "inner")
        .withColumn("straight_km", F.round(straight, 3))
        .withColumn("ring", F.expr(ring_sql("road_km")))
        .select("destination_id", "destination_name", "province_name", "source_id", "location_key", "district_name",
                "property_category_key", "area_band_key", "price_band_key", "price", "area", "price_per_m2",
                "lat", "lon", "lat_idx", "lon_idx", "straight_km", "road_km", "road_min", "ring")
    )
    return candidates, commute


def main() -> None:
    from pyspark.sql import functions as F
    from pyspark.sql import types as T

    from src.common.spark_session import build_spark_session, ensure_gold_namespace, ensure_silver_namespace, write_iceberg_table

    spark = build_spark_session("GoldCommuteChoice")
    silver = ensure_silver_namespace(spark)
    gold = ensure_gold_namespace(spark)
    started_at = datetime.now(timezone.utc)

    districts = spark.table(f"{gold}.dim_location").filter("location_level = 'DISTRICT'").select("location_key", "province_name", "district_name")
    coords = spark.table(f"{silver}.listing_location").filter("lat IS NOT NULL AND lon IS NOT NULL").select("source_id", "lat", "lon")
    centroids = {
        r["location_key"]: r for r in (
            representatives(spark, gold).select("source_id", "location_key").join(coords, "source_id").join(districts, "location_key")
            .groupBy("location_key")
            .agg(F.count("*").alias("n"), F.expr("percentile(lat, 0.5)").alias("lat"), F.expr("percentile(lon, 0.5)").alias("lon"))
            .filter(F.col("n") >= MIN_CENTROID_LISTINGS)
            .collect()
        )
    }
    share_columns = [f"share_{f}" for f in FEATURE_FLAGS]
    groups = [
        r.asDict() for r in spark.table(f"{gold}.agg_peer_group_benchmark")
        .filter("benchmark_level = 'LOC_CAT_AREA'")
        .join(districts, "location_key")
        .select("location_key", "province_name", "property_category_key", "area_band_key", "n_listings",
                "median_price_per_m2", "median_area", *share_columns)
        .collect()
        if r["location_key"] in centroids
    ]
    destinations = load_destinations()
    named = [d for d in destinations if not d["destination_id"].startswith("center_")]

    # Amenities around every listing with coordinates (OpenStreetMap), then the
    # road distance to each place of work/study and the listing-level choice frontier.
    dim_amenity, listing_amenity = amenity_tables(spark, gold, coords)
    write_iceberg_table(dim_amenity, f"{gold}.dim_amenity")
    write_iceberg_table(listing_amenity, f"{gold}.fact_listing_amenity")
    amenity = spark.table(f"{gold}.fact_listing_amenity")

    candidates, commute = road_commute(spark, gold, coords, named)
    near = amenity.filter("is_covered").select("source_id", *[f"gan_{k}" for k in KIND_ORDER])
    frontier = spark.createDataFrame(
        commute.join(near, "source_id").select("source_id", *CHOICE_KEYS, "price", "area", "road_km", *[f"gan_{k}" for k in KIND_ORDER])
        .rdd.map(lambda r: (tuple(r[k] for k in CHOICE_KEYS), r)).groupByKey().flatMap(choice_group),
        "source_id string, destination_id string, is_choice_frontier boolean")
    write_iceberg_table(commute.join(frontier, ["source_id", "destination_id"], "left"), f"{gold}.fact_listing_commute")
    commute = spark.table(f"{gold}.fact_listing_commute")
    write_iceberg_table(amenity_premium(spark, gold, amenity), f"{gold}.agg_amenity_premium")
    premium = spark.table(f"{gold}.agg_amenity_premium")
    road_by_district = {
        (r["destination_id"], r["location_key"]): r for r in commute.groupBy("destination_id", "location_key")
        .agg(F.count("*").alias("n"), F.expr("percentile(road_km, 0.5)").alias("road_km"), F.expr("percentile(road_min, 0.5)").alias("road_min"))
        .filter(F.col("n") >= MIN_CENTROID_LISTINGS).collect()
    }

    district_rows, substitution_rows = [], []
    for dest in destinations:
        by_segment: dict[tuple[int, int], list[dict]] = {}
        for g in groups:
            if g["province_name"] == dest["province_name"]:
                c = centroids[g["location_key"]]
                km = round(haversine_km(c["lat"], c["lon"], dest["lat"], dest["lon"]), 3)
                by_segment.setdefault((g["property_category_key"], g["area_band_key"]), []).append({**g, "commute_km": km, "centroid": c})
        for (category, band), members in by_segment.items():
            target = float(statistics.median(m["median_area"] for m in members))
            for m in members:
                m["cost"] = cost_at_target_area(m["median_price_per_m2"], target)
            efficient = commute_efficient_keys([{"key": m["location_key"], "commute_km": m["commute_km"], "cost": m["cost"]} for m in members])
            for m in members:
                m["road"] = road_by_district.get((dest["destination_id"], m["location_key"]))
            road_frontier = commute_efficient_keys([{"key": m["location_key"], "commute_km": float(m["road"]["road_km"]), "cost": m["cost"]}
                                                    for m in members if m["road"] is not None])
            for rank, m in enumerate(sorted(members, key=lambda x: (x["commute_km"], x["location_key"])), start=1):
                road = m["road"]
                district_rows.append((
                    dest["destination_id"], dest["destination_name"], dest["destination_kind"], dest["province_name"],
                    dest["lat"], dest["lon"],
                    m["location_key"], category, band, m["n_listings"], m["centroid"]["n"],
                    float(m["centroid"]["lat"]), float(m["centroid"]["lon"]), m["commute_km"], rank,
                    float(m["median_price_per_m2"]), float(m["median_area"]), target, float(m["cost"]), m["location_key"] in efficient,
                    None if road is None else round(float(road["road_km"]), 3), None if road is None else round(float(road["road_min"]), 1),
                    None if road is None else int(road["n"]), None if road is None else m["location_key"] in road_frontier,
                ))
            shares = {m["location_key"]: {f: m[f"share_{f}"] for f in FEATURE_FLAGS} for m in members}
            for o in members:
                origin_target = float(o["median_area"])
                origin_cost = cost_at_target_area(o["median_price_per_m2"], origin_target)
                options = []
                for a in members:
                    if a is o or not commute_allowed(o["commute_km"], a["commute_km"]):
                        continue
                    alt_cost = cost_at_target_area(a["median_price_per_m2"], origin_target)
                    similarity = feature_similarity(shares[o["location_key"]], shares[a["location_key"]])
                    gap = max_flag_share_gap(shares[o["location_key"]], shares[a["location_key"]])
                    if alt_cost < origin_cost and similarity >= MIN_SUBSTITUTION_SIMILARITY and gap <= MAX_FLAG_SHARE_GAP:
                        options.append((a, alt_cost, similarity, gap))
                options.sort(key=lambda x: (-(1 - x[0]["median_price_per_m2"] / o["median_price_per_m2"]), x[0]["location_key"]))
                for rank, (a, alt_cost, similarity, gap) in enumerate(options, start=1):
                    substitution_rows.append((
                        dest["destination_id"], o["location_key"], a["location_key"], category, band,
                        o["n_listings"], a["n_listings"], o["commute_km"], a["commute_km"], round(a["commute_km"] - o["commute_km"], 3),
                        float(o["median_price_per_m2"]), float(a["median_price_per_m2"]),
                        round(1 - a["median_price_per_m2"] / o["median_price_per_m2"], 6),
                        origin_target, float(origin_cost), float(alt_cost), float(origin_cost - alt_cost), similarity, gap, rank,
                    ))

    district_schema = T.StructType([
        T.StructField("destination_id", T.StringType(), False), T.StructField("destination_name", T.StringType(), False),
        T.StructField("destination_kind", T.StringType(), False), T.StructField("province_name", T.StringType(), False),
        T.StructField("destination_lat", T.DoubleType(), False), T.StructField("destination_lon", T.DoubleType(), False),
        T.StructField("location_key", T.IntegerType(), False), T.StructField("property_category_key", T.IntegerType(), False),
        T.StructField("area_band_key", T.IntegerType(), False), T.StructField("n_listings", T.LongType(), False),
        T.StructField("centroid_n_listings", T.LongType(), False), T.StructField("centroid_lat", T.DoubleType(), False),
        T.StructField("centroid_lon", T.DoubleType(), False), T.StructField("commute_km", T.DoubleType(), False),
        T.StructField("commute_rank", T.IntegerType(), False), T.StructField("median_price_per_m2", T.DoubleType(), False),
        T.StructField("median_area", T.DoubleType(), False), T.StructField("target_area", T.DoubleType(), False),
        T.StructField("estimated_cost_at_target_area", T.DoubleType(), False), T.StructField("is_commute_efficient", T.BooleanType(), False),
        T.StructField("road_km", T.DoubleType(), True), T.StructField("road_min", T.DoubleType(), True),
        T.StructField("road_n_listings", T.LongType(), True), T.StructField("is_road_frontier", T.BooleanType(), True),
    ])
    substitution_schema = T.StructType([
        T.StructField("destination_id", T.StringType(), False), T.StructField("origin_location_key", T.IntegerType(), False),
        T.StructField("alternative_location_key", T.IntegerType(), False), T.StructField("property_category_key", T.IntegerType(), False),
        T.StructField("area_band_key", T.IntegerType(), False), T.StructField("origin_n_listings", T.LongType(), False),
        T.StructField("alternative_n_listings", T.LongType(), False), T.StructField("origin_commute_km", T.DoubleType(), False),
        T.StructField("alternative_commute_km", T.DoubleType(), False), T.StructField("commute_diff_km", T.DoubleType(), False),
        T.StructField("origin_median_price_per_m2", T.DoubleType(), False), T.StructField("alternative_median_price_per_m2", T.DoubleType(), False),
        T.StructField("price_gap_pct", T.DoubleType(), False), T.StructField("target_area", T.DoubleType(), False),
        T.StructField("estimated_cost_origin_at_target_area", T.DoubleType(), False),
        T.StructField("estimated_cost_alternative_at_target_area", T.DoubleType(), False),
        T.StructField("estimated_saving_at_target_area", T.DoubleType(), False),
        T.StructField("feature_similarity", T.DoubleType(), False), T.StructField("max_flag_share_gap", T.DoubleType(), False),
        T.StructField("substitution_rank", T.IntegerType(), False),
    ])
    write_iceberg_table(spark.createDataFrame(district_rows, district_schema), f"{gold}.agg_commute_district")
    write_iceberg_table(spark.createDataFrame(substitution_rows, substitution_schema), f"{gold}.agg_commute_substitution")
    written = spark.table(f"{gold}.agg_commute_substitution")

    summary = {
        "started_at": started_at.isoformat(),
        "finished_at": datetime.now(timezone.utc).isoformat(),
        "distance": "straight-line (haversine) km from the district centroid to the destination",
        "min_centroid_listings": MIN_CENTROID_LISTINGS,
        "commute_tolerance_km": COMMUTE_TOLERANCE_KM,
        "min_peer_group_size": MIN_PEER_GROUP_SIZE,
        "min_feature_similarity": MIN_SUBSTITUTION_SIMILARITY,
        "max_flag_share_gap": MAX_FLAG_SHARE_GAP,
        "destinations": len(destinations),
        "named_destinations": len(named),
        "districts_with_centroid": len(centroids),
        "district_groups": len(groups),
        "district_rows": len(district_rows),
        "efficient_district_rows": sum(1 for r in district_rows if r[19]),
        "road_distance": {
            "source": OSRM_SOURCE,
            "grid_degrees": 1 / GRID,
            "listing_place_pairs_in_province": candidates.count(),
            "listing_place_pairs_with_road": commute.count(),
            "rings": {r["ring"]: r["count"] for r in commute.groupBy("ring").count().collect()},
            "ring_labels": [label for _, label in RINGS],
            "district_rows_with_road": sum(1 for r in district_rows if r[20] is not None),
            "road_frontier_rows": sum(1 for r in district_rows if r[23]),
        },
        "amenities": {
            "source": AMENITY_SOURCE,
            "kinds": {k: {"label": v["label"], "near_radius_m": v["radius_m"]} for k, v in KINDS.items()},
            "search_radius_m": SEARCH_RADIUS_M,
            "places": {r["amenity_kind"]: r["count"] for r in spark.table(f"{gold}.dim_amenity").groupBy("amenity_kind").count().collect()},
            "listings": amenity.count(),
            "covered_listings": amenity.filter("is_covered").count(),
            "near_share_by_province": {
                r["province_name"]: {k: round(r[k], 4) for k in (*KIND_ORDER, "all")}
                for r in amenity.filter("is_covered").groupBy("province_name").agg(
                    *[F.avg(F.col(f"gan_{k}").cast("double")).alias(k) for k in KIND_ORDER],
                    F.avg((F.col("so_tien_ich") == len(KIND_ORDER)).cast("double")).alias("all")).collect()
            },
            "choice_rows": commute.filter("is_choice_frontier IS NOT NULL").count(),
            "choice_frontier_rows": commute.filter("is_choice_frontier").count(),
            "premium_groups": {r["amenity_kind"]: r["count"] for r in premium.groupBy("amenity_kind").count().collect()},
        },
        "substitution_pairs": len(substitution_rows),
        "origins_with_alternative": written.select("destination_id", "origin_location_key", "property_category_key", "area_band_key").distinct().count(),
        "median_price_gap_pct": written.agg(F.expr("percentile(price_gap_pct, 0.5)")).first()[0],
        "status": "PASS",
    }
    write_summary("gold_commute_choice_summary.json", summary)
    spark.stop()


if __name__ == "__main__":
    main()
