"""BQ4 snapshots: one row per sale listing × crawl date, with what a buyer could know that day.

``gold.fact_listing_snapshot`` is the input of the BQ4 model (will the asking price be cut within the next
HORIZON_DAYS days?). Batdongsan and Guland are crawled every 3–4 days, and ``silver.listing_observation``
keeps every crawl, so the price path of a listing can be followed.

- Rows: Silver observations of the two sites (sale, price > 0, area > 0) of listings that are in
  ``fact_listing``; one row per listing and crawl date. The keys point to the same dimensions as
  ``fact_listing`` (date of the crawl, site, location, type, area band).
- Features use only what was known on the crawl date: prices seen so far (cuts, raises, change since the
  first crawl), the peers crawled the same day (price per m² against the median of the same site, type,
  province and area band), cuts seen in the market over the last MOMENTUM_DAYS days, the search page,
  the words of the title (claim flags; titles are not copied) and the listing number (both sites number
  listings in the order they are posted, so the distance to the newest number estimates the posting date).
- Label: a later crawl within HORIZON_DAYS shows an asking price 1–50% lower. It is known when the price was
  cut or the listing is still seen HORIZON_DAYS later (a listing that disappears may be sold or withdrawn).

The rules are in ``reprice_rules.py``. The table is also exported to outputs/exports/bq4_reprice_snapshot.csv
for the model, which recomputes every feature in pandas from the raw columns and stops if they differ.
"""

from __future__ import annotations

import csv
import os
import sys
from datetime import datetime, timezone
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from src.common.atomic_io import file_sha256
from src.gold import reprice_rules as R
from src.gold.gold_common import write_summary


def snapshot_frame(spark, silver: str, gold: str, built_at: datetime):
    """The rows of fact_listing_snapshot (not written), the cached crawl rows behind them, and the crawl date range."""
    from pyspark import StorageLevel
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    # What each crawl showed: one row per listing and crawl date (the title is reduced to claim flags).
    title = F.lower(F.col("title"))
    observations = (
        spark.table(f"{silver}.listing_observation")
        .filter(F.col("source").isin(*R.SOURCES) & (F.col("price") > 0) & (F.col("area") > 0)
                & ~F.coalesce(F.col("is_rent"), F.lit(False)))
        .select("source", "source_id", "snapshot_date", "price", "area", "rooms", "page_fetched",
                *[F.coalesce(title.rlike(rx), F.lit(False)).cast("int").alias(column) for column, _, rx in R.CLAIMS])
        .groupBy("source", "source_id", "snapshot_date")
        .agg(F.max("price").alias("price"), F.max("area").alias("area"), F.max("rooms").alias("rooms"),
             F.min("page_fetched").alias("page"), *[F.max(c).alias(c) for c in R.CLAIM_COLUMNS])
    )
    fact = spark.table(f"{gold}.fact_listing").select("source_id", "source_key", "location_key", "property_category_key", "area_band_key")
    locations = spark.table(f"{gold}.dim_location").select("location_key", "province_name", "district_name")
    categories = spark.table(f"{gold}.dim_property_category").select("property_category_key", "category_label")
    base = (
        observations.join(fact, "source_id")
        .join(F.broadcast(locations), "location_key")
        .join(F.broadcast(categories), "property_category_key")
        .withColumn("has_district", (F.col("district_name").isNotNull() & (F.col("district_name") != "Unknown")).cast("int"))
        .drop("district_name")
        .withColumn("day", F.datediff("snapshot_date", F.to_date(F.lit("1970-01-01"))))
        .persist(StorageLevel.MEMORY_AND_DISK)
    )
    bounds = base.agg(F.min("snapshot_date").alias("first"), F.max("snapshot_date").alias("last")).first()

    # Prices seen so far.
    listing = Window.partitionBy("source_id").orderBy("snapshot_date")
    so_far = listing.rowsBetween(Window.unboundedPreceding, Window.currentRow)
    whole = Window.partitionBy("source_id")
    frame = (
        base.withColumn("price_step_pct", F.col("price") / F.lag("price").over(listing) - 1)
        .withColumn("is_cut", F.coalesce(F.col("price_step_pct").between(-R.MAX_CUT, -R.MIN_CUT), F.lit(False)))
        .withColumn("is_raise", F.coalesce(F.col("price_step_pct").between(R.MIN_CUT, R.MAX_RAISE), F.lit(False)))
        .withColumn("prior_cuts", F.sum(F.col("is_cut").cast("int")).over(so_far))
        .withColumn("prior_raises", F.sum(F.col("is_raise").cast("int")).over(so_far))
        .withColumn("first_seen", F.min("snapshot_date").over(whole))
        .withColumn("last_seen", F.max("snapshot_date").over(whole))
        .withColumn("age_days", F.datediff("snapshot_date", "first_seen"))
        # Listings already there on the first crawls: their true age on the site is unknown.
        .withColumn("left_censored", (F.col("first_seen") <= F.date_add(F.lit(bounds["first"]), R.LEFT_CENSOR_DAYS)).cast("int"))
        .withColumn("n_obs_so_far", F.row_number().over(listing))
        .withColumn("change_since_first", F.col("price") / F.first("price").over(so_far) - 1)
        .withColumn("last_change_date", F.max(F.when(F.col("is_cut") | F.col("is_raise"), F.col("snapshot_date"))).over(so_far))
        .withColumn("days_since_change", F.coalesce(F.datediff("snapshot_date", "last_change_date"), F.lit(-1)))
        .withColumn("price_per_m2", F.col("price") / F.col("area"))
    )

    # Peers crawled the same day: exact median price per m² of the same site, type, province and area band.
    peer_key = ["source", "snapshot_date", "category_label", "province_name", "area_band_key"]
    peers = base.groupBy(*peer_key).agg(F.expr("percentile(price / area, 0.5)").alias("peer_median_per_m2"), F.count("*").alias("peer_n"))
    low, high = R.PEER_GAP_CLIP
    frame = (
        frame.join(peers, peer_key, "left")
        .withColumn("has_peer", (F.col("peer_n") >= R.MIN_PEERS).cast("int"))
        .withColumn("peer_gap", F.when(F.col("has_peer") == 1, F.least(F.greatest(F.col("price_per_m2") / F.col("peer_median_per_m2") - 1,
                                                                                  F.lit(low)), F.lit(high))).otherwise(F.lit(0.0)))
    )

    # Market momentum: share of the listings of the same site, type and province cut over the last MOMENTUM_DAYS days.
    market = ["source", "category_label", "province_name"]
    recent = Window.partitionBy(*market).orderBy("day").rangeBetween(-(R.MOMENTUM_DAYS - 1), 0)
    momentum = (
        frame.groupBy(*market, "snapshot_date", "day")
        .agg(F.count("*").alias("n"), F.sum(F.col("is_cut").cast("int")).alias("k"))
        .withColumn("peer_cut_rate", F.sum("k").over(recent) / F.sum("n").over(recent))
        .select(*market, "snapshot_date", "peer_cut_rate")
    )
    frame = frame.join(momentum, [*market, "snapshot_date"], "left")

    # Posting order: distance to the newest listing number seen so far, in days of numbers handed out
    # (numbers per day from the crawls before the first test window of the model).
    suffix = F.regexp_extract("source_id", r"_([0-9]+)$", 1)
    frame = frame.withColumn("listing_number", F.when(suffix != "", suffix.cast("long")))
    newest = (
        frame.groupBy("source", "snapshot_date")
        .agg(F.expr(f"percentile(listing_number, {R.NEWEST_ID_QUANTILE})").alias("q"))
        .withColumn("newest_listing_number",
                    F.max("q").over(Window.partitionBy("source").orderBy("snapshot_date").rowsBetween(Window.unboundedPreceding, Window.currentRow)))
        .drop("q")
    )
    rate = (
        newest.filter(F.col("snapshot_date") < F.to_date(F.lit(R.TEST_WINDOWS[0][0])))
        .groupBy("source")
        .agg(((F.max("newest_listing_number") - F.min("newest_listing_number"))
              / F.datediff(F.max("snapshot_date"), F.min("snapshot_date"))).alias("numbers_per_day"))
    )
    days = (F.col("newest_listing_number") - F.col("listing_number")) / F.col("numbers_per_day")
    frame = (
        frame.join(newest, ["source", "snapshot_date"], "left")
        .join(F.broadcast(rate), "source", "left")
        .withColumn("posted_days_est", F.when(days.isNull(), F.lit(-1.0))
                    .otherwise(F.least(F.greatest(days, F.lit(0.0)), F.lit(float(R.MAX_POSTED_DAYS)))))
    )

    # Label: a cut of 1–50% on a later crawl within HORIZON_DAYS; known if cut, or still seen HORIZON_DAYS later.
    later = base.select("source_id", F.col("snapshot_date").alias("later_date"), F.col("price").alias("later_price"))
    cut = (
        base.select("source_id", "snapshot_date", "price").join(later, "source_id")
        .filter((F.col("later_date") > F.col("snapshot_date")) & (F.col("later_date") <= F.date_add("snapshot_date", R.HORIZON_DAYS))
                & (F.col("later_price") <= F.col("price") * (1 - R.MIN_CUT)) & (F.col("later_price") >= F.col("price") * (1 - R.MAX_CUT)))
        .select("source_id", "snapshot_date").distinct().withColumn("cut_within_14d", F.lit(1))
    )
    horizon_end = F.date_add("snapshot_date", R.HORIZON_DAYS)
    frame = (
        frame.join(cut, ["source_id", "snapshot_date"], "left")
        .fillna(0, subset=["cut_within_14d"])
        .withColumn("label_known", ((horizon_end <= F.lit(bounds["last"]))
                                    & ((F.col("cut_within_14d") == 1) | (F.col("last_seen") >= horizon_end))).cast("int"))
    )

    flag = lambda column: F.col(column).cast("boolean").alias(column)  # noqa: E731
    table = frame.select(
        "source_id", "snapshot_date", F.date_format("snapshot_date", "yyyyMMdd").cast("int").alias("date_key"),
        "source_key", "location_key", "property_category_key", "area_band_key",
        "price", "area", "rooms", "page", flag("has_district"), *[flag(c) for c in R.CLAIM_COLUMNS],
        "price_step_pct", "is_cut", "is_raise", "prior_cuts", "prior_raises", "first_seen", "last_seen", "age_days",
        flag("left_censored"), "n_obs_so_far", "change_since_first", "last_change_date", "days_since_change",
        "price_per_m2", "peer_median_per_m2", "peer_n", flag("has_peer"), "peer_gap", "peer_cut_rate",
        "listing_number", "newest_listing_number", "numbers_per_day", "posted_days_est",
        flag("cut_within_14d"), flag("label_known"), F.lit(built_at).alias("snapshot_built_at"),
    )
    return table, base, bounds


def export_csv(spark, gold: str, snapshots, output: Path) -> int:
    """Write the raw columns (to recompute the features) and the features built here, for the model."""
    from pyspark.sql import functions as F

    sources = spark.table(f"{gold}.dim_source").select("source_key", "source")
    provinces = spark.table(f"{gold}.dim_location").select("location_key", "province_name")
    categories = spark.table(f"{gold}.dim_property_category").select("property_category_key", "category_label")
    as_int = {"has_district", *R.CLAIM_COLUMNS, "left_censored", "has_peer", "cut_within_14d", "label_known"}
    columns = [*R.RAW_COLUMNS, *R.SPARK_FEATURES]
    export = (
        snapshots.join(F.broadcast(sources), "source_key")
        .join(F.broadcast(provinces), "location_key")
        .join(F.broadcast(categories), "property_category_key")
        .select(*[F.col(c).cast("int").alias(c) if c in as_int else
                  F.date_format(c, "yyyy-MM-dd").alias(c) if c == "snapshot_date" else F.col(c) for c in columns])
        .orderBy("source_id", "snapshot_date")
    )
    output.parent.mkdir(parents=True, exist_ok=True)
    partial = output.with_name(output.name + ".partial")
    rows = 0
    with partial.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.writer(handle)
        writer.writerow(columns)
        for row in export.toLocalIterator():
            writer.writerow(["" if value is None else value for value in row])
            rows += 1
    os.replace(partial, output)
    return rows


def main() -> None:
    from pyspark.sql import functions as F

    from src.common.spark_session import build_spark_session, ensure_gold_namespace, ensure_silver_namespace, write_iceberg_table

    spark = build_spark_session("GoldRepriceSnapshot")
    silver, gold = ensure_silver_namespace(spark), ensure_gold_namespace(spark)
    started_at = datetime.now(timezone.utc)
    table, base, bounds = snapshot_frame(spark, silver, gold, started_at)
    write_iceberg_table(table, f"{gold}.fact_listing_snapshot")
    base.unpersist()
    written = spark.table(f"{gold}.fact_listing_snapshot")
    output = PROJECT_ROOT / R.SNAPSHOT_EXPORT
    rows = export_csv(spark, gold, written, output)

    stats = written.agg(
        F.count("*").alias("rows"), F.countDistinct("source_id").alias("listings"),
        F.countDistinct("source_id", "snapshot_date").alias("keys"),
        F.sum(F.col("label_known").cast("int")).alias("labelled"),
        F.sum(F.when(F.col("label_known"), F.col("cut_within_14d").cast("int"))).alias("cuts"),
        F.max("snapshot_date").alias("last"),
    ).first()
    sources = spark.table(f"{gold}.dim_source").select("source_key", "source")
    by_source = {
        r["source"]: {"rows": int(r["rows"]), "crawl_dates": int(r["dates"]), "numbers_per_day": round(float(r["rate"]), 2)}
        for r in written.join(sources, "source_key").groupBy("source")
        .agg(F.count("*").alias("rows"), F.countDistinct("snapshot_date").alias("dates"), F.max("numbers_per_day").alias("rate")).collect()
    }
    checks = {
        "one_row_per_listing_and_crawl": stats["rows"] == stats["keys"],
        "export_has_every_row": rows == stats["rows"],
        "both_sites_present": set(by_source) == set(R.SOURCES),
        "labels_known_for_some_rows": int(stats["labelled"] or 0) > 0,
    }
    write_summary(R.SNAPSHOT_SUMMARY, {
        "started_at": started_at.isoformat(),
        "finished_at": datetime.now(timezone.utc).isoformat(),
        "rows": int(stats["rows"]), "listings": int(stats["listings"]),
        "crawl_dates": [str(bounds["first"]), str(bounds["last"])],
        "by_source": by_source,
        "labelled_rows": int(stats["labelled"] or 0),
        "cut_rate_labelled": round(int(stats["cuts"]) / int(stats["labelled"]), 6) if stats["labelled"] else None,
        "export": {"file": R.SNAPSHOT_EXPORT, "rows": rows, "sha256": file_sha256(output), "max_snapshot_date": str(stats["last"])},
        "checks": checks,
        "status": "PASS" if all(checks.values()) else "FAIL",
    })
    spark.stop()
    if not all(checks.values()):
        raise RuntimeError("Reprice snapshot checks failed: " + ", ".join(k for k, v in checks.items() if not v))


if __name__ == "__main__":
    main()
