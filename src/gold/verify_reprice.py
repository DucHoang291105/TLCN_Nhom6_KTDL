"""Checks of the BQ4 tables (``fact_listing_snapshot``, ``fact_reprice_score``), called by verify_gold.py.

Grain, foreign keys and table locations are checked there with the other Gold tables (BQ_GRAINS). Here:
- coverage: one snapshot for every Silver crawl row of a sale listing in fact_listing (two sites, price and area > 0),
  with the same asking price;
- the label recomputed another way (the price path of each listing as an array) and the known-outcome rule;
- the ranges of the features;
- the scores: every listing of the last crawl of each site, probabilities in [0, 1], ranks recomputed from the
  probabilities, levels consistent with the ranks, and the model report linked to this snapshot table.
"""

from __future__ import annotations

import json
from pathlib import Path

from src.gold import reprice_rules as R

PROJECT_ROOT = Path(__file__).resolve().parents[2]


def verify_reprice(spark, silver: str, gold: str) -> tuple[dict, dict]:
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    checks: dict[str, bool] = {}
    metrics: dict = {}
    snapshot = spark.table(f"{gold}.fact_listing_snapshot").cache()
    score = spark.table(f"{gold}.fact_reprice_score").cache()
    sources = spark.table(f"{gold}.dim_source").select("source_key", "source")

    # Coverage and prices against Silver.
    expected = (
        spark.table(f"{silver}.listing_observation")
        .filter(F.col("source").isin(*R.SOURCES) & (F.col("price") > 0) & (F.col("area") > 0) & ~F.coalesce(F.col("is_rent"), F.lit(False)))
        .groupBy("source_id", "snapshot_date").agg(F.max("price").alias("price"))
        .join(spark.table(f"{gold}.fact_listing").select("source_id"), "source_id")
    )
    actual = snapshot.select("source_id", "snapshot_date", "price")
    metrics["reprice_snapshot_rows"] = snapshot.count()
    metrics["reprice_snapshot_missing"] = expected.exceptAll(actual).count()
    metrics["reprice_snapshot_unexpected"] = actual.exceptAll(expected).count()
    checks["reprice_snapshot_matches_silver"] = metrics["reprice_snapshot_missing"] == 0 and metrics["reprice_snapshot_unexpected"] == 0
    checks["reprice_snapshot_sources"] = {r["source"] for r in snapshot.join(sources, "source_key").select("source").distinct().collect()} == set(R.SOURCES)

    # The label, recomputed from the price path of each listing.
    last_date = snapshot.agg(F.max("snapshot_date")).first()[0]
    paths = snapshot.groupBy("source_id").agg(F.collect_list(F.struct("snapshot_date", "price")).alias("path"),
                                              F.max("snapshot_date").alias("seen_last"))
    relabel = snapshot.join(paths, "source_id").select(
        "cut_within_14d", "label_known",
        F.expr(f"exists(path, x -> x.snapshot_date > snapshot_date AND x.snapshot_date <= date_add(snapshot_date, {R.HORIZON_DAYS}) "
               f"AND x.price <= price * {1 - R.MIN_CUT!r}D AND x.price >= price * {1 - R.MAX_CUT!r}D)").alias("cut"),
        F.date_add("snapshot_date", R.HORIZON_DAYS).alias("horizon_end"), "seen_last",
    ).withColumn("known", (F.col("horizon_end") <= F.lit(last_date)) & (F.col("cut") | (F.col("seen_last") >= F.col("horizon_end"))))
    metrics["reprice_label_mismatch"] = relabel.filter((F.col("cut") != F.col("cut_within_14d")) | (F.col("known") != F.col("label_known"))).count()
    checks["reprice_label_recomputed"] = metrics["reprice_label_mismatch"] == 0
    labelled = snapshot.filter("label_known")
    metrics["reprice_labelled_rows"] = labelled.count()
    metrics["reprice_cut_rate_labelled"] = round(labelled.agg(F.avg(F.col("cut_within_14d").cast("double"))).first()[0] or 0.0, 6)
    checks["reprice_has_labelled_rows"] = metrics["reprice_labelled_rows"] > 0

    # Ranges of the features.
    low, high = R.PEER_GAP_CLIP
    bad = snapshot.filter(
        (F.col("n_obs_so_far") < 1) | (F.col("prior_cuts") + F.col("prior_raises") > F.col("n_obs_so_far") - 1)
        | (F.col("age_days") < 0) | (F.col("first_seen") > F.col("snapshot_date")) | (F.col("snapshot_date") > F.col("last_seen"))
        | ~((F.col("posted_days_est") == -1) | F.col("posted_days_est").between(0, R.MAX_POSTED_DAYS))
        | ~F.col("peer_gap").between(low, high) | (F.col("has_peer") != (F.col("peer_n") >= R.MIN_PEERS))
        | (~F.col("has_peer") & (F.col("peer_gap") != 0)) | ~F.col("peer_cut_rate").between(0, 1)
        | (F.col("days_since_change") < -1) | F.col("peer_cut_rate").isNull() | F.col("peer_n").isNull()
        | (F.col("is_cut") & (F.col("prior_cuts") < 1)) | (F.col("date_key") != F.date_format("snapshot_date", "yyyyMMdd").cast("int"))
    )
    metrics["reprice_snapshot_out_of_range"] = bad.count()
    checks["reprice_snapshot_ranges"] = metrics["reprice_snapshot_out_of_range"] == 0

    # Scores: the listings of the last crawl of each site.
    latest = (snapshot.withColumn("site_last", F.max("snapshot_date").over(Window.partitionBy("source_key")))
              .filter(F.col("snapshot_date") == F.col("site_last")).select("source_id", "snapshot_date"))
    scored = score.select("source_id", "snapshot_date")
    metrics["reprice_score_rows"] = score.count()
    metrics["reprice_score_missing"] = latest.exceptAll(scored).count()
    metrics["reprice_score_unexpected"] = scored.exceptAll(latest).count()
    checks["reprice_score_covers_last_crawl"] = metrics["reprice_score_missing"] == 0 and metrics["reprice_score_unexpected"] == 0
    keys = ["source_id", "snapshot_date", "date_key", "source_key", "location_key", "property_category_key", "area_band_key"]
    checks["reprice_score_keys_match_snapshot"] = score.select(*keys).exceptAll(snapshot.select(*keys)).count() == 0
    checks["reprice_score_probability_range"] = score.filter(~F.col("cut_probability").between(0, 1) | ~F.col("rank_pct").between(0, 100)).count() == 0
    # Ranks recomputed from the probabilities (ties share their mean rank), and the levels from the ranks.
    n = metrics["reprice_score_rows"]
    ranked = (score.withColumn("first_rank", F.rank().over(Window.orderBy("cut_probability")))
              .withColumn("ties", F.count("*").over(Window.partitionBy("cut_probability")))
              .withColumn("share", (F.col("first_rank") + (F.col("ties") - 1) / 2) / F.lit(n)))
    top, middle = R.LEVELS[0][1], R.LEVELS[1][1]
    level = F.when(F.col("share") > top, 1).when(F.col("share") > middle, 2).otherwise(3)
    label = F.when(level == 1, R.LEVELS[0][0]).when(level == 2, R.LEVELS[1][0]).otherwise(R.LEVELS[2][0])
    metrics["reprice_rank_mismatch"] = ranked.filter(F.abs(F.col("share") * 100 - F.col("rank_pct")) > 1e-9).count()
    metrics["reprice_level_mismatch"] = ranked.filter((F.col("reprice_level") != level) | (F.col("level_label") != label)).count()
    checks["reprice_rank_recomputed"] = metrics["reprice_rank_mismatch"] == 0
    checks["reprice_level_matches_rank"] = metrics["reprice_level_mismatch"] == 0
    metrics["reprice_score_by_level"] = {str(r["level_label"]): int(r["count"]) for r in score.groupBy("level_label").count().collect()}

    # The model report belongs to this snapshot table.
    report = json.loads((PROJECT_ROOT / R.MODEL_REPORT).read_text(encoding="utf-8"))
    checks["reprice_model_report_pass"] = report.get("status") == "PASS"
    checks["reprice_model_read_this_snapshot"] = (report.get("input", {}).get("rows") == metrics["reprice_snapshot_rows"]
                                                  and report["input"].get("max_snapshot_date") == str(last_date)
                                                  and report.get("scores_file", {}).get("rows") == n)
    metrics["reprice_model"] = report.get("chosen_model")
    metrics["reprice_mean_roc_auc"] = report.get("mean_roc_auc", {}).get(report.get("chosen_model"))
    snapshot.unpersist()
    score.unpersist()
    return checks, metrics
