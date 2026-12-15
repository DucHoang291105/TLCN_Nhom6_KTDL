from __future__ import annotations

import json
import os
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from src.gold.build_listing_lifecycle import CRAWL_SOURCES, calendar_from_audit
from src.gold.land_price_rules import (
    ELIGIBLE_CATEGORIES, ELIGIBLE_PROVINCES, classify_land_price_ratio,
    extract_street_from_address, load_land_price_thresholds, load_ward_mapping, normalize_vn_key,
)
from src.gold.listing_check_rules import RULE_VERSION, evaluate_check, observation_gap, price_delta, top_shap

WARD_MAPPING_PATH = ROOT / "config/hcm_ward_mapping_2025.csv"
LAND_THRESHOLDS_PATH = ROOT / "config/land_price_thresholds.json"
LAND_PRICE_FIELDS = ("land_ref_price_per_m2", "land_ref_level", "land_price_ratio", "land_price_flag")


FACT_FIELDS = (
    "source_id", "source_key", "location_key", "property_category_key", "title", "ad_url",
    "price", "area", "price_per_m2", "rooms", "title_has_legal", "dup_group_id",
)
BENCHMARK_FIELDS = (
    "peer_group_id", "benchmark_level", "peer_n", "peer_p25_price_per_m2",
    "peer_median_price_per_m2", "peer_p75_price_per_m2", "price_ratio", "price_position",
)
MODEL_FIELDS = {
    "predicted_price_per_m2": "double", "model_version": "string", "residual_pct": "double",
    "interval_lower_per_m2": "double", "interval_upper_per_m2": "double",
    "segment_reliability": "string", "shap_base_value": "double",
    "shap_contributions": "array<struct<feature:string,contribution:double>>",
}
RULE_INPUTS = (
    "price", "area", "ad_url", "commute_destinations", "peer_n", "peer_p25_price_per_m2",
    "peer_median_price_per_m2", "peer_p75_price_per_m2", "price_per_m2", "location_precision",
    "title_has_legal", "dup_link_count", "price_discrepancy_count", "dq_reasons", "title",
    "price_change_count", "history_scope", "observation_count", "model_predicted_price_per_m2",
    "model_interval_lower_per_m2", "model_interval_upper_per_m2", "model_segment_reliability",
    "model_shap_top3", "land_ref_level", "land_price_ratio", "land_price_flag",
)
RULE_OUTPUTS = ("missing_data_reasons", "verification_flags", "suggested_questions")
RULE_SCHEMA = (
    "struct<missing_data_reasons:array<string>,verification_flags:array<struct<code:string,reason:string,question:string>>,"
    "suggested_questions:array<struct<code:string,question:string>>>"
)
LIFECYCLE_FIELDS = (
    "first_seen_date", "last_seen_date", "last_seen_batch_id", "observation_count", "lifecycle_status",
)
COMMUTE_TYPE = "array<struct<destination_id:string,destination_name:string,road_km:double>>"


def source_calendar(spark):
    audit = json.loads((ROOT / "docs/validation/bronze_state_audit.json").read_text(encoding="utf-8"))
    dates = calendar_from_audit(audit)
    index_by_source = {}
    rows = []
    for source, batch in dates:
        index = index_by_source.get(source, 0) + 1
        index_by_source[source] = index
        rows.append((source, batch, index))
    return spark.createDataFrame(rows, "source string, batch_id string, batch_index int")


def latest_observation(observations):
    from pyspark.sql import Window, functions as F

    order = Window.partitionBy("source_id").orderBy(
        F.col("snapshot_date").desc_nulls_last(), F.col("scraped_at").desc_nulls_last(),
        F.col("completeness_score").desc_nulls_last(), F.col("record_hash").asc_nulls_last(),
    )
    return observations.withColumn("_row", F.row_number().over(order)).filter("_row = 1").select(
        "source_id", "source", "batch_id", "snapshot_date", "price_str", "dq_status", "dq_reasons",
        F.col("record_hash").alias("source_record_hash"),
    )


def build_price_history(observations, history, sale_ids, calendar):
    from pyspark.sql import Window, functions as F

    columns = ("source_id", "source", "batch_id", "snapshot_date", "scraped_at", "bronze_ingested_at",
               "record_hash", "price", "price_str")
    starts = history.select("source_id", "batch_id", "version_number")
    observed_at = F.coalesce(F.col("snapshot_date").cast("timestamp"), F.col("scraped_at"), F.col("bronze_ingested_at"))
    order = Window.partitionBy("source_id").orderBy(observed_at, F.col("scraped_at").asc_nulls_last(), "batch_id", "record_hash")
    through_current = order.rowsBetween(Window.unboundedPreceding, Window.currentRow)
    delta = F.udf(price_delta, "struct<price_change:double,price_change_pct:double,direction:string>")
    gap = F.udf(observation_gap, "int")
    return (
        observations.select(*columns).join(sale_ids, "source_id", "left_semi")
        .join(starts, ["source_id", "batch_id"], "left")
        .join(F.broadcast(calendar), ["source", "batch_id"], "left")
        .withColumn("is_version_start", F.col("version_number").isNotNull())
        .withColumn("version_number", F.last("version_number", ignorenulls=True).over(through_current))
        .withColumn("previous_price", F.lag("price").over(order))
        .withColumn("previous_observed_batch_id", F.lag("batch_id").over(order))
        .withColumn("_previous_batch_index", F.lag("batch_index").over(order))
        .withColumn("missed_batches_between", gap("_previous_batch_index", "batch_index"))
        .withColumn("_delta", delta("previous_price", "price"))
        .select("source_id", "source", "batch_id", "snapshot_date", "scraped_at", "record_hash", "price", "price_str",
                "previous_observed_batch_id", "version_number", "is_version_start", "previous_price", "_delta.*",
                "batch_index", "missed_batches_between",
                F.when(F.col("source").isin(*CRAWL_SOURCES), "CRAWL").otherwise("HISTORICAL_ONLY").alias("history_scope"))
    )


def build_dup_links(fact, latest):
    from pyspark.sql import functions as F

    members = fact.select("source_id", "dup_group_id", "ad_url", "price", "area").filter("dup_group_id IS NOT NULL")
    members = members.join(latest.select("source_id", "source", "source_record_hash"), "source_id")
    left, right = members.alias("l"), members.alias("r")
    price_known = (F.col("l.price") > 0) & (F.col("r.price") > 0)
    return left.join(right, (F.col("l.dup_group_id") == F.col("r.dup_group_id")) & (F.col("l.source") != F.col("r.source"))).select(
        F.col("l.source_id").alias("source_id"), F.col("l.dup_group_id").alias("dup_group_id"),
        F.col("r.source_id").alias("peer_source_id"), F.col("r.source").alias("peer_source"),
        F.col("r.ad_url").alias("peer_ad_url"), F.col("r.price").alias("peer_price"),
        F.col("r.area").alias("peer_area"), F.col("r.source_record_hash").alias("peer_record_hash"),
        F.when(price_known, F.col("r.price") - F.col("l.price")).alias("peer_price_difference"),
        F.when(price_known, (F.col("r.price") - F.col("l.price")) / F.col("l.price")).alias("peer_price_difference_pct"),
        F.when(price_known, F.col("l.price") != F.col("r.price")).alias("has_price_discrepancy"),
    )


def model_projection(model):
    from pyspark.sql import functions as F

    return model.select("source_id", *[
        (F.col(name) if name in model.columns else F.lit(None)).cast(dtype).alias(f"model_{name}")
        for name, dtype in MODEL_FIELDS.items()
    ]).withColumn("model_shap_top3", F.udf(top_shap, MODEL_FIELDS["shap_contributions"])("model_shap_contributions"))


def commute_projection(commute):
    from pyspark.sql import functions as F

    return commute.groupBy("source_id").agg(F.sort_array(F.collect_list(F.struct(
        "destination_id", "destination_name", F.col("road_km").cast("double").alias("road_km"),
    ))).alias("commute_destinations"))


def history_summary(timeline):
    from pyspark.sql import functions as F

    return timeline.groupBy("source_id").agg(
        F.count_if(F.col("is_version_start") & F.col("direction").isin("INCREASE", "DECREASE")).alias("price_change_count"),
        F.sum("missed_batches_between").alias("missed_batches_between_total"),
        F.max("history_scope").alias("history_scope"),
    )


def dup_summary(links):
    from pyspark.sql import functions as F

    return links.groupBy("source_id").agg(
        F.count("*").alias("dup_link_count"), F.count_if("has_price_discrepancy").alias("price_discrepancy_count"),
    )


def land_price_projection(spark, fact, location, dim_category, land_ref, current_listings,
                          mapping_path: Path = WARD_MAPPING_PATH,
                          thresholds_path: Path = LAND_THRESHOLDS_PATH):
    """Attach Channel 2 HCM 2026 land-price reference, ratio, and outlier flag per listing."""
    from pyspark.sql import functions as F

    base = (
        fact.select("source_id", "property_category_key", "price_per_m2")
        .join(dim_category.select("property_category_key", "model_category"), "property_category_key", "left")
        .join(location.select("source_id", "province_name_model", "district_name_model", "ward"), "source_id", "left")
    )
    mapping_rows = load_ward_mapping(mapping_path)
    if not mapping_rows:
        return base.select(
            "source_id",
            F.lit(None).cast("double").alias("land_ref_price_per_m2"),
            F.lit("KHONG").cast("string").alias("land_ref_level"),
            F.lit(None).cast("double").alias("land_price_ratio"),
            F.lit(None).cast("string").alias("land_price_flag"),
        )

    addr_col = current_listings.select("source_id", "address") if "address" in current_listings.columns else fact.select("source_id", F.lit(None).cast("string").alias("address"))
    norm_udf = F.udf(normalize_vn_key, "string")
    street_udf = F.udf(extract_street_from_address, "string")
    mapping_df = spark.createDataFrame(
        [(r["old_district_norm"], r["old_ward_norm"], r["new_ward_norm"]) for r in mapping_rows],
        "old_district_norm string, old_ward_norm string, new_ward_norm string",
    )

    res_land = land_ref.filter("residential_price_vnd_m2 IS NOT NULL AND residential_price_vnd_m2 > 0")
    street_ref = (
        res_land.groupBy("ward_name_norm", "street_name_norm")
        .agg(F.percentile_approx("residential_price_vnd_m2", 0.5).cast("double").alias("street_ref_price"))
    )
    ward_ref = (
        res_land.groupBy("ward_name_norm")
        .agg(F.percentile_approx("residential_price_vnd_m2", 0.5).cast("double").alias("ward_ref_price"))
    )
    district_ref = (
        mapping_df.filter("old_district_norm <> ''")
        .select("old_district_norm", F.col("new_ward_norm").alias("ward_name_norm"))
        .distinct()
        .join(res_land.select("ward_name_norm", "residential_price_vnd_m2"), "ward_name_norm", "inner")
        .groupBy("old_district_norm")
        .agg(F.percentile_approx("residential_price_vnd_m2", 0.5).cast("double").alias("district_ref_price"))
    )
    ward_map = (
        mapping_df.filter("old_ward_norm <> ''")
        .groupBy("old_district_norm", "old_ward_norm")
        .agg(F.min("new_ward_norm").alias("mapped_ward_norm"))
    )

    eligible = (
        F.col("province_name_model").isin(*ELIGIBLE_PROVINCES)
        & F.col("model_category").isin(*ELIGIBLE_CATEGORIES)
    )
    enriched = (
        base.join(addr_col, "source_id", "left")
        .withColumn("_eligible", eligible)
        .withColumn("old_district_norm", norm_udf("district_name_model"))
        .withColumn("old_ward_norm", norm_udf("ward"))
        .withColumn("street_name_norm", street_udf("address"))
        .join(F.broadcast(ward_map), ["old_district_norm", "old_ward_norm"], "left")
        .join(
            F.broadcast(street_ref.withColumnRenamed("ward_name_norm", "mapped_ward_norm")),
            ["mapped_ward_norm", "street_name_norm"],
            "left",
        )
        .join(
            F.broadcast(ward_ref.withColumnRenamed("ward_name_norm", "mapped_ward_norm")),
            "mapped_ward_norm",
            "left",
        )
        .join(F.broadcast(district_ref), "old_district_norm", "left")
        .withColumn(
            "land_ref_level",
            F.when(~F.col("_eligible"), F.lit("KHONG"))
            .when(F.col("street_ref_price").isNotNull(), F.lit("DUONG"))
            .when(F.col("ward_ref_price").isNotNull(), F.lit("PHUONG"))
            .when(F.col("district_ref_price").isNotNull(), F.lit("QUAN"))
            .otherwise(F.lit("KHONG")),
        )
        .withColumn(
            "land_ref_price_per_m2",
            F.when(~F.col("_eligible"), F.lit(None).cast("double"))
            .otherwise(F.coalesce("street_ref_price", "ward_ref_price", "district_ref_price")),
        )
        .withColumn(
            "land_price_ratio",
            F.when(
                (F.col("price_per_m2") > 0) & (F.col("land_ref_price_per_m2") > 0),
                F.col("price_per_m2").cast("double") / F.col("land_ref_price_per_m2"),
            ),
        )
    )

    configured = load_land_price_thresholds(thresholds_path)
    if configured:
        t_rows = [(cat, vals["p5"], vals["p95"]) for cat, vals in configured.items()]
        thresholds_df = spark.createDataFrame(t_rows, "model_category string, _p5 double, _p95 double")
    else:
        thresholds_df = (
            enriched.filter("land_price_ratio IS NOT NULL AND land_price_ratio > 0")
            .groupBy("model_category")
            .agg(
                F.percentile_approx("land_price_ratio", 0.05).cast("double").alias("_p5"),
                F.percentile_approx("land_price_ratio", 0.95).cast("double").alias("_p95"),
            )
        )

    classify_udf = F.udf(classify_land_price_ratio, "string")
    return (
        enriched.join(F.broadcast(thresholds_df), "model_category", "left")
        .withColumn("land_price_flag", classify_udf("land_price_ratio", "_p5", "_p95"))
        .select("source_id", *LAND_PRICE_FIELDS)
    )


def with_rules(frame):
    from pyspark.sql import functions as F

    rules = F.udf(evaluate_check, RULE_SCHEMA)
    return frame.withColumn("_rules", rules(F.struct(*RULE_INPUTS))).select("*", "_rules.*").drop("_rules")


def main():
    from pyspark.sql import functions as F
    from pyspark.storagelevel import StorageLevel
    from src.common.spark_session import build_spark_session, ensure_gold_namespace, ensure_silver_namespace, write_iceberg_table

    spark = build_spark_session("GoldListingCheck")
    try:
        silver = ensure_silver_namespace(spark)
        gold = ensure_gold_namespace(spark)
        fact = spark.table(f"{gold}.fact_listing").select(*FACT_FIELDS)
        observations = spark.table(f"{silver}.listing_observation")
        latest = latest_observation(observations).persist(StorageLevel.MEMORY_AND_DISK)
        timeline = build_price_history(observations, spark.table(f"{silver}.listing_history"), fact.select("source_id"), source_calendar(spark))
        write_iceberg_table(timeline, f"{gold}.ev_listing_price_history")
        write_iceberg_table(build_dup_links(fact, latest), f"{gold}.ev_listing_dup_links")

        assessment = spark.table(f"{gold}.fact_listing_price_assessment").select("source_id", *BENCHMARK_FIELDS)
        location = spark.table(f"{silver}.listing_location").select(
            "source_id", "location_precision", "province_name_model", "district_name_model", "ward",
        )
        life = spark.table(f"{gold}.fact_listing_lifecycle").select("source_id", *LIFECYCLE_FIELDS)
        commute = commute_projection(spark.table(f"{gold}.fact_listing_commute"))
        model = model_projection(spark.table(f"{gold}.fact_listing_price_model"))
        land = land_price_projection(
            spark,
            fact,
            location,
            spark.table(f"{gold}.dim_property_category"),
            spark.table(f"{gold}.dim_land_price_hcm_2026"),
            spark.table(f"{silver}.silver_listings_current_27"),
        )
        check = fact
        for evidence in (latest, location, life, assessment, commute, model, land,
                         history_summary(spark.table(f"{gold}.ev_listing_price_history")),
                         dup_summary(spark.table(f"{gold}.ev_listing_dup_links"))):
            check = check.join(evidence, "source_id", "left")
        check = check.fillna(0, subset=["price_change_count", "dup_link_count", "price_discrepancy_count"])
        check = check.withColumn("commute_destinations", F.coalesce("commute_destinations", F.array().cast(COMMUTE_TYPE)))
        # Spark sees LAKEHOUSE_RUN_ID on Airflow jobs. The manual runner supplies its own operation owner.
        check = (with_rules(check).withColumn("check_rule_version", F.lit(RULE_VERSION))
                 .withColumn("check_run_id", F.lit(os.environ.get("LAKEHOUSE_RUN_ID", "manual")))
                 .withColumn("check_built_at", F.current_timestamp()))
        write_iceberg_table(check, f"{gold}.fact_listing_check")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
