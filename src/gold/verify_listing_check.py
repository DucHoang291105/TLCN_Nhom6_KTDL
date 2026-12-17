from src.gold.build_land_price_ref import CSV_PATH, load_land_price_rows
from src.gold.build_listing_check import (
    BENCHMARK_FIELDS, COMMUTE_TYPE, FACT_FIELDS, LAND_PRICE_FIELDS, LIFECYCLE_FIELDS, MODEL_FIELDS, RULE_OUTPUTS,
    build_dup_links, build_price_history, commute_projection, dup_summary, history_summary,
    land_price_projection, latest_observation, model_projection, source_calendar, with_rules,
)
from src.gold.land_price_rules import VALID_LAND_FLAGS, VALID_REF_LEVELS
from src.gold.listing_check_rules import RULE_VERSION, valid_interval, valid_shap


def same_rows(left, right):
    return not left.exceptAll(right).limit(1).count() and not right.exceptAll(left).limit(1).count()


def matches_reference(check, reference, columns, defaults=None):
    from pyspark.sql import functions as F

    defaults = defaults or {}
    expected = check.select("source_id").join(reference.select("source_id", *columns), "source_id", "left")
    for col, value in defaults.items():
        expected = expected.withColumn(col, F.coalesce(F.col(col), value))
    return same_rows(check.select("source_id", *columns), expected)


def verify_listing_check(spark, silver, gold):
    from pyspark.sql import functions as F

    def table(name):
        return spark.table(f"{gold}.{name}")

    check = table("fact_listing_check").cache()
    timeline = table("ev_listing_price_history")
    links = table("ev_listing_dup_links")
    fact = table("fact_listing")
    sales = fact.select("source_id")
    history = spark.table(f"{silver}.listing_history")
    observations = spark.table(f"{silver}.listing_observation")
    latest = latest_observation(observations).cache()
    commute = table("fact_listing_commute")
    expected_model = model_projection(table("fact_listing_price_model"))
    check_ids = check.select("source_id")
    checks = {}
    try:
        checks["listing_check_covers_sale_and_bq3"] = (
            same_rows(check_ids, sales) and not commute.select("source_id").distinct().join(check_ids, "source_id", "left_anti").count()
        )
        checks["listing_check_evidence_keys_valid"] = (
            not timeline.filter("source_id IS NULL OR batch_id IS NULL OR version_number IS NULL").count()
            and not links.filter("source_id IS NULL OR peer_source_id IS NULL OR source_id = peer_source_id").count()
            and not timeline.join(check_ids, "source_id", "left_anti").count()
            and not links.join(check_ids, "source_id", "left_anti").count()
            and not links.join(check_ids.withColumnRenamed("source_id", "peer_source_id"), "peer_source_id", "left_anti").count()
        )
        checks["listing_check_prices_areas_and_benchmark_match"] = (
            same_rows(check.select(*FACT_FIELDS), fact.select(*FACT_FIELDS))
            and matches_reference(check, table("fact_listing_price_assessment"), BENCHMARK_FIELDS)
        )
        location_fields = ("location_precision", "province_name_model", "district_name_model", "ward")
        checks["listing_check_lineage_and_bq3_distances_match"] = (
            matches_reference(check, latest, tuple(c for c in latest.columns if c != "source_id"))
            and matches_reference(check, table("fact_listing_lifecycle"), LIFECYCLE_FIELDS)
            and matches_reference(check, spark.table(f"{silver}.listing_location"), location_fields)
            and matches_reference(check, commute_projection(commute), ("commute_destinations",),
                                  {"commute_destinations": F.array().cast(COMMUTE_TYPE)})
            and not check.filter(F.col("source_record_hash").isNull() | F.col("batch_id").isNull()
                                 | F.col("check_run_id").isNull() | (F.trim("check_run_id") == "")
                                 | ~F.col("check_rule_version").eqNullSafe(F.lit(RULE_VERSION))
                                 | F.col("check_built_at").isNull()).count()
        )
        expected_timeline = build_price_history(observations, history, sales, source_calendar(spark))
        starts = ("source_id", "batch_id", "version_number", "record_hash", "price")
        changes = table("fact_listing_price_change").groupBy("source_id").agg(F.count("*").alias("price_change_count"))
        checks["listing_check_history_and_gaps_match_silver"] = (
            same_rows(timeline, expected_timeline.select(*timeline.columns))
            and same_rows(timeline.filter("is_version_start").select(*starts), history.join(sales, "source_id", "left_semi").select(*starts))
            and not timeline.filter("missed_batches_between < 0 OR (history_scope = 'CRAWL' AND batch_index IS NULL)").count()
            and matches_reference(check, history_summary(timeline),
                                  ("history_scope", "missed_batches_between_total", "price_change_count"), {"price_change_count": F.lit(0)})
            and matches_reference(check, changes, ("price_change_count",), {"price_change_count": F.lit(0)})
        )
        checks["listing_check_dup_links_match_sources"] = (
            same_rows(links, build_dup_links(fact, latest).select(*links.columns))
            and matches_reference(check, dup_summary(links), ("dup_link_count", "price_discrepancy_count"),
                                  {"dup_link_count": F.lit(0), "price_discrepancy_count": F.lit(0)})
        )
        rules = with_rules(check.drop(*RULE_OUTPUTS))
        checks["listing_check_missing_reasons_flags_and_questions"] = (
            same_rows(check.select("source_id", *RULE_OUTPUTS), rules.select("source_id", *RULE_OUTPUTS))
            and not check.filter("missing_data_reasons IS NULL OR verification_flags IS NULL OR suggested_questions IS NULL").count()
            and not check.filter("exists(verification_flags, f -> f.code IS NULL OR length(trim(f.reason)) = 0 OR "
                                 "f.reason IS NULL OR f.question IS NULL OR length(trim(f.question)) = 0 OR "
                                 "NOT exists(suggested_questions, q -> q.code = f.code AND q.question = f.question))").count()
        )
        expected_columns = tuple(f"model_{name}" for name in MODEL_FIELDS) + ("model_shap_top3",)
        lower, upper = "model_interval_lower_per_m2", "model_interval_upper_per_m2"
        has_interval = F.col(lower).isNotNull() | F.col(upper).isNotNull()
        interval_ok = F.udf(valid_interval, "boolean")(lower, upper)
        base, predicted, contributions = "model_shap_base_value", "model_predicted_price_per_m2", "model_shap_contributions"
        shap = check.filter(F.col(base).isNotNull() | F.col(contributions).isNotNull())
        shap_rows = shap.count()
        checks["listing_check_model_fields_match_and_interval_valid"] = (
            matches_reference(check, expected_model, expected_columns) and not check.filter(has_interval & ~interval_ok).count()
        )
        checks["listing_check_model_shap_additivity"] = not shap.filter(~F.udf(valid_shap, "boolean")(base, predicted, contributions)).count()

        land_ref = table("dim_land_price_hcm_2026")
        expected_land_rows = len(load_land_price_rows(CSV_PATH))
        checks["land_price_ref_table_valid"] = (
            land_ref.count() == expected_land_rows
            and land_ref.select("ward_name").distinct().count() == 169
            and not land_ref.filter("ward_name IS NULL OR trim(ward_name) = '' OR street_name IS NULL OR trim(street_name) = ''").count()
            and not land_ref.filter("residential_price_vnd_m2 IS NOT NULL AND residential_price_vnd_m2 <= 0").count()
        )
        expected_land = land_price_projection(
            spark,
            fact,
            spark.table(f"{silver}.listing_location").select("source_id", "province_name_model", "district_name_model", "ward"),
            table("dim_property_category"),
            land_ref,
            spark.table(f"{silver}.silver_listings_current_27"),
        )
        valid_levels = list(VALID_REF_LEVELS)
        valid_flags = list(VALID_LAND_FLAGS)
        checks["listing_check_land_price_fields_valid"] = (
            matches_reference(check, expected_land, LAND_PRICE_FIELDS)
            and not check.filter(~F.col("land_ref_level").isin(*valid_levels) | F.col("land_ref_level").isNull()).count()
            and not check.filter("land_ref_level = 'KHONG' AND (land_ref_price_per_m2 IS NOT NULL OR land_price_ratio IS NOT NULL OR land_price_flag IS NOT NULL)").count()
            and not check.filter("land_ref_level <> 'KHONG' AND (land_ref_price_per_m2 IS NULL OR land_ref_price_per_m2 <= 0)").count()
            and not check.filter("land_price_ratio IS NOT NULL AND land_price_ratio <= 0").count()
            and not check.filter(F.col("land_price_flag").isNotNull() & ~F.col("land_price_flag").isin(*valid_flags)).count()
        )
        land_matched = check.filter("land_ref_level <> 'KHONG'").count()
        metrics = {
            "listing_check_bq3_listing_count": commute.select("source_id").distinct().count(),
            "listing_check_model_shap_rows_checked": shap_rows,
            "listing_check_model_shap_status": "CHECKED" if shap_rows else "NO_MODEL_SHAP_SUPPLIED",
            "land_price_ref_rows": expected_land_rows,
            "listing_check_land_price_matched_rows": land_matched,
            "listing_check_land_price_level_counts": {
                row["land_ref_level"]: row["count"] for row in check.groupBy("land_ref_level").count().collect()
            },
            "listing_check_land_price_status": "MATCHED" if land_matched else "AWAITING_WARD_MAPPING",
        }
        return checks, metrics
    finally:
        check.unpersist()
        latest.unpersist()
