"""Independent checks of the BQ2 hedonic price model tables (called by verify_gold)."""

import json
from pathlib import Path


def verify_price_model(spark, gold):
    from pyspark.sql import functions as F

    from src.gold.build_price_model import split_expression
    from src.gold.gold_rules import UNKNOWN_KEY
    from src.gold.price_model_rules import (
        INTERCEPT, INTERVAL_COVERAGE, MODEL_CATEGORY_KEYS, MODEL_VERSION, RELIABILITY_LEVELS, WEAK_COMPARISON_LEVELS, load_blend_config,
    )

    model = spark.table(f"{gold}.fact_listing_price_model")
    coefficients = spark.table(f"{gold}.agg_price_model_coefficient")
    locations = spark.table(f"{gold}.dim_location").select("location_key", "province_name", "location_level")
    reps = spark.table(f"{gold}.fact_listing").filter("is_dup_representative")
    checks, metrics = {}, {}

    expected = (
        reps.join(locations, "location_key", "left")
        .filter(F.col("property_category_key").isin(*MODEL_CATEGORY_KEYS) & F.col("location_level").isin("DISTRICT", "PROVINCE") & F.col("province_name").isNotNull()
                & (F.col("price_per_m2") > 0) & (F.col("area_band_key") != UNKNOWN_KEY))
        .select("source_id")
    )
    actual = model.select("source_id")
    checks["price_model_covers_scope"] = actual.exceptAll(expected).count() == 0 and expected.exceptAll(actual).count() == 0
    rows = model.count()
    metrics["price_model_rows"] = rows
    representatives = reps.count()
    metrics["price_model_coverage_share"] = round(rows / representatives, 6) if representatives else 0.0
    checks["price_model_location_level_matches_dim"] = model.join(
        locations.withColumnRenamed("location_level", "_dim_level"), "location_key", "left"
    ).filter(F.col("location_level") != F.col("_dim_level")).count() == 0
    checks["price_model_province_only_use_province_term"] = model.filter(
        (F.col("location_level") == "PROVINCE") & F.col("model_location_term").startswith("d:")
    ).count() == 0

    checks["price_model_values_valid"] = model.filter(
        "predicted_price_per_m2 IS NULL OR predicted_price_per_m2 <= 0 OR baseline_price_per_m2 IS NULL "
        "OR baseline_price_per_m2 <= 0 OR residual_log IS NULL OR split NOT IN ('train', 'test') "
        f"OR model_version <> '{MODEL_VERSION}'"
    ).count() == 0
    checks["price_model_residual_consistent"] = model.filter(
        F.abs(F.col("residual_log") - (F.log("price_per_m2") - F.log("predicted_price_per_m2"))) > 1e-4
    ).count() == 0

    rules = load_blend_config()
    weight_mismatch = sum(
        model.filter((F.col("property_category_key") == key) & (F.abs(F.col("blend_weight") - rule.weight) > 1e-9)).count()
        for key, rule in rules.items()
    )
    metrics["price_model_blend_weight_mismatch"] = weight_mismatch
    checks["price_model_blend_weights_match_config"] = weight_mismatch == 0
    outside = model.filter(
        (F.col("model_price_per_m2") <= 0)
        | (F.col("predicted_price_per_m2") < F.least("model_price_per_m2", "baseline_price_per_m2") * 0.999)
        | (F.col("predicted_price_per_m2") > F.greatest("model_price_per_m2", "baseline_price_per_m2") * 1.001)
    ).count()
    metrics["price_model_blend_outside_model_baseline_range"] = outside
    checks["price_model_blend_between_model_and_baseline"] = outside == 0
    pooled_term = F.col("model_location_term").startswith("p:") | (F.col("model_location_term") == "other")
    pooled_categories = [key for key, rule in rules.items() if rule.pooled_to_baseline]
    expected_baseline_only = (F.col("property_category_key").isin(*pooled_categories) & pooled_term) if pooled_categories else F.lit(False)
    wrong_baseline_only = model.filter(F.col("blend_baseline_only") != expected_baseline_only).count()
    metrics["price_model_blend_baseline_only_mismatch"] = wrong_baseline_only
    checks["price_model_blend_baseline_only_rule"] = wrong_baseline_only == 0
    checks["price_model_split_recomputed"] = model.filter(F.col("split") != split_expression()).count() == 0
    test_share = model.filter("split = 'test'").count() / rows if rows else 0.0
    metrics["price_model_test_share"] = round(test_share, 6)
    checks["price_model_test_share_near_20pct"] = 0.17 <= test_share <= 0.23

    categories = [row[0] for row in model.select("property_category_key").distinct().collect()]
    per_category = coefficients.groupBy("property_category_key").agg(
        F.sum(F.when(F.col("factor") == INTERCEPT, 1).otherwise(0)).alias("intercepts"),
        F.sum(F.col("is_reference").cast("int")).alias("references"),
        F.sum(F.when(F.col("is_reference") & (F.col("coefficient") != 0), 1).otherwise(0)).alias("bad_references"),
    ).collect()
    checks["price_model_coefficients_cover_categories"] = sorted(r["property_category_key"] for r in per_category) == sorted(categories)
    checks["price_model_one_intercept_per_category"] = all(r["intercepts"] == 1 for r in per_category)
    checks["price_model_references_are_zero"] = all(r["bad_references"] == 0 and 1 <= r["references"] <= 4 for r in per_category)

    terms = coefficients.filter(F.col("factor") != INTERCEPT)
    checks["price_model_premium_consistent"] = (
        terms.filter(F.col("premium_pct").isNull()
                     | (F.abs(F.col("premium_pct") - (F.exp("coefficient") - 1)) > 1e-5 * F.greatest(F.lit(1.0), F.exp("coefficient")))).count() == 0
        and coefficients.filter((F.col("factor") == INTERCEPT) & F.col("premium_pct").isNotNull()).count() == 0
    )
    checks["price_model_flag_errors_present"] = coefficients.filter(
        "factor = 'flag' AND NOT is_reference AND (std_error IS NULL OR std_error <= 0)"
    ).count() == 0

    checks["price_model_interval_80_valid"] = model.filter(
        "interval_lower_per_m2 IS NULL OR interval_upper_per_m2 IS NULL OR interval_lower_per_m2 <= 0 "
        "OR interval_lower_per_m2 > interval_upper_per_m2"
    ).count() == 0
    checks["price_model_segment_reliability_valid"] = model.filter(
        ~F.col("segment_reliability").isin(*RELIABILITY_LEVELS) | F.col("segment_reliability").isNull()
    ).count() == 0
    weak_not_low = model.filter(F.col("baseline_level").isin(*WEAK_COMPARISON_LEVELS) & (F.col("segment_reliability") != "LOW")).count()
    metrics["price_model_weak_comparison_not_low"] = weak_not_low
    checks["price_model_weak_comparison_is_low"] = weak_not_low == 0
    contributions = F.col("shap_contributions")
    additivity_gap = F.abs(
        F.col("shap_base_value") + F.aggregate(contributions, F.lit(0.0), lambda total, item: total + item["contribution"])
        - F.col("predicted_price_per_m2")
    )
    shap_bad = model.filter(
        F.col("shap_base_value").isNull() | (F.col("shap_base_value") <= 0) | contributions.isNull() | (F.size(contributions) == 0)
        | (F.size(F.array_distinct(F.transform(contributions, lambda item: item["feature"]))) != F.size(contributions))
        | (additivity_gap > 0.01)
    ).count()
    metrics["price_model_shap_invalid_rows"] = shap_bad
    checks["price_model_shap_additive_and_unique"] = shap_bad == 0

    summary_path = Path(__file__).resolve().parents[2] / "docs/validation/price_model_summary.json"
    summary = json.loads(summary_path.read_text(encoding="utf-8")) if summary_path.is_file() else {}
    checks["price_model_summary_matches_table"] = (
        summary.get("status") == "PASS"
        and summary.get("scope", {}).get("listings_in_scope") == rows
        and summary.get("model_version") == MODEL_VERSION
    )
    coverage = summary.get("interval_80", {}).get("coverage_overall", {}).get("coverage")
    metrics["price_model_interval_80_coverage"] = coverage
    checks["price_model_interval_80_coverage_near_nominal"] = coverage is not None and abs(coverage - INTERVAL_COVERAGE) <= 0.05
    segment_coverage = summary.get("interval_80", {}).get("coverage_by_segment", {})
    large = {name: item["coverage"] for name, item in segment_coverage.items() if item["n"] >= 200}
    metrics["price_model_interval_80_segment_coverage_range"] = [min(large.values()), max(large.values())] if large else None
    checks["price_model_interval_80_segment_coverage_near_nominal"] = bool(large) and all(abs(value - INTERVAL_COVERAGE) <= 0.07 for value in large.values())
    return checks, metrics
