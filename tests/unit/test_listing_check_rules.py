import math

import pytest

from src.common.table_fingerprints import GRAINS
from src.gold.listing_check_rules import evaluate_check, observation_gap, price_delta, top_shap, valid_interval, valid_shap
from src.orchestration.pipeline import DAG_TASK_COUNT, STAGES


@pytest.fixture
def listing():
    return dict(price=1_000_000_000, area=50, ad_url="https://example.org/listing",
                commute_destinations=[{"destination_id": "work", "road_km": 6}],
                peer_n=10, peer_p25_price_per_m2=20_000_000, peer_median_price_per_m2=40_000_000,
                peer_p75_price_per_m2=60_000_000, price_per_m2=20_000_000, location_precision="COORDINATE",
                title_has_legal=True, dup_link_count=0, price_discrepancy_count=0, dq_reasons=[], title="Nhà ở",
                price_change_count=0, history_scope="CRAWL", observation_count=3,
                model_predicted_price_per_m2=25_000_000, model_interval_lower_per_m2=20_000_000,
                model_interval_upper_per_m2=30_000_000, model_segment_reliability="SUPPORTED",
                model_shap_top3=[{"feature": "area", "contribution": 5_000_000}])


def test_missing_fields_are_explicit_and_small_group_cannot_raise_low_price_flag(listing):
    listing.update(price=None, area=None, ad_url=None, commute_destinations=[], peer_n=4, price_per_m2=1,
                   location_precision="DISTRICT", observation_count=1, model_predicted_price_per_m2=None,
                   model_interval_lower_per_m2=None, model_interval_upper_per_m2=None,
                   model_segment_reliability=None, model_shap_top3=None)
    missing, flags, questions = evaluate_check(listing)
    assert missing == ["ASKING_PRICE_UNAVAILABLE", "AREA_UNAVAILABLE", "ORIGINAL_URL_UNAVAILABLE",
                       "ROAD_DISTANCE_UNAVAILABLE", "BENCHMARK_FEWER_THAN_5", "EXACT_COORDINATES_UNAVAILABLE",
                       "SINGLE_OBSERVATION", "MODEL_REFERENCE_UNAVAILABLE", "MODEL_INTERVAL_80_UNAVAILABLE",
                       "MODEL_SEGMENT_RELIABILITY_UNAVAILABLE", "MODEL_SHAP_UNAVAILABLE"]
    assert [item[0] for item in flags] == ["LOCATION_NEEDS_CONFIRMATION"]
    assert questions == [(flags[0][0], flags[0][2])]


def test_flags_have_evidence_and_questions_and_are_repeatable(listing):
    assert evaluate_check(listing) == ([], [], [])  # Exactly 50% is outside the flag threshold.
    listing.update(price_per_m2=19_000_000, dup_link_count=2, price_discrepancy_count=1, title_has_legal=False,
                   title="CẮT LỖ bán gấp", dq_reasons=["DQ16", "DQ08", "DQ14", "DQ15"], price_change_count=2)
    result = evaluate_check(listing)
    missing, flags, questions = result
    assert missing == [] and evaluate_check(listing) == result
    assert [item[0] for item in flags] == ["LOW_ASKING_PRICE", "CROSS_SOURCE_DUP_SUSPECT", "PRICE_OR_AREA_DQ",
                                           "TITLE_PROMOTIONAL_LANGUAGE", "OBSERVED_PRICE_CHANGE"]
    assert "1 tin ghi giá chào khác" in flags[1][1]
    assert "DQ14, DQ15, DQ16" in flags[2][1]
    assert {code for code, _ in questions} == {code for code, _, _ in flags} | {"LEGAL_NOT_MENTIONED"}
    assert all(reason and (code, question) in questions for code, reason, question in flags)


def test_historical_and_observation_gaps_keep_separate_semantics(listing):
    listing.update(history_scope="HISTORICAL_ONLY", observation_count=1)
    assert evaluate_check(listing)[0] == ["HISTORICAL_HAS_NO_CRAWL_SERIES"]
    assert observation_gap(None, 4) is None
    assert observation_gap(None, None) is None
    assert observation_gap(4, 5) == 0
    assert observation_gap(4, 8) == 3


@pytest.mark.parametrize("before,after,output", [
    (None, 5, (None, None, None)), (5, None, (None, None, None)), (0, 5, (None, None, None)),
    (10, 8, (-2, -0.2, "DECREASE")), (10, 12, (2, 0.2, "INCREASE")), (10, 10, (0, 0, "UNCHANGED")),
])
def test_delta_never_turns_missing_into_price_change(before, after, output):
    assert price_delta(before, after) == output


def test_model_contract_additivity_uses_all_terms_before_top_three():
    terms = [{"feature": key, "contribution": val} for key, val in [("a", 5), ("c", -3), ("b", 3), ("d", 1)]]
    assert valid_shap(94, 100, terms)
    assert valid_shap(94, 100.004, terms)
    assert not valid_shap(94, 100.02, terms)
    top = top_shap(terms)
    assert [r["feature"] for r in top] == ["a", "b", "c"]
    assert not valid_shap(94, 100, top)
    assert not valid_shap(94, 100, terms + [terms[0]])
    assert not valid_shap(94, 100, [{"feature": "bad", "contribution": math.nan}])
    assert valid_interval(10, 10) and not valid_interval(None, 10) and not valid_interval(11, 10)


def test_listing_check_registered_in_pipeline_and_fingerprints():
    assert DAG_TASK_COUNT == 31
    gold = [name for name, _ in STAGES["gold"]]
    assert gold[-1] == "verify_gold" and gold.index("land_price_ref") < gold.index("listing_check") < gold.index("verify_gold")
    assert len(GRAINS) == 48
    assert GRAINS["gold.dim_land_price_hcm_2026"] == ["land_price_row_id"]
    assert GRAINS["gold.fact_listing_check"] == ["source_id"]
    assert GRAINS["gold.ev_listing_price_history"] == ["source_id", "batch_id"]
    assert GRAINS["gold.ev_listing_dup_links"] == ["source_id", "peer_source_id"]
