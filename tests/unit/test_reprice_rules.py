"""BQ4 (price cut within 14 days): label rules on a toy panel, and the wiring of the pipeline step."""

import pytest

from src.gold.reprice_rules import CLAIM_COLUMNS, CLAIMS, EXPLAIN, HORIZON_DAYS, RAW_COLUMNS, SPARK_FEATURES
from src.orchestration.pipeline import LOCAL_JOBS, STAGES


def test_bq4_steps_run_in_order_before_gold_verification():
    gold = [name for name, _ in STAGES["gold"]]
    assert gold.index("listing_check") < gold.index("reprice_snapshot") < gold.index("reprice_model") < gold.index("reprice_score")
    assert gold.index("reprice_score") + 1 == gold.index("verify_gold")
    apps = {app for jobs in STAGES.values() for _, app in jobs}
    assert LOCAL_JOBS <= apps


def test_claims_are_shared_with_the_model_and_the_explanation():
    assert [c for c, _, _ in CLAIMS] == CLAIM_COLUMNS
    assert EXPLAIN["loi_rao"] == CLAIM_COLUMNS
    assert set(CLAIM_COLUMNS) <= set(RAW_COLUMNS)
    assert {"cut_within_14d", "label_known"} <= set(SPARK_FEATURES)


def toy_panel():
    pd = pytest.importorskip("pandas")
    pytest.importorskip("sklearn")
    rows = []
    # a: cut 5% four days later; b: cut 60% (an entry error, not a cut) and then never seen again;
    # c: no cut, still seen 15 days later; d: no cut, gone after 4 days (outcome unknown).
    for sid, prices in {"batdongsan_1": [100, 95, 95, 95, 95, 95], "batdongsan_2": [100, 40],
                        "batdongsan_3": [100, 100, 100, 100, 100, 100], "batdongsan_4": [100, 100]}.items():
        for i, price in enumerate(prices):
            rows.append({"source": "batdongsan", "source_id": sid, "snapshot_date": pd.Timestamp("2026-10-01") + pd.Timedelta(days=4 * i),
                         "price": float(price) * 1e9, "area": 50.0, "rooms": None, "page": 1, "category_label": "Căn hộ chung cư",
                         "province_name": "Hồ Chí Minh", "has_district": 1, "area_band_key": 2, **{c: 0 for c in CLAIM_COLUMNS}})
    return pd.DataFrame(rows).sort_values(["source_id", "snapshot_date"]).reset_index(drop=True)


def test_label_counts_cuts_of_1_to_50_percent_and_known_outcomes_only():
    pd = pytest.importorskip("pandas")
    df = toy_panel()
    from src.quality.bq4_reprice_model import build_features, derive

    df = derive(build_features(df))
    first = df[df["snapshot_date"] == df["snapshot_date"].min()].set_index("source_id")
    assert first.loc["batdongsan_1", "y"] == 1 and first.loc["batdongsan_1", "known"]
    assert first.loc["batdongsan_2", "y"] == 0 and not first.loc["batdongsan_2", "known"]
    assert first.loc["batdongsan_3", "y"] == 0 and first.loc["batdongsan_3", "known"]
    assert first.loc["batdongsan_4", "y"] == 0 and not first.loc["batdongsan_4", "known"]
    # No row is labelled when its 14-day window runs past the last crawl.
    last = df["snapshot_date"].max()
    assert not df.loc[df["snapshot_date"] + pd.Timedelta(days=HORIZON_DAYS) > last, "known"].any()
    # Features use the past only: the cut is counted on the crawl where it is seen.
    a = df[df["source_id"] == "batdongsan_1"].sort_values("snapshot_date")
    assert a["prior_cuts"].tolist() == [0, 1, 1, 1, 1, 1]
    assert a["days_since_change"].tolist() == [-1, 0, 4, 8, 12, 16]


def test_scores_of_the_forest_are_summed_in_one_thread():
    pytest.importorskip("pandas")
    pytest.importorskip("sklearn")
    from src.quality.bq4_reprice_model import models, repeatable

    for name, model in models().items():
        assert repeatable(model) is model
        assert model.steps[-1][1].get_params().get("n_jobs", 1) in (1, None), name
