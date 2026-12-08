import math
import random
from collections import defaultdict

from src.gold.price_model_rules import (
    INTERCEPT, MIN_LEVEL_TRAIN_ROWS, OTHER_LOCATION, build_vocabulary, cholesky, cholesky_solve, column_means,
    design_indices, fit_ridge, inverse_diagonal, listing_terms, log_residual_sse, location_level, normal_equation_entries,
    predict_log, premium_pct, regression_metrics,
)


def close(a, b, tol=1e-6):
    return math.isclose(a, b, rel_tol=tol, abs_tol=tol)


def test_location_level_prefers_district_then_province_then_other():
    assert location_level(MIN_LEVEL_TRAIN_ROWS, 0, 12, "Hà Nội") == "d:12"
    assert location_level(MIN_LEVEL_TRAIN_ROWS - 1, MIN_LEVEL_TRAIN_ROWS, 12, "Hà Nội") == "p:Hà Nội"
    assert location_level(3, 4, 12, "Hà Nội") == OTHER_LOCATION
    assert location_level(3, 50, 12, None) == OTHER_LOCATION


def test_location_level_province_only_has_own_level_and_same_fallbacks():
    assert location_level(MIN_LEVEL_TRAIN_ROWS, 0, 5, "Đà Nẵng", province_only=True) == "prov:5"
    assert location_level(MIN_LEVEL_TRAIN_ROWS, 0, 5, "Đà Nẵng") == "d:5"
    assert location_level(3, MIN_LEVEL_TRAIN_ROWS, 5, "Đà Nẵng", province_only=True) == "p:Đà Nẵng"
    assert location_level(3, 4, 5, "Đà Nẵng", province_only=True) == OTHER_LOCATION


def test_listing_terms_include_unknown_rooms_and_only_true_flags():
    terms = listing_terms("d:7", 3, -1, {"title_has_legal": True, "title_has_elevator": False})
    assert terms == ["location=d:7", "area_band=3", "room_band=-1", "flag=title_has_legal"]


def test_vocabulary_drops_most_frequent_level_per_factor():
    counts = {
        "location=d:1": 50, "location=d:2": 30, "area_band=2": 10, "area_band=3": 70,
        "room_band=-1": 40, "room_band=2": 40, "flag=title_has_legal": 5, "flag=title_has_elevator": 0,
    }
    vocab = build_vocabulary(counts)
    assert vocab.terms[0] == INTERCEPT

    assert set(vocab.references) == {"location=d:1", "area_band=3", "room_band=-1"}
    assert "location=d:1" not in vocab.terms and "location=d:2" in vocab.terms
    assert "flag=title_has_legal" in vocab.terms
    assert "flag=title_has_elevator" not in vocab.terms


def test_design_indices_reference_and_unseen_levels():
    vocab = build_vocabulary({"location=d:1": 9, "location=d:2": 5, "area_band=3": 9, "room_band=2": 9, "flag=title_has_legal": 3})
    columns, unseen = design_indices(["location=d:1", "area_band=3", "room_band=2"], vocab)
    assert columns == [0] and unseen == 0
    columns, unseen = design_indices(["location=d:2", "area_band=3", "room_band=9", "flag=title_has_legal"], vocab)
    assert unseen == 1
    assert columns == sorted({0, vocab.index["location=d:2"], vocab.index["flag=title_has_legal"]})


def test_normal_equation_entries_upper_triangle_and_xty():
    entries = dict(normal_equation_entries([0, 2, 5], 1.5))
    assert entries[(0, 0)] == 1.0 and entries[(0, 5)] == 1.0 and entries[(5, 5)] == 1.0
    assert (5, 0) not in entries
    assert entries[(2, -1)] == 1.5


def test_cholesky_solves_small_system():
    matrix = [[4.0, 2.0, 0.6], [2.0, 5.0, 1.0], [0.6, 1.0, 3.0]]
    lower = cholesky(matrix)
    solution = cholesky_solve(lower, [1.0, 2.0, 3.0])
    for row, expected in zip(matrix, [1.0, 2.0, 3.0]):
        assert close(sum(a * x for a, x in zip(row, solution)), expected)


def test_cholesky_rejects_singular_matrix():
    try:
        cholesky([[1.0, 1.0], [1.0, 1.0]])
    except ValueError:
        return
    raise AssertionError("expected ValueError")


def _fit(rows, ridge):
    counts = defaultdict(int)
    for terms, _ in rows:
        for term in terms:
            counts[term] += 1
    vocab = build_vocabulary(counts)
    entries = defaultdict(float)
    for terms, y in rows:
        for key, value in normal_equation_entries(design_indices(terms, vocab)[0], y):
            entries[key] += value
    beta, lower = fit_ridge(entries, vocab.size, ridge)
    return vocab, beta, lower


def test_fit_recovers_known_coefficients_without_noise():
    truth = {INTERCEPT: 17.0, "location=d:2": 0.4, "area_band=4": -0.1, "flag=title_has_frontage": 0.25}
    rng = random.Random(7)
    rows = []
    for _ in range(400):
        terms = listing_terms(rng.choice(["d:1", "d:2"]), rng.choice([3, 4]), 2,
                              {"title_has_frontage": rng.random() < 0.3})
        y = truth[INTERCEPT] + sum(truth.get(term, 0.0) for term in terms)
        rows.append((terms, y))
    vocab, beta, _ = _fit(rows, ridge=0.0)
    for term, value in truth.items():
        assert close(beta[vocab.index[term]], value, 1e-9), term


def test_ridge_shrinks_terms_but_not_intercept():
    rows = [(listing_terms("d:1", 3, 2, {}), 10.0)] * 30 + [(listing_terms("d:2", 3, 2, {}), 12.0)] * 3
    vocab, beta_ols, _ = _fit(rows, ridge=0.0)
    _, beta_ridge, _ = _fit(rows, ridge=5.0)
    term = vocab.index["location=d:2"]
    assert close(beta_ols[term], 2.0)
    assert 0 < beta_ridge[term] < beta_ols[term]

    assert 9.9 < beta_ridge[0] < 10.5


def test_inverse_diagonal_matches_explicit_inverse():
    matrix = [[4.0, 1.0], [1.0, 3.0]]
    lower = cholesky(matrix)
    determinant = 4.0 * 3.0 - 1.0
    diagonal = inverse_diagonal(lower, [0, 1])
    assert close(diagonal[0], 3.0 / determinant) and close(diagonal[1], 4.0 / determinant)


def test_predict_and_premium():
    assert close(predict_log([0, 2], [17.0, 9.0, 0.1]), 17.1)
    assert close(premium_pct(math.log(1.2)), 0.2)
    assert premium_pct(0.0) == 0.0


def test_regression_metrics():
    metrics = regression_metrics([(100.0, 110.0), (200.0, 180.0), (50.0, 50.0), (0.0, 10.0)])
    assert metrics["n"] == 3
    assert close(metrics["mae"], 10.0)
    assert close(metrics["mape"], (0.1 + 0.1 + 0.0) / 3)
    assert close(metrics["median_ape"], 0.1)
    assert metrics["r2_log"] < 1.0
    perfect = regression_metrics([(100.0, 100.0), (300.0, 300.0)])
    assert perfect["r2_log"] == 1.0 and perfect["mae"] == 0.0


def test_regression_metrics_empty():
    assert regression_metrics([])["n"] == 0


def test_job_row_terms_and_labels():
    from src.gold.build_price_model import level_label, row_terms
    from src.gold.gold_common import FLAG_COLUMNS

    row = {"district_train_rows": 3, "pooled_train_rows": 40, "location_key": 9, "province_name": "Đà Nẵng",
           "location_level": "DISTRICT", "area_band_key": 2, "room_band_key": -1, "distance_to_center_km": None, "ward": None, **{column: column == "title_has_frontage" for column in FLAG_COLUMNS}}
    assert row_terms(row) == ["location=p:Đà Nẵng", "area_band=2", "room_band=-1", "flag=title_has_frontage", "dist_band=na"]
    bands = {"area": {2: "30 - 50 m²"}, "room": {-1: "Không rõ"}}
    assert level_label("location=d:9", {9: "Quận Hải Châu"}, bands) == ("Quận Hải Châu", 9)
    province_row = {**row, "district_train_rows": 30, "location_key": 4, "location_level": "PROVINCE"}
    assert row_terms(province_row)[0] == "location=prov:4"
    assert level_label("location=prov:4", {}, bands, {4: "Đà Nẵng"}) == ("Chỉ có tỉnh – Đà Nẵng", 4)
    assert level_label("area_band=2", {}, bands) == ("30 - 50 m²", None)
    assert level_label("room_band=-1", {}, bands) == ("Không rõ", None)
    assert level_label("flag=title_has_frontage", {}, bands)[0] == "Mặt tiền được nêu"
    assert level_label("intercept", {}, bands)[1] is None
    assert level_label("dist_band=0", {}, bands)[0] == "Cách trung tâm: < 3 km"
    assert level_label("dist_band=3", {}, bands)[0] == "Cách trung tâm: >= 15 km"
    assert level_label("dist_band=na", {}, bands)[0] == "Cách trung tâm: Không rõ khoảng cách"
    assert level_label("loc_size=d:9|S", {9: "Quận Hải Châu"}, bands) == ("Quận Hải Châu × nhóm diện tích S", 9)
    assert level_label("ward=d:9|Phường 1", {9: "Quận Hải Châu"}, bands) == ("Quận Hải Châu – Phường 1", 9)


def test_listing_terms_without_and_with_extra_terms():
    flags = {"title_has_legal": True}
    assert listing_terms("d:7", 3, 2, flags) == ["location=d:7", "area_band=3", "room_band=2", "flag=title_has_legal"]
    extended = listing_terms("d:7", 3, 2, flags, distance_km=5.0, ward="P1", extras=True)
    assert extended[-3:] == ["dist_band=1", "loc_size=d:7|M", "ward=d:7|P1"]
    province = listing_terms("prov:4", 6, 2, {}, distance_km=20.0, ward="P1", extras=True)
    assert province[-2:] == ["dist_band=3", "loc_size=prov:4|L"]
    assert listing_terms("other", 3, 2, {}, extras=True)[-1] == "dist_band=na"


def test_blend_config_is_valid_and_matches_selection_result():
    import json

    from src.gold.price_model_rules import BLEND_CONFIG_PATH, MODEL_CATEGORY_KEYS, RIDGE_LAMBDA, load_blend_config

    rules = load_blend_config()
    assert set(rules) == set(MODEL_CATEGORY_KEYS)
    assert all(0.0 <= rule.weight <= 1.0 for rule in rules.values())
    raw = json.loads(BLEND_CONFIG_PATH.read_text(encoding="utf-8"))["categories"]
    assert all(item["ridge"] == RIDGE_LAMBDA for item in raw.values())

    result_path = BLEND_CONFIG_PATH.parents[1] / "docs" / "validation" / "price_model_selection.json"
    if result_path.is_file():
        chosen = json.loads(result_path.read_text(encoding="utf-8"))["blend_selection"]["by_category"]
        for item in raw.values():
            selected = chosen[item["label"]]["selection"]["chosen"]
            assert (item["weight"], item["pooled_to_baseline"], item["ridge"]) == (selected["weight"], selected["pooled_to_baseline"], selected["ridge"])


def test_load_blend_config_rejects_bad_values(tmp_path):
    import json

    import pytest

    from src.gold.price_model_rules import load_blend_config

    def write(categories):
        path = tmp_path / "blend.json"
        path.write_text(json.dumps({"categories": categories}), encoding="utf-8")
        return path

    good = {str(key): {"label": "x", "ridge": 1.0, "weight": 0.5, "pooled_to_baseline": False} for key in (1, 2, 3, 4)}
    assert load_blend_config(write(good))[1].weight == 0.5
    with pytest.raises(ValueError):
        load_blend_config(write({**good, "1": {**good["1"], "weight": 1.5}}))
    with pytest.raises(ValueError):
        load_blend_config(write({**good, "2": {**good["2"], "ridge": 5.0}}))
    with pytest.raises(ValueError):
        load_blend_config(write({key: value for key, value in good.items() if key != "4"}))


def test_blend_prediction_and_pooled_terms():
    import math

    from src.gold.price_model_rules import BlendRule, blend_prediction, is_pooled_location_term

    assert [is_pooled_location_term(t) for t in ("d:1", "prov:2", "p:Hue", "other")] == [False, False, True, True]
    assert math.isclose(blend_prediction(100.0, 400.0, BlendRule(0.5, False), "d:1"), 200.0)
    assert math.isclose(blend_prediction(120.0, 80.0, BlendRule(1.0, False), "d:1"), 120.0)
    assert blend_prediction(120.0, 80.0, BlendRule(0.5, True), "p:Hue") == 80.0
    assert blend_prediction(120.0, 80.0, BlendRule(0.5, True), "other") == 80.0
    assert math.isclose(blend_prediction(100.0, 400.0, BlendRule(0.5, True), "d:1"), 200.0)


def test_coefficient_sse_uses_pure_model_prediction_not_blend():
    actual = [100.0, 200.0, 300.0]
    model = [110.0, 180.0, 330.0]
    expected = sum(math.log(a / m) ** 2 for a, m in zip(actual, model))
    assert close(log_residual_sse(zip(actual, model)), expected)

    for weight in (0.0, 0.4, 1.0):
        baseline = [120.0, 190.0, 280.0]
        blended = [math.exp(weight * math.log(m) + (1 - weight) * math.log(b)) for m, b in zip(model, baseline)]
        assert blended != model or weight == 1.0
        assert close(log_residual_sse(zip(actual, model)), expected)


def _fitted_category():
    rng = random.Random(7)
    counts = defaultdict(int)
    rows = []
    for _ in range(400):
        terms = ["location=d:%d" % rng.choice([1, 2, 3]), "area_band=%d" % rng.choice([2, 3]), "room_band=%d" % rng.choice([1, 2])]
        if rng.random() < 0.4:
            terms.append("flag=title_has_legal")
        if rng.random() < 0.3:
            terms.append("flag=title_has_elevator")
        rows.append(terms)
        for term in terms:
            counts[term] += 1
    vocab = build_vocabulary(counts)
    entries = defaultdict(float)
    for terms in rows:
        columns, _ = design_indices(terms, vocab)
        y = 3.0 + 0.2 * ("location=d:2" in terms) - 0.1 * ("flag=title_has_legal" in terms) + rng.gauss(0, 0.1)
        for key, value in normal_equation_entries(columns, y):
            entries[key] += value
    beta, _ = fit_ridge(entries, vocab.size)
    return vocab, beta, column_means(entries, vocab.size), rows


def test_column_means_are_training_shares():
    vocab, _, means, rows = _fitted_category()
    assert means[0] == 1.0
    position = vocab.index["flag=title_has_legal"]
    assert close(means[position], sum("flag=title_has_legal" in terms for terms in rows) / len(rows))


def test_shap_explanation_is_additive_and_unique():
    from src.gold.listing_check_rules import valid_shap
    from src.gold.price_model_rules import build_shap_model, shap_explain

    vocab, beta, means, rows = _fitted_category()
    model = build_shap_model(vocab, beta, means)
    for weight, baseline in ((1.0, 40.0), (0.7, 35.0), (0.4, 60.0)):
        for terms in rows[:60]:
            columns, _ = design_indices(terms, vocab)
            log_price = weight * predict_log(columns, beta) + (1 - weight) * math.log(baseline)
            predicted = round(math.exp(log_price), 2)
            base, contributions = shap_explain(model, columns, weight, baseline, predicted, False)
            names = [name for name, _ in contributions]
            assert len(set(names)) == len(names)
            assert abs(base + math.fsum(value for _, value in contributions) - predicted) < 1e-6
            assert valid_shap(base, predicted, [{"feature": n, "contribution": v} for n, v in contributions])


def test_shap_direction_follows_coefficient():
    from src.gold.price_model_rules import build_shap_model, shap_explain

    vocab, beta, means, _ = _fitted_category()
    model = build_shap_model(vocab, beta, means)
    columns, _ = design_indices(["location=d:2", "area_band=3", "room_band=2"], vocab)
    predicted = round(math.exp(predict_log(columns, beta)), 2)
    _, contributions = shap_explain(model, columns, 1.0, predicted, predicted, False)
    by_name = dict(contributions)
    assert by_name["location"] > 0
    assert by_name["flag=title_has_legal"] > 0


def test_shap_baseline_only_row():
    from src.gold.price_model_rules import BASELINE_FEATURE, build_shap_model, shap_explain

    vocab, beta, means, _ = _fitted_category()
    base, contributions = shap_explain(build_shap_model(vocab, beta, means), [0], 0.5, 50.0, 52.5, True)
    assert base == 52.5 and contributions == [(BASELINE_FEATURE, 0.0)]


def test_quantile_and_interval_bounds():
    from src.gold.price_model_rules import interval_bounds, quantile

    assert quantile([], 0.5) is None
    assert close(quantile([1, 2, 3, 4, 5], 0.25), 2.0)
    assert close(quantile([1, 2, 3, 4], 0.5), 2.5)
    lower, upper = interval_bounds(100.0, -0.2, 0.3)
    assert lower == round(100 * math.exp(-0.2), 2) and upper == round(100 * math.exp(0.3), 2)
    assert interval_bounds(100.0, 0.3, -0.2) == (lower, upper)
    assert 0 < lower <= 100.0 <= upper


def test_reliability_label_thresholds():
    from src.gold.price_model_rules import (
        RELIABILITY_HIGH_MAX_APE, RELIABILITY_MEDIUM_MAX_APE, RELIABILITY_MIN_ROWS, reliability_label,
    )

    high, medium, rows = RELIABILITY_HIGH_MAX_APE, RELIABILITY_MEDIUM_MAX_APE, RELIABILITY_MIN_ROWS
    assert high < medium
    assert reliability_label(None, 0.1) == "LOW"
    assert reliability_label(rows - 1, 0.05) == "LOW"
    assert reliability_label(rows, None) == "LOW"
    assert reliability_label(rows, high) == "HIGH"
    assert reliability_label(rows, high + 0.001) == "MEDIUM"
    assert reliability_label(rows, medium) == "MEDIUM"
    assert reliability_label(rows, medium + 0.001) == "LOW"


def test_reliability_label_weak_comparison_level_is_low():
    from src.gold.price_model_rules import RELIABILITY_MIN_ROWS, WEAK_COMPARISON_LEVELS, reliability_label

    for level in WEAK_COMPARISON_LEVELS:
        assert reliability_label(RELIABILITY_MIN_ROWS * 10, 0.05, level) == "LOW"
    assert reliability_label(RELIABILITY_MIN_ROWS * 10, 0.05, "LOC_CAT_AREA_ROOM") == "HIGH"
    assert reliability_label(RELIABILITY_MIN_ROWS * 10, 0.05, "LOC_CAT_AREA") == "HIGH"
    assert reliability_label(RELIABILITY_MIN_ROWS * 10, 0.05) == "HIGH"
