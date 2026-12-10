from __future__ import annotations

import argparse
import json
import re
import unicodedata
import zlib
from collections import Counter
from pathlib import Path

import numpy as np
import pandas as pd
from scipy import sparse
from sklearn.ensemble import HistGradientBoostingRegressor, RandomForestRegressor
from scipy import stats
from sklearn.linear_model import Ridge

PROJECT_ROOT = Path(__file__).resolve().parents[2]
DEFAULT_INPUT = PROJECT_ROOT / "outputs/exports/price_model_dataset.csv"
DEFAULT_OUTPUT = PROJECT_ROOT / "docs/validation/bq2_model_comparison.json"

FLAGS = ["title_has_legal", "title_has_furnished", "title_has_frontage", "title_has_elevator", "title_has_car_access"]
BLEND_WEIGHT = {1: 0.7, 2: 0.8, 3: 0.4, 4: 0.4}
MIN_LEVEL_ROWS = 20
MIN_EXTRA_TERM_ROWS = 30
SIZE_GROUP = {1: "S", 2: "S", 3: "M", 4: "M", 5: "L", 6: "L"}
DISTANCE_EDGES = (3.0, 7.0, 15.0)
TRAIN_END = "2026-09-22"
CALIBRATION = ("2026-09-25", "2026-10-16")
TEST_START = "2026-10-27"
TITLE_VOCABULARY = 300
BOOTSTRAP_ROUNDS = 1000
SEED = 7
TITLE_STOPWORDS = {
    "ban", "can", "nha", "gap", "gia", "tot", "re", "chinh", "chu", "ty", "trieu", "m2", "m", "dt", "o", "tai", "va", "co",
    "cho", "voi", "duong", "quan", "q", "phuong", "p", "tp", "huyen", "x", "lh", "nhanh", "dep", "ngay",
}
PRICE_CLAIM_WORDS = {
    "ty", "tr", "trieu", "gia", "re", "gap", "cat", "lo", "ngop", "bank", "giam", "chot", "hoi", "thuong", "luong", "bot",
    "chiet", "khau", "uu", "dai", "thanh", "ly", "chinh", "dau", "tu", "hon", "kenh", "ket", "tien", "von", "bao", "ngay",
    "sieu", "cuc", "hot", "dong", "nhanh", "vang", "loc", "tt", "tl", "thoa",
}
DUPLICATE_RULE = (0.02, 0.03, 0.35)


def fold(value):
    text = unicodedata.normalize("NFKD", str(value))
    text = "".join(char for char in text if not unicodedata.combining(char))
    text = text.replace("đ", "d").replace("Đ", "D").casefold()
    return re.sub(r"\s+", " ", re.sub(r"[^a-z0-9]+", " ", text)).strip()


def title_tokens(title):
    return frozenset(word for word in fold(title).split() if word not in TITLE_STOPWORDS and len(word) > 1)


def load(path):
    df = pd.read_csv(path, low_memory=False)
    df = df[df["split"].notna()].copy().reset_index(drop=True)
    df["first_seen"] = pd.to_datetime(df["first_seen_date"])
    df["y"] = np.log(df["price_per_m2"])
    df["log_area"] = np.log(df["area"])
    df["cat"] = df["property_category_key"].astype(int)
    df["province_only"] = df["location_level"] == "PROVINCE"
    for flag in FLAGS:
        df[flag] = df[flag].astype(int)
    df["ward"] = df["ward"].astype("string")
    df["tokens"] = [title_tokens(title) for title in df["title"]]
    return df


def time_partition(df):
    part = np.full(len(df), "gap", dtype=object)
    part[df["first_seen"] <= TRAIN_END] = "train"
    part[(df["first_seen"] >= CALIBRATION[0]) & (df["first_seen"] <= CALIBRATION[1])] = "calibration"
    part[df["first_seen"] >= TEST_START] = "test"
    return pd.Series(part, index=df.index)


def trim_bounds(df, mask):
    return {cat: (g["y"].quantile(0.01), g["y"].quantile(0.99)) for cat, g in df[mask].groupby("cat")}


def inside_bounds(df, bounds):
    low = df["cat"].map(lambda cat: bounds[cat][0])
    high = df["cat"].map(lambda cat: bounds[cat][1])
    return (df["y"] >= low) & (df["y"] <= high)


def distance_band(distance):
    if pd.isna(distance):
        return "na"
    for index, edge in enumerate(DISTANCE_EDGES):
        if distance < edge:
            return str(index)
    return str(len(DISTANCE_EDGES))


def location_terms(df, fit_mask):
    fit = df[fit_mask]
    district_rows = fit.groupby(["cat", "location_key"]).size().rename("district_rows")
    district = df.join(district_rows, on=["cat", "location_key"])["district_rows"].fillna(0).values
    small = fit.join(district_rows, on=["cat", "location_key"])
    small = small[small["district_rows"] < MIN_LEVEL_ROWS]
    province_rows = small.groupby(["cat", "province_name"]).size().rename("province_rows")
    province = df.join(province_rows, on=["cat", "province_name"])["province_rows"].fillna(0).values
    own = np.where(df["province_only"], "prov:", "d:") + df["location_key"].astype(str)
    pooled = np.where((province >= MIN_LEVEL_ROWS) & df["province_name"].notna(), "p:" + df["province_name"].astype(str), "other")
    return pd.Series(np.where(district >= MIN_LEVEL_ROWS, own, pooled), index=df.index)


def term_lists(df, fit_mask):
    location = location_terms(df, fit_mask)
    bands = df["distance_to_center_km"].map(distance_band)
    rows = []
    for loc, area_band, room_band, flags, band, ward in zip(location, df["area_band_key"], df["room_band_key"],
                                                            df[FLAGS].values, bands, df["ward"]):
        terms = [f"location={loc}", f"area_band={area_band}", f"room_band={int(room_band)}", f"dist_band={band}"]
        terms += [f"flag={name}" for name, value in zip(FLAGS, flags) if value]
        group = SIZE_GROUP.get(area_band)
        if loc.startswith(("d:", "prov:")) and group:
            terms.append(f"loc_size={loc}|{group}")
        if pd.notna(ward) and loc.startswith("d:"):
            terms.append(f"ward={loc}|{ward}")
        rows.append(terms)
    return rows


def design_matrix(term_rows, vocabulary):
    indptr, indices = [0], []
    for terms in term_rows:
        indices.extend(vocabulary[t] for t in terms if t in vocabulary)
        indptr.append(len(indices))
    return sparse.csr_matrix((np.ones(len(indices)), indices, indptr), shape=(len(term_rows), len(vocabulary)))


def ridge_hedonic(df, fit_mask):
    terms = term_lists(df, fit_mask)
    prediction = np.full(len(df), np.nan)
    for cat in sorted(df["cat"].unique()):
        in_cat = (df["cat"] == cat).values
        fit_cat = in_cat & fit_mask.values
        counts = Counter()
        for index in np.where(fit_cat)[0]:
            counts.update(terms[index])
        vocabulary = {}
        for term, count in counts.items():
            if term.startswith(("loc_size=", "ward=")) and count < MIN_EXTRA_TERM_ROWS:
                continue
            vocabulary[term] = len(vocabulary)
        matrix = design_matrix(terms, vocabulary)
        model = Ridge(alpha=1.0, solver="sparse_cg", max_iter=2000, tol=1e-6).fit(matrix[fit_cat], df.loc[fit_cat, "y"].values)
        prediction[in_cat] = model.predict(matrix[in_cat])
    return prediction


def peer_baseline(df, fit_mask):
    fit = df[fit_mask]
    levels = [["cat", "location_key", "area_band_key", "room_band_key"], ["cat", "location_key", "area_band_key"],
              ["cat", "location_key"], ["cat"]]
    base = np.full(len(df), np.nan)
    level = np.full(len(df), "", dtype=object)
    names = ["LOC_CAT_AREA_ROOM", "LOC_CAT_AREA", "LOC_CAT", "CAT"]
    for name, keys in zip(names, levels):
        source = fit
        if "area_band_key" in keys:
            source = source[source["area_band_key"] != -1]
        if "room_band_key" in keys:
            source = source[source["room_band_key"] != -1]
        groups = source.groupby(keys)["price_per_m2"].agg(["median", "size"])
        if keys != ["cat"]:
            groups = groups[groups["size"] >= 5]
        found = df.join(groups["median"], on=keys)["median"].values
        fresh = np.isnan(base) & ~np.isnan(found)
        level[fresh] = name
        base = np.where(np.isnan(base), found, base)
    return np.log(base), level


def blend(df, model_log, base_log):
    weight = df["cat"].map(BLEND_WEIGHT).values
    return weight * model_log + (1 - weight) * base_log


def target_encoding(df, keys, fit_mask, prior, smoothing, folds=5):
    key = df[keys].astype(str).agg("|".join, axis=1).values
    fit_index = np.where(fit_mask.values)[0]
    fold = np.random.RandomState(0).randint(0, folds, len(fit_index))
    y = df["y"].values
    prior = np.asarray(prior)

    def stats(index):
        return pd.DataFrame({"k": key[index], "y": y[index]}).groupby("k")["y"].agg(["sum", "count"])

    full = stats(fit_index)
    total = np.nan_to_num(full["sum"].reindex(key).values)
    count = np.nan_to_num(full["count"].reindex(key).values)
    encoded = (total + smoothing * prior) / (count + smoothing)
    for number in range(folds):
        held, rest = fit_index[fold == number], fit_index[fold != number]
        part = stats(rest)
        total = np.nan_to_num(part["sum"].reindex(key[held]).values)
        count = np.nan_to_num(part["count"].reindex(key[held]).values)
        encoded[held] = (total + smoothing * prior[held]) / (count + smoothing)
    return encoded


def feature_frame(df, fit_mask):
    frame = pd.DataFrame(index=df.index)
    category_mean = df[fit_mask].groupby("cat")["y"].mean()
    frame["te_province"] = target_encoding(df, ["cat", "province_name"], fit_mask, df["cat"].map(category_mean).values, 30)
    frame["te_location"] = target_encoding(df, ["cat", "location_key"], fit_mask, frame["te_province"].values, 15)
    work = df[["cat", "y"]].copy()
    work["ward_key"] = df["location_key"].astype(str) + "|" + df["ward"].fillna("NA").astype(str)
    work["size_key"] = df["location_key"].astype(str) + "|" + df["area_band_key"].map(SIZE_GROUP).fillna("U")
    frame["te_ward"] = target_encoding(work, ["cat", "ward_key"], fit_mask, frame["te_location"].values, 15)
    frame["te_size"] = target_encoding(work, ["cat", "size_key"], fit_mask, frame["te_location"].values, 15)
    frame["log_area"] = df["log_area"]
    frame["rooms"] = df["rooms"]
    frame["distance"] = df["distance_to_center_km"]
    frame["area_band"] = df["area_band_key"]
    frame["room_band"] = df["room_band_key"]
    for flag in FLAGS:
        frame[flag] = df[flag]
    frame["cat"] = df["cat"]
    frame["province_only"] = df["province_only"].astype(int)
    return frame


def title_frame(df, features, fit_mask):
    counter = Counter()
    for index in np.where(fit_mask.values)[0]:
        counter.update(w for w in df["tokens"].iat[index] if re.fullmatch(r"[a-z]+", w) and w not in PRICE_CLAIM_WORDS)
    vocabulary = {word: i for i, (word, _) in enumerate(counter.most_common(TITLE_VOCABULARY))}
    matrix = np.zeros((len(df), len(vocabulary)), dtype=np.int8)
    for row, tokens in enumerate(df["tokens"]):
        for word in tokens:
            column = vocabulary.get(word)
            if column is not None:
                matrix[row, column] = 1
    words = pd.DataFrame(matrix, columns=[f"w_{w}" for w in vocabulary], index=features.index)
    return pd.concat([features, words], axis=1)


def knn_comparables(df, fit_mask, query_mask, k=12, area_scale=0.2):
    y, log_area, rooms = df["y"].values, df["log_area"].values, df["rooms"].values
    prediction = np.full(len(df), np.nan)
    fit, query = df[fit_mask], df[query_mask]

    def run(query_index, reference_index):
        distance = np.abs(log_area[query_index][:, None] - log_area[reference_index][None, :]) / area_scale
        rq, rr = rooms[query_index][:, None], rooms[reference_index][None, :]
        both = ~np.isnan(rq) & ~np.isnan(rr)
        distance = distance + np.where(both, 0.5 * (np.abs(rq - rr) > 0), 0.0)
        kk = min(k, len(reference_index))
        nearest = np.argpartition(distance, kk - 1, axis=1)[:, :kk]
        weight = 1.0 / (0.05 + np.take_along_axis(distance, nearest, axis=1))
        return (y[reference_index][nearest] * weight).sum(axis=1) / weight.sum(axis=1)

    def fill(query_rows, reference, minimum, limit=None):
        for key, group in query_rows.groupby(list(reference["keys"])):
            rows = reference["groups"].get(key)
            if rows is None or len(rows) < minimum:
                continue
            if limit and len(rows) > limit:
                rows = rows[np.random.RandomState(0).permutation(len(rows))[:limit]]
            index = group.index.values
            step = 1000 if limit else 2000
            for start in range(0, len(index), step):
                prediction[index[start:start + step]] = run(index[start:start + step], rows)

    levels = [(["cat", "location_key"], k, None), (["cat", "province_name"], k, None), (["cat"], 1, 8000)]
    for keys, minimum, limit in levels:
        reference = {"keys": keys, "groups": {key: g.index.values for key, g in fit.groupby(keys)}}
        pending = query[np.isnan(prediction[query.index.values])]
        if len(pending):
            fill(pending, reference, minimum, limit)
    return prediction


def duplicate_flags(df, query_mask, reference_mask, rule=DUPLICATE_RULE):
    area_tol, price_tol, min_jaccard = rule
    flags = np.zeros(len(df), dtype=bool)
    reference = df[reference_mask & (df["price"] > 0)]
    reference_groups = {key: g for key, g in reference.groupby(["cat", "location_key"])}
    for key, group in df[query_mask & (df["price"] > 0)].groupby(["cat", "location_key"]):
        ref = reference_groups.get(key)
        if ref is None:
            continue
        order = np.argsort(ref["area"].values)
        ref_area, ref_price, ref_tokens = ref["area"].values[order], ref["price"].values[order], ref["tokens"].values[order]
        area, price, tokens = group["area"].values, group["price"].values, group["tokens"].values
        low = np.searchsorted(ref_area, area * (1 - area_tol) - 1e-9)
        high = np.searchsorted(ref_area, area * (1 + area_tol) / (1 - area_tol) + 1e-9)
        hit = np.zeros(len(group), dtype=bool)
        for i in range(len(group)):
            for j in range(low[i], min(high[i], len(ref_area))):
                if abs(area[i] - ref_area[j]) > area_tol * max(area[i], ref_area[j]):
                    continue
                if abs(price[i] - ref_price[j]) > price_tol * max(price[i], ref_price[j]):
                    continue
                union = len(tokens[i] | ref_tokens[j])
                if union and len(tokens[i] & ref_tokens[j]) / union >= min_jaccard:
                    hit[i] = True
                    break
        flags[group.index.values] = hit
    return flags


def evaluate_split(df, y, train, test_source, params):
    bounds = trim_bounds(df, train)
    clean = inside_bounds(df, bounds)
    fit = train & clean
    baseline, _ = peer_baseline(df, fit)
    ridge = blend(df, ridge_hedonic(df, fit), baseline)
    features = feature_frame(df, fit)
    model = HistGradientBoostingRegressor(early_stopping=False, random_state=0, **params).fit(features[fit], y[fit])
    mask = (test_source & clean & ~np.isnan(baseline)).values
    return {"rows": int(mask.sum()), **{name: regression_metrics(y[mask], p[mask])
                                        for name, p in [("baseline", baseline), ("ridge_blend", ridge), ("boosting", model.predict(features))]}}


def spatial_train_mask(df, level):
    unit = df["location_key"].astype(str)
    if level == "ward":
        unit = unit + "|" + df["ward"].fillna("").astype(str)
    bucket = unit.map(lambda text: (zlib.crc32(f"{SEED}|{text}".encode("utf-8")) % 100))
    return bucket < 80, int(unit.nunique())


def duplicate_groups(df, rule=DUPLICATE_RULE):
    area_tol, price_tol, min_jaccard = rule
    parent = np.arange(len(df))

    def find(item):
        while parent[item] != item:
            parent[item] = parent[parent[item]]
            item = parent[item]
        return item

    usable = df[df["price"] > 0]
    for _, group in usable.groupby(["cat", "location_key"]):
        order = np.argsort(group["area"].values, kind="stable")
        index = group.index.values[order]
        area, price, tokens = group["area"].values[order], group["price"].values[order], group["tokens"].values[order]
        upper = np.searchsorted(area, area * (1 + area_tol) / (1 - area_tol) + 1e-9, side="right")
        for i in range(len(index)):
            for j in range(i + 1, upper[i]):
                if abs(area[i] - area[j]) > area_tol * max(area[i], area[j]):
                    continue
                if abs(price[i] - price[j]) > price_tol * max(price[i], price[j]):
                    continue
                union = len(tokens[i] | tokens[j])
                if union and len(tokens[i] & tokens[j]) / union >= min_jaccard:
                    parent[find(index[i])] = find(index[j])
    raw = np.array([find(item) for item in range(len(df))])
    return pd.Series(np.arange(len(df))).groupby(raw).transform("min").values


def paired_tests(y, predictions, rows, reference, names):
    reference_error = np.abs(np.exp(predictions[reference][rows]) - np.exp(y[rows]))
    result = {}
    for name in names:
        error = np.abs(np.exp(predictions[name][rows]) - np.exp(y[rows]))
        difference = error - reference_error
        test = stats.wilcoxon(difference, zero_method="wilcox", alternative="two-sided")
        result[name] = {
            "rows": int(len(rows)),
            "mean_abs_error_difference_million_per_m2": round(float(difference.mean() / 1e6), 4),
            "median_abs_error_difference_million_per_m2": round(float(np.median(difference) / 1e6), 4),
            "share_listings_with_lower_error": round(float(np.mean(difference < 0)), 4),
            "wilcoxon_statistic": float(test.statistic),
            "wilcoxon_p_value": float(test.pvalue),
        }
    return result


def regression_metrics(y, p):
    ratio = np.exp(p - y)
    ape = np.abs(ratio - 1)
    return {
        "rows": int(len(y)),
        "mae_million_per_m2": round(float(np.mean(np.abs(np.exp(p) - np.exp(y))) / 1e6), 4),
        "median_ape": round(float(np.median(ape)), 4),
        "mean_ape": round(float(np.mean(ape)), 4),
        "r2_log": round(float(1 - ((y - p) ** 2).sum() / ((y - y.mean()) ** 2).sum()), 4),
        "share_within_25pct": round(float(np.mean(ape <= 0.25)), 4),
        "mean_log_bias": round(float(np.mean(p - y)), 4),
    }


def metric_vector(y, p):
    ape = np.abs(np.exp(p - y) - 1)
    return np.array([np.mean(np.abs(np.exp(p) - np.exp(y))) / 1e6, np.median(ape), np.mean(ape <= 0.25),
                     1 - ((y - p) ** 2).sum() / ((y - y.mean()) ** 2).sum()])


def paired_bootstrap(y, predictions, rows, reference):
    rng = np.random.RandomState(SEED)
    names = [name for name in predictions if name != reference]
    point = {name: metric_vector(y[rows], predictions[name][rows]) - metric_vector(y[rows], predictions[reference][rows]) for name in names}
    draws = {name: [] for name in names}
    for _ in range(BOOTSTRAP_ROUNDS):
        sample = rows[rng.randint(0, len(rows), len(rows))]
        base = metric_vector(y[sample], predictions[reference][sample])
        for name in names:
            draws[name].append(metric_vector(y[sample], predictions[name][sample]) - base)
    labels = ["mae_million_per_m2", "median_ape", "share_within_25pct", "r2_log"]
    result = {}
    for name in names:
        draw = np.array(draws[name])
        result[name] = {label: {"difference": round(float(point[name][i]), 4),
                                "ci95": [round(float(np.percentile(draw[:, i], 2.5)), 4), round(float(np.percentile(draw[:, i], 97.5)), 4)]}
                        for i, label in enumerate(labels)}
    return result


def fit_boosting(x, y, fit_mask, calibration_mask):
    best = None
    for rate, leaves, l2 in [(0.05, 31, 1.0), (0.05, 63, 5.0), (0.03, 63, 5.0)]:
        model = HistGradientBoostingRegressor(learning_rate=rate, max_leaf_nodes=leaves, l2_regularization=l2, max_iter=1500,
                                              early_stopping=False, random_state=0).fit(x[fit_mask], y[fit_mask])
        scores = [(i + 1, np.mean(np.abs(p - y[calibration_mask]))) for i, p in enumerate(model.staged_predict(x[calibration_mask])) if i % 25 == 24]
        iterations, score = min(scores, key=lambda item: item[1])
        if best is None or score < best[0]:
            best = (score, rate, leaves, l2, iterations)
    _, rate, leaves, l2, iterations = best
    params = {"learning_rate": rate, "max_leaf_nodes": leaves, "l2_regularization": l2, "max_iter": iterations}
    model = HistGradientBoostingRegressor(early_stopping=False, random_state=0, **params).fit(x[fit_mask], y[fit_mask])
    return model, params


def conformal_interval(y, low, high, calibration, test, alpha):
    scores = np.maximum(low[calibration] - y[calibration], y[calibration] - high[calibration])
    shift = np.quantile(scores, min(1.0, (1 - alpha) * (1 + 1 / len(scores))))
    lower, upper = low - shift, high + shift
    covered = (y[test] >= lower[test]) & (y[test] <= upper[test])
    return {"nominal": round(1 - alpha, 2), "coverage": round(float(np.mean(covered)), 4),
            "median_upper_to_lower_price_ratio": round(float(np.median(np.exp(upper - lower)[test])), 3),
            "conformal_shift_log": round(float(shift), 4)}, lower, upper


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--input", type=Path, default=DEFAULT_INPUT)
    parser.add_argument("--output", type=Path, default=DEFAULT_OUTPUT)
    args = parser.parse_args()

    df = load(args.input)
    y = df["y"].values
    part = time_partition(df)
    train = part == "train"
    bounds = trim_bounds(df, train)
    clean = inside_bounds(df, bounds)
    fit = train & clean

    baseline, baseline_level = peer_baseline(df, fit)
    ridge = ridge_hedonic(df, fit)
    predictions = {"baseline": baseline, "ridge_blend": blend(df, ridge, baseline)}
    calibration = ((part == "calibration") & clean & ~np.isnan(baseline)).values
    test = ((part == "test") & clean & ~np.isnan(baseline)).values

    features = feature_frame(df, fit)
    predictions["knn_comparables"] = knn_comparables(df, fit, part.isin(["calibration", "test"]))
    forest = RandomForestRegressor(n_estimators=150, min_samples_leaf=5, max_features=0.5, n_jobs=-1, random_state=0)
    forest.fit(features.fillna(-1)[fit], y[fit])
    predictions["random_forest"] = forest.predict(features.fillna(-1))
    boosting, params = fit_boosting(features, y, fit.values, calibration)
    predictions["boosting"] = boosting.predict(features)
    with_title = title_frame(df, features, fit)
    boosting_title = HistGradientBoostingRegressor(early_stopping=False, random_state=0, **params).fit(with_title[fit], y[fit])
    predictions["boosting_title_words"] = boosting_title.predict(with_title)

    result = {
        "split": {"train": f"first seen up to {TRAIN_END}", "calibration": f"{CALIBRATION[0]} to {CALIBRATION[1]}",
                  "test": f"from {TEST_START}", "rows": {k: int(v) for k, v in part.value_counts().items()},
                  "test_rows_after_trim": int(test.sum())},
        "boosting_parameters": params,
        "metrics": {name: {"calibration": regression_metrics(y[calibration], p[calibration]), "test": regression_metrics(y[test], p[test])}
                    for name, p in predictions.items()},
    }

    nearest = duplicate_flags(df, (part == "test").values, part.isin(["train", "calibration"]).values)
    kept = test & ~nearest
    result["repost_check"] = {
        "share_of_test_with_near_duplicate_earlier": round(float(nearest[test].mean()), 4),
        "ridge_blend_without_them": regression_metrics(y[kept], predictions["ridge_blend"][kept]),
        "boosting_title_words_without_them": regression_metrics(y[kept], predictions["boosting_title_words"][kept]),
    }

    rows = np.where(test)[0]
    result["paired_tests_vs_baseline"] = paired_tests(y, predictions, rows, "baseline", ["ridge_blend", "boosting", "boosting_title_words"])
    result["paired_tests_boosting_title_words_vs_ridge_blend"] = paired_tests(y, predictions, rows, "ridge_blend", ["boosting_title_words"])
    result["paired_bootstrap_vs_baseline"] = paired_bootstrap(
        y, {k: predictions[k] for k in ("baseline", "ridge_blend", "boosting_title_words")}, rows, "baseline")
    result["paired_bootstrap_vs_ridge_blend"] = paired_bootstrap(y, {k: v for k, v in predictions.items() if k != "baseline"}, rows, "ridge_blend")

    hash_train = df["split"] == "train"
    result["hash_split_reference"] = evaluate_split(df, y, hash_train, df["split"] == "test", params)

    groups = duplicate_groups(df)
    group_size = pd.Series(groups).map(pd.Series(groups).value_counts()).values
    group_bucket = (groups.astype(np.int64) * 2654435761 + SEED) % 100
    group_train = pd.Series(group_bucket < 80, index=df.index)
    result["near_duplicate_groups"] = {
        "groups": int(len(np.unique(groups))),
        "rows_in_multi_row_groups": int((group_size > 1).sum()),
        "share_of_rows_in_multi_row_groups": round(float((group_size > 1).mean()), 4),
        "largest_group": int(group_size.max()),
    }
    result["group_split_reference"] = evaluate_split(df, y, group_train, ~group_train, params)

    spatial = {}
    for level in ("district", "ward"):
        spatial_train, units = spatial_train_mask(df, level)
        spatial[level] = {"units": units, "held_out_share_of_rows": round(float((~spatial_train).mean()), 4),
                          **evaluate_split(df, y, spatial_train, ~spatial_train, params)}
    result["spatial_split_reference"] = spatial
    result["spatial_split_note"] = ("whole districts (or wards) are held out: their rows are never in training, so location terms of the "
                                    "test rows are unseen and the model falls back to province or category levels; a sharper test of "
                                    "generalisation to new areas than the hash or time split")

    quantiles = {}
    for level in (0.05, 0.95, 0.10, 0.90):
        model = HistGradientBoostingRegressor(loss="quantile", quantile=level, learning_rate=0.06, max_leaf_nodes=31,
                                              l2_regularization=5.0, max_iter=400, early_stopping=False, random_state=0)
        quantiles[level] = model.fit(with_title[fit], y[fit]).predict(with_title)
    interval90, _, _ = conformal_interval(y, quantiles[0.05], quantiles[0.95], calibration, test, 0.10)
    interval80, _, _ = conformal_interval(y, quantiles[0.10], quantiles[0.90], calibration, test, 0.20)
    residual = y - predictions["ridge_blend"]
    empirical = {}
    for alpha in (0.10, 0.20):
        low, high = np.quantile(residual[calibration], [alpha / 2, 1 - alpha / 2])
        empirical[f"{int((1 - alpha) * 100)}"] = {
            "coverage": round(float(np.mean((residual[test] >= low) & (residual[test] <= high))), 4),
            "median_upper_to_lower_price_ratio": round(float(np.exp(high - low)), 3)}
    result["intervals"] = {"quantile_boosting_conformal_90": interval90, "quantile_boosting_conformal_80": interval80,
                           "ridge_blend_empirical_residual": empirical}

    frame = df.loc[test, ["cat", "source", "location_level", "province_name"]].copy()
    frame["comparison_level"] = baseline_level[test]
    frame["has_distance_to_center"] = df.loc[test, "distance_to_center_km"].notna().map({True: "yes", False: "no"})
    price = np.exp(y[test])
    edges = np.quantile(price, [0.2, 0.4, 0.6, 0.8])
    frame["price_group"] = ["Q" + str(int(np.searchsorted(edges, value, side="right")) + 1) for value in price]
    top_provinces = frame["province_name"].value_counts().head(15).index
    frame["province"] = np.where(frame["province_name"].isin(top_provinces), frame["province_name"], "other_provinces")
    for name in ("baseline", "ridge_blend", "boosting_title_words"):
        frame[name] = np.abs(np.exp(predictions[name][test] - y[test]) - 1)
        frame[f"{name}_bias"] = (y - predictions[name])[test]
    segments = {}
    for column in ("cat", "source", "location_level", "province", "price_group", "comparison_level", "has_distance_to_center"):
        grouped = frame.groupby(column).agg(rows=("cat", "size"), baseline_median_ape=("baseline", "median"),
                                            ridge_blend_median_ape=("ridge_blend", "median"),
                                            boosting_median_ape=("boosting_title_words", "median"),
                                            baseline_bias=("baseline_bias", "mean"),
                                            ridge_blend_bias=("ridge_blend_bias", "mean"),
                                            boosting_bias=("boosting_title_words_bias", "mean")).round(4)
        segments[column] = {str(k): v for k, v in grouped.to_dict("index").items()}
    result["test_segments"] = segments
    result["test_segments_note"] = ("has_distance_to_center is a proxy for listings with coordinates; price_group are quintiles of the actual price per m2 "
                                    "of the test rows; bias is mean(log actual - log predicted), positive means under-prediction")

    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(result, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    print(json.dumps({"metrics_test": {k: v["test"] for k, v in result["metrics"].items()}, "repost_check": result["repost_check"],
                      "paired_tests_vs_baseline": result["paired_tests_vs_baseline"],
                      "group_split_reference": result["group_split_reference"],
                      "spatial_split_reference": result["spatial_split_reference"], "intervals": result["intervals"]}, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
