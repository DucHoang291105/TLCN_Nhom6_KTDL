"""BQ4 – will the asking price of a listing be cut within the next HORIZON_DAYS days?

The buyer's question: "should I make an offer now, or wait?". The crawl panel (Batdongsan and Guland
are crawled every 3–4 days since 22/09/2026) shows when a seller cuts the asking price, so the question
can be learned from the data.

Rows are snapshots: one listing on one crawl date.
- Label: a later crawl within HORIZON_DAYS shows the asking price at least 1% lower (a drop above 50% is
  treated as an entry error, not a cut).
- A snapshot is used only when its outcome is known: the price was cut, or the listing is still seen
  HORIZON_DAYS later. A listing that disappears earlier without a cut may have been sold or withdrawn,
  so it is left out.
- Every feature uses only what was known on the crawl date (prices seen so far, peers crawled the same day,
  cuts already seen in the market), so nothing leaks from the future.

Evaluation is rolling-origin: for each test window, the models learn only from snapshots whose label
window closed before the test window opens. Three models are compared with two simple rules:
logistic regression, random forest and histogram gradient boosting (scikit-learn, as in
bq2_model_comparison.py). The model with the best mean ROC AUC over the windows scores the listings of
the last crawl; the dashboard reads those scores.

Pipeline step between two Spark jobs (scikit-learn runs in the Airflow worker; the Spark image has no numpy):
- Input: outputs/exports/bq4_reprice_snapshot.csv, the export of gold.fact_listing_snapshot written by
  src/gold/build_reprice_snapshot.py (one row per listing × crawl date; titles reduced to claim flags). Its
  SHA-256 must match the one recorded by that job. Every feature is recomputed here in pandas from the raw
  columns and compared with Spark's; any difference stops the pipeline. The models learn from Spark's values.
- Outputs: docs/validation/bq4_reprice_model.json (evaluation, plus the fingerprints of the input and of the
  scores) and outputs/exports/bq4_reprice_scores.csv, loaded into gold.fact_reprice_score by
  src/gold/build_reprice_score.py.
Run: python -m src.quality.bq4_reprice_model (exit code 1 when a check fails).
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from datetime import datetime, timezone
from pathlib import Path

import numpy as np
import pandas as pd
from sklearn.compose import ColumnTransformer
from sklearn.ensemble import HistGradientBoostingClassifier, RandomForestClassifier
from sklearn.inspection import permutation_importance
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import average_precision_score, brier_score_loss, roc_auc_score, roc_curve
from sklearn.pipeline import make_pipeline
from sklearn.preprocessing import OneHotEncoder, StandardScaler

PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from src.common.atomic_io import file_sha256  # noqa: E402
from src.gold.reprice_rules import (  # noqa: E402
    CLAIM_COLUMNS as CLAIMS, EXPLAIN, HORIZON_DAYS, LEFT_CENSOR_DAYS, LEVELS, MAX_CUT, MAX_POSTED_DAYS, MAX_RAISE, MIN_CUT,
    MIN_PEERS, MODEL_REPORT, MOMENTUM_DAYS, NEWEST_ID_QUANTILE, PEER_GAP_CLIP, RAW_COLUMNS, SCORES_EXPORT, SNAPSHOT_EXPORT,
    SNAPSHOT_SUMMARY, SPARK_FEATURES, TEST_WINDOWS,
)

DEFAULT_INPUT = PROJECT_ROOT / SNAPSHOT_EXPORT
DEFAULT_OUTPUT = PROJECT_ROOT / MODEL_REPORT
DEFAULT_SCORES = PROJECT_ROOT / SCORES_EXPORT
DEFAULT_SUMMARY = PROJECT_ROOT / "docs/validation" / SNAPSHOT_SUMMARY

TOP_PROVINCES = 8
BOOTSTRAP_ROUNDS = 500
SEED = 7
NUMERIC = ["log_price", "log_area", "rooms", "peer_gap", "has_peer", "log_peer_n", "age_days", "left_censored", "n_obs_so_far",
           "prior_cuts", "prior_raises", "change_since_first", "days_since_change", "peer_cut_rate", "log_page", "has_district", "log_posted_days_est", *CLAIMS]
CATEGORICAL = ["source", "category_label", "province_top"]
FEATURES = NUMERIC + CATEGORICAL
# EXPLAIN (reprice_rules.py): each group of inputs is set, alone, to its typical value on the listing's site
# (median, or most frequent value), and the change of the listing's rank among the scored listings is
# that group's contribution. The site itself is kept: a listing is compared with a typical listing of its site.
ROC_GRID = np.round(np.linspace(0, 1, 21), 2)     # false-positive rates where the ROC curves are read
GAIN_STEPS = np.round(np.arange(0.1, 1.01, 0.1), 1)  # "look at the top 10%, 20%… of listings"
# Spark and pandas compute a few values with different formulas (median, 0.99 quantile): allowed rounding gap,
# relative to max(1, |value|). Counts, days and labels must be equal.
TOLERANCE = {"peer_gap": 1e-9, "change_since_first": 1e-12, "peer_cut_rate": 1e-12, "posted_days_est": 1e-6}


def load(path: Path) -> pd.DataFrame:
    df = pd.read_csv(path, low_memory=False, float_precision="round_trip")  # the exact values Spark wrote
    df["snapshot_date"] = pd.to_datetime(df["snapshot_date"])
    for column in ["has_district", *CLAIMS]:
        df[column] = df[column].astype(str).str.lower().isin(["true", "1"]).astype(int)
    return df.sort_values(["source_id", "snapshot_date"]).reset_index(drop=True)


def build_features(df: pd.DataFrame) -> pd.DataFrame:
    """Features known on each crawl date, and the label over the next HORIZON_DAYS (pandas version of
    build_reprice_snapshot.py, used to check the Spark job)."""
    g = df.groupby("source_id", sort=False)
    step = df["price"] / g["price"].shift(1) - 1
    df["step"] = step
    df["is_cut"] = step.between(-MAX_CUT, -MIN_CUT)
    df["is_raise"] = step.between(MIN_CUT, MAX_RAISE)
    df["prior_cuts"] = g["is_cut"].cumsum()
    df["prior_raises"] = g["is_raise"].cumsum()
    df["first_seen"] = g["snapshot_date"].transform("min")
    df["last_seen"] = g["snapshot_date"].transform("max")
    df["age_days"] = (df["snapshot_date"] - df["first_seen"]).dt.days
    # Listings already on the first two crawls: their true age on the site is unknown.
    df["left_censored"] = (df["first_seen"] <= df["snapshot_date"].min() + pd.Timedelta(days=LEFT_CENSOR_DAYS)).astype(int)
    df["n_obs_so_far"] = g.cumcount() + 1
    df["change_since_first"] = df["price"] / g["price"].transform("first") - 1
    changed = df["snapshot_date"].where(df["is_cut"] | df["is_raise"])
    df["days_since_change"] = (df["snapshot_date"] - changed.groupby(df["source_id"]).ffill()).dt.days.fillna(-1)

    # Price per m² against the peers crawled the same day.
    df["ppm2"] = df["price"] / df["area"]
    key = ["source", "snapshot_date", "category_label", "province_name", "area_band_key"]
    median, count = df.groupby(key)["ppm2"].transform("median"), df.groupby(key)["ppm2"].transform("size")
    gap = np.where(count >= MIN_PEERS, df["ppm2"] / median - 1, np.nan)
    df["has_peer"] = (~np.isnan(gap)).astype(int)
    df["peer_gap"] = np.nan_to_num(gap, nan=0.0).clip(*PEER_GAP_CLIP)
    df["peer_n"] = count

    # Market momentum: share of listings of the same site, type and province cut in the last MOMENTUM_DAYS.
    market = ["source", "category_label", "province_name"]
    daily = (df.groupby(market + ["snapshot_date"]).agg(n=("is_cut", "size"), k=("is_cut", "sum")).reset_index()
             .sort_values("snapshot_date"))
    parts = []
    for _, part in daily.groupby(market):
        rolled = part.set_index("snapshot_date")[["n", "k"]].rolling(f"{MOMENTUM_DAYS}D").sum()
        parts.append(part.assign(peer_cut_rate=(rolled["k"] / rolled["n"]).to_numpy())[market + ["snapshot_date", "peer_cut_rate"]])
    df = df.merge(pd.concat(parts), on=market + ["snapshot_date"], how="left")

    # Posting order: both sites number listings in the order they are posted, so the distance to the newest
    # number seen so far estimates how long ago a listing was posted, also for listings already on the first
    # crawl. Numbers per day come from the crawls before the first test window only.
    df["id_num"] = pd.to_numeric(df["source_id"].str.rsplit("_", n=1).str[-1], errors="coerce")
    newest = (df.groupby(["source", "snapshot_date"])["id_num"].quantile(NEWEST_ID_QUANTILE).groupby(level=0).cummax()
              .rename("newest_id").reset_index())
    df = df.merge(newest, on=["source", "snapshot_date"], how="left")
    before = newest[newest["snapshot_date"] < pd.Timestamp(TEST_WINDOWS[0][0])]
    span = before.groupby("source").agg(d0=("snapshot_date", "min"), d1=("snapshot_date", "max"),
                                        i0=("newest_id", "min"), i1=("newest_id", "max"))
    per_day = ((span["i1"] - span["i0"]) / (span["d1"] - span["d0"]).dt.days).rename("ids_per_day")
    df = df.merge(per_day, left_on="source", right_index=True, how="left")
    df["posted_days_est"] = ((df["newest_id"] - df["id_num"]) / df["ids_per_day"]).clip(0, MAX_POSTED_DAYS).fillna(-1)

    # Label: a cut on a later crawl within HORIZON_DAYS; known if cut, or still seen HORIZON_DAYS later.
    later = df[["source_id", "snapshot_date", "price"]].reset_index().merge(
        df[["source_id", "snapshot_date", "price"]].rename(columns={"snapshot_date": "d2", "price": "p2"}), on="source_id")
    later = later[(later["d2"] > later["snapshot_date"]) & (later["d2"] <= later["snapshot_date"] + pd.Timedelta(days=HORIZON_DAYS))]
    cut = later[(later["p2"] <= later["price"] * (1 - MIN_CUT)) & (later["p2"] >= later["price"] * (1 - MAX_CUT))]["index"].unique()
    df["cut_within_14d"] = df.index.isin(cut).astype(int)
    window_closed = df["snapshot_date"] + pd.Timedelta(days=HORIZON_DAYS) <= df["snapshot_date"].max()
    df["label_known"] = (window_closed & ((df["cut_within_14d"] == 1)
                                          | (df["last_seen"] >= df["snapshot_date"] + pd.Timedelta(days=HORIZON_DAYS)))).astype(int)
    return df


def derive(df: pd.DataFrame) -> pd.DataFrame:
    """Model inputs on a log scale, and the label under the names used below."""
    df["log_peer_n"] = np.log1p(df["peer_n"])
    df["log_posted_days_est"] = np.log1p(df["posted_days_est"].clip(lower=0))
    df["log_price"], df["log_area"] = np.log(df["price"]), np.log(df["area"])
    df["log_page"] = np.log1p(df["page"].fillna(0))
    df["rooms"] = df["rooms"].fillna(-1)
    df["y"] = df["cut_within_14d"].astype(int)
    df["known"] = df["label_known"].astype(bool)
    return df


def match_spark(panel: pd.DataFrame, spark: pd.DataFrame) -> tuple[pd.DataFrame, dict, bool]:
    """Compare the features recomputed here with Spark's, row by row; then keep Spark's values."""
    keys = ["source_id", "snapshot_date"]
    both = panel.merge(spark[keys + SPARK_FEATURES], on=keys, how="outer", suffixes=("", "_spark"), indicator=True)
    report = {"rows_pandas": int(len(panel)), "rows_spark": int(len(spark)),
              "rows_unmatched": int((both["_merge"] != "both").sum()), "max_abs_diff": {}}
    ok = report["rows_unmatched"] == 0 and len(panel) == len(spark)
    both = both[both["_merge"] == "both"]
    for column in SPARK_FEATURES:
        mine, theirs = both[column].astype(float), both[f"{column}_spark"].astype(float)
        diff = float(np.nanmax(np.abs(mine - theirs))) if len(both) else 0.0
        relative = float(np.nanmax(np.abs(mine - theirs) / np.maximum(1.0, np.abs(theirs)))) if len(both) else 0.0
        same_missing = bool((mine.isna() == theirs.isna()).all())
        report["max_abs_diff"][column] = diff
        ok = ok and same_missing and relative <= TOLERANCE.get(column, 0.0)
    merged = panel.drop(columns=SPARK_FEATURES).merge(spark[keys + SPARK_FEATURES], on=keys, how="inner")
    return merged, report, bool(ok)


def models() -> dict:
    linear = ColumnTransformer([("num", StandardScaler(), NUMERIC), ("cat", OneHotEncoder(handle_unknown="ignore"), CATEGORICAL)])
    trees = ColumnTransformer([("num", "passthrough", NUMERIC),
                               ("cat", OneHotEncoder(handle_unknown="ignore", sparse_output=False), CATEGORICAL)])
    return {
        "Hồi quy logistic": make_pipeline(linear, LogisticRegression(max_iter=3000)),
        "Rừng ngẫu nhiên": make_pipeline(trees, RandomForestClassifier(n_estimators=400, min_samples_leaf=20, n_jobs=-1,
                                                                       random_state=SEED)),
        "Gradient boosting": make_pipeline(trees, HistGradientBoostingClassifier(learning_rate=0.05, max_iter=300, min_samples_leaf=40,
                                                                                early_stopping=True, random_state=SEED)),
    }


def repeatable(model):
    """The fitted model with single-thread prediction. A forest grows the same trees on any number of threads, but its
    threads add up the tree probabilities in any order, which moves the last digit between two identical builds."""
    last = model.steps[-1][1]
    if "n_jobs" in last.get_params():
        last.set_params(n_jobs=1)
    return model


RULES = {  # simple rules a buyer could apply without a model
    "Luật: tin rao càng cao so với nhóm càng dễ hạ": lambda d: d["peer_gap"].to_numpy(),
    "Luật: tin đã hạ giá / rao lâu dễ hạ tiếp": lambda d: (d["prior_cuts"] * 100 + d["age_days"]).to_numpy(float),
}


def metrics(y: np.ndarray, p: np.ndarray, groups: np.ndarray, rng: np.random.Generator) -> dict:
    """ROC AUC with a 95% interval from a bootstrap over listings, PR AUC, Brier, and the top-10% hit rate."""
    order = np.argsort(-p, kind="stable")
    top = y[order[:max(1, int(round(0.1 * len(y))))]].mean()
    top20 = y[order[:max(1, int(round(0.2 * len(y))))]]
    uniq, inverse = np.unique(groups, return_inverse=True)
    members = [np.flatnonzero(inverse == i) for i in range(len(uniq))]
    draws = []
    for _ in range(BOOTSTRAP_ROUNDS):
        idx = np.concatenate([members[i] for i in rng.integers(0, len(uniq), len(uniq))])
        if 0 < y[idx].sum() < len(idx):
            draws.append(roc_auc_score(y[idx], p[idx]))
    lo, hi = np.percentile(draws, [2.5, 97.5])
    proba = p.min() >= 0 and p.max() <= 1
    return {"roc_auc": round(float(roc_auc_score(y, p)), 4), "roc_auc_ci95": [round(float(lo), 4), round(float(hi), 4)],
            "pr_auc": round(float(average_precision_score(y, p)), 4),
            "brier": round(float(brier_score_loss(y, p)), 4) if proba else None,
            "top10_cut_rate": round(float(top), 4), "lift_top10": round(float(top / y.mean()), 2),
            "top20_cut_rate": round(float(top20.mean()), 4), "top20_recall": round(float(top20.sum() / y.sum()), 4)}


def curves(y: np.ndarray, p: np.ndarray) -> dict:
    """ROC curve read at ROC_GRID, and the share of all cuts found in the top 10%, 20%… of listings."""
    fpr, tpr, _ = roc_curve(y, p)
    order = np.argsort(-p, kind="stable")
    found = np.cumsum(y[order]) / y.sum()
    return {"roc_tpr": [round(float(v), 4) for v in np.interp(ROC_GRID, fpr, tpr)],
            "gains": [round(float(found[max(1, int(round(k * len(y)))) - 1]), 4) for k in GAIN_STEPS]}


def rate_by(frame: pd.DataFrame, bands: pd.Series, min_rows: int = 200) -> dict:
    return {str(b): {"rows": int(len(part)), "cut_rate": round(float(part["y"].mean()), 4)}
            for b, part in frame.groupby(bands, observed=True) if len(part) >= min_rows}


def paired_auc_difference(y, p_a, p_b, groups, rng) -> list[float]:
    """95% interval of AUC(a) − AUC(b) on the same bootstrap draws of listings."""
    uniq, inverse = np.unique(groups, return_inverse=True)
    members = [np.flatnonzero(inverse == i) for i in range(len(uniq))]
    diffs = []
    for _ in range(BOOTSTRAP_ROUNDS):
        idx = np.concatenate([members[i] for i in rng.integers(0, len(uniq), len(uniq))])
        if 0 < y[idx].sum() < len(idx):
            diffs.append(roc_auc_score(y[idx], p_a[idx]) - roc_auc_score(y[idx], p_b[idx]))
    return [round(float(v), 4) for v in np.percentile(diffs, [2.5, 97.5])]


def with_top_provinces(frame: pd.DataFrame, top: pd.Index) -> pd.DataFrame:
    frame = frame.copy()
    frame["province_top"] = np.where(frame["province_name"].isin(top), frame["province_name"], "Khác")
    return frame


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--input", type=Path, default=DEFAULT_INPUT)
    parser.add_argument("--output", type=Path, default=DEFAULT_OUTPUT)
    parser.add_argument("--scores", type=Path, default=DEFAULT_SCORES)
    parser.add_argument("--snapshot-summary", type=Path, default=DEFAULT_SUMMARY)
    args = parser.parse_args()
    rng = np.random.default_rng(SEED)
    checks: dict[str, bool] = {}

    # The input must be the export written by the Spark job of this run (same bytes, same rows).
    spark_rows = load(args.input)
    snapshot = json.loads(args.snapshot_summary.read_text(encoding="utf-8"))
    source_file = {"file": SNAPSHOT_EXPORT, "sha256": file_sha256(args.input), "rows": int(len(spark_rows)),
                   "max_snapshot_date": str(spark_rows["snapshot_date"].max().date())}
    checks["input_is_the_snapshot_export"] = (snapshot.get("status") == "PASS"
                                              and snapshot["export"]["sha256"] == source_file["sha256"]
                                              and snapshot["export"]["rows"] == source_file["rows"]
                                              and snapshot["export"]["max_snapshot_date"] == source_file["max_snapshot_date"])
    # Every feature recomputed here from the raw columns, compared with Spark's; the models use Spark's values.
    panel = build_features(spark_rows[RAW_COLUMNS].copy())
    panel, feature_check, checks["features_match_spark"] = match_spark(panel, spark_rows)
    if not all(checks.values()):  # stop before training; the score loader then rejects the old report
        print(json.dumps({"input": source_file, "feature_check": feature_check, "checks": checks}, ensure_ascii=False, indent=2))
        raise SystemExit("BQ4 input checks failed: " + ", ".join(k for k, v in checks.items() if not v))
    panel = derive(panel)
    data = panel[panel["known"]].copy()

    origins, last = [], None
    for start, end in TEST_WINDOWS:
        start, end = pd.Timestamp(start), pd.Timestamp(end)
        train = data[data["snapshot_date"] + pd.Timedelta(days=HORIZON_DAYS) <= start]
        test = data[data["snapshot_date"].between(start, end)]
        top = train["province_name"].value_counts().index[:TOP_PROVINCES]
        train, test = with_top_provinces(train, top), with_top_provinces(test, top)
        checks[f"no_label_overlap_{start.date()}"] = bool((train["snapshot_date"] + pd.Timedelta(days=HORIZON_DAYS)).max() <= start)
        y, groups = test["y"].to_numpy(), test["source_id"].to_numpy()
        result = {"train_snapshots": [str(train["snapshot_date"].min().date()), str(train["snapshot_date"].max().date())],
                  "test_snapshots": [str(test["snapshot_date"].min().date()), str(test["snapshot_date"].max().date())],
                  "train_rows": int(len(train)), "train_listings": int(train["source_id"].nunique()),
                  "train_cut_rate": round(float(train["y"].mean()), 4),
                  "test_rows": int(len(test)), "test_listings": int(test["source_id"].nunique()),
                  "test_cut_rate": round(float(y.mean()), 4),
                  "test_cut_rate_by_source": {s: round(float(v), 4) for s, v in test.groupby("source")["y"].mean().items()},
                  "models": {}}
        predictions, rule_scores = {}, {}
        for name, rule in RULES.items():
            rule_scores[name] = rule(test)
            result["models"][name] = metrics(y, rule_scores[name], groups, rng)
        for name, model in models().items():
            model.fit(train[FEATURES], train["y"])
            predictions[name] = model.predict_proba(test[FEATURES])[:, 1]
            result["models"][name] = metrics(y, predictions[name], groups, rng)
            result["models"][name]["roc_auc_by_source"] = {
                s: round(float(roc_auc_score(y[test["source"].to_numpy() == s], predictions[name][test["source"].to_numpy() == s])), 4)
                for s in test["source"].unique() if test.loc[test["source"] == s, "y"].nunique() == 2}
        base = "Hồi quy logistic"
        for name in predictions:
            if name != base:
                result["models"][name]["auc_minus_logistic_ci95"] = paired_auc_difference(y, predictions[name], predictions[base], groups, rng)
        origins.append(result)
        last = (train, test, predictions, rule_scores)

    # Model choice: the best mean ROC AUC over the test windows.
    names = list(models())
    mean_auc = {n: round(float(np.mean([o["models"][n]["roc_auc"] for o in origins])), 4) for n in names}
    chosen = max(mean_auc, key=mean_auc.get)

    # Last window: what each score level meant, permutation importance, and the peer-gap check (Knight, 2002).
    train, test, predictions, rule_scores = last
    y_last = test["y"].to_numpy()
    curve = {name: curves(y_last, score) for name, score in {**predictions, **rule_scores}.items()}
    rank = pd.Series(predictions[chosen]).rank(pct=True).to_numpy()
    decile = np.minimum(10, np.floor(rank * 10).astype(int) + 1)  # 10 = the 10% highest scores
    deciles = [{"decile": int(d), "rows": int((decile == d).sum()), "cut_rate": round(float(y_last[decile == d].mean()), 4)}
               for d in range(1, 11)]
    level = np.select([rank > LEVELS[0][1], rank > LEVELS[1][1]], [LEVELS[0][0], LEVELS[1][0]], LEVELS[2][0])
    level_rates = {lv: {"rows": int((level == lv).sum()), "cut_rate": round(float(test["y"].to_numpy()[level == lv].mean()), 4)}
                   for lv, _ in LEVELS}
    # The site explains much of the score, so the same levels are also read inside each site.
    level_rates_by_source = {s: {lv: {"rows": int(((level == lv) & (test["source"].to_numpy() == s)).sum()),
                                      "cut_rate": round(float(test["y"].to_numpy()[(level == lv) & (test["source"].to_numpy() == s)].mean()), 4)}
                                 for lv, _ in LEVELS if ((level == lv) & (test["source"].to_numpy() == s)).any()}
                             for s in sorted(test["source"].unique())}
    fitted = models()[chosen].fit(train[FEATURES], train["y"])
    importance = permutation_importance(fitted, test[FEATURES], test["y"], scoring="roc_auc", n_repeats=5, random_state=SEED)
    importance = sorted(((f, round(float(v), 4)) for f, v in zip(FEATURES, importance.importances_mean)), key=lambda x: -x[1])
    bands = pd.cut(data["peer_gap"].where(data["has_peer"] == 1), [-1, -0.1, 0.1, 0.3, 10],
                   labels=["1. Thấp hơn nhóm > 10%", "2. Trong ±10%", "3. Cao hơn nhóm 10–30%", "4. Cao hơn nhóm > 30%"])
    knight = {str(b): {"rows": int(len(part)), "cut_rate": round(float(part["y"].mean()), 4)}
              for b, part in data.groupby(bands, observed=True)}
    # Batdongsan only (the site where cuts are frequent enough): observed cut rates by simple traits.
    bds = data[data["source"] == "batdongsan"]
    describe = {
        "posted": rate_by(bds, pd.cut(bds["posted_days_est"].where(bds["posted_days_est"] >= 0), [-1, 7, 30, 90, 180, 365, 1e5],
                                      labels=["1. Dưới 1 tuần", "2. 1–4 tuần", "3. 1–3 tháng", "4. 3–6 tháng", "5. 6–12 tháng",
                                              "6. Trên 1 năm"])),
        "prior_cuts": rate_by(bds, pd.cut(bds["prior_cuts"], [-1, 0, 1, 100],
                                          labels=["1. Chưa hạ lần nào", "2. Đã hạ 1 lần", "3. Đã hạ từ 2 lần"])),
        "market": rate_by(bds, pd.cut(bds["peer_cut_rate"], [-1, 0.05, 0.10, 0.20, 1],
                                      labels=["1. Dưới 5%", "2. 5–10%", "3. 10–20%", "4. Từ 20%"])),
    }
    # How deep a cut usually is, between two crawls (all cuts seen in the panel).
    cuts = panel[panel["is_cut"]]
    cut_depth = {s: {"cuts": int(len(part)), "median_pct": round(float(-part["step"].median() * 100), 1),
                     "p25_pct": round(float(-part["step"].quantile(0.75) * 100), 1),
                     "p75_pct": round(float(-part["step"].quantile(0.25) * 100), 1)}
                 for s, part in cuts.groupby("source")}
    # A finding about the market (Knight, 2002), not a check of the computation: it does not stop the pipeline.
    findings = {"higher_markup_cut_more_often":
                knight.get("4. Cao hơn nhóm > 30%", {}).get("cut_rate", 0) > knight.get("1. Thấp hơn nhóm > 10%", {}).get("cut_rate", 1)}

    # Final model: every labelled snapshot; scores for the listings of the last crawl of each site.
    top = data["province_name"].value_counts().index[:TOP_PROVINCES]
    final_train = with_top_provinces(data, top)
    final = repeatable(models()[chosen].fit(final_train[FEATURES], final_train["y"]))
    latest = panel[panel["snapshot_date"] == panel.groupby("source")["snapshot_date"].transform("max")]
    latest = with_top_provinces(latest, top).reset_index(drop=True)
    # One score per listing of the last crawl; the listing's features are in gold.fact_listing_snapshot.
    scores = pd.DataFrame({"source_id": latest["source_id"], "snapshot_date": latest["snapshot_date"].dt.strftime("%Y-%m-%d"),
                           "model_name": chosen, "cut_probability": final.predict_proba(latest[FEATURES])[:, 1]})
    # Explanations (see EXPLAIN): contributions in rank points among the scored listings.
    ranked = np.sort(scores["cut_probability"].to_numpy())
    rank_of = lambda p: np.searchsorted(ranked, p, side="right") / len(ranked) * 100  # noqa: E731
    own = rank_of(scores["cut_probability"].to_numpy())
    typical = {src: {f: (part[f].median() if f in NUMERIC else part[f].mode().iloc[0]) for f in FEATURES}
               for src, part in latest.groupby("source")}
    def typical_of(features: list[str]) -> pd.DataFrame:
        frame = latest[FEATURES].copy()
        for f in features:
            frame[f] = latest["source"].map(lambda src: typical[src][f]).to_numpy()
        return frame
    for key, features in EXPLAIN.items():
        scores[f"contrib_{key}"] = np.round(own - rank_of(final.predict_proba(typical_of(features))[:, 1])).astype(int)
    scores["typical_rank_pct"] = np.round(rank_of(final.predict_proba(typical_of([f for f in FEATURES if f != "source"]))[:, 1])).astype(int)
    rank = scores["cut_probability"].rank(pct=True)  # ties share their mean rank
    scores["rank_pct"] = rank * 100
    scores["reprice_level"] = np.select([rank > LEVELS[0][1], rank > LEVELS[1][1]], [1, 2], 3)
    scores["level_label"] = np.select([rank > LEVELS[0][1], rank > LEVELS[1][1]], [LEVELS[0][0], LEVELS[1][0]], LEVELS[2][0])
    args.scores.parent.mkdir(parents=True, exist_ok=True)
    partial = args.scores.with_name(args.scores.name + ".partial")
    scores.to_csv(partial, index=False)  # full precision: the Gold verification recomputes the ranks
    os.replace(partial, args.scores)
    scores_file = {"file": SCORES_EXPORT, "sha256": file_sha256(args.scores), "rows": int(len(scores))}
    checks["scores_are_probabilities"] = bool(scores["cut_probability"].between(0, 1).all())
    checks["one_score_per_listing"] = bool(scores["source_id"].is_unique)
    # Example for the dashboard: the highest-ranked Batdongsan house or flat in TP.HCM up to 15 tỷ, with a district,
    # a peer group and a past cut (a listing a household could buy, with a story to read).
    pool = latest.assign(rank=rank.to_numpy())[
        (latest["source"] == "batdongsan") & (latest["province_name"] == "Hồ Chí Minh") & (latest["has_district"] == 1)
        & (latest["has_peer"] == 1) & (latest["prior_cuts"] >= 1) & (latest["price"] <= 15e9)
        & latest["category_label"].isin(["Nhà phố / nhà riêng", "Căn hộ chung cư"])]
    example = pool.sort_values(["rank", "source_id"], ascending=[False, True])["source_id"].iloc[0] if len(pool) else None

    result = {
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "question": "Tin đang rao có bị hạ giá chào trong 14 ngày tới không?",
        "definition": {"horizon_days": HORIZON_DAYS, "cut": f"giá chào ở một lần crawl sau thấp hơn {MIN_CUT:.0%}–{MAX_CUT:.0%}",
                       "known_outcome": "đã hạ giá, hoặc tin vẫn được thấy sau đủ 14 ngày",
                       "sources": sorted(panel["source"].unique().tolist())},
        "data": {"panel_rows": int(len(panel)), "panel_listings": int(panel["source_id"].nunique()),
                 "labelled_rows": int(len(data)), "labelled_listings": int(data["source_id"].nunique()),
                 "cut_rate": round(float(data["y"].mean()), 4),
                 "cut_rate_by_source": {s: round(float(v), 4) for s, v in data.groupby("source")["y"].mean().items()},
                 "crawl_dates": [str(panel["snapshot_date"].min().date()), str(panel["snapshot_date"].max().date())]},
        "test_windows": origins,
        "mean_roc_auc": mean_auc,
        "chosen_model": chosen,
        "levels_last_window": level_rates,
        "levels_last_window_by_source": level_rates_by_source,
        "curves_last_window": {"roc_fpr": ROC_GRID.tolist(), "gain_steps": GAIN_STEPS.tolist(), "by_model": curve},
        "deciles_last_window": deciles,
        "batdongsan_cut_rate_by": describe,
        "explanation_groups": EXPLAIN,
        "example_listing": example,
        "cut_depth_pct": cut_depth,
        "posting_numbers_per_day": {s: round(float(v)) for s, v in
                                    panel.groupby("source")["ids_per_day"].first().items()},
        "permutation_importance_last_window": importance[:12],
        "cut_rate_by_peer_gap": knight,
        "scores": {"rows": int(len(scores)), "crawl_dates": sorted(scores["snapshot_date"].unique().tolist()),
                   "by_level": scores["level_label"].value_counts().sort_index().to_dict()},
        "input": source_file,
        "feature_check": feature_check,
        "scores_file": scores_file,
        "findings": findings,
        "checks": checks,
        "status": "PASS" if all(checks.values()) else "FAIL",
    }
    args.output.write_text(json.dumps(result, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    print(json.dumps({"mean_roc_auc": mean_auc, "chosen": chosen, "levels": level_rates, "feature_check": feature_check,
                      "checks": checks, "status": result["status"]}, ensure_ascii=False, indent=2))
    if result["status"] != "PASS":
        raise SystemExit("BQ4 model checks failed: " + ", ".join(k for k, v in checks.items() if not v))


if __name__ == "__main__":
    main()
