"""Rules of BQ4 – will the asking price of a listing be cut within the next HORIZON_DAYS days?

Shared by the Spark job that builds the snapshots (build_reprice_snapshot.py), the model
(src/quality/bq4_reprice_model.py), the job that loads the scores (build_reprice_score.py), the Gold
verification (verify_reprice.py) and the dashboards, so all of them use the same definitions.
"""

from __future__ import annotations

SOURCES = ("batdongsan", "guland")    # the sites crawled every 3–4 days (Nhadatvui has a single crawl)
HORIZON_DAYS = 14
MIN_CUT, MAX_CUT = 0.01, 0.5           # a cut: 1% to 50% below the earlier price (above 50%: an entry error)
MAX_RAISE = 1.0                        # a raise: 1% to 100% above the previous crawl
MIN_PEERS = 5                          # peers crawled the same day: same site, type, province and area band
PEER_GAP_CLIP = (-0.9, 3.0)
MOMENTUM_DAYS = 15                     # market momentum: cuts seen in the last 15 days, same site, type, province
LEFT_CENSOR_DAYS = 3                   # listings first seen within 3 days of the first crawl: true age unknown
NEWEST_ID_QUANTILE = 0.99              # the newest listing number seen on a crawl (robust to a few odd numbers)
MAX_POSTED_DAYS = 3650
TEST_WINDOWS = (("2026-10-09", "2026-10-20"), ("2026-10-23", "2026-11-06"))
LEVELS = (("1. Cao", 0.8), ("2. Trung bình", 0.5), ("3. Thấp", 0.0))  # by rank among the scored listings

# Words in the title (column in Gold, label on the dashboards, regular expression on the lower-cased NFC title).
CLAIMS = (
    ("claim_distress", "1. Ngộp / cắt lỗ / hạ giá", "ngộp|cắt lỗ|hạ giá|giảm sâu"),
    ("claim_urgent", "2. Gấp / cần tiền", "(?<!gấp )gấp(?! (đôi|ba|[0-9]))|kẹt tiền|cần tiền"),  # not "gấp đôi", "gấp 3"
    ("claim_cheap", "3. Giá rẻ / rẻ nhất", "giá rẻ|rẻ nhất"),
    ("claim_good_price", "4. Giá tốt", "giá tốt"),
    ("claim_owner", "5. Chính chủ", "chính chủ"),
)
CLAIM_COLUMNS = [column for column, _, _ in CLAIMS]

# Explanation of one listing: each group of inputs is set, alone, to its typical value on the listing's site,
# and the change of the listing's rank among the scored listings is that group's contribution.
EXPLAIN = {
    "gia_so_nhom": ["peer_gap", "has_peer"],
    "doi_gia": ["change_since_first", "prior_cuts", "prior_raises", "days_since_change"],
    "thoi_gian": ["log_posted_days_est", "age_days", "n_obs_so_far", "left_censored"],
    "thi_truong": ["peer_cut_rate"],
    "canh_tranh": ["log_peer_n"],
    "gia_dt": ["log_price", "log_area", "rooms"],
    "loai_hinh": ["category_label"],
    "vi_tri": ["province_top", "has_district"],
    "trang": ["log_page"],
    "loi_rao": CLAIM_COLUMNS,
}

# Columns of the snapshot export read by the model: what was seen on each crawl, and the features built by Spark.
RAW_COLUMNS = ["source", "source_id", "snapshot_date", "price", "area", "rooms", "page", "category_label", "province_name",
               "has_district", "area_band_key", *CLAIM_COLUMNS]
SPARK_FEATURES = ["prior_cuts", "prior_raises", "age_days", "left_censored", "n_obs_so_far", "change_since_first",
                  "days_since_change", "has_peer", "peer_gap", "peer_n", "peer_cut_rate", "posted_days_est",
                  "cut_within_14d", "label_known"]
SNAPSHOT_EXPORT = "outputs/exports/bq4_reprice_snapshot.csv"
SCORES_EXPORT = "outputs/exports/bq4_reprice_scores.csv"
MODEL_REPORT = "docs/validation/bq4_reprice_model.json"
SNAPSHOT_SUMMARY = "gold_reprice_snapshot_summary.json"
