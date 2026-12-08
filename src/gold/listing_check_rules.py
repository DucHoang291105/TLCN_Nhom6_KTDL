import math
import unicodedata


RULE_VERSION = "listing_check_v1"
MIN_PEERS = 5
LOW_PRICE_RATIO = 0.5
REPAIR_CODES = ("DQ14", "DQ15", "DQ16")
TITLE_TERMS = ("cắt lỗ", "ngộp", "giảm sâu", "bán gấp")


def positive(value):
    return value is not None and math.isfinite(value) and value > 0


def price_delta(previous, current):
    if not (positive(previous) and positive(current)):
        return None, None, None
    delta = current - previous
    direction = "INCREASE" if delta > 0 else "DECREASE" if delta < 0 else "UNCHANGED"
    return delta, delta / previous, direction


def observation_gap(previous_index, current_index):
    if previous_index is None or current_index is None:
        return None
    return current_index - previous_index - 1


def valid_interval(lower, upper):
    return positive(lower) and positive(upper) and lower <= upper


def valid_shap(base_value, predicted, contributions):
    if base_value is None or not math.isfinite(base_value) or not positive(predicted) or not contributions:
        return False
    names = [item["feature"] for item in contributions]
    values = [item["contribution"] for item in contributions]
    return (all(names) and len(set(names)) == len(names)
            and all(value is not None and math.isfinite(value) for value in values)
            and math.isclose(base_value + math.fsum(values), predicted, rel_tol=1e-9, abs_tol=0.01))


def top_shap(contributions):
    if not contributions or any(not item["feature"] or item["contribution"] is None
                                or not math.isfinite(item["contribution"]) for item in contributions):
        return None
    return sorted(contributions, key=lambda item: (-abs(item["contribution"]), item["feature"]))[:3]


def evaluate_check(row):
    missing, flags, questions = [], [], []

    def flag(code, reason, question):
        flags.append((code, reason, question))
        questions.append((code, question))

    if not positive(row["price"]):
        missing.append("ASKING_PRICE_UNAVAILABLE")
    if not positive(row["area"]):
        missing.append("AREA_UNAVAILABLE")
    if not row["ad_url"]:
        missing.append("ORIGINAL_URL_UNAVAILABLE")
    if not row["commute_destinations"]:
        missing.append("ROAD_DISTANCE_UNAVAILABLE")
    peers = row["peer_n"]
    median = row["peer_median_price_per_m2"]
    if peers is None:
        missing.append("BENCHMARK_UNAVAILABLE")
    elif peers < MIN_PEERS:
        missing.append("BENCHMARK_FEWER_THAN_5")
    elif not all(positive(row[key]) for key in (
        "peer_p25_price_per_m2", "peer_median_price_per_m2", "peer_p75_price_per_m2"
    )):
        missing.append("BENCHMARK_QUARTILES_UNAVAILABLE")
    elif positive(row["price_per_m2"]) and row["price_per_m2"] / median < LOW_PRICE_RATIO:
        flag("LOW_ASKING_PRICE", f"Giá chào/m² dưới {LOW_PRICE_RATIO:.0%} trung vị nhóm {peers} tin.",
             "Anh/chị xác nhận giúp giá đang chào và lý do chênh lệch so với các tin tương đồng?")
    if row["location_precision"] != "COORDINATE":
        missing.append("EXACT_COORDINATES_UNAVAILABLE")
        flag("LOCATION_NEEDS_CONFIRMATION", "Dữ liệu chưa có tọa độ chính xác của tin.",
             "Anh/chị cho em xin địa chỉ hoặc vị trí chính xác được không ạ?")
    if not row["title_has_legal"]:
        questions.append(("LEGAL_NOT_MENTIONED", "Nhà đã có sổ riêng chưa và hiện đứng tên ai ạ?"))
    if row["dup_link_count"]:
        reason = f"Có {row['dup_link_count']} tin nghi cùng căn ở nguồn khác."
        if row["price_discrepancy_count"]:
            reason += f" Có {row['price_discrepancy_count']} tin ghi giá chào khác."
        flag("CROSS_SOURCE_DUP_SUSPECT", reason,
             "Anh/chị xác nhận giúp đây có đúng cùng một căn và giá đang chào là bao nhiêu ạ?")
    repairs = [code for code in REPAIR_CODES if code in (row["dq_reasons"] or [])]
    if repairs:
        flag("PRICE_OR_AREA_DQ", f"Silver ghi nhận mã chất lượng {', '.join(repairs)}.",
             "Anh/chị xác nhận giúp diện tích và giá chính xác của tin?")
    title = unicodedata.normalize("NFC", row["title"] or "").casefold()
    keywords = [term for term in TITLE_TERMS if term in title]
    if keywords:
        flag("TITLE_PROMOTIONAL_LANGUAGE", f"Tiêu đề có cụm từ: {', '.join(keywords)}.",
             "Giá trước khi giảm là bao nhiêu và giá hiện tại còn đúng như tin không ạ?")
    if row["price_change_count"]:
        flag("OBSERVED_PRICE_CHANGE", f"Lịch sử SCD2 ghi nhận {row['price_change_count']} lần giá thay đổi.",
             "Giá đang chào hiện tại là bao nhiêu ạ?")
    if row["history_scope"] == "HISTORICAL_ONLY":
        missing.append("HISTORICAL_HAS_NO_CRAWL_SERIES")
    elif row["observation_count"] == 1:
        missing.append("SINGLE_OBSERVATION")
    if not positive(row["model_predicted_price_per_m2"]):
        missing.append("MODEL_REFERENCE_UNAVAILABLE")
    if not valid_interval(row["model_interval_lower_per_m2"], row["model_interval_upper_per_m2"]):
        missing.append("MODEL_INTERVAL_80_UNAVAILABLE")
    if not row["model_segment_reliability"]:
        missing.append("MODEL_SEGMENT_RELIABILITY_UNAVAILABLE")
    if not row["model_shap_top3"]:
        missing.append("MODEL_SHAP_UNAVAILABLE")
    return missing, flags, questions
