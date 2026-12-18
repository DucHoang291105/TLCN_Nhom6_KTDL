"""Unit tests for HCM 2026 Land Price Reference (NQ 87/2025/NQ-HĐND) CSV, manifest, and rules."""

from __future__ import annotations

import hashlib
import json
from pathlib import Path

import pytest

from src.gold.build_land_price_ref import CSV_PATH, load_land_price_rows
from src.gold.land_price_rules import (
    LandPriceLookup,
    classify_land_price_ratio,
    listing_street_keys,
    load_land_price_thresholds,
    load_ward_mapping,
    normalize_vn_key,
    price_street_entry,
    stated_new_ward,
    street_key,
)
from src.gold.listing_check_rules import evaluate_check

ROOT = Path(__file__).resolve().parents[2]
MANIFEST_PATH = ROOT / "config/land_price_hcm_2026_manifest.json"
SPOTCHECK_PATH = ROOT / "docs/validation/land_price_hcm_2026_spotcheck_30.json"


def test_land_price_csv_and_manifest_integrity():
    assert CSV_PATH.is_file()
    assert MANIFEST_PATH.is_file()
    assert SPOTCHECK_PATH.is_file()

    rows = load_land_price_rows(CSV_PATH)
    manifest = json.loads(MANIFEST_PATH.read_text(encoding="utf-8"))
    spotcheck = json.loads(SPOTCHECK_PATH.read_text(encoding="utf-8"))

    assert manifest["resolution"] == "87/2025/NQ-HĐND"
    assert manifest["pdf_count"] == 12
    assert manifest["unique_wards"] == 169
    assert len(rows) == manifest["total_priced_rows"] == 11043
    assert len({r[0] for r in rows}) == len(rows)  # unique land_price_row_id
    assert len({r[3] for r in rows}) == 169
    assert all(r[3] and r[6] for r in rows)  # non-empty ward_name & street_name
    assert all(r[10] is None or r[10] > 0 for r in rows)  # positive residential price

    actual_sha = hashlib.sha256(CSV_PATH.read_bytes().replace(b"\r\n", b"\n")).hexdigest()
    assert actual_sha == manifest["output_csv_sha256"]
    assert spotcheck["status"] == "PASS" and spotcheck["verified_pass"] == 30


@pytest.mark.parametrize(
    "raw,expected",
    [
        ("Phường Sài Gòn", "sai gon"),
        ("TP. Thủ Đức", "thu duc"),
        ("Quận Bình Thạnh", "binh thanh"),
        ("Đường Nguyễn Trãi (đoạn 1)", "nguyen trai"),
        ("Xã Bình Chánh", "binh chanh"),
        ("Phường 04", "4"),
        ("Phường Hiệp Phú (Quận 9 cũ)", "hiep phu"),
        (None, ""),
    ],
)
def test_normalize_vn_key(raw, expected):
    assert normalize_vn_key(raw) == expected


@pytest.mark.parametrize(
    "address,expected",
    [
        ("123/45A Đường Nguyễn Trãi, Phường Bến Thành, Quận 1", ["nguyentrai"]),
        ("Số 88 Võ Văn Tần, Quận 3, TP.HCM", ["vovantan"]),
        ("Đường Lê Lợi, Phường Sài Gòn", ["leloi"]),
        ("Hẻm 12/3 Lê Văn Sỹ, Phường 13", ["levansy"]),
        ("Đường Phạm Hùng - Phường 4, Quận 8", ["phamhung"]),
        ("Số 5, Đường số 12, Phường Bình Trị Đông B", ["so12"]),
        ("Đường 3/2, Phường 12, Quận 10", ["3thang2"]),
        ("3 Tháng 2, Phường 12, Quận 10", ["3thang2"]),
        ("Phường Bình Thới, TP. Hồ Chí Minh (Mới), Phường 10, Quận 11", []),  # tên phường không phải tên đường
        ("Hồ Chí Minh", []),
        ("", []),
        (None, []),
    ],
)
def test_listing_street_keys(address, expected):
    assert listing_street_keys(address) == expected


def test_street_keys_survive_glued_gazette_text_and_renamed_roads():
    assert street_key("ĐẶNGCÔNG BỈNH") == street_key("Đường Đặng Công Bỉnh")
    assert street_key("ĐƯỜNGBÀU TRÂM") == street_key("Bàu Trâm")
    assert street_key("ĐƯỜNG 10C") == street_key("đường số 10C") == "so10c"
    assert street_key("Đường số 32") != street_key("Đường 3/2")
    assert price_street_entry("LÊ ĐỨC ANH (QUỐC LỘ 1A CŨ)")[0] == ["leducanh", "quoclo1"]
    assert price_street_entry("ĐƯỜNG SỐ 12, PHƯỜNG HIỆP BÌNH CHÁNH CŨ") == (["so12"], ["hiep binh chanh"])


def test_stated_new_ward_reads_only_the_post_merger_part():
    address = "Đường Phan Sào Nam, Phường Bảy Hiền, TP. Hồ Chí Minh (Mới), Phường 11, Quận Tân Bình, TP. Hồ Chí Minh"
    assert stated_new_ward(address) == "Phường Bảy Hiền"
    assert stated_new_ward("Phường 11, Quận Tân Bình, TP. Hồ Chí Minh") == ""


def ward_row(district, ward, new_ward, main=True):
    return {"old_district": district, "old_district_norm": normalize_vn_key(district), "old_ward": ward,
            "old_ward_norm": normalize_vn_key(ward), "new_ward_name": new_ward, "new_ward_norm": normalize_vn_key(new_ward),
            "is_main": main}


def test_lookup_prefers_street_then_ward_then_district_and_resolves_split_wards():
    mapping = [
        ward_row("Quận 8", "Phường 5", "Phường Chánh Hưng"), ward_row("Quận 8", "Phường 5", "Phường Bình Đông", main=False),
        ward_row("", "Phường Chánh Hưng", "Phường Chánh Hưng"),
    ]
    prices = [
        ("PHƯỜNG CHÁNH HƯNG", "PHẠM HÙNG", 100), ("PHƯỜNG CHÁNH HƯNG", "PHẠM HÙNG", 120), ("PHƯỜNG CHÁNH HƯNG", "ÂU DƯƠNG LÂN", 60),
        ("PHƯỜNG BÌNH ĐÔNG", "BẾN BÌNH ĐÔNG", 40), ("PHƯỜNG BÌNH ĐÔNG", "KHÔNG CÓ GIÁ", None),
    ]
    lookup = LandPriceLookup(mapping, prices)
    found = lambda *args: tuple(lookup.resolve(*args)[key] for key in ("level", "ward", "price"))
    assert found("Quận 8", "Phường 05", "Đường Phạm Hùng, Phường 5, Quận 8") == ("DUONG", "Phường Chánh Hưng", 110)
    assert found("Quận 8", "Phường 5", "Bến Bình Đông, Phường 5, Quận 8") == ("DUONG", "Phường Bình Đông", 40)
    assert found("Quận 8", "Phường 5", "Phường 5, Quận 8") == ("PHUONG", "Phường Chánh Hưng", 100)
    assert found("Quận 8", "Phường 5", "Phường Bình Đông, TP. Hồ Chí Minh (Mới), Phường 5, Quận 8")[:2] == ("PHUONG", "Phường Bình Đông")
    assert found(None, "Phường Chánh Hưng", "Phường Chánh Hưng, TP.HCM")[0] == "PHUONG"
    assert found("Quận 8", None, "Quận 8") == ("QUAN", None, 80)
    assert found(None, None, "Hồ Chí Minh") == ("KHONG", None, None)


def test_lookup_does_not_guess_a_ward_name_shared_by_two_places():
    mapping = [
        ward_row("", "Phường Tân Thành", "Phường Tân Thành"), ward_row("Thị xã Phú Mỹ", "Phường Tân Thành", "Phường Tân Thành"),
        ward_row("Quận Tân Phú", "Phường Tân Thành", "Phường Phú Thọ Hòa"),
        ward_row("", "Phường Phú Mỹ", "Phường Phú Mỹ"), ward_row("Thành phố Thủ Dầu Một", "Phường Phú Mỹ", "Phường Bình Dương"),
        ward_row("", "Phường Bình Dương", "Phường Bình Dương"), ward_row("", "Xã Cần Giờ", "Xã Cần Giờ"),
    ]
    prices = [("PHƯỜNG TÂN THÀNH", "A", 8), ("PHƯỜNG PHÚ THỌ HÒA", "B", 90), ("PHƯỜNG PHÚ MỸ", "C", 9), ("PHƯỜNG BÌNH DƯƠNG", "D", 20), ("XÃ CẦN GIỜ", "E", 11)]
    lookup = LandPriceLookup(mapping, prices)
    found = lambda *args: tuple(lookup.resolve(*args)[key] for key in ("level", "ward"))
    assert found(None, "Phường Tân Thành", "Phường Tân Thành, TP. Hồ Chí Minh") == ("KHONG", None)
    assert found("Quận Tân Phú", "Phường Tân Thành", "Phường Tân Thành, Quận Tân Phú") == ("PHUONG", "Phường Phú Thọ Hòa")
    assert found(None, "Phường Phú Mỹ", "Phường Bình Dương, TP. Hồ Chí Minh (Mới) | Phường Phú Mỹ, Thành phố Thủ Dầu Một") == ("PHUONG", "Phường Bình Dương")
    assert found(None, "Xã Cần Giờ", "Xã Cần Giờ, Thành phố Hồ Chí Minh") == ("PHUONG", "Xã Cần Giờ")


def test_numbered_streets_stay_in_their_old_ward_and_place_names_are_not_streets():
    assert price_street_entry("SÀI GÒN MỚI (THỊ TRẤN NHÀ BÈ CŨ)") == (["saigonmoi"], ["nha be"])
    assert price_street_entry("NGUYỄN THỊ TRỌN (ĐƯỜNG LIÊN ẤP 1-2)")[0] == ["nguyenthitron", "lienap12"]
    assert listing_street_keys("09, Phường Bình Trưng, Thành phố Hồ Chí Minh") == []
    mapping = [ward_row("Quận Bình Tân", f"Phường Bình Hưng Hòa{suffix}", "Phường Bình Hưng Hòa") for suffix in ("", " A")]
    prices = [("PHƯỜNG BÌNH HƯNG HÒA", "ĐƯỜNG SỐ 9, PHƯỜNG BÌNH HƯNG HÒA A", 30), ("PHƯỜNG BÌNH HƯNG HÒA", "HƯƠNG LỘ 13, PHƯỜNG BÌNH HƯNG HÒA A", 50),
              ("PHƯỜNG BÌNH HƯNG HÒA", "BÌNH LONG", 70)]
    level = lambda ward, street: LandPriceLookup(mapping, prices).resolve("Quận Bình Tân", ward, f"{street}, {ward}, Quận Bình Tân")["level"]
    assert level("Phường Bình Hưng Hòa A", "Đường số 9") == "DUONG"
    assert level("Phường Bình Hưng Hòa", "Đường số 9") == "PHUONG"  # another old ward's "Đường số 9"
    assert level("Phường Bình Hưng Hòa", "Hương lộ 13") == "DUONG"  # a named road crosses wards


def test_ward_mapping_file_covers_all_168_new_wards_and_the_price_table():
    rows = load_ward_mapping(ROOT / "config/hcm_ward_mapping_2025.csv")
    assert len({row["new_ward_name"] for row in rows}) == 168
    mains = {}
    for row in rows:
        key = (row["old_district"], row["old_ward"])
        mains[key] = mains.get(key, 0) + row["is_main"]
    assert set(mains.values()) == {1}  # mỗi phường cũ có đúng một phường mới chính
    lookup = LandPriceLookup(rows, [(row[3], row[6], row[10]) for row in load_land_price_rows(CSV_PATH)])
    assert len(lookup.ward_price) == 168
    assert lookup.candidates("Quận 1", "Phường Bến Nghé", "") == ["Phường Sài Gòn"]
    assert lookup.candidates("Quận 3", "Phường 6 (Phường Võ Thị Sáu)", "") == ["Phường Xuân Hòa"]
    assert lookup.candidates("Quận Bình Thạnh", "Phường 24", "") == ["Phường Bình Thạnh"]
    assert lookup.candidates("", "Phường 12", "") == []  # số phường không kèm quận thì không đoán
    assert lookup.candidates("Huyện Củ Chi", "Thị trấn Củ Chi", "") == ["Xã Tân An Hội"]


@pytest.mark.parametrize(
    "ratio,p5,p95,expected",
    [
        (None, 1.5, 8.0, None),
        (0.0, 1.5, 8.0, None),
        (-1.0, 1.5, 8.0, None),
        (0.3, 0.5, 8.0, "LOW_OUTLIER"),
        (0.6, 0.7, 8.0, "LOW_OUTLIER"),
        (0.85, 0.5, 8.0, "BELOW_STATE_PRICE"),
        (0.99, 0.7, 8.0, "BELOW_STATE_PRICE"),
        (0.85, None, 8.0, "BELOW_STATE_PRICE"),
        (1.2, 0.5, 8.0, "NORMAL"),
        (3.5, 0.5, 8.0, "NORMAL"),
        (8.5, 0.5, 8.0, "HIGH_OUTLIER"),
    ],
)
def test_classify_land_price_ratio(ratio, p5, p95, expected):
    assert classify_land_price_ratio(ratio, p5, p95) == expected


def test_optional_mapping_and_threshold_loaders(tmp_path):
    assert load_ward_mapping(tmp_path / "missing.csv") == []
    assert load_land_price_thresholds(tmp_path / "missing.json") == {}

    map_csv = tmp_path / "hcm_ward_mapping_2025.csv"
    map_csv.write_text(
        "old_district,old_ward,new_ward_name\nQuận 1,Phường Bến Nghé,Phường Sài Gòn\n",
        encoding="utf-8",
    )
    mapped = load_ward_mapping(map_csv)
    assert len(mapped) == 1
    assert mapped[0]["old_district_norm"] == "1"
    assert mapped[0]["old_ward_norm"] == "ben nghe"
    assert mapped[0]["new_ward_norm"] == "sai gon"

    th_json = tmp_path / "land_price_thresholds.json"
    th_json.write_text(
        json.dumps({"thresholds": {"nha_pho": {"p5": 1.4, "p95": 7.5}, "dat": {"p5": 1.2, "p95": 6.0}}}),
        encoding="utf-8",
    )
    loaded = load_land_price_thresholds(th_json)
    assert loaded == {"nha_pho": {"p5": 1.4, "p95": 7.5}, "dat": {"p5": 1.2, "p95": 6.0}}


def test_listing_check_rules_emit_channel2_land_price_flags():
    base = dict(
        price=5_000_000_000, area=50, ad_url="https://example.org/a",
        commute_destinations=[{"destination_id": "work", "road_km": 5}],
        peer_n=20, peer_p25_price_per_m2=80_000_000, peer_median_price_per_m2=100_000_000,
        peer_p75_price_per_m2=120_000_000, price_per_m2=100_000_000, location_precision="COORDINATE",
        title_has_legal=True, dup_link_count=0, price_discrepancy_count=0, dq_reasons=[], title="Nhà ở",
        price_change_count=0, history_scope="CRAWL", observation_count=2,
        model_predicted_price_per_m2=100_000_000, model_interval_lower_per_m2=80_000_000,
        model_interval_upper_per_m2=120_000_000, model_segment_reliability="HIGH",
        model_shap_top3=[{"feature": "area", "contribution": 5_000_000}],
    )
    _, flags_below, q_below = evaluate_check(
        {**base, "land_ref_level": "DUONG", "land_price_ratio": 0.75, "land_price_flag": "BELOW_STATE_PRICE"}
    )
    assert [f[0] for f in flags_below] == ["LAND_PRICE_BELOW_STATE"]
    assert q_below == [(flags_below[0][0], flags_below[0][2])]

    _, flags_high, _ = evaluate_check(
        {**base, "land_ref_level": "PHUONG", "land_price_ratio": 9.2, "land_price_flag": "HIGH_OUTLIER"}
    )
    assert [f[0] for f in flags_high] == ["LAND_PRICE_HIGH_OUTLIER"]

    _, flags_normal, _ = evaluate_check(
        {**base, "land_ref_level": "DUONG", "land_price_ratio": 3.1, "land_price_flag": "NORMAL"}
    )
    assert flags_normal == []
