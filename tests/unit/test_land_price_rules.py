"""Unit tests for HCM 2026 Land Price Reference (NQ 87/2025/NQ-HĐND) CSV, manifest, and rules."""

from __future__ import annotations

import hashlib
import json
from pathlib import Path

import pytest

from src.gold.build_land_price_ref import CSV_PATH, load_land_price_rows
from src.gold.land_price_rules import (
    classify_land_price_ratio,
    extract_street_from_address,
    load_land_price_thresholds,
    load_ward_mapping,
    normalize_vn_key,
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
        (None, ""),
    ],
)
def test_normalize_vn_key(raw, expected):
    assert normalize_vn_key(raw) == expected


@pytest.mark.parametrize(
    "address,expected",
    [
        ("123/45A Đường Nguyễn Trãi, Phường Bến Thành, Quận 1", "nguyen trai"),
        ("Số 88 Võ Văn Tần, Quận 3, TP.HCM", "vo van tan"),
        ("Đường Lê Lợi, Phường Sài Gòn", "le loi"),
        ("", ""),
        (None, ""),
    ],
)
def test_extract_street_from_address(address, expected):
    assert extract_street_from_address(address) == expected


@pytest.mark.parametrize(
    "ratio,p5,p95,expected",
    [
        (None, 1.5, 8.0, None),
        (0.0, 1.5, 8.0, None),
        (-1.0, 1.5, 8.0, None),
        (0.85, 1.5, 8.0, "BELOW_STATE_PRICE"),
        (0.99, 0.7, 8.0, "BELOW_STATE_PRICE"),  # < 1.0x always triggers BELOW_STATE_PRICE
        (1.2, 1.5, 8.0, "LOW_OUTLIER"),
        (3.5, 1.5, 8.0, "NORMAL"),
        (8.5, 1.5, 8.0, "HIGH_OUTLIER"),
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
