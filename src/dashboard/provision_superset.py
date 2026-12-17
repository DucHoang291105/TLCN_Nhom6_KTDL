"""Provision the Superset dashboards for the Gold layer (idempotent).

Each dashboard answers one question: a header states the question and three
findings whose numbers are computed from Gold on every run (src/dashboard/
insights.py), a row of KPIs follows, then the charts that support the
findings, and detail tables last.

Interaction: BQ1 and BQ3 take the buyer's own numbers (budget, area, rooms,
road km) in range filters with typed input, and BQ2 has a tool tab for the
area and asking price of the listing being looked at. Datasets whose answer
depends on the whole selection (listings nothing beats, finding cards, the
tool's peer group) read these filters inside their SQL with Superset's Jinja
macros, so Trino recomputes them for every input. Clicks on chosen charts
cross-filter others, right-click drills to the listings, and SQL Lab holds
ready-made queries (buyer conditions, Iceberg time travel, snapshots, files).

Every chart is saved with its query context, fetched back through the chart
data API and, where a check exists, cross-checked against Trino (independent
SQL) or against Gold's own Python rule (Pareto set, choice frontier); every
saved query is run once. Results go to docs/validation/superset_dashboard_check.json.

Requires: docker compose --profile dashboard --profile query up -d
Run on the host: python -m src.dashboard.provision_superset
"""

from __future__ import annotations

import json
import os
import sys
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import requests

from src.dashboard.insights import COMBINED_SLUG, JOURNEY, combined_header
from src.gold.amenities import KIND_ORDER, KINDS
from src.gold.reprice_rules import CLAIM_COLUMNS, CLAIMS as TITLE_CLAIMS, EXPLAIN as REPRICE_EXPLAIN

PROJECT_ROOT = Path(__file__).resolve().parents[2]
BASE = os.getenv("SUPERSET_URL", "http://localhost:8088")
DB_NAME = "Lakehouse Gold (Trino)"
DB_URI = "trino://superset@trino:8080/iceberg"
PREFIX = "tlcn_"  # every dataset this script owns starts with this prefix
HCM = "Hồ Chí Minh"
HOUSE = "Nhà phố / nhà riêng"
APARTMENT = "Căn hộ chung cư"


def env(name: str, default: str | None = None) -> str:
    values = {}
    for line in (PROJECT_ROOT / ".env").read_text(encoding="utf-8").splitlines():
        if "=" in line and not line.lstrip().startswith("#"):
            key, value = line.split("=", 1)
            values[key.strip()] = value.strip()
    return os.getenv(name) or values.get(name) or default


SUSPECT = "(price_ratio > 10)"
# B1.4: a district group needs at least this many listings to be shown.
MIN_GROUP = 5
# BQ1 extremes (widest / narrowest district) compare only districts with at
# least this many listings, in the KPI and in the finding card alike, so a
# district with ten listings cannot set the headline ratio.
MIN_EXTREME = 30
OSM = "https://tile.openstreetmap.org/{z}/{x}/{y}.png"
VIEW_HCM = {"longitude": 106.68, "latitude": 10.80, "zoom": 10.4, "bearing": 0, "pitch": 0}
# Maps show the core metro only: the 2025 provinces reach 70+ km (Bà Rịa,
# Bình Dương), and fitting them all shrinks the city to a few pixels.
MAP_RADIUS_KM = 30
VIEW_HN = {"longitude": 105.83, "latitude": 21.01, "zoom": 10.8, "bearing": 0, "pitch": 0}

# ----------------------------------------------------------------- datasets
# SQL is sent as one line, so no "--" comments inside these strings.
# Map datasets name province/category "tinh"/"loai_hinh" when a map has a
# fixed scope, so the dashboard's province filter does not apply to it.
G = "iceberg.gold"
S = "iceberg.silver"
RING = """CASE WHEN f.distance_to_center_km < 5 THEN '1. Dưới 5 km' WHEN f.distance_to_center_km < 10 THEN '2. 5–10 km'
          WHEN f.distance_to_center_km < 15 THEN '3. 10–15 km' WHEN f.distance_to_center_km < 25 THEN '4. 15–25 km' ELSE '5. Trên 25 km' END"""
PRICE_CLASS = """CASE WHEN f.price_per_m2 < 60e6 THEN '1. Dưới 60 tr/m²' WHEN f.price_per_m2 < 100e6 THEN '2. 60–100 tr/m²'
                 WHEN f.price_per_m2 < 200e6 THEN '3. 100–200 tr/m²' ELSE '4. Trên 200 tr/m²' END"""
# Absolute percentage error with the actual price as denominator, as in
# price_model_summary.json (median_ape): |actual - predicted| / actual.
# residual_pct = actual / predicted - 1, so this is |residual| / (1 + residual).
APE_PCT = "abs(m.residual_pct) / (1 + m.residual_pct) * 100"
GAP_CLASS = """CASE WHEN m.residual_pct IS NULL THEN NULL WHEN m.residual_pct <= -0.3 THEN '1. Rao thấp hơn ước tính ≥ 30%'
               WHEN m.residual_pct < 0.3 THEN '2. Trong ±30% ước tính' ELSE '3. Rao cao hơn ước tính ≥ 30%' END"""
# BQ3: one row per listing × named place of work/study, with the road distance
# (fact_listing_commute), the amenities around the listing (fact_listing_amenity;
# only listings inside the fetched OpenStreetMap area) and the choice frontier.
def near_label(kind: str) -> str:
    """'Chợ / siêu thị ≤ 500 m', from the radius used in Gold (src/gold/amenities.py)."""
    radius = KINDS[kind]["radius_m"]
    return f"{KINDS[kind]['label']} ≤ " + (f"{radius // 1000} km" if radius % 1000 == 0 else f"{radius} m")


PLACE = "0. Nơi làm/học"
AMENITY_CLASSES = {3: "1. Gần đủ chợ, trường, bệnh viện", 2: "2. Gần 2 trong 3 tiện ích", 1: "3. Gần 1 trong 3 tiện ích",
                   0: "4. Không gần tiện ích nào"}
NEAR_TEXT = {"cho": "chợ/siêu thị", "truong": "trường", "benh_vien": "bệnh viện"}
PEER_POSITION = {"duoi_p25": "Dưới P25 nhóm (rẻ)", "p25_p75": "Trong P25–P75 nhóm", "tren_p75": "Trên P75 nhóm (đắt)"}
_NEAR_COLUMNS = ", ".join(f"CASE WHEN a.gan_{k} THEN 'Có' ELSE 'Không' END AS gan_{k}" for k in KIND_ORDER)
_NEAR_LIST = ", ".join(f"IF(a.gan_{k}, '{NEAR_TEXT[k]}')" for k in KIND_ORDER)
_AMENITY_CLASS = " ".join(f"WHEN {n} THEN '{label}'" for n, label in AMENITY_CLASSES.items())
_PEER = " ".join(f"WHEN '{code}' THEN '{label}'" for code, label in PEER_POSITION.items())
COMMUTE_LISTING = f"""
        SELECT r.destination_name AS noi_den, r.province_name, COALESCE(NULLIF(r.district_name, 'Unknown'), '(chưa rõ quận)') AS district_name,
               c.category_label, ab.band_label AS area_band, pb.band_label AS ngan_sach, r.road_km, r.road_min, r.straight_km, r.ring AS vanh_dai,
               CASE WHEN r.straight_km >= 2 THEN r.road_km / r.straight_km END AS he_so_duong_vong,
               r.price / 1e9 AS gia_ty, r.area, r.price_per_m2 / 1e6 AS gia_m2_tr, r.lat, r.lon, r.source_id,
               r.is_choice_frontier AS dang_xem, a.so_tien_ich, a.cho_m, a.truong_m, a.benh_vien_m, {_NEAR_COLUMNS},
               COALESCE(NULLIF(concat_ws(', ', {_NEAR_LIST}), ''), 'không có trong bán kính') AS tien_ich_gan,
               CASE a.so_tien_ich {_AMENITY_CLASS} END AS muc_tien_ich
        FROM {G}.fact_listing_commute r
        JOIN {G}.fact_listing_amenity a ON a.source_id = r.source_id AND a.is_covered
        JOIN {G}.dim_property_category c ON c.property_category_key = r.property_category_key
        JOIN {G}.dim_area_band ab ON ab.band_key = r.area_band_key
        JOIN {G}.dim_price_band pb ON pb.band_key = r.price_band_key"""
# link_tin is an HTML link the table renders as "Mở tin" (Superset table: render HTML columns).
LINK_TIN = """CASE WHEN f.ad_url LIKE 'http%' THEN '<a href="' || replace(f.ad_url, '"', '%22') || '" target="_blank">Mở tin</a>' END"""
# Titles sometimes carry the seller's phone number: hide it on the dashboard.
PHONE_MASK = r"regexp_replace(f.title, '(\+?84|0)[1-9]([ .-]?[0-9]){7,9}', '[SĐT ẩn]')"
# The named places of work/study (they have road distances), from a small table: the filter
# options, the card and the map's place dot read this instead of the 1M-row listing join.
BQ3_PLACES = f"(SELECT DISTINCT destination_name AS noi_den, destination_lat, destination_lon FROM {G}.agg_commute_district WHERE road_km IS NOT NULL)"
DATASETS: dict[str, str] = {
    "market_overview": f"""
        SELECT o.province_name, c.category_label, o.n_listings,
               o.median_price_per_m2 / 1e6 AS median_price_per_m2_tr, o.median_price / 1e9 AS median_price_ty, o.median_area
        FROM {G}.agg_market_overview o
        JOIN {G}.dim_property_category c ON c.property_category_key = o.property_category_key""",
    "map_price": f"""
        SELECT d.province_name, c.category_label, ll.lat, ll.lon, f.price_per_m2 / 1e6 AS gia_m2_tr,
               {PRICE_CLASS} AS muc_gia, {RING} AS vanh_dai, {RING} AS muc_vanh_dai, f.distance_to_center_km AS kc_trung_tam
        FROM {G}.fact_listing f
        JOIN {S}.listing_location ll ON ll.source_id = f.source_id
        JOIN {G}.dim_location d ON d.location_key = f.location_key
        JOIN {G}.dim_property_category c ON c.property_category_key = f.property_category_key
        WHERE f.is_dup_representative AND ll.lat IS NOT NULL AND f.price_per_m2 > 0 AND f.distance_to_center_km IS NOT NULL""",
    # Fixed comparison of the three largest markets (does not follow filters).
    "city_compare": f"""
        SELECT d.province_name AS thanh_pho, f.price_per_m2 / 1e6 AS gia_m2_tr, {RING} AS vanh_dai
        FROM {G}.fact_listing f JOIN {G}.dim_location d ON d.location_key = f.location_key
        JOIN {G}.dim_property_category c ON c.property_category_key = f.property_category_key
        WHERE f.is_dup_representative AND f.price_per_m2 > 0 AND f.distance_to_center_km IS NOT NULL AND c.model_category = 'nha_pho'
              AND d.province_name IN ('{HCM}', 'Hà Nội', 'Đà Nẵng')""",
    "funnel": f"""
        SELECT stage, rows FROM (
            SELECT 1 AS ord, '1. Bronze (đã crawl)' AS stage, SUM(bronze_rows) AS rows FROM {G}.agg_dq_kpi
            UNION ALL SELECT 2, '2. Silver observation (hợp lệ, bỏ trùng batch)', SUM(observation_rows) FROM {G}.agg_dq_kpi
            UNION ALL SELECT 3, '3. Tin current (mới nhất mỗi tin)', SUM(current_rows) FROM {G}.agg_dq_kpi
            UNION ALL SELECT 4, '4. Tin bán (fact_listing)', SUM(fact_rows) FROM {G}.agg_dq_kpi
            UNION ALL SELECT 5, '5. Tin đại diện (bỏ nghi trùng nguồn)', SUM(representative_rows) FROM {G}.agg_dq_kpi
        ) t""",
    "price_check": f"""
        SELECT l.province_name, NULLIF(l.district_name, 'Unknown') AS district_name, c.category_label,
               COALESCE(NULLIF(l.district_name, 'Unknown'), l.province_name) AS khu_vuc,
               a.price_position, a.price_ratio, a.peer_n,
               a.price / 1e9 AS gia_ty, a.area, a.price_per_m2 / 1e6 AS gia_m2_tr,
               a.peer_p25_price_per_m2 / 1e6 AS p25_nhom_tr, a.peer_p75_price_per_m2 / 1e6 AS p75_nhom_tr,
               m.predicted_price_per_m2 / 1e6 AS uoc_tinh_tr, m.residual_pct * 100 AS chenh_uoc_tinh_pct,
               {APE_PCT} AS sai_so_pct,
               m.split AS tap_mo_hinh, COALESCE(m.is_outlier_trimmed, false) AS is_outlier_trimmed,
               {GAP_CLASS} AS muc_chenh, ll.lat, ll.lon, f.distance_to_center_km AS kc_trung_tam, f.title, f.ad_url
        FROM {G}.fact_listing_price_assessment a
        JOIN {G}.dim_location l ON l.location_key = a.location_key
        JOIN {G}.dim_property_category c ON c.property_category_key = a.property_category_key
        JOIN {G}.fact_listing f ON f.source_id = a.source_id
        LEFT JOIN {G}.fact_listing_price_model m ON m.source_id = a.source_id
        LEFT JOIN {S}.listing_location ll ON ll.source_id = a.source_id""",
    "price_factor": f"""
        SELECT c.category_label, k.premium_pct * 100 AS chenh_gia_pct, k.train_rows,
               CASE WHEN k.ci95_low_pct > 0 OR k.ci95_high_pct < 0 THEN '1. Có ý nghĩa thống kê (KTC 95% không chứa 0)'
                    ELSE '2. Chưa có ý nghĩa thống kê (KTC 95% chứa 0)' END AS do_tin_cay,
               replace(k.level_label, ' được nêu', '') || ' (KTC ' || format('%.0f', k.ci95_low_pct * 100) || '…'
                   || format('%.0f', k.ci95_high_pct * 100) || '%, ' || CAST(k.train_rows AS varchar) || ' tin)' AS dac_diem_nhan
        FROM {G}.agg_price_model_coefficient k
        JOIN {G}.dim_property_category c ON c.property_category_key = k.property_category_key
        WHERE k.factor = 'flag'""",
    # Options of the BQ1 province / district / type filters (small table; the BQ1 charts read live listings).
    "budget_tradeoff": f"""
        SELECT l.province_name, NULLIF(l.district_name, 'Unknown') AS district_name, c.category_label, pb.band_key AS price_band_key,
               pb.band_label AS ngan_sach, t.n_listings, t.median_area, t.median_rooms,
               t.median_price_per_m2 / 1e6 AS median_price_per_m2_tr, t.median_distance_km,
               k.lat, k.lon,
               CASE WHEN t.median_area < 50 THEN '1. Dưới 50 m²' WHEN t.median_area < 80 THEN '2. 50–80 m²'
                    WHEN t.median_area < 150 THEN '3. 80–150 m²' ELSE '4. Trên 150 m²' END AS dien_tich_nhan,
               lpad(format('%.1f', t.median_distance_km), 4, '0') || ' km · ' || l.district_name || ' · '
                   || CAST(t.n_listings AS varchar) || ' tin' AS quan_theo_khoang_cach
        FROM {G}.agg_budget_tradeoff t
        JOIN {G}.dim_location l ON l.location_key = t.location_key
        JOIN {G}.dim_property_category c ON c.property_category_key = t.property_category_key
        JOIN {G}.dim_price_band pb ON pb.band_key = t.price_band_key
        LEFT JOIN (SELECT location_key, MAX(centroid_lat) AS lat, MAX(centroid_lon) AS lon FROM {G}.agg_commute_district GROUP BY 1) k
             ON k.location_key = t.location_key
        WHERE l.district_name IS NOT NULL AND l.district_name <> 'Unknown'""",
    # BQ3 by place of work/study: road network (OpenStreetMap / OSRM, src/gold/commute_road.py)
    # and amenities around each listing (OpenStreetMap, src/gold/amenities.py). The range filters
    # (budget, area, road km) apply to this dataset directly; "worth a look" needs the live
    # dataset commute_live below, since it depends on the whole selection.
    "commute_listing": COMMUTE_LISTING,
    # Options of the BQ3 select filters (every place × type × Có/Không for each amenity filter).
    "bq3_filters": f"""
        SELECT p.noi_den, c.category_label, {", ".join(f"y.v AS gan_{k}" for k in KIND_ORDER)}
        FROM {BQ3_PLACES} p CROSS JOIN {G}.dim_property_category c CROSS JOIN (VALUES 'Có', 'Không') AS y(v)""",
    # Fixed check: road km / straight-line km per place (every listing × place pair, no join needed).
    "commute_detour": f"""
        SELECT destination_name AS noi_den, CASE WHEN straight_km >= 2 THEN road_km / straight_km END AS he_so_duong_vong
        FROM {G}.fact_listing_commute""",
    # Price per m² near vs not near each amenity, inside district × category × area band (>= 5 listings each side);
    # joined to the places of the same province so the place filter picks the province.
    "amenity_premium": f"""
        SELECT d.destination_name AS noi_den, p.province_name, p.district_name, c.category_label, ab.band_label AS area_band,
               CASE p.amenity_kind {" ".join(f"WHEN '{k}' THEN '{near_label(k)}'" for k in KIND_ORDER)} END AS tien_ich,
               p.n_gan, p.n_xa, p.gia_m2_gan / 1e6 AS gia_m2_gan_tr, p.gia_m2_xa / 1e6 AS gia_m2_xa_tr, p.chenh_pct * 100 AS chenh_pct
        FROM {G}.agg_amenity_premium p
        JOIN (SELECT DISTINCT destination_name, province_name FROM {G}.fact_listing_commute) d ON d.province_name = p.province_name
        JOIN {G}.dim_property_category c ON c.property_category_key = p.property_category_key
        JOIN {G}.dim_area_band ab ON ab.band_key = p.area_band_key""",
    # Fixed check: share of listings near each amenity kind, by province.
    "amenity_cover": f"""
        SELECT province_name, {", ".join(f"CASE WHEN gan_{k} THEN 1e0 ELSE 0e0 END AS {k}" for k in KIND_ORDER)},
               CASE WHEN so_tien_ich = {len(KIND_ORDER)} THEN 1e0 ELSE 0e0 END AS du_ca_ba
        FROM {G}.fact_listing_amenity WHERE is_covered""",
    "data_quality": f"""
        SELECT k.source, CASE k.source_type WHEN 'historical' THEN 'Lịch sử (nạp một lần)' ELSE 'Crawl định kỳ' END AS loai_nguon,
               k.bronze_rows, k.current_rows, k.representative_rows,
               k.pass_rows, k.warn_rows, k.reject_rows, k.dup_suspect_rate, k.dup_suspect_rows, k.fact_rows,
               k.coverage_price_known, k.coverage_area_known, k.coverage_rooms_known, k.coverage_province,
               k.coverage_coordinate, k.coverage_legal_known, CAST(f.ngay_moi_nhat AS varchar) AS ngay_moi_nhat
        FROM {G}.agg_dq_kpi k
        LEFT JOIN (SELECT source, MAX(last_seen_date) AS ngay_moi_nhat FROM {G}.fact_listing_lifecycle GROUP BY source) f ON f.source = k.source""",
}


# ----------------------------------------------------------------- evidence datasets (v4)
# Each BQ finding is backed by a chart, real listings and a validation. The
# heavy ones are Gold tables computed by build_bq_evidence.py in the pipeline.
DATASETS.update({
    "reprice_first": f"SELECT province_name, district_name, category_label, da_ha_gia, vi_tri_luc_dang, vi_tri_luc_dang AS nhom_mau FROM {G}.ev_reprice",
    "reprice_examples": f"SELECT * FROM {G}.ev_reprice_examples",
    "flag_check": f"SELECT * FROM {G}.ev_flag_check",
    "calibration": f"SELECT * FROM {G}.ev_calibration",
})


# ----------------------------------------------------------------- finding cards
# Handlebars cards state each page's findings for the CURRENT filter selection:
# one row per filter combination, numbers pre-formatted Vietnamese style.
def vnf(expr: str, digits: int = 0) -> str:
    """Vietnamese number text: 1.234.567,9"""
    return f"translate(format('%,.{digits}f', CAST({expr} AS double)), ',.', '.,')"


def vnp(expr: str, digits: int = 0) -> str:
    return f"({vnf(f'({expr}) * 100', digits)} || '%')"


def m(expression: str, label: str) -> dict[str, Any]:
    return {"expressionType": "SQL", "sqlExpression": expression, "label": label}


# BQ3 card: the nearest listing first, then the cheaper, then the larger; source_id breaks
# exact ties so the card is the same on every run.
NEAR_FIRST = "ROW(road_km, gia_ty, -area, source_id)"


def pick(prefix: str, where: str | None, key: str) -> str:
    """District, km, minutes, price, area and nearby amenities of the first listing by ``key``."""
    only = f" FILTER (WHERE {where})" if where else ""
    fields = {"quan": "district_name", "km": "road_km", "phut": "road_min", "gia": "gia_ty", "dt": "area", "ti": "tien_ich_gan",
              "sid": "source_id"}
    return ", ".join(f"min_by({column}, {key}){only} AS {prefix}_{name}" for name, column in fields.items())


DIST = "f.distance_to_center_km"
CARD_DATASETS: dict[str, str] = {
    # Overview: price level and centre/outskirts gradient of the chosen province and type.
    "ov_card": f"""
        SELECT province_name, category_label, {vnf('n')} AS so_tin, {vnf('med')} AS median_m2,
               n_center >= 30 AND n_outer >= 30 AS co_vanh_dai, {vnf('center')} AS trung_tam, {vnf('outer_ppm2')} AS ngoai_thanh,
               {vnf('center / outer_ppm2', 1)} AS gap_lan, {vnp('share200')} AS tren_200, n_coord >= 30 AS co_toa_do, {vnp('n_coord * 1e0 / n')} AS ty_le_toa_do
        FROM (SELECT d.province_name, c.category_label, COUNT(*) AS n, MAX(o.median_price_per_m2) / 1e6 AS med,
                     approx_percentile(CASE WHEN {DIST} < 5 THEN f.price_per_m2 END, 0.5) / 1e6 AS center,
                     approx_percentile(CASE WHEN {DIST} >= 15 THEN f.price_per_m2 END, 0.5) / 1e6 AS outer_ppm2,
                     COUNT_IF({DIST} < 5) AS n_center, COUNT_IF({DIST} >= 15) AS n_outer, COUNT_IF({DIST} IS NOT NULL) AS n_coord,
                     AVG(CASE WHEN f.price_per_m2 >= 200e6 THEN 1e0 ELSE 0e0 END) AS share200
              FROM {G}.fact_listing f JOIN {G}.dim_location d ON d.location_key = f.location_key
              JOIN {G}.dim_property_category c ON c.property_category_key = f.property_category_key
              JOIN {G}.agg_market_overview o ON o.province_name = d.province_name AND o.property_category_key = f.property_category_key
              WHERE f.is_dup_representative AND f.price_per_m2 > 0 GROUP BY 1, 2) t""",
    # BQ2: H1 with a two-proportion z-test, model error, raw check of the frontage premium.
    "bq2_card": f"""
        WITH r AS (
            SELECT province_name, category_label,
                   COUNT_IF(vi_tri_luc_dang LIKE '3.%') AS n1, SUM(CASE WHEN vi_tri_luc_dang LIKE '3.%' THEN da_ha_gia ELSE 0 END) AS c1,
                   COUNT_IF(vi_tri_luc_dang NOT LIKE '3.%') AS n0, SUM(CASE WHEN vi_tri_luc_dang NOT LIKE '3.%' THEN da_ha_gia ELSE 0 END) AS c0
            FROM {G}.ev_reprice GROUP BY 1, 2),
        z AS (
            SELECT r.*, c1 / n1 AS p1, c0 / n0 AS p0,
                   CASE WHEN n1 >= 30 AND n0 >= 30 AND c1 + c0 > 0 AND c1 + c0 < n1 + n0
                        THEN (c1 / n1 - c0 / n0) / sqrt(((c1 + c0) / (n1 + n0)) * (1 - (c1 + c0) / (n1 + n0)) * (1e0 / n1 + 1e0 / n0)) END AS zv
            FROM r WHERE n1 > 0 AND n0 > 0),
        m AS (
            SELECT l.province_name, c.category_label,
                   approx_percentile(CASE WHEN m.split = 'test' AND NOT m.is_outlier_trimmed THEN {APE_PCT} / 100 END, 0.5) AS err,
                   AVG(CASE WHEN m.residual_pct >= 0.3 THEN 1e0 ELSE 0e0 END) AS cao, AVG(CASE WHEN m.residual_pct <= -0.3 THEN 1e0 ELSE 0e0 END) AS thap
            FROM {G}.fact_listing_price_model m JOIN {G}.fact_listing_price_assessment a ON a.source_id = m.source_id
            JOIN {G}.dim_location l ON l.location_key = a.location_key JOIN {G}.dim_property_category c ON c.property_category_key = a.property_category_key
            WHERE m.residual_pct IS NOT NULL GROUP BY 1, 2),
        f AS (
            SELECT province_name, category_label, approx_percentile(chenh_tho_pct, 0.5) AS raw, MAX(he_so_mo_hinh_pct) AS model,
                   AVG(co_dat_hon) AS share, COUNT(*) AS groups
            FROM {G}.ev_flag_check WHERE dac_diem = 'Mặt tiền' GROUP BY 1, 2)
        SELECT z.province_name, z.category_label, {vnf('z.n1 + z.n0')} AS so_tin, {vnp('z.p1', 1)} AS ha_gia_tren_p75, {vnp('z.p0', 1)} AS ha_gia_con_lai,
               CASE WHEN z.zv IS NULL THEN 'chưa đủ dữ liệu để kiểm định (cần ≥ 30 tin mỗi nhóm)'
                    ELSE 'z = ' || {vnf('z.zv', 1)} || ', p ' || CASE WHEN 2 * (1 - normal_cdf(0, 1, abs(z.zv))) < 0.001 THEN '< 0,001'
                         ELSE '= ' || {vnf('2 * (1 - normal_cdf(0, 1, abs(z.zv)))', 3)} END END AS kiem_dinh,
               CASE WHEN z.zv IS NULL THEN 'chưa kết luận được'
                    WHEN 2 * (1 - normal_cdf(0, 1, abs(z.zv))) >= 0.05 THEN 'khác biệt chưa đủ bằng chứng thống kê'
                    WHEN z.zv > 0 THEN 'rao cao thì hay phải hạ giá hơn (gấp ' || {vnf('z.p1 / NULLIF(z.p0, 0)', 1)} || ' lần)'
                    ELSE 'ngược giả thuyết: tin rao cao lại ít hạ giá hơn' END AS ket_luan,
               m.err IS NOT NULL AS co_mo_hinh, {vnp('m.err')} AS sai_so, {vnp('m.cao')} AS rao_cao, {vnp('m.thap')} AS rao_thap,
               f.groups IS NOT NULL AS co_mat_tien, {vnf('f.raw')} AS mt_tho, {vnf('f.model')} AS mt_mo_hinh, {vnp('f.share')} AS mt_nhom,
               CAST(f.groups AS varchar) AS mt_so_nhom
        FROM z LEFT JOIN m ON m.province_name = z.province_name AND m.category_label = z.category_label
        LEFT JOIN f ON f.province_name = z.province_name AND f.category_label = z.category_label""",
}

# Superset sanitises <style>, so cards use plain HTML (bold, lists) only.
CARD_TEMPLATES = {
    "ov_card": """{{#each data}}<div><b>{{province_name}} · {{category_label}}</b> – {{so_tin}} tin có giá/m² hợp lệ, median {{median_m2}} triệu/m²<ul>
{{#if co_vanh_dai}}<li>Trong 5 km quanh trung tâm: <b>{{trung_tam}} triệu/m²</b>; từ 15 km trở ra: <b>{{ngoai_thanh}} triệu/m²</b> – chênh <b>{{gap_lan}} lần</b>.</li>
{{else}}<li>Chưa đủ tin có tọa độ ở cả trung tâm và ngoại thành để so sánh (cần ≥ 30 tin mỗi phía).</li>{{/if}}
<li>{{tren_200}} tin rao trên 200 triệu/m² (chấm đỏ trên bản đồ).</li></ul>
<div><small>Bản đồ và khoảng cách chỉ dùng tin có tọa độ: {{ty_le_toa_do}} số tin ở lựa chọn này.</small></div></div>{{/each}}""",
    "bq2_card": """{{#each data}}<div><b>{{province_name}} · {{category_label}}</b> – {{so_tin}} tin quan sát ≥ 2 lần. Thẻ tổng hợp theo tỉnh và loại hình; bộ lọc quận không áp dụng cho thẻ này.<ul>
<li>Giá đầu tiên đã quan sát so với <b>P75 nhóm hiện tại</b>: nhóm trên P75 có <b>{{ha_gia_tren_p75}}</b> hạ giá, còn lại <b>{{ha_gia_con_lai}}</b> → <b>{{ket_luan}}</b> ({{kiem_dinh}}). Đây là mô tả hồi cứu, chưa kiểm soát nguồn và thời gian quan sát.</li>
{{#if co_mo_hinh}}<li>Giá ước tính lệch trung vị <b>{{sai_so}}</b> so với giá thật (MdAPE, tin mô hình chưa thấy). Vì vậy chỉ coi là rao cao/thấp bất thường khi lệch ≥ 30% so với ước tính. <b>{{rao_cao}}</b> tin rao cao hơn ước tính ≥ 30%, <b>{{rao_thap}}</b> thấp hơn ≥ 30%.</li>{{/if}}
{{#if co_mat_tien}}<li>Mặt tiền: dữ liệu thô <b>+{{mt_tho}}%</b> giá/m², mô hình (toàn quốc) <b>+{{mt_mo_hinh}}%</b>; đắt hơn ở {{mt_nhom}} trong {{mt_so_nhom}} nhóm cùng quận–diện tích.</li>{{/if}}
</ul></div>{{/each}}""",
}
DATASETS.update(CARD_DATASETS)


# ----------------------------------------------------------------- live queries (Superset Jinja)
# BQ1, BQ3 and the price-check tool take the buyer's own numbers: budget, area and rooms typed in
# range filters, the road km to the place of work/study, the area and price of the listing being
# looked at. Listing-level datasets simply follow these filters. Datasets whose answer depends on
# the whole selection (the listings nothing beats, the finding cards, the tool's peer group) read
# the filters inside their SQL through Superset's Jinja macros (ENABLE_TEMPLATE_PROCESSING):
# get_filters(column, remove_filter=True) returns the typed bounds and tells Superset not to apply
# them again outside; filter_values(column) returns the chosen values. Bounds pass Jinja's |float
# and chosen values the where_in quoting, so a filter value cannot inject SQL. Without any filter
# (dataset refresh, drill to detail) the queries fall back to the default province / place, so
# they stay small.
# Dashboards open on a default scenario; the insights (src/dashboard/insights.py) state facts of the
# Gold band with the same span ("ngan_sach", "area_band").
BQ1_DEFAULT = {"province_name": HCM, "category_label": HOUSE, "ngan_sach": "3 - 5 tỷ"}
BQ1_BUDGET = (3, 5)  # tỷ
BQ2_DEFAULT = {"category_label": HOUSE, "province_name": HCM}
BQ3_DEFAULT = {"noi_den": "Khu công nghệ cao (Thủ Đức)", "category_label": HOUSE, "area_band": "50 - 80 m²", "ngan_sach": "3 - 5 tỷ"}
BQ3_RANGES = {"gia_ty": (3, 5), "area": (50, 80), "road_km": 15}
TOOL_DEFAULT = {"dt_can_xem": 60, "gia_can_xem_ty": 6}  # a 60 m² house asking 6 tỷ (100 triệu/m²)
TOOL_AREA_TOLERANCE = 0.2  # peers: same type and area, floor area within ±20% of the typed one
TITLE_FLAGS = ("title_has_legal", "title_has_furnished", "title_has_frontage", "title_has_elevator", "title_has_car_access")


def quantile(expr: str, q: float) -> str:
    """Exact percentile with linear interpolation, like Spark's percentile() in Gold (approx_percentile is not exact)."""
    s = f"array_sort(array_agg({expr}) FILTER (WHERE {expr} IS NOT NULL))"
    pos = f"({q} * (cardinality({s}) - 1))"
    low, high = (f"element_at({s}, CAST({fn}({pos}) AS integer) + 1)" for fn in ("floor", "ceil"))
    return f"({low} + ({pos} - floor({pos})) * ({high} - {low}))"


def bounds(column: str, name: str) -> str:
    """Jinja: ``name.lo`` / ``name.hi`` = the bounds typed in the range filter on ``column`` (none when open)."""
    return ("{% set " + name + " = namespace(lo=none, hi=none) %}"
            "{% for f in get_filters('" + column + "', remove_filter=True) %}"
            "{% if f.op in ('>=', '==') %}{% set " + name + ".lo = f.val|float %}{% endif %}"
            "{% if f.op in ('<=', '==') %}{% set " + name + ".hi = f.val|float %}{% endif %}{% endfor %}")


def within(name: str, expr: str) -> str:
    """Jinja: SQL conditions for the bounds read by ``bounds``."""
    return ("{% if " + name + ".lo is not none %} AND " + expr + " >= {{ " + name + ".lo }}{% endif %}"
            "{% if " + name + ".hi is not none %} AND " + expr + " <= {{ " + name + ".hi }}{% endif %}")


def bound(name: str, side: str) -> str:
    """Jinja: one bound as a SQL double, NULL when open."""
    value = f"{name}.{side}"
    return "CAST({{ " + value + " if " + value + " is not none else 'NULL' }} AS double)"


def chosen(column: str, expr: str, fallback: str | None = None) -> str:
    """Jinja: AND expr IN (the values chosen in the select filter on ``column``), else the fallback value."""
    values = f"filter_values('{column}')"
    other = "{% else %} AND " + expr + " = '" + fallback + "'" if fallback else ""
    return "{% if " + values + " %} AND " + expr + " IN {{ " + values + "|where_in }}" + other + "{% endif %}"


def vn_trim(expr: str) -> str:
    """Vietnamese number text without trailing zeros: 3 / 3,5 / 12,25."""
    return f"regexp_replace({vnf(expr, 2)}, ',?0+$', '')"


def range_text(name: str, unit: str, everything: str) -> str:
    """'3–5 tỷ', 'từ 3 tỷ', 'đến 5 tỷ' from the bounds read by ``bounds``."""
    lo, hi = bound(name, "lo"), bound(name, "hi")
    return (f"CASE WHEN {lo} IS NULL AND {hi} IS NULL THEN '{everything}' WHEN {hi} IS NULL THEN 'từ ' || {vn_trim(lo)} || ' {unit}' "
            f"WHEN {lo} IS NULL THEN 'đến ' || {vn_trim(hi)} || ' {unit}' WHEN {lo} = {hi} THEN {vn_trim(lo)} || ' {unit}' "
            f"ELSE {vn_trim(lo)} || '–' || {vn_trim(hi)} || ' {unit}' END")


# Bounds of the typed inputs: a range filter only accepts numbers between the min and max of its target column.
DATASETS["input_bounds"] = """SELECT * FROM (VALUES (0e0, 0e0, 0, 0e0, 0.1e0, 10e0), (100e0, 1000e0, 10, 60e0, 300e0, 1000e0))
    AS t(gia_ty, area, rooms, road_km, gia_can_xem_ty, dt_can_xem)"""

# ---- BQ1: what the typed budget buys, by district.
# District distance to the province centre (median over all its listings) and centroid are fixed
# properties of a district, so the label "  4,2 km · Quận 3" is the same in every BQ1 dataset and a
# click on a district bar or dot filters the other charts (cross-filter on quan_theo_km or lat/lon).
DISTRICT_KM = (f"(SELECT location_key, {quantile('distance_to_center_km', 0.5)} AS km FROM {G}.fact_listing "
               "WHERE is_dup_representative GROUP BY 1)")
CENTROIDS = f"(SELECT location_key, MAX(centroid_lat) AS lat, MAX(centroid_lon) AS lon FROM {G}.agg_commute_district GROUP BY 1)"
# Left-padded with spaces, so the bars sort by distance (a space sorts before any digit).
KM_LABEL = "COALESCE(replace(lpad(format('%.1f', k.km), 5, ' '), '.', ',') || ' km', 'chưa rõ km') || ' · ' || l.district_name"
DISTRICT_ZONE = """CASE WHEN k.km < 5 THEN '1. Quận trung tâm (< 5 km)' WHEN k.km < 10 THEN '2. Quận cách 5–10 km'
                   WHEN k.km IS NOT NULL THEN '3. Quận xa hơn 10 km' END"""
BQ1_LISTING = f"""
        SELECT f.source_id, f.location_key, f.property_category_key, l.province_name, l.district_name, c.category_label,
               f.price, f.price / 1e9 AS gia_ty, f.area, f.rooms, f.price_per_m2 / 1e6 AS gia_m2_tr,
               k.km AS km_quan, {KM_LABEL} AS quan_theo_km, {DISTRICT_ZONE} AS vung_kc, kc.lat, kc.lon,
               CAST(pb.band_key AS varchar) || '. ' || pb.band_label AS muc_ngan_sach,
               f.title, f.ad_url, {LINK_TIN} AS link_tin, {", ".join(f"COALESCE(f.{c}, false) AS {c}" for c in TITLE_FLAGS)}
        FROM {G}.fact_listing f
        JOIN {G}.dim_location l ON l.location_key = f.location_key
        JOIN {G}.dim_property_category c ON c.property_category_key = f.property_category_key
        JOIN {G}.dim_price_band pb ON pb.band_key = f.price_band_key
        LEFT JOIN {DISTRICT_KM} k ON k.location_key = f.location_key
        LEFT JOIN {CENTROIDS} kc ON kc.location_key = f.location_key
        WHERE f.is_dup_representative AND f.price > 0 AND f.area > 0 AND l.district_name IS NOT NULL AND l.district_name <> 'Unknown'"""
BQ1_BOUNDS = bounds("gia_ty", "b_gia") + bounds("area", "b_dt") + bounds("rooms", "b_phong")
BQ1_SELECTED = (f"SELECT * FROM ({BQ1_LISTING}) t WHERE true{chosen('province_name', 'province_name', HCM)}"
                f"{chosen('category_label', 'category_label', HOUSE)}{within('b_gia', 'gia_ty')}{within('b_dt', 'area')}{within('b_phong', 'rooms')}")
# b beats x (src/gold/gold_rules.py _dominates): no dearer, no smaller, at least as many rooms
# (unknown only against unknown), every title flag x has; strictly better on one of them.
BQ1_DOMINATES = ("b.price <= x.price AND b.area >= x.area AND ((b.rooms IS NULL AND x.rooms IS NULL) OR b.rooms >= x.rooms) AND "
                 + " AND ".join(f"(b.{c} OR NOT x.{c})" for c in TITLE_FLAGS)
                 + " AND (b.price < x.price OR b.area > x.area OR b.rooms > x.rooms OR "
                 + " OR ".join(f"(b.{c} AND NOT x.{c})" for c in TITLE_FLAGS) + ")")
# Listings in the typed range and whether a listing of the same district beats them (the Pareto
# set of build_budget_tradeoff.py, recomputed for the buyer's own range instead of a fixed band).
BQ1_PARETO = BQ1_BOUNDS + f"""
        WITH sel AS ({BQ1_SELECTED})
        SELECT x.source_id, x.province_name, x.district_name, x.category_label, x.quan_theo_km, x.vung_kc, x.km_quan, x.lat, x.lon, x.title,
               x.gia_ty, x.area, x.rooms, x.gia_m2_tr, x.ad_url, x.link_tin,
               NOT EXISTS (SELECT 1 FROM sel b WHERE b.location_key = x.location_key AND b.property_category_key = x.property_category_key
                           AND {BQ1_DOMINATES}) AS khong_bi_troi,
               x.gia_m2_tr / approx_percentile(x.gia_m2_tr, 0.5) OVER (PARTITION BY x.location_key, x.property_category_key) AS so_voi_median_quan
        FROM sel x"""
# Finding card for the typed range: widest / narrowest district (exact medians), area per 10 km, share beaten.
BQ1_CARD = BQ1_BOUNDS + f"""
        WITH p AS ({BQ1_PARETO}),
        q AS (SELECT province_name, category_label, district_name, COUNT(*) AS n, {quantile('area', 0.5)} AS median_area, MAX(km_quan) AS km
              FROM p GROUP BY 1, 2, 3),
        s AS (SELECT province_name, category_label, SUM(n) AS n, COUNT_IF(n >= {MIN_GROUP}) AS n_quan,
                     max_by(district_name, CASE WHEN n >= {MIN_EXTREME} THEN median_area END) AS rong_nhat,
                     MAX(CASE WHEN n >= {MIN_EXTREME} THEN median_area END) AS rong_m2,
                     min_by(district_name, CASE WHEN n >= {MIN_EXTREME} THEN median_area END) AS hep_nhat,
                     MIN(CASE WHEN n >= {MIN_EXTREME} THEN median_area END) AS hep_m2,
                     regr_slope(CASE WHEN n >= {MIN_GROUP} THEN median_area END, CASE WHEN n >= {MIN_GROUP} THEN km END) AS slope,
                     corr(CASE WHEN n >= {MIN_GROUP} THEN median_area END, CASE WHEN n >= {MIN_GROUP} THEN km END) AS r,
                     COUNT(CASE WHEN n >= {MIN_GROUP} AND km IS NOT NULL THEN 1 END) AS n_dist
              FROM q GROUP BY 1, 2),
        d AS (SELECT province_name, category_label, AVG(CASE WHEN khong_bi_troi THEN 0e0 ELSE 1e0 END) AS bi_troi FROM p GROUP BY 1, 2),
        t AS (SELECT province_name, category_label, district_name AS quan_bieu_do,
                     row_number() OVER (PARTITION BY province_name, category_label ORDER BY n DESC, district_name) AS rk FROM q),
        k AS (SELECT DISTINCT l.province_name, c.category_label FROM {G}.dim_location l CROSS JOIN {G}.dim_property_category c
              WHERE true{chosen('province_name', 'l.province_name', HCM)}{chosen('category_label', 'c.category_label', HOUSE)})
        SELECT k.province_name, k.category_label, {range_text('b_gia', 'tỷ', 'mọi mức giá')} AS ngan_sach,
               CASE WHEN {bound('b_dt', 'lo')} IS NULL AND {bound('b_dt', 'hi')} IS NULL THEN '' ELSE ' · diện tích ' || {range_text('b_dt', 'm²', '')} END
               || CASE WHEN {bound('b_phong', 'lo')} IS NULL THEN '' ELSE ' · từ ' || {vn_trim(bound('b_phong', 'lo'))} || ' phòng ngủ' END AS dieu_kien,
               COALESCE(s.n, 0) > 0 AS co_tin, {vnf('s.n')} AS so_tin, COALESCE(s.n_quan, 0) AS so_quan,
               COALESCE(s.rong_nhat <> s.hep_nhat, false) AS co_cuc_tri,
               s.rong_nhat, {vnf('s.rong_m2')} AS rong_m2, s.hep_nhat, {vnf('s.hep_m2')} AS hep_m2, {vnf('s.rong_m2 / s.hep_m2', 1)} AS gap_lan,
               CASE WHEN s.rong_nhat <> s.hep_nhat THEN s.rong_m2 / s.hep_m2 END AS gap_so,
               COALESCE(s.n_dist, 0) >= 3 AND s.slope IS NOT NULL AS co_xu_huong, {vnf('s.slope * 10')} AS them_m2_10km, {vnf('s.r', 2)} AS r,
               {vnp('d.bi_troi')} AS bi_troi, t.quan_bieu_do
        FROM k LEFT JOIN s ON s.province_name = k.province_name AND s.category_label = k.category_label
        LEFT JOIN d ON d.province_name = k.province_name AND d.category_label = k.category_label
        LEFT JOIN t ON t.province_name = k.province_name AND t.category_label = k.category_label AND t.rk = 1"""
# The trade-off chart: one dot per listing (area, price) of one district, since a listing is only
# beaten by a listing of its own district. A district bar / circle click or the district filter picks
# the district; otherwise the district with the most listings (as the card says).
FRONTIER_SERIES = ("1. Nên xem (không tin nào cùng quận trội hơn)", "2. Có tin cùng quận rẻ hơn mà không kém")
BQ1_PICKED = "filter_values('district_name') or filter_values('quan_theo_km') or get_filters('lat')"
BQ1_FRONTIER = BQ1_BOUNDS + f"""
        WITH p AS ({BQ1_PARETO}),
        top AS (SELECT district_name FROM p GROUP BY 1 ORDER BY COUNT(*) DESC, district_name LIMIT 1)
        SELECT p.*, CASE WHEN p.khong_bi_troi THEN '{FRONTIER_SERIES[0]}' ELSE '{FRONTIER_SERIES[1]}' END AS nhom_pareto,
               p.district_name || ' · ' || substr(p.title, 1, 60) || ' (' || p.source_id || ')' AS ten_tin
        FROM p
        WHERE {{% if not ({BQ1_PICKED}) %}}p.district_name = (SELECT district_name FROM top){{% else %}}true{{% endif %}}"""
# Heatmap of every bounded budget band (the open-ended under 1 tỷ and from 20 tỷ are left out) by
# district. Every district with one cell of >= MIN_GROUP listings gets an empty row in every band,
# because the heatmap takes its row order from the rows it reads first (the first band).
HEATMAP_BANDS = (2, 7)
BQ1_HEATMAP = f"""
        WITH m AS (SELECT CAST(band_key AS varchar) || '. ' || band_label AS muc_ngan_sach FROM {G}.dim_price_band
                   WHERE band_key BETWEEN {HEATMAP_BANDS[0]} AND {HEATMAP_BANDS[1]}),
        b AS (SELECT province_name, category_label, quan_theo_km, km_quan, muc_ngan_sach, area FROM ({BQ1_LISTING}) t
              WHERE km_quan IS NOT NULL AND muc_ngan_sach IN (SELECT muc_ngan_sach FROM m)),
        g AS (SELECT DISTINCT province_name, category_label, quan_theo_km, km_quan
              FROM (SELECT province_name, category_label, quan_theo_km, km_quan FROM b
                    GROUP BY province_name, category_label, quan_theo_km, km_quan, muc_ngan_sach HAVING COUNT(*) >= {MIN_GROUP}) c)
        SELECT b.* FROM b JOIN g ON g.province_name = b.province_name AND g.category_label = b.category_label AND g.quan_theo_km = b.quan_theo_km
        UNION ALL
        SELECT g.province_name, g.category_label, g.quan_theo_km, g.km_quan, m.muc_ngan_sach, CAST(NULL AS double) FROM g CROSS JOIN m"""
DATASETS.update({
    "bq1_live": BQ1_LISTING,
    "bq1_pareto_live": BQ1_PARETO,
    "bq1_card_live": BQ1_CARD,
    "bq1_frontier_live": BQ1_FRONTIER,
    "bq1_heatmap": BQ1_HEATMAP,
    # Example pairs (Gold evidence, built per band): listing A in the typed range.
    "budget_pairs_live": BQ1_BOUNDS + f" SELECT * FROM {G}.ev_budget_pairs WHERE true"
                         f"{within('b_gia', 'gia_a_ty')}{within('b_dt', 'dt_a')}{within('b_phong', 'phong_a')}",
})

# ---- BQ3: the listings worth a look for the typed budget, area and road km.
BQ3_BOUNDS = bounds("gia_ty", "b_gia") + bounds("area", "b_dt") + bounds("road_km", "b_km")
# b beats x (src/gold/amenities.py choice_frontier_ids): no dearer, no smaller, no farther by road,
# near every amenity x is near; strictly better on one of them.
BQ3_DOMINATES = ("b.price <= x.price AND b.area >= x.area AND b.road_km <= x.road_km AND "
                 + " AND ".join(f"(b.co_{k} OR NOT x.co_{k})" for k in KIND_ORDER)
                 + " AND (b.price < x.price OR b.area > x.area OR b.road_km < x.road_km OR "
                 + " OR ".join(f"(b.co_{k} AND NOT x.co_{k})" for k in KIND_ORDER) + ")")
# The type is not narrowed when no place is chosen either (drill to detail): the default type then.
COMMUTE_LIVE = BQ3_BOUNDS + f"""
        WITH sel AS (
            SELECT r.destination_name AS noi_den, r.province_name, COALESCE(NULLIF(r.district_name, 'Unknown'), '(chưa rõ quận)') AS district_name,
                   c.category_label, r.road_km, r.road_min, r.ring AS vanh_dai, r.price, r.price / 1e9 AS gia_ty, r.area,
                   r.price_per_m2 / 1e6 AS gia_m2_tr, r.lat, r.lon, r.source_id, a.so_tien_ich, a.cho_m, a.truong_m, a.benh_vien_m, {_NEAR_COLUMNS},
                   COALESCE(NULLIF(concat_ws(', ', {_NEAR_LIST}), ''), 'không có trong bán kính') AS tien_ich_gan,
                   CASE a.so_tien_ich {_AMENITY_CLASS} END AS muc_tien_ich, {", ".join(f"COALESCE(a.gan_{k}, false) AS co_{k}" for k in KIND_ORDER)}
            FROM {G}.fact_listing_commute r
            JOIN {G}.fact_listing_amenity a ON a.source_id = r.source_id AND a.is_covered
            JOIN {G}.dim_property_category c ON c.property_category_key = r.property_category_key
            WHERE r.road_km IS NOT NULL AND r.price > 0 AND r.area > 0{chosen('noi_den', 'r.destination_name', BQ3_DEFAULT['noi_den'])}
                  {chosen('category_label', 'c.category_label')}{{% if not filter_values('noi_den') %}} AND c.category_label = '{HOUSE}'{{% endif %}}
                  {within('b_gia', 'r.price / 1e9')}{within('b_dt', 'r.area')}{within('b_km', 'r.road_km')})
        SELECT x.*, NOT EXISTS (SELECT 1 FROM sel b WHERE b.noi_den = x.noi_den AND b.category_label = x.category_label
                                AND {BQ3_DOMINATES}) AS dang_xem
        FROM sel x"""
_GAN = ", ".join(f"gan_{k}" for k in KIND_ORDER)


def _j(expr: str) -> str:
    return "{{ " + expr + " }}"


def picked(column: str, fallback: str) -> str:
    """Jinja: the first value chosen in the select filter on ``column`` (else the fallback), as a SQL string literal."""
    return "'" + _j("((filter_values('" + column + "') or ['" + fallback + "'])[0])|replace(\"'\", \"''\")") + "'"


# BQ3 map: distance rings around the place every RING_STEP_KM, drawn as small dots.
RING_STEP_KM, RING_DOTS_PER_KM, RING_MAX_KM = 5, 24, 30
MAP_DOT_M, MAP_PLACE_M, MAP_RING_M = 350, 700, 40  # dot radius (metres) of a listing, the place, a ring dot
# Jinja: the outer ring is the typed road km rounded up to 5 km (20 km when open), at most 30 km.
RING_TOP = ("{% set ring_top = 20 if b_km.hi is none else [[((b_km.hi / " + str(RING_STEP_KM) + ")|round(0, 'ceil')|int) * "
            + str(RING_STEP_KM) + ", " + str(RING_STEP_KM) + "]|max, " + str(RING_MAX_KM) + "]|min %}")
RING_LABEL = "'Vòng ' || lpad(CAST(rk.km AS varchar), 2, ' ') || ' km chim bay'"
RING_LABELS = [f"Vòng {km:>2} km chim bay" for km in range(RING_STEP_KM, RING_MAX_KM + 1, RING_STEP_KM)]
BQ3_BEATEN = "5. Có căn khác tốt hơn hoặc bằng"
DATASETS.update({
    "commute_live": COMMUTE_LIVE,
    # Only the listing table needs the title, the link and the BQ2 position.
    "commute_live_detail": f"""
        SELECT b.*, f.title, CASE pa.price_position {_PEER} ELSE 'Chưa đủ nhóm so sánh' END AS so_voi_nhom, {LINK_TIN} AS link_tin
        FROM ({COMMUTE_LIVE}) b
        JOIN {G}.fact_listing f ON f.source_id = b.source_id
        LEFT JOIN {G}.fact_listing_price_assessment pa ON pa.source_id = b.source_id""",
    # The listings worth a look at their own coordinates; the place itself is a black dot,
    # repeated for every type and amenity filter value so that it survives those filters; and
    # straight-line distance rings around the place, every 5 km up to the typed road km (a home
    # within X km by road is within X km as the crow flies, so every dot lies inside the last ring).
    # r_m: dot radius in metres (the chart clamps it to a few pixels).
    "commute_live_map": f"""
        SELECT noi_den, category_label, {_GAN}, lat, lon, road_km, muc_tien_ich, {MAP_DOT_M} AS r_m FROM ({COMMUTE_LIVE}) r WHERE dang_xem
        UNION ALL
        SELECT p.noi_den, c.category_label, {", ".join(f"y_{k}.v" for k in KIND_ORDER)}, p.destination_lat, p.destination_lon, 0e0, '{PLACE}', {MAP_PLACE_M}
        FROM {BQ3_PLACES} p CROSS JOIN {G}.dim_property_category c
        {" ".join(f"CROSS JOIN (VALUES 'Có', 'Không') AS y_{k}(v)" for k in KIND_ORDER)}
        WHERE true{chosen('noi_den', 'p.noi_den', BQ3_DEFAULT['noi_den'])}
        UNION ALL
        {RING_TOP}SELECT p.noi_den, {picked('category_label', HOUSE)}, {", ".join(picked(f"gan_{k}", "Có") for k in KIND_ORDER)},
               p.destination_lat + rk.km / 111.32 * cos(radians(a.i * 360e0 / ({RING_DOTS_PER_KM} * rk.km))),
               p.destination_lon + rk.km / (111.32 * cos(radians(p.destination_lat))) * sin(radians(a.i * 360e0 / ({RING_DOTS_PER_KM} * rk.km))),
               CAST(NULL AS double), {RING_LABEL}, {MAP_RING_M}
        FROM {BQ3_PLACES} p CROSS JOIN UNNEST(sequence({RING_STEP_KM}, {_j('ring_top')}, {RING_STEP_KM})) AS rk(km)
        CROSS JOIN UNNEST(sequence(0, {RING_DOTS_PER_KM} * rk.km - 1)) AS a(i)
        WHERE true{chosen('noi_den', 'p.noi_den', BQ3_DEFAULT['noi_den'])}""",
    # Trade-off chart: every listing in the typed ranges (road km, price, area as the dot size);
    # the ones worth a look coloured by amenities as on the map, the others grey.
    "commute_live_frontier": f"""
        SELECT r.*, CASE WHEN r.dang_xem THEN r.muc_tien_ich ELSE '{BQ3_BEATEN}' END AS nhom_diem,
               r.district_name || ' · ' || {vnf('r.gia_ty', 2)} || ' tỷ · ' || {vnf('r.area')} || ' m² · ' || {vnf('r.road_km', 1)}
               || ' km (' || r.source_id || ')' AS ten_tin
        FROM ({COMMUTE_LIVE}) r""",
    # Finding card: how many listings are worth a look, the nearest of them and the nearest one near every amenity kind.
    "bq3_card_live": BQ3_BOUNDS + f"""
        WITH r AS ({COMMUTE_LIVE}),
        s AS (SELECT noi_den, category_label, COUNT(*) AS n, COUNT_IF(dang_xem) AS n_xem, COUNT_IF(so_tien_ich = {len(KIND_ORDER)}) AS n_du,
                     {pick("g", "dang_xem", NEAR_FIRST)}, {pick("d", f"so_tien_ich = {len(KIND_ORDER)}", NEAR_FIRST)}
              FROM r GROUP BY 1, 2),
        k AS (SELECT p.noi_den, c.category_label FROM {BQ3_PLACES} p CROSS JOIN {G}.dim_property_category c
              WHERE true{chosen('noi_den', 'p.noi_den', BQ3_DEFAULT['noi_den'])}{chosen('category_label', 'c.category_label', HOUSE)})
        SELECT k.noi_den, k.category_label, {range_text('b_gia', 'tỷ', 'mọi mức giá')} AS ngan_sach,
               {range_text('b_dt', 'm²', 'mọi diện tích')} AS dien_tich,
               CASE WHEN {bound('b_km', 'hi')} IS NULL THEN 'mọi quãng đường' ELSE 'tối đa ' || {vn_trim(bound('b_km', 'hi'))} || ' km đường bộ' END AS quang_duong,
               COALESCE(s.n, 0) > 0 AS co_tin, {vnf('s.n')} AS so_tin, {vnf('s.n_xem')} AS so_xem,
               s.g_quan, {vnf('s.g_km', 1)} AS g_km, {vnf('s.g_phut')} AS g_phut, {vnf('s.g_gia', 2)} AS g_gia, {vnf('s.g_dt')} AS g_dt, s.g_ti,
               COALESCE(s.n_du, 0) > 0 AS co_du, COALESCE(s.d_sid = s.g_sid, false) AS trung,
               s.d_quan, {vnf('s.d_km', 1)} AS d_km, {vnf('s.d_gia', 2)} AS d_gia, {vnf('s.d_dt')} AS d_dt
        FROM k LEFT JOIN s ON s.noi_den = k.noi_den AND s.category_label = k.category_label""",
})

LAND_DEEP = 0.32  # NQ 87/2025, article 6: position 4 (the lowest) = 50% x 80% x 80% of position 1 (the street front, the price in the table)
# Land price table of HCMC 2026, one row per street segment. The gazette PDF misprints two commune names (src/gold/land_price_rules.py).
LAND_STREETS = f"""SELECT CASE ward_name WHEN 'XÃ PHÚ BÌNH MỸ' THEN 'XÃ BÌNH MỸ' WHEN 'XÃ XUÂN THÁI SƠN' THEN 'XÃ XUÂN THỚI SƠN' ELSE ward_name END AS phuong_gia_dat,
    street_name AS duong_gia_dat, residential_price_vnd_m2 / 1e6 AS gia_dat_tr FROM {G}.dim_land_price_hcm_2026 WHERE residential_price_vnd_m2 > 0"""

# ---- BQ2 tool: is the asking price of the listing I am looking at high for its peers?
# The buyer types the floor area and the asking price (range filters in "exact" mode, read here with
# get_filters); peers are listings of the same type in the chosen province / districts with a floor
# area within ±20%. They are injected inside, so the peer median (window) covers exactly that group.
TOOL_BINS = ("1. Rẻ hơn căn này > 30%", "2. Rẻ hơn 10–30%", "3. Tương đương (±10%)", "4. Đắt hơn 10–30%", "5. Đắt hơn > 30%")
TOOL_INPUT = ("{% set g = get_filters('gia_can_xem_ty', remove_filter=True) %}{% set d = get_filters('dt_can_xem', remove_filter=True) %}"
              "{% set gia = [((g[0].val if g else " + str(TOOL_DEFAULT["gia_can_xem_ty"]) + ")|float), 0.01]|max %}"
              "{% set dt = [((d[0].val if d else " + str(TOOL_DEFAULT["dt_can_xem"]) + ")|float), 1]|max %}"
              "{% set x = gia * 1000 / dt %}")
# Channel 2 of the tool: the ward and street chosen in the filters, else the peers' own land prices.
TOOL_INPUT += "{% set lp = filter_values('phuong_gia_dat', remove_filter=True) %}{% set ld = filter_values('duong_gia_dat', remove_filter=True) %}"
_LAND_ROWS = ("{% if ld %} AND duong_gia_dat IN {{ ld|where_in }}{% endif %}")
LAND_PICK = ("{% if lp %}(SELECT " + quantile("gia_dat_tr", 0.5) + " FROM ({LAND_STREETS}) WHERE phuong_gia_dat IN {{ lp|where_in }}" + _LAND_ROWS
             + "){% else %}CAST(NULL AS double){% endif %}")
LAND_FROM = ("{% if lp %}(SELECT array_join(array_agg(DISTINCT {% if ld %}duong_gia_dat || ', ' || {% endif %}phuong_gia_dat), '; ') FROM ({LAND_STREETS}) "
             "WHERE phuong_gia_dat IN {{ lp|where_in }}" + _LAND_ROWS + "){% else %}'trung vị của các căn tương đồng'{% endif %}")
_PPM2, _X = "f.price_per_m2 / 1e6", _j("x")
_BIN = (f"CASE WHEN {_PPM2} < 0.7 * {_X} THEN '{TOOL_BINS[0]}' WHEN {_PPM2} < 0.9 * {_X} THEN '{TOOL_BINS[1]}' "
        f"WHEN {_PPM2} <= 1.1 * {_X} THEN '{TOOL_BINS[2]}' WHEN {_PPM2} <= 1.3 * {_X} THEN '{TOOL_BINS[3]}' ELSE '{TOOL_BINS[4]}' END")
# Histogram buckets of price per m²: a round width (1, 2 or 5 x 10^k triệu) near a sixth of the typed price per m².
_SIXTH = f"({_X} / 6e0)"
_POW = f"power(10e0, floor(log10({_SIXTH})))"
_STEP = f"({_POW} * CASE WHEN {_SIXTH} / {_POW} >= 5 THEN 5 WHEN {_SIXTH} / {_POW} >= 2 THEN 2 ELSE 1 END)"
# nhom_mau repeats the bin so the bar chart colours each bin (series) through label_colors.
LAND_PICK, LAND_FROM = (part.replace("{LAND_STREETS}", LAND_STREETS) for part in (LAND_PICK, LAND_FROM))
DATASETS["price_tool"] = TOOL_INPUT + f"""
        SELECT l.province_name, NULLIF(l.district_name, 'Unknown') AS district_name, c.category_label,
               f.price / 1e9 AS gia_ty, f.area, {_PPM2} AS gia_m2_tr, f.rooms, f.title, f.ad_url, {LINK_TIN} AS link_tin,
               CAST({_j('gia')} AS double) AS gia_can_xem_ty, CAST({_j('dt')} AS double) AS dt_can_xem, CAST({_X} AS double) AS gia_m2_can_xem_tr,
               ({_PPM2} / {_X} - 1) * 100 AS chenh_so_voi_can_xem_pct, {_BIN} AS so_voi_can_xem, {_BIN} AS nhom_mau,
               floor({_PPM2} / {_STEP}) * {_STEP} AS khoang_gia_m2,
               f.price_per_m2 / approx_percentile(f.price_per_m2, 0.5) OVER () AS so_voi_median_nhom,
               k.land_ref_price_per_m2 / 1e6 AS gia_dat_tr, CASE WHEN c.model_category <> 'can_ho' THEN {LAND_PICK} END AS gia_dat_can_xem_tr,
               {LAND_FROM} AS nguon_gia_dat, CAST(NULL AS varchar) AS phuong_gia_dat, CAST(NULL AS varchar) AS duong_gia_dat
        FROM {G}.fact_listing f
        JOIN {G}.dim_location l ON l.location_key = f.location_key
        JOIN {G}.dim_property_category c ON c.property_category_key = f.property_category_key
        LEFT JOIN {G}.fact_listing_check k ON k.source_id = f.source_id
        WHERE f.is_dup_representative AND f.price_per_m2 > 0
              AND f.area BETWEEN {_j(f'dt * {1 - TOOL_AREA_TOLERANCE}')} AND {_j(f'dt * {1 + TOOL_AREA_TOLERANCE}')}
              {chosen('province_name', 'l.province_name', HCM)}{chosen('district_name', 'l.district_name')}{chosen('category_label', 'c.category_label', HOUSE)}"""
_LAND = f"COALESCE(MAX(gia_dat_can_xem_tr), {quantile('gia_dat_tr', 0.5)})"  # triệu/m², street front
# One bar per reference: the listing looked at, channel 1 (its peers), channel 2 (land price, street front and the lowest alley position).
TOOL_REFS = ("1. Căn bạn nhập", "2. Kênh 1: trung vị căn tương đồng", "3. Kênh 2: giá đất mặt tiền", "4. Kênh 2: giá đất hẻm, mức thấp nhất (32%)")
DATASETS["tool_refs"] = DATASETS["price_tool"].replace("SELECT l.province_name", "WITH p AS (SELECT l.province_name", 1) + f"""),
        q AS (SELECT MAX(gia_m2_can_xem_tr) AS x, {quantile('gia_m2_tr', 0.5)} AS nhom, {_LAND} AS dat FROM p)
        SELECT t.nhan, t.nhan AS nhom_mau, t.gia_m2_tr, {picked('province_name', HCM)} AS province_name, {picked('district_name', '')} AS district_name,
               {picked('category_label', HOUSE)} AS category_label, CAST(NULL AS varchar) AS phuong_gia_dat, CAST(NULL AS varchar) AS duong_gia_dat
        FROM q CROSS JOIN UNNEST(ARRAY[{", ".join(f"'{label}'" for label in TOOL_REFS)}], ARRAY[q.x, q.nhom, q.dat, q.dat * {LAND_DEEP}]) AS t(nhan, gia_m2_tr)
        WHERE t.gia_m2_tr IS NOT NULL"""
_P = {q: quantile("gia_m2_tr", q) for q in (0.25, 0.5, 0.75)}
_XM, _DT = "MAX(gia_m2_can_xem_tr)", "MAX(dt_can_xem)"
# One row: every number of the verdict, formatted Vietnamese style (metric label = Handlebars field).
TOOL_CARD_METRICS = [
    m(f"MAX(dt_can_xem) = {TOOL_DEFAULT['dt_can_xem']} AND MAX(gia_can_xem_ty) = {TOOL_DEFAULT['gia_can_xem_ty']}", "mac_dinh"),
    m(vnf("COUNT(*)"), "so_can"), m(f"COUNT(*) >= {MIN_GROUP}", "du"), m("MAX(province_name)", "tinh"), m("MAX(category_label)", "loai"),
    m("CASE WHEN COUNT(DISTINCT district_name) <= 3 THEN array_join(array_sort(array_agg(DISTINCT district_name)), ', ') "
      "ELSE CAST(COUNT(DISTINCT district_name) AS varchar) || ' quận/huyện' END", "pham_vi"),
    m(vn_trim(_DT), "dt"), m(vn_trim("MAX(gia_can_xem_ty)"), "gia"), m(vnf(_XM, 1), "x"),
    m(vn_trim(f"{_DT} * {1 - TOOL_AREA_TOLERANCE}"), "dt_lo"), m(vn_trim(f"{_DT} * {1 + TOOL_AREA_TOLERANCE}"), "dt_hi"),
    *[m(vnf(_P[q], 1), f"p{int(q * 100)}") for q in _P],
    m(f"CASE WHEN {_XM} >= {_P[0.5]} THEN 'cao hơn ' ELSE 'thấp hơn ' END || {vnp(f'abs({_XM} / {_P[0.5]} - 1)')}", "chenh"),
    m(vnp("AVG(CASE WHEN gia_m2_tr < gia_m2_can_xem_tr THEN 1e0 ELSE 0e0 END)"), "re_hon"),
    m(f"CASE WHEN {_XM} > {_P[0.75]} THEN 'cao hơn P75 của nhóm: nên thương lượng, hỏi rõ vì sao giá cao (vị trí, mặt tiền, pháp lý)' "
      f"WHEN {_XM} < {_P[0.25]} THEN 'thấp hơn P25 của nhóm: rẻ bất thường, cần kiểm tra diện tích thật, pháp lý, tình trạng nhà' "
      "ELSE 'trong khoảng P25–P75: mức giá phổ biến của nhóm' END", "ket_luan"),
    # The verdict as a coloured badge (the card's HTML is sanitized, so the colour is an emoji), as on the gauge.
    m(f"CASE WHEN {_XM} > {_P[0.75]} THEN '🔴 Cao hơn P75 của nhóm' WHEN {_XM} < {_P[0.25]} THEN '🟢 Thấp hơn P25 của nhóm' "
      "ELSE '⚪ Trong khoảng phổ biến P25–P75' END", "huy_hieu"),
    *[m(vnf(f"{_P[q]} * {_DT} / 1e3", 2), f"gia_p{int(q * 100)}") for q in _P],
    m(f"{_LAND} IS NOT NULL", "co_gia_dat"), m("MAX(nguon_gia_dat)", "nguon_gia_dat"), m(vnf(_LAND), "dat_mt"), m(vnf(f"{_LAND} * {LAND_DEEP}"), "dat_hem"),
    m(vnf(f"{_XM} / {_LAND}", 1), "dat_lan"),
    m(f"CASE WHEN {_XM} < {LAND_DEEP} * {_LAND} THEN '🔴 thấp hơn cả mức thấp nhất của bảng giá: hỏi kỹ pháp lý, diện tích thật' "
      f"WHEN {_XM} < {_LAND} THEN '🟡 hợp lý nếu nhà trong hẻm; nếu là nhà mặt tiền thì rẻ bất thường, cần hỏi kỹ' "
      "ELSE '⚪ cao hơn giá đất Nhà nước, như phần lớn tin rao' END", "ket_luan_dat"),
]

CARD_TEMPLATES.update({
    "bq1_card_live": """{{#each data}}<div><b>{{province_name}} · {{category_label}} · {{ngan_sach}}{{dieu_kien}}</b>
{{#if co_tin}} – {{so_tin}} tin, {{so_quan}} quận ≥ 5 tin<ul>
{{#if co_cuc_tri}}<li>Cùng điều kiện: <b>{{hep_nhat}}</b> chỉ được <b>{{hep_m2}} m²</b>, <b>{{rong_nhat}}</b> được <b>{{rong_m2}} m²</b> – gấp {{gap_lan}} lần (median diện tích, so các quận ≥ 30 tin).</li>
{{else}}<li>Chưa có đủ quận ≥ 30 tin để so diện tích giữa các quận: nới khoảng ngân sách hoặc diện tích.</li>{{/if}}
{{#if co_xu_huong}}<li>Mỗi 10 km xa trung tâm, cùng điều kiện được thêm khoảng <b>{{them_m2_10km}} m²</b> (tương quan r = {{r}}, giữa các quận).</li>{{/if}}
<li><b>{{bi_troi}}</b> tin có một tin cùng quận rẻ hơn mà không kém (diện tích, số phòng, đặc điểm nêu trong tiêu đề) – danh sách nên xem ở cuối trang.</li>
{{#if quan_bieu_do}}<li>Biểu đồ đánh đổi giá – diện tích mở sẵn <b>{{quan_bieu_do}}</b> (quận nhiều tin nhất): bấm một quận ở bản đồ, biểu đồ khoảng cách hoặc chọn ở thanh lọc để xem quận khác.</li>{{/if}}</ul>
{{else}}<ul><li>Không có tin nào thỏa điều kiện: nới khoảng ngân sách, diện tích hoặc số phòng.</li></ul>{{/if}}
<div><small>Mọi số trên thẻ được Trino tính lại theo đúng điều kiện đang nhập ở thanh lọc.</small></div></div>{{/each}}""",
    "bq3_card_live": """{{#each data}}<div><b>Làm/học ở {{noi_den}}</b> · {{category_label}} · ngân sách <b>{{ngan_sach}}</b> · diện tích {{dien_tich}} · {{quang_duong}}<ul>
{{#if co_tin}}<li>{{so_tin}} tin thỏa điều kiện (có tọa độ), chỉ <b>{{so_xem}} căn đáng xem</b>: mỗi tin còn lại đều có một căn khác tốt hơn hoặc bằng ở cả giá, diện tích, quãng đường và tiện ích.</li>
<li>Căn đáng xem gần nhất: <b>{{g_quan}}</b>, <b>{{g_km}} km</b> đường bộ (khoảng {{g_phut}} phút khi đường thông thoáng), {{g_gia}} tỷ, {{g_dt}} m², gần: {{g_ti}}.</li>
{{#if co_du}}{{#unless trung}}<li>Gần nhất mà có đủ chợ/siêu thị, trường, bệnh viện: <b>{{d_quan}}</b>, <b>{{d_km}} km</b>, {{d_gia}} tỷ, {{d_dt}} m².</li>{{/unless}}
{{else}}<li>Không tin nào thỏa điều kiện gần đủ cả chợ/siêu thị, trường và bệnh viện.</li>{{/if}}
{{else}}<li>Không có tin nào thỏa điều kiện: nới khoảng ngân sách, diện tích hoặc quãng đường.</li>{{/if}}
</ul><div><small>"Căn đáng xem" được tính lại theo đúng khoảng đang nhập. Bộ lọc tiện ích không áp dụng cho thẻ này.</small></div></div>{{/each}}""",
})
TOOL_TEMPLATE = """{{#each data}}<div>{{#if du}}<h3>{{huy_hieu}}</h3>{{/if}}<b>Căn bạn nhập: {{dt}} m², {{gia}} tỷ → {{x}} triệu/m²</b> · so với {{so_can}} căn {{loai}} rộng {{dt_lo}}–{{dt_hi}} m² ở {{pham_vi}} ({{tinh}})
{{#if du}}<ul><li>Giá chào/m² của nhóm tương đồng: P25 <b>{{p25}}</b> · median <b>{{p50}}</b> · P75 <b>{{p75}}</b> triệu/m². Căn này <b>{{chenh}}</b> so với median; {{re_hon}} căn tương đồng rao rẻ hơn.</li>
<li>Kết luận: <b>{{ket_luan}}</b>.</li>
<li>Với {{dt}} m², giá chào phổ biến của nhóm là <b>{{gia_p25}}–{{gia_p75}} tỷ</b> (median {{gia_p50}} tỷ).</li>
{{#if co_gia_dat}}<li>Kênh 2, bảng giá đất TP.HCM 2026 ({{nguon_gia_dat}}): mặt tiền <b>{{dat_mt}}</b>, hẻm thấp nhất <b>{{dat_hem}}</b> triệu/m². Căn này bằng <b>{{dat_lan}} lần</b> giá mặt tiền: <b>{{ket_luan_dat}}</b>.</li>{{/if}}</ul>
{{else}}<ul><li>Chưa đủ căn tương đồng để so (cần ≥ 5): chọn thêm quận lân cận hoặc bỏ chọn quận.</li></ul>{{/if}}
{{#if mac_dinh}}<div><b>Đây đang là số ví dụ.</b> Gõ diện tích và giá chào của căn bạn đang cân nhắc vào hai ô “Căn cần kiểm tra” ở thanh lọc bên trái.</div>{{/if}}
<div><small>So trên giá chào, không phải giá giao dịch: chỉ để tham khảo khi thương lượng.</small></div></div>{{/each}}"""

# ---- BQ2, channel 2: the land price table of HCMC 2026 (NQ 87/2025/NQ-HĐND, Gold dim_land_price_hcm_2026).
# The table prices position 1 (street front). Article 6 sets positions 2, 3 and 4 at 50%, 40% and 32% of it,
# so a house in an alley can be asked below the street-front price without being cheap.
LAND_BANDS = ("1. Dưới mức thấp nhất của bảng giá (< 0,32 lần)", "2. Dưới giá mặt tiền (0,32–1 lần)", "3. Gấp 1–2 lần giá mặt tiền",
              "4. Gấp 2–4 lần", "5. Từ 4 lần trở lên")
LAND_PLACES = ("1. Tin ghi “mặt tiền”", "2. Tin ghi “hẻm”", "3. Không ghi")
LAND_FLAGS = {"BELOW_STATE_PRICE": "1. Dưới giá đất mặt tiền", "LOW_OUTLIER": "1. Thấp bất thường (dưới P5)", "NORMAL": "2. Mức thường gặp",
              "HIGH_OUTLIER": "3. Cao bất thường (trên P95)"}
LAND_MIN_WARD = 30  # listings behind a ward median
LAND_WRONG_UNIT = 0.05  # below this, 11 of the 13 titles that state a price (batch 20/11) are 3 times or more above the stored price
LAND_PEERS = {"duoi_p25": "1. Rẻ hơn P25 nhóm", "p25_p75": "2. Trong P25–P75", "tren_p75": "3. Đắt hơn P75 nhóm"}
LAND_LEVELS = {"DUONG": "Theo đường", "PHUONG": "Theo phường mới", "QUAN": "Theo quận cũ", "KHONG": "Chưa có"}


def land_case(expr: str, labels: dict[str, str]) -> str:
    return f"CASE {expr} " + " ".join(f"WHEN '{code}' THEN '{label}'" for code, label in labels.items()) + " END"


_RATIO = "k.land_price_ratio"
_LAND_BAND = (f"CASE WHEN {_RATIO} IS NULL THEN NULL WHEN {_RATIO} < {LAND_DEEP} THEN '{LAND_BANDS[0]}' WHEN {_RATIO} < 1 THEN '{LAND_BANDS[1]}' "
              f"WHEN {_RATIO} < 2 THEN '{LAND_BANDS[2]}' WHEN {_RATIO} < 4 THEN '{LAND_BANDS[3]}' ELSE '{LAND_BANDS[4]}' END")
LAND_SCOPE = f"""FROM {G}.fact_listing f
        JOIN {G}.fact_listing_check k ON k.source_id = f.source_id
        JOIN {G}.dim_location l ON l.location_key = f.location_key
        JOIN {G}.dim_property_category c ON c.property_category_key = f.property_category_key
        LEFT JOIN {G}.fact_listing_price_assessment a ON a.source_id = f.source_id
        WHERE f.is_dup_representative AND f.price_per_m2 > 0 AND l.province_name = '{HCM}' AND c.model_category IN ('nha_pho', 'dat', 'biet_thu')"""
DATASETS["land_check"] = f"""
        SELECT l.province_name, NULLIF(l.district_name, 'Unknown') AS district_name, c.category_label, k.land_ref_ward AS phuong_moi,
               {land_case('k.land_ref_level', LAND_LEVELS)} AS muc_khop, k.land_ref_price_per_m2 / 1e6 AS gia_dat_tr, {_RATIO} AS ty_le_gia_dat,
               {_LAND_BAND} AS muc_gia_dat, {_LAND_BAND} AS nhom_mau,
               least(floor({_RATIO} / 0.25) * 0.25, 5e0) AS khoang_ty_le,
               CASE WHEN regexp_like(normalize(lower(f.title), NFC), 'hẻm|hẽm|hxh|ngõ') THEN '{LAND_PLACES[1]}' WHEN f.title_has_frontage THEN '{LAND_PLACES[0]}'
                    ELSE '{LAND_PLACES[2]}' END AS vi_tri_rao,
               {land_case('a.price_position', LAND_PEERS)} AS kenh_1, {land_case('k.land_price_flag', LAND_FLAGS)} AS kenh_2,
               f.price / 1e9 AS gia_ty, f.area, f.price_per_m2 / 1e6 AS gia_m2_tr, {PHONE_MASK} AS title, {LINK_TIN} AS link_tin
        {LAND_SCOPE}"""
DATASETS["land_streets"] = LAND_STREETS

# ---- "Lời rao": do the words of a title (gấp, ngộp, giá rẻ, chính chủ…) come with a lower asking price?
# The claim is checked against the listing's own asking price (no model estimate): each listing is
# compared with the exact median price per m² of the listings on the SAME site, in the same district,
# type and area band (groups >= CLAIM_PEER_MIN), so a site's pricing habits do not pass for an effect
# of the words. A claim is a regular expression on the lower-cased NFC title; a title can carry several.
CLAIMS = {label: rx for _, label, rx in TITLE_CLAIMS}  # shared with BQ4 (src/gold/reprice_rules.py)
PRICE_CLAIMS = list(CLAIMS)[:4]  # the claims about the price ("chính chủ" is about the seller)
NO_CLAIM = "6. Không ghi lời nào (đối chứng)"
DEFAULT_CLAIM = "2. Gấp / cần tiền"
CLAIM_PEER_MIN = 10   # listings per site × district × type × area band
CLAIM_CELL_MIN = 30   # listings per claim (and per claim × site) before a median is shown
CLAIM_YES, CLAIM_NO = "Tin ghi lời này", "Tin không ghi lời này"
_CLAIM_ARRAY = ("filter(ARRAY[" + ", ".join(f"IF(regexp_like(normalize(lower(f.title), NFC), '{rx}'), '{label}')"
                                         for label, rx in CLAIMS.items()) + "], v -> v IS NOT NULL)")
CLAIM_GROUP = ("source_key", "location_key", "property_category_key", "area_band_key")
DATASETS.update({
    # Tab "Bảng kiểm": one row per listing × claim (a listing without any claim is the reference group).
    "claim_rows": f"""
        WITH b AS (
            SELECT f.source_id, f.source_key, f.location_key, f.property_category_key, f.area_band_key, f.price_per_m2,
                   s.source, l.province_name, l.district_name, c.category_label, ab.band_label AS khoang_dt,
                   f.price / 1e9 AS gia_ty, f.area, {PHONE_MASK} AS title, {LINK_TIN} AS link_tin, {_CLAIM_ARRAY} AS loi
            FROM {G}.fact_listing f
            JOIN {G}.dim_source s ON s.source_key = f.source_key
            JOIN {G}.dim_location l ON l.location_key = f.location_key
            JOIN {G}.dim_property_category c ON c.property_category_key = f.property_category_key
            JOIN {G}.dim_area_band ab ON ab.band_key = f.area_band_key
            WHERE f.is_dup_representative AND f.price_per_m2 > 0 AND l.district_name IS NOT NULL AND l.district_name <> 'Unknown'),
        g AS (SELECT {", ".join(CLAIM_GROUP)}, COUNT(*) AS n_nhom, {quantile('price_per_m2', 0.5)} AS med
              FROM b GROUP BY {", ".join(CLAIM_GROUP)} HAVING COUNT(*) >= {CLAIM_PEER_MIN}),
        h AS (SELECT lc.source_id, CASE WHEN COALESCE(d.n_giam, 0) > 0 THEN 1e0 ELSE 0e0 END AS ha_gia_sau
              FROM {G}.fact_listing_lifecycle lc
              LEFT JOIN (SELECT source_id, COUNT_IF(direction = 'giam') AS n_giam FROM {G}.fact_listing_price_change GROUP BY 1) d
                   ON d.source_id = lc.source_id
              WHERE lc.observation_count >= 3)
        SELECT b.source_id, b.source, b.province_name, b.district_name, b.category_label, b.khoang_dt, b.gia_ty, b.area,
               b.price_per_m2 / 1e6 AS gia_m2_tr, g.med / 1e6 AS median_nhom_tr, g.n_nhom, b.title, b.link_tin, u.loi_rao,
               cardinality(b.loi) > 0 AS co_loi, (b.price_per_m2 / g.med - 1) * 100 AS chenh_nhom_pct,
               (1 - b.price_per_m2 / g.med) * 100 AS re_hon_nhom_pct, h.ha_gia_sau
        FROM b
        JOIN g ON {" AND ".join(f"g.{k} = b.{k}" for k in CLAIM_GROUP)}
        LEFT JOIN h ON h.source_id = b.source_id
        CROSS JOIN UNNEST(IF(cardinality(b.loi) = 0, ARRAY['{NO_CLAIM}'], b.loi)) AS u(loi_rao)
        WHERE b.price_per_m2 / g.med BETWEEN 1e0 / 3 AND 3""",
})
# Tab "Kiểm tra tin bạn đang xem": the peers of the BQ2 tool (same type and area, floor area ±20%),
# split by whether their title carries the claim chosen in the filter (removed from the outer query).
CLAIM_INPUT = ("{% set lf = get_filters('loi_rao', remove_filter=True) %}"
               "{% set loi = lf[0].val if lf else ['" + DEFAULT_CLAIM + "'] %}")
DATASETS["claim_tool"] = TOOL_INPUT + CLAIM_INPUT + f"""
        SELECT l.province_name, NULLIF(l.district_name, 'Unknown') AS district_name, c.category_label, s.source,
               f.price / 1e9 AS gia_ty, f.area, {_PPM2} AS gia_m2_tr, f.rooms, {PHONE_MASK} AS title, {LINK_TIN} AS link_tin,
               CAST({_j('gia')} AS double) AS gia_can_xem_ty, CAST({_j('dt')} AS double) AS dt_can_xem, CAST({_X} AS double) AS gia_m2_can_xem_tr,
               ({_PPM2} / {_X} - 1) * 100 AS chenh_so_voi_can_xem_pct, {_BIN} AS so_voi_can_xem,
               CASE WHEN cardinality(filter({_CLAIM_ARRAY}, v -> v IN {_j('loi|where_in')})) > 0 THEN '{CLAIM_YES}' ELSE '{CLAIM_NO}' END AS nhom_loi,
               {_j('loi|where_in')} AS loi_dang_xem, 'Giá chào/m² (triệu đồng)' AS so_sanh,
               f.price_per_m2 / approx_percentile(f.price_per_m2, 0.5) OVER () AS so_voi_median_nhom
        FROM {G}.fact_listing f
        JOIN {G}.dim_source s ON s.source_key = f.source_key
        JOIN {G}.dim_location l ON l.location_key = f.location_key
        JOIN {G}.dim_property_category c ON c.property_category_key = f.property_category_key
        WHERE f.is_dup_representative AND f.price_per_m2 > 0
              AND f.area BETWEEN {_j(f'dt * {1 - TOOL_AREA_TOLERANCE}')} AND {_j(f'dt * {1 + TOOL_AREA_TOLERANCE}')}
              {chosen('province_name', 'l.province_name', HCM)}{chosen('district_name', 'l.district_name')}{chosen('category_label', 'c.category_label', HOUSE)}"""


def versus(a: str, b: str) -> str:
    """'cao hơn 12%' / 'thấp hơn 8%': a against b."""
    return f"CASE WHEN {a} >= {b} THEN 'cao hơn ' ELSE 'thấp hơn ' END || {vnp(f'abs({a} / {b} - 1)')}"


_YES = f"nhom_loi = '{CLAIM_YES}'"
_PA, _PY, _PN = (quantile(e, 0.5) for e in ("gia_m2_tr", f"CASE WHEN {_YES} THEN gia_m2_tr END", f"CASE WHEN NOT ({_YES}) THEN gia_m2_tr END"))
_ASK = {  # what to ask the seller, by claim
    "1. Ngộp / cắt lỗ / hạ giá": "giá mua vào, khoản vay còn lại và hạn phải trả ngân hàng; trả giá dựa trên median nhóm ở trên, không dựa vào chữ “ngộp”",
    "2. Gấp / cần tiền": "vì sao cần bán gấp và hạn chót; nếu giá không thấp hơn nhóm thì “gấp” chỉ là lời quảng cáo",
    "3. Giá rẻ / rẻ nhất": "rẻ so với căn nào; giá thấp bất thường thì kiểm tra pháp lý, quy hoạch, diện tích thật",
    "4. Giá tốt": "căn so sánh mà người bán dùng để nói “giá tốt”; đối chiếu với median nhóm ở trên",
    "5. Chính chủ": "xem sổ và giấy tờ của người bán, đối chiếu tên chủ; hỏi có thu phí môi giới không",
}
CLAIM_TOOL_METRICS = [
    m(r"regexp_replace(MAX(loi_dang_xem), '^[0-9]+\. ', '')", "loi"),
    m(vnf("COUNT(*)"), "so_can"), m(vnf(f"COUNT_IF({_YES})"), "so_co"),
    m(f"COUNT(*) >= {MIN_GROUP}", "du"), m(f"COUNT_IF({_YES}) >= {MIN_GROUP}", "du_co"),
    m("MAX(province_name)", "tinh"), m("MAX(category_label)", "loai"),
    m("CASE WHEN COUNT(DISTINCT district_name) <= 3 THEN array_join(array_sort(array_agg(DISTINCT district_name)), ', ') "
      "ELSE CAST(COUNT(DISTINCT district_name) AS varchar) || ' quận/huyện' END", "pham_vi"),
    m(vn_trim(_DT), "dt"), m(vn_trim("MAX(gia_can_xem_ty)"), "gia"), m(vnf(_XM, 1), "x"),
    m(vn_trim(f"{_DT} * {1 - TOOL_AREA_TOLERANCE}"), "dt_lo"), m(vn_trim(f"{_DT} * {1 + TOOL_AREA_TOLERANCE}"), "dt_hi"),
    m(vnf(_PA, 1), "p_all"), m(vnf(_PY, 1), "p_co"), m(vnf(_PN, 1), "p_khong"),
    m(versus(_XM, _PA), "x_vs_all"), m(versus(_PY, _PN), "co_vs_khong"),
    m(vnf(f"COUNT_IF({_YES} AND gia_m2_tr < gia_m2_can_xem_tr)"), "co_re_hon"),
    m(f"CASE WHEN {_XM} < 0.9 * {_PA} THEN '🟢 Giá thấp hơn nhóm tương đồng ' || {vnp(f'1 - {_XM} / {_PA}')} || ': khớp với lời rao' "
      f"WHEN {_XM} <= 1.1 * {_PA} THEN '⚪ Giá ngang nhóm tương đồng (±10%): lời rao chưa thể hiện ở giá' "
      r"ELSE '🔴 Ghi “' || regexp_replace(MAX(loi_dang_xem), '^[0-9]+\. ', '') || '” nhưng giá/m² cao hơn nhóm tương đồng ' || "
      f"{vnp(f'{_XM} / {_PA} - 1')} || ': nên hỏi lại người bán' END", "huy_hieu"),
    m("CASE MAX(loi_dang_xem) " + " ".join(f"WHEN '{k}' THEN '{v}'" for k, v in _ASK.items()) + " END", "cau_hoi"),
]
CLAIM_TOOL_TEMPLATE = """{{#each data}}<div>{{#if du}}<h3>{{huy_hieu}}</h3>{{/if}}<b>Tin ghi “{{loi}}”: {{dt}} m², {{gia}} tỷ → {{x}} triệu/m²</b> · so với {{so_can}} căn {{loai}} rộng {{dt_lo}}–{{dt_hi}} m² ở {{pham_vi}} ({{tinh}})
{{#if du}}<ul><li>Median giá chào/m² của nhóm tương đồng: <b>{{p_all}}</b> triệu/m² → căn này <b>{{x_vs_all}}</b>.</li>
{{#if du_co}}<li>{{so_co}} tin trong nhóm cũng ghi “{{loi}}”: median <b>{{p_co}}</b> triệu/m², <b>{{co_vs_khong}}</b> so với tin không ghi ({{p_khong}} triệu/m²); {{co_re_hon}} tin trong số đó rao rẻ hơn căn này (danh sách bên dưới). Chênh này còn lẫn khác biệt giữa các quận và các sàn: mức chênh khi so trong cùng sàn, cùng quận ở tab "Bảng kiểm".</li>
{{else}}<li>Chỉ {{so_co}} tin trong nhóm ghi “{{loi}}” (cần ≥ 5 để so): chọn thêm quận lân cận hoặc bỏ chọn quận.</li>{{/if}}
<li>Nên hỏi người bán: {{cau_hoi}}.</li></ul>
{{else}}<ul><li>Chưa đủ căn tương đồng để so (cần ≥ 5): chọn thêm quận lân cận hoặc bỏ chọn quận.</li></ul>{{/if}}
<div><small>Giá chào trên tin rao, không phải giá giao dịch. Lời rao đọc từ tiêu đề tin; tương đồng: cùng loại hình, cùng khu vực đã chọn, diện tích ±20%.</small></div></div>{{/each}}"""


def claim_median(label: str) -> str:
    return quantile(f"CASE WHEN loi_rao = '{label}' THEN re_hon_nhom_pct END", 0.5)


def claim_text(label: str) -> str:
    """'rẻ hơn 3,9% (4.505 tin)' for one claim, or 'chưa đủ 30 tin'."""
    med, n = claim_median(label), f"COUNT_IF(loi_rao = '{label}')"
    return (f"CASE WHEN {n} >= {CLAIM_CELL_MIN} THEN (CASE WHEN {med} >= 0 THEN 'rẻ hơn ' || {vnf(med, 1)} "
            f"ELSE 'đắt hơn ' || {vnf(f'-{med}', 1)} END) || '% (' || {vnf(n)} || ' tin)' ELSE 'chưa đủ {CLAIM_CELL_MIN} tin' END")


_NO = f"CASE WHEN loi_rao = '{NO_CLAIM}' THEN chenh_nhom_pct END"
_SHOWN = {label: f"COUNT_IF(loi_rao = '{label}') >= {CLAIM_CELL_MIN}" for label in PRICE_CLAIMS}
CLAIM_STUDY_METRICS = [
    m(vnf("COUNT(DISTINCT source_id)"), "so_tin"),
    m(vnp("COUNT(DISTINCT CASE WHEN co_loi THEN source_id END) * 1e0 / COUNT(DISTINCT source_id)"), "ty_le_co_loi"),
    *[m(claim_text(label), f"t{i}") for i, label in enumerate([*CLAIMS, NO_CLAIM], start=1)],
    m(vnf(f"({quantile(_NO, 0.75)} - {quantile(_NO, 0.25)}) / 2"), "nua_iqr"),
    m(" + ".join(f"CASE WHEN {_SHOWN[k]} AND {claim_median(k)} > 0 THEN 1 ELSE 0 END" for k in PRICE_CLAIMS), "so_loi_re"),
    m(" + ".join(f"CASE WHEN {_SHOWN[k]} THEN 1 ELSE 0 END" for k in PRICE_CLAIMS), "so_loi_du"),
    m(vnf("greatest(" + ", ".join(f"CASE WHEN {_SHOWN[k]} THEN {claim_median(k)} END" for k in PRICE_CLAIMS) + ")", 1), "lon_nhat"),
]
CLAIM_STUDY_TEMPLATE = """{{#each data}}<div><b>{{so_tin}} tin so được với nhóm cùng sàn, cùng quận, cùng loại hình, cùng khoảng diện tích</b> ({{ty_le_co_loi}} tin có ít nhất một lời rao). Giá/m² của tin so với median nhóm, theo lời ghi trong tiêu đề:
<ul><li>“Ngộp / cắt lỗ / hạ giá”: <b>{{t1}}</b> · “Gấp / cần tiền”: <b>{{t2}}</b> · “Giá rẻ / rẻ nhất”: <b>{{t3}}</b></li>
<li>“Giá tốt”: <b>{{t4}}</b> · “Chính chủ”: <b>{{t5}}</b> · không ghi lời nào (đối chứng): {{t6}}</li>
<li><b>{{so_loi_re}}/{{so_loi_du}}</b> lời rao về giá (đủ ≥ 30 tin) đi kèm giá thấp hơn nhóm; mức rẻ hơn lớn nhất <b>{{lon_nhat}}%</b>, trong khi hai tin cùng nhóm thường lệch nhau <b>±{{nua_iqr}}%</b> (nửa khoảng P25–P75). Lời rao chỉ là tín hiệu tham khảo: hãy so giá/m² với nhóm tương đồng (tab đầu).</li></ul>
<div><small>Số trên thẻ được Trino tính lại theo tỉnh, loại hình, sàn đang chọn. Chỉ dùng tin có quận/huyện; nhóm ≥ 10 tin; bỏ tin lệch > 3 lần median nhóm.</small></div></div>{{/each}}"""


def values_sql(columns: list[str], rows: list[tuple]) -> str:
    """A literal table for evidence kept in files (label accuracy, ground truth)."""

    def lit(value: Any) -> str:
        if value is None:
            return "CAST(NULL AS double)"
        return "'" + str(value).replace("'", "''") + "'" if isinstance(value, str) else f"CAST({float(value)!r} AS double)"

    if not rows:
        return "SELECT " + ", ".join(f"CAST(NULL AS varchar) AS {c}" for c in columns) + " WHERE false"
    body = ", ".join("(" + ", ".join(lit(v) for v in row) + ")" for row in rows)
    return f"SELECT * FROM (VALUES {body}) AS t({', '.join(columns)})"


def evidence_rows() -> list[tuple]:
    """Label accuracy before/after the rule fix on the test split."""

    compare = PROJECT_ROOT / "docs/validation/label_accuracy_rules_compare.json"
    accuracy = []
    if compare.exists():
        test = json.loads(compare.read_text(encoding="utf-8"))["parts"]["test"]
        after = test["after"]
        accuracy.append((f"Loại hình – độ chính xác ({after.get('category_labelled', test['rows'])} tin)",
                         test["before"]["category_accuracy"], after["category_accuracy"]))
        for flag, label in (("legal", "Pháp lý"), ("frontage", "Mặt tiền"), ("car_access", "Ô tô tiếp cận"),
                            ("furnished", "Nội thất"), ("elevator", "Thang máy")):
            support = after.get(f"{flag}_support")
            name = f"{label} – recall" + (f" ({support} ca)" if support is not None else "")
            accuracy.append((name, test["before"][f"{flag}_recall"], after[f"{flag}_recall"]))
    return accuracy


_ACCURACY = evidence_rows()
DATASETS["label_accuracy"] = values_sql(["chi_so", "truoc", "sau"], _ACCURACY)
# Options of the claim filter of the tab "Kiểm tra tin bạn đang xem".
DATASETS["claim_labels"] = values_sql(["loi_rao"], [(label,) for label in CLAIMS])

# ---- BQ4 "Nên trả giá ngay hay chờ?": will the asking price of a listing be cut within 14 days?
# Pipeline: gold.fact_listing_snapshot (Spark: one row per listing × crawl, features and label) -> the models
# (src/quality/bq4_reprice_model.py, scikit-learn, rolling-origin test) -> gold.fact_reprice_score (Spark).
# The dashboard reads the two Gold tables, and the evaluation of the models (docs/validation/bq4_reprice_model.json).
REPRICE_JSON = PROJECT_ROOT / "docs/validation/bq4_reprice_model.json"
REPRICE_LEVELS = ("1. Cao", "2. Trung bình", "3. Thấp")
# What the buyer can do with a listing: its level (how likely a cut is) and its price/m² against its peers (±10%).
REPRICE_ACTIONS = ("1. Chờ hoặc trả thấp", "2. Trả giá ngay", "3. Chốt sớm nếu ưng", "4. So thêm căn khác")
REPRICE_HERE, REPRICE_OTHER, REPRICE_PEERS, REPRICE_ALL = "Tin đang xem", "Nhóm khác", "Trung vị nhóm", "Mọi tin"
REPRICE_EASIER, REPRICE_HARDER = "Dễ hạ giá hơn", "Ít hạ giá hơn"
REPRICE_FEATURES = {  # model inputs, in the buyer's words
    "source": "Sàn đăng tin", "province_top": "Tỉnh/thành", "category_label": "Loại hình",
    "change_since_first": "Giá đã đổi bao nhiêu từ lần đầu thấy", "log_price": "Giá chào", "log_area": "Diện tích",
    "log_peer_n": "Số tin cùng nhóm đang rao (cạnh tranh)", "log_posted_days_est": "Tin đăng bao lâu (ước từ mã tin)",
    "has_district": "Tin ghi rõ quận/huyện", "peer_gap": "Giá/m² so với tin cùng nhóm", "log_page": "Vị trí trang trên sàn",
    "peer_cut_rate": "Tỷ lệ hạ giá của thị trường 15 ngày qua", "age_days": "Số ngày đã theo dõi tin", "prior_cuts": "Số lần đã hạ giá",
    "prior_raises": "Số lần đã tăng giá", "days_since_change": "Số ngày từ lần đổi giá gần nhất", "n_obs_so_far": "Số lần đã thấy tin",
    "rooms": "Số phòng", "has_peer": "Có nhóm để so", "left_censored": "Tin có từ đầu đợt crawl",
    "claim_distress": "Tiêu đề ghi “ngộp/cắt lỗ”", "claim_urgent": "Tiêu đề ghi “gấp”", "claim_cheap": "Tiêu đề ghi “giá rẻ”",
    "claim_good_price": "Tiêu đề ghi “giá tốt”", "claim_owner": "Tiêu đề ghi “chính chủ”",
}
REPRICE = json.loads(REPRICE_JSON.read_text(encoding="utf-8")) if REPRICE_JSON.exists() else {}


def _vpct(value: float | None, digits: int = 1) -> str:
    """0.1374 -> '13,7%' (for fixed texts built from the evidence files)."""
    return "--" if value is None else f"{value * 100:.{digits}f}%".replace(".", ",")


# Inputs of one listing, grouped as in the model's explanation (EXPLAIN in src/gold/reprice_rules.py).
REPRICE_GROUPS = tuple(REPRICE_EXPLAIN)
REPRICE_SHORT = {"Luật: tin rao càng cao so với nhóm càng dễ hạ": "Luật: rao cao hơn nhóm", "Luật: tin đã hạ giá / rao lâu dễ hạ tiếp": "Luật: đã hạ / rao lâu"}
REPRICE_MODEL_COLORS = {"Rừng ngẫu nhiên": "#00702f", "Hồi quy logistic": "#3b8fd0", "Gradient boosting": "#f4a03a", "Đoán mò": "#8c8c8c"}


def reprice_score_sql() -> str:
    """The scores of the last crawl (gold.fact_reprice_score) with what was seen of each listing on that crawl
    (gold.fact_listing_snapshot), under the short names used by the BQ4 charts."""
    claims = " + ".join(f"IF(s.{c}, {1 << i}, 0)" for i, c in enumerate(CLAIM_COLUMNS))  # bit i: claim i in the title
    contributions = ", ".join(f"r.contrib_{g} AS dg_{g}" for g in REPRICE_GROUPS)
    return f"""SELECT r.source_id, round(r.rank_pct, 1) AS hang, r.reprice_level AS muc_so, round(s.posted_days_est) AS ngay_dang_uoc,
               CAST(s.prior_cuts AS integer) AS so_lan_ha, round(100 * s.change_since_first, 1) AS doi_gia_pct,
               CASE WHEN s.has_peer THEN round(100 * s.peer_gap, 1) END AS chenh_nhom_pct, round(100 * s.peer_cut_rate, 1) AS thi_truong_pct,
               CAST(s.peer_n AS integer) AS so_tin_nhom, COALESCE(s.page, -1) AS trang, {claims} AS loi, r.typical_rank_pct AS hang_dh,
               s.price_per_m2 / 1e6 AS gia_m2_crawl, IF(s.has_peer, s.peer_median_per_m2 / 1e6) AS nhom_m2,
               {contributions}
        FROM {G}.fact_reprice_score r
        JOIN {G}.fact_listing_snapshot s ON s.source_id = r.source_id AND s.snapshot_date = r.snapshot_date"""


def reprice_tables(ev: dict) -> dict[str, list[tuple]]:
    """Evaluation rows of the BQ4 models, from docs/validation/bq4_reprice_model.json."""
    keys = ("models", "auc", "sites", "importance", "facts", "roc", "gains", "deciles")
    if not ev:
        return {k: [] for k in keys}
    day = lambda s: f"{s[8:10]}/{s[5:7]}"  # noqa: E731
    models = []
    for i, w in enumerate(ev["test_windows"], start=1):
        lan = f"Lần {i}: {day(w['test_snapshots'][0])}–{day(w['test_snapshots'][1])}"
        for name, r in w["models"].items():
            by_source = r.get("roc_auc_by_source", {})
            diff = r.get("auc_minus_logistic_ci95") or [None, None]
            models.append((lan, REPRICE_SHORT.get(name, name), r["roc_auc"], *r["roc_auc_ci95"], r["pr_auc"], r["brier"], r["top10_cut_rate"], r["lift_top10"],
                           by_source.get("batdongsan"), by_source.get("guland"), *diff, w["test_cut_rate"], r["top20_cut_rate"],
                           r["top20_recall"]))
    bds = ev["levels_last_window_by_source"].get("batdongsan", {})
    importance = [(REPRICE_FEATURES.get(k, k), v) for k, v in ev["permutation_importance_last_window"][:10]]
    curves = ev["curves_last_window"]
    # The x axis in percent (0–100): Superset prints a numeric x axis without a percent format.
    roc = [("Đoán mò", round(100 * x), x) for x in curves["roc_fpr"]]
    gains = [("Đoán mò", 0, 0.0)] + [("Đoán mò", round(100 * x), x) for x in curves["gain_steps"]]
    for name, c in curves["by_model"].items():
        if name.startswith("Luật"):
            continue  # the two rules are compared in the AUC bars; the curves keep the three models
        roc += [(name, round(100 * x), t) for x, t in zip(curves["roc_fpr"], c["roc_tpr"])]
        gains += [(name, 0, 0.0)] + [(name, round(100 * x), g) for x, g in zip(curves["gain_steps"], c["gains"])]
    # Same cuts as the levels: rank ≥ 80 "Cao", ≥ 50 "Trung bình".
    deciles = [(f"{10 * (d['decile'] - 1)}–{10 * d['decile']}", REPRICE_LEVELS[0 if d["decile"] > 8 else 1 if d["decile"] > 5 else 2], d["cut_rate"], d["rows"])
               for d in ev["deciles_last_window"]]
    auc = [(lan, name, value) for lan, name, value, *_ in models] + [(lan, "Đoán mò", 0.5) for lan in dict.fromkeys(row[0] for row in models)]
    sites = [(name, label, r["roc_auc"] if site is None else r["roc_auc_by_source"].get(site))
             for name, r in ev["test_windows"][-1]["models"].items() if not name.startswith("Luật")
             for site, label in ((None, "1. Cả hai sàn"), ("batdongsan", "2. Riêng Batdongsan"), ("guland", "3. Riêng Guland"))]
    depth = ev["cut_depth_pct"]
    cuts = sum(v["cuts"] for v in depth.values())
    median = sum(v["median_pct"] * v["cuts"] for v in depth.values()) / cuts  # both sites: about the same depth
    last = ev["test_windows"][-1]["models"]
    chosen = ev["chosen_model"]
    rules = {n: r for n, r in last.items() if n.startswith("Luật")}
    facts = [("ty_le_ha_bds", ev["data"]["cut_rate_by_source"].get("batdongsan")),
             ("ty_le_ha_guland", ev["data"]["cut_rate_by_source"].get("guland")),
             ("muc_ha_median", median / 100),
             ("cao_bds", bds.get("1. Cao", {}).get("cut_rate")), ("thap_bds", bds.get("3. Thấp", {}).get("cut_rate")),
             ("cao_chia_thap_bds", bds["1. Cao"]["cut_rate"] / bds["3. Thấp"]["cut_rate"] if bds.get("1. Cao") and bds.get("3. Thấp") else None),
             ("auc_tot_nhat", ev["mean_roc_auc"][chosen]),
             ("auc_luat_tot_nhat", max(sum(w["models"][n]["roc_auc"] for w in ev["test_windows"]) / len(ev["test_windows"]) for n in rules)
              if rules else None),
             ("top20_bat_duoc", last[chosen]["top20_recall"]), ("top20_ty_le_ha", last[chosen]["top20_cut_rate"]),
             ("ty_le_ha_kiem_tra", ev["test_windows"][-1]["test_cut_rate"])]
    return {"models": models, "auc": auc, "sites": sites, "importance": importance, "facts": facts, "roc": roc, "gains": gains, "deciles": deciles}


_RT = reprice_tables(REPRICE)
# The decile bars end with one bar for all listings, the rate to compare with.
_DECILE_BARS = _RT["deciles"] + [(REPRICE_ALL, REPRICE_ALL, dict(_RT["facts"]).get("ty_le_ha_kiem_tra"), sum(r[3] for r in _RT["deciles"]))] * bool(_RT["deciles"])
# The rate of cuts seen in the last test window among the listings of the same score decile.
_DECILE_RATE = ("CASE " + " ".join(f"WHEN s.hang > {d.split('–')[0]} THEN {rate}e0" for d, _, rate, _ in reversed(_RT["deciles"][1:]))
                + (f" ELSE {_RT['deciles'][0][2]}e0 END" if _RT["deciles"] else " ELSE CAST(NULL AS double) END"))


def _money(ty: str) -> str:
    """An amount in tỷ as buyers say it: '300 triệu' below 1 tỷ (to 10 triệu), else '1,25 tỷ'."""
    return f"(CASE WHEN {ty} < 1 THEN {vnf(f'round({ty} * 100) * 10')} || ' triệu' ELSE {vn_trim(ty)} || ' tỷ' END)"


# How a buyer recognises a listing in the "Tin bạn đang xem" list: area · price · type · place · site and number. The list is
# narrow, so the area and price come first; the number is the one at the end of the listing's link (Batdongsan
# "…-pr46123709", Guland "…-123456"), so typing it finds the listing. Superset's search box splits on commas, so the
# help text asks for the area or the number, not the price ("9,9 tỷ").
TIN_LABEL = (f"{vnf('f.area')} || ' m² · ' || {_money('f.price / 1e9')} || ' · ' || replace(split_part(c.category_label, ' / ', 1), ' chung cư', '') "
             "|| ' · ' || COALESCE(NULLIF(l.district_name, 'Unknown'), l.province_name) || ' · ' "
             "|| upper(substr(f.source_id, 1, 1)) || replace(substr(f.source_id, 2), '_', ' ')")
REPRICE_BASE = f"""
        WITH s AS ({reprice_score_sql()})
        SELECT s.*, {TIN_LABEL} AS ma_tin, s.source_id AS ma_so, f.ad_url, src.source, l.province_name, NULLIF(l.district_name, 'Unknown') AS district_name, c.category_label,
               f.price / 1e9 AS gia_ty, f.area, f.price_per_m2 / 1e6 AS gia_m2_tr, {PHONE_MASK} AS title, {LINK_TIN} AS link_tin,
               CASE s.muc_so {" ".join(f"WHEN {i} THEN '{label}'" for i, label in enumerate(REPRICE_LEVELS, start=1))} END AS muc_kha_nang,
               CASE WHEN s.muc_so = 1 THEN '{REPRICE_ACTIONS[0]}' WHEN s.chenh_nhom_pct > 10 THEN '{REPRICE_ACTIONS[1]}'
                    WHEN s.muc_so = 3 AND s.chenh_nhom_pct < -10 THEN '{REPRICE_ACTIONS[2]}' ELSE '{REPRICE_ACTIONS[3]}' END AS hanh_dong,
               s.hang AS xep_hang_pct, s.hang_dh AS hang_dien_hinh, {_DECILE_RATE} AS ty_le_ha_nhom
        FROM s
        JOIN {G}.fact_listing f ON f.source_id = s.source_id
        JOIN {G}.dim_source src ON src.source_key = f.source_key
        JOIN {G}.dim_location l ON l.location_key = f.location_key
        JOIN {G}.dim_property_category c ON c.property_category_key = f.property_category_key
        WHERE f.price > 0 AND f.area > 0"""


def _signed(expr: str, digits: int = 0) -> str:
    return f"(CASE WHEN {expr} >= 0 THEN '+' ELSE '−' END || {vnf(f'abs({expr})', digits)} || '%')"


_CLAIM_WORDS = ("ngộp/cắt lỗ", "gấp", "giá rẻ", "giá tốt", "chính chủ")
# What each group says about the listing (its own values), in the order of REPRICE_GROUPS.
_FACTOR_TEXT = [
    f"CASE WHEN b.chenh_nhom_pct IS NULL THEN 'Giá/m²: không đủ tin cùng nhóm để so' ELSE 'Giá/m² ' || {_signed('b.chenh_nhom_pct')} || ' so với tin cùng nhóm' END",
    f"CASE WHEN b.so_lan_ha = 0 AND abs(b.doi_gia_pct) < 0.05 THEN 'Chưa đổi giá từ lần đầu thấy' "
    f"ELSE 'Đã hạ giá ' || CAST(b.so_lan_ha AS varchar) || ' lần, giá ' || {_signed('b.doi_gia_pct', 1)} || ' từ lần đầu thấy' END",
    f"CASE WHEN b.ngay_dang_uoc < 0 THEN 'Không ước được ngày đăng' ELSE 'Đăng khoảng ' || {vnf('b.ngay_dang_uoc')} || ' ngày trước' END",
    f"{vnf('b.thi_truong_pct', 1)} || '% tin cùng nhóm vừa hạ giá'",
    f"{vnf('b.so_tin_nhom')} || ' tin cùng nhóm đang rao'",
    f"'Giá ' || {vn_trim('b.gia_ty')} || ' tỷ, ' || {vnf('b.area')} || ' m²'",
    "'Loại hình: ' || b.category_label",
    "b.province_name || CASE WHEN b.district_name IS NULL THEN ', tin không ghi quận' ELSE ', ' || b.district_name END",
    f"CASE WHEN b.trang < 0 THEN 'Không rõ vị trí trang' ELSE 'Trang ' || {vnf('b.trang')} || ' trên sàn' END",
    "CASE WHEN b.loi = 0 THEN 'Tiêu đề không ghi “gấp”, “ngộp”…' ELSE 'Tiêu đề ghi: ' || array_join(filter(ARRAY["
    + ", ".join(f"IF(bitwise_and(b.loi, {1 << i}) > 0, '{w}')" for i, w in enumerate(_CLAIM_WORDS)) + "], v -> v IS NOT NULL), ', ') END",
]
# Signs a buyer can see on a listing. Each is tested on Batdongsan (where cuts are frequent enough): the share of its
# listings cut within 14 days against the average, with a standard error clustered by listing.
_SIGNS = (("s.peer_cut_rate >= 0.05", "Cả nhóm đang hạ giá (≥ 5% tin)"), ("s.prior_cuts >= 1", "Người bán đã từng hạ giá"),
          ("s.has_peer AND s.peer_gap > 0.1", "Rao đắt hơn nhóm > 10%"), ("s.has_peer AND s.peer_gap < -0.1", "Rao rẻ hơn nhóm > 10%"),
          ("s.posted_days_est BETWEEN 0 AND 7", "Mới đăng dưới 1 tuần"), ("s.posted_days_est > 365", "Đã đăng trên 1 năm"),
          ("c.category_label LIKE 'Căn hộ%'", "Căn hộ chung cư"), ("c.category_label LIKE 'Nhà phố%'", "Nhà phố"),
          ("c.category_label LIKE 'Biệt thự%'", "Biệt thự / liền kề"), ("l.province_name = 'Hà Nội'", "Ở Hà Nội"),
          (f"l.province_name = '{HCM}'", "Ở TP.HCM"), ("l.province_name = 'Đà Nẵng'", "Ở Đà Nẵng"),
          ("s.claim_distress", "Tiêu đề ghi “ngộp / cắt lỗ”"), ("s.claim_urgent", "Tiêu đề ghi “gấp”"),
          ("s.claim_cheap", "Tiêu đề ghi “giá rẻ”"), ("s.claim_good_price", "Tiêu đề ghi “giá tốt”"), ("s.claim_owner", "Tiêu đề ghi “chính chủ”"))
_SNAPSHOT_JOIN = f"""{G}.fact_listing_snapshot s
        JOIN {G}.dim_source src ON src.source_key = s.source_key
        JOIN {G}.dim_location l ON l.location_key = s.location_key
        JOIN {G}.dim_property_category c ON c.property_category_key = s.property_category_key"""
REPRICE_SIGNS = f"""
        WITH p AS (SELECT s.source_id, CAST(s.cut_within_14d AS double) AS y,
                          ARRAY[{", ".join(f"IF({rule}, '{name}')" for rule, name in _SIGNS)}] AS ds
                   FROM {_SNAPSHOT_JOIN}
                   WHERE s.label_known AND src.source = 'batdongsan'),
             chung AS (SELECT AVG(y) AS r FROM p),
             tin AS (SELECT u.ten, p.source_id, SUM(p.y) AS y, COUNT(*) AS n FROM p CROSS JOIN UNNEST(p.ds) AS u(ten)
                     WHERE u.ten IS NOT NULL GROUP BY 1, 2),
             gop AS (SELECT ten, COUNT(*) AS so_tin, SUM(n) AS n, SUM(y) / SUM(n) AS r FROM tin GROUP BY 1),
             sai_so AS (SELECT tin.ten, sqrt(SUM(power(tin.y - gop.r * tin.n, 2))) / MAX(gop.n) AS se
                        FROM tin JOIN gop ON gop.ten = tin.ten GROUP BY 1)
        SELECT gop.ten AS dau_hieu, gop.r / chung.r - 1 AS chenh, gop.r AS ty_le_ha, gop.so_tin,
               CASE WHEN gop.r > chung.r THEN '{REPRICE_EASIER}' ELSE '{REPRICE_HARDER}' END AS huong
        FROM gop JOIN sai_so ON sai_so.ten = gop.ten CROSS JOIN chung
        WHERE gop.so_tin >= 200 AND abs(gop.r - chung.r) > 1.96 * sai_so.se"""
DATASETS.update({
    "reprice_listing": REPRICE_BASE,
    "reprice_signs": REPRICE_SIGNS,
    # Every price cut seen between two crawls, by its depth (2-point bins).
    "reprice_cuts": f"""
        SELECT src.source, l.province_name, NULLIF(l.district_name, 'Unknown') AS district_name, c.category_label,
               CASE WHEN b.lo >= 15 THEN '≥ 15' ELSE IF(b.lo < 10, ' ', '') || CAST(b.lo AS varchar) || '–' || CAST(b.lo + 2 AS varchar) END AS khoang_ha
        FROM {_SNAPSHOT_JOIN}
        CROSS JOIN UNNEST(ARRAY[2 * CAST(floor((-100 * s.price_step_pct - 1) / 2) AS integer) + 1]) AS b(lo)
        WHERE s.is_cut""",
    # The listing looked at, on the model's own check: how often the listings ranked like it were really cut.
    "reprice_one_decile": f"""
        SELECT b.ma_tin, d.nhom_diem, d.ty_le_ha,
               CASE WHEN d.nhom_diem = '{REPRICE_ALL}' THEN '{REPRICE_ALL}'
                    WHEN TRY_CAST(split_part(d.nhom_diem, '–', 1) AS integer) = 10 * greatest(0, CAST(ceiling(b.xep_hang_pct / 10) AS integer) - 1)
                    THEN '{REPRICE_HERE}' ELSE '{REPRICE_OTHER}' END AS la_tin
        FROM ({REPRICE_BASE}) b
        CROSS JOIN ({values_sql(["nhom_diem", "muc", "ty_le_ha", "so_luot"], _DECILE_BARS)}) d""",
    # Its price per m² beside the median of its peers on the same crawl.
    "reprice_one_peer": f"""
        SELECT b.ma_tin, u.ten, u.ten AS mau, u.gia_m2
        FROM ({REPRICE_BASE}) b
        CROSS JOIN UNNEST(ARRAY['{REPRICE_HERE}', '{REPRICE_PEERS}'], ARRAY[b.gia_m2_crawl, b.nhom_m2]) AS u(ten, gia_m2)
        WHERE u.gia_m2 IS NOT NULL""",
    # One row per listing × group of inputs: how far the group moves the listing's rank (see EXPLAIN in the model).
    "reprice_factors": f"""
        SELECT b.ma_tin, u.yeu_to, u.dong_gop, CASE WHEN u.dong_gop > 0 THEN '{REPRICE_EASIER}' ELSE '{REPRICE_HARDER}' END AS huong
        FROM ({REPRICE_BASE}) b
        CROSS JOIN UNNEST(ARRAY[{", ".join(_FACTOR_TEXT)}], ARRAY[{", ".join(f"b.dg_{g}" for g in REPRICE_GROUPS)}]) AS u(yeu_to, dong_gop)
        WHERE abs(u.dong_gop) >= 1""",
    # The asking price of one listing on every crawl it was seen (gold.fact_listing_snapshot).
    "reprice_history": f"""
        SELECT t.ma_tin, date_format(s.snapshot_date, '%Y-%m-%d') AS ngay, s.price / 1e9 AS gia_ty
        FROM (SELECT f.source_id, {TIN_LABEL} AS ma_tin
              FROM {G}.fact_listing f
              JOIN {G}.dim_location l ON l.location_key = f.location_key
              JOIN {G}.dim_property_category c ON c.property_category_key = f.property_category_key
              WHERE f.price > 0 AND f.area > 0) t
        JOIN {G}.fact_listing_snapshot s ON s.source_id = t.source_id""",
    "reprice_models": values_sql(["lan", "mo_hinh", "auc", "auc_lo", "auc_hi", "pr_auc", "brier", "top10", "lift", "auc_bds", "auc_guland",
                                  "hon_logistic_lo", "hon_logistic_hi", "ty_le_ha_kiem_tra", "top20", "top20_bat_duoc"], _RT["models"]),
    "reprice_auc": values_sql(["lan", "mo_hinh", "auc"], _RT["auc"]),
    "reprice_sites": values_sql(["mo_hinh", "san", "auc"], _RT["sites"]),
    "reprice_importance": values_sql(["dac_trung", "giam_auc"], _RT["importance"]),
    "reprice_facts": values_sql(["chi_so", "gia_tri"], _RT["facts"]),
    "reprice_roc": values_sql(["mo_hinh", "ty_le_bao_nham", "ty_le_bat_dung"], _RT["roc"]),
    "reprice_gains": values_sql(["mo_hinh", "ty_le_tin_xem", "ty_le_bat_duoc"], _RT["gains"]),
    "reprice_deciles": values_sql(["nhom_diem", "muc", "ty_le_ha", "so_luot"], _DECILE_BARS),
})
_FACTS = dict(_RT["facts"])


def _dec(value: float | None, digits: int = 2) -> str:
    """0.5498 -> '0,55'."""
    return "--" if value is None else f"{value:.{digits}f}".replace(".", ",")


# How deep a cut usually is (P25–P75 of the cuts of both sites, %).
_DEPTH = ((round(min(v["p25_pct"] for v in REPRICE["cut_depth_pct"].values())), round(max(v["p75_pct"] for v in REPRICE["cut_depth_pct"].values())))
          if REPRICE else (3, 9))
_ACTION = "MAX(hanh_dong)"
REPRICE_CARD_METRICS = [
    m(f"CASE substr({_ACTION}, 1, 1) WHEN '1' THEN '🟢' WHEN '2' THEN '🟠' WHEN '3' THEN '🔵' ELSE '⚪' END || ' ' || substr({_ACTION}, 4)", "goi_y"),
    m(f"CASE substr({_ACTION}, 1, 1) WHEN '1' THEN 'Tin dễ bị hạ giá' WHEN '2' THEN 'Đắt hơn nhóm, ít khi tự hạ' "
      "WHEN '3' THEN 'Đã rẻ hơn nhóm, ít khi tự hạ' ELSE 'Chưa có dấu hiệu rõ' END", "ly_do"),
    m("MAX(category_label)", "loai"), m("MAX(COALESCE(district_name || ', ', '') || province_name)", "khu_vuc"),
    m(vn_trim("MAX(gia_ty)"), "gia"), m(vnf("MAX(area)"), "dt"), m("MAX(ad_url)", "url"),
    m(_money(f"MAX(gia_ty) * {_DEPTH[0] / 100}"), "ha_lo"), m(_money(f"MAX(gia_ty) * {_DEPTH[1] / 100}"), "ha_hi"),
]
REPRICE_CARD_TEMPLATE = """{{#each data}}<div><h2>{{goi_y}}</h2><h4>{{ly_do}}</h4>
<p>{{loai}} · {{khu_vuc}}<br/><b>{{gia}} tỷ · {{dt}} m²</b>{{#if url}} · <a href="{{url}}" target="_blank">Mở tin gốc</a>{{/if}}</p>
<p>Nếu hạ, thường bớt<br/><b>{{ha_lo}} – {{ha_hi}}</b></p></div>{{/each}}"""


# Scope of each default scenario, for the checks of the charts against Trino and against
# Gold's own Python rules (the saved query context of each chart carries the same defaults).
BQ1_SCOPE = f"""FROM {G}.fact_listing f JOIN {G}.dim_location l ON l.location_key = f.location_key
    JOIN {G}.dim_property_category c ON c.property_category_key = f.property_category_key
    WHERE f.is_dup_representative AND f.price > 0 AND f.area > 0 AND l.district_name IS NOT NULL AND l.district_name <> 'Unknown'
    AND l.province_name = '{HCM}' AND c.category_label = '{HOUSE}' AND f.price / 1e9 BETWEEN {BQ1_BUDGET[0]} AND {BQ1_BUDGET[1]}"""
BQ2_MODEL = f"""FROM {G}.fact_listing_price_model m JOIN {G}.fact_listing_price_assessment a ON a.source_id = m.source_id
    JOIN {G}.dim_property_category c ON c.property_category_key = a.property_category_key JOIN {G}.dim_location l ON l.location_key = a.location_key
    WHERE c.category_label = '{HOUSE}' AND l.province_name = '{HCM}'"""
_B3 = BQ3_RANGES
BQ3_WHERE = f"""WHERE r.destination_name = '{BQ3_DEFAULT["noi_den"]}' AND c.category_label = '{BQ3_DEFAULT["category_label"]}'
    AND r.price / 1e9 BETWEEN {_B3["gia_ty"][0]} AND {_B3["gia_ty"][1]} AND r.area BETWEEN {_B3["area"][0]} AND {_B3["area"][1]}
    AND r.road_km <= {_B3["road_km"]}"""
BQ3_SCOPE = f"""FROM {G}.fact_listing_commute r JOIN {G}.fact_listing_amenity a ON a.source_id = r.source_id AND a.is_covered
    JOIN {G}.dim_property_category c ON c.property_category_key = r.property_category_key JOIN {G}.dim_area_band ab ON ab.band_key = r.area_band_key
    JOIN {G}.dim_price_band pb ON pb.band_key = r.price_band_key
    {BQ3_WHERE}"""
_DT0 = float(TOOL_DEFAULT["dt_can_xem"])
TOOL_SCOPE = f"""FROM {G}.fact_listing f JOIN {G}.dim_location l ON l.location_key = f.location_key
    JOIN {G}.dim_property_category c ON c.property_category_key = f.property_category_key
    WHERE f.is_dup_representative AND f.price_per_m2 > 0 AND f.area BETWEEN {_DT0 * (1 - TOOL_AREA_TOLERANCE)} AND {_DT0 * (1 + TOOL_AREA_TOLERANCE)}
    AND l.province_name = '{HCM}' AND c.category_label = '{HOUSE}'"""
OVER, UNDER = "chenh_uoc_tinh_pct >= 30", "chenh_uoc_tinh_pct <= -30"


def expected_bq1_beaten() -> float:
    """Share of the default range's listings that a listing of the same district beats, by Gold's Python rule."""
    from collections import defaultdict

    from src.gold.gold_rules import pareto_efficient_ids

    groups: dict[int, list[dict]] = defaultdict(list)
    flags = ", ".join(f"COALESCE(f.{c}, false)" for c in TITLE_FLAGS)
    for sid, loc, price, area, rooms, *flag in trino_rows(f"SELECT f.source_id, f.location_key, f.price, f.area, f.rooms, {flags} {BQ1_SCOPE}"):
        groups[loc].append({"source_id": sid, "price": price, "area": area, "rooms": rooms, "flags": tuple(int(v) for v in flag)})
    total = sum(len(items) for items in groups.values())
    return 1 - sum(len(pareto_efficient_ids(items)) for items in groups.values()) / total


def expected_bq3_worth() -> float:
    """Listings worth a look in the default ranges, by Gold's Python rule (src/gold/amenities.py)."""
    from src.gold.amenities import choice_frontier_ids

    near = ", ".join(f"COALESCE(a.gan_{k}, false)" for k in KIND_ORDER)
    rows = trino_rows(f"""SELECT r.source_id, r.price, r.area, r.road_km, {near}
        FROM {G}.fact_listing_commute r JOIN {G}.fact_listing_amenity a ON a.source_id = r.source_id AND a.is_covered
        JOIN {G}.dim_property_category c ON c.property_category_key = r.property_category_key
        {BQ3_WHERE} AND r.road_km IS NOT NULL AND r.price > 0 AND r.area > 0""")
    items = [{"id": sid, "price": price, "area": area, "road_km": km, "near": tuple(int(v) for v in flags)}
             for sid, price, area, km, *flags in rows]
    return float(len(choice_frontier_ids(items)))


def expected_tool_median() -> float:
    """Median asking price per m² (triệu) of the default peers, computed in Python."""
    from statistics import median

    return median(row[0] / 1e6 for row in trino_rows(f"SELECT f.price_per_m2 {TOOL_SCOPE}"))


def expected_claim_listings() -> float:
    """Listings the claim check compares, in Python: groups of the same site, district, type and area band."""
    from collections import defaultdict
    from statistics import median

    groups: dict[tuple, list[float]] = defaultdict(list)
    for *key, ppm2 in trino_rows(f"""SELECT f.{", f.".join(CLAIM_GROUP)}, f.price_per_m2 FROM {G}.fact_listing f
            JOIN {G}.dim_source s ON s.source_key = f.source_key JOIN {G}.dim_location l ON l.location_key = f.location_key
            JOIN {G}.dim_property_category c ON c.property_category_key = f.property_category_key
            JOIN {G}.dim_area_band ab ON ab.band_key = f.area_band_key
            WHERE f.is_dup_representative AND f.price_per_m2 > 0 AND l.district_name IS NOT NULL AND l.district_name <> 'Unknown'"""):
        groups[tuple(key)].append(ppm2)
    count = 0
    for values in groups.values():
        if len(values) >= CLAIM_PEER_MIN:
            med = median(values)
            count += sum(1 / 3 <= v / med <= 3 for v in values)
    return float(count)


# Colours carry meaning: red = expensive / priced high / small, green = cheap /
# priced low / large, grey = typical. Applied through the dashboards' label_colors.
LABEL_COLORS = {
    "1. Dưới 60 tr/m²": "#1a9850", "2. 60–100 tr/m²": "#d9ef8b", "3. 100–200 tr/m²": "#fc8d59", "4. Trên 200 tr/m²": "#d73027",
    "1. Rao thấp hơn ước tính ≥ 30%": "#1a9850", "2. Trong ±30% ước tính": "#bdbdbd", "3. Rao cao hơn ước tính ≥ 30%": "#d73027",
    "1. Dưới 50 m²": "#d73027", "2. 50–80 m²": "#fc8d59", "3. 80–150 m²": "#91cf60", "4. Trên 150 m²": "#1a9850",
    # BQ3: black = the place of work/study; green = near every amenity, red = near none.
    PLACE: "#2b2b2b", AMENITY_CLASSES[3]: "#1a9850", AMENITY_CLASSES[2]: "#91cf60", AMENITY_CLASSES[1]: "#fc8d59",
    AMENITY_CLASSES[0]: "#d73027",
    near_label("cho"): "#2c7fb8", near_label("truong"): "#fdae61", near_label("benh_vien"): "#d73027", "Đủ cả 3": "#1a9850",
    # BQ3 road rings: warm = close to the place of work/study, cool = far.
    "1. Dưới 5 km": "#d73027", "2. 5–10 km": "#fc8d59", "3. 10–15 km": "#fee08b", "4. 15–20 km": "#91cf60",
    "5. 20–30 km": "#1a9850", "6. Từ 30 km": "#4575b4",
    "1. Dưới P25 nhóm": "#1a9850", "2. Trong P25–P75": "#bdbdbd", "3. Trên P75 nhóm": "#d73027",
    "1. Quận trung tâm (< 5 km)": "#d73027", "2. Quận cách 5–10 km": "#fc8d59", "3. Quận xa hơn 10 km": "#1a9850",
    HCM: "#2c7fb8", "Hà Nội": "#d73027",
    "Giá chào thật (median)": "#2b2b2b", "Giá ước tính (median)": "#2c7fb8",
    "Chênh thô (cùng quận, cùng diện tích)": "#bdbdbd", "Mô hình (đã kiểm soát vị trí, diện tích, phòng)": "#2c7fb8",
    "Luật cũ (v4)": "#bdbdbd", "Luật mới (v5)": "#1a9850",
    "PASS": "#1a9850", "WARN": "#fee08b", "REJECT": "#d73027",
    # BQ2 tool: peers cheaper than the listing looked at (green) or dearer (red).
    **dict(zip(TOOL_BINS, ("#1a9850", "#91cf60", "#bdbdbd", "#fc8d59", "#d73027"))),
    # BQ2 channel 2: green = asked below the land price, red = far above it.
    **dict(zip(LAND_BANDS, ("#1a9850", "#91cf60", "#bdbdbd", "#fc8d59", "#d73027"))),
    **dict(zip(TOOL_REFS, ("#2b2b2b", "#2c7fb8", "#d95f0e", "#fec44f"))),
    # Trade-off charts: listings worth a look stand out, the beaten ones are grey.
    FRONTIER_SERIES[0]: "#1a9850", FRONTIER_SERIES[1]: "#cfcfcf", BQ3_BEATEN: "#cfcfcf",
    # BQ3 distance rings: dark near the place, lighter further out.
    **dict(zip(RING_LABELS, ("#08306b", "#08519c", "#2171b5", "#4292c6", "#6baed6", "#9ecae1"))),
    # Claims: the listing looked at in black, listings with the claim orange, without it grey.
    CLAIM_YES: "#e6550d", CLAIM_NO: "#bdbdbd", "Căn bạn nhập": "#2b2b2b",
    "Median tin ghi lời này": "#e6550d", "Median tin không ghi lời này": "#bdbdbd",
    # BQ4: green = likely to be cut (wait), orange = dear but unlikely (haggle now), blue = unlikely (do not wait), grey = the rest.
    **dict(zip(REPRICE_LEVELS, ("#00702f", "#8fc7a1", "#d0d0d0"))), **dict(zip(REPRICE_ACTIONS, ("#00702f", "#f4a03a", "#3b8fd0", "#c4c4c4"))),
    REPRICE_EASIER: "#00702f", REPRICE_HARDER: "#3b8fd0", REPRICE_HERE: "#2b2b2b", REPRICE_OTHER: "#c4c4c4", REPRICE_PEERS: "#c4c4c4",
    "Tỷ lệ số lần hạ": "#3b8fd0", "Giảm ROC AUC": "#3b8fd0", "Giá chào (tỷ)": "#2b2b2b", **REPRICE_MODEL_COLORS, REPRICE_ALL: "#8c8c8c",
    **dict(zip(sorted({row[0] for row in _RT["models"]}), ("#9ecae1", "#2171b5"))),
}

# Chart specs. viz: kpi | bar | hbar | line | funnel | table | map. "scenario":
# slug whose default filters the saved query context carries. Charts marked
# "title_from_insights" get a finding computed from Gold as their title.
CHARTS: list[dict[str, Any]] = [
    # ---------------------------------------------------------- overview
    {"key": "ov_listings", "name": "Tin rao bán đang phân tích", "dataset": "market_overview", "viz": "kpi",
     "metric": m("SUM(n_listings)", "Tin"), "sub": "tin đại diện ở tỉnh, loại hình đang chọn",
     "check_sql": f"SELECT SUM(n_listings) FROM {G}.agg_market_overview"},
    {"key": "ov_median_m2", "name": "Median giá chào/m² (triệu)", "dataset": "market_overview", "viz": "kpi", "format": ",.1f",
     "metric": m("MAX(median_price_per_m2_tr)", "Triệu/m²"), "scenario": "tlcn-tong-quan",
     "sub": "median chính xác từ Gold, ở tỉnh và loại hình đang chọn"},
    {"key": "ov_gradient", "name": "Trung tâm / ngoại thành", "dataset": "map_price", "viz": "kpi", "format": ",.1f", "scenario": "tlcn-tong-quan",
     "metric": m("APPROX_PERCENTILE(CASE WHEN vanh_dai = '1. Dưới 5 km' THEN gia_m2_tr END, 0.5)"
                 " / APPROX_PERCENTILE(CASE WHEN vanh_dai IN ('4. 15–25 km', '5. Trên 25 km') THEN gia_m2_tr END, 0.5)", "lần"),
     "sub": "lần – giá/m² trong 5 km so với từ 15 km trở ra"},
    {"key": "ov_card", "name": "Kết luận cho lựa chọn hiện tại", "dataset": "ov_card", "viz": "card", "scenario": "tlcn-tong-quan"},
    # deck.gl groups rows by (lat, lon, colour), so one dot is one coordinate:
    # listings sharing a coordinate and a price class are drawn as one dot.
    {"key": "ov_map", "name": "Giá/m² theo vị trí (trong 30 km quanh trung tâm tỉnh) – mỗi chấm là một tọa độ, tin trùng tọa độ và cùng mức giá gộp thành một chấm",
     "dataset": "map_price",
     "viz": "map", "dimension": "muc_gia", "viewport": VIEW_HCM, "autozoom": True, "radius": 140, "scenario": "tlcn-tong-quan",
     "where": f"kc_trung_tam <= {MAP_RADIUS_KM}", "width": 7, "height": 100},
    {"key": "ov_ring", "name": "Median giá/m² theo khoảng cách tới trung tâm tỉnh (mỗi cột ≥ 30 tin)", "dataset": "map_price",
     "viz": "bar", "x": "vanh_dai", "groupby": ["muc_vanh_dai"], "stack": "Stack", "show_value": True,
     "metric": m("APPROX_PERCENTILE(gia_m2_tr, 0.5)", "Median triệu/m²"), "sort_x": True, "format": ",.0f",
     "scenario": "tlcn-tong-quan", "having": "COUNT(*) >= 30", "width": 5, "height": 100},
    {"key": "ov_compare", "name": "(Cố định) Cùng khoảng cách tới trung tâm: giá/m² nhà phố 3 thành phố lớn", "title_from_insights": True,
     "dataset": "city_compare", "viz": "bar", "x": "vanh_dai", "groupby": ["thanh_pho"], "metric": m("APPROX_PERCENTILE(gia_m2_tr, 0.5)", "Median triệu/m²"),
     "sort_x": True, "format": ",.0f", "where": "vanh_dai <> '5. Trên 25 km'", "having": "COUNT(*) >= 30", "width": 7, "height": 90},
    {"key": "ov_price", "name": "(Cố định) Median giá/m² theo tỉnh và loại hình – nhóm ≥ 30 tin", "title_from_insights": True,
     "dataset": "market_overview", "viz": "hbar", "x": "province_name", "groupby": ["category_label"],
     "metric": m("MAX(median_price_per_m2_tr)", "Triệu/m²"), "where": f"category_label IN ('{HOUSE}', '{APARTMENT}') AND n_listings >= 30",
     "top_provinces": 8, "width": 5, "height": 90},
    # ---------------------------------------------------------- BQ1 (live: the buyer types budget, area, rooms)
    {"key": "bq1_listings", "name": "Tin thỏa điều kiện", "dataset": "bq1_live", "viz": "kpi", "scenario": "tlcn-bq1",
     "metric": m("COUNT(*)", "Tin"), "sub": "có giá và diện tích, đúng tỉnh, loại hình, ngân sách, diện tích, số phòng đang nhập",
     "check_sql": f"SELECT COUNT(*) {BQ1_SCOPE}"},
    {"key": "bq1_center", "name": "Quận trung tâm (< 5 km) được", "dataset": "bq1_live", "viz": "kpi", "format": ",.0f",
     "scenario": "tlcn-bq1", "metric": m(quantile("CASE WHEN km_quan < 5 THEN area END", 0.5), "m²"),
     "sub": "m² – median diện tích các tin ở quận cách trung tâm < 5 km",
     "check_sql": f"""SELECT {quantile('f.area', 0.5)} {BQ1_SCOPE} AND f.location_key IN (SELECT location_key FROM {G}.fact_listing
                     WHERE is_dup_representative GROUP BY 1 HAVING {quantile('distance_to_center_km', 0.5)} < 5)"""},
    {"key": "bq1_spread", "name": f"Quận rộng nhất / hẹp nhất (quận ≥ {MIN_EXTREME} tin)", "dataset": "bq1_card_live", "viz": "kpi",
     "format": ",.1f", "scenario": "tlcn-bq1", "metric": m("MAX(gap_so)", "lần"), "sub": "lần – median diện tích, cùng điều kiện"},
    {"key": "bq1_dominated", "name": "Tin có lựa chọn tốt hơn cùng quận", "dataset": "bq1_pareto_live", "viz": "kpi", "format": ".0%",
     "scenario": "tlcn-bq1", "metric": m("AVG(CASE WHEN khong_bi_troi THEN 0e0 ELSE 1e0 END)", "Tỷ lệ"),
     "sub": "có tin rẻ hơn mà không kém – tính lại theo điều kiện đang nhập", "check_py": expected_bq1_beaten},
    {"key": "bq1_card", "name": "Kết luận cho điều kiện đang nhập", "dataset": "bq1_card_live", "viz": "card", "scenario": "tlcn-bq1"},
    {"key": "bq1_map", "name": "Diện tích nhận được theo quận (vòng càng to càng rộng; màu: khoảng cách tới trung tâm) – bấm vào vòng để lọc danh sách",
     "dataset": "bq1_live", "viz": "map", "dimension": "vung_kc", "radius_metric": m("SQRT(APPROX_PERCENTILE(area, 0.5))", "√ median diện tích"),
     "multiplier": 110, "autozoom": True, "viewport": VIEW_HCM, "scenario": "tlcn-bq1",
     "where": f"lat IS NOT NULL AND km_quan <= {MAP_RADIUS_KM}", "having": f"COUNT(*) >= {MIN_GROUP}", "width": 6, "height": 105},
    {"key": "bq1_distance", "name": f"Median diện tích theo quận, xếp theo khoảng cách tới trung tâm (quận ≥ {MIN_GROUP} tin) – bấm vào cột để lọc danh sách",
     "dataset": "bq1_live", "viz": "hbar", "x": "quan_theo_km", "metric": m(quantile("area", 0.5), "m²"), "format": ",.0f",
     "sort_x": True, "scenario": "tlcn-bq1", "having": f"COUNT(*) >= {MIN_GROUP}", "width": 6, "height": 105},
    # One dot per listing of one district (dominance is within a district); the beaten ones are drawn first, in grey.
    {"key": "bq1_frontier", "name": "Đánh đổi giá – diện tích trong một quận: mỗi chấm là một tin; chấm xanh không bị tin nào cùng quận vừa rẻ hơn vừa không kém "
                                    "(chấm xanh nằm lọt vào trong vẫn hơn ở số phòng hoặc đặc điểm nêu trong tiêu đề; bỏ tin giá/m² lệch > 3 lần median quận)",
     "dataset": "bq1_frontier_live", "viz": "bubble", "entity": "ten_tin", "series": "nhom_pareto",
     "x_metric": m("MAX(area)", "Diện tích (m²)"), "y_metric": m("MAX(gia_ty)", "Giá (tỷ)"), "size_metric": m("COUNT(*)", "Số tin"),
     "draw_last": m("MAX(CASE WHEN khong_bi_troi THEN 1 ELSE 0 END)", "Nên xem"), "x_format": ",.0f", "y_format": ",.2~f",
     "where": "so_voi_median_quan BETWEEN 1e0 / 3 AND 3", "row_limit": 5000, "scenario": "tlcn-bq1", "width": 6, "height": 100},
    # Every budget band at once. The colour is the rank within the column (same budget), so one
    # very large district in a dear band does not wash out the other cells.
    {"key": "bq1_heatmap", "name": f"(Mọi mức ngân sách) Cùng một mức ngân sách, quận nào được rộng nhất? Số trong ô: median m² (ô ≥ {MIN_GROUP} tin); "
                                   "màu càng đậm = càng rộng so với các quận khác cùng cột; quận xếp theo khoảng cách tới trung tâm",
     "dataset": "bq1_heatmap", "viz": "heatmap", "x": "muc_ngan_sach", "y": "quan_theo_km",
     "metric": m(f"CASE WHEN COUNT(area) >= {MIN_GROUP} THEN {quantile('area', 0.5)} END", "m²"),
     "normalize": "x", "legend": False, "format": ",.0f", "scenario": "tlcn-bq1", "width": 6, "height": 100},
    {"key": "bq1_pairs", "name": "Ví dụ thật mỗi quận: tin B rẻ hơn ≥ 10%, rộng hơn ≥ 20%, không kém về phòng/mặt tiền/ô tô (tin A trong khoảng đang nhập; cặp tin so trong cùng mức ngân sách của Gold)",
     "dataset": "budget_pairs_live", "viz": "table", "scenario": "tlcn-bq1",
     "columns": ["district_name", "gia_a_ty", "dt_a", "phong_a", "gia_b_ty", "dt_b", "phong_b", "tin_a", "tin_b", "link_a", "link_b"],
     "order": [["district_name", True]], "row_limit": 200},
    {"key": "bq1_table", "name": "Danh sách nên xem trước: tin không bị tin nào cùng quận vừa rẻ hơn vừa không kém (tính lại theo điều kiện đang nhập; bỏ tin giá/m² lệch > 3 lần median quận)",
     "dataset": "bq1_pareto_live", "viz": "table", "scenario": "tlcn-bq1",
     "columns": ["district_name", "title", "gia_ty", "area", "gia_m2_tr", "rooms", "link_tin"],
     "order": [["district_name", True], ["gia_ty", True]], "row_limit": 500, "bars": ["area", "gia_m2_tr"],
     "where": "khong_bi_troi AND so_voi_median_quan BETWEEN 1e0 / 3 AND 3"},
    # ---------------------------------------------------------- BQ2
    {"key": "bq2_h1", "name": "Tỷ lệ hạ giá: trên P75 / còn lại", "dataset": "reprice_first", "viz": "kpi", "format": ",.1f",
     "scenario": "tlcn-bq2", "metric": m("AVG(CASE WHEN vi_tri_luc_dang = '3. Trên P75 nhóm' THEN da_ha_gia END)"
                                       " / NULLIF(AVG(CASE WHEN vi_tri_luc_dang <> '3. Trên P75 nhóm' THEN da_ha_gia END), 0)", "lần"),
     "sub": "giá đầu quan sát so với nhóm hiện tại – mô tả hồi cứu"},
    {"key": "bq2_front", "name": "Mặt tiền đắt hơn ở", "dataset": "flag_check", "viz": "kpi", "format": ".0%", "scenario": "tlcn-bq2",
     "metric": m("AVG(co_dat_hon)", "Nhóm"), "where": "dac_diem = 'Mặt tiền'", "sub": "số nhóm cùng quận, cùng diện tích"},
    {"key": "bq2_error", "name": "Sai số trung vị của giá ước tính (MdAPE, %)", "dataset": "price_check", "viz": "kpi", "format": ",.0f",
     "scenario": "tlcn-bq2", "metric": m("APPROX_PERCENTILE(sai_so_pct, 0.5)", "%"),
     "where": "tap_mo_hinh = 'test' AND NOT is_outlier_trimmed",
     "sub": "|giá thật − ước tính| / giá thật, tin test trong khoảng trim"},
    {"key": "bq2_over", "name": "Rao cao hơn ước tính ≥ 30%", "dataset": "price_check", "viz": "kpi", "format": ".1%", "scenario": "tlcn-bq2",
     "metric": m(f"AVG(CASE WHEN {OVER} THEN 1e0 ELSE 0e0 END)", "Tỷ lệ"), "where": "chenh_uoc_tinh_pct IS NOT NULL",
     "sub": "nên thương lượng", "check_sql": f"SELECT AVG(CASE WHEN m.residual_pct >= 0.3 THEN 1e0 ELSE 0e0 END) {BQ2_MODEL} AND m.residual_pct IS NOT NULL"},
    {"key": "bq2_card", "name": "Kết luận cho lựa chọn hiện tại", "dataset": "bq2_card", "viz": "card", "scenario": "tlcn-bq2"},
    {"key": "bq2_reprice", "name": "Tỷ lệ hạ giá (1–30%): giá đầu quan sát so với P25–P75 nhóm hiện tại",
     "dataset": "reprice_first", "viz": "bar", "x": "vi_tri_luc_dang", "groupby": ["nhom_mau"], "stack": "Stack", "show_value": True,
     "metric": m("AVG(da_ha_gia)", "Đã hạ giá"), "format": ".1%",
     "sort_x": True, "scenario": "tlcn-bq2", "width": 5, "height": 65},
    {"key": "bq2_calib", "name": "Kiểm chứng mô hình trên tập test: giá ước tính so với giá chào thật theo 10 nhóm giá",
     "dataset": "calibration", "viz": "line", "x": "nhom_gia_uoc_tinh", "sort_x": True, "format": ",.0f", "scenario": "tlcn-bq2", "show_value": False,
     "metrics": [m("APPROX_PERCENTILE(gia_that_tr, 0.5)", "Giá chào thật (median)"), m("APPROX_PERCENTILE(uoc_tinh_tr, 0.5)", "Giá ước tính (median)")],
     "width": 7, "height": 65},
    {"key": "bq2_flags", "name": "Dữ liệu thô có xác nhận mô hình không? Chênh giá/m² khi tiêu đề nêu đặc điểm (%)",
     "dataset": "flag_check", "viz": "hbar", "x": "dac_diem", "format": ",.0f", "scenario": "tlcn-bq2", "show_value": True,
     "metrics": [m("APPROX_PERCENTILE(chenh_tho_pct, 0.5)", "Chênh thô (cùng quận, cùng diện tích)"),
                 m("MAX(he_so_mo_hinh_pct)", "Mô hình (đã kiểm soát vị trí, diện tích, phòng)")], "height": 60},
    {"key": "bq2_map", "name": "Tin rao cao (đỏ) và thấp (xanh) so với giá ước tính – lệch ≥ 30%", "dataset": "price_check",
     "viz": "map", "dimension": "muc_chenh", "radius": 140, "autozoom": True, "viewport": VIEW_HCM, "scenario": "tlcn-bq2",
     "where": f"lat IS NOT NULL AND muc_chenh IS NOT NULL AND kc_trung_tam <= {MAP_RADIUS_KM}", "width": 7, "height": 105},
    {"key": "bq2_district", "name": "Tỷ lệ tin rao cao hơn ước tính ≥ 30% theo quận (quận ≥ 100 tin)",
     "dataset": "price_check", "viz": "hbar", "x": "district_name", "metric": m(f"AVG(CASE WHEN {OVER} THEN 1e0 ELSE 0e0 END)", "Tỷ lệ"),
     "format": ".0%", "limit": 15, "where": "district_name IS NOT NULL AND chenh_uoc_tinh_pct IS NOT NULL", "having": "COUNT(*) >= 100",
     "scenario": "tlcn-bq2", "width": 5, "height": 105},
    {"key": "bq2_cuts", "name": "Ví dụ thật: giá đầu quan sát trên P75 nhóm hiện tại, sau đó hạ giá 1–30%",
     "dataset": "reprice_examples", "viz": "table", "scenario": "tlcn-bq2",
     "columns": ["district_name", "title", "gia_luc_dang_ty", "gia_hien_tai_ty", "thay_doi_pct", "vuot_p75_luc_dang_pct", "ngay_ha_gia", "ad_url"],
     "order": [["thay_doi_pct", True]], "row_limit": 300},
    {"key": "bq2_table", "name": "Tra cứu tin: giá chào so với giá ước tính và P25–P75 nhóm tương đồng (bỏ tin lệch > 200%: thường là xếp nhầm loại hình)",
     "dataset": "price_check", "viz": "table", "scenario": "tlcn-bq2",
     "columns": ["khu_vuc", "title", "gia_ty", "area", "gia_m2_tr", "uoc_tinh_tr", "chenh_uoc_tinh_pct", "p25_nhom_tr", "p75_nhom_tr", "ad_url"],
     "order": [["khu_vuc", True], ["gia_ty", True]], "row_limit": 1000,
     "cond": [{"column": "chenh_uoc_tinh_pct", "operator": "≤", "targetValue": -30, "colorScheme": "#1a9850"},
              {"column": "chenh_uoc_tinh_pct", "operator": "≥", "targetValue": 30, "colorScheme": "#d73027"}],
     "where": "uoc_tinh_tr IS NOT NULL AND NOT is_outlier_trimmed AND ABS(chenh_uoc_tinh_pct) <= 200"},
    # ---------------------------------------------------------- BQ2 channel 2 (tab "So với bảng giá đất Nhà nước")
    {"key": "land_ratio", "name": "Giá chào so với giá đất mặt tiền", "dataset": "land_check", "viz": "kpi", "format": ",.2f", "scenario": "tlcn-bq2",
     "metric": m(quantile("ty_le_gia_dat", 0.5), "lần"), "sub": "lần – trung vị, tính trên giá/m²",
     "check_sql": f"SELECT {quantile('k.land_price_ratio', 0.5)} {LAND_SCOPE} AND c.category_label = '{HOUSE}'"},
    {"key": "land_below", "name": "Tin rao dưới giá đất mặt tiền", "dataset": "land_check", "viz": "kpi", "format": ".1%", "scenario": "tlcn-bq2",
     "metric": m("AVG(CASE WHEN ty_le_gia_dat < 1 THEN 1e0 ELSE 0e0 END)", "Tỷ lệ"), "where": "ty_le_gia_dat IS NOT NULL",
     "sub": "bình thường nếu nhà trong hẻm"},
    {"key": "land_deep", "name": "Tin rao dưới cả mức đất hẻm thấp nhất", "dataset": "land_check", "viz": "kpi", "format": ".1%", "scenario": "tlcn-bq2",
     "metric": m(f"AVG(CASE WHEN ty_le_gia_dat < {LAND_DEEP} THEN 1e0 ELSE 0e0 END)", "Tỷ lệ"), "where": "ty_le_gia_dat IS NOT NULL",
     "sub": "dưới 32% giá mặt tiền: nên hỏi kỹ"},
    {"key": "land_cover", "name": "Tin tra được giá đất", "dataset": "land_check", "viz": "kpi", "format": ".0%", "scenario": "tlcn-bq2",
     "metric": m("AVG(CASE WHEN ty_le_gia_dat IS NOT NULL THEN 1e0 ELSE 0e0 END)", "Tỷ lệ"), "sub": "theo đường, phường mới hoặc quận cũ",
     "check_sql": f"SELECT AVG(CASE WHEN k.land_price_ratio IS NOT NULL THEN 1e0 ELSE 0e0 END) {LAND_SCOPE} AND c.category_label = '{HOUSE}'"},
    {"key": "land_hist", "name": "Giá chào gấp mấy lần giá đất mặt tiền? (cột cuối gộp từ 5 lần trở lên)", "title_from_insights": True, "dataset": "land_check",
     "viz": "bar", "x": "khoang_ty_le", "groupby": ["nhom_mau"], "stack": "Stack", "show_value": False, "metric": m("COUNT(*)", "Số tin"), "sort_x": True,
     "format": ",.0f", "where": "ty_le_gia_dat IS NOT NULL", "legend_type": "plain", "x_title": "Giá chào/m² chia giá đất mặt tiền (lần)", "scenario": "tlcn-bq2",
     "width": 7, "height": 75, "desc": "Mỗi cột rộng 0,25 lần. Giá đất: cột đất ở, vị trí 1 (mặt tiền) trong bảng giá đất TP.HCM 2026, Nghị quyết 87/2025/NQ-HĐND."},
    {"key": "land_place", "name": "Vì sao nhiều tin dưới giá đất mặt tiền?", "title_from_insights": True, "dataset": "land_check",
     "viz": "hbar", "x": "vi_tri_rao", "groupby": ["nhom_mau"], "stack": "Stack", "show_value": False, "legend": False, "sort_x": True, "format": ".0%",
     "metric": m("COUNT(*) * 1e0 / SUM(COUNT(*)) OVER (PARTITION BY vi_tri_rao)", "Tỷ lệ tin"), "where": "ty_le_gia_dat IS NOT NULL AND muc_khop = 'Theo đường'",
     "bounds": [0, 1], "scenario": "tlcn-bq2", "width": 5, "height": 75,
     "desc": "Chỉ dùng tin khớp được đúng tên đường. Màu như biểu đồ bên trái. Điều 6 Nghị quyết 87/2025: vị trí 2, 3, 4 bằng 50%, 40%, 32% giá mặt tiền."},
    {"key": "land_ward", "name": f"Phường có giá chào vượt giá đất Nhà nước nhiều nhất (trung vị, phường ≥ {LAND_MIN_WARD} tin)", "title_from_insights": True,
     "dataset": "land_check", "viz": "hbar", "x": "phuong_moi", "metric": m(quantile("ty_le_gia_dat", 0.5), "Giá chào / giá đất (lần)"), "format": ",.1f",
     "limit": 20, "where": "phuong_moi IS NOT NULL AND ty_le_gia_dat IS NOT NULL", "having": f"COUNT(*) >= {LAND_MIN_WARD}", "scenario": "tlcn-bq2",
     "width": 6, "height": 95, "desc": "Phường, xã theo tên mới từ 01/7/2025 (Nghị quyết 1685/NQ-UBTVQH15). Chọn quận cũ ở thanh lọc để xem các phường trong quận đó."},
    {"key": "land_cross", "name": "Hai kênh có cùng báo rẻ, báo đắt không? (% theo hàng)", "title_from_insights": True, "dataset": "land_check", "viz": "heatmap",
     "x": "kenh_2", "y": "kenh_1", "metric": m("COUNT(*) * 1e0 / SUM(COUNT(*)) OVER (PARTITION BY kenh_1)", "Tỷ lệ tin"), "legend": False, "format": ".0%",
     "where": "kenh_1 IS NOT NULL AND kenh_2 IS NOT NULL", "scenario": "tlcn-bq2", "width": 6, "height": 95,
     "desc": "Hàng: vị trí của tin trong nhóm tương đồng (kênh 1). Cột: giá chào so với bảng giá đất (kênh 2)."},
    {"key": "land_table", "name": "Tin nên hỏi kỹ: rao dưới 32% giá đất mặt tiền của khu vực", "dataset": "land_check", "viz": "table", "scenario": "tlcn-bq2",
     "columns": ["phuong_moi", "title", "gia_ty", "area", "gia_m2_tr", "gia_dat_tr", "ty_le_gia_dat", "muc_khop", "link_tin"],
     "order": [["ty_le_gia_dat", True]], "row_limit": 500, "col_formats": {"gia_dat_tr": ",.1f", "ty_le_gia_dat": ",.2f"},
     "where": f"ty_le_gia_dat >= {LAND_WRONG_UNIT} AND ty_le_gia_dat < {LAND_DEEP}",
     "desc": "Đã bỏ tin dưới 0,05 lần vì phần lớn sai đơn vị giá (tiêu đề ghi 1.300 tỷ, dữ liệu là 1,3 tỷ)."},
    # ---------------------------------------------------------- BQ2 tool (tab "Kiểm tra giá căn đang xem")
    {"key": "tool_n", "name": "Căn tương đồng", "dataset": "price_tool", "viz": "kpi", "scenario": "tlcn-bq2", "metric": m("COUNT(*)", "Căn"),
     "sub": "cùng loại hình, khu vực đã chọn, diện tích ±20%", "check_sql": f"SELECT COUNT(*) {TOOL_SCOPE}"},
    {"key": "tool_median", "name": "Median giá chào/m² của nhóm (triệu)", "dataset": "price_tool", "viz": "kpi", "format": ",.1f",
     "scenario": "tlcn-bq2", "metric": m(quantile("gia_m2_tr", 0.5), "Triệu/m²"), "sub": "so với giá/m² của căn bạn nhập ở thẻ bên dưới",
     "check_py": expected_tool_median},
    {"key": "tool_land", "name": "Giá đất Nhà nước, mặt tiền (triệu/m²)", "dataset": "price_tool", "viz": "kpi", "format": ",.0f", "scenario": "tlcn-bq2",
     "metric": m(_LAND, "Triệu/m²"), "sub": "chọn phường, đường để tra đúng chỗ"},
    {"key": "tool_refs", "name": "Căn bạn nhập so với hai kênh tham chiếu (triệu/m²)", "dataset": "tool_refs", "viz": "hbar", "x": "nhan", "groupby": ["nhom_mau"],
     "stack": "Stack", "show_value": True, "legend": False, "sort_x": True, "format": ",.0f", "metric": m("MAX(gia_m2_tr)", "Triệu/m²"), "scenario": "tlcn-bq2",
     "width": 12, "height": 40, "all_labels": True},
    # Percentile rank of the listing looked at among its peers; the bands are P25 and P75 (green / grey / red).
    {"key": "tool_gauge", "name": "Căn bạn nhập đắt hơn bao nhiêu % căn tương đồng? (giá/m²; xanh: dưới P25 · xám: P25–P75 · đỏ: trên P75)",
     "dataset": "price_tool", "viz": "gauge", "scenario": "tlcn-bq2",
     "metric": m("AVG(CASE WHEN gia_m2_tr < gia_m2_can_xem_tr THEN 100e0 ELSE 0e0 END)", "Đắt hơn (% căn tương đồng)"),
     "check_sql": (f"SELECT AVG(CASE WHEN f.price_per_m2 / 1e6 < {TOOL_DEFAULT['gia_can_xem_ty'] * 1000 / TOOL_DEFAULT['dt_can_xem']} "
                   f"THEN 100e0 ELSE 0e0 END) {TOOL_SCOPE}"), "width": 4, "height": 48},
    {"key": "tool_card", "name": "Kết luận cho căn bạn nhập", "dataset": "price_tool", "viz": "card", "scenario": "tlcn-bq2",
     "metrics": TOOL_CARD_METRICS, "template": TOOL_TEMPLATE, "width": 8, "height": 54},
    # Histogram of the peers' price per m², each bucket coloured by its position against the listing looked at.
    {"key": "tool_hist", "name": "Giá chào/m² của các căn tương đồng (triệu/m²; mỗi cột: từ mức ghi dưới cột): căn bạn nhập nằm ở vùng xám ±10%, "
                                 "xanh là căn rẻ hơn, đỏ là căn đắt hơn (bỏ tin lệch > 3 lần median nhóm)",
     "dataset": "price_tool", "viz": "bar", "x": "khoang_gia_m2", "groupby": ["nhom_mau"], "stack": "Stack", "show_value": False,
     "metric": m("COUNT(*)", "Số căn"), "sort_x": True, "format": ",.0f", "where": "so_voi_median_nhom BETWEEN 1e0 / 3 AND 3",
     "legend_type": "plain", "scenario": "tlcn-bq2", "width": 7, "height": 70},
    {"key": "tool_bins", "name": "Căn tương đồng rao so với căn bạn nhập (giá/m²): bao nhiêu căn rẻ hơn, bao nhiêu đắt hơn?",
     "dataset": "price_tool", "viz": "hbar", "x": "so_voi_can_xem", "groupby": ["nhom_mau"], "stack": "Stack", "show_value": True, "legend": False,
     "metric": m("COUNT(*)", "Số căn"), "sort_x": True, "format": ",.0f", "scenario": "tlcn-bq2", "width": 5, "height": 70},
    {"key": "tool_table", "name": "Căn tương đồng để so sánh, rẻ nhất theo giá/m² trước (bỏ tin lệch > 3 lần median nhóm: thường là xếp nhầm loại hình)",
     "dataset": "price_tool", "viz": "table", "scenario": "tlcn-bq2",
     "columns": ["district_name", "title", "gia_ty", "area", "gia_m2_tr", "chenh_so_voi_can_xem_pct", "rooms", "link_tin"],
     "bars": ["gia_m2_tr"],
     "cond": [{"column": "chenh_so_voi_can_xem_pct", "operator": "<", "targetValue": -10, "colorScheme": "#1a9850"},
              {"column": "chenh_so_voi_can_xem_pct", "operator": ">", "targetValue": 10, "colorScheme": "#d73027"}],
     "order": [["gia_m2_tr", True]], "row_limit": 300, "where": "so_voi_median_nhom BETWEEN 1e0 / 3 AND 3", "height": 80},
    # ---------------------------------------------------------- Lời rao, tab 1: the listing looked at
    {"key": "claim_tool_n", "name": "Tin tương đồng ghi cùng lời", "dataset": "claim_tool", "viz": "kpi", "scenario": "tlcn-loi-rao",
     "metric": m(f"COUNT_IF({_YES})", "Tin"), "sub": "cùng loại hình, khu vực, diện tích ±20%, tiêu đề có lời đang chọn",
     "check_sql": f"SELECT COUNT_IF(regexp_like(normalize(lower(f.title), NFC), '{CLAIMS[DEFAULT_CLAIM]}')) {TOOL_SCOPE}"},
    {"key": "claim_tool_med", "name": "Median giá/m² của tin ghi cùng lời (triệu)", "dataset": "claim_tool", "viz": "kpi", "format": ",.1f",
     "scenario": "tlcn-loi-rao", "metric": m(_PY, "Triệu/m²"), "sub": "so với giá/m² căn bạn nhập ở thẻ bên dưới"},
    {"key": "claim_tool_card", "name": "Giá của tin có khớp với lời rao không?", "dataset": "claim_tool", "viz": "card", "scenario": "tlcn-loi-rao",
     "metrics": CLAIM_TOOL_METRICS, "template": CLAIM_TOOL_TEMPLATE, "height": 46},
    {"key": "claim_tool_bars", "name": "Giá chào/m² (triệu): căn bạn nhập so với tin tương đồng ghi và không ghi cùng lời",
     "dataset": "claim_tool", "viz": "bar", "x": "so_sanh", "show_value": True, "format": ",.1f", "scenario": "tlcn-loi-rao",
     "metrics": [m("MAX(gia_m2_can_xem_tr)", "Căn bạn nhập"), m(_PY, "Median tin ghi lời này"), m(_PN, "Median tin không ghi lời này")],
     "legend_type": "plain", "width": 5, "height": 70},
    {"key": "claim_tool_dist", "name": "Trong mỗi nhóm, bao nhiêu % tin rao rẻ hơn hay đắt hơn căn bạn nhập? (giá/m²; cam: tin ghi cùng lời, xám: tin không ghi)",
     "dataset": "claim_tool", "viz": "bar", "x": "so_voi_can_xem", "groupby": ["nhom_loi"], "show_value": True, "format": ".0%",
     "metric": m("COUNT(*) * 1e0 / SUM(COUNT(*)) OVER (PARTITION BY nhom_loi)", "Tỷ lệ trong nhóm"), "sort_x": True,
     "legend_type": "plain", "scenario": "tlcn-loi-rao", "width": 7, "height": 70},
    {"key": "claim_tool_table", "name": "Tin tương đồng ghi cùng lời, rẻ nhất theo giá/m² trước (bỏ tin lệch > 3 lần median nhóm)",
     "dataset": "claim_tool", "viz": "table", "scenario": "tlcn-loi-rao",
     "columns": ["district_name", "source", "title", "gia_ty", "area", "gia_m2_tr", "chenh_so_voi_can_xem_pct", "link_tin"], "bars": ["gia_m2_tr"],
     "cond": [{"column": "chenh_so_voi_can_xem_pct", "operator": "<", "targetValue": -10, "colorScheme": "#1a9850"},
              {"column": "chenh_so_voi_can_xem_pct", "operator": ">", "targetValue": 10, "colorScheme": "#d73027"}],
     "order": [["gia_m2_tr", True]], "row_limit": 300, "where": f"{_YES} AND so_voi_median_nhom BETWEEN 1e0 / 3 AND 3", "height": 80},
    # ---------------------------------------------------------- Lời rao, tab 2: the check over every listing
    {"key": "claim_n", "name": "Tin so được với nhóm cùng sàn", "dataset": "claim_rows", "viz": "kpi", "scenario": "tlcn-loi-rao",
     "metric": m("COUNT(DISTINCT source_id)", "Tin"), "check_py": expected_claim_listings,
     "sub": f"có quận/huyện, nhóm ≥ {CLAIM_PEER_MIN} tin"},
    {"key": "claim_share", "name": "Tin có ít nhất một lời rao", "dataset": "claim_rows", "viz": "kpi", "format": ".0%", "scenario": "tlcn-loi-rao",
     "metric": m("COUNT(DISTINCT CASE WHEN co_loi THEN source_id END) * 1e0 / COUNT(DISTINCT source_id)", "Tỷ lệ"),
     "sub": "ngộp, gấp, giá rẻ, giá tốt hoặc chính chủ trong tiêu đề"},
    {"key": "claim_spread", "name": "Hai tin cùng nhóm thường lệch nhau (±%)", "dataset": "claim_rows", "viz": "kpi", "format": ",.0f",
     "scenario": "tlcn-loi-rao", "metric": m(f"({quantile(_NO, 0.75)} - {quantile(_NO, 0.25)}) / 2", "±%"),
     "sub": "nửa khoảng P25–P75 giá/m² trong nhóm"},
    {"key": "claim_card", "name": "Kết luận cho lựa chọn hiện tại", "dataset": "claim_rows", "viz": "card", "scenario": "tlcn-loi-rao",
     "metrics": CLAIM_STUDY_METRICS, "template": CLAIM_STUDY_TEMPLATE, "height": 40},
    {"key": "claim_gap", "name": "Tin ghi mỗi lời rao rẻ hơn tin cùng sàn, cùng quận, cùng loại hình, cùng khoảng diện tích bao nhiêu %? "
                             "(median; số âm là đắt hơn) – bấm vào cột để lọc bản đồ nhiệt và bảng ví dụ",
     "dataset": "claim_rows", "viz": "hbar", "x": "loi_rao", "metric": m(quantile("re_hon_nhom_pct", 0.5), "Rẻ hơn nhóm (%)"),
     "format": ",.1f", "show_value": True, "sort_x": True, "scenario": "tlcn-loi-rao", "width": 5, "height": 70},
    {"key": "claim_heat", "name": f"Lời rao có rẻ hơn ở mọi sàn không? Số trong ô: % rẻ hơn nhóm cùng sàn (median; ô ≥ {CLAIM_CELL_MIN} tin); "
                              "xanh = rẻ hơn, đỏ = đắt hơn",
     "dataset": "claim_rows", "viz": "heatmap", "x": "source", "y": "loi_rao",
     "metric": m(f"CASE WHEN COUNT(*) >= {CLAIM_CELL_MIN} THEN {quantile('re_hon_nhom_pct', 0.5)} END", "Rẻ hơn nhóm (%)"),
     "scheme": "schemeRdYlGn", "value_bounds": [-12, 12], "format": ",.1f", "rotate": 30, "scenario": "tlcn-loi-rao", "width": 7, "height": 70},
    {"key": "claim_table", "name": "Bảng kiểm: mức chênh của từng lời rao, khoảng tin cậy 95% của median và tỷ lệ hạ giá về sau "
                               "(hạ giá: tin được theo dõi ≥ 3 lần, mô tả, chưa tách theo sàn; tiêu đề là bản mới nhất nên chữ “hạ giá” có thể được thêm sau khi hạ)",
     "dataset": "claim_rows", "viz": "table", "groupby": ["loi_rao"], "row_limit": 10, "scenario": "tlcn-loi-rao",
     "metrics": [m("COUNT(*)", "Số tin"), m(quantile("re_hon_nhom_pct", 0.5), "Rẻ hơn nhóm (%, median)"),
                 m(quantile("re_hon_nhom_pct", f"greatest(0e0, 0.5 - 0.98 / sqrt(COUNT(*)))"), "KTC 95% – cận dưới"),
                 m(quantile("re_hon_nhom_pct", f"least(1e0, 0.5 + 0.98 / sqrt(COUNT(*)))"), "KTC 95% – cận trên"),
                 m("AVG(CASE WHEN re_hon_nhom_pct > 0 THEN 1e0 ELSE 0e0 END)", "Tỷ lệ tin rẻ hơn median nhóm"),
                 m("COUNT(ha_gia_sau)", "Tin theo dõi ≥ 3 lần"), m("AVG(ha_gia_sau)", "Đã hạ giá về sau")],
     "formats": {"Rẻ hơn nhóm (%, median)": ",.1f", "KTC 95% – cận dưới": ",.1f", "KTC 95% – cận trên": ",.1f",
                 "Tỷ lệ tin rẻ hơn median nhóm": ".0%", "Đã hạ giá về sau": ".0%"}, "height": 50},
    {"key": "claim_examples", "name": "Ví dụ thật: tin ghi “ngộp”, “gấp” hay “giá rẻ” nhưng giá/m² cao hơn median nhóm cùng sàn 20–50% – nên hỏi lại người bán",
     "dataset": "claim_rows", "viz": "table", "scenario": "tlcn-loi-rao",
     "columns": ["loi_rao", "source", "district_name", "title", "gia_ty", "area", "gia_m2_tr", "median_nhom_tr", "chenh_nhom_pct", "link_tin"],
     "where": "loi_rao IN (" + ", ".join(f"'{k}'" for k in PRICE_CLAIMS[:3]) + ") AND chenh_nhom_pct BETWEEN 20 AND 50",
     "order": [["chenh_nhom_pct", False]], "row_limit": 300, "bars": ["chenh_nhom_pct"]},
    # ---------------------------------------------------------- BQ4, tab 1: the result and how accurate it is, side by side
    {"key": "bq4_best_auc", "name": "Độ chính xác (ROC AUC)", "dataset": "reprice_facts", "viz": "kpi",
     "format": ",.2f", "metric": m("MAX(CASE WHEN chi_so = 'auc_tot_nhat' THEN gia_tri END)", "ROC AUC"),
     "sub": f"đoán mò 0,50 · luật đơn giản {_dec(_FACTS.get('auc_luat_tot_nhat'))}",
     "desc": f"Mô hình tốt nhất ({REPRICE.get('chosen_model', '--')}), trung bình {len(REPRICE.get('test_windows', []))} lần kiểm tra trên dữ liệu mô hình chưa học. "
             "Lấy ngẫu nhiên một tin bị hạ giá và một tin không bị hạ: ROC AUC là tỷ lệ mô hình xếp đúng tin bị hạ lên trên."},
    {"key": "bq4_ratio", "name": "Tin mức Cao bị hạ giá gấp", "dataset": "reprice_facts", "viz": "kpi",
     "format": ",.1f", "metric": m("MAX(CASE WHEN chi_so = 'cao_chia_thap_bds' THEN gia_tri END)", "Lần"),
     "sub": f"lần mức Thấp: {_vpct(_FACTS.get('cao_bds'), 0)} so với {_vpct(_FACTS.get('thap_bds'), 0)}",
     "desc": "Tỷ lệ tin Batdongsan thật sự bị hạ giá trong 14 ngày, đo trên lần kiểm tra gần nhất. Mức Cao: 20% tin điểm cao nhất; Trung bình: 30% kế tiếp; Thấp: còn lại."},
    {"key": "bq4_depth", "name": "Khi hạ, giá thường giảm", "dataset": "reprice_facts", "viz": "kpi", "format": ".1%",
     "metric": m("MAX(CASE WHEN chi_so = 'muc_ha_median' THEN gia_tri END)", "Mức hạ (median)"),
     "sub": f"một nửa số lần: {_DEPTH[0]}–{_DEPTH[1]}%"},
    {"key": "bq4_high_now", "name": "Tin nên chờ hoặc trả thấp", "dataset": "reprice_listing", "viz": "kpi", "scenario": "tlcn-bq4",
     "metric": m(f"COUNT_IF(hanh_dong = '{REPRICE_ACTIONS[0]}')", "Tin"), "sub": "đang rao, theo bộ lọc",
     "check_sql": f"SELECT COUNT(*) FROM {G}.fact_reprice_score r JOIN {G}.fact_listing f ON f.source_id = r.source_id "
                  f"JOIN {G}.dim_location l ON l.location_key = f.location_key "
                  f"WHERE r.reprice_level = 1 AND f.price > 0 AND f.area > 0 AND l.province_name = '{HCM}'"},
    {"key": "bq4_map", "name": "Nên chờ, trả giá ngay hay chốt sớm? Mỗi chấm là một tin đang rao", "dataset": "reprice_listing", "viz": "bubble",
     "entity": "ma_tin", "series": "hanh_dong", "x_metric": m("MAX(chenh_nhom_pct)", "Giá/m² so với tin cùng nhóm (%)"),
     "y_metric": m("MAX(xep_hang_pct)", "Xếp hạng dễ bị hạ giá (0–100)"), "size_metric": m("COUNT(*)", "Số tin"), "max_bubble": "5",
     "x_format": ",.0f", "y_format": ",.0f", "x_bounds": [-50, 150], "x_step": 50, "draw_last": m("MIN(hanh_dong)", "Thứ tự"), "where": "chenh_nhom_pct BETWEEN -50 AND 150", "row_limit": 5000,
     "scenario": "tlcn-bq4", "width": 7, "height": 84,
     "desc": "Chờ hoặc trả thấp: mức Cao (xếp hạng từ 80). Trả giá ngay: đắt hơn nhóm trên 10% nhưng ít khi tự hạ. Chốt sớm: rẻ hơn nhóm trên 10% và mức Thấp "
             "(xếp hạng dưới 50). Còn lại: so thêm căn khác. Nhóm: cùng sàn, ngày crawl, tỉnh, loại hình, khoảng diện tích. Bỏ tin lệch dưới −50% hoặc trên 150%."},
    {"key": "bq4_category", "name": "Loại hình nào nên chờ? (bấm vào màu để lọc bảng tin)", "dataset": "reprice_listing", "viz": "hbar",
     "x": "category_label", "groupby": ["hanh_dong"], "stack": "Expand", "scenario": "tlcn-bq4", "metric": m("COUNT(*)", "Số tin"),
     "format": ".0%", "show_value": False, "legend_type": "plain", "legend_margin": 60, "width": 5, "height": 84},
    {"key": "bq4_deciles", "name": "Tỷ lệ bị hạ giá thật theo xếp hạng của mô hình", "title_from_insights": True, "dataset": "reprice_deciles",
     "viz": "bar", "x": "nhom_diem", "groupby": ["muc"], "stack": "Stack", "metric": m("MAX(ty_le_ha)", "Bị hạ giá thật"), "format": ".0%",
     "show_value": True, "sort_x": True, "legend_type": "plain", "legend_margin": 60, "all_labels": True, "rotate": 45, "width": 4, "height": 72,
     "desc": "Trục ngang: tin chia 10 nhóm bằng nhau theo xếp hạng của mô hình, 90–100 là cao nhất. Cột: tỷ lệ tin thật sự bị hạ giá trong 14 ngày. "
             "Lần kiểm tra gần nhất, trên các lần crawl mô hình chưa học. Cột cuối: tỷ lệ chung của mọi tin."},
    {"key": "bq4_models", "name": "ROC AUC: học máy so với luật đơn giản", "title_from_insights": True, "dataset": "reprice_auc", "viz": "hbar",
     "x": "mo_hinh", "groupby": ["lan"], "sort_sum": True, "show_value": True, "metric": m("MAX(auc)", "ROC AUC"), "format": ",.2f", "bounds": [0, 0.8],
     "legend_type": "plain", "width": 4, "height": 72,
     "desc": "Mỗi lần kiểm tra, mô hình chỉ học từ các lần crawl trước đó rồi đoán cho các lần crawl sau. 0,5 là đoán mò, 1 là xếp đúng hết. "
             "Khoảng tin cậy 95% ở tab 3. Cùng hướng với Grybauskas và cộng sự (2021): 15 mô hình học máy đoán tin rao điều chỉnh giá."},
    {"key": "bq4_roc", "name": "Đường ROC trên dữ liệu chưa học", "title_from_insights": True, "dataset": "reprice_roc", "viz": "line", "x": "ty_le_bao_nham",
     "groupby": ["mo_hinh"], "metric": m("MAX(ty_le_bat_dung)", "Bắt đúng"), "sort_x": True, "format": ".0%", "show_value": False, "markers": False,
     "legend_type": "plain", "legend_margin": 60, "x_title": "Báo nhầm (%)", "width": 4, "height": 72,
     "desc": "Trục ngang: % tin không hạ giá bị báo nhầm. Trục đứng: % tin hạ giá được bắt đúng. Càng cong lên góc trên bên trái càng tốt. Lần kiểm tra gần nhất."},
    {"key": "bq4_signs", "name": "Dấu hiệu tin sắp hạ giá (chênh so với tin trung bình)", "title_from_insights": True, "dataset": "reprice_signs", "viz": "hbar",
     "x": "dau_hieu", "groupby": ["huong"], "stack": "Stack", "sort_sum": True, "metric": m("MAX(chenh)", "So với tin trung bình"), "format": "+.0%",
     "show_value": True, "legend_type": "plain", "width": 7, "height": 76,
     "desc": "Tỷ lệ bị hạ giá trong 14 ngày của nhóm tin có dấu hiệu đó, so với mọi tin Batdongsan. Chỉ hiện dấu hiệu có từ 200 tin và lệch khỏi trung bình ngoài "
             "khoảng tin cậy 95% (sai số tính theo từng tin). Các lời rao “gấp”, “giá rẻ”, “giá tốt”, “chính chủ” cũng được thử, vắng mặt là do không qua ngưỡng này. "
             "Đây là tương quan, không phải nguyên nhân."},
    {"key": "bq4_depths", "name": "Khi hạ, người bán bớt bao nhiêu % giá?", "dataset": "reprice_cuts", "viz": "bar", "x": "khoang_ha", "scenario": "tlcn-bq4",
     "metric": m("COUNT(*) * 1e0 / SUM(COUNT(*)) OVER ()", "Tỷ lệ số lần hạ"), "format": ".0%", "show_value": True, "sort_x": True, "all_labels": True, "width": 5, "height": 76,
     "desc": "Mọi lần giá chào giảm 1–50% giữa hai lần crawl, theo bộ lọc tỉnh, loại hình, sàn."},
    {"key": "bq4_table", "name": "Danh sách tin theo bộ lọc, dễ bị hạ giá nhất trước", "dataset": "reprice_listing", "viz": "table", "scenario": "tlcn-bq4",
     "columns": ["ma_so", "hanh_dong", "xep_hang_pct", "chenh_nhom_pct", "gia_ty", "area", "gia_m2_tr", "so_lan_ha", "ngay_dang_uoc", "district_name", "link_tin"],
     "col_formats": {"xep_hang_pct": ",.0f", "chenh_nhom_pct": "+,.0f", "ngay_dang_uoc": ",.0f", "so_lan_ha": ",.0f"},
     "bars": ["xep_hang_pct"],
     "cond": [{"column": "chenh_nhom_pct", "operator": "<", "targetValue": -10, "colorScheme": "#1a9850"},
              {"column": "chenh_nhom_pct", "operator": ">", "targetValue": 10, "colorScheme": "#d73027"}],
     "where": "chenh_nhom_pct IS NULL OR chenh_nhom_pct BETWEEN -67 AND 200",
     "order": [["xep_hang_pct", False]], "row_limit": 500, "height": 66},
    # ---------------------------------------------------------- BQ4, tab 2: one listing
    {"key": "bq4_one_gauge", "name": "Xếp hạng dễ bị hạ giá (0–100)", "dataset": "reprice_listing", "viz": "gauge", "scenario": "tlcn-bq4",
     "metric": m("MAX(xep_hang_pct)", "Xếp hạng"), "intervals": "50,80,100", "interval_colors": "15,13,3", "value_formatter": "{value}", "width": 4, "height": 56,
     "desc": "90 nghĩa là tin này dễ bị hạ giá hơn 90% tin đang rao. Xám: mức Thấp; xanh nhạt: Trung bình; xanh đậm: Cao."},
    {"key": "bq4_one_card", "name": "Gợi ý cho tin này", "dataset": "reprice_listing", "viz": "card", "scenario": "tlcn-bq4",
     "metrics": REPRICE_CARD_METRICS, "template": REPRICE_CARD_TEMPLATE, "width": 4, "height": 56,
     "desc": "Giá chào, không phải giá giao dịch. Mức bớt thường gặp là khoảng giữa (P25–P75) của mọi lần hạ giá đã thấy."},
    {"key": "bq4_one_decile", "name": "Tin cùng hạng đã bị hạ giá bao nhiêu?", "dataset": "reprice_one_decile", "viz": "bar", "x": "nhom_diem",
     "groupby": ["la_tin"], "stack": "Stack", "metric": m("MAX(ty_le_ha)", "Bị hạ giá thật"), "format": ".0%", "show_value": True, "sort_x": True,
     "legend_type": "plain", "all_labels": True, "rotate": 45, "scenario": "tlcn-bq4", "width": 4, "height": 56,
     "desc": "Kiểm chứng trên dữ liệu mô hình chưa học: tỷ lệ tin thật sự bị hạ giá trong 14 ngày của từng nhóm xếp hạng (90–100 là cao nhất). Cột đậm là nhóm của tin đang xem, cột cuối là mọi tin."},
    {"key": "bq4_one_factors", "name": "Vì sao? Điểm xếp hạng cộng thêm hoặc trừ đi", "dataset": "reprice_factors", "viz": "hbar", "x": "yeu_to",
     "groupby": ["huong"], "stack": "Stack", "sort_sum": True, "metric": m("MAX(dong_gop)", "Điểm xếp hạng"), "format": "+,.0f", "show_value": True,
     "legend_type": "plain", "scenario": "tlcn-bq4", "width": 5, "height": 66,
     "desc": "So với một tin điển hình cùng sàn: thay từng nhóm thông tin của tin bằng giá trị điển hình rồi xem xếp hạng đổi bao nhiêu điểm. Bỏ các thông tin không làm đổi điểm."},
    {"key": "bq4_one_peer", "name": "Giá/m² so với nhóm (triệu)", "dataset": "reprice_one_peer", "viz": "bar", "x": "ten", "groupby": ["mau"], "stack": "Stack",
     "metric": m("MAX(gia_m2)", "Triệu/m²"), "format": ",.0f", "show_value": True, "sort_x": True, "legend": False, "all_labels": True, "scenario": "tlcn-bq4", "width": 3, "height": 66,
     "desc": "Nhóm: tin cùng sàn, cùng ngày crawl, cùng tỉnh, loại hình và khoảng diện tích."},
    {"key": "bq4_one_history", "name": "Giá chào qua các lần crawl (tỷ)", "dataset": "reprice_history", "viz": "line",
     "x": "ngay", "metric": m("MAX(gia_ty)", "Giá chào (tỷ)"), "sort_x": True, "format": ",.2f", "show_value": False, "rotate": 30,
     "truncate_y": True, "scenario": "tlcn-bq4", "width": 4, "height": 66},
    # ---------------------------------------------------------- BQ4, tab 3: the full check of the models (fixed: last training run)
    {"key": "bq4_sites", "name": "ROC AUC riêng từng sàn", "title_from_insights": True, "dataset": "reprice_sites", "viz": "bar", "x": "san", "groupby": ["mo_hinh"],
     "metric": m("MAX(auc)", "ROC AUC"), "format": ",.2f", "show_value": True, "sort_x": True, "bounds": [0, 1], "legend_type": "plain",
     "baseline": (0.5, "Đoán mò"), "width": 6, "height": 72,
     "desc": "Batdongsan có nhiều tin hạ giá hơn Guland, nên một phần điểm chung đến từ việc nhận ra sàn. Đo riêng trong từng sàn thì bỏ được phần đó. Lần kiểm tra gần nhất."},
    {"key": "bq4_gains", "name": "Xem x% tin điểm cao nhất, bắt được bao nhiêu % tin hạ giá?", "title_from_insights": True, "dataset": "reprice_gains", "viz": "line",
     "x": "ty_le_tin_xem", "groupby": ["mo_hinh"], "metric": m("MAX(ty_le_bat_duoc)", "Bắt được"), "sort_x": True, "format": ".0%", "show_value": False,
     "markers": False, "legend_type": "plain", "x_title": "Số tin xem (%)", "width": 6, "height": 72},
    {"key": "bq4_importance", "name": "Mô hình dựa vào thông tin nào? (mức giảm ROC AUC khi xáo trộn)", "dataset": "reprice_importance", "viz": "hbar", "x": "dac_trung",
     "metric": m("MAX(giam_auc)", "Giảm ROC AUC"), "format": ",.3f", "show_value": True, "height": 60},
    {"key": "bq4_model_table", "name": "Bảng số đầy đủ", "dataset": "reprice_models", "viz": "table",
     "columns": ["lan", "mo_hinh", "auc", "auc_lo", "auc_hi", "pr_auc", "brier", "top10", "top20", "top20_bat_duoc", "ty_le_ha_kiem_tra", "lift",
                 "auc_bds", "auc_guland", "hon_logistic_lo", "hon_logistic_hi"],
     "col_formats": {"auc": ",.3f", "auc_lo": ",.3f", "auc_hi": ",.3f", "pr_auc": ",.3f", "brier": ",.3f", "top10": ".1%", "top20": ".1%",
                     "top20_bat_duoc": ".0%", "ty_le_ha_kiem_tra": ".1%", "lift": ",.2f", "auc_bds": ",.3f", "auc_guland": ",.3f",
                     "hon_logistic_lo": "+,.3f", "hon_logistic_hi": "+,.3f"},
     "order": [["lan", True], ["auc", False]], "row_limit": 20, "height": 110,
     "desc": "Khoảng tin cậy 95% lấy bằng bootstrap theo tin."},
    # ---------------------------------------------------------- BQ3 (live: the buyer types budget, area and road km)
    {"key": "bq3_n", "name": "Tin thỏa điều kiện (có tọa độ)", "dataset": "commute_listing", "viz": "kpi",
     "metric": m("COUNT(*)", "Tin"), "scenario": "tlcn-bq3",
     "sub": "đúng nơi làm/học, loại hình, ngân sách, diện tích, quãng đường, tiện ích đang chọn", "check_sql": f"SELECT COUNT(*) {BQ3_SCOPE}"},
    {"key": "bq3_worth", "name": "Căn đáng xem", "dataset": "commute_live", "viz": "kpi",
     "metric": m("COUNT_IF(dang_xem)", "Căn"), "scenario": "tlcn-bq3",
     "sub": "không căn nào vừa rẻ hơn, rộng hơn, gần hơn, gần nhiều tiện ích hơn – tính lại theo điều kiện đang nhập",
     "check_py": expected_bq3_worth},
    {"key": "bq3_full_share", "name": "Tin gần đủ chợ, trường, bệnh viện", "dataset": "commute_listing", "viz": "kpi", "format": ".0%",
     "metric": m(f"AVG(CASE WHEN so_tien_ich = {len(KIND_ORDER)} THEN 1e0 ELSE 0e0 END)", "Tỷ lệ"), "scenario": "tlcn-bq3",
     "sub": f"{near_label('cho').lower()}, {near_label('truong').lower()}, {near_label('benh_vien').lower()}",
     "check_sql": f"SELECT AVG(CASE WHEN a.so_tien_ich = {len(KIND_ORDER)} THEN 1e0 ELSE 0e0 END) {BQ3_SCOPE}"},
    {"key": "bq3_card", "name": "Kết luận cho điều kiện đang nhập", "dataset": "bq3_card_live", "viz": "card", "scenario": "tlcn-bq3"},
    # Each dot is one listing coordinate; its radius (metres, r_m) is clamped to a few pixels, so the
    # listings stay visible at every zoom and the ring dots stay small. Clicking a dot cross-filters the
    # listing table (dashboard "cross_filters" below): Superset filters lat/lon to a small box around the click
    # (about ±0.3/2^(zoom/2) degrees, ~400 m at the default zoom), so the table shows that listing and its link.
    {"key": "bq3_geo", "name": "Căn đáng xem quanh nơi làm/học (chấm đen), tô màu theo số tiện ích gần nhà; vòng xanh dương: cách nơi làm/học 5, 10, 15… km "
                               "đường chim bay (đường bộ dài hơn 1,2–1,5 lần) – bấm vào chấm để xem tin ở bảng bên dưới",
     "dataset": "commute_live_map", "viz": "map", "dimension": "muc_tien_ich", "radius_metric": m("MAX(r_m)", "Bán kính (m)"),
     "min_px": 2, "max_px": 7, "autozoom": True, "viewport": VIEW_HCM, "scenario": "tlcn-bq3", "height": 105},
    # Every listing in the typed ranges: the ones worth a look in colour, the beaten ones grey and drawn first.
    {"key": "bq3_frontier", "name": "Đánh đổi giá – quãng đường: mỗi chấm là một tin trong điều kiện đang nhập, chấm càng to càng rộng; chấm màu là căn đáng xem "
                                    "(tô theo số tiện ích như bản đồ), chấm xám đều có căn khác tốt hơn hoặc bằng ở cả giá, diện tích, quãng đường, tiện ích",
     "dataset": "commute_live_frontier", "viz": "bubble", "entity": "ten_tin", "series": "nhom_diem",
     "x_metric": m("MAX(road_km)", "Quãng đường bộ (km)"), "y_metric": m("MAX(gia_ty)", "Giá (tỷ)"), "size_metric": m("MAX(area)", "Diện tích (m²)"),
     "draw_last": m("MAX(CASE WHEN dang_xem THEN 1 ELSE 0 END)", "Đáng xem"), "x_format": ",.1f", "y_format": ",.2~f",
     "row_limit": 5000, "scenario": "tlcn-bq3", "width": 7, "height": 90},
    {"key": "bq3_rings", "name": "Giá/m² trung vị theo vành đai quãng đường đường bộ (triệu đồng/m², mọi mức ngân sách) – bấm vào cột để chỉ xem các tin trong vành đai đó",
     "dataset": "commute_listing", "viz": "bar", "x": "vanh_dai", "metric": m("APPROX_PERCENTILE(gia_m2_tr, 0.5)", "Triệu/m²"),
     "format": ",.0f", "show_value": True, "sort_x": True, "having": "COUNT(*) >= 30", "rotate": 45, "scenario": "tlcn-bq3",
     "width": 5, "height": 90},
    # Same place, budget and road km, every type and size: what each property type gets.
    {"key": "bq3_types", "name": "Cùng ngân sách và quãng đường đang nhập: mỗi loại BĐS được gì? (mọi diện tích; loại hình ≥ 10 tin)",
     "dataset": "commute_live", "viz": "table", "groupby": ["category_label"], "row_limit": 10, "having": "COUNT(*) >= 10",
     "where": f"category_label IN ('{HOUSE}', '{APARTMENT}', 'Đất', 'Biệt thự / liền kề / shophouse')",
     "metrics": [m("COUNT(*)", "Tin thỏa điều kiện"), m("APPROX_PERCENTILE(area, 0.5)", "Diện tích trung vị (m²)"),
                 m("APPROX_PERCENTILE(road_km, 0.5)", "Quãng đường trung vị (km)"),
                 m(f"AVG(CASE WHEN so_tien_ich = {len(KIND_ORDER)} THEN 1e0 ELSE 0e0 END)", "Gần đủ 3 tiện ích"),
                 m("COUNT_IF(dang_xem)", "Căn đáng xem")],
     "formats": {"Quãng đường trung vị (km)": ",.1f", "Gần đủ 3 tiện ích": ".0%"}, "scenario": "tlcn-bq3", "width": 7, "height": 50},
    {"key": "bq3_listings", "name": "Căn đáng xem, gần nơi làm/học nhất trước (không căn nào trong điều kiện đang nhập vừa rẻ hơn, rộng hơn, gần hơn, gần nhiều tiện ích hơn)",
     "dataset": "commute_live_detail", "viz": "table",
     "columns": ["district_name", "road_km", "road_min", "gia_ty", "area", "tien_ich_gan", "so_voi_nhom", "title", "link_tin"],
     "where": "dang_xem", "order": [["road_km", True], ["gia_ty", True]], "row_limit": 300, "scenario": "tlcn-bq3",
     "bars": ["road_km", "area"]},
    {"key": "bq3_premium", "name": "Gần tiện ích thì giá/m² cao hơn bao nhiêu? So với tin cùng quận, cùng loại hình, cùng diện tích ở xa (%, trung vị các nhóm, tỉnh của nơi làm/học)",
     "dataset": "amenity_premium", "viz": "hbar", "x": "tien_ich", "metric": m("APPROX_PERCENTILE(chenh_pct, 0.5)", "Chênh giá/m² (%)"),
     "format": ",.1f", "show_value": True, "scenario": "tlcn-bq3", "width": 5, "height": 50},
    {"key": "bq3_cover", "name": "(Cố định) Kiểm chứng tiện ích: tỷ lệ tin gần từng loại theo tỉnh", "title_from_insights": True,
     "dataset": "amenity_cover", "viz": "hbar", "x": "province_name", "format": ".0%", "show_value": True,
     "metrics": [*[m(f"AVG({k})", near_label(k)) for k in KIND_ORDER], m("AVG(du_ca_ba)", "Đủ cả 3")], "width": 6, "height": 80},
    {"key": "bq3_detour_all", "name": "(Cố định) Kiểm chứng quãng đường: đường bộ dài hơn đường chim bay bao nhiêu lần", "title_from_insights": True,
     "dataset": "commute_detour", "viz": "hbar", "x": "noi_den", "metric": m("APPROX_PERCENTILE(he_so_duong_vong, 0.5)", "Lần"),
     "format": ",.2f", "show_value": True, "width": 6, "height": 80},
    # ---------------------------------------------------------- data quality
    {"key": "dq_pass", "name": "Bản ghi đạt PASS", "dataset": "data_quality", "viz": "kpi", "format": ".1%",
     "metric": m("SUM(pass_rows) * 1e0 / SUM(pass_rows + warn_rows)", "PASS"), "sub": "còn lại là WARN: thiếu/đã sửa một trường",
     "check_sql": f"SELECT SUM(pass_rows) * 1e0 / SUM(pass_rows + warn_rows) FROM {G}.agg_dq_kpi"},
    {"key": "dq_reject", "name": "Bản ghi bị loại", "dataset": "data_quality", "viz": "kpi",
     "metric": m("SUM(reject_rows)", "Dòng"), "sub": "không vào phân tích"},
    # Share of SALE listings (fact_rows) flagged as cross-source suspects. Weighting
    # the per-source rate by current_rows would count rent listings (Mogi) too.
    {"key": "dq_dup", "name": "Tin nghi trùng giữa nguồn", "dataset": "data_quality", "viz": "kpi", "format": ".1%",
     "metric": m("SUM(dup_suspect_rows) * 1e0 / SUM(fact_rows)", "Tỷ lệ"), "sub": "trên tin bán; chỉ giữ một tin đại diện",
     "check_sql": f"SELECT SUM(dup_suspect_rows) * 1e0 / SUM(fact_rows) FROM {G}.agg_dq_kpi"},
    {"key": "dq_g4", "name": "Độ chính xác đọc đặc điểm từ tiêu đề, trước và sau khi sửa luật bằng nhãn thủ công (tập test)", "title_from_insights": True,
     "dataset": "label_accuracy", "viz": "hbar", "x": "chi_so", "format": ".0%", "show_value": True,
     "metrics": [m("MAX(truoc)", "Luật cũ (v4)"), m("MAX(sau)", "Luật mới (v5)")], "bounds": [0, 1.12], "width": 6, "height": 70},
    {"key": "dq_status", "name": "Tỷ lệ PASS / WARN / REJECT theo nguồn", "title_from_insights": True, "dataset": "data_quality",
     "viz": "hbar", "x": "source", "metrics": [m("SUM(pass_rows)", "PASS"), m("SUM(warn_rows)", "WARN"), m("SUM(reject_rows)", "REJECT")],
     "stack": "Expand", "width": 6, "height": 70},
    {"key": "dq_coverage", "name": "Độ phủ trường dữ liệu theo nguồn", "title_from_insights": True, "dataset": "data_quality",
     "viz": "hbar", "x": "source", "format": ".0%", "height": 90, "width": 6,
     "metrics": [m("MAX(coverage_price_known)", "Giá"), m("MAX(coverage_area_known)", "Diện tích"), m("MAX(coverage_rooms_known)", "Số phòng"),
                 m("MAX(coverage_coordinate)", "Tọa độ"), m("MAX(coverage_legal_known)", "Pháp lý")]},
    {"key": "dq_funnel", "name": "Từ dữ liệu crawl tới tin dùng để phân tích (số dòng mỗi tầng)", "dataset": "funnel", "viz": "hbar",
     "x": "stage", "metric": m("SUM(rows)", "Dòng"), "sort_x": True, "width": 6, "height": 90,
     "check_sql": f"SELECT SUM(bronze_rows) FROM {G}.agg_dq_kpi", "check_first_row": True},
    {"key": "dq_sources", "name": "Nguồn dữ liệu và ngày quan sát mới nhất", "dataset": "data_quality", "viz": "table",
     "columns": ["source", "loai_nguon", "ngay_moi_nhat", "current_rows", "representative_rows"],
     "order": [["representative_rows", False]], "row_limit": 20},
]

# Rows: chart keys, "md" for the one-line header or "md:<key>" for a text of DASHBOARD_TEXTS.
# Each BQ page reads: finding (KPIs) -> charts that show it -> real examples -> validation.
# "tabs" are added below the rows; "cross_filters": a click on the source chart filters the listed
# charts only (every other click filters nothing, so a click never empties an unrelated chart).
DASHBOARDS = [
    {"slug": "tlcn-tong-quan", "title": "Bước 0 – Thị trường BĐS đang chào bán: ở đâu, giá bao nhiêu?",
     "rows": [["md"], ["ov_listings", "ov_median_m2", "ov_gradient"], ["ov_card"], ["ov_map", "ov_ring"], ["ov_compare", "ov_price"]],
     # A distance ring bar narrows the map to that ring.
     "cross_filters": {"ov_ring": ["ov_map"]}},
    {"slug": "tlcn-bq1", "title": "Bước 1 – Cùng ngân sách, mua ở đâu thì được gì? Lọc ra căn đáng xem (BQ1)",
     "rows": [["md"], ["bq1_listings", "bq1_center", "bq1_spread", "bq1_dominated"], ["bq1_card"], ["bq1_map", "bq1_distance"],
              ["bq1_frontier", "bq1_heatmap"], ["bq1_pairs"], ["bq1_table"]],
     # A district bar (label "km · quận") or a district circle (lat/lon) narrows the counts, the map/bars, the
     # trade-off chart (which then shows that district) and the listing table.
     "cross_filters": {"bq1_distance": ["bq1_listings", "bq1_dominated", "bq1_map", "bq1_frontier", "bq1_table"],
                       "bq1_map": ["bq1_listings", "bq1_dominated", "bq1_distance", "bq1_frontier", "bq1_table"]}},
    {"slug": "tlcn-bq2", "title": "Bước 3 – Tin này đắt hay rẻ so với căn tương đồng? (BQ2)",
     "rows": [["md"]],
     "tabs": [{"title": "Phân tích: tin nào rao cao, rao thấp?",
               "rows": [["bq2_h1", "bq2_front", "bq2_error", "bq2_over"], ["bq2_card"], ["bq2_reprice", "bq2_calib"], ["bq2_flags"],
                        ["bq2_map", "bq2_district"], ["bq2_cuts"], ["bq2_table"]]},
              {"title": "So với bảng giá đất Nhà nước (TP.HCM)",
               "rows": [["land_ratio", "land_below", "land_deep", "land_cover"], ["land_hist", "land_place"], ["land_ward", "land_cross"], ["land_table"]]},
              {"title": "Công cụ: kiểm tra giá một căn bạn đang cân nhắc",
               "rows": [["md:tool"], ["tool_n", "tool_median", "tool_land"], ["tool_refs"], ["tool_gauge", "tool_card"], ["tool_hist", "tool_bins"], ["tool_table"]]}],
     # A district bar narrows the map, the error KPIs and the lookup table; a map dot narrows the table to the listings around it.
     "cross_filters": {"bq2_district": ["bq2_error", "bq2_over", "bq2_map", "bq2_table"], "bq2_map": ["bq2_table"]}},
    {"slug": "tlcn-bq3", "title": "Bước 2 – Làm/học ở đây thì nên chọn căn nào? Giá, quãng đường, tiện ích quanh nhà (BQ3)",
     "rows": [["md"], ["bq3_n", "bq3_worth", "bq3_full_share"], ["bq3_card"], ["bq3_geo"], ["bq3_frontier", "bq3_rings"],
              ["bq3_types", "bq3_premium"], ["bq3_listings"], ["bq3_cover", "bq3_detour_all"]],
     # A map dot narrows the listing table to a small box around it; a road-ring bar narrows the counts,
     # the trade-off chart and the table to that ring.
     "cross_filters": {"bq3_geo": ["bq3_listings"],
                       "bq3_rings": ["bq3_n", "bq3_worth", "bq3_full_share", "bq3_frontier", "bq3_listings"]}},
    {"slug": "tlcn-bq4", "title": "Bước 4 – Nên trả giá ngay hay chờ người bán hạ giá? (BQ4)",
     "rows": [["md"]], "md_height": 13, "tab_md_height": 6,
     # The result and the check of the models share the first tab; the methods are in the charts' descriptions (⋮ menu).
     "tabs": [{"title": "1. Kết quả và độ chính xác",
               "rows": [["bq4_best_auc", "bq4_ratio", "bq4_depth", "bq4_high_now"], ["bq4_map", "bq4_category"],
                        ["bq4_deciles", "bq4_models", "bq4_roc"], ["bq4_signs", "bq4_depths"], ["bq4_table"]]},
              {"title": "2. Kiểm tra một tin",
               "rows": [["bq4_one_card", "bq4_one_gauge", "bq4_one_decile"], ["bq4_one_factors", "bq4_one_peer", "bq4_one_history"]]},
              {"title": "3. Chi tiết kiểm chứng", "rows": [["bq4_sites", "bq4_gains"], ["bq4_importance"], ["bq4_model_table"]]}],
     # A colour of the type bars (one advice) narrows the dots and the listing table to it.
     "cross_filters": {"bq4_category": ["bq4_map", "bq4_table"]}},
    {"slug": "tlcn-loi-rao", "title": "Phụ lục – Lời rao có nói thật không? “Gấp”, “ngộp”, “giá rẻ” so với chính giá chào của tin",
     "rows": [["md"]],
     "tabs": [{"title": "Kiểm tra tin bạn đang xem",
               "rows": [["md:claim_tool"], ["claim_tool_n", "claim_tool_med"], ["claim_tool_card"], ["claim_tool_bars", "claim_tool_dist"],
                        ["claim_tool_table"]]},
              {"title": "Bảng kiểm lời rao (toàn bộ dữ liệu)",
               "rows": [["md:claim_study"], ["claim_n", "claim_share", "claim_spread"], ["claim_card"], ["claim_gap", "claim_heat"],
                        ["claim_table"], ["claim_examples"]]}],
     # A claim bar narrows the heatmap and the examples to that claim.
     "cross_filters": {"claim_gap": ["claim_heat", "claim_examples"]}},
    {"slug": "tlcn-chat-luong", "title": "Độ tin cậy – Số liệu trên dashboard đáng tin đến đâu?",
     "rows": [["md"], ["dq_pass", "dq_reject", "dq_dup"], ["dq_g4", "dq_status"], ["dq_coverage", "dq_funnel"], ["dq_sources"]],
     # A source bar narrows the KPIs, the other source chart and the source table.
     "cross_filters": {"dq_status": ["dq_pass", "dq_reject", "dq_dup", "dq_coverage", "dq_sources"],
                       "dq_coverage": ["dq_pass", "dq_reject", "dq_dup", "dq_status", "dq_sources"]}},
]
# The combined dashboard: every page above as one top tab (in the buyer's journey order), its own tabs nested.
# The charts are the same objects, so each chart belongs to its page and to this dashboard.
COMBINED = {"slug": COMBINED_SLUG, "title": "Phân tích tổng hợp – Hành trình người mua nhà",
            "tabs": [(slug, label) for slug, label in JOURNEY if slug != "tlcn-loi-rao"]}  # the claims appendix stays on its own page
DASHBOARD_TEXTS = {
    "tool": ("#### Kiểm tra giá một căn bạn đang cân nhắc mua\n"
             "<small style='color:#6b6b6b'>Căn đó ở đâu cũng được: một tin bạn thấy trên Batdongsan, Chợ Tốt, Facebook, hay căn môi giới giới thiệu – "
             "không cần có trong dữ liệu, công cụ chỉ cần hai con số của căn. 1) Chọn tỉnh, quận (nên chọn để so sát hơn) và loại hình ở thanh lọc. "
             f"2) Gõ <b>diện tích</b> và <b>giá chào</b> của căn vào hai ô \"Căn cần kiểm tra\" (mở sẵn số ví dụ {TOOL_DEFAULT['dt_can_xem']} m², "
             f"{TOOL_DEFAULT['gia_can_xem_ty']} tỷ). "
             f"Trino lấy các tin cùng loại hình, cùng khu vực, diện tích ±{TOOL_AREA_TOLERANCE:.0%} và so giá/m² ngay khi bạn nhập. "
             "3) Ở TP.HCM, chọn thêm <b>phường mới</b> và <b>tên đường</b> để so với bảng giá đất Nhà nước.</small>"),
    "claim_tool": ("#### Tin bạn đang xem ghi “gấp”, “ngộp”, “giá rẻ”… – giá có khớp với lời rao không?\n"
                   "<small style='color:#6b6b6b'>1) Chọn tỉnh, quận và loại hình. 2) Nhập <b>diện tích</b> và <b>giá chào</b> của tin. "
                   "3) Chọn <b>lời ghi trong tiêu đề</b> tin đó. Trino so giá/m² của tin với các tin cùng loại hình, cùng khu vực, "
                   f"diện tích ±{TOOL_AREA_TOLERANCE:.0%}, tách riêng tin cũng ghi lời đó và tin không ghi.</small>"),
    "claim_study": ("#### Bảng kiểm: lời rao nào đi kèm giá thấp thật?\n"
                    "<small style='color:#6b6b6b'>Mỗi tin được so với median giá/m² của các tin <b>cùng sàn</b>, cùng quận, cùng loại hình, "
                    f"cùng khoảng diện tích (nhóm ≥ {CLAIM_PEER_MIN} tin) – so trong cùng sàn để thói quen định giá của từng sàn không bị nhầm "
                    "là tác động của lời rao. Lời rao đọc từ tiêu đề bằng biểu thức chính quy; một tin có thể ghi nhiều lời. "
                    "Lọc theo tỉnh, loại hình, sàn ở mục \"(bảng kiểm)\" trên thanh lọc.</small>"),
}
TEXT_HEIGHTS = {"tool": 16}  # grid units of the longer texts
# Overview charts that follow the province / type filters (the others are fixed comparisons).
OV_FILTERED = ["ov_listings", "ov_median_m2", "ov_gradient", "ov_card", "ov_map", "ov_ring"]
# BQ1: every chart but the heatmap (which spans every budget) follows the typed ranges; the
# district filter leaves out the comparisons across districts (centre KPI, widest/narrowest, card, heatmap).
BQ1_LIVE = ["bq1_listings", "bq1_center", "bq1_spread", "bq1_dominated", "bq1_card", "bq1_map", "bq1_distance", "bq1_frontier",
            "bq1_pairs", "bq1_table"]
BQ1_BY_DISTRICT = ["bq1_listings", "bq1_dominated", "bq1_map", "bq1_distance", "bq1_frontier", "bq1_pairs", "bq1_table"]
TOOL_LAND = ["tool_land", "tool_refs", "tool_card"]
TOOL_CHARTS = ["tool_n", "tool_median", "tool_land", "tool_refs", "tool_gauge", "tool_card", "tool_hist", "tool_bins", "tool_table"]
CLAIM_TOOL = ["claim_tool_n", "claim_tool_med", "claim_tool_card", "claim_tool_bars", "claim_tool_dist", "claim_tool_table"]
BQ4_LIVE = ["bq4_high_now", "bq4_map", "bq4_category", "bq4_depths", "bq4_table"]
# The place / type / site filters narrow the "Tin bạn đang xem" list; scoping them to the tab-2 charts of the listing
# dataset keeps them on the filter bar of tab 2 too.
BQ4_PLACE = BQ4_LIVE + ["bq4_one_gauge", "bq4_one_card"]
BQ4_ONE = ["bq4_one_gauge", "bq4_one_card", "bq4_one_decile", "bq4_one_factors", "bq4_one_peer", "bq4_one_history"]
CLAIM_STUDY = ["claim_n", "claim_share", "claim_spread", "claim_card", "claim_gap", "claim_heat", "claim_table", "claim_examples"]
# BQ3 filter scopes. Listing charts follow every filter; bq3_types compares every type and
# size for the chosen place, budget and road km; bq3_rings spans every budget and distance;
# bq3_premium is by province (of the place) and type; the card ignores the amenity filters;
# bq3_cover and bq3_detour_all are fixed checks.
BQ3_LISTING = ["bq3_n", "bq3_worth", "bq3_full_share", "bq3_geo", "bq3_frontier", "bq3_listings"]
TYPE_HINT = "Gõ số vào ô hoặc kéo thanh trượt; bỏ trống là không giới hạn. Biểu đồ được Trino tính lại theo đúng khoảng này."
# Filters: "type": "range" is a numeric range with typed input ("single": "min" | "exact" | "max" for one number);
# "default" opens the dashboard on it; "charts" limits the scope (else: every chart whose dataset has the column).
NATIVE_FILTERS = {
    "tlcn-tong-quan": [
        {"label": "Tỉnh/thành", "column": "province_name", "dataset": "market_overview", "default": HCM, "charts": OV_FILTERED},
        {"label": "Loại hình", "column": "category_label", "dataset": "market_overview", "default": HOUSE, "charts": OV_FILTERED},
    ],
    "tlcn-bq1": [
        {"label": "Tỉnh/thành", "column": "province_name", "dataset": "budget_tradeoff", "default": BQ1_DEFAULT["province_name"]},
        {"label": "Loại hình", "column": "category_label", "dataset": "budget_tradeoff", "default": BQ1_DEFAULT["category_label"]},
        {"label": "Quận/huyện (tùy chọn)", "column": "district_name", "dataset": "budget_tradeoff", "parent": "province_name",
         "charts": BQ1_BY_DISTRICT},
        {"label": "Ngân sách (tỷ đồng)", "column": "gia_ty", "type": "range", "dataset": "input_bounds", "default": list(BQ1_BUDGET),
         "charts": BQ1_LIVE, "help": TYPE_HINT},
        {"label": "Diện tích (m²)", "column": "area", "type": "range", "dataset": "input_bounds", "charts": BQ1_LIVE, "help": TYPE_HINT},
        {"label": "Số phòng ngủ tối thiểu", "column": "rooms", "type": "range", "single": "min", "dataset": "input_bounds", "charts": BQ1_LIVE,
         "help": "Chỉ giữ tin ghi rõ số phòng ngủ, từ mức này trở lên."},
    ],
    "tlcn-bq2": [
        {"label": "Loại hình", "column": "category_label", "dataset": "price_check", "default": BQ2_DEFAULT["category_label"]},
        {"label": "Tỉnh/thành", "column": "province_name", "dataset": "price_check", "default": BQ2_DEFAULT["province_name"]},
        {"label": "Quận/huyện", "column": "district_name", "dataset": "price_check", "parent": "province_name"},
        {"label": "Căn cần kiểm tra – gõ diện tích (m²)", "column": "dt_can_xem", "type": "range", "single": "exact", "dataset": "input_bounds",
         "default": TOOL_DEFAULT["dt_can_xem"], "charts": TOOL_CHARTS,
         "help": "Diện tích của căn bạn đang cân nhắc: ghi trên tin rao (sàn nào cũng được) hoặc do môi giới báo. Không cần căn có trong dữ liệu."},
        {"label": "Căn cần kiểm tra – gõ giá chào (tỷ đồng)", "column": "gia_can_xem_ty", "type": "range", "single": "exact", "dataset": "input_bounds",
         "default": TOOL_DEFAULT["gia_can_xem_ty"], "charts": TOOL_CHARTS, "help": "Giá người bán chào cho căn đó, tỷ đồng."},
        {"label": "Căn cần kiểm tra – phường mới (tra giá đất)", "column": "phuong_gia_dat", "dataset": "land_streets", "charts": TOOL_LAND,
         "help": "Phường, xã theo tên mới từ 01/7/2025. Để trống thì dùng giá đất trung vị của các căn tương đồng."},
        {"label": "Căn cần kiểm tra – tên đường (tra giá đất)", "column": "duong_gia_dat", "dataset": "land_streets", "parent": "phuong_gia_dat",
         "charts": TOOL_LAND, "help": "Chọn phường trước. Tên đường như trong bảng giá đất TP.HCM 2026."},
    ],
    "tlcn-bq3": [
        {"label": "Nơi làm/học", "column": "noi_den", "dataset": "bq3_filters", "default": BQ3_DEFAULT["noi_den"],
         "charts": BQ3_LISTING + ["bq3_card", "bq3_rings", "bq3_types", "bq3_premium"]},
        {"label": "Loại hình", "column": "category_label", "dataset": "bq3_filters", "default": BQ3_DEFAULT["category_label"],
         "charts": BQ3_LISTING + ["bq3_card", "bq3_rings", "bq3_premium"]},
        {"label": "Ngân sách (tỷ đồng)", "column": "gia_ty", "type": "range", "dataset": "input_bounds", "default": list(BQ3_RANGES["gia_ty"]),
         "charts": BQ3_LISTING + ["bq3_card", "bq3_types"], "help": TYPE_HINT},
        {"label": "Diện tích (m²)", "column": "area", "type": "range", "dataset": "input_bounds", "default": list(BQ3_RANGES["area"]),
         "charts": BQ3_LISTING + ["bq3_card", "bq3_rings"], "help": TYPE_HINT},
        {"label": "Quãng đường tối đa (km đường bộ)", "column": "road_km", "type": "range", "single": "max", "dataset": "input_bounds",
         "default": BQ3_RANGES["road_km"], "charts": BQ3_LISTING + ["bq3_card", "bq3_types"],
         "help": "Km đường bộ (OpenStreetMap) từ nhà tới nơi làm/học."},
        *[{"label": f"Gần {near_label(k)[0].lower()}{near_label(k)[1:]}", "column": f"gan_{k}", "dataset": "bq3_filters",
           "charts": BQ3_LISTING + ["bq3_rings", "bq3_types"]} for k in KIND_ORDER],
    ],
    # Two sets of filters, one per tab: the listing looked at (a province and a type are required) and the check over
    # every listing (optional). The second set has its own ids ("key"), as it filters the same columns.
    "tlcn-loi-rao": [
        {"label": "Tỉnh/thành", "column": "province_name", "dataset": "budget_tradeoff", "default": HCM, "charts": CLAIM_TOOL},
        {"label": "Quận/huyện", "column": "district_name", "dataset": "budget_tradeoff", "parent": "province_name", "charts": CLAIM_TOOL},
        {"label": "Loại hình", "column": "category_label", "dataset": "budget_tradeoff", "default": HOUSE, "charts": CLAIM_TOOL},
        {"label": "Tin cần kiểm tra – gõ diện tích (m²)", "column": "dt_can_xem", "type": "range", "single": "exact", "dataset": "input_bounds",
         "default": TOOL_DEFAULT["dt_can_xem"], "charts": CLAIM_TOOL, "help": "Diện tích ghi trên tin rao bạn đang đọc (sàn nào cũng được)."},
        {"label": "Tin cần kiểm tra – gõ giá chào (tỷ đồng)", "column": "gia_can_xem_ty", "type": "range", "single": "exact", "dataset": "input_bounds",
         "default": TOOL_DEFAULT["gia_can_xem_ty"], "charts": CLAIM_TOOL, "help": "Giá chào ghi trên tin đó, tỷ đồng."},
        {"label": "Lời ghi trong tiêu đề tin", "column": "loi_rao", "dataset": "claim_labels", "default": DEFAULT_CLAIM, "charts": CLAIM_TOOL,
         "help": "Chọn lời rao có trong tiêu đề tin bạn đang xem."},
        {"label": "Tỉnh/thành (bảng kiểm)", "key": "province_name_study", "column": "province_name", "dataset": "budget_tradeoff",
         "charts": CLAIM_STUDY},
        {"label": "Loại hình (bảng kiểm)", "key": "category_label_study", "column": "category_label", "dataset": "budget_tradeoff",
         "charts": CLAIM_STUDY},
        {"label": "Sàn (bảng kiểm)", "column": "source", "dataset": "data_quality", "charts": CLAIM_STUDY},
    ],
    "tlcn-bq4": [
        {"label": "Tỉnh/thành", "column": "province_name", "dataset": "reprice_listing", "default": HCM, "charts": BQ4_PLACE,
         "help": "Lọc các tin đang rao và thu hẹp danh sách “Tin bạn đang xem”."},
        {"label": "Quận/huyện", "column": "district_name", "dataset": "reprice_listing", "parent": "province_name", "charts": BQ4_PLACE,
         "help": "Phần lớn tin Batdongsan không ghi quận/huyện: chọn quận thì chỉ còn tin có ghi quận."},
        {"label": "Loại hình", "column": "category_label", "dataset": "reprice_listing", "charts": BQ4_PLACE},
        {"label": "Sàn", "column": "source", "dataset": "reprice_listing", "charts": BQ4_PLACE},
        {"label": "Tin bạn đang xem", "column": "ma_tin", "dataset": "reprice_listing", "charts": BQ4_ONE,
         "parent": ["province_name", "district_name", "category_label", "source"],
         "default_sql": (f"SELECT {TIN_LABEL} FROM {G}.fact_listing f JOIN {G}.dim_location l ON l.location_key = f.location_key "
                         f"JOIN {G}.dim_property_category c ON c.property_category_key = f.property_category_key "
                         f"WHERE f.source_id = '{REPRICE.get('example_listing', '')}'"),
         "help": "Mỗi dòng: diện tích · giá · loại hình · khu vực · sàn và số tin. Gõ diện tích (vd 65 m²) hoặc dãy số ở cuối link tin "
                 "(Batdongsan: số sau chữ “pr”) để tìm. Chỉ có tin Batdongsan và Guland đã theo dõi giá qua nhiều lần crawl."},
        {"label": "Gợi ý", "column": "hanh_dong", "dataset": "reprice_listing", "charts": ["bq4_map", "bq4_table"]},
    ],
    "tlcn-chat-luong": [("Nguồn", "source")],
}


_SQL_DEFAULTS: dict[str, Any] = {}


def filter_default(entry: dict) -> Any:
    """The value a filter opens on: "default", or the first value of "default_sql" (read once from Trino)."""
    if entry.get("default") is not None or not entry.get("default_sql"):
        return entry.get("default")
    if entry["default_sql"] not in _SQL_DEFAULTS:
        rows = trino_rows(entry["default_sql"])
        _SQL_DEFAULTS[entry["default_sql"]] = rows[0][0] if rows else None
    return _SQL_DEFAULTS[entry["default_sql"]]


def range_default(entry: dict) -> tuple[float | None, float | None] | None:
    """(lower, upper) a range filter opens on, as Superset stores it: [v, null] minimum, [null, v] maximum, [v, v] exact."""
    value = entry.get("default")
    if value is None:
        return None
    if isinstance(value, (list, tuple)):
        return value[0], value[1]
    return {"min": (value, None), "exact": (value, value), "max": (None, value)}[entry["single"]]


def range_filters(column: str, lower: float | None, upper: float | None) -> list[dict]:
    """The filters a range filter sends (Superset's getRangeExtraFormData): >= and <=, or == for one exact value."""
    if lower is not None and lower == upper:
        return [{"col": column, "op": "==", "val": lower}]
    return ([{"col": column, "op": ">=", "val": lower}] if lower is not None else []) + (
        [{"col": column, "op": "<=", "val": upper}] if upper is not None else [])


class Superset:
    def __init__(self) -> None:
        self.s = requests.Session()
        token = self.s.post(f"{BASE}/api/v1/security/login", json={
            "username": env("SUPERSET_ADMIN_USERNAME", "admin"), "password": env("SUPERSET_ADMIN_PASSWORD"),
            "provider": "db", "refresh": True}, timeout=60)
        token.raise_for_status()
        self.s.headers["Authorization"] = f"Bearer {token.json()['access_token']}"
        csrf = self.s.get(f"{BASE}/api/v1/security/csrf_token/", timeout=60)
        csrf.raise_for_status()
        self.s.headers["X-CSRFToken"] = csrf.json()["result"]
        self.s.headers["Referer"] = BASE

    def call(self, method: str, path: str, **kw) -> Any:
        import time

        for attempt in range(6):  # Superset rate-limits the API (429)
            r = self.s.request(method, f"{BASE}/api/v1/{path}", timeout=300, **kw)
            if r.status_code != 429:
                break
            time.sleep(1.5 * (attempt + 1))
        if r.status_code >= 400:
            raise RuntimeError(f"{method} {path} -> {r.status_code}: {r.text[:500]}")
        return r.json() if r.text else {}

    def find(self, resource: str, column: str, value: str) -> list[dict]:
        q = json.dumps({"filters": [{"col": column, "opr": "eq", "value": value}], "page_size": 100})
        return self.call("GET", f"{resource}/?q={requests.utils.quote(q)}")["result"]


DATASET_COLUMNS: dict[str, set[str]] = {}
# Table headers: Superset shows a column's verbose name.
COLUMN_LABELS = {
    "phuong_moi": "Phường/xã mới", "gia_dat_tr": "Giá đất mặt tiền (tr/m²)", "ty_le_gia_dat": "Giá chào / giá đất (lần)", "muc_khop": "Tra giá đất",
    "district_name": "Quận/huyện", "title": "Tiêu đề tin", "gia_ty": "Giá (tỷ)", "area": "m²", "gia_m2_tr": "Giá/m² (triệu)",
    "rooms": "Phòng ngủ", "ad_url": "Link tin", "khu_vuc": "Khu vực", "uoc_tinh_tr": "Ước tính/m² (triệu)",
    "chenh_uoc_tinh_pct": "Lệch so với ước tính (%)", "p25_nhom_tr": "P25 nhóm (tr/m²)", "p75_nhom_tr": "P75 nhóm (tr/m²)",
    "gia_a_ty": "A: giá (tỷ)", "dt_a": "A: m²", "phong_a": "A: phòng", "tin_a": "Tin A", "link_a": "Link A",
    "gia_b_ty": "B: giá (tỷ)", "dt_b": "B: m²", "phong_b": "B: phòng", "tin_b": "Tin B (rẻ hơn, rộng hơn)", "link_b": "Link B",
    "gia_luc_dang_ty": "Giá lúc đăng (tỷ)", "gia_hien_tai_ty": "Giá hiện tại (tỷ)", "thay_doi_pct": "Thay đổi (%)",
    "vuot_p75_luc_dang_pct": "Vượt P75 lúc đăng (%)", "ngay_ha_gia": "Ngày hạ giá",
    "quan_thay_the": "Quận thay thế", "quang_duong_km": "Quãng đường (km)",
    "road_km": "Đường bộ (km)", "road_min": "Phút (đường thông thoáng)", "chi_phi_ty": "Chi phí cùng diện tích (tỷ)",
    "n_listings": "Số tin", "noi_den": "Nơi làm/học", "vanh_dai": "Vành đai", "he_so_duong_vong": "Đường bộ / chim bay",
    "category_label": "Loại hình", "tien_ich_gan": "Gần (chợ, trường ≤ 500 m; BV ≤ 1 km)", "cho_m": "Chợ/siêu thị gần nhất (m)",
    "truong_m": "Trường gần nhất (m)", "benh_vien_m": "Bệnh viện gần nhất (m)", "so_voi_nhom": "Giá/m² so với nhóm tương đồng (BQ2)",
    "link_tin": "Link tin", "quan_theo_km": "Quận (km tới trung tâm)", "vung_kc": "Vùng khoảng cách", "km_quan": "Quận cách trung tâm (km)",
    "khong_bi_troi": "Không bị tin nào trội hơn", "so_voi_median_quan": "Giá/m² so với median quận (lần)",
    "chenh_so_voi_can_xem_pct": "Giá/m² so với căn bạn nhập (%)", "so_voi_can_xem": "So với căn bạn nhập",
    "gia_can_xem_ty": "Căn bạn nhập: giá (tỷ)", "dt_can_xem": "Căn bạn nhập: m²", "gia_m2_can_xem_tr": "Căn bạn nhập: giá/m² (triệu)",
    "dang_xem": "Căn đáng xem", "province_name": "Tỉnh/thành", "muc_ngan_sach": "Mức ngân sách", "khoang_gia_m2": "Khoảng giá/m² (triệu)",
    "nhom_pareto": "Nhóm (đánh đổi)", "nhom_diem": "Nhóm (đánh đổi)", "ten_tin": "Tin", "muc_tien_ich": "Số tiện ích gần nhà",
    "source": "Nguồn", "loai_nguon": "Loại nguồn", "ngay_moi_nhat": "Ngày quan sát mới nhất",
    "current_rows": "Tin current", "representative_rows": "Tin đại diện",
    "loi_rao": "Lời rao trong tiêu đề", "nhom_loi": "Nhóm tin", "median_nhom_tr": "Median nhóm cùng sàn (tr/m²)",
    "chenh_nhom_pct": "Giá/m² so với median nhóm (%)", "re_hon_nhom_pct": "Rẻ hơn nhóm (%)", "n_nhom": "Số tin trong nhóm",
    "khoang_dt": "Khoảng diện tích", "so_sanh": "So sánh",
    "muc_kha_nang": "Khả năng hạ giá trong 14 ngày", "hanh_dong": "Gợi ý", "xep_hang_pct": "Xếp hạng dễ hạ giá (0–100)", "so_lan_ha": "Đã hạ giá (lần)",
    "doi_gia_pct": "Giá đã đổi từ lần đầu thấy (%)", "ngay_dang_uoc": "Đăng khoảng (ngày trước)", "lan": "Lần kiểm tra",
    "mo_hinh": "Mô hình / luật", "auc": "ROC AUC", "auc_lo": "KTC 95% – dưới", "auc_hi": "KTC 95% – trên", "pr_auc": "PR AUC",
    "brier": "Brier", "top10": "Hạ giá trong 10% tin xếp cao nhất", "ty_le_ha_kiem_tra": "Hạ giá chung (tập kiểm tra)",
    "lift": "Gấp tỷ lệ chung (lift)", "auc_bds": "AUC riêng Batdongsan", "auc_guland": "AUC riêng Guland",
    "hon_logistic_lo": "Hơn hồi quy logistic: KTC dưới", "hon_logistic_hi": "Hơn hồi quy logistic: KTC trên",
    "nhom": "Nhóm", "muc": "Mức khả năng", "khoang": "Giá/m² so với nhóm", "dac_trung": "Thông tin",
    "ma_tin": "Tin", "ma_so": "Mã tin", "ty_le_ha_nhom": "Tin xếp hạng ngang đã bị hạ (lần kiểm tra)", "top20": "Hạ giá trong 20% tin xếp cao nhất",
    "top20_bat_duoc": "20% tin xếp cao nhất bắt được", "yeu_to": "Thông tin của tin", "ngay": "Ngày crawl",
    "ty_le_bao_nham": "% tin không hạ bị báo nhầm", "ty_le_tin_xem": "% tin xem (xếp cao nhất)", "nhom_diem": "Nhóm điểm",
}


def has_column(dataset: str, column: str) -> bool:
    return column in DATASET_COLUMNS.get(dataset, set())


def chart_params(spec: dict, dataset_id: int) -> tuple[dict, dict]:
    """Return (form_data params, query object for the query context)."""

    viz = {"kpi": "big_number_total", "bar": "echarts_timeseries_bar", "hbar": "echarts_timeseries_bar",
           "bubble": "bubble_v2", "funnel": "funnel", "table": "table", "map": "deck_scatter",
           "gauge": "gauge_chart", "heatmap": "heatmap_v2", "line": "echarts_timeseries_line", "card": "handlebars"}[spec["viz"]]
    adhoc = [{"expressionType": "SQL", "clause": "WHERE", "sqlExpression": spec["where"]}] if spec.get("where") else []
    if spec.get("having"):
        adhoc.append({"expressionType": "SQL", "clause": "HAVING", "sqlExpression": spec["having"]})
    extras = {k: v for k, v in (("where", spec.get("where")), ("having", spec.get("having"))) if v}
    base = {"datasource": f"{dataset_id}__table", "viz_type": viz, "adhoc_filters": adhoc}
    fmt = spec.get("format", "SMART_NUMBER")
    if spec["viz"] == "table" and spec.get("groupby"):
        # One row per group, one column per metric (formats by metric label).
        metrics = spec["metrics"]
        config = {mt["label"]: {"d3NumberFormat": spec.get("formats", {}).get(mt["label"], ",.0f")} for mt in metrics}
        params = {**base, "query_mode": "aggregate", "groupby": spec["groupby"], "metrics": metrics, "all_columns": [],
                  "percent_metrics": [], "timeseries_limit_metric": metrics[0], "order_desc": True, "row_limit": spec["row_limit"],
                  "column_config": config, "server_pagination": False, "include_search": False, "show_cell_bars": False}
        query = {"columns": spec["groupby"], "metrics": metrics, "orderby": [[metrics[0], False]], "row_limit": spec["row_limit"],
                 "extras": extras}
    elif spec["viz"] == "table":
        config = {}
        for column in spec["columns"]:
            if column in ("gia_ty", "gia_m2_tr", "median_nhom_tr", "price_ratio", "chenh_chi_phi_ty", "distance_diff_km", "feature_similarity",
                          "quang_duong_km", "median_quan_goc_tr", "median_quan_thay_the_tr", "uoc_tinh_tr", "p25_nhom_tr", "p75_nhom_tr",
                          "gia_a_ty", "gia_b_ty", "gia_luc_dang_ty", "gia_hien_tai_ty", "chi_phi_ty", "median_nhom_tr"):
                config[column] = {"d3NumberFormat": ",.2~f"}
            elif column in ("road_km",):
                config[column] = {"d3NumberFormat": ",.1f"}
            elif column in ("road_min", "n_listings"):
                config[column] = {"d3NumberFormat": ",.0f"}
            elif column in ("re_hon_pct", "chenh_uoc_tinh_pct", "thay_doi_pct", "vuot_p75_luc_dang_pct", "dt_a", "dt_b", "area",
                            "cho_m", "truong_m", "benh_vien_m", "chenh_so_voi_can_xem_pct", "chenh_nhom_pct"):
                config[column] = {"d3NumberFormat": ",.0f"}
            elif column in ("khoang_cach_km",):
                config[column] = {"d3NumberFormat": ",.1f"}
        for column, number_format in spec.get("col_formats", {}).items():
            config[column] = {"d3NumberFormat": number_format}
        # "bars": a bar inside each cell of these columns; "cond": cell colours (green = cheaper, red = dearer).
        for column in spec.get("bars", []):
            config.setdefault(column, {})["showCellBars"] = True
        # Search box, 10 rows per page; the chart menu exports CSV and right-click drills to detail.
        params = {**base, "query_mode": "raw", "all_columns": spec["columns"], "column_config": config,
                  "order_by_cols": [json.dumps(o) for o in spec.get("order", [])], "row_limit": spec["row_limit"],
                  "server_pagination": False, "include_search": True, "page_length": 10, "show_cell_bars": False,
                  "allow_render_html": True, "conditional_formatting": spec.get("cond", [])}
        query = {"columns": spec["columns"], "orderby": spec.get("order", []), "row_limit": spec["row_limit"], "extras": extras}
    elif spec["viz"] == "card" and spec.get("metrics"):
        # One aggregate row over the dataset (the metric labels are the Handlebars fields).
        params = {**base, "query_mode": "aggregate", "groupby": [], "metrics": spec["metrics"], "all_columns": [], "percent_metrics": [],
                  "order_by_cols": [], "row_limit": 10, "handlebarsTemplate": spec["template"], "styleTemplate": ""}
        query = {"columns": [], "metrics": spec["metrics"], "row_limit": 10, "extras": extras}
    elif spec["viz"] == "card":
        columns = sorted(DATASET_COLUMNS[spec["dataset"]])
        params = {**base, "query_mode": "raw", "all_columns": columns, "order_by_cols": [], "row_limit": 5,
                  "handlebarsTemplate": CARD_TEMPLATES[spec["dataset"]], "styleTemplate": ""}
        query = {"columns": columns, "row_limit": 5, "extras": extras}
    elif spec["viz"] == "map":
        # deck.gl scatter on OpenStreetMap tiles (no Mapbox key). Colour comes
        # from the dimension through the dashboard's label_colors; the radius
        # is fixed (metres) or a metric x multiplier (metres).
        radius = ({"type": "metric", "value": spec["radius_metric"]} if spec.get("radius_metric")
                  else {"type": "fix", "value": spec.get("radius", 150)})
        params = {**base, "spatial": {"type": "latlong", "latCol": "lat", "lonCol": "lon"}, "row_limit": 50000, "filter_nulls": True,
                  "mapbox_style": OSM, "viewport": spec["viewport"], "autozoom": spec.get("autozoom", False),
                  "point_radius_fixed": radius, "point_unit": "radius_m",
                  "min_radius": spec.get("min_px", 2), "max_radius": spec.get("max_px", 60),
                  "multiplier": spec.get("multiplier", 1), "dimension": spec["dimension"], "color_scheme": "supersetColors",
                  "legend_position": "tr", "js_columns": []}
        query = {"columns": ["lat", "lon", spec["dimension"]], "metrics": [spec["radius_metric"]] if spec.get("radius_metric") else [],
                 "row_limit": 50000, "extras": extras}
    elif spec["viz"] == "kpi":
        params = {**base, "metric": spec["metric"], "header_font_size": 0.5, "subheader_font_size": 0.18,
                  "y_axis_format": spec.get("format", ",d"), "subheader": spec.get("sub", ""), "subtitle": spec.get("sub", "")}
        query = {"columns": [], "metrics": [spec["metric"]], "extras": extras}
    elif spec["viz"] == "bubble":
        # One dot per entity (a listing); "draw_last": rows ordered by this metric ascending, so the dots
        # where it is 1 (listings worth a look) are drawn last, on top of the grey ones.
        series = [spec["series"]] if spec.get("series") else []
        order = spec.get("draw_last")
        params = {**base, "entity": spec["entity"], "x": spec["x_metric"], "y": spec["y_metric"], "size": spec["size_metric"],
                  "max_bubble_size": spec.get("max_bubble", "10"), "row_limit": spec.get("row_limit", 100), "show_legend": bool(series),
                  "legendOrientation": "top", "legendType": "plain", "opacity": 0.75,
                  "x_axis_label": spec["x_metric"]["label"], "y_axis_label": spec["y_metric"]["label"],
                  "xAxisTitleMargin": 30, "yAxisTitleMargin": 45,
                  "xAxisFormat": spec.get("x_format", "SMART_NUMBER"), "y_axis_format": spec.get("y_format", "SMART_NUMBER"),
                  # Axes fit the data (a 3–5 tỷ range would otherwise sit at the top of a 0–5 axis).
                  "tooltipSizeFormat": ",.0f", "truncateXAxis": True, "truncateYAxis": True,
                  "xAxisBounds": spec.get("x_bounds", [None, None]), "y_axis_bounds": [None, None],
                  **({"xAxisLabelInterval": spec["x_step"]} if spec.get("x_step") else {}),  # this chart passes it on as the tick step
                  **({"orderby": [order], "order_desc": False} if order else {}),
                  **({"series": spec["series"]} if series else {})}
        query = {"columns": [spec["entity"], *series], "metrics": [spec["x_metric"], spec["y_metric"], spec["size_metric"]],
                 "row_limit": spec.get("row_limit", 100), "extras": extras, **({"orderby": [[order, True]]} if order else {})}
    elif spec["viz"] == "gauge":
        # 0–100 with the P25 / P75 bands coloured from the colour scheme (1-indexed: 3 green, 15 grey, 6 red).
        params = {**base, "metric": spec["metric"], "groupby": [], "row_limit": 10, "min_val": 0, "max_val": 100,
                  "intervals": spec.get("intervals", "25,75,100"), "interval_color_indices": spec.get("interval_colors", "3,15,6"),
                  "color_scheme": "supersetColors", "number_format": ",.0f", "value_formatter": spec.get("value_formatter", "{value}%"), "font_size": 13, "split_number": 4,
                  "show_pointer": True, "show_progress": False, "show_axis_tick": True, "show_split_line": True,
                  "overlap": True, "round_cap": False, "animation": False, "start_angle": 205, "end_angle": -25}
        query = {"columns": [], "metrics": [spec["metric"]], "row_limit": 10, "extras": extras}
    elif spec["viz"] == "heatmap":
        # x = columns, y = rows (sorted descending: ECharts puts the first row label at the bottom).
        # "normalize": colour by rank within each column ("x") or row ("y") instead of by value.
        params = {**base, "x_axis": spec["x"], "groupby": spec["y"], "metric": spec["metric"], "row_limit": 10000,
                  "linear_color_scheme": spec.get("scheme", "schemeYlGnBu"), "normalize_across": spec.get("normalize", "heatmap"),
                  "normalized": "normalize" in spec,
                  "show_values": True, "show_legend": spec.get("legend", True), "legend_type": "continuous", "show_percentage": False,
                  "y_axis_format": fmt, "sort_x_axis": "alpha_asc", "sort_y_axis": "alpha_desc",
                  "xscale_interval": 1, "yscale_interval": 1, "left_margin": 10, "bottom_margin": 15,
                  "border_width": 1, "border_color": {"r": 255, "g": 255, "b": 255, "a": 1}, "value_bounds": spec.get("value_bounds", [None, None]),
                  "x_axis_label_rotation": spec.get("rotate", 0)}
        query = {"columns": [spec["x"], spec["y"]], "metrics": [spec["metric"]], "row_limit": 10000,
                 "orderby": [[spec["x"], True], [spec["y"], False]], "extras": extras}
    elif spec["viz"] == "funnel":
        params = {**base, "groupby": [spec["x"]], "metric": spec["metric"], "sort_by_metric": True, "show_legend": False,
                  "label_type": "key_value_percent", "number_format": ",d", "row_limit": 10}
        query = {"columns": [spec["x"]], "metrics": [spec["metric"]], "orderby": [[spec["metric"], False]], "extras": extras}
    else:  # bar / hbar / line with a categorical axis
        metrics = spec.get("metrics") or [spec["metric"]]
        horizontal = spec["viz"] == "hbar"
        sort_metric = not spec.get("sort_x")
        params = {**base, "x_axis": spec["x"], "metrics": metrics, "groupby": spec.get("groupby", []),
                  "orientation": "horizontal" if horizontal else "vertical", "row_limit": spec.get("limit", 1000),
                  "show_legend": spec.get("legend", bool(spec.get("groupby")) or len(metrics) > 1), "legendOrientation": "top",
                  "legendType": spec.get("legend_type", "scroll"), "rich_tooltip": True,
                  "stack": spec.get("stack"), "show_value": spec.get("show_value", spec.get("stack") is None),
                  "x_axis_sort": metrics[0]["label"] if sort_metric and not spec.get("groupby") else spec["x"],
                  # Horizontal bars draw bottom-up: ascending puts the largest on top.
                  "x_axis_sort_asc": horizontal if sort_metric and not spec.get("groupby") else not horizontal,
                  # "sort_sum": with coloured groups, order the categories by their total instead of by name.
                  **({"x_axis_sort": "sum", "x_axis_sort_asc": horizontal} if spec.get("sort_sum") else {}),
                  **({"xAxisLabelInterval": "0"} if spec.get("all_labels") else {}),
                  "sort_series_type": "name", "sort_series_ascending": True,
                  "y_axis_format": fmt, "truncateXAxis": True, "x_axis_title": spec.get("x_title", ""), "y_axis_title": "", "x_axis_title_margin": 30 if spec.get("x_title") else 0,
                  "zoomable": False, "minorTicks": False, "markerEnabled": spec.get("markers", True), "markerSize": 7,
                  "xAxisLabelRotation": spec.get("rotate", 0),
                  "y_axis_bounds": spec.get("bounds", [None, None]), "truncateYAxis": spec.get("truncate_y", False),
                  **({"legendMargin": spec["legend_margin"]} if spec.get("legend_margin") else {})}
        if spec.get("baseline") and spec["baseline"][0] is not None:  # a dashed reference line: (value, name)
            value, name = spec["baseline"]
            params["annotation_layers"] = [{
                "annotationType": "FORMULA", "name": name, "value": str(value), "style": "dashed", "width": 2, "color": "#8c8c8c", "opacity": "",
                "show": True, "showLabel": False, "showMarkers": False, "hideLine": False, "sourceType": "", "overrides": {}, "titleColumn": "",
                "descriptionColumns": [], "timeColumn": "", "intervalEndColumn": ""}]
        query = {"columns": [spec["x"], *spec.get("groupby", [])], "metrics": metrics, "row_limit": spec.get("limit", 1000),
                 "orderby": [[metrics[0], False]] if sort_metric else [[spec["x"], True]], "extras": extras}
        if spec.get("limit"):
            query["series_limit"] = spec["limit"]
            query["series_limit_metric"] = metrics[0]
            params["limit"] = spec["limit"]
            params["timeseries_limit_metric"] = metrics[0]
    # Scenario charts take their scope from the dashboard filters; the saved
    # query context (used by the data API check) carries the default scenario.
    query["filters"] = scenario_filters(spec)
    return params, query


def scenario_filters(spec: dict) -> list[dict]:
    """The filters the chart's dashboard sends when it opens on its default values.

    A filter with "charts" goes to those charts even when their dataset lacks the column (the
    live datasets read range filters inside their SQL); otherwise to charts whose dataset has it.
    """
    out = []
    for entry in NATIVE_FILTERS.get(spec.get("scenario"), []) if spec.get("scenario") else []:
        if not isinstance(entry, dict) or filter_default(entry) is None:
            continue
        if not (spec["key"] in entry["charts"] if entry.get("charts") else has_column(spec["dataset"], entry["column"])):
            continue
        if entry.get("type") == "range":
            out += range_filters(entry["column"], *range_default(entry))
        else:
            out.append({"col": entry["column"], "op": "IN", "val": [filter_default(entry)]})
    return out


def position_json(rows: list[list[Any]], specs: dict[int, dict], markdown: str, tabs: list[dict] | None = None,
                  md_height: int = 27) -> dict:
    """Grid layout: rows of charts (ids), "md" / "md:<key>" texts, then optional tabs of rows.

    A tab may carry its own "markdown" (its "md" text), "md_height" (grid units of that text) and "tabs" (nested),
    as in the combined dashboard.
    """
    layout: dict[str, Any] = {
        "DASHBOARD_VERSION_KEY": "v2",
        "ROOT_ID": {"type": "ROOT", "id": "ROOT_ID", "children": ["GRID_ID"]},
        "GRID_ID": {"type": "GRID", "id": "GRID_ID", "children": [], "parents": ["ROOT_ID"]},
    }
    heights = {"kpi": 22, "table": 80, "bubble": 90, "funnel": 50, "bar": 60, "hbar": 55, "line": 60, "map": 100, "card": 34,
               "gauge": 48, "heatmap": 100}

    def add_rows(parent: str, parents: list[str], items: list[list[Any]], prefix: str, markdown: str, md_height: int) -> None:
        for r_index, row in enumerate(items):
            row_id = f"ROW-{prefix}{r_index}"
            layout[parent]["children"].append(row_id)
            layout[row_id] = {"type": "ROW", "id": row_id, "children": [], "parents": parents,
                              "meta": {"background": "BACKGROUND_TRANSPARENT"}}
            width = 12 // len(row)  # unless the chart sets its own "width"
            for item in row:
                if isinstance(item, str):
                    cid = f"MARKDOWN-{prefix}{r_index}"
                    code = markdown if item == "md" else DASHBOARD_TEXTS[item.split(":", 1)[1]]
                    layout[cid] = {"type": "MARKDOWN", "id": cid, "children": [], "parents": [*parents, row_id],
                                   "meta": {"width": 12, "height": md_height if item == "md" else TEXT_HEIGHTS.get(item[3:], 14), "code": code}}
                else:
                    cid = f"CHART-{item}"
                    spec = specs[item]
                    layout[cid] = {"type": "CHART", "id": cid, "children": [], "parents": [*parents, row_id],
                                   "meta": {"chartId": item, "width": spec.get("width", width),
                                            "height": spec.get("height", heights[spec["viz"]]), "sliceName": spec["name"]}}
                layout[row_id]["children"].append(cid)

    def add_tabs(parent: str, parents: list[str], items: list[dict], tabs_id: str, prefix: str, markdown: str) -> None:
        layout[parent]["children"].append(tabs_id)
        layout[tabs_id] = {"type": "TABS", "id": tabs_id, "children": [], "parents": parents}
        for t_index, tab in enumerate(items):
            tab_id = f"TAB-{prefix}{t_index}"
            layout[tabs_id]["children"].append(tab_id)
            layout[tab_id] = {"type": "TAB", "id": tab_id, "children": [], "parents": [*parents, tabs_id],
                              "meta": {"text": tab["title"], "defaultText": "Tab title", "placeholder": "Tab title"}}
            inside = [*parents, tabs_id, tab_id]
            add_rows(tab_id, inside, tab["rows"], f"{prefix}{t_index}-", tab.get("markdown", markdown), tab.get("md_height", md_height))
            if tab.get("tabs"):
                add_tabs(tab_id, inside, tab["tabs"], f"TABS-IN-{prefix}{t_index}", f"{prefix}{t_index}-", tab.get("markdown", markdown))

    add_rows("GRID_ID", ["ROOT_ID", "GRID_ID"], rows, "", markdown, md_height)
    if tabs:
        add_tabs("GRID_ID", ["ROOT_ID", "GRID_ID"], tabs, "TABS-0", "", markdown)
    return layout


def native_filters(slug: str, dataset_ids: dict[str, int], chart_ids: list[int], dataset_of_chart: dict[int, str],
                   chart_ids_by_key: dict[str, int]) -> list[dict]:
    """Select filters (multi-select optional, or with "default" a required single choice) and range filters.

    A filter applies to the charts whose dataset has its column, or to the listed "charts";
    "parent" narrows the options to the parent's choice. A range filter shows a slider and two
    number boxes (or one box with "single"); it offers the min–max of its target column.
    """

    def filter_id(column: str) -> str:
        return f"NATIVE_FILTER-{uuid.uuid5(uuid.NAMESPACE_URL, slug + column).hex[:10]}"

    configs = []
    for entry in NATIVE_FILTERS.get(slug, []):
        f = entry if isinstance(entry, dict) else {"label": entry[0], "column": entry[1]}
        column, default = f["column"], filter_default(f)
        # "key": a second filter on the same column (another tab) needs its own id.
        target = f.get("dataset") or next(
            name for name in dataset_ids if any(dataset_of_chart[c] == name for c in chart_ids) and has_column(name, column))
        in_scope = ([chart_ids_by_key[k] for k in f["charts"]] if f.get("charts")
                    else [c for c in chart_ids if has_column(dataset_of_chart[c], column)])
        config = {
            "id": filter_id(f.get("key", column)), "name": f["label"], "type": "NATIVE_FILTER",
            "targets": [{"datasetId": dataset_ids[target], "column": {"name": column}}],
            "cascadeParentIds": [filter_id(p) for p in ([f["parent"]] if isinstance(f.get("parent"), str) else f.get("parent", []))],
            "scope": {"rootPath": ["ROOT_ID"], "excluded": [c for c in chart_ids if c not in in_scope]}, "chartsInScope": in_scope,
            "description": f.get("help", ""),
        }
        if f.get("type") == "range":
            bounds_ = range_default(f)
            single = {"min": 0, "exact": 1, "max": 2}.get(f.get("single"))
            label = ("" if bounds_ is None else f"x = {bounds_[0]}" if single == 1 else f"x ≥ {bounds_[0]}" if single == 0
                     else f"x ≤ {bounds_[1]}" if single == 2 else f"{bounds_[0]} ≤ x ≤ {bounds_[1]}")
            config.update({
                "filterType": "filter_range",
                "controlValues": {"enableEmptyFilter": False, "rangeDisplayMode": "slider-and-input",
                                  **({"enableSingleValue": single} if single is not None else {})},
                "defaultDataMask": ({"filterState": {"value": list(bounds_), "label": label},
                                     "extraFormData": {"filters": range_filters(column, *bounds_)}} if bounds_
                                    else {"filterState": {}, "extraFormData": {}}),
            })
        else:
            config.update({
                "filterType": "filter_select",
                "controlValues": {"multiSelect": not default, "enableEmptyFilter": bool(default), "defaultToFirstItem": False,
                                  "searchAllOptions": True, "inverseSelection": False},
                "defaultDataMask": ({"filterState": {"value": [default], "label": default},
                                     "extraFormData": {"filters": [{"col": column, "op": "IN", "val": [default]}]}} if default
                                    else {"filterState": {}, "extraFormData": {}}),
            })
        configs.append(config)
    return configs


def cross_filter_metadata(chart_ids: list[int], links: dict[int, list[int]]) -> dict:
    """Dashboard cross-filtering: a click on a source chart filters only its listed targets.

    Every other chart gets an empty scope, so a click on it filters nothing.
    """

    def scope(in_scope: list[int]) -> dict:
        return {"scope": {"rootPath": ["ROOT_ID"], "excluded": [c for c in chart_ids if c not in in_scope]}, "chartsInScope": in_scope}

    return {"cross_filters_enabled": True, "global_chart_configuration": scope([]),
            "chart_configuration": {str(c): {"id": c, "crossFilters": scope(links.get(c, []))} for c in chart_ids}}


def trino_rows(sql: str) -> list[tuple]:
    import trino

    cursor = trino.dbapi.connect(host="localhost", port=8090, user="dashboard", catalog="iceberg").cursor()
    cursor.execute(sql)
    return cursor.fetchall()


# ----------------------------------------------------------------- SQL Lab saved queries
# Ready-made queries on the lakehouse for SQL Lab (Saved queries): the buyer's own conditions in a
# small "dieu_kien" block at the top, and Iceberg's own features (time travel, snapshots, files).
# Values that depend on the data (first snapshot, an example listing) are looked up at provisioning.
SAVED_PREFIX = "TLCN · "


def saved_queries() -> list[dict[str, str]]:
    from datetime import timedelta

    snapshot_id, committed_at = trino_rows(f"""SELECT snapshot_id, committed_at FROM {S}."listing_observation$snapshots"
        ORDER BY committed_at LIMIT 1""")[0]
    moment = (committed_at.astimezone(timezone.utc) + timedelta(seconds=1)).strftime("%Y-%m-%d %H:%M:%S")
    listing = trino_rows(f"SELECT source_id FROM {G}.fact_listing_price_change GROUP BY 1 ORDER BY COUNT(*) DESC, 1 LIMIT 1")[0][0]
    joins = f"""FROM {G}.fact_listing f
JOIN {G}.dim_location l ON l.location_key = f.location_key
JOIN {G}.dim_property_category c ON c.property_category_key = f.property_category_key"""
    near = " AND ".join(f"(b.co_{k} OR NOT x.co_{k})" for k in KIND_ORDER)
    better = " OR ".join(f"(b.co_{k} AND NOT x.co_{k})" for k in KIND_ORDER)
    return [
        {"label": "1. Với ngân sách của tôi, quận nào được rộng nhất?",
         "description": "BQ1 bằng SQL: đổi tỉnh, loại hình, khoảng giá ở khối dieu_kien rồi bấm Run.",
         "sql": f"""-- Đổi điều kiện ở khối dieu_kien rồi bấm Run (Ctrl+Enter).
WITH dieu_kien AS (
    SELECT '{HCM}' AS tinh, '{HOUSE}' AS loai_hinh, 3e0 AS gia_tu_ty, 5e0 AS gia_den_ty
)
SELECT l.district_name AS quan,
       COUNT(*) AS so_tin,
       ROUND(approx_percentile(f.area, 0.5)) AS dien_tich_trung_vi_m2,
       ROUND(approx_percentile(f.price_per_m2, 0.5) / 1e6, 1) AS gia_m2_trung_vi_trieu
{joins}
CROSS JOIN dieu_kien d
WHERE f.is_dup_representative AND f.area > 0 AND l.district_name <> 'Unknown'
  AND l.province_name = d.tinh AND c.category_label = d.loai_hinh
  AND f.price BETWEEN d.gia_tu_ty * 1e9 AND d.gia_den_ty * 1e9
GROUP BY l.district_name
HAVING COUNT(*) >= {MIN_GROUP}
ORDER BY dien_tich_trung_vi_m2 DESC"""},
        {"label": "2. Căn tôi đang xem rao cao hay thấp so với căn tương đồng?",
         "description": "BQ2 bằng SQL (như tab Công cụ): nhập diện tích, giá, quận, loại hình ở khối can_xem.",
         "sql": f"""-- Nhập căn đang xem ở khối can_xem rồi bấm Run. Nhóm tương đồng: cùng quận, cùng loại hình, diện tích ±20%.
WITH can_xem AS (
    SELECT 60e0 AS dien_tich_m2, 6e0 AS gia_ty, '{HCM}' AS tinh, 'Quận Gò Vấp' AS quan, '{HOUSE}' AS loai_hinh
),
nhom AS (
    SELECT f.price_per_m2 / 1e6 AS gia_m2_tr
    {joins.replace(chr(10), chr(10) + '    ')}
    CROSS JOIN can_xem x
    WHERE f.is_dup_representative AND f.price_per_m2 > 0
      AND l.province_name = x.tinh AND l.district_name = x.quan AND c.category_label = x.loai_hinh
      AND f.area BETWEEN x.dien_tich_m2 * 0.8 AND x.dien_tich_m2 * 1.2
)
SELECT COUNT(*) AS so_can_tuong_dong,
       ROUND(approx_percentile(n.gia_m2_tr, 0.25), 1) AS p25_trieu_m2,
       ROUND(approx_percentile(n.gia_m2_tr, 0.5), 1) AS median_trieu_m2,
       ROUND(approx_percentile(n.gia_m2_tr, 0.75), 1) AS p75_trieu_m2,
       ROUND(MAX(x.gia_ty) * 1e3 / MAX(x.dien_tich_m2), 1) AS can_xem_trieu_m2,
       ROUND(AVG(CASE WHEN n.gia_m2_tr < x.gia_ty * 1e3 / x.dien_tich_m2 THEN 1e0 ELSE 0e0 END) * 100) AS pct_can_re_hon
FROM nhom n CROSS JOIN can_xem x"""},
        {"label": "3. Căn đáng xem quanh nơi làm/học (BQ3 tính lại bằng SQL)",
         "description": "BQ3 bằng SQL: tin không bị căn nào vừa rẻ hơn, rộng hơn, gần hơn, gần nhiều tiện ích hơn trong điều kiện đã nhập.",
         "sql": f"""-- Đổi nơi làm/học, loại hình, khoảng giá, diện tích, km tối đa ở khối dieu_kien.
WITH dieu_kien AS (
    SELECT '{BQ3_DEFAULT["noi_den"]}' AS noi_den, '{HOUSE}' AS loai_hinh, 3e0 AS gia_tu_ty, 5e0 AS gia_den_ty,
           50e0 AS dt_tu, 80e0 AS dt_den, 15e0 AS km_toi_da
),
sel AS (
    SELECT r.source_id, r.district_name, r.price, r.area, r.road_km, {", ".join(f"COALESCE(a.gan_{k}, false) AS co_{k}" for k in KIND_ORDER)}
    FROM {G}.fact_listing_commute r
    JOIN {G}.fact_listing_amenity a ON a.source_id = r.source_id AND a.is_covered
    JOIN {G}.dim_property_category c ON c.property_category_key = r.property_category_key
    CROSS JOIN dieu_kien d
    WHERE r.destination_name = d.noi_den AND c.category_label = d.loai_hinh AND r.road_km IS NOT NULL
      AND r.price BETWEEN d.gia_tu_ty * 1e9 AND d.gia_den_ty * 1e9 AND r.area BETWEEN d.dt_tu AND d.dt_den AND r.road_km <= d.km_toi_da
)
SELECT x.district_name AS quan, ROUND(x.road_km, 1) AS km_duong_bo, x.price / 1e9 AS gia_ty, x.area AS dien_tich_m2,
       {", ".join(f"x.co_{k} AS gan_{k}" for k in KIND_ORDER)}, f.title, f.ad_url
FROM sel x JOIN {G}.fact_listing f ON f.source_id = x.source_id
WHERE NOT EXISTS (
    SELECT 1 FROM sel b
    WHERE b.price <= x.price AND b.area >= x.area AND b.road_km <= x.road_km AND {near}
      AND (b.price < x.price OR b.area > x.area OR b.road_km < x.road_km OR {better}))
ORDER BY x.road_km, x.price"""},
        {"label": "4. Lịch sử giá của một tin",
         "description": "Mỗi lần tin đổi giá giữa các batch crawl (Gold fact_listing_price_change). Đổi source_id để xem tin khác.",
         "sql": f"""-- Đổi source_id để xem tin khác (ví dụ: tin đổi giá nhiều lần nhất).
SELECT p.version_number AS lan, CAST(p.changed_at AS date) AS ngay, p.previous_price / 1e9 AS gia_truoc_ty, p.new_price / 1e9 AS gia_sau_ty,
       ROUND(p.price_change_pct * 100, 1) AS thay_doi_pct, p.direction AS chieu, f.title
FROM {G}.fact_listing_price_change p
JOIN {G}.fact_listing f ON f.source_id = p.source_id
WHERE p.source_id = '{listing}'
ORDER BY p.version_number"""},
        {"label": "5. Iceberg time travel: bảng Silver lúc ghi lần đầu so với hiện tại",
         "description": "FOR VERSION AS OF đọc lại đúng một snapshot cũ; FOR TIMESTAMP AS OF đọc bảng như tại một thời điểm.",
         "sql": f"""-- Iceberg giữ các snapshot cũ: đọc lại bảng như lần ghi đầu tiên mà không cần bản sao.
SELECT 'Hiện tại' AS phien_ban, COUNT(*) AS so_dong, COUNT(DISTINCT batch_id) AS so_batch, MAX(snapshot_date) AS ngay_crawl_moi_nhat
FROM {S}.listing_observation
UNION ALL
SELECT 'Snapshot đầu tiên (VERSION AS OF)', COUNT(*), COUNT(DISTINCT batch_id), MAX(snapshot_date)
FROM {S}.listing_observation FOR VERSION AS OF {snapshot_id}
UNION ALL
SELECT 'Lúc {moment} UTC (TIMESTAMP AS OF)', COUNT(*), COUNT(DISTINCT batch_id), MAX(snapshot_date)
FROM {S}.listing_observation FOR TIMESTAMP AS OF TIMESTAMP '{moment} UTC'"""},
        {"label": "6. Lịch sử ghi của bảng Iceberg ($snapshots)",
         "description": "Mỗi lần pipeline ghi bảng tạo một snapshot: thời điểm, thao tác, số dòng.",
         "sql": f"""SELECT committed_at, snapshot_id, parent_id, operation,
       summary['added-records'] AS dong_ghi, summary['total-records'] AS tong_dong
FROM {S}."listing_observation$snapshots"
ORDER BY committed_at"""},
        {"label": "7. File Parquet của bảng Gold ($files)",
         "description": "Bảng Gold fact_listing gồm bao nhiêu file Parquet trên MinIO, bao nhiêu dòng, dung lượng.",
         "sql": f"""SELECT file_format, COUNT(*) AS so_file, SUM(record_count) AS so_dong, ROUND(SUM(file_size_in_bytes) / 1e6, 1) AS dung_luong_mb
FROM {G}."fact_listing$files"
GROUP BY file_format"""},
    ]


def provision_saved_queries(api: "Superset", db_id: int) -> list[dict]:
    """Replace this script's saved queries (label prefix) and check that each runs on Trino."""
    existing = api.call("GET", "saved_query/?q=" + requests.utils.quote(json.dumps({"page_size": 100})))["result"]
    for query in existing:
        if query.get("label", "").startswith(SAVED_PREFIX):
            api.call("DELETE", f"saved_query/{query['id']}")
    results = []
    for query in saved_queries():
        rows = trino_rows(query["sql"])
        saved = api.call("POST", "saved_query/", json={"db_id": db_id, "schema": "gold", "label": SAVED_PREFIX + query["label"],
                                                        "description": query["description"], "sql": query["sql"]})
        results.append({"label": SAVED_PREFIX + query["label"], "id": saved.get("id"), "rows": len(rows), "sample": rows[:2],
                        "match": len(rows) > 0})
        print(f"{'OK ' if rows else 'ERR'} saved query {query['label'][:50]} rows={len(rows)}")
    return results


def main() -> None:
    from src.dashboard.insights import compute_insights

    api = Superset()
    existing_db = api.find("database", "database_name", DB_NAME)
    db_id = existing_db[0]["id"] if existing_db else api.call("POST", "database/", json={
        "database_name": DB_NAME, "sqlalchemy_uri": DB_URI, "expose_in_sqllab": True,
        "allow_run_async": False, "extra": json.dumps({"allows_virtual_table_explore": True})})["id"]

    # Remove objects owned by this script so reruns start clean.
    for dash in [*DASHBOARDS, COMBINED]:
        for found in api.find("dashboard", "slug", dash["slug"]):
            api.call("DELETE", f"dashboard/{found['id']}")
    owned = api.call("GET", "dataset/?q=" + requests.utils.quote(json.dumps(
        {"filters": [{"col": "table_name", "opr": "sw", "value": PREFIX}], "page_size": 100})))["result"]
    for dataset in owned:
        charts = api.call("GET", f"dataset/{dataset['id']}/related_objects").get("charts", {}).get("result", [])
        for chart in charts:
            api.call("DELETE", f"chart/{chart['id']}")
        api.call("DELETE", f"dataset/{dataset['id']}")
    dataset_ids: dict[str, int] = {}
    for name, sql in DATASETS.items():
        dataset_ids[name] = api.call("POST", "dataset/", json={
            "database": db_id, "schema": "gold", "table_name": PREFIX + name, "sql": " ".join(sql.split())})["id"]
        api.call("PUT", f"dataset/{dataset_ids[name]}/refresh")
        columns = api.call("GET", f"dataset/{dataset_ids[name]}")["result"]["columns"]
        DATASET_COLUMNS[name] = {c["column_name"] for c in columns}
        # The PUT replaces the column list, so every column is sent back.
        if any(c["column_name"] in COLUMN_LABELS for c in columns):
            keep = ("id", "column_name", "type", "is_dttm", "filterable", "groupby", "expression", "description", "python_date_format")
            api.call("PUT", f"dataset/{dataset_ids[name]}", json={"columns": [
                {**{k: c[k] for k in keep if k in c}, "verbose_name": COLUMN_LABELS.get(c["column_name"], c.get("verbose_name"))}
                for c in columns]})

    top = [r[0] for r in trino_rows(f"SELECT province_name FROM {G}.agg_market_overview WHERE province_name <> 'Không rõ' "
                                    "GROUP BY 1 ORDER BY SUM(n_listings) DESC LIMIT 6")]
    insights = compute_insights(trino_rows)
    titles = {key: title for found in insights.values() for key, title in found.get("titles", {}).items()}

    chart_ids: dict[str, int] = {}
    specs_by_id: dict[int, dict] = {}
    checks = []
    for spec in CHARTS:
        if spec.get("title_from_insights") and spec["key"] in titles:
            spec["name"] = titles[spec["key"]]
        if spec.get("top_provinces"):
            spec["where"] = (spec.get("where", "1=1") + " AND province_name IN (" + ", ".join(f"'{p}'" for p in top) + ")")
        ds_id = dataset_ids[spec["dataset"]]
        params, query = chart_params(spec, ds_id)
        context = {"datasource": {"id": ds_id, "type": "table"}, "force": True, "queries": [query],
                   "form_data": params, "result_format": "json", "result_type": "full"}
        cid = api.call("POST", "chart/", json={
            "slice_name": spec["name"], "description": spec.get("desc", ""), "viz_type": params["viz_type"], "datasource_id": ds_id, "datasource_type": "table",
            "params": json.dumps(params), "query_context": json.dumps(context)})["id"]
        chart_ids[spec["key"]], specs_by_id[cid] = cid, spec
        # POST the saved context, as a dashboard does: its first query carries the filters the Jinja datasets read.
        result = api.call("POST", "chart/data", json=context)["result"][0]
        entry = {"chart": spec["name"], "chart_id": cid, "viz": params["viz_type"], "status": result.get("status"),
                 "rows": result.get("rowcount"), "error": result.get("error")}
        data = result.get("data") or []
        if spec.get("check_sql") or spec.get("check_py"):
            # check_sql: independent SQL on Trino; check_py: Gold's own Python rule on the same rows.
            expected = float(trino_rows(spec["check_sql"])[0][0]) if spec.get("check_sql") else float(spec["check_py"]())
            actual = float(max(r[spec["metric"]["label"]] for r in data)) if spec.get("check_first_row") else float(list(data[0].values())[0]) if data else None
            entry.update(expected=expected, actual=actual, check="sql" if spec.get("check_sql") else "python",
                         match=actual is not None and abs(actual - expected) < 1e-6)
        else:
            entry["match"] = result.get("status") == "success" and len(data) > 0
        entry["sample"] = data[:3]
        checks.append(entry)
        print(f"{'OK ' if entry['match'] else 'ERR'} {spec['key']:18s} rows={entry['rows']}")

    dataset_of_chart = {chart_ids[s["key"]]: s["dataset"] for s in CHARTS}
    dashboards = []
    parts: dict[str, dict] = {}  # per page: layout, chart ids, filters and cross-filter links, reused by the combined dashboard
    home: dict[int, int] = {}  # chart id -> its page's dashboard id
    for dash in DASHBOARDS:
        def to_ids(items: list[list[str]]) -> list[list[Any]]:
            return [[item if item.startswith("md") else chart_ids[item] for item in row] for row in items]

        rows = to_ids(dash["rows"])
        tabs = [{"title": tab["title"], "rows": to_ids(tab["rows"])} for tab in dash.get("tabs", [])]
        ids = [cid for part in [rows, *[t["rows"] for t in tabs]] for row in part for cid in row if not isinstance(cid, str)]
        links = {chart_ids[source]: [chart_ids[k] for k in targets] for source, targets in dash.get("cross_filters", {}).items()}
        metadata = {"native_filter_configuration": native_filters(dash["slug"], dataset_ids, ids, dataset_of_chart, chart_ids),
                    "color_scheme": "supersetColors", "label_colors": LABEL_COLORS, "refresh_frequency": 0,
                    **cross_filter_metadata(ids, links)}
        dash_id = api.call("POST", "dashboard/", json={
            "dashboard_title": dash["title"], "slug": dash["slug"], "published": True,
            "position_json": json.dumps(position_json(rows, specs_by_id, insights[dash["slug"]]["markdown"], tabs, dash.get("md_height", 27))),
            "json_metadata": json.dumps(metadata)})["id"]
        home.update({cid: dash_id for cid in ids})
        parts[dash["slug"]] = {"rows": rows, "tabs": tabs, "ids": ids, "links": links,
                               "md_height": dash.get("tab_md_height", 20),
                               "filters": metadata["native_filter_configuration"]}
        filters = metadata["native_filter_configuration"]
        dashboards.append({"title": dash["title"], "url": f"{BASE}/superset/dashboard/{dash['slug']}/", "charts": len(ids),
                           "tabs": [t["title"] for t in tabs],
                           "filters": {"select": sum(f["filterType"] == "filter_select" for f in filters),
                                       "range": sum(f["filterType"] == "filter_range" for f in filters)},
                           "cross_filter_sources": len(dash.get("cross_filters", {})),
                           "insights": insights[dash["slug"]]["facts"]})
        print(f"dashboard {dash['slug']}: {len(ids)} charts")

    # Combined dashboard: one top tab per page; each page's filters and cross-filters keep their own charts in scope,
    # so a filter shows (and acts) only on its page's tab.
    sections = [{"title": label, "markdown": insights[slug]["body"], "md_height": parts[slug]["md_height"], "rows": parts[slug]["rows"], "tabs": parts[slug]["tabs"]}
                for slug, label in COMBINED["tabs"]]
    all_ids = [cid for slug, _ in COMBINED["tabs"] for cid in parts[slug]["ids"]]
    combined_filters = [{**f, "scope": {"rootPath": ["ROOT_ID"], "excluded": [c for c in all_ids if c not in f["chartsInScope"]]}}
                        for slug, _ in COMBINED["tabs"] for f in parts[slug]["filters"]]
    metadata = {"native_filter_configuration": combined_filters,
                "color_scheme": "supersetColors", "label_colors": LABEL_COLORS, "refresh_frequency": 0,
                **cross_filter_metadata(all_ids, {k: v for slug, _ in COMBINED["tabs"] for k, v in parts[slug]["links"].items()})}
    combined_id = api.call("POST", "dashboard/", json={
        "dashboard_title": COMBINED["title"], "slug": COMBINED["slug"], "published": True,
        "position_json": json.dumps(position_json([["md"]], specs_by_id, combined_header(), sections, md_height=8)),
        "json_metadata": json.dumps(metadata)})["id"]
    for cid, dash_id in home.items():  # a chart sits on its own page and, if its page is a tab there, on the combined one
        api.call("PUT", f"chart/{cid}", json={"dashboards": [dash_id, combined_id] if cid in all_ids else [dash_id]})
    dashboards.append({"title": COMBINED["title"], "url": f"{BASE}/superset/dashboard/{COMBINED['slug']}/", "charts": len(all_ids),
                       "tabs": [label for _, label in COMBINED["tabs"]],
                       "filters": {"select": sum(f["filterType"] == "filter_select" for f in combined_filters),
                                   "range": sum(f["filterType"] == "filter_range" for f in combined_filters)},
                       "cross_filter_sources": sum(len(parts[slug]["links"]) for slug, _ in COMBINED["tabs"])})
    print(f"dashboard {COMBINED['slug']}: {len(all_ids)} charts in {len(sections)} tabs")

    saved = provision_saved_queries(api, db_id)
    summary = {
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "superset": BASE, "database": DB_NAME, "datasets": {k: PREFIX + k for k in DATASETS},
        # Datasets that read the dashboard filters inside their SQL (Superset Jinja get_filters / filter_values).
        "live_datasets": sorted(k for k, sql in DATASETS.items() if "get_filters(" in sql or "filter_values(" in sql),
        "dashboards": dashboards, "chart_checks": checks, "saved_queries": saved,
        "status": "PASS" if all(c["match"] for c in checks) and all(q["match"] for q in saved) else "FAIL",
    }
    out = PROJECT_ROOT / "docs/validation/superset_dashboard_check.json"
    out.write_text(json.dumps(summary, ensure_ascii=False, indent=2, default=str) + "\n", encoding="utf-8")
    print("status", summary["status"])
    if summary["status"] != "PASS":
        sys.exit(1)


if __name__ == "__main__":
    main()
