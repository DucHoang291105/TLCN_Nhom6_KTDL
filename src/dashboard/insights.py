"""Findings shown on the dashboards, computed from Gold on every run.

Nothing here is typed by hand: each finding is filled from a Trino query, so
it changes when the data changes. A finding becomes the *title* of the chart
that shows it (``titles``); the page header keeps only the question and one
line on scope. ``compute_insights(run)`` takes a function that executes SQL
and returns rows.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any, Callable

ROOT = Path(__file__).resolve().parents[2]
G = "iceberg.gold"
S = "iceberg.silver"
HCM = "Hồ Chí Minh"


def vn(value: float | None, digits: int = 0) -> str:
    if value is None:
        return "chưa có dữ liệu"
    text = f"{value:,.{digits}f}"
    return text.replace(",", "X").replace(".", ",").replace("X", ".")


def pct(value: float, digits: int = 0) -> str:
    if value is None:
        return "chưa có dữ liệu"
    return vn(value * 100, digits) + "%"


def signed(value: float) -> str:
    return ("+" if value >= 0 else "−") + pct(abs(value))


def header(question: str, scope: str) -> str:
    """Markdown header: the question and one short line on scope.

    The finding card and the charts follow the filters; charts marked
    "(Cố định)" or "(Tất cả …)" compare fixed groups, which the header says.
    """

    newline = chr(10)
    note = ("Thẻ kết luận và các biểu đồ đổi theo bộ lọc; biểu đồ ghi (Cố định), (Tất cả…) hoặc (Mọi…) thì không tự đổi theo bộ lọc đó. "
            "Chuột phải vào một cột, chấm hay ô: Drill to detail để xem các tin bên dưới, Drill by để xem theo quận hoặc cột khác.")
    return newline.join([f"### {question}", f"<small style='color:#6b6b6b'>{scope} {note}</small>", ""])


# The buyer's journey: every page links to the others, the page shown in bold.
JOURNEY = (("tlcn-tong-quan", "0 · Thị trường"), ("tlcn-bq1", "1 · Ngân sách → căn đáng xem"),
           ("tlcn-bq3", "2 · Gần nơi làm/học, tiện ích"), ("tlcn-bq2", "3 · Giá tin này đắt hay rẻ"),
           ("tlcn-bq4", "4 · Trả giá ngay hay chờ"), ("tlcn-chat-luong", "Độ tin cậy dữ liệu"), ("tlcn-loi-rao", "Phụ lục: lời rao"))


# One dashboard with every page above as a tab, in the order of JOURNEY.
COMBINED_SLUG = "tlcn-tong-hop"
PROBLEM = ("Bài toán: người mua có ngân sách và nơi làm/học cần lọc ra căn đáng đi xem, biết giá chào đắt hay rẻ "
           "và nên trả giá ngay hay chờ.")


def journey(slug: str) -> str:
    steps = [f"<b>{label}</b>" if key == slug else f"<a href='/superset/dashboard/{key}/'>{label}</a>" for key, label in JOURNEY]
    problem = "" if slug == "tlcn-bq4" else PROBLEM + " "  # BQ4 keeps its text to the minimum: the title already asks the question
    return (f"<small>{problem}Hành trình: " + " → ".join(steps[:5]) + " · " + " · ".join(steps[5:])
            + f" · <a href='/superset/dashboard/{COMBINED_SLUG}/'>Xem tất cả trong một dashboard</a></small>")


def combined_header() -> str:
    """Header of the combined dashboard: the problem, in one line (the tabs show the steps)."""

    return f"<small style='color:#6b6b6b'>{PROBLEM}</small>"


def evidence_titles(run: Callable[[str], list[tuple]]) -> dict[str, dict[str, str]]:
    """Titles of the evidence charts, queried from the dashboards' own datasets."""

    from src.dashboard.provision_superset import DATASETS

    def ds(name: str) -> str:
        return f"({DATASETS[name]}) t"

    titles: dict[str, dict[str, str]] = {}

    # overview: same distance ring, Hà Nội vs TP.HCM (fixed comparison chart)
    rings = run(f"""SELECT vanh_dai, approx_percentile(CASE WHEN thanh_pho = 'Hà Nội' THEN gia_m2_tr END, 0.5),
        approx_percentile(CASE WHEN thanh_pho = '{HCM}' THEN gia_m2_tr END, 0.5), COUNT_IF(thanh_pho = 'Hà Nội'), COUNT_IF(thanh_pho = '{HCM}')
        FROM {ds('city_compare')} WHERE vanh_dai <> '5. Trên 25 km' GROUP BY 1 ORDER BY 1""")
    both = [r for r in rings if r[3] >= 30 and r[4] >= 30]
    ring = next(r for r in both if r[0].startswith("2."))
    always = "Hà Nội đắt hơn ở mọi vành đai đủ dữ liệu" if all(r[1] > r[2] for r in both) else "không phải vành đai nào Hà Nội cũng đắt hơn"
    titles["tlcn-tong-quan"] = {"ov_compare": f"(Cố định) Cùng cách trung tâm 5–10 km: nhà phố Hà Nội {vn(ring[1])} tr/m², TP.HCM {vn(ring[2])} tr/m² "
                                              f"– gấp {vn(ring[1] / ring[2], 1)} lần; {always}"}

    # BQ3: road distance vs straight line, per named place (fixed check of the distance used)
    titles["tlcn-bq3"] = {}
    detour = run(f"""SELECT noi_den, APPROX_PERCENTILE(he_so_duong_vong, 0.5) FROM {ds('commute_detour')}
        WHERE he_so_duong_vong IS NOT NULL GROUP BY 1 ORDER BY 2""")
    if detour:
        titles["tlcn-bq3"]["bq3_detour_all"] = (f"(Cố định) Kiểm chứng: đường bộ dài hơn đường chim bay {vn(detour[0][1], 2)}–{vn(detour[-1][1], 2)} lần "
                                                "tùy nơi làm/học, nên BQ3 đo bằng đường bộ")
    # BQ3: share of listings near every amenity kind, by province (fixed check of the amenity flags)
    cover = run(f"SELECT province_name, AVG(du_ca_ba) FROM {ds('amenity_cover')} GROUP BY 1 ORDER BY 2 DESC")
    if cover:
        shares = ", ".join(f"{'TP.HCM' if name == HCM else name} {pct(share)}" for name, share in cover)
        titles["tlcn-bq3"]["bq3_cover"] = f"(Cố định) Kiểm chứng tiện ích OpenStreetMap: tin gần đủ chợ, trường, bệnh viện – {shares}"

    # data quality: label accuracy before/after the rule fix
    titles["tlcn-chat-luong"] = {"dq_g4": g4_title()}
    return titles


G4_FLAG_LABELS = (("legal", "pháp lý"), ("frontage", "mặt tiền"), ("car_access", "ô tô"), ("furnished", "nội thất"), ("elevator", "thang máy"))


def g4_title(validation: Path = ROOT / "docs/validation") -> str:
    """G4 chart title from the saved label metrics: test size, review status and how many positives each flag had."""

    def read(name: str) -> dict:
        path = validation / f"{name}.json"
        return json.loads(path.read_text(encoding="utf-8")) if path.exists() else {}

    test = (read("label_accuracy_rules_compare").get("parts") or {}).get("test") or {}
    before, after = test.get("before") or {}, test.get("after") or {}
    if not after.get("category_accuracy"):
        return ""
    labels = read("label_accuracy")
    rounds = labels.get("review_rounds") or {}
    if labels.get("status") == "COMPLETE":
        review = "nhãn đã qua 2 lượt rà soát"
    elif rounds:
        review = f"nhãn sơ bộ, mỗi tin 1 lượt rà soát (lượt 2: {rounds.get('review_2_rows', 0)}/{labels.get('sample_rows')} tin)"
    else:
        review = "nhãn sơ bộ"
    support = ", ".join(f"{label} {after[f'{flag}_support']}" for flag, label in sorted(
        G4_FLAG_LABELS, key=lambda item: after.get(f"{item[0]}_support") or 0) if after.get(f"{flag}_support") is not None)
    recalls = [after[f"{flag}_recall"] for flag, _ in G4_FLAG_LABELS if after.get(f"{flag}_recall") is not None]
    recall = pct(min(recalls)) if min(recalls) == max(recalls) else f"{pct(min(recalls))}–{pct(max(recalls))}"
    return (f"Tập test {test.get('rows')} tin, {review}: loại hình đúng {pct(before.get('category_accuracy'), 1)} → "
            f"{pct(after['category_accuracy'], 1)}; recall cờ {recall} nhưng ít ca dương tính ({support})")


def compute_insights(run: Callable[[str], list[tuple]]) -> dict[str, dict[str, Any]]:
    from src.dashboard.provision_superset import BQ1_DEFAULT, BQ2_DEFAULT, BQ3_DEFAULT, DATASETS, MIN_EXTREME, MIN_GROUP, REPRICE_ALL, near_label

    out: dict[str, dict[str, Any]] = {}
    house_join = f"""FROM {G}.fact_listing f JOIN {G}.dim_location d ON d.location_key = f.location_key
        JOIN {G}.dim_property_category c ON c.property_category_key = f.property_category_key
        WHERE f.is_dup_representative AND f.price_per_m2 > 0 AND c.model_category = 'nha_pho'"""

    # ---------------------------------------------------------------- overview
    total, hcm = run(f"SELECT SUM(n_listings), SUM(CASE WHEN province_name = '{HCM}' THEN n_listings ELSE 0 END) FROM {G}.agg_market_overview")[0]
    latest = run(f"""SELECT MAX(l.last_seen_date) FROM {G}.fact_listing_lifecycle l
        JOIN {G}.agg_dq_kpi k ON k.source = l.source WHERE k.source_type <> 'historical'""")[0][0]
    ring = dict(run(f"""SELECT CASE WHEN f.distance_to_center_km < 5 THEN 'center' WHEN f.distance_to_center_km >= 15 THEN 'outer' END,
        approx_percentile(f.price_per_m2, 0.5) / 1e6 {house_join} AND d.province_name = '{HCM}' AND f.distance_to_center_km IS NOT NULL
        GROUP BY 1"""))

    def red_districts(province: str) -> tuple[list[str], float]:
        rows = run(f"""SELECT d.district_name, AVG(CASE WHEN f.price_per_m2 >= 200e6 THEN 1e0 ELSE 0e0 END), COUNT(*)
            {house_join} AND d.province_name = '{province}' AND d.district_name IS NOT NULL AND d.district_name <> 'Unknown'
            AND EXISTS (SELECT 1 FROM {S}.listing_location ll WHERE ll.source_id = f.source_id AND ll.lat IS NOT NULL)
            GROUP BY 1 HAVING COUNT(*) >= 100 ORDER BY 2 DESC""")
        share = run(f"SELECT AVG(CASE WHEN f.price_per_m2 >= 200e6 THEN 1e0 ELSE 0e0 END) {house_join} AND d.province_name = '{province}'")[0][0]
        return [r[0].replace("Quận ", "Q.").replace("Huyện ", "H.") for r in rows[:3]], share

    hcm_red, hcm_red_share = red_districts(HCM)
    hn_red, hn_red_share = red_districts("Hà Nội")
    medians = dict(run(f"""SELECT o.province_name, o.median_price_per_m2 / 1e6 FROM {G}.agg_market_overview o
        JOIN {G}.dim_property_category c ON c.property_category_key = o.property_category_key
        WHERE c.model_category = 'nha_pho' AND o.province_name IN ('{HCM}', 'Hà Nội')"""))
    out["tlcn-tong-quan"] = {
        "facts": {"total": total, "hcm_share": hcm / total, "latest_crawl_date": str(latest), "hcm_ring": ring,
                  "hcm_red_districts": hcm_red, "hn_red_districts": hn_red, "house_median": medians},
        "markdown": header("Thị trường đang chào bán gì, ở đâu, giá bao nhiêu?",
                           f"Dữ liệu crawl tới {latest:%d/%m/%Y}. Giá chào bán, không phải giá giao dịch. Bản đồ: mỗi chấm là một tọa độ; các tin trùng tọa độ và cùng mức giá gộp thành một chấm. "
                           "Bấm vào một cột khoảng cách thì bản đồ chỉ còn vành đai đó (bấm lại để bỏ)."),
        "titles": {
            "ov_map_hcm": f"TP.HCM: chấm đỏ (> 200 tr/m²) dày ở {', '.join(hcm_red)} – {pct(hcm_red_share)} tin nhà phố ở mức này",
            "ov_ring": f"Ra xa trung tâm, giá nhà phố giảm mạnh: {vn(ring.get('center'))} tr/m² (< 5 km) → {vn(ring.get('outer'))} tr/m² (≥ 15 km)",
            "ov_map_hn": f"Hà Nội: {pct(hn_red_share)} tin nhà phố trên 200 tr/m², dày nhất ở {', '.join(hn_red)}",
            "ov_price": f"(Cố định) Nhà phố Hà Nội {vn(medians.get('Hà Nội'))} tr/m², gấp {vn(medians['Hà Nội'] / medians[HCM], 1)} lần TP.HCM "
                        f"({vn(medians.get(HCM))} tr/m²) – median theo tỉnh, nhóm ≥ 30 tin",
        },
    }

    # ---------------------------------------------------------------- BQ1
    province, budget = BQ1_DEFAULT["province_name"], BQ1_DEFAULT["ngan_sach"]
    scope = f"""FROM {G}.agg_budget_tradeoff t JOIN {G}.dim_location l ON l.location_key = t.location_key
        JOIN {G}.dim_property_category c ON c.property_category_key = t.property_category_key JOIN {G}.dim_price_band pb ON pb.band_key = t.price_band_key
        WHERE l.province_name = '{province}' AND c.model_category = 'nha_pho' AND pb.band_label = '{budget}'
        AND l.district_name IS NOT NULL AND l.district_name <> 'Unknown' AND t.n_listings >= {MIN_GROUP}"""
    districts = run(f"SELECT l.district_name, t.median_area, t.n_listings {scope} AND t.n_listings >= {MIN_EXTREME} ORDER BY t.median_area DESC")
    slope, corr = run(f"SELECT regr_slope(t.median_area, t.median_distance_km), corr(t.median_area, t.median_distance_km) {scope}")[0]
    pareto = run(f"""SELECT AVG(CASE WHEN p.is_pareto_efficient THEN 1e0 ELSE 0e0 END) FROM {G}.fact_budget_pareto p
        JOIN {G}.dim_location l ON l.location_key = p.location_key JOIN {G}.dim_property_category c ON c.property_category_key = p.property_category_key
        JOIN {G}.dim_price_band pb ON pb.band_key = p.price_band_key
        WHERE l.province_name = '{province}' AND c.model_category = 'nha_pho' AND pb.band_label = '{budget}'""")[0][0]
    big, small = districts[0], districts[-1]
    money = budget.replace(" - ", "–")
    out["tlcn-bq1"] = {
        "facts": {"scenario": BQ1_DEFAULT, "largest": big, "smallest": small, "slope_m2_per_km": slope, "corr": corr, "pareto_share": pareto},
        "markdown": header("Cùng ngân sách, mua ở quận nào thì được gì?",
                           f"Nhập khoảng ngân sách (tỷ đồng), diện tích, số phòng ngủ ở thanh lọc: Trino tính lại mọi số, kể cả danh sách tin không bị trội, "
                           f"theo đúng điều kiện đó (mặc định: nhà phố {money}, TP.HCM). Chỉ so quận ≥ {MIN_GROUP} tin. "
                           "Bấm vào cột hoặc vòng tròn của một quận để lọc số tin, biểu đồ đánh đổi giá – diện tích và danh sách theo quận đó. "
                           "Heatmap: mỗi ô là median diện tích một quận mua được ở một mức ngân sách."),
        "titles": {
            "bq1_map": f"Với {money}: {small[0]} được {vn(small[1])} m², {big[0]} được {vn(big[1])} m² – vòng tròn càng to càng rộng",
            "bq1_distance": f"Mỗi 10 km xa trung tâm, cùng số tiền được thêm khoảng {vn(slope * 10)} m² (r = {vn(corr, 2)})",
        },
    }

    # ---------------------------------------------------------------- BQ2
    category, bq2_province = BQ2_DEFAULT["category_label"], BQ2_DEFAULT["province_name"]
    model = f"""FROM {G}.fact_listing_price_model m JOIN {G}.fact_listing_price_assessment a ON a.source_id = m.source_id
        JOIN {G}.dim_property_category c ON c.property_category_key = a.property_category_key JOIN {G}.dim_location l ON l.location_key = a.location_key
        WHERE c.category_label = '{category}' AND l.province_name = '{bq2_province}' AND m.residual_pct IS NOT NULL"""
    over, under = run(f"""SELECT AVG(CASE WHEN m.residual_pct >= 0.3 THEN 1e0 ELSE 0e0 END),
        AVG(CASE WHEN m.residual_pct <= -0.3 THEN 1e0 ELSE 0e0 END) {model}""")[0]
    top_district = run(f"""SELECT l.district_name, AVG(CASE WHEN m.residual_pct >= 0.3 THEN 1e0 ELSE 0e0 END), COUNT(*) {model}
        AND l.district_name IS NOT NULL AND l.district_name <> 'Unknown' GROUP BY 1 HAVING COUNT(*) >= 100 ORDER BY 2 DESC LIMIT 1""")[0]
    factors = {r[0]: r[1:] for r in run(f"""SELECT k.level_label, k.premium_pct, k.ci95_low_pct, k.ci95_high_pct FROM {G}.agg_price_model_coefficient k
        JOIN {G}.dim_property_category c ON c.property_category_key = k.property_category_key
        WHERE k.factor = 'flag' AND c.category_label = '{category}'""")}
    ranked = sorted(factors.items(), key=lambda kv: -kv[1][0])
    legal = next((v for k, v in factors.items() if k.startswith("Pháp lý")), None)
    factor_title = (f"{ranked[0][0].replace(' được nêu', '')} {signed(ranked[0][1][0])}, {ranked[1][0].replace(' được nêu', '').lower()} "
                    f"{signed(ranked[1][1][0])} giá/m²")
    if legal and legal[0] < 0 and legal[2] < 0:
        factor_title += f"; tiêu đề nêu \"sổ\" đi kèm giá thấp hơn {pct(-legal[0])} (tin phân khúc rẻ hay nhấn mạnh sổ – tương quan)"
    # Channel 2: asking price against the HCMC 2026 land price table (street front), default scope of the page.
    from src.dashboard.provision_superset import LAND_MIN_WARD, LAND_PLACES

    land = f"FROM ({DATASETS['land_check']}) t WHERE category_label = '{category}' AND ty_le_gia_dat IS NOT NULL"
    land_below, land_double = run(f"""SELECT AVG(CASE WHEN ty_le_gia_dat < 1 THEN 1e0 ELSE 0e0 END), AVG(CASE WHEN ty_le_gia_dat >= 2 THEN 1e0 ELSE 0e0 END) {land}""")[0]
    land_place = {place: below for place, below in run(f"""SELECT vi_tri_rao, AVG(CASE WHEN ty_le_gia_dat < 1 THEN 1e0 ELSE 0e0 END) {land}
        AND muc_khop = 'Theo đường' GROUP BY 1""")}
    land_ward = run(f"""SELECT phuong_moi, approx_percentile(ty_le_gia_dat, 0.5) {land} AND phuong_moi IS NOT NULL
        GROUP BY 1 HAVING COUNT(*) >= {LAND_MIN_WARD} ORDER BY 2 DESC LIMIT 1""")[0]
    both = {peer: below for peer, below in run(f"""SELECT kenh_1, AVG(CASE WHEN ty_le_gia_dat < 1 THEN 1e0 ELSE 0e0 END) {land} AND kenh_1 IS NOT NULL GROUP BY 1""")}
    cheap, dear = both[min(both)], both[max(both)]
    out["tlcn-bq2"] = {
        "facts": {"scenario": BQ2_DEFAULT, "share_over_30": over, "share_under_30": under, "top_district": top_district, "factors": factors,
                  "land_below_front": land_below, "land_twice_or_more": land_double, "land_below_by_place": land_place, "land_top_ward": land_ward,
                  "land_below_by_peer_position": both},
        "markdown": header("Tin này đắt hay rẻ so với căn tương đồng?",
                           "Giá ước tính từ mô hình hedonic + baseline nhóm tương đồng, học trên giá chào – là vùng tham khảo, không phải định giá. "
                           "Mặc định: nhà phố TP.HCM. Tab \"Công cụ\": gõ diện tích và giá chào của một căn bạn đang cân nhắc (tin ở sàn bất kỳ hoặc căn môi giới "
                           "giới thiệu, không cần có trong dữ liệu) để so với nhóm tương đồng. "
                           "Bấm vào cột một quận thì bản đồ, sai số và bảng tra cứu chỉ còn quận đó."),
        "titles": {
            "bq2_map": f"Nhà phố TP.HCM: {pct(over)} tin rao cao hơn ước tính ≥ 30% (đỏ), {pct(under)} rao thấp hơn ≥ 30% (xanh)",
            "bq2_district": f"{top_district[0]}: {pct(top_district[1])} tin rao cao hơn ước tính ≥ 30% – cao nhất TP.HCM",
            "land_hist": f"Cứ 100 tin nhà phố: {100 * land_below:.0f} tin rao dưới giá đất mặt tiền, {100 * land_double:.0f} tin rao từ 2 lần trở lên",
            "land_place": f"Dưới giá mặt tiền: {pct(land_place[LAND_PLACES[1]])} tin ghi “hẻm”, chỉ {pct(land_place[LAND_PLACES[0]])} tin ghi “mặt tiền”",
            "land_ward": f"{land_ward[0]}: giá chào gấp {vn(land_ward[1], 1)} lần giá đất Nhà nước, cao nhất (trung vị, phường ≥ {LAND_MIN_WARD} tin)",
            "land_cross": f"Tin rẻ hơn nhóm: {pct(cheap)} cũng dưới giá đất mặt tiền; tin đắt hơn nhóm: {pct(dear)} (% theo hàng)",
            "bq2_factor": factor_title + " (KTC 95%, đã kiểm soát vị trí, diện tích, số phòng)",
        },
    }

    # ---------------------------------------------------------------- BQ3
    d = BQ3_DEFAULT
    listings, worth, nearest_full = run(f"""SELECT COUNT(*), COUNT_IF(dang_xem), MIN(CASE WHEN so_tien_ich = 3 THEN road_km END)
        FROM ({DATASETS['commute_listing']}) t WHERE noi_den = '{d["noi_den"]}' AND category_label = '{d["category_label"]}'
        AND area_band = '{d["area_band"]}' AND ngan_sach = '{d["ngan_sach"]}'""")[0]
    premium = run(f"""SELECT tien_ich, APPROX_PERCENTILE(chenh_pct, 0.5), COUNT_IF(chenh_pct > 0), COUNT(*) FROM ({DATASETS['amenity_premium']}) t
        WHERE noi_den = '{d["noi_den"]}' AND category_label = '{d["category_label"]}' GROUP BY 1 ORDER BY 2 DESC""")
    radii = f"{near_label('cho').lower()}, {near_label('truong').lower()}, {near_label('benh_vien').lower()}"
    out["tlcn-bq3"] = {
        "facts": {"scenario": d, "listings": listings, "worth_a_look": worth, "nearest_with_every_amenity_km": nearest_full,
                  "price_premium_near_pct": premium},
        "markdown": header("Làm/học ở đây thì nên chọn căn nào? Cân giá, quãng đường và tiện ích quanh nhà",
                           f"Chọn nơi làm/học, loại hình; nhập khoảng ngân sách, diện tích và quãng đường tối đa; lọc thêm tiện ích nếu cần ({radii}, đo đường chim bay). "
                           "Quãng đường là km đường bộ theo bản đồ OpenStreetMap. Căn đáng xem (tính lại theo đúng điều kiện đang nhập): không căn nào tốt hơn "
                           "hoặc bằng ở cả giá, diện tích, quãng đường và tiện ích. Vòng tròn trên bản đồ đo khoảng cách chim bay 5, 10, 15… km từ nơi làm/học. "
                           "Bấm vào một cột vành đai để chỉ xem tin trong vành đai đó. Bấm vào một chấm trên bản đồ thì bảng căn đáng xem "
                           "chỉ còn các tin trong ô nhỏ quanh chấm đó (phóng to bản đồ để chọn sát hơn; bấm lại để bỏ)."),
        "titles": {},
    }

    # ---------------------------------------------------------------- BQ4: price cut within 14 days
    # Short titles: each says what its chart shows, when the numbers do say so.
    models = run(f"SELECT mo_hinh, AVG(auc), MIN(auc), MAX(auc) FROM ({DATASETS['reprice_models']}) t GROUP BY 1 ORDER BY 2 DESC")
    learned, rules = [r for r in models if not r[0].startswith("Luật")], [r for r in models if r[0].startswith("Luật")]
    deciles = run(f"SELECT nhom_diem, ty_le_ha FROM ({DATASETS['reprice_deciles']}) t WHERE nhom_diem <> '{REPRICE_ALL}' ORDER BY 1")
    sites = run(f"SELECT san, MIN(auc) FROM ({DATASETS['reprice_sites']}) t GROUP BY 1 ORDER BY 1")
    above = run(f"SELECT COUNT(*), COUNT_IF(ty_le_bat_dung > ty_le_bao_nham / 1e2) FROM ({DATASETS['reprice_roc']}) t "
                "WHERE mo_hinh <> 'Đoán mò' AND ty_le_bao_nham BETWEEN 1 AND 99")[0]
    found20 = dict(run(f"SELECT mo_hinh, ty_le_bat_duoc FROM ({DATASETS['reprice_gains']}) t WHERE ty_le_tin_xem = 20"))
    signs = run(f"SELECT dau_hieu, chenh, so_tin FROM ({DATASETS['reprice_signs']}) t ORDER BY chenh DESC")
    beats_rules = bool(learned and rules) and min(r[2] for r in learned) > max(r[3] for r in rules)
    best_found = found20.get(learned[0][0]) if learned else None
    out["tlcn-bq4"] = {
        "facts": {"models": models, "deciles": deciles, "auc_by_site": sites, "found_top20": found20, "signs": signs},
        "markdown": ("<small style='color:#6b6b6b'>Mô hình học máy xếp hạng tin nào dễ bị hạ giá chào trong 14 ngày tới. Giá chào, không phải giá giao dịch. "
                     "Cách tính của từng biểu đồ: ⋮ → Show chart description.</small>" + chr(10)),
        "titles": {
            "bq4_models": f"Cả {len(learned)} mô hình đều hơn luật đơn giản" if beats_rules else None,
            "bq4_deciles": (f"Điểm càng cao, càng hay hạ giá thật: {pct(deciles[0][1])} → {pct(deciles[-1][1])}"
                            if len(deciles) >= 2 and deciles[-1][1] > deciles[0][1] else None),
            "bq4_roc": f"Đường ROC: cả {len(learned)} mô hình đều hơn đoán mò" if above[0] and above[0] == above[1] else None,
            "bq4_sites": "Đo riêng từng sàn, cả ba mô hình vẫn hơn đoán mò" if sites and min(r[1] for r in sites) > 0.5 else None,
            "bq4_gains": (f"Xem 20% tin điểm cao nhất, bắt được {pct(best_found)} số tin bị hạ giá" if best_found is not None else None),
        },
    }

    # ---------------------------------------------------------------- claims in titles ("Lời rao")
    claims = run(f"""SELECT loi_rao, COUNT(*), approx_percentile(re_hon_nhom_pct, 0.5), COUNT(DISTINCT source),
        COUNT(ha_gia_sau), AVG(ha_gia_sau) FROM ({DATASETS['claim_rows']}) t GROUP BY 1 ORDER BY 1""")
    out["tlcn-loi-rao"] = {
        "facts": {"claims": [{"claim": c, "listings": n, "median_cheaper_than_peers_pct": gap, "sources": s,
                              "followed_3_times": followed, "later_price_cut_share": cut} for c, n, gap, s, followed, cut in claims]},
        "markdown": header("Lời rao có nói thật không? Tin ghi “gấp”, “ngộp”, “giá rẻ” có rẻ hơn thật?",
                           "Đối chiếu lời ghi trong tiêu đề với chính giá chào của tin, không dùng giá ước tính của mô hình: tin được so với "
                           "các tin tương đồng. Tab đầu: kiểm tra một tin bạn đang xem. Tab sau: bảng kiểm trên toàn bộ dữ liệu, so trong cùng sàn. "
                           "Bấm vào một cột lời rao thì bản đồ nhiệt và bảng ví dụ chỉ còn lời đó."),
        "titles": {},
    }

    # ---------------------------------------------------------------- data quality
    def evidence(name: str) -> dict:
        path = ROOT / "docs/validation" / f"{name}.json"
        return json.loads(path.read_text(encoding="utf-8")) if path.exists() else {}

    warn_top = run(f"""SELECT source, warn_rows * 1e0 / (pass_rows + warn_rows) FROM {G}.agg_dq_kpi ORDER BY 2 DESC LIMIT 1""")[0]
    pass_rest = run(f"""SELECT MIN(pass_rows * 1e0 / (pass_rows + warn_rows)) FROM {G}.agg_dq_kpi WHERE source <> '{warn_top[0]}'""")[0][0]
    coordinate, legal_cov = run(f"""SELECT SUM(coverage_coordinate * representative_rows) / SUM(representative_rows),
        SUM(coverage_legal_known * representative_rows) / SUM(representative_rows) FROM {G}.agg_dq_kpi""")[0]
    silver, gold = evidence("silver_final_verification"), evidence("gold_verification")
    labels, rules = evidence("label_accuracy"), evidence("label_accuracy_rules_compare")
    test = (rules.get("parts") or {}).get("test", {})
    after = test.get("after") or {}
    flags = ("legal", "furnished", "frontage", "elevator", "car_access")
    precisions = [after[f"{f}_precision"] for f in flags if after.get(f"{f}_precision") is not None]
    recalls = [after[f"{f}_recall"] for f in flags if after.get(f"{f}_recall") is not None]
    span = lambda values: pct(min(values)) if min(values) == max(values) else f"{pct(min(values))}–{pct(max(values))}"  # noqa: E731
    rounds = labels.get("review_rounds") or {}
    checks = lambda d: f"{sum(d.get('checks', {}).values())}/{len(d.get('checks', {}))}"  # noqa: E731
    g4 = (f"G4 (đọc đặc điểm từ tiêu đề, {test.get('rows')} tin test, trạng thái {labels.get('status', 'chưa đo')}): "
          f"loại hình đúng {pct(after.get('category_accuracy'), 1)}, precision {span(precisions)}, recall {span(recalls)}; "
          f"nhãn AI gán sơ bộ, {rounds.get('review_1_rows', 0)}/{labels.get('sample_rows', 0)} tin có 1 lượt người rà soát, "
          f"{rounds.get('review_2_rows', 0)} tin có lượt 2."
          if after and precisions else "G4 chưa đo.")
    out["tlcn-chat-luong"] = {
        "facts": {"warn_top": warn_top, "pass_rest_min": pass_rest, "coordinate_coverage": coordinate, "legal_coverage": legal_cov,
                  "silver_checks": checks(silver), "gold_checks": checks(gold), "g4_test": after},
        "markdown": header("Số liệu trên dashboard đáng tin đến đâu?",
                           f"Silver {checks(silver)}, Gold {checks(gold)} check PASS; mọi biểu đồ được đối chiếu với Trino khi dựng. {g4} "
                           "Bấm vào một nguồn ở biểu đồ PASS/WARN/REJECT hoặc độ phủ để lọc các số liệu còn lại theo nguồn đó."),
        "titles": {
            "dq_status": f"{warn_top[0]} có {pct(warn_top[1])} bản ghi WARN (thiếu/sửa một trường); các nguồn khác ≥ {pct(pass_rest)} PASS",
            "dq_coverage": f"Tọa độ chỉ có ở {pct(coordinate)} tin, pháp lý {pct(legal_cov)} – bản đồ và khoảng cách dựa trên phần tin có tọa độ",
        },
    }
    for slug, extra in evidence_titles(run).items():
        out[slug]["titles"].update({key: title for key, title in extra.items() if title})
    for slug, entry in out.items():
        entry["titles"] = {key: title for key, title in entry["titles"].items() if title}
        entry["body"] = entry["markdown"]  # the combined dashboard's tabs: the header without the journey line
        entry["markdown"] = journey(slug) + chr(10) + chr(10) + entry["markdown"]
    return out
