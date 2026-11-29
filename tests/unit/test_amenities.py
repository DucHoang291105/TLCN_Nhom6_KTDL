"""BQ3 amenities: grid search, near flags, the listing choice frontier and the Overpass fetch (no network)."""

import itertools
import json
import random

import pytest

from src.gold import amenities
from src.gold.amenities import (
    KIND_ORDER,
    KINDS,
    SEARCH_RADIUS_M,
    build_index,
    cell,
    choice_frontier_ids,
    covered,
    haversine_m,
    load_pois,
    near_flags,
    nearby,
    overpass_query,
    parse_elements,
)
from src.gold.verify_amenities import _beats


def test_cell_rounds_half_up_like_the_road_grid():
    assert cell(10.8414) == 1084
    assert cell(10.845) == 1085
    assert cell(106.7979) == 10680


def test_haversine_metres():
    assert haversine_m(10.8, 106.7, 10.8, 106.7) == 0
    assert haversine_m(10.80, 106.7, 10.81, 106.7) == pytest.approx(1111.95, abs=0.1)  # 0.01 degree of latitude
    # a degree of longitude shrinks with the latitude
    assert haversine_m(21.0, 105.80, 21.0, 105.81) < haversine_m(10.8, 106.70, 10.8, 106.71)


def test_covered_needs_the_search_margin_inside_the_province_box():
    assert covered(10.78, 106.70, "Hồ Chí Minh")
    assert not covered(10.21, 106.70, "Hồ Chí Minh")       # closer than the margin to the southern edge
    assert not covered(21.02, 105.85, "Hồ Chí Minh")       # wrong box
    assert covered(21.02, 105.85, "Hà Nội")
    assert not covered(10.78, 106.70, "Cần Thơ")           # no amenities fetched there


def brute_force(lat, lon, pois):
    nearest = {k: None for k in KIND_ORDER}
    counts = {k: 0 for k in KIND_ORDER}
    for p in pois:
        d = haversine_m(lat, lon, p["lat"], p["lon"])
        if d <= SEARCH_RADIUS_M and (nearest[p["kind"]] is None or d < nearest[p["kind"]]):
            nearest[p["kind"]] = d
        if d <= KINDS[p["kind"]]["radius_m"]:
            counts[p["kind"]] += 1
    return {k: (None if nearest[k] is None else round(nearest[k]), counts[k]) for k in KIND_ORDER}


@pytest.mark.parametrize("centre", [(10.78, 106.70), (21.03, 105.85), (16.05, 108.20)])
def test_grid_search_equals_brute_force(centre):
    rng = random.Random(7)
    lat0, lon0 = centre
    # places from 0 to ~6 km away, including many close to the 3 km search limit and the walking radii
    pois = [{"kind": rng.choice(KIND_ORDER), "lat": lat0 + rng.uniform(-0.055, 0.055), "lon": lon0 + rng.uniform(-0.055, 0.055)}
            for _ in range(1500)]
    index = build_index(pois)
    for _ in range(200):
        lat, lon = lat0 + rng.uniform(-0.03, 0.03), lon0 + rng.uniform(-0.03, 0.03)
        assert nearby(lat, lon, index) == brute_force(lat, lon, pois)


def test_nearby_reports_none_beyond_the_search_radius():
    pois = [{"kind": "benh_vien", "lat": 10.80, "lon": 106.70}, {"kind": "cho", "lat": 10.80 + 0.004, "lon": 106.70}]
    result = nearby(10.80, 106.70, build_index(pois))
    assert result["benh_vien"] == (0, 1)
    assert result["cho"] == (445, 1)        # 445 m, inside the 500 m walking radius
    assert result["truong"] == (None, 0)
    assert near_flags(result) == (True, False, True)
    far = nearby(10.80 + 0.04, 106.70, build_index(pois))   # 4.0-4.4 km north, inside the searched cells
    assert far == {"cho": (None, 0), "truong": (None, 0), "benh_vien": (None, 0)}


def test_near_flag_follows_the_kind_radius():
    # 700 m: too far for a market (500 m), near enough for a hospital (1 km)
    pois = [{"kind": "cho", "lat": 10.80 + 0.0063, "lon": 106.70}, {"kind": "benh_vien", "lat": 10.80 + 0.0063, "lon": 106.70}]
    result = nearby(10.80, 106.70, build_index(pois))
    assert result == {"cho": (701, 0), "truong": (None, 0), "benh_vien": (701, 1)}
    assert near_flags(result) == (False, False, True)


def frontier_brute_force(items):
    return {a["id"] for a in items if not any(_beats(b, a) for b in items if b is not a)}


def as_verify_row(item):
    return {"price": item["price"], "area": item["area"], "road_km": item["road_km"],
            **{f"gan_{k}": item["near"][i] for i, k in enumerate(KIND_ORDER)}}


def test_group_check_flags_a_wrong_label():
    from src.gold.verify_amenities import _group_mismatches

    def row(price, area, km, near, frontier):
        return {"price": price, "area": area, "road_km": km, "is_choice_frontier": frontier,
                **{f"gan_{k}": near[i] for i, k in enumerate(KIND_ORDER)}}

    good = [row(3.0, 60.0, 9.0, (1, 1, 1), True), row(3.5, 60.0, 9.0, (1, 1, 1), False), row(4.0, 60.0, 2.0, (0, 1, 0), True)]
    assert _group_mismatches((None, good)) == 0
    wrong = [dict(good[0]), dict(good[1], is_choice_frontier=True), dict(good[2], is_choice_frontier=False)]
    assert _group_mismatches((None, wrong)) == 2   # a beaten listing labelled worth a look, an unbeaten one not
    assert _group_mismatches((None, [dict(r, is_choice_frontier=False) for r in good])) == 3


def test_dominance_tests_written_twice_agree():
    rng = random.Random(3)
    values = [(p, a, r, n) for p in (3.0, 3.5) for a in (60.0, 70.0) for r in (4.0, 9.5) for n in itertools.product((0, 1), repeat=3)]
    for _ in range(3000):
        x, y = rng.choice(values), rng.choice(values)
        a = {"id": "a", "price": x[0], "area": x[1], "road_km": x[2], "near": x[3]}
        b = {"id": "b", "price": y[0], "area": y[1], "road_km": y[2], "near": y[3]}
        assert amenities._dominates(a, b) == _beats(as_verify_row(a), as_verify_row(b))


@pytest.mark.parametrize("seed", range(6))
def test_choice_frontier_equals_brute_force(seed):
    rng = random.Random(seed)
    items = [{"id": f"l{i}", "price": rng.choice([3.1e9, 3.4e9, 3.8e9, 4.2e9, 4.9e9]), "area": rng.choice([52.0, 60.0, 68.0, 75.0]),
              "road_km": rng.choice([2.5, 6.0, 9.8, 14.0, 22.0]), "near": tuple(rng.randint(0, 1) for _ in KIND_ORDER)}
             for i in range(120)]
    items += [dict(items[0], id="copy")]  # an identical listing: neither beats the other
    expected = frontier_brute_force([dict(as_verify_row(i), id=i["id"]) for i in items])
    assert choice_frontier_ids(items) == expected
    assert {"l0", "copy"} <= expected or not ({"l0", "copy"} & expected)


def test_choice_frontier_keeps_a_dearer_listing_only_for_something_better():
    cheap_far = {"id": "cheap_far", "price": 3.0e9, "area": 60.0, "road_km": 18.0, "near": (1, 1, 1)}
    dear_near = {"id": "dear_near", "price": 4.0e9, "area": 60.0, "road_km": 4.0, "near": (1, 1, 1)}
    dear_same = {"id": "dear_same", "price": 4.0e9, "area": 60.0, "road_km": 18.0, "near": (1, 1, 1)}   # beaten by cheap_far
    cheap_bare = {"id": "cheap_bare", "price": 3.0e9, "area": 60.0, "road_km": 18.0, "near": (0, 1, 0)}   # beaten by cheap_far
    dear_amenity = {"id": "dear_amenity", "price": 3.5e9, "area": 60.0, "road_km": 18.0, "near": (1, 1, 1)}  # beaten by cheap_far
    assert choice_frontier_ids([cheap_far, dear_near, dear_same, cheap_bare, dear_amenity]) == {"cheap_far", "dear_near"}
    # without the cheap far listing, a listing near a market but dearer is worth seeing
    only_bare = {"id": "bare", "price": 3.0e9, "area": 60.0, "road_km": 18.0, "near": (0, 1, 0)}
    with_market = {"id": "market", "price": 3.2e9, "area": 60.0, "road_km": 18.0, "near": (1, 1, 0)}
    assert choice_frontier_ids([only_bare, with_market]) == {"bare", "market"}


def test_overpass_query_lists_every_tag_of_the_kind():
    query = overpass_query("cho", (10.2, 106.3, 11.6, 107.4))
    assert query.startswith("[out:json][timeout:180];(")
    assert 'nwr["amenity"="marketplace"](10.2,106.3,11.6,107.4);' in query
    assert 'nwr["shop"="supermarket"](10.2,106.3,11.6,107.4);' in query
    assert query.endswith(");out center tags;")


def test_parse_elements_uses_way_centres_and_drops_duplicates():
    elements = [
        {"type": "node", "id": 1, "lat": 10.8000004, "lon": 106.7, "tags": {"amenity": "marketplace", "name": " Chợ Bến Thành "}},
        {"type": "way", "id": 2, "center": {"lat": 10.81, "lon": 106.71}, "tags": {"shop": "supermarket"}},
        {"type": "relation", "id": 3, "tags": {"amenity": "marketplace"}},            # no centre: skipped
        {"type": "node", "id": 1, "lat": 10.8, "lon": 106.7, "tags": {"amenity": "marketplace"}},  # returned twice
        {"type": "node", "id": 4, "lat": 10.82, "lon": 106.72},
    ]
    rows = parse_elements(elements, "cho", "Hồ Chí Minh")
    assert [r["amenity_id"] for r in rows] == ["node/1", "way/2", "node/4"]
    assert rows[0] == {"amenity_id": "node/1", "kind": "cho", "osm_tag": "amenity=marketplace", "name": "Chợ Bến Thành",
                       "lat": 10.8, "lon": 106.7, "province_name": "Hồ Chí Minh"}
    assert rows[1]["osm_tag"] == "shop=supermarket" and rows[1]["lat"] == 10.81
    assert rows[2]["osm_tag"] == "" and rows[2]["name"] == ""


def test_fetch_retries_writes_the_csv_and_the_summary(tmp_path, monkeypatch):
    monkeypatch.setattr(amenities, "POI_PATH", tmp_path / "config/amenity_poi.csv")
    monkeypatch.setattr(amenities, "FETCH_SUMMARY", tmp_path / "docs/amenity_fetch.json")
    monkeypatch.setattr(amenities, "PROJECT_ROOT", tmp_path)
    monkeypatch.setattr(amenities.time, "sleep", lambda seconds: None)
    (tmp_path / "config").mkdir()
    (tmp_path / "docs").mkdir()
    calls = []

    def fake_post(url, query):
        calls.append(url)
        if len(calls) == 1:
            raise ConnectionError("server at capacity")
        kind = "benh_vien" if "hospital" in query else "truong" if "school" in query else "cho"
        south = float(query.split("(", 2)[2].split(",")[0])
        return {"elements": [{"type": "node", "id": len(calls), "lat": south + 0.5, "lon": 106.0, "tags": {"amenity": kind}}]}

    summary = amenities.fetch(post=fake_post)
    assert calls[0] != calls[1]                       # the failed server is not asked again straight away
    assert summary["total"] == len(amenities.PROVINCE_BOXES) * len(KIND_ORDER) == 9
    assert summary["status"] == "PASS" and summary["output"] == "config/amenity_poi.csv"
    assert summary["kinds"]["cho"]["near_radius_m"] == KINDS["cho"]["radius_m"]
    pois = load_pois(amenities.POI_PATH)
    assert len(pois) == 9 and all(isinstance(p["lat"], float) for p in pois)
    assert {p["province_name"] for p in pois} == set(amenities.PROVINCE_BOXES)
    assert json.loads(amenities.FETCH_SUMMARY.read_text(encoding="utf-8")) == summary


def test_fetch_writes_nothing_when_every_server_fails(tmp_path, monkeypatch):
    monkeypatch.setattr(amenities, "POI_PATH", tmp_path / "amenity_poi.csv")
    monkeypatch.setattr(amenities, "FETCH_SUMMARY", tmp_path / "amenity_fetch.json")
    monkeypatch.setattr(amenities.time, "sleep", lambda seconds: None)

    def down(url, query):
        raise TimeoutError("504")

    with pytest.raises(RuntimeError, match="Overpass unavailable"):
        amenities.fetch(post=down)
    assert not amenities.POI_PATH.exists() and not amenities.FETCH_SUMMARY.exists()


def test_stored_places_are_in_their_province_box():
    pois = load_pois()
    assert {p["kind"] for p in pois} == set(KIND_ORDER)
    # Overpass returns ways that cross the box edge, so a centre may lie a few metres outside it
    edge = 0.01
    for p in pois:
        south, west, north, east = amenities.PROVINCE_BOXES[p["province_name"]]
        assert south - edge <= p["lat"] <= north + edge and west - edge <= p["lon"] <= east + edge
    assert len({p["amenity_id"] for p in pois}) == len(pois)   # grain of gold.dim_amenity
