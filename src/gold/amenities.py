"""BQ3 amenities: markets, schools and hospitals near each listing (OpenStreetMap).

A buyer who works or studies at a place also lives somewhere: a market, a
school for the children and a hospital nearby matter as much as the commute.
The positions come from OpenStreetMap through the Overpass API, fetched once
with ``python -m src.gold.amenities fetch`` and stored in
``config/amenity_poi.csv`` so pipeline runs are offline and reproducible.

Kinds and "near" radii (straight line from the listing coordinate):

- ``cho``       market or supermarket (amenity=marketplace, shop=supermarket), 500 m
- ``truong``    school or kindergarten (amenity=school, amenity=kindergarten), 500 m
- ``benh_vien`` hospital (amenity=hospital), 1 km

500 m is a 6-7 minute walk. With 1 km for markets and schools (2 km for
hospitals) 72% of the Hồ Chí Minh listings with coordinates were "near" all
three and 89% in Hà Nội, so the flags told buyers nothing; with these radii
the shares are 36% and 57%.

Nearest distances are searched up to SEARCH_RADIUS_M; farther means "none
within 3 km". Listings outside a fetched province box (minus the search
margin) are not covered, so their amenities stay unknown instead of "none".

The pure functions below run inside Spark (mapPartitions) and in unit tests.
"""

from __future__ import annotations

import csv
import json
import math
import sys
import time
from collections.abc import Iterable, Mapping
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

PROJECT_ROOT = Path(__file__).resolve().parents[2]
POI_PATH = PROJECT_ROOT / "config/amenity_poi.csv"
FETCH_SUMMARY = PROJECT_ROOT / "docs/validation/amenity_fetch.json"
OVERPASS_URLS = ("https://z.overpass-api.de/api/interpreter", "https://maps.mail.ru/osm/tools/overpass/api/interpreter",
                 "https://overpass-api.de/api/interpreter")
OSM_SOURCE = "OpenStreetMap via Overpass API; map data © OpenStreetMap contributors (ODbL)"
USER_AGENT = "tlcn-lakehouse-bq3/1.0 (academic project)"

KINDS: dict[str, dict[str, Any]] = {
    "cho": {"label": "Chợ / siêu thị", "radius_m": 500, "tags": ('["amenity"="marketplace"]', '["shop"="supermarket"]')},
    "truong": {"label": "Trường học", "radius_m": 500, "tags": ('["amenity"="school"]', '["amenity"="kindergarten"]')},
    "benh_vien": {"label": "Bệnh viện", "radius_m": 1000, "tags": ('["amenity"="hospital"]',)},
}
KIND_ORDER = ("cho", "truong", "benh_vien")
# Provinces with named places of work/study; (south, west, north, east) covers every listing coordinate but outliers.
PROVINCE_BOXES: dict[str, tuple[float, float, float, float]] = {
    "Hồ Chí Minh": (10.20, 106.30, 11.60, 107.40),
    "Hà Nội": (20.55, 105.35, 21.40, 106.10),
    "Đà Nẵng": (15.50, 107.70, 16.35, 108.55),
}
SEARCH_RADIUS_M = 3000
GRID = 100  # 0.01 degree cells, as the road-distance grid
# 0.01 degree of longitude is ~1.04 km at 21 °N; 4 cells each side covers 3 km plus the rounding of the cell index.
SEARCH_CELLS = 4
COVER_MARGIN_DEG = 0.03
EARTH_RADIUS_M = 6_371_008.8


def cell(value: float) -> int:
    return math.floor(value * GRID + 0.5)


def haversine_m(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dp, dl = p2 - p1, math.radians(lon2 - lon1)
    a = math.sin(dp / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dl / 2) ** 2
    return 2 * EARTH_RADIUS_M * math.asin(math.sqrt(a))


def covered(lat: float, lon: float, province_name: str) -> bool:
    """True when every point within the search radius lies inside the fetched box."""
    box = PROVINCE_BOXES.get(province_name)
    if box is None:
        return False
    south, west, north, east = box
    return south + COVER_MARGIN_DEG <= lat <= north - COVER_MARGIN_DEG and west + COVER_MARGIN_DEG <= lon <= east - COVER_MARGIN_DEG


def build_index(pois: Iterable[Mapping[str, Any]]) -> dict[tuple[int, int], list[tuple[str, float, float]]]:
    index: dict[tuple[int, int], list[tuple[str, float, float]]] = {}
    for p in pois:
        lat, lon = float(p["lat"]), float(p["lon"])
        index.setdefault((cell(lat), cell(lon)), []).append((p["kind"], lat, lon))
    return index


def nearby(lat: float, lon: float, index: Mapping[tuple[int, int], list[tuple[str, float, float]]]) -> dict[str, tuple[int | None, int]]:
    """Per kind: (nearest distance in metres within SEARCH_RADIUS_M or None, count within the kind's radius)."""
    nearest: dict[str, float | None] = {k: None for k in KIND_ORDER}
    counts = {k: 0 for k in KIND_ORDER}
    ci, cj = cell(lat), cell(lon)
    for di in range(-SEARCH_CELLS, SEARCH_CELLS + 1):
        for dj in range(-SEARCH_CELLS, SEARCH_CELLS + 1):
            for kind, plat, plon in index.get((ci + di, cj + dj), ()):
                d = haversine_m(lat, lon, plat, plon)
                if d > SEARCH_RADIUS_M:
                    continue
                if nearest[kind] is None or d < nearest[kind]:
                    nearest[kind] = d
                if d <= KINDS[kind]["radius_m"]:
                    counts[kind] += 1
    return {k: (None if nearest[k] is None else round(nearest[k]), counts[k]) for k in KIND_ORDER}


def near_flags(result: Mapping[str, tuple[int | None, int]]) -> tuple[bool, bool, bool]:
    """(near market, near school, near hospital) from nearby(): a kind is near when one lies within its radius."""
    return tuple(result[k][1] > 0 for k in KIND_ORDER)  # type: ignore[return-value]


def _dominates(a: Mapping[str, Any], b: Mapping[str, Any]) -> bool:
    no_worse = (a["price"] <= b["price"] and a["area"] >= b["area"] and a["road_km"] <= b["road_km"]
                and all(x >= y for x, y in zip(a["near"], b["near"])))
    better = (a["price"] < b["price"] or a["area"] > b["area"] or a["road_km"] < b["road_km"]
              or any(x > y for x, y in zip(a["near"], b["near"])))
    return no_worse and better


def choice_frontier_ids(items: Iterable[Mapping[str, Any]]) -> set[str]:
    """Listings no other listing beats on price, area, road distance and every nearby amenity.

    Criteria: lower price, larger area, shorter road distance to the place of
    work/study, and near (within the radius) at least the same amenities. A
    dominator sorts no later than the listing it dominates and dominance is
    transitive, so comparing against the current frontier is enough.
    """
    ordered = sorted(items, key=lambda x: (x["price"], -x["area"], x["road_km"], -sum(x["near"]), x["id"]))
    frontier: list[Mapping[str, Any]] = []
    for item in ordered:
        if not any(_dominates(f, item) for f in frontier):
            frontier.append(item)
    return {f["id"] for f in frontier}


def load_pois(path: Path = POI_PATH) -> list[dict[str, Any]]:
    with path.open(encoding="utf-8", newline="") as handle:
        return [{**r, "lat": float(r["lat"]), "lon": float(r["lon"])} for r in csv.DictReader(handle)]


# ----------------------------------------------------------------------------- fetch (run by hand, not in the pipeline)
def overpass_query(kind: str, box: tuple[float, float, float, float]) -> str:
    bbox = ",".join(str(v) for v in box)
    parts = "".join(f"nwr{tag}({bbox});" for tag in KINDS[kind]["tags"])
    return f"[out:json][timeout:180];({parts});out center tags;"


def parse_elements(elements: Iterable[Mapping[str, Any]], kind: str, province_name: str) -> list[dict[str, Any]]:
    """Overpass elements -> POI rows; ways and relations use their centre."""
    rows, seen = [], set()
    for e in elements:
        point = e if "lat" in e else e.get("center")
        if not point or "lat" not in point:
            continue
        key = f"{e['type']}/{e['id']}"
        if key in seen:
            continue
        seen.add(key)
        tags = e.get("tags") or {}
        tag = next((f"{k}={tags[k]}" for k in ("amenity", "shop") if k in tags), "")
        rows.append({"amenity_id": key, "kind": kind, "osm_tag": tag, "name": (tags.get("name") or "").strip(),
                     "lat": round(float(point["lat"]), 6), "lon": round(float(point["lon"]), 6), "province_name": province_name})
    return rows


def fetch(post=None) -> dict[str, Any]:
    if post is None:
        import requests

        def post(url: str, query: str) -> Any:
            response = requests.post(url, data={"data": query}, headers={"User-Agent": USER_AGENT}, timeout=240)
            response.raise_for_status()
            return response.json()

    rows: list[dict[str, Any]] = []
    counts: dict[str, dict[str, int]] = {}
    for province_name, box in PROVINCE_BOXES.items():
        for kind in KIND_ORDER:
            query, data = overpass_query(kind, box), None
            for attempt in range(9):  # public servers are often at capacity: rotate and back off
                try:
                    data = post(OVERPASS_URLS[attempt % len(OVERPASS_URLS)], query)
                    break
                except Exception:  # noqa: BLE001 - any HTTP/timeout error is retried
                    time.sleep(5 * (attempt + 1))
            if data is None:
                raise RuntimeError(f"Overpass unavailable for {province_name}/{kind}; nothing written")
            found = parse_elements(data.get("elements", []), kind, province_name)
            rows.extend(found)
            counts.setdefault(province_name, {})[kind] = len(found)
            print(province_name, kind, len(found), flush=True)
    rows.sort(key=lambda r: (r["province_name"], r["kind"], r["amenity_id"]))
    with POI_PATH.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=["amenity_id", "kind", "osm_tag", "name", "lat", "lon", "province_name"])
        writer.writeheader()
        writer.writerows(rows)
    summary = {
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "source": OSM_SOURCE,
        "kinds": {k: {"label": v["label"], "osm_tags": list(v["tags"]), "near_radius_m": v["radius_m"]} for k, v in KINDS.items()},
        "province_boxes": {p: list(b) for p, b in PROVINCE_BOXES.items()},
        "counts": counts,
        "total": len(rows),
        "output": str(POI_PATH.relative_to(PROJECT_ROOT)).replace("\\", "/"),
        "status": "PASS" if rows else "FAIL",
    }
    FETCH_SUMMARY.write_text(json.dumps(summary, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    return summary


if __name__ == "__main__":
    if sys.argv[1:] != ["fetch"]:
        raise SystemExit("usage: python -m src.gold.amenities fetch")
    print(json.dumps(fetch(), ensure_ascii=False, indent=2))
