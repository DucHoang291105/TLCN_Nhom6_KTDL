from __future__ import annotations

import csv
import math
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from src.silver.feature_rules import fold_text

PROJECT_ROOT = Path(__file__).resolve().parents[2]
BANDS_PATH = PROJECT_ROOT / "config/gold_bands.csv"
BAND_DIMENSIONS = ("price", "area", "unit_price", "room")
UNKNOWN_KEY = -1
UNKNOWN_LABEL = "Không rõ"

MODEL_CATEGORY_LABELS: dict[str, tuple[int, str]] = {
    "nha_pho": (1, "Nhà phố / nhà riêng"),
    "can_ho": (2, "Căn hộ chung cư"),
    "biet_thu": (3, "Biệt thự / liền kề / shophouse"),
    "dat": (4, "Đất"),
    "phong_tro_khac": (5, "Phòng trọ / thương mại / khác"),
}
DQ_STATUS_KEYS = {"PASS": 1, "WARN": 2}


DUP_AREA_TOLERANCE = 0.02
DUP_PRICE_TOLERANCE = 0.03
DUP_MIN_TITLE_JACCARD = 0.35


DUP_SENSITIVITY = {
    "strict": (0.01, 0.02, 0.50),
    "default": (DUP_AREA_TOLERANCE, DUP_PRICE_TOLERANCE, DUP_MIN_TITLE_JACCARD),
    "loose": (0.03, 0.05, 0.25),
}

TITLE_STOPWORDS = {
    "ban", "can", "nha", "gap", "gia", "tot", "re", "chinh", "chu", "ty", "trieu",
    "m2", "m", "dt", "o", "tai", "va", "co", "cho", "voi", "duong", "quan", "q",
    "phuong", "p", "tp", "huyen", "x", "lh", "nhanh", "dep", "ngay",
}


@dataclass(frozen=True)
class Band:
    dimension: str
    band_key: int
    band_code: str
    band_label: str
    lower: float
    upper: float | None

    def contains(self, value: float) -> bool:
        return self.lower <= value and (self.upper is None or value < self.upper)


def load_bands(path: Path = BANDS_PATH) -> dict[str, list[Band]]:
    bands: dict[str, list[Band]] = {dimension: [] for dimension in BAND_DIMENSIONS}
    with path.open("r", encoding="utf-8-sig", newline="") as handle:
        for raw in csv.DictReader(handle):
            dimension = raw["dimension"].strip()
            if dimension not in bands:
                raise RuntimeError(f"Unknown band dimension: {dimension}")
            upper = raw["upper"].strip()
            bands[dimension].append(Band(
                dimension, int(raw["band_key"]), raw["band_code"].strip(),
                raw["band_label"].strip(), float(raw["lower"]), float(upper) if upper else None,
            ))
    for dimension, items in bands.items():
        items.sort(key=lambda band: band.lower)
        validate_bands(dimension, items)
    return bands


def validate_bands(dimension: str, bands: list[Band]) -> None:

    if not bands:
        raise RuntimeError(f"No bands configured for {dimension}")
    keys = [band.band_key for band in bands]
    if len(set(keys)) != len(keys) or UNKNOWN_KEY in keys:
        raise RuntimeError(f"Duplicate or reserved band_key in {dimension}")
    for current, following in zip(bands, bands[1:]):
        if current.upper is None or current.upper != following.lower:
            raise RuntimeError(f"Gap or overlap in {dimension} between {current.band_code} and {following.band_code}")
        if current.upper <= current.lower:
            raise RuntimeError(f"Empty band {current.band_code} in {dimension}")
    if bands[-1].upper is not None:
        raise RuntimeError(f"Last {dimension} band must be unbounded")


def band_key(value: Any, bands: list[Band]) -> int:
    try:
        number = float(value)
    except (TypeError, ValueError):
        return UNKNOWN_KEY
    if not math.isfinite(number) or number <= 0:
        return UNKNOWN_KEY
    for band in bands:
        if band.contains(number):
            return band.band_key
    return UNKNOWN_KEY


def title_tokens(title: Any) -> list[str]:
    return sorted({token for token in fold_text(title).split() if token not in TITLE_STOPWORDS and len(token) > 1})


def jaccard(left: Iterable[str], right: Iterable[str]) -> float:
    a, b = set(left), set(right)
    return len(a & b) / len(a | b) if a | b else 0.0


def within(left: float, right: float, tolerance: float) -> bool:
    return abs(left - right) <= tolerance * max(left, right)


def is_cross_source_duplicate(left: Mapping[str, Any], right: Mapping[str, Any]) -> bool:

    if left["source"] == right["source"]:
        return False
    if left["location_key"] == UNKNOWN_KEY or left["location_key"] != right["location_key"]:
        return False
    if left["property_category_key"] == UNKNOWN_KEY or left["property_category_key"] != right["property_category_key"]:
        return False
    if not (left["area"] and right["area"] and left["price"] and right["price"]):
        return False
    return (
        within(left["area"], right["area"], DUP_AREA_TOLERANCE)
        and within(left["price"], right["price"], DUP_PRICE_TOLERANCE)
        and jaccard(left["title_tokens"], right["title_tokens"]) >= DUP_MIN_TITLE_JACCARD
    )


def cluster_pairs(pairs: Iterable[tuple[str, str]]) -> dict[str, str]:

    parent: dict[str, str] = {}

    def find(item: str) -> str:
        parent.setdefault(item, item)
        while parent[item] != item:
            parent[item] = parent[parent[item]]
            item = parent[item]
        return item

    for left, right in pairs:
        root_left, root_right = find(left), find(right)
        if root_left != root_right:
            low, high = sorted((root_left, root_right))
            parent[high] = low
    return {item: find(item) for item in list(parent)}


def mutual_best_pairs(pairs: Iterable[Mapping[str, Any]]) -> list[tuple[str, str]]:

    pairs = list(pairs)
    best: dict[tuple[str, str], tuple[tuple[Any, ...], str]] = {}

    def offer(me: str, other: str, other_source: str, pair: Mapping[str, Any]) -> None:
        key = (-pair["jaccard"], pair["price_gap"], pair["area_gap"], other)
        current = best.get((me, other_source))
        if current is None or key < current[0]:
            best[(me, other_source)] = (key, other)

    for pair in pairs:
        offer(pair["left"], pair["right"], pair["right_source"], pair)
        offer(pair["right"], pair["left"], pair["left_source"], pair)
    return sorted(
        (pair["left"], pair["right"])
        for pair in pairs
        if best[(pair["left"], pair["right_source"])][1] == pair["right"]
        and best[(pair["right"], pair["left_source"])][1] == pair["left"]
    )


def resolve_dup_groups(groups: Mapping[str, str], source_of: Mapping[str, str]) -> dict[str, str]:

    sources: dict[str, list[str]] = {}
    for member, group in groups.items():
        sources.setdefault(group, []).append(source_of[member])
    return {
        group: "AMBIGUOUS" if len(set(found)) < len(found) else "RESOLVED"
        for group, found in sources.items()
    }


def pick_representative(members: Iterable[Mapping[str, Any]]) -> str:

    def sort_key(member: Mapping[str, Any]) -> tuple[float, float, str]:
        observed = member.get("scraped_at")
        timestamp = observed.timestamp() if observed is not None else float("-inf")
        return (-(member.get("feature_completeness_score") or 0.0), -timestamp, member["source_id"])

    return min(members, key=sort_key)["source_id"]


MIN_PEER_GROUP_SIZE = 5
BENCHMARK_LEVELS = ("LOC_CAT_AREA_ROOM", "LOC_CAT_AREA", "LOC_CAT")


PRICE_POSITIONS = ("duoi_p25", "p25_p75", "tren_p75", "khong_du_du_lieu")


MIN_SUBSTITUTION_SIMILARITY = 0.8
MAX_FLAG_SHARE_GAP = 0.3
FEATURE_FLAGS = ("legal", "furnished", "frontage", "elevator", "car_access")


MAX_DISTANCE_DIFF_KM = 10.0


def price_position(value: Any, p25: Any, p75: Any) -> str:

    if value is None or p25 is None or p75 is None:
        return "khong_du_du_lieu"
    if value < p25:
        return "duoi_p25"
    if value > p75:
        return "tren_p75"
    return "p25_p75"


def legal_not_stated_by_position(rows: Iterable[tuple[Any, Any, int]]) -> dict[str, Any]:

    totals: dict[str, int] = {}
    unstated: dict[str, int] = {}
    for position, legal_known, count in rows:
        key = str(position)
        totals[key] = totals.get(key, 0) + int(count)
        if not legal_known:
            unstated[key] = unstated.get(key, 0) + int(count)

    def share(positions: Iterable[str]) -> float | None:
        total = sum(totals.get(p, 0) for p in positions)
        return round(sum(unstated.get(p, 0) for p in positions) / total, 6) if total else None

    by_position = {
        position: {
            "listings": totals[position],
            "title_states_no_legal": unstated.get(position, 0),
            "share": share([position]),
        }
        for position in sorted(totals)
    }
    below = share(["duoi_p25"])
    others = share(["p25_p75", "tren_p75"])
    return {
        "by_position": by_position,
        "below_p25_share": below,
        "other_priced_share": others,
        "difference_share": None if below is None or others is None else round(below - others, 6),
    }


def legal_not_stated_by_category(rows: Iterable[tuple[Any, Any, Any, int]]) -> dict[str, Any]:

    grouped: dict[str, list[tuple[Any, Any, int]]] = {}
    for category, position, legal_known, count in rows:
        grouped.setdefault(str(category), []).append((position, legal_known, count))
    by_category: dict[str, dict[str, Any]] = {}
    weighted = 0.0
    weight = 0
    for category in sorted(grouped):
        result = legal_not_stated_by_position(grouped[category])
        below_listings = result["by_position"].get("duoi_p25", {}).get("listings", 0)
        by_category[category] = {
            "below_p25_listings": below_listings,
            "below_p25_share": result["below_p25_share"],
            "other_priced_share": result["other_priced_share"],
            "difference_share": result["difference_share"],
        }
        if result["difference_share"] is not None and below_listings:
            weighted += below_listings * result["difference_share"]
            weight += below_listings
    return {
        "by_category": by_category,
        "standardized_difference_share": round(weighted / weight, 6) if weight else None,
    }


def _rooms_at_least(better: Any, worse: Any) -> bool:

    if better is None or worse is None:
        return better is None and worse is None
    return better >= worse


def _dominates(better: Mapping[str, Any], worse: Mapping[str, Any]) -> bool:
    criteria = [
        better["price"] <= worse["price"],
        better["area"] >= worse["area"],
        _rooms_at_least(better["rooms"], worse["rooms"]),
        *(b >= w for b, w in zip(better["flags"], worse["flags"])),
    ]
    strictly = (
        better["price"] < worse["price"] or better["area"] > worse["area"]
        or (better["rooms"] is not None and worse["rooms"] is not None and better["rooms"] > worse["rooms"])
        or any(b > w for b, w in zip(better["flags"], worse["flags"]))
    )
    return all(criteria) and strictly


def pareto_efficient_ids(items: Iterable[Mapping[str, Any]]) -> set[str]:

    ordered = sorted(
        items,
        key=lambda item: (
            item["price"], -item["area"], -(item["rooms"] if item["rooms"] is not None else -1),
            -sum(item["flags"]), item["source_id"],
        ),
    )
    frontier: list[Mapping[str, Any]] = []
    for item in ordered:
        if not any(_dominates(member, item) for member in frontier):
            frontier.append(item)
    return {item["source_id"] for item in frontier}


def feature_similarity(left: Mapping[str, float], right: Mapping[str, float]) -> float:

    differences = [abs((left.get(flag) or 0.0) - (right.get(flag) or 0.0)) for flag in FEATURE_FLAGS]
    return round(1.0 - sum(differences) / len(differences), 6)


def max_flag_share_gap(left: Mapping[str, float], right: Mapping[str, float]) -> float:
    return round(max(abs((left.get(f) or 0.0) - (right.get(f) or 0.0)) for f in FEATURE_FLAGS), 6)


def distance_allowed(distance_diff_km: Any) -> bool:

    if distance_diff_km is None:
        return False
    try:
        value = float(distance_diff_km)
    except (TypeError, ValueError):
        return False
    return math.isfinite(value) and value <= MAX_DISTANCE_DIFF_KM


def cost_at_target_area(median_price_per_m2: float, target_area: float) -> float:

    return median_price_per_m2 * target_area


DESTINATIONS_PATH = PROJECT_ROOT / "config/commute_destinations.csv"
PROVINCE_CENTERS_PATH = PROJECT_ROOT / "config/vietnam_province_centers.csv"
MIN_CENTROID_LISTINGS = 10
COMMUTE_TOLERANCE_KM = 2.0
PROVINCE_CENTER_KIND = "Trung tâm tỉnh"


def load_destinations(path: Path = DESTINATIONS_PATH, centers_path: Path = PROVINCE_CENTERS_PATH) -> list[dict[str, Any]]:

    destinations = []
    with path.open(encoding="utf-8", newline="") as handle:
        for row in csv.DictReader(handle):
            destinations.append({**row, "lat": float(row["lat"]), "lon": float(row["lon"])})
    with centers_path.open(encoding="utf-8", newline="") as handle:
        for row in csv.DictReader(handle):
            destinations.append({
                "destination_id": "center_" + "_".join(fold_text(row["province_name"]).split()),
                "destination_name": f"Trung tâm {row['province_name']} ({row['center_name']})",
                "destination_kind": PROVINCE_CENTER_KIND, "province_name": row["province_name"],
                "lat": float(row["center_lat"]), "lon": float(row["center_lon"]),
            })
    ids = [d["destination_id"] for d in destinations]
    if len(ids) != len(set(ids)):
        raise ValueError("duplicate destination_id in commute destinations")
    return destinations


def commute_allowed(origin_km: Any, alternative_km: Any) -> bool:

    if origin_km is None or alternative_km is None:
        return False
    return float(alternative_km) <= float(origin_km) + COMMUTE_TOLERANCE_KM


def commute_efficient_keys(items: Iterable[Mapping[str, Any]]) -> set[Any]:

    rows = list(items)
    efficient = set()
    for item in rows:
        dominated = any(
            other["commute_km"] <= item["commute_km"] and other["cost"] <= item["cost"]
            and (other["commute_km"] < item["commute_km"] or other["cost"] < item["cost"])
            for other in rows if other is not item
        )
        if not dominated:
            efficient.add(item["key"])
    return efficient
