"""Pure-Python rules and normalization helpers for HCM 2026 Land Price Reference (NQ 87/2025/NQ-HĐND)."""

from __future__ import annotations

import csv
import json
import math
import re
import unicodedata
from collections import defaultdict
from pathlib import Path
from statistics import median
from typing import Any

LAND_PRICE_RESOLUTION = "87/2025/NQ-HĐND"
ELIGIBLE_PROVINCES = frozenset({"Hồ Chí Minh"})
ELIGIBLE_CATEGORIES = frozenset({"nha_pho", "dat", "biet_thu"})
VALID_REF_LEVELS = frozenset({"DUONG", "PHUONG", "QUAN", "KHONG"})
VALID_LAND_FLAGS = frozenset({"BELOW_STATE_PRICE", "LOW_OUTLIER", "NORMAL", "HIGH_OUTLIER"})
BELOW_STATE_RATIO = 1.0

_ADMIN_PREFIX_RE = re.compile(
    r"^(?:thanh pho|tp\.?|quan|q\.?|huyen|h\.?|thi xa|tx\.?|phuong|p\.?|xa|x\.?|thi tran|tt\.?|dac khu|duong|pho)\s+",
    flags=re.IGNORECASE,
)

# Hai tên phường bị sai khi trích PDF Công báo, đối chiếu NQ 1685/NQ-UBTVQH15 (khoản 129 và 132).
PRICE_WARD_ALIASES = {"xã phú bình mỹ": "Xã Bình Mỹ", "xã xuân thái sơn": "Xã Xuân Thới Sơn"}
STREET_ALIASES = {
    "bathanghai": "3thang2",
    "cachmangthangtam": "cachmangthang8", "cmt8": "cachmangthang8", "cmthang8": "cachmangthang8",
    "quoclo1a": "quoclo1", "ql1a": "quoclo1", "ql1": "quoclo1", "ql13": "quoclo13", "ql22": "quoclo22", "ql50": "quoclo50",
}
_ADMIN_SEGMENT_RE = re.compile(
    r"^(?:(?:phường|quận|huyện|xã|thị trấn|thị xã|thành phố|tỉnh)\b|(?:p|q|tp|tx|tt|h)\s*\.|(?:p|q)\s*\d|tp\s*hcm|tphcm|hồ chí minh|bình dương$|bà rịa)",
    flags=re.IGNORECASE,
)
_STREET_NOISE_RE = re.compile(r"^(?:(?:hẻm|ngõ|hxh|mặt tiền|mặt phố|mt)\s+)+", flags=re.IGNORECASE)
_STATED_NEW_WARD_RE = re.compile(r"((?:phường|xã)\s[^,]+?)\s*,\s*tp\.?\s*hồ chí minh\s*\(mới\)", flags=re.IGNORECASE)
_WARD_QUALIFIER_RE = re.compile(r"(?:phường|\bp\.)\s*([^,()\-]+)|(?:xã|thị trấn)\s+([^,()\-]+?)\s+cũ\b", flags=re.IGNORECASE)
_PLACE_ALIAS_RE = re.compile(r"\s*(?:phuong|p\.|xa|thi tran|thi xa|quan|huyen|khu pho)\b")  # on accent-free text: "(THỊ TRẤN NHÀ BÈ CŨ)" is a place
_NUMBERED_STREET_RE = re.compile(r"so\d|(?!(?:dt|dh|tl|hl|ql)\d)[a-z]{1,3}\d+[a-z]?$")  # "Đường số 9", "Đường D2": the same name exists in many old wards


def positive(value: float | None) -> bool:
    return value is not None and math.isfinite(value) and value > 0


def strip_accents(text: str) -> str:
    nfd = unicodedata.normalize("NFD", text.replace("đ", "d").replace("Đ", "D"))
    return "".join(ch for ch in nfd if unicodedata.category(ch) != "Mn")


def normalize_vn_key(text: str | None) -> str:
    """Normalize Vietnamese administrative or street names for deterministic joining."""
    if not text:
        return ""
    cleaned = strip_accents(unicodedata.normalize("NFC", str(text))).lower()
    cleaned = re.sub(r"\([^)]*\)", " ", cleaned)
    cleaned = re.sub(r"[^a-z0-9\s]", " ", cleaned)
    cleaned = re.sub(r"\b0+(?=\d)", "", cleaned)  # "Phường 04" và "Phường 4" là một
    cleaned = re.sub(r"\s+", " ", cleaned).strip()
    while True:
        updated = _ADMIN_PREFIX_RE.sub("", cleaned).strip()
        if updated == cleaned:
            break
        cleaned = updated
    return cleaned


def street_key(name: str | None) -> str:
    """Compact street key. Spaces are dropped because the gazette PDF glues words ("ĐẶNGCÔNG BỈNH")."""
    text = re.sub(r"^\s*(?:đường\s+)?(\d{1,2})\s*/\s*(\d{1,2})\s*$", r"\1 tháng \2", str(name or ""), flags=re.IGNORECASE)  # "Đường 26/3"
    key = normalize_vn_key(text).replace(" ", "")
    key = re.sub(r"^(?:duong)+(?=.)", "", key)
    if re.fullmatch(r"\d+[a-z]{0,2}\d*", key):
        key = f"so{key}"  # "Đường 10C" và "Đường số 10C"
    return STREET_ALIASES.get(key, key)


def listing_street_keys(address: str | None) -> list[str]:
    """Street candidates before the first administrative unit in a listing address, named streets first."""
    keys: list[str] = []
    for segment in re.split(r"[,;|]|\s[-–]\s", unicodedata.normalize("NFC", str(address or ""))):
        segment = segment.strip()
        if _ADMIN_SEGMENT_RE.match(segment):
            break
        text = _STREET_NOISE_RE.sub("", segment).strip()
        text = re.sub(r"^(?:số\s+)?\d[\w/.\-]*\s+(?!tháng\b)(?=\S)", "", text, flags=re.IGNORECASE)
        if re.fullmatch(r"(?:số\s+)?\d+\w?", text, flags=re.IGNORECASE):
            continue  # "09, Phường Bình Trưng": a house number, not "Đường số 9"
        key = street_key(_STREET_NOISE_RE.sub("", text))
        if key and key not in keys:
            keys.append(key)
    return sorted(keys, key=lambda key: bool(re.match(r"so\d", key)))


def stated_new_ward(address: str | None) -> str:
    """Ward written just before "TP. Hồ Chí Minh (Mới)" in listings that give both the new and the old address."""
    match = _STATED_NEW_WARD_RE.search(unicodedata.normalize("NFC", str(address or "")))
    return match.group(1).strip() if match else ""


def price_street_entry(street_name: str) -> tuple[list[str], list[str]]:
    """Return (street keys, old-ward qualifiers) of one land-price row."""
    text = unicodedata.normalize("NFC", street_name)
    wards = [normalize_vn_key(re.sub(r"\bcũ\b", "", ward or commune, flags=re.IGNORECASE)) for ward, commune in _WARD_QUALIFIER_RE.findall(text)]
    main = re.split(r"[,(]", text, maxsplit=1)[0]
    aliases = [part for part in re.findall(r"\(([^()]+)\)?", text) if re.search(r"\bcũ\b|quốc lộ|tỉnh lộ|^\s*đường", part, flags=re.IGNORECASE)]
    names = [main] + [part for part in aliases if not _PLACE_ALIAS_RE.match(strip_accents(part).lower())]
    keys = [street_key(re.sub(r"\bcũ\b", "", name, flags=re.IGNORECASE)) for name in names]
    return list(dict.fromkeys(key for key in keys if key)), [ward for ward in wards if ward]


def classify_land_price_ratio(
    ratio: float | None,
    p5: float | None,
    p95: float | None,
) -> str | None:
    """Classify asking-price / state-land-price ratio: below P5 first, then below 1.0x, then above P95."""
    if not positive(ratio):
        return None
    assert ratio is not None
    if positive(p5) and ratio < p5:
        return "LOW_OUTLIER"
    if ratio < BELOW_STATE_RATIO:
        return "BELOW_STATE_PRICE"
    if positive(p95) and ratio > p95:
        return "HIGH_OUTLIER"
    return "NORMAL"


def load_ward_mapping(path: Path) -> list[dict[str, str]]:
    """Load optional old-to-new HCM ward mapping CSV (config/hcm_ward_mapping_2025.csv)."""
    if not path.is_file():
        return []
    rows: list[dict[str, str]] = []
    with path.open(encoding="utf-8-sig", newline="") as fh:
        reader = csv.DictReader(fh)
        for raw in reader:
            old_district = (
                raw.get("old_district")
                or raw.get("district_old")
                or raw.get("quan_cu")
                or ""
            ).strip()
            old_ward = (
                raw.get("old_ward")
                or raw.get("ward_old")
                or raw.get("phuong_cu")
                or ""
            ).strip()
            new_ward = (
                raw.get("new_ward_name")
                or raw.get("new_ward")
                or raw.get("ward_new")
                or raw.get("phuong_moi")
                or ""
            ).strip()
            if not new_ward:
                continue
            rows.append(
                {
                    "old_district": old_district,
                    "old_district_norm": normalize_vn_key(old_district),
                    "old_ward": old_ward,
                    "old_ward_norm": normalize_vn_key(old_ward),
                    "new_ward_name": new_ward,
                    "new_ward_norm": normalize_vn_key(new_ward),
                    "is_main": (raw.get("is_main") or "1").strip() != "0",
                }
            )
    return rows


def load_land_price_thresholds(path: Path) -> dict[str, dict[str, float]]:
    """Load optional finalized P5/P95 thresholds JSON (config/land_price_thresholds.json)."""
    if not path.is_file():
        return {}
    payload: Any = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(payload, dict):
        return {}
    thresholds = payload.get("thresholds", payload)
    result: dict[str, dict[str, float]] = {}
    if isinstance(thresholds, dict):
        for key, item in thresholds.items():
            if isinstance(item, dict) and positive(item.get("p5")) and positive(item.get("p95")):
                result[str(key)] = {"p5": float(item["p5"]), "p95": float(item["p95"])}
    return result


class LandPriceLookup:
    """Look up the reference residential price: street inside the ward, then ward, then old district.

    An old ward split between several new wards keeps every candidate. The new ward stated in the address wins when
    the resolution allows it, then the candidate that contains the street, then the main ward of the mapping file.
    Without a district, a name that is both a new ward and another district's old ward ("Phường Tân Thành" of Phú Mỹ
    and of Tân Phú) is not guessed.
    """

    def __init__(self, mapping_rows: list[dict[str, Any]], price_rows):
        names = {row["new_ward_name"] for row in mapping_rows}
        exact = {name.casefold(): name for name in names}
        self.new_ward_by_key = {normalize_vn_key(name): name for name in names}
        self.wards: dict[tuple[str, str], list[str]] = defaultdict(list)
        origins = defaultdict(set)
        district_wards = defaultdict(set)
        for row in sorted(mapping_rows, key=lambda row: not row.get("is_main", True)):
            key = (row["old_district_norm"], row["old_ward_norm"])
            origins[key].add(row["old_ward"].casefold())
            if row["new_ward_name"] not in self.wards[key]:
                self.wards[key].append(row["new_ward_name"])
            if row["old_district_norm"]:
                district_wards[row["old_district_norm"]].add(row["new_ward_name"])
        new_names, elsewhere = defaultdict(set), defaultdict(set)
        for row in mapping_rows:
            (elsewhere if row["old_district_norm"] else new_names)[row["old_ward"].casefold()].add(row["new_ward_name"])
        self.ambiguous = {label for label, wards in new_names.items() if elsewhere[label] - wards}
        for key, labels in origins.items():  # "Xã Thanh An" và "Xã Thạnh An" trùng khóa khi bỏ dấu
            if not key[0] and len(labels) > 1 and len(self.wards[key]) > 1:
                del self.wards[key]
        prices, streets = defaultdict(list), defaultdict(list)
        for ward_name, street_name, price in price_rows:
            if not positive(price):
                continue
            label = str(ward_name).casefold()
            ward = exact.get(PRICE_WARD_ALIASES.get(label, label).casefold()) or self.new_ward_by_key.get(normalize_vn_key(ward_name))
            if ward is None:
                continue
            prices[ward].append(float(price))
            keys, old_wards = price_street_entry(street_name)
            for key in keys:
                if not (old_wards and _NUMBERED_STREET_RE.match(key)):  # "ĐƯỜNG SỐ 9, PHƯỜNG BÌNH HƯNG HÒA A" is for that old ward only
                    streets[ward, key, ""].append(float(price))
                for old_ward in old_wards:
                    streets[ward, key, old_ward].append(float(price))
        self.ward_price = {ward: median(values) for ward, values in prices.items()}
        self.street_price = {key: median(values) for key, values in streets.items()}
        self.district_price = {
            district: median(value for ward in wards for value in prices.get(ward, []))
            for district, wards in district_wards.items() if any(prices.get(ward) for ward in wards)
        }

    def candidates(self, district: str | None, ward: str | None, address: str | None) -> list[str]:
        name = re.split(r"\s-\s", unicodedata.normalize("NFC", ward))[0].strip() if ward else ""
        district_key, ward_key = normalize_vn_key(district), normalize_vn_key(name)
        stated = self.new_ward_by_key.get(normalize_vn_key(stated_new_ward(address)))
        if not district_key and (stated or name.casefold() in self.ambiguous):
            return [stated] if stated else []
        wards = self.wards.get((district_key, ward_key), []) if ward_key else []
        return [stated] if stated and (not wards or stated in wards) else wards

    def resolve(self, district: str | None, ward: str | None, address: str | None) -> dict[str, Any]:
        wards = self.candidates(district, ward, address)
        old_ward = normalize_vn_key(ward)
        for street in listing_street_keys(address):
            for name in wards:
                price = self.street_price.get((name, street, old_ward)) or self.street_price.get((name, street, ""))
                if price:
                    return {"price": price, "level": "DUONG", "ward": name, "street": street}
        for name in wards:
            if name in self.ward_price:
                return {"price": self.ward_price[name], "level": "PHUONG", "ward": name, "street": None}
        price = self.district_price.get(normalize_vn_key(district)) if district else None
        return {"price": price, "level": "QUAN" if price else "KHONG", "ward": None, "street": None}
