"""Pure-Python rules and normalization helpers for HCM 2026 Land Price Reference (NQ 87/2025/NQ-HĐND)."""

from __future__ import annotations

import csv
import json
import math
import re
import unicodedata
from pathlib import Path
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
    cleaned = re.sub(r"\s+", " ", cleaned).strip()
    while True:
        updated = _ADMIN_PREFIX_RE.sub("", cleaned).strip()
        if updated == cleaned:
            break
        cleaned = updated
    return cleaned


def extract_street_from_address(address: str | None) -> str:
    """Extract normalized primary street candidate from a Vietnamese listing address string."""
    if not address:
        return ""
    first_part = re.split(r"[,;\-|]", str(address), maxsplit=1)[0].strip()
    if not first_part:
        return ""
    ascii_part = strip_accents(unicodedata.normalize("NFC", first_part)).strip()
    # Drop leading house number / alley numbers such as "Số 88 Võ Văn Tần" or "123/45A Nguyễn Trãi"
    without_number = re.sub(r"^(?:so\s+)?\d+[a-zA-Z0-9/\-]*\s+", "", ascii_part, flags=re.IGNORECASE).strip()
    return normalize_vn_key(without_number or ascii_part)


def classify_land_price_ratio(
    ratio: float | None,
    p5: float | None,
    p95: float | None,
) -> str | None:
    """Classify asking-price / state-land-price ratio against segment P5/P95 and 1.0x floor."""
    if not positive(ratio):
        return None
    assert ratio is not None
    if ratio < BELOW_STATE_RATIO:
        return "BELOW_STATE_PRICE"
    if positive(p5) and ratio < p5:
        return "LOW_OUTLIER"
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
