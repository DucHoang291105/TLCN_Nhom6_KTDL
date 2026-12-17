"""Dựng config/hcm_ward_mapping_2025.csv: phường/xã cũ (kèm quận/huyện cũ) sang phường/xã mới của TP.HCM.

Nguồn:
- Nghị quyết 1685/NQ-UBTVQH15: các khoản 1-163 của Điều 1, đọc từ bản văn bản thô (--nq1685).
- Danh mục phường/xã theo quận/huyện trước 01/7/2025 (--units, JSON của provinces.open-api.vn, mã tỉnh 79, 74, 77).
- Nghị quyết 1111/NQ-UBTVQH14 (2021) và 1278/NQ-UBTVQH15 (01/01/2025): tên phường cũ hơn mà tin rao vẫn dùng.
- Phiếu phường chính (--votes, tùy chọn): tin ghi sẵn cả địa chỉ cũ lẫn mới, dùng khi một phường cũ bị tách.

Ví dụ:
  python scripts/build_hcm_ward_mapping_2025.py --nq1685 nq1685.txt --units api79.json api74.json api77.json --votes votes.json
"""

from __future__ import annotations

import argparse
import csv
import json
import re
import sys
import unicodedata
from collections import defaultdict
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from src.gold.land_price_rules import normalize_vn_key

OUTPUT = ROOT / "config/hcm_ward_mapping_2025.csv"
FIELDS = ("old_district", "old_ward", "new_ward_name", "coverage", "is_main", "main_votes", "source", "clause")
NQ1685, NQ1278, NQ1111 = "NQ 1685/NQ-UBTVQH15", "NQ 1278/NQ-UBTVQH15", "NQ 1111/NQ-UBTVQH14"
UNCHANGED = {"Phường Thới Hòa": "Thành phố Bến Cát", "Xã Long Sơn": "Thành phố Vũng Tàu", "Xã Hòa Hiệp": "Huyện Xuyên Mộc",
             "Xã Bình Châu": "Huyện Xuyên Mộc", "Xã Thạnh An": "Huyện Cần Giờ"}
MARKERS = (("TOAN_BO", r"toàn bộ diện tích tự nhiên, quy mô dân số của"),
           ("MOT_PHAN", r"một phần diện tích(?: tự nhiên)?(?:, quy mô dân(?: số)?)? của"),
           ("CON_LAI", r"phần còn lại của"))
# (quận, phường đã bị nhập, các phường nhận) trước khi áp dụng NQ 1685.
EARLIER = [
    (NQ1111, "Quận 3", ("6", "7", "8"), ("Võ Thị Sáu",)), (NQ1111, "Quận 4", ("5",), ("2",)), (NQ1111, "Quận 4", ("12",), ("13",)),
    (NQ1111, "Quận 5", ("15",), ("12",)), (NQ1111, "Quận 10", ("3",), ("2",)), (NQ1111, "Quận Phú Nhuận", ("12",), ("11",)),
    (NQ1111, "Quận Phú Nhuận", ("14",), ("13",)), (NQ1111, "Thành phố Thủ Đức", ("Bình Khánh", "Bình An"), ("An Khánh",)),
    (NQ1278, "Quận 3", ("10",), ("9",)), (NQ1278, "Quận 3", ("13",), ("12",)),
    (NQ1278, "Quận 4", ("6",), ("9",)), (NQ1278, "Quận 4", ("10",), ("8",)), (NQ1278, "Quận 4", ("14",), ("15",)),
    (NQ1278, "Quận 5", ("3",), ("2",)), (NQ1278, "Quận 5", ("6",), ("5",)), (NQ1278, "Quận 5", ("8",), ("7",)), (NQ1278, "Quận 5", ("10",), ("11",)),
    (NQ1278, "Quận 6", ("3", "4"), ("1",)), (NQ1278, "Quận 6", ("6",), ("2",)), (NQ1278, "Quận 6", ("5",), ("2", "9")),
    (NQ1278, "Quận 8", ("1", "2", "3"), ("Rạch Ông",)), (NQ1278, "Quận 8", ("8", "9", "10"), ("Hưng Phú",)),
    (NQ1278, "Quận 8", ("11", "12", "13"), ("Xóm Củi",)),
    (NQ1278, "Quận 10", ("7",), ("6",)), (NQ1278, "Quận 10", ("5",), ("8",)), (NQ1278, "Quận 10", ("11",), ("10",)),
    (NQ1278, "Quận 11", ("2",), ("1",)), (NQ1278, "Quận 11", ("4", "6"), ("7",)), (NQ1278, "Quận 11", ("12",), ("8",)),
    (NQ1278, "Quận 11", ("9",), ("10",)), (NQ1278, "Quận 11", ("13",), ("11",)),
    (NQ1278, "Quận Bình Thạnh", ("3",), ("1",)), (NQ1278, "Quận Bình Thạnh", ("6",), ("5", "7")), (NQ1278, "Quận Bình Thạnh", ("15",), ("2",)),
    (NQ1278, "Quận Bình Thạnh", ("21",), ("19",)), (NQ1278, "Quận Bình Thạnh", ("24",), ("14",)),
    (NQ1278, "Quận Gò Vấp", ("4", "7"), ("1",)), (NQ1278, "Quận Gò Vấp", ("9",), ("8",)), (NQ1278, "Quận Gò Vấp", ("13",), ("14", "15")),
    (NQ1278, "Quận Phú Nhuận", ("3",), ("4",)), (NQ1278, "Quận Phú Nhuận", ("17",), ("15",)),
]
SPELLING = [("Huyện Bình Chánh", "Xã Qui Đức", "Xã Quy Đức")]  # Nghị quyết viết "Qui", danh mục và tin rao viết "Quy".
SPELLING_KEYS = {normalize_vn_key(variant): normalize_vn_key(official) for _, variant, official in SPELLING}


def ward_label(name: str) -> str:
    return f"Phường {name}" if name.isdigit() else name


def load_units(paths) -> dict[str, dict[str, str]]:
    """{quận/huyện: {khóa phường: tên đầy đủ}}"""
    units = defaultdict(dict)
    for path in paths:
        for district in json.loads(Path(path).read_text(encoding="utf-8"))["districts"]:
            for ward in district["wards"]:
                name = re.sub(r"\b0+(\d)", r"\1", unicodedata.normalize("NFC", ward["name"]))
                units[district["name"]][normalize_vn_key(name)] = name
    return dict(units)


def clause_items(body: str):
    """Tách một khoản thành (mức phủ, loại đơn vị, tên đơn vị, quận ghi trong ngoặc)."""
    spots = sorted((m.start(), m.end(), code) for code, pattern in MARKERS for m in re.finditer(pattern, body, flags=re.IGNORECASE))
    for index, (_, end, code) in enumerate(spots):
        stop = spots[index + 1][0] if index + 1 < len(spots) else len(body)
        part = re.sub(r"sau khi sắp xếp theo quy định tại.*", "", body[end:stop])
        kind = ""
        for item in re.split(r",|\bvà\b", part):
            hint = re.search(r"\(([^)]+)\)", item)
            name = re.sub(r"\([^)]*\)", "", item)
            stated = re.match(r"\s*(?:các\s+)?(phường|xã|thị trấn)\b", name, flags=re.IGNORECASE)
            kind = stated[1].lower() if stated else kind
            while re.match(r"\s*(?:các\s+)?(?:phường|xã|thị trấn|huyện)\s+(?!\d)", name, flags=re.IGNORECASE):
                name = re.sub(r"^\s*(?:các\s+)?(?:phường|xã|thị trấn|huyện)\s+", "", name, flags=re.IGNORECASE)
            name = re.sub(r"^\s*(?:các\s+)?phường\s+(?=\d)", "", name, flags=re.IGNORECASE).strip(" .")
            if name:
                yield code, kind, name, hint.group(1).strip() if hint else None


def parse_clauses(text: str, units):
    """Trả về [(khoản, quận cũ, khóa phường cũ, mức phủ, tên phường mới)]."""
    text = unicodedata.normalize("NFC", text)
    rows, seen = [], set()
    for line in text.splitlines():
        head = re.match(r"\s*(\d+)\.\s+(?:Sắp xếp|Nhập)\s+(.*?)\s+thành\s+(?:phường|xã|đặc khu)(?: mới)? có tên gọi là\s+(.+?)\.?\s*$", line)
        if not head or int(head[1]) in seen or int(head[1]) > 163:
            continue
        clause, body, target = int(head[1]), head[2], head[3]
        seen.add(clause)
        if "huyện Côn Đảo" in body:
            rows.append((clause, "Huyện Côn Đảo", "con dao", "TOAN_BO", "Đặc khu Côn Đảo"))
            continue
        items = list(clause_items(body))
        for index, (code, kind, name, hint) in enumerate(items):
            key = SPELLING_KEYS.get(normalize_vn_key(name), normalize_vn_key(name))
            named = [d for d, wards in units.items() if key in wards]
            owners = [d for d in named if units[d][key].lower().startswith(kind)] or named
            hints = [hint] if hint else [h for _, _, n, h in items[index:] if h and n.isdigit() == name.isdigit()]
            if len(owners) > 1:
                matched = [d for d in owners for h in hints[:1] if normalize_vn_key(d) == normalize_vn_key(h)]
                if not matched:  # Tên trùng ở hai tỉnh cũ và khoản không ghi quận: lấy quận của các tên còn lại trong khoản.
                    peers = {d for _, _, n, _ in items for d in [x for x, w in units.items() if normalize_vn_key(n) in w]
                             if sum(normalize_vn_key(n) in w for w in units.values()) == 1}
                    matched = [d for d in owners if d in peers]
                owners = matched
            if len(owners) != 1:
                raise ValueError(f"Khoản {clause}: không xác định được quận/huyện của {name!r}: {owners}")
            rows.append((clause, owners[0], key, code, target[0].upper() + target[1:]))
    missing = set(range(1, 164)) - seen
    if missing:
        raise ValueError(f"Thiếu khoản {sorted(missing)}")
    return rows


def build(nq_text: str, units, votes=None):
    votes = votes or {}
    parsed = parse_clauses(nq_text, units)
    targets = defaultdict(list)  # (quận, khóa phường cũ) -> [(phường mới, mức phủ, khoản)]
    for clause, district, key, code, target in parsed:
        targets[district, key].append((target, code, clause))
    units.setdefault("Huyện Côn Đảo", {"con dao": "Huyện Côn Đảo"})
    for name, district in UNCHANGED.items():
        targets[district, normalize_vn_key(name)].append((name, "KHONG_DOI", 164))
    uncovered = [(d, n) for d, wards in units.items() for k, n in wards.items() if (d, k) not in targets]
    if uncovered:
        raise ValueError(f"Phường cũ chưa có phường mới: {uncovered}")

    rows, labels = [], {(d, k): n for d, wards in units.items() for k, n in wards.items()}

    def add(district, ward, options, source):
        key = f"{normalize_vn_key(district)}|{normalize_vn_key(ward)}"
        merged = {}
        for target, code, clause in options:
            merged.setdefault(target, (code, clause))
        tally = votes.get(key, {})
        # Phường chính: đa số tin ghi cả hai địa chỉ; hòa hoặc không có tin thì ưu tiên phường cùng tên, rồi thứ tự khoản.
        ranked = sorted(merged, key=lambda t: (-tally.get(normalize_vn_key(t), 0), normalize_vn_key(t) != normalize_vn_key(ward), merged[t][1]))
        for target in merged:
            code, clause = merged[target]
            rows.append({"old_district": district, "old_ward": ward, "new_ward_name": target, "coverage": code,
                         "is_main": int(target == ranked[0]), "main_votes": tally.get(normalize_vn_key(target), 0) if len(merged) > 1 else "",
                         "source": source, "clause": clause})

    for (district, key), options in sorted(targets.items(), key=lambda item: (item[1][0][2], item[0])):
        add(district, labels[district, key], options, NQ1685)
    known = set(targets)
    for source, district, olds, successors in sorted(EARLIER, key=lambda item: item[0], reverse=True):
        options = [option for s in successors for option in targets[district, normalize_vn_key(s)]]
        for old in olds:
            if (district, normalize_vn_key(old)) in known:
                raise ValueError(f"{district} {old} vẫn còn trong danh mục trước 01/7/2025")
            targets[district, normalize_vn_key(old)] = options
            add(district, ward_label(old) if old.isdigit() else f"Phường {old}", options, source)
    for district, variant, official in SPELLING:
        add(district, variant, targets[district, normalize_vn_key(official)], "Cách viết khác")
        targets[district, normalize_vn_key(variant)] = targets[district, normalize_vn_key(official)]

    # Tin dùng thẳng tên phường mới, có hoặc không kèm quận cũ.
    new_names = {}
    for (district, _), options in list(targets.items()):
        for target, _, clause in options:
            new_names.setdefault(target, clause)
            if (district, normalize_vn_key(target)) not in targets:
                targets[district, normalize_vn_key(target)] = [(target, "TEN_MOI", clause)]
                add(district, target, [(target, "TEN_MOI", clause)], NQ1685)
    for target, clause in sorted(new_names.items(), key=lambda item: item[1]):
        add("", target, [(target, "TEN_MOI", clause)], NQ1685)
    # Không có quận: chỉ nhận tên cũ xuất hiện đúng một nơi và không trùng tên phường mới nào.
    owners = defaultdict(set)
    for district, key in targets:
        owners[key].add(district)
    new_keys = {normalize_vn_key(name) for name in new_names}
    by_key = {(normalize_vn_key(r["old_district"]), normalize_vn_key(r["old_ward"])): r["old_ward"] for r in rows}
    for key, districts in sorted(owners.items()):
        if len(districts) == 1 and key not in new_keys and not key.isdigit():
            district = next(iter(districts))
            votes[f"|{key}"] = votes.get(f"{normalize_vn_key(district)}|{key}", {})
            add("", by_key[normalize_vn_key(district), key], targets[district, key], NQ1685)
    return rows


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--nq1685", required=True, type=Path)
    parser.add_argument("--units", required=True, nargs="+", type=Path)
    parser.add_argument("--votes", type=Path)
    parser.add_argument("--output", type=Path, default=OUTPUT)
    args = parser.parse_args()
    votes = json.loads(args.votes.read_text(encoding="utf-8")) if args.votes else {}
    rows = build(args.nq1685.read_text(encoding="utf-8"), load_units(args.units), votes)
    with args.output.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, FIELDS, lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)
    pairs = {(r["old_district"], r["old_ward"]) for r in rows}
    print(json.dumps({"rows": len(rows), "old_pairs": len(pairs), "new_wards": len({r["new_ward_name"] for r in rows}),
                      "split_pairs": len({(r["old_district"], r["old_ward"]) for r in rows if not r["is_main"]})}, ensure_ascii=False))


if __name__ == "__main__":
    main()
