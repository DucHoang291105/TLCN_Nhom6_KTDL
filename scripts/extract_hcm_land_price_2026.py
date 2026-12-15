"""Extract HCM City 2026 Land Price Tables (NQ 87/2025/NQ-HĐND) from 12 Công báo PDFs to CSV.

Uses exact pixel gridline detection on each rendered PDF page combined with the
embedded OCR word bounding boxes so multi-line cells, vertically centered text,
and page-break continuations are assigned to the exact (row, column) cell.
"""

from __future__ import annotations

import csv
import json
import re
import time
from collections import defaultdict
from pathlib import Path
from typing import Any

import numpy as np
import pymupdf

PDF_ORDER = [
    "62-63.pdf",
    "64-65.pdf",
    "66-67.pdf",
    "68-69.pdf",
    "70-71.pdf",
    "72-73.pdf",
    "74-75.pdf",
    "76-77.pdf",
    "78-79.pdf",
    "80-81.pdf",
    "82-83.pdf",
    "84-85.pdf",
]

APPENDIX_TO_ZONE = {
    "Phụ lục II": "hcm_old",
    "Phụ lục III": "binh_duong_old",
    "Phụ lục IV": "brvt_old",
    "Phụ lục V": "shtp",
}

DPI = 100
PT_PER_PX = 72.0 / DPI


def group_runs(indices: np.ndarray, max_gap: int = 2) -> list[float]:
    if len(indices) == 0:
        return []
    groups: list[list[int]] = [[int(indices[0])]]
    for idx in indices[1:]:
        val = int(idx)
        if val <= groups[-1][-1] + max_gap:
            groups[-1].append(val)
        else:
            groups.append([val])
    return [sum(g) / len(g) for g in groups]


def detect_table_blocks(dark: np.ndarray) -> list[tuple[list[float], list[float]]]:
    """Return list of (h_lines_px, v_lines_px) for each bordered table on the page."""
    h, w = dark.shape
    # Ignore page header above y=72pt (header rule sits around y=65-67pt)
    y_min_px = int(72.0 / PT_PER_PX)
    row_frac = dark[y_min_px:, :].mean(axis=1)
    h_idx = np.where(row_frac > 0.58)[0] + y_min_px
    h_lines = group_runs(h_idx, max_gap=3)
    if len(h_lines) < 2:
        return []

    # Split horizontal lines into contiguous table blocks based on vertical border presence
    blocks_h: list[list[float]] = [[h_lines[0]]]
    for y_next in h_lines[1:]:
        y_prev = blocks_h[-1][-1]
        y0 = int(y_prev) + 3
        y1 = int(y_next) - 3
        if y1 <= y0:
            blocks_h[-1].append(y_next)
            continue
        strip = dark[y0:y1, :]
        # Check if left and right outer vertical borders exist across this band
        col_frac = strip.mean(axis=0)
        n_v = len(group_runs(np.where(col_frac > 0.70)[0], max_gap=3))
        if n_v >= 2:
            blocks_h[-1].append(y_next)
        else:
            blocks_h.append([y_next])

    tables: list[tuple[list[float], list[float]]] = []
    for bh in blocks_h:
        if len(bh) < 2:
            continue
        y_top = int(bh[0])
        y_bot = int(bh[-1])
        if y_bot - y_top < 20:
            continue
        col_frac = dark[y_top:y_bot, :].mean(axis=0)
        # Keep vertical lines that span at least 45% of the table height
        v_idx = np.where(col_frac > 0.45)[0]
        v_lines = group_runs(v_idx, max_gap=3)
        # Filter out spurious border noise near page edges
        v_lines = [x for x in v_lines if 20 < x * PT_PER_PX < 575]
        if len(v_lines) >= 3:
            tables.append((bh, v_lines))
    return tables


def join_cell_words(words: list[tuple[float, float, float, float, str]]) -> str:
    if not words:
        return ""
    # Sort into visual lines (y tolerance ~6pt), then left-to-right
    words_sorted = sorted(words, key=lambda w: (w[1], w[0]))
    lines: list[list[tuple[float, float, float, float, str]]] = []
    for w in words_sorted:
        if not lines or abs(w[1] - lines[-1][0][1]) > 6.5:
            lines.append([w])
        else:
            lines[-1].append(w)
    parts: list[str] = []
    for line in lines:
        line.sort(key=lambda w: w[0])
        parts.append(" ".join(w[4] for w in line))
    text = " ".join(parts)
    text = re.sub(r"\s+", " ", text).strip()
    return text


def parse_price_thousand_vnd(raw: str) -> tuple[int | None, bool]:
    """Parse Vietnamese thousand-separated integer (unit: 1,000 VND/m2).

    Returns (value_in_vnd, is_error).
    """
    s = raw.strip()
    if not s or s in {"-", "—", "–", "_"}:
        return None, False
    # Clean common OCR glitches inside numeric cells
    cleaned = s.replace(" ", "").replace(",", ".")
    cleaned = cleaned.replace("O", "0").replace("o", "0").replace("l", "1").replace("I", "1")
    cleaned = re.sub(r"^\.+|\.+$", "", cleaned)
    if re.fullmatch(r"\d{1,3}(\.\d{3})*", cleaned):
        val_k = int(cleaned.replace(".", ""))
        return val_k * 1000, False
    # Sometimes OCR omits the dot on 3-6 digit numbers
    if re.fullmatch(r"\d{3,6}", cleaned):
        return int(cleaned) * 1000, False
    # Fallback: extract unambiguous Vietnamese thousand-separated price surrounded by OCR noise
    m = re.search(r"\b(\d{1,3}(?:\.\d{3})+)\b", s.replace(",", "."))
    if m:
        return int(m.group(1).replace(".", "")) * 1000, False
    return None, True


def parse_stt(raw: str) -> int | None:
    s = raw.strip().replace(" ", "")
    s = s.replace("O", "0").replace("o", "0").replace("l", "1").replace("I", "1")
    s = re.sub(r"[^\d]", "", s)
    if s.isdigit():
        return int(s)
    return None


def is_header_row(cells: list[str]) -> bool:
    joined = " ".join(cells).lower()
    if any(tok in joined for tok in ("tên đường", "đoạn đường", "giá đất", "đất ở", "thương mại")):
        return True
    # Row containing column numbers (1) (2) (3) (4)...
    if "(1)" in cells[0] or (len(cells) > 1 and "(2)" in cells[1]):
        return True
    return False


def scan_heading_in_band(
    words: list[tuple[float, float, float, float, str]],
    y_min_pt: float,
    y_max_pt: float,
) -> tuple[str | None, str | None]:
    """Scan text band above a table for Phụ lục II/III/IV/V and BẢNG GIÁ ĐẤT ..."""
    band = [w for w in words if y_min_pt <= (w[1] + w[3]) / 2.0 <= y_max_pt]
    if not band:
        return None, None
    band.sort(key=lambda w: (w[1], w[0]))
    lines: list[list[tuple[float, float, float, float, str]]] = []
    for w in band:
        if not lines or abs(w[1] - lines[-1][0][1]) > 7.0:
            lines.append([w])
        else:
            lines[-1].append(w)
    text_lines = [" ".join(w[4] for w in sorted(ln, key=lambda x: x[0])) for ln in lines]

    appendix: str | None = None
    ward: str | None = None
    for idx, line in enumerate(text_lines):
        m_app = re.search(r"Phụ\s+lục\s+(II|III|IV|V)\b", line, flags=re.IGNORECASE)
        if m_app:
            appendix = f"Phụ lục {m_app.group(1).upper()}"
        if "BẢNG GIÁ ĐẤT" in line.upper():
            # Sometimes ward title wraps onto next line before "(Ban hành kèm theo..."
            title = line.strip()
            if idx + 1 < len(text_lines) and not text_lines[idx + 1].strip().startswith("("):
                nxt = text_lines[idx + 1].strip()
                if nxt and not nxt.lower().startswith("đơn vị"):
                    title = f"{title} {nxt}"
            ward = re.sub(r"^BẢNG\s+GIÁ\s+ĐẤT\s+", "", title, flags=re.IGNORECASE).strip()
            ward = re.sub(r"\s+", " ", ward)
    return appendix, ward


def extract_all(pdf_dir: Path) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    t0 = time.perf_counter()
    rows_out: list[dict[str, Any]] = []
    price_parse_errors: list[dict[str, Any]] = []
    skipped_tables: list[dict[str, Any]] = []

    current_appendix: str | None = None
    current_ward: str | None = None
    started = False
    pages_processed = 0

    for pdf_name in PDF_ORDER:
        pdf_path = pdf_dir / pdf_name
        if not pdf_path.exists():
            raise FileNotFoundError(f"Missing expected PDF: {pdf_path}")
        doc = pymupdf.open(pdf_path)

        for p_idx, page in enumerate(doc):
            pages_processed += 1
            p_num = p_idx + 1
            raw_words = page.get_text("words")
            # Deduplicate identical OCR words rendered twice at the same coordinates
            seen_words: set[tuple[float, float, str]] = set()
            words: list[tuple[float, float, float, float, str]] = []
            for w in raw_words:
                key = (round(w[0], 1), round(w[1], 1), w[4])
                if key not in seen_words:
                    seen_words.add(key)
                    words.append((w[0], w[1], w[2], w[3], w[4]))

            # Quick check before Phu luc II starts
            if not started:
                app, ward = scan_heading_in_band(words, 65.0, 840.0)
                if app == "Phụ lục II" and ward:
                    started = True
                else:
                    continue

            pix = page.get_pixmap(dpi=DPI, colorspace=pymupdf.csGRAY)
            arr = np.frombuffer(pix.samples, dtype=np.uint8).reshape(pix.height, pix.width)
            dark = arr < 185

            blocks = detect_table_blocks(dark)
            prev_band_y = 68.0

            for h_px, v_px in blocks:
                h_pt = [y * PT_PER_PX for y in h_px]
                v_pt = [x * PT_PER_PX for x in v_px]

                # Check heading above this table block
                app, ward = scan_heading_in_band(words, prev_band_y, h_pt[0] + 2.0)
                if app:
                    current_appendix = app
                if ward:
                    current_ward = ward
                prev_band_y = h_pt[-1]

                n_cols = len(v_pt) - 1
                if n_cols not in (6, 7):
                    skipped_tables.append(
                        {"pdf": pdf_name, "page": p_num, "n_cols": n_cols, "ward": current_ward}
                    )
                    continue

                if not current_appendix or not current_ward:
                    continue

                # Assign words inside this table to (row, col)
                n_rows = len(h_pt) - 1
                grid: list[list[list[tuple[float, float, float, float, str]]]] = [
                    [[] for _ in range(n_cols)] for _ in range(n_rows)
                ]
                y_top, y_bot = h_pt[0], h_pt[-1]
                x_left, x_right = v_pt[0], v_pt[-1]

                for w in words:
                    cx = (w[0] + w[2]) / 2.0
                    cy = (w[1] + w[3]) / 2.0
                    if not (y_top - 1.0 <= cy <= y_bot + 1.0 and x_left - 2.0 <= cx <= x_right + 2.0):
                        continue
                    # Find row index
                    r_idx = -1
                    for r in range(n_rows):
                        if h_pt[r] - 1.0 <= cy <= h_pt[r + 1] + 1.0:
                            r_idx = r
                            break
                    # Find col index
                    c_idx = -1
                    for c in range(n_cols):
                        if v_pt[c] - 2.0 <= cx <= v_pt[c + 1] + 2.0:
                            c_idx = c
                            break
                    if r_idx >= 0 and c_idx >= 0:
                        grid[r_idx][c_idx].append(w)

                for r in range(n_rows):
                    cells = [join_cell_words(grid[r][c]) for c in range(n_cols)]
                    if not any(cells):
                        continue
                    if is_header_row(cells):
                        continue

                    if n_cols == 7:
                        raw_stt, street, seg_from, seg_to, raw_res, raw_com, raw_ind = cells
                    else:
                        # Phụ lục V (Khu Công nghệ cao): 6 columns (no residential column)
                        raw_stt, street, seg_from, seg_to, raw_com, raw_ind = cells
                        raw_res = ""

                    stt_val = parse_stt(raw_stt)
                    res_vnd, res_err = parse_price_thousand_vnd(raw_res)
                    com_vnd, com_err = parse_price_thousand_vnd(raw_com)
                    ind_vnd, ind_err = parse_price_thousand_vnd(raw_ind)

                    # Continuation of previous row across page break
                    if (
                        stt_val is None
                        and res_vnd is None
                        and com_vnd is None
                        and ind_vnd is None
                        and not (res_err or com_err or ind_err)
                        and rows_out
                        and rows_out[-1]["ward_name"] == current_ward
                    ):
                        prev = rows_out[-1]
                        if street:
                            prev["street_name"] = f"{prev['street_name']} {street}".strip()
                        if seg_from:
                            prev["segment_from"] = f"{prev['segment_from']} {seg_from}".strip()
                        if seg_to:
                            prev["segment_to"] = f"{prev['segment_to']} {seg_to}".strip()
                        continue

                    # Ignore stray footer / note rows without stt and without prices
                    if stt_val is None and res_vnd is None and com_vnd is None and ind_vnd is None:
                        continue

                    if res_err or com_err or ind_err:
                        price_parse_errors.append(
                            {
                                "pdf": pdf_name,
                                "page": p_num,
                                "ward": current_ward,
                                "stt": raw_stt,
                                "street": street,
                                "raw_prices": [raw_res, raw_com, raw_ind],
                            }
                        )

                    # Carry forward street_name when PDF leaves it blank for multi-segment street
                    if not street and rows_out and rows_out[-1]["ward_name"] == current_ward:
                        street = rows_out[-1]["street_name"]

                    rows_out.append(
                        {
                            "appendix": current_appendix,
                            "zone_group": APPENDIX_TO_ZONE.get(current_appendix, "unknown"),
                            "ward_name": current_ward,
                            "stt": stt_val,
                            "street_name": street,
                            "segment_from": seg_from,
                            "segment_to": seg_to,
                            "residential_price_vnd_m2": res_vnd,
                            "residential_price_million_m2": (
                                round(res_vnd / 1_000_000.0, 6) if res_vnd is not None else None
                            ),
                            "commercial_price_vnd_m2": com_vnd,
                            "industrial_price_vnd_m2": ind_vnd,
                            "source_pdf": pdf_name,
                            "page_number": p_num,
                        }
                    )

    elapsed = round(time.perf_counter() - t0, 2)

    # Compute QA summary
    by_ward: dict[str, list[dict[str, Any]]] = defaultdict(list)
    by_appendix: dict[str, int] = defaultdict(int)
    res_prices: list[int] = []
    for row in rows_out:
        by_ward[row["ward_name"]].append(row)
        by_appendix[row["appendix"]] += 1
        if row["residential_price_vnd_m2"] is not None:
            res_prices.append(row["residential_price_vnd_m2"])

    stt_gaps: list[dict[str, Any]] = []
    missing_stt_rows = 0
    for w_name, w_rows in by_ward.items():
        stts = [r["stt"] for r in w_rows if r["stt"] is not None]
        missing_stt_rows += sum(1 for r in w_rows if r["stt"] is None)
        if stts:
            expected_max = max(stts)
            missing = sorted(set(range(1, expected_max + 1)) - set(stts))
            if missing:
                stt_gaps.append(
                    {
                        "ward_name": w_name,
                        "row_count": len(w_rows),
                        "max_stt": expected_max,
                        "missing_count": len(missing),
                        "sample_missing": missing[:10],
                    }
                )

    res_arr = np.array(res_prices, dtype=np.int64) if res_prices else np.array([], dtype=np.int64)
    qa = {
        "elapsed_seconds": elapsed,
        "pages_processed": pages_processed,
        "total_rows": len(rows_out),
        "unique_wards": len(by_ward),
        "rows_by_appendix": dict(by_appendix),
        "residential_price_non_null": len(res_prices),
        "residential_price_min_vnd_m2": int(res_arr.min()) if len(res_arr) else None,
        "residential_price_median_vnd_m2": int(np.median(res_arr)) if len(res_arr) else None,
        "residential_price_max_vnd_m2": int(res_arr.max()) if len(res_arr) else None,
        "missing_stt_rows": missing_stt_rows,
        "price_parse_error_count": len(price_parse_errors),
        "price_parse_errors_sample": price_parse_errors[:20],
        "skipped_non_street_tables_count": len(skipped_tables),
        "skipped_non_street_tables_sample": skipped_tables[:10],
        "wards_with_stt_gaps_count": len(stt_gaps),
        "wards_with_stt_gaps_sample": stt_gaps[:15],
    }
    return rows_out, qa


def main() -> None:
    import hashlib

    root = Path(__file__).resolve().parents[1]
    pdf_dir = root / "data/reference/hcm_land_price_2026"
    out_csv = root / "config/land_price_hcm_2026.csv"
    out_manifest = root / "config/land_price_hcm_2026_manifest.json"
    out_qa = pdf_dir / "extraction_qa_report.json"

    rows, qa = extract_all(pdf_dir)

    clean_rows = []
    for r in rows:
        if (
            r["residential_price_vnd_m2"] is None
            and r["commercial_price_vnd_m2"] is None
            and r["industrial_price_vnd_m2"] is None
        ):
            continue
        clean_rows.append(
            {
                "land_price_row_id": len(clean_rows) + 1,
                "appendix": r["appendix"],
                "zone_group": r["zone_group"],
                "ward_name": r["ward_name"],
                "stt": r["stt"],
                "street_name": r["street_name"],
                "segment_from": r["segment_from"],
                "segment_to": r["segment_to"],
                "residential_price_vnd_m2": r["residential_price_vnd_m2"],
                "commercial_price_vnd_m2": r["commercial_price_vnd_m2"],
                "industrial_price_vnd_m2": r["industrial_price_vnd_m2"],
                "cong_bao_issue": r["source_pdf"].replace(".pdf", "").replace("-", "+"),
                "source_pdf": r["source_pdf"],
                "page_number": r["page_number"],
            }
        )

    fieldnames = [
        "land_price_row_id",
        "appendix",
        "zone_group",
        "ward_name",
        "stt",
        "street_name",
        "segment_from",
        "segment_to",
        "residential_price_vnd_m2",
        "commercial_price_vnd_m2",
        "industrial_price_vnd_m2",
        "cong_bao_issue",
        "source_pdf",
        "page_number",
    ]
    out_csv.parent.mkdir(parents=True, exist_ok=True)
    with out_csv.open("w", encoding="utf-8", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames, lineterminator="\n")
        writer.writeheader()
        writer.writerows(clean_rows)

    def _sha256(path: Path) -> str:
        h = hashlib.sha256()
        with path.open("rb") as fh:
            for chunk in iter(lambda: fh.read(1 << 20), b""):
                h.update(chunk)
        return h.hexdigest()

    pdf_entries = []
    for fn in PDF_ORDER:
        p = pdf_dir / fn
        doc = pymupdf.open(p)
        pdf_entries.append(
            {
                "filename": fn,
                "cong_bao_issue": fn.replace(".pdf", "").replace("-", "+"),
                "size_bytes": p.stat().st_size,
                "pages": len(doc),
                "sha256": _sha256(p),
            }
        )

    ward_counts: dict[str, int] = defaultdict(int)
    app_counts: dict[str, int] = defaultdict(int)
    for r in clean_rows:
        ward_counts[r["ward_name"]] += 1
        app_counts[r["appendix"]] += 1

    manifest = {
        "resolution": "87/2025/NQ-HĐND",
        "effective_date": "2026-01-01",
        "pdf_count": len(pdf_entries),
        "total_pages": sum(e["pages"] for e in pdf_entries),
        "pdfs": pdf_entries,
        "output_csv": "config/land_price_hcm_2026.csv",
        "output_csv_sha256": hashlib.sha256(out_csv.read_bytes().replace(b"\r\n", b"\n")).hexdigest(),
        "total_priced_rows": len(clean_rows),
        "unique_wards": len(ward_counts),
        "rows_by_appendix": dict(app_counts),
        "ward_row_counts": dict(sorted(ward_counts.items())),
    }
    out_manifest.write_text(json.dumps(manifest, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    out_qa.write_text(json.dumps(qa, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(qa, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
