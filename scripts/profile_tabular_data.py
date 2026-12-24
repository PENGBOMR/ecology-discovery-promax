#!/usr/bin/env python3
"""Zero-dependency read-only tabular structure profiler for ecology-discovery-promax.

Inspects .csv/.tsv and .xlsx files using the Python 3.10+ standard library only
(csv, zipfile, xml.etree.ElementTree, math, random, statistics, json, argparse).
Outputs deterministic UTF-8 JSON to stdout containing structural metadata,
missingness (including optional group-concentrated missingness), effective
distinct levels per column, normalized .xlsx cell formulas (including shared
formulas), hidden sheets/rows/columns warnings, censoring/sentinel warnings, and
display-precision-checked two-operand candidate algebraic structures
(contiguous/subset constant-sum closures, A ~= B +/- C, and scaled product/ratio
A ~= k * B * C contrasted against a fixed-seed random-permutation null).

Privacy & scope guarantees:
- Strictly read-only; never modifies input files or opens network sockets.
- Outputs no data rows; min, median, and max summary statistics are omitted for
  columns recognized as coordinates or listed in --redact.
- Outputs candidate structural hints only—never scientific or causal verdicts.
"""

from __future__ import annotations

import argparse
import csv
import io
import json
import math
import os
import random
import re
import statistics
import sys
import xml.etree.ElementTree as ET
import zipfile
from pathlib import Path
from typing import Any

SCHEMA_VERSION = "0.1-trial"
MAX_FILE_BYTES = 100 * 1024 * 1024
MAX_XML_UNCOMPRESSED_BYTES = 250 * 1024 * 1024
MAX_SCAN_NUMERIC_COLS = 25
MIN_COMPLETE_ROWS_FOR_RELATIONS = 20
SCREEN_SAMPLE_ROWS = 200
PERMUTATION_SEED = 20260101

MISSING_TOKENS = {
    "",
    "na",
    "n/a",
    "#n/a",
    "nan",
    "null",
    "none",
    ".",
    "nodata",
    "missing",
    "-",
    "--",
    "#value!",
    "#div/0!",
    "#ref!",
    "#name?",
}

SENTINEL_NUMERIC_VALUES = {-9999.0, -999.0, -99.0, -99999.0, 9999.0, 99999.0}

COORD_NAME_RE = re.compile(
    r"(?:"
    r"^(?:x|y)$"
    r"|(?:^|[_\s.\-(])(lat|latitude|lon|long|lng|longitude|utm_[xyen]|point_[xy]|x_coord|y_coord|easting|northing)(?:$|[_\s.\-()\[\]°])"
    r"|decimallatitude|decimallongitude|经度|纬度|东经|北纬"
    r")",
    re.IGNORECASE,
)
CELL_REF_RE = re.compile(r"^([A-Za-z]+)(\d+)$")
FORMULA_ROW_NORM_RE = re.compile(r"(\$?[A-Za-z]+)\$?\d+")
STRUCTURAL_ID_OR_DESIGN_COL_RE = re.compile(
    r"(?:^|[_\s.\-])(id|site|sites|plot|plots|block|blocks|watershed|watersheds|catchment|catchments|"
    r"station|stations|transect|transects|mesocosm|mesocosms|chamber|chambers|year|date|time|period|"
    r"season|treatment|group|replicate|rep|stratum|strata)(?:$|[_\s.\-])|样地|站点|区组|流域|年份|日期|处理",
    re.IGNORECASE,
)


def _is_missing_token(raw: str) -> bool:
    return raw.strip().lower() in MISSING_TOKENS


def _col_letters_to_index(letters: str) -> int:
    idx = 0
    for ch in letters.upper():
        idx = idx * 26 + (ord(ch) - ord("A") + 1)
    return idx - 1


def _parse_float_token(raw: str) -> tuple[float, float, bool] | None:
    """Return (value, display_half_step, is_integer_literal) or None."""
    s = raw.strip()
    if _is_missing_token(s) or "_" in s or s.endswith("%"):
        return None
    try:
        val = float(s)
    except ValueError:
        return None
    if not math.isfinite(val):
        return None

    lower = s.lower()
    is_int_lit = False
    if "e" in lower:
        mantissa, exp_str = lower.split("e", 1)
        try:
            exp = int(exp_str)
        except ValueError:
            exp = 0
        decimals = len(mantissa.split(".")[1]) if "." in mantissa else 0
        half_step = 0.5 * (10.0 ** (exp - decimals))
    elif "." in s:
        decimals = len(s.split(".", 1)[1])
        half_step = 0.5 * (10.0 ** (-decimals))
    else:
        is_int_lit = True
        half_step = 1e-9
    return val, max(half_step, abs(val) * 1e-11, 1e-12), is_int_lit


def _normalize_headers_and_rows(
    all_rows: list[list[str]], header_row_1based: int | None, warnings: list[str]
) -> tuple[list[str], list[list[str]]]:
    if not all_rows:
        return [], []
    explicit_header = header_row_1based is not None
    req_row = header_row_1based if header_row_1based is not None else 1
    h_idx = max(0, req_row - 1)
    if h_idx >= len(all_rows):
        warnings.append(
            f"Requested --header-row {req_row} exceeds non-empty row count {len(all_rows)}; defaulted to row 1."
        )
        h_idx = 0
        explicit_header = False

    max_width = max(len(r) for r in all_rows[h_idx:])
    raw_header = list(all_rows[h_idx])
    if len(raw_header) < max_width:
        warnings.append(
            f"Header row width ({len(raw_header)}) is narrower than widest data row ({max_width}); padded extra columns instead of truncating data."
        )
        raw_header.extend([""] * (max_width - len(raw_header)))

    non_empty_header_cells = [c.strip() for c in raw_header if c.strip()]
    numeric_header_cells = [c for c in non_empty_header_cells if _parse_float_token(c) is not None]
    data_start = h_idx + 1
    if (
        not explicit_header
        and non_empty_header_cells
        and (len(numeric_header_cells) / len(non_empty_header_cells) > 0.5)
    ):
        warnings.append(
            "Over half of first-row cells look numeric (pass --header-row 1 to force row 1 as headers, e.g., year columns); assigned generic names (col_1..col_N) and retained row 1 as data."
        )
        headers = [f"col_{i + 1}" for i in range(max_width)]
        data_start = h_idx
    else:
        headers = [c.strip() or f"unnamed_col_{i + 1}" for i, c in enumerate(raw_header)]

    seen: dict[str, int] = {}
    unique_headers: list[str] = []
    for h in headers:
        cnt = seen.get(h, 0) + 1
        seen[h] = cnt
        unique_headers.append(h if cnt == 1 else f"{h}__{cnt}")
    if len(seen) < len(headers):
        warnings.append("Duplicate column headers detected; disambiguated with positional suffixes.")

    data_rows: list[list[str]] = []
    ragged = 0
    for r in all_rows[data_start:]:
        if len(r) != max_width:
            ragged += 1
            r = list(r) + [""] * (max_width - len(r)) if len(r) < max_width else list(r[:max_width])
        data_rows.append(r)
    if ragged:
        warnings.append(f"{ragged} row(s) had ragged column counts relative to table width {max_width}.")
    return unique_headers, data_rows


def _read_csv(
    path: Path, encoding: str | None, header_row: int | None
) -> tuple[list[str], list[list[str]], list[dict[str, Any]], list[str]]:
    warnings: list[str] = []
    raw_bytes = path.read_bytes()
    text: str | None = None
    used_enc = encoding or "utf-8"
    enc_candidates = [encoding] if encoding else ["utf-8-sig", "utf-8", "gb18030", "cp1252", "latin-1"]
    for enc in enc_candidates:
        if not enc:
            continue
        try:
            text = raw_bytes.decode(enc)
            used_enc = enc
            break
        except UnicodeDecodeError:
            continue
    if text is None:
        raise ValueError(f"Unable to decode CSV bytes using encoding '{encoding or 'auto'}'.")
    if used_enc not in ("utf-8-sig", "utf-8"):
        warnings.append(f"Decoded CSV using encoding '{used_enc}'; verify non-ASCII column names.")

    sample = text[:8192]
    try:
        dialect = csv.Sniffer().sniff(sample, delimiters=",;\t|")
        delimiter = dialect.delimiter
    except csv.Error:
        delimiter = "\t" if path.suffix.lower() == ".tsv" else ","

    reader = csv.reader(io.StringIO(text), delimiter=delimiter)
    all_rows = [row for row in reader if any(cell.strip() for cell in row)]
    if not all_rows:
        return [], [], [], ["CSV contains no non-empty rows."]
    headers, data_rows = _normalize_headers_and_rows(all_rows, header_row, warnings)
    return headers, data_rows, [], warnings


def _strip_ns(tag: str) -> str:
    return tag.rsplit("}", 1)[-1] if "}" in tag else tag


def _read_xlsx(
    path: Path, target_sheet: str | None, header_row: int | None
) -> tuple[str, list[dict[str, Any]], list[str], list[list[str]], list[dict[str, Any]], list[str]]:
    warnings: list[str] = []
    formulas_found: list[dict[str, Any]] = []
    with zipfile.ZipFile(path, "r") as zf:
        total_uncompressed = sum(info.file_size for info in zf.infolist())
        if total_uncompressed > MAX_XML_UNCOMPRESSED_BYTES:
            raise ValueError("XLSX uncompressed XML size exceeds safety budget.")

        shared_strings: list[str] = []
        if "xl/sharedStrings.xml" in zf.namelist():
            ss_root = ET.fromstring(zf.read("xl/sharedStrings.xml"))
            for si in ss_root:
                if _strip_ns(si.tag) == "si":
                    parts = [node.text or "" for node in si.iter() if _strip_ns(node.tag) == "t"]
                    shared_strings.append("".join(parts))

        if "xl/workbook.xml" not in zf.namelist():
            raise ValueError("Malformed XLSX: missing xl/workbook.xml")

        rels_map: dict[str, str] = {}
        if "xl/_rels/workbook.xml.rels" in zf.namelist():
            rels_root = ET.fromstring(zf.read("xl/_rels/workbook.xml.rels"))
            for rel in rels_root:
                if _strip_ns(rel.tag) == "Relationship":
                    rid = rel.attrib.get("Id", "")
                    target = rel.attrib.get("Target", "").lstrip("/")
                    if target and not target.startswith("xl/"):
                        target = f"xl/{target}"
                    rels_map[rid] = target

        wb_root = ET.fromstring(zf.read("xl/workbook.xml"))
        sheets_meta: list[dict[str, Any]] = []
        for elem in wb_root.iter():
            if _strip_ns(elem.tag) == "sheet":
                name = elem.attrib.get("name", "")
                state = elem.attrib.get("state", "visible")
                rid = next((v for k, v in elem.attrib.items() if k.endswith("id")), "")
                xml_target = rels_map.get(rid, f"xl/worksheets/sheet{len(sheets_meta) + 1}.xml")
                sheets_meta.append({"name": name, "state": state, "xml_path": xml_target})
                if state != "visible":
                    warnings.append(f"Hidden worksheet present: '{name}' (state={state}).")

        if not sheets_meta:
            raise ValueError("XLSX contains no worksheets.")

        chosen = None
        if target_sheet:
            chosen = next((sm for sm in sheets_meta if sm["name"] == target_sheet), None)
            if chosen is None:
                raise ValueError(f"Requested sheet '{target_sheet}' not found.")
        else:
            chosen = next((sm for sm in sheets_meta if sm["state"] == "visible"), sheets_meta[0])

        sheet_path = chosen["xml_path"]
        if sheet_path not in zf.namelist():
            raise ValueError(f"Worksheet XML '{sheet_path}' missing from archive.")

        ws_root = ET.fromstring(zf.read(sheet_path))
        hidden_cols = 0
        hidden_rows = 0
        grid: dict[int, dict[int, str]] = {}
        max_col = -1
        shared_formula_masters: dict[str, str] = {}
        formula_norm_by_col: dict[int, set[str]] = {}
        formula_examples_by_col: dict[int, list[str]] = {}
        formula_count_by_col: dict[int, int] = {}
        uncached_formula_cells = 0

        for elem in ws_root:
            etag = _strip_ns(elem.tag)
            if etag == "cols":
                for col_el in elem:
                    if col_el.attrib.get("hidden") in {"1", "true"}:
                        cmin = int(col_el.attrib.get("min", "1"))
                        cmax = int(col_el.attrib.get("max", str(cmin)))
                        hidden_cols += max(1, cmax - cmin + 1)
            elif etag == "sheetData":
                for row_el in elem:
                    if _strip_ns(row_el.tag) != "row":
                        continue
                    if row_el.attrib.get("hidden") in {"1", "true"}:
                        hidden_rows += 1
                    r_idx = int(row_el.attrib.get("r", str(len(grid) + 1))) - 1
                    row_map = grid.setdefault(r_idx, {})
                    seq_col = 0
                    for c_el in row_el:
                        if _strip_ns(c_el.tag) != "c":
                            continue
                        ref = c_el.attrib.get("r", "")
                        m = CELL_REF_RE.match(ref)
                        c_idx = _col_letters_to_index(m.group(1)) if m else seq_col
                        seq_col = c_idx + 1
                        ctype = c_el.attrib.get("t", "")
                        has_f = False
                        f_raw = ""
                        f_si: str | None = None
                        v_text: str | None = None
                        inline_parts: list[str] = []
                        for child in c_el:
                            ctag = _strip_ns(child.tag)
                            if ctag == "f":
                                has_f = True
                                f_raw = (child.text or "").strip()
                                f_si = child.attrib.get("si")
                            elif ctag == "v":
                                v_text = child.text or ""
                            elif ctag == "is":
                                inline_parts = [
                                    n.text or "" for n in child.iter() if _strip_ns(n.tag) == "t"
                                ]
                        if has_f:
                            if f_raw:
                                norm_f = FORMULA_ROW_NORM_RE.sub(r"\1{ROW}", f_raw)
                                if f_si is not None:
                                    shared_formula_masters[f_si] = norm_f
                                ex_display = f_raw
                            elif f_si is not None:
                                norm_f = shared_formula_masters.get(f_si, f"<shared_formula:{f_si}>")
                                ex_display = norm_f
                            else:
                                norm_f = "<empty_formula>"
                                ex_display = norm_f

                            formula_norm_by_col.setdefault(c_idx, set()).add(norm_f)
                            ex_list = formula_examples_by_col.setdefault(c_idx, [])
                            if ex_display not in ex_list and len(ex_list) < 2:
                                ex_list.append(ex_display)
                            formula_count_by_col[c_idx] = formula_count_by_col.get(c_idx, 0) + 1
                            if v_text is None and not inline_parts:
                                uncached_formula_cells += 1

                        if ctype == "s" and v_text is not None:
                            try:
                                val = shared_strings[int(v_text)]
                            except (ValueError, IndexError):
                                val = ""
                        elif ctype == "inlineStr":
                            val = "".join(inline_parts)
                        elif ctype == "b" and v_text is not None:
                            val = "TRUE" if v_text == "1" else "FALSE"
                        elif ctype == "e":
                            val = ""
                        else:
                            val = v_text or ""

                        if val.strip() or has_f:
                            max_col = max(max_col, c_idx)
                            row_map[c_idx] = val

        if hidden_cols:
            warnings.append(f"Active worksheet '{chosen['name']}' contains {hidden_cols} hidden column(s).")
        if hidden_rows:
            warnings.append(f"Active worksheet '{chosen['name']}' contains {hidden_rows} hidden row(s).")
        if uncached_formula_cells:
            warnings.append(
                f"{uncached_formula_cells} formula cell(s) have no cached value; open/re-save workbook if numeric values appear missing."
            )

        if not grid or max_col < 0:
            return chosen["name"], sheets_meta, [], [], [], warnings + ["Active worksheet is empty."]

        dense_rows: list[list[str]] = []
        for r_idx in sorted(grid.keys()):
            rmap = grid[r_idx]
            if rmap:
                dense_rows.append([rmap.get(c, "") for c in range(max_col + 1)])

        if not dense_rows:
            return chosen["name"], sheets_meta, [], [], [], warnings + ["Active worksheet has no non-empty cells."]

        headers, data_rows = _normalize_headers_and_rows(dense_rows, header_row, warnings)
        n_data = len(data_rows)

        for c_idx, norm_set in sorted(formula_norm_by_col.items()):
            col_name = headers[c_idx] if c_idx < len(headers) else f"col_{c_idx + 1}"
            formulas_found.append(
                {
                    "column": col_name,
                    "formula_cell_count": formula_count_by_col.get(c_idx, 0),
                    "data_row_count": n_data,
                    "distinct_normalized_patterns": len(norm_set),
                    "normalized_patterns": sorted(norm_set)[:3],
                    "examples": "; ".join(formula_examples_by_col.get(c_idx, [])),
                }
            )

        return (
            chosen["name"],
            [{"name": s["name"], "state": s["state"]} for s in sheets_meta],
            headers,
            data_rows,
            formulas_found,
            warnings,
        )


def _derangement_indices(m: int, seed_offset: int = 0) -> list[int]:
    rng = random.Random(PERMUTATION_SEED + seed_offset)
    idx = list(range(m))
    rng.shuffle(idx)
    if m > 1:
        for i in range(m):
            if idx[i] == i:
                swap_j = (i + 1) % m
                idx[i], idx[swap_j] = idx[swap_j], idx[i]
    return idx


def _detect_candidate_structures(
    headers: list[str],
    parsed_cols: dict[str, list[tuple[float, float, float] | None]],
    focus_cols: list[str] | None,
    warnings: list[str],
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """parsed_cols stores (value, relation_tol, raw_exact_tol) or None per cell."""
    candidates: list[dict[str, Any]] = []
    if focus_cols:
        unknown = [c for c in focus_cols if c not in headers]
        if unknown:
            warnings.append(f"Unknown column(s) in --columns ignored: {', '.join(unknown)}.")

    eligible_cols: list[str] = []
    too_short_cols: list[str] = []
    for h in headers:
        if focus_cols and h not in focus_cols:
            continue
        series = parsed_cols[h]
        vals = [item[0] for item in series if item is not None]
        if not vals:
            continue
        if len(vals) < MIN_COMPLETE_ROWS_FOR_RELATIONS:
            too_short_cols.append(h)
            continue
        if max(vals) - min(vals) <= max(1e-12, abs(max(vals)) * 1e-9):
            continue
        eligible_cols.append(h)

    if not eligible_cols:
        reason = (
            f"Fewer than {MIN_COMPLETE_ROWS_FOR_RELATIONS} complete non-sentinel rows in numeric columns ({', '.join(too_short_cols[:8])})."
            if too_short_cols
            else "No non-constant numeric columns eligible for relation scan."
        )
        return candidates, {"performed": False, "columns_scanned": [], "reason_skipped": reason}

    if len(eligible_cols) > MAX_SCAN_NUMERIC_COLS:
        reason = (
            f"Table has {len(eligible_cols)} eligible numeric columns (> {MAX_SCAN_NUMERIC_COLS}); "
            "pass --columns col1,col2,... to scan specific subsets without combinatorial noise."
        )
        warnings.append(reason)
        return candidates, {"performed": False, "columns_scanned": [], "reason_skipped": reason}

    # Use raw_exact_tol (item[2]) for duplicate checks so integer columns differing by 1 are NOT collapsed
    dedup_cols: list[str] = []
    for col in eligible_cols:
        is_dup = False
        for prev in dedup_cols:
            shared = [
                (a[0], b[0], a[2] + b[2])
                for a, b in zip(parsed_cols[col], parsed_cols[prev])
                if a is not None and b is not None
            ]
            if len(shared) >= MIN_COMPLETE_ROWS_FOR_RELATIONS and all(
                abs(x - y) <= tol for x, y, tol in shared
            ):
                candidates.append(
                    {
                        "kind": "duplicate_numeric_column",
                        "columns": [prev, col],
                        "complete_rows": len(shared),
                        "note": "Columns hold identical numeric values within literal precision.",
                    }
                )
                is_dup = True
                break
        if not is_dup:
            dedup_cols.append(col)

    total_rows = len(parsed_cols[dedup_cols[0]]) if dedup_cols else 0

    # 1. Constant-sum compositional closure check (ordered shortest subsets first so
    # sand + silt + clay = 100 registers before sand + silt + clay + trace_TN)
    reported_closures: set[tuple[str, tuple[str, ...]]] = set()
    for target_sum, label in ((1.0, "unit_proportion_closure"), (100.0, "percent_closure")):
        is_bounded = {}
        for col in dedup_cols:
            vals = [x[0] for x in parsed_cols[col] if x is not None]
            is_bounded[col] = min(vals) >= -1e-6 and max(vals) <= target_sum + 1e-3

        contiguous_runs: list[list[str]] = []
        run: list[str] = []
        for col in dedup_cols:
            if is_bounded[col]:
                run.append(col)
            else:
                if len(run) >= 2:
                    contiguous_runs.append(list(run))
                run = []
        if len(run) >= 2:
            contiguous_runs.append(list(run))

        expanded_subsets: list[list[str]] = []
        for rset in contiguous_runs:
            rlen = len(rset)
            for win in range(2, min(rlen, 12) + 1):
                for start in range(0, rlen - win + 1):
                    expanded_subsets.append(rset[start : start + win])
            if rlen > 12:
                expanded_subsets.append(rset)
        all_bounded = [c for c in dedup_cols if is_bounded[c]]
        if 2 <= len(all_bounded) <= 15:
            expanded_subsets.append(all_bounded)

        # Test shorter subsets first to avoid absorbing trace columns into a true closure
        expanded_subsets.sort(key=len)

        for subset in expanded_subsets:
            key = (label, tuple(subset))
            if key in reported_closures or any(
                prev_lbl == label and set(prev_cols).issubset(set(subset))
                for prev_lbl, prev_cols in reported_closures
            ):
                continue
            complete_idx = [
                i for i in range(total_rows) if all(parsed_cols[c][i] is not None for c in subset)
            ]
            m = len(complete_idx)
            if m < MIN_COMPLETE_ROWS_FOR_RELATIONS:
                continue
            perms = [_derangement_indices(m, seed_offset=100 + off) for off in range(len(subset))]
            matches = 0
            perm_matches = 0
            for pos, r_i in enumerate(complete_idx):
                total = sum(parsed_cols[c][r_i][0] for c in subset)  # type: ignore[index]
                tol = sum(parsed_cols[c][r_i][1] for c in subset) + target_sum * 5e-3  # type: ignore[index]
                if abs(total - target_sum) <= tol:
                    matches += 1
                perm_total = sum(
                    parsed_cols[c][complete_idx[perms[c_i][pos]]][0]  # type: ignore[index]
                    for c_i, c in enumerate(subset)
                )
                if abs(perm_total - target_sum) <= tol:
                    perm_matches += 1
            match_rate = matches / m
            perm_rate = perm_matches / m
            if match_rate >= 0.95:
                reported_closures.add(key)
                c_entry: dict[str, Any] = {
                    "kind": label,
                    "columns": subset,
                    "target_sum": target_sum,
                    "complete_rows": m,
                    "match_rate": round(match_rate, 4),
                    "null_permutation_match_rate": round(perm_rate, 4),
                    "note": "Compositional sum-to-constant structure; components cannot vary independently.",
                }
                if perm_rate >= 0.25:
                    c_entry["low_variation_warning"] = (
                        "not distinguishable from low-variation null; verify closure definition directly"
                    )
                candidates.append(c_entry)

    # 2. Seeded-random + sparse-fallback two-stage screening for Additive & Scaled Product/Ratio
    # Avoids both periodic diurnal aliasing (e.g., step=48 hitting midnight) and sparse-column drops
    screen_rng = random.Random(PERMUTATION_SEED + 77)
    if total_rows > SCREEN_SAMPLE_ROWS:
        global_sample_ids = sorted(screen_rng.sample(range(total_rows), SCREEN_SAMPLE_ROWS))
    else:
        global_sample_ids = list(range(total_rows))

    sampled_cols = {col: [parsed_cols[col][i] for i in global_sample_ids] for col in dedup_cols}
    non_null_idx = {
        col: {i for i, v in enumerate(parsed_cols[col]) if v is not None} for col in dedup_cols
    }
    nonzero_idx = {
        col: {i for i, v in enumerate(parsed_cols[col]) if v is not None and abs(v[0]) > 1e-12}
        for col in dedup_cols
    }

    n_cols = len(dedup_cols)
    for idx_b in range(n_cols):
        col_b = dedup_cols[idx_b]
        sb = sampled_cols[col_b]
        for idx_c in range(idx_b + 1, n_cols):
            col_c = dedup_cols[idx_c]
            sc = sampled_cols[col_c]
            common_bc: set[int] | None = None
            common_nz_bc: set[int] | None = None
            for idx_a in range(n_cols):
                if idx_a in (idx_b, idx_c):
                    continue
                col_a = dedup_cols[idx_a]
                sa = sampled_cols[col_a]

                sample_triples = [
                    (a, b, c) for a, b, c in zip(sa, sb, sc) if a is not None and b is not None and c is not None
                ]
                if len(sample_triples) < MIN_COMPLETE_ROWS_FOR_RELATIONS:
                    if common_bc is None:
                        common_bc = non_null_idx[col_b] & non_null_idx[col_c]
                    common_abc = common_bc & non_null_idx[col_a]
                    if len(common_abc) < MIN_COMPLETE_ROWS_FOR_RELATIONS:
                        continue
                    abc_list = sorted(common_abc)
                    if len(abc_list) > SCREEN_SAMPLE_ROWS:
                        sub_rng = random.Random(PERMUTATION_SEED + idx_a * 97 + idx_b * 31 + idx_c)
                        abc_list = sorted(sub_rng.sample(abc_list, SCREEN_SAMPLE_ROWS))
                    sample_triples = [
                        (parsed_cols[col_a][i], parsed_cols[col_b][i], parsed_cols[col_c][i])  # type: ignore[misc]
                        for i in abc_list
                    ]
                ms = len(sample_triples)

                # Screen 1: Additive A ~= B + C
                add_screen = sum(
                    1
                    for a, b, c in sample_triples
                    if abs(a[0] - (b[0] + c[0]))
                    <= a[1] + b[1] + c[1] + max(abs(a[0]), abs(b[0]), abs(c[0])) * 1e-6
                )
                pass_add = (add_screen / ms) >= 0.92

                # Screen 2: Scaled product/ratio A ~= k * B * C (with sparse non-zero fallback)
                pass_prod = False
                nz_sample = [
                    (a, b, c)
                    for a, b, c in sample_triples
                    if abs(b[0] * c[0]) > 1e-12 and abs(a[0]) > 1e-12
                ]
                if len(nz_sample) < MIN_COMPLETE_ROWS_FOR_RELATIONS:
                    if common_nz_bc is None:
                        common_nz_bc = nonzero_idx[col_b] & nonzero_idx[col_c]
                    common_nz_abc = common_nz_bc & nonzero_idx[col_a]
                    if len(common_nz_abc) >= MIN_COMPLETE_ROWS_FOR_RELATIONS:
                        nz_list = sorted(common_nz_abc)
                        if len(nz_list) > SCREEN_SAMPLE_ROWS:
                            sub_rng = random.Random(PERMUTATION_SEED + 5000 + idx_a * 97 + idx_b * 31 + idx_c)
                            nz_list = sorted(sub_rng.sample(nz_list, SCREEN_SAMPLE_ROWS))
                        nz_sample = [
                            (parsed_cols[col_a][i], parsed_cols[col_b][i], parsed_cols[col_c][i])  # type: ignore[misc]
                            for i in nz_list
                        ]

                if len(nz_sample) >= MIN_COMPLETE_ROWS_FOR_RELATIONS:
                    b_nz = [t[1][0] for t in nz_sample]
                    c_nz = [t[2][0] for t in nz_sample]
                    if not (
                        all(abs(abs(v) - 1.0) < 0.02 for v in b_nz)
                        or all(abs(abs(v) - 1.0) < 0.02 for v in c_nz)
                    ):
                        k_est = statistics.median(a[0] / (b[0] * c[0]) for a, b, c in nz_sample)
                        if abs(k_est) > 1e-12:
                            prod_screen = sum(
                                1
                                for a, b, c in nz_sample
                                if abs(a[0] - k_est * b[0] * c[0])
                                <= a[1]
                                + abs(k_est * c[0]) * b[1]
                                + abs(k_est * b[0]) * c[1]
                                + abs(k_est * b[0] * c[0]) * 1e-5
                            )
                            pass_prod = (prod_screen / len(nz_sample)) >= 0.92

                if not pass_add and not pass_prod:
                    continue

                # Materialize full-table triples ONLY for surviving candidates
                triples = [
                    (a, b, c)
                    for a, b, c in zip(parsed_cols[col_a], parsed_cols[col_b], parsed_cols[col_c])
                    if a is not None and b is not None and c is not None
                ]
                m = len(triples)
                if m < MIN_COMPLETE_ROWS_FOR_RELATIONS:
                    continue

                if pass_add:
                    perm_b = _derangement_indices(m, seed_offset=211)
                    perm_c = _derangement_indices(m, seed_offset=307)
                    add_matches = 0
                    add_perm = 0
                    for pos, (a, b, c) in enumerate(triples):
                        tol = a[1] + b[1] + c[1] + max(abs(a[0]), abs(b[0]), abs(c[0])) * 1e-6
                        if abs(a[0] - (b[0] + c[0])) <= tol:
                            add_matches += 1
                        bp = triples[perm_b[pos]][1]
                        cp = triples[perm_c[pos]][2]
                        if abs(a[0] - (bp[0] + cp[0])) <= tol:
                            add_perm += 1
                    mr = add_matches / m
                    pr = add_perm / m
                    if mr >= 0.97:
                        entry = {
                            "kind": "additive_identity_hint",
                            "expression": f"{col_a} ~= {col_b} + {col_c}",
                            "complete_rows": m,
                            "match_rate": round(mr, 4),
                            "null_permutation_match_rate": round(pr, 4),
                        }
                        if pr >= 0.20:
                            entry["low_variation_warning"] = (
                                "not distinguishable from low-variation null; verify formula directly"
                            )
                        candidates.append(entry)

                if pass_prod:
                    nonzero = [
                        (a, b, c)
                        for a, b, c in triples
                        if abs(b[0] * c[0]) > 1e-12 and abs(a[0]) > 1e-12
                    ]
                    mz = len(nonzero)
                    if mz >= MIN_COMPLETE_ROWS_FOR_RELATIONS:
                        k_med = statistics.median(a[0] / (b[0] * c[0]) for a, b, c in nonzero)
                        if abs(k_med) > 1e-12:
                            perm_b = _derangement_indices(mz, seed_offset=401)
                            perm_c = _derangement_indices(mz, seed_offset=509)
                            prod_matches = 0
                            prod_perm = 0
                            for pos, (a, b, c) in enumerate(nonzero):
                                pred = k_med * b[0] * c[0]
                                tol = (
                                    a[1]
                                    + abs(k_med * c[0]) * b[1]
                                    + abs(k_med * b[0]) * c[1]
                                    + abs(pred) * 1e-5
                                )
                                if abs(a[0] - pred) <= tol:
                                    prod_matches += 1
                                bp = nonzero[perm_b[pos]][1]
                                cp = nonzero[perm_c[pos]][2]
                                if abs(a[0] - k_med * bp[0] * cp[0]) <= tol:
                                    prod_perm += 1
                            mr = prod_matches / mz
                            pr = prod_perm / mz
                            if mr >= 0.97:
                                entry = {
                                    "kind": "scaled_product_or_ratio_hint",
                                    "expression": f"{col_a} ~= {k_med:.6g} * {col_b} * {col_c} (equivalently {col_b} ~= {col_a} / ({k_med:.6g} * {col_c}))",
                                    "scale_constant": round(k_med, 8),
                                    "complete_rows": mz,
                                    "match_rate": round(mr, 4),
                                    "null_permutation_match_rate": round(pr, 4),
                                }
                                if pr >= 0.20:
                                    entry["low_variation_warning"] = (
                                        "not distinguishable from low-variation null; verify formula directly"
                                    )
                                candidates.append(entry)

    return candidates, {"performed": True, "columns_scanned": dedup_cols, "reason_skipped": None}


def profile_table(
    file_path: str | os.PathLike[str],
    sheet: str | None = None,
    focus_columns: list[str] | None = None,
    group_col: str | None = None,
    redact_columns: list[str] | None = None,
    header_row: int | None = None,
    encoding: str | None = None,
    structure_only: bool = False,
) -> dict[str, Any]:
    path = Path(file_path)
    if not path.exists() or not path.is_file():
        return {
            "schema_version": SCHEMA_VERSION,
            "status": "error",
            "format": "unknown",
            "errors": [f"File not found: {path.name}"],
        }
    size = path.stat().st_size
    if size > MAX_FILE_BYTES:
        return {
            "schema_version": SCHEMA_VERSION,
            "status": "error",
            "format": "unknown",
            "errors": [f"File size ({size} bytes) exceeds {MAX_FILE_BYTES}-byte limit."],
        }

    ext = path.suffix.lower()
    active_sheet: str | None = None
    sheets_summary: list[dict[str, Any]] = []
    try:
        if ext in {".csv", ".tsv"}:
            fmt = "csv"
            headers, rows, formulas, warnings = _read_csv(path, encoding=encoding, header_row=header_row)
        elif ext == ".xlsx":
            fmt = "xlsx"
            active_sheet, sheets_summary, headers, rows, formulas, warnings = _read_xlsx(
                path, sheet, header_row=header_row
            )
        else:
            return {
                "schema_version": SCHEMA_VERSION,
                "status": "error",
                "format": "unsupported",
                "errors": [
                    f"Unsupported extension '{ext}'. profile_tabular_data.py supports .csv/.tsv and .xlsx only."
                ],
            }
    except Exception as exc:  # noqa: BLE001
        return {
            "schema_version": SCHEMA_VERSION,
            "status": "error",
            "format": ext.lstrip(".") or "unknown",
            "errors": [str(exc)],
        }

    redact_set = set(redact_columns or [])
    unknown_redact = [c for c in redact_set if c not in headers]
    if unknown_redact:
        warnings.append(f"Unknown column(s) in --redact ignored: {', '.join(sorted(unknown_redact))}.")

    n_rows = len(rows)
    dup_rows = n_rows - len({tuple(r) for r in rows}) if n_rows else 0

    group_idx: int | None = None
    if group_col:
        if group_col in headers:
            group_idx = headers.index(group_col)
        else:
            warnings.append(f"Requested --group-col '{group_col}' not found in headers.")

    parsed_cols: dict[str, list[tuple[float, float, float] | None]] = {}
    col_profiles: list[dict[str, Any]] = []

    for c_i, h in enumerate(headers):
        raw_col = [r[c_i].strip() if c_i < len(r) else "" for r in rows]
        non_empty = [v for v in raw_col if not _is_missing_token(v)]
        missing_count = n_rows - len(non_empty)
        missing_rate = round(missing_count / n_rows, 4) if n_rows else 0.0
        distinct_count = len(set(non_empty))
        is_coord_like = bool(COORD_NAME_RE.search(h))
        is_redacted = is_coord_like or (h in redact_set)

        raw_parsed = [_parse_float_token(v) for v in raw_col]
        valid_tokens = [p for p in raw_parsed if p is not None]
        has_any_numeric = len(valid_tokens) >= 1
        numeric_share = (len(valid_tokens) / len(non_empty)) if non_empty else 0.0
        is_numeric = bool(non_empty) and (numeric_share >= 0.85)
        unparsed_non_missing = (len(non_empty) - len(valid_tokens)) if has_any_numeric else 0

        sentinel_hits: dict[float, int] = {}
        for p in valid_tokens:
            if p[0] in SENTINEL_NUMERIC_VALUES:
                sentinel_hits[p[0]] = sentinel_hits.get(p[0], 0) + 1
        active_sentinels = {
            sval for sval, scnt in sentinel_hits.items() if scnt >= 2 or (scnt == 1 and len(valid_tokens) >= 10)
        }
        if has_any_numeric and active_sentinels:
            warnings.append(
                f"Column '{h}' contains suspected numeric missing-value sentinel(s) {sorted(active_sentinels)}; verify missing-value coding before modeling."
            )

        if has_any_numeric and not is_numeric and unparsed_non_missing > 0:
            warnings.append(
                f"Mixed numeric and text column '{h}' ({len(valid_tokens)} numeric, {unparsed_non_missing} text tokens); check for detection-limit censoring (e.g., '<LOD') or flag strings."
            )
        elif is_numeric and unparsed_non_missing > 0:
            warnings.append(
                f"Numeric column '{h}' contains {unparsed_non_missing} non-numeric non-missing token(s) (e.g., censored '<LOD' strings or text flags)."
            )

        clean_vals = [p[0] for p in valid_tokens if p[0] not in active_sentinels]
        all_int_literals = bool(valid_tokens) and all(
            p[2] for p in valid_tokens if p[0] not in active_sentinels
        )
        use_integer_half_step = (
            is_numeric
            and all_int_literals
            and len(clean_vals) >= MIN_COMPLETE_ROWS_FOR_RELATIONS
            and (max(clean_vals) - min(clean_vals) >= 20.0)
            and len(set(clean_vals)) >= 10
        )

        final_series: list[tuple[float, float, float] | None] = []
        for p in raw_parsed:
            if p is None or p[0] in active_sentinels:
                final_series.append(None)
            else:
                rel_tol = 0.5 if use_integer_half_step else p[1]
                final_series.append((p[0], rel_tol, p[1]))

        parsed_cols[h] = (
            final_series
            if (is_numeric and (not is_redacted or (focus_columns and h in focus_columns)))
            else [None] * n_rows
        )

        is_structural_key = (
            not is_numeric
            or c_i == group_idx
            or bool(STRUCTURAL_ID_OR_DESIGN_COL_RE.search(h))
        )
        suppress_outcome_levels = bool(structure_only and not is_structural_key)

        prof: dict[str, Any] = {
            "name": h,
            "inferred_kind": (
                "numeric"
                if is_numeric
                else ("mixed_numeric_and_text" if (has_any_numeric and unparsed_non_missing > 0) else "categorical_or_text")
            ),
            "non_missing_count": len(non_empty),
            "missing_count": missing_count,
            "missing_rate": missing_rate,
            "unparsed_token_count": unparsed_non_missing,
            "suspected_sentinel_count": sum(sentinel_hits.get(s, 0) for s in active_sentinels) if has_any_numeric else 0,
            "effective_distinct_levels": 0 if suppress_outcome_levels else distinct_count,
            "is_constant": (False if suppress_outcome_levels else (distinct_count <= 1 and len(non_empty) > 0)),
            "coordinate_column_detected": is_coord_like,
            "summary_redacted": is_redacted or bool(structure_only),
        }
        if suppress_outcome_levels:
            prof["outcome_levels_suppressed_in_structure_only"] = True

        if is_numeric and clean_vals and not is_redacted and not structure_only:
            vmin = min(clean_vals)
            vmax = max(clean_vals)
            span = vmax - vmin
            m_num = len(clean_vals)
            prof["numeric_summary"] = {
                "min": round(vmin, 8),
                "median": round(statistics.median(clean_vals), 8),
                "max": round(vmax, 8),
                "exact_zero_fraction": round(sum(1 for v in clean_vals if v == 0.0) / m_num, 4),
                "exact_one_fraction": round(sum(1 for v in clean_vals if v == 1.0) / m_num, 4),
                "lower_5pct_range_fraction": (
                    round(sum(1 for v in clean_vals if v <= vmin + 0.05 * span) / m_num, 4)
                    if span > 0
                    else 1.0
                ),
                "upper_5pct_range_fraction": (
                    round(sum(1 for v in clean_vals if v >= vmax - 0.05 * span) / m_num, 4)
                    if span > 0
                    else 1.0
                ),
            }

        if group_idx is not None and c_i != group_idx and n_rows > 0 and not structure_only:
            by_grp_total: dict[str, int] = {}
            by_grp_miss: dict[str, int] = {}
            by_grp_nonmiss: dict[str, int] = {}
            grp_constant_check: dict[str, set[str]] = {}
            for r_i, r in enumerate(rows):
                gval = r[group_idx].strip() if group_idx < len(r) else ""
                gkey = "<MISSING_GROUP>" if _is_missing_token(gval) else gval
                by_grp_total[gkey] = by_grp_total.get(gkey, 0) + 1
                v = raw_col[r_i]
                if _is_missing_token(v):
                    by_grp_miss[gkey] = by_grp_miss.get(gkey, 0) + 1
                else:
                    by_grp_nonmiss[gkey] = by_grp_nonmiss.get(gkey, 0) + 1
                    grp_constant_check.setdefault(gkey, set()).add(v)
            rates = [by_grp_miss.get(g, 0) / tot for g, tot in by_grp_total.items() if tot > 0]
            has_replicated_group = any(cnt >= 2 for cnt in by_grp_nonmiss.values())
            if rates:
                prof["group_diagnostics"] = {
                    "group_column": group_col,
                    "group_count": len(by_grp_total),
                    "min_group_missing_rate": round(min(rates), 4),
                    "max_group_missing_rate": round(max(rates), 4),
                    "invariant_within_groups": (
                        all(len(vals) <= 1 for vals in grp_constant_check.values())
                        if has_replicated_group
                        else None
                    ),
                }

        col_profiles.append(prof)

    if structure_only:
        candidate_structures = []
        relation_scan = {
            "performed": False,
            "columns_scanned": [],
            "reason_skipped": "Skipped in --structure-only mode (value summaries and cross-column relation scans suppressed).",
        }
    else:
        candidate_structures, relation_scan = _detect_candidate_structures(
            headers, parsed_cols, focus_columns, warnings
        )

    return {
        "schema_version": SCHEMA_VERSION,
        "status": "complete",
        "structure_only": bool(structure_only),
        "file_name": path.name,
        "format": fmt,
        "active_sheet": active_sheet,
        "worksheets": sheets_summary,
        "row_count": n_rows,
        "column_count": len(headers),
        "exact_duplicate_rows": dup_rows,
        "columns": col_profiles,
        "xlsx_formulas": formulas,
        "relation_scan": relation_scan,
        "candidate_structures": candidate_structures,
        "scope_limitations": [
            "Algebraic checks test two-operand additive/scaled-product/ratio relations and constant-sum closures among columns with at least 20 complete non-sentinel rows in this table; sparser triples (<20 complete rows), multi-operand relations (3+ variables), or off-table shared components are not scanned automatically, so an empty list does not prove algebraic independence.",
            "Candidate structures are descriptive mathematical hints, never automatic errors or scientific verdicts.",
            "No data rows are output; min, median, and max summary statistics are reported only for numeric columns not recognized as coordinates or listed in --redact.",
        ],
        "warnings": warnings,
        "errors": [],
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Read-only zero-dependency .csv/.xlsx structural profiler for ecology-discovery-promax."
    )
    parser.add_argument("path", help="Path to input .csv/.tsv or .xlsx table")
    parser.add_argument("--sheet", default=None, help="Target worksheet name for .xlsx workbooks")
    parser.add_argument(
        "--columns",
        default=None,
        help="Comma-separated subset of column names to include in algebraic relation scans",
    )
    parser.add_argument(
        "--group-col",
        default=None,
        help="Optional grouping column (e.g., site, block, sensor_id) to check group-level invariance and missingness concentration",
    )
    parser.add_argument(
        "--redact",
        default=None,
        help="Comma-separated column names whose min/median/max numeric summaries must be suppressed",
    )
    parser.add_argument(
        "--header-row",
        type=int,
        default=None,
        help="Explicit 1-based row index containing column headers (overrides numeric first-row heuristic)",
    )
    parser.add_argument(
        "--encoding",
        default=None,
        help="Explicit text encoding for CSV/TSV files (e.g., utf-8, gb18030, cp1252)",
    )
    parser.add_argument(
        "--structure-only",
        action="store_true",
        help="Inspect headers, types, missingness, group invariance, hidden sheets/rows/columns, and .xlsx formulas without value summaries or relation scans",
    )
    args = parser.parse_args(argv)
    focus = [c.strip() for c in args.columns.split(",") if c.strip()] if args.columns else None
    redact = [c.strip() for c in args.redact.split(",") if c.strip()] if args.redact else None
    out = profile_table(
        args.path,
        sheet=args.sheet,
        focus_columns=focus,
        group_col=args.group_col,
        redact_columns=redact,
        header_row=args.header_row,
        encoding=args.encoding,
        structure_only=args.structure_only,
    )
    sys.stdout.buffer.write((json.dumps(out, ensure_ascii=False, indent=2) + "\n").encode("utf-8"))
    return 0 if out.get("status") == "complete" else 1


if __name__ == "__main__":
    raise SystemExit(main())
