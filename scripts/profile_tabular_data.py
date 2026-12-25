#!/usr/bin/env python3
"""Zero-dependency read-only tabular structure profiler for ecology-discovery-promax.

Inspects .csv/.tsv and .xlsx files using the Python 3.10+ standard library only
(csv, zipfile, xml.etree.ElementTree, math, random, json, argparse).
Outputs deterministic UTF-8 JSON to stdout containing structural metadata,
missingness (including optional group-concentrated missingness), effective
distinct levels per column, allow-list-sanitized .xlsx cell formula patterns
(including vertical and horizontal shared formulas), hidden sheets/rows/columns
warnings, censoring/sentinel warnings, and display-precision-checked two-operand
candidate algebraic structures (constant-sum closures, A ~= B +/- C, and scaled
product/ratio A ~= k * B * C contrasted against a fixed-seed descriptive shuffle).

Privacy & scope guarantees:
- Strictly read-only; never modifies input files or performs network operations.
- Outputs no data rows; numeric summaries, distinct counts, and constancy are
  suppressed for columns recognized as coordinates, listed in --redact, or left
  unapproved under --structure-only. Grouping diagnostics and group-stratified
  shuffles are disabled whenever --group-col targets a redacted, coordinate, or
  unapproved column.
- Explicit --header-row indices resolve strictly against original 1-based
  physical CSV records or Excel worksheet row numbers before blank-row removal
  and fail closed when the selected physical row is absent or blank. Because
  automatic header inference cannot distinguish an all-text first data row from
  a genuine header, sensitive headerless tables should pass --no-header.
- Genuine non-empty static headers are reserved before synthetic names are
  generated; formula-bearing .xlsx header cells receive neutral physical-column
  identifiers in --structure-only (or when referencing sensitive columns);
  explicit physical selectors ('#<col>', 'col:<col>', and .xlsx 'col:<LETTERS>')
  always take precedence over literal headers (use 'name:<header>' to target a
  literal header matching selector syntax); and column flags (--design-cols,
  --group-col, --redact, --columns) fail closed on ambiguous repeated headers.
- Exported .xlsx formula patterns use a strict structural token allow-list and
  compact column-index dependencies, and relationship scans pre-approve cumulative
  pretty-printed UTF-8 JSON byte budgets (including trailing newline) before
  constructing full-header expressions.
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
import sys
import xml.etree.ElementTree as ET
import zipfile
from collections.abc import Iterable
from pathlib import Path
from typing import Any

SCHEMA_VERSION = "0.1-trial"
MAX_FILE_BYTES = 100 * 1024 * 1024
MAX_XML_UNCOMPRESSED_BYTES = 250 * 1024 * 1024
MAX_SMALL_XML_BYTES = 8 * 1024 * 1024
MAX_SMALL_XML_ELEMENTS = 50_000
MAX_WORKSHEET_XML_ELEMENTS = 6_000_000
MAX_XLSX_ROWS = 1_048_576
MAX_XLSX_COLS = 16_384
MAX_TABLE_COLS = 1_024
MAX_DENSE_CELLS = 5_000_000
MAX_EXPANDED_CHARS = 50_000_000
MAX_FORMULA_PATTERN_CHARS = 2_000_000
MAX_OUTPUT_JSON_BYTES = 16 * 1024 * 1024
MAX_XML_DEPTH = 64
MAX_SHARED_STRINGS = 500_000
MAX_SHARED_STRING_CHARS = 20_000_000
MAX_WORKSHEET_CELL_ELEMENTS = 2_500_000
MAX_FORMULA_CELLS = 500_000
MAX_SCAN_NUMERIC_COLS = 25
MIN_COMPLETE_ROWS_FOR_RELATIONS = 20
SCREEN_SAMPLE_ROWS = 200
PERMUTATION_SEED = 20260101
MAX_BINARY64_DEC_EXP = 308
MIN_BINARY64_DEC_EXP = -324

_XML_DTD_OR_ENTITY_RE = re.compile(rb"<!\s*(?:DOCTYPE|ENTITY)\b", re.IGNORECASE)
_ASCII_FLOAT_RE = re.compile(r"^[+-]?(?:\d+(?:\.\d*)?|\.\d+)(?:[eE][+-]?\d+)?$")
_LEADING_ZERO_ASCII_INT_RE = re.compile(r"^[+-]?0\d+$")
_JSON_CTRL_RE = re.compile(r"[\x00-\x1f]")
_PHYS_COL_NUM_SELECTOR_RE = re.compile(r"^(?:#|col:)([1-9]\d*)$", re.IGNORECASE)
_PHYS_COL_EXCEL_SELECTOR_RE = re.compile(r"^col:([A-Za-z]{1,3})$", re.IGNORECASE)
MAX_CSV_PHYSICAL_ROWS = 25_000_000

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

CELL_REF_RE = re.compile(r"^([A-Za-z]{1,3})([1-9]\d*)$")
DIMENSION_RANGE_RE = re.compile(r"^([A-Za-z]{1,3})([1-9]\d*)(?::([A-Za-z]{1,3})([1-9]\d*))?$")

_SAFE_EXCEL_FUNCTIONS = frozenset(
    {
        "ABS",
        "ACOS",
        "AND",
        "ASIN",
        "ATAN",
        "ATAN2",
        "AVERAGE",
        "AVERAGEA",
        "AVERAGEIF",
        "AVERAGEIFS",
        "CEILING",
        "CHOOSE",
        "COLUMN",
        "COLUMNS",
        "CONCAT",
        "CONCATENATE",
        "CORREL",
        "COS",
        "COUNT",
        "COUNTA",
        "COUNTBLANK",
        "COUNTIF",
        "COUNTIFS",
        "COV",
        "COVARIANCE.P",
        "COVARIANCE.S",
        "DATE",
        "DAY",
        "DEGREES",
        "EXP",
        "FACT",
        "FLOOR",
        "HLOOKUP",
        "HOUR",
        "IF",
        "IFERROR",
        "IFNA",
        "IFS",
        "INDEX",
        "INT",
        "INTERCEPT",
        "ISBLANK",
        "ISERR",
        "ISERROR",
        "ISLOGICAL",
        "ISNA",
        "ISNONTEXT",
        "ISNUMBER",
        "ISTEXT",
        "LEFT",
        "LEN",
        "LN",
        "LOG",
        "LOG10",
        "LOWER",
        "MATCH",
        "MAX",
        "MAXIFS",
        "MEDIAN",
        "MID",
        "MIN",
        "MINIFS",
        "MINUTE",
        "MOD",
        "MONTH",
        "NA",
        "NOT",
        "NOW",
        "OFFSET",
        "OR",
        "PERCENTILE",
        "PERCENTILE.EXC",
        "PERCENTILE.INC",
        "PI",
        "POWER",
        "PRODUCT",
        "QUARTILE",
        "RADIANS",
        "RANK",
        "RIGHT",
        "ROUND",
        "ROUNDDOWN",
        "ROUNDUP",
        "ROW",
        "ROWS",
        "SECOND",
        "SIGN",
        "SIN",
        "SLOPE",
        "SMALL",
        "SQRT",
        "STDEV",
        "STDEV.P",
        "STDEV.S",
        "SUBTOTAL",
        "SUM",
        "SUMIF",
        "SUMIFS",
        "SUMPRODUCT",
        "SUMSQ",
        "SWITCH",
        "TAN",
        "TEXT",
        "TIME",
        "TODAY",
        "TRIM",
        "TRUNC",
        "UPPER",
        "VALUE",
        "VAR",
        "VAR.P",
        "VAR.S",
        "VLOOKUP",
        "XLOOKUP",
        "XMATCH",
        "XOR",
        "YEAR",
    }
)

_SAFE_FORMULA_OPERATORS = frozenset("+-*/^&=<>(),;:%{}@")

_FORMULA_TOKEN_RE = re.compile(
    r'(?P<str>"(?:""|[^"])*")'
    r"|(?P<qsheet>'(?:''|[^'])*'!)"
    r"|(?P<usheet>(?:\[[^\]]+\])?[A-Za-z0-9_.\u0080-\uffff]+!)"
    r"|(?P<sref>\[[^\]]*\])"
    r"|(?P<err>#(?:N/A|VALUE!|REF!|DIV/0!|NUM!|NAME\?|NULL!|CALC!|SPILL!))"
    r"|(?P<func>[A-Za-z_\\][A-Za-z0-9_.]*(?=\s*\())"
    r"|(?P<cell>(?<![A-Za-z0-9_.])(\$?)([A-Za-z]{1,3})(\$?)([1-9]\d*)\b)"
    r"|(?P<bool>\b(?:TRUE|FALSE)\b)"
    r"|(?P<num>(?<![A-Za-z0-9_.$])(?:\d+(?:\.\d*)?|\.\d+)(?:[eE][-+]?\d+)?)"
    r"|(?P<ident>[A-Za-z_\u0080-\uffff][A-Za-z0-9_.\u0080-\uffff]*)"
    r"|(?P<ws>\s+)"
    r"|(?P<op>[+\-*/^&=<>(),;:%{}@])"
    r"|(?P<other>.)",
    re.IGNORECASE | re.DOTALL,
)


def _fast_strip(raw: str) -> str:
    """Avoid allocating duplicate trimmed copies when outer whitespace is absent."""
    if not raw:
        return ""
    if not raw[0].isspace() and not raw[-1].isspace():
        return raw
    return raw.strip()


def _preview_colname(name: str, max_len: int = 64) -> str:
    """Bound diagnostic/warning column-name previews so multi-kilobyte headers are not duplicated."""
    return name if len(name) <= max_len else (name[:max_len] + "...")


def _normalize_unicode_decimal_digits(s: str) -> str:
    """Translate any non-ASCII Unicode decimal digit (fullwidth, Arabic-Indic, etc.) to ASCII 0-9."""
    if s.isascii():
        return s
    return "".join(str(int(ch)) if ch.isdecimal() else ch for ch in s)


def _is_leading_zero_code(raw: str) -> bool:
    s = _normalize_unicode_decimal_digits(_fast_strip(raw))
    return bool(_LEADING_ZERO_ASCII_INT_RE.match(s))


def _is_missing_token(raw: str) -> bool:
    return _fast_strip(raw).lower() in MISSING_TOKENS


def _col_letters_to_index(letters: str) -> int:
    idx = 0
    for ch in letters.upper():
        if not ("A" <= ch <= "Z"):
            raise ValueError(f"Invalid column letter '{ch}' in cell reference.")
        idx = idx * 26 + (ord(ch) - ord("A") + 1)
    return idx - 1


def _index_to_col_letters(idx_0based: int) -> str:
    n = idx_0based + 1
    chars: list[str] = []
    while n > 0:
        n, rem = divmod(n - 1, 26)
        chars.append(chr(ord("A") + rem))
    return "".join(reversed(chars)) or "A"


def _safe_median(vals: list[float]) -> float:
    """Overflow-safe median across finite float64 values (including 1e308 pairs)."""
    svals = sorted(vals)
    n = len(svals)
    if n == 0:
        raise ValueError("Cannot compute median of empty sequence.")
    mid = n // 2
    if n % 2 == 1:
        return svals[mid]
    a = svals[mid - 1]
    b = svals[mid]
    if (a >= 0.0 and b >= 0.0) or (a <= 0.0 and b <= 0.0):
        return a + (b - a) / 2.0
    return (a + b) / 2.0


def _round_sig(val: float, sig: int = 8) -> float:
    """Preserve small or extreme non-zero finite constants without rounding to 0.0."""
    if not math.isfinite(val):
        raise ValueError("Non-finite numeric statistic encountered.")
    if val == 0.0:
        return 0.0
    return float(f"{val:.{sig}g}")


def _format_stat_float(val: float, decimals: int = 8, sig: int = 12) -> float:
    """Format finite summary statistics without collapsing tiny non-zero subnormals to 0.0."""
    if not math.isfinite(val):
        raise ValueError("Non-finite summary statistic encountered.")
    if val == 0.0:
        return 0.0
    if abs(val) >= 1e16 or abs(val) < 10.0 ** (-(decimals - 2)):
        return _round_sig(val, sig)
    rounded = round(val, decimals)
    return _round_sig(val, sig) if rounded == 0.0 else rounded


def _floats_ulp_equal(x: float, y: float) -> bool:
    """IEEE-754 representation proximity within 2 ULPs (used for non-destructive similarity hints only)."""
    if x == y:
        return True
    if x == 0.0 or y == 0.0:
        return False
    scale = max(abs(x), abs(y))
    return abs(x - y) <= 2.0 * math.ulp(scale)


def _extract_exact_int_if_integral(s: str) -> int | None:
    """Return exact Python int when an ASCII decimal or scientific literal denotes an exact integer."""
    low_s = s.lower()
    sign = -1 if low_s.startswith("-") else 1
    body = low_s[1:] if low_s[:1] in "+-" else low_s
    if "e" in body:
        mant, exp_s = body.split("e", 1)
        try:
            exp = int(exp_s)
        except ValueError:
            return None
    else:
        mant = body
        exp = 0

    ip, fp = mant.split(".", 1) if "." in mant else (mant, "")
    fp_trim = fp.rstrip("0")
    shift = exp - len(fp_trim)
    digits = (ip + fp_trim).lstrip("0")
    if not digits:
        return 0
    if shift >= 0:
        if len(digits) + shift > 400:
            return None
        return sign * int(digits + ("0" * shift))
    need_zeros = -shift
    if len(digits) > need_zeros and digits.endswith("0" * need_zeros):
        return sign * int(digits[:-need_zeros])
    return None


def _canonical_num_key(val: float, exact_int: int | None) -> tuple[str, int | float]:
    """Unified numerical equality key across deduplication, distinct levels, and group invariance (A-R4-P1-02)."""
    if exact_int is not None:
        return ("num", exact_int)
    return ("num", 0.0 if val == 0.0 else val)


def _parse_float_token_Full(
    raw: str,
) -> tuple[tuple[float, float | None, bool, int | None] | None, bool]:
    """Return ((value, display_half_step_or_None, is_int_lit, exact_int_or_None) | None, is_unsupported).

    Normalizes Unicode decimal digits before validation so fullwidth and
    Arabic-Indic underflow tokens (such as '１e-324') are detected identically
    to ASCII underflow ('1e-400'), preserves finite large floats ('1e308') for
    numeric_summary, and extracts exact arbitrary-precision Python ints across
    integer, '.0' decimal, and integral scientific literals so equivalent
    exact values unify while 2^52 and 2^53 neighbors never collide.
    """
    s_orig = _fast_strip(raw)
    if _is_missing_token(s_orig) or "_" in s_orig or s_orig.endswith("%"):
        return None, False

    s = _normalize_unicode_decimal_digits(s_orig)
    low_s = s.lower()
    if low_s in {"+inf", "-inf", "inf", "+infinity", "-infinity", "infinity", "+nan", "-nan"}:
        return None, True
    if not _ASCII_FLOAT_RE.match(s):
        return None, False

    try:
        val = float(s)
    except ValueError:
        return None, False
    if not math.isfinite(val):
        return None, True

    mantissa_part = low_s.split("e", 1)[0] if "e" in low_s else low_s
    has_nonzero_mantissa = any(ch in "123456789" for ch in mantissa_part)

    if val == 0.0 and has_nonzero_mantissa:
        return None, True

    is_int_lit = False
    exact_int = _extract_exact_int_if_integral(s)
    half_step: float | None
    if "e" in low_s:
        mantissa, exp_str = low_s.split("e", 1)
        try:
            exp = int(exp_str)
        except ValueError:
            return None, True
        if val == 0.0 and (exp > MAX_BINARY64_DEC_EXP or exp < MIN_BINARY64_DEC_EXP):
            return None, True
        decimals = len(mantissa.split(".", 1)[1]) if "." in mantissa else 0
        step_exp = exp - decimals
        try:
            if step_exp >= 1:
                cand_hs = 5.0 * (10.0 ** (step_exp - 1))
            else:
                cand_hs = 0.5 * (10.0 ** step_exp)
            half_step = cand_hs if math.isfinite(cand_hs) else None
        except OverflowError:
            half_step = None
    elif "." in s:
        decimals = len(s.split(".", 1)[1])
        try:
            cand_hs = 0.5 * (10.0 ** (-decimals))
            half_step = cand_hs if math.isfinite(cand_hs) else None
        except OverflowError:
            half_step = None
    else:
        is_int_lit = True
        half_step = 1e-9

    tol_opt: float | None = None
    if half_step is not None:
        scaled = abs(val) * 1e-11
        if math.isfinite(scaled):
            cand_tol = max(half_step, scaled, 1e-12)
            if math.isfinite(cand_tol):
                tol_opt = cand_tol

    norm_val = 0.0 if val == 0.0 else val
    return (norm_val, tol_opt, is_int_lit, exact_int), False


def _parse_float_token(raw: str) -> tuple[float, float, bool] | None:
    """Backward-compatible helper returning (value, finite_display_tol, is_integer_literal) or None."""
    parsed, _unsupported = _parse_float_token_Full(raw)
    if parsed is None or parsed[1] is None:
        return None
    return (parsed[0], parsed[1], parsed[2])


def _analyze_formula(
    raw_formula: str,
    cell_row_1based: int,
    *,
    col_offset: int = 0,
) -> dict[str, Any]:
    """Tokenize Excel formula into allow-listed structural tokens with optional horizontal shared-formula offset."""
    forensic_parts: list[str] = []
    san_parts: list[str] = []
    ref_cols: set[int] = set()
    has_string_lit = False
    has_sheet_or_ext = False
    has_named_or_unknown = False
    prev_was_sheet_prefix = False

    for m in _FORMULA_TOKEN_RE.finditer(raw_formula):
        kind = m.lastgroup
        tok = m.group(0)
        if kind == "ws":
            forensic_parts.append(" ")
            san_parts.append(" ")
            continue

        if kind == "str":
            has_string_lit = True
            forensic_parts.append('"{STR}"')
            san_parts.append('"{STR}"')
            prev_was_sheet_prefix = False
        elif kind in ("qsheet", "usheet"):
            has_sheet_or_ext = True
            marker = "{EXT_REF}!" if ("[" in tok or "\\" in tok or "/" in tok or ":" in tok) else "{SHEET}!"
            forensic_parts.append(marker)
            san_parts.append(marker)
            prev_was_sheet_prefix = True
        elif kind == "sref":
            has_named_or_unknown = True
            forensic_parts.append("{STRUCT_REF}")
            san_parts.append("{STRUCT_REF}")
            prev_was_sheet_prefix = False
        elif kind == "err":
            forensic_parts.append("{ERR}")
            san_parts.append("{ERR}")
            prev_was_sheet_prefix = False
        elif kind == "func":
            up = tok.upper()
            for pfx in ("_XLFN._XLWS.", "_XLFN.", "_XLWS."):
                if up.startswith(pfx):
                    up = up[len(pfx) :]
                    break
            if up in _SAFE_EXCEL_FUNCTIONS:
                forensic_parts.append(up)
                san_parts.append(up)
            else:
                has_named_or_unknown = True
                forensic_parts.append("{UDF}")
                san_parts.append("{UDF}")
            prev_was_sheet_prefix = False
        elif kind == "cell":
            cm = re.match(r"^(\$?)([A-Za-z]{1,3})(\$?)([1-9]\d*)$", tok)
            if cm:
                c_abs, c_let, r_abs, r_dig = cm.groups()
                base_c_idx = _col_letters_to_index(c_let)
                r_num = int(r_dig)
                if 0 <= base_c_idx < MAX_XLSX_COLS and 1 <= r_num <= MAX_XLSX_ROWS:
                    eff_c_idx = base_c_idx if c_abs == "$" else (base_c_idx + col_offset)
                    if 0 <= eff_c_idx < MAX_XLSX_COLS:
                        if not prev_was_sheet_prefix:
                            ref_cols.add(eff_c_idx)
                        col_tok = f"{c_abs}{_index_to_col_letters(eff_c_idx)}"
                        if r_abs == "$":
                            row_tok = f"${r_num}"
                        else:
                            off = r_num - cell_row_1based
                            if off == 0:
                                row_tok = "{ROW}"
                            elif off > 0:
                                row_tok = f"{{ROW+{off}}}"
                            else:
                                row_tok = f"{{ROW{off}}}"
                        cell_pat = f"{col_tok}{row_tok}"
                        forensic_parts.append(cell_pat)
                        san_parts.append(cell_pat)
                        prev_was_sheet_prefix = False
                        continue
            has_named_or_unknown = True
            forensic_parts.append("{NAME}")
            san_parts.append("{NAME}")
            prev_was_sheet_prefix = False
        elif kind == "bool":
            forensic_parts.append(tok.upper())
            san_parts.append("{BOOL}")
            prev_was_sheet_prefix = False
        elif kind == "num":
            forensic_parts.append(tok)
            san_parts.append("{CONST}")
            prev_was_sheet_prefix = False
        elif kind == "ident":
            has_named_or_unknown = True
            forensic_parts.append("{NAME}")
            san_parts.append("{NAME}")
            prev_was_sheet_prefix = False
        elif kind == "op" and tok in _SAFE_FORMULA_OPERATORS:
            forensic_parts.append(tok)
            san_parts.append(tok)
            prev_was_sheet_prefix = False
        else:
            has_named_or_unknown = True
            forensic_parts.append("{TOK}")
            san_parts.append("{TOK}")
            prev_was_sheet_prefix = False

    return {
        "forensic_pattern": "".join(forensic_parts).strip(),
        "sanitized_pattern": "".join(san_parts).strip(),
        "ref_cols": frozenset(ref_cols),
        "has_string_lit": has_string_lit,
        "has_sheet_or_ext": has_sheet_or_ext,
        "has_named_or_unknown": has_named_or_unknown,
    }


def _normalize_indexed_headers_and_rows(
    indexed_nonempty_rows: list[tuple[int, list[str]]],
    header_row_1based: int | None,
    warnings: list[str],
    *,
    orig_col_indices: list[int] | None = None,
    max_dense_cells: int = MAX_DENSE_CELLS,
    no_header: bool = False,
    formula_coords_1based: set[tuple[int, int]] | None = None,
    redact_formula_headers: bool = False,
) -> tuple[list[str], list[str | None], set[int], int | None, list[list[str]]]:
    """Resolve headers using original 1-based physical row numbers, reserving genuine headers first (A-P0-01, A-R4-P0-02)."""
    if no_header and header_row_1based is not None:
        raise ValueError("Cannot combine --no-header with --header-row.")
    if header_row_1based is not None and header_row_1based < 1:
        raise ValueError(f"Selected --header-row {header_row_1based} is invalid; 1-based row index must be >= 1.")

    if not indexed_nonempty_rows:
        if header_row_1based is not None:
            raise ValueError(
                f"Selected --header-row {header_row_1based} is absent or blank (table has no non-empty rows)."
            )
        return [], [], set(), None, []

    explicit_header = header_row_1based is not None
    if explicit_header:
        match_pos = next(
            (pos for pos, (phys_r, _cells) in enumerate(indexed_nonempty_rows) if phys_r == header_row_1based),
            None,
        )
        if match_pos is None:
            raise ValueError(
                f"Selected --header-row {header_row_1based} is absent or blank in physical source rows; "
                "refusing fallback to prevent data-row header disclosure."
            )
        h_pos = match_pos
    else:
        h_pos = 0

    retained_slice = indexed_nonempty_rows[h_pos:]
    max_width = max(len(cells) for _pr, cells in retained_slice)
    if max_width > MAX_TABLE_COLS:
        raise ValueError(
            f"Table column count ({max_width}) exceeds safety budget of {MAX_TABLE_COLS} populated columns."
        )
    projected_cells = len(retained_slice) * max_width
    if projected_cells > max_dense_cells:
        raise ValueError(
            f"Projected dense table allocation ({projected_cells} cells across {len(retained_slice)} rows x {max_width} columns) "
            f"exceeds safety budget of {max_dense_cells} cells."
        )

    if no_header:
        unique_headers = [f"col_{i + 1}" for i in range(max_width)]
        genuine_headers: list[str | None] = [None] * max_width
        header_formula_positions: set[int] = set()
        selected_header_phys_row: int | None = None
        data_start_offset = 0
    else:
        cand_hdr_phys_row = retained_slice[0][0]
        raw_header = list(retained_slice[0][1])
        cand_formula_positions: set[int] = set()
        if formula_coords_1based:
            for i in range(max_width):
                orig_c = (
                    orig_col_indices[i]
                    if (orig_col_indices is not None and i < len(orig_col_indices))
                    else i
                )
                if (cand_hdr_phys_row, orig_c) in formula_coords_1based:
                    cand_formula_positions.add(i)

        if explicit_header and not any(
            (i in cand_formula_positions) or bool(_fast_strip(c))
            for i, c in enumerate(raw_header)
        ):
            raise ValueError(
                f"Selected --header-row {header_row_1based} contains only empty/whitespace cells."
            )
        if len(raw_header) < max_width:
            warnings.append(
                f"Header row width ({len(raw_header)}) is narrower than widest data row ({max_width}); padded extra columns instead of truncating data."
            )
            raw_header.extend([""] * (max_width - len(raw_header)))

        non_empty_header_count = 0
        numeric_header_count = 0
        for i, c in enumerate(raw_header):
            if redact_formula_headers and (i in cand_formula_positions):
                # Do not inspect cached formula values when evaluating first-row header heuristics
                non_empty_header_count += 1
                continue
            sc = _fast_strip(c)
            if sc:
                non_empty_header_count += 1
                if _parse_float_token_Full(sc)[0] is not None:
                    numeric_header_count += 1

        if (
            not explicit_header
            and non_empty_header_count > 0
            and (numeric_header_count / non_empty_header_count > 0.5)
        ):
            warnings.append(
                "Over half of first-row cells look numeric (pass --header-row 1 to force row 1 as headers, e.g., year columns); assigned generic names (col_1..col_N) and retained row 1 as data."
            )
            unique_headers = [f"col_{i + 1}" for i in range(max_width)]
            genuine_headers = [None] * max_width
            header_formula_positions = set()
            selected_header_phys_row = None
            data_start_offset = 0
        else:
            data_start_offset = 1
            selected_header_phys_row = cand_hdr_phys_row
            header_formula_positions = set(cand_formula_positions)
            genuine_headers = []
            for i, c in enumerate(raw_header):
                if redact_formula_headers and (i in header_formula_positions):
                    genuine_headers.append(None)
                else:
                    stripped = _fast_strip(c)
                    genuine_headers.append(stripped if stripped else None)

            if redact_formula_headers and header_formula_positions:
                warnings.append(
                    f"Header row contains {len(header_formula_positions)} formula-generated cell(s); "
                    "substituted neutral physical-column identifier(s) to prevent cached value disclosure."
                )

            # Pass 1: Reserve ALL genuine non-empty static headers FIRST (exact + casefold) before any synthetic names!
            reserved_exact: set[str] = {gh for gh in genuine_headers if gh is not None}
            reserved_casefold: set[str] = {gh.casefold() for gh in reserved_exact}
            assigned_exact: set[str] = set()
            assigned_casefold: set[str] = set()
            unique_headers = [""] * max_width
            had_duplicates = False
            next_suffix_by_base: dict[str, int] = {}

            for i, gh in enumerate(genuine_headers):
                if gh is None:
                    continue
                if gh not in assigned_exact:
                    unique_headers[i] = gh
                    assigned_exact.add(gh)
                    assigned_casefold.add(gh.casefold())
                else:
                    had_duplicates = True
                    sfx = next_suffix_by_base.get(gh, 2)
                    while (
                        f"{gh}__{sfx}" in reserved_exact
                        or f"{gh}__{sfx}" in assigned_exact
                        or f"{gh}__{sfx}".casefold() in reserved_casefold
                    ):
                        sfx += 1
                    cand = f"{gh}__{sfx}"
                    next_suffix_by_base[gh] = sfx + 1
                    unique_headers[i] = cand
                    assigned_exact.add(cand)
                    assigned_casefold.add(cand.casefold())

            # Pass 2: Generate synthetic names for blank or formula-redacted headers that can NEVER collide with genuine headers
            for i, gh in enumerate(genuine_headers):
                if gh is not None:
                    continue
                orig_c = (
                    orig_col_indices[i]
                    if (orig_col_indices is not None and i < len(orig_col_indices))
                    else i
                )
                if redact_formula_headers and (i in header_formula_positions):
                    base_syn = f"formula_header_col_{_index_to_col_letters(orig_c)}"
                elif orig_col_indices is not None and i < len(orig_col_indices) and orig_c != i:
                    base_syn = f"unnamed_col_{_index_to_col_letters(orig_c)}"
                else:
                    base_syn = f"unnamed_col_{i + 1}"

                cand = base_syn
                syn_k = 1
                while (
                    cand in reserved_exact
                    or cand in assigned_exact
                    or cand.casefold() in reserved_casefold
                    or cand.casefold() in assigned_casefold
                ):
                    cand = f"{base_syn}__synthetic_{syn_k}"
                    syn_k += 1
                unique_headers[i] = cand
                assigned_exact.add(cand)
                assigned_casefold.add(cand.casefold())

            if len(set(unique_headers)) != len(unique_headers):
                raise ValueError("Internal error: failed to disambiguate duplicate column headers uniquely.")
            if had_duplicates:
                warnings.append("Duplicate column headers detected; disambiguated with collision-free suffixes.")

    data_rows: list[list[str]] = []
    ragged = 0
    for _pr, r in retained_slice[data_start_offset:]:
        if len(r) != max_width:
            ragged += 1
            r = list(r) + [""] * (max_width - len(r)) if len(r) < max_width else list(r[:max_width])
        data_rows.append(r)
    if ragged:
        warnings.append(f"{ragged} row(s) had ragged column counts relative to table width {max_width}.")
    return unique_headers, genuine_headers, header_formula_positions, selected_header_phys_row, data_rows


def _iter_delimited_records_bounded(
    text: str,
    delimiter: str,
    *,
    max_cols: int,
    max_expanded_chars: int,
    max_dense_cells: int = MAX_DENSE_CELLS,
) -> list[tuple[int, list[str]]]:
    """Stream-parse delimited text enforcing column-width, char, and dense-cell budgets BEFORE record accumulation."""
    indexed_nonempty: list[tuple[int, list[str]]] = []
    n = len(text)
    pos = 0
    phys_row = 0
    total_chars = 0
    running_max_width = 0

    while pos < n:
        phys_row += 1
        if phys_row > MAX_CSV_PHYSICAL_ROWS:
            raise ValueError(
                f"CSV physical line count exceeds safety budget ({MAX_CSV_PHYSICAL_ROWS} lines)."
            )
        row_fields: list[str] = []
        field_buf: list[str] = []
        in_quotes = False
        at_field_start = True

        while pos < n:
            ch = text[pos]
            if in_quotes:
                if ch == '"':
                    if pos + 1 < n and text[pos + 1] == '"':
                        field_buf.append('"')
                        pos += 2
                        continue
                    in_quotes = False
                    pos += 1
                    continue
                field_buf.append(ch)
                pos += 1
            else:
                if at_field_start and ch == '"':
                    in_quotes = True
                    at_field_start = False
                    pos += 1
                elif ch == delimiter:
                    if len(row_fields) + 1 > max_cols:
                        raise ValueError(
                            f"CSV row {phys_row} exceeds maximum supported column count ({max_cols})."
                        )
                    cell_val = _fast_strip("".join(field_buf))
                    total_chars += len(cell_val)
                    if total_chars > max_expanded_chars:
                        raise ValueError(
                            f"Expanded CSV cell character volume exceeds safety budget ({max_expanded_chars} chars)."
                        )
                    row_fields.append(cell_val)
                    field_buf = []
                    at_field_start = True
                    pos += 1
                elif ch == "\r":
                    pos += 2 if (pos + 1 < n and text[pos + 1] == "\n") else 1
                    break
                elif ch == "\n":
                    pos += 1
                    break
                else:
                    field_buf.append(ch)
                    at_field_start = False
                    pos += 1

        if len(row_fields) + 1 > max_cols:
            raise ValueError(f"CSV row {phys_row} exceeds maximum supported column count ({max_cols}).")
        last_val = _fast_strip("".join(field_buf))
        total_chars += len(last_val)
        if total_chars > max_expanded_chars:
            raise ValueError(
                f"Expanded CSV cell character volume exceeds safety budget ({max_expanded_chars} chars)."
            )
        row_fields.append(last_val)

        if any(row_fields):
            running_max_width = max(running_max_width, len(row_fields))
            projected_cells = (len(indexed_nonempty) + 1) * running_max_width
            if projected_cells > max_dense_cells:
                raise ValueError(
                    f"Projected CSV dense cell allocation ({projected_cells} cells) "
                    f"exceeds safety budget of {max_dense_cells} cells."
                )
            indexed_nonempty.append((phys_row, row_fields))

    return indexed_nonempty


def _read_csv_detailed(
    path: Path,
    encoding: str | None,
    header_row: int | None,
    *,
    no_header: bool = False,
    max_dense_cells: int = MAX_DENSE_CELLS,
    max_expanded_chars: int = MAX_EXPANDED_CHARS,
) -> tuple[list[str], list[str | None], list[int], list[list[str]], list[dict[str, Any]], list[str]]:
    if no_header and header_row is not None:
        raise ValueError("Cannot combine --no-header with --header-row.")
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

    indexed_rows = _iter_delimited_records_bounded(
        text,
        delimiter,
        max_cols=MAX_TABLE_COLS,
        max_expanded_chars=max_expanded_chars,
        max_dense_cells=max_dense_cells,
    )

    if not indexed_rows:
        if header_row is not None:
            raise ValueError(f"Selected --header-row {header_row} is absent or blank (CSV is empty).")
        return [], [], [], [], [], ["CSV contains no non-empty rows."]
    headers, genuine_headers, _hdr_fpos, _hdr_phys, data_rows = _normalize_indexed_headers_and_rows(
        indexed_rows,
        header_row,
        warnings,
        max_dense_cells=max_dense_cells,
        no_header=no_header,
    )
    orig_indices = list(range(len(headers)))
    return headers, genuine_headers, orig_indices, data_rows, [], warnings


def _read_csv(
    path: Path, encoding: str | None, header_row: int | None
) -> tuple[list[str], list[list[str]], list[dict[str, Any]], list[str]]:
    headers, _orig_headers, _orig_indices, data_rows, formulas, warnings = _read_csv_detailed(
        path, encoding=encoding, header_row=header_row
    )
    return headers, data_rows, formulas, warnings


def _strip_ns(tag: str) -> str:
    return tag.rsplit("}", 1)[-1] if "}" in tag else tag


def _read_xml_member_bounded(
    zf: zipfile.ZipFile,
    member_name: str,
    *,
    max_bytes: int,
) -> bytes:
    """Stream-read an archive XML member enforcing actual byte caps and encoding-consistent DTD rejection."""
    info = zf.getinfo(member_name)
    if info.file_size > max_bytes:
        raise ValueError(f"XLSX XML entry '{member_name}' exceeds uncompressed safety budget ({max_bytes} bytes).")
    chunks: list[bytes] = []
    total = 0
    with zf.open(member_name, "r") as fh:
        while True:
            chunk = fh.read(65536)
            if not chunk:
                break
            total += len(chunk)
            if total > max_bytes:
                raise ValueError(
                    f"XLSX XML entry '{member_name}' actual decompressed stream exceeds safety budget ({max_bytes} bytes)."
                )
            chunks.append(chunk)
    raw = b"".join(chunks)
    if _XML_DTD_OR_ENTITY_RE.search(raw) or (
        b"\x00" in raw and _XML_DTD_OR_ENTITY_RE.search(raw.replace(b"\x00", b""))
    ):
        raise ValueError(f"Unsupported XML DTD or entity declaration in '{member_name}'.")
    return raw


def _parse_small_xml_checked(zf: zipfile.ZipFile, member_name: str) -> ET.Element:
    raw = _read_xml_member_bounded(zf, member_name, max_bytes=MAX_SMALL_XML_BYTES)
    depth = 0
    elem_count = 0
    root: ET.Element | None = None
    for event, elem in ET.iterparse(io.BytesIO(raw), events=("start", "end")):
        if event == "start":
            elem_count += 1
            if elem_count > MAX_SMALL_XML_ELEMENTS:
                raise ValueError(
                    f"XML element count in '{member_name}' exceeds metadata safety limit ({MAX_SMALL_XML_ELEMENTS})."
                )
            depth += 1
            if depth > MAX_XML_DEPTH:
                raise ValueError(f"XML nesting depth in '{member_name}' exceeds limit ({MAX_XML_DEPTH}).")
            if root is None:
                root = elem
        else:
            depth -= 1
    if root is None:
        raise ValueError(f"Empty XML document in '{member_name}'.")
    return root


def _load_shared_strings_streaming(zf: zipfile.ZipFile, member_name: str) -> list[str]:
    raw = _read_xml_member_bounded(zf, member_name, max_bytes=MAX_XML_UNCOMPRESSED_BYTES)
    shared_strings: list[str] = []
    total_chars = 0
    depth = 0
    elem_count = 0
    for event, elem in ET.iterparse(io.BytesIO(raw), events=("start", "end")):
        if event == "start":
            elem_count += 1
            if elem_count > MAX_WORKSHEET_XML_ELEMENTS:
                raise ValueError("XLSX sharedStrings XML element count exceeds safety budget.")
            depth += 1
            if depth > MAX_XML_DEPTH:
                raise ValueError(f"XML nesting depth in '{member_name}' exceeds limit ({MAX_XML_DEPTH}).")
        else:
            depth -= 1
            if _strip_ns(elem.tag) == "si":
                if len(shared_strings) >= MAX_SHARED_STRINGS:
                    raise ValueError(
                        f"XLSX shared string count exceeds safety budget ({MAX_SHARED_STRINGS})."
                    )
                raw_s = "".join(node.text or "" for node in elem.iter() if _strip_ns(node.tag) == "t")
                total_chars += len(raw_s)
                if total_chars > MAX_SHARED_STRING_CHARS:
                    raise ValueError("XLSX shared string character volume exceeds safety budget.")
                shared_strings.append(raw_s.strip())
                elem.clear()
    return shared_strings


def _validate_dimension_ref(ref_attr: str) -> None:
    ref = ref_attr.strip()
    if not ref:
        return
    m = DIMENSION_RANGE_RE.match(ref)
    if not m:
        raise ValueError(f"Invalid XLSX worksheet dimension reference '{ref}'.")
    c1, r1_s, c2, r2_s = m.groups()
    col1 = _col_letters_to_index(c1)
    row1 = int(r1_s)
    if col1 < 0 or col1 >= MAX_XLSX_COLS or row1 < 1 or row1 > MAX_XLSX_ROWS:
        raise ValueError(f"XLSX worksheet dimension '{ref}' exceeds Excel bounds.")
    if c2 and r2_s:
        col2 = _col_letters_to_index(c2)
        row2 = int(r2_s)
        if col2 < 0 or col2 >= MAX_XLSX_COLS or row2 < 1 or row2 > MAX_XLSX_ROWS:
            raise ValueError(f"XLSX worksheet dimension '{ref}' exceeds Excel bounds.")
        if col2 < col1 or row2 < row1:
            raise ValueError(f"Inverted XLSX worksheet dimension range '{ref}'.")


def _read_xlsx_detailed(
    path: Path,
    target_sheet: str | None,
    header_row: int | None,
    *,
    no_header: bool = False,
    redact_formula_headers: bool = False,
    max_dense_cells: int = MAX_DENSE_CELLS,
    max_expanded_chars: int = MAX_EXPANDED_CHARS,
    max_formula_pattern_chars: int = MAX_FORMULA_PATTERN_CHARS,
) -> tuple[
    str,
    list[dict[str, Any]],
    list[str],
    list[str | None],
    list[int],
    dict[int, set[int]],
    list[list[str]],
    list[dict[str, Any]],
    list[str],
]:
    if no_header and header_row is not None:
        raise ValueError("Cannot combine --no-header with --header-row.")
    warnings: list[str] = []
    raw_formula_records: list[dict[str, Any]] = []
    with zipfile.ZipFile(path, "r") as zf:
        total_uncompressed = sum(info.file_size for info in zf.infolist())
        if total_uncompressed > MAX_XML_UNCOMPRESSED_BYTES:
            raise ValueError("XLSX uncompressed XML size exceeds safety budget.")

        shared_strings: list[str] = []
        if "xl/sharedStrings.xml" in zf.namelist():
            shared_strings = _load_shared_strings_streaming(zf, "xl/sharedStrings.xml")

        if "xl/workbook.xml" not in zf.namelist():
            raise ValueError("Malformed XLSX: missing xl/workbook.xml")

        rels_map: dict[str, str] = {}
        if "xl/_rels/workbook.xml.rels" in zf.namelist():
            rels_root = _parse_small_xml_checked(zf, "xl/_rels/workbook.xml.rels")
            for rel in rels_root:
                if _strip_ns(rel.tag) == "Relationship":
                    rid = rel.attrib.get("Id", "")
                    target = rel.attrib.get("Target", "").lstrip("/")
                    if target and not target.startswith("xl/"):
                        target = f"xl/{target}"
                    rels_map[rid] = target

        wb_root = _parse_small_xml_checked(zf, "xl/workbook.xml")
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

        if target_sheet:
            chosen = next((sm for sm in sheets_meta if sm["name"] == target_sheet), None)
            if chosen is None:
                raise ValueError(f"Requested sheet '{target_sheet}' not found.")
        else:
            chosen = next((sm for sm in sheets_meta if sm["state"] == "visible"), sheets_meta[0])

        sheet_path = chosen["xml_path"]
        if sheet_path not in zf.namelist():
            raise ValueError(f"Worksheet XML '{sheet_path}' missing from archive.")

        ws_bytes = _read_xml_member_bounded(zf, sheet_path, max_bytes=MAX_XML_UNCOMPRESSED_BYTES)
        hidden_cols = 0
        hidden_rows = 0
        grid: dict[int, dict[int, str]] = {}
        populated_col_set: set[int] = set()
        max_col = -1
        xml_elements_seen = 0
        cell_elements_seen = 0
        total_formula_cells = 0
        expanded_chars_total = 0
        formula_pattern_chars_total = 0
        # Map si -> (master_col_idx, master_row_1based, master_raw_formula, master_parsed)
        shared_formula_masters: dict[str, tuple[int, int, str, dict[str, Any]]] = {}
        formula_info_by_col: dict[int, dict[str, Any]] = {}
        formula_coords_1based: set[tuple[int, int]] = set()
        # Retain immutable shared dependency sets ONLY for the candidate header row (A-P0-03)
        cell_formula_ref_orig_cols: dict[tuple[int, int], frozenset[int]] = {}
        first_nonempty_row_1based: int | None = None
        uncached_formula_cells = 0

        depth = 0
        next_default_row_1based = 1
        ws_root: ET.Element | None = None
        for event, elem in ET.iterparse(io.BytesIO(ws_bytes), events=("start", "end")):
            if event == "start":
                xml_elements_seen += 1
                if xml_elements_seen > MAX_WORKSHEET_XML_ELEMENTS:
                    raise ValueError(
                        f"Worksheet XML element count exceeds safety budget ({MAX_WORKSHEET_XML_ELEMENTS})."
                    )
                depth += 1
                if depth > MAX_XML_DEPTH:
                    raise ValueError(f"Worksheet XML nesting depth exceeds limit ({MAX_XML_DEPTH}).")
                if ws_root is None:
                    ws_root = elem
                continue

            depth -= 1
            etag = _strip_ns(elem.tag)
            if etag == "dimension":
                _validate_dimension_ref(elem.attrib.get("ref", ""))
                elem.clear()
            elif etag == "col":
                if elem.attrib.get("hidden") in {"1", "true"}:
                    cmin = int(elem.attrib.get("min", "1"))
                    cmax = int(elem.attrib.get("max", str(cmin)))
                    if cmin < 1 or cmax > MAX_XLSX_COLS or cmax < cmin:
                        raise ValueError("Invalid XLSX <col> bounds in worksheet.")
                    hidden_cols += max(1, cmax - cmin + 1)
                elem.clear()
            elif etag == "row":
                if elem.attrib.get("hidden") in {"1", "true"}:
                    hidden_rows += 1
                r_attr = elem.attrib.get("r", "").strip()
                if r_attr:
                    try:
                        row_1based = int(r_attr)
                    except ValueError as exc:
                        raise ValueError(f"Invalid XLSX row index '{r_attr}'.") from exc
                else:
                    row_1based = next_default_row_1based
                if row_1based < 1 or row_1based > MAX_XLSX_ROWS:
                    raise ValueError(f"XLSX row index {row_1based} exceeds Excel maximum ({MAX_XLSX_ROWS}).")
                next_default_row_1based = row_1based + 1
                r_idx = row_1based - 1
                row_map: dict[int, str] | None = None
                seq_col = 0
                for c_el in elem:
                    if _strip_ns(c_el.tag) != "c":
                        continue
                    cell_elements_seen += 1
                    if cell_elements_seen > MAX_WORKSHEET_CELL_ELEMENTS:
                        raise ValueError(
                            f"Worksheet cell element count exceeds safety budget ({MAX_WORKSHEET_CELL_ELEMENTS})."
                        )
                    ref = c_el.attrib.get("r", "").strip()
                    if ref:
                        m = CELL_REF_RE.match(ref)
                        if not m:
                            raise ValueError(f"Invalid XLSX cell reference '{ref}'.")
                        c_idx = _col_letters_to_index(m.group(1))
                        cell_r_num = int(m.group(2))
                        if cell_r_num != row_1based:
                            raise ValueError(
                                f"Inconsistent XLSX cell reference '{ref}' inside row {row_1based}."
                            )
                    else:
                        c_idx = seq_col
                    if c_idx < 0 or c_idx >= MAX_XLSX_COLS:
                        raise ValueError(
                            f"XLSX column index {c_idx + 1} exceeds Excel maximum ({MAX_XLSX_COLS})."
                        )
                    seq_col = c_idx + 1

                    ctype = c_el.attrib.get("t", "")
                    has_f = False
                    f_raw = ""
                    f_si: str | None = None
                    v_text: str | None = None
                    has_inline_is = False
                    inline_parts: list[str] = []
                    for child in c_el:
                        ctag = _strip_ns(child.tag)
                        if ctag == "f":
                            has_f = True
                            f_raw = (child.text or "").strip()
                            f_si = child.attrib.get("si")
                        elif ctag == "v":
                            v_text = child.text if child.text is not None else ""
                        elif ctag == "is":
                            has_inline_is = True
                            inline_parts = [
                                n.text or "" for n in child.iter() if _strip_ns(n.tag) == "t"
                            ]

                    if has_f:
                        total_formula_cells += 1
                        if total_formula_cells > MAX_FORMULA_CELLS:
                            raise ValueError(
                                f"Worksheet formula count exceeds safety budget ({MAX_FORMULA_CELLS})."
                            )
                        is_vertical_shared_follower = False
                        if f_raw:
                            parsed_f = _analyze_formula(f_raw, row_1based)
                            if f_si is not None:
                                shared_formula_masters[f_si] = (c_idx, row_1based, f_raw, parsed_f)
                            ex_display = f_raw
                        elif f_si is not None and f_si in shared_formula_masters:
                            m_c_idx, m_row_1b, m_raw_f, m_parsed = shared_formula_masters[f_si]
                            if c_idx == m_c_idx:
                                parsed_f = m_parsed
                                is_vertical_shared_follower = True
                            else:
                                # Translate relative column references when shared formula fills horizontally
                                parsed_f = _analyze_formula(
                                    m_raw_f, m_row_1b, col_offset=(c_idx - m_c_idx)
                                )
                            ex_display = parsed_f["forensic_pattern"]
                        elif f_si is not None:
                            # Never interpolate unvalidated raw si attribute text into pattern output
                            parsed_f = {
                                "forensic_pattern": "<shared_formula_unresolved>",
                                "sanitized_pattern": "<shared_formula_unresolved>",
                                "ref_cols": frozenset(),
                                "has_string_lit": False,
                                "has_sheet_or_ext": False,
                                "has_named_or_unknown": True,
                            }
                            ex_display = "<shared_formula_unresolved>"
                        else:
                            parsed_f = {
                                "forensic_pattern": "<empty_formula>",
                                "sanitized_pattern": "<empty_formula>",
                                "ref_cols": frozenset(),
                                "has_string_lit": False,
                                "has_sheet_or_ext": False,
                                "has_named_or_unknown": False,
                            }
                            ex_display = "<empty_formula>"

                        col_f = formula_info_by_col.setdefault(
                            c_idx,
                            {
                                "count": 0,
                                "forensic_patterns": set(),
                                "sanitized_patterns": set(),
                                "examples": [],
                                "ref_cols": set(),
                                "has_string_lit": False,
                                "has_sheet_or_ext": False,
                                "has_named_or_unknown": False,
                            },
                        )
                        col_f["count"] += 1
                        if not is_vertical_shared_follower:
                            if parsed_f["sanitized_pattern"] not in col_f["sanitized_patterns"]:
                                formula_pattern_chars_total += len(parsed_f["sanitized_pattern"])
                                if formula_pattern_chars_total > max_formula_pattern_chars:
                                    raise ValueError(
                                        f"Formula pattern character volume exceeds safety budget ({max_formula_pattern_chars} chars)."
                                    )
                            col_f["forensic_patterns"].add(parsed_f["forensic_pattern"])
                            col_f["sanitized_patterns"].add(parsed_f["sanitized_pattern"])
                            col_f["ref_cols"].update(parsed_f["ref_cols"])
                            col_f["has_string_lit"] = col_f["has_string_lit"] or parsed_f["has_string_lit"]
                            col_f["has_sheet_or_ext"] = col_f["has_sheet_or_ext"] or parsed_f["has_sheet_or_ext"]
                            col_f["has_named_or_unknown"] = (
                                col_f["has_named_or_unknown"] or parsed_f["has_named_or_unknown"]
                            )
                            if ex_display not in col_f["examples"] and len(col_f["examples"]) < 2:
                                col_f["examples"].append(ex_display)

                        is_candidate_header_row = (
                            (row_1based == header_row)
                            if header_row is not None
                            else (first_nonempty_row_1based is None or row_1based <= first_nonempty_row_1based)
                        )
                        if is_candidate_header_row:
                            if header_row is None and first_nonempty_row_1based is not None and row_1based < first_nonempty_row_1based:
                                formula_coords_1based.clear()
                                cell_formula_ref_orig_cols.clear()
                            formula_coords_1based.add((row_1based, c_idx))
                            cell_formula_ref_orig_cols[(row_1based, c_idx)] = parsed_f["ref_cols"]

                        has_cached_value = (v_text is not None) or has_inline_is
                        if not has_cached_value:
                            uncached_formula_cells += 1

                    if ctype == "s" and v_text is not None and _fast_strip(v_text) != "":
                        try:
                            val = shared_strings[int(_fast_strip(v_text))]
                        except (ValueError, IndexError):
                            val = ""
                    elif ctype == "inlineStr":
                        val = "".join(inline_parts).strip()
                    elif ctype == "b" and v_text is not None and _fast_strip(v_text) != "":
                        val = "TRUE" if _fast_strip(v_text) == "1" else "FALSE"
                    elif ctype == "e":
                        val = ""
                    else:
                        val = _fast_strip(v_text) if v_text else ""

                    if val or has_f:
                        if first_nonempty_row_1based is None or row_1based < first_nonempty_row_1based:
                            if header_row is None and first_nonempty_row_1based is not None:
                                formula_coords_1based = {rc for rc in formula_coords_1based if rc[0] == row_1based}
                                cell_formula_ref_orig_cols = {
                                    rc: v for rc, v in cell_formula_ref_orig_cols.items() if rc[0] == row_1based
                                }
                            first_nonempty_row_1based = row_1based
                        expanded_chars_total += len(val)
                        if expanded_chars_total > max_expanded_chars:
                            raise ValueError(
                                f"Expanded XLSX cell character volume exceeds safety budget ({max_expanded_chars} chars)."
                            )
                        if c_idx not in populated_col_set and len(populated_col_set) >= MAX_TABLE_COLS:
                            raise ValueError(
                                f"Worksheet populated column count exceeds safety budget ({MAX_TABLE_COLS})."
                            )
                        populated_col_set.add(c_idx)
                        max_col = max(max_col, c_idx)
                        if row_map is None:
                            row_map = grid.setdefault(r_idx, {})
                        row_map[c_idx] = val

                if grid and populated_col_set and (len(grid) * len(populated_col_set) > max_dense_cells):
                    raise ValueError(
                        f"Projected worksheet dense cell allocation ({len(grid) * len(populated_col_set)} cells) "
                        f"exceeds safety budget of {max_dense_cells} cells."
                    )
                elem.clear()
            elif depth == 1 and elem is not ws_root:
                elem.clear()

        if ws_root is not None:
            ws_root.clear()

        if hidden_cols:
            warnings.append(f"Active worksheet '{chosen['name']}' contains {hidden_cols} hidden column(s).")
        if hidden_rows:
            warnings.append(f"Active worksheet '{chosen['name']}' contains {hidden_rows} hidden row(s).")
        if uncached_formula_cells:
            warnings.append(
                f"{uncached_formula_cells} formula cell(s) have no cached value; open/re-save workbook if numeric values appear missing."
            )

        if not grid or not populated_col_set or max_col < 0:
            if header_row is not None:
                raise ValueError(
                    f"Selected --header-row {header_row} is absent or blank (active worksheet is empty)."
                )
            return (
                chosen["name"],
                [{"name": s["name"], "state": s["state"]} for s in sheets_meta],
                [],
                [],
                [],
                {},
                [],
                [],
                warnings + ["Active worksheet is empty."],
            )

        populated_cols = sorted(populated_col_set)
        if len(populated_cols) > MAX_TABLE_COLS:
            raise ValueError(
                f"Worksheet populated column count ({len(populated_cols)}) exceeds safety budget ({MAX_TABLE_COLS})."
            )
        projected_dense = len(grid) * len(populated_cols)
        if projected_dense > max_dense_cells:
            raise ValueError(
                f"Projected dense table allocation ({projected_dense} cells) exceeds safety budget ({max_dense_cells})."
            )

        if populated_cols != list(range(len(populated_cols))):
            omitted_gap_cols = (max_col + 1) - len(populated_cols)
            warnings.append(
                f"Compressed sparse empty worksheet columns: retained {len(populated_cols)} populated column(s) across Excel span 1..{max_col + 1} (omitted {omitted_gap_cols} empty gap column(s))."
            )

        indexed_dense_rows: list[tuple[int, list[str]]] = []
        for r_idx in sorted(grid.keys()):
            rmap = grid[r_idx]
            if rmap:
                indexed_dense_rows.append((r_idx + 1, [rmap.get(c, "") for c in populated_cols]))

        if not indexed_dense_rows:
            if header_row is not None:
                raise ValueError(
                    f"Selected --header-row {header_row} is absent or blank (active worksheet has no populated rows)."
                )
            return (
                chosen["name"],
                [{"name": s["name"], "state": s["state"]} for s in sheets_meta],
                [],
                [],
                [],
                {},
                [],
                [],
                warnings + ["Active worksheet has no non-empty cells."],
            )

        (
            headers,
            genuine_headers,
            hdr_formula_positions,
            selected_hdr_phys_row,
            data_rows,
        ) = _normalize_indexed_headers_and_rows(
            indexed_dense_rows,
            header_row,
            warnings,
            orig_col_indices=populated_cols,
            max_dense_cells=max_dense_cells,
            no_header=no_header,
            formula_coords_1based=formula_coords_1based,
            redact_formula_headers=redact_formula_headers,
        )
        n_data = len(data_rows)
        orig_to_pos = {orig_c: pos for pos, orig_c in enumerate(populated_cols) if pos < len(headers)}
        header_formula_ref_table_cols: dict[int, set[int]] = {}
        if selected_hdr_phys_row is not None:
            for tpos in hdr_formula_positions:
                orig_c_h = populated_cols[tpos] if tpos < len(populated_cols) else tpos
                ref_origs = cell_formula_ref_orig_cols.get((selected_hdr_phys_row, orig_c_h), frozenset())
                header_formula_ref_table_cols[tpos] = {
                    orig_to_pos[rc] for rc in ref_origs if rc in orig_to_pos
                }

        for orig_c_idx, finfo in sorted(formula_info_by_col.items()):
            pos_opt = orig_to_pos.get(orig_c_idx)
            col_name = headers[pos_opt] if pos_opt is not None else f"col_{_index_to_col_letters(orig_c_idx)}"
            col_pos_1based = (pos_opt + 1) if pos_opt is not None else None
            # Represent dependencies via compact physical/table column indices & short Excel letters (never duplicating 16KB headers!)
            ref_orig_sorted = sorted(finfo["ref_cols"])
            ref_positions_1based = [
                orig_to_pos[rc] + 1 for rc in ref_orig_sorted if rc in orig_to_pos
            ]
            ref_excel_cols = [_index_to_col_letters(rc) for rc in ref_orig_sorted]
            raw_formula_records.append(
                {
                    "column": col_name,
                    "column_position_1based": col_pos_1based,
                    "source_column_index_1based": orig_c_idx + 1,
                    "formula_cell_count": finfo["count"],
                    "data_row_count": n_data,
                    "referenced_column_positions_1based": ref_positions_1based,
                    "referenced_excel_columns": ref_excel_cols,
                    "_ref_table_positions_0based": [
                        orig_to_pos[rc] for rc in ref_orig_sorted if rc in orig_to_pos
                    ],
                    "_forensic_patterns": sorted(finfo["forensic_patterns"]),
                    "_sanitized_patterns": sorted(finfo["sanitized_patterns"]),
                    "_raw_examples": list(finfo["examples"]),
                    "_has_string_lit": bool(finfo["has_string_lit"]),
                    "_has_sheet_or_ext": bool(finfo["has_sheet_or_ext"]),
                    "_has_named_or_unknown": bool(finfo["has_named_or_unknown"]),
                }
            )

        return (
            chosen["name"],
            [{"name": s["name"], "state": s["state"]} for s in sheets_meta],
            headers,
            genuine_headers,
            populated_cols,
            header_formula_ref_table_cols,
            data_rows,
            raw_formula_records,
            warnings,
        )


def _read_xlsx(
    path: Path, target_sheet: str | None, header_row: int | None
) -> tuple[str, list[dict[str, Any]], list[str], list[list[str]], list[dict[str, Any]], list[str]]:
    (
        active_sheet,
        sheets_meta,
        headers,
        _genuine_headers,
        _populated_cols,
        _hdr_formula_refs,
        data_rows,
        raw_formulas,
        warnings,
    ) = _read_xlsx_detailed(
        path,
        target_sheet=target_sheet,
        header_row=header_row,
        redact_formula_headers=True,
    )
    safe_formulas = _finalize_xlsx_formulas(
        raw_formulas,
        structure_only=True,
        sensitive_col_positions={i for i, h in enumerate(headers) if COORD_NAME_RE.search(h)},
        allow_raw_formula_literals=False,
    )
    return active_sheet, sheets_meta, headers, data_rows, safe_formulas, warnings


def _finalize_xlsx_formulas(
    raw_formula_records: list[dict[str, Any]],
    *,
    structure_only: bool,
    sensitive_col_positions: set[int],
    allow_raw_formula_literals: bool = False,
) -> list[dict[str, Any]]:
    """Produce allow-list-sanitized XLSX formula summaries using compact index dependencies (A-P0-02, A-P0-03)."""
    finalized: list[dict[str, Any]] = []
    for rec in raw_formula_records:
        col_pos_1b = rec.get("column_position_1based")
        own_pos_0b = (int(col_pos_1b) - 1) if col_pos_1b is not None else -1
        ref_pos_0b = list(rec.get("_ref_table_positions_0based") or [])
        must_sanitize = (
            not bool(allow_raw_formula_literals)
            or bool(structure_only)
            or (own_pos_0b in sensitive_col_positions)
            or any(rp in sensitive_col_positions for rp in ref_pos_0b)
            or bool(rec.get("_has_string_lit"))
            or bool(rec.get("_has_sheet_or_ext"))
            or bool(rec.get("_has_named_or_unknown"))
        )
        patterns = rec["_sanitized_patterns"] if must_sanitize else rec["_forensic_patterns"]
        finalized.append(
            {
                "column": rec["column"],
                "column_position_1based": col_pos_1b,
                "source_column_index_1based": rec["source_column_index_1based"],
                "formula_cell_count": rec["formula_cell_count"],
                "data_row_count": rec["data_row_count"],
                "referenced_column_positions_1based": rec["referenced_column_positions_1based"],
                "referenced_excel_columns": rec["referenced_excel_columns"],
                "distinct_normalized_patterns": len(patterns),
                "normalized_patterns": patterns[:3],
                "examples": None if must_sanitize else "; ".join(rec.get("_raw_examples") or []),
                "literals_sanitized": must_sanitize,
            }
        )
    return finalized


def _resolve_requested_column_indices(
    requested: Iterable[str] | None,
    headers: list[str],
    genuine_headers: list[str | None],
    orig_col_indices: list[int],
    *,
    fmt: str,
    flag_label: str,
    warn_on_missing: bool,
    allow_synthetic_display_match: bool,
    warnings: list[str],
) -> set[int]:
    """Resolve column arguments to unique physical indices using genuine-header identity and '#<col>' / 'col:<col>' selectors."""
    if requested is None:
        return set()

    genuine_exact_map: dict[str, list[int]] = {}
    genuine_casefold_map: dict[str, list[int]] = {}
    synthetic_exact_map: dict[str, int] = {}
    synthetic_casefold_map: dict[str, int] = {}
    phys_1based_to_idx: dict[int, int] = {}

    for idx, h in enumerate(headers):
        phys_1b = (orig_col_indices[idx] + 1) if idx < len(orig_col_indices) else (idx + 1)
        phys_1based_to_idx[phys_1b] = idx
        gh = genuine_headers[idx] if idx < len(genuine_headers) else h
        if gh is not None:
            genuine_exact_map.setdefault(gh, []).append(idx)
            genuine_casefold_map.setdefault(gh.casefold(), []).append(idx)
        else:
            synthetic_exact_map[h] = idx
            synthetic_casefold_map[h.casefold()] = idx

    resolved: set[int] = set()
    unknown: list[str] = []
    for raw_name in requested:
        req = str(raw_name).strip()
        if not req:
            continue

        # 0. Explicit literal-header escape ('name:<literal>') bypasses physical-selector syntax
        if req.lower().startswith("name:"):
            req = req[5:]
            if not req:
                continue
        else:
            # 1. Explicit physical column selectors ('#<1based>', 'col:<1based>', or XLSX 'col:<LETTERS>')
            # ALWAYS take precedence over genuine headers that happen to share selector syntax (A-P0-01).
            m_num = _PHYS_COL_NUM_SELECTOR_RE.match(req)
            if m_num:
                phys_1b = int(m_num.group(1))
                if phys_1b not in phys_1based_to_idx:
                    raise ValueError(
                        f"Selected physical column '{req}' in {flag_label} is out of range or unpopulated."
                    )
                resolved.add(phys_1based_to_idx[phys_1b])
                continue
            if fmt == "xlsx":
                m_let = _PHYS_COL_EXCEL_SELECTOR_RE.match(req)
                if m_let:
                    phys_1b = _col_letters_to_index(m_let.group(1)) + 1
                    if phys_1b not in phys_1based_to_idx:
                        raise ValueError(
                            f"Selected Excel physical column '{req}' in {flag_label} is out of range or unpopulated."
                        )
                    resolved.add(phys_1based_to_idx[phys_1b])
                    continue

        # 2. Exact genuine non-empty source header match (fail closed on repeated genuine headers!)
        exact_matches = genuine_exact_map.get(req, [])
        if len(exact_matches) == 1:
            resolved.add(exact_matches[0])
            continue
        if len(exact_matches) > 1:
            phys_cols = [
                (orig_col_indices[i] + 1) if i < len(orig_col_indices) else (i + 1)
                for i in exact_matches
            ]
            raise ValueError(
                f"Ambiguous repeated source header '{_preview_colname(req)}' in {flag_label} matches multiple physical columns {phys_cols}; "
                "disambiguate explicitly with '#<col>' or 'col:<col>'."
            )

        # 3. Case-insensitive genuine source header match (fail closed on any multi-column ambiguity!)
        ci_matches = genuine_casefold_map.get(req.casefold(), [])
        if len(ci_matches) == 1:
            resolved.add(ci_matches[0])
            continue
        if len(ci_matches) > 1:
            phys_cols = [
                (orig_col_indices[i] + 1) if i < len(orig_col_indices) else (i + 1)
                for i in ci_matches
            ]
            raise ValueError(
                f"Ambiguous column name '{_preview_colname(req)}' in {flag_label} matches multiple physical columns {phys_cols}; "
                "specify exact case-sensitive header or '#<col>'."
            )

        # 4. Reject generated duplicate-suffix display names ('class__2') derived from repeated genuine headers
        dup_display = [
            idx
            for idx, h in enumerate(headers)
            if (idx < len(genuine_headers) and genuine_headers[idx] is not None)
            and h.casefold() == req.casefold()
        ]
        if dup_display:
            gh0 = genuine_headers[dup_display[0]] or req
            raise ValueError(
                f"Disambiguated duplicate display name '{_preview_colname(req)}' in {flag_label} derives from repeated source header "
                f"'{_preview_colname(gh0)}'; specify explicit physical column '#<col>' or 'col:<col>'."
            )

        # 5. Synthetic display-name match for blank, headerless, or formula-redacted columns
        if req in synthetic_exact_map or req.casefold() in synthetic_casefold_map:
            syn_idx = synthetic_exact_map.get(req, synthetic_casefold_map[req.casefold()])
            if allow_synthetic_display_match:
                resolved.add(syn_idx)
                continue
            phys_1b = (orig_col_indices[syn_idx] + 1) if syn_idx < len(orig_col_indices) else (syn_idx + 1)
            raise ValueError(
                f"Synthetic header '{_preview_colname(req)}' in {flag_label} cannot authorize physical column {phys_1b} "
                f"in --structure-only mode; pass '#{phys_1b}' or 'col:{phys_1b}' after verifying column layout."
            )

        unknown.append(_preview_colname(req))

    if warn_on_missing and unknown:
        warnings.append(f"Unknown column(s) in {flag_label} ignored: {', '.join(sorted(set(unknown)))}.")
    return resolved


def _json_escaped_utf8_bytes(s: str) -> int:
    """Exact UTF-8 byte length of json.dumps(s, ensure_ascii=False), including surrounding quotes."""
    extra = s.count('"') + s.count("\\")
    if _JSON_CTRL_RE.search(s):
        for m in _JSON_CTRL_RE.finditer(s):
            extra += 1 if m.group(0) in "\b\t\n\f\r" else 5
    return 2 + len(s.encode("utf-8")) + extra


def _estimate_json_bytes_bounded(
    obj: Any,
    max_bytes: int,
    *,
    indent: int | None = 2,
    trailing_newline: bool = True,
) -> int:
    """Compute exact UTF-8 JSON size (matching indent and trailing newline) and abort immediately above max_bytes."""
    total = 1 if trailing_newline else 0
    if total > max_bytes:
        raise ValueError(f"Projected JSON output size exceeds safety budget ({max_bytes} bytes).")
    stack: list[tuple[Any, int]] = [(obj, 0)]
    while stack:
        cur, depth = stack.pop()
        if cur is None:
            total += 4
        elif cur is True:
            total += 4
        elif cur is False:
            total += 5
        elif isinstance(cur, int):
            total += len(str(cur))
        elif isinstance(cur, float):
            total += len(json.dumps(cur, allow_nan=False))
        elif isinstance(cur, str):
            total += _json_escaped_utf8_bytes(cur)
        elif isinstance(cur, list):
            n_items = len(cur)
            if n_items == 0:
                total += 2
            elif indent is None:
                total += 2 + 2 * (n_items - 1)
                for item in cur:
                    stack.append((item, depth + 1))
            else:
                total += (
                    2
                    + n_items * (indent * (depth + 1))
                    + 2 * (n_items - 1)
                    + 2
                    + indent * depth
                )
                for item in cur:
                    stack.append((item, depth + 1))
        elif isinstance(cur, dict):
            n_items = len(cur)
            if n_items == 0:
                total += 2
            elif indent is None:
                total += 2 + 2 * n_items + 2 * (n_items - 1)
                for k, v in cur.items():
                    total += _json_escaped_utf8_bytes(str(k))
                    stack.append((v, depth + 1))
            else:
                total += (
                    2
                    + n_items * (indent * (depth + 1) + 2)
                    + 2 * (n_items - 1)
                    + 2
                    + indent * depth
                )
                for k, v in cur.items():
                    total += _json_escaped_utf8_bytes(str(k))
                    stack.append((v, depth + 1))
        else:
            total += _json_escaped_utf8_bytes(str(cur))
        if total > max_bytes:
            raise ValueError(
                f"Projected JSON output size exceeds safety budget ({max_bytes} bytes)."
            )
    return total


def _serialize_profile_json_bytes(payload: dict[str, Any], *, indent: int | None = 2) -> bytes:
    """Canonical UTF-8 JSON serializer shared between output-budget validation and CLI stdout emission."""
    return (json.dumps(payload, ensure_ascii=False, indent=indent, allow_nan=False) + "\n").encode("utf-8")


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


def _build_descriptive_shuffle_indices(
    m: int,
    *,
    group_labels_sub: list[str | None] | None,
    operand_values: list[float],
    seed_offset: int,
) -> tuple[list[int], str]:
    """Build deterministic descriptive shuffle indices distinguishing permutation from resampling."""
    if not group_labels_sub or len(group_labels_sub) != m:
        return _derangement_indices(m, seed_offset=seed_offset), "unstratified_row_descriptive_permutation"

    by_grp: dict[str, list[int]] = {}
    unassigned: list[int] = []
    for pos, g in enumerate(group_labels_sub):
        if g is None:
            unassigned.append(pos)
        else:
            by_grp.setdefault(g, []).append(pos)

    replicated_groups = {g: idxs for g, idxs in by_grp.items() if len(idxs) >= 2}
    if len(by_grp) < 2:
        return _derangement_indices(m, seed_offset=seed_offset), "unstratified_row_descriptive_permutation"

    varies_within_group = any(
        max(operand_values[i] for i in idxs) > min(operand_values[i] for i in idxs)
        for idxs in replicated_groups.values()
    )
    if replicated_groups and varies_within_group and sum(len(v) for v in replicated_groups.values()) >= m // 2:
        out = list(range(m))
        for g_rank, (_g, idxs) in enumerate(sorted(replicated_groups.items())):
            sub_perm = _derangement_indices(len(idxs), seed_offset=seed_offset + 17 * (g_rank + 1))
            for local_i, target_pos in enumerate(idxs):
                out[target_pos] = idxs[sub_perm[local_i]]
        pool_singletons = [idxs[0] for g, idxs in sorted(by_grp.items()) if len(idxs) == 1] + unassigned
        if len(pool_singletons) >= 2:
            s_perm = _derangement_indices(len(pool_singletons), seed_offset=seed_offset + 991)
            for local_i, target_pos in enumerate(pool_singletons):
                out[target_pos] = pool_singletons[s_perm[local_i]]
        return out, "within_group_descriptive_permutation"

    ordered_groups = sorted(by_grp.keys())
    g_perm = _derangement_indices(len(ordered_groups), seed_offset=seed_offset + 503)
    rng = random.Random(PERMUTATION_SEED + seed_offset + 709)
    out = list(range(m))
    used_resampling = False
    for g_i, g_name in enumerate(ordered_groups):
        dst_positions = by_grp[g_name]
        src_positions = by_grp[ordered_groups[g_perm[g_i]]]
        if len(src_positions) != len(dst_positions):
            used_resampling = True
        for k_pos, target_pos in enumerate(dst_positions):
            if k_pos < len(src_positions):
                out[target_pos] = src_positions[k_pos]
            else:
                out[target_pos] = src_positions[rng.randrange(len(src_positions))]
    if len(unassigned) >= 2:
        u_perm = _derangement_indices(len(unassigned), seed_offset=seed_offset + 887)
        for local_i, target_pos in enumerate(unassigned):
            out[target_pos] = unassigned[u_perm[local_i]]
    scheme = (
        "cluster_block_descriptive_resampling"
        if used_resampling
        else "cluster_block_descriptive_permutation"
    )
    return out, scheme


def _safe_triple_product(k: float, b: float, c: float) -> float:
    """Evaluate k * b * c with association fallback when (b * c) overflows while k * b * c is finite."""
    p1 = (k * b) * c
    if math.isfinite(p1):
        return p1
    p2 = b * (k * c)
    if math.isfinite(p2):
        return p2
    return k * (b * c)


def _exact_parsed_cells_equal(
    a: tuple[float, float, float, int | None],
    b: tuple[float, float, float, int | None],
) -> bool:
    """Unified exact numerical equality across deduplication, distinct levels, and group invariance (A-R4-P1-02)."""
    return _canonical_num_key(a[0], a[3]) == _canonical_num_key(b[0], b[3])


def _detect_candidate_structures(
    headers: list[str],
    parsed_cols_by_idx: list[list[tuple[float, float, float, int | None] | None]],
    focus_indices: set[int] | None,
    warnings: list[str],
    group_labels: list[str | None] | None = None,
    *,
    remaining_output_bytes: int = MAX_OUTPUT_JSON_BYTES,
    max_output_bytes: int = MAX_OUTPUT_JSON_BYTES,
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """Scan numeric columns using compact integer indices and pre-approved cumulative JSON output budgets (A-P0-03)."""
    candidates: list[dict[str, Any]] = []
    col_escaped_bytes: list[int] = [_json_escaped_utf8_bytes(h) for h in headers]
    used_bytes = 0

    def _charge_bytes(delta: int) -> None:
        nonlocal used_bytes
        if used_bytes + delta > remaining_output_bytes:
            raise ValueError(
                f"Projected relationship-scan JSON output exceeds safety budget ({max_output_bytes} bytes) before expression allocation."
            )
        used_bytes += delta

    def _append_approved_candidate(entry: dict[str, Any]) -> None:
        # Measure exact indented JSON size at candidate-list depth=1 (+6 bytes for indent/comma/newline)
        entry_bytes = (
            _estimate_json_bytes_bounded(
                entry,
                max(1, remaining_output_bytes - used_bytes + 32),
                indent=2,
                trailing_newline=False,
            )
            + 16
        )
        _charge_bytes(entry_bytes)
        candidates.append(entry)

    eligible_indices: list[int] = []
    too_short_cols: list[str] = []
    for c_i, h in enumerate(headers):
        if focus_indices is not None and c_i not in focus_indices:
            continue
        series = parsed_cols_by_idx[c_i]
        non_null = [item for item in series if item is not None]
        if not non_null:
            continue
        if len(non_null) < MIN_COMPLETE_ROWS_FOR_RELATIONS:
            too_short_cols.append(h)
            continue
        distinct_keys = {_canonical_num_key(item[0], item[3]) for item in non_null}
        if len(distinct_keys) < 2:
            continue
        vals = [item[0] for item in non_null]
        if max(vals) <= min(vals) and all(item[3] is None for item in non_null):
            continue
        eligible_indices.append(c_i)

    if not eligible_indices:
        short_preview = ", ".join(_preview_colname(c) for c in too_short_cols[:8])
        reason = (
            f"Fewer than {MIN_COMPLETE_ROWS_FOR_RELATIONS} complete non-sentinel rows in numeric columns ({short_preview})."
            if too_short_cols
            else "No non-constant numeric columns eligible for relation scan."
        )
        return candidates, {"performed": False, "columns_scanned": [], "reason_skipped": reason}

    if len(eligible_indices) > MAX_SCAN_NUMERIC_COLS:
        reason = (
            f"Table has {len(eligible_indices)} eligible numeric columns (> {MAX_SCAN_NUMERIC_COLS}); "
            "pass --columns col1,col2,... to scan specific subsets without combinatorial noise."
        )
        warnings.append(reason)
        return candidates, {"performed": False, "columns_scanned": [], "reason_skipped": reason}

    # Exact parsed equality ONLY for automatic deduplication; ULP/tolerance matches remain non-destructive hints (A-P1-04)
    dedup_indices: list[int] = []
    for c_idx in eligible_indices:
        is_exact_dup = False
        series_col = parsed_cols_by_idx[c_idx]
        for prev_idx in dedup_indices:
            series_prev = parsed_cols_by_idx[prev_idx]
            same_missing_mask = all((a is None) == (b is None) for a, b in zip(series_col, series_prev))
            shared = [
                (a, b)
                for a, b in zip(series_col, series_prev)
                if a is not None and b is not None
            ]
            if len(shared) < MIN_COMPLETE_ROWS_FOR_RELATIONS:
                continue
            exact_equal = all(_exact_parsed_cells_equal(a, b) for a, b in shared)
            pair_header_cost = col_escaped_bytes[prev_idx] + col_escaped_bytes[c_idx] + 320
            if exact_equal and same_missing_mask:
                if used_bytes + pair_header_cost > remaining_output_bytes:
                    raise ValueError(
                        f"Projected relationship-scan JSON output exceeds safety budget ({max_output_bytes} bytes) before expression allocation."
                    )
                _append_approved_candidate(
                    {
                        "kind": "duplicate_numeric_column",
                        "column_positions_1based": [prev_idx + 1, c_idx + 1],
                        "columns": [headers[prev_idx], headers[c_idx]],
                        "complete_rows": len(shared),
                        "note": "Columns hold exact equal parsed values and identical missingness.",
                    }
                )
                is_exact_dup = True
                break
            if exact_equal and not same_missing_mask:
                if used_bytes + pair_header_cost > remaining_output_bytes:
                    raise ValueError(
                        f"Projected relationship-scan JSON output exceeds safety budget ({max_output_bytes} bytes) before expression allocation."
                    )
                _append_approved_candidate(
                    {
                        "kind": "partial_overlap_duplicate_hint",
                        "column_positions_1based": [prev_idx + 1, c_idx + 1],
                        "columns": [headers[prev_idx], headers[c_idx]],
                        "complete_rows": len(shared),
                        "note": "Columns hold exact equal parsed values on shared non-missing rows but differ in missingness; both retained for relation scans.",
                    }
                )
            elif all(_floats_ulp_equal(a[0], b[0]) for a, b in shared):
                diffs = [
                    float(abs(a[3] - b[3])) if (a[3] is not None and b[3] is not None) else abs(a[0] - b[0])
                    for a, b in shared
                ]
                max_diff = max(diffs)
                if used_bytes + pair_header_cost > remaining_output_bytes:
                    raise ValueError(
                        f"Projected relationship-scan JSON output exceeds safety budget ({max_output_bytes} bytes) before expression allocation."
                    )
                _append_approved_candidate(
                    {
                        "kind": "ulp_near_equal_numeric_column_hint",
                        "column_positions_1based": [prev_idx + 1, c_idx + 1],
                        "columns": [headers[prev_idx], headers[c_idx]],
                        "complete_rows": len(shared),
                        "max_abs_difference": _round_sig(max_diff, 8),
                        "note": "Columns differ in exact parsed values while lying within 2 binary64 ULPs; both retained for relation scans.",
                    }
                )
            elif all(abs(a[0] - b[0]) <= max(1e-12, max(abs(a[0]), abs(b[0])) * 1e-12) for a, b in shared):
                max_diff = max(abs(a[0] - b[0]) for a, b in shared)
                if used_bytes + pair_header_cost > remaining_output_bytes:
                    raise ValueError(
                        f"Projected relationship-scan JSON output exceeds safety budget ({max_output_bytes} bytes) before expression allocation."
                    )
                _append_approved_candidate(
                    {
                        "kind": "near_identical_numeric_column_hint",
                        "column_positions_1based": [prev_idx + 1, c_idx + 1],
                        "columns": [headers[prev_idx], headers[c_idx]],
                        "complete_rows": len(shared),
                        "max_abs_difference": _round_sig(max_diff, 8),
                        "note": "Columns are numerically close (<=1e-12 tolerance) yet distinct; both retained for relation scans.",
                    }
                )
            elif all(abs(a[0] - b[0]) <= (a[2] + b[2]) for a, b in shared):
                max_diff = max(abs(a[0] - b[0]) for a, b in shared)
                if used_bytes + pair_header_cost > remaining_output_bytes:
                    raise ValueError(
                        f"Projected relationship-scan JSON output exceeds safety budget ({max_output_bytes} bytes) before expression allocation."
                    )
                _append_approved_candidate(
                    {
                        "kind": "rounding_interval_similarity_hint",
                        "column_positions_1based": [prev_idx + 1, c_idx + 1],
                        "columns": [headers[prev_idx], headers[c_idx]],
                        "complete_rows": len(shared),
                        "max_abs_difference": _round_sig(max_diff, 8),
                        "note": "Columns differ numerically but have overlapping literal display-rounding intervals; both retained for relation scans.",
                    }
                )
        if not is_exact_dup:
            dedup_indices.append(c_idx)

    # Pre-approve columns_scanned header list cost before constructing string list
    scanned_headers_cost = sum(col_escaped_bytes[i] + 12 for i in dedup_indices)
    _charge_bytes(scanned_headers_cost)

    total_rows = len(parsed_cols_by_idx[dedup_indices[0]]) if dedup_indices else 0

    # 1. Constant-sum compositional closure check (indexed strictly by integer column positions)
    reported_closures: set[tuple[str, tuple[int, ...]]] = set()
    reported_other_sums: set[tuple[int, ...]] = set()
    for target_sum, label in ((1.0, "unit_proportion_closure"), (100.0, "percent_closure")):
        is_bounded: dict[int, bool] = {}
        for c_idx in dedup_indices:
            vals = [x[0] for x in parsed_cols_by_idx[c_idx] if x is not None]
            is_bounded[c_idx] = min(vals) >= -1e-6 and max(vals) <= target_sum + 1e-3

        contiguous_runs: list[list[int]] = []
        run: list[int] = []
        for c_idx in dedup_indices:
            if is_bounded[c_idx]:
                run.append(c_idx)
            else:
                if len(run) >= 2:
                    contiguous_runs.append(list(run))
                run = []
        if len(run) >= 2:
            contiguous_runs.append(list(run))

        expanded_subsets: list[list[int]] = []
        for rset in contiguous_runs:
            rlen = len(rset)
            for win in range(2, min(rlen, 12) + 1):
                for start in range(0, rlen - win + 1):
                    expanded_subsets.append(rset[start : start + win])
            if rlen > 12:
                expanded_subsets.append(rset)
        all_bounded = [c_idx for c_idx in dedup_indices if is_bounded[c_idx]]
        if 2 <= len(all_bounded) <= 15:
            expanded_subsets.append(all_bounded)

        expanded_subsets.sort(key=len)

        for subset_idx in expanded_subsets:
            sub_tuple = tuple(subset_idx)
            key = (label, sub_tuple)
            if key in reported_closures or any(
                prev_lbl == label and set(prev_cols).issubset(set(subset_idx))
                for prev_lbl, prev_cols in reported_closures
            ):
                continue
            complete_idx = [
                i for i in range(total_rows) if all(parsed_cols_by_idx[c][i] is not None for c in subset_idx)
            ]
            m = len(complete_idx)
            if m < MIN_COMPLETE_ROWS_FOR_RELATIONS:
                continue

            grp_sub = [group_labels[i] for i in complete_idx] if group_labels else None
            perms_and_schemes = [
                _build_descriptive_shuffle_indices(
                    m,
                    group_labels_sub=grp_sub,
                    operand_values=[parsed_cols_by_idx[c][i][0] for i in complete_idx],  # type: ignore[index]
                    seed_offset=100 + off,
                )
                for off, c in enumerate(subset_idx)
            ]
            perms = [p[0] for p in perms_and_schemes]
            schemes_by_pos = {str(c + 1): perms_and_schemes[off][1] for off, c in enumerate(subset_idx)}
            shuffle_scheme = perms_and_schemes[0][1]

            row_sums: list[float] = []
            row_tols: list[float] = []
            matches = 0
            perm_matches = 0
            num_tol_eps = max(1e-9, target_sum * 1e-9)
            for pos, r_i in enumerate(complete_idx):
                total = sum(parsed_cols_by_idx[c][r_i][0] for c in subset_idx)  # type: ignore[index]
                tol = sum(parsed_cols_by_idx[c][r_i][2] for c in subset_idx) + max(1e-12, target_sum * 1e-12)  # type: ignore[index]
                row_sums.append(total)
                row_tols.append(tol)
                if abs(total - target_sum) <= tol:
                    matches += 1
                perm_cells = [
                    parsed_cols_by_idx[c][complete_idx[perms[c_i][pos]]]  # type: ignore[index]
                    for c_i, c in enumerate(subset_idx)
                ]
                perm_total = sum(cell[0] for cell in perm_cells)  # type: ignore[index]
                perm_tol = sum(cell[2] for cell in perm_cells) + max(1e-12, target_sum * 1e-12)  # type: ignore[index]
                if abs(perm_total - target_sum) <= perm_tol:
                    perm_matches += 1

            match_rate = matches / m
            perm_rate = perm_matches / m
            assert 0.0 <= match_rate <= 1.0 and 0.0 <= perm_rate <= 1.0
            min_sum = min(row_sums)
            max_sum = max(row_sums)
            med_sum = _safe_median(row_sums)
            med_tol = _safe_median(row_tols)
            max_disc = max(abs(s - target_sum) for s in row_sums)
            within_num_tol = all(abs(s - target_sum) <= num_tol_eps for s in row_sums)
            is_centered_on_target = within_num_tol or (abs(med_sum - target_sum) <= 0.5 * med_tol)
            closure_precheck_bytes = sum(col_escaped_bytes[c] + 16 for c in subset_idx) + 640

            if match_rate >= 0.95 and is_centered_on_target:
                if used_bytes + closure_precheck_bytes > remaining_output_bytes:
                    raise ValueError(
                        f"Projected relationship-scan JSON output exceeds safety budget ({max_output_bytes} bytes) before expression allocation."
                    )
                reported_closures.add(key)
                if perm_rate >= 0.25:
                    precision_class = "insufficient_variation_to_distinguish_closure"
                    note_text = (
                        "Observed row sums lie near target_sum, but low variation yields a high descriptive-shuffle match rate; "
                        "verify protocol definitions before inferring a closure constraint."
                    )
                elif within_num_tol:
                    precision_class = "numerical_tolerance_closure"
                    note_text = (
                        f"Observed row sums agree with target_sum within numerical tolerance ({num_tol_eps:g}); "
                        "if protocol definitions confirm compositional closure, components cannot vary independently."
                    )
                else:
                    precision_class = "rounding_compatible_closure"
                    note_text = (
                        "Observed row sums match target_sum within literal display-rounding precision; verify protocol "
                        "definitions to confirm compositional closure."
                    )
                c_entry: dict[str, Any] = {
                    "kind": label,
                    "closure_precision": precision_class,
                    "column_positions_1based": [c + 1 for c in subset_idx],
                    "columns": [headers[c] for c in subset_idx],
                    "target_sum": target_sum,
                    "observed_sum_min": _format_stat_float(min_sum, 8, 12),
                    "observed_sum_max": _format_stat_float(max_sum, 8, 12),
                    "max_abs_discrepancy": _round_sig(max_disc, 8),
                    "median_tolerance_used": _round_sig(med_tol, 8),
                    "complete_rows": m,
                    "match_rate": round(match_rate, 4),
                    "null_permutation_match_rate": round(perm_rate, 4),
                    "shuffle_scheme": shuffle_scheme,
                    "shuffle_schemes_by_column_position_1based": schemes_by_pos,
                    "shuffle_diagnostic_only": True,
                    "note": note_text,
                }
                if perm_rate >= 0.25:
                    c_entry["low_variation_warning"] = (
                        "not distinguishable from low-variation descriptive shuffle; verify closure definition directly"
                    )
                _append_approved_candidate(c_entry)
            elif (
                sub_tuple not in reported_other_sums
                and not any(set(prev_cols).issubset(set(subset_idx)) for prev_cols in reported_other_sums)
                and abs(med_sum) > 1e-9
            ):
                other_matches = sum(1 for s, rt in zip(row_sums, row_tols) if abs(s - med_sum) <= rt)
                if (other_matches / m) >= 0.95:
                    other_perm = 0
                    for pos in range(m):
                        perm_cells = [
                            parsed_cols_by_idx[c][complete_idx[perms[c_i][pos]]]  # type: ignore[index]
                            for c_i, c in enumerate(subset_idx)
                        ]
                        ptot = sum(cell[0] for cell in perm_cells)  # type: ignore[index]
                        ptol = sum(cell[2] for cell in perm_cells) + max(1e-12, abs(med_sum) * 1e-12)  # type: ignore[index]
                        if abs(ptot - med_sum) <= ptol:
                            other_perm += 1
                    other_pr = other_perm / m
                    assert 0.0 <= other_pr <= 1.0
                    if other_pr < 0.25:
                        if used_bytes + closure_precheck_bytes > remaining_output_bytes:
                            raise ValueError(
                                f"Projected relationship-scan JSON output exceeds safety budget ({max_output_bytes} bytes) before expression allocation."
                            )
                        reported_other_sums.add(sub_tuple)
                        _append_approved_candidate(
                            {
                                "kind": "approximate_constant_sum_hint",
                                "closure_precision": "other_constant_sum",
                                "column_positions_1based": [c + 1 for c in subset_idx],
                                "columns": [headers[c] for c in subset_idx],
                                "observed_target_sum": _format_stat_float(med_sum, 8, 12),
                                "observed_sum_min": _format_stat_float(min_sum, 8, 12),
                                "observed_sum_max": _format_stat_float(max_sum, 8, 12),
                                "max_abs_discrepancy": _round_sig(max(abs(s - med_sum) for s in row_sums), 8),
                                "median_tolerance_used": _round_sig(med_tol, 8),
                                "complete_rows": m,
                                "match_rate": round(other_matches / m, 4),
                                "null_permutation_match_rate": round(other_pr, 4),
                                "shuffle_scheme": shuffle_scheme,
                                "shuffle_schemes_by_column_position_1based": schemes_by_pos,
                                "shuffle_diagnostic_only": True,
                                "note": "Row sums stay approximately constant around a non-unit total within display rounding; check whether an unmeasured component completes a budget.",
                            }
                        )

    # 2. Seeded-random + sparse-fallback two-stage screening for Additive & Scaled Product/Ratio
    screen_rng = random.Random(PERMUTATION_SEED + 77)
    if total_rows > SCREEN_SAMPLE_ROWS:
        global_sample_ids = sorted(screen_rng.sample(range(total_rows), SCREEN_SAMPLE_ROWS))
    else:
        global_sample_ids = list(range(total_rows))

    sampled_cols = {c_idx: [parsed_cols_by_idx[c_idx][i] for i in global_sample_ids] for c_idx in dedup_indices}
    non_null_idx = {
        c_idx: {i for i, v in enumerate(parsed_cols_by_idx[c_idx]) if v is not None} for c_idx in dedup_indices
    }
    nonzero_idx = {
        c_idx: {i for i, v in enumerate(parsed_cols_by_idx[c_idx]) if v is not None and abs(v[0]) > 1e-12}
        for c_idx in dedup_indices
    }

    n_cols = len(dedup_indices)
    for pos_b in range(n_cols):
        col_b_idx = dedup_indices[pos_b]
        sb = sampled_cols[col_b_idx]
        for pos_c in range(pos_b + 1, n_cols):
            col_c_idx = dedup_indices[pos_c]
            sc = sampled_cols[col_c_idx]
            common_bc: set[int] | None = None
            common_nz_bc: set[int] | None = None
            for pos_a in range(n_cols):
                if pos_a in (pos_b, pos_c):
                    continue
                col_a_idx = dedup_indices[pos_a]
                sa = sampled_cols[col_a_idx]

                sample_triples = [
                    (a, b, c) for a, b, c in zip(sa, sb, sc) if a is not None and b is not None and c is not None
                ]
                if len(sample_triples) < MIN_COMPLETE_ROWS_FOR_RELATIONS:
                    if common_bc is None:
                        common_bc = non_null_idx[col_b_idx] & non_null_idx[col_c_idx]
                    common_abc = common_bc & non_null_idx[col_a_idx]
                    if len(common_abc) < MIN_COMPLETE_ROWS_FOR_RELATIONS:
                        continue
                    abc_list = sorted(common_abc)
                    if len(abc_list) > SCREEN_SAMPLE_ROWS:
                        sub_rng = random.Random(PERMUTATION_SEED + pos_a * 97 + pos_b * 31 + pos_c)
                        abc_list = sorted(sub_rng.sample(abc_list, SCREEN_SAMPLE_ROWS))
                    sample_triples = [
                        (parsed_cols_by_idx[col_a_idx][i], parsed_cols_by_idx[col_b_idx][i], parsed_cols_by_idx[col_c_idx][i])  # type: ignore[misc]
                        for i in abc_list
                    ]
                ms = len(sample_triples)

                add_screen = 0
                for a, b, c in sample_triples:
                    diff = a[0] - (b[0] + c[0])
                    tol = a[1] + b[1] + c[1] + max(abs(a[0]), abs(b[0]), abs(c[0])) * 1e-6
                    if math.isfinite(diff) and math.isfinite(tol) and abs(diff) <= tol:
                        add_screen += 1
                pass_add = (add_screen / ms) >= 0.92

                pass_prod = False
                nz_denom_sample = [
                    (a, b, c)
                    for a, b, c in sample_triples
                    if abs(b[0]) > 1e-12 and abs(c[0]) > 1e-12 and math.isfinite(b[0] * c[0]) and abs(b[0] * c[0]) > 1e-12
                ]
                if sum(1 for a, _b, _c in nz_denom_sample if abs(a[0]) > 1e-12) < MIN_COMPLETE_ROWS_FOR_RELATIONS:
                    if common_nz_bc is None:
                        common_nz_bc = nonzero_idx[col_b_idx] & nonzero_idx[col_c_idx]
                    common_nz_abc = common_nz_bc & nonzero_idx[col_a_idx]
                    if len(common_nz_abc) >= MIN_COMPLETE_ROWS_FOR_RELATIONS:
                        nz_list = sorted(common_nz_abc)
                        if len(nz_list) > SCREEN_SAMPLE_ROWS:
                            sub_rng = random.Random(PERMUTATION_SEED + 5000 + pos_a * 97 + pos_b * 31 + pos_c)
                            nz_list = sorted(sub_rng.sample(nz_list, SCREEN_SAMPLE_ROWS))
                        nz_denom_sample = [
                            (parsed_cols_by_idx[col_a_idx][i], parsed_cols_by_idx[col_b_idx][i], parsed_cols_by_idx[col_c_idx][i])  # type: ignore[misc]
                            for i in nz_list
                        ]

                if len(nz_denom_sample) >= MIN_COMPLETE_ROWS_FOR_RELATIONS:
                    b_nz = [t[1][0] for t in nz_denom_sample]
                    c_nz = [t[2][0] for t in nz_denom_sample]
                    if not (
                        all(abs(abs(v) - 1.0) < 0.02 for v in b_nz)
                        or all(abs(abs(v) - 1.0) < 0.02 for v in c_nz)
                    ):
                        ratios = [
                            a[0] / (b[0] * c[0])
                            for a, b, c in nz_denom_sample
                            if math.isfinite(b[0] * c[0]) and (b[0] * c[0]) != 0.0 and math.isfinite(a[0] / (b[0] * c[0]))
                        ]
                        if len(ratios) >= MIN_COMPLETE_ROWS_FOR_RELATIONS:
                            k_est = _safe_median(ratios)
                            if math.isfinite(k_est) and abs(k_est) > 1e-12:
                                prod_screen = 0
                                for a, b, c in nz_denom_sample:
                                    pred = _safe_triple_product(k_est, b[0], c[0])
                                    tol = (
                                        a[1]
                                        + abs(k_est * c[0]) * b[1]
                                        + abs(k_est * b[0]) * c[1]
                                        + abs(pred) * 1e-5
                                    )
                                    if math.isfinite(pred) and math.isfinite(tol) and abs(a[0] - pred) <= tol:
                                        prod_screen += 1
                                pass_prod = (prod_screen / len(nz_denom_sample)) >= 0.92

                if not pass_add and not pass_prod:
                    continue

                triple_rows = [
                    (
                        r_i,
                        parsed_cols_by_idx[col_a_idx][r_i],
                        parsed_cols_by_idx[col_b_idx][r_i],
                        parsed_cols_by_idx[col_c_idx][r_i],
                    )
                    for r_i in range(total_rows)
                    if parsed_cols_by_idx[col_a_idx][r_i] is not None
                    and parsed_cols_by_idx[col_b_idx][r_i] is not None
                    and parsed_cols_by_idx[col_c_idx][r_i] is not None
                ]
                m = len(triple_rows)
                if m < MIN_COMPLETE_ROWS_FOR_RELATIONS:
                    continue
                grp_sub = [group_labels[r_i] for r_i, _a, _b, _c in triple_rows] if group_labels else None

                if pass_add:
                    perm_b, scheme_b = _build_descriptive_shuffle_indices(
                        m,
                        group_labels_sub=grp_sub,
                        operand_values=[t[2][0] for t in triple_rows],  # type: ignore[index]
                        seed_offset=211,
                    )
                    perm_c, scheme_c = _build_descriptive_shuffle_indices(
                        m,
                        group_labels_sub=grp_sub,
                        operand_values=[t[3][0] for t in triple_rows],  # type: ignore[index]
                        seed_offset=307,
                    )
                    add_matches = 0
                    add_perm = 0
                    for pos, (_ri, a, b, c) in enumerate(triple_rows):
                        assert a is not None and b is not None and c is not None
                        tol = a[1] + b[1] + c[1] + max(abs(a[0]), abs(b[0]), abs(c[0])) * 1e-6
                        diff = a[0] - (b[0] + c[0])
                        if math.isfinite(diff) and math.isfinite(tol) and abs(diff) <= tol:
                            add_matches += 1
                        bp = triple_rows[perm_b[pos]][2]
                        cp = triple_rows[perm_c[pos]][3]
                        assert bp is not None and cp is not None
                        perm_tol = a[1] + bp[1] + cp[1] + max(abs(a[0]), abs(bp[0]), abs(cp[0])) * 1e-6
                        perm_diff = a[0] - (bp[0] + cp[0])
                        if math.isfinite(perm_diff) and math.isfinite(perm_tol) and abs(perm_diff) <= perm_tol:
                            add_perm += 1
                    mr = add_matches / m
                    pr = add_perm / m
                    assert 0.0 <= mr <= 1.0 and 0.0 <= pr <= 1.0
                    if mr >= 0.97:
                        # Pre-approve encoded expression size BEFORE allocating header expression string (A-P0-03)
                        add_precheck_bytes = (
                            col_escaped_bytes[col_a_idx]
                            + col_escaped_bytes[col_b_idx]
                            + col_escaped_bytes[col_c_idx]
                            + 480
                        )
                        if used_bytes + add_precheck_bytes > remaining_output_bytes:
                            raise ValueError(
                                f"Projected relationship-scan JSON output exceeds safety budget ({max_output_bytes} bytes) before expression allocation."
                            )
                        col_a = headers[col_a_idx]
                        col_b = headers[col_b_idx]
                        col_c = headers[col_c_idx]
                        entry: dict[str, Any] = {
                            "kind": "additive_identity_hint",
                            "lhs_column_position_1based": col_a_idx + 1,
                            "rhs_column_positions_1based": [col_b_idx + 1, col_c_idx + 1],
                            "expression": f"{col_a} ~= {col_b} + {col_c}",
                            "complete_rows": m,
                            "match_rate": round(mr, 4),
                            "null_permutation_match_rate": round(pr, 4),
                            "shuffle_scheme": scheme_b,
                            "shuffle_schemes_by_column_position_1based": {
                                str(col_b_idx + 1): scheme_b,
                                str(col_c_idx + 1): scheme_c,
                            },
                            "shuffle_diagnostic_only": True,
                        }
                        if pr >= 0.20:
                            entry["low_variation_warning"] = (
                                "not distinguishable from low-variation descriptive shuffle; verify formula directly"
                            )
                        _append_approved_candidate(entry)

                if pass_prod:
                    is_fitting_row: list[bool] = []
                    fitting_ratios: list[float] = []
                    nonzero_signal_count = 0
                    for _ri, a, b, c in triple_rows:
                        assert a is not None and b is not None and c is not None
                        bc_prod = b[0] * c[0]
                        elig = (
                            abs(b[0]) > 1e-12
                            and abs(c[0]) > 1e-12
                            and math.isfinite(bc_prod)
                            and abs(bc_prod) > 1e-12
                            and math.isfinite(a[0] / bc_prod)
                        )
                        is_fitting_row.append(elig)
                        if elig:
                            fitting_ratios.append(a[0] / bc_prod)
                            if abs(a[0]) > 1e-12:
                                nonzero_signal_count += 1

                    n_fit = len(fitting_ratios)
                    if n_fit >= MIN_COMPLETE_ROWS_FOR_RELATIONS and nonzero_signal_count >= MIN_COMPLETE_ROWS_FOR_RELATIONS:
                        k_med = _safe_median(fitting_ratios)
                        if math.isfinite(k_med) and abs(k_med) > 1e-12:
                            full_matches = 0
                            fitting_matches = 0
                            other_evaluable_rows = 0
                            other_evaluable_matches = 0
                            zero_compatible_rows = 0
                            zero_contradiction_rows = 0
                            for row_pos, (_ri, a, b, c) in enumerate(triple_rows):
                                assert a is not None and b is not None and c is not None
                                pred = _safe_triple_product(k_med, b[0], c[0])
                                t1 = abs(k_med * c[0]) * b[1]
                                t2 = abs(k_med * b[0]) * c[1]
                                tol = a[1] + t1 + t2 + abs(pred) * 1e-5
                                is_match = math.isfinite(pred) and math.isfinite(tol) and (abs(a[0] - pred) <= tol)
                                operand_zero = (abs(b[0]) <= 1e-12) or (abs(c[0]) <= 1e-12)
                                if is_fitting_row[row_pos]:
                                    if is_match:
                                        fitting_matches += 1
                                        full_matches += 1
                                    elif abs(a[0]) <= 1e-12:
                                        zero_contradiction_rows += 1
                                elif operand_zero or (math.isfinite(b[0] * c[0]) and abs(b[0] * c[0]) <= 1e-12):
                                    if is_match:
                                        zero_compatible_rows += 1
                                        full_matches += 1
                                    else:
                                        zero_contradiction_rows += 1
                                else:
                                    other_evaluable_rows += 1
                                    if is_match:
                                        other_evaluable_matches += 1
                                        full_matches += 1
                                    elif abs(a[0]) <= 1e-12:
                                        zero_contradiction_rows += 1

                            full_mr = full_matches / m
                            fit_mr = fitting_matches / n_fit
                            assert 0.0 <= full_mr <= 1.0 and 0.0 <= fit_mr <= 1.0

                            if full_mr >= 0.97 and fit_mr >= 0.97:
                                # Pre-approve encoded expression size BEFORE formatting 7 header occurrences (A-P0-03)
                                prod_precheck_bytes = (
                                    2 * col_escaped_bytes[col_a_idx]
                                    + 2 * col_escaped_bytes[col_b_idx]
                                    + 3 * col_escaped_bytes[col_c_idx]
                                    + 720
                                )
                                if used_bytes + prod_precheck_bytes > remaining_output_bytes:
                                    raise ValueError(
                                        f"Projected relationship-scan JSON output exceeds safety budget ({max_output_bytes} bytes) before expression allocation."
                                    )

                                perm_b, scheme_pb = _build_descriptive_shuffle_indices(
                                    m,
                                    group_labels_sub=grp_sub,
                                    operand_values=[t[2][0] for t in triple_rows],  # type: ignore[index]
                                    seed_offset=401,
                                )
                                perm_c, scheme_pc = _build_descriptive_shuffle_indices(
                                    m,
                                    group_labels_sub=grp_sub,
                                    operand_values=[t[3][0] for t in triple_rows],  # type: ignore[index]
                                    seed_offset=509,
                                )
                                perm_ratios: list[float] = []
                                for pos, (_ri, a, _b, _c) in enumerate(triple_rows):
                                    assert a is not None
                                    bp = triple_rows[perm_b[pos]][2]
                                    cp = triple_rows[perm_c[pos]][3]
                                    assert bp is not None and cp is not None
                                    p_denom = bp[0] * cp[0]
                                    if (
                                        abs(bp[0]) > 1e-12
                                        and abs(cp[0]) > 1e-12
                                        and math.isfinite(p_denom)
                                        and abs(p_denom) > 1e-12
                                        and math.isfinite(a[0] / p_denom)
                                    ):
                                        perm_ratios.append(a[0] / p_denom)
                                k_perm = _safe_median(perm_ratios) if perm_ratios else k_med
                                if not math.isfinite(k_perm):
                                    k_perm = k_med

                                prod_perm = 0
                                for pos, (_ri, a, _b, _c) in enumerate(triple_rows):
                                    assert a is not None
                                    bp = triple_rows[perm_b[pos]][2]
                                    cp = triple_rows[perm_c[pos]][3]
                                    assert bp is not None and cp is not None
                                    p_pred = _safe_triple_product(k_perm, bp[0], cp[0])
                                    p_tol = (
                                        a[1]
                                        + abs(k_perm * cp[0]) * bp[1]
                                        + abs(k_perm * bp[0]) * cp[1]
                                        + abs(p_pred) * 1e-5
                                    )
                                    if math.isfinite(p_pred) and math.isfinite(p_tol) and abs(a[0] - p_pred) <= p_tol:
                                        prod_perm += 1
                                pr = prod_perm / m
                                assert 0.0 <= pr <= 1.0

                                col_a = headers[col_a_idx]
                                col_b = headers[col_b_idx]
                                col_c = headers[col_c_idx]
                                ratio_clause = (
                                    f"ratio form {col_b} ~= {col_a} / ({k_med:.6g} * {col_c}) defined only where {col_c} != 0"
                                )
                                entry = {
                                    "kind": "scaled_product_or_ratio_hint",
                                    "lhs_column_position_1based": col_a_idx + 1,
                                    "rhs_column_positions_1based": [col_b_idx + 1, col_c_idx + 1],
                                    "expression": f"{col_a} ~= {k_med:.6g} * {col_b} * {col_c} ({ratio_clause})",
                                    "scale_constant": _round_sig(k_med, 8),
                                    "complete_rows": m,
                                    "fitting_rows": n_fit,
                                    "other_evaluable_rows": other_evaluable_rows,
                                    "other_evaluable_matches": other_evaluable_matches,
                                    "zero_compatible_rows": zero_compatible_rows,
                                    "zero_contradiction_rows": zero_contradiction_rows,
                                    "match_rate": round(full_mr, 4),
                                    "fitting_row_match_rate": round(fit_mr, 4),
                                    "null_permutation_match_rate": round(pr, 4),
                                    "shuffle_scheme": scheme_pb,
                                    "shuffle_schemes_by_column_position_1based": {
                                        str(col_b_idx + 1): scheme_pb,
                                        str(col_c_idx + 1): scheme_pc,
                                    },
                                    "shuffle_diagnostic_only": True,
                                }
                                if pr >= 0.20:
                                    entry["low_variation_warning"] = (
                                        "not distinguishable from low-variation descriptive shuffle; verify formula directly"
                                    )
                                _append_approved_candidate(entry)

    return candidates, {
        "performed": True,
        "columns_scanned_positions_1based": [c + 1 for c in dedup_indices],
        "columns_scanned": [headers[c] for c in dedup_indices],
        "reason_skipped": None,
    }


def profile_table(
    file_path: str | os.PathLike[str],
    sheet: str | None = None,
    focus_columns: Iterable[str] | None = None,
    group_col: str | None = None,
    redact_columns: Iterable[str] | None = None,
    header_row: int | None = None,
    encoding: str | None = None,
    structure_only: bool = False,
    *,
    no_header: bool = False,
    redact_cols: Iterable[str] | None = None,
    design_columns: Iterable[str] | None = None,
    allow_raw_formula_literals: bool = False,
    max_dense_cells: int | None = None,
    max_expanded_chars: int | None = None,
    max_formula_pattern_chars: int | None = None,
    max_output_bytes: int | None = None,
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

    eff_max_dense = MAX_DENSE_CELLS if max_dense_cells is None else int(max_dense_cells)
    eff_max_chars = MAX_EXPANDED_CHARS if max_expanded_chars is None else int(max_expanded_chars)
    eff_max_fpat_chars = (
        MAX_FORMULA_PATTERN_CHARS if max_formula_pattern_chars is None else int(max_formula_pattern_chars)
    )
    eff_max_out_bytes = MAX_OUTPUT_JSON_BYTES if max_output_bytes is None else int(max_output_bytes)

    ext = path.suffix.lower()
    active_sheet: str | None = None
    sheets_summary: list[dict[str, Any]] = []
    header_formula_ref_table_cols: dict[int, set[int]] = {}
    try:
        if eff_max_out_bytes < 1:
            raise ValueError("--max-output-bytes must be a positive integer.")
        if ext in {".csv", ".tsv"}:
            fmt = "csv"
            headers, genuine_headers, orig_col_indices, rows, raw_formulas, warnings = _read_csv_detailed(
                path,
                encoding=encoding,
                header_row=header_row,
                no_header=bool(no_header),
                max_dense_cells=eff_max_dense,
                max_expanded_chars=eff_max_chars,
            )
        elif ext == ".xlsx":
            fmt = "xlsx"
            (
                active_sheet,
                sheets_summary,
                headers,
                genuine_headers,
                orig_col_indices,
                header_formula_ref_table_cols,
                rows,
                raw_formulas,
                warnings,
            ) = _read_xlsx_detailed(
                path,
                sheet,
                header_row=header_row,
                no_header=bool(no_header),
                redact_formula_headers=bool(structure_only),
                max_dense_cells=eff_max_dense,
                max_expanded_chars=eff_max_chars,
                max_formula_pattern_chars=eff_max_fpat_chars,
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

        # Resolve all column flags to unique physical indices using genuine source-header identity (A-P0-01)
        focus_indices: set[int] | None = (
            _resolve_requested_column_indices(
                focus_columns,
                headers,
                genuine_headers,
                orig_col_indices,
                fmt=fmt,
                flag_label="--columns",
                warn_on_missing=True,
                allow_synthetic_display_match=True,
                warnings=warnings,
            )
            if focus_columns is not None
            else None
        )

        combined_redact: list[str] = []
        if redact_columns is not None:
            combined_redact.extend(str(c) for c in redact_columns)
        if redact_cols is not None:
            combined_redact.extend(str(c) for c in redact_cols)
        redact_indices = _resolve_requested_column_indices(
            combined_redact if (redact_columns is not None or redact_cols is not None) else None,
            headers,
            genuine_headers,
            orig_col_indices,
            fmt=fmt,
            flag_label="--redact",
            warn_on_missing=True,
            allow_synthetic_display_match=True,
            warnings=warnings,
        )

        design_indices = _resolve_requested_column_indices(
            design_columns,
            headers,
            genuine_headers,
            orig_col_indices,
            fmt=fmt,
            flag_label="--design-cols",
            warn_on_missing=False,
            allow_synthetic_display_match=not bool(structure_only),
            warnings=warnings,
        )

        n_rows = len(rows)
        group_idx: int | None = None
        if group_col and str(group_col).strip():
            grp_indices = _resolve_requested_column_indices(
                [str(group_col)],
                headers,
                genuine_headers,
                orig_col_indices,
                fmt=fmt,
                flag_label="--group-col",
                warn_on_missing=True,
                allow_synthetic_display_match=not bool(structure_only),
                warnings=warnings,
            )
            if grp_indices:
                group_idx = next(iter(grp_indices))

        coord_indices = {i for i, h in enumerate(headers) if COORD_NAME_RE.search(h)}
        sensitive_indices = coord_indices | redact_indices

        # In ordinary mode, also scrub any formula-generated XLSX header that references sensitive/redacted columns (A-R4-P0-02)
        redacted_formula_header_indices: set[int] = (
            set(header_formula_ref_table_cols.keys()) if structure_only else set()
        )
        if not structure_only and header_formula_ref_table_cols:
            existing_exact = set(headers)
            existing_cf = {h.casefold() for h in headers}
            scrubbed_any = False
            for tpos, ref_tbl_set in sorted(header_formula_ref_table_cols.items()):
                if (tpos in sensitive_indices) or bool(ref_tbl_set & sensitive_indices):
                    orig_c = orig_col_indices[tpos] if tpos < len(orig_col_indices) else tpos
                    base_syn = f"formula_header_col_{_index_to_col_letters(orig_c)}"
                    cand = base_syn
                    syn_k = 1
                    while cand in existing_exact or cand.casefold() in existing_cf:
                        cand = f"{base_syn}__synthetic_{syn_k}"
                        syn_k += 1
                    headers[tpos] = cand
                    genuine_headers[tpos] = None
                    existing_exact.add(cand)
                    existing_cf.add(cand.casefold())
                    redacted_formula_header_indices.add(tpos)
                    scrubbed_any = True
                    for rec in raw_formulas:
                        if rec.get("column_position_1based") == tpos + 1:
                            rec["column"] = cand
            if scrubbed_any:
                warnings.append(
                    "Header row contains formula-generated cell(s) referencing sensitive or redacted columns; "
                    "substituted neutral physical-column identifier(s) to prevent cached value disclosure."
                )

        resolved_group_col: str | None = headers[group_idx] if group_idx is not None else None

        approved_structural_indices: set[int] = set()
        for c_i in range(len(headers)):
            if c_i in sensitive_indices:
                continue
            if c_i == group_idx or c_i in design_indices:
                approved_structural_indices.add(c_i)

        # Suppress grouping diagnostics & group-stratified shuffles when group_col is redacted, coordinate, or unapproved (A-R4-P0-01)
        group_suppression_reason: str | None = None
        if group_idx is not None:
            if group_idx in redact_indices:
                group_suppression_reason = "redacted_group_column"
            elif group_idx in coord_indices:
                group_suppression_reason = "coordinate_group_column"
            elif structure_only and (group_idx not in approved_structural_indices):
                group_suppression_reason = "unapproved_group_column_in_structure_only"

        if group_suppression_reason is not None:
            warnings.append(
                f"Grouping diagnostics and group-stratified relation shuffles disabled for '{_preview_colname(resolved_group_col or '')}' "
                f"({group_suppression_reason}) to prevent distinct-count and membership disclosure."
            )
            effective_group_idx: int | None = None
        else:
            effective_group_idx = group_idx

        formulas = _finalize_xlsx_formulas(
            raw_formulas,
            structure_only=bool(structure_only),
            sensitive_col_positions=sensitive_indices,
            allow_raw_formula_literals=bool(allow_raw_formula_literals) and not bool(structure_only),
        )

        suppress_exact_dup_rows = bool(structure_only) or bool(sensitive_indices)
        if structure_only:
            dup_rows: int | None = None
            approved_key_indices = sorted(approved_structural_indices)
            design_key_dup_rows: int | None = (
                (
                    n_rows
                    - len(
                        {
                            tuple(_fast_strip(r[i]) if i < len(r) else "" for i in approved_key_indices)
                            for r in rows
                        }
                    )
                )
                if (n_rows > 0 and approved_key_indices)
                else None
            )
        elif sensitive_indices:
            # Suppress whole-row duplicate count whenever redacted or coordinate columns exist (A-R4-P0-01)
            dup_rows = None
            design_key_dup_rows = None
        else:
            dup_rows = n_rows - len({tuple(r) for r in rows}) if n_rows else 0
            design_key_dup_rows = None

        group_labels: list[str | None] | None = None
        if effective_group_idx is not None:
            group_labels = []
            for r in rows:
                gval = _fast_strip(r[effective_group_idx]) if effective_group_idx < len(r) else ""
                group_labels.append(None if _is_missing_token(gval) else gval)

        parsed_cols_by_idx: list[list[tuple[float, float, float, int | None] | None]] = []
        col_profiles: list[dict[str, Any]] = []

        for c_i, h in enumerate(headers):
            raw_col = [_fast_strip(r[c_i]) if c_i < len(r) else "" for r in rows]
            is_missing_mask = [_is_missing_token(v) for v in raw_col]
            non_missing_count = sum(1 for miss in is_missing_mask if not miss)
            missing_count = n_rows - non_missing_count
            missing_rate = round(missing_count / n_rows, 4) if n_rows else 0.0
            is_coord_like = c_i in coord_indices
            is_explicit_redacted = c_i in redact_indices
            is_redacted = is_coord_like or is_explicit_redacted
            is_approved_structural = c_i in approved_structural_indices
            orig_col_1based = (orig_col_indices[c_i] + 1) if c_i < len(orig_col_indices) else (c_i + 1)
            genuine_hdr = genuine_headers[c_i] if c_i < len(genuine_headers) else h

            if structure_only and not is_approved_structural:
                parsed_cols_by_idx.append([None] * n_rows)
                prof: dict[str, Any] = {
                    "name": h,
                    "header_is_synthetic": genuine_hdr is None,
                    "column_position_1based": c_i + 1,
                    "source_column_index_1based": orig_col_1based,
                    "inferred_kind": "uninspected_in_structure_only",
                    "type_inference_suppressed": True,
                    "parsing_diagnostics_suppressed": True,
                    "non_missing_count": non_missing_count,
                    "missing_count": missing_count,
                    "missing_rate": missing_rate,
                    "unparsed_token_count": None,
                    "unsupported_numeric_count": None,
                    "suspected_sentinel_count": None,
                    "effective_distinct_levels": None,
                    "is_constant": None,
                    "coordinate_column_detected": is_coord_like,
                    "summary_redacted": True,
                    "levels_suppressed": True,
                    "suppression_reason": (
                        "redacted_column"
                        if is_explicit_redacted
                        else ("coordinate_column" if is_coord_like else "unapproved_column_in_structure_only")
                    ),
                    "outcome_levels_suppressed_in_structure_only": True,
                }
                if genuine_hdr is not None and genuine_hdr != h:
                    prof["original_header"] = genuine_hdr
                if c_i in redacted_formula_header_indices:
                    prof["formula_generated_header_redacted"] = True

                if effective_group_idx is not None and c_i != effective_group_idx and n_rows > 0:
                    by_grp_total_u: dict[str, int] = {}
                    by_grp_miss_u: dict[str, int] = {}
                    by_grp_nonmiss_u: dict[str, int] = {}
                    miss_grp_rows_u = 0
                    miss_grp_target_miss_u = 0
                    assert group_labels is not None
                    for r_i, gkey in enumerate(group_labels):
                        v_is_miss = is_missing_mask[r_i]
                        if gkey is None:
                            miss_grp_rows_u += 1
                            if v_is_miss:
                                miss_grp_target_miss_u += 1
                            continue
                        by_grp_total_u[gkey] = by_grp_total_u.get(gkey, 0) + 1
                        if v_is_miss:
                            by_grp_miss_u[gkey] = by_grp_miss_u.get(gkey, 0) + 1
                        else:
                            by_grp_nonmiss_u[gkey] = by_grp_nonmiss_u.get(gkey, 0) + 1
                    rates_u = [by_grp_miss_u.get(g, 0) / tot for g, tot in by_grp_total_u.items() if tot > 0]
                    prof["group_diagnostics"] = {
                        "group_column": resolved_group_col,
                        "group_count": len(by_grp_total_u),
                        "eligible_replicated_group_count": sum(
                            1 for cnt in by_grp_nonmiss_u.values() if cnt >= 2
                        ),
                        "missing_group_row_count": miss_grp_rows_u,
                        "missing_group_target_missing_count": miss_grp_target_miss_u,
                        "min_group_missing_rate": round(min(rates_u), 4) if rates_u else None,
                        "max_group_missing_rate": round(max(rates_u), 4) if rates_u else None,
                        "invariant_within_groups": None,
                        "invariance_suppressed": True,
                    }

                col_profiles.append(prof)
                continue

            non_empty = [v for v, miss in zip(raw_col, is_missing_mask) if not miss]
            leading_zero_tokens = sum(1 for v in non_empty if _is_leading_zero_code(v))
            preserve_as_textual_id = (c_i == effective_group_idx) or (leading_zero_tokens > 0)

            if preserve_as_textual_id:
                diag_parsed: list[tuple[tuple[float, float | None, bool, int | None] | None, bool]] = [
                    (None, False)
                ] * n_rows
                raw_parsed: list[tuple[float, float | None, bool, int | None] | None] = [None] * n_rows
                unsupported_num_count = 0
            else:
                diag_parsed = [_parse_float_token_Full(v) for v in raw_col]
                raw_parsed = [item[0] for item in diag_parsed]
                unsupported_num_count = sum(1 for item in diag_parsed if item[1])

            valid_tokens = [p for p in raw_parsed if p is not None]
            has_any_numeric = (len(valid_tokens) + unsupported_num_count) >= 1
            numeric_share = (len(valid_tokens) / len(non_empty)) if non_empty else 0.0
            is_numeric = bool(non_empty) and not preserve_as_textual_id and (numeric_share >= 0.85)
            unparsed_non_missing = (len(non_empty) - len(valid_tokens)) if has_any_numeric else 0

            if unsupported_num_count > 0 and not is_redacted:
                warnings.append(
                    f"Column '{_preview_colname(h)}' contains {unsupported_num_count} unsupported, underflowed, or non-finite numeric representation(s) excluded from numeric summaries."
                )

            sentinel_hits: dict[float, int] = {}
            for p in valid_tokens:
                if p[0] in SENTINEL_NUMERIC_VALUES:
                    sentinel_hits[p[0]] = sentinel_hits.get(p[0], 0) + 1
            active_sentinels = {
                sval
                for sval, scnt in sentinel_hits.items()
                if scnt >= 2 or (scnt == 1 and len(valid_tokens) >= 10)
            }
            if has_any_numeric and active_sentinels and not structure_only and not is_redacted:
                warnings.append(
                    f"Column '{_preview_colname(h)}' contains suspected numeric missing-value sentinel(s) {sorted(active_sentinels)}; verify missing-value coding before modeling."
                )

            if has_any_numeric and not is_numeric and unparsed_non_missing > 0 and not is_redacted:
                warnings.append(
                    f"Mixed numeric and text column '{_preview_colname(h)}' ({len(valid_tokens)} numeric, {unparsed_non_missing} text tokens); check for detection-limit censoring (e.g., '<LOD') or flag strings."
                )
            elif is_numeric and unparsed_non_missing > 0 and not is_redacted:
                warnings.append(
                    f"Numeric column '{_preview_colname(h)}' contains {unparsed_non_missing} non-numeric non-missing token(s) (e.g., censored '<LOD' strings or text flags)."
                )

            # Unified numerical canonicalization across distinct levels, group invariance, and deduplication (A-P1-02, A-R4-P1-02)
            canonical_values_per_row: list[tuple[str, float | int | str] | None] = []
            quant_usable_per_row: list[tuple[str, float | int] | None] = []
            for r_i, v in enumerate(raw_col):
                if is_missing_mask[r_i]:
                    canonical_values_per_row.append(None)
                    quant_usable_per_row.append(None)
                    continue
                if has_any_numeric and not preserve_as_textual_id:
                    ptok = raw_parsed[r_i]
                    is_unsupp = diag_parsed[r_i][1]
                    if is_unsupp:
                        canonical_values_per_row.append(None)
                        quant_usable_per_row.append(None)
                        continue
                    if ptok is not None:
                        if ptok[0] in active_sentinels:
                            canonical_values_per_row.append(None)
                            quant_usable_per_row.append(None)
                            continue
                        num_key = _canonical_num_key(ptok[0], ptok[3])
                        canonical_values_per_row.append(num_key)
                        quant_usable_per_row.append(num_key)
                        continue
                canonical_values_per_row.append(("str", v))
                quant_usable_per_row.append(None)

            distinct_canonical = {cv for cv in canonical_values_per_row if cv is not None}
            distinct_count = len(distinct_canonical)

            clean_tokens = [p for p in valid_tokens if p[0] not in active_sentinels]
            clean_vals = [p[0] for p in clean_tokens]
            all_int_literals = bool(clean_tokens) and all(p[2] for p in clean_tokens)
            clean_half_span = (0.5 * max(clean_vals) - 0.5 * min(clean_vals)) if clean_vals else 0.0
            use_integer_half_step = (
                is_numeric
                and all_int_literals
                and len(clean_vals) >= MIN_COMPLETE_ROWS_FOR_RELATIONS
                and (clean_half_span >= 10.0)
                and len({_canonical_num_key(p[0], p[3]) for p in clean_tokens}) >= 10
            )

            final_series: list[tuple[float, float, float, int | None] | None] = []
            unrepresentable_tol_count = 0
            for p in raw_parsed:
                if p is None or p[0] in active_sentinels:
                    final_series.append(None)
                elif p[1] is None:
                    unrepresentable_tol_count += 1
                    final_series.append(None)
                else:
                    rel_tol = 0.5 if use_integer_half_step else p[1]
                    final_series.append((p[0], rel_tol, p[1], p[3]))

            parsed_cols_by_idx.append(
                final_series if (is_numeric and not is_redacted and not structure_only) else [None] * n_rows
            )

            # Suppress cardinality & constancy for coordinate columns, --redact columns, and unapproved structural columns
            suppress_levels = bool(is_redacted or (structure_only and not is_approved_structural))

            prof = {
                "name": h,
                "header_is_synthetic": genuine_hdr is None,
                "column_position_1based": c_i + 1,
                "source_column_index_1based": orig_col_1based,
                "inferred_kind": (
                    "numeric"
                    if is_numeric
                    else (
                        "mixed_numeric_and_text"
                        if (has_any_numeric and unparsed_non_missing > 0)
                        else "categorical_or_text"
                    )
                ),
                "non_missing_count": non_missing_count,
                "missing_count": missing_count,
                "missing_rate": missing_rate,
                "unparsed_token_count": None if is_redacted else unparsed_non_missing,
                "unsupported_numeric_count": None if is_redacted else unsupported_num_count,
                "suspected_sentinel_count": (
                    None
                    if is_redacted
                    else (sum(sentinel_hits.get(s, 0) for s in active_sentinels) if has_any_numeric else 0)
                ),
                "effective_distinct_levels": None if suppress_levels else distinct_count,
                "is_constant": (
                    None if suppress_levels else (distinct_count <= 1 and len(distinct_canonical) > 0)
                ),
                "coordinate_column_detected": is_coord_like,
                "summary_redacted": is_redacted or bool(structure_only),
            }
            if genuine_hdr is not None and genuine_hdr != h:
                prof["original_header"] = genuine_hdr
            if c_i in redacted_formula_header_indices:
                prof["formula_generated_header_redacted"] = True
            if unrepresentable_tol_count > 0 and not is_redacted:
                prof["relation_tolerance_unrepresentable_count"] = unrepresentable_tol_count
            if suppress_levels:
                prof["levels_suppressed"] = True
                prof["suppression_reason"] = (
                    "redacted_column"
                    if is_explicit_redacted
                    else ("coordinate_column" if is_coord_like else "unapproved_column_in_structure_only")
                )
                if structure_only:
                    prof["outcome_levels_suppressed_in_structure_only"] = True

            if is_numeric and clean_vals and not is_redacted and not structure_only:
                vmin = min(clean_vals)
                vmax = max(clean_vals)
                vmed = _safe_median(clean_vals)
                half_span = 0.5 * vmax - 0.5 * vmin
                m_num = len(clean_vals)
                if math.isfinite(vmin) and math.isfinite(vmax) and math.isfinite(vmed) and math.isfinite(half_span):
                    low_5_bound = vmin + 0.10 * half_span
                    high_5_bound = vmax - 0.10 * half_span
                    prof["numeric_summary"] = {
                        "min": _format_stat_float(vmin, 8, 12),
                        "median": _format_stat_float(vmed, 8, 12),
                        "max": _format_stat_float(vmax, 8, 12),
                        "exact_zero_fraction": round(sum(1 for v in clean_vals if v == 0.0) / m_num, 4),
                        "exact_one_fraction": round(sum(1 for v in clean_vals if v == 1.0) / m_num, 4),
                        "lower_5pct_range_fraction": (
                            round(sum(1 for v in clean_vals if v <= low_5_bound) / m_num, 4)
                            if half_span > 0.0
                            else 1.0
                        ),
                        "upper_5pct_range_fraction": (
                            round(sum(1 for v in clean_vals if v >= high_5_bound) / m_num, 4)
                            if half_span > 0.0
                            else 1.0
                        ),
                    }
                else:
                    prof["numeric_summary_unavailable_reason"] = "unrepresentable_nonfinite_summary_statistic"

            if effective_group_idx is not None and c_i != effective_group_idx and n_rows > 0:
                by_grp_total: dict[str, int] = {}
                by_grp_raw_miss: dict[str, int] = {}
                by_grp_raw_nonmiss: dict[str, int] = {}
                by_grp_usable_nonmiss: dict[str, int] = {}
                by_grp_quant_nonmiss: dict[str, int] = {}
                grp_constant_check: dict[str, set[tuple[str, float | int | str]]] = {}
                grp_quant_constant_check: dict[str, set[tuple[str, float | int]]] = {}
                missing_group_rows = 0
                missing_group_col_missing = 0

                assert group_labels is not None
                for r_i, gkey in enumerate(group_labels):
                    v_is_miss = is_missing_mask[r_i]
                    if gkey is None:
                        missing_group_rows += 1
                        if v_is_miss:
                            missing_group_col_missing += 1
                        continue
                    by_grp_total[gkey] = by_grp_total.get(gkey, 0) + 1
                    if v_is_miss:
                        by_grp_raw_miss[gkey] = by_grp_raw_miss.get(gkey, 0) + 1
                    else:
                        by_grp_raw_nonmiss[gkey] = by_grp_raw_nonmiss.get(gkey, 0) + 1
                        cval = canonical_values_per_row[r_i]
                        if cval is not None:
                            by_grp_usable_nonmiss[gkey] = by_grp_usable_nonmiss.get(gkey, 0) + 1
                            grp_constant_check.setdefault(gkey, set()).add(cval)
                        qval = quant_usable_per_row[r_i]
                        if qval is not None:
                            by_grp_quant_nonmiss[gkey] = by_grp_quant_nonmiss.get(gkey, 0) + 1
                            grp_quant_constant_check.setdefault(gkey, set()).add(qval)

                raw_rates = [by_grp_raw_miss.get(g, 0) / tot for g, tot in by_grp_total.items() if tot > 0]
                usable_rates = [
                    (tot - by_grp_usable_nonmiss.get(g, 0)) / tot
                    for g, tot in by_grp_total.items()
                    if tot > 0
                ]
                eligible_replicated_groups = sum(
                    1 for cnt in by_grp_usable_nonmiss.values() if cnt >= 2
                )
                quant_replicated_groups = sum(
                    1 for cnt in by_grp_quant_nonmiss.values() if cnt >= 2
                )
                raw_replicated_groups = sum(1 for cnt in by_grp_raw_nonmiss.values() if cnt >= 2)
                suppress_invariance = bool(is_redacted or (structure_only and not is_approved_structural))
                if suppress_invariance:
                    inv_within: bool | None = None
                elif eligible_replicated_groups >= 1:
                    inv_within = all(
                        len(grp_constant_check.get(g, set())) <= 1
                        for g, cnt in by_grp_usable_nonmiss.items()
                        if cnt >= 2
                    )
                else:
                    inv_within = None

                gdiag: dict[str, Any] = {
                    "group_column": resolved_group_col,
                    "group_count": len(by_grp_total),
                    "eligible_replicated_group_count": eligible_replicated_groups,
                    "raw_replicated_group_count": raw_replicated_groups,
                    "missing_group_row_count": missing_group_rows,
                    "missing_group_target_missing_count": missing_group_col_missing,
                    "min_group_missing_rate": round(min(raw_rates), 4) if raw_rates else None,
                    "max_group_missing_rate": round(max(raw_rates), 4) if raw_rates else None,
                    "invariant_within_groups": inv_within,
                }
                if has_any_numeric and unparsed_non_missing > 0 and not is_redacted:
                    gdiag["quantitative_replicated_group_count"] = quant_replicated_groups
                    gdiag["quantitative_invariant_within_groups"] = (
                        None
                        if (suppress_invariance or quant_replicated_groups == 0)
                        else all(
                            len(grp_quant_constant_check.get(g, set())) <= 1
                            for g, cnt in by_grp_quant_nonmiss.items()
                            if cnt >= 2
                        )
                    )
                if (active_sentinels or unsupported_num_count > 0) and not is_redacted:
                    gdiag["sentinel_adjusted_min_group_missing_rate"] = (
                        round(min(usable_rates), 4) if usable_rates else None
                    )
                    gdiag["sentinel_adjusted_max_group_missing_rate"] = (
                        round(max(usable_rates), 4) if usable_rates else None
                    )
                if suppress_invariance:
                    gdiag["invariance_suppressed"] = True
                prof["group_diagnostics"] = gdiag

            col_profiles.append(prof)

        scope_limitations = [
            "Algebraic checks test two-operand additive/scaled-product/ratio relations and constant-sum closures among columns with at least 20 complete non-sentinel rows in this table; sparser triples (<20 complete rows), multi-operand relations (3+ variables), or off-table shared components are not scanned automatically, so an empty list does not prove algebraic independence.",
            "Candidate structures and single-shuffle match rates are descriptive screening hints only—never automatic errors, scientific verdicts, or calibrated negative-control hypothesis tests.",
            "Observed group_count values count distinct non-missing group labels only and do not establish independent replication without sampling-design evidence.",
            "Automatic header detection cannot distinguish an all-text first data row from a genuine header row; pass --no-header for headerless tables or explicit --header-row when headers reside on a known physical row.",
            "No data rows are output; numeric summaries, distinct counts, and constancy are suppressed for coordinate columns, --redact columns, and unapproved columns under --structure-only.",
        ]

        if structure_only:
            candidate_structures: list[dict[str, Any]] = []
            relation_scan: dict[str, Any] = {
                "performed": False,
                "columns_scanned": [],
                "reason_skipped": "Skipped in --structure-only mode (value summaries and cross-column relation scans suppressed).",
            }
        else:
            # Pre-validate base envelope output budget BEFORE relation scan allocates candidate strings (A-P0-03)
            prelim_skeleton: dict[str, Any] = {
                "schema_version": SCHEMA_VERSION,
                "status": "complete",
                "structure_only": False,
                "file_name": path.name,
                "format": fmt,
                "active_sheet": active_sheet,
                "worksheets": sheets_summary,
                "row_count": n_rows,
                "column_count": len(headers),
                "exact_duplicate_rows": dup_rows,
                "columns": col_profiles,
                "xlsx_formulas": formulas,
                "relation_scan": {
                    "performed": True,
                    "columns_scanned_positions_1based": [],
                    "columns_scanned": [],
                    "reason_skipped": None,
                },
                "candidate_structures": [],
                "scope_limitations": scope_limitations,
                "warnings": warnings,
                "errors": [],
            }
            base_bytes = _estimate_json_bytes_bounded(
                prelim_skeleton,
                eff_max_out_bytes,
                indent=2,
                trailing_newline=True,
            )
            candidate_structures, relation_scan = _detect_candidate_structures(
                headers,
                parsed_cols_by_idx,
                focus_indices,
                warnings,
                group_labels=group_labels,
                remaining_output_bytes=max(0, eff_max_out_bytes - base_bytes),
                max_output_bytes=eff_max_out_bytes,
            )

        result: dict[str, Any] = {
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
            "scope_limitations": scope_limitations,
            "warnings": warnings,
            "errors": [],
        }
        if no_header:
            result["headerless_mode"] = True
        if suppress_exact_dup_rows:
            result["exact_duplicate_rows_suppressed"] = True
            if not structure_only:
                result["exact_duplicate_rows_suppressed_reason"] = "sensitive_columns_present"
        if structure_only:
            result["approved_structural_columns"] = [headers[i] for i in sorted(approved_structural_indices)]
            result["design_key_duplicate_rows"] = design_key_dup_rows
        if group_suppression_reason is not None:
            result["group_diagnostics_suppressed_reason"] = group_suppression_reason

        # Enforce exact pretty-printed UTF-8 JSON byte cap (indent=2 + trailing newline) matching CLI emission (A-R4-P1-01)
        _estimate_json_bytes_bounded(
            result,
            eff_max_out_bytes,
            indent=2,
            trailing_newline=True,
        )
        serialized_bytes = _serialize_profile_json_bytes(result, indent=2)
        if len(serialized_bytes) > eff_max_out_bytes:
            raise ValueError(
                f"Serialized JSON output ({len(serialized_bytes)} bytes) exceeds safety budget ({eff_max_out_bytes} bytes)."
            )
        return result
    except Exception as exc:  # noqa: BLE001
        err_msg = str(exc)
        if len(err_msg) > 320:
            err_msg = err_msg[:317] + "..."
        return {
            "schema_version": SCHEMA_VERSION,
            "status": "error",
            "format": ext.lstrip(".") or "unknown",
            "errors": [err_msg],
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
        help="Comma-separated subset of column names (or '#<col>' / 'col:<col>') to include in algebraic relation scans",
    )
    parser.add_argument(
        "--group-col",
        default=None,
        help="Optional grouping column (e.g., site_id, block_id, '#1') to check group-level invariance and missingness concentration",
    )
    parser.add_argument(
        "--redact",
        default=None,
        help="Comma-separated column names (or '#<col>' / 'col:<col>') whose summaries, distinct counts, and formula literals must be suppressed",
    )
    parser.add_argument(
        "--design-cols",
        "--structural-cols",
        dest="design_cols",
        default=None,
        help="Comma-separated explicit allow-list of verified design or join-key columns (or '#<col>' / 'col:<col>') permitted to report distinct level counts, type diagnostics, and group invariance in --structure-only mode",
    )
    parser.add_argument(
        "--header-row",
        type=int,
        default=None,
        help="Explicit 1-based physical source row index containing column headers (fails closed if absent or blank; mutually exclusive with --no-header)",
    )
    parser.add_argument(
        "--no-header",
        action="store_true",
        help="Treat the input table as headerless (assign col_1..col_N synthetic names and retain row 1 as data so all-text first data rows are never disclosed as headers)",
    )
    parser.add_argument(
        "--encoding",
        default=None,
        help="Explicit text encoding for CSV/TSV files (e.g., utf-8, gb18030, cp1252)",
    )
    parser.add_argument(
        "--structure-only",
        action="store_true",
        help="Pre-split structural mode: inspect headers, missingness, group missingness, affirmatively approved --design-cols/--group-col diagnostics, hidden elements, and allow-list-sanitized .xlsx formula patterns without outcome value inspection",
    )
    parser.add_argument(
        "--unsafe-raw-formulas",
        action="store_true",
        help="Authorized local forensic mode only (ignored under --structure-only or for redacted/coordinate columns): retain numeric constants and formula examples when formulas contain no strings, defined names, or external references",
    )
    parser.add_argument(
        "--max-output-bytes",
        type=int,
        default=None,
        help="Optional aggregate UTF-8 JSON output byte cap override (enforced against pretty-printed CLI stdout including trailing newline; structured error responses have a ~140-byte minimum compact envelope when limits are tiny)",
    )
    args = parser.parse_args(argv)
    focus = [c.strip() for c in args.columns.split(",") if c.strip()] if args.columns else None
    redact = [c.strip() for c in args.redact.split(",") if c.strip()] if args.redact else None
    design_cols = [c.strip() for c in args.design_cols.split(",") if c.strip()] if args.design_cols else None
    out = profile_table(
        args.path,
        sheet=args.sheet,
        focus_columns=focus,
        group_col=args.group_col,
        redact_columns=redact,
        header_row=args.header_row,
        encoding=args.encoding,
        structure_only=args.structure_only,
        no_header=args.no_header,
        design_columns=design_cols,
        allow_raw_formula_literals=args.unsafe_raw_formulas,
        max_output_bytes=args.max_output_bytes,
    )
    payload_bytes = _serialize_profile_json_bytes(out, indent=2)
    if (
        args.max_output_bytes is not None
        and out.get("status") == "error"
        and len(payload_bytes) > max(1, int(args.max_output_bytes))
    ):
        compact_err = {
            "schema_version": SCHEMA_VERSION,
            "status": "error",
            "format": out.get("format", "unknown"),
            "errors": ["JSON output exceeds configured --max-output-bytes budget."],
        }
        payload_bytes = (
            json.dumps(compact_err, ensure_ascii=False, separators=(",", ":"), allow_nan=False) + "\n"
        ).encode("utf-8")
    sys.stdout.buffer.write(payload_bytes)
    return 0 if out.get("status") == "complete" else 1


if __name__ == "__main__":
    raise SystemExit(main())
