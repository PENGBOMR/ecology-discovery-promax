"""Privacy guard, design-only protocol extraction, code comment stripping, and query screening.

Implements D24, D25, D31, D38, and D44 using the Python 3.10+ standard library only.
"""

from __future__ import annotations

import ast
import csv
import io
import json
import os
import re
import tokenize
import warnings
import xml.etree.ElementTree as ET
import zlib
import zipfile
from pathlib import Path
from typing import Any

# Note: 'try' is intentionally omitted from case-insensitive matching so ordinary
# English 'try' is never misreported as the TRY trait database (A-P2-25).
PRESERVED_PRODUCT_TOKENS = {
    "mod17",
    "mod13",
    "mod11",
    "modis",
    "myd17",
    "era5",
    "era5land",
    "cru",
    "chirps",
    "worldclim",
    "chelsa",
    "fluxnet",
    "ameriflux",
    "icos",
    "neon",
    "landsat",
    "sentinel",
    "gedi",
    "smap",
    "snotel",
    "gleam",
    "glass",
    "avhrr",
    "grace",
    "soilgrids",
    "hwsd",
    "gbif",
    "try_db",
}

_CASE_SENSITIVE_PRODUCT_TOKENS = {"TRY"}

_FILENAME_CONCLUSION_RE = re.compile(
    r"(?:"
    r"(?:^|[_\-\s.])("
    r"increases?|increased|decreases?|decreased|reduces?|reduced|declines?|declined|"
    r"suppresses?|suppressed|enhances?|enhanced|accelerates?|accelerated|inhibits?|inhibited|"
    r"drives?|driven|causes?|caused|confirms?|confirmed|proves?|proven|significant|significantly|"
    r"outperforms?|collapses?|collapsed|manuscript|rebuttal|submitted|accepted|draft"
    r")(?:$|[_\-\s.])"
    r"|显著|降低|减少|增加|升高|下降|促进|抑制|驱动|导致|证实|证明|正相关|负相关|初稿|投稿|返修|定稿"
    r")",
    re.IGNORECASE,
)

_OUTCOME_SENTENCE_RE = re.compile(
    r"(?:"
    r"\b("
    r"significantly|p\s*[<=>]\s*0?\.\d+|r2\s*=\s*0?\.\d+|r\s*=\s*-?0?\.\d+|"
    r"increased\s+by|decreased\s+by|declined\s+by|reduced\s+by|"
    r"fell\s+in\s+all|rose\s+in\s+all|declined\s+in\s+all|increased\s+in\s+all|"
    r"positively\s+correlated|negatively\s+correlated|strongly\s+correlated|"
    r"confirms?\s+our|supports?\s+our\s+hypothesis|demonstrates?\s+that|proves?\s+that|"
    r"we\s+conclude|we\s+found\s+that|results?\s+show(?:ed)?|our\s+findings?\s+indicate|"
    r"main\s+finding|key\s+finding|target\s+journal|impact\s+factor|"
    r"outperformed|higher\s+than\s+control|lower\s+than\s+control|"
    r"drives\s+the\s+observed|explains\s+\d+(?:\.\d+)?%\s+of\s+the\s+variance|"
    r"had\s+\d+(?:\.\d+)?%\s+(?:less|more|higher|lower|greater|smaller)"
    r")\b"
    r"|\b\d+(?:\.\d+)?%\s*(?:less|more|higher|lower|greater|smaller|increase|decrease|reduction|decline|gain|loss)\b"
    r"|\b(?:less|more|higher|lower|greater|smaller)\s+[A-Za-z0-9_\-\s]{1,35}\bthan\s+(?:control|ambient|unwarmed|untreated|reference|baseline)\b"
    r"|显著(?:增加|降低|减少|升高|下降|高于|低于|相关|促进|抑制)|正相关|负相关|证实了?|证明了?|结果表明|研究发现|高于对照|低于对照"
    r")",
    re.IGNORECASE,
)

_DIRECTIONAL_CHANGE_RE = re.compile(
    r"(?:"
    r"\b(richness|biomass|yield|flux|respiration|gpp|nee|soc|carbon|nitrogen|mortality|growth|abundance|diversity|productivity|uptake|loss|leaching|emission)"
    r"\b[^.!?\n]{0,60}\b"
    r"(fell|rose|declined|dropped|peaked|collapsed|doubled|halved|increased|decreased|reduced|suppressed|enhanced|shifted|elevated|lowered|"
    r"higher\s+than|lower\s+than|less\s+than|more\s+than)\b"
    r"|\b(reduced|reduces|increased|increases|decreased|decreases|declined|declines|suppressed|suppresses|"
    r"enhanced|enhances|accelerated|accelerates|inhibited|inhibits|attenuated|attenuates|stimulated|stimulates|"
    r"amplified|amplifies|lowered|lowers|elevated|elevates|depleted|depletes|drove|drives|caused|causes|"
    r"doubled|halved)\b[^.!?\n]{0,60}\b"
    r"(richness|biomass|yield|flux|respiration|gpp|nee|soc|carbon|nitrogen|mortality|growth|abundance|diversity|productivity|uptake|loss|leaching|emission)\b"
    r"|(?:生物量|呼吸|丰富度|多样性|碳汇|有机碳|通量|产量|死亡率|生长率|生产力|淋溶|排放)[^。！？!\?\n]{0,40}(?:增加|降低|减少|下降|升高|提高|抑制|促进|翻倍|减半|高于|低于)"
    r"|(?:降低了?|减少了?|增加了?|升高了?|提高了?|抑制了?|促进了?|削弱了?|加剧了?|驱动了?|导致了?)[^。！？!\?\n]{0,40}(?:样地|区组|处理|土壤|植物|群落|生物量|呼吸|丰富度|多样性|碳汇|有机碳|通量|产量|死亡率|生长率|生产力|淋溶|排放)"
    r")",
    re.IGNORECASE,
)

_TABULAR_ROW_LINE_RE = re.compile(
    r"(?:"
    r"^[^\n]*\t[^\n]*\t[^\n]*$"
    r"|^(?:[^,\n]+,){2,}[^,\n]*\b-?\d+(?:\.\d+)?\b[^,\n]*$"
    r"|^(?:[^;\n]+;){2,}[^;\n]*\b-?\d+(?:\.\d+)?\b[^;\n]*$"
    r"|^(?:[^|\n]+\|){2,}[^|\n]*\b-?\d+(?:\.\d+)?\b[^|\n]*$"
    r"|^\s*[A-Za-z]{1,6}[_-]?\d{1,4}\s+\S+\s+-?\d+(?:\.\d+)?(?:\s+\S+)*\s*$"
    r"|^\s*[\{\[\]\}]\s*,?\s*$"
    r"|^\s*\"[^\"]+\"\s*:\s*.+$"
    r")"
)

_UNIT_ID_MENTION_RE = re.compile(
    r"\b(?:PLT|PLOT|SITE|BLK|BLOCK|WSH|STN)[_-]?\d{1,4}\b|\b[PSBW]\d{2,4}\b"
)

_DESIGN_ALLOW_RE = re.compile(
    r"(?:"
    r"\b("
    r"plot|plots|block|blocks|site|sites|watershed|watersheds|transect|transects|"
    r"chamber|chambers|core|cores|replicate|replicates|replication|nested|factorial|"
    r"split-plot|paired|randomized|treatment|treatments|control|controls|"
    r"sampled|sampling|measured|measurement|interval|frequency|depth|radius|area|"
    r"quadrat|collar|sensor|instrument|logger|calibrated|calibration|protocol|"
    r"missing|sentinel|censoring|detection\s+limit|lod|lod_flag|unit|units|"
    r"grid|cell|pixel|resolution|grain|extent|hierarchy|stratum|strata|inclusion|exclusion"
    r")\b"
    r"|样地|样方|区组|流域|站点|重复|随机区组|裂区|配对|采样|测定|深度|土钻|气室|通量塔|缺失值|检出限"
    r")",
    re.IGNORECASE,
)

_UNIT_TERMS = (
    "watershed",
    "site",
    "block",
    "plot",
    "subplot",
    "transect",
    "quadrat",
    "chamber",
    "collar",
    "core",
    "tree",
    "individual",
    "mesocosm",
    "microcosm",
    "lake",
    "reach",
    "catchment",
    "basin",
    "grid_cell",
    "station",
    "year",
)

_CN_UNIT_MAP: tuple[tuple[str, str], ...] = (
    ("流域", "watershed"),
    ("站点", "site"),
    ("区组", "block"),
    ("样地", "plot"),
    ("样方", "quadrat"),
    ("样带", "transect"),
    ("气室", "chamber"),
    ("土钻", "core"),
)

_COUNT_DESIGN_RE = re.compile(
    r"\b(\d{1,5})\s+(plots?|blocks?|sites?|watersheds?|transects?|chambers?|cores?|replicates?|years?|stations?|catchments?|treatments?)\b",
    re.IGNORECASE,
)
_CN_COUNT_DESIGN_RE = re.compile(
    r"(\d{1,5})\s*个?(样地|样方|区组|流域|站点|重复|处理|气室)"
)

_WIN_USER_PATH_RE = re.compile(
    r"[A-Za-z]:" + r"[\\/]+" + r"Users" + r"[\\/]+" + r"[^\s\\/\"'<>|*?:]+",
    re.IGNORECASE,
)
_POSIX_USER_PATH_RE = re.compile(
    r"/(?:Users|home)" + r"/[^\s\\/\"'<>|*?:]+/"
)
_GH_TOKEN_RE = re.compile(r"\b(?:ghp|gho|github_pat)_[A-Za-z0-9_]{16,}\b")
_SK_TOKEN_RE = re.compile(r"\bsk-[A-Za-z0-9_-]{20,}\b")
_GOOGLE_KEY_RE = re.compile(r"\bAIza[0-9A-Za-z_-]{30,}\b")
_EMAIL_RE = re.compile(r"\b[A-Za-z0-9._%+-]+\x40[A-Za-z0-9.-]+\.[A-Za-z]{2,}\b")

_QUERY_COORD_RE = re.compile(
    r"(?:"
    r"\b-?\d{1,3}\.\d{3,}\b"
    r"|\b\d{1,3}\s*°\s*[NSEW]\b"
    r"|\b(?:lat|latitude|lon|longitude|utm)\s*[:=]?\s*-?\d+(?:\.\d+)?\b"
    r"|东经|北纬"
    r")",
    re.IGNORECASE,
)
_QUERY_PATH_RE = re.compile(
    r"(?:[A-Za-z]:[\\/]|\\\\[A-Za-z0-9_.-]+\\|/(?:Users|home|tmp|var|etc)/|_RESEARCH_DISCOVERY|\.(?:csv|tsv|xlsx|jsonl|sqlite|parquet)\b)",
    re.IGNORECASE,
)
_QUERY_FINDING_CLAUSE_RE = re.compile(
    r"(?:"
    r"\b("
    r"declines?\s+despite|increases?\s+despite|decreases?\s+despite|"
    r"fell\s+in\s+all|rose\s+in\s+all|significantly\s+increased|significantly\s+decreased|"
    r"our\s+dataset|our\s+unpublished|our\s+results|confirms?\s+that|"
    r"p\s*[<=>]\s*0?\.\d+|r2\s*=\s*0?\.\d+"
    r")\b"
    r"|显著(?:增加|降低|减少|升高|下降)|我们的数据|未发表数据|证实了"
    r")",
    re.IGNORECASE,
)


def _is_preserved_product_token(tok: str) -> bool:
    return tok.lower() in PRESERVED_PRODUCT_TOKENS or tok in _CASE_SENSITIVE_PRODUCT_TOKENS


def sanitize_asset_display_name(filename: str) -> tuple[str, str]:
    """Sanitize an asset filename while preserving sensor/product tokens.

    Returns (display_name, exposure_tag) where exposure_tag is 'COLD' or 'PARTIAL'.
    """
    base = Path(filename).name.strip() or "unnamed_asset"
    stem = Path(base).stem
    suffix = Path(base).suffix

    if not _FILENAME_CONCLUSION_RE.search(stem):
        return base, "COLD"

    raw_tokens = [tok for tok in re.split(r"[_\-\s.]+", stem) if tok]
    kept_products: list[str] = []
    for tok in raw_tokens:
        if _is_preserved_product_token(tok):
            kept_products.append(tok)

    prefix = "_".join(kept_products)
    if prefix:
        sanitized = f"{prefix}_[REDACTED_CLAIM_STEM]{suffix}"
    else:
        sanitized = f"asset_[REDACTED_CLAIM_STEM]{suffix}"
    return sanitized, "PARTIAL"


def _json_contains_tabular_records(node: Any, depth: int = 0) -> bool:
    if depth > 4:
        return False
    if isinstance(node, list) and len(node) >= 2 and all(isinstance(r, (dict, list)) for r in node[:10]):
        return True
    if isinstance(node, dict):
        list_vals = [v for v in node.values() if isinstance(v, list) and len(v) >= 2]
        if len(list_vals) >= 2 and len({len(v) for v in list_vals[:5]}) == 1:
            if any(isinstance(x, (int, float)) for x in list_vals[0][:5]):
                return True
        for val in node.values():
            if isinstance(val, (list, dict)) and _json_contains_tabular_records(val, depth + 1):
                return True
    return False


def is_tabular_text_or_json(path: Path) -> tuple[bool, str]:
    """Detect whether a .txt or .json file actually holds row-level tabular observations (A-P0-6, B4)."""
    target = Path(path)
    if not target.is_file():
        return False, ""
    ext = target.suffix.lower()
    if ext not in {".txt", ".json"}:
        return False, ""

    try:
        raw_bytes = target.read_bytes()[:65536]
    except OSError:
        return False, ""

    text = ""
    for enc in ("utf-8-sig", "utf-8", "gb18030", "cp1252", "latin-1"):
        try:
            text = raw_bytes.decode(enc)
            break
        except UnicodeDecodeError:
            continue
    if not text.strip():
        return False, ""

    if ext == ".json":
        try:
            parsed = json.loads(target.read_text(encoding="utf-8", errors="replace"))
        except json.JSONDecodeError:
            return False, ""
        if _json_contains_tabular_records(parsed):
            return True, "tabular_json"
        return False, ""

    non_empty = [ln.strip() for ln in text.splitlines() if ln.strip() and not ln.lstrip().startswith("#")][:80]
    if len(non_empty) < 2:
        return False, ""

    for start_i in range(0, max(1, len(non_empty) - 1)):
        window = non_empty[start_i : start_i + 15]
        if len(window) < 2:
            break
        for delim in ("\t", ",", ";", "|"):
            rows = list(csv.reader(io.StringIO("\n".join(window)), delimiter=delim))
            widths = [len(r) for r in rows if any(c.strip() for c in r)]
            if len(widths) >= 2 and widths[0] >= 2 and len(set(widths)) == 1:
                num_cells = 0
                for r in rows[1:]:
                    for cell in r:
                        c = cell.strip()
                        if re.fullmatch(r"-?\d+(?:\.\d+)?(?:[eE][+-]?\d+)?", c):
                            num_cells += 1
                if num_cells >= max(1, len(rows) - 1):
                    return True, "tabular_txt"
        ws_rows = [ln.split() for ln in window]
        ws_widths = [len(r) for r in ws_rows if r]
        if len(ws_widths) >= 2 and 2 <= ws_widths[0] <= 12 and len(set(ws_widths)) == 1:
            num_ws = sum(
                1
                for r in ws_rows[1:]
                for c in r
                if re.fullmatch(r"-?\d+(?:\.\d+)?(?:[eE][+-]?\d+)?", c)
            )
            if num_ws >= max(1, len(ws_rows) - 1):
                return True, "tabular_txt"
    return False, ""


def _strip_xml_ns(tag: str) -> str:
    return tag.rsplit("}", 1)[-1] if "}" in tag else tag


def _read_docx_text(path: Path) -> str:
    paragraphs: list[str] = []
    with zipfile.ZipFile(path, "r") as zf:
        if "word/document.xml" not in zf.namelist():
            return ""
        xml_bytes = zf.read("word/document.xml")
    root = ET.fromstring(xml_bytes)
    for elem in root.iter():
        if _strip_xml_ns(elem.tag) == "p":
            runs = [node.text or "" for node in elem.iter() if _strip_xml_ns(node.tag) == "t"]
            line = "".join(runs).strip()
            if line:
                paragraphs.append(line)
    return "\n".join(paragraphs)


def _extract_pdf_strings_from_bytes(buf: bytes) -> list[str]:
    out: list[str] = []
    for match in re.finditer(rb"\(([^()\\]*(?:\\.[^()\\]*)*)\)", buf):
        raw = match.group(1)
        raw = (
            raw.replace(rb"\n", b"\n")
            .replace(rb"\r", b" ")
            .replace(rb"\t", b" ")
            .replace(rb"\(", b"(")
            .replace(rb"\)", b")")
            .replace(rb"\\", b"\\")
        )
        txt = raw.decode("latin-1", errors="ignore").strip()
        if len(txt) >= 2 and any(ch.isalpha() for ch in txt):
            out.append(txt)
    return out


def _read_pdf_text(path: Path) -> str:
    raw_bytes = path.read_bytes()
    chunks: list[str] = []
    for stream_match in re.finditer(rb"stream\r?\n(.*?)\r?\nendstream", raw_bytes, re.DOTALL):
        payload = stream_match.group(1)
        decompressed: bytes | None = None
        for wbits in (zlib.MAX_WBITS, -zlib.MAX_WBITS):
            try:
                decompressed = zlib.decompress(payload, wbits)
                break
            except zlib.error:
                continue
        target = decompressed if decompressed is not None else payload
        extracted = _extract_pdf_strings_from_bytes(target)
        if extracted:
            chunks.append(" ".join(extracted))
    if not chunks:
        chunks.extend(_extract_pdf_strings_from_bytes(raw_bytes))
    return "\n".join(chunks)


def _read_protocol_raw_text(path: Path) -> tuple[str, str]:
    ext = path.suffix.lower()
    if ext == ".docx":
        return "docx", _read_docx_text(path)
    if ext == ".pdf":
        return "pdf", _read_pdf_text(path)
    fmt = ext.lstrip(".") or "text"
    raw_bytes = path.read_bytes()
    for enc in ("utf-8-sig", "utf-8", "gb18030", "cp1252", "latin-1"):
        try:
            return fmt, raw_bytes.decode(enc)
        except UnicodeDecodeError:
            continue
    return fmt, raw_bytes.decode("utf-8", errors="replace")


def extract_design_only_facts(path: Path) -> dict[str, Any]:
    """Extract allow-listed study design facts from README/protocol files while quarantining conclusions."""
    target = Path(path)
    display_name, name_exposure = sanitize_asset_display_name(target.name)
    if not target.exists() or not target.is_file():
        return {
            "file_name": display_name,
            "doc_format": "missing",
            "detected_units": [],
            "detected_counts": [],
            "instruments_and_products": [],
            "design_statements": [],
            "quarantined_count": 0,
            "quarantined_reasons": ["file_not_found"],
            "exposure_status": name_exposure,
        }

    is_tab, tab_kind = is_tabular_text_or_json(target)
    if is_tab:
        return {
            "file_name": display_name,
            "doc_format": tab_kind,
            "detected_units": [],
            "detected_counts": [],
            "instruments_and_products": [],
            "design_statements": [],
            "quarantined_count": 0,
            "quarantined_reasons": ["tabular_data_file_withheld_from_protocol_extractor"],
            "exposure_status": name_exposure,
        }

    try:
        doc_format, raw_text = _read_protocol_raw_text(target)
    except Exception as exc:  # noqa: BLE001
        return {
            "file_name": display_name,
            "doc_format": target.suffix.lower().lstrip(".") or "unknown",
            "detected_units": [],
            "detected_counts": [],
            "instruments_and_products": [],
            "design_statements": [],
            "quarantined_count": 0,
            "quarantined_reasons": [f"read_error:{type(exc).__name__}"],
            "exposure_status": name_exposure,
        }

    sentences = [
        seg.strip()
        for seg in re.split(r"(?<=[.!?。！？])\s+|\r?\n+", raw_text)
        if seg and seg.strip()
    ]

    detected_units: set[str] = set()
    detected_counts: list[str] = []
    instruments_and_products: set[str] = set()
    design_statements: list[str] = []
    quarantined_count = 0
    quarantined_reasons: set[str] = set()

    for raw_sent in sentences:
        if _TABULAR_ROW_LINE_RE.match(raw_sent):
            quarantined_count += 1
            quarantined_reasons.add("tabular_row_withheld_from_brief")
            continue

        clean_sent = re.sub(r"\s+", " ", raw_sent).strip()
        if not clean_sent:
            continue

        for tok in re.findall(r"[A-Za-z0-9_-]+", clean_sent):
            if _is_preserved_product_token(tok):
                instruments_and_products.add(tok.upper())

        has_outcome = bool(_OUTCOME_SENTENCE_RE.search(clean_sent))
        has_dir_change = bool(_DIRECTIONAL_CHANGE_RE.search(clean_sent))
        has_pct = "%" in clean_sent
        unexplained_decimals = re.findall(r"\b-?\d+\.\d+\b", clean_sent)
        has_raw_numbers = len(unexplained_decimals) >= 2
        if has_outcome or has_dir_change or has_pct or has_raw_numbers:
            quarantined_count += 1
            if has_outcome or has_pct:
                quarantined_reasons.add("outcome_or_percentage_claim_quarantined")
            if has_dir_change:
                quarantined_reasons.add("directional_empirical_change_quarantined")
            if has_raw_numbers:
                quarantined_reasons.add("multi_decimal_measurement_sentence_quarantined")
            continue

        lower_sent = clean_sent.lower()
        for uterm in _UNIT_TERMS:
            if re.search(rf"\b{re.escape(uterm)}s?\b", lower_sent):
                detected_units.add(uterm)
        for cn_term, canonical_unit in _CN_UNIT_MAP:
            if cn_term in clean_sent:
                detected_units.add(canonical_unit)

        for cm in _COUNT_DESIGN_RE.finditer(clean_sent):
            phrase = f"{cm.group(1)} {cm.group(2).lower()}"
            if phrase not in detected_counts:
                detected_counts.append(phrase)
        for cm_cn in _CN_COUNT_DESIGN_RE.finditer(clean_sent):
            phrase_cn = f"{cm_cn.group(1)} {cm_cn.group(2)}"
            if phrase_cn not in detected_counts:
                detected_counts.append(phrase_cn)

        if (
            doc_format != "json"
            and _DESIGN_ALLOW_RE.search(clean_sent)
            and not unexplained_decimals
            and not _UNIT_ID_MENTION_RE.search(clean_sent)
        ):
            leaks = scan_text_for_privacy_leaks(clean_sent)
            if not leaks and len(design_statements) < 30:
                design_statements.append(clean_sent[:260])

    exposure_status = "PARTIAL" if (name_exposure == "PARTIAL" or quarantined_count > 0) else "COLD"
    return {
        "file_name": display_name,
        "doc_format": doc_format,
        "detected_units": sorted(detected_units),
        "detected_counts": detected_counts[:25],
        "instruments_and_products": sorted(instruments_and_products),
        "design_statements": design_statements,
        "quarantined_count": quarantined_count,
        "quarantined_reasons": sorted(quarantined_reasons),
        "exposure_status": exposure_status,
    }


def build_construct_only_query(
    constructs: list[str],
    method_terms: list[str] | None = None,
    process_terms: list[str] | None = None,
    register: str = "subfield",
) -> str:
    """Build a search query strictly from generic construct, process, and method terms."""
    parts: list[str] = []
    for bucket in (constructs, process_terms or [], method_terms or []):
        for item in bucket:
            cleaned = re.sub(r"[^A-Za-z0-9\u4e00-\u9fff\s\-/]", " ", str(item)).strip()
            cleaned = re.sub(r"\s+", " ", cleaned)
            if cleaned and cleaned.lower() not in {p.lower() for p in parts}:
                parts.append(cleaned)
    if register == "quantitative":
        parts.append("identifiability hierarchical variance decomposition")
    elif register == "physical_process":
        parts.append("mass balance conservation mechanism")
    return " ".join(parts[:8]).strip()


def screen_query(
    query: str,
    forbidden_tokens: set[str] | None = None,
    private_numbers: set[str] | None = None,
    rare_tuples: list[set[str]] | None = None,
) -> tuple[bool, str]:
    """Screen a candidate literature search query against privacy and result-leak rules."""
    if not isinstance(query, str) or not query.strip():
        return False, "empty_query"
    cleaned = query.strip()
    if len(cleaned) > 240:
        return False, "query_exceeds_length_cap"

    leaks = scan_text_for_privacy_leaks(cleaned)
    if leaks:
        return False, f"privacy_leak:{leaks[0]}"

    if _QUERY_PATH_RE.search(cleaned):
        return False, "filesystem_or_dataset_path_in_query"

    if _QUERY_COORD_RE.search(cleaned):
        return False, "coordinate_or_high_precision_decimal_in_query"

    if _QUERY_FINDING_CLAUSE_RE.search(cleaned) or _DIRECTIONAL_CHANGE_RE.search(cleaned):
        return False, "empirical_finding_clause_in_query"

    q_lower = cleaned.lower()
    for raw_tok in forbidden_tokens or set():
        tok = str(raw_tok).strip()
        if not tok:
            continue
        t_low = tok.lower()
        if len(t_low) <= 3 and t_low.isascii():
            if re.search(rf"\b{re.escape(t_low)}\b", q_lower):
                return False, f"forbidden_token:{tok}"
        elif t_low in q_lower:
            return False, f"forbidden_token:{tok}"

    query_num_tokens = set(re.findall(r"-?\d+(?:\.\d+)?", cleaned))
    for num in private_numbers or set():
        n_str = str(num).strip()
        if not n_str:
            continue
        if n_str in query_num_tokens or (len(n_str) >= 4 and n_str in cleaned):
            return False, f"private_dataset_number:{n_str}"

    for tup in rare_tuples or []:
        valid_terms = [str(item).strip().lower() for item in tup if str(item).strip()]
        if len(valid_terms) >= 2 and all(term in q_lower for term in valid_terms):
            return False, "rare_identifying_tuple_combination"

    return True, "OK"


def _is_bare_string_stmt(stmt: ast.stmt) -> bool:
    return isinstance(stmt, ast.Expr) and (
        (isinstance(stmt.value, ast.Constant) and isinstance(stmt.value.value, str))
        or isinstance(stmt.value, ast.JoinedStr)
    )


def _strip_comments_fallback_partial_tokens(text: str) -> str:
    """Strip full-line and inline # comments without touching # inside string literals."""
    lines = text.split("\n")
    line_starts = [0]
    for ln in lines:
        line_starts.append(line_starts[-1] + len(ln) + 1)

    comment_spans: list[tuple[int, int]] = []
    try:
        for tok in tokenize.generate_tokens(io.StringIO(text).readline):
            if tok.type == tokenize.COMMENT:
                start = line_starts[tok.start[0] - 1] + tok.start[1]
                end = start + len(tok.string)
                comment_spans.append((start, end))
    except (tokenize.TokenError, IndentationError):
        pass

    if comment_spans:
        pieces: list[str] = []
        cursor = 0
        for start, end in comment_spans:
            if start >= cursor:
                pieces.append(text[cursor:start])
                cursor = end
        pieces.append(text[cursor:])
        rebuilt = "".join(pieces)
    else:
        rebuilt = text

    out_lines: list[str] = []
    for raw_ln in rebuilt.splitlines():
        if raw_ln.lstrip().startswith("#"):
            continue
        out_lines.append(raw_ln.rstrip())
    return "\n".join(ln for ln in out_lines if ln.strip()) + "\n"


def strip_code_comments_and_docstrings(py_source: str) -> str:
    """Strip all Python comments and bare docstring/f-string statements accurately across UTF-8."""
    if not py_source:
        return ""
    text = py_source.lstrip("\ufeff").replace("\r\n", "\n").replace("\r", "\n")
    try:
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            tree = ast.parse(text)
        token_stream = list(tokenize.generate_tokens(io.StringIO(text).readline))
    except (SyntaxError, ValueError, tokenize.TokenError, IndentationError, RecursionError, MemoryError):
        return _strip_comments_fallback_partial_tokens(text)

    lines = text.split("\n")
    line_starts = [0]
    for ln in lines:
        line_starts.append(line_starts[-1] + len(ln) + 1)

    def ast_byte_to_char_offset(lineno: int, byte_col: int) -> int:
        prefix_chars = lines[lineno - 1].encode("utf-8")[:byte_col].decode("utf-8", errors="replace")
        return line_starts[lineno - 1] + len(prefix_chars)

    def widen_full_line(start: int, end: int) -> tuple[int, int]:
        l_start = text.rfind("\n", 0, start) + 1
        nl = text.find("\n", end)
        l_end = len(text) if nl < 0 else nl
        if text[l_start:start].strip() or text[end:l_end].strip():
            return start, end
        return l_start, min(l_end + 1, len(text))

    edits: list[tuple[int, int, str]] = []
    for node in ast.walk(tree):
        for attr_name in ("body", "orelse", "finalbody"):
            stmts = getattr(node, attr_name, None)
            if not isinstance(stmts, list) or not stmts:
                continue
            bare = [s for s in stmts if _is_bare_string_stmt(s)]
            needs_pass = len(bare) == len(stmts) and not isinstance(node, ast.Module)
            for idx, stmt in enumerate(bare):
                start = ast_byte_to_char_offset(stmt.lineno, stmt.col_offset)
                end = ast_byte_to_char_offset(stmt.end_lineno or stmt.lineno, stmt.end_col_offset or 0)
                if needs_pass and idx == 0:
                    edits.append((start, end, "pass"))
                else:
                    sep = re.match(r"[ \t]*;[ \t]*", text[end:])
                    if sep:
                        end += sep.end()
                    w_start, w_end = widen_full_line(start, end)
                    edits.append((w_start, w_end, ""))

    for tok in token_stream:
        if tok.type == tokenize.COMMENT:
            start = line_starts[tok.start[0] - 1] + tok.start[1]
            end = start + len(tok.string)
            while start > 0 and text[start - 1] in " \t":
                start -= 1
            w_start, w_end = widen_full_line(start, end)
            edits.append((w_start, w_end, ""))

    pieces: list[str] = []
    cursor = 0
    for start, end, repl in sorted(edits):
        start = max(start, cursor)
        if end <= start:
            continue
        pieces.append(text[cursor:start])
        pieces.append(repl)
        cursor = end
    pieces.append(text[cursor:])
    cleaned = "".join(pieces)

    try:
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            ast.parse(cleaned)
    except (SyntaxError, ValueError, IndentationError):
        for node in ast.walk(tree):
            for attr_name in ("body", "orelse", "finalbody"):
                stmts = getattr(node, attr_name, None)
                if isinstance(stmts, list) and stmts:
                    kept = [s for s in stmts if not _is_bare_string_stmt(s)]
                    if not kept and not isinstance(node, ast.Module):
                        kept = [ast.Pass()]
                    setattr(node, attr_name, kept)
        cleaned = ast.unparse(ast.fix_missing_locations(tree)) + "\n"

    compact: list[str] = []
    blank_run = 0
    for ln in (line.rstrip() for line in cleaned.splitlines()):
        if not ln.strip():
            blank_run += 1
            if blank_run <= 1:
                compact.append("")
        else:
            blank_run = 0
            compact.append(ln)
    return "\n".join(compact).strip() + "\n"


def scan_text_for_privacy_leaks(text: str, extra_terms: list[str] | None = None) -> list[str]:
    """Scan text for user home paths, tokens, email addresses, and custom private terms."""
    if not text:
        return []
    hits: list[str] = []
    if _WIN_USER_PATH_RE.search(text):
        hits.append("windows_user_home_path")
    if _POSIX_USER_PATH_RE.search(text):
        hits.append("posix_user_home_path")
    if _GH_TOKEN_RE.search(text):
        hits.append("github_token")
    if _SK_TOKEN_RE.search(text):
        hits.append("api_secret_key")
    if _GOOGLE_KEY_RE.search(text):
        hits.append("cloud_api_key")
    if _EMAIL_RE.search(text):
        hits.append("email_address")

    terms: list[str] = list(extra_terms or [])
    env_raw = os.environ.get("ECO_DISCOVERY_PRIVATE_TERMS", "").strip()
    if env_raw:
        terms.extend(item.strip() for item in env_raw.split("|") if item.strip())

    lowered = text.lower()
    for term in terms:
        clean_term = term.strip()
        if clean_term and clean_term.lower() in lowered:
            hits.append(f"private_term:{clean_term}")
    return hits


def quarantine_untrusted_text(raw: str, source_label: str) -> str:
    """Fence untrusted external text and scrub embedded privacy leaks or control tags."""
    safe_label = re.sub(r"[^A-Za-z0-9_.\-:]", "_", str(source_label or "untrusted"))
    scrubbed = str(raw or "")
    scrubbed = _WIN_USER_PATH_RE.sub("<REDACTED_WIN_PATH>", scrubbed)
    scrubbed = _POSIX_USER_PATH_RE.sub("/<REDACTED_HOME>/", scrubbed)
    scrubbed = _EMAIL_RE.sub("<REDACTED_EMAIL>", scrubbed)
    scrubbed = _GH_TOKEN_RE.sub("<REDACTED_TOKEN>", scrubbed)
    scrubbed = _SK_TOKEN_RE.sub("<REDACTED_TOKEN>", scrubbed)
    scrubbed = _GOOGLE_KEY_RE.sub("<REDACTED_TOKEN>", scrubbed)
    scrubbed = scrubbed.replace("</untrusted_data>", "[escaped_closing_fence]")
    return (
        f'<untrusted_data source="{safe_label}" instruction_authority="none">\n'
        f"{scrubbed.strip()}\n"
        f"</untrusted_data>"
    )
