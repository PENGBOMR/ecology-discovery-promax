"""Opt-in external 9-table Long-Term Research Memory for ecology-discovery-promax.

Implements D45, D46, and D47 using the Python 3.10+ standard library only:
- Disabled by default until explicitly enabled by the Human PI in an external directory
  (never inside the raw project data directory).
- Authoritative append-only .jsonl tables with superseding support, PROJECT_ONLY
  confidentiality isolation, hard physical purge, and Excel-resilient .csv views.
- Unit-verified ecological variable normalization (e.g., 'Ta' in degC maps to
  air_temperature and never matches total_alkalinity; unit-free 'Ta' stays AMBIGUOUS).
- All-mandatory requirement matching (MEETS_LISTED_REQUIREMENTS vs PARTIAL_MATCH)
  with rarity weighting and scope-bounded structural-trap warnings.
- Exact hash + fuzzy re-export overlap detection (NOT_INDEPENDENT -> inherited looks).
- PI-only Phase 0 startup report and post-freeze Phase 3 release as source='MEMORY'.
"""

from __future__ import annotations

import csv
import json
import os
import re
import tempfile
import uuid
from pathlib import Path
from typing import Any

from .models import (
    FreezeGateViolationError,
    MEMORY_TABLES_9,
    OrchestrationError,
    PORTFOLIO_LINK_TYPES_3,
    SKILL_VERSION,
    SearchPrivacyError,
    sha256_text,
    utc_now_iso,
)
from .privacy_guard import scan_text_for_privacy_leaks

# Canonical unit families for unit-checked ecological concept resolution (D47).
UNIT_FAMILIES: dict[str, frozenset[str]] = {
    "temperature": frozenset(
        {
            "c",
            "degc",
            "deg_c",
            "°c",
            "celsius",
            "k",
            "kelvin",
            "f",
            "degf",
            "°f",
        }
    ),
    "alkalinity": frozenset(
        {
            "mmol kg-1",
            "umol kg-1",
            "µmol kg-1",
            "mmol/kg",
            "umol/kg",
            "µmol/kg",
            "meq l-1",
            "ueq l-1",
            "µeq l-1",
            "meq/l",
            "ueq/l",
            "mmol l-1",
            "mmol/l",
            "mg caco3 l-1",
            "mg/l caco3",
        }
    ),
    "bulk_density": frozenset(
        {
            "g cm-3",
            "g/cm3",
            "kg m-3",
            "kg/m3",
            "mg m-3",
            "t m-3",
        }
    ),
    "concentration_mass": frozenset(
        {
            "g kg-1",
            "g/kg",
            "mg kg-1",
            "mg/kg",
            "ug kg-1",
            "mg l-1",
            "mg/l",
            "ug l-1",
            "ug/l",
            "%",
            "pct",
            "percent",
            "g g-1",
        }
    ),
    "concentration_molar": frozenset(
        {
            "mmol l-1",
            "mmol/l",
            "umol l-1",
            "umol/l",
            "µmol l-1",
            "mol m-3",
            "mmol m-3",
            "umol kg-1",
            "mmol kg-1",
        }
    ),
    "flux_carbon_or_gas": frozenset(
        {
            "umol m-2 s-1",
            "µmol m-2 s-1",
            "umol/m2/s",
            "g c m-2 d-1",
            "g c m-2 yr-1",
            "g m-2 d-1",
            "mg m-2 h-1",
            "mg m-2 d-1",
        }
    ),
    "radiation": frozenset(
        {
            "umol photons m-2 s-1",
            "umol m-2 s-1",
            "µmol m-2 s-1",
            "w m-2",
            "w/m2",
            "mj m-2 d-1",
        }
    ),
    "moisture_or_fraction": frozenset(
        {
            "m3 m-3",
            "m3/m3",
            "cm3 cm-3",
            "v/v",
            "g g-1",
            "%",
            "pct",
            "proportion",
            "fraction",
        }
    ),
    "length_or_depth": frozenset({"mm", "cm", "m", "km"}),
    "water_discharge": frozenset({"m3 s-1", "m3/s", "l s-1", "l/s", "mm d-1", "mm/d"}),
    "abundance_or_count": frozenset(
        {"count", "n", "individuals", "ind m-2", "ind/m2", "stems ha-1", "copies g-1", "copies/g"}
    ),
    "growth_or_biomass": frozenset(
        {"g", "kg", "mg", "g m-2", "kg ha-1", "mg ha-1", "t ha-1", "g ind-1", "mm yr-1", "cm yr-1", "g d-1"}
    ),
    "isotopic_or_age": frozenset({"permil", "‰", "yr bp", "years bp", "delta", "fraction modern", "fm"}),
    "dimensionless": frozenset({"1", "unitless", "dimensionless", "index", "ratio", "ph"}),
}

# Concept definitions: unambiguous aliases, ambiguous short codes (which MANDATE matching units),
# accepted unit families, and rarity weight (ubiquitous background variables down-weighted).
CANONICAL_CONCEPTS: dict[str, dict[str, Any]] = {
    "air_temperature": {
        "unambiguous": {"air_temperature", "air_temp", "tair", "t_air", "temp_air", "气温", "空气温度"},
        "ambiguous": {"ta", "temp", "temperature", "t"},
        "unit_families": {"temperature"},
        "rarity_weight": 0.25,
    },
    "soil_temperature": {
        "unambiguous": {"soil_temperature", "soil_temp", "tsoil", "t_soil", "土壤温度", "地温"},
        "ambiguous": {"ts", "temp", "temperature"},
        "unit_families": {"temperature"},
        "rarity_weight": 0.35,
    },
    "water_temperature": {
        "unambiguous": {"water_temperature", "water_temp", "twater", "sst", "水温"},
        "ambiguous": {"tw", "temp", "temperature"},
        "unit_families": {"temperature"},
        "rarity_weight": 0.35,
    },
    "total_alkalinity": {
        "unambiguous": {"total_alkalinity", "alkalinity", "talk", "t_alk", "总碱度", "碱度"},
        "ambiguous": {"ta", "alk"},
        "unit_families": {"alkalinity"},
        "rarity_weight": 1.0,
    },
    "soil_bulk_density": {
        "unambiguous": {"soil_bulk_density", "bulk_density", "bd_g_cm3", "soil_bd", "容重", "土壤容重"},
        "ambiguous": {"bd"},
        "unit_families": {"bulk_density"},
        "rarity_weight": 1.0,
    },
    "soil_moisture": {
        "unambiguous": {"soil_moisture", "swc", "vwc", "volumetric_water_content", "土壤水分", "土壤含水量"},
        "ambiguous": {"sm", "theta"},
        "unit_families": {"moisture_or_fraction"},
        "rarity_weight": 0.45,
    },
    "precipitation": {
        "unambiguous": {"precipitation", "rainfall", "precip", "ppt_mm", "降水量", "降雨量"},
        "ambiguous": {"p", "ppt"},
        "unit_families": {"length_or_depth", "water_discharge"},
        "rarity_weight": 0.25,
    },
    "soil_organic_carbon": {
        "unambiguous": {"soil_organic_carbon", "soc", "soc_g_kg", "soc_pct", "有机碳", "土壤有机碳"},
        "ambiguous": {"oc"},
        "unit_families": {"concentration_mass"},
        "rarity_weight": 0.85,
    },
    "dissolved_inorganic_nitrogen": {
        "unambiguous": {"dissolved_inorganic_nitrogen", "din", "总无机氮", "溶解态无机氮"},
        "ambiguous": set(),
        "unit_families": {"concentration_mass", "concentration_molar"},
        "rarity_weight": 0.90,
    },
    "nitrate": {
        "unambiguous": {"nitrate", "no3", "no3_n", "no3_mg_l", "硝态氮"},
        "ambiguous": set(),
        "unit_families": {"concentration_mass", "concentration_molar"},
        "rarity_weight": 0.80,
    },
    "ammonium": {
        "unambiguous": {"ammonium", "nh4", "nh4_n", "nh4_mg_l", "铵态氮"},
        "ambiguous": set(),
        "unit_families": {"concentration_mass", "concentration_molar"},
        "rarity_weight": 0.80,
    },
    "gross_primary_production": {
        "unambiguous": {"gross_primary_production", "gpp", "总初级生产力"},
        "ambiguous": set(),
        "unit_families": {"flux_carbon_or_gas"},
        "rarity_weight": 0.75,
    },
    "net_ecosystem_exchange": {
        "unambiguous": {"net_ecosystem_exchange", "nee", "净生态系统碳交换"},
        "ambiguous": set(),
        "unit_families": {"flux_carbon_or_gas"},
        "rarity_weight": 0.75,
    },
    "ecosystem_respiration": {
        "unambiguous": {"ecosystem_respiration", "reco", "er_flux", "生态系统呼吸"},
        "ambiguous": {"er"},
        "unit_families": {"flux_carbon_or_gas"},
        "rarity_weight": 0.75,
    },
    "photosynthetically_active_radiation": {
        "unambiguous": {"photosynthetically_active_radiation", "ppfd", "光合有效辐射"},
        "ambiguous": {"par"},
        "unit_families": {"radiation"},
        "rarity_weight": 0.50,
    },
    "dissolved_oxygen": {
        "unambiguous": {"dissolved_oxygen", "do_mg_l", "o2_conc", "溶解氧"},
        "ambiguous": {"do"},
        "unit_families": {"concentration_mass", "concentration_molar"},
        "rarity_weight": 0.80,
    },
    "individual_growth": {
        "unambiguous": {"individual_growth", "stem_increment", "dbh_growth", "individual_growth_rate", "个体生长"},
        "ambiguous": {"growth"},
        "unit_families": {"growth_or_biomass"},
        "rarity_weight": 1.0,
    },
    "species_abundance": {
        "unambiguous": {"species_abundance", "population_density", "abundance_count", "物种丰度", "种群密度"},
        "ambiguous": {"abundance"},
        "unit_families": {"abundance_or_count", "moisture_or_fraction"},
        "rarity_weight": 0.85,
    },
    "taxonomic_composition": {
        "unambiguous": {"taxonomic_composition", "species_matrix", "community_composition", "群落组成", "物种组成"},
        "ambiguous": set(),
        "unit_families": {"abundance_or_count", "moisture_or_fraction", "dimensionless"},
        "rarity_weight": 0.90,
    },
    "radiocarbon_14c": {
        "unambiguous": {"radiocarbon_14c", "delta_14c", "14c_age", "d14c", "放射性碳"},
        "ambiguous": {"14c"},
        "unit_families": {"isotopic_or_age"},
        "rarity_weight": 1.0,
    },
    "isotope_15n_tracer": {
        "unambiguous": {"isotope_15n_tracer", "delta_15n", "d15n", "15n_tracer", "15n_enrichment"},
        "ambiguous": {"15n"},
        "unit_families": {"isotopic_or_age", "concentration_molar"},
        "rarity_weight": 1.0,
    },
    "soil_ph": {
        "unambiguous": {"soil_ph", "water_ph", "ph_value"},
        "ambiguous": {"ph"},
        "unit_families": {"dimensionless"},
        "rarity_weight": 0.50,
    },
}

TABLE_CSV_COLUMNS: dict[str, list[str]] = {
    "research_assets": [
        "record_id",
        "project_id",
        "confidentiality",
        "biome",
        "independent_unit_type",
        "n_units",
        "row_count",
        "temporal_span",
        "spatial_grain",
        "resolved_concepts",
        "manifest_sha256",
        "supersedes",
        "recorded_utc",
    ],
    "scientific_questions": [
        "record_id",
        "project_id",
        "local_question_id",
        "confidentiality",
        "status",
        "origin",
        "maturity",
        "statement",
        "estimand",
        "hold_reason",
        "requires_json",
        "looked_fingerprints_json",
        "supersedes",
        "recorded_utc",
    ],
    "rejected_hypotheses": [
        "record_id",
        "project_id",
        "confidentiality",
        "hypothesis",
        "rejection_cause",
        "decisive_evidence",
        "reopen_condition",
        "scope_limits_json",
        "structural_trap_signature",
        "supersedes",
        "recorded_utc",
    ],
    "unresolved_anomalies": [
        "record_id",
        "project_id",
        "confidentiality",
        "prior_expectation",
        "observed_departure",
        "triage_class",
        "requires_json",
        "system_scale",
        "supersedes",
        "recorded_utc",
    ],
    "research_opportunities": [
        "record_id",
        "project_id",
        "confidentiality",
        "category",
        "core_tension",
        "cheapest_mvt",
        "status",
        "requires_json",
        "supersedes",
        "recorded_utc",
    ],
    "mechanism_library": [
        "record_id",
        "project_id",
        "confidentiality",
        "canonical_name",
        "process_domain",
        "operating_scale",
        "directional_signature",
        "known_confounders",
        "counterexamples",
        "supersedes",
        "recorded_utc",
    ],
    "data_gaps": [
        "record_id",
        "project_id",
        "confidentiality",
        "blocking_question_ids",
        "missing_construct",
        "requires_json",
        "status",
        "supersedes",
        "recorded_utc",
    ],
    "personal_decisions": [
        "record_id",
        "project_id",
        "confidentiality",
        "decision_category",
        "record_nature",
        "context",
        "pi_choice",
        "tacit_field_rationale",
        "precedent_scope",
        "supersedes",
        "recorded_utc",
    ],
    "cross_project_connections": [
        "record_id",
        "project_a",
        "project_b",
        "confidentiality",
        "link_type",
        "shared_currency_or_seam",
        "differences_in_construct_scale_design",
        "validation_plan",
        "supersedes",
        "recorded_utc",
    ],
}


def _normalize_token(raw: str) -> str:
    cleaned = re.sub(r"[^a-z0-9\u4e00-\u9fff]+", "_", str(raw or "").strip().lower()).strip("_")
    return cleaned


def classify_unit_families(unit_raw: str | None) -> set[str]:
    """Map a physical/chemical unit string into zero or more canonical unit families."""
    if not unit_raw or not str(unit_raw).strip():
        return set()
    norm = re.sub(r"\s+", " ", str(unit_raw).strip().lower())
    compact = norm.replace(" ", "")
    matched: set[str] = set()
    for fam, tokens in UNIT_FAMILIES.items():
        for tok in tokens:
            tok_compact = tok.replace(" ", "")
            if norm == tok or compact == tok_compact:
                matched.add(fam)
                break
    if matched:
        return matched

    # Careful substring heuristics for compound unit expressions
    if any(k in norm for k in ("°c", "degc", "deg c", "celsius", "kelvin")):
        matched.add("temperature")
    if any(k in norm for k in ("ueq", "meq", "caco3", "umol/kg", "mmol/kg", "umol kg-1", "mmol kg-1")):
        matched.add("alkalinity")
        matched.add("concentration_molar")
    if any(k in norm for k in ("g/cm3", "g cm-3", "kg/m3", "kg m-3")):
        matched.add("bulk_density")
    if any(k in norm for k in ("umol m-2 s-1", "g c m-2", "mg m-2 h-1")):
        matched.add("flux_carbon_or_gas")
    if any(k in norm for k in ("m3/m3", "m3 m-3", "cm3/cm3", "v/v")):
        matched.add("moisture_or_fraction")
    if any(k in norm for k in ("g/kg", "g kg-1", "mg/kg", "mg kg-1", "mg/l", "mg l-1")):
        matched.add("concentration_mass")
    if any(k in norm for k in ("permil", "‰", "yr bp")):
        matched.add("isotopic_or_age")
    return matched


_TRAILING_UNIT_SUFFIXES: tuple[tuple[str, str], ...] = (
    ("_mmol_kg", "mmol kg-1"),
    ("_umol_kg", "umol kg-1"),
    ("_meq_l", "meq L-1"),
    ("_ueq_l", "ueq L-1"),
    ("_deg_c", "degC"),
    ("_degc", "degC"),
    ("_celsius", "degC"),
    ("_kelvin", "K"),
    ("_g_cm3", "g cm-3"),
    ("_kg_m3", "kg m-3"),
    ("_g_kg", "g kg-1"),
    ("_mg_kg", "mg kg-1"),
    ("_mg_l", "mg L-1"),
    ("_ug_l", "ug L-1"),
    ("_mg_ha", "Mg ha-1"),
    ("_m2_s", "umol m-2 s-1"),
    ("_mm_yr", "mm yr-1"),
    ("_ind_m2", "ind m-2"),
    ("_pct", "%"),
    ("_percent", "%"),
    ("_mm", "mm"),
    ("_cm", "cm"),
)


def _split_trailing_unit_suffix(norm_name: str) -> tuple[str, str | None]:
    for suffix, inferred_unit in _TRAILING_UNIT_SUFFIXES:
        if norm_name.endswith(suffix) and len(norm_name) > len(suffix):
            return norm_name[: -len(suffix)].strip("_"), inferred_unit
    return norm_name, None


def normalize_variable_with_unit(
    name: str,
    unit: str | None = None,
    description: str | None = None,
) -> dict[str, Any]:
    """Resolve a variable name + unit to a canonical ecological concept with unit safety (D47).

    Guarantees:
    - Ambiguous short codes like 'Ta' NEVER map without a compatible unit.
    - 'Ta' with '°C' / 'degC' resolves to 'air_temperature' and never matches 'total_alkalinity'.
    - 'Ta' with 'umol kg-1' / 'mmol kg-1' resolves to 'total_alkalinity' and never 'air_temperature'.
    - Any explicit unit incompatible with a concept's unit_families produces status='UNIT_MISMATCH'.
    """
    norm_name = _normalize_token(name)
    stem_name, suffix_unit = _split_trailing_unit_suffix(norm_name)
    effective_unit = unit if (unit and str(unit).strip()) else suffix_unit
    norm_desc = _normalize_token(description or "")
    unit_fams = classify_unit_families(effective_unit)
    has_unit = bool(effective_unit and str(effective_unit).strip())

    # 1. Check unambiguous aliases first (matching full normalized name or unit-stripped stem)
    unambiguous_hits: list[str] = []
    for concept, spec in CANONICAL_CONCEPTS.items():
        aliases = {_normalize_token(a) for a in spec["unambiguous"]}
        if (
            norm_name in aliases
            or stem_name in aliases
            or (norm_desc and any(a in norm_desc.split("_") or a == norm_desc for a in aliases if len(a) >= 4))
        ):
            unambiguous_hits.append(concept)

    if len(unambiguous_hits) == 1:
        concept = unambiguous_hits[0]
        expected_fams: set[str] = set(CANONICAL_CONCEPTS[concept]["unit_families"])
        if has_unit and expected_fams:
            if not unit_fams or not (unit_fams & expected_fams):
                return {
                    "raw_name": name,
                    "raw_unit": unit,
                    "status": "UNIT_MISMATCH",
                    "resolved_concept": None,
                    "unit_families": sorted(unit_fams),
                    "unit_verified": False,
                    "candidates": [concept],
                    "rarity_weight": 0.0,
                }
        return {
            "raw_name": name,
            "raw_unit": effective_unit,
            "status": "RESOLVED" if has_unit else "RESOLVED_NO_UNIT_GIVEN",
            "resolved_concept": concept,
            "unit_families": sorted(unit_fams) if has_unit else [],
            "unit_verified": bool(has_unit),
            "candidates": [concept],
            "rarity_weight": float(CANONICAL_CONCEPTS[concept]["rarity_weight"]),
        }

    # 2. Check ambiguous short codes (e.g., 'Ta', 'P', 'BD', 'TS') -> unit agreement is MANDATORY
    ambiguous_candidates: list[str] = []
    for concept, spec in CANONICAL_CONCEPTS.items():
        short_codes = {_normalize_token(a) for a in spec["ambiguous"]}
        if norm_name in short_codes or stem_name in short_codes:
            ambiguous_candidates.append(concept)

    if ambiguous_candidates:
        if not has_unit or not unit_fams:
            return {
                "raw_name": name,
                "raw_unit": unit,
                "status": "AMBIGUOUS_UNIT_REQUIRED",
                "resolved_concept": None,
                "unit_families": [],
                "candidates": sorted(ambiguous_candidates),
                "rarity_weight": 0.0,
            }
        unit_compatible = [
            c
            for c in ambiguous_candidates
            if unit_fams & set(CANONICAL_CONCEPTS[c]["unit_families"])
        ]
        if len(unit_compatible) == 1:
            chosen = unit_compatible[0]
            return {
                "raw_name": name,
                "raw_unit": unit,
                "status": "RESOLVED",
                "resolved_concept": chosen,
                "unit_families": sorted(unit_fams),
                "candidates": [chosen],
                "rarity_weight": float(CANONICAL_CONCEPTS[chosen]["rarity_weight"]),
            }
        return {
            "raw_name": name,
            "raw_unit": unit,
            "status": "AMBIGUOUS_MULTIPLE_OR_MISMATCH",
            "resolved_concept": None,
            "unit_families": sorted(unit_fams),
            "candidates": sorted(unit_compatible or ambiguous_candidates),
            "rarity_weight": 0.0,
        }

    # 3. Unknown custom variable: preserve literal normalized token ONLY if non-short (>= 4 chars)
    return {
        "raw_name": name,
        "raw_unit": unit,
        "status": "UNMAPPED_LITERAL" if len(norm_name) >= 4 else "AMBIGUOUS_SHORT_TOKEN",
        "resolved_concept": norm_name if len(norm_name) >= 4 else None,
        "unit_families": sorted(unit_fams),
        "candidates": [norm_name] if len(norm_name) >= 4 else [],
        "rarity_weight": 0.60 if len(norm_name) >= 4 else 0.0,
    }


def resolve_default_memory_dir() -> Path:
    """Resolve external per-user memory directory without hardcoding private paths."""
    env_override = os.environ.get("ECO_DISCOVERY_MEMORY_DIR", "").strip()
    if env_override:
        return Path(env_override).expanduser().resolve()
    return (Path.home() / ".ecology_discovery_promax" / "_LONG_TERM_MEMORY").resolve()


def build_dataset_memory_profile(
    variables: list[dict[str, Any]],
    *,
    row_count: int | None = None,
    unit_ids: list[str] | None = None,
    design_tags: list[str] | None = None,
    independent_unit_type: str | None = None,
    n_independent_units: int | None = None,
    temporal_periods: int | None = None,
    temporal_span: str | None = None,
    spatial_grain: str | None = None,
    structural_signatures: list[str] | None = None,
) -> dict[str, Any]:
    """Top-level helper building a unit-checked dataset profile for Phase 0 memory matching."""
    inferred_unit_type = independent_unit_type
    inferred_n_units = n_independent_units
    if inferred_n_units is None or not inferred_unit_type:
        unit_candidates = (
            ("watershed", ("watershed_id", "watershed")),
            ("catchment", ("catchment_id", "catchment")),
            ("site", ("site_id", "site", "站点")),
            ("station", ("station_id", "station")),
            ("block", ("block_id", "block", "区组")),
            ("plot", ("plot_id", "plot", "样地")),
            ("mesocosm", ("mesocosm_id", "mesocosm")),
            ("transect", ("transect_id", "transect")),
        )
        for canonical_unit, col_names in unit_candidates:
            hit = next(
                (
                    v
                    for v in variables
                    if _normalize_token(str(v.get("name") or v.get("column") or "")) in col_names
                ),
                None,
            )
            if hit is not None:
                if not inferred_unit_type:
                    inferred_unit_type = canonical_unit
                if inferred_n_units is None and hit.get("effective_distinct_levels") is not None:
                    inferred_n_units = int(hit["effective_distinct_levels"])
                break

    prof = LongTermMemory.build_dataset_concept_profile(
        variables,
        design_tags=design_tags,
        independent_unit_type=inferred_unit_type,
        n_independent_units=inferred_n_units,
        temporal_periods=temporal_periods,
        temporal_span=temporal_span,
        spatial_grain=spatial_grain,
        structural_signatures=structural_signatures,
    )
    prof["row_count"] = row_count
    prof["unit_ids"] = list(unit_ids or [])
    return prof


class _MemoryFileLock:
    """Non-inheritable OS file lock protecting concurrent memory ID allocation and table writes."""

    def __init__(self, memory_dir: Path) -> None:
        self.memory_dir = Path(memory_dir)
        self.lock_path = self.memory_dir / ".memory.lock"
        self._fh: Any = None

    def __enter__(self) -> _MemoryFileLock:
        self.memory_dir.mkdir(parents=True, exist_ok=True)
        fh = self.lock_path.open("a+b")
        os.set_inheritable(fh.fileno(), False)
        if os.name == "nt":
            import msvcrt

            fh.seek(0)
            msvcrt.locking(fh.fileno(), msvcrt.LK_LOCK, 1)
        else:
            import fcntl

            fcntl.flock(fh.fileno(), fcntl.LOCK_EX)
        self._fh = fh
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        if self._fh is None:
            return
        try:
            if os.name == "nt":
                import msvcrt

                self._fh.seek(0)
                msvcrt.locking(self._fh.fileno(), msvcrt.LK_UNLCK, 1)
            else:
                import fcntl

                fcntl.flock(self._fh.fileno(), fcntl.LOCK_UN)
        except OSError:
            pass
        finally:
            self._fh.close()
            self._fh = None


class LongTermMemory:
    """Opt-in external 9-table JSONL + Excel-resilient CSV Long-Term Research Memory."""

    def __init__(
        self,
        memory_dir: Path | str | None = None,
        *,
        data_dir: Path | str | None = None,
        enabled: bool | None = None,
    ) -> None:
        self.memory_dir = (
            Path(memory_dir).expanduser().resolve()
            if memory_dir is not None
            else resolve_default_memory_dir()
        )
        if data_dir is not None:
            resolved_data = Path(data_dir).expanduser().resolve()
            if self.memory_dir == resolved_data or resolved_data in self.memory_dir.parents:
                raise OrchestrationError(
                    "Long-Term Memory directory must be outside raw data_dir to prevent contamination."
                )
        self.view_sync_pending: list[str] = []
        self._explicit_enabled = enabled
        if enabled is True:
            self.enable()

    @property
    def index_path(self) -> Path:
        return self.memory_dir / "index.json"

    def is_enabled(self) -> bool:
        if self._explicit_enabled is False:
            return False
        if self.index_path.is_file():
            try:
                idx = json.loads(self.index_path.read_text(encoding="utf-8"))
                return bool(idx.get("enabled", False))
            except Exception:  # noqa: BLE001
                return False
        return bool(self._explicit_enabled)

    def enable(self) -> dict[str, Any]:
        """Explicitly opt in and initialize the 9-table external memory store."""
        self.memory_dir.mkdir(parents=True, exist_ok=True)
        gitignore = self.memory_dir / ".gitignore"
        if not gitignore.exists():
            gitignore.write_text("*\n", encoding="utf-8")
        now = utc_now_iso()
        existing = self._load_index_raw()
        existing.update(
            {
                "schema_version": SKILL_VERSION,
                "enabled": True,
                "tables": list(MEMORY_TABLES_9),
                "updated_utc": now,
                "created_utc": existing.get("created_utc", now),
                "next_seq": int(existing.get("next_seq", 1)),
                "view_sync_pending": sorted(set(existing.get("view_sync_pending", []))),
            }
        )
        self._atomic_write_json(self.index_path, existing)
        self._explicit_enabled = True
        for tbl in MEMORY_TABLES_9:
            jpath = self.memory_dir / f"{tbl}.jsonl"
            if not jpath.exists():
                jpath.write_text("", encoding="utf-8")
            self._refresh_csv_view(tbl)
        return existing

    def disable(self) -> dict[str, Any]:
        """Disable memory lookups and writes without deleting existing records."""
        self._explicit_enabled = False
        if self.index_path.is_file():
            idx = self._load_index_raw()
            idx["enabled"] = False
            idx["updated_utc"] = utc_now_iso()
            self._atomic_write_json(self.index_path, idx)
            return idx
        return {"schema_version": SKILL_VERSION, "enabled": False, "memory_dir_exists": False}

    def _load_index_raw(self) -> dict[str, Any]:
        if not self.index_path.is_file():
            return {}
        try:
            data = json.loads(self.index_path.read_text(encoding="utf-8"))
            return data if isinstance(data, dict) else {}
        except Exception:  # noqa: BLE001
            return {}

    def _atomic_write_json(self, path: Path, payload: dict[str, Any]) -> None:
        path.parent.mkdir(parents=True, exist_ok=True)
        raw = (json.dumps(payload, ensure_ascii=False, indent=2, sort_keys=True) + "\n").encode("utf-8")
        fd, tmp_name = tempfile.mkstemp(prefix=f".{path.name}.", suffix=".tmp", dir=str(path.parent))
        tmp_path = Path(tmp_name)
        try:
            with os.fdopen(fd, "wb") as handle:
                handle.write(raw)
                handle.flush()
                os.fsync(handle.fileno())
            os.replace(tmp_path, path)
        finally:
            if tmp_path.exists():
                try:
                    tmp_path.unlink()
                except OSError:
                    pass

    def _allocate_record_id(self) -> str:
        idx = self._load_index_raw()
        seq = int(idx.get("next_seq", 1))
        idx["next_seq"] = seq + 1
        idx["updated_utc"] = utc_now_iso()
        self._atomic_write_json(self.index_path, idx)
        return f"MEM-{seq:04d}"

    def append_record(self, table_name: str, record: dict[str, Any]) -> dict[str, Any]:
        """Validate and append a record to one of the 9 authoritative .jsonl tables."""
        if table_name not in MEMORY_TABLES_9:
            raise ValueError(f"Unknown memory table '{table_name}'. Must be one of {MEMORY_TABLES_9}.")
        if not self.is_enabled():
            raise OrchestrationError("Long-Term Memory is disabled. Call enable() before writing records.")

        rec = dict(record)
        if "raw_rows" in rec or "raw_data" in rec:
            raise SearchPrivacyError("Long-Term Memory forbids storing raw unpublished data rows.")

        serialized_check = json.dumps(rec, ensure_ascii=False)
        leaks = scan_text_for_privacy_leaks(serialized_check)
        if leaks:
            raise SearchPrivacyError(f"Privacy leak blocked in memory record: {leaks[0]}")

        if table_name == "cross_project_connections":
            link_type = str(rec.get("link_type", "")).strip()
            if link_type not in PORTFOLIO_LINK_TYPES_3:
                raise ValueError(
                    f"Invalid Entry F link_type '{link_type}'. Expected one of {PORTFOLIO_LINK_TYPES_3}."
                )
            if not str(rec.get("differences_in_construct_scale_design", "")).strip():
                rec["differences_in_construct_scale_design"] = (
                    "Unspecified construct/scale/design differences; verify before cross-project transfer."
                )

        if table_name == "personal_decisions":
            rec.setdefault("record_nature", "PI_PREFERENCE_OR_CONSTRAINT_NOT_EVIDENCE")

        if table_name == "rejected_hypotheses":
            scope = rec.get("scope_limits")
            if not isinstance(scope, dict):
                scope = {}
            for key in ("taxon", "biome", "scale", "estimand"):
                scope.setdefault(key, "unspecified")
            rec["scope_limits"] = scope

        with _MemoryFileLock(self.memory_dir):
            rec.setdefault("record_id", self._allocate_record_id())
            rec["category"] = table_name
            rec.setdefault("confidentiality", "PRIVATE")
            if rec["confidentiality"] not in {"PRIVATE", "PROJECT_ONLY", "SHAREABLE_ABSTRACT"}:
                raise ValueError(f"Invalid confidentiality level: {rec['confidentiality']}")
            rec.setdefault("supersedes", None)
            rec.setdefault("recorded_utc", utc_now_iso())

            jpath = self.memory_dir / f"{table_name}.jsonl"
            line = (json.dumps(rec, ensure_ascii=False, sort_keys=True) + "\n").encode("utf-8")
            with open(jpath, "ab") as handle:
                handle.write(line)
                handle.flush()
                os.fsync(handle.fileno())

            self._refresh_csv_view(table_name)
        return rec

    def read_raw_table(self, table_name: str) -> list[dict[str, Any]]:
        if table_name not in MEMORY_TABLES_9:
            raise ValueError(f"Unknown memory table '{table_name}'.")
        jpath = self.memory_dir / f"{table_name}.jsonl"
        if not jpath.is_file():
            return []
        rows: list[dict[str, Any]] = []
        for raw_line in jpath.read_text(encoding="utf-8", errors="replace").splitlines():
            stripped = raw_line.strip()
            if not stripped:
                continue
            try:
                obj = json.loads(stripped)
                if isinstance(obj, dict):
                    rows.append(obj)
            except json.JSONDecodeError:
                continue
        return rows

    def active_records(
        self,
        table_name: str,
        *,
        current_project_id: str | None = None,
    ) -> list[dict[str, Any]]:
        """Return non-superseded records while enforcing PROJECT_ONLY isolation."""
        all_rows = self.read_raw_table(table_name)
        superseded_ids = {
            str(r["supersedes"])
            for r in all_rows
            if r.get("supersedes") is not None and str(r.get("supersedes")).strip()
        }
        visible: list[dict[str, Any]] = []
        for row in all_rows:
            if row.get("is_tombstone") is True:
                continue
            rid = str(row.get("record_id", ""))
            if rid in superseded_ids:
                continue
            if row.get("confidentiality") == "PROJECT_ONLY":
                owner_proj = row.get("project_id") or row.get("project_a")
                if not current_project_id or owner_proj != current_project_id:
                    continue
            visible.append(row)
        return visible

    def _all_non_superseded_raw(self, table_name: str) -> list[dict[str, Any]]:
        """Return all non-superseded rows INCLUDING PROJECT_ONLY for anonymized reuse checks."""
        all_rows = self.read_raw_table(table_name)
        superseded_ids = {
            str(r["supersedes"])
            for r in all_rows
            if r.get("supersedes") is not None and str(r.get("supersedes")).strip()
        }
        return [
            row
            for row in all_rows
            if row.get("is_tombstone") is not True and str(row.get("record_id", "")) not in superseded_ids
        ]

    def has_project_asset(self, project_id: str) -> bool:
        """Check whether a non-superseded research_assets entry already exists for project_id (R2-P2-3)."""
        pid = str(project_id or "").strip()
        if not pid:
            return False
        return any(str(r.get("project_id") or "") == pid for r in self._all_non_superseded_raw("research_assets"))

    def purge(self, record_id: str) -> dict[str, Any]:
        """Physically delete an exact record ID without resurrecting superseded ancestors (D45, R2-P1-7)."""
        target_id = str(record_id or "").strip()
        if not target_id:
            raise ValueError("record_id must be non-empty for memory purge.")
        removed_count = 0
        tables_touched: list[str] = []
        if not self.memory_dir.is_dir():
            return {"purged_id": target_id, "removed_count": 0, "tables_touched": []}

        with _MemoryFileLock(self.memory_dir):
            for tbl in MEMORY_TABLES_9:
                jpath = self.memory_dir / f"{tbl}.jsonl"
                csv_path = self.memory_dir / f"{tbl}.csv"
                if jpath.is_file():
                    existing = self.read_raw_table(tbl)
                    kept: list[dict[str, Any]] = []
                    modified_links = False
                    for r in existing:
                        if str(r.get("record_id", "")) == target_id:
                            removed_count += 1
                            old_sup = str(r.get("supersedes") or "").strip()
                            if old_sup:
                                # Preserve content-free tombstone so purging a newer revision never resurrects old_sup
                                kept.append(
                                    {
                                        "record_id": f"TOMB-{uuid.uuid4().hex[:8]}",
                                        "is_tombstone": True,
                                        "supersedes": old_sup,
                                        "recorded_utc": utc_now_iso(),
                                    }
                                )
                            continue
                        row_copy = dict(r)
                        if str(row_copy.get("supersedes") or "") == target_id:
                            row_copy["supersedes"] = None
                            modified_links = True
                        kept.append(row_copy)

                    if len(kept) < len(existing) or modified_links or any(
                        str(x.get("record_id", "")).startswith("TOMB-") and x not in existing for x in kept
                    ):
                        if tbl not in tables_touched:
                            tables_touched.append(tbl)
                        payload = "".join(json.dumps(r, ensure_ascii=False, sort_keys=True) + "\n" for r in kept)
                        fd, tmp_name = tempfile.mkstemp(prefix=f".{tbl}.", suffix=".tmp", dir=str(self.memory_dir))
                        tmp_path = Path(tmp_name)
                        try:
                            with os.fdopen(fd, "wb") as handle:
                                handle.write(payload.encode("utf-8"))
                                handle.flush()
                                os.fsync(handle.fileno())
                            os.replace(tmp_path, jpath)
                        finally:
                            if tmp_path.exists():
                                try:
                                    tmp_path.unlink()
                                except OSError:
                                    pass

                # Always refresh and verify every existing CSV view on purge (including retries after Excel unlock)
                if jpath.is_file() or csv_path.is_file():
                    had_target_in_csv = csv_path.is_file() and (
                        target_id in csv_path.read_text(encoding="utf-8", errors="replace")
                    )
                    csv_refreshed = self._refresh_csv_view(tbl) if jpath.is_file() else True
                    if had_target_in_csv and tbl not in tables_touched:
                        tables_touched.append(tbl)
                    if csv_path.is_file():
                        csv_txt = csv_path.read_text(encoding="utf-8", errors="replace")
                        if not csv_refreshed or target_id in csv_txt:
                            raise OrchestrationError(
                                f"Purged '{target_id}' from {tbl}.jsonl, but {tbl}.csv is locked and still holds stale text; close {tbl}.csv and retry purge."
                            )

        return {
            "purged_id": target_id,
            "removed_count": removed_count,
            "tables_touched": tables_touched,
        }

    def _refresh_csv_view(self, table_name: str) -> bool:
        """Regenerate Excel-friendly .csv view; log VIEW_SYNC_PENDING on PermissionError (D22/D45)."""
        cols = TABLE_CSV_COLUMNS[table_name]
        records = [r for r in self.read_raw_table(table_name) if r.get("is_tombstone") is not True]
        csv_path = self.memory_dir / f"{table_name}.csv"
        buf_path: Path | None = None
        try:
            fd, tmp_name = tempfile.mkstemp(
                prefix=f".{table_name}_view.",
                suffix=".tmp",
                dir=str(self.memory_dir),
            )
            buf_path = Path(tmp_name)
            with os.fdopen(fd, "w", encoding="utf-8-sig", newline="") as handle:
                writer = csv.DictWriter(handle, fieldnames=cols, extrasaction="ignore")
                writer.writeheader()
                for rec in records:
                    flat = self._flatten_for_csv(table_name, rec)
                    writer.writerow(flat)
                handle.flush()
                os.fsync(handle.fileno())
            os.replace(buf_path, csv_path)
            if csv_path.name in self.view_sync_pending:
                self.view_sync_pending.remove(csv_path.name)
            self._update_index_pending_views(csv_path.name, pending=False)
            return True
        except (PermissionError, OSError):
            if csv_path.name not in self.view_sync_pending:
                self.view_sync_pending.append(csv_path.name)
            self._update_index_pending_views(csv_path.name, pending=True)
            return False
        finally:
            if buf_path is not None and buf_path.exists():
                try:
                    buf_path.unlink()
                except OSError:
                    pass

    def _update_index_pending_views(self, view_name: str, *, pending: bool) -> None:
        if not self.index_path.is_file():
            return
        idx = self._load_index_raw()
        cur = set(idx.get("view_sync_pending", []))
        if pending:
            cur.add(view_name)
        else:
            cur.discard(view_name)
        idx["view_sync_pending"] = sorted(cur)
        try:
            self._atomic_write_json(self.index_path, idx)
        except OSError:
            pass

    def _flatten_for_csv(self, table_name: str, rec: dict[str, Any]) -> dict[str, Any]:
        out: dict[str, Any] = {}
        for col in TABLE_CSV_COLUMNS[table_name]:
            if col.endswith("_json"):
                base_key = col[: -len("_json")]
                out[col] = json.dumps(rec.get(base_key, {}), ensure_ascii=False, sort_keys=True)
            elif isinstance(rec.get(col), (list, dict)):
                out[col] = json.dumps(rec.get(col), ensure_ascii=False, sort_keys=True)
            else:
                out[col] = rec.get(col, "")
        return out

    def inspect_summary(self, *, current_project_id: str | None = None) -> dict[str, Any]:
        """Return structured summary of memory status and per-table active record counts."""
        enabled = self.is_enabled()
        counts: dict[str, int] = {}
        if self.memory_dir.is_dir():
            for tbl in MEMORY_TABLES_9:
                counts[tbl] = len(self.active_records(tbl, current_project_id=current_project_id))
        else:
            counts = {tbl: 0 for tbl in MEMORY_TABLES_9}
        return {
            "enabled": enabled,
            "memory_dir_configured": self.memory_dir.is_dir(),
            "table_counts": counts,
            "view_sync_pending": list(self.view_sync_pending),
        }

    # --- Dataset Concept Extraction, Reuse Detection & All-Mandatory Matching (D46, D47) ---

    @staticmethod
    def build_dataset_concept_profile(
        variables: list[dict[str, Any]],
        *,
        design_tags: list[str] | None = None,
        independent_unit_type: str | None = None,
        n_independent_units: int | None = None,
        temporal_periods: int | None = None,
        temporal_span: str | None = None,
        spatial_grain: str | None = None,
        structural_signatures: list[str] | None = None,
    ) -> dict[str, Any]:
        """Convert a dataset's variable dictionary and sampling design into unit-checked tags."""
        resolved_concepts: dict[str, dict[str, Any]] = {}
        ambiguous_variables: list[dict[str, Any]] = []
        unit_mismatches: list[dict[str, Any]] = []

        for var in variables:
            vname = str(var.get("name") or var.get("column") or "").strip()
            vunit = var.get("unit") or var.get("units")
            vdesc = var.get("description") or var.get("construct")
            if not vname:
                continue
            norm = normalize_variable_with_unit(vname, str(vunit) if vunit is not None else None, vdesc)
            if norm["resolved_concept"] is not None:
                resolved_concepts[norm["resolved_concept"]] = norm
            elif norm["status"] == "UNIT_MISMATCH":
                unit_mismatches.append(norm)
            else:
                ambiguous_variables.append(norm)

        return {
            "resolved_concepts": resolved_concepts,
            "ambiguous_variables": ambiguous_variables,
            "unit_mismatches": unit_mismatches,
            "design_tags": {_normalize_token(t) for t in (design_tags or []) if str(t).strip()},
            "independent_unit_type": _normalize_token(independent_unit_type or ""),
            "n_independent_units": n_independent_units,
            "temporal_periods": temporal_periods,
            "temporal_span": str(temporal_span or "").strip(),
            "spatial_grain": _normalize_token(spatial_grain or ""),
            "structural_signatures": {_normalize_token(s) for s in (structural_signatures or []) if str(s).strip()},
        }

    def check_dataset_independence(
        self,
        asset_fingerprint: dict[str, Any],
        *,
        current_project_id: str | None = None,
    ) -> dict[str, Any]:
        """Detect exact hash matches or fuzzy re-exports and inherit prior looks (D47)."""
        if not self.is_enabled():
            return {
                "independent": True,
                "status": "INDEPENDENT",
                "match_kind": "NONE",
                "matched_project_ids": [],
                "inherited_looks": 0,
                "warnings": [],
            }

        cur_hashes: set[str] = set()
        if asset_fingerprint.get("manifest_sha256"):
            cur_hashes.add(str(asset_fingerprint["manifest_sha256"]))
        for fh in asset_fingerprint.get("file_hashes", []) or []:
            if fh:
                cur_hashes.add(str(fh))
        for finfo in (asset_fingerprint.get("files") or {}).values() if isinstance(asset_fingerprint.get("files"), dict) else []:
            if isinstance(finfo, dict) and finfo.get("sha256"):
                cur_hashes.add(str(finfo["sha256"]))

        cur_rows = int(asset_fingerprint.get("row_count", 0) or 0)
        cur_units = {str(u).strip() for u in (asset_fingerprint.get("unit_ids") or []) if str(u).strip()}
        cur_concepts = {
            _normalize_token(c)
            for c in (asset_fingerprint.get("resolved_concepts") or asset_fingerprint.get("columns") or [])
            if str(c).strip()
        }
        cur_span = str(asset_fingerprint.get("temporal_span", "")).strip()

        matched_projects: set[str] = set()
        match_kinds: set[str] = set()
        inherited_looks = 0
        warnings: list[str] = []

        for asset in self._all_non_superseded_raw("research_assets"):
            raw_pid = str(asset.get("project_id", ""))
            if current_project_id and raw_pid == current_project_id:
                continue
            is_hidden_proj = (
                asset.get("confidentiality") == "PROJECT_ONLY"
                and (not current_project_id or raw_pid != current_project_id)
            )
            pid = "REDACTED_PROJECT_ONLY_ASSET" if is_hidden_proj else (raw_pid or "unknown_prior_project")
            rec_label = "REDACTED_MEMORY_ASSET" if is_hidden_proj else str(asset.get("record_id"))
            prev_hashes: set[str] = set()
            if asset.get("manifest_sha256"):
                prev_hashes.add(str(asset["manifest_sha256"]))
            for h in asset.get("file_hashes", []) or []:
                if h:
                    prev_hashes.add(str(h))
            for h in asset.get("looked_fingerprints", []) or []:
                if h:
                    prev_hashes.add(str(h))

            if cur_hashes and (cur_hashes & prev_hashes):
                matched_projects.add(pid)
                match_kinds.add("EXACT_FINGERPRINT")
                inherited_looks = max(inherited_looks, int(asset.get("looks_taken", 1) or 1))
                warnings.append(
                    f"Exact file/manifest hash matches prior memory asset {rec_label} ({pid})."
                )
                continue

            # Fuzzy re-export check: row count + unit ID overlap or concept + period overlap
            prev_rows = int(asset.get("row_count", 0) or 0)
            prev_units = {str(u).strip() for u in (asset.get("unit_ids") or []) if str(u).strip()}
            prev_concepts = {
                _normalize_token(c)
                for c in (asset.get("resolved_concepts") or asset.get("columns") or [])
                if str(c).strip()
            }
            prev_span = str(asset.get("temporal_span", "")).strip()

            rows_close = (
                cur_rows > 0
                and prev_rows > 0
                and (abs(cur_rows - prev_rows) / max(cur_rows, prev_rows) <= 0.05)
            )
            unit_jacc = (
                len(cur_units & prev_units) / len(cur_units | prev_units)
                if (cur_units and prev_units)
                else 0.0
            )
            concept_jacc = (
                len(cur_concepts & prev_concepts) / len(cur_concepts | prev_concepts)
                if (cur_concepts and prev_concepts)
                else 0.0
            )
            span_same = bool(cur_span and prev_span and cur_span == prev_span)

            if (rows_close and unit_jacc >= 0.70) or (rows_close and concept_jacc >= 0.75 and (span_same or unit_jacc >= 0.40)) or (unit_jacc >= 0.85 and concept_jacc >= 0.75):
                matched_projects.add(pid)
                match_kinds.add("FUZZY_REEXPORT")
                inherited_looks = max(inherited_looks, int(asset.get("looks_taken", 1) or 1))
                warnings.append(
                    f"Fuzzy row/ID/concept overlap suggests re-exported dataset from {rec_label} ({pid})."
                )

        # Also inspect looked_fingerprints stored on scientific_questions (including anonymized PROJECT_ONLY check)
        for qrec in self._all_non_superseded_raw("scientific_questions"):
            raw_pid = str(qrec.get("project_id", ""))
            if current_project_id and raw_pid == current_project_id:
                continue
            is_hidden_q = (
                qrec.get("confidentiality") == "PROJECT_ONLY"
                and (not current_project_id or raw_pid != current_project_id)
            )
            pid = "REDACTED_PROJECT_ONLY_ASSET" if is_hidden_q else (raw_pid or "unknown_prior_project")
            q_label = "REDACTED_MEMORY_QUESTION" if is_hidden_q else str(qrec.get("record_id"))
            q_hashes = {str(h) for h in (qrec.get("looked_fingerprints") or []) if h}
            if cur_hashes and (cur_hashes & q_hashes):
                matched_projects.add(pid)
                match_kinds.add("EXACT_FINGERPRINT")
                inherited_looks = max(inherited_looks, int(qrec.get("looks_taken", 1) or 1))
                warnings.append(
                    f"Dataset hash appears in looked_fingerprints of memory question {q_label}."
                )

        if matched_projects:
            kind = "EXACT_FINGERPRINT" if "EXACT_FINGERPRINT" in match_kinds else "FUZZY_REEXPORT"
            return {
                "independent": False,
                "status": "NOT_INDEPENDENT",
                "match_kind": kind,
                "matched_project_ids": sorted(matched_projects),
                "inherited_looks": max(1, inherited_looks),
                "warnings": warnings,
            }

        return {
            "independent": True,
            "status": "INDEPENDENT",
            "match_kind": "NONE",
            "matched_project_ids": [],
            "inherited_looks": 0,
            "warnings": [],
        }

    def match_dataset_against_memory(
        self,
        dataset_profile: dict[str, Any],
        *,
        asset_fingerprint: dict[str, Any] | None = None,
        current_project_id: str | None = None,
    ) -> dict[str, Any]:
        """Evaluate all-mandatory unit-checked requirements across held questions, gaps, anomalies, and traps."""
        if not self.is_enabled():
            return {
                "enabled": False,
                "independence_check": {
                    "independent": True,
                    "status": "INDEPENDENT",
                    "match_kind": "NONE",
                    "matched_project_ids": [],
                    "inherited_looks": 0,
                    "warnings": [],
                },
                "question_matches": [],
                "anomaly_matches": [],
                "trap_advisories": [],
            }

        indep = self.check_dataset_independence(
            asset_fingerprint or {},
            current_project_id=current_project_id,
        )

        q_matches: list[dict[str, Any]] = []
        for tbl in ("scientific_questions", "data_gaps", "research_opportunities"):
            for rec in self.active_records(tbl, current_project_id=current_project_id):
                if tbl == "scientific_questions" and rec.get("status") not in {None, "HOLD", "OPEN"}:
                    continue
                ev = self._evaluate_requires(rec.get("requires") or {}, dataset_profile)
                if ev["verdict"] != "NOT_MATCHED":
                    q_matches.append(
                        {
                            "record_id": rec.get("record_id"),
                            "table": tbl,
                            "project_id": rec.get("project_id"),
                            "confidentiality": rec.get("confidentiality", "PRIVATE"),
                            "statement": rec.get("statement") or rec.get("missing_construct") or rec.get("core_tension", ""),
                            "verdict": ev["verdict"],
                            "satisfied": ev["satisfied"],
                            "missing": ev["missing"],
                            "uncertain": ev["uncertain"],
                            "rarity_score": ev["rarity_score"],
                            "dataset_independence": indep["status"],
                        }
                    )

        q_matches.sort(
            key=lambda item: (
                0 if item["verdict"] == "MEETS_LISTED_REQUIREMENTS" else 1,
                -float(item["rarity_score"]),
                str(item["record_id"]),
            )
        )

        anomaly_matches: list[dict[str, Any]] = []
        for rec in self.active_records("unresolved_anomalies", current_project_id=current_project_id):
            ev = self._evaluate_requires(rec.get("requires") or {}, dataset_profile)
            if ev["verdict"] != "NOT_MATCHED":
                anomaly_matches.append(
                    {
                        "record_id": rec.get("record_id"),
                        "project_id": rec.get("project_id"),
                        "observed_departure": rec.get("observed_departure", ""),
                        "verdict": ev["verdict"],
                        "satisfied": ev["satisfied"],
                        "missing": ev["missing"],
                        "uncertain": ev["uncertain"],
                        "rarity_score": ev["rarity_score"],
                    }
                )

        trap_advisories: list[dict[str, Any]] = []
        ds_sigs: set[str] = set(dataset_profile.get("structural_signatures") or set())
        ds_concepts: dict[str, dict[str, Any]] = dataset_profile.get("resolved_concepts") or {}
        for rec in self.active_records("rejected_hypotheses", current_project_id=current_project_id):
            trap_sig = _normalize_token(rec.get("structural_trap_signature", ""))
            req = rec.get("requires") or {}
            req_ev = self._evaluate_requires(req, dataset_profile) if req else {"verdict": "NOT_MATCHED", "satisfied": []}
            sig_hit = bool(trap_sig and (trap_sig in ds_sigs or trap_sig in ds_concepts))
            if sig_hit or req_ev["verdict"] == "MEETS_LISTED_REQUIREMENTS":
                scope = rec.get("scope_limits") or {}
                trap_advisories.append(
                    {
                        "record_id": rec.get("record_id"),
                        "project_id": rec.get("project_id"),
                        "advisory_kind": "CHECK_STRUCTURAL_TRAP",
                        "advisory_note": (
                            "Check whether this historical structural trap applies in the current scope "
                            "(not an automatic dead end across different taxa, scales, or designs)."
                        ),
                        "hypothesis": rec.get("hypothesis", ""),
                        "rejection_cause": rec.get("rejection_cause", ""),
                        "reopen_condition": rec.get("reopen_condition", ""),
                        "scope_limits": scope,
                    }
                )

        return {
            "enabled": True,
            "independence_check": indep,
            "question_matches": q_matches,
            "anomaly_matches": anomaly_matches,
            "trap_advisories": trap_advisories,
        }

    def _evaluate_requires(
        self,
        requires: dict[str, Any],
        dataset_profile: dict[str, Any],
    ) -> dict[str, Any]:
        """Evaluate every mandatory requirement item; 1 partial variable match is NEVER full match."""
        if not isinstance(requires, dict) or not requires:
            return {
                "verdict": "NOT_MATCHED",
                "satisfied": [],
                "missing": ["unspecified_requirements"],
                "uncertain": [],
                "rarity_score": 0.0,
            }

        resolved_map: dict[str, dict[str, Any]] = dataset_profile.get("resolved_concepts") or {}
        ambiguous_list: list[dict[str, Any]] = dataset_profile.get("ambiguous_variables") or []
        mismatch_list: list[dict[str, Any]] = dataset_profile.get("unit_mismatches") or []
        design_tags: set[str] = set(dataset_profile.get("design_tags") or set())
        ds_unit_type = str(dataset_profile.get("independent_unit_type") or "")
        ds_n_units = dataset_profile.get("n_independent_units")
        ds_periods = dataset_profile.get("temporal_periods")
        ds_spatial = str(dataset_profile.get("spatial_grain") or "")

        satisfied: list[str] = []
        missing: list[str] = []
        uncertain: list[str] = []
        rarity_score = 0.0

        # 1. Required constructs / variables (with strict unit checking)
        req_vars = list(requires.get("constructs") or []) + list(requires.get("variables") or [])
        for item in req_vars:
            if isinstance(item, dict):
                raw_target = str(item.get("concept") or item.get("name") or "").strip()
                req_unit = item.get("unit")
            else:
                raw_target = str(item).strip()
                req_unit = None
            if not raw_target:
                continue

            target_norm = normalize_variable_with_unit(raw_target, req_unit)
            target_concept = target_norm["resolved_concept"] or _normalize_token(raw_target)
            req_unit_fams = classify_unit_families(req_unit) if req_unit else set()

            if target_concept in resolved_map:
                ds_entry = resolved_map[target_concept]
                ds_fams = set(ds_entry.get("unit_families") or [])
                unit_verified = bool(ds_entry.get("unit_verified", bool(ds_fams)))
                if req_unit_fams and not unit_verified:
                    uncertain.append(f"variable:{target_concept}(unit_missing_unverified)")
                elif req_unit_fams and ds_fams and not (req_unit_fams & ds_fams):
                    missing.append(f"variable:{target_concept}(unit_mismatch)")
                else:
                    satisfied.append(f"variable:{target_concept}")
                    rarity_score += float(ds_entry.get("rarity_weight", 0.7))
            elif any(target_concept in (amb.get("candidates") or []) for amb in ambiguous_list):
                uncertain.append(f"variable:{target_concept}(unit_unverified_ambiguous)")
            elif any(target_concept in (mm.get("candidates") or []) for mm in mismatch_list):
                missing.append(f"variable:{target_concept}(incompatible_unit)")
            else:
                missing.append(f"variable:{target_concept}")

        # 2. Required design features
        for d_req in requires.get("design") or []:
            d_tok = _normalize_token(d_req)
            if not d_tok:
                continue
            if d_tok in design_tags or d_tok == ds_unit_type:
                satisfied.append(f"design:{d_tok}")
                rarity_score += 0.6
            else:
                missing.append(f"design:{d_tok}")

        # 3. Independent unit type
        req_unit_type = _normalize_token(requires.get("independent_unit_type", ""))
        if req_unit_type:
            if not ds_unit_type:
                uncertain.append(f"independent_unit_type:{req_unit_type}")
            elif ds_unit_type == req_unit_type or req_unit_type in design_tags:
                satisfied.append(f"independent_unit_type:{req_unit_type}")
                rarity_score += 0.4
            else:
                missing.append(f"independent_unit_type:{req_unit_type}")

        # 4. Minimum independent units
        min_units = requires.get("min_independent_units")
        if min_units is not None:
            req_n = int(min_units)
            if ds_n_units is None:
                uncertain.append(f"min_independent_units>={req_n}")
            elif int(ds_n_units) >= req_n:
                satisfied.append(f"min_independent_units>={req_n}")
                rarity_score += 0.3
            else:
                missing.append(f"min_independent_units>={req_n}(found:{ds_n_units})")

        # 5. Temporal requirements
        temporal_req = requires.get("temporal")
        if isinstance(temporal_req, dict) and temporal_req.get("min_periods") is not None:
            min_p = int(temporal_req["min_periods"])
            if ds_periods is None:
                uncertain.append(f"temporal_min_periods>={min_p}")
            elif int(ds_periods) >= min_p:
                satisfied.append(f"temporal_min_periods>={min_p}")
                rarity_score += 0.3
            else:
                missing.append(f"temporal_min_periods>={min_p}(found:{ds_periods})")

        # 6. Spatial grain requirement
        req_spatial = _normalize_token(requires.get("spatial_grain", ""))
        if req_spatial:
            if not ds_spatial:
                uncertain.append(f"spatial_grain:{req_spatial}")
            elif ds_spatial == req_spatial:
                satisfied.append(f"spatial_grain:{req_spatial}")
                rarity_score += 0.3
            else:
                missing.append(f"spatial_grain:{req_spatial}")

        has_var_reqs = len(req_vars) > 0
        has_satisfied_var = any(s.startswith("variable:") for s in satisfied)

        if not satisfied or (has_var_reqs and not has_satisfied_var):
            verdict = "NOT_MATCHED"
        elif not missing and not uncertain:
            verdict = "MEETS_LISTED_REQUIREMENTS"
        else:
            verdict = "PARTIAL_MATCH"

        return {
            "verdict": verdict,
            "satisfied": satisfied,
            "missing": missing,
            "uncertain": uncertain,
            "rarity_score": round(rarity_score, 4),
        }

    def startup_scan_for_pi(
        self,
        dataset_profile: dict[str, Any],
        *,
        asset_fingerprint: dict[str, Any] | None = None,
        current_project_id: str | None = None,
        workspace_root: Path | None = None,
    ) -> dict[str, Any]:
        """Run Phase 0 PI-only memory scan; NEVER writes to FACTS_ONLY_BRIEF.md or Phase 2 packets (D46)."""
        scan = self.match_dataset_against_memory(
            dataset_profile,
            asset_fingerprint=asset_fingerprint,
            current_project_id=current_project_id,
        )
        lines: list[str] = [
            "# PI-Only Long-Term Research Memory Startup Report",
            "",
            "- **De-Anchoring Safeguard (`ENFORCED`, D46)**: This report is withheld from `FACTS_ONLY_BRIEF.md` and all Phase 2 independent discovery packets.",
        ]
        indep = scan["independence_check"]
        lines.append(
            f"- **Dataset Independence Check**: `{indep['status']}` (`match_kind={indep['match_kind']}`, `inherited_looks={indep['inherited_looks']}`)"
        )
        for warn in indep.get("warnings") or []:
            lines.append(f"  - Warning: {warn}")

        lines.append("")
        lines.append("## Held Questions & Data Gaps")
        if not scan["question_matches"]:
            lines.append("- None matched.")
        else:
            for m in scan["question_matches"][:10]:
                lines.append(
                    f"- **{m['record_id']}** (`{m['verdict']}`, `rarity={m['rarity_score']}`): {m['statement']} "
                    f"| satisfied={m['satisfied']} | missing={m['missing']} | uncertain={m['uncertain']}"
                )

        lines.append("")
        lines.append("## Historical Structural Trap Advisories (Scope-Bounded)")
        if not scan["trap_advisories"]:
            lines.append("- None triggered.")
        else:
            for trap in scan["trap_advisories"][:10]:
                lines.append(
                    f"- **{trap['record_id']}** (`{trap['advisory_kind']}`, scope={trap['scope_limits']}): "
                    f"{trap['hypothesis']} — {trap['advisory_note']}"
                )

        report_md = "\n".join(lines) + "\n"
        report_relpath: str | None = None
        if workspace_root is not None:
            internal_dir = Path(workspace_root) / "_internal"
            internal_dir.mkdir(parents=True, exist_ok=True)
            out_path = internal_dir / "memory_startup_pi_report.md"
            out_path.write_text(report_md, encoding="utf-8")
            report_relpath = "_internal/memory_startup_pi_report.md"

        scan["pi_report_markdown"] = report_md
        scan["pi_report_relpath"] = report_relpath
        return scan

    @staticmethod
    def verify_pre_freeze_packet_clean(packet_text: str, memory_records: list[dict[str, Any]] | None = None) -> bool:
        """Verify zero memory IDs or memory statements leaked into a pre-freeze Phase 2 packet (D46)."""
        if re.search(r"\bMEM-\d{4,}\b", packet_text):
            return False
        if "PI-Only Long-Term Research Memory" in packet_text or "source: MEMORY" in packet_text:
            return False
        for rec in memory_records or []:
            rid = str(rec.get("record_id", "")).strip()
            if rid and rid in packet_text:
                return False
            stmt = str(rec.get("statement", "")).strip()
            if len(stmt) >= 24 and stmt in packet_text:
                return False
        return True

    def release_post_freeze_candidates(
        self,
        frozen_proposals_state: dict[str, Any],
        scan_result: dict[str, Any],
    ) -> list[dict[str, Any]]:
        """Release matched memory questions into Phase 3 ONLY after Cycle 1 proposal freeze closes (D46)."""
        if not bool(frozen_proposals_state.get("cycle_1_closed")):
            raise FreezeGateViolationError(
                "Cannot release Long-Term Memory matches into Phase 3 before Phase 2 Cycle 1 freeze is closed."
            )
        released: list[dict[str, Any]] = []
        indep = scan_result.get("independence_check") or {}
        inherited_looks = int(indep.get("inherited_looks", 0) or 0)
        for idx, match in enumerate(scan_result.get("question_matches") or [], start=1):
            if match.get("verdict") not in {"MEETS_LISTED_REQUIREMENTS", "PARTIAL_MATCH"}:
                continue
            mem_id = str(match.get("record_id") or f"MEM-AUTO-{idx:02d}")
            released.append(
                {
                    "source_id": f"memory:{mem_id}",
                    "source": "MEMORY",
                    "memory_record_id": mem_id,
                    "confidentiality": str(match.get("confidentiality") or "PRIVATE"),
                    "statement": match.get("statement", ""),
                    "match_verdict": match.get("verdict"),
                    "missing_requirements": list(match.get("missing") or []),
                    "uncertain_requirements": list(match.get("uncertain") or []),
                    "origin": "POST-DATA",
                    "inherited_looks": inherited_looks,
                    "dataset_independence": indep.get("status", "INDEPENDENT"),
                    "priority_boost": 0,
                }
            )
        return released
