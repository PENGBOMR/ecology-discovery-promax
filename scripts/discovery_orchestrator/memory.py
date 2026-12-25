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
import io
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
from .safeguards import verify_freeze_gate
from .workspace import _canonicalize_unit_id, resolve_default_workspace

# Physically distinct canonical unit families with dimensionality & SI prefix separation (D47, E-P1-02).
UNIT_FAMILIES: dict[str, frozenset[str]] = {
    "temperature": frozenset(
        {
            "c",
            "degc",
            "deg_c",
            "deg c",
            "°c",
            "celsius",
            "k",
            "kelvin",
            "f",
            "degf",
            "°f",
        }
    ),
    "alkalinity_per_mass": frozenset(
        {
            "mmol kg-1",
            "umol kg-1",
            "µmol kg-1",
            "mmol/kg",
            "umol/kg",
            "µmol/kg",
            "meq kg-1",
            "ueq kg-1",
            "µeq kg-1",
            "meq/kg",
            "ueq/kg",
        }
    ),
    "alkalinity_per_volume": frozenset(
        {
            "meq l-1",
            "ueq l-1",
            "µeq l-1",
            "meq/l",
            "ueq/l",
            "µeq/l",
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
            "Mg m-3",
            "Mg/m3",
            "t m-3",
            "t/m3",
        }
    ),
    "concentration_mass_per_mass": frozenset(
        {
            "g kg-1",
            "g/kg",
            "mg kg-1",
            "mg/kg",
            "ug kg-1",
            "ug/kg",
            "µg kg-1",
            "µg/kg",
            "mg g-1",
            "mg/g",
        }
    ),
    "concentration_mass_per_volume": frozenset(
        {
            "g l-1",
            "g/l",
            "mg l-1",
            "mg/l",
            "ug l-1",
            "ug/l",
            "µg l-1",
            "µg/l",
            "g m-3",
            "g/m3",
            "mg m-3",
            "mg/m3",
        }
    ),
    "concentration_molar_per_mass": frozenset(
        {
            "mmol kg-1",
            "mmol/kg",
            "umol kg-1",
            "umol/kg",
            "µmol kg-1",
            "µmol/kg",
        }
    ),
    "concentration_molar_per_volume": frozenset(
        {
            "mmol l-1",
            "mmol/l",
            "umol l-1",
            "umol/l",
            "µmol l-1",
            "µmol/l",
            "mol m-3",
            "mol/m3",
            "mmol m-3",
            "mmol/m3",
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
    "photon_flux_density": frozenset(
        {
            "umol photons m-2 s-1",
            "umol photon m-2 s-1",
            "µmol photons m-2 s-1",
            "umol quanta m-2 s-1",
            "einstein m-2 d-1",
            "mol photons m-2 d-1",
        }
    ),
    "radiant_energy_flux": frozenset(
        {
            "w m-2",
            "w/m2",
            "mj m-2 d-1",
            "mj/m2/d",
            "j m-2 s-1",
        }
    ),
    "moisture_volumetric": frozenset(
        {
            "m3 m-3",
            "m3/m3",
            "cm3 cm-3",
            "cm3/cm3",
            "v/v",
            "vol%",
        }
    ),
    "moisture_gravimetric": frozenset(
        {
            "g g-1",
            "g/g",
            "kg kg-1",
            "kg/kg",
            "w/w",
        }
    ),
    "fraction_or_percent": frozenset(
        {
            "%",
            "pct",
            "percent",
            "proportion",
            "fraction",
        }
    ),
    "length_or_depth": frozenset({"mm", "cm", "m", "km"}),
    "water_discharge": frozenset({"m3 s-1", "m3/s", "l s-1", "l/s"}),
    "precipitation_or_runoff_rate": frozenset(
        {"mm d-1", "mm/d", "mm h-1", "mm/h", "mm yr-1", "mm/yr", "cm d-1", "cm/d"}
    ),
    "abundance_raw_count": frozenset({"count", "counts", "n", "individuals"}),
    "abundance_areal_density": frozenset({"ind m-2", "ind/m2", "stems ha-1", "stems/ha", "ind ha-1", "ind/ha"}),
    "abundance_gene_per_mass": frozenset({"copies g-1", "copies/g", "gene copies g-1"}),
    "mass_sub_gram": frozenset({"ug", "µg", "mg"}),
    "mass_gram_to_kilogram": frozenset({"g", "kg"}),
    "mass_megagram_ton": frozenset({"Mg", "t", "megagram", "megagrams"}),
    "areal_biomass_macro": frozenset(
        {"g m-2", "g/m2", "kg m-2", "kg/m2", "kg ha-1", "kg/ha", "Mg ha-1", "Mg/ha", "t ha-1", "t/ha"}
    ),
    "areal_biomass_production_rate": frozenset(
        {
            "g m-2 yr-1",
            "g/m2/yr",
            "g m-2 d-1",
            "g/m2/d",
            "kg ha-1 yr-1",
            "kg/ha/yr",
            "Mg ha-1 yr-1",
            "Mg/ha/yr",
            "Mg ha-1 d-1",
            "Mg/ha/d",
            "Mg m-2 yr-1",
            "Mg/m2/yr",
            "t ha-1 yr-1",
            "t/ha/yr",
        }
    ),
    "areal_mass_trace": frozenset({"mg m-2", "mg/m2", "ug m-2", "mg ha-1", "mg/ha"}),
    "radial_or_linear_growth_rate": frozenset({"mm yr-1", "mm/yr", "cm yr-1", "cm/yr", "m yr-1"}),
    "individual_mass_stock": frozenset({"g ind-1", "g/ind", "kg ind-1", "kg/ind", "mg ind-1", "mg/ind"}),
    "mass_growth_rate": frozenset(
        {"g d-1", "g/d", "g yr-1", "g/yr", "g ind-1 yr-1", "g/ind/yr", "g ind-1 d-1", "g/ind/d", "kg yr-1", "kg/yr"}
    ),
    "isotopic_delta_permil": frozenset({"permil", "‰", "delta"}),
    "radiocarbon_age": frozenset({"yr bp", "years bp", "ka bp"}),
    "radiocarbon_fraction_modern": frozenset({"fraction modern", "fm"}),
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
        "unit_families": {"alkalinity_per_mass", "alkalinity_per_volume"},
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
        "unit_families": {"moisture_volumetric", "moisture_gravimetric", "fraction_or_percent"},
        "rarity_weight": 0.45,
    },
    "precipitation": {
        "unambiguous": {"precipitation", "rainfall", "precip", "ppt_mm", "降水量", "降雨量"},
        "ambiguous": {"p", "ppt"},
        "unit_families": {"length_or_depth", "precipitation_or_runoff_rate"},
        "rarity_weight": 0.25,
    },
    "stream_discharge": {
        "unambiguous": {"stream_discharge", "river_discharge", "streamflow", "径流量"},
        "ambiguous": {"discharge", "flow", "q"},
        "unit_families": {"water_discharge"},
        "rarity_weight": 0.60,
    },
    "soil_organic_carbon": {
        "unambiguous": {"soil_organic_carbon", "soc", "soc_g_kg", "soc_pct", "有机碳", "土壤有机碳"},
        "ambiguous": {"oc"},
        "unit_families": {"concentration_mass_per_mass", "fraction_or_percent"},
        "rarity_weight": 0.85,
    },
    "dissolved_inorganic_nitrogen": {
        "unambiguous": {"dissolved_inorganic_nitrogen", "din", "总无机氮", "溶解态无机氮"},
        "ambiguous": set(),
        "unit_families": {
            "concentration_mass_per_volume",
            "concentration_mass_per_mass",
            "concentration_molar_per_volume",
            "concentration_molar_per_mass",
        },
        "rarity_weight": 0.90,
    },
    "nitrate": {
        "unambiguous": {"nitrate", "no3", "no3_n", "no3_mg_l", "no3_mg_kg", "硝态氮"},
        "ambiguous": set(),
        "unit_families": {
            "concentration_mass_per_volume",
            "concentration_mass_per_mass",
            "concentration_molar_per_volume",
            "concentration_molar_per_mass",
        },
        "rarity_weight": 0.80,
    },
    "ammonium": {
        "unambiguous": {"ammonium", "nh4", "nh4_n", "nh4_mg_l", "nh4_mg_kg", "铵态氮"},
        "ambiguous": set(),
        "unit_families": {
            "concentration_mass_per_volume",
            "concentration_mass_per_mass",
            "concentration_molar_per_volume",
            "concentration_molar_per_mass",
        },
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
        "unit_families": {"photon_flux_density", "radiant_energy_flux"},
        "rarity_weight": 0.50,
    },
    "dissolved_oxygen": {
        "unambiguous": {"dissolved_oxygen", "do_mg_l", "o2_conc", "溶解氧"},
        "ambiguous": {"do"},
        "unit_families": {"concentration_mass_per_volume", "concentration_molar_per_volume"},
        "rarity_weight": 0.80,
    },
    "individual_growth": {
        "unambiguous": {"individual_growth", "stem_increment", "dbh_growth", "individual_growth_rate", "个体生长"},
        "ambiguous": {"growth"},
        "unit_families": {"radial_or_linear_growth_rate", "mass_growth_rate"},
        "rarity_weight": 1.0,
    },
    "aboveground_biomass": {
        "unambiguous": {"aboveground_biomass", "agb", "shoot_biomass", "canopy_biomass", "地上生物量"},
        "ambiguous": set(),
        "unit_families": {
            "areal_biomass_macro",
            "areal_mass_trace",
            "mass_megagram_ton",
            "mass_gram_to_kilogram",
            "mass_sub_gram",
        },
        "rarity_weight": 0.75,
    },
    "belowground_biomass": {
        "unambiguous": {"belowground_biomass", "bgb", "root_biomass", "fine_root_biomass", "地下生物量", "根系生物量"},
        "ambiguous": set(),
        "unit_families": {
            "areal_biomass_macro",
            "areal_mass_trace",
            "mass_megagram_ton",
            "mass_gram_to_kilogram",
            "mass_sub_gram",
        },
        "rarity_weight": 0.80,
    },
    "biomass": {
        "unambiguous": {
            "biomass",
            "stand_biomass",
            "total_biomass",
            "生物量",
            "总生物量",
        },
        "ambiguous": set(),
        "unit_families": {
            "areal_biomass_macro",
            "areal_mass_trace",
            "mass_megagram_ton",
            "mass_gram_to_kilogram",
            "mass_sub_gram",
        },
        "rarity_weight": 0.70,
    },
    "species_abundance": {
        "unambiguous": {"species_abundance", "population_density", "abundance_count", "物种丰度", "种群密度"},
        "ambiguous": {"abundance"},
        "unit_families": {
            "abundance_raw_count",
            "abundance_areal_density",
            "abundance_gene_per_mass",
            "fraction_or_percent",
        },
        "rarity_weight": 0.85,
    },
    "taxonomic_composition": {
        "unambiguous": {"taxonomic_composition", "species_matrix", "community_composition", "群落组成", "物种组成"},
        "ambiguous": set(),
        "unit_families": {"abundance_raw_count", "abundance_areal_density", "fraction_or_percent", "dimensionless"},
        "rarity_weight": 0.90,
    },
    "radiocarbon_14c": {
        "unambiguous": {"radiocarbon_14c", "delta_14c", "14c_age", "d14c", "放射性碳"},
        "ambiguous": {"14c"},
        "unit_families": {"isotopic_delta_permil", "radiocarbon_age", "radiocarbon_fraction_modern"},
        "rarity_weight": 1.0,
    },
    "isotope_15n_tracer": {
        "unambiguous": {"isotope_15n_tracer", "delta_15n", "d15n", "15n_tracer", "15n_enrichment"},
        "ambiguous": {"15n"},
        "unit_families": {"isotopic_delta_permil", "concentration_molar_per_volume", "concentration_molar_per_mass"},
        "rarity_weight": 1.0,
    },
    "soil_ph": {
        "unambiguous": {"soil_ph", "土壤ph"},
        "ambiguous": {"ph", "ph_value"},
        "unit_families": {"dimensionless"},
        "rarity_weight": 0.50,
    },
    "water_ph": {
        "unambiguous": {"water_ph", "stream_ph", "lake_ph", "seawater_ph", "水体ph"},
        "ambiguous": set(),
        "unit_families": {"dimensionless"},
        "rarity_weight": 0.55,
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


_VALID_OPAQUE_LOOK_ID_RE = re.compile(
    r"^(?:REDACTED_PRJ_[0-9a-f]{10}:LOOK_[0-9a-f]{10}|REDACTED_PRJ_OPAQUE:[0-9a-f]{12})$"
)
_VALID_SHA256_HEX_RE = re.compile(r"^[0-9a-fA-F]{64}$")


def _is_valid_sha256_digest(val: Any) -> bool:
    return isinstance(val, str) and bool(_VALID_SHA256_HEX_RE.fullmatch(val.strip()))


def _extract_valid_sha256_digests(values: Any) -> list[str]:
    if not isinstance(values, (list, tuple, set)):
        return []
    out: list[str] = []
    for item in values:
        if isinstance(item, str):
            s = item.strip()
            if _VALID_SHA256_HEX_RE.fullmatch(s) and s not in out:
                out.append(s)
    return out


def _is_positive_bounded_int(val: Any, *, max_val: int = 10**9) -> bool:
    return isinstance(val, int) and not isinstance(val, bool) and 1 <= val <= max_val


def _validate_requires_schema(req: Any, *, strict_raise: bool) -> list[str]:
    """Validate mandatory memory requirement containers and numeric types (E1-R4-P0-01)."""
    errors: list[str] = []
    if not isinstance(req, dict):
        errors.append("requires:malformed_non_object")
        if strict_raise:
            raise ValueError("Memory record 'requires' must be a JSON object (E1-R4-P0-01).")
        return errors

    for list_key in ("constructs", "variables", "design"):
        if list_key in req and req[list_key] is not None:
            v_list = req[list_key]
            if not isinstance(v_list, (list, tuple)):
                errors.append(f"{list_key}:malformed_container")
                if strict_raise:
                    raise ValueError(f"requires.{list_key} must be a list (E1-R4-P0-01).")
            elif list_key in {"constructs", "variables"}:
                for elem in v_list:
                    if isinstance(elem, str):
                        if not elem.strip():
                            errors.append(f"{list_key}:empty_construct_name")
                            if strict_raise:
                                raise ValueError(f"requires.{list_key} contains an empty construct string (E1-R4-P0-01).")
                    elif isinstance(elem, dict):
                        cname = str(elem.get("concept") or elem.get("name") or "").strip()
                        if not cname:
                            errors.append(f"{list_key}:missing_concept_name")
                            if strict_raise:
                                raise ValueError(f"requires.{list_key} object requires non-empty 'concept' or 'name' (E1-R4-P0-01).")
                    else:
                        errors.append(f"{list_key}:malformed_entry")
                        if strict_raise:
                            raise ValueError(f"requires.{list_key} items must be strings or objects (E1-R4-P0-01).")
            else:
                for elem in v_list:
                    if not isinstance(elem, str) or not elem.strip():
                        errors.append("design:malformed_entry")
                        if strict_raise:
                            raise ValueError("requires.design items must be non-empty strings (E1-R4-P0-01).")

    for str_key in ("independent_unit_type", "temporal_grain", "spatial_grain"):
        if str_key in req and req[str_key] is not None and not isinstance(req[str_key], str):
            errors.append(f"{str_key}:malformed_non_string")
            if strict_raise:
                raise ValueError(f"requires.{str_key} must be a string (E1-R4-P0-01).")

    if "min_independent_units" in req and req["min_independent_units"] is not None:
        if not _is_positive_bounded_int(req["min_independent_units"]):
            errors.append("min_independent_units:malformed_non_integer")
            if strict_raise:
                raise ValueError("requires.min_independent_units must be a positive integer (E1-R4-P0-01).")

    if "temporal" in req and req["temporal"] is not None:
        t_obj = req["temporal"]
        if not isinstance(t_obj, dict):
            errors.append("temporal:malformed_non_object")
            if strict_raise:
                raise ValueError("requires.temporal must be an object (E1-R4-P0-01).")
        else:
            if "min_periods" in t_obj and t_obj["min_periods"] is not None:
                if not _is_positive_bounded_int(t_obj["min_periods"]):
                    errors.append("temporal_min_periods:malformed_non_integer")
                    if strict_raise:
                        raise ValueError("requires.temporal.min_periods must be a positive integer (E1-R4-P0-01).")
            if "grain" in t_obj and t_obj["grain"] is not None and not isinstance(t_obj["grain"], str):
                errors.append("temporal_grain:malformed_non_string")
                if strict_raise:
                    raise ValueError("requires.temporal.grain must be a string (E1-R4-P0-01).")

    return errors


def _normalize_token(raw: str) -> str:
    cleaned = re.sub(r"[^a-z0-9\u4e00-\u9fff]+", "_", str(raw or "").strip().lower()).strip("_")
    return cleaned


def classify_unit_families(unit_raw: str | None) -> set[str]:
    """Map a physical/chemical unit string into canonical dimensional families while preserving Mg vs mg (E-P1-02)."""
    if not unit_raw or not str(unit_raw).strip():
        return set()
    raw_clean = re.sub(r"\s+", " ", str(unit_raw).strip())
    has_capital_megagram = bool(re.search(r"(?<![A-Za-z])Mg(?![A-Za-z])", raw_clean))
    has_lower_milligram = bool(re.search(r"(?<![A-Za-z])mg(?![A-Za-z])", raw_clean))

    # Case-sensitive SI molarity ('M', 'mM', 'uM', 'µM', 'nM', 'pM') guard BEFORE lowercasing so 'mM' != 'mm' and 'M' != 'm' (E-P1-02)!
    if re.fullmatch(r"(?:p|n|u|µ|m|k)?M", raw_clean):
        return {"concentration_molar_per_volume"}
    if re.search(r"(?<![A-Za-z])(?:p|n|u|µ|m)?M(?![A-Za-z])", raw_clean):
        # Compound molar-rate or molar-ratio expressions (e.g. 'mM/d', 'uM/h') are NOT length/depth rates
        expr_m = re.sub(r"\s*/\s*", "/", raw_clean)
        if expr_m in {"M", "mM", "uM", "µM", "nM", "pM"}:
            return {"concentration_molar_per_volume"}
        return set()

    # Case-sensitive SI megagram ('Mg') vs milligram ('mg') guard BEFORE lowercasing, using complete expressions so Mg/ha/yr != Mg/ha (E-P1-02)!
    if has_capital_megagram and not has_lower_milligram:
        expr_mg = re.sub(r"\s*/\s*", "/", raw_clean)
        if raw_clean in {"Mg ha-1", "Mg m-2"} or expr_mg in {"Mg/ha", "Mg/m2"}:
            return {"areal_biomass_macro"}
        if raw_clean in {"Mg ha-1 yr-1", "Mg ha-1 d-1", "Mg m-2 yr-1", "Mg m-2 d-1"} or expr_mg in {
            "Mg/ha/yr",
            "Mg/ha/d",
            "Mg/m2/yr",
            "Mg/m2/d",
        }:
            return {"areal_biomass_production_rate"}
        if raw_clean in {"Mg m-3", "Mg cm-3"} or expr_mg in {"Mg/m3", "Mg/cm3"}:
            return {"bulk_density"}
        if raw_clean == "Mg":
            return {"mass_megagram_ton"}
        return set()

    norm = raw_clean.lower()
    compact = norm.replace(" ", "")
    matched: set[str] = set()
    for fam, tokens in UNIT_FAMILIES.items():
        for tok in tokens:
            # Never match case-sensitive 'Mg' tokens when input actually used lowercase 'mg'!
            if "Mg" in tok and not has_capital_megagram:
                continue
            if ("mg" in tok) and has_capital_megagram and not has_lower_milligram:
                continue
            tok_low = tok.lower()
            tok_compact = tok_low.replace(" ", "")
            if norm == tok_low or compact == tok_compact:
                matched.add(fam)
                break
    if matched:
        return matched

    # Strict complete-expression normalization without permissive rate substring matching (e.g. degC/day is NOT temperature! E-P1-02)
    expr = re.sub(r"\s*/\s*", "/", norm)
    if expr in {"umol/kg", "mmol/kg", "µmol/kg"}:
        return {"alkalinity_per_mass", "concentration_molar_per_mass"}
    if expr in {"meq/kg", "ueq/kg", "µeq/kg"}:
        return {"alkalinity_per_mass"}
    if expr in {"meq/l", "ueq/l", "µeq/l"}:
        return {"alkalinity_per_volume"}
    if expr in {"umol/l", "mmol/l", "µmol/l", "mol/m3", "mmol/m3"}:
        return {"concentration_molar_per_volume"}
    if expr in {"g/cm3", "kg/m3"} and not has_lower_milligram:
        return {"bulk_density"}
    if expr in {"umol/m2/s", "µmol/m2/s", "g c/m2/d", "g c/m2/yr", "mg/m2/h", "mg/m2/d"}:
        return {"flux_carbon_or_gas"}
    if expr in {"umol photons/m2/s", "µmol photons/m2/s"}:
        return {"photon_flux_density"}
    if expr in {"w/m2", "mj/m2/d", "j/m2/s"}:
        return {"radiant_energy_flux"}
    if expr in {"m3/m3", "cm3/cm3", "v/v"}:
        return {"moisture_volumetric"}
    if expr in {"g/g", "kg/kg", "w/w"}:
        return {"moisture_gravimetric"}
    if expr in {"g/kg", "mg/kg", "ug/kg", "µg/kg", "mg/g"}:
        return {"concentration_mass_per_mass"}
    if expr in {"g/l", "mg/l", "ug/l", "µg/l", "g/m3", "mg/m3"}:
        return {"concentration_mass_per_volume"}
    return matched


def _canonical_unit_scale_key(unit_raw: str | None) -> str:
    """Normalize equivalent notations of the same numerical scale while separating C vs K vs F, mg vs g vs Mg, etc. (E-P1-03)."""
    if not unit_raw or not str(unit_raw).strip():
        return ""
    s = re.sub(r"\s+", " ", str(unit_raw).strip())
    has_cap_mg = bool(re.search(r"(?<![A-Za-z])Mg(?![A-Za-z])", s))
    low = s.lower().replace("°", "deg")
    scale_aliases = {
        "c": "degc",
        "degc": "degc",
        "deg_c": "degc",
        "deg c": "degc",
        "celsius": "degc",
        "k": "kelvin",
        "kelvin": "kelvin",
        "f": "degf",
        "degf": "degf",
        "%": "percent",
        "pct": "percent",
        "percent": "percent",
        "permil": "permil",
        "‰": "permil",
    }
    if low in scale_aliases:
        return scale_aliases[low]
    norm_u = low.replace("/l", " l-1").replace("/kg", " kg-1").replace("/ha", " ha-1").replace("/m2", " m-2").replace("/m3", " m-3").replace("/cm3", " cm-3").replace("/yr", " yr-1").replace("/d", " d-1").replace("/s", " s-1")
    norm_u = re.sub(r"\s+", " ", norm_u).strip()
    if has_cap_mg:
        norm_u = re.sub(r"\bmg\b", "Mg", norm_u)
    return norm_u


_CASE_SENSITIVE_RAW_SUFFIXES: tuple[tuple[str, str], ...] = (
    ("_Mg_ha", "Mg ha-1"),
    ("_mg_ha", "mg ha-1"),
    ("_Mg_m3", "Mg m-3"),
    ("_mg_m3", "mg m-3"),
    ("_Mg", "Mg"),
    ("_mg", "mg"),
)

_TRAILING_UNIT_SUFFIXES: tuple[tuple[str, str], ...] = (
    ("_mmol_kg", "mmol kg-1"),
    ("_umol_kg", "umol kg-1"),
    ("_mmol_l", "mmol L-1"),
    ("_umol_l", "umol L-1"),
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
    ("_ug_kg", "ug kg-1"),
    ("_mg_l", "mg L-1"),
    ("_ug_l", "ug L-1"),
    ("_kg_ha", "kg ha-1"),
    ("_t_ha", "t ha-1"),
    ("_g_m2", "g m-2"),
    ("_umol_m2_s", "umol m-2 s-1"),
    ("_mmol_m2_s", "mmol m-2 s-1"),
    ("_g_c_m2_d", "g C m-2 d-1"),
    ("_g_c_m2_yr", "g C m-2 yr-1"),
    ("_mg_m2_h", "mg m-2 h-1"),
    ("_w_m2", "W m-2"),
    ("_mm_yr", "mm yr-1"),
    ("_cm_yr", "cm yr-1"),
    ("_ind_m2", "ind m-2"),
    ("_pct", "%"),
    ("_percent", "%"),
    ("_mm", "mm"),
    ("_cm", "cm"),
)


def _split_trailing_unit_suffix_case_aware(raw_name: str, norm_name: str) -> tuple[str, str | None]:
    raw_trimmed = re.sub(r"[^A-Za-z0-9\u4e00-\u9fff]+", "_", str(raw_name or "").strip()).strip("_")
    for cs_suf, cs_unit in _CASE_SENSITIVE_RAW_SUFFIXES:
        if raw_trimmed.endswith(cs_suf) and len(raw_trimmed) > len(cs_suf):
            stem_raw = raw_trimmed[: -len(cs_suf)].strip("_")
            return _normalize_token(stem_raw), cs_unit
    for suffix, inferred_unit in _TRAILING_UNIT_SUFFIXES:
        if norm_name.endswith(suffix) and len(norm_name) > len(suffix):
            return norm_name[: -len(suffix)].strip("_"), inferred_unit
    return norm_name, None


def normalize_variable_with_unit(
    name: str,
    unit: str | None = None,
    description: str | None = None,
) -> dict[str, Any]:
    """Resolve a variable name + unit to a canonical ecological concept with dimensional & SI-prefix safety (D47, E-P1-01..03)."""
    norm_name = _normalize_token(name)
    stem_name, suffix_unit = _split_trailing_unit_suffix_case_aware(name, norm_name)
    explicit_unit = str(unit).strip() if (unit is not None and str(unit).strip()) else None

    # Flag contradictory name-derived suffix unit vs explicit supplied unit, including numerical scale differences like degC vs K (E-P1-03)
    if explicit_unit and suffix_unit:
        exp_fams = classify_unit_families(explicit_unit)
        suf_fams = classify_unit_families(suffix_unit)
        exp_scale = _canonical_unit_scale_key(explicit_unit)
        suf_scale = _canonical_unit_scale_key(suffix_unit)
        if not exp_fams or not suf_fams or not (exp_fams & suf_fams) or (exp_scale and suf_scale and exp_scale != suf_scale):
            return {
                "raw_name": name,
                "raw_unit": explicit_unit,
                "status": "UNIT_MISMATCH",
                "resolved_concept": None,
                "unit_families": sorted(exp_fams),
                "unit_verified": False,
                "candidates": [],
                "rarity_weight": 0.0,
            }

    effective_unit = explicit_unit if explicit_unit else suffix_unit
    norm_desc = _normalize_token(description or "")
    unit_fams = classify_unit_families(effective_unit)
    has_unit = bool(effective_unit)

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
        is_dimless = expected_fams == {"dimensionless"}
        if has_unit and expected_fams:
            if not unit_fams or not (unit_fams & expected_fams):
                return {
                    "raw_name": name,
                    "raw_unit": explicit_unit or effective_unit,
                    "status": "UNIT_MISMATCH",
                    "resolved_concept": None,
                    "unit_families": sorted(unit_fams),
                    "unit_verified": False,
                    "candidates": [concept],
                    "rarity_weight": 0.0,
                }
        verified_flag = bool((has_unit and bool(unit_fams)) or is_dimless)
        return {
            "raw_name": name,
            "raw_unit": effective_unit,
            "status": "RESOLVED" if verified_flag else "RESOLVED_NO_UNIT_GIVEN",
            "resolved_concept": concept,
            "unit_families": sorted(unit_fams) if has_unit else (["dimensionless"] if is_dimless else []),
            "unit_verified": verified_flag,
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
                "unit_verified": False,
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
                "raw_unit": effective_unit,
                "status": "RESOLVED",
                "resolved_concept": chosen,
                "unit_families": sorted(unit_fams),
                "unit_verified": True,
                "candidates": [chosen],
                "rarity_weight": float(CANONICAL_CONCEPTS[chosen]["rarity_weight"]),
            }
        return {
            "raw_name": name,
            "raw_unit": unit,
            "status": "AMBIGUOUS_MULTIPLE_OR_MISMATCH",
            "resolved_concept": None,
            "unit_families": sorted(unit_fams),
            "unit_verified": False,
            "candidates": sorted(unit_compatible or ambiguous_candidates),
            "rarity_weight": 0.0,
        }

    # 3. Unknown custom variable: preserve literal normalized token ONLY if non-short (>= 4 chars)
    verified_custom = bool(has_unit and bool(unit_fams))
    return {
        "raw_name": name,
        "raw_unit": effective_unit,
        "status": "UNMAPPED_LITERAL" if len(norm_name) >= 4 else "AMBIGUOUS_SHORT_TOKEN",
        "resolved_concept": norm_name if len(norm_name) >= 4 else None,
        "unit_families": sorted(unit_fams),
        "unit_verified": verified_custom,
        "candidates": [norm_name] if len(norm_name) >= 4 else [],
        "rarity_weight": 0.60 if len(norm_name) >= 4 else 0.0,
    }


def resolve_fixed_default_memory_dir() -> Path:
    """Return the fixed per-user default memory directory (independent of environment overrides, E-P0-01)."""
    return (Path.home() / ".ecology_discovery_promax" / "_LONG_TERM_MEMORY").resolve()


def resolve_default_memory_dir() -> Path:
    """Resolve external per-user memory directory without hardcoding private paths."""
    env_override = os.environ.get("ECO_DISCOVERY_MEMORY_DIR", "").strip()
    if env_override:
        return Path(env_override).expanduser().resolve()
    return resolve_fixed_default_memory_dir()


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
    temporal_grain: str | None = None,
    spatial_grain: str | None = None,
    structural_signatures: list[str] | None = None,
    explicit_unit_column: str | None = None,
) -> dict[str, Any]:
    """Top-level helper building a unit-checked dataset profile with consistent unit level & count (E-P1-04, E-P1-05)."""
    inferred_unit_type = independent_unit_type
    inferred_n_units = n_independent_units
    explicit_col_norm = _normalize_token(str(explicit_unit_column or "")) if explicit_unit_column else ""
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
    if explicit_col_norm:
        # Explicitly resolved unit column: count ONLY from that exact column; never borrow an alias column's count (E-P1-05)!
        if inferred_n_units is None:
            exact_explicit = next(
                (
                    v
                    for v in variables
                    if _normalize_token(str(v.get("name") or v.get("column") or "")) == explicit_col_norm
                ),
                None,
            )
            if exact_explicit is not None and exact_explicit.get("effective_distinct_levels") is not None:
                inferred_n_units = int(exact_explicit["effective_distinct_levels"])
    elif not inferred_unit_type:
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
                inferred_unit_type = canonical_unit
                if hit.get("effective_distinct_levels") is not None:
                    # Derive count from the SAME canonical unit column rather than mixing plot count with site label (E-P1-05)!
                    inferred_n_units = int(hit["effective_distinct_levels"])
                break
    elif inferred_n_units is None:
        norm_ut = _normalize_token(inferred_unit_type)
        # Prioritize exact normalized column match first (e.g. 'site_id' over 'site') before alias fallback (E-P1-05)
        exact_hit = next(
            (
                v
                for v in variables
                if _normalize_token(str(v.get("name") or v.get("column") or "")) == norm_ut
            ),
            None,
        )
        if exact_hit is not None and exact_hit.get("effective_distinct_levels") is not None:
            inferred_n_units = int(exact_hit["effective_distinct_levels"])
        else:
            for canonical_unit, col_names in unit_candidates:
                if norm_ut == canonical_unit or norm_ut in col_names:
                    hit = next(
                        (
                            v
                            for v in variables
                            if _normalize_token(str(v.get("name") or v.get("column") or "")) in col_names
                        ),
                        None,
                    )
                    if hit is not None and hit.get("effective_distinct_levels") is not None:
                        inferred_n_units = int(hit["effective_distinct_levels"])
                    break
        for canonical_unit, col_names in unit_candidates:
            if norm_ut == canonical_unit or norm_ut in col_names:
                inferred_unit_type = canonical_unit
                break

    prof = LongTermMemory.build_dataset_concept_profile(
        variables,
        design_tags=design_tags,
        independent_unit_type=inferred_unit_type,
        n_independent_units=inferred_n_units,
        temporal_periods=temporal_periods,
        temporal_span=temporal_span,
        temporal_grain=temporal_grain,
        spatial_grain=spatial_grain,
        structural_signatures=structural_signatures,
    )
    prof["row_count"] = row_count
    prof["unit_ids"] = [_canonicalize_unit_id(str(u)) or str(u).strip() for u in (unit_ids or []) if str(u).strip()]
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
        workspace_root: Path | str | None = None,
        enabled: bool | None = None,
    ) -> None:
        self.memory_dir = (
            Path(memory_dir).expanduser().resolve()
            if memory_dir is not None
            else resolve_default_memory_dir()
        )
        self._bound_data_dir = Path(data_dir).expanduser().resolve() if data_dir is not None else None
        self._bound_workspace_root = Path(workspace_root).expanduser().resolve() if workspace_root is not None else None
        self._validate_not_inside_raw_data(check_unrelated_nonempty=False)

        self.view_sync_pending: list[str] = []
        if self.index_path.is_file():
            try:
                raw_idx = self._load_index_raw(strict=False)
                self.view_sync_pending = sorted(set(str(v) for v in (raw_idx.get("view_sync_pending") or []) if v))
            except Exception:  # noqa: BLE001
                self.view_sync_pending = []

        self._explicit_enabled = enabled
        if enabled is True:
            self.enable()

    def _discover_bound_data_dirs(self) -> list[Path]:
        """Discover any bound raw data_dir from explicit argument, workspace PROJECT_CONFIG.json, or ancestor workspace markers (E-P0-01)."""
        found: list[Path] = []
        if self._bound_data_dir is not None:
            found.append(self._bound_data_dir)
        ws_candidates: list[Path] = []
        if self._bound_workspace_root is not None:
            ws_candidates.append(self._bound_workspace_root)
        cwd_ws = Path.cwd().resolve() / "_RESEARCH_DISCOVERY"
        if cwd_ws.is_dir():
            ws_candidates.append(cwd_ws)
        for anc in [self.memory_dir, *self.memory_dir.parents]:
            if (anc / "_RESEARCH_DISCOVERY" / "00_PROJECT").is_dir():
                found.append(anc.resolve())
                ws_candidates.append((anc / "_RESEARCH_DISCOVERY").resolve())
            try:
                def_ws = resolve_default_workspace(anc)
                if (def_ws / "00_PROJECT").is_dir():
                    found.append(anc.resolve())
                    ws_candidates.append(def_ws.resolve())
            except Exception:  # noqa: BLE001
                pass
        for ws in ws_candidates:
            cfg_p = ws / "00_PROJECT" / "PROJECT_CONFIG.json"
            if cfg_p.is_file():
                try:
                    cfg_obj = json.loads(cfg_p.read_text(encoding="utf-8"))
                    if isinstance(cfg_obj, dict) and cfg_obj.get("data_dir"):
                        found.append(Path(str(cfg_obj["data_dir"])).expanduser().resolve())
                except (OSError, json.JSONDecodeError):
                    pass
        return found

    def _validate_not_inside_raw_data(self, *, check_unrelated_nonempty: bool) -> None:
        """Enforce strict external memory separation from raw data_dir and reject unrelated populated directories (E-P0-01)."""
        for resolved_data in self._discover_bound_data_dirs():
            if (
                self.memory_dir == resolved_data
                or resolved_data in self.memory_dir.parents
                or self.memory_dir in resolved_data.parents
            ):
                raise OrchestrationError(
                    "Long-Term Memory directory must be strictly outside raw data_dir to prevent raw-data contamination (E-P0-01)."
                )
        if self._bound_workspace_root is not None:
            if self.memory_dir == self._bound_workspace_root or self._bound_workspace_root in self.memory_dir.parents:
                raise OrchestrationError(
                    "Long-Term Memory directory must be external to _RESEARCH_DISCOVERY workspace."
                )

        # E-P0-01: On unbound initialization (no bound data_dir/workspace and not already a recognized memory store),
        # scan ALL ancestors up to home/temp/filesystem root (including env-selected ECO_DISCOVERY_MEMORY_DIR overrides
        # and direct sibling subdirectories!) BEFORE any mkdir or lock.
        if check_unrelated_nonempty and not self.index_path.is_file() and not self._discover_bound_data_dirs():
            fixed_default_mem = resolve_fixed_default_memory_dir()
            if self.memory_dir != fixed_default_mem and fixed_default_mem not in self.memory_dir.parents:
                stop_roots: set[Path] = set()
                try:
                    stop_roots.add(Path.home().resolve())
                except Exception:  # noqa: BLE001
                    pass
                try:
                    import tempfile as _tf_mem

                    stop_roots.add(Path(_tf_mem.gettempdir()).resolve())
                except Exception:  # noqa: BLE001
                    pass
                raw_data_exts = {".csv", ".tsv", ".xlsx", ".xls", ".parquet", ".rds", ".rdata", ".nc", ".tif", ".shp"}
                for anc in [self.memory_dir, *self.memory_dir.parents]:
                    if anc in stop_roots or anc.parent == anc:
                        break
                    if anc.is_dir():
                        raw_siblings: list[str] = []
                        try:
                            for entry in sorted(anc.iterdir(), key=lambda p: p.name):
                                if entry.is_file() and entry.suffix.lower() in raw_data_exts:
                                    raw_siblings.append(entry.name)
                                elif entry.is_dir() and entry != self.memory_dir and not entry.name.startswith("."):
                                    if entry not in self.memory_dir.parents:
                                        for sub_e in sorted(entry.iterdir(), key=lambda p: p.name):
                                            if sub_e.is_file() and sub_e.suffix.lower() in raw_data_exts:
                                                raw_siblings.append(f"{entry.name}/{sub_e.name}")
                                                break
                                if len(raw_siblings) >= 3:
                                    break
                        except OSError:
                            raw_siblings = ["<unreadable_directory>"]
                        if raw_siblings:
                            raise OrchestrationError(
                                f"Refusing unbound Long-Term Memory initialization inside '{self.memory_dir}': "
                                f"ancestor '{anc.name}' contains raw data file(s) {raw_siblings[:3]}; "
                                "pass explicit data_dir/workspace or use an external memory directory outside any raw-data tree (D45, E-P0-01)."
                            )

        if check_unrelated_nonempty and self.memory_dir.exists():
            if self.index_path.is_file():
                # Verify existing index.json has exact recognized LongTermMemory 9-table signature (E-P0-01)
                idx_obj = self._load_index_raw(strict=True)
                if not self._is_recognized_memory_index(idx_obj):
                    raise OrchestrationError(
                        "Existing index.json is not a recognized Long-Term Memory store; refusing overwrite (E-P0-01)."
                    )
            else:
                allowed_bootstrap = {".memory.lock", ".gitignore"}
                existing_entries = [p.name for p in self.memory_dir.iterdir() if p.name not in allowed_bootstrap]
                if existing_entries:
                    raise OrchestrationError(
                        f"Refusing to initialize Long-Term Memory inside non-empty directory containing {existing_entries[:5]} "
                        "(protects raw data files when --data-dir is omitted, E-P0-01)."
                    )

    @staticmethod
    def _is_recognized_memory_index(idx_obj: Any) -> bool:
        """Validate exact 9-table Long-Term Memory index signature so unrelated index.json files are never touched (E-P0-01)."""
        if not isinstance(idx_obj, dict):
            return False
        sv = idx_obj.get("schema_version")
        if not isinstance(sv, str) or not sv.strip() or not re.match(r"^[0-9]+\.[0-9]+", sv.strip()):
            return False
        if not isinstance(idx_obj.get("enabled"), bool):
            return False
        tables = idx_obj.get("tables")
        if not isinstance(tables, list) or len(tables) != len(MEMORY_TABLES_9) or set(str(t) for t in tables) != set(MEMORY_TABLES_9):
            return False
        return True

    def _require_recognized_memory_store(self, action_name: str) -> dict[str, Any]:
        """Require an initialized, recognized memory index BEFORE locking or mutating any file (E-P0-01)."""
        self._validate_not_inside_raw_data(check_unrelated_nonempty=False)
        if not self.memory_dir.is_dir() or not self.index_path.is_file():
            raise OrchestrationError(
                f"Refusing '{action_name}': '{self.memory_dir}' does not contain an initialized Long-Term Memory index.json (E-P0-01)."
            )
        idx_obj = self._load_index_raw(strict=True)
        if not self._is_recognized_memory_index(idx_obj):
            raise OrchestrationError(
                f"Refusing '{action_name}': '{self.index_path}' is not a recognized Long-Term Memory index (E-P0-01)."
            )
        return idx_obj

    @property
    def index_path(self) -> Path:
        return self.memory_dir / "index.json"

    def _is_enabled_unlocked(self) -> bool:
        if self._explicit_enabled is False:
            return False
        if self.index_path.is_file():
            idx = self._load_index_raw(strict=False)
            return bool(self._is_recognized_memory_index(idx) and idx.get("enabled") is True)
        # Missing or inaccessible index.json NEVER defaults to enabled (E-P1-12)!
        return False

    def is_enabled(self) -> bool:
        return self._is_enabled_unlocked()

    def enable(self) -> dict[str, Any]:
        """Explicitly opt in and initialize the 9-table external memory store under lock (E-P0-01, E-P0-03, E-P1-09)."""
        # Validate BEFORE creating directory or lock file so a raw data_dir is preserved byte-for-byte!
        self._validate_not_inside_raw_data(check_unrelated_nonempty=True)
        self.memory_dir.mkdir(parents=True, exist_ok=True)
        with _MemoryFileLock(self.memory_dir):
            self._validate_not_inside_raw_data(check_unrelated_nonempty=True)
            gitignore = self.memory_dir / ".gitignore"
            if not gitignore.exists():
                gitignore.write_text("*\n", encoding="utf-8")
            now = utc_now_iso()
            existing = self._load_index_raw(strict=True)
            max_existing_seq = self._scan_max_existing_seq_unlocked()
            next_seq_val = max(int(existing.get("next_seq", 1)), max_existing_seq + 1)
            existing.update(
                {
                    "schema_version": SKILL_VERSION,
                    "store_id": existing.get("store_id") or f"memstore_{uuid.uuid4().hex[:12]}",
                    "enabled": True,
                    "tables": list(MEMORY_TABLES_9),
                    "updated_utc": now,
                    "created_utc": existing.get("created_utc", now),
                    "next_seq": next_seq_val,
                    "view_sync_pending": sorted(set(existing.get("view_sync_pending", []))),
                }
            )
            self._atomic_write_json(self.index_path, existing)
            self._explicit_enabled = True
            for tbl in MEMORY_TABLES_9:
                jpath = self.memory_dir / f"{tbl}.jsonl"
                if not jpath.exists():
                    jpath.write_bytes(b"")
                self._refresh_csv_view(tbl)
            return existing

    def disable(self) -> dict[str, Any]:
        """Disable memory lookups and writes under lock ONLY on a recognized memory store (E-P0-01, E-P1-09)."""
        self._explicit_enabled = False
        if not self.memory_dir.exists():
            return {"schema_version": SKILL_VERSION, "enabled": False, "memory_dir_exists": False}
        # Validate recognized memory-store signature BEFORE creating .memory.lock or touching index.json!
        self._require_recognized_memory_store("memory disable")
        with _MemoryFileLock(self.memory_dir):
            idx = self._require_recognized_memory_store("memory disable")
            idx["enabled"] = False
            idx["updated_utc"] = utc_now_iso()
            self._atomic_write_json(self.index_path, idx)
            return idx

    def _load_index_raw(self, *, strict: bool = False) -> dict[str, Any]:
        if not self.index_path.is_file():
            return {}
        try:
            data = json.loads(self.index_path.read_text(encoding="utf-8"))
        except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
            if strict:
                raise OrchestrationError(f"Corrupt Long-Term Memory index.json: {exc}") from exc
            return {}
        if not isinstance(data, dict):
            if strict:
                raise OrchestrationError("Corrupt Long-Term Memory index.json: root must be a JSON object.")
            return {}
        if strict and "next_seq" in data:
            if isinstance(data["next_seq"], bool) or not isinstance(data["next_seq"], int) or data["next_seq"] < 1:
                raise OrchestrationError("Corrupt Long-Term Memory index.json: invalid next_seq.")
        return data

    def _scan_max_existing_seq_unlocked(self) -> int:
        """Scan all 9 tables to find the highest allocated MEM-xxxx integer sequence (E-P0-03)."""
        max_seq = 0
        seq_re = re.compile(r"^MEM-(\d+)$")
        for tbl in MEMORY_TABLES_9:
            jpath = self.memory_dir / f"{tbl}.jsonl"
            if not jpath.is_file():
                continue
            for _raw_b, rec in self._read_table_physical_lines(jpath, strict=False):
                m = seq_re.match(str(rec.get("record_id") or ""))
                if m:
                    max_seq = max(max_seq, int(m.group(1)))
        return max_seq

    def _collect_all_existing_record_ids_unlocked(self) -> set[str]:
        ids: set[str] = set()
        for tbl in MEMORY_TABLES_9:
            jpath = self.memory_dir / f"{tbl}.jsonl"
            if not jpath.is_file():
                continue
            for _raw_b, rec in self._read_table_physical_lines(jpath, strict=True):
                rid = str(rec.get("record_id") or "").strip()
                if rid:
                    ids.add(rid)
        return ids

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

    def _allocate_record_id(self, existing_ids: set[str] | None = None) -> str:
        idx = self._load_index_raw(strict=True)
        known = existing_ids if existing_ids is not None else self._collect_all_existing_record_ids_unlocked()
        seq = max(int(idx.get("next_seq", 1)), self._scan_max_existing_seq_unlocked() + 1)
        while f"MEM-{seq:04d}" in known:
            seq += 1
        idx["next_seq"] = seq + 1
        idx["updated_utc"] = utc_now_iso()
        self._atomic_write_json(self.index_path, idx)
        return f"MEM-{seq:04d}"

    def _validate_and_prepare_record(self, table_name: str, record: dict[str, Any]) -> dict[str, Any]:
        if table_name not in MEMORY_TABLES_9:
            raise ValueError(f"Unknown memory table '{table_name}'. Must be one of {MEMORY_TABLES_9}.")
        self._require_recognized_memory_store("memory append_record")
        if not self.is_enabled():
            raise OrchestrationError("Long-Term Memory is disabled. Call enable() before writing records.")

        rec = dict(record)
        if "record_id" in rec and rec["record_id"] is not None:
            raise ValueError(
                "Caller-supplied record_id is forbidden in append_record(); IDs are allocated atomically by LongTermMemory (E-P0-03)."
            )
        rec.pop("record_id", None)

        if "raw_rows" in rec or "raw_data" in rec:
            raise SearchPrivacyError("Long-Term Memory forbids storing raw unpublished data rows.")

        serialized_check = json.dumps(rec, ensure_ascii=False)
        leaks = scan_text_for_privacy_leaks(serialized_check)
        if leaks:
            raise SearchPrivacyError(f"Privacy leak blocked in memory record: {leaks[0]}")

        if "requires" in rec and rec["requires"] is not None:
            _validate_requires_schema(rec["requires"], strict_raise=True)

        # E1-R5-P0-01: Validate research_assets integer counts and event list containers on ingestion!
        if table_name == "research_assets":
            for cnt_k in ("row_count", "n_units", "looks_taken", "unresolved_aggregate_looks"):
                if cnt_k in rec and rec[cnt_k] is not None:
                    cv = rec[cnt_k]
                    if isinstance(cv, bool) or not isinstance(cv, int) or cv < 0 or cv > 10**12:
                        raise ValueError(
                            f"research_assets '{cnt_k}' must be a non-negative bounded integer (E1-R5-P0-01)."
                        )

        for hash_list_key in ("tabular_file_hashes", "historical_tabular_hashes"):
            if hash_list_key in rec and rec[hash_list_key] is not None:
                if not isinstance(rec[hash_list_key], list) or any(
                    not _is_valid_sha256_digest(hv) for hv in rec[hash_list_key]
                ):
                    raise ValueError(
                        f"Memory record '{hash_list_key}' must be a list of 64-hex SHA-256 digests (E1-R2-P0-01)."
                    )

        if "visible_look_ids" in rec and rec["visible_look_ids"] is not None:
            if not isinstance(rec["visible_look_ids"], list):
                raise ValueError("visible_look_ids must be a list of look identifier strings (E1-R2-P0-01).")
            for raw_vlid in rec["visible_look_ids"]:
                if not isinstance(raw_vlid, str):
                    raise ValueError("Each item in visible_look_ids must be a string (E1-R2-P0-01).")
                vlid_s = raw_vlid.strip()
                if vlid_s.startswith("REDACTED_PRJ_") and not _VALID_OPAQUE_LOOK_ID_RE.fullmatch(vlid_s):
                    raise ValueError(
                        f"Invalid REDACTED_PRJ_ look_id format '{vlid_s}' in visible_look_ids; complete opaque digest format required (E1-R2-P0-01)."
                    )

        if "visible_look_events" in rec and rec["visible_look_events"] is not None:
            if not isinstance(rec["visible_look_events"], list):
                raise ValueError("visible_look_events must be a list of event objects (E1-R2-P0-01).")
            for ev_item in rec["visible_look_events"]:
                if not isinstance(ev_item, dict):
                    raise ValueError("Each item in visible_look_events must be an object (E1-R2-P0-01).")
                ev_lid = str(ev_item.get("look_id") or "").strip()
                if ev_lid.startswith("REDACTED_PRJ_") and not _VALID_OPAQUE_LOOK_ID_RE.fullmatch(ev_lid):
                    raise ValueError(
                        f"Invalid REDACTED_PRJ_ look_id format '{ev_lid}'; complete opaque digest format required (E1-R2-P0-01)."
                    )
                if "tabular_hashes" in ev_item and ev_item["tabular_hashes"] is not None:
                    if not isinstance(ev_item["tabular_hashes"], list) or any(
                        not _is_valid_sha256_digest(hv) for hv in ev_item["tabular_hashes"]
                    ):
                        raise ValueError(
                            "visible_look_events[*].tabular_hashes must contain only 64-hex SHA-256 digests (E1-R2-P0-01)."
                        )
                for ev_list_k in ("variables", "data_lineage_ids"):
                    if ev_list_k in ev_item and ev_item[ev_list_k] is not None:
                        if not isinstance(ev_item[ev_list_k], list) or any(
                            not isinstance(sv, str) for sv in ev_item[ev_list_k]
                        ):
                            raise ValueError(
                                f"visible_look_events[*].{ev_list_k} must be a list of strings (E1-R5-P0-01)."
                            )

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

        return rec

    def _append_record_unlocked(self, table_name: str, rec: dict[str, Any]) -> dict[str, Any]:
        if not self._is_enabled_unlocked():
            raise OrchestrationError("Long-Term Memory was disabled concurrently before append_record().")
        existing_ids = self._collect_all_existing_record_ids_unlocked()
        rec["record_id"] = self._allocate_record_id(existing_ids=existing_ids)
        rec["category"] = table_name
        rec.setdefault("confidentiality", "PRIVATE")
        if rec["confidentiality"] not in {"PRIVATE", "PROJECT_ONLY", "SHAREABLE_ABSTRACT"}:
            raise ValueError(f"Invalid confidentiality level: {rec['confidentiality']}")
        rec.setdefault("supersedes", None)
        rec.setdefault("recorded_utc", utc_now_iso())

        jpath = self.memory_dir / f"{table_name}.jsonl"
        prefix_nl = b""
        if jpath.is_file() and jpath.stat().st_size > 0:
            with open(jpath, "rb") as chk_fh:
                chk_fh.seek(-1, os.SEEK_END)
                if chk_fh.read(1) != b"\n":
                    prefix_nl = b"\n"
        line = prefix_nl + (json.dumps(rec, ensure_ascii=False, sort_keys=True) + "\n").encode("utf-8")
        with open(jpath, "ab") as handle:
            handle.write(line)
            handle.flush()
            os.fsync(handle.fileno())

        self._refresh_csv_view(table_name)
        return rec

    def append_record(self, table_name: str, record: dict[str, Any]) -> dict[str, Any]:
        """Validate and append a record with globally unique lock-allocated record_id (E-P0-01, E-P0-03, E-P1-09)."""
        rec = self._validate_and_prepare_record(table_name, record)
        with _MemoryFileLock(self.memory_dir):
            return self._append_record_unlocked(table_name, rec)

    @staticmethod
    def _read_table_physical_lines(jpath: Path, *, strict: bool) -> list[tuple[bytes, dict[str, Any]]]:
        """Split JSONL strictly on physical b'\\n' (never str.splitlines() which breaks U+2028/U+2029!) (E-P0-02)."""
        if not jpath.is_file():
            return []
        raw_bytes = jpath.read_bytes()
        if not raw_bytes:
            return []
        if strict and not raw_bytes.endswith(b"\n"):
            # Verify final physical line is still complete JSON; abort if interrupted torn append
            pass
        out: list[tuple[bytes, dict[str, Any]]] = []
        for idx, raw_line in enumerate(raw_bytes.split(b"\n"), start=1):
            clean_b = raw_line[:-1] if raw_line.endswith(b"\r") else raw_line
            if not clean_b.strip():
                continue
            try:
                line_str = clean_b.decode("utf-8")
            except UnicodeDecodeError as exc:
                if strict:
                    raise OrchestrationError(
                        f"Invalid UTF-8 bytes in authoritative memory table '{jpath.name}' at physical line {idx}."
                    ) from exc
                continue
            try:
                obj = json.loads(line_str)
            except json.JSONDecodeError as exc:
                if strict:
                    raise OrchestrationError(
                        f"Corrupt or torn JSONL record in '{jpath.name}' at physical line {idx}: {exc}"
                    ) from exc
                continue
            if not isinstance(obj, dict):
                if strict:
                    raise OrchestrationError(
                        f"Non-object JSON record in '{jpath.name}' at physical line {idx}."
                    )
                continue
            out.append((clean_b, obj))
        return out

    def read_raw_table(self, table_name: str) -> list[dict[str, Any]]:
        if table_name not in MEMORY_TABLES_9:
            raise ValueError(f"Unknown memory table '{table_name}'.")
        jpath = self.memory_dir / f"{table_name}.jsonl"
        return [obj for _b, obj in self._read_table_physical_lines(jpath, strict=False)]

    @staticmethod
    def _collect_superseded_ids(all_rows: list[dict[str, Any]]) -> set[str]:
        sup: set[str] = set()
        for r in all_rows:
            if r.get("supersedes") is not None and str(r.get("supersedes")).strip():
                sup.add(str(r["supersedes"]).strip())
            if isinstance(r.get("supersedes_all"), list):
                for sid in r["supersedes_all"]:
                    if sid is not None and str(sid).strip():
                        sup.add(str(sid).strip())
        return sup

    def active_records(
        self,
        table_name: str,
        *,
        current_project_id: str | None = None,
    ) -> list[dict[str, Any]]:
        """Return non-superseded records while enforcing PROJECT_ONLY isolation."""
        all_rows = self.read_raw_table(table_name)
        superseded_ids = self._collect_superseded_ids(all_rows)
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
        superseded_ids = self._collect_superseded_ids(all_rows)
        return [
            row
            for row in all_rows
            if row.get("is_tombstone") is not True and str(row.get("record_id", "")) not in superseded_ids
        ]

    def get_project_asset(self, project_id: str) -> dict[str, Any] | None:
        """Return the latest non-superseded research_assets record for project_id, if any (E-P0-05)."""
        pid = str(project_id or "").strip()
        if not pid:
            return None
        matches = [r for r in self._all_non_superseded_raw("research_assets") if str(r.get("project_id") or "") == pid]
        return matches[-1] if matches else None

    def has_project_asset(self, project_id: str) -> bool:
        """Check whether a non-superseded research_assets entry already exists for project_id (R2-P2-3)."""
        return self.get_project_asset(project_id) is not None

    def upsert_project_asset(self, project_id: str, asset_record: dict[str, Any]) -> dict[str, Any]:
        """Atomically insert or supersede research_assets under one lock while retaining cumulative historical exposure (E-P0-05, E1-R2-P1-01)."""
        pid = str(project_id or "").strip()
        if not pid:
            raise ValueError("project_id is required for upsert_project_asset().")
        payload = dict(asset_record)
        payload["project_id"] = pid
        validated = self._validate_and_prepare_record("research_assets", payload)

        with _MemoryFileLock(self.memory_dir):
            matches = [
                r for r in self._all_non_superseded_raw("research_assets") if str(r.get("project_id") or "") == pid
            ]
            prev = matches[-1] if matches else None
            cur_asset_tab = [
                str(h).strip() for h in (validated.get("tabular_file_hashes") or []) if str(h).strip()
            ]
            if prev is None:
                # Stamp originating dataset-version tabular hashes & preserve full historical hash inventory on initial upsert (E-P0-05 A)!
                init_cum_tabs: list[str] = []
                for h_init in (validated.get("historical_tabular_hashes") or [], cur_asset_tab):
                    for hv_i in h_init:
                        hs_i = str(hv_i).strip()
                        if hs_i and hs_i not in init_cum_tabs:
                            init_cum_tabs.append(hs_i)
                if isinstance(validated.get("visible_look_events"), list):
                    stamped_init: list[dict[str, Any]] = []
                    for ev_i in validated["visible_look_events"]:
                        if isinstance(ev_i, dict):
                            ev_cp = dict(ev_i)
                            ev_existing_tabs = [
                                str(h).strip() for h in (ev_cp.get("tabular_hashes") or []) if str(h).strip()
                            ]
                            if not ev_existing_tabs and cur_asset_tab:
                                ev_cp["tabular_hashes"] = list(cur_asset_tab)
                                ev_existing_tabs = list(cur_asset_tab)
                            for eh_i in ev_existing_tabs:
                                if eh_i not in init_cum_tabs:
                                    init_cum_tabs.append(eh_i)
                            stamped_init.append(ev_cp)
                    validated["visible_look_events"] = stamped_init
                if init_cum_tabs:
                    validated["historical_tabular_hashes"] = init_cum_tabs
            if prev is not None:
                # Reconcile ALL prior non-superseded records for pid (handling any historical duplicates) & retain cumulative exposure (E-P0-05 A)!
                cum_tab_hashes: list[str] = []
                for m_prev in matches:
                    for h_src in (
                        m_prev.get("historical_tabular_hashes") or [],
                        m_prev.get("tabular_file_hashes") or [],
                    ):
                        for h_val in h_src:
                            hs = str(h_val).strip()
                            if _is_valid_sha256_digest(hs) and hs not in cum_tab_hashes:
                                cum_tab_hashes.append(hs)
                    for ev_mp in (m_prev.get("visible_look_events") or []):
                        if isinstance(ev_mp, dict):
                            for eh_mp in _extract_valid_sha256_digests(ev_mp.get("tabular_hashes")):
                                if eh_mp not in cum_tab_hashes:
                                    cum_tab_hashes.append(eh_mp)
                for h_src_new in (
                    validated.get("historical_tabular_hashes") or [],
                    validated.get("tabular_file_hashes") or [],
                ):
                    for h_val in h_src_new:
                        hs = str(h_val).strip()
                        if _is_valid_sha256_digest(hs) and hs not in cum_tab_hashes:
                            cum_tab_hashes.append(hs)

                cum_look_ids: list[str] = []
                saw_vid_field = "visible_look_ids" in validated
                for m_prev in matches:
                    if "visible_look_ids" in m_prev:
                        saw_vid_field = True
                    for lid in (m_prev.get("visible_look_ids") or []):
                        ls = str(lid).strip()
                        if ls and ls not in cum_look_ids:
                            cum_look_ids.append(ls)
                for lid in (validated.get("visible_look_ids") or []):
                    ls = str(lid).strip()
                    if ls and ls not in cum_look_ids:
                        cum_look_ids.append(ls)
                max_prev_looks = max((int(m_prev.get("looks_taken", 0) or 0) for m_prev in matches), default=0)
                if saw_vid_field:
                    validated["visible_look_ids"] = cum_look_ids
                    validated["looks_taken"] = max(int(validated.get("looks_taken", 0) or 0), max_prev_looks, len(cum_look_ids))
                elif "looks_taken" in validated or any("looks_taken" in m_prev for m_prev in matches):
                    validated["looks_taken"] = max(int(validated.get("looks_taken", 0) or 0), max_prev_looks)

                ev_by_id: dict[str, dict[str, Any]] = {}
                for m_prev in matches:
                    mp_tab_list = _extract_valid_sha256_digests(m_prev.get("tabular_file_hashes"))
                    mp_hist_list = _extract_valid_sha256_digests(m_prev.get("historical_tabular_hashes"))
                    mp_single_ver_tab = (
                        mp_tab_list if (mp_tab_list and (not mp_hist_list or set(mp_hist_list) == set(mp_tab_list))) else []
                    )
                    if isinstance(m_prev.get("visible_look_events"), list):
                        for ev_prev in m_prev["visible_look_events"]:
                            if isinstance(ev_prev, dict) and str(ev_prev.get("look_id") or "").strip():
                                lid_p = str(ev_prev["look_id"]).strip()
                                ev_p_cp = dict(ev_prev)
                                clean_ev_p_tabs = _extract_valid_sha256_digests(ev_p_cp.get("tabular_hashes"))
                                if clean_ev_p_tabs:
                                    ev_p_cp["tabular_hashes"] = clean_ev_p_tabs
                                elif mp_single_ver_tab:
                                    ev_p_cp["tabular_hashes"] = list(mp_single_ver_tab)
                                else:
                                    ev_p_cp.pop("tabular_hashes", None)
                                ev_by_id[lid_p] = ev_p_cp
                if isinstance(validated.get("visible_look_events"), list):
                    for ev_new in validated["visible_look_events"]:
                        if isinstance(ev_new, dict) and str(ev_new.get("look_id") or "").strip():
                            lid_n = str(ev_new["look_id"]).strip()
                            ev_n_cp = dict(ev_new)
                            clean_new_tabs = _extract_valid_sha256_digests(ev_n_cp.get("tabular_hashes"))
                            for nh_i in clean_new_tabs:
                                if nh_i not in cum_tab_hashes:
                                    cum_tab_hashes.append(nh_i)
                            if lid_n in ev_by_id:
                                # Never overwrite a prior event's recorded dataset-version association with a later version's hash (E-P0-05 A)!
                                prev_ev_tabs = _extract_valid_sha256_digests(ev_by_id[lid_n].get("tabular_hashes"))
                                if prev_ev_tabs:
                                    ev_n_cp["tabular_hashes"] = prev_ev_tabs
                                elif clean_new_tabs:
                                    ev_n_cp["tabular_hashes"] = clean_new_tabs
                                elif cur_asset_tab:
                                    ev_n_cp["tabular_hashes"] = list(cur_asset_tab)
                                ev_by_id[lid_n] = ev_n_cp
                            else:
                                if clean_new_tabs:
                                    ev_n_cp["tabular_hashes"] = clean_new_tabs
                                elif cur_asset_tab:
                                    ev_n_cp["tabular_hashes"] = list(cur_asset_tab)
                                ev_by_id[lid_n] = ev_n_cp
                if ev_by_id:
                    validated["visible_look_events"] = list(ev_by_id.values())
                if cum_tab_hashes:
                    validated["historical_tabular_hashes"] = cum_tab_hashes

                unres_candidates = [m_prev.get("unresolved_aggregate_looks") for m_prev in matches if m_prev.get("unresolved_aggregate_looks") is not None]
                new_unres = validated.get("unresolved_aggregate_looks")
                if unres_candidates or new_unres is not None:
                    try:
                        max_prev_unres = max((int(u or 0) for u in unres_candidates), default=0)
                        validated["unresolved_aggregate_looks"] = max(max_prev_unres, int(new_unres or 0))
                    except (TypeError, ValueError):
                        raise ValueError("unresolved_aggregate_looks must be a non-negative integer (E-P0-05).") from None

                same_state = (
                    len(matches) == 1
                    and prev.get("manifest_sha256") == validated.get("manifest_sha256")
                    and prev.get("file_hashes") == validated.get("file_hashes")
                    and prev.get("tabular_file_hashes") == validated.get("tabular_file_hashes")
                    and prev.get("historical_tabular_hashes") == validated.get("historical_tabular_hashes")
                    and prev.get("looks_taken") == validated.get("looks_taken")
                    and prev.get("visible_look_ids") == validated.get("visible_look_ids")
                    and prev.get("visible_look_events") == validated.get("visible_look_events")
                    and prev.get("unresolved_aggregate_looks") == validated.get("unresolved_aggregate_looks")
                    and prev.get("row_count") == validated.get("row_count")
                )
                if same_state:
                    return prev
                validated["supersedes"] = prev.get("record_id")
                if len(matches) > 1:
                    validated["supersedes_all"] = [str(m.get("record_id")) for m in matches if m.get("record_id")]
            return self._append_record_unlocked("research_assets", validated)

    @staticmethod
    def _check_csv_for_record_id(csv_path: Path, target_id: str) -> str:
        """Return 'PRESENT' | 'ABSENT' | 'UNREADABLE' so locked unrelated CSV views never cause false purge failure (E-P1-10, E-P2-03)."""
        if not csv_path.is_file():
            return "ABSENT"
        try:
            text = csv_path.read_text(encoding="utf-8-sig", errors="replace")
            reader = csv.DictReader(io.StringIO(text))
            for row in reader:
                if str(row.get("record_id") or "").strip() == target_id:
                    return "PRESENT"
        except (OSError, csv.Error):
            return "UNREADABLE"
        return "ABSENT"

    def purge(self, record_id: str) -> dict[str, Any]:
        """Physically delete an exact record ID ONLY from a recognized memory store (E-P0-01..03, E-P1-10, E-P2-03)."""
        target_id = str(record_id or "").strip()
        if not target_id:
            raise ValueError("record_id must be non-empty for memory purge.")
        removed_count = 0
        tables_touched: list[str] = []
        if not self.memory_dir.exists():
            return {"purged_id": target_id, "removed_count": 0, "tables_touched": []}

        # Validate recognized memory-store schema BEFORE creating .memory.lock or modifying any file (E-P0-01)!
        self._require_recognized_memory_store("memory purge")

        with _MemoryFileLock(self.memory_dir):
            self._require_recognized_memory_store("memory purge")
            # Pass 1: Strictly parse and validate ALL 9 authoritative JSONL tables BEFORE mutating any file (E-P0-02)!
            parsed_tables: dict[str, list[tuple[bytes, dict[str, Any]]]] = {}
            total_id_hits = 0
            for tbl in MEMORY_TABLES_9:
                jpath = self.memory_dir / f"{tbl}.jsonl"
                if jpath.is_file():
                    entries = self._read_table_physical_lines(jpath, strict=True)
                    parsed_tables[tbl] = entries
                    total_id_hits += sum(1 for _b, r in entries if str(r.get("record_id") or "") == target_id)

            if total_id_hits > 1:
                raise OrchestrationError(
                    f"Duplicate record_id '{target_id}' found ({total_id_hits} copies) across memory tables; "
                    "aborting destructive purge to prevent collateral deletion (E-P0-03)."
                )

            # Pass 2: Rewrite ONLY tables containing target_id or supersedes==target_id, preserving untouched record contents!
            target_csv_tables: list[str] = []
            for tbl, entries in parsed_tables.items():
                jpath = self.memory_dir / f"{tbl}.jsonl"
                csv_path = self.memory_dir / f"{tbl}.csv"
                out_chunks: list[bytes] = []
                table_mutated = False
                for orig_b, r in entries:
                    if str(r.get("record_id") or "") == target_id:
                        removed_count += 1
                        table_mutated = True
                        old_sup = str(r.get("supersedes") or "").strip()
                        old_sup_all = [str(s).strip() for s in (r.get("supersedes_all") or []) if str(s).strip()]
                        if old_sup or old_sup_all:
                            tomb: dict[str, Any] = {
                                "record_id": f"TOMB-{uuid.uuid4().hex[:8]}",
                                "is_tombstone": True,
                                "supersedes": old_sup or (old_sup_all[-1] if old_sup_all else None),
                                "recorded_utc": utc_now_iso(),
                            }
                            if old_sup_all:
                                tomb["supersedes_all"] = old_sup_all
                            out_chunks.append((json.dumps(tomb, ensure_ascii=False, sort_keys=True) + "\n").encode("utf-8"))
                        continue
                    sup_all_list = [str(s).strip() for s in (r.get("supersedes_all") or []) if str(s).strip()]
                    if str(r.get("supersedes") or "") == target_id or target_id in sup_all_list:
                        row_copy = dict(r)
                        if str(row_copy.get("supersedes") or "") == target_id:
                            row_copy["supersedes"] = None
                        if target_id in sup_all_list:
                            rem_sup = [s for s in sup_all_list if s != target_id]
                            if rem_sup:
                                row_copy["supersedes_all"] = rem_sup
                            else:
                                row_copy.pop("supersedes_all", None)
                        table_mutated = True
                        out_chunks.append((json.dumps(row_copy, ensure_ascii=False, sort_keys=True) + "\n").encode("utf-8"))
                    else:
                        out_chunks.append(orig_b + b"\n")

                if table_mutated:
                    if tbl not in tables_touched:
                        tables_touched.append(tbl)
                    target_csv_tables.append(tbl)
                    payload_bytes = b"".join(out_chunks)
                    fd, tmp_name = tempfile.mkstemp(prefix=f".{tbl}.", suffix=".tmp", dir=str(self.memory_dir))
                    tmp_path = Path(tmp_name)
                    try:
                        with os.fdopen(fd, "wb") as handle:
                            handle.write(payload_bytes)
                            handle.flush()
                            os.fsync(handle.fileno())
                        os.replace(tmp_path, jpath)
                    finally:
                        if tmp_path.exists():
                            try:
                                tmp_path.unlink()
                            except OSError:
                                pass
                else:
                    csv_chk = self._check_csv_for_record_id(csv_path, target_id)
                    if csv_chk == "PRESENT":
                        target_csv_tables.append(tbl)
                    elif csv_chk == "UNREADABLE":
                        # Unrelated locked CSV view: mark pending synchronization without aborting purge of another table (E-P1-10)
                        if csv_path.name not in self.view_sync_pending:
                            self.view_sync_pending.append(csv_path.name)
                        self._update_index_pending_views(csv_path.name, pending=True)

            # Pass 3: Refresh target table CSV view(s) FIRST, then best-effort retry unrelated pending CSV views (E-P1-10)
            for tbl in target_csv_tables:
                jpath = self.memory_dir / f"{tbl}.jsonl"
                csv_path = self.memory_dir / f"{tbl}.csv"
                if tbl not in tables_touched:
                    tables_touched.append(tbl)
                csv_refreshed = self._refresh_csv_view(tbl) if jpath.is_file() else True
                if not csv_refreshed or self._check_csv_for_record_id(csv_path, target_id) != "ABSENT":
                    raise OrchestrationError(
                        f"Purged '{target_id}' from {tbl}.jsonl, but {tbl}.csv is locked and still holds stale record '{target_id}'; "
                        f"close {tbl}.csv and retry purge."
                    )

            idx_now = self._load_index_raw(strict=False)
            pending_views = set(idx_now.get("view_sync_pending") or []) | set(self.view_sync_pending)
            for tbl in MEMORY_TABLES_9:
                if tbl in target_csv_tables:
                    continue
                if f"{tbl}.csv" in pending_views and (self.memory_dir / f"{tbl}.jsonl").is_file():
                    self._refresh_csv_view(tbl)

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
                val_str = json.dumps(rec.get(base_key, {}), ensure_ascii=False, sort_keys=True)
            elif isinstance(rec.get(col), (list, dict)):
                val_str = json.dumps(rec.get(col), ensure_ascii=False, sort_keys=True)
            else:
                raw_v = rec.get(col, "")
                val_str = "" if raw_v is None else str(raw_v)
            if val_str and col != "record_id" and val_str[0] in {"=", "+", "-", "@", "\t", "\r"}:
                val_str = "'" + val_str
            out[col] = val_str
        return out

    def inspect_summary(self, *, current_project_id: str | None = None) -> dict[str, Any]:
        """Return structured summary of memory status using authoritative index.json view_sync_pending (E-P1-10)."""
        enabled = self.is_enabled()
        counts: dict[str, int] = {}
        disk_pending: list[str] = []
        has_disk_index = False
        if self.memory_dir.is_dir():
            for tbl in MEMORY_TABLES_9:
                counts[tbl] = len(self.active_records(tbl, current_project_id=current_project_id))
            if self.index_path.is_file():
                idx_disk = self._load_index_raw(strict=False)
                if self._is_recognized_memory_index(idx_disk):
                    has_disk_index = True
                    disk_pending = [str(v) for v in (idx_disk.get("view_sync_pending") or []) if v]
        else:
            counts = {tbl: 0 for tbl in MEMORY_TABLES_9}
        merged_pending = sorted(set(disk_pending)) if has_disk_index else sorted(set(self.view_sync_pending))
        self.view_sync_pending = list(merged_pending)
        return {
            "enabled": enabled,
            "memory_dir_configured": self.memory_dir.is_dir(),
            "table_counts": counts,
            "view_sync_pending": merged_pending,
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
        temporal_grain: str | None = None,
        spatial_grain: str | None = None,
        structural_signatures: list[str] | None = None,
    ) -> dict[str, Any]:
        """Convert a dataset's variable dictionary and sampling design into unit-checked tags without losing multi-column mappings (E-P1-03, E-P1-04)."""
        resolved_concepts: dict[str, dict[str, Any]] = {}
        resolved_concepts_all: dict[str, list[dict[str, Any]]] = {}
        ambiguous_variables: list[dict[str, Any]] = []
        unit_mismatches: list[dict[str, Any]] = []

        for var in variables:
            vname = str(var.get("name") or var.get("column") or "").strip()
            vunit = var.get("unit") or var.get("units")
            vdesc = var.get("description") or var.get("construct")
            if not vname:
                continue
            norm = normalize_variable_with_unit(vname, str(vunit) if vunit is not None else None, vdesc)
            if "observed_periods" in var:
                norm["observed_periods"] = var.get("observed_periods")
                norm["table_periods_checked"] = True
            elif var.get("table_periods_checked") is True:
                norm["observed_periods"] = None
                norm["table_periods_checked"] = True
            if norm["resolved_concept"] is not None:
                cname = str(norm["resolved_concept"])
                resolved_concepts_all.setdefault(cname, []).append(norm)
                existing_best = resolved_concepts.get(cname)
                new_p = int(norm["observed_periods"]) if _is_positive_bounded_int(norm.get("observed_periods")) else -1
                old_p = (
                    int(existing_best["observed_periods"])
                    if (existing_best is not None and _is_positive_bounded_int(existing_best.get("observed_periods")))
                    else -1
                )
                if (
                    existing_best is None
                    or (norm.get("unit_verified") and not existing_best.get("unit_verified"))
                    or (bool(norm.get("unit_verified")) == bool(existing_best.get("unit_verified")) and new_p > old_p)
                ):
                    resolved_concepts[cname] = norm
            elif norm["status"] == "UNIT_MISMATCH":
                unit_mismatches.append(norm)
            else:
                ambiguous_variables.append(norm)

        return {
            "resolved_concepts": resolved_concepts,
            "resolved_concepts_all": resolved_concepts_all,
            "ambiguous_variables": ambiguous_variables,
            "unit_mismatches": unit_mismatches,
            "design_tags": {_normalize_token(t) for t in (design_tags or []) if str(t).strip()},
            "independent_unit_type": _normalize_token(independent_unit_type or ""),
            "n_independent_units": n_independent_units,
            "temporal_periods": temporal_periods,
            "temporal_span": str(temporal_span or "").strip(),
            "temporal_grain": _normalize_token(temporal_grain or ""),
            "spatial_grain": _normalize_token(spatial_grain or ""),
            "structural_signatures": {_normalize_token(s) for s in (structural_signatures or []) if str(s).strip()},
        }

    @staticmethod
    def _anonymize_look_identifier(raw_lid: str, *, hide_project_id: bool, raw_pid: str, raw_rec_id: str) -> str:
        """Redact private PROJECT_ONLY project/record IDs inside inherited look identifiers via validated opaque digest (E1-R2-P0-01 A)."""
        clean_lid = str(raw_lid or "").strip()
        if not clean_lid or not hide_project_id:
            return clean_lid
        valid_opaque_re = re.compile(
            r"^(?:REDACTED_PRJ_[0-9a-f]{10}:LOOK_[0-9a-f]{10}|REDACTED_PRJ_OPAQUE:[0-9a-f]{12})$"
        )
        if (
            valid_opaque_re.fullmatch(clean_lid)
            and (not raw_pid or raw_pid not in clean_lid)
            and (not raw_rec_id or raw_rec_id not in clean_lid)
        ):
            # Verified complete opaque format from an earlier inheritance cycle: keep ONE stable identity (E-P0-05 B, E1-R2-P0-01 A)
            return clean_lid
        opaque_proj = "REDACTED_PRJ_" + sha256_text(f"eco_proj_only:{raw_pid or raw_rec_id}")[:10]
        opaque_evt = "LOOK_" + sha256_text(f"eco_look_evt:{clean_lid}")[:10]
        candidate = f"{opaque_proj}:{opaque_evt}"
        if (raw_pid and raw_pid in candidate) or (raw_rec_id and raw_rec_id in candidate):
            candidate = "REDACTED_PRJ_OPAQUE:" + sha256_text(clean_lid)[:12]
        return candidate

    @staticmethod
    def _redact_restricted_token(raw_val: Any, *, hide_project_id: bool, raw_pid: str, raw_rec_id: str) -> str:
        """Replace any event attribute string embedding a PROJECT_ONLY project/record identifier with a stable opaque token (E1-R2-P0-01)."""
        s_val = str(raw_val or "").strip()
        if not s_val or not hide_project_id:
            return s_val
        if (raw_pid and raw_pid in s_val) or (raw_rec_id and raw_rec_id in s_val) or re.search(r"\bprj_[A-Za-z0-9_]+", s_val):
            return "REDACTED_LINEAGE_" + sha256_text(f"eco_lineage:{s_val}")[:10]
        return s_val

    def check_dataset_independence(
        self,
        asset_fingerprint: dict[str, Any],
        *,
        current_project_id: str | None = None,
    ) -> dict[str, Any]:
        """Detect exact tabular hash matches or fuzzy re-exports, redacting PROJECT_ONLY IDs and preserving exposure attributes (E-P0-05, E1-R2-P0-01, E-P1-06..08)."""
        if not self.is_enabled():
            return {
                "independent": None,
                "status": "NOT_CHECKED",
                "match_kind": "MEMORY_DISABLED",
                "matched_project_ids": [],
                "inherited_looks": 0,
                "inherited_look_ids": [],
                "inherited_look_events": [],
                "exposure_unknown": False,
                "warnings": [],
            }

        cur_rows = int(asset_fingerprint.get("row_count", 0) or 0)
        cur_units = {
            _canonicalize_unit_id(str(u))
            for u in (asset_fingerprint.get("unit_ids") or [])
            if _canonicalize_unit_id(str(u))
        }
        cur_concepts = {
            _normalize_token(c)
            for c in (asset_fingerprint.get("resolved_concepts") or asset_fingerprint.get("columns") or [])
            if str(c).strip()
        }
        cur_span = str(asset_fingerprint.get("temporal_span", "")).strip()

        # Keep analytical tabular hashes strictly separate from non-tabular README/protocol hashes (E-P1-07)
        cur_tab_hashes = {str(h) for h in (asset_fingerprint.get("tabular_file_hashes") or []) if h}
        if not cur_tab_hashes and isinstance(asset_fingerprint.get("files"), dict):
            for rel_k, finfo in asset_fingerprint["files"].items():
                if isinstance(finfo, dict) and finfo.get("sha256"):
                    if Path(str(rel_k)).suffix.lower() in {".csv", ".tsv", ".xlsx"}:
                        cur_tab_hashes.add(str(finfo["sha256"]))
        cur_legacy_hashes: set[str] = set()
        if not cur_tab_hashes and "tabular_file_hashes" not in asset_fingerprint and "files" not in asset_fingerprint:
            if asset_fingerprint.get("manifest_sha256"):
                cur_legacy_hashes.add(str(asset_fingerprint["manifest_sha256"]))
            for fh in asset_fingerprint.get("file_hashes", []) or []:
                if fh:
                    cur_legacy_hashes.add(str(fh))

        if not (cur_tab_hashes or cur_legacy_hashes or cur_rows > 0 or cur_units or cur_concepts):
            return {
                "independent": None,
                "status": "INSUFFICIENT_INFORMATION",
                "match_kind": "NONE",
                "matched_project_ids": [],
                "inherited_looks": 0,
                "inherited_look_ids": [],
                "inherited_look_events": [],
                "exposure_unknown": True,
                "warnings": [],
            }

        matched_projects: set[str] = set()
        match_kinds: set[str] = set()
        distinct_look_ids: dict[str, str] = {}
        distinct_look_events: dict[str, dict[str, Any]] = {}
        aggregate_legacy_counts: list[int] = []
        exposure_unknown = False
        saw_unresolved_generic_overlap = False
        warnings: list[str] = []
        generic_unit_re = re.compile(r"^(?:p|plt|plot|s|site|u|unit|b|blk|block|t|tr|id|row|obs|rep|m|c)?[_-]?0*\d+$", re.IGNORECASE)

        def _accumulate_asset_looks(
            rec_obj: dict[str, Any],
            *,
            is_hidden: bool,
            raw_pid_val: str,
            raw_rec_val: str,
            matched_tabular_hashes: set[str] | None = None,
            all_asset_tab_hashes: set[str] | None = None,
            is_fuzzy: bool = False,
        ) -> None:
            nonlocal exposure_unknown
            # Unresolved aggregate exposure preserved at handoff is carried separately from identifiable events (E-P0-05 C, D)!
            try:
                unresolved_cnt = int(rec_obj.get("unresolved_aggregate_looks") or 0)
            except (TypeError, ValueError):
                unresolved_cnt = 0
                exposure_unknown = True
            if unresolved_cnt > 0:
                aggregate_legacy_counts.append(unresolved_cnt)
                exposure_unknown = True

            raw_events = rec_obj.get("visible_look_events")
            explicit_ids = rec_obj.get("visible_look_ids")
            lk_raw = rec_obj.get("looks_taken")
            has_lk_cnt = lk_raw is not None
            try:
                lk_cnt = max(0, int(lk_raw)) if (has_lk_cnt and not isinstance(lk_raw, bool)) else 0
            except (TypeError, ValueError):
                lk_cnt = 0
                exposure_unknown = True

            has_other_versions = bool(
                matched_tabular_hashes
                and all_asset_tab_hashes
                and bool(all_asset_tab_hashes - matched_tabular_hashes)
            )
            redact_kw = {"hide_project_id": is_hidden, "raw_pid": raw_pid_val, "raw_rec_id": raw_rec_val}
            seen_orig_event_lids: set[str] = set()
            excluded_orig_lids: set[str] = set()
            asset_matched_safe_lids: set[str] = set()

            if isinstance(raw_events, list):
                for ev in raw_events:
                    if not isinstance(ev, dict):
                        continue
                    orig_lid = str(ev.get("look_id") or "").strip()
                    if not orig_lid:
                        continue
                    seen_orig_event_lids.add(orig_lid)
                    raw_ev_tabs = [str(h).strip() for h in (ev.get("tabular_hashes") or []) if str(h).strip()]
                    # Transferable event digests MUST be validated 64-hex SHA-256 hashes (never arbitrary metadata strings, E1-R2-P0-01 B)!
                    valid_ev_tabs = _extract_valid_sha256_digests(raw_ev_tabs)
                    if matched_tabular_hashes and raw_ev_tabs:
                        # Match against validated digests (or exact internal digest tokens if non-hidden legacy)
                        cmp_tabs = set(valid_ev_tabs) if valid_ev_tabs else set(raw_ev_tabs)
                        if not (cmp_tabs & matched_tabular_hashes):
                            excluded_orig_lids.add(orig_lid)
                            continue
                    elif is_fuzzy and has_other_versions and not raw_ev_tabs:
                        # Unattributed historical event on a multi-version asset matched only by latest snapshot fuzzy structure (E-P0-05 B)
                        exposure_unknown = True

                    safe_lid = self._anonymize_look_identifier(
                        orig_lid,
                        hide_project_id=is_hidden,
                        raw_pid=raw_pid_val,
                        raw_rec_id=raw_rec_val,
                    )
                    asset_matched_safe_lids.add(safe_lid)
                    distinct_look_ids.setdefault(safe_lid, safe_lid)
                    raw_ev_vars = ev.get("variables")
                    safe_ev_vars = (
                        [str(v) for v in raw_ev_vars if isinstance(v, (str, int, float)) and not isinstance(v, bool)]
                        if isinstance(raw_ev_vars, list)
                        else ["*"]
                    )
                    if raw_ev_vars is not None and not isinstance(raw_ev_vars, list):
                        exposure_unknown = True
                    raw_ev_lin = ev.get("data_lineage_ids")
                    safe_ev_lin = (
                        [str(li) for li in raw_ev_lin if isinstance(li, (str, int, float)) and not isinstance(li, bool)]
                        if isinstance(raw_ev_lin, list)
                        else ["discovery"]
                    )
                    if raw_ev_lin is not None and not isinstance(raw_ev_lin, list):
                        exposure_unknown = True
                    ev_out: dict[str, Any] = {
                        "look_id": safe_lid,
                        "partition": self._redact_restricted_token(ev.get("partition") or "discovery", **redact_kw),
                        "variables": [
                            self._redact_restricted_token(v, **redact_kw) for v in (safe_ev_vars or ["*"])
                        ],
                        "data_lineage_ids": [
                            self._redact_restricted_token(li, **redact_kw)
                            for li in (safe_ev_lin or ["discovery"])
                        ],
                        "kind": self._redact_restricted_token(ev.get("kind") or "INHERITED_PRIOR_PROJECT_LOOK", **redact_kw),
                    }
                    if valid_ev_tabs:
                        ev_out["tabular_hashes"] = valid_ev_tabs
                    distinct_look_events.setdefault(safe_lid, ev_out)

            if isinstance(explicit_ids, list):
                for lid_item in explicit_ids:
                    orig_lid = str(lid_item).strip()
                    if not orig_lid or orig_lid in seen_orig_event_lids or orig_lid in excluded_orig_lids:
                        continue
                    if is_fuzzy and has_other_versions:
                        # Unattributed ID on multi-version asset cannot be assigned to latest fuzzy snapshot without marking uncertainty (E-P0-05 B)
                        exposure_unknown = True
                        continue
                    safe_lid = self._anonymize_look_identifier(
                        orig_lid,
                        hide_project_id=is_hidden,
                        raw_pid=raw_pid_val,
                        raw_rec_id=raw_rec_val,
                    )
                    asset_matched_safe_lids.add(safe_lid)
                    distinct_look_ids.setdefault(safe_lid, safe_lid)
                    distinct_look_events.setdefault(
                        safe_lid,
                        {
                            "look_id": safe_lid,
                            "partition": "all",
                            "variables": ["*"],
                            "data_lineage_ids": ["*"],
                            "kind": "INHERITED_PRIOR_PROJECT_LOOK",
                        },
                    )

            # Reconcile aggregate looks_taken against identifiable + version-excluded counts so empty/partial event lists NEVER drop legacy counts (E-P0-05 C, D)!
            total_accounted = len(asset_matched_safe_lids) + len(excluded_orig_lids)
            if has_lk_cnt:
                if lk_cnt > total_accounted:
                    unattributed_gap = lk_cnt - total_accounted
                    if is_fuzzy and has_other_versions:
                        exposure_unknown = True
                    else:
                        aggregate_legacy_counts.append(len(asset_matched_safe_lids) + unattributed_gap)
                        exposure_unknown = True
            elif not isinstance(raw_events, list) and not isinstance(explicit_ids, list):
                exposure_unknown = True

        for asset in self._all_non_superseded_raw("research_assets"):
            raw_pid = str(asset.get("project_id", ""))
            raw_rec_id = str(asset.get("record_id", ""))
            if current_project_id and raw_pid == current_project_id:
                continue
            is_hidden_proj = (
                asset.get("confidentiality") == "PROJECT_ONLY"
                and (not current_project_id or raw_pid != current_project_id)
            )
            pid = "REDACTED_PROJECT_ONLY_ASSET" if is_hidden_proj else (raw_pid or "unknown_prior_project")
            rec_label = "REDACTED_MEMORY_ASSET" if is_hidden_proj else raw_rec_id

            latest_asset_tab_hashes = set(_extract_valid_sha256_digests(asset.get("tabular_file_hashes")))
            event_level_tab_hashes: set[str] = set()
            for ev_a in (asset.get("visible_look_events") or []):
                if isinstance(ev_a, dict):
                    event_level_tab_hashes.update(_extract_valid_sha256_digests(ev_a.get("tabular_hashes")))

            prev_tab_hashes = (
                set(_extract_valid_sha256_digests(asset.get("tabular_file_hashes")))
                | set(_extract_valid_sha256_digests(asset.get("historical_tabular_hashes")))
                | set(_extract_valid_sha256_digests(asset.get("looked_fingerprints")))
                | event_level_tab_hashes
            )
            if not prev_tab_hashes and isinstance(asset.get("files"), dict):
                for rel_p, finfo_p in asset["files"].items():
                    if isinstance(finfo_p, dict) and _is_valid_sha256_digest(finfo_p.get("sha256")):
                        if Path(str(rel_p)).suffix.lower() in {".csv", ".tsv", ".xlsx", ".xls"}:
                            prev_tab_hashes.add(str(finfo_p["sha256"]).strip())
                            latest_asset_tab_hashes.add(str(finfo_p["sha256"]).strip())
            prev_legacy_hashes: set[str] = set()
            if not prev_tab_hashes and "tabular_file_hashes" not in asset and "files" not in asset:
                if asset.get("manifest_sha256"):
                    prev_legacy_hashes.add(str(asset["manifest_sha256"]))
                for h in asset.get("file_hashes", []) or []:
                    if h:
                        prev_legacy_hashes.add(str(h))

            raw_prev_rows = asset.get("row_count", 0)
            if isinstance(raw_prev_rows, bool) or not isinstance(raw_prev_rows, (int, float)):
                prev_rows = 0
                exposure_unknown = True
            else:
                try:
                    prev_rows = max(0, int(raw_prev_rows))
                except (TypeError, ValueError, OverflowError):
                    prev_rows = 0
                    exposure_unknown = True
            matched_tab = (cur_tab_hashes & prev_tab_hashes) if (cur_tab_hashes and prev_tab_hashes) else set()
            exact_tab_hit = bool(matched_tab)
            cur_man_sha = str(asset_fingerprint.get("manifest_sha256") or "").strip()
            prev_man_sha = str(asset.get("manifest_sha256") or "").strip()
            manifest_exact_same = bool(cur_man_sha and prev_man_sha and cur_man_sha == prev_man_sha)
            legacy_rows_consistent = (cur_rows == prev_rows) if (cur_rows > 0 and prev_rows > 0) else True
            # When one side supplies verified tabular_file_hashes (zero README/protocol hashes!) and the other is a legacy record
            # lacking tabular_file_hashes, overlapping a verified tabular hash against the legacy record's hashes cannot
            # false-match a shared protocol. When BOTH sides lack classified tabular_file_hashes, require exact manifest_sha256;
            # unclassified bare file_hashes alone produce INSUFFICIENT_INFORMATION rather than definitive EXACT_FINGERPRINT (E-P1-07 B)!
            one_side_verified_tab_vs_legacy = bool(
                (bool(cur_tab_hashes) and not prev_tab_hashes and "tabular_file_hashes" not in asset and bool(cur_tab_hashes & prev_legacy_hashes))
                or (bool(prev_tab_hashes) and not cur_tab_hashes and "tabular_file_hashes" not in asset_fingerprint and bool(prev_tab_hashes & cur_legacy_hashes))
            )
            both_legacy_strict_hit = bool(
                (not cur_tab_hashes and not prev_tab_hashes)
                and ("tabular_file_hashes" not in asset_fingerprint)
                and ("tabular_file_hashes" not in asset)
                and legacy_rows_consistent
                and manifest_exact_same
            )
            exact_legacy_hit = one_side_verified_tab_vs_legacy or both_legacy_strict_hit
            if (
                not exact_tab_hit
                and not exact_legacy_hit
                and (not cur_tab_hashes and not prev_tab_hashes)
                and bool(cur_legacy_hashes & prev_legacy_hashes)
            ):
                saw_unresolved_generic_overlap = True
            if exact_tab_hit or exact_legacy_hit:
                matched_projects.add(pid)
                match_kinds.add("EXACT_FINGERPRINT")
                _accumulate_asset_looks(
                    asset,
                    is_hidden=is_hidden_proj,
                    raw_pid_val=raw_pid,
                    raw_rec_val=raw_rec_id,
                    matched_tabular_hashes=(matched_tab if exact_tab_hit else None),
                    all_asset_tab_hashes=prev_tab_hashes,
                    is_fuzzy=False,
                )
                warnings.append(
                    f"Exact tabular/manifest hash matches prior memory asset {rec_label} ({pid})."
                )
                continue

            # Fuzzy re-export check: require verified identifiers or temporal-span provenance (missing IDs + missing span -> INSUFFICIENT_INFORMATION, E-P1-07 A)!
            prev_units = {
                _canonicalize_unit_id(str(u))
                for u in (asset.get("unit_ids") or [])
                if _canonicalize_unit_id(str(u))
            }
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
            both_have_units = bool(cur_units and prev_units)
            both_have_concepts = bool(cur_concepts and prev_concepts)
            both_have_span = bool(cur_span and prev_span)
            both_have_disjoint_tab_hashes = bool(cur_tab_hashes and prev_tab_hashes and not (cur_tab_hashes & prev_tab_hashes))

            unit_jacc = (
                len(cur_units & prev_units) / len(cur_units | prev_units)
                if both_have_units
                else 0.0
            )
            concept_jacc = (
                len(cur_concepts & prev_concepts) / len(cur_concepts | prev_concepts)
                if both_have_concepts
                else 0.0
            )
            shared_units = cur_units & prev_units
            all_shared_units_generic = bool(shared_units) and all(bool(generic_unit_re.match(u)) for u in shared_units)
            span_same = bool(both_have_span and cur_span == prev_span)
            shared_concepts = cur_concepts & prev_concepts
            shared_concept_rarity = sum(
                float((CANONICAL_CONCEPTS.get(c) or {}).get("rarity_weight", 0.7)) for c in shared_concepts
            )
            has_specific_concept_signature = len(shared_concepts) >= 2 and shared_concept_rarity >= 0.75
            generic_units_supported = (not all_shared_units_generic) or (span_same and has_specific_concept_signature)
            if both_have_concepts:
                concepts_compatible = concept_jacc >= 0.50 and generic_units_supported
            else:
                concepts_compatible = (not all_shared_units_generic) or span_same
            if (rows_close or unit_jacc >= 0.70) and all_shared_units_generic and not generic_units_supported:
                saw_unresolved_generic_overlap = True

            missing_ids_and_span_on_either_side = (not both_have_units) and (not both_have_span)
            raw_missing_id_candidate = bool(
                rows_close and concept_jacc >= 0.75 and missing_ids_and_span_on_either_side
            )
            if raw_missing_id_candidate:
                # Weak structural match lacking both unit IDs and temporal span cannot prove shared observations -> INSUFFICIENT_INFORMATION (E-P1-07 A)!
                saw_unresolved_generic_overlap = True

            is_fuzzy_match = (
                (rows_close and unit_jacc >= 0.70 and concepts_compatible and generic_units_supported)
                or (
                    rows_close
                    and concept_jacc >= 0.75
                    and (
                        (span_same and (not both_have_units or generic_units_supported))
                        or (unit_jacc >= 0.40 and generic_units_supported)
                    )
                )
                or (unit_jacc >= 0.85 and concept_jacc >= 0.75 and generic_units_supported)
            )
            if is_fuzzy_match:
                matched_projects.add(pid)
                match_kinds.add("FUZZY_REEXPORT")
                _accumulate_asset_looks(
                    asset,
                    is_hidden=is_hidden_proj,
                    raw_pid_val=raw_pid,
                    raw_rec_val=raw_rec_id,
                    matched_tabular_hashes=(latest_asset_tab_hashes if latest_asset_tab_hashes else None),
                    all_asset_tab_hashes=prev_tab_hashes,
                    is_fuzzy=True,
                )
                warnings.append(
                    f"Fuzzy row/ID/concept overlap suggests re-exported dataset from {rec_label} ({pid})."
                )

        # Also inspect looked_fingerprints stored on scientific_questions (including anonymized PROJECT_ONLY check)
        all_cur_analytical_hashes = cur_tab_hashes | cur_legacy_hashes
        for qrec in self._all_non_superseded_raw("scientific_questions"):
            raw_pid = str(qrec.get("project_id", ""))
            raw_q_rid = str(qrec.get("record_id", ""))
            if current_project_id and raw_pid == current_project_id:
                continue
            is_hidden_q = (
                qrec.get("confidentiality") == "PROJECT_ONLY"
                and (not current_project_id or raw_pid != current_project_id)
            )
            pid = "REDACTED_PROJECT_ONLY_ASSET" if is_hidden_q else (raw_pid or "unknown_prior_project")
            q_label = "REDACTED_MEMORY_QUESTION" if is_hidden_q else raw_q_rid
            q_hashes = {str(h) for h in (qrec.get("looked_fingerprints") or []) if h}
            if all_cur_analytical_hashes and (all_cur_analytical_hashes & q_hashes):
                matched_projects.add(pid)
                match_kinds.add("EXACT_FINGERPRINT")
                _accumulate_asset_looks(qrec, is_hidden=is_hidden_q, raw_pid_val=raw_pid, raw_rec_val=raw_q_rid)
                warnings.append(
                    f"Dataset hash appears in looked_fingerprints of memory question {q_label}."
                )

        if matched_projects:
            kind = "EXACT_FINGERPRINT" if "EXACT_FINGERPRINT" in match_kinds else "FUZZY_REEXPORT"
            sorted_look_ids = sorted(set(distinct_look_ids.values()))
            sorted_events = [distinct_look_events[k] for k in sorted(distinct_look_events)]
            agg_floor = max(aggregate_legacy_counts) if aggregate_legacy_counts else 0
            # Treat legacy aggregate counts as a lower bound unless proven disjoint from identifiable events (E-P0-05 D)!
            unresolved_gap = max(0, agg_floor - len(sorted_look_ids))
            total_inherited = max(len(sorted_look_ids), agg_floor)
            return {
                "independent": False,
                "status": "NOT_INDEPENDENT",
                "match_kind": kind,
                "matched_project_ids": sorted(matched_projects),
                "inherited_looks": total_inherited,
                "inherited_look_ids": sorted_look_ids,
                "inherited_look_events": sorted_events,
                "unresolved_aggregate_looks": unresolved_gap,
                "exposure_unknown": exposure_unknown,
                "warnings": warnings,
            }

        if saw_unresolved_generic_overlap:
            return {
                "independent": None,
                "status": "INSUFFICIENT_INFORMATION",
                "match_kind": "UNRESOLVED_GENERIC_UNIT_OVERLAP",
                "matched_project_ids": [],
                "inherited_looks": 0,
                "inherited_look_ids": [],
                "inherited_look_events": [],
                "exposure_unknown": True,
                "warnings": [
                    "Generic unit identifiers and row count resembled a historical asset without construct or temporal-span verification."
                ],
            }

        return {
            "independent": None,
            "status": "NO_OVERLAP_DETECTED",
            "match_kind": "NONE",
            "matched_project_ids": [],
            "inherited_looks": 0,
            "inherited_look_ids": [],
            "inherited_look_events": [],
            "exposure_unknown": False,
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
                "memory_store_id": "",
                "independence_check": {
                    "independent": None,
                    "status": "NOT_CHECKED",
                    "match_kind": "MEMORY_DISABLED",
                    "matched_project_ids": [],
                    "inherited_looks": 0,
                    "inherited_look_ids": [],
                    "exposure_unknown": False,
                    "warnings": [],
                },
                "question_matches": [],
                "matched_questions": [],
                "anomaly_matches": [],
                "trap_advisories": [],
            }

        live_idx_meta = self._load_index_raw(strict=False)
        active_store_id = str(live_idx_meta.get("store_id") or "").strip()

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
            "memory_store_id": active_store_id,
            "current_project_id": current_project_id,
            "independence_check": indep,
            "question_matches": q_matches,
            "matched_questions": list(q_matches),
            "anomaly_matches": anomaly_matches,
            "trap_advisories": trap_advisories,
        }

    def match_startup_questions(
        self,
        dataset_profile: dict[str, Any],
        *,
        asset_fingerprint: dict[str, Any] | None = None,
        current_project_id: str | None = None,
    ) -> dict[str, Any]:
        """Alias returning unit-checked startup question matches under both matched_questions and question_matches."""
        return self.match_dataset_against_memory(
            dataset_profile,
            asset_fingerprint=asset_fingerprint,
            current_project_id=current_project_id,
        )

    def _evaluate_requires(
        self,
        requires: dict[str, Any],
        dataset_profile: dict[str, Any],
    ) -> dict[str, Any]:
        """Evaluate every mandatory requirement item with strict physical-unit & temporal-grain verification (E-P1-01..05)."""
        if not isinstance(requires, dict) or not requires:
            return {
                "verdict": "NOT_MATCHED",
                "satisfied": [],
                "missing": ["unspecified_requirements"],
                "uncertain": [],
                "rarity_score": 0.0,
            }

        resolved_map: dict[str, dict[str, Any]] = dataset_profile.get("resolved_concepts") or {}
        resolved_all_map: dict[str, list[dict[str, Any]]] = dataset_profile.get("resolved_concepts_all") or {
            k: [v] for k, v in resolved_map.items()
        }
        ambiguous_list: list[dict[str, Any]] = dataset_profile.get("ambiguous_variables") or []
        mismatch_list: list[dict[str, Any]] = dataset_profile.get("unit_mismatches") or []
        design_tags: set[str] = set(dataset_profile.get("design_tags") or set())
        ds_unit_type = str(dataset_profile.get("independent_unit_type") or "")
        ds_n_units = dataset_profile.get("n_independent_units")
        ds_periods = dataset_profile.get("temporal_periods")
        ds_temporal_grain = str(dataset_profile.get("temporal_grain") or "")
        ds_spatial = str(dataset_profile.get("spatial_grain") or "")

        satisfied: list[str] = []
        missing: list[str] = []
        uncertain: list[str] = []
        rarity_score = 0.0

        recognized_top_keys = {
            "constructs",
            "variables",
            "design",
            "independent_unit_type",
            "min_independent_units",
            "temporal",
            "temporal_grain",
            "spatial_grain",
        }
        for uk in sorted(set(requires.keys()) - recognized_top_keys):
            if requires.get(uk) not in (None, "", [], {}):
                uncertain.append(f"unsupported_requirement:{uk}")

        # 1. Required constructs / variables (with mandatory physical unit, container & temporal-period verification, E1-R4-P0-01, E-P1-01..04)
        raw_constructs = requires.get("constructs")
        raw_variables = requires.get("variables")
        req_vars: list[Any] = []
        has_malformed_var_container = False
        for c_key, c_val in (("constructs", raw_constructs), ("variables", raw_variables)):
            if c_val is None:
                continue
            if not isinstance(c_val, (list, tuple)):
                uncertain.append(f"{c_key}:malformed_container")
                has_malformed_var_container = True
            else:
                req_vars.extend(list(c_val))

        matched_construct_periods: list[int | None] = []
        saw_construct_period_scope = False
        recognized_construct_keys = {"concept", "name", "unit", "dimensionless", "temporal_grain", "spatial_grain"}
        for item in req_vars:
            nested_t_grain_item = ""
            nested_s_grain_item = ""
            unsupported_nested_keys: list[str] = []
            if isinstance(item, dict):
                raw_target = str(item.get("concept") or item.get("name") or "").strip()
                req_unit = item.get("unit")
                explicit_dimless = bool(item.get("dimensionless") is True)
                if item.get("temporal_grain") not in (None, ""):
                    nested_t_grain_item = _normalize_token(str(item.get("temporal_grain")))
                if item.get("spatial_grain") not in (None, ""):
                    nested_s_grain_item = _normalize_token(str(item.get("spatial_grain")))
                for nk in sorted(set(item.keys()) - recognized_construct_keys):
                    if item.get(nk) not in (None, "", [], {}):
                        unsupported_nested_keys.append(str(nk))
            elif isinstance(item, str):
                raw_target = item.strip()
                req_unit = None
                explicit_dimless = False
            else:
                uncertain.append("variable:malformed_construct_entry")
                continue
            if not raw_target:
                # Never silently discard malformed construct objects like {'unit': 'mg/L'} (E-P1-04)!
                uncertain.append("variable:malformed_missing_concept")
                continue

            norm_raw_target = _normalize_token(raw_target)
            _req_stem, req_suffix_unit = _split_trailing_unit_suffix_case_aware(raw_target, norm_raw_target)
            has_explicit_req_unit = bool(req_unit is not None and str(req_unit).strip())
            req_unit_fams = classify_unit_families(str(req_unit)) if has_explicit_req_unit else set()
            if has_explicit_req_unit and not req_unit_fams:
                missing.append(f"variable:{norm_raw_target}(unrecognized_required_unit)")
                continue

            # Reject contradictory dimensionless=True accompanied by any dimensional unit or unit suffix (E-P1-01)!
            if explicit_dimless and has_explicit_req_unit and req_unit_fams != {"dimensionless"}:
                missing.append(f"variable:{norm_raw_target}(contradictory_dimensionless_and_dimensional_unit)")
                continue
            if explicit_dimless and req_suffix_unit and classify_unit_families(req_suffix_unit) != {"dimensionless"}:
                missing.append(f"variable:{norm_raw_target}(contradictory_dimensionless_and_unit_suffix)")
                continue

            target_norm = normalize_variable_with_unit(raw_target, str(req_unit) if has_explicit_req_unit else None)
            if target_norm["status"] == "UNIT_MISMATCH":
                missing.append(f"variable:{norm_raw_target}(incompatible_required_unit)")
                continue
            # Transfer inferred unit families from suffix-encoded construct requirements like 'no3_mg_kg' (E-P1-03)!
            if not has_explicit_req_unit and req_suffix_unit:
                suf_req_fams = classify_unit_families(req_suffix_unit)
                if not suf_req_fams:
                    missing.append(f"variable:{norm_raw_target}(unrecognized_required_unit_suffix)")
                    continue
                req_unit_fams = set(target_norm.get("unit_families") or suf_req_fams)

            target_concept = target_norm["resolved_concept"] or norm_raw_target
            concept_spec = CANONICAL_CONCEPTS.get(target_concept)
            is_registered_physical = (
                concept_spec is not None and set(concept_spec["unit_families"]) != {"dimensionless"}
            )
            if explicit_dimless and is_registered_physical:
                missing.append(f"variable:{target_concept}(contradictory_dimensionless_for_physical_concept)")
                continue
            is_dimless_concept = (
                concept_spec is not None and set(concept_spec["unit_families"]) == {"dimensionless"}
            )
            if explicit_dimless and concept_spec is None:
                req_unit_fams = {"dimensionless"}

            # Validate nested per-construct temporal_grain, spatial_grain, and unsupported keys so none disappear silently (E-P1-04)!
            nested_blocked = False
            if nested_t_grain_item:
                norm_ds_tg = _normalize_token(ds_temporal_grain)
                if not norm_ds_tg:
                    uncertain.append(f"variable:{target_concept}(nested_temporal_grain_unverified:{nested_t_grain_item})")
                    nested_blocked = True
                elif norm_ds_tg != nested_t_grain_item:
                    missing.append(f"variable:{target_concept}(nested_temporal_grain_mismatch:{nested_t_grain_item}!=found:{norm_ds_tg})")
                    nested_blocked = True
            if nested_s_grain_item:
                norm_ds_sg = _normalize_token(ds_spatial)
                if not norm_ds_sg:
                    uncertain.append(f"variable:{target_concept}(nested_spatial_grain_unverified:{nested_s_grain_item})")
                    nested_blocked = True
                elif norm_ds_sg != nested_s_grain_item:
                    missing.append(f"variable:{target_concept}(nested_spatial_grain_mismatch:{nested_s_grain_item}!=found:{norm_ds_sg})")
                    nested_blocked = True
            for unk_nk in unsupported_nested_keys:
                uncertain.append(f"variable:{target_concept}(unsupported_nested_requirement:{unk_nk})")
                nested_blocked = True
            if nested_blocked:
                continue

            candidate_ds_entries = list(resolved_all_map.get(target_concept) or [])
            if not candidate_ds_entries and target_concept in resolved_map:
                candidate_ds_entries = [resolved_map[target_concept]]

            if candidate_ds_entries:
                compatible_entries: list[dict[str, Any]] = []
                saw_unverified = False
                saw_unit_mismatch = False
                for ds_entry in candidate_ds_entries:
                    ds_fams = set(ds_entry.get("unit_families") or [])
                    unit_verified = bool(ds_entry.get("unit_verified", bool(ds_fams)))
                    if explicit_dimless:
                        if ds_fams != {"dimensionless"}:
                            if not ds_fams and not unit_verified:
                                saw_unverified = True
                            else:
                                saw_unit_mismatch = True
                            continue
                    elif not is_dimless_concept and not unit_verified:
                        saw_unverified = True
                        continue
                    if req_unit_fams and (not ds_fams or not (req_unit_fams & ds_fams)):
                        saw_unit_mismatch = True
                        continue
                    compatible_entries.append(ds_entry)
                if compatible_entries:
                    compatible_entries.sort(
                        key=lambda e: int(e["observed_periods"])
                        if _is_positive_bounded_int(e.get("observed_periods"))
                        else -1,
                        reverse=True,
                    )
                    matched_entry = compatible_entries[0]
                    satisfied.append(f"variable:{target_concept}")
                    rarity_score += float(matched_entry.get("rarity_weight", 0.7))
                    if matched_entry.get("table_periods_checked") is True or "observed_periods" in matched_entry:
                        saw_construct_period_scope = True
                        mp_val = matched_entry.get("observed_periods")
                        matched_construct_periods.append(int(mp_val) if _is_positive_bounded_int(mp_val) else None)
                elif saw_unverified:
                    uncertain.append(f"variable:{target_concept}(unit_missing_unverified)")
                elif saw_unit_mismatch:
                    missing.append(f"variable:{target_concept}(unit_mismatch)")
                else:
                    missing.append(f"variable:{target_concept}")
            elif any(target_concept in (amb.get("candidates") or []) for amb in ambiguous_list):
                uncertain.append(f"variable:{target_concept}(unit_unverified_ambiguous)")
            elif any(target_concept in (mm.get("candidates") or []) for mm in mismatch_list):
                missing.append(f"variable:{target_concept}(incompatible_unit)")
            else:
                missing.append(f"variable:{target_concept}")

        # 2. Required design features
        raw_design = requires.get("design")
        if raw_design is not None and not isinstance(raw_design, (list, tuple)):
            uncertain.append("design:malformed_container")
        else:
            for d_req in raw_design or []:
                if not isinstance(d_req, str):
                    uncertain.append("design:malformed_entry")
                    continue
                d_tok = _normalize_token(d_req)
                if not d_tok:
                    continue
                if d_tok in design_tags or d_tok == ds_unit_type:
                    satisfied.append(f"design:{d_tok}")
                    rarity_score += 0.6
                else:
                    missing.append(f"design:{d_tok}")

        # 3. Independent unit type (no design_tags override when explicit unit type differs, E-P1-05)
        raw_req_ut = requires.get("independent_unit_type")
        if raw_req_ut is not None and not isinstance(raw_req_ut, str):
            uncertain.append("independent_unit_type:malformed_non_string")
        else:
            req_unit_type = _normalize_token(raw_req_ut or "")
            if req_unit_type:
                if not ds_unit_type:
                    uncertain.append(f"independent_unit_type:{req_unit_type}")
                elif ds_unit_type == req_unit_type:
                    satisfied.append(f"independent_unit_type:{req_unit_type}")
                    rarity_score += 0.4
                else:
                    missing.append(f"independent_unit_type:{req_unit_type}")

        # 4. Minimum independent units (guarded against malformed persisted non-integer values, E1-R4-P0-01)
        min_units = requires.get("min_independent_units")
        if min_units is not None:
            if not _is_positive_bounded_int(min_units):
                uncertain.append("min_independent_units:malformed_non_integer")
            else:
                req_n = int(min_units)
                if ds_n_units is None or not isinstance(ds_n_units, int) or isinstance(ds_n_units, bool):
                    uncertain.append(f"min_independent_units>={req_n}")
                elif int(ds_n_units) >= req_n:
                    satisfied.append(f"min_independent_units>={req_n}")
                    rarity_score += 0.3
                else:
                    missing.append(f"min_independent_units>={req_n}(found:{ds_n_units})")

        # 5. Temporal requirements (per-construct period verification + grain check + malformed-value guard, E-P1-04, E1-R4-P0-01)
        temporal_req = requires.get("temporal")
        raw_top_tg = requires.get("temporal_grain")
        top_t_grain = ""
        if raw_top_tg is not None and not isinstance(raw_top_tg, str):
            uncertain.append("temporal_grain:malformed_non_string")
        else:
            top_t_grain = _normalize_token(raw_top_tg or "")
        nested_t_grain = ""
        if temporal_req is not None and not isinstance(temporal_req, dict):
            uncertain.append("temporal:malformed_requirement")
        elif isinstance(temporal_req, dict):
            for unknown_tk in sorted(set(temporal_req.keys()) - {"min_periods", "grain"}):
                if temporal_req.get(unknown_tk) not in (None, ""):
                    uncertain.append(f"temporal_unsupported:{unknown_tk}")
            if temporal_req.get("min_periods") is not None:
                raw_min_p = temporal_req["min_periods"]
                if not _is_positive_bounded_int(raw_min_p):
                    uncertain.append("temporal_min_periods:malformed_non_integer")
                else:
                    min_p = int(raw_min_p)
                    if saw_construct_period_scope and matched_construct_periods:
                        if any(p_item is None for p_item in matched_construct_periods):
                            uncertain.append(f"temporal_min_periods>={min_p}(unverified_for_required_construct)")
                        else:
                            eff_periods = min(int(p_item) for p_item in matched_construct_periods if p_item is not None)
                            if eff_periods >= min_p:
                                satisfied.append(f"temporal_min_periods>={min_p}")
                                rarity_score += 0.3
                            else:
                                missing.append(f"temporal_min_periods>={min_p}(found:{eff_periods})")
                    elif ds_periods is None or not isinstance(ds_periods, int) or isinstance(ds_periods, bool):
                        uncertain.append(f"temporal_min_periods>={min_p}")
                    elif int(ds_periods) >= min_p:
                        satisfied.append(f"temporal_min_periods>={min_p}")
                        rarity_score += 0.3
                    else:
                        missing.append(f"temporal_min_periods>={min_p}(found:{ds_periods})")
            if "grain" in temporal_req and temporal_req["grain"] is not None:
                if not isinstance(temporal_req["grain"], str):
                    uncertain.append("temporal_grain:malformed_non_string")
                elif temporal_req["grain"]:
                    nested_t_grain = _normalize_token(temporal_req["grain"])

        if top_t_grain and nested_t_grain and top_t_grain != nested_t_grain:
            missing.append(f"temporal_grain_conflict:{top_t_grain}!={nested_t_grain}")
        else:
            req_t_grain = top_t_grain or nested_t_grain
            if req_t_grain:
                if not ds_temporal_grain:
                    uncertain.append(f"temporal_grain:{req_t_grain}")
                elif ds_temporal_grain == req_t_grain:
                    satisfied.append(f"temporal_grain:{req_t_grain}")
                    rarity_score += 0.3
                else:
                    missing.append(f"temporal_grain:{req_t_grain}(found:{ds_temporal_grain})")

        # 6. Spatial grain requirement
        raw_req_sp = requires.get("spatial_grain")
        if raw_req_sp is not None and not isinstance(raw_req_sp, str):
            uncertain.append("spatial_grain:malformed_non_string")
        else:
            req_spatial = _normalize_token(raw_req_sp or "")
            if req_spatial:
                if not ds_spatial:
                    uncertain.append(f"spatial_grain:{req_spatial}")
                elif ds_spatial == req_spatial:
                    satisfied.append(f"spatial_grain:{req_spatial}")
                    rarity_score += 0.3
                else:
                    missing.append(f"spatial_grain:{req_spatial}")

        has_var_reqs = len(req_vars) > 0 or has_malformed_var_container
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
        lines.append("## Unresolved Anomaly Matches")
        if not scan.get("anomaly_matches"):
            lines.append("- None matched.")
        else:
            for anom in (scan.get("anomaly_matches") or [])[:10]:
                lines.append(
                    f"- **{anom['record_id']}** (`{anom['verdict']}`, `rarity={anom['rarity_score']}`): "
                    f"{anom.get('observed_departure', '')} | satisfied={anom['satisfied']} "
                    f"| missing={anom['missing']} | uncertain={anom['uncertain']}"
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
        *,
        current_project_id: str | None = None,
    ) -> list[dict[str, Any]]:
        """Release matched memory questions into Phase 3 ONLY after unconditional verify_freeze_gate and live store recheck (D46, E-P1-11, E-P1-12)."""
        if not isinstance(frozen_proposals_state, dict) or frozen_proposals_state.get("cycle_1_closed") is not True:
            raise FreezeGateViolationError(
                "Cannot release Long-Term Memory matches into Phase 3 before Phase 2 Cycle 1 freeze is strictly True (E-P1-11)."
            )
        # Unconditionally verify sealed proposals and freeze manifest (bare {'cycle_1_closed': True} is rejected, E-P1-11)!
        verify_freeze_gate(frozen_proposals_state, raise_on_error=True)

        # Require live accessible recognized enabled store AND matching originating store_id (E-P1-12, E1-R2-P1-02)!
        if not self.is_enabled() or not self.memory_dir.is_dir() or not self.index_path.is_file():
            return []
        live_idx_obj = self._load_index_raw(strict=False)
        if not self._is_recognized_memory_index(live_idx_obj) or live_idx_obj.get("enabled") is not True:
            return []
        live_store_id = str(live_idx_obj.get("store_id") or "").strip()
        scan_store_id = str((scan_result or {}).get("memory_store_id") or "").strip()
        if not live_store_id or not scan_store_id or scan_store_id != live_store_id:
            return []

        live_by_id: dict[str, dict[str, Any]] = {}
        for tbl in ("scientific_questions", "data_gaps", "research_opportunities"):
            for rec in self.active_records(tbl, current_project_id=current_project_id):
                if tbl == "scientific_questions" and rec.get("status") not in {None, "HOLD", "OPEN"}:
                    continue
                rid = str(rec.get("record_id") or "").strip()
                if rid:
                    live_by_id[rid] = rec

        released: list[dict[str, Any]] = []
        indep = scan_result.get("independence_check") or {}
        inherited_looks = int(indep.get("inherited_looks", 0) or 0)
        for idx, match in enumerate(scan_result.get("question_matches") or [], start=1):
            if match.get("verdict") not in {"MEETS_LISTED_REQUIREMENTS", "PARTIAL_MATCH"}:
                continue
            mem_id = str(match.get("record_id") or f"MEM-AUTO-{idx:02d}")
            live_rec = live_by_id.get(mem_id)
            if live_rec is None:
                # Purged, superseded, closed, or PROJECT_ONLY restricted since startup scan
                continue
            live_stmt = str(
                live_rec.get("statement")
                or live_rec.get("missing_construct")
                or live_rec.get("core_tension")
                or ""
            )
            live_conf = str(live_rec.get("confidentiality") or "PRIVATE")
            src_pid = str(live_rec.get("project_id") or "")

            released.append(
                {
                    "source_id": f"memory:{mem_id}",
                    "source": "MEMORY",
                    "memory_record_id": mem_id,
                    "source_project_id": src_pid,
                    "confidentiality": live_conf,
                    "statement": live_stmt,
                    "match_verdict": match.get("verdict"),
                    "missing_requirements": list(match.get("missing") or []),
                    "uncertain_requirements": list(match.get("uncertain") or []),
                    "origin": "POST-DATA",
                    "inherited_looks": inherited_looks,
                    "dataset_independence": indep.get("status", "NOT_CHECKED"),
                    "priority_boost": 0,
                }
            )
        return released
