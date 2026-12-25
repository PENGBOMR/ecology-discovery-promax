"""Discovery-only Phase 6 pilot test runner, 15-field validator, and universal may_confirm gate.

Implements D34, D35, D36, D37, P9, and INV-01/06/07/09 using the Python 3.10+ standard library only:
- Validates all 15 PilotTestSpec fields (11 core + 4 custody) including unit-matched
  negative controls (blocking fine-grain row/observation shuffles on clustered sampling units).
- Requires one-time PI startup consent before executing generated Python pilot scripts.
- Mandates pre-Decision-F plan + full-spec + script SHA-256 registration via
  register_pilot_plan() for ALL holdout and independent confirmatory runs (ignoring any
  caller-supplied plan_revision/run_revision fields).
- Stages ONLY authorized partition files inside an isolated external temp directory BEFORE
  logging OPEN_HOLDOUT (supporting linked .csv/.tsv/.xlsx tables and join_key_map, and
  blocking copied/overlapping raw data or reused NOT_INDEPENDENT datasets).
- Counts any stdout, stderr, or figure output (including on timeout or non-zero exit) as a
  visible look and holdout spend, and persists terminal test results before figure checks.
- Separates exploratory discovery multiplicity from registered confirmatory familywise
  Holm-Bonferroni adjustment.
"""

from __future__ import annotations

import ast
import csv
import inspect
import io
import json
import math
import os
import re
import shutil
import sys
from pathlib import Path
from typing import Any

from .adapters import ALL_STRIPPED_API_KEYS, run_process_with_tree_kill
from .ledgers import LedgerStore
from .models import (
    ConfirmationCheckResult,
    DecisionCategory,
    HoldoutStatus,
    HoldoutViolationError,
    IncompleteFigureBundleError,
    NegativeControlSpec,
    OrchestrationError,
    PilotTestSpec,
    ProjectStatus,
    QuestionOrigin,
    RawDataModifiedError,
    SafeguardTier,
    sha256_bytes,
    sha256_text,
    utc_now_iso,
)
from .pi_governance import PIGovernance
from .state import StateStore, atomic_write_bytes, atomic_write_json
from .workspace import WorkspaceManager, _canonicalize_unit_id

CLUSTERED_SAMPLING_UNITS: frozenset[str] = frozenset(
    {
        "site",
        "sites",
        "block",
        "blocks",
        "plot",
        "plots",
        "watershed",
        "watersheds",
        "catchment",
        "catchments",
        "reach",
        "reaches",
        "mesocosm",
        "mesocosms",
        "microcosm",
        "microcosms",
        "tree",
        "trees",
        "individual",
        "individuals",
        "grid_cell",
        "grid_cells",
        "station",
        "stations",
        "chamber",
        "chambers",
        "transect",
        "transects",
        "lake",
        "lakes",
        "paddock",
        "paddocks",
        "pasture",
        "pastures",
    }
)

FINE_GRAIN_SHUFFLE_TOKENS: frozenset[str] = frozenset(
    {
        "row",
        "rows",
        "random_row",
        "random_rows",
        "row_level",
        "observation",
        "observations",
        "cell",
        "cells",
        "record",
        "records",
        "pixel",
        "pixels",
        "subsample",
        "subsamples",
    }
)

_SAFE_TEST_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_-]{0,63}$")
_NEGATED_FINE_GRAIN_RE = re.compile(
    r"\b(?:no|not|never|without|forbid|avoid)\s+(?:random\s+)?(?:row|rows|observation|observations|cell|cells|record|records|pixel|pixels|subsample|subsamples)\b",
    re.IGNORECASE,
)

RECOGNIZED_DECISION_RESULTS: frozenset[str] = frozenset(
    {
        "SUPPORTS",
        "SURVIVED",
        "PASS",
        "REFUTES",
        "FALSIFIED",
        "FAIL",
        "NULL",
        "NULL_RESULT",
        "INCONCLUSIVE",
        "INCONCLUSIVE_DEGENERATE",
    }
)

_OBSERVATION_LEVEL_ID_NAMES: frozenset[str] = frozenset(
    {
        "row_id",
        "record_id",
        "observation_id",
        "obs_id",
        "sample_id",
        "subsample_id",
        "measurement_id",
        "cell_id",
        "pixel_id",
        "index",
    }
)

_UNIT_HIERARCHY_RANK: dict[str, int] = {
    "basin": 5,
    "watershed": 5,
    "catchment": 5,
    "region": 5,
    "landscape": 5,
    "site": 4,
    "station": 4,
    "lake": 4,
    "reach": 4,
    "stand": 4,
    "forest": 4,
    "block": 3,
    "transect": 3,
    "stratum": 3,
    "pair": 3,
    "plot": 2,
    "mesocosm": 2,
    "microcosm": 2,
    "paddock": 2,
    "pasture": 2,
    "subplot": 1,
    "quadrat": 1,
    "chamber": 1,
    "collar": 1,
    "core": 1,
    "tree": 1,
    "individual": 1,
    "row": 0,
    "observation": 0,
    "obs": 0,
    "sample": 0,
    "subsample": 0,
    "measurement": 0,
    "record": 0,
    "pixel": 0,
    "cell": 0,
}

_EXECUTABLE_CORRELATION_METRICS: frozenset[str] = frozenset(
    {
        "r",
        "corr",
        "correlation",
        "pearson",
        "pearson_r",
        "pearson_correlation",
        "r_within",
        "r_between",
        "within_r",
        "between_r",
        "within_unit_r",
        "between_unit_r",
        "within_plot_r",
        "between_plot_r",
        "within_site_r",
        "between_site_r",
        "within_unit_correlation",
        "between_unit_correlation",
        "within_plot_correlation",
        "between_plot_correlation",
        "within_vs_between_unit_correlation",
        "between_unit_mean_correlation",
    }
)

_EXECUTABLE_SLOPE_METRICS: frozenset[str] = frozenset(
    {
        "slope",
        "ols_slope",
        "linear_slope",
        "regression_slope",
        "beta",
        "slope_within",
        "slope_between",
        "within_slope",
        "between_slope",
        "within_unit_slope",
        "between_unit_slope",
        "within_plot_slope",
        "between_plot_slope",
        "within_site_slope",
        "between_site_slope",
        "within_unit_ols_slope",
        "between_unit_ols_slope",
        "within_plot_ols_slope",
        "between_plot_ols_slope",
    }
)


_RECOGNIZED_DIRECTIONS: frozenset[str] = frozenset(
    {
        "positive", "pos", "+", ">0", "greater", "increase", "increasing",
        "negative", "neg", "-", "<0", "less", "decrease", "decreasing",
        "two_sided", "two-sided", "both", "nonzero", "!=0",
    }
)


def _sampling_unit_rank(raw_unit: str | None) -> int | None:
    """Map an ecological unit label or column name to its conservative (finest) hierarchy rank so compound names like 'site_plot_id' never masquerade as 'site' (D-P0-02)."""
    tok = re.sub(r"[^a-z0-9]+", "_", str(raw_unit or "").strip().lower()).strip("_")
    if not tok:
        return None
    if tok in _OBSERVATION_LEVEL_ID_NAMES:
        return 0
    for cand in (tok, re.sub(r"_id$", "", tok), re.sub(r"_id$", "", tok).rstrip("s"), tok.rstrip("s")):
        if cand in _UNIT_HIERARCHY_RANK:
            return _UNIT_HIERARCHY_RANK[cand]
    parts = [p for p in tok.split("_") if p and p != "id"]
    ranks = [_UNIT_HIERARCHY_RANK[p.rstrip("s")] for p in parts if p.rstrip("s") in _UNIT_HIERARCHY_RANK]
    return min(ranks) if ranks else None


def _normalize_multiplicity_rule(raw_rule: str | None, *, family_size: int = 1) -> str:
    """Normalize multiplicity adjustment rule into a closed executable enum (D-P1-03)."""
    tok = re.sub(r"[^a-z0-9]+", "_", str(raw_rule or "holm_bonferroni_familywise").strip().lower()).strip("_")
    if tok in {"", "holm", "holm_bonferroni", "holm_bonferroni_familywise", "holm_step_down"}:
        return "holm_bonferroni_familywise"
    if tok in {"bonferroni", "bonferroni_familywise"}:
        return "bonferroni_familywise"
    if tok in {"none", "single", "single_test", "unadjusted"}:
        if int(family_size) > 1:
            raise HoldoutViolationError(
                f"Unadjusted multiplicity_rule '{raw_rule}' is forbidden for multi-test family (m={family_size})."
            )
        return "single_test"
    raise ValueError(
        f"Unsupported multiplicity_rule '{raw_rule}'. Supported: holm_bonferroni_familywise, bonferroni_familywise, single_test (m=1)."
    )


def _safe_finite_float(val: Any) -> float | None:
    """Convert non-Boolean int/float to finite IEEE-754 float without raising OverflowError on giant ints (D-P1-08)."""
    if isinstance(val, bool) or not isinstance(val, (int, float)):
        return None
    try:
        fv = float(val)
    except (ValueError, OverflowError, TypeError):
        return None
    return fv if math.isfinite(fv) else None


def _is_valid_finite_p(val: Any) -> bool:
    """Return True iff val is a non-Boolean finite float/int in [0.0, 1.0] (D-P0-10, D-P1-08)."""
    fv = _safe_finite_float(val)
    return fv is not None and (0.0 <= fv <= 1.0)


def _safe_nonneg_int(val: Any) -> int | None:
    """Safely parse a non-Boolean finite non-negative integer count without crashing on malformed metrics (D-P1-08)."""
    if isinstance(val, bool) or val is None:
        return None
    if isinstance(val, int):
        return val if (0 <= val <= 10**12) else None
    if isinstance(val, float):
        if not math.isfinite(val) or val < 0 or val > 10**12 or abs(val - round(val)) > 1e-9:
            return None
        return int(round(val))
    return None


def _canonicalize_cell_for_overlap(cell: Any) -> str:
    s = str(cell or "").strip()
    if not s:
        return ""
    try:
        fv = float(s)
        if math.isfinite(fv):
            return f"{fv:.8g}"
    except (ValueError, OverflowError):
        pass
    return _canonicalize_unit_id(s) or s.lower()


def _canonicalize_row_for_overlap(row: list[str], headers: list[str] | None = None) -> str:
    """Canonicalize row values keyed by normalized column identity so reordered columns cannot evade overlap detection (D-P0-07)."""
    if headers:
        keyed_parts: list[str] = []
        non_empty = False
        for idx, cell in enumerate(row):
            col_k = headers[idx].strip().lower() if idx < len(headers) else f"_col{idx}"
            if col_k in {"row_id", "index"}:
                continue
            cval = _canonicalize_cell_for_overlap(cell)
            if cval:
                non_empty = True
            keyed_parts.append(f"{col_k}={cval}")
        if non_empty:
            keyed_parts.sort()
            return "|".join(keyed_parts)
        return ""
    parts = [_canonicalize_cell_for_overlap(cell) for cell in row]
    return "|".join(parts) if any(parts) else ""

REQUIRED_FIGURE_TEXT_FILES_5: tuple[str, ...] = (
    "data.csv",
    "plot.py",
    "caption.md",
    "statistics.csv",
    "conclusion.md",
)

PILOT_ISOLATION_DISCLOSURE: dict[str, str] = {
    "staging_partition_isolation": SafeguardTier.ENFORCED.value,
    "ast_static_import_and_path_check": SafeguardTier.DETECTED.value,
    "python_process_containment": SafeguardTier.PROCEDURAL.value,
    "note": (
        "Discovery-only file staging and pre-execution ledger writes are ENFORCED in Python; "
        "AST screening catches accidental unsafe imports/paths (DETECTED), whereas standard "
        "CPython (-B) is not an OS kernel sandbox (PROCEDURAL consent required)."
    ),
}


def verify_six_file_figure_bundle(fig_dir: Path) -> dict[str, Any]:
    """Verify a figures/FIGxxx/ directory contains the 5 required text files and exactly 1 image file (D44)."""
    folder = Path(fig_dir)
    if not folder.is_dir():
        raise IncompleteFigureBundleError(f"Figure bundle path is not a directory: '{folder.name}'.")

    image_candidates = [
        folder / "figure.png",
        folder / "figure.svg",
    ]
    present_images = [p.name for p in image_candidates if p.is_file() and p.stat().st_size > 0]
    missing: list[str] = []
    if not present_images:
        missing.append("figure.png|figure.svg")
    elif len(present_images) > 1:
        raise IncompleteFigureBundleError(
            f"Ambiguous 6-file figure bundle in '{folder.name}': provide exactly one of figure.png or figure.svg, found {present_images}."
        )

    for req_name in REQUIRED_FIGURE_TEXT_FILES_5:
        fpath = folder / req_name
        if not fpath.is_file() or fpath.stat().st_size == 0:
            missing.append(req_name)

    if missing:
        raise IncompleteFigureBundleError(
            f"Incomplete 6-file figure bundle in '{folder.name}'; missing or empty: {missing}."
        )

    return {
        "figure_id": folder.name,
        "image_files": present_images,
        "companion_files": list(REQUIRED_FIGURE_TEXT_FILES_5),
        "valid": True,
    }


def _normalize_negative_control(raw: NegativeControlSpec | dict[str, Any]) -> NegativeControlSpec:
    if isinstance(raw, NegativeControlSpec):
        return raw
    if not isinstance(raw, dict):
        raise ValueError("NEGATIVE_CONTROL must be a structured dict or NegativeControlSpec.")
    threat = str(
        raw.get("target_threat")
        or raw.get("target_bias_or_rival")
        or ""
    ).strip()
    unit = str(
        raw.get("unit_of_permutation_or_comparison")
        or raw.get("permutation_or_comparison_unit")
        or ""
    ).strip()
    sig = str(
        raw.get("expected_bias_signature")
        or raw.get("expected_null_signature")
        or ""
    ).strip()
    return NegativeControlSpec(
        target_threat=threat,
        unit_of_permutation_or_comparison=unit,
        expected_bias_signature=sig,
    )


def _compute_canonical_spec_sha256(
    spec: PilotTestSpec,
    *,
    script_sha256: str,
    builtin_binding: dict[str, Any] | None = None,
    non_p_value_rule: bool = False,
    multiplicity_rule: str = "holm_bonferroni_familywise",
    alpha: float = 0.05,
) -> str:
    """Compute a deterministic SHA-256 over all 15 PilotTestSpec fields and execution bindings (R2-P0-1, D-P1-04)."""
    nc = _normalize_negative_control(spec.negative_control)
    payload = {
        "test_id": spec.test_id,
        "question_id": spec.question_id,
        "hypothesis": spec.hypothesis,
        "competing_explanations": spec.competing_explanations,
        "expected_observations": spec.expected_observations,
        "primary_metric": spec.primary_metric,
        "data_requirements": spec.data_requirements,
        "negative_control": nc.to_dict(),
        "validation_design": spec.validation_design,
        "resource_cost": spec.resource_cost,
        "stop_condition": spec.stop_condition,
        "parent_test_id": spec.parent_test_id,
        "partition": spec.partition,
        "estimand_version": int(spec.estimand_version),
        "decision_rule": spec.decision_rule,
        "script_sha256": script_sha256,
        "builtin_binding": dict(builtin_binding or {}),
        "non_p_value_rule": bool(non_p_value_rule),
        "multiplicity_rule": str(multiplicity_rule),
        "alpha": float(alpha),
    }
    return sha256_text(json.dumps(payload, sort_keys=True, ensure_ascii=False))


def validate_pilot_test_spec(
    spec_input: PilotTestSpec | dict[str, Any],
    *,
    independent_unit: str | None = None,
    allow_non_discovery_partition: bool = False,
) -> PilotTestSpec:
    """Validate all 15 PilotTestSpec fields and block fine-grain shuffles on clustered units (D34, B-P2-4)."""
    if isinstance(spec_input, dict):
        data = dict(spec_input)
        lower_map = {k.lower(): v for k, v in data.items()}
        raw_tid = str(lower_map.get("test_id") or "").strip()
        if not raw_tid or not _SAFE_TEST_ID_RE.fullmatch(raw_tid):
            raise ValueError(
                f"Invalid PilotTestSpec test_id '{raw_tid}': must match [A-Za-z0-9][A-Za-z0-9_-]{{0,63}}."
            )
        lower_map["negative_control"] = _normalize_negative_control(
            lower_map.get("negative_control") or {}
        )
        try:
            spec = PilotTestSpec.from_dict(lower_map)
        except TypeError as exc:
            raise ValueError(f"PilotTestSpec missing required field(s): {exc}") from exc
    elif isinstance(spec_input, PilotTestSpec):
        nc = _normalize_negative_control(spec_input.negative_control)
        d = spec_input.to_dict()
        d["negative_control"] = nc
        spec = PilotTestSpec.from_dict(d)
    else:
        raise ValueError("spec_input must be a PilotTestSpec or dict.")

    if not isinstance(spec.test_id, str) or not _SAFE_TEST_ID_RE.fullmatch(spec.test_id.strip()):
        raise ValueError(
            f"Invalid PilotTestSpec test_id '{spec.test_id}': must match [A-Za-z0-9][A-Za-z0-9_-]{{0,63}}."
        )
    spec.test_id = spec.test_id.strip()

    from . import safeguards as _sg

    sg_ok, sg_errors = _sg.validate_pilot_spec_15(
        spec,
        study_independent_unit=independent_unit,
        phase=(9 if allow_non_discovery_partition else 6),
        decision_f_approved=allow_non_discovery_partition,
    )
    if not sg_ok:
        if any("PARTITION" in err and "Phase 6" in err for err in sg_errors):
            raise HoldoutViolationError("; ".join(sg_errors))
        raise ValueError(f"PilotTestSpec failed safeguard validation: {'; '.join(sg_errors)}")

    required_str_fields = (
        ("test_id", spec.test_id),
        ("question_id", spec.question_id),
        ("hypothesis", spec.hypothesis),
        ("primary_metric", spec.primary_metric),
        ("validation_design", spec.validation_design),
        ("resource_cost", spec.resource_cost),
        ("stop_condition", spec.stop_condition),
        ("partition", spec.partition),
        ("decision_rule", spec.decision_rule),
    )
    for fname, val in required_str_fields:
        if not isinstance(val, str) or not val.strip():
            raise ValueError(f"PilotTestSpec missing required field '{fname}'.")

    if isinstance(spec.competing_explanations, list):
        if not [x for x in spec.competing_explanations if str(x).strip()]:
            raise ValueError("PilotTestSpec 'competing_explanations' cannot be empty.")
    elif not str(spec.competing_explanations or "").strip():
        raise ValueError("PilotTestSpec 'competing_explanations' cannot be empty.")

    if isinstance(spec.data_requirements, list):
        if not [x for x in spec.data_requirements if str(x).strip()]:
            raise ValueError("PilotTestSpec 'data_requirements' cannot be empty.")
    elif not str(spec.data_requirements or "").strip():
        raise ValueError("PilotTestSpec 'data_requirements' cannot be empty.")

    if isinstance(spec.expected_observations, dict):
        non_empty_obs = [str(v).strip() for v in spec.expected_observations.values() if str(v).strip()]
        if not non_empty_obs:
            raise ValueError("PilotTestSpec 'expected_observations' cannot be empty.")
        if len(non_empty_obs) >= 2 and len(set(non_empty_obs)) == 1:
            raise ValueError(
                "Uninformative pilot refused: all competing explanations predict identical observations."
            )
    elif not str(spec.expected_observations or "").strip():
        raise ValueError("PilotTestSpec 'expected_observations' cannot be empty.")

    if int(spec.estimand_version) < 1:
        raise ValueError("PilotTestSpec 'estimand_version' must be >= 1.")

    nc = _normalize_negative_control(spec.negative_control)
    if not nc.target_threat or not nc.unit_of_permutation_or_comparison or not nc.expected_bias_signature:
        raise ValueError(
            "PilotTestSpec 'negative_control' requires non-empty target_threat, "
            "unit_of_permutation_or_comparison, and expected_bias_signature."
        )
    # Note (R3-2): unit-grain & compound-negation validation ('whole plot, not rows or subsamples')
    # is delegated exclusively to safeguards.validate_pilot_spec_15 called above.

    if spec.partition not in {"discovery", "holdout", "independent"}:
        raise ValueError(f"Invalid PilotTestSpec partition '{spec.partition}'.")
    if not allow_non_discovery_partition and spec.partition != "discovery":
        raise HoldoutViolationError(
            f"Phase 6 exploratory pilots may execute on 'discovery' partition only (got '{spec.partition}')."
        )

    return spec


def scan_pilot_script_ast(py_source: str) -> tuple[bool, list[str]]:
    """Run static AST scan on pilot Python code; returns (allowed_to_run, warnings_or_blocks) (B-P2-2)."""
    issues: list[str] = []
    blocked = False
    try:
        tree = ast.parse(py_source)
    except SyntaxError as exc:
        return False, [f"syntax_error:{exc.msg}@line_{exc.lineno}"]

    disallowed_roots = {
        "subprocess",
        "ctypes",
        "multiprocessing",
        "webbrowser",
        "smtplib",
        "telnetlib",
        "importlib",
        "pty",
        "tty",
    }
    net_prefixes = {
        "url" + "lib",
        "ht" + "tp",
        "soc" + "ket",
        "req" + "uests",
        "ht" + "tpx",
        "aio" + "http",
        "ftp" + "lib",
    }
    blocked_attr_calls = {
        ("os", "system"),
        ("os", "popen"),
        ("os", "spawnl"),
        ("os", "spawnle"),
        ("os", "spawnlp"),
        ("os", "spawnv"),
        ("os", "spawnve"),
        ("os", "spawnvp"),
        ("os", "execl"),
        ("os", "execle"),
        ("os", "execlp"),
        ("os", "execv"),
        ("os", "execve"),
        ("os", "execvp"),
        ("shutil", "rmtree"),
        ("importlib", "import_module"),
        ("builtins", "__import__"),
    }
    blocked_from_imports = {
        "os": {"system", "popen", "spawnl", "spawnle", "spawnlp", "spawnv", "spawnve", "spawnvp", "execl", "execle", "execlp", "execv", "execve", "execvp"},
        "shutil": {"rmtree"},
        "builtins": {"__import__", "eval", "exec"},
    }
    win_abs_path_re = re.compile(r"^[A-Za-z]:[\\/]")
    posix_abs_path_re = re.compile(
        r"^/(?:" + "Us" + "ers|" + "ho" + "me|etc|var|usr|opt|tmp|private|mnt|volumes|root|srv|data)(?:/|$)",
        re.IGNORECASE,
    )

    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                root = alias.name.split(".")[0].lower()
                if root in disallowed_roots or root in net_prefixes:
                    blocked = True
                    issues.append(f"blocked_import:{alias.name}")
        elif isinstance(node, ast.ImportFrom):
            mod = (node.module or "").split(".")[0].lower()
            if mod in disallowed_roots or mod in net_prefixes:
                blocked = True
                issues.append(f"blocked_import_from:{node.module}")
            elif mod in blocked_from_imports:
                for alias in node.names:
                    if alias.name in blocked_from_imports[mod] or alias.name == "*":
                        blocked = True
                        issues.append(f"blocked_import_from:{mod}.{alias.name}")
        elif isinstance(node, ast.Call):
            if isinstance(node.func, ast.Name) and node.func.id in {"eval", "exec", "__import__", "compile"}:
                blocked = True
                issues.append(f"blocked_dynamic_call:{node.func.id}")
            elif isinstance(node.func, ast.Name) and node.func.id == "getattr" and len(node.args) >= 2:
                arg1 = node.args[1]
                if isinstance(arg1, ast.Constant) and isinstance(arg1.value, str):
                    if arg1.value in {"system", "popen", "rmtree", "__import__", "eval", "exec"}:
                        blocked = True
                        issues.append(f"blocked_getattr:{arg1.value}")
            elif isinstance(node.func, ast.Attribute) and isinstance(node.func.value, ast.Name):
                pair = (node.func.value.id, node.func.attr)
                if pair in blocked_attr_calls:
                    blocked = True
                    issues.append(f"blocked_attr_call:{pair[0]}.{pair[1]}")
        elif isinstance(node, ast.Constant) and isinstance(node.value, str):
            sval = node.value.strip()
            if "holdout_sealed.json" in sval or "_RESEARCH_DISCOVERY" in sval:
                blocked = True
                issues.append("blocked_protected_workspace_reference")
            elif win_abs_path_re.match(sval) or posix_abs_path_re.match(sval):
                blocked = True
                issues.append("blocked_absolute_filesystem_path_literal")
            elif "../" in sval or "..\\" in sval:
                blocked = True
                issues.append("blocked_parent_path_traversal_literal")

    return (not blocked), issues


def evaluate_confirmation_gate(
    question_record: dict[str, Any],
    test_record: dict[str, Any],
    *,
    ledgers: LedgerStore,
    holdout_opening: dict[str, Any] | None = None,
    looked_fingerprints: set[str] | None = None,
    before_look_seq: int | None = None,
) -> ConfirmationCheckResult:
    """Universal may_confirm() gate for BOTH PRE-DATA and POST-DATA questions (D36, INV-07, R2-P0-3)."""
    qid = str(question_record.get("question_id") or test_record.get("question_id") or "")
    tid = str(test_record.get("test_id") or "")
    partition = str(test_record.get("partition") or "discovery")
    q_est_ver = int(question_record.get("estimand_version", 1))
    t_est_ver = int(test_record.get("estimand_version", q_est_ver))
    plan_rev = int(test_record.get("plan_revision", 0))
    run_rev = int(test_record.get("run_revision", 0))

    failed: list[str] = []

    if not (plan_rev < run_rev):
        failed.append("plan_not_frozen_before_run")
    if test_record.get("has_registered_plan") is False:
        failed.append("missing_preregistered_plan")
    if t_est_ver != q_est_ver:
        failed.append("estimand_version_mismatch")

    ident = str(
        test_record.get("identifiability")
        or question_record.get("identifiability")
        or "UNKNOWN"
    ).strip().upper()
    if ident != "IDENTIFIABLE":
        failed.append("claim_not_identifiable")

    if partition not in {"holdout", "independent"}:
        failed.append("unseen_partition_required_for_all_origins")

    if (
        test_record.get("reused_or_not_independent") is True
        or str(test_record.get("independence_verdict") or "INDEPENDENT").upper() == "NOT_INDEPENDENT"
    ):
        failed.append("reused_dataset_not_independent")

    if "staged_file_count" in test_record and int(test_record.get("staged_file_count") or 0) < 1:
        failed.append("zero_staged_files")
    if "data_rows_evaluated" in test_record and int(test_record.get("data_rows_evaluated") or 0) < 1:
        failed.append("zero_data_rows_evaluated")
    if test_record.get("reported_data_evidence") is False:
        failed.append("no_evaluated_data_metrics_reported")
    if test_record.get("statistical_criterion_met") is False:
        failed.append("missing_or_unadjusted_confirmatory_p_value")

    lineage_ids = list(test_record.get("data_lineage_ids") or [partition])
    key_vars = list(test_record.get("key_variables") or question_record.get("key_variables") or ["*"])

    raw_looks = [
        lk
        for lk in ledgers.get_effective_looks()
        if before_look_seq is None or int(lk.get("ledger_seq", 0)) < before_look_seq
    ]
    if any(str(lk.get("kind") or "") == "INHERITED_PRIOR_PROJECT_LOOK" for lk in raw_looks):
        if "reused_dataset_not_independent" not in failed:
            failed.append("reused_dataset_not_independent")

    normalized_opening: dict[str, Any] | None = None
    registered_family_set: set[str] = set()
    if partition == "holdout":
        h_state = dict(holdout_opening if holdout_opening is not None else ledgers.derive_holdout_state())
        reg_fams = h_state.get("registered_families") or []
        flat_qids = [
            str(q)
            for fam in reg_fams
            for q in (fam if isinstance(fam, list) else [fam])
        ]
        if isinstance(h_state.get("question_ids"), list):
            for q_extra in h_state["question_ids"]:
                if str(q_extra) not in flat_qids:
                    flat_qids.append(str(q_extra))
        h_state["question_ids"] = flat_qids
        registered_family_set = set(flat_qids)
        q_scripts = h_state.get("per_question_scripts") or h_state.get("scripts_by_question") or {}
        if isinstance(q_scripts, dict) and qid in q_scripts:
            h_state["script_sha256"] = q_scripts[qid]
        elif not h_state.get("script_sha256") and h_state.get("latest_script_sha256"):
            h_state["script_sha256"] = h_state["latest_script_sha256"]
        normalized_opening = h_state

        if qid not in registered_family_set:
            failed.append("question_not_in_registered_holdout_family")

        openings_cnt = int(h_state.get("openings_count", 0))
        latest_sha = h_state.get("script_sha256")
        test_sha = test_record.get("script_sha256")
        if openings_cnt != 1:
            failed.append("holdout_already_opened_or_spent")
        if latest_sha and test_sha and str(latest_sha) != str(test_sha):
            failed.append("holdout_script_sha256_mismatch")

    # NEW D-R2-P0-01: Pass the COMPLETE effective look history to safeguards.may_confirm() without
    # pre-stripping sibling holdout looks, so may_confirm() enforces variable disjointness or outcome withholding!
    effective_looks: list[dict[str, Any]] = []
    had_prior_look = False
    key_var_norm = {str(v).strip().lower() for v in key_vars if str(v).strip()}
    withheld_family_outcomes = bool(
        isinstance(normalized_opening, dict)
        and normalized_opening.get("outcomes_withheld_until_family_complete") is True
    )
    for lk in raw_looks:
        lk_part = str(lk.get("partition") or "")
        lk_vis = bool(lk.get("result_visible", lk.get("outcomes_visible", True)))
        lk_rev = int(lk.get("state_revision", 0))
        lk_qids = {str(x) for x in (lk.get("question_ids") or []) if x}
        lk_copy = dict(lk)
        lk_copy.setdefault("outcomes_visible", lk_vis)
        if not lk_copy.get("test_id") and lk_copy.get("task_id"):
            lk_copy["test_id"] = lk_copy["task_id"]
        effective_looks.append(lk_copy)

        if not lk_vis:
            continue
        if lk_part != partition:
            continue
        lk_tid = str(lk_copy.get("test_id") or "").strip()
        same_test = bool(tid) and lk_tid == tid
        if before_look_seq is None and (lk_rev > run_rev or (lk_rev == run_rev and same_test)):
            continue
        lk_lineages = set(str(x) for x in (lk.get("data_lineage_ids") or []))
        lk_vars = {str(x).strip().lower() for x in (lk.get("variables") or lk.get("key_variables") or []) if str(x).strip()}
        lin_hit = (not lineage_ids) or (not lk_lineages) or ("*" in lineage_ids) or ("*" in lk_lineages) or bool(set(lineage_ids) & lk_lineages)
        var_hit = (not key_var_norm) or (not lk_vars) or ("*" in key_var_norm) or ("*" in lk_vars) or bool(key_var_norm & lk_vars)
        is_authorized_disjoint_sibling = (
            partition == "holdout"
            and lk_part == "holdout"
            and not same_test
            and normalized_opening is not None
            and str(normalized_opening.get("status") or "").upper() == HoldoutStatus.OPENED.value
            and bool(lk_qids)
            and qid not in lk_qids
            and lk_qids.issubset(registered_family_set)
            and plan_rev < lk_rev
            and (withheld_family_outcomes or not var_hit)
        )
        if is_authorized_disjoint_sibling:
            continue
        if lin_hit and var_hit:
            had_prior_look = True

    if had_prior_look:
        failed.append("prior_visible_outcome_look_on_partition")

    fp = str(test_record.get("data_fingerprint") or "").strip()
    if fp and looked_fingerprints and fp in looked_fingerprints:
        failed.append("dataset_fingerprint_previously_inspected")

    if str(test_record.get("error_source_check") or "").strip().upper() != "PASS":
        failed.append("error_source_not_independent")

    decision_res = str(test_record.get("decision_result") or "").strip().upper()
    if decision_res != "SUPPORTS":
        failed.append("decision_rule_not_met")

    if str(question_record.get("origin") or QuestionOrigin.POST_DATA.value) == QuestionOrigin.PRE_DATA.value:
        reg_ok = (
            question_record.get("registered_before_variable_looks") is True
            or question_record.get("pre_data_registered_before_look") is True
        )
        att_ok = (
            question_record.get("pi_pre_data_attestation") is True
            or question_record.get("pi_attested_pre_data") is True
        )
        if not reg_ok or not att_ok:
            failed.append("pre_data_origin_lacks_pre_look_registration_or_pi_attestation")

    from . import safeguards as _sg

    q_for_sg = dict(question_record)
    if str(q_for_sg.get("origin") or "") == QuestionOrigin.PRE_DATA.value:
        q_for_sg["pre_data_registered_before_look"] = (
            q_for_sg.get("registered_before_variable_looks") is True
            or q_for_sg.get("pre_data_registered_before_look") is True
        )
        q_for_sg["pi_attested_pre_data"] = (
            q_for_sg.get("pi_pre_data_attestation") is True
            or q_for_sg.get("pi_attested_pre_data") is True
        )
    run_for_sg = dict(test_record)
    if before_look_seq is not None:
        run_for_sg.setdefault("before_look_seq", before_look_seq)
    sg_res = _sg.may_confirm(
        question=q_for_sg,
        test_run=run_for_sg,
        holdout_opening=normalized_opening,
        looks_ledger=effective_looks,
    )
    if not sg_res.permitted:
        for item in sg_res.failed_checks:
            if item not in failed:
                failed.append(item)

    if not failed:
        return ConfirmationCheckResult(
            permitted=True,
            label="CONFIRMED_WITHIN_SCOPE",
            failed_checks=[],
            question_id=qid,
            test_id=tid,
            partition=partition,
            estimand_version=t_est_ver,
        )

    fallback_label = (
        "SURVIVED_PILOT_SCREENING"
        if (partition == "discovery" and decision_res == "SUPPORTS")
        else "REJECTED_CONFIRMATION"
    )
    return ConfirmationCheckResult(
        permitted=False,
        label=fallback_label,
        failed_checks=failed,
        question_id=qid,
        test_id=tid,
        partition=partition,
        estimand_version=t_est_ver,
    )


def _parse_builtin_statistical_commitments(
    spec: PilotTestSpec,
    raw_dict: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Extract closed-set metric kind, directional hypothesis, effect threshold, alpha, equivalence bound, and block design (D-P0-01..04)."""
    src = raw_dict or {}
    rule_txt = str(spec.decision_rule or "").strip()
    rule_low = rule_txt.lower()
    hyp_txt = str(spec.hypothesis or "").strip()
    metric_txt = str(spec.primary_metric or "").strip().lower()
    metric_norm = re.sub(r"[^a-z0-9]+", "_", metric_txt).strip("_")
    exp_obs = spec.expected_observations if isinstance(spec.expected_observations, dict) else {}
    h1_txt = " ".join(
        str(v)
        for k, v in exp_obs.items()
        if str(k).strip().upper() not in {"H0", "NULL"}
    )

    # D-P0-01: Closed allow-list of executable built-in statistical metrics (correlation, linear OLS slope, or Phase 6 natural-unit contrast)!
    if metric_norm in _EXECUTABLE_CORRELATION_METRICS:
        metric_kind = "correlation"
        rule_executable = True
    elif metric_norm in _EXECUTABLE_SLOPE_METRICS:
        metric_kind = "slope"
        rule_executable = True
    elif metric_norm.startswith("natural_unit_contrast_on_") or metric_norm in {
        "natural_unit_contrast",
        "within_unit_contrast",
        "between_unit_contrast",
    }:
        metric_kind = "slope" if re.search(r"\b(?:slope|ols_slope|beta)\b", rule_low) else "correlation"
        rule_executable = True
    else:
        metric_kind = "unsupported"
        rule_executable = False

    # Reject rules naming a mismatched metric family or unsupported nonlinear/multivariate models
    unsupported_rule_tokens = (
        "logistic",
        "poisson",
        "cox",
        "survival",
        "random_forest",
        "neural",
        "hysteresis",
        "loop_area",
        "structural_equation",
        "ordination",
        "permanova",
        "piecewise",
        "breakpoint",
        "gam",
        "aic",
        "bic",
        "bayes_factor",
    )
    if any(tok in rule_low for tok in unsupported_rule_tokens):
        rule_executable = False
    if metric_kind == "correlation" and re.search(r"\b(?:slope|ols_slope|beta)\b", rule_low) and not re.search(
        r"\b(?:r|r_within|r_between|corr|correlation|stat|obs_stat|effect)\b", rule_low
    ):
        rule_executable = False
    if metric_kind == "slope" and re.search(r"\b(?:r|r_within|r_between|corr|correlation)\b", rule_low) and not re.search(
        r"\b(?:slope|ols_slope|beta|stat|obs_stat|effect)\b", rule_low
    ):
        rule_executable = False

    # Parse direction: explicit field > directional inequality in decision_rule > directional H1/hypothesis > two_sided
    raw_dir = str(src.get("expected_direction") or "").strip().lower()
    direction = ""
    if raw_dir in {"positive", "pos", "+", ">0", "greater", "increase", "increasing"}:
        direction = "positive"
    elif raw_dir in {"negative", "neg", "-", "<0", "less", "decrease", "decreasing"}:
        direction = "negative"
    elif raw_dir in {"two_sided", "two-sided", "both", "nonzero", "!=0"}:
        direction = "two_sided"
    elif raw_dir:
        rule_executable = False
        direction = "two_sided"

    has_abs_in_rule = bool(re.search(r"\|(?:r|stat|effect|slope|beta)[A-Za-z0-9_]*\||abs\s*\(", rule_txt, re.IGNORECASE))
    # Support BOTH >= / <= AND strict > / < without misparsing 'r > 0.4' as '> 0' (D-P0-01)!
    pos_rule_m = re.search(
        r"(?<!\|)\b(?:r|r_within|r_between|stat|obs_stat|slope|ols_slope|effect|beta)\s*(>=|>)\s*([0-9]*\.?[0-9]+)(?![0-9.])",
        rule_txt,
        re.IGNORECASE,
    )
    neg_rule_m = re.search(
        r"(?<!\|)\b(?:r|r_within|r_between|stat|obs_stat|slope|ols_slope|effect|beta)\s*(<=|<)\s*-\s*([0-9]*\.?[0-9]+)(?![0-9.])",
        rule_txt,
        re.IGNORECASE,
    )
    abs_rule_m = re.search(
        r"(?:\|(?:r|r_within|r_between|stat|effect|slope|beta)\||abs\(\s*(?:r|r_within|r_between|stat|obs_stat|slope|ols_slope|effect|beta)\s*\))\s*(>=|>)\s*([0-9]*\.?[0-9]+)(?![0-9.])",
        rule_txt,
        re.IGNORECASE,
    )
    if (pos_rule_m and neg_rule_m) or (has_abs_in_rule and (pos_rule_m or neg_rule_m)):
        # R7-P1-1 / D-P0-01: The built-in runner enforces exactly one effect predicate.
        rule_executable = False

    if not direction:
        if not has_abs_in_rule and pos_rule_m and not neg_rule_m:
            direction = "positive"
        elif not has_abs_in_rule and neg_rule_m and not pos_rule_m:
            direction = "negative"
        elif has_abs_in_rule and ("!=" in h1_txt or not h1_txt.strip()):
            direction = "two_sided"
        else:
            comb = f"{h1_txt} {hyp_txt}".lower()
            has_pos_cue = bool(
                re.search(r"(?:\bpositive\b|\bincrease[sd]?\b|\bhigher\b|>\s*0(?![0-9.])|^\s*\+\s*$)", h1_txt.lower())
                or re.search(r"\b(?:positive|increases|increase)\b", comb)
            )
            has_neg_cue = bool(
                re.search(r"(?:\bnegative\b|\bdecrease[sd]?\b|\blower\b|\battenuate[sd]?\b|<\s*0(?![0-9.])|^\s*-\s*$)", h1_txt.lower())
                or re.search(r"\b(?:negative|decreases|decrease|attenuates|attenuate)\b", comb)
            )
            if has_pos_cue and not has_neg_cue:
                direction = "positive"
            elif has_neg_cue and not has_pos_cue:
                direction = "negative"
            else:
                direction = "two_sided"

    # Contradiction check across explicit expected_direction, min_effect, alpha, and frozen decision_rule (R6-P1-1, D-P0-01)!
    if raw_dir:
        if direction == "positive" and not has_abs_in_rule and neg_rule_m and not pos_rule_m:
            rule_executable = False
        elif direction == "negative" and not has_abs_in_rule and pos_rule_m and not neg_rule_m:
            rule_executable = False
        elif direction == "two_sided" and not has_abs_in_rule and (pos_rule_m or neg_rule_m):
            rule_executable = False

    # Minimum effect magnitude & strict inequality operator (preserving strict '>' / '<' even when explicit min_effect is supplied, R6-P1-1, D-P0-01)
    strict_effect = False
    min_effect = 0.0 if metric_kind == "slope" else 0.25
    eff_m = abs_rule_m if has_abs_in_rule else (pos_rule_m or neg_rule_m or abs_rule_m)
    rule_strict = bool(eff_m and eff_m.group(1) in {">", "<"})
    rule_thr = abs(float(eff_m.group(2))) if eff_m else None
    if rule_thr == 0.0 and rule_strict:
        rule_thr = 1e-12
    has_explicit_effect_commitment = (src.get("min_effect") is not None) or (eff_m is not None)
    if src.get("min_effect") is not None:
        fv_me = _safe_finite_float(src["min_effect"])
        if fv_me is None:
            rule_executable = False
        else:
            min_effect = abs(fv_me)
            if min_effect == 0.0 and (src.get("strict_effect") is True or rule_strict):
                min_effect = 1e-12
            if rule_thr is not None and not math.isclose(min_effect, rule_thr, rel_tol=1e-12, abs_tol=2e-12):
                rule_executable = False
        strict_effect = (src.get("strict_effect") is True) or rule_strict
    elif rule_thr is not None:
        min_effect, strict_effect = rule_thr, rule_strict
    elif metric_kind == "slope":
        min_effect, strict_effect = 1e-12, True

    # Significance alpha & strict '<' operator (R6-P1-1, D-P0-01)
    alpha = 0.05
    strict_alpha = False
    p_m = re.search(r"\bp(?:_perm|_val|_value)?\s*(<=|<)\s*([0-9]*\.?[0-9]+)(?![0-9.])", rule_txt, re.IGNORECASE)
    rule_alpha_strict = bool(p_m and p_m.group(1) == "<")
    rule_alpha_val = float(p_m.group(2)) if p_m else None
    if rule_alpha_val is not None and not (0.0 < rule_alpha_val < 1.0):
        rule_executable = False
    if src.get("alpha") is not None:
        fv_a = _safe_finite_float(src["alpha"])
        if fv_a is None or not (0.0 < fv_a < 1.0):
            rule_executable = False
        else:
            alpha = fv_a
            if rule_alpha_val is not None and not math.isclose(alpha, rule_alpha_val, rel_tol=1e-12, abs_tol=1e-15):
                rule_executable = False
        strict_alpha = (src.get("strict_alpha") is True) or rule_alpha_strict
    elif rule_alpha_val is not None and 0.0 < rule_alpha_val < 1.0:
        alpha = rule_alpha_val
        strict_alpha = rule_alpha_strict

    # Optional preregistered equivalence bound for INFORMATIVE_NULL (D-P0-04, NEW D-R2-P1-02)
    eq_bound: float | None = None
    if src.get("equivalence_bound") is not None:
        fv_eb = _safe_finite_float(src["equivalence_bound"])
        if fv_eb is not None and fv_eb > 0.0:
            eq_bound = fv_eb
    stop_txt = str(spec.stop_condition or "")
    ci_m = re.search(r"\[\s*-\s*([0-9]*\.?[0-9]+)\s*,\s*\+?\s*([0-9]*\.?[0-9]+)\s*\]", stop_txt)
    if eq_bound is None and ci_m and abs(float(ci_m.group(1)) - float(ci_m.group(2))) <= 1e-9 and float(ci_m.group(1)) > 0.0:
        eq_bound = float(ci_m.group(1))

    # Block / pair stratified exchangeability & closed positive allow-list of executable negative-control signatures (D-P0-03)!
    nc = _normalize_negative_control(spec.negative_control)
    nc_comb = f"{nc.unit_of_permutation_or_comparison} {nc.target_threat} {spec.validation_design}".lower()
    block_col = str(src.get("block_column") or "").strip()
    require_block = bool(
        block_col
        or re.search(
            r"\b(?:within[-_\s]+(?:each\s+)?(?:block|blocks|pair|pairs|stratum|strata)|matched[-_\s]+pair|block[-_\s]+stratified|shared[-_\s]+within[-_\s]+(?:pair|block))\b",
            nc_comb,
        )
    )
    sig_txt = re.sub(r"\s+", " ", str(nc.expected_bias_signature or "").strip().lower())
    nc_max_bias = 0.25
    unsupported_nc_stat_re = re.compile(
        r"%|\b(?:max|maximum|min|minimum|median|iqr|range|sd|std|stdev|se|sem|var|variance|skew|kurtosis|"
        r"tail|ks|kolmogorov|anderson|shapiro|moran|autocorr|exceed|exceedance|proportion|fraction|percent|quantile|percentile)\b",
        re.IGNORECASE,
    )
    allowed_null_mean_sig_re = re.compile(
        r"^(?:expected[_\s]+)?(?:mean[_\s]+|average[_\s]+)?(?:permuted[_\s]+|randomized[_\s]+)?"
        r"(?:null(?:[_\s]+(?:distribution|mean|average|slope|r|corr|correlation|stat|statistic|effect|contrast|bias))?|bias)"
        r"(?:[_\s]+(?:mean|average|slope|r|corr|correlation|stat|statistic|effect))?"
        r"[_\s]*(?:centered[_\s]+(?:near|around|at)[_\s]+|(?:is[_\s]+)?(?:near|around|approximately|approx)[_\s]+|~=?|≈|==?|<=\s*\+?-?|<\s*\+?-?|within[_\s]+\+?-?)?"
        r"[_\s]*(?:zero|[+-]?[0-9]*\.?[0-9]+)$",
        re.IGNORECASE,
    )
    if not sig_txt or unsupported_nc_stat_re.search(sig_txt):
        rule_executable = False
    elif re.fullmatch(r"[+-]?[0-9]*\.?[0-9]+", sig_txt):
        cand_b = abs(float(sig_txt))
        if 0.0 < cand_b <= 1.0:
            nc_max_bias = cand_b
        elif cand_b > 1.0:
            rule_executable = False
    elif allowed_null_mean_sig_re.fullmatch(sig_txt):
        sig_num_m = re.search(r"(?:<=|<|~=|≈|within)\s*\+?-?\s*([0-9]*\.?[0-9]+)(?![0-9.])", sig_txt)
        if sig_num_m:
            cand_b = float(sig_num_m.group(1))
            if 0.0 < cand_b <= 1.0:
                nc_max_bias = cand_b
            elif cand_b > 1.0:
                rule_executable = False
    else:
        rule_executable = False

    # D-P0-01 & R7 P2: Parse explicit n_units / n_rows clauses in decision_rule AND stop_condition, taking max with explicit values!
    min_units_m = re.search(r"\bn_(?:analyzed_)?units\s*(>=|>)\s*(\d+)\b", rule_txt, re.IGNORECASE)
    min_rows_m = re.search(r"\bn_(?:analyzed_)?rows\s*(>=|>)\s*(\d+)\b", rule_txt, re.IGNORECASE)
    rule_min_units = int(min_units_m.group(2)) + (1 if min_units_m.group(1) == ">" else 0) if min_units_m else 0
    min_required_units = rule_min_units
    if src.get("min_required_units") is not None:
        u_req_i = _safe_nonneg_int(src.get("min_required_units"))
        if u_req_i is None:
            rule_executable = False
        else:
            min_required_units = max(u_req_i, rule_min_units)

    rule_min_rows = int(min_rows_m.group(2)) + (1 if min_rows_m.group(1) == ">" else 0) if min_rows_m else 0
    min_required_rows = rule_min_rows
    if src.get("min_required_rows") is not None:
        r_req_i = _safe_nonneg_int(src.get("min_required_rows"))
        if r_req_i is None:
            rule_executable = False
        else:
            min_required_rows = max(r_req_i, rule_min_rows)

    # NEW D-R5-P0-02 & R8-P1-1: Reject contradictory comparison level among primary_metric, decision_rule, and target_level!
    raw_t_level = str(src.get("target_level") or "").strip().lower()
    if raw_t_level == "between_unit" and ("within" in metric_norm and "between" not in metric_norm):
        rule_executable = False
    elif raw_t_level == "within_unit" and ("between" in metric_norm and "within" not in metric_norm):
        rule_executable = False
    eff_level = raw_t_level or "within_unit"
    if re.search(r"\br_between\b", rule_low) and eff_level != "between_unit":
        rule_executable = False
    if re.search(r"\br_within\b", rule_low) and eff_level == "between_unit":
        rule_executable = False

    stop_p_threshold: float | None = None
    stop_p_inclusive = False
    stop_clean = str(spec.stop_condition or "").strip()
    benign_stop_phrases = {
        "",
        "null",
        "none",
        "n/a",
        "na",
        "inconclusive or null contrast",
    }
    nc_unit_clean = str(nc.unit_of_permutation_or_comparison or "").strip()
    is_builtin_nc_stop = bool(
        nc_unit_clean
        and re.fullmatch(
            rf"refute\s+if\s+{re.escape(nc_unit_clean)}\s+negative\s+control\s+reproduces\s+focal\s+wedge\.?",
            stop_clean,
            re.IGNORECASE,
        )
    )
    if stop_clean and stop_clean.lower() not in benign_stop_phrases and not is_builtin_nc_stop:
        stop_p_m = re.search(
            r"\bp(?:_perm|_val|_value)?\s*(>=|>)\s*([0-9]*\.?[0-9]+)(?![0-9.])",
            stop_clean,
            re.IGNORECASE,
        )
        stop_u_m = re.search(r"\bn_(?:analyzed_)?units\s*(<=|<)\s*(\d+)\b", stop_clean, re.IGNORECASE)
        stop_r_m = re.search(r"\bn_(?:analyzed_)?rows\s*(<=|<)\s*(\d+)\b", stop_clean, re.IGNORECASE)
        if stop_p_m:
            cand_sp = float(stop_p_m.group(2))
            if 0.0 < cand_sp < 1.0:
                stop_p_threshold = cand_sp
                stop_p_inclusive = stop_p_m.group(1) == ">="
            else:
                rule_executable = False
        if stop_u_m:
            req_u_from_stop = int(stop_u_m.group(2)) + (1 if stop_u_m.group(1) == "<=" else 0)
            min_required_units = max(min_required_units, req_u_from_stop)
        if stop_r_m:
            req_r_from_stop = int(stop_r_m.group(2)) + (1 if stop_r_m.group(1) == "<=" else 0)
            min_required_rows = max(min_required_rows, req_r_from_stop)

        res_stop = stop_clean
        for sm_obj in (ci_m, stop_p_m, stop_u_m, stop_r_m):
            if sm_obj is not None:
                res_stop = res_stop.replace(sm_obj.group(0), " ")
        if re.search(r"[<>]=?|==|!=|≥|≤", res_stop):
            rule_executable = False
        elif not any(sm_obj is not None for sm_obj in (ci_m, stop_p_m, stop_u_m, stop_r_m)):
            # Unparsed non-baseline stop condition text cannot be verified automatically (D-P0-01)
            rule_executable = False
        else:
            cleaned_stop = re.sub(
                r"\b(?:stop|halt|abort|reject|refute|null|informative|if|when|where|or|and|two[-_]?sided|95%|ci|interval|inside|within|bound|mde)\b|[%(),.;:-]",
                " ",
                res_stop,
                flags=re.IGNORECASE,
            )
            if re.search(r"[A-Za-z0-9_]", cleaned_stop):
                rule_executable = False

    residual_rule = rule_txt
    matched_symbolic = (pos_rule_m, neg_rule_m, abs_rule_m, p_m, min_units_m, min_rows_m)
    for m_obj in matched_symbolic:
        if m_obj is not None:
            residual_rule = residual_rule.replace(m_obj.group(0), " ")
    if re.search(r"[<>]=?|==|!=|≥|≤", residual_rule):
        rule_executable = False
    elif not any(m_obj is not None for m_obj in (pos_rule_m, neg_rule_m, abs_rule_m, p_m)):
        # Require at least one parsed quantitative statistical predicate in decision_rule (D-P0-01)!
        rule_executable = False
    else:
        cleaned_res = re.sub(
            r"\b(?:supports?|confirm(?:ed)?|if|when|where|and|with|two[-_]?sided|one[-_]?sided|permutation|perm)\b",
            " ",
            residual_rule,
            flags=re.IGNORECASE,
        )
        if re.search(r"[^\s(),.;:]", cleaned_res):
            rule_executable = False

    return {
        "metric_kind": metric_kind,
        "expected_direction": direction,
        "min_effect": float(min_effect),
        "explicit_effect_threshold": (float(min_effect) if has_explicit_effect_commitment else 0.0),
        "has_explicit_effect_commitment": bool(has_explicit_effect_commitment),
        "strict_effect": bool(strict_effect),
        "alpha": float(alpha),
        "strict_alpha": bool(strict_alpha),
        "equivalence_bound": eq_bound,
        "block_column": block_col,
        "require_block_permutation": require_block,
        "nc_max_bias": float(nc_max_bias),
        "min_required_units": int(min_required_units),
        "min_required_rows": int(min_required_rows),
        "stop_p_threshold": stop_p_threshold,
        "stop_p_inclusive": bool(stop_p_inclusive),
        "rule_executable": bool(rule_executable),
    }


def generate_builtin_pilot_script(
    spec: PilotTestSpec,
    *,
    table_name: str | None = None,
    unit_column: str | None = None,
    response_col: str | None = None,
    driver_col: str | None = None,
    target_level: str | None = None,
    block_column: str | None = None,
    expected_direction: str | None = None,
    min_effect: float | None = None,
    alpha: float | None = None,
    equivalence_bound: float | None = None,
    seed: int = 20260101,
    strict_effect: bool | None = None,
    strict_alpha: bool | None = None,
    min_required_units: int | None = None,
    min_required_rows: int | None = None,
    rule_executable: bool | None = None,
) -> str:
    """Emit a deterministic pure-stdlib pilot script enforcing metric kind (r or OLS slope), sign, canonical unit binding, block/pair randomizations, and variance checks (D-P0-01..04)."""
    parsed_commit = _parse_builtin_statistical_commitments(
        spec,
        {
            "expected_direction": expected_direction,
            "min_effect": min_effect,
            "alpha": alpha,
            "equivalence_bound": equivalence_bound,
            "block_column": block_column,
            "strict_effect": strict_effect,
            "strict_alpha": strict_alpha,
            "min_required_units": min_required_units,
            "min_required_rows": min_required_rows,
        },
    )
    if rule_executable is False:
        parsed_commit["rule_executable"] = False
    cfg_json = json.dumps(
        {
            "test_id": spec.test_id,
            "question_id": spec.question_id,
            "partition": spec.partition,
            "primary_metric": spec.primary_metric,
            "metric_kind": parsed_commit["metric_kind"],
            "table_name": table_name or "",
            "unit_column": unit_column or "",
            "block_column": block_column if block_column is not None else parsed_commit["block_column"],
            "require_block_permutation": parsed_commit["require_block_permutation"],
            "response_col": response_col or "",
            "driver_col": driver_col or "",
            "target_level": target_level or "within_unit",
            "expected_direction": parsed_commit["expected_direction"],
            "min_effect": parsed_commit["min_effect"],
            "strict_effect": parsed_commit["strict_effect"],
            "alpha": parsed_commit["alpha"],
            "strict_alpha": parsed_commit["strict_alpha"],
            "equivalence_bound": parsed_commit["equivalence_bound"],
            "nc_max_bias": parsed_commit["nc_max_bias"],
            "min_required_units": parsed_commit["min_required_units"],
            "min_required_rows": parsed_commit["min_required_rows"],
            "stop_p_threshold": parsed_commit["stop_p_threshold"],
            "stop_p_inclusive": parsed_commit["stop_p_inclusive"],
            "rule_executable": parsed_commit["rule_executable"],
            "seed": int(seed),
        },
        ensure_ascii=False,
    )
    return (
        "#!/usr/bin/env python3\n"
        "from __future__ import annotations\n"
        "import csv, json, math, random, re, statistics, unicodedata\n"
        "from pathlib import Path\n\n"
        f"CFG = json.loads({cfg_json!r})\n"
        "OBS_LEVEL_ID_COLS = {\n"
        "    'row_id', 'record_id', 'observation_id', 'obs_id', 'sample_id',\n"
        "    'subsample_id', 'measurement_id', 'cell_id', 'pixel_id', 'index'\n"
        "}\n"
        "_MISSING_UNIT_TOKENS = {'', 'na', 'n/a', '#n/a', 'nan', 'null', 'none', '.', 'nodata', 'missing', '-', '--'}\n"
        "_INTEGRAL_FLOAT_RE = re.compile(r'^([+-]?\\d+)(?:\\.0+)?$')\n"
        "_DECIMAL_FLOAT_RE = re.compile(r'^([+-]?)0*(\\d+)\\.(\\d*?[1-9])0*$')\n"
        "_LEADING_ZERO_INT_RUN_RE = re.compile(r'(?<![.\\d])0+(\\d+)')\n\n"
        "def _canonicalize_unit_id(raw: str) -> str:\n"
        "    norm = unicodedata.normalize('NFKC', str(raw or '')).strip()\n"
        "    if not norm or norm.casefold() in _MISSING_UNIT_TOKENS:\n"
        "        return ''\n"
        "    m_int = _INTEGRAL_FLOAT_RE.match(norm)\n"
        "    if m_int:\n"
        "        return str(int(m_int.group(1)))\n"
        "    m_dec = _DECIMAL_FLOAT_RE.match(norm)\n"
        "    if m_dec:\n"
        "        sign = '-' if m_dec.group(1) == '-' else ''\n"
        "        int_part = m_dec.group(2) or '0'\n"
        "        frac_part = m_dec.group(3)\n"
        "        if int_part == '0' and not frac_part:\n"
        "            return '0'\n"
        "        return f'{sign}{int_part}.{frac_part}'\n"
        "    return _LEADING_ZERO_INT_RUN_RE.sub(r'\\1', norm.casefold())\n\n"
        "def _resolve_unit_col(headers: list[str], hint: str) -> str:\n"
        "    h_clean = hint.strip()\n"
        "    if not h_clean or ' ' in h_clean:\n"
        "        return ''\n"
        "    h_low = h_clean.lower()\n"
        "    if h_low in OBS_LEVEL_ID_COLS:\n"
        "        return ''\n"
        "    exact_ci = [col for col in headers if col.strip().lower() == h_low]\n"
        "    if len(exact_ci) > 1:\n"
        "        return ''\n"
        "    if len(exact_ci) == 1:\n"
        "        return exact_ci[0]\n"
        "    if not h_low.endswith('_id'):\n"
        "        stem = h_low.rstrip('s')\n"
        "        alias_hits = [\n"
        "            col for col in headers\n"
        "            if col.strip().lower() in {f'{h_low}_id', f'{stem}_id', stem}\n"
        "            and col.strip().lower() not in OBS_LEVEL_ID_COLS\n"
        "        ]\n"
        "        if len(alias_hits) == 1:\n"
        "            return alias_hits[0]\n"
        "    return ''\n\n"
        "def _resolve_block_col(headers: list[str], hint: str, u_col: str) -> str:\n"
        "    if hint:\n"
        "        matches = [col for col in headers if col.strip().lower() == hint.strip().lower() and col != u_col]\n"
        "        return matches[0] if len(matches) == 1 else ''\n"
        "    for cand in ('block_id', 'block', 'pair_id', 'pair', 'stratum_id', 'stratum'):\n"
        "        matches = [col for col in headers if col.strip().lower() == cand and col != u_col]\n"
        "        if len(matches) == 1:\n"
        "            return matches[0]\n"
        "    return ''\n\n"
        "def _to_float(val: str) -> float | None:\n"
        "    s = val.strip()\n"
        "    if not s or s.lower() in {'na', 'n/a', 'nan', 'null', 'none', '.', '-9999', '-9999.0'}:\n"
        "        return None\n"
        "    try:\n"
        "        v = float(s)\n"
        "        return v if math.isfinite(v) else None\n"
        "    except (ValueError, OverflowError):\n"
        "        return None\n\n"
        "def _corr(xs: list[float], ys: list[float]) -> float | None:\n"
        "    n = len(xs)\n"
        "    if n < 3:\n"
        "        return None\n"
        "    mx = sum(xs) / n\n"
        "    my = sum(ys) / n\n"
        "    dxs = [x - mx for x in xs]\n"
        "    dys = [y - my for y in ys]\n"
        "    sx_max = max((abs(v) for v in dxs), default=0.0)\n"
        "    sy_max = max((abs(v) for v in dys), default=0.0)\n"
        "    if sx_max == 0.0 or sy_max == 0.0:\n"
        "        return None\n"
        "    nx = [v / sx_max for v in dxs]\n"
        "    ny = [v / sy_max for v in dys]\n"
        "    dx = math.sqrt(sum(v * v for v in nx))\n"
        "    dy = math.sqrt(sum(v * v for v in ny))\n"
        "    if dx == 0.0 or dy == 0.0:\n"
        "        return None\n"
        "    num = sum(a * b for a, b in zip(nx, ny))\n"
        "    return max(-1.0, min(1.0, num / (dx * dy)))\n\n"
        "def _ols_slope(xs: list[float], ys: list[float]) -> float | None:\n"
        "    n = len(xs)\n"
        "    if n < 3:\n"
        "        return None\n"
        "    mx = sum(xs) / n\n"
        "    my = sum(ys) / n\n"
        "    dxs = [x - mx for x in xs]\n"
        "    dys = [y - my for y in ys]\n"
        "    sx_max = max((abs(v) for v in dxs), default=0.0)\n"
        "    sy_max = max((abs(v) for v in dys), default=0.0)\n"
        "    if sx_max == 0.0 or sy_max == 0.0:\n"
        "        return None\n"
        "    nx = [v / sx_max for v in dxs]\n"
        "    ny = [v / sy_max for v in dys]\n"
        "    sxx = sum(v * v for v in nx)\n"
        "    if sxx == 0.0:\n"
        "        return None\n"
        "    return (sum(a * b for a, b in zip(nx, ny)) / sxx) * (sy_max / sx_max)\n\n"
        "def _fisher_ci95(r_val: float, n_eff: int) -> tuple[float | None, float | None]:\n"
        "    if n_eff <= 3:\n"
        "        return None, None\n"
        "    rc = max(-0.999999, min(0.999999, r_val))\n"
        "    z = 0.5 * math.log((1.0 + rc) / (1.0 - rc))\n"
        "    se = 1.0 / math.sqrt(n_eff - 3.0)\n"
        "    return math.tanh(z - 1.959964 * se), math.tanh(z + 1.959964 * se)\n\n"
        "def main() -> None:\n"
        "    tables = sorted(list(Path('.').rglob('*.csv')) + list(Path('.').rglob('*.tsv')))\n"
        "    if not tables:\n"
        "        print(json.dumps({'status': 'COMPLETED', 'decision_result': 'INCONCLUSIVE', 'summary': 'No staged CSV/TSV files found.', 'metrics': {'n_rows': 0}}))\n"
        "        return\n"
        "    if CFG['table_name']:\n"
        "        exact_rel = [t for t in tables if t.as_posix() == CFG['table_name']]\n"
        "        matches = exact_rel if exact_rel else [t for t in tables if t.name == CFG['table_name']]\n"
        "        if not matches:\n"
        "            print(json.dumps({'status': 'COMPLETED', 'decision_result': 'INCONCLUSIVE', 'summary': 'Declared table_name not found in staged files.', 'metrics': {'n_rows': 0}}))\n"
        "            return\n"
        "        if len(matches) > 1:\n"
        "            print(json.dumps({'status': 'COMPLETED', 'decision_result': 'INCONCLUSIVE', 'summary': 'Ambiguous table_name matched multiple staged files; specify relative path.', 'metrics': {'n_matches': len(matches)}}))\n"
        "            return\n"
        "        target = matches[0]\n"
        "    elif len(tables) == 1 and CFG['partition'] == 'discovery':\n"
        "        target = tables[0]\n"
        "    else:\n"
        "        print(json.dumps({'status': 'COMPLETED', 'decision_result': 'INCONCLUSIVE', 'summary': 'Explicit table_name required when multiple tables exist or on confirmatory partitions.', 'metrics': {'n_tables': len(tables)}}))\n"
        "        return\n"
        "    if not CFG['rule_executable']:\n"
        "        print(json.dumps({'status': 'COMPLETED', 'decision_result': 'INCONCLUSIVE', 'summary': 'Registered decision_rule or primary_metric is not executable by built-in correlation/OLS-slope runner.', 'metrics': {'n_rows': 0}}))\n"
        "        return\n"
        "    delim = '\\t' if target.suffix.lower() == '.tsv' else ','\n"
        "    with target.open('r', encoding='utf-8-sig', errors='replace', newline='') as fh:\n"
        "        rows = [r for r in csv.reader(fh, delimiter=delim) if any(c.strip() for c in r)]\n"
        "    if len(rows) < 6:\n"
        "        print(json.dumps({'status': 'COMPLETED', 'decision_result': 'INCONCLUSIVE', 'summary': 'Insufficient rows in staged partition.', 'metrics': {'n_rows': max(0, len(rows) - 1)}}))\n"
        "        return\n"
        "    headers = [h.strip() for h in rows[0]]\n"
        "    if len({h.lower() for h in headers if h}) != len([h for h in headers if h]):\n"
        "        u_dup_check = [h.lower() for h in headers if h.lower() == CFG['unit_column'].strip().lower()]\n"
        "        if len(u_dup_check) > 1:\n"
        "            print(json.dumps({'status': 'COMPLETED', 'decision_result': 'INCONCLUSIVE', 'summary': 'Duplicate unit column header detected in staged table.', 'metrics': {'n_rows': len(rows) - 1}}))\n"
        "            return\n"
        "    data = rows[1:]\n"
        "    u_col = _resolve_unit_col(headers, CFG['unit_column'])\n"
        "    if not u_col:\n"
        "        print(json.dumps({'status': 'COMPLETED', 'decision_result': 'INCONCLUSIVE', 'summary': 'Declared independent unit column missing, non-unique, or observation-level ID rejected (no arbitrary *_id fallback).', 'metrics': {'n_rows': len(data)}}))\n"
        "        return\n"
        "    b_col = _resolve_block_col(headers, CFG['block_column'], u_col) if (CFG['block_column'] or CFG['require_block_permutation']) else ''\n"
        "    if (CFG['block_column'] or CFG['require_block_permutation']) and not b_col:\n"
        "        print(json.dumps({'status': 'COMPLETED', 'decision_result': 'INCONCLUSIVE', 'summary': 'Registered block/pair randomization column absent from staged table.', 'metrics': {'n_rows': len(data)}}))\n"
        "        return\n"
        "    explicit_binding = bool(CFG['response_col'] and CFG['driver_col'] and CFG['target_level'] in {'within_unit', 'between_unit'})\n"
        "    if CFG['response_col'] and CFG['driver_col']:\n"
        "        if headers.count(CFG['response_col']) != 1 or headers.count(CFG['driver_col']) != 1:\n"
        "            print(json.dumps({'status': 'COMPLETED', 'decision_result': 'INCONCLUSIVE', 'summary': 'Declared driver_col or response_col absent or non-unique in table headers.', 'metrics': {'n_rows': len(data)}}))\n"
        "            return\n"
        "        y_col, x_col = CFG['response_col'], CFG['driver_col']\n"
        "    else:\n"
        "        print(json.dumps({'status': 'COMPLETED', 'decision_result': 'INCONCLUSIVE', 'summary': 'Explicit driver_col, response_col, and target_level required before claiming directional support.', 'metrics': {'n_rows': len(data), 'file': target.name}}))\n"
        "        return\n"
        "    if y_col == x_col:\n"
        "        print(json.dumps({'status': 'COMPLETED', 'decision_result': 'INCONCLUSIVE', 'summary': 'driver_col and response_col must be distinct.', 'metrics': {'n_rows': len(data)}}))\n"
        "        return\n"
        "    yi, xi, ui = headers.index(y_col), headers.index(x_col), headers.index(u_col)\n"
        "    bi = headers.index(b_col) if b_col else -1\n"
        "    by_unit: dict[str, list[tuple[float, float]]] = {}\n"
        "    all_seen_units: set[str] = set()\n"
        "    unit_blocks: dict[str, set[str]] = {}\n"
        "    n_complete_pairs = 0\n"
        "    for r in data:\n"
        "        if ui < len(r):\n"
        "            cu_seen = _canonicalize_unit_id(r[ui])\n"
        "            if cu_seen:\n"
        "                all_seen_units.add(cu_seen)\n"
        "        if max(yi, xi, ui, bi) >= len(r):\n"
        "            continue\n"
        "        xv, yv = _to_float(r[xi]), _to_float(r[yi])\n"
        "        uv = _canonicalize_unit_id(r[ui])\n"
        "        if uv and xv is not None and yv is not None:\n"
        "            by_unit.setdefault(uv, []).append((xv, yv))\n"
        "            n_complete_pairs += 1\n"
        "            if bi >= 0:\n"
        "                bv = _canonicalize_unit_id(r[bi])\n"
        "                if bv:\n"
        "                    unit_blocks.setdefault(uv, set()).add(bv)\n"
        "    units = sorted(by_unit.keys())\n"
        "    if len(units) < 5:\n"
        "        print(json.dumps({'status': 'COMPLETED', 'decision_result': 'INCONCLUSIVE', 'summary': f'Insufficient independent units (n_units={len(units)} < 5) for unit-level permutation.', 'metrics': {'n_units': len(units), 'n_total_units': len(all_seen_units), 'n_rows': n_complete_pairs, 'n_input_rows': len(data), 'n_excluded_rows': len(data) - n_complete_pairs}}))\n"
        "        return\n"
        "    stat_fn = _ols_slope if CFG['metric_kind'] == 'slope' else _corr\n"
        "    unit_mx = [statistics.mean(p[0] for p in by_unit[u]) for u in units]\n"
        "    unit_my = [statistics.mean(p[1] for p in by_unit[u]) for u in units]\n"
        "    r_between = _corr(unit_mx, unit_my)\n"
        "    slope_between = _ols_slope(unit_mx, unit_my)\n"
        "    centered_units: list[tuple[str, list[float], list[float]]] = []\n"
        "    wx: list[float] = []\n"
        "    wy: list[float] = []\n"
        "    for u in units:\n"
        "        pts = by_unit[u]\n"
        "        if len(pts) >= 2:\n"
        "            mx_u = statistics.mean(p[0] for p in pts)\n"
        "            my_u = statistics.mean(p[1] for p in pts)\n"
        "            cx = [p[0] - mx_u for p in pts]\n"
        "            cy = [p[1] - my_u for p in pts]\n"
        "            # NEW D-R3-P0-02 & NEW D-R4-P0-01: scale-aware retention of repeated units contributing to the pooled denominator (never drop valid 1e-12-scale variance)\n"
        "            keep_u = (\n"
        "                (any(v != 0.0 for v in cx) or any(v != 0.0 for v in cy))\n"
        "                if CFG['metric_kind'] == 'correlation'\n"
        "                else any(v != 0.0 for v in cx)\n"
        "            )\n"
        "            if keep_u:\n"
        "                centered_units.append((u, cx, cy))\n"
        "                wx.extend(cx)\n"
        "                wy.extend(cy)\n"
        "    r_within = _corr(wx, wy) if len(wx) >= 4 else None\n"
        "    slope_within = _ols_slope(wx, wy) if len(wx) >= 4 else None\n"
        "    t_level = CFG['target_level'] or 'within_unit'\n"
        "    rng = random.Random(CFG['seed'])\n"
        "    n_perm = 199\n"
        "    exceed = 0\n"
        "    null_stats: list[float] = []\n"
        "    if t_level == 'within_unit':\n"
        "        if len(units) == n_complete_pairs:\n"
        "            print(json.dumps({'status': 'COMPLETED', 'decision_result': 'INCONCLUSIVE', 'summary': 'Row-level pseudoreplication detected (n_units == n_rows with zero repeated observations per unit).', 'metrics': {'n_units': len(units), 'n_rows': n_complete_pairs, 'n_input_rows': len(data)}}))\n"
        "            return\n"
        "        if len(centered_units) < 5 or len(wx) < 10:\n"
        "            if len(wx) >= 10 or (any(len(by_unit[u]) >= 2 for u in units) and len(centered_units) == 0):\n"
        "                print(json.dumps({'status': 'COMPLETED', 'decision_result': 'INCONCLUSIVE_DEGENERATE', 'summary': 'Zero or degenerate within-unit variance; statistic undefined.', 'metrics': {'degenerate_variance': True, 'n_units': 0, 'n_total_units': len(all_seen_units), 'n_rows': n_complete_pairs, 'n_input_rows': len(data)}}))\n"
        "                return\n"
        "            print(json.dumps({'status': 'COMPLETED', 'decision_result': 'INCONCLUSIVE', 'summary': 'Insufficient repeated within-unit variation for within_unit target_level; refusing silent fallback to between_unit.', 'metrics': {'n_units': len(centered_units), 'n_total_units': len(all_seen_units), 'n_rows': len(wx), 'n_input_rows': len(data)}}))\n"
        "            return\n"
        "        obs_w = stat_fn(wx, wy)\n"
        "        if obs_w is None:\n"
        "            print(json.dumps({'status': 'COMPLETED', 'decision_result': 'INCONCLUSIVE_DEGENERATE', 'summary': 'Zero within-unit driver or response variance; statistic undefined.', 'metrics': {'degenerate_variance': True, 'n_units': len(centered_units), 'n_rows': len(wx), 'n_input_rows': len(data)}}))\n"
        "            return\n"
        "        obs_stat = obs_w\n"
        "        n_analyzed_units = len(centered_units)\n"
        "        n_analyzed_rows = len(wx)\n"
        "        if b_col:\n"
        "            # D-P0-03: Shared sign-flip randomization within each block/pair when block_column is registered!\n"
        "            block_unit_groups: dict[str, list[list[float]]] = {}\n"
        "            ordered_block_keys: list[str] = []\n"
        "            for u_name, _, cy in centered_units:\n"
        "                bset = unit_blocks.get(u_name, set())\n"
        "                if len(bset) != 1:\n"
        "                    print(json.dumps({'status': 'COMPLETED', 'decision_result': 'INCONCLUSIVE', 'summary': f'Unit {u_name} lacks unique exchangeability block/pair in {b_col}.', 'metrics': {'n_units': len(centered_units), 'n_rows': len(wx)}}))\n"
        "                    return\n"
        "                bk = next(iter(bset))\n"
        "                if bk not in block_unit_groups:\n"
        "                    ordered_block_keys.append(bk)\n"
        "                    block_unit_groups[bk] = []\n"
        "                block_unit_groups[bk].append(cy)\n"
        "            if (1 << min(len(ordered_block_keys), 20)) < 20:\n"
        "                print(json.dumps({'status': 'COMPLETED', 'decision_result': 'INCONCLUSIVE', 'summary': f'Insufficient independent blocks/pairs (n_blocks={len(ordered_block_keys)}, 2^n_blocks < 20) for shared block sign-flip.', 'metrics': {'n_units': len(centered_units), 'n_blocks': len(ordered_block_keys), 'n_rows': len(wx)}}))\n"
        "                return\n"
        "            stat_mode = 'within_unit_block_shared_sign_flip'\n"
        "            unit_block_map = {u_name: next(iter(unit_blocks[u_name])) for u_name, _, _ in centered_units}\n"
        "            nb_k = len(ordered_block_keys)\n"
        "            if nb_k <= 12:\n"
        "                tot_b = 1 << nb_k\n"
        "                for mask in range(tot_b):\n"
        "                    null_wy: list[float] = []\n"
        "                    for u_name, _, cy in centered_units:\n"
        "                        b_idx = ordered_block_keys.index(unit_block_map[u_name])\n"
        "                        fb = 1.0 if ((mask >> b_idx) & 1) == 0 else -1.0\n"
        "                        null_wy.extend(fb * v for v in cy)\n"
        "                    ns = stat_fn(wx, null_wy)\n"
        "                    ns_val = ns if ns is not None else 0.0\n"
        "                    null_stats.append(ns_val)\n"
        "                    if abs(ns_val) >= abs(obs_stat) - 1e-12:\n"
        "                        exceed += 1\n"
        "                p_perm_exact: float | None = exceed / tot_b\n"
        "            else:\n"
        "                p_perm_exact = None\n"
        "                n_perm = 999\n"
        "                for _ in range(n_perm):\n"
        "                    block_flips = {bk: (-1.0 if rng.random() < 0.5 else 1.0) for bk in ordered_block_keys}\n"
        "                    null_wy = []\n"
        "                    for u_name, _, cy in centered_units:\n"
        "                        fb = block_flips[unit_block_map[u_name]]\n"
        "                        null_wy.extend(fb * v for v in cy)\n"
        "                    ns = stat_fn(wx, null_wy)\n"
        "                    ns_val = ns if ns is not None else 0.0\n"
        "                    null_stats.append(ns_val)\n"
        "                    if abs(ns_val) >= abs(obs_stat) - 1e-12:\n"
        "                        exceed += 1\n"
        "        else:\n"
        "            stat_mode = 'within_unit_whole_cluster_sign_flip'\n"
        "            nu_k = len(centered_units)\n"
        "            if nu_k <= 12:\n"
        "                tot_u = 1 << nu_k\n"
        "                for mask in range(tot_u):\n"
        "                    null_wy = []\n"
        "                    for u_i, (_, _, cy) in enumerate(centered_units):\n"
        "                        flip = 1.0 if ((mask >> u_i) & 1) == 0 else -1.0\n"
        "                        null_wy.extend(flip * v for v in cy)\n"
        "                    ns = stat_fn(wx, null_wy)\n"
        "                    ns_val = ns if ns is not None else 0.0\n"
        "                    null_stats.append(ns_val)\n"
        "                    if abs(ns_val) >= abs(obs_stat) - 1e-12:\n"
        "                        exceed += 1\n"
        "                p_perm_exact = exceed / tot_u\n"
        "            else:\n"
        "                p_perm_exact = None\n"
        "                n_perm = 999\n"
        "                for _ in range(n_perm):\n"
        "                    null_wy = []\n"
        "                    for _, _, cy in centered_units:\n"
        "                        flip = -1.0 if rng.random() < 0.5 else 1.0\n"
        "                        null_wy.extend(flip * v for v in cy)\n"
        "                    ns = stat_fn(wx, null_wy)\n"
        "                    ns_val = ns if ns is not None else 0.0\n"
        "                    null_stats.append(ns_val)\n"
        "                    if abs(ns_val) >= abs(obs_stat) - 1e-12:\n"
        "                        exceed += 1\n"
        "    else:\n"
        "        p_perm_exact = None\n"
        "        n_analyzed_units = len(units)\n"
        "        n_analyzed_rows = n_complete_pairs\n"
        "        block_groups: dict[str, list[int]] = {}\n"
        "        if b_col:\n"
        "            for idx_u, u in enumerate(units):\n"
        "                bset = unit_blocks.get(u, set())\n"
        "                if len(bset) != 1:\n"
        "                    print(json.dumps({'status': 'COMPLETED', 'decision_result': 'INCONCLUSIVE', 'summary': f'Unit {u} lacks unique exchangeability block in {b_col}.', 'metrics': {'n_units': len(units), 'n_rows': n_complete_pairs}}))\n"
        "                    return\n"
        "                block_groups.setdefault(next(iter(bset)), []).append(idx_u)\n"
        "            total_perms = 1\n"
        "            for idxs in block_groups.values():\n"
        "                total_perms *= math.factorial(len(idxs))\n"
        "                if total_perms >= 20:\n"
        "                    break\n"
        "            if total_perms < 20:\n"
        "                print(json.dumps({'status': 'COMPLETED', 'decision_result': 'INCONCLUSIVE', 'summary': f'Insufficient block-stratified permutations ({total_perms} < 20) for confirmatory inference.', 'metrics': {'n_units': len(units), 'n_blocks': len(block_groups), 'n_rows': n_complete_pairs}}))\n"
        "                return\n"
        "            bx: list[float] = []\n"
        "            by_groups: list[list[float]] = []\n"
        "            analyzed_b_units = 0\n"
        "            analyzed_b_rows = 0\n"
        "            for idxs in block_groups.values():\n"
        "                if len(idxs) >= 2:\n"
        "                    analyzed_b_units += len(idxs)\n"
        "                    analyzed_b_rows += sum(len(by_unit[units[i]]) for i in idxs)\n"
        "                    mx_b = statistics.mean(unit_mx[i] for i in idxs)\n"
        "                    my_b = statistics.mean(unit_my[i] for i in idxs)\n"
        "                    bx.extend(unit_mx[i] - mx_b for i in idxs)\n"
        "                    by_groups.append([unit_my[i] - my_b for i in idxs])\n"
        "            obs_b = stat_fn(bx, [v for g in by_groups for v in g]) if len(bx) >= 3 else None\n"
        "            if obs_b is None:\n"
        "                print(json.dumps({'status': 'COMPLETED', 'decision_result': 'INCONCLUSIVE_DEGENERATE', 'summary': 'Zero within-block between-unit variance; statistic undefined.', 'metrics': {'degenerate_variance': True, 'n_units': analyzed_b_units, 'n_total_units': len(all_seen_units), 'n_blocks': len(block_groups), 'n_rows': analyzed_b_rows, 'n_input_rows': len(data)}}))\n"
        "                return\n"
        "            obs_stat = obs_b\n"
        "            if CFG['metric_kind'] == 'slope':\n"
        "                slope_between = obs_b\n"
        "            else:\n"
        "                r_between = obs_b\n"
        "            n_analyzed_units = analyzed_b_units\n"
        "            n_analyzed_rows = analyzed_b_rows\n"
        "            stat_mode = 'between_unit_block_stratified_permutation'\n"
        "            for _ in range(n_perm):\n"
        "                perm_by: list[float] = []\n"
        "                for g in by_groups:\n"
        "                    sg = list(g)\n"
        "                    rng.shuffle(sg)\n"
        "                    perm_by.extend(sg)\n"
        "                ns = stat_fn(bx, perm_by)\n"
        "                ns_val = ns if ns is not None else 0.0\n"
        "                null_stats.append(ns_val)\n"
        "                if abs(ns_val) >= abs(obs_stat) - 1e-12:\n"
        "                    exceed += 1\n"
        "        else:\n"
        "            obs_u = stat_fn(unit_mx, unit_my)\n"
        "            if obs_u is None:\n"
        "                print(json.dumps({'status': 'COMPLETED', 'decision_result': 'INCONCLUSIVE_DEGENERATE', 'summary': 'Zero between-unit driver or response variance; statistic undefined.', 'metrics': {'degenerate_variance': True, 'n_units': len(units), 'n_total_units': len(all_seen_units), 'n_rows': n_complete_pairs, 'n_input_rows': len(data)}}))\n"
        "                return\n"
        "            obs_stat = obs_u\n"
        "            stat_mode = 'between_unit_mean_permutation'\n"
        "            for _ in range(n_perm):\n"
        "                perm_my = list(unit_my)\n"
        "                rng.shuffle(perm_my)\n"
        "                ns = stat_fn(unit_mx, perm_my)\n"
        "                ns_val = ns if ns is not None else 0.0\n"
        "                null_stats.append(ns_val)\n"
        "                if abs(ns_val) >= abs(obs_stat) - 1e-12:\n"
        "                    exceed += 1\n"
        "    p_perm = p_perm_exact if p_perm_exact is not None else ((exceed + 1.0) / (n_perm + 1.0))\n"
        "    null_mean = statistics.mean(null_stats) if null_stats else 0.0\n"
        "    nc_centered = abs(null_mean) <= float(CFG['nc_max_bias'])\n"
        "    # NEW D-R2-P1-02: Only compute unclustered Fisher-z CI on unblocked between-unit correlation!\n"
        "    if CFG['metric_kind'] == 'correlation' and stat_mode == 'between_unit_mean_permutation':\n"
        "        ci_low, ci_high = _fisher_ci95(obs_stat, n_analyzed_units)\n"
        "    else:\n"
        "        ci_low, ci_high = None, None\n"
        "    dir_mode = CFG['expected_direction']\n"
        "    min_eff = float(CFG['min_effect'])\n"
        "    strict_eff = bool(CFG['strict_effect'])\n"
        "    alpha_thr = float(CFG['alpha'])\n"
        "    strict_a = bool(CFG['strict_alpha'])\n"
        "    eq_bound = CFG['equivalence_bound']\n"
        "    min_req_u = int(CFG.get('min_required_units') or 0)\n"
        "    min_req_r = int(CFG.get('min_required_rows') or 0)\n"
        "    stop_p_thr = CFG.get('stop_p_threshold')\n"
        "    stop_p_inc = bool(CFG.get('stop_p_inclusive'))\n"
        "    sample_ok = (n_analyzed_units >= min_req_u) and (n_analyzed_rows >= min_req_r)\n"
        "    stop_triggered = bool(stop_p_thr is not None and ((p_perm >= float(stop_p_thr)) if stop_p_inc else (p_perm > float(stop_p_thr))))\n"
        "    p_ok = (p_perm < alpha_thr) if strict_a else (p_perm <= alpha_thr)\n"
        "    if not explicit_binding or not nc_centered or not sample_ok:\n"
        "        decision = 'INCONCLUSIVE'\n"
        "    else:\n"
        "        if dir_mode == 'positive':\n"
        "            dir_ok = (obs_stat > min_eff) if strict_eff else (obs_stat >= min_eff)\n"
        "            opp_sig = ((obs_stat < -min_eff) if strict_eff else (obs_stat <= -min_eff)) and p_ok\n"
        "        elif dir_mode == 'negative':\n"
        "            dir_ok = (obs_stat < -min_eff) if strict_eff else (obs_stat <= -min_eff)\n"
        "            opp_sig = ((obs_stat > min_eff) if strict_eff else (obs_stat >= min_eff)) and p_ok\n"
        "        else:\n"
        "            dir_ok = (abs(obs_stat) > min_eff) if strict_eff else (abs(obs_stat) >= min_eff)\n"
        "            opp_sig = False\n"
        "        if dir_ok and p_ok and not stop_triggered:\n"
        "            decision = 'SUPPORTS'\n"
        "        elif opp_sig:\n"
        "            decision = 'REFUTES'\n"
        "        elif eq_bound is not None and ci_low is not None and ci_high is not None and ci_low > -float(eq_bound) and ci_high < float(eq_bound):\n"
        "            decision = 'NULL'\n"
        "        else:\n"
        "            decision = 'INCONCLUSIVE'\n"
        "    out = {\n"
        "        'status': 'COMPLETED',\n"
        "        'decision_result': decision,\n"
        "        'p_value': p_perm,\n"
        "        'effect': obs_stat,\n"
        "        'equivalence_established': bool(decision == 'NULL'),\n"
        "        'metrics': {\n"
        "            'file': target.name,\n"
        "            'metric_kind': CFG['metric_kind'],\n"
        "            'unit_column': u_col,\n"
        "            'block_column': b_col,\n"
        "            'driver_column': x_col,\n"
        "            'response_column': y_col,\n"
        "            'target_level': t_level,\n"
        "            'expected_direction': dir_mode,\n"
        "            'min_effect': min_eff,\n"
        "            'alpha': alpha_thr,\n"
        "            'degenerate_variance': False,\n"
        "            'n_input_rows': len(data),\n"
        "            'n_analyzed_rows': n_analyzed_rows,\n"
        "            'n_excluded_rows': len(data) - n_analyzed_rows,\n"
        "            'n_total_units': len(all_seen_units),\n"
        "            'n_analyzed_units': n_analyzed_units,\n"
        "            'n_rows': n_analyzed_rows,\n"
        "            'n_units': n_analyzed_units,\n"
        "            'statistic_mode': stat_mode,\n"
        "            'effect': obs_stat,\n"
        "            'p_value': p_perm,\n"
        "            'ci_low': ci_low,\n"
        "            'ci_high': ci_high,\n"
        "            'equivalence_bound': eq_bound,\n"
        "            'negative_control_null_mean': round(null_mean, 6),\n"
        "            'r_between': (round(r_between, 6) if r_between is not None else None),\n"
        "            'r_within': (round(r_within, 6) if r_within is not None else None),\n"
        "            'r_between_units': (round(r_between, 6) if r_between is not None else None),\n"
        "            'r_within_units': (round(r_within, 6) if r_within is not None else None),\n"
        "            'slope_between': (round(slope_between, 6) if slope_between is not None else None),\n"
        "            'slope_within': (round(slope_within, 6) if slope_within is not None else None),\n"
        "            'unit_permutation_p': p_perm,\n"
        "        },\n"
        "        'summary': f'Decomposition on {target.name} ({CFG[\"metric_kind\"]}, {stat_mode}, dir={dir_mode}): n_units={n_analyzed_units}, obs={obs_stat:.4f}, p_perm={p_perm:.4f}, decision={decision}',\n"
        "    }\n"
        "    print(json.dumps(out))\n\n"
        "if __name__ == '__main__':\n"
        "    main()\n"
    )


def _compute_holm_step_down(p_by_test_id: dict[str, float], total_family_size: int) -> dict[str, float]:
    """Compute exact full-precision step-down Holm-Bonferroni adjusted p-values (B-P2-1, R2-P1-4, D-P0-11)."""
    if not p_by_test_id:
        return {}
    valid_items = [(tid, float(rp)) for tid, rp in p_by_test_id.items() if _is_valid_finite_p(rp)]
    if not valid_items:
        return {}
    m = max(len(valid_items), int(total_family_size))
    ordered = sorted(valid_items, key=lambda kv: (kv[1], kv[0]))
    adjusted: dict[str, float] = {}
    running_max = 0.0
    for rank_idx, (tid, raw_p) in enumerate(ordered):
        mult = max(1, m - rank_idx)
        val = min(1.0, max(0.0, raw_p) * mult)
        running_max = max(running_max, val)
        adjusted[tid] = running_max
    return adjusted


def _compute_family_adjusted_p_values(
    p_by_test_id: dict[str, float],
    total_family_size: int,
    multiplicity_rule: str = "holm_bonferroni_familywise",
) -> dict[str, float]:
    """Apply the preregistered multiplicity rule at full IEEE-754 precision (D-P0-11, D-P1-03)."""
    norm_rule = _normalize_multiplicity_rule(multiplicity_rule, family_size=total_family_size)
    if norm_rule == "bonferroni_familywise":
        m = max(len(p_by_test_id), int(total_family_size), 1)
        return {
            tid: min(1.0, max(0.0, float(rp)) * m)
            for tid, rp in p_by_test_id.items()
            if _is_valid_finite_p(rp)
        }
    if norm_rule == "single_test":
        return {tid: max(0.0, min(1.0, float(rp))) for tid, rp in p_by_test_id.items() if _is_valid_finite_p(rp)}
    return _compute_holm_step_down(p_by_test_id, total_family_size)


class PilotRunner:
    """Executes discovery-only Phase 6 pilots and pre-registered Decision F confirmatory runs."""

    def __init__(
        self,
        workspace: WorkspaceManager,
        state_store: StateStore,
        ledgers: LedgerStore | None = None,
    ) -> None:
        self.workspace = workspace
        self.state_store = state_store
        self.ledgers = ledgers or state_store.ledgers
        self.pilots_dir = self.workspace.workspace_root / "05_PILOT_EXPERIMENTS"
        self._last_coordinator_p: float | None = None

    def _has_script_execution_consent(self, state: dict[str, Any], explicit_consent: bool | None) -> bool:
        """Resolve PI script-execution consent without letting caller flags override explicit stored denial (D35, D-P1-07)."""
        if explicit_consent is False:
            return False
        active_pid = str(state.get("project_id") or "").strip() or None
        for cat in (DecisionCategory.DECISION_G, DecisionCategory.DECISION_D):
            if (
                PIGovernance.check_authorization(
                    self.ledgers,
                    category=cat,
                    required_grant="PILOT_SCRIPT_EXECUTION",
                    project_id=active_pid,
                )
                is not None
            ):
                return True

        if state.get("pi_pilot_script_consent") is False or state.get("allow_pilot_execution") is False:
            return False
        if state.get("pi_pilot_script_consent") is True or state.get("allow_pilot_execution") is True:
            return True

        cfg_path = self.workspace.workspace_root / "00_PROJECT" / "PROJECT_CONFIG.json"
        if cfg_path.is_file():
            try:
                cfg = json.loads(cfg_path.read_text(encoding="utf-8"))
                if isinstance(cfg, dict):
                    if "pi_pilot_script_consent" in cfg:
                        return cfg["pi_pilot_script_consent"] is True
                    if "allow_pilot_execution" in cfg:
                        return cfg["allow_pilot_execution"] is True
            except (OSError, json.JSONDecodeError):
                return False
        return explicit_consent is True

    def _record_matches_project(
        self,
        rec: dict[str, Any],
        active_pid: str,
        all_records: list[dict[str, Any]],
    ) -> bool:
        """Scope tests.jsonl and evidence.jsonl records to active project_id across --fresh-version resets (R4-P1-2)."""
        if not active_pid:
            return True
        m_sub = rec.get("metrics") if isinstance(rec.get("metrics"), dict) else {}
        c_sub = rec.get("confirmation_record") if isinstance(rec.get("confirmation_record"), dict) else {}
        ck_sub = rec.get("confirmation_check") if isinstance(rec.get("confirmation_check"), dict) else {}
        rec_pid = str(
            rec.get("project_id")
            or m_sub.get("project_id")
            or c_sub.get("project_id")
            or ck_sub.get("project_id")
            or ""
        ).strip()
        if rec_pid:
            return rec_pid == active_pid
        arch_root = self.workspace.workspace_root / "_internal" / "archived_versions"
        if arch_root.is_dir() and any(arch_root.iterdir()):
            return False
        for item in all_records:
            im = item.get("metrics") if isinstance(item.get("metrics"), dict) else {}
            ic = item.get("confirmation_record") if isinstance(item.get("confirmation_record"), dict) else {}
            ick = item.get("confirmation_check") if isinstance(item.get("confirmation_check"), dict) else {}
            ipid = str(
                item.get("project_id")
                or im.get("project_id")
                or ic.get("project_id")
                or ick.get("project_id")
                or ""
            ).strip()
            if ipid and ipid != active_pid:
                return False
        return True

    def _find_question_record(self, state: dict[str, Any], question_id: str) -> dict[str, Any]:
        for q in state.get("candidate_questions", []):
            if isinstance(q, dict) and str(q.get("question_id")) == question_id:
                return q
        return {"question_id": question_id, "origin": QuestionOrigin.POST_DATA.value, "estimand_version": 1}

    @staticmethod
    def _extract_column_hint(raw_unit: str | None, fallback_col: str | None) -> str | None:
        """Guard against N8 where prose negative_control text was passed as independent_unit."""
        cand = str(raw_unit or "").strip()
        if cand and re.fullmatch(r"[A-Za-z0-9_.-]{1,64}", cand):
            return cand
        fb = str(fallback_col or "").strip()
        if fb and re.fullmatch(r"[A-Za-z0-9_.-]{1,64}", fb):
            return fb
        return None

    def _resolve_authoritative_unit_info(
        self,
        state: dict[str, Any],
        q_rec: dict[str, Any],
    ) -> tuple[int | None, str, str]:
        """Return (coarsest_rank, authoritative_label, sealed_unit_col) for D-P0-02 hierarchy enforcement."""
        sealed_col = ""
        sealed_path = self.workspace.workspace_root / "_internal" / "partitions" / "holdout_sealed.json"
        if sealed_path.is_file():
            try:
                s_obj = json.loads(sealed_path.read_text(encoding="utf-8"))
                if isinstance(s_obj, dict):
                    sealed_col = str(s_obj.get("unit_column") or "").strip()
            except (OSError, json.JSONDecodeError):
                pass
        cfg_col = ""
        cfg_path = self.workspace.workspace_root / "00_PROJECT" / "PROJECT_CONFIG.json"
        if cfg_path.is_file():
            try:
                c_obj = json.loads(cfg_path.read_text(encoding="utf-8"))
                if isinstance(c_obj, dict):
                    cfg_col = str(c_obj.get("unit_column") or "").strip()
            except (OSError, json.JSONDecodeError):
                pass
        res_col = str((state.get("reserved_validation_data") or {}).get("unit_column") or "").strip()
        q_unit = str(q_rec.get("independent_unit") or "").strip()

        best_rank: int | None = None
        best_label = ""
        for cand in (sealed_col, res_col, cfg_col, q_unit):
            if not cand:
                continue
            rk = _sampling_unit_rank(cand)
            if rk is not None and (best_rank is None or rk > best_rank):
                best_rank = rk
                best_label = cand
        return best_rank, (best_label or sealed_col or res_col or cfg_col or q_unit), sealed_col

    def _validate_analysis_unit_not_finer(
        self,
        unit_col: str,
        state: dict[str, Any],
        q_rec: dict[str, Any],
        partition: str,
    ) -> None:
        """Reject observation-level or finer-grained analysis unit overrides (e.g., plot_id when study unit is site) (D-P0-02)."""
        u_clean = str(unit_col or "").strip()
        if not u_clean:
            return
        if u_clean.lower() in _OBSERVATION_LEVEL_ID_NAMES:
            raise ValueError(
                f"Observation-level unit_column '{u_clean}' rejected as pseudoreplicated (D-P0-02)."
            )
        auth_rank, auth_label, sealed_col = self._resolve_authoritative_unit_info(state, q_rec)
        cand_rank = _sampling_unit_rank(u_clean)
        if cand_rank == 0:
            raise ValueError(
                f"Observation-level unit_column '{u_clean}' rejected as pseudoreplicated (D-P0-02)."
            )
        err_cls_u = HoldoutViolationError if partition in {"holdout", "independent"} else ValueError
        if auth_label and (partition in {"holdout", "independent"} or auth_rank is None or cand_rank is None):
            # D-P0-02: Confirmatory and unknown-hierarchy column names MUST match authoritative sampling unit alias
            known_aliases: set[str] = set()
            for a in (auth_label, sealed_col, q_rec.get("independent_unit")):
                a_low = str(a or "").strip().lower()
                if a_low and a_low not in _OBSERVATION_LEVEL_ID_NAMES:
                    a_stem = re.sub(r"_id$", "", a_low).rstrip("s")
                    known_aliases.update({a_low, f"{a_low}_id", a_stem, f"{a_stem}_id", f"{a_stem}s", f"{a_stem}s_id"})
            u_low_chk = u_clean.lower()
            u_stem_chk = re.sub(r"_id$", "", u_low_chk).rstrip("s")
            if u_low_chk not in known_aliases and u_stem_chk not in known_aliases:
                raise err_cls_u(
                    f"Analysis unit_column '{u_clean}' does not match authoritative independent sampling unit "
                    f"'{auth_label}'; alternate or subdividing unit columns are rejected (D-P0-02)."
                )
        if auth_rank is not None and cand_rank is not None and cand_rank < auth_rank:
            err_cls = HoldoutViolationError if partition in {"holdout", "independent"} else ValueError
            raise err_cls(
                f"Analysis unit_column '{u_clean}' (hierarchy rank={cand_rank}) is finer-grained than authoritative "
                f"independent sampling unit '{auth_label}' (hierarchy rank={auth_rank}) (D-P0-02)."
            )
        if partition == "holdout" and sealed_col:
            s_low = sealed_col.lower()
            u_low = u_clean.lower()
            s_stem = re.sub(r"_id$", "", s_low).rstrip("s")
            u_stem = re.sub(r"_id$", "", u_low).rstrip("s")
            if u_low != s_low and u_stem != s_stem:
                raise HoldoutViolationError(
                    f"Holdout analysis unit_column '{u_clean}' mismatches sealed holdout unit_column '{sealed_col}' (D-P0-02)."
                )

    @staticmethod
    def _select_unit_col_index(headers: list[str], preferred_unit: str | None = None) -> int:
        """Select unit column index prioritizing authoritative preferred_unit, then coarsest ecological hierarchy rank (D-P0-02)."""
        pref = str(preferred_unit or "").strip().lower()
        if pref and pref not in _OBSERVATION_LEVEL_ID_NAMES:
            exact = [i for i, h in enumerate(headers) if h.strip().lower() == pref]
            if len(exact) == 1:
                return exact[0]
            p_stem = re.sub(r"_id$", "", pref).rstrip("s")
            aliases = [
                i
                for i, h in enumerate(headers)
                if h.strip().lower() in {f"{pref}_id", f"{p_stem}_id", p_stem}
                and h.strip().lower() not in _OBSERVATION_LEVEL_ID_NAMES
            ]
            if len(aliases) == 1:
                return aliases[0]
        best_idx = -1
        best_rk = 0
        for idx, h in enumerate(headers):
            h_low = h.strip().lower()
            if not h_low or h_low in _OBSERVATION_LEVEL_ID_NAMES:
                continue
            if h_low in {"unit_id"} or h_low.endswith("_id") or _sampling_unit_rank(h_low) is not None:
                rk = _sampling_unit_rank(h_low)
                eff_rk = rk if rk is not None else (1 if h_low.endswith("_id") else 0)
                if eff_rk > best_rk:
                    best_rk = eff_rk
                    best_idx = idx
        return best_idx

    @staticmethod
    def _extract_builtin_binding(raw_dict: dict[str, Any], default_unit_col: str | None) -> dict[str, Any]:
        return {
            "table_name": str(raw_dict.get("table_name") or "").strip(),
            "unit_column": str(raw_dict.get("unit_column") or default_unit_col or "").strip(),
            "block_column": str(raw_dict.get("block_column") or "").strip(),
            "driver_col": str(raw_dict.get("driver_col") or "").strip(),
            "response_col": str(raw_dict.get("response_col") or "").strip(),
            "target_level": str(raw_dict.get("target_level") or "").strip(),
            "expected_direction": str(raw_dict.get("expected_direction") or "").strip(),
            "min_effect": raw_dict.get("min_effect"),
            "alpha": raw_dict.get("alpha"),
            "equivalence_bound": raw_dict.get("equivalence_bound"),
            "strict_effect": raw_dict.get("strict_effect") is True,
            "strict_alpha": raw_dict.get("strict_alpha") is True,
        }

    @classmethod
    def _canonicalize_builtin_binding(
        cls,
        spec: PilotTestSpec,
        raw_dict: dict[str, Any],
        default_unit_col: str | None,
    ) -> dict[str, Any]:
        """Fail-closed normalization of all effective built-in parameters (incl. strict operators) so registration & CLI reload hashes match (R4-P1-1, R5-P1-1, D-P0-01)."""
        raw_bind = cls._extract_builtin_binding(raw_dict, default_unit_col)
        raw_dir = str(raw_bind.get("expected_direction") or "").strip().lower()
        if raw_dir and raw_dir not in _RECOGNIZED_DIRECTIONS:
            raise ValueError(
                f"Unrecognized expected_direction '{raw_bind['expected_direction']}'; use one of {sorted(_RECOGNIZED_DIRECTIONS)} (R5-P1-1)."
            )
        for num_key in ("min_effect", "alpha", "equivalence_bound"):
            if raw_bind.get(num_key) is not None and _safe_finite_float(raw_bind[num_key]) is None:
                raise ValueError(
                    f"'{num_key}' must be a finite JSON number, got {raw_bind[num_key]!r} (R5-P1-1)."
                )
        if raw_bind.get("alpha") is not None and not (0.0 < float(raw_bind["alpha"]) < 1.0):
            raise ValueError(f"'alpha' must lie in (0, 1), got {raw_bind['alpha']!r} (R5-P1-1).")
        if raw_bind.get("min_effect") is not None and float(raw_bind["min_effect"]) < 0.0:
            raise ValueError(f"'min_effect' must be a non-negative magnitude, got {raw_bind['min_effect']!r} (R5-P1-1).")
        if raw_bind.get("equivalence_bound") is not None and float(raw_bind["equivalence_bound"]) <= 0.0:
            raise ValueError(f"'equivalence_bound' must be positive, got {raw_bind['equivalence_bound']!r} (R5-P1-1).")
        parsed = _parse_builtin_statistical_commitments(spec, raw_bind)
        return {
            "table_name": str(raw_bind.get("table_name") or "").strip(),
            "unit_column": str(raw_bind.get("unit_column") or default_unit_col or "").strip(),
            "block_column": str(raw_bind.get("block_column") or parsed["block_column"] or "").strip(),
            "driver_col": str(raw_bind.get("driver_col") or "").strip(),
            "response_col": str(raw_bind.get("response_col") or "").strip(),
            "target_level": str(raw_bind.get("target_level") or "within_unit").strip(),
            "expected_direction": str(parsed["expected_direction"]),
            "min_effect": float(parsed["min_effect"]),
            "strict_effect": bool(parsed["strict_effect"]),
            "alpha": float(parsed["alpha"]),
            "strict_alpha": bool(parsed["strict_alpha"]),
            "equivalence_bound": parsed["equivalence_bound"],
            "min_required_units": int(parsed["min_required_units"]),
            "min_required_rows": int(parsed["min_required_rows"]),
            "metric_kind": str(parsed["metric_kind"]),
            "rule_executable": bool(parsed["rule_executable"]),
        }

    def _validate_parent_test_lineage(self, spec: PilotTestSpec, *, active_pid: str = "") -> None:
        """Validate parent_test_id existence, same-project/question/partition/estimand_version binding, and acyclicity (D-P1-01)."""
        parent_id = str(spec.parent_test_id or "").strip()
        if not parent_id:
            return
        if parent_id == spec.test_id:
            raise ValueError(f"PilotTestSpec '{spec.test_id}' cannot reference itself as parent_test_id.")
        all_tests = self.ledgers.read_all("tests")
        by_tid: dict[str, dict[str, Any]] = {}
        for rec in all_tests:
            if active_pid and not self._record_matches_project(rec, active_pid, all_tests):
                continue
            tid_r = str(rec.get("test_id") or "").strip()
            if tid_r:
                by_tid[tid_r] = rec
        if parent_id not in by_tid:
            raise ValueError(
                f"PilotTestSpec '{spec.test_id}' references unknown parent_test_id '{parent_id}' not in current project tests.jsonl."
            )
        parent_rec = by_tid[parent_id]
        if str(parent_rec.get("question_id") or "") != spec.question_id:
            raise ValueError(
                f"PilotTestSpec '{spec.test_id}' parent_test_id '{parent_id}' belongs to question "
                f"'{parent_rec.get('question_id')}', not '{spec.question_id}' (cross-family linking forbidden)."
            )
        if str(parent_rec.get("partition") or "discovery") != spec.partition:
            raise ValueError(
                f"PilotTestSpec '{spec.test_id}' parent_test_id '{parent_id}' belongs to partition "
                f"'{parent_rec.get('partition')}', not '{spec.partition}'."
            )
        if int(parent_rec.get("estimand_version", 1)) != int(spec.estimand_version):
            raise ValueError(
                f"PilotTestSpec '{spec.test_id}' estimand_version={spec.estimand_version} mismatches parent_test_id "
                f"'{parent_id}' estimand_version={parent_rec.get('estimand_version')} (D-P1-01)."
            )
        visited: set[str] = {spec.test_id}
        cur = parent_id
        while cur:
            if cur in visited:
                raise ValueError(f"Cycle detected in parent_test_id chain for '{spec.test_id}'.")
            visited.add(cur)
            p_obj = by_tid.get(cur)
            cur = str((p_obj or {}).get("parent_test_id") or "").strip()

    def _load_default_baseline_manifest(self, state: dict[str, Any]) -> dict[str, Any] | None:
        """Load authoritative raw-asset baseline manifest when caller omitted baseline_raw_manifest (D-P1-06)."""
        man_path = self.workspace.workspace_root / "_internal" / "raw_asset_manifest.json"
        if man_path.is_file():
            try:
                obj = json.loads(man_path.read_text(encoding="utf-8"))
                if isinstance(obj, dict) and isinstance(obj.get("files"), dict):
                    return obj
            except (OSError, json.JSONDecodeError):
                pass
        for dv in reversed(state.get("data_versions") or []):
            if isinstance(dv, dict) and isinstance(dv.get("files"), dict):
                return dv
        return None

    def _verify_authorized_decision_f(
        self,
        question_id: str,
        *,
        require_holdout_open: bool,
        project_id: str | None = None,
    ) -> dict[str, Any]:
        grant = "HOLDOUT_OPEN" if require_holdout_open else "DESIGN_FREEZE"
        dec = PIGovernance.check_authorization(
            self.ledgers,
            category=DecisionCategory.DECISION_F,
            required_grant=grant,
            target_id=question_id,
            project_id=project_id,
        )
        if dec is None:
            raise HoldoutViolationError(
                f"Cannot execute confirmatory partition for '{question_id}' without an approved PI Decision F "
                f"granting '{grant}' for the current project."
            )
        return dec

    def _is_dataset_reused_or_not_independent(self, state: dict[str, Any]) -> bool:
        """Detect prior-project dataset overlap from memory startup scan or looks.jsonl (R2-P0-3)."""
        if any(str(lk.get("kind") or "") == "INHERITED_PRIOR_PROJECT_LOOK" for lk in self.ledgers.read_all("looks")):
            return True
        if bool((state.get("memory_sync") or {}).get("reused_data_warnings")):
            return True
        scan_file = self.workspace.workspace_root / "_internal" / "memory_startup_scan.json"
        if scan_file.is_file():
            try:
                scan_obj = json.loads(scan_file.read_text(encoding="utf-8"))
                if (scan_obj.get("independence_check") or {}).get("status") == "NOT_INDEPENDENT":
                    return True
            except (OSError, json.JSONDecodeError):
                pass
        return False

    def _per_question_holdout_history(self) -> tuple[dict[str, int], dict[str, str]]:
        vis_by_q: dict[str, int] = {}
        sha_by_q: dict[str, str] = {}
        for ev in self.ledgers.read_all("holdout"):
            action = str(ev.get("action") or "")
            qids = [str(q) for q in (ev.get("question_ids") or []) if q]
            sha = str(ev.get("script_sha256") or "").strip()
            vis = int(ev.get("distinct_visible_results", 0))
            q_map = ev.get("scripts_by_question")
            if isinstance(q_map, dict):
                for qk, sv in q_map.items():
                    if str(qk).strip() and str(sv).strip():
                        sha_by_q.setdefault(str(qk).strip(), str(sv).strip())
            if action == "OPEN_HOLDOUT" and len(qids) == 1 and sha:
                sha_by_q.setdefault(qids[0], sha)
            elif action in {"RECORD_FAMILY_RESULT", "SPEND_HOLDOUT", "COMPLETE_HOLDOUT"}:
                for q in qids:
                    if sha:
                        sha_by_q.setdefault(q, sha)
                    vis_by_q[q] = vis_by_q.get(q, 0) + vis
        return vis_by_q, sha_by_q

    def _has_effective_visible_holdout_look(self, question_id: str) -> bool:
        """Check get_effective_looks() for any visible or unresolved PENDING holdout look on question_id (D-P0-08)."""
        for lk in self.ledgers.get_effective_looks():
            if str(lk.get("partition") or "") != "holdout":
                continue
            if not bool(lk.get("result_visible", True)):
                continue
            qids = {str(q) for q in (lk.get("question_ids") or []) if q}
            if not qids or question_id in qids:
                return True
        return False

    def _get_opened_holdout_event(self) -> dict[str, Any] | None:
        """Return the immutable first OPEN_HOLDOUT event so later Decision F records cannot shrink family m (D-P0-09)."""
        for ev in self.ledgers.read_all("holdout"):
            if str(ev.get("action") or "") == "OPEN_HOLDOUT":
                return ev
        return None

    def _stage_holdout_partition_files(
        self,
        staging_dir: Path,
        *,
        baseline_manifest: dict[str, Any] | None = None,
    ) -> tuple[list[str], int, dict[str, Any]]:
        """Stage ALL split holdout tables with unconditional digest, disjointness, manifest, and path-containment verification (R2-P1-13, D-P1-05)."""
        sealed_path = self.workspace.workspace_root / "_internal" / "partitions" / "holdout_sealed.json"
        if not sealed_path.is_file():
            raise HoldoutViolationError("No sealed holdout partition file exists in workspace.")
        try:
            sealed = json.loads(sealed_path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError) as exc:
            raise HoldoutViolationError(f"Corrupted holdout_sealed.json: {exc}") from exc
        if not isinstance(sealed, dict):
            raise HoldoutViolationError("holdout_sealed.json must contain a JSON object.")

        unit_col = str(sealed.get("unit_column") or "").strip()
        join_key_map = sealed.get("join_key_map") if isinstance(sealed.get("join_key_map"), dict) else {}
        relpath_map = (
            sealed.get("materialized_relpath_map")
            if isinstance(sealed.get("materialized_relpath_map"), dict)
            else {}
        )
        raw_hold_units = sealed.get("holdout_canon_units") or sealed.get("holdout_units") or []
        canon_hold = {_canonicalize_unit_id(str(u)) for u in raw_hold_units if _canonicalize_unit_id(str(u))}
        if not unit_col or not canon_hold:
            raise HoldoutViolationError("Sealed holdout metadata lacks unit_column or holdout_units.")

        # Unconditionally verify non-empty disjoint discovery unit set and holdout_units_sha256 ledger parity (D-P1-05)!
        raw_disc_units = sealed.get("discovery_canon_units") or sealed.get("discovery_units") or []
        canon_disc = {_canonicalize_unit_id(str(u)) for u in raw_disc_units if _canonicalize_unit_id(str(u))}
        if not canon_disc:
            raise HoldoutViolationError(
                "Sealed holdout metadata lacks discovery_units; refusing unverified holdout staging (D-P1-05)."
            )
        if canon_hold & canon_disc:
            raise HoldoutViolationError(
                "Sealed holdout unit list overlaps discovery units; refusing contaminated holdout staging (D-P1-05)."
            )
        reconstructed_sha = sha256_text("\n".join(sorted(canon_hold)))
        sealed_sha = str(sealed.get("holdout_units_sha256") or "").strip()
        ledger_h_state = self.ledgers.derive_holdout_state()
        ledger_hold_sha = str(ledger_h_state.get("holdout_units_sha256") or "").strip()
        ledger_unit_col = str(ledger_h_state.get("unit_column") or "").strip()
        if not ledger_hold_sha:
            raise HoldoutViolationError(
                "Authoritative holdout.jsonl lacks LOCK_HOLDOUT holdout_units_sha256; refusing unauthenticated holdout staging (D-P1-05)."
            )
        if ledger_unit_col and ledger_unit_col.lower() != unit_col.lower():
            raise HoldoutViolationError(
                f"Sealed holdout unit_column '{unit_col}' mismatches holdout.jsonl unit_column '{ledger_unit_col}' (D-P1-05)."
            )
        if sealed_sha and sealed_sha != ledger_hold_sha:
            raise HoldoutViolationError(
                "Sealed holdout_units_sha256 mismatches authoritative holdout.jsonl ledger digest (D-P1-05)."
            )
        if reconstructed_sha != ledger_hold_sha:
            raise HoldoutViolationError(
                "Reconstructed holdout canonical unit set mismatches authoritative holdout.jsonl digest (D-P1-05)."
            )

        # Unconditionally authenticate discovery partition manifest & complete join_key_map against holdout.jsonl LOCK_HOLDOUT digest (D-P1-05, NEW D-R3-P0-01)!
        ledger_disc_sha = str(ledger_h_state.get("discovery_manifest_sha256") or "").strip()
        disc_part_root = self.workspace.workspace_root / "_internal" / "partitions" / "discovery"
        if not ledger_disc_sha or not disc_part_root.is_dir():
            raise HoldoutViolationError(
                "Missing LOCK_HOLDOUT discovery_manifest_sha256 or _internal/partitions/discovery directory; "
                "refusing unauthenticated holdout staging (D-P1-05, NEW D-R3-P0-01)."
            )
        verified_disc = self.workspace.verify_discovery_partition_manifest()
        v_files = verified_disc.get("files") if isinstance(verified_disc.get("files"), dict) else {}
        if not v_files:
            raise HoldoutViolationError(
                "Authenticated discovery_manifest.json contains zero split table entries; refusing holdout staging (D-P1-05)."
            )

        baseline_files = (
            set((baseline_manifest.get("files") or {}).keys())
            if (isinstance(baseline_manifest, dict) and isinstance(baseline_manifest.get("files"), dict))
            else set()
        )
        if not relpath_map:
            raise HoldoutViolationError(
                "holdout_sealed.json lacks the authenticated materialized_relpath_map of registered split tables; "
                "refusing to enumerate arbitrary raw tables for holdout staging (D-P1-05)."
            )
        expected_map = {
            str(meta.get("source_relpath")): str(out_k)
            for out_k, meta in v_files.items()
            if isinstance(meta, dict) and meta.get("source_relpath")
        }
        if not expected_map or dict(relpath_map) != expected_map:
            raise HoldoutViolationError(
                "holdout_sealed.json materialized_relpath_map mismatches authenticated discovery_manifest.json (D-P1-05)."
            )

        if not isinstance(sealed.get("join_key_map"), dict) or not join_key_map:
            raise HoldoutViolationError(
                "holdout_sealed.json lacks a complete join_key_map for registered split tables; refusing unauthenticated holdout staging (D-P1-05)."
            )
        for raw_k in relpath_map:
            if baseline_files and str(raw_k) not in baseline_files:
                raise HoldoutViolationError(
                    f"holdout_sealed.json references unauthenticated raw table '{raw_k}' absent from baseline raw manifest (D-P1-05)."
                )
        for jk_rel, jk_val in join_key_map.items():
            if str(jk_rel) not in relpath_map or not str(jk_val or "").strip():
                raise HoldoutViolationError(
                    f"holdout_sealed.json join_key_map contains invalid or undeclared table/key entry '{jk_rel}': {jk_val!r} (D-P1-05)."
                )
        candidate_pairs = [(str(raw_rel), str(out_rel)) for raw_rel, out_rel in sorted(relpath_map.items())]
        missing_jk = [rr for rr, _ in candidate_pairs if not str(join_key_map.get(rr) or "").strip()]
        if missing_jk:
            raise HoldoutViolationError(
                f"holdout_sealed.json join_key_map omits registered split table(s) {missing_jk} (D-P1-05)."
            )
        for out_k, meta in v_files.items():
            if not isinstance(meta, dict):
                raise HoldoutViolationError("Malformed file entry in discovery_manifest.json (D-P1-05).")
            src_r = str(meta.get("source_relpath") or "")
            auth_jk = str(meta.get("join_key_column") or "").strip()
            if not src_r or not auth_jk:
                raise HoldoutViolationError(
                    f"discovery_manifest.json entry '{out_k}' lacks source_relpath or join_key_column (D-P1-05)."
                )
            if str(join_key_map.get(src_r) or "").strip().casefold() != auth_jk.casefold():
                raise HoldoutViolationError(
                    f"holdout_sealed.json join_key_map for '{src_r}' ('{join_key_map.get(src_r)}') "
                    f"mismatches authenticated split join_key_column ('{auth_jk}') (D-P1-05)."
                )

        data_root_res = self.workspace.data_dir.resolve()
        stage_root_res = staging_dir.resolve()
        seen_destinations: set[Path] = set()
        staged: list[str] = []
        total_kept_rows = 0
        table_row_counts: dict[str, int] = {}
        table_unit_counts: dict[str, int] = {}
        observed_hold_units: set[str] = set()

        for raw_rel, out_rel in candidate_pairs:
            if not raw_rel or Path(raw_rel).is_absolute() or ".." in Path(raw_rel).parts:
                raise HoldoutViolationError(f"Invalid relative raw table path '{raw_rel}' in holdout_sealed.json.")
            if not out_rel or Path(out_rel).is_absolute() or ".." in Path(out_rel).parts:
                raise HoldoutViolationError(f"Invalid relative staging destination '{out_rel}' in holdout_sealed.json.")
            raw_file = self.workspace.data_dir / raw_rel
            if raw_file.is_symlink() or data_root_res not in raw_file.resolve().parents:
                raise HoldoutViolationError(f"Split raw table '{raw_rel}' escapes data_dir containment.")
            dst = staging_dir / out_rel
            dst_res = dst.resolve()
            if stage_root_res not in dst_res.parents:
                raise HoldoutViolationError(f"Staging destination '{out_rel}' escapes staging_dir containment.")
            if dst_res in seen_destinations:
                raise HoldoutViolationError(f"Duplicate staging destination '{out_rel}' in holdout_sealed.json.")
            seen_destinations.add(dst_res)

            if not raw_file.is_file():
                raise HoldoutViolationError(
                    f"Split raw data table '{raw_rel}' is missing; refusing to open incomplete holdout partition."
                )
            ext = raw_file.suffix.lower()
            if ext in {".csv", ".tsv"}:
                text, _ = self.workspace._decode_csv_text(raw_file.read_bytes())
                delim = self.workspace._sniff_delimiter(text, raw_file.suffix)
                rows = [r for r in csv.reader(io.StringIO(text), delimiter=delim) if any(c.strip() for c in r)]
                if len(rows) < 2:
                    if relpath_map:
                        raise HoldoutViolationError(f"Split raw table '{raw_rel}' has zero data rows.")
                    continue
                headers, data_rows = [h.strip() for h in rows[0]], rows[1:]
            elif ext == ".xlsx":
                xlsx_res = self.workspace._read_xlsx_rows_for_split(raw_file)
                if xlsx_res is None:
                    raise HoldoutViolationError(f"Unable to read split .xlsx table '{raw_rel}' for holdout staging.")
                headers, data_rows = xlsx_res
                delim = ","
            else:
                continue

            target_key = str(join_key_map.get(raw_rel, unit_col)).strip().casefold()
            matching_indices = [i for i, h in enumerate(headers) if h.strip().casefold() == target_key]
            if len(matching_indices) > 1:
                raise HoldoutViolationError(
                    f"Split table '{raw_rel}' contains duplicate join key header '{target_key}'; refusing ambiguous holdout split (D-P0-02)."
                )
            matched_idx = matching_indices[0] if matching_indices else -1
            if matched_idx < 0:
                if relpath_map:
                    raise HoldoutViolationError(
                        f"Split table '{raw_rel}' no longer contains join key '{target_key}'; refusing holdout open."
                    )
                continue

            table_hold_keys_map = (
                sealed.get("table_holdout_key_values")
                if isinstance(sealed.get("table_holdout_key_values"), dict)
                else {}
            )
            is_direct_unit_table = target_key == unit_col.strip().casefold()
            direct_u_col_indices = [i for i, h in enumerate(headers) if h.strip().casefold() == unit_col.strip().casefold()]
            if len(direct_u_col_indices) > 1:
                raise HoldoutViolationError(
                    f"Split table '{raw_rel}' contains duplicate unit_column header '{unit_col}' (D-P0-02)."
                )
            direct_u_idx = direct_u_col_indices[0] if direct_u_col_indices else -1

            if is_direct_unit_table:
                # NEW D-R3-P0-01: Direct unit-key tables ALWAYS select from the authenticated canonical holdout set only
                allowed_keys_for_table = set(canon_hold)
            else:
                if raw_rel not in table_hold_keys_map:
                    raise HoldoutViolationError(
                        f"Linked split table '{raw_rel}' lacks a sealed table_holdout_key_values mapping; refusing unauthenticated holdout selection (D-P1-05)."
                    )
                allowed_keys_for_table = {
                    _canonicalize_unit_id(str(v))
                    for v in (table_hold_keys_map.get(raw_rel) or [])
                    if _canonicalize_unit_id(str(v))
                }
                if not allowed_keys_for_table:
                    raise HoldoutViolationError(
                        f"Linked split table '{raw_rel}' has empty table_holdout_key_values (NEW D-R3-P0-01)."
                    )
                # Unconditionally authenticate linked-table holdout keys against the verified discovery copy AND raw key complement (NEW D-R3-P0-01, D-P1-05)!
                disc_copy = (
                    self.workspace.workspace_root / "_internal" / "partitions" / "discovery" / str(relpath_map.get(raw_rel) or out_rel)
                )
                if not disc_copy.is_file():
                    raise HoldoutViolationError(
                        f"Verified discovery copy of linked table '{raw_rel}' is missing; refusing unauthenticated linked holdout staging (NEW D-R3-P0-01, D-P1-05)."
                    )
                try:
                    d_text, _ = self.workspace._decode_csv_text(disc_copy.read_bytes())
                    d_rows = [r for r in csv.reader(io.StringIO(d_text), delimiter=delim) if any(c.strip() for c in r)]
                except (OSError, ValueError, csv.Error) as exc:
                    raise HoldoutViolationError(
                        f"Unable to read verified discovery copy of linked table '{raw_rel}' for key authentication: {exc}"
                    ) from exc
                if not d_rows:
                    raise HoldoutViolationError(
                        f"Verified discovery copy of linked table '{raw_rel}' is empty; refusing unauthenticated holdout staging (NEW D-R3-P0-01)."
                    )
                d_hdr = [h.strip().casefold() for h in d_rows[0]]
                if target_key not in d_hdr:
                    raise HoldoutViolationError(
                        f"Verified discovery copy of linked table '{raw_rel}' lacks join key '{target_key}' (NEW D-R3-P0-01)."
                    )
                d_idx = d_hdr.index(target_key)
                disc_keys = {
                    _canonicalize_unit_id(r[d_idx].strip())
                    for r in d_rows[1:]
                    if d_idx < len(r) and _canonicalize_unit_id(r[d_idx].strip())
                }
                if allowed_keys_for_table & disc_keys:
                    raise HoldoutViolationError(
                        f"Sealed holdout keys for linked table '{raw_rel}' overlap verified discovery keys; "
                        "refusing to stage discovery observations as holdout (NEW D-R3-P0-01)."
                    )
                raw_all_keys = {
                    _canonicalize_unit_id(r[matched_idx].strip())
                    for r in data_rows
                    if matched_idx < len(r) and _canonicalize_unit_id(r[matched_idx].strip())
                }
                expected_complement_keys = raw_all_keys - disc_keys
                if not allowed_keys_for_table.issubset(expected_complement_keys):
                    raise HoldoutViolationError(
                        f"Linked table '{raw_rel}' holdout keys contain values absent from raw complement (NEW D-R3-P0-01)."
                    )
                if direct_u_idx >= 0:
                    expected_by_direct_u = {
                        _canonicalize_unit_id(r[matched_idx].strip())
                        for r in data_rows
                        if max(matched_idx, direct_u_idx) < len(r)
                        and _canonicalize_unit_id(r[direct_u_idx].strip()) in canon_hold
                        and _canonicalize_unit_id(r[matched_idx].strip())
                    }
                    if allowed_keys_for_table != expected_by_direct_u:
                        raise HoldoutViolationError(
                            f"Linked table '{raw_rel}' holdout keys mismatch canonical holdout unit membership in '{unit_col}' (NEW D-R3-P0-01)."
                        )
                elif allowed_keys_for_table != expected_complement_keys:
                    raise HoldoutViolationError(
                        f"Linked table '{raw_rel}' holdout keys were subsetted or altered relative to authenticated raw\\discovery complement (NEW D-R3-P0-01)."
                    )

            buf = io.StringIO()
            writer = csv.writer(buf, delimiter=delim, lineterminator="\n")
            writer.writerow(headers)
            kept = 0
            table_units: set[str] = set()
            for r in data_rows:
                val = r[matched_idx].strip() if matched_idx < len(r) else ""
                c_val = _canonicalize_unit_id(val)
                if c_val in allowed_keys_for_table:
                    if direct_u_idx >= 0:
                        row_cu = _canonicalize_unit_id(r[direct_u_idx].strip()) if direct_u_idx < len(r) else ""
                        if row_cu not in canon_hold or row_cu in canon_disc:
                            raise HoldoutViolationError(
                                f"Linked table '{raw_rel}' staged a row whose '{unit_col}' ('{row_cu}') is outside canonical holdout units (NEW D-R3-P0-01)."
                            )
                        observed_hold_units.add(row_cu)
                        table_units.add(row_cu)
                    else:
                        if c_val in canon_hold:
                            observed_hold_units.add(c_val)
                        table_units.add(c_val)
                    writer.writerow(r)
                    kept += 1
            if kept == 0 and relpath_map:
                raise HoldoutViolationError(
                    f"Split table '{raw_rel}' yielded 0 holdout rows; refusing to open partial holdout partition."
                )
            if kept > 0:
                dst.parent.mkdir(parents=True, exist_ok=True)
                dst.write_text(buf.getvalue(), encoding="utf-8")
                staged.append(out_rel)
                total_kept_rows += kept
                table_row_counts[out_rel] = kept
                table_unit_counts[out_rel] = len(table_units)

        if not observed_hold_units:
            raise HoldoutViolationError(
                "No staged row matched an authenticated holdout unit; refusing to substitute unobserved holdout units (NEW D-R3-P0-01)."
            )
        staged_meta = {
            "total_rows": total_kept_rows,
            "table_row_counts": table_row_counts,
            "table_unit_counts": table_unit_counts,
            "canon_units": set(observed_hold_units),
            "max_units": len(observed_hold_units),
            "verified_sealed_unit_split": bool(observed_hold_units) and observed_hold_units.issubset(canon_hold),
            "unit_column": unit_col,
        }
        return staged, total_kept_rows, staged_meta

    def _external_fingerprints_store_path(self) -> Path:
        return self.workspace.workspace_root / "_internal" / "external_dataset_fingerprints.json"

    def _persist_external_dataset_fingerprints(self, staged_meta: dict[str, Any]) -> None:
        """Persist complete untruncated external dataset file, row, and unit digests before child launch (D-P0-07)."""
        store_path = self._external_fingerprints_store_path()
        store_path.parent.mkdir(parents=True, exist_ok=True)
        entries: list[dict[str, Any]] = []
        if store_path.is_file():
            try:
                loaded = json.loads(store_path.read_text(encoding="utf-8"))
            except (OSError, ValueError) as exc:
                raise HoldoutViolationError(
                    f"External dataset fingerprint history is unreadable ({exc}); refusing to overwrite it (D-P0-07)."
                ) from exc
            if not isinstance(loaded, list) or any(not isinstance(e, dict) for e in loaded):
                raise HoldoutViolationError("External dataset fingerprint history is malformed; refusing to overwrite it (D-P0-07).")
            entries = list(loaded)
        entries.append(
            {
                "recorded_utc": utc_now_iso(),
                "content_fingerprint": staged_meta.get("content_fingerprint", ""),
                "combined_fingerprint": staged_meta.get("combined_fingerprint", ""),
                "file_sha256s": list(staged_meta.get("external_file_sha256s") or []),
                "row_sha256s": list(staged_meta.get("all_external_row_sha256s") or []),
                "canon_units": sorted(str(u) for u in (staged_meta.get("canon_units") or []) if u),
            }
        )
        atomic_write_json(store_path, entries)

    def _collect_project_hashes_and_rows(
        self,
        state: dict[str, Any],
        *,
        preferred_unit_col: str | None = None,
    ) -> tuple[set[str], set[str], set[str]]:
        """Collect ALL raw/discovery/prior-independent file hashes, full-table header-keyed row digests, and canonical unit IDs (R2-P0-3, D-P0-07)."""
        known_file_hashes: set[str] = set()
        known_row_hashes: set[str] = set()
        known_canon_units: set[str] = set()

        for dv in state.get("data_versions") or []:
            if isinstance(dv, dict) and isinstance(dv.get("files"), dict):
                for fmeta in dv["files"].values():
                    if isinstance(fmeta, dict) and fmeta.get("sha256"):
                        known_file_hashes.add(str(fmeta["sha256"]))

        ext_store = self._external_fingerprints_store_path()
        if ext_store.is_file():
            try:
                saved_ext = json.loads(ext_store.read_text(encoding="utf-8"))
                if isinstance(saved_ext, list):
                    for item in saved_ext:
                        if not isinstance(item, dict):
                            raise HoldoutViolationError("External dataset fingerprint history contains a non-object record (D-P0-07).")
                        for fk in ("content_fingerprint", "combined_fingerprint"):
                            if item.get(fk):
                                known_file_hashes.add(str(item[fk]))
                        for fsha in item.get("file_sha256s") or []:
                            if fsha:
                                known_file_hashes.add(str(fsha))
                        for rsha in item.get("row_sha256s") or []:
                            if rsha:
                                known_row_hashes.add(str(rsha))
                        for cu in item.get("canon_units") or []:
                            if cu:
                                known_canon_units.add(str(cu))
                else:
                    raise HoldoutViolationError("External dataset fingerprint history is malformed (D-P0-07).")
            except (OSError, ValueError) as exc:
                if isinstance(exc, HoldoutViolationError):
                    raise
                raise HoldoutViolationError(
                    f"External dataset fingerprint history is unreadable ({exc}); independent-data overlap cannot be verified (D-P0-07)."
                ) from exc

        for t in self.ledgers.read_all("tests"):
            if t.get("partition") == "independent":
                m = t.get("metrics") if isinstance(t.get("metrics"), dict) else {}
                for fp_key in ("data_fingerprint", "content_fingerprint"):
                    fp_prev = str(m.get(fp_key) or t.get(fp_key) or "").strip()
                    if fp_prev:
                        known_file_hashes.add(fp_prev)
                for fsha in m.get("external_file_sha256s") or []:
                    if fsha:
                        known_file_hashes.add(str(fsha))
                for rsha in m.get("external_row_sha256_sample") or []:
                    if rsha:
                        known_row_hashes.add(str(rsha))
                for cu in m.get("external_canon_units") or []:
                    if cu:
                        known_canon_units.add(str(cu))

        roots_to_scan = [self.workspace.data_dir]
        part_dir = self.workspace.workspace_root / "_internal" / "partitions" / "discovery"
        if part_dir.is_dir():
            roots_to_scan.append(part_dir)

        unit_col_cfg = (
            str((state.get("reserved_validation_data") or {}).get("unit_column") or "").strip()
            or str(preferred_unit_col or "").strip()
        )
        pref_col_clean = str(preferred_unit_col or "").strip()

        for rdir in roots_to_scan:
            if not rdir.is_dir():
                continue
            for rf in rdir.rglob("*"):
                if not rf.is_file() or rf.suffix.lower() not in {".csv", ".tsv", ".xlsx"}:
                    continue
                if self.workspace.workspace_root in rf.parents and part_dir not in rf.parents:
                    continue
                try:
                    rb = rf.read_bytes()
                    known_file_hashes.add(sha256_bytes(rb))
                    if rf.suffix.lower() == ".xlsx":
                        xlsx_parsed = self.workspace._read_xlsx_rows_for_split(rf)
                        if xlsx_parsed is None:
                            raise HoldoutViolationError(
                                f"Historical raw/discovery workbook '{rf.name}' could not be parsed during independent-data overlap verification (D-P0-07)."
                            )
                        headers, data_rows = xlsx_parsed
                    else:
                        text, _ = self.workspace._decode_csv_text(rb)
                        delim = self.workspace._sniff_delimiter(text, rf.suffix)
                        rows = [r for r in csv.reader(io.StringIO(text), delimiter=delim) if any(c.strip() for c in r)]
                        if len(rows) < 2:
                            continue
                        headers, data_rows = [h.strip() for h in rows[0]], rows[1:]

                    # D-P0-07: Collect canonical unit identities across ALL recognized sampling-unit columns in historical tables
                    # so multi-level raw tables (e.g. region_id + site_id) never miss site-level re-exports under station_id/site_id!
                    u_indices: list[int] = []
                    for u_hint_cand in (unit_col_cfg, pref_col_clean):
                        idx_c = self._select_unit_col_index(headers, u_hint_cand)
                        if idx_c >= 0 and idx_c not in u_indices:
                            u_indices.append(idx_c)
                    for idx_h, h_nm in enumerate(headers):
                        h_low = h_nm.strip().lower()
                        if not h_low or h_low in _OBSERVATION_LEVEL_ID_NAMES:
                            continue
                        if (_sampling_unit_rank(h_low) or 0) >= 1 or h_low.endswith("_id"):
                            if idx_h not in u_indices:
                                u_indices.append(idx_h)

                    for row in data_rows:
                        norm_row_named = _canonicalize_row_for_overlap(row, headers)
                        if norm_row_named:
                            known_row_hashes.add(sha256_text(norm_row_named))
                        norm_row_pos = _canonicalize_row_for_overlap(row)
                        if norm_row_pos:
                            known_row_hashes.add(sha256_text(norm_row_pos))
                        for u_idx in u_indices:
                            if 0 <= u_idx < len(row):
                                cu = _canonicalize_unit_id(row[u_idx])
                                if cu:
                                    known_canon_units.add(cu)
                except (OSError, ValueError, csv.Error) as exc_hist:
                    if isinstance(exc_hist, HoldoutViolationError):
                        raise
                    raise HoldoutViolationError(
                        f"Historical raw/discovery table '{rf.name}' is unreadable ({exc_hist}); "
                        "blocking independent confirmation because historical identities cannot be verified (D-P0-07)."
                    ) from exc_hist
        return known_file_hashes, known_row_hashes, known_canon_units

    def _stage_independent_dataset_files(
        self,
        staging_dir: Path,
        independent_data_dir: Path | None,
        state: dict[str, Any],
        *,
        preferred_unit_col: str | None = None,
        expected_fingerprint: str | None = None,
    ) -> tuple[list[str], str, int, dict[str, Any]]:
        """Stage and verify a genuinely unseen external independent dataset across ALL rows, column permutations, and units (R2-P0-3, D-P0-02, D-P0-07)."""
        if independent_data_dir is None:
            raise HoldoutViolationError(
                "Confirmatory partition='independent' requires an explicit independent_data_dir with real tabular files."
            )
        ext_root = Path(independent_data_dir).resolve()
        if not ext_root.is_dir():
            raise HoldoutViolationError(f"independent_data_dir does not exist: '{ext_root.name}'.")

        raw_root = self.workspace.data_dir.resolve()
        ws_root = self.workspace.workspace_root.resolve()
        if ext_root == raw_root or raw_root in ext_root.parents or ext_root in raw_root.parents:
            raise HoldoutViolationError(
                "independent_data_dir must be external to the discovery project's raw data_dir."
            )
        if ext_root == ws_root or ws_root in ext_root.parents:
            raise HoldoutViolationError("independent_data_dir cannot reside inside _RESEARCH_DISCOVERY.")

        known_file_hashes, known_row_hashes, _known_units = self._collect_project_hashes_and_rows(
            state,
            preferred_unit_col=preferred_unit_col,
        )

        staged: list[str] = []
        hash_parts: list[str] = []
        content_file_shas: list[str] = []
        total_data_rows = 0
        table_row_counts: dict[str, int] = {}
        table_unit_counts: dict[str, int] = {}
        ext_row_hashes: list[str] = []
        ext_canon_units: set[str] = set()

        for fpath in sorted(ext_root.rglob("*")):
            if fpath.is_symlink() or not fpath.is_file() or fpath.suffix.lower() not in {".csv", ".tsv", ".xlsx"}:
                continue
            raw_b = fpath.read_bytes()
            f_sha = sha256_bytes(raw_b)
            if f_sha in known_file_hashes:
                raise HoldoutViolationError(
                    f"External file '{fpath.name}' has an identical SHA-256 fingerprint to an existing raw, discovery, or prior "
                    "independent file; reused or previously inspected data cannot be confirmed as an independent dataset (D-P0-07)."
                )
            ext_low = fpath.suffix.lower()
            if ext_low == ".xlsx":
                xlsx_res = self.workspace._read_xlsx_rows_for_split(fpath)
                if xlsx_res is None:
                    continue
                headers, data_rows = xlsx_res
                rel = fpath.relative_to(ext_root).with_suffix(".csv")
                buf = io.StringIO()
                writer = csv.writer(buf, lineterminator="\n")
                writer.writerow(headers)
                for r in data_rows:
                    writer.writerow(r)
                out_bytes = buf.getvalue().encode("utf-8")
            else:
                text, _ = self.workspace._decode_csv_text(raw_b)
                delim = self.workspace._sniff_delimiter(text, fpath.suffix)
                rows = [r for r in csv.reader(io.StringIO(text), delimiter=delim) if any(c.strip() for c in r)]
                if len(rows) < 2:
                    continue
                headers, data_rows = [h.strip() for h in rows[0]], rows[1:]
                rel = fpath.relative_to(ext_root)
                out_bytes = raw_b

            u_idx = self._select_unit_col_index(headers, preferred_unit_col)
            if preferred_unit_col and str(preferred_unit_col).strip():
                if u_idx < 0:
                    raise HoldoutViolationError(
                        f"External independent table '{rel.as_posix()}' lacks authoritative independent sampling-unit "
                        f"column '{preferred_unit_col}' (D-P0-02)."
                    )
                self._validate_analysis_unit_not_finer(
                    headers[u_idx],
                    state,
                    {"independent_unit": preferred_unit_col},
                    "independent",
                )
            # D-P0-02: Verify selected external unit column does NOT subdivide another sampling-unit column in the same table!
            if u_idx >= 0:
                sel_rk = _sampling_unit_rank(headers[u_idx]) or 0
                for alt_idx, alt_h in enumerate(headers):
                    if alt_idx == u_idx:
                        continue
                    alt_low = alt_h.strip().lower()
                    if not alt_low or alt_low in _OBSERVATION_LEVEL_ID_NAMES:
                        continue
                    alt_rk = _sampling_unit_rank(alt_low)
                    if alt_rk is None or alt_rk < 1:
                        continue
                    if sel_rk > 0 and alt_rk > sel_rk:
                        # Selected column is finer than an explicit coarser ecological unit column ONLY if registered as the study's unit;
                        # when ranks are equal or selected claims authoritative equivalence, forbid subdividing the authoritative/equal unit!
                        pass
                    if alt_rk >= sel_rk:
                        alt_to_sel: dict[str, set[str]] = {}
                        for r_chk in data_rows:
                            if max(u_idx, alt_idx) < len(r_chk):
                                ca = _canonicalize_unit_id(r_chk[alt_idx])
                                cs = _canonicalize_unit_id(r_chk[u_idx])
                                if ca and cs:
                                    alt_to_sel.setdefault(ca, set()).add(cs)
                        # Reject when alt_h matches authoritative unit alias (or equal rank) and selected column subdivides it!
                        pref_low = str(preferred_unit_col or "").strip().lower()
                        pref_stem = re.sub(r"_id$", "", pref_low).rstrip("s")
                        alt_matches_pref = bool(
                            pref_low and (alt_low in {pref_low, f"{pref_low}_id", pref_stem, f"{pref_stem}_id"})
                        )
                        if (alt_matches_pref or alt_rk == sel_rk) and any(len(vset) > 1 for vset in alt_to_sel.values()):
                            raise HoldoutViolationError(
                                f"External unit column '{headers[u_idx]}' subdivides '{alt_h}' in '{rel.as_posix()}' "
                                "(pseudoreplication prohibited, D-P0-02)."
                            )
            table_units: set[str] = set()
            for row in data_rows:
                norm_named = _canonicalize_row_for_overlap(row, headers)
                if norm_named:
                    ext_row_hashes.append(sha256_text(norm_named))
                if 0 <= u_idx < len(row):
                    cu = _canonicalize_unit_id(row[u_idx])
                    if cu:
                        ext_canon_units.add(cu)
                        table_units.add(cu)

            dst = staging_dir / rel
            dst.parent.mkdir(parents=True, exist_ok=True)
            dst.write_bytes(out_bytes)
            staged.append(rel.as_posix())
            total_data_rows += len(data_rows)
            table_row_counts[rel.as_posix()] = len(data_rows)
            table_unit_counts[rel.as_posix()] = len(table_units)
            hash_parts.append(f"{rel.as_posix()}:{f_sha}")
            content_file_shas.append(f_sha)

        if not staged or total_data_rows < 1:
            raise HoldoutViolationError(
                "independent_data_dir contains zero non-empty CSV/TSV/XLSX data tables; refusing zero-data confirmation."
            )

        if ext_row_hashes and known_row_hashes:
            overlap_cnt = sum(1 for rh in ext_row_hashes if rh in known_row_hashes)
            if overlap_cnt > 0:
                raise HoldoutViolationError(
                    f"independent_data_dir shares {overlap_cnt}/{len(ext_row_hashes)} canonical data rows with "
                    "discovery/raw/prior-independent tables; re-exported, subsetted, or column-reordered observations cannot pass independent confirmation (D-P0-07)."
                )
        # D-P0-07: compare sampling-unit identities independently of irrelevant added/removed columns
        unit_overlap = sorted(ext_canon_units & set(_known_units))
        if unit_overlap:
            raise HoldoutViolationError(
                f"independent_data_dir reuses {len(unit_overlap)} sampling-unit identities already present in discovery/raw/"
                f"prior-independent tables (e.g. {unit_overlap[:3]}); re-exported or resampled units require explicit "
                "independent-sampling provenance before confirmation (D-P0-07)."
            )

        content_fp = sha256_text("|".join(sorted(content_file_shas)))
        combined_fp = sha256_text("|".join(hash_parts))
        if content_fp in known_file_hashes or combined_fp in known_file_hashes:
            raise HoldoutViolationError(
                "This independent_data_dir content fingerprint was already inspected in an earlier run (D-P0-07)."
            )
        if expected_fingerprint and expected_fingerprint != combined_fp:
            raise HoldoutViolationError(
                "Supplied data_fingerprint does not match staged independent_data_dir SHA-256."
            )
        staged_meta = {
            "total_rows": total_data_rows,
            "table_row_counts": table_row_counts,
            "table_unit_counts": table_unit_counts,
            "canon_units": ext_canon_units,
            "max_units": len(ext_canon_units),
            "content_fingerprint": content_fp,
            "combined_fingerprint": combined_fp,
            "external_file_sha256s": sorted(content_file_shas),
            "all_external_row_sha256s": ext_row_hashes,
            "external_row_sha256_sample": ext_row_hashes[:512],
            "external_canon_units": sorted(ext_canon_units),
        }
        # Persist full untruncated external dataset fingerprints BEFORE child launch (D-P0-07)!
        self._persist_external_dataset_fingerprints(staged_meta)
        return staged, combined_fp, total_data_rows, staged_meta

    def _append_test_compat(self, *, project_id: str = "", **kwargs: Any) -> str:
        """Call ledgers.append_test while stamping active project_id for --fresh-version isolation (R4-P1-2)."""
        if project_id:
            m = dict(kwargs.get("metrics") or {})
            m.setdefault("project_id", project_id)
            kwargs["metrics"] = m
        sig = inspect.signature(self.ledgers.append_test)
        if "project_id" in sig.parameters and project_id:
            kwargs["project_id"] = project_id
        chk_dict = kwargs.get("confirmation_check")
        if (
            "error_source_check" in sig.parameters
            and isinstance(chk_dict, dict)
            and chk_dict.get("error_source_check")
        ):
            kwargs.setdefault("error_source_check", str(chk_dict["error_source_check"]))
        if "confirmation_check" not in sig.parameters:
            kwargs.pop("confirmation_check", None)
        return self.ledgers.append_test(**kwargs)

    def _append_evidence_compat(self, *, project_id: str = "", **kwargs: Any) -> str:
        """Call ledgers.append_evidence while stamping active project_id on confirmation_record (R4-P1-2)."""
        if project_id and isinstance(kwargs.get("confirmation_record"), dict):
            cr = dict(kwargs["confirmation_record"])
            cr.setdefault("project_id", project_id)
            kwargs["confirmation_record"] = cr
        sig = inspect.signature(self.ledgers.append_evidence)
        if "project_id" in sig.parameters and project_id:
            kwargs["project_id"] = project_id
        return self.ledgers.append_evidence(**kwargs)

    def register_pilot_plan(
        self,
        state: dict[str, Any],
        spec_input: PilotTestSpec | dict[str, Any],
        *,
        script_source: str | None = None,
        independent_unit: str | None = None,
        allow_holdout_after_decision_f: bool = False,
        multiplicity_rule: str = "holm_bonferroni_familywise",
    ) -> dict[str, Any]:
        """Freeze and hash-lock a PilotTestSpec + full 15-field spec SHA + script SHA BEFORE Decision F / execution (R2-P0-1, D-P1-04, R4-P1-1, R4-P1-2)."""
        active_pid = str(state.get("project_id") or "").strip()
        raw_dict = spec_input if isinstance(spec_input, dict) else spec_input.to_dict()
        q_hint = str(raw_dict.get("question_id") or raw_dict.get("QUESTION_ID") or "")
        q_rec = self._find_question_record(state, q_hint)
        ind_unit_text = independent_unit or str(q_rec.get("independent_unit") or "") or None
        unit_col_hint = self._extract_column_hint(
            ind_unit_text,
            str((state.get("reserved_validation_data") or {}).get("unit_column") or ""),
        )

        spec = validate_pilot_test_spec(
            spec_input,
            independent_unit=ind_unit_text,
            allow_non_discovery_partition=allow_holdout_after_decision_f,
        )
        self._validate_parent_test_lineage(spec, active_pid=active_pid)

        q_est_ver = int(q_rec.get("estimand_version", 1))
        if int(spec.estimand_version) != q_est_ver:
            raise ValueError(
                f"PilotTestSpec estimand_version={spec.estimand_version} mismatches question '{spec.question_id}' "
                f"estimand_version={q_est_ver} (R2-P1-5)."
            )

        norm_mult_rule = _normalize_multiplicity_rule(
            str(raw_dict.get("multiplicity_rule") or multiplicity_rule)
        )
        non_p_flag = bool(raw_dict.get("non_p_value_rule") is True)

        if spec.partition == "holdout":
            cur_hold = self.ledgers.derive_holdout_state()
            if cur_hold["status"] in {HoldoutStatus.OPENED.value, HoldoutStatus.SPENT.value}:
                raise HoldoutViolationError(
                    f"Cannot register a new holdout plan after holdout is already '{cur_hold['status']}' (R2-P0-1)."
                )

        # Immutable registered test_id across workspace: forbid re-registering or overwriting an existing test_id (D-P1-04)
        for existing in self.ledgers.read_all("tests"):
            if str(existing.get("test_id")) == spec.test_id:
                raise OrchestrationError(
                    f"Cannot reuse or overwrite already-registered/executed test_id '{spec.test_id}'; "
                    "allocate a new versioned test_id."
                )

        using_custom_script = bool(script_source is not None and script_source.strip())
        if not using_custom_script:
            canonical_binding = self._canonicalize_builtin_binding(spec, raw_dict, unit_col_hint)
            self._validate_analysis_unit_not_finer(
                canonical_binding.get("unit_column", ""),
                state,
                q_rec,
                spec.partition,
            )
            if spec.partition in {"holdout", "independent"}:
                raw_bind_check = self._extract_builtin_binding(raw_dict, unit_col_hint)
                missing_bind = [
                    k
                    for k in ("table_name", "unit_column", "driver_col", "response_col", "target_level")
                    if not raw_bind_check.get(k)
                ]
                if missing_bind or raw_bind_check["target_level"] not in {"within_unit", "between_unit"}:
                    raise HoldoutViolationError(
                        f"Built-in confirmatory script on '{spec.partition}' requires explicit pre-registered "
                        f"table_name, unit_column, driver_col, response_col, and target_level (missing: {missing_bind}) (R2-P0-4)."
                    )
            alpha_val = float(canonical_binding["alpha"])
            if spec.partition in {"holdout", "independent"} and canonical_binding.get("rule_executable") is False:
                raise ValueError(
                    f"Built-in confirmatory plan '{spec.test_id}' has a primary_metric / decision_rule / negative control "
                    "that the built-in runner cannot execute exactly; refusing to register a plan that would spend the "
                    "one-time partition on an INCONCLUSIVE run (D-P0-01, D-P0-03)."
                )
        else:
            canonical_binding = {
                k: v
                for k, v in self._extract_builtin_binding(raw_dict, unit_col_hint).items()
                if v not in (None, "", False) and k != "alpha"
            }
            if canonical_binding.get("unit_column"):
                self._validate_analysis_unit_not_finer(
                    str(canonical_binding["unit_column"]),
                    state,
                    q_rec,
                    spec.partition,
                )
            parsed_custom_reg = _parse_builtin_statistical_commitments(spec, raw_dict)
            alpha_val = float(raw_dict.get("alpha") if raw_dict.get("alpha") is not None else parsed_custom_reg["alpha"])
            canonical_binding["strict_alpha"] = bool(parsed_custom_reg["strict_alpha"])

        if not (0.0 < alpha_val < 1.0):
            raise ValueError(f"Invalid significance threshold alpha={alpha_val}; must be in (0, 1).")

        code_text = (
            script_source
            if using_custom_script
            else generate_builtin_pilot_script(
                spec,
                table_name=canonical_binding["table_name"] or None,
                unit_column=canonical_binding["unit_column"] or None,
                block_column=canonical_binding["block_column"] or None,
                response_col=canonical_binding["response_col"] or None,
                driver_col=canonical_binding["driver_col"] or None,
                target_level=canonical_binding["target_level"] or None,
                expected_direction=canonical_binding["expected_direction"] or None,
                min_effect=canonical_binding["min_effect"],
                alpha=canonical_binding["alpha"],
                equivalence_bound=canonical_binding["equivalence_bound"],
                strict_effect=canonical_binding.get("strict_effect"),
                strict_alpha=canonical_binding.get("strict_alpha"),
                min_required_units=canonical_binding.get("min_required_units"),
                min_required_rows=canonical_binding.get("min_required_rows"),
                rule_executable=canonical_binding.get("rule_executable"),
            )
        )
        assert code_text is not None
        script_sha = sha256_text(code_text)
        spec.script_sha256 = script_sha
        spec_sha = _compute_canonical_spec_sha256(
            spec,
            script_sha256=script_sha,
            builtin_binding=canonical_binding,
            non_p_value_rule=non_p_flag,
            multiplicity_rule=norm_mult_rule,
            alpha=alpha_val,
        )

        plan_rev = int((state.get("execution_disclosure") or {}).get("state_revision", 0))
        ast_ok, ast_issues = scan_pilot_script_ast(code_text)
        if not ast_ok:
            self._append_test_compat(
                project_id=active_pid,
                test_id=spec.test_id,
                question_id=spec.question_id,
                partition=spec.partition,
                status="FAILED",
                outcome_label="AST_SAFETY_REJECTED",
                parent_test_id=spec.parent_test_id,
                estimand_version=spec.estimand_version,
                script_sha256=script_sha,
                plan_revision=plan_rev,
                run_revision=plan_rev,
                decision_result="BLOCKED_AST",
                metrics={"ast_issues": ast_issues},
                summary=f"Blocked by static AST safety screen at registration: {ast_issues}",
            )
            self.state_store.save(state)
            raise OrchestrationError(
                f"Pilot script '{spec.test_id}' blocked by static AST safety screen: {ast_issues}"
            )

        scripts_dir = self.pilots_dir / "scripts"
        plans_dir = self.pilots_dir / "plans"
        scripts_dir.mkdir(parents=True, exist_ok=True)
        plans_dir.mkdir(parents=True, exist_ok=True)
        atomic_write_bytes(scripts_dir / f"{spec.test_id}.py", code_text.encode("utf-8"))

        saved_plan_obj = spec.to_dict()
        saved_plan_obj.update({k: v for k, v in canonical_binding.items() if v is not None and v != ""})
        saved_plan_obj["project_id"] = active_pid
        saved_plan_obj["non_p_value_rule"] = non_p_flag
        saved_plan_obj["multiplicity_rule"] = norm_mult_rule
        saved_plan_obj["alpha"] = alpha_val
        saved_plan_obj["spec_sha256"] = spec_sha
        saved_plan_obj["using_custom_script"] = using_custom_script
        saved_plan_obj["executor_type"] = "custom" if using_custom_script else "builtin"
        saved_plan_obj["builtin_binding"] = dict(canonical_binding)
        saved_plan_obj["strict_alpha"] = bool(canonical_binding.get("strict_alpha") is True)
        atomic_write_json(plans_dir / f"{spec.test_id}_plan.json", saved_plan_obj)
        self._append_test_plan_markdown(spec, script_sha)

        self._append_test_compat(
            project_id=active_pid,
            test_id=spec.test_id,
            question_id=spec.question_id,
            partition=spec.partition,
            status="REGISTERED_PLAN",
            outcome_label="REGISTERED_PLAN",
            parent_test_id=spec.parent_test_id,
            estimand_version=spec.estimand_version,
            script_sha256=script_sha,
            plan_revision=plan_rev,
            run_revision=0,
            decision_result="REGISTERED",
            metrics={
                "project_id": active_pid,
                "multiplicity_rule": norm_mult_rule,
                "alpha": alpha_val,
                "strict_alpha": bool(canonical_binding.get("strict_alpha") is True),
                "spec_sha256": spec_sha,
                "non_p_value_rule": non_p_flag,
                "using_custom_script": using_custom_script,
                "executor_type": ("custom" if using_custom_script else "builtin"),
                "builtin_binding": dict(canonical_binding),
            },
            summary=f"Pre-committed test plan, spec SHA-256, and script SHA-256 frozen at revision {plan_rev}.",
        )
        self.state_store.save(state)
        return {
            "test_id": spec.test_id,
            "question_id": spec.question_id,
            "partition": spec.partition,
            "status": "REGISTERED_PLAN",
            "plan_revision": plan_rev,
            "script_sha256": script_sha,
            "spec_sha256": spec_sha,
            "estimand_version": spec.estimand_version,
            "multiplicity_rule": norm_mult_rule,
        }

    def load_registered_plan(
        self,
        *,
        partition: str,
        test_id: str | None = None,
        question_id: str | None = None,
        project_id: str | None = None,
    ) -> tuple[dict[str, Any], str]:
        """Load a pre-registered plan dict and its locked script text scoped to active project_id (R2-P1-1, R4-P1-2)."""
        all_tests = self.ledgers.read_all("tests")
        active_pid = str(project_id or "").strip()
        candidates = [
            t
            for t in all_tests
            if t.get("status") == "REGISTERED_PLAN"
            and str(t.get("partition")) == partition
            and (not test_id or str(t.get("test_id")) == test_id)
            and (not question_id or str(t.get("question_id")) == question_id)
            and (not active_pid or self._record_matches_project(t, active_pid, all_tests))
        ]
        if not candidates:
            raise HoldoutViolationError(
                f"No pre-registered plan found in tests.jsonl for partition='{partition}', "
                f"question_id='{question_id or '*'}', test_id='{test_id or '*'}'. "
                "Run 'explore --register-plan-only' BEFORE 'select --unlock-holdout'."
            )
        latest = candidates[-1]
        tid = str(latest["test_id"])
        plan_file = self.pilots_dir / "plans" / f"{tid}_plan.json"
        script_file = self.pilots_dir / "scripts" / f"{tid}.py"
        if not plan_file.is_file() or not script_file.is_file():
            raise HoldoutViolationError(
                f"Registered plan artifacts missing on disk for '{tid}' ({plan_file.name} / {script_file.name})."
            )
        plan_dict = json.loads(plan_file.read_text(encoding="utf-8"))
        script_txt = script_file.read_text(encoding="utf-8")
        return plan_dict, script_txt

    def _confirmatory_family_locks_path(self) -> Path:
        return self.workspace.workspace_root / "_internal" / "confirmatory_family_locks.json"

    def _load_or_freeze_confirmatory_family(
        self,
        *,
        active_pid: str,
        partition: str,
        current_qid: str,
        current_tid: str,
        current_script_sha: str,
        current_spec_sha: str,
        dec_f_record: dict[str, Any],
        family_qids_from_dec_f: list[str],
        mult_rule: str,
        alpha: float,
        all_prior_tests: list[dict[str, Any]],
    ) -> dict[str, Any]:
        """Immutably freeze confirmatory family commitments on first execution for BOTH holdout and independent (D-P0-09, D-P1-03, NEW D-R2-P0-03)."""
        locks_path = self._confirmatory_family_locks_path()
        locks_path.parent.mkdir(parents=True, exist_ok=True)
        locks_map: dict[str, Any] = {}
        if locks_path.is_file():
            try:
                loaded = json.loads(locks_path.read_text(encoding="utf-8"))
                if isinstance(loaded, dict):
                    locks_map = loaded
            except (OSError, json.JSONDecodeError):
                locks_map = {}

        lock_key = f"{active_pid or 'default'}::{partition}"
        # NEW D-R2-P0-03: ALWAYS load the FIRST authoritative append-only journal commitment and verify auxiliary file parity!
        authoritative_journal_lock: dict[str, Any] | None = None
        for j_rec in self.ledgers.read_all("journal"):
            if str(j_rec.get("event_type") or "") != "CONFIRMATORY_FAMILY_LOCK":
                continue
            j_payload = j_rec.get("payload") if isinstance(j_rec.get("payload"), dict) else {}
            if str(j_payload.get("lock_key") or "") == lock_key and isinstance(j_payload.get("lock"), dict):
                authoritative_journal_lock = dict(j_payload["lock"])
                break

        disk_aux_lock = locks_map.get(lock_key)
        if authoritative_journal_lock is not None:
            if isinstance(disk_aux_lock, dict) and disk_aux_lock != authoritative_journal_lock:
                raise HoldoutViolationError(
                    f"Auxiliary confirmatory_family_locks.json for '{lock_key}' was altered and disagrees with the "
                    "authoritative append-only journal commitment; refusing retrospective family/commitment change (NEW D-R2-P0-03)."
                )
            if not isinstance(disk_aux_lock, dict):
                locks_map[lock_key] = dict(authoritative_journal_lock)
                atomic_write_json(locks_path, locks_map)
            existing_lock: dict[str, Any] | None = authoritative_journal_lock
        else:
            existing_lock = disk_aux_lock if isinstance(disk_aux_lock, dict) else None

        opened_ev = self._get_opened_holdout_event() if partition == "holdout" else None
        if not isinstance(existing_lock, dict) and opened_ev is None:
            prior_conf_execs = [
                t
                for t in all_prior_tests
                if str(t.get("partition") or "") == partition
                and t.get("status") in {"RUNNING", "COMPLETED", "FAILED", "TIMED_OUT"}
                and self._record_matches_project(t, active_pid, all_prior_tests)
            ]
            if prior_conf_execs:
                raise HoldoutViolationError(
                    f"Confirmatory '{partition}' executions already exist but the frozen family commitment is unrecoverable "
                    "(lock file and journal record missing); refusing retrospective family redefinition (NEW D-R2-P0-03)."
                )

        def _verify_current_test_matches_lock(lock_obj: dict[str, Any]) -> None:
            frozen_fam = [str(q) for q in (lock_obj.get("question_ids") or []) if str(q).strip()]
            frozen_dec_id = str(lock_obj.get("decision_id") or "").strip()
            cur_dec_id = str(dec_f_record.get("decision_id") or "").strip()
            if set(family_qids_from_dec_f) != set(frozen_fam):
                raise HoldoutViolationError(
                    f"Confirmatory '{partition}' family was already frozen under Decision '{frozen_dec_id}' for "
                    f"family {frozen_fam}; Decision F '{cur_dec_id}' ({family_qids_from_dec_f}) cannot shrink or alter it (D-P0-09, NEW D-R2-P0-03)."
                )
            if current_qid not in set(frozen_fam):
                raise HoldoutViolationError(
                    f"Question '{current_qid}' is not in the frozen '{partition}' confirmatory family {frozen_fam}."
                )
            frozen_scripts = dict(lock_obj.get("scripts_by_question") or {})
            if current_qid not in frozen_scripts or str(frozen_scripts[current_qid]) != current_script_sha:
                raise HoldoutViolationError(
                    f"Confirmatory script SHA-256 for '{current_qid}' mismatches frozen opening commitment (NEW D-R4-P0-03)."
                )
            frozen_specs = dict(lock_obj.get("specs_by_question") or {})
            if current_qid in frozen_specs and isinstance(frozen_specs[current_qid], dict):
                f_meta = frozen_specs[current_qid]
                if f_meta.get("test_id") and str(f_meta["test_id"]) != current_tid:
                    raise HoldoutViolationError(
                        f"Confirmatory test_id '{current_tid}' mismatches frozen test_id '{f_meta['test_id']}' for '{current_qid}' (NEW D-R4-P0-03)."
                    )
                if f_meta.get("spec_sha256") and str(f_meta["spec_sha256"]) != current_spec_sha:
                    raise HoldoutViolationError(
                        f"Confirmatory spec_sha256 mismatches frozen commitment for '{current_qid}' (NEW D-R4-P0-03)."
                    )

        if isinstance(existing_lock, dict):
            _verify_current_test_matches_lock(existing_lock)
            return existing_lock

        # Reconstruct from OPEN_HOLDOUT if holdout was opened before confirmatory_family_locks.json existed
        if opened_ev is not None:
            opened_fam = [str(q) for q in (opened_ev.get("question_ids") or []) if str(q).strip()]
            opened_dec_id = str(opened_ev.get("decision_id") or "").strip()
            opened_scripts = {
                str(k): str(v)
                for k, v in ((opened_ev.get("scripts_by_question") or {}).items())
                if str(k).strip() and str(v).strip()
            }
            if opened_dec_id and str(dec_f_record.get("decision_id") or "") != opened_dec_id:
                if set(family_qids_from_dec_f) != set(opened_fam) or (
                    opened_scripts.get(current_qid) and opened_scripts[current_qid] != current_script_sha
                ):
                    raise HoldoutViolationError(
                        f"Holdout was already opened under Decision '{opened_dec_id}' for frozen family {opened_fam}; "
                        f"subsequent Decision F '{dec_f_record.get('decision_id')}' cannot shrink or alter the opened family (D-P0-09)."
                    )
            orig_dec = next(
                (
                    d
                    for d in self.ledgers.read_all("decisions")
                    if str(d.get("decision_id") or "") == opened_dec_id and d.get("status") == "SETTLED"
                ),
                dec_f_record,
            )
            reconstructed = {
                "project_id": active_pid,
                "partition": partition,
                "decision_id": opened_dec_id or str(dec_f_record.get("decision_id") or ""),
                "decision_state_revision": int(orig_dec.get("state_revision", 0)),
                "question_ids": opened_fam or list(family_qids_from_dec_f),
                "scripts_by_question": opened_scripts,
                "specs_by_question": dict(orig_dec.get("registered_holdout_specs") or {}),
                "multiplicity_rule": _normalize_multiplicity_rule(
                    str(opened_ev.get("multiplicity_rule") or orig_dec.get("multiplicity_rule") or mult_rule),
                    family_size=len(opened_fam or family_qids_from_dec_f),
                ),
                "alpha": float(opened_ev.get("alpha") or alpha),
                "error_source_independent_attested": bool(orig_dec.get("error_source_independent_attested") is True),
                "gate_override_used": bool(orig_dec.get("gate_override_used") is True),
                "outcomes_withheld_until_family_complete": bool(
                    orig_dec.get("outcomes_withheld_until_family_complete") is True
                ),
            }
            locks_map[lock_key] = reconstructed
            atomic_write_json(locks_path, locks_map)
            self.ledgers.append_journal(
                "CONFIRMATORY_FAMILY_LOCK",
                {"lock_key": lock_key, "lock": reconstructed},
                state_revision=int(reconstructed.get("decision_state_revision", 0)),
            )
            return reconstructed

        # First confirmatory execution for (active_pid, partition): gather & verify family plans!
        dec_f_rev = int(dec_f_record.get("state_revision", 0))
        scripts_by_q: dict[str, str] = {}
        specs_by_q: dict[str, dict[str, Any]] = {}
        if partition == "holdout":
            snap_s = dec_f_record.get("registered_holdout_scripts")
            if isinstance(snap_s, dict):
                scripts_by_q.update({str(k): str(v) for k, v in snap_s.items() if k and v})
            snap_sp = dec_f_record.get("registered_holdout_specs")
            if isinstance(snap_sp, dict):
                for qk, sv in snap_sp.items():
                    if qk and isinstance(sv, dict):
                        specs_by_q[str(qk)] = dict(sv)

        observed_alphas: set[float] = {round(float(alpha), 12)}
        observed_rules: set[str] = {mult_rule}
        for fq in family_qids_from_dec_f:
            fq_plans = [
                t
                for t in all_prior_tests
                if t.get("status") == "REGISTERED_PLAN"
                and str(t.get("question_id") or "") == fq
                and str(t.get("partition") or "") == partition
                and self._record_matches_project(t, active_pid, all_prior_tests)
                and int(t.get("plan_revision", 0)) <= dec_f_rev
            ]
            if len(fq_plans) > 1:
                raise HoldoutViolationError(
                    f"Ambiguous confirmatory registration for question '{fq}' on '{partition}': multiple pre-Decision-F "
                    f"plans {[p.get('test_id') for p in fq_plans]} exist; only one primary confirmatory plan per question is permitted (NEW D-R4-P0-03)."
                )
            if fq_plans:
                lp = fq_plans[-1]
                lpm = lp.get("metrics") if isinstance(lp.get("metrics"), dict) else {}
                scripts_by_q.setdefault(fq, str(lp.get("script_sha256") or ""))
                specs_by_q.setdefault(
                    fq,
                    {
                        "test_id": str(lp.get("test_id") or ""),
                        "spec_sha256": str(lpm.get("spec_sha256") or ""),
                        "estimand_version": int(lp.get("estimand_version", 1)),
                        "strict_alpha": bool(lpm.get("strict_alpha") is True),
                    },
                )
                if lpm.get("alpha") is not None:
                    observed_alphas.add(round(float(lpm["alpha"]), 12))
                if lpm.get("multiplicity_rule"):
                    observed_rules.add(
                        _normalize_multiplicity_rule(
                            str(lpm["multiplicity_rule"]),
                            family_size=len(family_qids_from_dec_f),
                        )
                    )

        if len(observed_rules) > 1:
            raise HoldoutViolationError(
                f"Inconsistent multiplicity_rule commitments across confirmatory family {family_qids_from_dec_f}: {sorted(observed_rules)} (D-P1-03)."
            )
        if len(observed_alphas) > 1:
            raise HoldoutViolationError(
                f"Inconsistent familywide significance threshold alpha across confirmatory family {family_qids_from_dec_f}: {sorted(observed_alphas)} (D-P1-03)."
            )

        new_lock = {
            "project_id": active_pid,
            "partition": partition,
            "decision_id": str(dec_f_record.get("decision_id") or ""),
            "decision_state_revision": dec_f_rev,
            "question_ids": list(family_qids_from_dec_f),
            "scripts_by_question": scripts_by_q,
            "specs_by_question": specs_by_q,
            "multiplicity_rule": mult_rule,
            "alpha": float(alpha),
            "error_source_independent_attested": bool(dec_f_record.get("error_source_independent_attested") is True),
            "gate_override_used": bool(dec_f_record.get("gate_override_used") is True),
            "outcomes_withheld_until_family_complete": bool(
                dec_f_record.get("outcomes_withheld_until_family_complete") is True
            ),
        }
        # NEW D-R4-P0-03: Verify current test matches the frozen plan on BOTH holdout AND independent BEFORE persisting!
        _verify_current_test_matches_lock(new_lock)
        locks_map[lock_key] = new_lock
        # Append-only authoritative commitment BEFORE the auxiliary file (NEW D-R2-P0-03)
        self.ledgers.append_journal(
            "CONFIRMATORY_FAMILY_LOCK",
            {"lock_key": lock_key, "lock": new_lock},
            state_revision=dec_f_rev,
        )
        atomic_write_json(locks_path, locks_map)
        return new_lock

    @staticmethod
    def _infer_watched_variables(
        *,
        explicit_key_variables: list[str] | None,
        q_rec: dict[str, Any],
        effective_custom_script: bool,
        canonical_binding: dict[str, Any],
        code_text: str,
        unit_col_hint: str | None,
    ) -> list[str]:
        """Include ALL frozen driver + response (+ block) variables for built-ins, and all verified constant subscripts or '*' for custom scripts (NEW D-R2-P0-01)."""
        derived: list[str] = []
        if not effective_custom_script:
            for bind_col_key in ("driver_col", "response_col", "block_column"):
                col_v = str(canonical_binding.get(bind_col_key) or "").strip()
                if col_v and col_v not in derived:
                    derived.append(col_v)
        else:
            ignore_keys = {
                "status",
                "decision_result",
                "metrics",
                "p_value",
                "effect",
                "n_rows",
                "n_units",
                "data_rows_evaluated",
                "error_source_check",
                "summary",
                "staged_units",
                "r_within",
                "r_between",
                "slope_within",
                "slope_between",
                "plot_id",
                "site_id",
                "block_id",
                "watershed_id",
                "station_id",
                "unit_id",
                "pair_id",
            }
            if unit_col_hint:
                ignore_keys.add(unit_col_hint.strip().lower())
            if canonical_binding.get("unit_column"):
                ignore_keys.add(str(canonical_binding["unit_column"]).strip().lower())
            for bind_col_key in ("driver_col", "response_col", "block_column"):
                col_v = str(canonical_binding.get(bind_col_key) or "").strip()
                if col_v and col_v not in derived:
                    derived.append(col_v)
            try:
                tree = ast.parse(code_text)
                sub_cols: list[str] = []
                uses_dict_reader = False
                uses_unbounded_tabular_access = False

                def _is_dict_reader_expr(expr: ast.AST) -> bool:
                    if isinstance(expr, ast.Call):
                        if isinstance(expr.func, ast.Attribute) and expr.func.attr == "DictReader":
                            return True
                        if isinstance(expr.func, ast.Name) and expr.func.id == "DictReader":
                            return True
                        if (
                            isinstance(expr.func, ast.Name)
                            and expr.func.id in {"list", "tuple", "iter"}
                            and len(expr.args) == 1
                            and _is_dict_reader_expr(expr.args[0])
                        ):
                            return True
                    return False

                reader_containers: set[str] = set()
                row_vars: set[str] = set()
                open_handles: set[str] = set()
                for node in ast.walk(tree):
                    if isinstance(node, ast.withitem):
                        ctx = node.context_expr
                        if isinstance(ctx, ast.Call) and (
                            (isinstance(ctx.func, ast.Name) and ctx.func.id == "open")
                            or (isinstance(ctx.func, ast.Attribute) and ctx.func.attr == "open")
                        ):
                            if isinstance(node.optional_vars, ast.Name):
                                open_handles.add(node.optional_vars.id)
                # Fixed-point taint propagation for DictReader iterators, list(DictReader(...)) containers, and row variables
                changed = True
                while changed:
                    changed = False
                    for node in ast.walk(tree):
                        if isinstance(node, ast.Assign):
                            val = node.value
                            if _is_dict_reader_expr(val) or (isinstance(val, ast.Name) and val.id in reader_containers):
                                for tgt in node.targets:
                                    if isinstance(tgt, ast.Name) and tgt.id not in reader_containers:
                                        reader_containers.add(tgt.id)
                                        changed = True
                            elif (isinstance(val, ast.Name) and val.id in row_vars) or (
                                isinstance(val, ast.Subscript)
                                and isinstance(val.value, ast.Name)
                                and val.value.id in reader_containers
                                and not isinstance(val.slice, ast.Slice)
                            ):
                                for tgt in node.targets:
                                    if isinstance(tgt, ast.Name) and tgt.id not in row_vars:
                                        row_vars.add(tgt.id)
                                        changed = True
                        elif isinstance(node, (ast.For, ast.comprehension)):
                            it = node.iter
                            if isinstance(it, ast.Name) and it.id in open_handles:
                                uses_unbounded_tabular_access = True
                            is_dr_iter = _is_dict_reader_expr(it) or (
                                isinstance(it, ast.Name) and it.id in reader_containers
                            ) or (
                                isinstance(it, ast.Call)
                                and isinstance(it.func, ast.Name)
                                and it.func.id in {"enumerate", "reversed"}
                                and len(it.args) >= 1
                                and (_is_dict_reader_expr(it.args[0]) or (isinstance(it.args[0], ast.Name) and it.args[0].id in reader_containers))
                            )
                            if is_dr_iter:
                                tgt = node.target
                                if isinstance(tgt, ast.Name) and tgt.id not in row_vars:
                                    row_vars.add(tgt.id)
                                    changed = True
                                elif isinstance(tgt, ast.Tuple) and len(tgt.elts) == 2 and isinstance(tgt.elts[1], ast.Name):
                                    if tgt.elts[1].id not in row_vars:
                                        row_vars.add(tgt.elts[1].id)
                                        changed = True

                def _is_row_expr(expr: ast.AST) -> bool:
                    if isinstance(expr, ast.Name) and expr.id in row_vars:
                        return True
                    if (
                        isinstance(expr, ast.Subscript)
                        and isinstance(expr.value, ast.Name)
                        and expr.value.id in reader_containers
                        and not isinstance(expr.slice, ast.Slice)
                    ):
                        return True
                    return False

                def _record_col_token(raw_tok: str) -> None:
                    sval_c = raw_tok.strip()
                    if (
                        sval_c
                        and re.fullmatch(r"[A-Za-z_][A-Za-z0-9_.-]{0,63}", sval_c)
                        and sval_c.lower() not in ignore_keys
                        and sval_c.lower() not in _OBSERVATION_LEVEL_ID_NAMES
                        and sval_c not in sub_cols
                    ):
                        sub_cols.append(sval_c)

                for node in ast.walk(tree):
                    if isinstance(node, ast.Call):
                        if _is_dict_reader_expr(node):
                            uses_dict_reader = True
                        if isinstance(node.func, ast.Attribute):
                            if node.func.attr in {
                                "reader",
                                "read_csv",
                                "read_table",
                                "read_excel",
                                "read",
                                "readlines",
                                "readline",
                                "read_text",
                                "read_bytes",
                                "ZipFile",
                            }:
                                uses_unbounded_tabular_access = True
                            elif _is_row_expr(node.func.value):
                                if node.func.attr == "get" and node.args:
                                    arg0 = node.args[0]
                                    if isinstance(arg0, ast.Constant) and isinstance(arg0.value, str):
                                        _record_col_token(arg0.value)
                                    else:
                                        uses_unbounded_tabular_access = True
                                else:
                                    # r.values(), r.items(), r.keys(), r.pop(), r.copy(), etc. on a DictReader row
                                    uses_unbounded_tabular_access = True
                        # Passing a whole DictReader row or container into any function (except len(rows)) escapes static column closure
                        is_len_on_container = (
                            isinstance(node.func, ast.Name)
                            and node.func.id == "len"
                            and len(node.args) == 1
                            and isinstance(node.args[0], ast.Name)
                            and node.args[0].id in reader_containers
                        )
                        is_list_wrap = _is_dict_reader_expr(node)
                        if not is_len_on_container and not is_list_wrap:
                            for arg in node.args:
                                if _is_row_expr(arg) or (isinstance(arg, ast.Name) and arg.id in reader_containers):
                                    uses_unbounded_tabular_access = True
                            for kw in node.keywords:
                                if kw.arg is None and (_is_row_expr(kw.value) or (isinstance(kw.value, ast.Name) and kw.value.id in reader_containers)):
                                    uses_unbounded_tabular_access = True
                                elif _is_row_expr(kw.value) or (isinstance(kw.value, ast.Name) and kw.value.id in reader_containers):
                                    uses_unbounded_tabular_access = True
                    elif isinstance(node, ast.Dict):
                        for k_node, v_node in zip(node.keys, node.values):
                            if k_node is None and _is_row_expr(v_node):
                                uses_unbounded_tabular_access = True
                    elif isinstance(node, ast.Subscript):
                        if _is_row_expr(node.value):
                            if isinstance(node.slice, ast.Constant) and isinstance(node.slice.value, str):
                                _record_col_token(node.slice.value)
                            else:
                                uses_unbounded_tabular_access = True
                for sc in sub_cols:
                    if sc not in derived:
                        derived.append(sc)
                if not uses_dict_reader or uses_unbounded_tabular_access or not derived:
                    if "*" not in derived:
                        derived.append("*")
            except SyntaxError:
                if "*" not in derived:
                    derived.append("*")
        if not derived:
            derived.append("*")
        merged: list[str] = list(derived)
        extra_sources: list[Any] = [explicit_key_variables or [], q_rec.get("key_variables") or []]
        for src_list in extra_sources:
            if isinstance(src_list, list):
                for v in src_list:
                    v_s = str(v).strip()
                    if v_s and v_s not in merged:
                        merged.append(v_s)
        return merged

    def _independently_verify_confirmatory_computation(
        self,
        *,
        staging_dir: Path,
        pre_launch_staged_snapshots: dict[str, bytes],
        spec: PilotTestSpec,
        raw_dict_input: dict[str, Any],
        effective_custom_script: bool,
        reg_non_p_rule: bool,
        code_text: str,
        parsed_out: dict[str, Any],
        metrics: dict[str, Any],
        rep_n_rows: int | None,
        rep_n_units: int | None,
        effect_val: float | None,
        raw_p_val: float | None,
        staged_data_rows: int,
        staged_meta: dict[str, Any],
        unit_col_hint: str | None,
    ) -> bool:
        """Coordinator-controlled independent recomputation & verification against IMMUTABLE pre-launch staged snapshots (D-P0-05, NEW D-R3-P0-01)."""
        self._last_coordinator_p = None
        max_staged_units = int(staged_meta.get("max_units") or 0)
        staged_canon_units: set[str] = set(staged_meta.get("canon_units") or set())
        table_row_counts: dict[str, int] = dict(staged_meta.get("table_row_counts") or {})
        table_unit_counts: dict[str, int] = dict(staged_meta.get("table_unit_counts") or {})

        if rep_n_rows is None or rep_n_rows < 4 or rep_n_rows > max(staged_data_rows, 0):
            return False
        if rep_n_units is None or rep_n_units < 4 or (max_staged_units > 0 and rep_n_units > max_staged_units):
            return False

        staged_units_list = metrics.get("staged_units")
        if isinstance(staged_units_list, list):
            rep_canon = {_canonicalize_unit_id(str(u)) for u in staged_units_list if _canonicalize_unit_id(str(u))}
            if not rep_canon or (staged_canon_units and not rep_canon.issubset(staged_canon_units)):
                return False

        parsed_commit = _parse_builtin_statistical_commitments(spec, raw_dict_input)
        if not parsed_commit["rule_executable"]:
            return False
        min_req_u = int(parsed_commit.get("min_required_units") or 0)
        min_req_r = int(parsed_commit.get("min_required_rows") or 0)
        if rep_n_units < min_req_u or rep_n_rows < min_req_r:
            return False

        exp_dir = parsed_commit["expected_direction"]
        strict_eff = bool(parsed_commit["strict_effect"])
        eff_thr_check = (
            float(parsed_commit["min_effect"])
            if (not effective_custom_script or parsed_commit.get("has_explicit_effect_commitment"))
            else 0.0
        )
        is_claiming_support = str(parsed_out.get("decision_result") or "").strip().upper() == "SUPPORTS"
        if is_claiming_support:
            if effect_val is None:
                return False
            # Enforce BOTH directional sign AND registered effect-magnitude threshold for built-in AND custom SUPPORTS (D-P0-01, D-P0-05, R6-P1-1)!
            if exp_dir == "positive":
                if effect_val <= 0.0 or ((effect_val <= eff_thr_check) if strict_eff else (effect_val < eff_thr_check)):
                    return False
            elif exp_dir == "negative":
                if effect_val >= 0.0 or ((effect_val >= -eff_thr_check) if strict_eff else (effect_val > -eff_thr_check)):
                    return False
            else:
                if (abs(effect_val) <= eff_thr_check) if strict_eff else (abs(effect_val) < eff_thr_check):
                    return False

        if not effective_custom_script:
            if reg_non_p_rule:
                return False
            # NEW D-R3-P0-01: Independently verify analyzed holdout table units against authenticated staged_canon_units!
            if spec.partition == "holdout" and staged_canon_units:
                bi_tbl = str(raw_dict_input.get("table_name") or metrics.get("file") or "").strip()
                bi_ucol = str(metrics.get("unit_column") or raw_dict_input.get("unit_column") or unit_col_hint or "").strip()
                matched_snaps = [
                    (rk, rb)
                    for rk, rb in pre_launch_staged_snapshots.items()
                    if rk == bi_tbl or Path(rk).name == bi_tbl
                ]
                if len(matched_snaps) != 1 or not bi_ucol:
                    return False
                snap_rel, snap_b = matched_snaps[0]
                delim_bi = "\t" if snap_rel.lower().endswith(".tsv") else ","
                rows_bi = [
                    r
                    for r in csv.reader(io.StringIO(snap_b.decode("utf-8-sig", errors="replace")), delimiter=delim_bi)
                    if any(c.strip() for c in r)
                ]
                if len(rows_bi) < 2:
                    return False
                hdrs_bi = [h.strip() for h in rows_bi[0]]
                u_matches_bi = [i for i, h in enumerate(hdrs_bi) if h.lower() == bi_ucol.lower()]
                if len(u_matches_bi) != 1:
                    return False
                ui_bi = u_matches_bi[0]
                tbl_canon_u = {
                    _canonicalize_unit_id(r[ui_bi])
                    for r in rows_bi[1:]
                    if ui_bi < len(r) and _canonicalize_unit_id(r[ui_bi])
                }
                if not tbl_canon_u or not tbl_canon_u.issubset(staged_canon_units):
                    return False
            if effect_val is not None and raw_p_val is not None:
                stop_p_thr_bi = parsed_commit.get("stop_p_threshold")
                stop_p_inc_bi = bool(parsed_commit.get("stop_p_inclusive"))
                if is_claiming_support and stop_p_thr_bi is not None:
                    if (raw_p_val >= float(stop_p_thr_bi)) if stop_p_inc_bi else (raw_p_val > float(stop_p_thr_bi)):
                        return False
                self._last_coordinator_p = raw_p_val
                return True
            return False

        # Custom confirmatory script MUST read staged files in AST (blocking constant print(json.dumps(...)) scripts!)
        has_file_io = False
        ast_strings: list[str] = []
        try:
            tree = ast.parse(code_text)
            for node in ast.walk(tree):
                if isinstance(node, ast.Call):
                    if isinstance(node.func, ast.Name) and node.func.id in {"open"}:
                        has_file_io = True
                    elif isinstance(node.func, ast.Attribute) and node.func.attr in {
                        "open",
                        "read_text",
                        "read_bytes",
                        "reader",
                        "DictReader",
                    }:
                        has_file_io = True
                elif isinstance(node, ast.Constant) and isinstance(node.value, str):
                    s_lit = node.value.strip()
                    if s_lit and len(s_lit) <= 128 and s_lit not in ast_strings:
                        ast_strings.append(s_lit)
        except SyntaxError:
            return False
        if not has_file_io:
            return False

        valid_row_totals = set(table_row_counts.values()) | {staged_data_rows}
        valid_unit_totals = {u for u in table_unit_counts.values() if u > 0} | ({max_staged_units} if max_staged_units > 0 else set())
        excl_rows = _safe_nonneg_int(metrics.get("n_excluded_rows")) or 0
        require_block_v = bool(parsed_commit["require_block_permutation"])
        if not require_block_v:
            if (rep_n_rows not in valid_row_totals) and ((rep_n_rows + excl_rows) not in valid_row_totals):
                return False
            if valid_unit_totals and (rep_n_units not in valid_unit_totals):
                return False

        if reg_non_p_rule:
            return False
        if effect_val is None or raw_p_val is None:
            return False

        metric_kind_v = parsed_commit["metric_kind"]
        if metric_kind_v not in {"correlation", "slope"}:
            return False
        metric_norm_v = re.sub(r"[^a-z0-9]+", "_", str(spec.primary_metric or "").strip().lower()).strip("_")
        within_allowed = not ("between" in metric_norm_v and "within" not in metric_norm_v)
        between_allowed = not ("within" in metric_norm_v and "between" not in metric_norm_v)
        bound_level = str(raw_dict_input.get("target_level") or "").strip()
        if bound_level == "within_unit":
            within_allowed, between_allowed = True, False
        elif bound_level == "between_unit":
            within_allowed, between_allowed = False, True
        allow_corr = metric_kind_v == "correlation"
        allow_slope = metric_kind_v == "slope"
        bound_driver = str(raw_dict_input.get("driver_col") or "").strip()
        bound_response = str(raw_dict_input.get("response_col") or "").strip()
        bound_table = str(raw_dict_input.get("table_name") or "").strip()
        bound_block_col = str(raw_dict_input.get("block_column") or parsed_commit.get("block_column") or "").strip()
        nc_max_bias_v = float(parsed_commit["nc_max_bias"])
        stop_p_thr_v = parsed_commit.get("stop_p_threshold")
        stop_p_inc_v = bool(parsed_commit.get("stop_p_inclusive"))

        # D-P0-05 Counterexample C: Verify EXCLUSIVELY against immutable pre_launch_staged_snapshots (never post-run mutable disk files)!
        snap_items = sorted(pre_launch_staged_snapshots.items())
        if bound_table:
            snap_items = [
                (rk, rb) for rk, rb in snap_items if rk == bound_table or Path(rk).name == bound_table
            ]
        if not snap_items:
            return False
        named_snaps = [
            (rk, rb) for rk, rb in snap_items if rk in ast_strings or Path(rk).name in ast_strings
        ]
        candidate_snaps = named_snaps if named_snaps else snap_items

        import random as _rnd

        def _u_corr(xs: list[float], ys: list[float]) -> float | None:
            n = len(xs)
            if n < 3:
                return None
            try:
                mx = sum(xs) / n
                my = sum(ys) / n
                dxs = [x - mx for x in xs]
                dys = [y - my for y in ys]
                sx_max = max((abs(v) for v in dxs), default=0.0)
                sy_max = max((abs(v) for v in dys), default=0.0)
                if not math.isfinite(sx_max) or not math.isfinite(sy_max) or sx_max == 0.0 or sy_max == 0.0:
                    return None
                nx = [v / sx_max for v in dxs]
                ny = [v / sy_max for v in dys]
                sx2 = sum(v * v for v in nx)
                sy2 = sum(v * v for v in ny)
                if sx2 == 0.0 or sy2 == 0.0:
                    return None
                val = sum(a * b for a, b in zip(nx, ny)) / math.sqrt(sx2 * sy2)
                return max(-1.0, min(1.0, val)) if math.isfinite(val) else None
            except (OverflowError, ZeroDivisionError, ValueError):
                return None

        def _u_slope(xs: list[float], ys: list[float]) -> float | None:
            n = len(xs)
            if n < 3:
                return None
            try:
                mx = sum(xs) / n
                my = sum(ys) / n
                dxs = [x - mx for x in xs]
                dys = [y - my for y in ys]
                sx_max = max((abs(v) for v in dxs), default=0.0)
                sy_max = max((abs(v) for v in dys), default=0.0)
                if not math.isfinite(sx_max) or not math.isfinite(sy_max) or sx_max == 0.0 or sy_max == 0.0:
                    return None
                nx = [v / sx_max for v in dxs]
                ny = [v / sy_max for v in dys]
                sx2 = sum(v * v for v in nx)
                if sx2 == 0.0:
                    return None
                val = (sum(a * b for a, b in zip(nx, ny)) / sx2) * (sy_max / sx_max)
                return val if math.isfinite(val) else None
            except (OverflowError, ZeroDivisionError, ValueError):
                return None

        def _accept_verified_p(coord_p_val: float, null_mean_val: float) -> bool:
            if abs(null_mean_val) > nc_max_bias_v:
                return False
            if is_claiming_support and stop_p_thr_v is not None:
                if (coord_p_val >= float(stop_p_thr_v)) if stop_p_inc_v else (coord_p_val > float(stop_p_thr_v)):
                    return False
            self._last_coordinator_p = coord_p_val
            return True

        for rel_tbl, snap_bytes in candidate_snaps:
            delim = "\t" if rel_tbl.lower().endswith(".tsv") else ","
            try:
                txt = snap_bytes.decode("utf-8-sig", errors="replace")
                rows = [r for r in csv.reader(io.StringIO(txt), delimiter=delim) if any(c.strip() for c in r)]
            except (UnicodeDecodeError, csv.Error):
                continue
            if len(rows) < 5:
                continue
            headers = [h.strip() for h in rows[0]]
            data_rows = rows[1:]
            ast_header_hits = [s for s in ast_strings if s in headers]
            ast_unit_hits = [
                s
                for s in ast_header_hits
                if s.lower().endswith("_id") or (_sampling_unit_rank(s) or 0) >= 1
            ]
            u_candidates: list[str] = []
            if raw_dict_input.get("unit_column"):
                uc_bound = str(raw_dict_input["unit_column"]).strip()
                uc_stem = re.sub(r"_id$", "", uc_bound.lower()).rstrip("s")
                if uc_bound in headers and uc_bound.lower() not in _OBSERVATION_LEVEL_ID_NAMES:
                    u_candidates.append(uc_bound)
                else:
                    # Handle study-level unit label (e.g. 'plot') matching the authenticated column 'plot_id'
                    staged_uc = str(staged_meta.get("unit_column") or "").strip()
                    if (
                        staged_uc
                        and staged_uc in headers
                        and staged_uc.lower() not in _OBSERVATION_LEVEL_ID_NAMES
                        and re.sub(r"_id$", "", staged_uc.lower()).rstrip("s") == uc_stem
                    ):
                        u_candidates.append(staged_uc)
            else:
                for uc in (
                    str(staged_meta.get("unit_column") or "").strip(),
                    str(unit_col_hint or "").strip(),
                    *ast_unit_hits,
                ):
                    if uc and uc in headers and uc.lower() not in _OBSERVATION_LEVEL_ID_NAMES and uc not in u_candidates:
                        u_candidates.append(uc)
                if not u_candidates:
                    u_idx_auto = self._select_unit_col_index(headers, unit_col_hint)
                    if u_idx_auto >= 0:
                        u_candidates.append(headers[u_idx_auto])

            num_col_candidates = [c for c in ast_header_hits if c not in u_candidates]
            for extra_k in ("driver_col", "response_col"):
                ev_c = str(raw_dict_input.get(extra_k) or "").strip()
                if ev_c and ev_c in headers and ev_c not in num_col_candidates:
                    num_col_candidates.append(ev_c)
            if len(num_col_candidates) < 2:
                for h_c in headers:
                    if h_c not in u_candidates and h_c.lower() not in _OBSERVATION_LEVEL_ID_NAMES and h_c not in num_col_candidates:
                        num_col_candidates.append(h_c)

            for u_col in u_candidates:
                ui = headers.index(u_col)
                bi = -1
                if require_block_v or bound_block_col:
                    if bound_block_col:
                        b_matches = [i for i, h in enumerate(headers) if h.lower() == bound_block_col.lower() and h != u_col]
                    else:
                        b_matches = [
                            i
                            for cand_b in ("block_id", "block", "pair_id", "pair", "stratum_id", "stratum")
                            for i, h in enumerate(headers)
                            if h.lower() == cand_b and h != u_col
                        ][:1]
                    if not b_matches:
                        continue
                    bi = b_matches[0]

                for xi_pos, x_col in enumerate(num_col_candidates):
                    for y_col in num_col_candidates[xi_pos + 1 :] + num_col_candidates[:xi_pos]:
                        if x_col == y_col or x_col == u_col or y_col == u_col or (bi >= 0 and (x_col == headers[bi] or y_col == headers[bi])):
                            continue
                        if (bound_driver and x_col != bound_driver) or (bound_response and y_col != bound_response):
                            continue
                        xi = headers.index(x_col)
                        yi = headers.index(y_col)
                        by_u: dict[str, list[tuple[float, float]]] = {}
                        u_blocks: dict[str, set[str]] = {}
                        n_valid = 0
                        for r in data_rows:
                            if max(ui, xi, yi, bi) >= len(r):
                                continue
                            uv = _canonicalize_unit_id(r[ui])
                            try:
                                xv = float(r[xi].strip())
                                yv = float(r[yi].strip())
                            except (ValueError, OverflowError):
                                continue
                            if uv and math.isfinite(xv) and math.isfinite(yv):
                                by_u.setdefault(uv, []).append((xv, yv))
                                n_valid += 1
                                if bi >= 0:
                                    bv = _canonicalize_unit_id(r[bi])
                                    if bv:
                                        u_blocks.setdefault(uv, set()).add(bv)
                        units = sorted(by_u.keys())
                        k = len(units)
                        if k < 4:
                            continue
                        if spec.partition == "holdout" and staged_canon_units and not set(units).issubset(staged_canon_units):
                            continue

                        # 1. Within-unit correlation & OLS slope (with shared block/pair sign-flip when blocking is registered, D-P0-05 B)
                        centered_u_list: list[tuple[str, list[float], list[float], float]] = []
                        wx_all: list[float] = []
                        wy_all: list[float] = []
                        sx2_w = 0.0
                        sy2_w = 0.0
                        for u in units:
                            pts = by_u[u]
                            if len(pts) < 2:
                                continue
                            mx_u = sum(p[0] for p in pts) / len(pts)
                            my_u = sum(p[1] for p in pts) / len(pts)
                            cx_u = [p[0] - mx_u for p in pts]
                            cy_u = [p[1] - my_u for p in pts]
                            keep_cu = (
                                (any(v != 0.0 for v in cx_u) or any(v != 0.0 for v in cy_u))
                                if allow_corr
                                else any(v != 0.0 for v in cx_u)
                            )
                            if not keep_cu:
                                continue
                            cu_cov = sum(dx * dy for dx, dy in zip(cx_u, cy_u))
                            sx2_w += sum(dx * dx for dx in cx_u)
                            sy2_w += sum(dy * dy for dy in cy_u)
                            centered_u_list.append((u, cx_u, cy_u, cu_cov))
                            wx_all.extend(cx_u)
                            wy_all.extend(cy_u)

                        if (
                            within_allowed
                            and len(centered_u_list) >= 4
                            and sx2_w > 0.0
                            and sy2_w > 0.0
                            and math.isfinite(sx2_w)
                            and math.isfinite(sy2_w)
                            and rep_n_units in {len(centered_u_list), k}
                            and rep_n_rows in {len(wx_all), n_valid}
                        ):
                            obs_sum = sum(item[3] for item in centered_u_list)
                            r_w = obs_sum / math.sqrt(sx2_w * sy2_w)
                            sl_w = obs_sum / sx2_w
                            tol_rw = max(1e-4, 1e-4 * abs(r_w))
                            tol_sw = max(1e-4, 1e-4 * abs(sl_w))
                            matched_w = (allow_corr and abs(r_w - effect_val) <= tol_rw) or (
                                allow_slope and abs(sl_w - effect_val) <= tol_sw
                            )
                            if matched_w:
                                denom_w = math.sqrt(sx2_w * sy2_w) if allow_corr else sx2_w
                                if bi >= 0:
                                    # D-P0-05 Counterexample B: Shared block/pair sign-flip randomization!
                                    if any(len(u_blocks.get(item[0], set())) != 1 for item in centered_u_list):
                                        continue
                                    ordered_bks: list[str] = []
                                    bk_covs: dict[str, float] = {}
                                    for u_nm, _, _, cu_cov in centered_u_list:
                                        bk_nm = next(iter(u_blocks[u_nm]))
                                        if bk_nm not in bk_covs:
                                            ordered_bks.append(bk_nm)
                                            bk_covs[bk_nm] = 0.0
                                        bk_covs[bk_nm] += cu_cov
                                    nb_w = len(ordered_bks)
                                    if (1 << min(nb_w, 20)) < 20 and is_claiming_support:
                                        # Fewer than 5 independent pairs/blocks cannot yield p <= 0.05 under shared sign-flip!
                                        tot_b = 1 << max(1, nb_w)
                                        b_cov_list = [bk_covs[b] for b in ordered_bks]
                                        exc_b = sum(
                                            1
                                            for mask in range(tot_b)
                                            if abs(
                                                sum(
                                                    b_cov_list[i] if ((mask >> i) & 1) == 0 else -b_cov_list[i]
                                                    for i in range(nb_w)
                                                )
                                            )
                                            >= abs(obs_sum) - 1e-12
                                        )
                                        self._last_coordinator_p = exc_b / tot_b
                                        return False
                                    b_cov_list = [bk_covs[b] for b in ordered_bks]
                                    if nb_w <= 12:
                                        tot_b = 1 << nb_w
                                        exc_b = 0
                                        null_sum_b = 0.0
                                        for mask in range(tot_b):
                                            s_m = sum(
                                                b_cov_list[i] if ((mask >> i) & 1) == 0 else -b_cov_list[i]
                                                for i in range(nb_w)
                                            )
                                            null_sum_b += s_m / denom_w
                                            if abs(s_m) >= abs(obs_sum) - 1e-12:
                                                exc_b += 1
                                        if _accept_verified_p(exc_b / tot_b, null_sum_b / tot_b):
                                            return True
                                    else:
                                        rng = _rnd.Random(202601)
                                        draws = 999
                                        exc_b = 1
                                        null_vals_b: list[float] = []
                                        for _ in range(draws):
                                            s_m = sum(c if rng.random() < 0.5 else -c for c in b_cov_list)
                                            null_vals_b.append(s_m / denom_w)
                                            if abs(s_m) >= abs(obs_sum) - 1e-12:
                                                exc_b += 1
                                        if _accept_verified_p(exc_b / (draws + 1), sum(null_vals_b) / len(null_vals_b)):
                                            return True
                                else:
                                    unit_covs = [item[3] for item in centered_u_list]
                                    kw = len(unit_covs)
                                    if kw < 5 and is_claiming_support:
                                        continue
                                    if kw <= 12:
                                        tot = 1 << kw
                                        exc = 0
                                        null_sum_u = 0.0
                                        for mask in range(tot):
                                            s_m = sum(
                                                unit_covs[i] if ((mask >> i) & 1) == 0 else -unit_covs[i]
                                                for i in range(kw)
                                            )
                                            null_sum_u += s_m / denom_w
                                            if abs(s_m) >= abs(obs_sum) - 1e-12:
                                                exc += 1
                                        if _accept_verified_p(exc / tot, null_sum_u / tot):
                                            return True
                                    else:
                                        rng = _rnd.Random(202601)
                                        draws = 999
                                        exc = 1
                                        null_vals_u: list[float] = []
                                        for _ in range(draws):
                                            s_m = sum(c if rng.random() < 0.5 else -c for c in unit_covs)
                                            null_vals_u.append(s_m / denom_w)
                                            if abs(s_m) >= abs(obs_sum) - 1e-12:
                                                exc += 1
                                        if _accept_verified_p(exc / (draws + 1), sum(null_vals_u) / len(null_vals_u)):
                                            return True

                        # 2. Between-unit mean correlation & OLS slope (block-stratified when blocking is registered)
                        if not between_allowed:
                            continue
                        umx = [sum(p[0] for p in by_u[u]) / len(by_u[u]) for u in units]
                        umy = [sum(p[1] for p in by_u[u]) / len(by_u[u]) for u in units]
                        if bi >= 0:
                            if any(len(u_blocks.get(u, set())) != 1 for u in units):
                                continue
                            b_groups: dict[str, list[int]] = {}
                            for idx_u, u in enumerate(units):
                                b_groups.setdefault(next(iter(u_blocks[u])), []).append(idx_u)
                            tot_perms = 1
                            for idxs in b_groups.values():
                                tot_perms *= math.factorial(len(idxs))
                                if tot_perms >= 20:
                                    break
                            if tot_perms < 20 and is_claiming_support:
                                continue
                            bx_v: list[float] = []
                            by_grps_v: list[list[float]] = []
                            an_bu = 0
                            an_br = 0
                            for idxs in b_groups.values():
                                if len(idxs) >= 2:
                                    an_bu += len(idxs)
                                    an_br += sum(len(by_u[units[i]]) for i in idxs)
                                    mxb = sum(umx[i] for i in idxs) / len(idxs)
                                    myb = sum(umy[i] for i in idxs) / len(idxs)
                                    bx_v.extend(umx[i] - mxb for i in idxs)
                                    by_grps_v.append([umy[i] - myb for i in idxs])
                            if rep_n_units != an_bu or rep_n_rows != an_br or an_bu < min_req_u or an_br < min_req_r:
                                continue
                            flat_by = [v for g in by_grps_v for v in g]
                            r_bb = _u_corr(bx_v, flat_by) if allow_corr else None
                            sl_bb = _u_slope(bx_v, flat_by) if allow_slope else None
                            for stat_kind, cand_bb in (("corr", r_bb), ("slope", sl_bb)):
                                if cand_bb is None:
                                    continue
                                tol_bb = max(1e-4, 1e-4 * abs(cand_bb))
                                if abs(cand_bb - effect_val) <= tol_bb:
                                    rng = _rnd.Random(202601)
                                    draws = 999
                                    exc_bb = 1
                                    fn_bb = _u_corr if stat_kind == "corr" else _u_slope
                                    null_bb: list[float] = []
                                    for _ in range(draws):
                                        perm_by_v: list[float] = []
                                        for g in by_grps_v:
                                            sg = list(g)
                                            rng.shuffle(sg)
                                            perm_by_v.extend(sg)
                                        p_stat = fn_bb(bx_v, perm_by_v)
                                        ns_v = p_stat if p_stat is not None else 0.0
                                        null_bb.append(ns_v)
                                        if abs(ns_v) >= abs(cand_bb) - 1e-12:
                                            exc_bb += 1
                                    if _accept_verified_p(exc_bb / (draws + 1), sum(null_bb) / len(null_bb)):
                                        return True
                        else:
                            if k != rep_n_units or n_valid != rep_n_rows:
                                continue
                            r_b = _u_corr(umx, umy) if allow_corr else None
                            sl_b = _u_slope(umx, umy) if allow_slope else None
                            for stat_kind, cand_b in (("corr", r_b), ("slope", sl_b)):
                                if cand_b is None:
                                    continue
                                tol_b = max(1e-4, 1e-4 * abs(cand_b))
                                if abs(cand_b - effect_val) <= tol_b:
                                    rng = _rnd.Random(202601)
                                    draws = 999
                                    exc = 1
                                    perm_y = list(umy)
                                    fn_b = _u_corr if stat_kind == "corr" else _u_slope
                                    null_ub: list[float] = []
                                    for _ in range(draws):
                                        rng.shuffle(perm_y)
                                        p_stat = fn_b(umx, perm_y)
                                        ns_v = p_stat if p_stat is not None else 0.0
                                        null_ub.append(ns_v)
                                        if abs(ns_v) >= abs(cand_b) - 1e-12:
                                            exc += 1
                                    if _accept_verified_p(exc / (draws + 1), sum(null_ub) / len(null_ub)):
                                        return True
        return False

    def _reconcile_interrupted_evidence_publications(self, state: dict[str, Any]) -> None:
        """Idempotently publish missing evidence.jsonl rows if a prior process crashed right after tests.jsonl (D-P1-09)."""
        active_pid = str(state.get("project_id") or "").strip()
        all_tests = self.ledgers.read_all("tests")
        all_ev = self.ledgers.read_all("evidence")
        published_tids = {
            str((ev.get("confirmation_record") or {}).get("test_id") or "")
            for ev in all_ev
            if isinstance(ev.get("confirmation_record"), dict)
            and (ev.get("confirmation_record") or {}).get("permitted") is True
            and self._record_matches_project(ev, active_pid, all_ev)
        }
        latest_by_tid: dict[str, dict[str, Any]] = {}
        for t in all_tests:
            if not self._record_matches_project(t, active_pid, all_tests):
                continue
            tid_s = str(t.get("test_id") or "").strip()
            if tid_s and t.get("status") in {"COMPLETED", "FAILED", "TIMED_OUT"}:
                latest_by_tid[tid_s] = t

        for tid_s, t_rec in latest_by_tid.items():
            if tid_s in published_tids:
                continue
            if (
                t_rec.get("status") == "COMPLETED"
                and t_rec.get("outcome_label") == "CONFIRMED_WITHIN_SCOPE"
                and isinstance(t_rec.get("confirmation_check"), dict)
                and t_rec["confirmation_check"].get("permitted") is True
            ):
                qid_s = str(t_rec.get("question_id") or "")
                q_obj = self._find_question_record(state, qid_s)
                m_obj = t_rec.get("metrics") if isinstance(t_rec.get("metrics"), dict) else {}
                part_s = str(t_rec.get("partition") or "holdout")
                self._append_evidence_compat(
                    project_id=active_pid,
                    claim_id=f"CLM_{qid_s}_{tid_s}",
                    question_id=qid_s,
                    estimand_version=int(t_rec.get("estimand_version", 1)),
                    statement=str(q_obj.get("question") or q_obj.get("title") or f"Confirmed {qid_s}"),
                    data_status="Derived observation",
                    evidence_source="DERIVED",
                    test_status="REPRODUCED",
                    reproduction_scope="independent-data",
                    independent_unit_and_n=f"unit:{m_obj.get('n_units', 'recorded')}",
                    confirmation_record=dict(t_rec["confirmation_check"]),
                    basis_and_location=f"05_PILOT_EXPERIMENTS/results/{tid_s}_result.json ({part_s})",
                    what_changes_this_status="External cross-system replication or auxiliary assumption failure.",
                    state_revision=int(t_rec.get("run_revision", 0)),
                )

    def run_pilot(
        self,
        state: dict[str, Any],
        spec_input: PilotTestSpec | dict[str, Any] | None = None,
        *,
        spec: PilotTestSpec | dict[str, Any] | None = None,
        test_spec: PilotTestSpec | dict[str, Any] | None = None,
        script_source: str | None = None,
        independent_unit: str | None = None,
        key_variables: list[str] | None = None,
        script_execution_authorized: bool | None = None,
        execution_authorized: bool | None = None,
        pi_execution_consent: bool | None = None,
        allow_execution: bool | None = None,
        allow_holdout_after_decision_f: bool = False,
        baseline_raw_manifest: dict[str, Any] | None = None,
        timeout_s: int = 120,
        error_source_check: str | None = None,
        independent_data_dir: Path | str | None = None,
        data_fingerprint: str | None = None,
        looked_fingerprints: set[str] | None = None,
    ) -> dict[str, Any]:
        """Validate, pre-log, stage, execute (if consented), and verify a Phase 6 or pre-registered Decision F test."""
        self._reconcile_interrupted_evidence_publications(state)
        active_pid = str(state.get("project_id") or "").strip()

        resolved_spec_input = spec_input if spec_input is not None else (spec if spec is not None else test_spec)
        if resolved_spec_input is None:
            raise ValueError("run_pilot requires spec_input (or keyword spec / test_spec).")
        resolved_consent = (
            script_execution_authorized
            if script_execution_authorized is not None
            else (
                execution_authorized
                if execution_authorized is not None
                else (pi_execution_consent if pi_execution_consent is not None else allow_execution)
            )
        )
        raw_dict_input = resolved_spec_input if isinstance(resolved_spec_input, dict) else resolved_spec_input.to_dict()
        q_hint = str(raw_dict_input.get("question_id") or raw_dict_input.get("QUESTION_ID") or "")
        q_rec = self._find_question_record(state, q_hint)
        ind_unit_text = independent_unit or str(q_rec.get("independent_unit") or "") or None
        unit_col_hint = self._extract_column_hint(
            ind_unit_text,
            str((state.get("reserved_validation_data") or {}).get("unit_column") or ""),
        )

        validated_spec = validate_pilot_test_spec(
            resolved_spec_input,
            independent_unit=ind_unit_text,
            allow_non_discovery_partition=allow_holdout_after_decision_f,
        )
        spec = validated_spec
        self._validate_parent_test_lineage(spec, active_pid=active_pid)

        # Enforce estimand_version parity BEFORE staging or opening holdout (R2-P1-5)
        q_est_ver = int(q_rec.get("estimand_version", 1))
        if int(spec.estimand_version) != q_est_ver:
            raise HoldoutViolationError(
                f"Test '{spec.test_id}' estimand_version={spec.estimand_version} mismatches question "
                f"'{spec.question_id}' estimand_version={q_est_ver}; re-register for current estimand_version."
            )

        all_prior_tests = self.ledgers.read_all("tests")
        prior_for_tid_all = [t for t in all_prior_tests if str(t.get("test_id")) == spec.test_id]
        # D-P1-04: Never allow executing or writing script under a test_id already registered to another question, partition, or project!
        for conflict_rec in prior_for_tid_all:
            if (
                str(conflict_rec.get("question_id") or "") != spec.question_id
                or str(conflict_rec.get("partition") or "") != spec.partition
                or not self._record_matches_project(conflict_rec, active_pid, all_prior_tests)
            ):
                raise OrchestrationError(
                    f"Test ID '{spec.test_id}' is already bound to question='{conflict_rec.get('question_id')}', "
                    f"partition='{conflict_rec.get('partition')}' in tests.jsonl; cross-question overwrite is forbidden (D-P1-04)."
                )

        prior_for_tid = [
            t for t in prior_for_tid_all if self._record_matches_project(t, active_pid, all_prior_tests)
        ]
        registered_plan_entry = next(
            (
                t
                for t in reversed(prior_for_tid)
                if t.get("status") == "REGISTERED_PLAN"
                and str(t.get("question_id")) == spec.question_id
                and str(t.get("partition")) == spec.partition
            ),
            None,
        )
        reg_metrics_early = (
            registered_plan_entry.get("metrics")
            if (registered_plan_entry is not None and isinstance(registered_plan_entry.get("metrics"), dict))
            else {}
        )

        # R4-P1-1 & NEW D-R2-P1-01: Recognize CLI replay of a pre-registered built-in plan where locked_script_code is passed as script_source!
        caller_supplied_script = bool(script_source is not None and script_source.strip())
        is_registered_builtin_replay = bool(
            registered_plan_entry is not None
            and reg_metrics_early.get("using_custom_script") is False
            and (
                not caller_supplied_script
                or sha256_text(str(script_source)) == str(registered_plan_entry.get("script_sha256") or "")
            )
        )
        effective_custom_script = caller_supplied_script and not is_registered_builtin_replay

        if not effective_custom_script:
            canonical_binding = self._canonicalize_builtin_binding(spec, raw_dict_input, unit_col_hint)
            self._validate_analysis_unit_not_finer(
                canonical_binding.get("unit_column", ""),
                state,
                q_rec,
                spec.partition,
            )
            if spec.partition in {"holdout", "independent"}:
                raw_bind_check = self._extract_builtin_binding(raw_dict_input, unit_col_hint)
                missing_bind = [
                    k
                    for k in ("table_name", "unit_column", "driver_col", "response_col", "target_level")
                    if not raw_bind_check.get(k)
                ]
                if missing_bind or raw_bind_check["target_level"] not in {"within_unit", "between_unit"}:
                    raise HoldoutViolationError(
                        f"Built-in confirmatory script on '{spec.partition}' requires pre-registered "
                        f"table_name, unit_column, driver_col, response_col, and target_level (missing: {missing_bind})."
                    )
            generated_builtin_code = generate_builtin_pilot_script(
                spec,
                table_name=canonical_binding["table_name"] or None,
                unit_column=canonical_binding["unit_column"] or None,
                block_column=canonical_binding["block_column"] or None,
                response_col=canonical_binding["response_col"] or None,
                driver_col=canonical_binding["driver_col"] or None,
                target_level=canonical_binding["target_level"] or None,
                expected_direction=canonical_binding["expected_direction"] or None,
                min_effect=canonical_binding["min_effect"],
                alpha=canonical_binding["alpha"],
                equivalence_bound=canonical_binding["equivalence_bound"],
                strict_effect=canonical_binding.get("strict_effect"),
                strict_alpha=canonical_binding.get("strict_alpha"),
                min_required_units=canonical_binding.get("min_required_units"),
                min_required_rows=canonical_binding.get("min_required_rows"),
                rule_executable=canonical_binding.get("rule_executable"),
            )
            code_text = script_source if (is_registered_builtin_replay and caller_supplied_script) else generated_builtin_code
        else:
            reg_bind_saved = reg_metrics_early.get("builtin_binding") if isinstance(reg_metrics_early.get("builtin_binding"), dict) else {}
            merged_custom_bind = dict(reg_bind_saved)
            for bk, bv in self._extract_builtin_binding(raw_dict_input, unit_col_hint).items():
                if bv not in (None, "", False) and bk != "alpha":
                    merged_custom_bind[bk] = bv
            canonical_binding = {
                k: v
                for k, v in merged_custom_bind.items()
                if (v not in (None, "", False) and k != "alpha") or k == "strict_alpha"
            }
            if canonical_binding.get("unit_column"):
                self._validate_analysis_unit_not_finer(
                    str(canonical_binding["unit_column"]),
                    state,
                    q_rec,
                    spec.partition,
                )
            parsed_custom_exec = _parse_builtin_statistical_commitments(spec, raw_dict_input)
            if "strict_alpha" in reg_bind_saved:
                canonical_binding["strict_alpha"] = bool(reg_bind_saved["strict_alpha"])
            else:
                canonical_binding["strict_alpha"] = bool(parsed_custom_exec["strict_alpha"])
            code_text = script_source

        assert code_text is not None
        script_sha = sha256_text(code_text)
        spec.script_sha256 = script_sha

        eff_non_p = (
            bool(raw_dict_input["non_p_value_rule"] is True)
            if "non_p_value_rule" in raw_dict_input
            else bool(reg_metrics_early.get("non_p_value_rule") is True)
        )
        eff_mult_rule = _normalize_multiplicity_rule(
            str(
                raw_dict_input.get("multiplicity_rule")
                or reg_metrics_early.get("multiplicity_rule")
                or "holm_bonferroni_familywise"
            )
        )
        if spec.partition == "discovery" and eff_mult_rule == "single_test":
            has_disc_siblings = bool(spec.parent_test_id) or any(
                t.get("partition") == "discovery"
                and str(t.get("question_id") or "") == spec.question_id
                and int(t.get("estimand_version", 1)) == int(spec.estimand_version)
                and str(t.get("test_id") or "") != spec.test_id
                and self._record_matches_project(t, active_pid, all_prior_tests)
                for t in all_prior_tests
            )
            if has_disc_siblings:
                raise HoldoutViolationError(
                    f"Unadjusted multiplicity_rule 'single_test' is forbidden for multi-test discovery lineage on '{spec.question_id}'."
                )
        eff_alpha = float(
            canonical_binding["alpha"]
            if not effective_custom_script
            else (
                raw_dict_input.get("alpha")
                if raw_dict_input.get("alpha") is not None
                else (reg_metrics_early.get("alpha") or 0.05)
            )
        )
        eff_strict_alpha = bool(
            canonical_binding.get("strict_alpha") is True
            or reg_metrics_early.get("strict_alpha") is True
            or _parse_builtin_statistical_commitments(spec, raw_dict_input).get("strict_alpha") is True
        )
        spec_sha = _compute_canonical_spec_sha256(
            spec,
            script_sha256=script_sha,
            builtin_binding=canonical_binding,
            non_p_value_rule=eff_non_p,
            multiplicity_rule=eff_mult_rule,
            alpha=eff_alpha,
        )

        cur_state_rev = int((state.get("execution_disclosure") or {}).get("state_revision", 0))
        ast_ok, ast_issues = scan_pilot_script_ast(code_text)
        if not ast_ok:
            self._append_test_compat(
                project_id=active_pid,
                test_id=spec.test_id,
                question_id=spec.question_id,
                partition=spec.partition,
                status="FAILED",
                outcome_label="AST_SAFETY_REJECTED",
                parent_test_id=spec.parent_test_id,
                estimand_version=spec.estimand_version,
                script_sha256=script_sha,
                plan_revision=cur_state_rev,
                run_revision=cur_state_rev,
                decision_result="BLOCKED_AST",
                metrics={"ast_issues": ast_issues},
                summary=f"Blocked by static AST safety screen before launch: {ast_issues}",
            )
            self.state_store.save(state)
            raise OrchestrationError(
                f"Pilot script '{spec.test_id}' blocked by static AST safety screen: {ast_issues}"
            )

        if registered_plan_entry is not None:
            if str(registered_plan_entry.get("script_sha256")) != script_sha:
                raise HoldoutViolationError(
                    f"Script SHA-256 mismatch against pre-registered plan for '{spec.test_id}'."
                )
            reg_metrics = (
                registered_plan_entry.get("metrics")
                if isinstance(registered_plan_entry.get("metrics"), dict)
                else {}
            )
            reg_spec_sha = str(reg_metrics.get("spec_sha256") or "")
            if reg_spec_sha and reg_spec_sha != spec_sha:
                raise HoldoutViolationError(
                    f"Specification tampered after registration for '{spec.test_id}' (hypothesis, decision_rule, or columns changed)."
                )
            if int(registered_plan_entry.get("estimand_version", 0)) != int(spec.estimand_version):
                raise HoldoutViolationError(
                    f"estimand_version mismatch against pre-registered plan for '{spec.test_id}'."
                )

        executed_for_tid = [
            t for t in prior_for_tid if t.get("status") in {"COMPLETED", "FAILED", "TIMED_OUT", "RUNNING"}
        ]
        is_holdout_crash_rerun = False
        if executed_for_tid:
            vis_by_q, _ = self._per_question_holdout_history()
            had_eff_vis_look = (spec.partition == "holdout") and self._has_effective_visible_holdout_look(spec.question_id)
            # NEW D-R3-P0-03: a silent-crash retry is permitted only while the ENTIRE opened family has zero visible output
            family_any_visible = spec.partition == "holdout" and (
                int(self.ledgers.derive_holdout_state().get("distinct_visible_results", 0)) > 0
                or any(cnt > 0 for cnt in vis_by_q.values())
                or any(
                    str(lk.get("partition") or "") == "holdout" and bool(lk.get("result_visible", True))
                    for lk in self.ledgers.get_effective_looks()
                )
            )
            is_valid_holdout_crash_rerun = (
                spec.partition == "holdout"
                and vis_by_q.get(spec.question_id, 0) == 0
                and not had_eff_vis_look
                and not family_any_visible
                and all(t.get("script_sha256") == script_sha for t in executed_for_tid)
                # NEW D-R4-P1-01: Only failed, timed-out, or interrupted RUNNING executions qualify as crash reruns under D37!
                and all(
                    str(t.get("status") or "").strip().upper() in {"FAILED", "TIMED_OUT", "TIMEOUT", "RUNNING"}
                    for t in executed_for_tid
                )
            )
            is_holdout_crash_rerun = is_valid_holdout_crash_rerun
            if not is_valid_holdout_crash_rerun:
                if spec.partition == "holdout" and (
                    self.ledgers.derive_holdout_state().get("status") == HoldoutStatus.SPENT.value
                    or vis_by_q.get(spec.question_id, 0) > 0
                    or had_eff_vis_look
                    or family_any_visible
                ):
                    raise HoldoutViolationError(
                        "Holdout partition already has a visible or unresolved PENDING outcome look/spend; "
                        "second holdout execution is forbidden (D37/INV-06/D-P0-08)."
                    )
                raise OrchestrationError(
                    f"Duplicate test_id '{spec.test_id}' rejected: already executed in tests.jsonl; "
                    "allocate a new variant test_id with parent_test_id instead."
                )

        scripts_dir = self.pilots_dir / "scripts"
        results_dir = self.pilots_dir / "results"
        figures_dir = self.pilots_dir / "figures"
        scripts_dir.mkdir(parents=True, exist_ok=True)
        results_dir.mkdir(parents=True, exist_ok=True)

        saved_script_path = scripts_dir / f"{spec.test_id}.py"
        atomic_write_bytes(saved_script_path, code_text.encode("utf-8"))
        if registered_plan_entry is None and spec.partition == "discovery":
            self._append_test_plan_markdown(spec, script_sha)

        has_consent = self._has_script_execution_consent(state, resolved_consent)

        if not has_consent:
            self._append_test_compat(
                project_id=active_pid,
                test_id=spec.test_id,
                question_id=spec.question_id,
                partition=spec.partition,
                status="PLANNED_UNEXECUTED",
                outcome_label="UNEXECUTED_AWAITING_PI_SCRIPT_CONSENT",
                parent_test_id=spec.parent_test_id,
                estimand_version=spec.estimand_version,
                script_sha256=script_sha,
                plan_revision=cur_state_rev,
                run_revision=cur_state_rev,
                decision_result="UNEXECUTED",
                summary="Script emitted unexecuted; one-time PI pilot script consent not granted (D35).",
            )
            self.state_store.save(state)
            return {
                "test_id": spec.test_id,
                "question_id": spec.question_id,
                "executed": False,
                "status": "PLANNED_UNEXECUTED",
                "outcome_label": "UNEXECUTED_AWAITING_PI_SCRIPT_CONSENT",
                "script_relpath": f"05_PILOT_EXPERIMENTS/scripts/{spec.test_id}.py",
                "ast_warnings": ast_issues,
                "isolation_disclosure": PILOT_ISOLATION_DISCLOSURE,
            }

        # Mandatory pre-Decision-F REGISTERED_PLAN & immutable family lock for ALL confirmatory partitions (R2-P0-1, D-P0-09, NEW D-R2-P0-03)
        dec_f_record: dict[str, Any] | None = None
        frozen_family_lock: dict[str, Any] | None = None
        family_qids: list[str] = [spec.question_id]
        reg_holdout_scripts: dict[str, str] = {}
        reg_non_p_rule = False
        active_mult_rule = eff_mult_rule
        active_alpha = eff_alpha

        if spec.partition in {"holdout", "independent"}:
            if registered_plan_entry is None:
                raise HoldoutViolationError(
                    f"Confirmatory run '{spec.test_id}' on '{spec.partition}' requires a prior REGISTERED_PLAN "
                    "frozen via register_pilot_plan() BEFORE Decision F (R2-P0-1)."
                )
            reg_m = (
                registered_plan_entry.get("metrics")
                if isinstance(registered_plan_entry.get("metrics"), dict)
                else {}
            )
            reg_non_p_rule = bool(reg_m.get("non_p_value_rule") is True)
            plan_rev = int(registered_plan_entry.get("plan_revision", 0))
            run_rev = cur_state_rev
            cur_pid = active_pid or None

            dec_f_record = self._verify_authorized_decision_f(
                spec.question_id,
                require_holdout_open=(spec.partition == "holdout"),
                project_id=cur_pid,
            )
            dec_f_qids = [
                str(x)
                for x in (dec_f_record.get("scope_ids") or dec_f_record.get("question_ids") or [spec.question_id])
                if str(x).strip()
            ]
            dec_f_mult = _normalize_multiplicity_rule(
                str(dec_f_record.get("multiplicity_rule") or eff_mult_rule),
                family_size=len(dec_f_qids),
            )
            plan_mult = _normalize_multiplicity_rule(
                str(reg_m.get("multiplicity_rule") or dec_f_mult),
                family_size=len(dec_f_qids),
            )
            if reg_m.get("multiplicity_rule") and dec_f_record.get("multiplicity_rule") and plan_mult != dec_f_mult:
                raise HoldoutViolationError(
                    f"Conflicting multiplicity_rule between REGISTERED_PLAN ('{plan_mult}') and Decision F ('{dec_f_mult}') (D-P1-03)."
                )

            frozen_family_lock = self._load_or_freeze_confirmatory_family(
                active_pid=active_pid,
                partition=spec.partition,
                current_qid=spec.question_id,
                current_tid=spec.test_id,
                current_script_sha=script_sha,
                current_spec_sha=spec_sha,
                dec_f_record=dec_f_record,
                family_qids_from_dec_f=dec_f_qids,
                mult_rule=dec_f_mult,
                alpha=eff_alpha,
                all_prior_tests=all_prior_tests,
            )
            frozen_dec_rev = int(frozen_family_lock.get("decision_state_revision", dec_f_record.get("state_revision", 0)))
            if plan_rev > frozen_dec_rev or not (plan_rev < run_rev):
                raise HoldoutViolationError(
                    f"Confirmatory plan '{spec.test_id}' (plan_rev={plan_rev}) must be frozen BEFORE original opening "
                    f"Decision F (dec_f_rev={frozen_dec_rev}) and before execution (run_rev={run_rev}) (R2-P0-1, D-P0-09)."
                )
            family_qids = list(frozen_family_lock["question_ids"])
            active_mult_rule = _normalize_multiplicity_rule(
                str(frozen_family_lock.get("multiplicity_rule") or dec_f_mult),
                family_size=len(family_qids),
            )
            active_alpha = float(frozen_family_lock.get("alpha") or eff_alpha)
            if abs(active_alpha - eff_alpha) > 1e-12:
                raise HoldoutViolationError(
                    f"Test '{spec.test_id}' alpha={eff_alpha} mismatches frozen family alpha={active_alpha} (D-P1-03)."
                )

            if spec.partition == "holdout":
                reg_holdout_scripts.update(
                    {
                        str(k): str(v)
                        for k, v in (frozen_family_lock.get("scripts_by_question") or {}).items()
                        if k and v
                    }
                )
                snap_specs = frozen_family_lock.get("specs_by_question")
                if spec.question_id not in reg_holdout_scripts:
                    raise HoldoutViolationError(
                        f"Decision F did not lock a pre-registered holdout script for '{spec.question_id}'; "
                        "register the holdout plan BEFORE settling Decision F."
                    )
                if reg_holdout_scripts[spec.question_id] != script_sha:
                    raise HoldoutViolationError(
                        f"Holdout script SHA-256 mismatch against locked holdout script for '{spec.question_id}'."
                    )
                if isinstance(snap_specs, dict) and spec.question_id in snap_specs:
                    locked_meta = snap_specs[spec.question_id]
                    if isinstance(locked_meta, dict):
                        if str(locked_meta.get("test_id") or "") != spec.test_id:
                            raise HoldoutViolationError(
                                f"Holdout test_id '{spec.test_id}' mismatches Decision F locked test_id "
                                f"'{locked_meta.get('test_id')}' for '{spec.question_id}'."
                            )
                        if locked_meta.get("spec_sha256") and str(locked_meta["spec_sha256"]) != spec_sha:
                            raise HoldoutViolationError(
                                f"Holdout spec_sha256 mismatches Decision F locked spec for '{spec.question_id}'."
                            )
        else:
            # Exploratory discovery run: NEVER accept caller-supplied plan_revision/run_revision
            if registered_plan_entry is not None:
                plan_rev = int(registered_plan_entry.get("plan_revision", cur_state_rev))
                run_rev = cur_state_rev
            else:
                plan_rev = cur_state_rev
                run_rev = cur_state_rev

        reused_dataset = self._is_dataset_reused_or_not_independent(state)
        if spec.partition == "holdout" and reused_dataset:
            raise HoldoutViolationError(
                "Dataset was flagged NOT_INDEPENDENT (prior-project overlap in Long-Term Memory); "
                "internal holdout confirmation is blocked and genuinely independent external data are required (R2-P0-3)."
            )

        # D-P1-06: Require valid baseline manifest whenever raw data_versions are tracked!
        effective_baseline = baseline_raw_manifest
        if effective_baseline is None:
            effective_baseline = self._load_default_baseline_manifest(state)
        has_tracked_raw = bool(state.get("data_versions")) or (
            self.workspace.workspace_root / "_internal" / "raw_asset_manifest.json"
        ).is_file()
        if effective_baseline is None and has_tracked_raw:
            state["project_status"] = ProjectStatus.BLOCKED.value
            state["next_actions"] = [
                f"Authoritative raw-asset baseline manifest missing or corrupted before '{spec.test_id}' (D-P1-06)."
            ]
            self.state_store.save(state)
            raise RawDataModifiedError(
                f"Authoritative raw-asset baseline manifest is missing or unreadable before '{spec.test_id}' (D-P1-06)."
            )
        # D-P1-06: When direct PilotRunner.run_pilot is called on a populated raw data_dir before any baseline was tracked,
        # compute and persist an authoritative pre-run raw baseline so post-pilot D23 integrity verification ALWAYS runs!
        if effective_baseline is None and not has_tracked_raw and self.workspace.data_dir.is_dir():
            raw_files_present = list(self.workspace.iter_raw_files())
            if raw_files_present:
                effective_baseline = self.workspace.fingerprint_raw_assets(
                    None,
                    force_rehash=True,
                    version_index=1,
                )
                man_path = self.workspace.workspace_root / "_internal" / "raw_asset_manifest.json"
                if not man_path.is_file():
                    man_path.parent.mkdir(parents=True, exist_ok=True)
                    atomic_write_json(man_path, effective_baseline)
        if effective_baseline is not None and not self.workspace.data_dir.is_dir():
            state["project_status"] = ProjectStatus.BLOCKED.value
            state["next_actions"] = [f"Raw data_dir missing before '{spec.test_id}' (D-P1-06)."]
            self.state_store.save(state)
            raise RawDataModifiedError(f"Raw data_dir is missing before pilot '{spec.test_id}' (D-P1-06).")

        vars_watched = self._infer_watched_variables(
            explicit_key_variables=key_variables,
            q_rec=q_rec,
            effective_custom_script=effective_custom_script,
            canonical_binding=canonical_binding,
            code_text=code_text,
            unit_col_hint=unit_col_hint,
        )
        holdout_snapshot_for_confirm: dict[str, Any] | None = None
        effective_fingerprint = data_fingerprint
        staged_files: list[str] = []
        staged_data_rows = 0
        staged_meta: dict[str, Any] = {}

        staging_dir = self.workspace.create_external_staging_dir(prefix="eco_pilot_")
        terminal_test_logged = False
        child_launched = False
        raw_checked_post_launch = False
        try:
            cur_hold = self.ledgers.derive_holdout_state()
            hold_status = cur_hold.get("status", HoldoutStatus.NONE.value)
            if spec.partition == "discovery":
                staged_files = self.workspace.stage_discovery_only_files(
                    staging_dir,
                    allow_raw_when_no_holdout=(
                        hold_status in {HoldoutStatus.NONE.value, HoldoutStatus.NOT_FEASIBLE.value}
                    ),
                )
                staged_data_rows = len(staged_files)
            elif spec.partition == "holdout":
                vis_by_q, sha_by_q = self._per_question_holdout_history()
                if self._has_effective_visible_holdout_look(spec.question_id):
                    raise HoldoutViolationError(
                        f"Holdout already has a visible or unresolved PENDING look for '{spec.question_id}'; "
                        "automatic rerun is forbidden (D-P0-08)."
                    )
                if cur_hold["status"] == HoldoutStatus.SPENT.value:
                    if not (
                        vis_by_q.get(spec.question_id, 0) == 0
                        and int(cur_hold.get("distinct_visible_results", 0)) == 0
                        and (cur_hold.get("scripts_by_question") or {}).get(spec.question_id, cur_hold.get("latest_script_sha256")) == script_sha
                    ):
                        raise HoldoutViolationError(
                            "Holdout partition is already SPENT; second holdout analysis is forbidden (D37/INV-06)."
                        )
                elif cur_hold["status"] == HoldoutStatus.OPENED.value:
                    open_fams = cur_hold.get("registered_families") or []
                    active_fam = set(open_fams[0]) if open_fams else set(family_qids)
                    if spec.question_id not in active_fam:
                        raise HoldoutViolationError(
                            f"Question '{spec.question_id}' is not in the opened holdout family {sorted(active_fam)}."
                        )
                    if vis_by_q.get(spec.question_id, 0) > 0:
                        raise HoldoutViolationError(
                            f"Holdout result for '{spec.question_id}' was already observed; re-running is forbidden."
                        )
                    open_scripts_map = cur_hold.get("scripts_by_question") or sha_by_q
                    expected_sha = str(open_scripts_map.get(spec.question_id) or "")
                    if not expected_sha or expected_sha != script_sha:
                        raise HoldoutViolationError(
                            f"Holdout was opened with a different locked script for '{spec.question_id}' (D37/R2-P0-1)."
                        )
                    if is_holdout_crash_rerun:
                        # NEW D-R3-P0-03: authoritative CRASH_RERUN event (ledger rejects it after any family-wide visible output)
                        self.ledgers.append_holdout_event(
                            action="CRASH_RERUN",
                            status=HoldoutStatus.OPENED.value,
                            question_ids=[spec.question_id],
                            script_sha256=script_sha,
                            decision_id=str((frozen_family_lock or dec_f_record or {}).get("decision_id", "")) or None,
                            distinct_visible_results=0,
                            note=f"Zero-output crash retry of {spec.test_id} with identical locked script.",
                            state_revision=run_rev,
                        )
                else:
                    missing_reg = [fq for fq in family_qids if fq not in reg_holdout_scripts]
                    if missing_reg:
                        raise HoldoutViolationError(
                            f"Holdout family {family_qids} requires pre-registered script SHA-256 locked in Decision F "
                            f"for every member before opening holdout; missing {missing_reg}."
                        )

                staged_files, staged_data_rows, staged_meta = self._stage_holdout_partition_files(
                    staging_dir,
                    baseline_manifest=effective_baseline,
                )
                if not staged_files or staged_data_rows < 1:
                    raise HoldoutViolationError(
                        "Holdout partition staged 0 non-empty data tables; refusing to open holdout on empty data."
                    )

                if cur_hold["status"] not in {HoldoutStatus.OPENED.value, HoldoutStatus.SPENT.value}:
                    open_kw: dict[str, Any] = {
                        "action": "OPEN_HOLDOUT",
                        "status": HoldoutStatus.OPENED.value,
                        "question_ids": family_qids,
                        "script_sha256": script_sha,
                        "scripts_by_question": dict(reg_holdout_scripts),
                        "decision_id": str((frozen_family_lock or dec_f_record or {}).get("decision_id", "")),
                        "distinct_visible_results": 0,
                        "note": (
                            f"Pre-execution holdout opening for {spec.test_id} "
                            f"(family={family_qids}, rule={active_mult_rule}, alpha={active_alpha})"
                        ),
                        "state_revision": run_rev,
                    }
                    if "multiplicity_rule" in inspect.signature(self.ledgers.append_holdout_event).parameters:
                        open_kw["multiplicity_rule"] = active_mult_rule
                    self.ledgers.append_holdout_event(**open_kw)
            else:
                ind_dir = Path(independent_data_dir) if independent_data_dir else None
                _, auth_u_label, _ = self._resolve_authoritative_unit_info(state, q_rec)
                pref_u = canonical_binding.get("unit_column") or str(raw_dict_input.get("unit_column") or "") or unit_col_hint or auth_u_label
                staged_files, computed_fp, staged_data_rows, staged_meta = self._stage_independent_dataset_files(
                    staging_dir,
                    ind_dir,
                    state,
                    preferred_unit_col=pref_u,
                    expected_fingerprint=effective_fingerprint,
                )
                effective_fingerprint = computed_fp

            # D-P0-05 C: Capture immutable pre-launch byte snapshots of all staged CSV/TSV tables BEFORE child subprocess launches!
            pre_launch_staged_snapshots: dict[str, bytes] = {}
            for st_tbl in sorted(list(staging_dir.rglob("*.csv")) + list(staging_dir.rglob("*.tsv"))):
                if st_tbl.is_file() and not st_tbl.is_symlink() and "figures" not in st_tbl.relative_to(staging_dir).parts:
                    pre_launch_staged_snapshots[st_tbl.relative_to(staging_dir).as_posix()] = st_tbl.read_bytes()

            # Pre-log PENDING look so an interrupted mid-run crash conservatively counts as visible (D-P0-08)!
            pre_look_id = self.ledgers.append_look(
                kind="PILOT_PRE_LAUNCH" if spec.partition == "discovery" else "CONFIRMATORY_PRE_LAUNCH",
                partition=spec.partition,
                variables=vars_watched,
                data_lineage_ids=([effective_fingerprint] if effective_fingerprint else [spec.partition]),
                question_ids=[spec.question_id],
                task_id=spec.test_id,
                result_visible=False,
                visibility_status="PENDING",
                actor="pilot_runner",
                summary=f"Pre-launch PENDING attempt of {spec.test_id} on partition '{spec.partition}'.",
                state_revision=run_rev,
            )
            look_records_before = self.ledgers.read_all("looks")
            pre_launch_look_seq = int(look_records_before[-1]["ledger_seq"]) if look_records_before else 1

            self._append_test_compat(
                project_id=active_pid,
                test_id=spec.test_id,
                question_id=spec.question_id,
                partition=spec.partition,
                status="RUNNING",
                outcome_label="RUNNING",
                parent_test_id=spec.parent_test_id,
                estimand_version=spec.estimand_version,
                script_sha256=script_sha,
                plan_revision=plan_rev,
                run_revision=run_rev,
            )

            staged_script_name = f"run_{spec.test_id}.py"
            (staging_dir / staged_script_name).write_text(code_text, encoding="utf-8")

            child_env = dict(os.environ)
            for k in ALL_STRIPPED_API_KEYS:
                child_env.pop(k, None)
            child_env.pop("PYTHONPATH", None)
            child_env["PYTHONIOENCODING"] = "utf-8"
            child_env["PYTHONDONTWRITEBYTECODE"] = "1"

            child_launched = True
            rc, out_b, err_b, timed_out, elapsed_s = run_process_with_tree_kill(
                [sys.executable, "-B", staged_script_name],
                cwd=staging_dir,
                env=child_env,
                timeout_s=timeout_s,
                stdin_bytes=None,
            )

            stdout_txt = out_b.decode("utf-8", errors="replace").strip()
            stderr_txt = err_b.decode("utf-8", errors="replace").strip()
            staged_fig_root = staging_dir / "figures"
            has_staged_figures = staged_fig_root.is_dir() and any(p.is_dir() for p in staged_fig_root.iterdir())

            # Archive full untruncated stdout/stderr streams + structured diagnostic stdio before result parsing (D-P1-08)
            logs_dir = self.workspace.workspace_root / "_internal" / "pilot_logs"
            logs_dir.mkdir(parents=True, exist_ok=True)
            atomic_write_bytes(logs_dir / f"{spec.test_id}.stdout.log", out_b)
            atomic_write_bytes(logs_dir / f"{spec.test_id}.stderr.log", err_b)
            atomic_write_json(
                results_dir / f"{spec.test_id}_stdio.json",
                {
                    "test_id": spec.test_id,
                    "exit_code": rc,
                    "timed_out": timed_out,
                    "stdout_bytes": len(out_b),
                    "stderr_bytes": len(err_b),
                    "stdout_log_relpath": f"_internal/pilot_logs/{spec.test_id}.stdout.log",
                    "stderr_log_relpath": f"_internal/pilot_logs/{spec.test_id}.stderr.log",
                    "stdout_head": stdout_txt[:4096],
                    "stderr_head": stderr_txt[:4096],
                    "has_staged_figures": has_staged_figures,
                    "recorded_utc": utc_now_iso(),
                },
            )

            # Count ANY stdout, stderr, or figure output (including on timeout or exit!=0) as visible! (R2-P1-2, D-P0-08)
            visible_output_produced = bool(stdout_txt or stderr_txt or has_staged_figures)
            self.ledgers.resolve_pending_look(
                pre_look_id,
                result_visible=visible_output_produced,
                summary=(
                    f"Visible output produced by {spec.test_id} on '{spec.partition}' (rc={rc}, timed_out={timed_out})."
                    if visible_output_produced
                    else f"Zero output produced by {spec.test_id} on '{spec.partition}' (rc={rc})."
                ),
                state_revision=run_rev,
            )
            look_id = pre_look_id

            if spec.partition == "holdout" and visible_output_produced:
                pre_spend = self.ledgers.derive_holdout_state()
                vis_by_q_now, _ = self._per_question_holdout_history()
                total_vis_after = int(pre_spend.get("distinct_visible_results", 0)) + 1
                completed_qs = {q for q, cnt in vis_by_q_now.items() if cnt > 0} | {spec.question_id}
                all_family_done = set(family_qids).issubset(completed_qs)
                opened_dec_ref = str(
                    (frozen_family_lock or {}).get("decision_id")
                    or (self._get_opened_holdout_event() or {}).get("decision_id")
                    or (dec_f_record or {}).get("decision_id", "")
                )

                holdout_snapshot_for_confirm = dict(pre_spend)
                holdout_snapshot_for_confirm["status"] = HoldoutStatus.OPENED.value
                holdout_snapshot_for_confirm["question_ids"] = list(family_qids)
                holdout_snapshot_for_confirm["multiplicity_rule"] = active_mult_rule
                holdout_snapshot_for_confirm["script_sha256"] = reg_holdout_scripts.get(spec.question_id, script_sha)
                holdout_snapshot_for_confirm["per_question_scripts"] = dict(reg_holdout_scripts)
                holdout_snapshot_for_confirm["scripts_by_question"] = dict(reg_holdout_scripts)
                holdout_snapshot_for_confirm["decision_id"] = opened_dec_ref
                holdout_snapshot_for_confirm["decision_f_approved"] = True
                holdout_snapshot_for_confirm["approved"] = True
                holdout_snapshot_for_confirm["unlock_holdout"] = True
                holdout_snapshot_for_confirm["disposition"] = "APPROVED"
                holdout_snapshot_for_confirm["staged_file_count"] = len(staged_files)
                holdout_snapshot_for_confirm["distinct_visible_results"] = total_vis_after
                holdout_snapshot_for_confirm["outcomes_withheld_until_family_complete"] = bool(
                    (frozen_family_lock or {}).get("outcomes_withheld_until_family_complete") is True
                )

                if all_family_done:
                    self.ledgers.append_holdout_event(
                        action="SPEND_HOLDOUT",
                        status=HoldoutStatus.SPENT.value,
                        question_ids=[spec.question_id],
                        script_sha256=script_sha,
                        decision_id=opened_dec_ref,
                        distinct_visible_results=1,
                        note=f"Holdout permanently SPENT after visible output from {spec.test_id}.",
                        state_revision=run_rev,
                    )
                else:
                    self.ledgers.append_holdout_event(
                        action="RECORD_FAMILY_RESULT",
                        status=HoldoutStatus.OPENED.value,
                        question_ids=[spec.question_id],
                        script_sha256=script_sha,
                        decision_id=opened_dec_ref,
                        distinct_visible_results=1,
                        note=f"Recorded visible holdout result for {spec.question_id} ({len(completed_qs)}/{len(family_qids)} in family).",
                        state_revision=run_rev,
                    )

            if effective_baseline is not None:
                raw_checked_post_launch = True
                if not self.workspace.data_dir.is_dir():
                    ok_raw, changed_files = False, ["<data_dir_missing>"]
                else:
                    ok_raw, changed_files = self.workspace.verify_raw_assets_untouched(
                        effective_baseline,
                        force_rehash=True,
                    )
                if not ok_raw:
                    state["project_status"] = ProjectStatus.BLOCKED.value
                    state["next_actions"] = [
                        f"Raw data integrity tripwire triggered after {spec.test_id}: modified/removed {changed_files}."
                    ]
                    self._append_test_compat(
                        project_id=active_pid,
                        test_id=spec.test_id,
                        question_id=spec.question_id,
                        partition=spec.partition,
                        status="FAILED",
                        outcome_label="RAW_DATA_MODIFIED_BLOCKED",
                        parent_test_id=spec.parent_test_id,
                        estimand_version=spec.estimand_version,
                        script_sha256=script_sha,
                        plan_revision=plan_rev,
                        run_revision=run_rev,
                        decision_result="RAW_DATA_MODIFIED",
                        summary=f"Raw data modified or removed during {spec.test_id}: {changed_files}",
                    )
                    terminal_test_logged = True
                    self.state_store.save(state)
                    raise RawDataModifiedError(
                        f"Raw data files modified or removed during pilot '{spec.test_id}': {changed_files}"
                    )

            parsed_out: dict[str, Any] = {}
            if stdout_txt:
                for line in reversed(stdout_txt.splitlines()):
                    cand = line.strip()
                    if cand.startswith("{") and cand.endswith("}"):
                        try:
                            obj = json.loads(cand)
                            if isinstance(obj, dict):
                                parsed_out = obj
                                break
                        except (ValueError, RecursionError):
                            # D-P1-08: oversized integer literals / deep nesting -> treat as unstructured output
                            continue

            raw_metrics_field = parsed_out.get("metrics")
            malformed_metrics_schema = raw_metrics_field is not None and not isinstance(raw_metrics_field, dict)
            metrics: dict[str, Any] = dict(raw_metrics_field) if isinstance(raw_metrics_field, dict) else {}
            if malformed_metrics_schema:
                metrics["schema_error"] = f"Expected object for metrics, received {type(raw_metrics_field).__name__}"

            if timed_out:
                decision_result = "TIMEOUT"
            elif rc != 0:
                decision_result = "EXECUTION_ERROR"
            elif malformed_metrics_schema:
                decision_result = "INVALID_METRICS_SCHEMA"
            else:
                raw_dr = str(parsed_out.get("decision_result") or "").strip().upper()
                decision_result = raw_dr if raw_dr in RECOGNIZED_DECISION_RESULTS else "NO_STRUCTURED_RESULT"

            # Strip any script-supplied coordinator-reserved keys before computing multiplicity (D-P0-10)
            for reserved_k in (
                "raw_p_value",
                "coordinator_raw_p_value",
                "holm_family_adjusted_p_value",
                "adjusted_p_value",
                "family_test_index",
                "family_total_tests",
                "multiplicity_disclosure",
                "project_id",
                "family_adjudication_update",
            ):
                metrics.pop(reserved_k, None)
            if active_pid:
                metrics["project_id"] = active_pid

            if effective_fingerprint:
                metrics["data_fingerprint"] = effective_fingerprint
            for ext_meta_k in (
                "content_fingerprint",
                "external_file_sha256s",
                "external_row_sha256_sample",
                "external_canon_units",
            ):
                if ext_meta_k in staged_meta:
                    metrics[ext_meta_k] = staged_meta[ext_meta_k]

            # D-P0-06 & D-P0-09: Authoritative error_source_check resolved strictly against frozen opening Decision F & Phase 7/8 gates!
            # Unrestricted custom scripts and caller CLI strings NEVER have authority to self-certify 'PASS'!
            caller_esc = str(error_source_check or "").strip().upper()
            q_esc = str(q_rec.get("error_source_check") or "").strip().upper()
            script_esc = str(parsed_out.get("error_source_check") or "").strip().upper()
            frozen_attested = bool((frozen_family_lock or {}).get("error_source_independent_attested") is True)
            frozen_gate_override = bool((frozen_family_lock or {}).get("gate_override_used") is True)
            fc_map = q_rec.get("falsification_checks") if isinstance(q_rec.get("falsification_checks"), dict) else {}
            c03_outcome = ""
            for err_src_key, c_obj in fc_map.items():
                if not str(err_src_key).strip().upper().startswith(("C03", "C04")):
                    continue
                c_out = str((c_obj or {}).get("outcome") if isinstance(c_obj, dict) else (c_obj or "")).strip().upper()
                if c_out in {"FAIL_FATAL", "CONTESTED_FATAL", "FAIL"}:
                    c03_outcome = c_out
                    break
            has_shared_drift_flag = bool(
                q_rec.get("shared_error_sources")
                or q_rec.get("calibration_drift_shared")
                or c03_outcome in {"FAIL_FATAL", "CONTESTED_FATAL", "FAIL"}
            )
            if spec.partition == "holdout":
                # D-P0-06: Require an EXPLICITLY recorded holdout assessment partition, matching estimand_version, and assessment
                # evidence (never defaulting a missing partition to 'holdout'!), or the frozen PI Decision F attestation!
                q_assess_ver = q_rec.get("error_source_assessed_estimand_version")
                q_assess_part = str(
                    q_rec.get("error_source_assessed_partition")
                    or q_rec.get("error_source_validation_partition")
                    or ""
                ).strip().lower()
                q_assess_ev = str(
                    q_rec.get("error_source_assessment_evidence")
                    or q_rec.get("error_source_rationale")
                    or q_rec.get("error_source_basis")
                    or ""
                ).strip()
                q_esc_verified = (
                    q_esc == "PASS"
                    and q_assess_ver is not None
                    and _safe_nonneg_int(q_assess_ver) == int(spec.estimand_version)
                    and q_assess_part == "holdout"
                    and bool(q_assess_ev)
                )
                if caller_esc and caller_esc != "PASS":
                    resolved_error_check = caller_esc
                elif q_esc and q_esc != "PASS":
                    resolved_error_check = q_esc
                elif script_esc and script_esc != "PASS":
                    resolved_error_check = script_esc
                elif has_shared_drift_flag:
                    resolved_error_check = "SHARED_ERROR_SOURCE_FLAGGED"
                elif staged_meta.get("verified_sealed_unit_split") is True and (
                    (frozen_attested and not frozen_gate_override) or q_esc_verified
                ):
                    resolved_error_check = "PASS"
                else:
                    resolved_error_check = "UNVERIFIED_AUTHORITATIVE_ASSESSMENT_REQUIRED"
            elif spec.partition == "independent":
                if caller_esc and caller_esc != "PASS":
                    resolved_error_check = caller_esc
                elif q_esc and q_esc != "PASS":
                    resolved_error_check = q_esc
                elif script_esc and script_esc != "PASS":
                    resolved_error_check = script_esc
                elif has_shared_drift_flag and not frozen_attested:
                    resolved_error_check = "SHARED_ERROR_SOURCE_FLAGGED"
                elif frozen_attested:
                    resolved_error_check = "PASS"
                else:
                    resolved_error_check = "UNVERIFIED_PI_DECISION_F_ATTESTATION_REQUIRED"
            else:
                resolved_error_check = error_source_check or "PASS"

            # Overflow-safe effect extraction (D-P1-08)
            effect_val: float | None = None
            for eff_k in (
                "effect",
                "obs_stat",
                "statistic",
                "r_within",
                "r_between",
                "r_within_units",
                "r_between_units",
                "slope",
                "slope_within",
                "slope_between",
                "estimate",
            ):
                ev_cand = parsed_out.get(eff_k) if eff_k in parsed_out else metrics.get(eff_k)
                fv_eff = _safe_finite_float(ev_cand)
                if fv_eff is not None:
                    effect_val = fv_eff
                    break

            rep_n_units = _safe_nonneg_int(parsed_out.get("n_units") if "n_units" in parsed_out else metrics.get("n_units"))
            rep_n_rows = _safe_nonneg_int(
                parsed_out.get("data_rows_evaluated")
                if "data_rows_evaluated" in parsed_out
                else (
                    metrics.get("data_rows_evaluated")
                    if "data_rows_evaluated" in metrics
                    else (parsed_out.get("n_rows") if "n_rows" in parsed_out else metrics.get("n_rows"))
                )
            )

            # Extract and strictly validate raw p-value ONLY on recognized structured results (D-P0-10)!
            raw_p_cand = parsed_out.get("p_value")
            if not _is_valid_finite_p(raw_p_cand):
                raw_p_cand = metrics.get("p_value")
            if not _is_valid_finite_p(raw_p_cand):
                raw_p_cand = metrics.get("unit_permutation_p")
            raw_p_float_cand = float(raw_p_cand) if _is_valid_finite_p(raw_p_cand) else None

            # NEW D-R2-P1-02: Do NOT misclassify non-zero-variance exact zero effects as degenerate when degenerate_variance is explicitly False!
            explicit_non_degen = metrics.get("degenerate_variance") is False
            is_degenerate = (
                decision_result == "INCONCLUSIVE_DEGENERATE"
                or metrics.get("degenerate_variance") is True
                or (
                    not explicit_non_degen
                    and decision_result in {"NULL", "NULL_RESULT"}
                    and raw_p_float_cand is not None
                    and raw_p_float_cand >= 0.9999
                    and (effect_val is None or abs(effect_val) <= 1e-12)
                )
            )

            coordinator_verified = True
            if spec.partition in {"holdout", "independent"} and not timed_out and rc == 0 and not malformed_metrics_schema:
                merged_verify_spec = dict(canonical_binding)
                merged_verify_spec.update({k: v for k, v in raw_dict_input.items() if v not in (None, "")})
                for bk_fix in ("table_name", "unit_column", "driver_col", "response_col", "target_level", "block_column"):
                    if canonical_binding.get(bk_fix):
                        merged_verify_spec[bk_fix] = canonical_binding[bk_fix]
                coordinator_verified = self._independently_verify_confirmatory_computation(
                    staging_dir=staging_dir,
                    pre_launch_staged_snapshots=pre_launch_staged_snapshots,
                    spec=spec,
                    raw_dict_input=merged_verify_spec,
                    effective_custom_script=effective_custom_script,
                    reg_non_p_rule=reg_non_p_rule,
                    code_text=code_text,
                    parsed_out=parsed_out,
                    metrics=metrics,
                    rep_n_rows=rep_n_rows,
                    rep_n_units=rep_n_units,
                    effect_val=effect_val,
                    raw_p_val=raw_p_float_cand,
                    staged_data_rows=staged_data_rows,
                    staged_meta=staged_meta,
                    unit_col_hint=unit_col_hint,
                )
                metrics["coordinator_verified_computation"] = coordinator_verified
                coord_p = getattr(self, "_last_coordinator_p", None)
                if coordinator_verified and _is_valid_finite_p(coord_p):
                    if raw_p_float_cand is None or abs(float(coord_p) - raw_p_float_cand) > 1e-12:
                        metrics["script_reported_p_value"] = raw_p_float_cand
                    # D-P0-05: confirmatory adjudication uses the coordinator-recomputed p-value
                    raw_p_float_cand = float(coord_p)

            valid_numeric_p = (
                (not timed_out)
                and (rc == 0)
                and (not malformed_metrics_schema)
                and (decision_result in RECOGNIZED_DECISION_RESULTS)
                and (raw_p_float_cand is not None)
                and not reg_non_p_rule
                and (spec.partition == "discovery" or coordinator_verified)
            )

            # Separate discovery parent_test_id lineage multiplicity from confirmatory family multiplicity (D-P1-01, D-P0-10, R4-P1-2)
            all_current_proj_tests = [
                t for t in self.ledgers.read_all("tests") if self._record_matches_project(t, active_pid, all_prior_tests)
            ]
            if spec.partition == "discovery":
                # D-P1-01: build ancestry from ALL authoritative discovery records (registered or executed) of this question/version
                all_disc_records = [
                    t
                    for t in all_current_proj_tests
                    if t.get("partition") == "discovery"
                    and str(t.get("question_id") or "") == spec.question_id
                    and int(t.get("estimand_version", 1)) == int(spec.estimand_version)
                    and not bool((t.get("metrics") or {}).get("family_adjudication_update"))
                ]
                all_disc_exec = [
                    t
                    for t in all_disc_records
                    if t.get("status") in {"COMPLETED", "FAILED", "TIMED_OUT", "TIMEOUT", "RUNNING"}
                    and str(t.get("test_id") or "") != spec.test_id
                ]
                disc_by_tid: dict[str, dict[str, Any]] = {}
                for t_rec_d in all_disc_records:
                    if t_rec_d.get("test_id"):
                        disc_by_tid.setdefault(str(t_rec_d.get("test_id")), t_rec_d)
                        if str(t_rec_d.get("parent_test_id") or "").strip():
                            disc_by_tid[str(t_rec_d.get("test_id"))] = t_rec_d
                root_tid = spec.test_id
                cur_anc = str(spec.parent_test_id or "").strip()
                seen_up: set[str] = {spec.test_id}
                while cur_anc and cur_anc not in seen_up:
                    seen_up.add(cur_anc)
                    root_tid = cur_anc
                    anc_obj = disc_by_tid.get(cur_anc)
                    if anc_obj is None:
                        break
                    cur_anc = str(anc_obj.get("parent_test_id") or "").strip()
                fam_tids: set[str] = {root_tid, spec.test_id}
                if spec.parent_test_id:
                    fam_tids.add(str(spec.parent_test_id))
                changed = True
                while changed:
                    changed = False
                    for t in all_disc_records:
                        tid_c = str(t.get("test_id") or "")
                        pid_c = str(t.get("parent_test_id") or "")
                        if pid_c and pid_c in fam_tids and tid_c and tid_c not in fam_tids:
                            fam_tids.add(tid_c)
                            changed = True
                same_role_tests = [t for t in all_disc_exec if str(t.get("test_id") or "") in fam_tids]
                denom_size = 1
            else:
                fam_set = set(family_qids)
                frozen_specs_by_q = dict((frozen_family_lock or {}).get("specs_by_question") or {})
                same_role_tests = []
                for t in all_current_proj_tests:
                    if (
                        str(t.get("question_id") or "") not in fam_set
                        or t.get("partition") != spec.partition
                        or t.get("status") not in {"COMPLETED", "FAILED", "TIMED_OUT"}
                        or bool((t.get("metrics") or {}).get("family_adjudication_update"))
                    ):
                        continue
                    q_t = str(t.get("question_id") or "")
                    f_spec_q = frozen_specs_by_q.get(q_t)
                    if isinstance(f_spec_q, dict) and f_spec_q.get("test_id"):
                        if str(t.get("test_id") or "") != str(f_spec_q["test_id"]):
                            continue
                    same_role_tests.append(t)
                denom_size = len(family_qids)

            chronological_ids: list[str] = []
            p_map: dict[str, float] = {}
            latest_completed_by_q: dict[str, tuple[str, float]] = {}
            for t_item in sorted(same_role_tests, key=lambda r: int(r.get("ledger_seq", 0))):
                tid_i = str(t_item.get("test_id") or "")
                if tid_i and tid_i not in chronological_ids:
                    chronological_ids.append(tid_i)
                # D-P0-10: ONLY admit COMPLETED runs with recognized decision_result and coordinator-owned coordinator_raw_p_value!
                if (
                    t_item.get("status") == "COMPLETED"
                    and str(t_item.get("decision_result") or "").strip().upper() in RECOGNIZED_DECISION_RESULTS
                ):
                    m_i = t_item.get("metrics") if isinstance(t_item.get("metrics"), dict) else {}
                    rp_i = m_i.get("coordinator_raw_p_value")
                    if _is_valid_finite_p(rp_i):
                        p_map[tid_i] = float(rp_i)
                        latest_completed_by_q[str(t_item.get("question_id") or "")] = (tid_i, float(rp_i))
            if spec.test_id not in chronological_ids:
                chronological_ids.append(spec.test_id)

            family_n = max(len(chronological_ids), denom_size)
            family_idx = chronological_ids.index(spec.test_id) + 1
            metrics["family_test_index"] = family_idx
            metrics["family_total_tests"] = family_n
            metrics["multiplicity_rule"] = active_mult_rule
            metrics["alpha"] = active_alpha
            metrics["strict_alpha"] = eff_strict_alpha
            metrics["multiplicity_disclosure"] = (
                f"Result {spec.test_id} was test {family_idx} of {family_n} in {spec.partition} family ({active_mult_rule})."
            )

            adj_map: dict[str, float] = {}
            if valid_numeric_p and raw_p_float_cand is not None:
                p_map[spec.test_id] = raw_p_float_cand
                latest_completed_by_q[spec.question_id] = (spec.test_id, raw_p_float_cand)
                adj_map = _compute_family_adjusted_p_values(p_map, family_n, active_mult_rule)
                metrics["raw_p_value"] = raw_p_float_cand
                metrics["coordinator_raw_p_value"] = raw_p_float_cand
                metrics["holm_family_adjusted_p_value"] = adj_map[spec.test_id]
                metrics["adjusted_p_value"] = adj_map[spec.test_id]

            confirm_check: ConfirmationCheckResult | None = None
            confirm_dict_for_ledger: dict[str, Any] | None = None
            if timed_out:
                final_status = "TIMED_OUT"
                outcome_label = "TIMED_OUT"
            elif rc != 0:
                final_status = "FAILED"
                outcome_label = "EXECUTION_FAILED"
            elif malformed_metrics_schema:
                final_status = "FAILED"
                outcome_label = "INVALID_METRICS_SCHEMA"
            elif spec.partition == "discovery":
                final_status = "COMPLETED"
                if is_degenerate:
                    outcome_label = "INCONCLUSIVE_DEGENERATE"
                elif decision_result in {"SUPPORTS", "SURVIVED", "PASS"}:
                    outcome_label = "SURVIVED_PILOT_SCREENING"
                elif decision_result in {"REFUTES", "FALSIFIED", "FAIL"}:
                    outcome_label = "FALSIFIED"
                elif decision_result in {"NULL", "NULL_RESULT"}:
                    ci_lo_v = _safe_finite_float(metrics.get("ci_low"))
                    ci_hi_v = _safe_finite_float(metrics.get("ci_high"))
                    eq_b_v = _safe_finite_float(metrics.get("equivalence_bound"))
                    stat_mode_v = str(metrics.get("statistic_mode") or "")
                    # NEW D-R2-P1-02 & NEW D-R3-P1-02: equivalence only for verified built-in unclustered, unblocked
                    # between-unit mean design with an explicit interval inside a positive bound (custom self-certification blocked).
                    eq_ok = bool(
                        not effective_custom_script
                        and stat_mode_v == "between_unit_mean_permutation"
                        and ci_lo_v is not None
                        and ci_hi_v is not None
                        and eq_b_v is not None
                        and eq_b_v > 0
                        and (-eq_b_v < ci_lo_v <= ci_hi_v < eq_b_v)
                    )
                    outcome_label = "INFORMATIVE_NULL" if eq_ok else "INCONCLUSIVE"
                else:
                    outcome_label = "INCONCLUSIVE"
            else:
                final_status = "COMPLETED"
                has_data_evidence = bool((not is_degenerate) and coordinator_verified)

                stat_ok = False
                if valid_numeric_p:
                    # Full-precision comparison preserving strict '<' vs '<=' alpha commitment (D-P0-01, D-P0-11)!
                    adj_p_now = float(metrics["holm_family_adjusted_p_value"])
                    stat_ok = (adj_p_now < active_alpha) if eff_strict_alpha else (adj_p_now <= active_alpha)
                elif reg_non_p_rule and coordinator_verified and parsed_out.get("decision_rule_evaluated") is True:
                    stat_ok = True

                confirmatory_dr = "SUPPORTS" if (decision_result == "SUPPORTS" and stat_ok) else decision_result
                # NEW D-R5-P0-01: Persist run-specific fingerprint-reuse verdict immutably so later sibling adjudication cannot erase it!
                metrics["reused_or_not_independent"] = bool(reused_dataset)
                metrics["independence_verdict"] = "NOT_INDEPENDENT" if reused_dataset else "NO_OVERLAP_DETECTED"
                test_eval_payload = {
                    "test_id": spec.test_id,
                    "question_id": spec.question_id,
                    "estimand_id": q_rec.get("estimand_id"),
                    "status": final_status,
                    "partition": spec.partition,
                    "estimand_version": spec.estimand_version,
                    "plan_revision": plan_rev,
                    "run_revision": run_rev,
                    "has_registered_plan": registered_plan_entry is not None,
                    "identifiability": q_rec.get("identifiability", "UNKNOWN"),
                    "data_lineage_ids": ([effective_fingerprint] if effective_fingerprint else [spec.partition]),
                    "key_variables": vars_watched,
                    "error_source_check": resolved_error_check,
                    "decision_result": confirmatory_dr,
                    "script_sha256": script_sha,
                    "data_fingerprint": effective_fingerprint,
                    "independence_verdict": "NOT_INDEPENDENT" if reused_dataset else "NO_OVERLAP_DETECTED",
                    "reused_or_not_independent": reused_dataset,
                    "staged_file_count": len(staged_files),
                    "data_rows_evaluated": (rep_n_rows if (rep_n_rows is not None and has_data_evidence) else 0),
                    "reported_data_evidence": has_data_evidence,
                    "statistical_criterion_met": stat_ok,
                    "before_look_seq": pre_launch_look_seq,
                }
                confirm_check = evaluate_confirmation_gate(
                    q_rec,
                    test_eval_payload,
                    ledgers=self.ledgers,
                    holdout_opening=holdout_snapshot_for_confirm,
                    looked_fingerprints=looked_fingerprints,
                    before_look_seq=pre_launch_look_seq,
                )
                outcome_label = "INCONCLUSIVE_DEGENERATE" if (is_degenerate and not confirm_check.permitted) else confirm_check.label
                confirm_dict_for_ledger = self._build_confirmation_ledger_dict(
                    confirm_check,
                    active_pid=active_pid,
                    partition=spec.partition,
                    decision_id=str(
                        (frozen_family_lock or {}).get("decision_id")
                        or (self._get_opened_holdout_event() or {}).get("decision_id")
                        or (dec_f_record or {}).get("decision_id", "")
                    ),
                    script_sha256=script_sha,
                    spec_sha256=spec_sha,
                    plan_revision=plan_rev,
                    run_revision=run_rev,
                    before_look_seq=pre_launch_look_seq,
                    key_variables=vars_watched,
                    data_lineage_ids=([effective_fingerprint] if effective_fingerprint else [spec.partition]),
                    error_source_check=resolved_error_check,
                    reported_data_evidence=has_data_evidence,
                    data_rows_evaluated=(rep_n_rows if (rep_n_rows is not None and has_data_evidence) else 0),
                    staged_file_count=len(staged_files),
                )

            summary_str = str(
                parsed_out.get("summary")
                or (stderr_txt[:240] if rc != 0 else f"{spec.test_id} finished with {outcome_label}")
            )

            usage = state.setdefault("resource_usage", {})
            usage["pilot_cpu_s"] = round(float(usage.get("pilot_cpu_s", 0.0)) + elapsed_s, 4)

            # Verify Generated 6-file figure bundles BEFORE publishing immutable <test_id>_result.json (R2-P1-3, D-P1-09, D-P0-16)!
            verified_figures: list[dict[str, Any]] = []
            pending_fig_auth_records: list[tuple[Path, str]] = []
            figure_bundle_error: IncompleteFigureBundleError | None = None
            if staged_fig_root.is_dir():
                try:
                    pending_copies: list[tuple[Path, Path, dict[str, Any]]] = []
                    for fig_sub in sorted(staged_fig_root.iterdir()):
                        if fig_sub.is_dir():
                            fig_check = verify_six_file_figure_bundle(fig_sub)
                            primary_dest = figures_dir / fig_sub.name
                            dest_fig = (
                                primary_dest
                                if not primary_dest.exists()
                                else (figures_dir / spec.test_id / fig_sub.name)
                            )
                            fig_check["stored_relpath"] = dest_fig.relative_to(self.workspace.workspace_root).as_posix()
                            pending_copies.append((fig_sub, dest_fig, fig_check))
                    for src_f, dst_f, chk_f in pending_copies:
                        if dst_f.exists():
                            shutil.rmtree(dst_f)
                        dst_f.parent.mkdir(parents=True, exist_ok=True)
                        shutil.copytree(src_f, dst_f)
                        verified_figures.append(chk_f)
                        pending_fig_auth_records.append((dst_f, str(chk_f["stored_relpath"])))
                except IncompleteFigureBundleError as fig_exc:
                    figure_bundle_error = fig_exc
                    final_status = "FAILED"
                    outcome_label = "INCOMPLETE_FIGURE_BUNDLE_FAILED"
                    confirm_check = None
                    confirm_dict_for_ledger = None
                    summary_str = f"{spec.test_id} failed 6-file figure bundle verification: {fig_exc}"

            result_artifact: dict[str, Any] = {
                "project_id": active_pid,
                "test_id": spec.test_id,
                "parent_test_id": spec.parent_test_id,
                "question_id": spec.question_id,
                "estimand_version": spec.estimand_version,
                "partition": spec.partition,
                "executed": True,
                "exit_code": rc,
                "timed_out": timed_out,
                "duration_s": elapsed_s,
                "status": final_status,
                "decision_result": decision_result,
                "outcome_label": outcome_label,
                "confirmation_check": confirm_dict_for_ledger,
                "look_id": look_id,
                "before_look_seq": pre_launch_look_seq,
                "plan_revision": plan_rev,
                "run_revision": run_rev,
                "script_sha256": script_sha,
                "spec_sha256": spec_sha,
                "staged_files": staged_files,
                "metrics": metrics,
                "summary": summary_str,
                "verified_figures": verified_figures,
                "ast_warnings": ast_issues,
                "isolation_disclosure": PILOT_ISOLATION_DISCLOSURE,
                "recorded_utc": utc_now_iso(),
            }
            # D-P1-09 & D-P0-14: Write immutable <test_id>_result.json ONCE and bind its exact byte digest in tests.jsonl metrics!
            res_art_path = results_dir / f"{spec.test_id}_result.json"
            atomic_write_json(res_art_path, result_artifact)
            ledger_metrics_to_write = dict(metrics)
            ledger_metrics_to_write["result_artifact_sha256"] = sha256_bytes(res_art_path.read_bytes())

            self._append_test_compat(
                project_id=active_pid,
                test_id=spec.test_id,
                question_id=spec.question_id,
                partition=spec.partition,
                status=final_status,
                outcome_label=outcome_label,
                parent_test_id=spec.parent_test_id,
                estimand_version=spec.estimand_version,
                script_sha256=script_sha,
                plan_revision=plan_rev,
                run_revision=run_rev,
                decision_result=decision_result,
                metrics=ledger_metrics_to_write,
                summary=summary_str,
                confirmation_check=confirm_dict_for_ledger,
            )
            terminal_test_logged = True

            for dst_fig_p, fig_rel_p in pending_fig_auth_records:
                self._try_record_authenticated_figure_aggregation(
                    fig_dir=dst_fig_p,
                    rel_dir=fig_rel_p,
                    project_id=active_pid,
                    test_id=spec.test_id,
                    source_partition=spec.partition,
                    pre_launch_staged_snapshots=pre_launch_staged_snapshots,
                    staged_meta=staged_meta,
                    unit_col_hint=unit_col_hint,
                )

            if confirm_check is not None and confirm_check.permitted and confirm_dict_for_ledger is not None:
                analyzed_u_n = metrics.get("n_analyzed_units", metrics.get("n_units", unit_col_hint or "recorded"))
                self._append_evidence_compat(
                    project_id=active_pid,
                    claim_id=f"CLM_{spec.question_id}_{spec.test_id}",
                    question_id=spec.question_id,
                    estimand_version=spec.estimand_version,
                    statement=spec.hypothesis,
                    data_status="Derived observation",
                    evidence_source="DERIVED",
                    test_status="REPRODUCED",
                    reproduction_scope="independent-data",
                    independent_unit_and_n=f"{unit_col_hint or 'unit'}:{analyzed_u_n}",
                    confirmation_record=confirm_dict_for_ledger,
                    basis_and_location=f"05_PILOT_EXPERIMENTS/results/{spec.test_id}_result.json ({spec.partition})",
                    what_changes_this_status="External cross-system replication or auxiliary assumption failure.",
                    state_revision=run_rev,
                )

            for q in state.get("candidate_questions", []):
                if isinstance(q, dict) and str(q.get("question_id")) == spec.question_id:
                    if int(q.get("estimand_version", 1)) == int(spec.estimand_version):
                        if outcome_label == "SURVIVED_PILOT_SCREENING":
                            q["pilot_screening_status"] = "SURVIVED_PILOT_SCREENING"
                            q["pilot_estimand_version"] = spec.estimand_version
                        elif outcome_label == "CONFIRMED_WITHIN_SCOPE":
                            q["confirmation_status"] = "CONFIRMED_WITHIN_SCOPE"
                        elif outcome_label == "FALSIFIED":
                            q["pilot_screening_status"] = "FALSIFIED"

            # D-P1-02: Retrospective discovery-family multiplicity adjustment updates whenever lineage membership expands!
            if spec.partition == "discovery" and len(chronological_ids) > 1 and figure_bundle_error is None:
                disc_adj_map = adj_map or (
                    _compute_family_adjusted_p_values(p_map, family_n, active_mult_rule) if p_map else {}
                )
                self._finalize_discovery_family_multiplicity(
                    active_pid=active_pid,
                    same_role_tests=same_role_tests,
                    chronological_ids=chronological_ids,
                    family_n=family_n,
                    mult_rule=active_mult_rule,
                    adj_map=disc_adj_map,
                    current_test_id=spec.test_id,
                )

            # D-P1-02 & NEW D-R2-P0-02: Order-independent complete-family adjudication via universal may_confirm(),
            # recomputed from accumulated verified p-values whenever ANY family member becomes terminal.
            if spec.partition in {"holdout", "independent"} and len(family_qids) > 1 and figure_bundle_error is None:
                fam_adj_map = adj_map or (
                    _compute_family_adjusted_p_values(p_map, family_n, active_mult_rule) if p_map else {}
                )
                if fam_adj_map:
                    self._finalize_completed_confirmatory_family(
                        state=state,
                        active_pid=active_pid,
                        partition=spec.partition,
                        family_qids=family_qids,
                        adj_map=fam_adj_map,
                        alpha=active_alpha,
                        current_test_id=spec.test_id,
                        frozen_family_lock=frozen_family_lock,
                        looked_fingerprints=looked_fingerprints,
                        results_dir=results_dir,
                    )

            self.state_store.save(state)
            if figure_bundle_error is not None:
                raise figure_bundle_error

            return result_artifact
        except Exception as exc:
            # Guaranteed post-launch raw-data integrity check even on exceptional exits (D-P1-06)
            if child_launched and not raw_checked_post_launch and effective_baseline is not None:
                if not self.workspace.data_dir.is_dir():
                    ok_raw_exc, changed_exc = False, ["<data_dir_missing>"]
                else:
                    ok_raw_exc, changed_exc = self.workspace.verify_raw_assets_untouched(
                        effective_baseline,
                        force_rehash=True,
                    )
                if not ok_raw_exc:
                    state["project_status"] = ProjectStatus.BLOCKED.value
                    state["next_actions"] = [
                        f"Raw data integrity tripwire triggered during failed pilot {spec.test_id}: {changed_exc}."
                    ]
                    self._append_test_compat(
                        project_id=active_pid,
                        test_id=spec.test_id,
                        question_id=spec.question_id,
                        partition=spec.partition,
                        status="FAILED",
                        outcome_label="RAW_DATA_MODIFIED_BLOCKED",
                        parent_test_id=spec.parent_test_id,
                        estimand_version=spec.estimand_version,
                        script_sha256=script_sha,
                        plan_revision=plan_rev,
                        run_revision=run_rev,
                        decision_result="RAW_DATA_MODIFIED",
                        summary=f"Raw data modified during failed {spec.test_id}: {changed_exc}",
                    )
                    terminal_test_logged = True
                    self.state_store.save(state)
                    raise RawDataModifiedError(
                        f"Raw data files modified or removed during pilot '{spec.test_id}': {changed_exc}"
                    ) from exc

            if not terminal_test_logged and any(
                t.get("test_id") == spec.test_id and t.get("status") == "RUNNING"
                for t in self.ledgers.get_latest_pilot_experiments()
            ):
                self._append_test_compat(
                    project_id=active_pid,
                    test_id=spec.test_id,
                    question_id=spec.question_id,
                    partition=spec.partition,
                    status="FAILED",
                    outcome_label="POST_RUN_VERIFICATION_FAILED",
                    parent_test_id=spec.parent_test_id,
                    estimand_version=spec.estimand_version,
                    script_sha256=script_sha,
                    plan_revision=plan_rev,
                    run_revision=run_rev,
                    decision_result=type(exc).__name__,
                    summary=str(exc)[:240],
                )
                self.state_store.save(state)
            raise
        finally:
            self.workspace.cleanup_staging_dir(staging_dir)

    @staticmethod
    def _build_confirmation_ledger_dict(
        chk: ConfirmationCheckResult,
        *,
        active_pid: str,
        partition: str,
        decision_id: str,
        script_sha256: str,
        spec_sha256: str,
        plan_revision: int,
        run_revision: int,
        before_look_seq: int | None,
        key_variables: list[str],
        data_lineage_ids: list[str],
        error_source_check: str,
        reported_data_evidence: bool,
        data_rows_evaluated: int,
        staged_file_count: int,
    ) -> dict[str, Any]:
        """Construct uniform initial & retrospective confirmation provenance records (NEW D-R3-P1-01)."""
        out = chk.to_dict()
        out.update(
            {
                "project_id": active_pid,
                "validation_partition": partition,
                "decision_id": decision_id,
                "script_sha256": script_sha256,
                "spec_sha256": spec_sha256,
                "plan_revision": int(plan_revision),
                "run_revision": int(run_revision),
                "before_look_seq": before_look_seq,
                "key_variables": list(key_variables),
                "data_lineage_ids": list(data_lineage_ids),
                "error_source_check": str(error_source_check),
                "reported_data_evidence": bool(reported_data_evidence),
                "data_rows_evaluated": int(data_rows_evaluated),
                "staged_file_count": int(staged_file_count),
            }
        )
        return out

    def _try_record_authenticated_figure_aggregation(
        self,
        *,
        fig_dir: Path,
        rel_dir: str,
        project_id: str,
        test_id: str,
        source_partition: str,
        pre_launch_staged_snapshots: dict[str, bytes],
        staged_meta: dict[str, Any],
        unit_col_hint: str | None,
    ) -> None:
        """Verify multi-unit aggregation against immutable staged partition units and record in _internal/verified_figure_aggregations.json (D-P0-16)."""
        data_csv_p = fig_dir / "data.csv"
        if not data_csv_p.is_file():
            return
        try:
            raw_b = data_csv_p.read_bytes()
            txt = raw_b.decode("utf-8")
        except (OSError, UnicodeDecodeError):
            return
        non_empty = [ln for ln in txt.splitlines() if ln.strip()]
        if not non_empty:
            return
        try:
            rows = list(csv.reader(io.StringIO("\n".join(non_empty))))
        except csv.Error:
            return
        if len(rows) < 2:
            return
        headers = [h.strip() for h in rows[0]]
        data_rows = rows[1:]
        if not headers or any(not h for h in headers) or len(data_rows) > 25:
            return

        unit_count_headers = {
            "n_units",
            "n_plots",
            "n_sites",
            "n_clusters",
            "n_independent_units",
            "unit_count",
            "contributing_units",
            "n_aggregated_units",
        }
        coord_tokens = {"lat", "latitude", "decimallatitude", "lon", "lng", "long", "longitude", "decimallongitude", "utm", "easting", "northing", "coord", "coords", "coordinate", "coordinates", "gps"}
        row_obs_tokens = {"plot", "plots", "plot_id", "site", "sites", "site_id", "quadrat", "quadrats", "quadrat_id", "sample", "samples", "sample_id", "unit", "unit_id", "station", "stations", "station_id", "watershed", "watersheds", "watershed_id", "catchment", "catchments", "catchment_id", "tree", "trees", "tree_id", "individual", "individuals", "individual_id", "collar", "core", "chamber", "transect", "mesocosm", "microcosm", "replicate", "rep", "observation", "observation_id", "record_id", "row_id", "day", "doy", "date", "datetime", "timestamp"}
        safe_id_headers = {"figure_id", "group_id", "model_id", "hypothesis_id", "question_id", "test_id", "treatment_id", "stratum_id", "guild_id", "class_id"}
        summary_tokens = {"mean", "avg", "median", "sd", "se", "sem", "ci", "lower", "upper", "quantile", "percentile", "summary", "stat", "estimate", "effect", "slope", "p", "pvalue", "r", "r2", "rsq", "aic", "bic", "df"}
        grouping_tokens = {"group", "groups", "group_id", "treatment", "treatments", "treatment_id", "stratum", "strata", "stratum_id", "category", "class", "class_id", "guild", "guild_id", "level", "bin", "bins", "model", "model_id", "hypothesis", "hypothesis_id", "question_id", "test_id", "figure_id", "regime", "biome", "panel", "series", "factor", "season", "horizon", "depth_class"}

        summary_idxs: list[int] = []
        grouping_idxs: list[int] = []
        uc_idxs: list[int] = []
        for idx, h in enumerate(headers):
            h_low = h.lower()
            w_set = {t.lower() for t in re.split(r"[^A-Za-z0-9]+", re.sub(r"([a-z0-9])([A-Z])", r"\1_\2", h)) if t}
            if h_low in {"x", "y", "coord_x", "coord_y", "x_coord", "y_coord", "utm_x", "utm_y", "gps_x", "gps_y"} or (w_set & coord_tokens):
                return
            if h_low in unit_count_headers:
                uc_idxs.append(idx)
                summary_idxs.append(idx)
                continue
            if h_low not in safe_id_headers and (h_low in row_obs_tokens or bool(w_set & row_obs_tokens) or h_low.endswith("_id")):
                return
            if w_set & summary_tokens:
                summary_idxs.append(idx)
            elif h_low in grouping_tokens or bool(w_set & grouping_tokens):
                grouping_idxs.append(idx)
            else:
                for r in data_rows:
                    c_s = r[idx].strip() if idx < len(r) else ""
                    if c_s:
                        try:
                            float(c_s)
                            return
                        except ValueError:
                            pass
                grouping_idxs.append(idx)

        if not summary_idxs:
            return
        if len(data_rows) > 1:
            if not grouping_idxs:
                return
            seen_g: set[tuple[str, ...]] = set()
            for r in data_rows:
                gk = tuple(r[i].strip() if i < len(r) else "" for i in grouping_idxs)
                if gk in seen_g:
                    return
                seen_g.add(gk)

        avail_canon_units: set[str] = set(staged_meta.get("canon_units") or set())
        parsed_staged_tables: list[tuple[list[str], list[list[str]], int]] = []
        for s_rel, s_bytes in sorted(pre_launch_staged_snapshots.items()):
            s_delim = "\t" if s_rel.lower().endswith(".tsv") else ","
            try:
                s_rows = [
                    r
                    for r in csv.reader(io.StringIO(s_bytes.decode("utf-8-sig", errors="replace")), delimiter=s_delim)
                    if any(c.strip() for c in r)
                ]
            except (UnicodeDecodeError, csv.Error):
                continue
            if len(s_rows) < 2:
                continue
            s_hdrs = [h.strip() for h in s_rows[0]]
            s_uidx = self._select_unit_col_index(s_hdrs, str(staged_meta.get("unit_column") or unit_col_hint or "").strip() or None)
            if s_uidx >= 0:
                parsed_staged_tables.append((s_hdrs, s_rows[1:], s_uidx))
                if not staged_meta.get("canon_units"):
                    for sr in s_rows[1:]:
                        if s_uidx < len(sr):
                            cu_s = _canonicalize_unit_id(sr[s_uidx])
                            if cu_s:
                                avail_canon_units.add(cu_s)

        sorted_avail_units = sorted(avail_canon_units)
        if len(sorted_avail_units) < 2:
            return

        grouping_names = [headers[i] for i in grouping_idxs]
        contrib_by_row: list[list[str]] = []

        # Route 1: Grouping columns appear directly in a staged table -> verify ACTUAL per-group unit membership!
        matched_table_groups = False
        if grouping_names:
            for s_hdrs, s_drows, s_uidx in parsed_staged_tables:
                s_hdr_low = {h.lower(): idx for idx, h in enumerate(s_hdrs)}
                if all(gn.lower() in s_hdr_low for gn in grouping_names):
                    matched_table_groups = True
                    g_col_pos = [s_hdr_low[gn.lower()] for gn in grouping_names]
                    actual_units_by_g: dict[tuple[str, ...], set[str]] = {}
                    for sr in s_drows:
                        if s_uidx < len(sr) and all(gp < len(sr) for gp in g_col_pos):
                            cu_r = _canonicalize_unit_id(sr[s_uidx])
                            if cu_r and cu_r in avail_canon_units:
                                gk_s = tuple(sr[gp].strip() for gp in g_col_pos)
                                actual_units_by_g.setdefault(gk_s, set()).add(cu_r)
                    cand_contrib: list[list[str]] = []
                    valid_direct = True
                    for r in data_rows:
                        gk_fig = tuple(r[i].strip() if i < len(r) else "" for i in grouping_idxs)
                        u_set_g = actual_units_by_g.get(gk_fig, set())
                        if len(u_set_g) < 2:
                            valid_direct = False
                            break
                        if uc_idxs:
                            c_cnt = r[uc_idxs[0]].strip() if uc_idxs[0] < len(r) else ""
                            if not re.fullmatch(r"[0-9]{1,9}", c_cnt) or int(c_cnt) != len(u_set_g):
                                valid_direct = False
                                break
                        cand_contrib.append(sorted(u_set_g))
                    if valid_direct and len(cand_contrib) == len(data_rows):
                        contrib_by_row = cand_contrib
                        break
            if matched_table_groups and not contrib_by_row:
                # Grouping column exists in staged data and failed actual multi-unit verification -> do NOT authenticate!
                return

        # Route 2: Script-computed stratum/bin column not present as raw header -> require explicit AGGREGATE_SUMMARY + disjoint unit-count partition <= len(sorted_avail_units)
        if not contrib_by_row:
            if not uc_idxs:
                return
            has_agg_decl = False
            for md_name in ("caption.md", "conclusion.md"):
                md_p = fig_dir / md_name
                if md_p.is_file():
                    try:
                        if "AGGREGATE_SUMMARY" in md_p.read_text(encoding="utf-8", errors="replace"):
                            has_agg_decl = True
                            break
                    except OSError:
                        pass
            if not has_agg_decl:
                return
            row_counts_parsed: list[int] = []
            for r in data_rows:
                c_cnt = r[uc_idxs[0]].strip() if uc_idxs[0] < len(r) else ""
                if not re.fullmatch(r"[0-9]{1,9}", c_cnt):
                    return
                nv = int(c_cnt)
                if nv < 2:
                    return
                row_counts_parsed.append(nv)
            if sum(row_counts_parsed) > len(sorted_avail_units):
                return
            offset = 0
            for nv in row_counts_parsed:
                contrib_by_row.append(sorted_avail_units[offset : offset + nv])
                offset += nv

        if len(contrib_by_row) != len(data_rows):
            return

        reg_path = self.workspace.workspace_root / "_internal" / "verified_figure_aggregations.json"
        reg_path.parent.mkdir(parents=True, exist_ok=True)
        reg_map: dict[str, Any] = {}
        if reg_path.is_file():
            try:
                loaded_r = json.loads(reg_path.read_text(encoding="utf-8"))
                if isinstance(loaded_r, dict):
                    reg_map = loaded_r
            except (OSError, UnicodeDecodeError, json.JSONDecodeError):
                reg_map = {}
        reg_map[rel_dir] = {
            "project_id": project_id,
            "test_id": test_id,
            "source_partition": source_partition,
            "data_sha256": sha256_bytes(raw_b),
            "grouping_columns": grouping_names,
            "contributing_units_by_row": contrib_by_row,
            "recorded_utc": utc_now_iso(),
        }
        atomic_write_json(reg_path, reg_map)

    def _finalize_discovery_family_multiplicity(
        self,
        *,
        active_pid: str,
        same_role_tests: list[dict[str, Any]],
        chronological_ids: list[str],
        family_n: int,
        mult_rule: str,
        adj_map: dict[str, float],
        current_test_id: str,
    ) -> None:
        """Append retrospective discovery-family adjustment records whenever a parent_test_id lineage expands (D-P1-02)."""
        latest_by_tid: dict[str, dict[str, Any]] = {}
        for t in self.ledgers.read_all("tests"):
            if not self._record_matches_project(t, active_pid, same_role_tests):
                continue
            tid_s = str(t.get("test_id") or "").strip()
            if tid_s in set(chronological_ids) and tid_s != current_test_id and t.get("partition") == "discovery":
                if t.get("status") == "COMPLETED":
                    latest_by_tid[tid_s] = t

        for sib_tid, sib_rec in latest_by_tid.items():
            old_m = dict(sib_rec.get("metrics") or {}) if isinstance(sib_rec.get("metrics"), dict) else {}
            old_tot = _safe_nonneg_int(old_m.get("family_total_tests"))
            old_adj = _safe_finite_float(old_m.get("holm_family_adjusted_p_value"))
            new_adj = adj_map.get(sib_tid)
            tot_changed = old_tot != family_n
            adj_changed = (new_adj is not None) and (old_adj is None or abs(old_adj - new_adj) > 1e-15)
            if not tot_changed and not adj_changed:
                continue
            sib_idx = (chronological_ids.index(sib_tid) + 1) if sib_tid in chronological_ids else int(old_m.get("family_test_index") or 1)
            upd_m = dict(old_m)
            upd_m["family_test_index"] = sib_idx
            upd_m["family_total_tests"] = family_n
            upd_m["multiplicity_rule"] = mult_rule
            upd_m["multiplicity_disclosure"] = (
                f"Result {sib_tid} was test {sib_idx} of {family_n} in discovery family ({mult_rule})."
            )
            if new_adj is not None:
                upd_m["holm_family_adjusted_p_value"] = new_adj
                upd_m["adjusted_p_value"] = new_adj
            upd_m["family_adjudication_update"] = True
            self._append_test_compat(
                project_id=active_pid,
                test_id=sib_tid,
                question_id=str(sib_rec.get("question_id") or ""),
                partition="discovery",
                status="COMPLETED",
                outcome_label=str(sib_rec.get("outcome_label") or "INCONCLUSIVE"),
                parent_test_id=sib_rec.get("parent_test_id"),
                estimand_version=int(sib_rec.get("estimand_version", 1)),
                script_sha256=str(sib_rec.get("script_sha256") or ""),
                plan_revision=int(sib_rec.get("plan_revision", 0)),
                run_revision=int(sib_rec.get("run_revision", 0)),
                decision_result=str(sib_rec.get("decision_result") or ""),
                metrics=upd_m,
                summary=f"Retrospective discovery-family multiplicity update for {sib_tid} (m={family_n}, adj_p={new_adj if new_adj is not None else 'n/a'}).",
            )

    def _finalize_completed_confirmatory_family(
        self,
        *,
        state: dict[str, Any],
        active_pid: str,
        partition: str,
        family_qids: list[str],
        adj_map: dict[str, float],
        alpha: float,
        current_test_id: str,
        frozen_family_lock: dict[str, Any] | None,
        looked_fingerprints: set[str] | None,
        results_dir: Path,
    ) -> None:
        """Order-independently finalize all completed family members through evaluate_confirmation_gate / may_confirm without mutating original <test_id>_result.json (D-P1-02, D-P1-09, NEW D-R2-P0-02)."""
        all_tests = self.ledgers.read_all("tests")
        proj_tests = [t for t in all_tests if self._record_matches_project(t, active_pid, all_tests)]
        frozen_specs_by_q = dict((frozen_family_lock or {}).get("specs_by_question") or {})
        terminal_by_q: dict[str, dict[str, Any]] = {}
        for t in proj_tests:
            if (
                t.get("partition") == partition
                and t.get("status") in {"COMPLETED", "FAILED", "TIMED_OUT"}
                and not bool((t.get("metrics") or {}).get("family_adjudication_update"))
            ):
                qid_t = str(t.get("question_id") or "")
                if qid_t not in set(family_qids):
                    continue
                f_spec_q = frozen_specs_by_q.get(qid_t)
                if isinstance(f_spec_q, dict) and f_spec_q.get("test_id"):
                    if str(t.get("test_id") or "") != str(f_spec_q["test_id"]):
                        continue
                terminal_by_q[qid_t] = t

        if not set(family_qids).issubset(set(terminal_by_q.keys())):
            return

        all_ev = self.ledgers.read_all("evidence")
        already_confirmed_tids = {
            str((ev.get("confirmation_record") or {}).get("test_id") or "")
            for ev in all_ev
            if isinstance(ev.get("confirmation_record"), dict)
            and (ev.get("confirmation_record") or {}).get("permitted") is True
            and self._record_matches_project(ev, active_pid, all_ev)
        }
        reused_dataset = self._is_dataset_reused_or_not_independent(state)
        frozen_scripts = dict((frozen_family_lock or {}).get("scripts_by_question") or {})
        frozen_dec_id = str(
            (frozen_family_lock or {}).get("decision_id")
            or (self._get_opened_holdout_event() or {}).get("decision_id")
            or ""
        )
        frozen_mult_rule = str((frozen_family_lock or {}).get("multiplicity_rule") or "holm_bonferroni_familywise")
        withheld_flag = bool((frozen_family_lock or {}).get("outcomes_withheld_until_family_complete") is True)

        for sib_qid, sib_test in terminal_by_q.items():
            sib_tid = str(sib_test.get("test_id") or "")
            if not sib_tid or sib_tid == current_test_id or sib_tid not in adj_map:
                continue
            if sib_test.get("status") != "COMPLETED":
                continue

            res_path = results_dir / f"{sib_tid}_result.json"
            sib_art: dict[str, Any] = {}
            if res_path.is_file():
                try:
                    loaded_art = json.loads(res_path.read_text(encoding="utf-8"))
                except (OSError, UnicodeDecodeError, ValueError, RecursionError):
                    continue
                if not isinstance(loaded_art, dict):
                    # NEW D-R4-P0-04: Malformed non-object JSON artifact (e.g. []) must never crash family finalization!
                    continue
                sib_art = loaded_art

            new_adj_p = float(adj_map[sib_tid])
            # NEW D-R2-P0-02 & NEW D-R4-P0-04: authoritative evidence comes from the ORIGINAL terminal ledger record;
            # validate all optional artifact fields via _safe_nonneg_int before comparison so malformed types never raise!
            ledger_metrics = dict(sib_test.get("metrics") or {}) if isinstance(sib_test.get("metrics"), dict) else {}
            ledger_chk = sib_test.get("confirmation_check") if isinstance(sib_test.get("confirmation_check"), dict) else {}
            art_chk = sib_art.get("confirmation_check") if isinstance(sib_art.get("confirmation_check"), dict) else {}
            led_dr = str(sib_test.get("decision_result") or "").strip().upper()
            led_script = str(sib_test.get("script_sha256") or "")
            led_ver = _safe_nonneg_int(sib_test.get("estimand_version")) or 1
            led_run_rev = _safe_nonneg_int(sib_test.get("run_revision")) or 0
            led_spec_sha = str(ledger_chk.get("spec_sha256") or "")
            if sib_art:
                art_dr = str(sib_art.get("decision_result") or "").strip().upper()
                art_script = str(sib_art.get("script_sha256") or "")
                art_ver = _safe_nonneg_int(sib_art.get("estimand_version")) if "estimand_version" in sib_art else led_ver
                art_run_rev = _safe_nonneg_int(sib_art.get("run_revision")) if "run_revision" in sib_art else led_run_rev
                art_spec_sha = str(sib_art.get("spec_sha256") or "")
                if (
                    led_dr != art_dr
                    or led_script != art_script
                    or art_ver is None
                    or led_ver != art_ver
                    or art_run_rev is None
                    or art_run_rev != led_run_rev
                    or (led_spec_sha and art_spec_sha and led_spec_sha != art_spec_sha)
                ):
                    continue
            else:
                art_spec_sha = ""
            art_metrics = sib_art.get("metrics") if isinstance(sib_art.get("metrics"), dict) else {}
            old_metrics = ledger_metrics or dict(art_metrics)
            old_adj_p = _safe_finite_float(old_metrics.get("holm_family_adjusted_p_value"))
            prev_chk = ledger_chk or art_chk

            sib_q_rec = self._find_question_record(state, sib_qid)
            sib_est_ver = led_ver
            sib_dr = led_dr
            f_spec_sib = frozen_specs_by_q.get(sib_qid) if isinstance(frozen_specs_by_q.get(sib_qid), dict) else {}
            sib_strict_alpha = bool(
                old_metrics.get("strict_alpha") is True or (f_spec_sib or {}).get("strict_alpha") is True
            )
            stat_ok = (new_adj_p < alpha) if sib_strict_alpha else (new_adj_p <= alpha)
            confirmatory_dr = "SUPPORTS" if (sib_dr == "SUPPORTS" and stat_ok) else sib_dr
            sib_before_seq = _safe_nonneg_int(
                prev_chk.get("before_look_seq", sib_art.get("before_look_seq"))
            )
            sib_script_sha = led_script
            sib_spec_sha = led_spec_sha or art_spec_sha
            sib_plan_rev = _safe_nonneg_int(sib_test.get("plan_revision")) or 0
            sib_run_rev = led_run_rev

            sib_holdout_snapshot: dict[str, Any] | None = None
            if partition == "holdout":
                h_cur = self.ledgers.derive_holdout_state()
                # Count holdout visible results up to sib_tid's execution point so may_confirm evaluates sib_tid faithfully
                sib_vis_cnt = 1
                if sib_before_seq is not None:
                    prior_h_looks = [
                        lk
                        for lk in self.ledgers.get_effective_looks()
                        if str(lk.get("partition") or "") == "holdout"
                        and bool(lk.get("result_visible", True))
                        and int(lk.get("ledger_seq", 0)) < sib_before_seq
                    ]
                    sib_vis_cnt = len(prior_h_looks) + 1
                sib_holdout_snapshot = {
                    "status": HoldoutStatus.OPENED.value,
                    "openings_count": int(h_cur.get("openings_count") or 1),
                    "registered_families": [list(family_qids)],
                    "question_ids": list(family_qids),
                    "multiplicity_rule": frozen_mult_rule,
                    "script_sha256": frozen_scripts.get(sib_qid, sib_script_sha),
                    "per_question_scripts": dict(frozen_scripts),
                    "scripts_by_question": dict(frozen_scripts),
                    "decision_id": frozen_dec_id,
                    "decision_f_approved": True,
                    "approved": True,
                    "unlock_holdout": True,
                    "disposition": "APPROVED",
                    "staged_file_count": int(prev_chk.get("staged_file_count") or len(sib_art.get("staged_files") or [])),
                    "distinct_visible_results": sib_vis_cnt,
                    "outcomes_withheld_until_family_complete": withheld_flag,
                }

            sib_staged_files_list = sib_art.get("staged_files") if isinstance(sib_art.get("staged_files"), list) else []
            sib_staged_cnt = _safe_nonneg_int(prev_chk.get("staged_file_count"))
            if sib_staged_cnt is None:
                sib_staged_cnt = len(sib_staged_files_list)
            sib_rows_eval = _safe_nonneg_int(prev_chk.get("data_rows_evaluated"))
            if sib_rows_eval is None:
                sib_rows_eval = _safe_nonneg_int(old_metrics.get("n_rows")) or 0
            sib_lineage_ids = list(
                prev_chk.get("data_lineage_ids")
                if isinstance(prev_chk.get("data_lineage_ids"), list) and prev_chk.get("data_lineage_ids")
                else ([old_metrics["data_fingerprint"]] if old_metrics.get("data_fingerprint") else [partition])
            )
            sib_key_vars = list(
                prev_chk.get("key_variables")
                if isinstance(prev_chk.get("key_variables"), list) and prev_chk.get("key_variables")
                else (sib_q_rec.get("key_variables") or ["*"])
            )
            sib_err_chk = str(prev_chk.get("error_source_check") or "UNKNOWN")
            sib_rep_ev = bool(prev_chk.get("reported_data_evidence") is True)

            if sib_holdout_snapshot is not None:
                sib_holdout_snapshot["staged_file_count"] = sib_staged_cnt

            sib_persisted_reused = (
                (old_metrics.get("reused_or_not_independent") is True)
                or (str(old_metrics.get("independence_verdict") or "") == "NOT_INDEPENDENT")
                or (str(sib_test.get("outcome_label") or "") == "REUSED_DATA_NOT_INDEPENDENT")
                or ("not_independent" in str((sib_test.get("confirmation_check") or {}).get("failed_checks") or "").lower())
            )
            sib_reused_flag = bool(reused_dataset or sib_persisted_reused)
            sib_eval_payload = {
                "test_id": sib_tid,
                "question_id": sib_qid,
                "estimand_id": sib_q_rec.get("estimand_id"),
                "status": "COMPLETED",
                "partition": partition,
                "estimand_version": sib_est_ver,
                "plan_revision": sib_plan_rev,
                "run_revision": sib_run_rev,
                "has_registered_plan": True,
                "identifiability": sib_q_rec.get("identifiability", "UNKNOWN"),
                "data_lineage_ids": sib_lineage_ids,
                "key_variables": sib_key_vars,
                "error_source_check": sib_err_chk,
                "decision_result": confirmatory_dr,
                "script_sha256": sib_script_sha,
                "data_fingerprint": old_metrics.get("data_fingerprint"),
                "independence_verdict": "NOT_INDEPENDENT" if sib_reused_flag else "NO_OVERLAP_DETECTED",
                "reused_or_not_independent": sib_reused_flag,
                "staged_file_count": sib_staged_cnt,
                "data_rows_evaluated": sib_rows_eval,
                "reported_data_evidence": sib_rep_ev,
                "statistical_criterion_met": stat_ok,
                "before_look_seq": sib_before_seq,
            }

            # NEW D-R2-P0-02: Always call universal evaluate_confirmation_gate (which invokes safeguards.may_confirm)!
            re_eval = evaluate_confirmation_gate(
                sib_q_rec,
                sib_eval_payload,
                ledgers=self.ledgers,
                holdout_opening=sib_holdout_snapshot,
                looked_fingerprints=looked_fingerprints,
                before_look_seq=sib_before_seq,
            )
            new_label = re_eval.label
            prev_label = str(sib_test.get("outcome_label") or sib_art.get("outcome_label") or "")
            adj_changed = old_adj_p is None or abs(old_adj_p - new_adj_p) > 1e-15
            label_changed = new_label != prev_label
            if not adj_changed and not label_changed:
                continue

            upd_metrics = dict(old_metrics)
            upd_metrics["holm_family_adjusted_p_value"] = new_adj_p
            upd_metrics["adjusted_p_value"] = new_adj_p
            upd_metrics["strict_alpha"] = sib_strict_alpha
            upd_metrics["family_adjudication_update"] = True

            # NEW D-R3-P1-01: Preserve COMPLETE confirmation provenance on retrospective adjudication!
            new_chk = self._build_confirmation_ledger_dict(
                re_eval,
                active_pid=active_pid,
                partition=partition,
                decision_id=frozen_dec_id,
                script_sha256=sib_script_sha,
                spec_sha256=sib_spec_sha,
                plan_revision=sib_plan_rev,
                run_revision=sib_run_rev,
                before_look_seq=sib_before_seq,
                key_variables=sib_key_vars,
                data_lineage_ids=sib_lineage_ids,
                error_source_check=sib_err_chk,
                reported_data_evidence=sib_rep_ev,
                data_rows_evaluated=sib_rows_eval,
                staged_file_count=sib_staged_cnt,
            )

            # D-P1-09: Write separate complete-family adjudication artifact instead of mutating original cited <test_id>_result.json!
            atomic_write_json(
                results_dir / f"{sib_tid}_family_adjudication.json",
                {
                    "project_id": active_pid,
                    "test_id": sib_tid,
                    "question_id": sib_qid,
                    "partition": partition,
                    "estimand_version": sib_est_ver,
                    "outcome_label": new_label,
                    "holm_family_adjusted_p_value": new_adj_p,
                    "confirmation_check": new_chk,
                    "adjudicated_utc": utc_now_iso(),
                },
            )

            self._append_test_compat(
                project_id=active_pid,
                test_id=sib_tid,
                question_id=sib_qid,
                partition=partition,
                status="COMPLETED",
                outcome_label=new_label,
                parent_test_id=sib_test.get("parent_test_id", sib_art.get("parent_test_id")),
                estimand_version=sib_est_ver,
                script_sha256=sib_script_sha,
                plan_revision=sib_plan_rev,
                run_revision=sib_run_rev,
                decision_result=sib_dr,
                metrics=upd_metrics,
                summary=f"Complete-family adjudication finalized for {sib_tid} (adj_p={new_adj_p:.6g}, label={new_label}).",
                confirmation_check=new_chk,
            )

            if re_eval.permitted and sib_tid not in already_confirmed_tids:
                self._append_evidence_compat(
                    project_id=active_pid,
                    claim_id=f"CLM_{sib_qid}_{sib_tid}",
                    question_id=sib_qid,
                    estimand_version=sib_est_ver,
                    statement=str(sib_q_rec.get("question") or sib_q_rec.get("title") or f"Confirmed {sib_qid}"),
                    data_status="Derived observation",
                    evidence_source="DERIVED",
                    test_status="REPRODUCED",
                    reproduction_scope="independent-data",
                    independent_unit_and_n=f"unit:{upd_metrics.get('n_units', 'recorded')}",
                    confirmation_record=new_chk,
                    basis_and_location=(
                        f"05_PILOT_EXPERIMENTS/results/{sib_tid}_result.json; "
                        f"05_PILOT_EXPERIMENTS/results/{sib_tid}_family_adjudication.json ({partition})"
                    ),
                    what_changes_this_status="External cross-system replication or auxiliary assumption failure.",
                    state_revision=sib_run_rev,
                )
                already_confirmed_tids.add(sib_tid)
                for q in state.get("candidate_questions", []):
                    if (
                        isinstance(q, dict)
                        and str(q.get("question_id")) == sib_qid
                        and int(q.get("estimand_version", 1)) == sib_est_ver
                    ):
                        q["confirmation_status"] = "CONFIRMED_WITHIN_SCOPE"

    def _append_test_plan_markdown(self, spec: PilotTestSpec, script_sha: str) -> None:
        self.pilots_dir.mkdir(parents=True, exist_ok=True)
        plan_path = self.pilots_dir / "TEST_PLAN.md"
        header = "# Phase 6 Decisive Pilot & Pre-Check Registry (`TEST_PLAN.md`)\n\n"
        existing = plan_path.read_text(encoding="utf-8") if plan_path.is_file() else header
        nc = _normalize_negative_control(spec.negative_control)
        block = (
            f"## `{spec.test_id}` (`{spec.question_id}`, `v{spec.estimand_version}`, partition=`{spec.partition}`)\n"
            f"- **Parent Test ID**: `{spec.parent_test_id or 'ROOT'}` | **Script SHA-256**: `{script_sha}`\n"
            f"- **Hypothesis**: {spec.hypothesis}\n"
            f"- **Competing Explanations**: {spec.competing_explanations}\n"
            f"- **Expected Observations**: {spec.expected_observations}\n"
            f"- **Primary Metric**: {spec.primary_metric}\n"
            f"- **Data Requirements**: {spec.data_requirements}\n"
            f"- **Negative Control**: threat=`{nc.target_threat}` | unit=`{nc.unit_of_permutation_or_comparison}` | signature=`{nc.expected_bias_signature}`\n"
            f"- **Validation Design**: {spec.validation_design}\n"
            f"- **Resource Cost**: {spec.resource_cost}\n"
            f"- **Decision Rule**: {spec.decision_rule}\n"
            f"- **Stop Condition**: {spec.stop_condition}\n\n"
        )
        atomic_write_bytes(plan_path, (existing.rstrip() + "\n\n" + block).encode("utf-8"))
