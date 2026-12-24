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
import io
import json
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
    }
)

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
    """Verify a figures/FIGxxx/ directory contains all 6 non-empty reproducible files (D44)."""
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
) -> str:
    """Compute a deterministic SHA-256 over all scientific commitments of a PilotTestSpec (R2-P0-1)."""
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
        "stop_condition": spec.stop_condition,
        "parent_test_id": spec.parent_test_id,
        "partition": spec.partition,
        "estimand_version": int(spec.estimand_version),
        "decision_rule": spec.decision_rule,
        "script_sha256": script_sha256,
        "builtin_binding": dict(builtin_binding or {}),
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

    # Block fine-grain shuffle tokens whenever an independent sampling unit is declared and is not itself row/obs (B-P2-4)
    raw_perm_text = nc.unit_of_permutation_or_comparison.strip()
    cleaned_perm_text = _NEGATED_FINE_GRAIN_RE.sub(" ", raw_perm_text)
    perm_norm = re.sub(r"[^a-z0-9_-]+", "_", cleaned_perm_text.lower()).strip("_")
    perm_words = set(re.findall(r"[a-z0-9]+", perm_norm))
    if independent_unit and independent_unit.strip():
        ind_words = set(re.findall(r"[a-z0-9]+", independent_unit.strip().lower()))
        is_explicitly_fine_unit = ind_words.issubset(FINE_GRAIN_SHUFFLE_TOKENS)
        if not is_explicitly_fine_unit:
            disallowed_fine_tokens = FINE_GRAIN_SHUFFLE_TOKENS - ind_words
            if perm_norm in disallowed_fine_tokens or bool(perm_words & disallowed_fine_tokens):
                raise ValueError(
                    f"Invalid negative_control unit '{nc.unit_of_permutation_or_comparison}': "
                    f"fine-grain/row/observation permutation is pseudoreplicated under independent unit '{independent_unit}'."
                )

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
    posix_abs_path_re = re.compile(r"^/(?:Users|home|etc|var|usr|opt|tmp|private|mnt|volumes|root|srv|data)(?:/|$)", re.IGNORECASE)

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
        for lk in ledgers.read_all("looks")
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
        vis_cnt = int(h_state.get("distinct_visible_results", 0))
        latest_sha = h_state.get("script_sha256")
        test_sha = test_record.get("script_sha256")
        if openings_cnt != 1 or vis_cnt > 1:
            failed.append("holdout_already_opened_or_spent")
        if latest_sha and test_sha and str(latest_sha) != str(test_sha):
            failed.append("holdout_script_sha256_mismatch")

    effective_looks: list[dict[str, Any]] = []
    had_prior_look = False
    for lk in raw_looks:
        lk_part = str(lk.get("partition") or "")
        lk_vis = bool(lk.get("result_visible", lk.get("outcomes_visible", True)))
        lk_rev = int(lk.get("state_revision", 0))
        lk_qids = {str(x) for x in (lk.get("question_ids") or []) if x}
        if (
            partition == "holdout"
            and lk_part == "holdout"
            and lk_vis
            and lk_qids
            and qid not in lk_qids
            and lk_qids.issubset(registered_family_set)
            and plan_rev < lk_rev
        ):
            continue
        lk_copy = dict(lk)
        lk_copy.setdefault("outcomes_visible", lk_vis)
        if not lk_copy.get("test_id") and lk_copy.get("task_id"):
            lk_copy["test_id"] = lk_copy["task_id"]
        effective_looks.append(lk_copy)

        if not lk_vis:
            continue
        if lk_part != partition:
            continue
        if before_look_seq is None and lk_rev >= run_rev:
            continue
        lk_lineages = set(str(x) for x in (lk.get("data_lineage_ids") or []))
        lk_vars = set(str(x) for x in (lk.get("variables") or lk.get("key_variables") or []))
        lin_hit = ("*" in lineage_ids) or ("*" in lk_lineages) or bool(set(lineage_ids) & lk_lineages)
        var_hit = ("*" in key_vars) or ("*" in lk_vars) or bool(set(key_vars) & lk_vars)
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
    sg_res = _sg.may_confirm(
        question=q_for_sg,
        test_run=test_record,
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


def generate_builtin_pilot_script(
    spec: PilotTestSpec,
    *,
    table_name: str | None = None,
    unit_column: str | None = None,
    response_col: str | None = None,
    driver_col: str | None = None,
    target_level: str | None = None,
    seed: int = 20260101,
) -> str:
    """Emit a deterministic pure-stdlib pilot script requiring explicit column/level bindings for SUPPORTS (R2-P0-4)."""
    cfg_json = json.dumps(
        {
            "test_id": spec.test_id,
            "question_id": spec.question_id,
            "partition": spec.partition,
            "primary_metric": spec.primary_metric,
            "table_name": table_name or "",
            "unit_column": unit_column or "",
            "response_col": response_col or "",
            "driver_col": driver_col or "",
            "target_level": target_level or "",
            "seed": int(seed),
        },
        ensure_ascii=False,
    )
    return (
        "#!/usr/bin/env python3\n"
        "from __future__ import annotations\n"
        "import csv, json, math, random, statistics\n"
        "from pathlib import Path\n\n"
        f"CFG = json.loads({cfg_json!r})\n"
        "ID_LIKE_TOKENS = {\n"
        "    'id', 'plot_id', 'site_id', 'block_id', 'unit_id', 'station_id', 'watershed_id',\n"
        "    'catchment_id', 'sample_id', 'row_id', 'record_id', 'rep', 'replicate', 'index',\n"
        "    'year', 'month', 'day', 'doy', 'date', 'timestamp'\n"
        "}\n\n"
        "def _is_id_or_index_col(name: str, u_col: str) -> bool:\n"
        "    low = name.strip().lower()\n"
        "    if low == u_col.strip().lower() or low in ID_LIKE_TOKENS:\n"
        "        return True\n"
        "    return low.endswith('_id') or low.startswith('id_')\n\n"
        "def _resolve_unit_col(headers: list[str], hint: str) -> str:\n"
        "    if hint and hint in headers:\n"
        "        return hint\n"
        "    h_low = hint.strip().lower()\n"
        "    if h_low and ' ' not in h_low:\n"
        "        for col in headers:\n"
        "            cl = col.strip().lower()\n"
        "            if cl == h_low or cl == f'{h_low}_id' or cl.rstrip('s') == h_low.rstrip('s'):\n"
        "                return col\n"
        "    for col in headers:\n"
        "        cl = col.strip().lower()\n"
        "        if cl in {'plot_id', 'site_id', 'block_id', 'watershed_id', 'unit_id', 'station_id'} or cl.endswith('_id'):\n"
        "            return col\n"
        "    return ''\n\n"
        "def _to_float(val: str) -> float | None:\n"
        "    s = val.strip()\n"
        "    if not s or s.lower() in {'na', 'n/a', 'nan', 'null', 'none', '.', '-9999', '-9999.0'}:\n"
        "        return None\n"
        "    try:\n"
        "        v = float(s)\n"
        "        return v if math.isfinite(v) else None\n"
        "    except ValueError:\n"
        "        return None\n\n"
        "def _corr(xs: list[float], ys: list[float]) -> float:\n"
        "    n = len(xs)\n"
        "    if n < 3:\n"
        "        return 0.0\n"
        "    mx = sum(xs) / n\n"
        "    my = sum(ys) / n\n"
        "    num = sum((x - mx) * (y - my) for x, y in zip(xs, ys))\n"
        "    dx = math.sqrt(sum((x - mx) ** 2 for x in xs))\n"
        "    dy = math.sqrt(sum((y - my) ** 2 for y in ys))\n"
        "    return (num / (dx * dy)) if (dx > 1e-12 and dy > 1e-12) else 0.0\n\n"
        "def main() -> None:\n"
        "    tables = sorted(list(Path('.').rglob('*.csv')) + list(Path('.').rglob('*.tsv')))\n"
        "    if not tables:\n"
        "        print(json.dumps({'status': 'COMPLETED', 'decision_result': 'INCONCLUSIVE', 'summary': 'No staged CSV/TSV files found.', 'metrics': {'n_rows': 0}}))\n"
        "        return\n"
        "    if CFG['table_name']:\n"
        "        matches = [t for t in tables if t.name == CFG['table_name'] or t.as_posix() == CFG['table_name']]\n"
        "        if not matches:\n"
        "            print(json.dumps({'status': 'COMPLETED', 'decision_result': 'INCONCLUSIVE', 'summary': 'Declared table_name not found in staged files.', 'metrics': {'n_rows': 0}}))\n"
        "            return\n"
        "        target = matches[0]\n"
        "    elif len(tables) == 1 and CFG['partition'] == 'discovery':\n"
        "        target = tables[0]\n"
        "    else:\n"
        "        print(json.dumps({'status': 'COMPLETED', 'decision_result': 'INCONCLUSIVE', 'summary': 'Explicit table_name required when multiple tables exist or on confirmatory partitions.', 'metrics': {'n_tables': len(tables)}}))\n"
        "        return\n"
        "    delim = '\\t' if target.suffix.lower() == '.tsv' else ','\n"
        "    with target.open('r', encoding='utf-8-sig', errors='replace', newline='') as fh:\n"
        "        rows = [r for r in csv.reader(fh, delimiter=delim) if any(c.strip() for c in r)]\n"
        "    if len(rows) < 6:\n"
        "        print(json.dumps({'status': 'COMPLETED', 'decision_result': 'INCONCLUSIVE', 'summary': 'Insufficient rows in staged partition.', 'metrics': {'n_rows': max(0, len(rows) - 1)}}))\n"
        "        return\n"
        "    headers = [h.strip() for h in rows[0]]\n"
        "    data = rows[1:]\n"
        "    u_col = _resolve_unit_col(headers, CFG['unit_column'])\n"
        "    if not u_col:\n"
        "        print(json.dumps({'status': 'COMPLETED', 'decision_result': 'INCONCLUSIVE', 'summary': 'No explicit independent unit column identified.', 'metrics': {'n_rows': len(data)}}))\n"
        "        return\n"
        "    explicit_binding = bool(CFG['response_col'] and CFG['driver_col'] and CFG['target_level'] in {'within_unit', 'between_unit'})\n"
        "    if CFG['response_col'] and CFG['driver_col']:\n"
        "        if CFG['response_col'] not in headers or CFG['driver_col'] not in headers:\n"
        "            print(json.dumps({'status': 'COMPLETED', 'decision_result': 'INCONCLUSIVE', 'summary': 'Declared driver_col or response_col absent from table headers.', 'metrics': {'n_rows': len(data)}}))\n"
        "            return\n"
        "        y_col, x_col = CFG['response_col'], CFG['driver_col']\n"
        "    else:\n"
        "        print(json.dumps({'status': 'COMPLETED', 'decision_result': 'INCONCLUSIVE', 'summary': 'Explicit driver_col, response_col, and target_level required before claiming directional support.', 'metrics': {'n_rows': len(data), 'file': target.name}}))\n"
        "        return\n"
        "    if y_col == x_col:\n"
        "        print(json.dumps({'status': 'COMPLETED', 'decision_result': 'INCONCLUSIVE', 'summary': 'driver_col and response_col must be distinct.', 'metrics': {'n_rows': len(data)}}))\n"
        "        return\n"
        "    yi, xi, ui = headers.index(y_col), headers.index(x_col), headers.index(u_col)\n"
        "    by_unit: dict[str, list[tuple[float, float]]] = {}\n"
        "    for r in data:\n"
        "        if max(yi, xi, ui) >= len(r):\n"
        "            continue\n"
        "        xv, yv = _to_float(r[xi]), _to_float(r[yi])\n"
        "        uv = r[ui].strip()\n"
        "        if uv and xv is not None and yv is not None:\n"
        "            by_unit.setdefault(uv, []).append((xv, yv))\n"
        "    units = sorted(by_unit.keys())\n"
        "    if len(units) < 5:\n"
        "        print(json.dumps({'status': 'COMPLETED', 'decision_result': 'INCONCLUSIVE', 'summary': f'Insufficient independent units (n_units={len(units)} < 5) for unit-level permutation.', 'metrics': {'n_units': len(units), 'n_rows': len(data)}}))\n"
        "        return\n"
        "    unit_mx = [statistics.mean(p[0] for p in by_unit[u]) for u in units]\n"
        "    unit_my = [statistics.mean(p[1] for p in by_unit[u]) for u in units]\n"
        "    r_between = _corr(unit_mx, unit_my)\n"
        "    centered_units: list[tuple[list[float], list[float]]] = []\n"
        "    wx: list[float] = []\n"
        "    wy: list[float] = []\n"
        "    for u in units:\n"
        "        pts = by_unit[u]\n"
        "        if len(pts) >= 2:\n"
        "            mx_u = statistics.mean(p[0] for p in pts)\n"
        "            my_u = statistics.mean(p[1] for p in pts)\n"
        "            cx = [p[0] - mx_u for p in pts]\n"
        "            cy = [p[1] - my_u for p in pts]\n"
        "            if any(abs(v) > 1e-12 for v in cx) and any(abs(v) > 1e-12 for v in cy):\n"
        "                centered_units.append((cx, cy))\n"
        "                wx.extend(cx)\n"
        "                wy.extend(cy)\n"
        "    t_level = CFG['target_level'] or 'within_unit'\n"
        "    rng = random.Random(CFG['seed'])\n"
        "    n_perm = 199\n"
        "    exceed = 0\n"
        "    if t_level == 'within_unit':\n"
        "        if len(centered_units) < 5 or len(wx) < 10:\n"
        "            print(json.dumps({'status': 'COMPLETED', 'decision_result': 'INCONCLUSIVE', 'summary': 'Insufficient repeated within-unit variation for within_unit target_level; refusing silent fallback to between_unit.', 'metrics': {'n_units': len(units), 'n_within_units': len(centered_units), 'n_rows': len(data)}}))\n"
        "            return\n"
        "        r_within = _corr(wx, wy)\n"
        "        obs_stat = r_within\n"
        "        stat_mode = 'within_unit_whole_cluster_sign_flip'\n"
        "        for _ in range(n_perm):\n"
        "            null_wy: list[float] = []\n"
        "            for _, cy in centered_units:\n"
        "                flip = -1.0 if rng.random() < 0.5 else 1.0\n"
        "                null_wy.extend(flip * v for v in cy)\n"
        "            null_stat = _corr(wx, null_wy)\n"
        "            if abs(null_stat) >= abs(obs_stat) - 1e-12:\n"
        "                exceed += 1\n"
        "    else:\n"
        "        r_within = _corr(wx, wy) if len(wx) >= 4 else 0.0\n"
        "        obs_stat = r_between\n"
        "        stat_mode = 'between_unit_mean_permutation'\n"
        "        for _ in range(n_perm):\n"
        "            perm_my = list(unit_my)\n"
        "            rng.shuffle(perm_my)\n"
        "            null_stat = _corr(unit_mx, perm_my)\n"
        "            if abs(null_stat) >= abs(obs_stat) - 1e-12:\n"
        "                exceed += 1\n"
        "    p_perm = (exceed + 1.0) / (n_perm + 1.0)\n"
        "    if not explicit_binding:\n"
        "        decision = 'INCONCLUSIVE'\n"
        "    else:\n"
        "        decision = 'SUPPORTS' if (abs(obs_stat) >= 0.25 and p_perm <= 0.05) else ('NULL' if abs(obs_stat) < 0.15 else 'INCONCLUSIVE')\n"
        "    out = {\n"
        "        'status': 'COMPLETED',\n"
        "        'decision_result': decision,\n"
        "        'p_value': round(p_perm, 4),\n"
        "        'metrics': {\n"
        "            'file': target.name,\n"
        "            'unit_column': u_col,\n"
        "            'driver_column': x_col,\n"
        "            'response_column': y_col,\n"
        "            'target_level': t_level,\n"
        "            'n_rows': len(data),\n"
        "            'n_units': len(units),\n"
        "            'statistic_mode': stat_mode,\n"
        "            'r_between_units': round(r_between, 4),\n"
        "            'r_within_units': round(r_within, 4),\n"
        "            'unit_permutation_p': round(p_perm, 4),\n"
        "        },\n"
        "        'summary': f'Decomposition on {target.name} ({stat_mode}): n_units={len(units)}, r_between={r_between:.3f}, r_within={r_within:.3f}, p_perm={p_perm:.4f}',\n"
        "    }\n"
        "    print(json.dumps(out))\n\n"
        "if __name__ == '__main__':\n"
        "    main()\n"
    )


def _compute_holm_step_down(p_by_test_id: dict[str, float], total_family_size: int) -> dict[str, float]:
    """Compute step-down Holm-Bonferroni adjusted p-values across a same-partition test family (B-P2-1, R2-P1-4)."""
    if not p_by_test_id:
        return {}
    m = max(len(p_by_test_id), int(total_family_size))
    ordered = sorted(p_by_test_id.items(), key=lambda kv: (float(kv[1]), kv[0]))
    adjusted: dict[str, float] = {}
    running_max = 0.0
    for rank_idx, (tid, raw_p) in enumerate(ordered):
        mult = max(1, m - rank_idx)
        val = min(1.0, max(0.0, float(raw_p)) * mult)
        running_max = max(running_max, val)
        adjusted[tid] = round(running_max, 6)
    return adjusted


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

    def _has_script_execution_consent(self, state: dict[str, Any], explicit_consent: bool | None) -> bool:
        if explicit_consent is not None:
            return explicit_consent is True
        cfg_path = self.workspace.workspace_root / "00_PROJECT" / "PROJECT_CONFIG.json"
        if cfg_path.is_file():
            try:
                cfg = json.loads(cfg_path.read_text(encoding="utf-8"))
                if "pi_pilot_script_consent" in cfg:
                    return cfg["pi_pilot_script_consent"] is True
                if "allow_pilot_execution" in cfg:
                    return cfg["allow_pilot_execution"] is True
            except (OSError, json.JSONDecodeError):
                pass
        return False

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

    @staticmethod
    def _extract_builtin_binding(raw_dict: dict[str, Any], default_unit_col: str | None) -> dict[str, str]:
        return {
            "table_name": str(raw_dict.get("table_name") or "").strip(),
            "unit_column": str(raw_dict.get("unit_column") or default_unit_col or "").strip(),
            "driver_col": str(raw_dict.get("driver_col") or "").strip(),
            "response_col": str(raw_dict.get("response_col") or "").strip(),
            "target_level": str(raw_dict.get("target_level") or "").strip(),
        }

    def _verify_authorized_decision_f(self, question_id: str, *, require_holdout_open: bool) -> dict[str, Any]:
        grant = "HOLDOUT_OPEN" if require_holdout_open else "DESIGN_FREEZE"
        dec = PIGovernance.check_authorization(
            self.ledgers,
            category=DecisionCategory.DECISION_F,
            required_grant=grant,
            target_id=question_id,
        )
        if dec is None:
            raise HoldoutViolationError(
                f"Cannot execute confirmatory partition for '{question_id}' without an approved PI Decision F "
                f"granting '{grant}'."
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

    def _stage_holdout_partition_files(self, staging_dir: Path) -> tuple[list[str], int]:
        """Stage ALL split holdout tables (CSV/TSV/XLSX + join_key_map); fail if any split table is missing (R2-P1-13)."""
        sealed_path = self.workspace.workspace_root / "_internal" / "partitions" / "holdout_sealed.json"
        if not sealed_path.is_file():
            raise HoldoutViolationError("No sealed holdout partition file exists in workspace.")
        sealed = json.loads(sealed_path.read_text(encoding="utf-8"))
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

        if relpath_map:
            candidate_pairs = [(str(raw_rel), str(out_rel)) for raw_rel, out_rel in sorted(relpath_map.items())]
        else:
            candidate_pairs = [
                (
                    rf.relative_to(self.workspace.data_dir).as_posix(),
                    (
                        rf.relative_to(self.workspace.data_dir).with_suffix(".csv").as_posix()
                        if rf.suffix.lower() == ".xlsx"
                        else rf.relative_to(self.workspace.data_dir).as_posix()
                    ),
                )
                for rf in self.workspace.iter_raw_files()
                if rf.suffix.lower() in {".csv", ".tsv", ".xlsx"}
            ]

        staged: list[str] = []
        total_kept_rows = 0
        for raw_rel, out_rel in candidate_pairs:
            raw_file = self.workspace.data_dir / raw_rel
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
            matched_idx = next(
                (i for i, h in enumerate(headers) if h.strip().casefold() == target_key),
                -1,
            )
            if matched_idx < 0:
                if relpath_map:
                    raise HoldoutViolationError(
                        f"Split table '{raw_rel}' no longer contains join key '{target_key}'; refusing holdout open."
                    )
                continue

            buf = io.StringIO()
            writer = csv.writer(buf, delimiter=delim, lineterminator="\n")
            writer.writerow(headers)
            kept = 0
            for r in data_rows:
                val = r[matched_idx].strip() if matched_idx < len(r) else ""
                if _canonicalize_unit_id(val) in canon_hold:
                    writer.writerow(r)
                    kept += 1
            if kept == 0 and relpath_map:
                raise HoldoutViolationError(
                    f"Split table '{raw_rel}' yielded 0 holdout rows; refusing to open partial holdout partition."
                )
            if kept > 0:
                dst = staging_dir / out_rel
                dst.parent.mkdir(parents=True, exist_ok=True)
                dst.write_text(buf.getvalue(), encoding="utf-8")
                staged.append(out_rel)
                total_kept_rows += kept
        return staged, total_kept_rows

    def _collect_project_hashes_and_rows(self, state: dict[str, Any]) -> tuple[set[str], set[str]]:
        """Collect known raw/discovery/prior-independent file hashes and row content digests (R2-P0-3)."""
        known_file_hashes: set[str] = set()
        known_row_hashes: set[str] = set()

        for dv in state.get("data_versions") or []:
            if isinstance(dv, dict) and isinstance(dv.get("files"), dict):
                for fmeta in dv["files"].values():
                    if isinstance(fmeta, dict) and fmeta.get("sha256"):
                        known_file_hashes.add(str(fmeta["sha256"]))

        for t in self.ledgers.read_all("tests"):
            if t.get("partition") == "independent":
                m = t.get("metrics") if isinstance(t.get("metrics"), dict) else {}
                fp_prev = str(m.get("data_fingerprint") or t.get("data_fingerprint") or "").strip()
                if fp_prev:
                    known_file_hashes.add(fp_prev)

        roots_to_scan = [self.workspace.data_dir]
        part_dir = self.workspace.workspace_root / "_internal" / "partitions" / "discovery"
        if part_dir.is_dir():
            roots_to_scan.append(part_dir)

        for rdir in roots_to_scan:
            if not rdir.is_dir():
                continue
            for rf in rdir.rglob("*"):
                if not rf.is_file() or rf.suffix.lower() not in {".csv", ".tsv"}:
                    continue
                if self.workspace.workspace_root in rf.parents and part_dir not in rf.parents:
                    continue
                try:
                    rb = rf.read_bytes()
                    known_file_hashes.add(sha256_bytes(rb))
                    text, _ = self.workspace._decode_csv_text(rb)
                    delim = self.workspace._sniff_delimiter(text, rf.suffix)
                    rows = [r for r in csv.reader(io.StringIO(text), delimiter=delim) if any(c.strip() for c in r)]
                    for row in rows[1:250]:
                        norm_row = "|".join(c.strip().lower() for c in row)
                        if norm_row:
                            known_row_hashes.add(sha256_text(norm_row))
                except (OSError, ValueError):
                    continue
        return known_file_hashes, known_row_hashes

    def _stage_independent_dataset_files(
        self,
        staging_dir: Path,
        independent_data_dir: Path | None,
        state: dict[str, Any],
    ) -> tuple[list[str], str, int]:
        """Stage and verify a genuinely unseen external independent dataset against raw/discovery overlap (R2-P0-3)."""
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

        known_file_hashes, known_row_hashes = self._collect_project_hashes_and_rows(state)

        staged: list[str] = []
        hash_parts: list[str] = []
        total_data_rows = 0
        ext_row_hashes: list[str] = []

        for fpath in sorted(ext_root.rglob("*")):
            if not fpath.is_file() or fpath.suffix.lower() not in {".csv", ".tsv"}:
                continue
            raw_b = fpath.read_bytes()
            f_sha = sha256_bytes(raw_b)
            if f_sha in known_file_hashes:
                raise HoldoutViolationError(
                    f"External file '{fpath.name}' matches an existing raw or discovery file SHA-256; "
                    "copied project data cannot be confirmed as an independent dataset."
                )
            text, _ = self.workspace._decode_csv_text(raw_b)
            delim = self.workspace._sniff_delimiter(text, fpath.suffix)
            rows = [r for r in csv.reader(io.StringIO(text), delimiter=delim) if any(c.strip() for c in r)]
            if len(rows) < 2:
                continue
            for row in rows[1:250]:
                norm_row = "|".join(c.strip().lower() for c in row)
                if norm_row:
                    ext_row_hashes.append(sha256_text(norm_row))

            rel = fpath.relative_to(ext_root)
            dst = staging_dir / rel
            dst.parent.mkdir(parents=True, exist_ok=True)
            dst.write_bytes(raw_b)
            staged.append(rel.as_posix())
            total_data_rows += len(rows) - 1
            hash_parts.append(f"{rel.as_posix()}:{f_sha}")

        if not staged or total_data_rows < 1:
            raise HoldoutViolationError(
                "independent_data_dir contains zero non-empty CSV/TSV data tables; refusing zero-data confirmation."
            )

        if ext_row_hashes and known_row_hashes:
            overlap_cnt = sum(1 for rh in ext_row_hashes if rh in known_row_hashes)
            if overlap_cnt / len(ext_row_hashes) >= 0.25:
                raise HoldoutViolationError(
                    "independent_data_dir shares >=25% identical data rows with discovery/raw tables; "
                    "re-exported or copied data cannot pass independent confirmation."
                )

        combined_fp = sha256_text("|".join(hash_parts))
        if combined_fp in known_file_hashes:
            raise HoldoutViolationError(
                "This independent_data_dir fingerprint was already inspected in an earlier run."
            )
        return staged, combined_fp, total_data_rows

    def register_pilot_plan(
        self,
        state: dict[str, Any],
        spec_input: PilotTestSpec | dict[str, Any],
        *,
        script_source: str | None = None,
        independent_unit: str | None = None,
        allow_holdout_after_decision_f: bool = False,
        multiplicity_rule: str = "holm_bonferroni",
    ) -> dict[str, Any]:
        """Freeze and hash-lock a PilotTestSpec + full spec SHA + script SHA BEFORE Decision F / execution (R2-P0-1)."""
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
        q_est_ver = int(q_rec.get("estimand_version", 1))
        if int(spec.estimand_version) != q_est_ver:
            raise ValueError(
                f"PilotTestSpec estimand_version={spec.estimand_version} mismatches question '{spec.question_id}' "
                f"estimand_version={q_est_ver} (R2-P1-5)."
            )

        if spec.partition == "holdout":
            cur_hold = self.ledgers.derive_holdout_state()
            if cur_hold["status"] in {HoldoutStatus.OPENED.value, HoldoutStatus.SPENT.value}:
                raise HoldoutViolationError(
                    f"Cannot register a new holdout plan after holdout is already '{cur_hold['status']}' (R2-P0-1)."
                )

        for existing in self.ledgers.read_all("tests"):
            if str(existing.get("test_id")) == spec.test_id and existing.get("status") != "REGISTERED_PLAN":
                raise OrchestrationError(f"Cannot register plan for already-executed test_id '{spec.test_id}'.")

        binding = self._extract_builtin_binding(raw_dict, unit_col_hint)
        using_custom_script = bool(script_source is not None and script_source.strip())
        if not using_custom_script and spec.partition in {"holdout", "independent"}:
            missing_bind = [
                k
                for k in ("table_name", "unit_column", "driver_col", "response_col", "target_level")
                if not binding.get(k)
            ]
            if missing_bind or binding["target_level"] not in {"within_unit", "between_unit"}:
                raise HoldoutViolationError(
                    f"Built-in confirmatory script on '{spec.partition}' requires explicit pre-registered "
                    f"table_name, unit_column, driver_col, response_col, and target_level (missing: {missing_bind}) (R2-P0-4)."
                )

        code_text = (
            script_source
            if using_custom_script
            else generate_builtin_pilot_script(
                spec,
                table_name=binding["table_name"] or None,
                unit_column=binding["unit_column"] or None,
                response_col=binding["response_col"] or None,
                driver_col=binding["driver_col"] or None,
                target_level=binding["target_level"] or None,
            )
        )
        assert code_text is not None
        script_sha = sha256_text(code_text)
        spec.script_sha256 = script_sha
        spec_sha = _compute_canonical_spec_sha256(
            spec,
            script_sha256=script_sha,
        )

        ast_ok, ast_issues = scan_pilot_script_ast(code_text)
        if not ast_ok:
            raise OrchestrationError(
                f"Pilot script '{spec.test_id}' blocked by static AST safety screen: {ast_issues}"
            )

        scripts_dir = self.pilots_dir / "scripts"
        plans_dir = self.pilots_dir / "plans"
        scripts_dir.mkdir(parents=True, exist_ok=True)
        plans_dir.mkdir(parents=True, exist_ok=True)
        atomic_write_bytes(scripts_dir / f"{spec.test_id}.py", code_text.encode("utf-8"))

        saved_plan_obj = spec.to_dict()
        saved_plan_obj.update(binding)
        saved_plan_obj["non_p_value_rule"] = bool(raw_dict.get("non_p_value_rule") is True)
        saved_plan_obj["spec_sha256"] = spec_sha
        saved_plan_obj["using_custom_script"] = using_custom_script
        atomic_write_json(plans_dir / f"{spec.test_id}_plan.json", saved_plan_obj)
        self._append_test_plan_markdown(spec, script_sha)

        plan_rev = int((state.get("execution_disclosure") or {}).get("state_revision", 0))
        self.ledgers.append_test(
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
                "multiplicity_rule": multiplicity_rule,
                "spec_sha256": spec_sha,
                "non_p_value_rule": bool(raw_dict.get("non_p_value_rule") is True),
                "using_custom_script": using_custom_script,
                "builtin_binding": ({} if using_custom_script else binding),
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
            "multiplicity_rule": multiplicity_rule,
        }

    def load_registered_plan(
        self,
        *,
        partition: str,
        test_id: str | None = None,
        question_id: str | None = None,
    ) -> tuple[dict[str, Any], str]:
        """Load a pre-registered plan dict and its locked script text from disk/ledger (R2-P1-1)."""
        candidates = [
            t
            for t in self.ledgers.read_all("tests")
            if t.get("status") == "REGISTERED_PLAN"
            and str(t.get("partition")) == partition
            and (not test_id or str(t.get("test_id")) == test_id)
            and (not question_id or str(t.get("question_id")) == question_id)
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

        # Enforce estimand_version parity BEFORE staging or opening holdout (R2-P1-5)
        q_est_ver = int(q_rec.get("estimand_version", 1))
        if int(spec.estimand_version) != q_est_ver:
            raise HoldoutViolationError(
                f"Test '{spec.test_id}' estimand_version={spec.estimand_version} mismatches question "
                f"'{spec.question_id}' estimand_version={q_est_ver}; re-register for current estimand_version."
            )

        binding = self._extract_builtin_binding(raw_dict_input, unit_col_hint)
        using_custom_script = bool(script_source is not None and script_source.strip())
        if not using_custom_script and spec.partition in {"holdout", "independent"}:
            missing_bind = [
                k
                for k in ("table_name", "unit_column", "driver_col", "response_col", "target_level")
                if not binding.get(k)
            ]
            if missing_bind or binding["target_level"] not in {"within_unit", "between_unit"}:
                raise HoldoutViolationError(
                    f"Built-in confirmatory script on '{spec.partition}' requires pre-registered "
                    f"table_name, unit_column, driver_col, response_col, and target_level (missing: {missing_bind})."
                )

        code_text = (
            script_source
            if using_custom_script
            else generate_builtin_pilot_script(
                spec,
                table_name=binding["table_name"] or None,
                unit_column=binding["unit_column"] or None,
                response_col=binding["response_col"] or None,
                driver_col=binding["driver_col"] or None,
                target_level=binding["target_level"] or None,
            )
        )
        assert code_text is not None
        script_sha = sha256_text(code_text)
        spec.script_sha256 = script_sha
        spec_sha = _compute_canonical_spec_sha256(
            spec,
            script_sha256=script_sha,
        )

        ast_ok, ast_issues = scan_pilot_script_ast(code_text)
        if not ast_ok:
            raise OrchestrationError(
                f"Pilot script '{spec.test_id}' blocked by static AST safety screen: {ast_issues}"
            )

        all_prior_tests = self.ledgers.read_all("tests")
        prior_for_tid = [t for t in all_prior_tests if str(t.get("test_id")) == spec.test_id]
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
        executed_for_tid = [
            t for t in prior_for_tid if t.get("status") in {"COMPLETED", "FAILED", "TIMED_OUT", "RUNNING"}
        ]
        if executed_for_tid:
            vis_by_q, _ = self._per_question_holdout_history()
            is_valid_holdout_crash_rerun = (
                spec.partition == "holdout"
                and vis_by_q.get(spec.question_id, 0) == 0
                and all(t.get("script_sha256") == script_sha for t in executed_for_tid)
            )
            if not is_valid_holdout_crash_rerun:
                if spec.partition == "holdout" and (
                    self.ledgers.derive_holdout_state().get("status") == HoldoutStatus.SPENT.value
                    or vis_by_q.get(spec.question_id, 0) > 0
                ):
                    raise HoldoutViolationError(
                        "Holdout partition is already SPENT; second holdout analysis is forbidden (D37/INV-06)."
                    )
                raise OrchestrationError(
                    f"Duplicate test_id '{spec.test_id}' rejected: already executed in tests.jsonl; "
                    "allocate a new variant test_id with parent_test_id instead."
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

        scripts_dir = self.pilots_dir / "scripts"
        results_dir = self.pilots_dir / "results"
        figures_dir = self.pilots_dir / "figures"
        scripts_dir.mkdir(parents=True, exist_ok=True)
        results_dir.mkdir(parents=True, exist_ok=True)

        saved_script_path = scripts_dir / f"{spec.test_id}.py"
        atomic_write_bytes(saved_script_path, code_text.encode("utf-8"))
        if registered_plan_entry is None and spec.partition == "discovery":
            self._append_test_plan_markdown(spec, script_sha)

        cur_state_rev = int((state.get("execution_disclosure") or {}).get("state_revision", 0))
        has_consent = self._has_script_execution_consent(state, resolved_consent)

        if not has_consent:
            self.ledgers.append_test(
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

        # Mandatory pre-Decision-F REGISTERED_PLAN for ALL confirmatory partitions (R2-P0-1)
        dec_f_record: dict[str, Any] | None = None
        family_qids: list[str] = [spec.question_id]
        reg_holdout_scripts: dict[str, str] = {}
        reg_non_p_rule = False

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

            dec_f_record = self._verify_authorized_decision_f(
                spec.question_id,
                require_holdout_open=(spec.partition == "holdout"),
            )
            dec_f_rev = int(dec_f_record.get("state_revision", 0))
            if plan_rev > dec_f_rev or not (plan_rev < run_rev):
                raise HoldoutViolationError(
                    f"Confirmatory plan '{spec.test_id}' (plan_rev={plan_rev}) must be frozen BEFORE Decision F "
                    f"(dec_f_rev={dec_f_rev}) and before execution (run_rev={run_rev}) (R2-P0-1)."
                )

            family_qids = [
                str(x)
                for x in (dec_f_record.get("scope_ids") or dec_f_record.get("question_ids") or [spec.question_id])
                if str(x).strip()
            ]
            if spec.partition == "holdout":
                snap_scripts = dec_f_record.get("registered_holdout_scripts")
                snap_specs = dec_f_record.get("registered_holdout_specs")
                if isinstance(snap_scripts, dict):
                    reg_holdout_scripts.update({str(k): str(v) for k, v in snap_scripts.items() if k and v})
                if spec.question_id not in reg_holdout_scripts:
                    raise HoldoutViolationError(
                        f"Decision F did not lock a pre-registered holdout script for '{spec.question_id}'; "
                        "register the holdout plan BEFORE settling Decision F."
                    )
                if reg_holdout_scripts[spec.question_id] != script_sha:
                    raise HoldoutViolationError(
                        f"Holdout script SHA-256 mismatch against Decision F locked script for '{spec.question_id}'."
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

        if spec.partition == "holdout":
            resolved_error_check = error_source_check if error_source_check is not None else "PASS"
        elif spec.partition == "independent":
            dec_f_attested_ind = bool(
                (dec_f_record or {}).get("error_source_independent_attested") is True
                or "INDEPENDENT_DATA_CONFIRM" in ((dec_f_record or {}).get("authorizes") or [])
            )
            resolved_error_check = (
                "PASS"
                if (dec_f_attested_ind and (error_source_check is None or error_source_check.upper() == "PASS"))
                else "UNVERIFIED_PI_DECISION_F_ATTESTATION_REQUIRED"
            )
        else:
            resolved_error_check = error_source_check or "PASS"

        vars_watched = list(key_variables or q_rec.get("key_variables") or ["*"])
        holdout_snapshot_for_confirm: dict[str, Any] | None = None
        effective_fingerprint = data_fingerprint
        staged_files: list[str] = []
        staged_data_rows = 0

        staging_dir = self.workspace.create_external_staging_dir(prefix="eco_pilot_")
        terminal_test_logged = False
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
                    active_fam = set(open_fams[-1]) if open_fams else set(family_qids)
                    if spec.question_id not in active_fam:
                        raise HoldoutViolationError(
                            f"Question '{spec.question_id}' is not in the opened holdout family {sorted(active_fam)}."
                        )
                    if vis_by_q.get(spec.question_id, 0) > 0:
                        raise HoldoutViolationError(
                            f"Holdout result for '{spec.question_id}' was already observed; re-running is forbidden."
                        )
                    # Enforce ONLY scripts_by_question stored in OPEN_HOLDOUT event (R2-P0-1)
                    open_scripts_map = cur_hold.get("scripts_by_question") or sha_by_q
                    expected_sha = str(open_scripts_map.get(spec.question_id) or "")
                    if not expected_sha or expected_sha != script_sha:
                        raise HoldoutViolationError(
                            f"Holdout was opened with a different locked script for '{spec.question_id}' (D37/R2-P0-1)."
                        )
                else:
                    missing_reg = [fq for fq in family_qids if fq not in reg_holdout_scripts]
                    if missing_reg:
                        raise HoldoutViolationError(
                            f"Holdout family {family_qids} requires pre-registered script SHA-256 locked in Decision F "
                            f"for every member before opening holdout; missing {missing_reg}."
                        )

                staged_files, staged_data_rows = self._stage_holdout_partition_files(staging_dir)
                if not staged_files or staged_data_rows < 1:
                    raise HoldoutViolationError(
                        "Holdout partition staged 0 non-empty data tables; refusing to open holdout on empty data."
                    )

                if cur_hold["status"] not in {HoldoutStatus.OPENED.value, HoldoutStatus.SPENT.value}:
                    self.ledgers.append_holdout_event(
                        action="OPEN_HOLDOUT",
                        status=HoldoutStatus.OPENED.value,
                        question_ids=family_qids,
                        script_sha256=script_sha,
                        scripts_by_question=dict(reg_holdout_scripts),
                        decision_id=str((dec_f_record or {}).get("decision_id", "")),
                        distinct_visible_results=0,
                        note=f"Pre-execution holdout opening for {spec.test_id} (family={family_qids})",
                        state_revision=run_rev,
                    )
            else:
                ind_dir = Path(independent_data_dir) if independent_data_dir else None
                staged_files, computed_fp, staged_data_rows = self._stage_independent_dataset_files(
                    staging_dir,
                    ind_dir,
                    state,
                )
                if effective_fingerprint and effective_fingerprint != computed_fp:
                    raise HoldoutViolationError(
                        "Supplied data_fingerprint does not match staged independent_data_dir SHA-256."
                    )
                effective_fingerprint = computed_fp

            pre_look_id = self.ledgers.append_look(
                kind="PILOT_PRE_LAUNCH" if spec.partition == "discovery" else "CONFIRMATORY_PRE_LAUNCH",
                partition=spec.partition,
                variables=vars_watched,
                data_lineage_ids=([effective_fingerprint] if effective_fingerprint else [spec.partition]),
                question_ids=[spec.question_id],
                task_id=spec.test_id,
                result_visible=False,
                actor="pilot_runner",
                summary=f"Pre-launch attempt of {spec.test_id} on partition '{spec.partition}' (no output visible yet).",
                state_revision=run_rev,
            )
            look_records_before = self.ledgers.read_all("looks")
            pre_launch_look_seq = int(look_records_before[-1]["ledger_seq"]) if look_records_before else 1

            self.ledgers.append_test(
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

            # Count ANY stdout, stderr, or figure output (including on timeout or exit!=0) as visible! (R2-P1-2)
            visible_output_produced = bool(stdout_txt or stderr_txt or has_staged_figures)
            look_id = pre_look_id
            if visible_output_produced:
                look_id = self.ledgers.append_look(
                    kind="PILOT_SCREENING" if spec.partition == "discovery" else "CONFIRMATORY_RUN",
                    partition=spec.partition,
                    variables=vars_watched,
                    data_lineage_ids=([effective_fingerprint] if effective_fingerprint else [spec.partition]),
                    question_ids=[spec.question_id],
                    task_id=spec.test_id,
                    result_visible=True,
                    actor="pilot_runner",
                    summary=f"Visible output produced by {spec.test_id} on partition '{spec.partition}' (rc={rc}, timed_out={timed_out}).",
                    state_revision=run_rev,
                )

            if spec.partition == "holdout" and visible_output_produced:
                pre_spend = self.ledgers.derive_holdout_state()
                vis_by_q_now, _ = self._per_question_holdout_history()
                q_vis_after = vis_by_q_now.get(spec.question_id, 0) + 1
                completed_qs = {q for q, cnt in vis_by_q_now.items() if cnt > 0} | {spec.question_id}
                all_family_done = set(family_qids).issubset(completed_qs)

                holdout_snapshot_for_confirm = dict(pre_spend)
                holdout_snapshot_for_confirm["status"] = HoldoutStatus.OPENED.value
                holdout_snapshot_for_confirm["question_ids"] = list(family_qids)
                holdout_snapshot_for_confirm["script_sha256"] = reg_holdout_scripts.get(spec.question_id, script_sha)
                holdout_snapshot_for_confirm["per_question_scripts"] = dict(reg_holdout_scripts)
                holdout_snapshot_for_confirm["scripts_by_question"] = dict(reg_holdout_scripts)
                holdout_snapshot_for_confirm["decision_id"] = str((dec_f_record or {}).get("decision_id", ""))
                holdout_snapshot_for_confirm["decision_f_approved"] = True
                holdout_snapshot_for_confirm["approved"] = True
                holdout_snapshot_for_confirm["unlock_holdout"] = True
                holdout_snapshot_for_confirm["disposition"] = "APPROVED"
                holdout_snapshot_for_confirm["staged_file_count"] = len(staged_files)
                holdout_snapshot_for_confirm["distinct_visible_results"] = q_vis_after

                if all_family_done:
                    self.ledgers.append_holdout_event(
                        action="SPEND_HOLDOUT",
                        status=HoldoutStatus.SPENT.value,
                        question_ids=[spec.question_id],
                        script_sha256=script_sha,
                        decision_id=str((dec_f_record or {}).get("decision_id", "")),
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
                        decision_id=str((dec_f_record or {}).get("decision_id", "")),
                        distinct_visible_results=1,
                        note=f"Recorded visible holdout result for {spec.question_id} ({len(completed_qs)}/{len(family_qids)} in family).",
                        state_revision=run_rev,
                    )

            if baseline_raw_manifest is not None:
                ok_raw, changed_files = self.workspace.verify_raw_assets_untouched(
                    baseline_raw_manifest,
                    force_rehash=True,
                )
                if not ok_raw:
                    state["project_status"] = ProjectStatus.BLOCKED.value
                    state["next_actions"] = [
                        f"Raw data integrity tripwire triggered after {spec.test_id}: modified/removed {changed_files}."
                    ]
                    self.ledgers.append_test(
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
                        except json.JSONDecodeError:
                            continue

            if timed_out:
                decision_result = "TIMEOUT"
            elif rc != 0:
                decision_result = "EXECUTION_ERROR"
            else:
                raw_dr = str(parsed_out.get("decision_result") or "").strip().upper()
                decision_result = raw_dr if raw_dr in RECOGNIZED_DECISION_RESULTS else "NO_STRUCTURED_RESULT"

            metrics = dict(parsed_out.get("metrics") or {})
            if effective_fingerprint:
                metrics["data_fingerprint"] = effective_fingerprint

            # Separate discovery multiplicity from confirmatory holdout/independent family multiplicity (R2-P1-4)
            raw_p = parsed_out.get("p_value")
            if not isinstance(raw_p, (int, float)):
                raw_p = metrics.get("p_value")
            if not isinstance(raw_p, (int, float)):
                raw_p = metrics.get("unit_permutation_p")

            if spec.partition == "discovery":
                same_role_tests = [
                    t
                    for t in self.ledgers.get_family_tests(spec.question_id)
                    if t.get("partition") == "discovery"
                    and t.get("status") not in {"REGISTERED_PLAN", "PLANNED_UNEXECUTED", "RUNNING"}
                ]
                denom_size = 1
            else:
                fam_set = set(family_qids)
                same_role_tests = [
                    t
                    for t in self.ledgers.read_all("tests")
                    if str(t.get("question_id")) in fam_set
                    and t.get("partition") == spec.partition
                    and t.get("status") in {"COMPLETED", "FAILED", "TIMED_OUT"}
                ]
                denom_size = len(family_qids)

            chronological_ids: list[str] = []
            p_map: dict[str, float] = {}
            for t_item in sorted(same_role_tests, key=lambda r: int(r.get("ledger_seq", 0))):
                tid_i = str(t_item.get("test_id") or "")
                if tid_i and tid_i not in chronological_ids:
                    chronological_ids.append(tid_i)
                m_i = t_item.get("metrics") if isinstance(t_item.get("metrics"), dict) else {}
                rp_i = m_i.get("raw_p_value")
                if isinstance(rp_i, (int, float)):
                    p_map[tid_i] = float(rp_i)
            if spec.test_id not in chronological_ids:
                chronological_ids.append(spec.test_id)

            family_n = max(len(chronological_ids), denom_size)
            family_idx = chronological_ids.index(spec.test_id) + 1
            metrics["family_test_index"] = family_idx
            metrics["family_total_tests"] = family_n
            metrics["multiplicity_disclosure"] = (
                f"Result {spec.test_id} was test {family_idx} of {family_n} in {spec.partition} family."
            )

            valid_numeric_p = isinstance(raw_p, (int, float)) and not isinstance(raw_p, bool) and (0.0 <= float(raw_p) <= 1.0)
            if valid_numeric_p:
                p_map[spec.test_id] = float(raw_p)
                holm_map = _compute_holm_step_down(p_map, family_n)
                metrics["raw_p_value"] = float(raw_p)
                metrics["holm_family_adjusted_p_value"] = holm_map[spec.test_id]

            confirm_check: ConfirmationCheckResult | None = None
            if timed_out:
                final_status = "TIMED_OUT"
                outcome_label = "TIMED_OUT"
            elif rc != 0:
                final_status = "FAILED"
                outcome_label = "EXECUTION_FAILED"
            elif spec.partition == "discovery":
                final_status = "COMPLETED"
                if decision_result in {"SUPPORTS", "SURVIVED", "PASS"}:
                    outcome_label = "SURVIVED_PILOT_SCREENING"
                elif decision_result in {"REFUTES", "FALSIFIED", "FAIL"}:
                    outcome_label = "FALSIFIED"
                elif decision_result in {"NULL", "NULL_RESULT"}:
                    outcome_label = "INFORMATIVE_NULL"
                else:
                    outcome_label = "INCONCLUSIVE"
            else:
                final_status = "COMPLETED"
                reported_n_units = int(metrics.get("n_units") or 0) if isinstance(metrics.get("n_units"), (int, float)) else 0
                reported_n_rows = int(metrics.get("n_rows") or 0) if isinstance(metrics.get("n_rows"), (int, float)) else 0
                has_data_evidence = (reported_n_units >= 1) or (reported_n_rows >= 1)

                stat_ok = False
                if valid_numeric_p:
                    stat_ok = float(metrics["holm_family_adjusted_p_value"]) <= 0.05
                elif reg_non_p_rule and parsed_out.get("decision_rule_evaluated") is True:
                    stat_ok = True

                confirmatory_dr = "SUPPORTS" if (decision_result == "SUPPORTS" and stat_ok) else decision_result
                test_eval_payload = {
                    "test_id": spec.test_id,
                    "question_id": spec.question_id,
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
                    "independence_verdict": "NOT_INDEPENDENT" if reused_dataset else "INDEPENDENT",
                    "reused_or_not_independent": reused_dataset,
                    "staged_file_count": len(staged_files),
                    "data_rows_evaluated": staged_data_rows,
                    "reported_data_evidence": has_data_evidence,
                    "statistical_criterion_met": stat_ok,
                }
                confirm_check = evaluate_confirmation_gate(
                    q_rec,
                    test_eval_payload,
                    ledgers=self.ledgers,
                    holdout_opening=holdout_snapshot_for_confirm,
                    looked_fingerprints=looked_fingerprints,
                    before_look_seq=pre_launch_look_seq,
                )
                outcome_label = confirm_check.label
                if confirm_check.permitted:
                    # Use standard reproduction_scope 'independent-data' with validation_partition detail (B-P2-9)
                    confirm_dict = confirm_check.to_dict()
                    confirm_dict["validation_partition"] = spec.partition
                    self.ledgers.append_evidence(
                        claim_id=f"CLM_{spec.question_id}_{spec.test_id}",
                        question_id=spec.question_id,
                        estimand_version=spec.estimand_version,
                        statement=spec.hypothesis,
                        data_status="Derived observation",
                        evidence_source="DERIVED",
                        test_status="REPRODUCED",
                        reproduction_scope="independent-data",
                        independent_unit_and_n=str(metrics.get("n_units", unit_col_hint or "recorded")),
                        confirmation_record=confirm_dict,
                        basis_and_location=f"05_PILOT_EXPERIMENTS/results/{spec.test_id}_result.json ({spec.partition})",
                        what_changes_this_status="External cross-system replication or auxiliary assumption failure.",
                        state_revision=run_rev,
                    )

            summary_str = str(
                parsed_out.get("summary")
                or (stderr_txt[:240] if rc != 0 else f"{spec.test_id} finished with {outcome_label}")
            )

            # Persist terminal test & result BEFORE checking figure bundles so SPENT holdout results are never lost (R2-P1-3)
            self.ledgers.append_test(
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
                metrics=metrics,
                summary=summary_str,
            )
            terminal_test_logged = True

            for q in state.get("candidate_questions", []):
                if isinstance(q, dict) and str(q.get("question_id")) == spec.question_id:
                    if outcome_label == "SURVIVED_PILOT_SCREENING":
                        q["pilot_screening_status"] = "SURVIVED_PILOT_SCREENING"
                        q["pilot_estimand_version"] = spec.estimand_version
                    elif outcome_label == "CONFIRMED_WITHIN_SCOPE":
                        q["confirmation_status"] = "CONFIRMED_WITHIN_SCOPE"
                    elif outcome_label == "FALSIFIED":
                        q["pilot_screening_status"] = "FALSIFIED"

            usage = state.setdefault("resource_usage", {})
            usage["pilot_cpu_s"] = round(float(usage.get("pilot_cpu_s", 0.0)) + elapsed_s, 4)

            result_artifact: dict[str, Any] = {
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
                "confirmation_check": confirm_check.to_dict() if confirm_check else None,
                "look_id": look_id,
                "plan_revision": plan_rev,
                "run_revision": run_rev,
                "script_sha256": script_sha,
                "spec_sha256": spec_sha,
                "staged_files": staged_files,
                "metrics": metrics,
                "summary": summary_str,
                "verified_figures": [],
                "ast_warnings": ast_issues,
                "isolation_disclosure": PILOT_ISOLATION_DISCLOSURE,
                "recorded_utc": utc_now_iso(),
            }
            atomic_write_json(results_dir / f"{spec.test_id}_result.json", result_artifact)
            self.state_store.save(state)

            # Verify and copy generated 6-file figure bundles non-destructively (namespacing collisions under test_id) (R2-P1-3)
            verified_figures: list[dict[str, Any]] = []
            if staged_fig_root.is_dir():
                for fig_sub in sorted(staged_fig_root.iterdir()):
                    if fig_sub.is_dir():
                        fig_check = verify_six_file_figure_bundle(fig_sub)
                        primary_dest = figures_dir / fig_sub.name
                        dest_fig = (
                            primary_dest
                            if not primary_dest.exists()
                            else (figures_dir / spec.test_id / fig_sub.name)
                        )
                        if dest_fig.exists():
                            shutil.rmtree(dest_fig)
                        dest_fig.parent.mkdir(parents=True, exist_ok=True)
                        shutil.copytree(fig_sub, dest_fig)
                        fig_check["stored_relpath"] = dest_fig.relative_to(self.workspace.workspace_root).as_posix()
                        verified_figures.append(fig_check)
                if verified_figures:
                    result_artifact["verified_figures"] = verified_figures
                    atomic_write_json(results_dir / f"{spec.test_id}_result.json", result_artifact)

            return result_artifact
        except Exception as exc:
            if not terminal_test_logged and any(
                t.get("test_id") == spec.test_id and t.get("status") == "RUNNING"
                for t in self.ledgers.get_latest_pilot_experiments()
            ):
                self.ledgers.append_test(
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
