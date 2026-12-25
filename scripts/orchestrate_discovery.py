#!/usr/bin/env python3
"""Pure-stdlib CLI coordinator for ecology-discovery-promax Autonomous Research Mode.

Implements D02, D03, and Phases 0-9 integration across all 10 daily commands
(start, status, resume, disagreements, explore, falsify, select, portfolio, pause,
handoff) plus 4 support commands (doctor, submit, decide, memory).

Honest execution disclosure:
- Research advances only while an active orchestrate_discovery.py process or host
  session is running; closing the process or sleeping the computer stops progress
  until 'resume' is invoked (has_background_daemon: false).
"""

from __future__ import annotations

import argparse
import csv
import importlib
import inspect
import io
import json
import os
import platform
import re
import shutil
import sys
from pathlib import Path
from typing import Any

SCRIPT_DIR = Path(__file__).resolve().parent
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))

import profile_tabular_data as ptd  # noqa: E402
from discovery_orchestrator import (  # noqa: E402
    EXIT_BLOCKED,
    EXIT_ERROR,
    EXIT_HOST_ACTION_REQUIRED,
    EXIT_OK,
    EXIT_WAITING_FOR_PI,
    PORTFOLIO_LINK_TYPES_3,
    SKILL_VERSION,
    BudgetLimits,
    CoordinatorLock,
    DAGScheduler,
    DecisionCategory,
    ExecutionMode,
    FreezeGateViolationError,
    HandoffHopLimitError,
    HoldoutStatus,
    HoldoutViolationError,
    IncompleteFigureBundleError,
    LedgerStore,
    LockAcquisitionError,
    OrchestrationError,
    PIDecisionValidationError,
    PhaseId,
    ProjectStatus,
    ProvenanceLaunderingError,
    RawDataModifiedError,
    ReplySource,
    SearchPrivacyError,
    StateInvariantError,
    StateStore,
    WorkspaceManager,
    atomic_write_bytes,
    atomic_write_json,
    poll_control_commands,
    privacy_guard,
    resolve_default_workspace,
    sha256_text,
    submit_control_command,
    utc_now_iso,
)
from discovery_orchestrator.adapters import AdapterRegistry, verify_gemini_model_family  # noqa: E402
from discovery_orchestrator.handoff_packager import EXPORT_ALLOWED_TOP_DIRS, HandoffPackager  # noqa: E402
from discovery_orchestrator.memory import LongTermMemory, build_dataset_memory_profile  # noqa: E402
from discovery_orchestrator.models import ExposureStatus, sha256_bytes  # noqa: E402
from discovery_orchestrator.packets import build_facts_only_brief  # noqa: E402
from discovery_orchestrator.pi_governance import PIGovernance  # noqa: E402
from discovery_orchestrator.pilot_runner import PilotRunner  # noqa: E402
from discovery_orchestrator.safeguards import verify_freeze_gate  # noqa: E402
from discovery_orchestrator.state import process_control_commands  # noqa: E402
from discovery_orchestrator.workspace import _canonicalize_unit_id  # noqa: E402

_SAFE_PROJECT_LABEL_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$")
_SAFE_TASK_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")
_OBS_ID_EXCLUDE_NAMES: frozenset[str] = frozenset(
    {"row_id", "record_id", "observation_id", "obs_id", "sample_id", "subsample_id", "index"}
)
_OBSERVATION_TIME_TOKEN_RE = re.compile(
    r"(?:^|[_.\s-])(?:year|years|date|datetime|timestamp|time|campaign|season|period)(?:$|[_.\s-])",
    re.IGNORECASE,
)
_STATIC_METADATA_TIME_EXCLUDE_RE = re.compile(
    r"(?:establish|install|plant|birth|construct|built|fenc|found|origin|protocol|calibrat|metadata|archive|creat|updat|age|lifespan|runtime|duration)",
    re.IGNORECASE,
)


def _is_observation_time_header(header_raw: str) -> bool:
    """Return True ONLY for observation-time headers, excluding establishment/protocol/installation dates (E-P1-04)."""
    h = str(header_raw or "").strip()
    if not h:
        return False
    return bool(_OBSERVATION_TIME_TOKEN_RE.search(h) and not _STATIC_METADATA_TIME_EXCLUDE_RE.search(h))


def _validate_safe_project_label(raw_label: str) -> str:
    """Validate --project-name against path traversal, separators, and drive prefixes (E-P0-04)."""
    s = str(raw_label or "").strip()
    if not s or ".." in s or "/" in s or "\\" in s or ":" in s or not _SAFE_PROJECT_LABEL_RE.fullmatch(s):
        raise OrchestrationError(
            f"Invalid project/version label '{raw_label}': must be a single safe identifier matching [A-Za-z0-9][A-Za-z0-9._-]{{0,63}} without '..' or path separators."
        )
    return s

EXECUTION_DISCLOSURE_LINE = (
    "Disclosure: Research advances only while this foreground process is running "
    "(has_background_daemon=false). Run 'resume' to continue after exit or sleep."
)

PHASE_ORDER_MAP: dict[str, int] = {
    PhaseId.PHASE_0_INIT.value: 0,
    PhaseId.PHASE_1_DATA_AUDIT.value: 1,
    PhaseId.PHASE_2_INDEPENDENT_DISCOVERY.value: 2,
    PhaseId.PHASE_3_CONSOLIDATION.value: 3,
    PhaseId.PHASE_4_LITERATURE.value: 4,
    PhaseId.PHASE_5_DISCUSSION.value: 5,
    PhaseId.PHASE_6_PILOT.value: 6,
    PhaseId.PHASE_7_FALSIFICATION.value: 7,
    PhaseId.PHASE_8_SYNTHESIS.value: 8,
    PhaseId.PHASE_9_HANDOFF.value: 9,
}

PHASE_DEFAULT_STATUS: dict[str, str] = {
    PhaseId.PHASE_0_INIT.value: ProjectStatus.INITIALIZING.value,
    PhaseId.PHASE_1_DATA_AUDIT.value: ProjectStatus.DATA_AUDIT.value,
    PhaseId.PHASE_2_INDEPENDENT_DISCOVERY.value: ProjectStatus.INDEPENDENT_DISCOVERY.value,
    PhaseId.PHASE_3_CONSOLIDATION.value: ProjectStatus.SCIENTIFIC_DISCUSSION.value,
    PhaseId.PHASE_4_LITERATURE.value: ProjectStatus.LITERATURE_REVIEW.value,
    PhaseId.PHASE_5_DISCUSSION.value: ProjectStatus.SCIENTIFIC_DISCUSSION.value,
    PhaseId.PHASE_6_PILOT.value: ProjectStatus.PILOT_TESTING.value,
    PhaseId.PHASE_7_FALSIFICATION.value: ProjectStatus.FALSIFICATION.value,
    PhaseId.PHASE_8_SYNTHESIS.value: ProjectStatus.READY_FOR_DECISION.value,
    PhaseId.PHASE_9_HANDOFF.value: ProjectStatus.RESEARCH_DESIGN.value,
}


def configure_utf8_stdio() -> None:
    """Reconfigure stdout/stderr to UTF-8 with replacement so Chinese PI briefs never fail on Windows."""
    for stream in (sys.stdout, sys.stderr):
        reconf = getattr(stream, "reconfigure", None)
        if callable(reconf):
            try:
                reconf(encoding="utf-8", errors="replace")
            except Exception:  # noqa: BLE001
                pass


def _emit_output(payload: dict[str, Any], *, as_json: bool, human_lines: list[str] | None = None) -> None:
    if as_json or not human_lines:
        sys.stdout.write(json.dumps(payload, ensure_ascii=False, indent=2) + "\n")
    else:
        sys.stdout.write("\n".join(human_lines) + "\n")
    sys.stdout.flush()


def _resolve_workspace_and_config(
    workspace_arg: str | None,
    data_dir_arg: str | None,
) -> tuple[Path, Path, dict[str, Any]]:
    ws_root: Path | None = Path(workspace_arg).resolve() if workspace_arg else None
    data_dir: Path | None = Path(data_dir_arg).resolve() if data_dir_arg else None

    if ws_root is None and data_dir is not None:
        ws_root = resolve_default_workspace(data_dir)

    if ws_root is None:
        raise OrchestrationError("Specify --workspace <DIR> or --data-dir <DIR>.")

    cfg_path = ws_root / "00_PROJECT" / "PROJECT_CONFIG.json"
    cfg: dict[str, Any] = {}
    if cfg_path.is_file():
        try:
            loaded = json.loads(cfg_path.read_text(encoding="utf-8"))
            if isinstance(loaded, dict):
                cfg = loaded
        except (OSError, json.JSONDecodeError):
            cfg = {}

    if data_dir is None:
        cfg_data = cfg.get("data_dir")
        if cfg_data:
            data_dir = Path(str(cfg_data)).resolve()
        else:
            data_dir = ws_root.parent

    return ws_root, data_dir, cfg


def _load_extra_config_json(raw_arg: str | None) -> dict[str, Any]:
    """Parse inline JSON objects first before probing filesystem paths (E-P2-02)."""
    if not raw_arg or not str(raw_arg).strip():
        return {}
    s = str(raw_arg).strip()
    if s.startswith("{"):
        obj = json.loads(s)
        if not isinstance(obj, dict):
            raise ValueError("Inline JSON configuration must be a JSON object {...}.")
        return obj
    if s.startswith("[") or s in {"true", "false", "null"} or re.fullmatch(r"-?\d+(?:\.\d+)?", s):
        raise ValueError("Expected a JSON object {...} or path to a JSON object file; non-object JSON rejected.")
    try:
        candidate_path = Path(s)
        is_existing_file = candidate_path.is_file()
    except OSError:
        is_existing_file = False
    if is_existing_file:
        obj = json.loads(candidate_path.read_text(encoding="utf-8"))
        if not isinstance(obj, dict):
            raise ValueError(f"JSON file '{candidate_path.name}' must contain a JSON object {{...}}.")
        return obj
    obj = json.loads(s)
    if not isinstance(obj, dict):
        raise ValueError("Configuration/specification JSON must be a JSON object {...}.")
    return obj


_RESUME_CONFIG_LOCKED_KEYS: frozenset[str] = frozenset(
    {
        "data_dir",
        "memory_dir",
        "memory_store_id",
        "memory_enabled",
        "unit_column",
        "allow_providers",
        "default_consent_tier",
        "allow_env_api_keys",
        "pi_pilot_script_consent",
        "allow_pilot_execution",
        "mode",
        "project_id",
    }
)


def _merge_resume_runtime_config(cfg: dict[str, Any], extra: dict[str, Any]) -> dict[str, Any]:
    """Merge runtime-only settings on resume; refuse changes to data/memory binding and consent keys."""
    if not extra:
        return cfg
    locked_hits = sorted(k for k in extra if k in _RESUME_CONFIG_LOCKED_KEYS)
    if locked_hits:
        raise OrchestrationError(
            f"resume --config-json cannot change binding/consent keys {locked_hits}; use 'start' with explicit flags instead."
        )
    merged = dict(cfg)
    for key, val in extra.items():
        if key == "providers" and isinstance(val, dict):
            provs = dict(merged.get("providers") or {}) if isinstance(merged.get("providers"), dict) else {}
            for pname, pcfg in val.items():
                if not isinstance(pcfg, dict):
                    raise OrchestrationError(f"resume --config-json provider '{pname}' settings must be a JSON object.")
                consent_keys = sorted(k for k in pcfg if "consent" in str(k).lower() or "row_level" in str(k).lower())
                if consent_keys:
                    raise OrchestrationError(
                        f"resume --config-json cannot change provider consent keys {consent_keys} for '{pname}'."
                    )
                base_p = dict(provs.get(pname) or {}) if isinstance(provs.get(pname), dict) else {}
                base_p.update(pcfg)
                provs[pname] = base_p
            merged["providers"] = provs
        else:
            merged[key] = val
    return merged


def _load_raw_baseline_manifest(ws_root: Path, state: dict[str, Any] | None) -> dict[str, Any] | None:
    manifest_file = ws_root / "_internal" / "raw_asset_manifest.json"
    if manifest_file.is_file():
        try:
            loaded = json.loads(manifest_file.read_text(encoding="utf-8"))
            if isinstance(loaded, dict) and isinstance(loaded.get("files"), dict):
                return loaded
        except (OSError, json.JSONDecodeError):
            pass
    if isinstance(state, dict):
        for dv in reversed(state.get("data_versions") or []):
            if isinstance(dv, dict) and isinstance(dv.get("files"), dict):
                return dv
    return None


def _status_to_exit_code(state: dict[str, Any], registry: AdapterRegistry | None = None) -> int:
    if registry is not None and registry.list_pending_host_packets():
        return EXIT_HOST_ACTION_REQUIRED
    p_status = str(state.get("project_status", ""))
    if p_status == ProjectStatus.WAITING_FOR_PI.value:
        return EXIT_WAITING_FOR_PI
    if p_status == ProjectStatus.BLOCKED.value:
        return EXIT_BLOCKED
    if p_status == ProjectStatus.FAILED.value:
        return EXIT_ERROR
    return EXIT_OK


PHASE_INDEX_TO_ID: dict[int, str] = {
    0: PhaseId.PHASE_0_INIT.value,
    1: PhaseId.PHASE_1_DATA_AUDIT.value,
    2: PhaseId.PHASE_2_INDEPENDENT_DISCOVERY.value,
    3: PhaseId.PHASE_3_CONSOLIDATION.value,
    4: PhaseId.PHASE_4_LITERATURE.value,
    5: PhaseId.PHASE_5_DISCUSSION.value,
    6: PhaseId.PHASE_6_PILOT.value,
    7: PhaseId.PHASE_7_FALSIFICATION.value,
    8: PhaseId.PHASE_8_SYNTHESIS.value,
}


_DESIGN_UNIT_CANDIDATE_COLS: tuple[str, ...] = (
    "watershed_id",
    "watershed",
    "catchment_id",
    "catchment",
    "site_id",
    "site",
    "station_id",
    "station",
    "block_id",
    "block",
    "plot_id",
    "plot",
    "mesocosm_id",
    "mesocosm",
    "transect_id",
    "transect",
    "unit_id",
    "unit",
)


def _extract_table_observation_periods(rf: Path, workspace: WorkspaceManager) -> int | None:
    """Count distinct observation periods in a measurement-bearing table's verified observation-time column(s) without reading outcomes (E-P1-04)."""
    year_re = re.compile(r"\b(19\d{2}|20\d{2})\b")
    ext = rf.suffix.lower()
    headers: list[str] = []
    data_rows: list[list[str]] = []
    if ext in {".csv", ".tsv"}:
        try:
            text, _ = workspace._decode_csv_text(rf.read_bytes())
            delim = workspace._sniff_delimiter(text, rf.suffix)
            rows = [r for r in csv.reader(io.StringIO(text), delimiter=delim) if any(c.strip() for c in r)]
        except (OSError, ValueError, csv.Error):
            return None
        if rows:
            headers = [h.strip() for h in rows[0]]
            data_rows = rows[1:]
    elif ext == ".xlsx":
        try:
            xlsx_res = workspace._read_xlsx_rows_for_split(rf)
        except (OSError, ValueError, KeyError):
            xlsx_res = None
        if xlsx_res is not None:
            headers_x, rows_x = xlsx_res
            headers = [h.strip() for h in (headers_x or [])]
            data_rows = list(rows_x or [])
    if not headers or not data_rows:
        return None

    obs_time_idxs = [idx for idx, h in enumerate(headers) if _is_observation_time_header(h)]
    if not obs_time_idxs:
        return None

    design_or_meta_cols = {c.lower() for c in _DESIGN_UNIT_CANDIDATE_COLS} | set(_OBS_ID_EXCLUDE_NAMES)
    has_measurement_col = any(
        h.strip()
        and h.strip().lower() not in design_or_meta_cols
        and not _is_observation_time_header(h)
        and not _STATIC_METADATA_TIME_EXCLUDE_RE.search(h)
        for h in headers
    )
    if not has_measurement_col:
        return None

    years_found: set[int] = set()
    period_tokens: set[str] = set()
    for r in data_rows:
        for tidx in obs_time_idxs:
            if tidx < len(r):
                cell_s = str(r[tidx] or "").strip()
                if not cell_s:
                    continue
                ym = year_re.findall(cell_s)
                if ym:
                    for yv in ym:
                        years_found.add(int(yv))
                else:
                    period_tokens.add(cell_s.lower())
    if years_found:
        return len(years_found)
    if period_tokens:
        return len(period_tokens)
    return None


def _scan_structure_headers_and_rows(workspace: WorkspaceManager) -> tuple[list[dict[str, Any]], int, list[str]]:
    """Run structure-only header scan across raw tabular files with per-table observation-period attribution (A-P0-01, E-P1-04)."""
    hdr_vars: list[dict[str, Any]] = []
    tot_rows = 0
    scanned_names: list[str] = []
    for rf in workspace.iter_raw_files():
        if rf.suffix.lower() in {".csv", ".tsv", ".xlsx"}:
            sprof = ptd.profile_table(
                rf,
                structure_only=True,
                design_columns=list(_DESIGN_UNIT_CANDIDATE_COLS),
            )
            scanned_names.append(rf.name)
            tbl_obs_periods = _extract_table_observation_periods(rf, workspace)
            if sprof.get("status") == "complete":
                tot_rows += int(sprof.get("row_count", 0))
                for col_meta in sprof.get("columns") or []:
                    cname_raw = str(col_meta.get("name", "") or "")
                    if _STATIC_METADATA_TIME_EXCLUDE_RE.search(cname_raw):
                        col_periods = None
                    else:
                        col_periods = tbl_obs_periods
                    hdr_vars.append(
                        {
                            "name": cname_raw,
                            "effective_distinct_levels": col_meta.get("effective_distinct_levels"),
                            "observed_periods": col_periods,
                            "table_periods_checked": True,
                        }
                    )
    return hdr_vars, tot_rows, scanned_names


def _extract_design_unit_meta(
    workspace: WorkspaceManager,
    unit_hint: str | None,
) -> tuple[list[str], str, str | None, int | None]:
    """Extract canonicalized unit IDs, temporal span, unit type, and period count across CSV/TSV AND XLSX (R3-P1-1, E-P1-05..06)."""
    unit_ids, span, utype, periods_cnt, _raw_col = _extract_design_unit_meta_with_col(workspace, unit_hint)
    return unit_ids, span, utype, periods_cnt


def _extract_design_unit_meta_with_col(
    workspace: WorkspaceManager,
    unit_hint: str | None,
) -> tuple[list[str], str, str | None, int | None, str | None]:
    """Select one authoritative sampling-unit column with exact-match precedence over aliases (E-P1-05)."""
    unit_ids: set[str] = set()
    years: set[int] = set()
    year_re = re.compile(r"\b(19\d{2}|20\d{2})\b")
    hierarchy_priority: tuple[tuple[str, tuple[str, ...]], ...] = (
        ("watershed", ("watershed_id", "watershed")),
        ("catchment", ("catchment_id", "catchment")),
        ("site", ("site_id", "site")),
        ("station", ("station_id", "station")),
        ("block", ("block_id", "block")),
        ("plot", ("plot_id", "plot")),
        ("mesocosm", ("mesocosm_id", "mesocosm")),
        ("transect", ("transect_id", "transect")),
        ("unit", ("unit_id", "unit")),
    )
    explicit_hint_raw = str(unit_hint or "").strip()
    chosen_unit_col_low: str = explicit_hint_raw.lower()
    chosen_unit_col_raw: str | None = explicit_hint_raw or None
    detected_unit_type: str | None = None
    if chosen_unit_col_low:
        for utype, aliases in hierarchy_priority:
            if chosen_unit_col_low == utype or chosen_unit_col_low in aliases:
                detected_unit_type = utype
                break
        if detected_unit_type is None and chosen_unit_col_low not in _OBS_ID_EXCLUDE_NAMES:
            detected_unit_type = chosen_unit_col_low.removesuffix("_id")

    parsed_tables: list[tuple[list[str], list[list[str]]]] = []
    for rf in workspace.iter_raw_files():
        ext = rf.suffix.lower()
        if ext in {".csv", ".tsv"}:
            try:
                text, _ = workspace._decode_csv_text(rf.read_bytes())
                delim = workspace._sniff_delimiter(text, rf.suffix)
                rows = [r for r in csv.reader(io.StringIO(text), delimiter=delim) if any(c.strip() for c in r)]
            except (OSError, ValueError, csv.Error) as exc_tab:
                # Unreadable table stays explicitly unverified instead of crashing startup (E1-R3-P0-02)!
                sys.stderr.write(
                    f"WARNING: raw table '{rf.name}' could not be parsed for sampling-unit extraction "
                    f"({type(exc_tab).__name__}); its unit IDs are UNVERIFIED.\n"
                )
                continue
            if len(rows) >= 1:
                parsed_tables.append(([h.strip() for h in rows[0]], rows[1:]))
        elif ext == ".xlsx":
            try:
                xlsx_res = workspace._read_xlsx_rows_for_split(rf)
            except (OSError, ValueError, KeyError) as exc_x:
                sys.stderr.write(
                    f"WARNING: raw workbook '{rf.name}' could not be parsed for sampling-unit extraction "
                    f"({type(exc_x).__name__}); its unit IDs are UNVERIFIED.\n"
                )
                xlsx_res = None
            if xlsx_res is not None:
                headers_x, rows_x = xlsx_res
                if headers_x:
                    parsed_tables.append(([h.strip() for h in headers_x], list(rows_x or [])))

    # Select one consistent highest-level sampling unit across tables when unit_hint is omitted (E-P1-05)
    if not chosen_unit_col_low:
        raw_by_low: dict[str, str] = {}
        for hdrs, _ in parsed_tables:
            for h in hdrs:
                if h and h.lower() not in raw_by_low:
                    raw_by_low[h.lower()] = h
        for utype, aliases in hierarchy_priority:
            hit_alias = next((a for a in aliases if a in raw_by_low), None)
            if hit_alias:
                chosen_unit_col_low = hit_alias
                chosen_unit_col_raw = raw_by_low[hit_alias]
                detected_unit_type = utype
                break
        if not chosen_unit_col_low:
            for hdrs, _ in parsed_tables:
                fallback_raw = next(
                    (
                        h
                        for h in hdrs
                        if h.lower().endswith("_id") and h.lower() not in _OBS_ID_EXCLUDE_NAMES
                    ),
                    "",
                )
                if fallback_raw:
                    chosen_unit_col_low = fallback_raw.lower()
                    chosen_unit_col_raw = fallback_raw
                    detected_unit_type = chosen_unit_col_low.removesuffix("_id")
                    break

    design_or_meta_cols = {c.lower() for c in _DESIGN_UNIT_CANDIDATE_COLS} | set(_OBS_ID_EXCLUDE_NAMES)
    explicit_col_found = False
    for headers, data_rows in parsed_tables:
        u_idx = -1
        if chosen_unit_col_low:
            # Exact column match ALWAYS takes precedence over aliases so 'site_id' never loses to an earlier 'site' column (E-P1-05)!
            for idx, h in enumerate(headers):
                if h.lower() == chosen_unit_col_low:
                    u_idx = idx
                    chosen_unit_col_raw = h
                    explicit_col_found = True
                    break
            if u_idx < 0 and detected_unit_type and not explicit_hint_raw:
                for idx, h in enumerate(headers):
                    if h.lower() in {detected_unit_type, f"{detected_unit_type}_id"}:
                        u_idx = idx
                        break

        has_measurement_col = any(
            h.strip()
            and h.strip().lower() not in design_or_meta_cols
            and not _is_observation_time_header(h)
            and not _STATIC_METADATA_TIME_EXCLUDE_RE.search(h)
            for h in headers
        )
        date_idxs = (
            [idx for idx, h in enumerate(headers) if _is_observation_time_header(h)]
            if has_measurement_col
            else []
        )
        for r in data_rows:
            if 0 <= u_idx < len(r):
                cu = _canonicalize_unit_id(r[u_idx])
                if cu:
                    unit_ids.add(cu)
            for didx in date_idxs:
                if didx < len(r):
                    for m in year_re.findall(str(r[didx])):
                        years.add(int(m))

    span = f"{min(years)}-{max(years)}" if years else ""
    periods_cnt = len(years) if years else None
    if explicit_hint_raw and not explicit_col_found:
        # Never establish an asserted independent_unit_type from an absent --unit-column request (E-P1-05)!
        return [], span, None, periods_cnt, None
    return sorted(unit_ids), span, detected_unit_type, periods_cnt, chosen_unit_col_raw


def _extract_design_unit_ids_and_span(workspace: WorkspaceManager, unit_hint: str | None) -> tuple[list[str], str]:
    """Extract canonicalized sampling-unit IDs and temporal span across CSV/TSV/XLSX without reading outcomes (R3-P1-1)."""
    unit_ids, span, _utype, _periods = _extract_design_unit_meta(workspace, unit_hint)
    return unit_ids, span


def _try_instantiate_phase_controller(
    *,
    workspace: WorkspaceManager,
    state_store: StateStore,
    ledgers: LedgerStore,
    registry: AdapterRegistry,
    scheduler: DAGScheduler,
    memory: LongTermMemory,
    governance: PIGovernance,
    pilot_runner: PilotRunner,
    packager: HandoffPackager,
    config: dict[str, Any],
) -> Any | None:
    # Return None ONLY when the exact controller module is absent; missing dependencies inside an installed controller propagate (E1-R3-P0-01)!
    try:
        _phases_mod = importlib.import_module("discovery_orchestrator.phases")
    except ModuleNotFoundError as exc:
        if exc.name == "discovery_orchestrator.phases":
            return None
        raise

    cls = getattr(_phases_mod, "PhaseController", None)
    if cls is None:
        return None

    available_objs: dict[str, Any] = {
        "workspace": workspace,
        "workspace_manager": workspace,
        "state_store": state_store,
        "store": state_store,
        "ledgers": ledgers,
        "ledger_store": ledgers,
        "registry": registry,
        "adapter_registry": registry,
        "scheduler": scheduler,
        "dag": scheduler,
        "memory": memory,
        "memory_store": memory,
        "long_term_memory": memory,
        "pi_governance": governance,
        "governance": governance,
        "pilot_runner": pilot_runner,
        "handoff_packager": packager,
        "packager": packager,
        "config": config,
    }
    sig = inspect.signature(cls.__init__)
    kwargs: dict[str, Any] = {}
    for pname, param in sig.parameters.items():
        if pname == "self":
            continue
        if pname in available_objs:
            kwargs[pname] = available_objs[pname]
        elif param.default is inspect.Parameter.empty and param.kind in (
            inspect.Parameter.POSITIONAL_OR_KEYWORD,
            inspect.Parameter.KEYWORD_ONLY,
        ):
            return None
    return cls(**kwargs)


def _run_phase_controller_or_local_phase1(
    *,
    controller: Any | None,
    state: dict[str, Any] | None,
    workspace: WorkspaceManager,
    state_store: StateStore,
    ledgers: LedgerStore,
    registry: AdapterRegistry,
    config: dict[str, Any],
    project_name: str = "v01",
    mode: str = "Standard",
    max_phase: int = 8,
) -> tuple[dict[str, Any], int]:
    """Drive PhaseController when available; otherwise execute offline Phase 0-1 asset audit."""
    if controller is not None and hasattr(controller, "run_autonomous_pipeline"):
        stop_phase = PHASE_INDEX_TO_ID.get(min(8, max(0, int(max_phase))))
        out = controller.run_autonomous_pipeline(
            state,
            config,
            project_name=project_name,
            mode=mode,
            stop_after_phase=stop_phase,
        )
        latest_state = state_store.load()
        if isinstance(out, dict) and isinstance(out.get("exit_code"), int):
            return latest_state, int(out["exit_code"])
        return latest_state, _status_to_exit_code(latest_state, registry)

    if state is None:
        state = (
            state_store.load()
            if state_store.state_path.is_file()
            else state_store.initialize(
                project_name=_validate_safe_project_label(project_name),
                project_root_rel="_RESEARCH_DISCOVERY",
                mode=mode,
            )
        )
    if controller is not None:
        for method_name in ("run_until_phase", "run_all", "run_pipeline", "advance"):
            fn = getattr(controller, method_name, None)
            if callable(fn):
                sig = inspect.signature(fn)
                call_kw: dict[str, Any] = {}
                if "state" in sig.parameters:
                    call_kw["state"] = state
                if "max_phase" in sig.parameters:
                    call_kw["max_phase"] = max_phase
                if "target_phase" in sig.parameters:
                    call_kw["target_phase"] = max_phase
                out = fn(**call_kw)
                latest_state = state_store.load()
                if isinstance(out, tuple) and len(out) == 2 and isinstance(out[1], int):
                    return latest_state, int(out[1])
                if isinstance(out, dict) and isinstance(out.get("exit_code"), int):
                    return latest_state, int(out["exit_code"])
                return latest_state, _status_to_exit_code(latest_state, registry)

        for p_idx in range(0, min(8, max_phase) + 1):
            p_fn = getattr(controller, f"run_phase_{p_idx}", None)
            if not callable(p_fn):
                continue
            sig = inspect.signature(p_fn)
            res = p_fn(state) if "state" in sig.parameters else p_fn()
            state = state_store.load()
            if isinstance(res, dict) and res.get("exit_code") in {
                EXIT_HOST_ACTION_REQUIRED,
                EXIT_WAITING_FOR_PI,
                EXIT_BLOCKED,
            }:
                return state, int(res["exit_code"])
            code_now = _status_to_exit_code(state, registry)
            if code_now != EXIT_OK:
                return state, code_now
        return state, _status_to_exit_code(state, registry)

    # Built-in offline Phase 1 Holdout-First Asset Audit (D24, D25) when PhaseController is absent
    if max_phase >= 1 and state.get("current_phase") == PhaseId.PHASE_0_INIT.value:
        state["current_phase"] = PhaseId.PHASE_1_DATA_AUDIT.value
        state["project_status"] = ProjectStatus.DATA_AUDIT.value
        workspace.ensure_dirs("data_assets")

        raw_files = workspace.iter_raw_files()
        tabular_rels: list[str] = []
        design_records: list[dict[str, Any]] = []
        xlsx_struct_profiles: list[dict[str, Any]] = []
        inv_rows: list[dict[str, Any]] = []

        for fpath in raw_files:
            rel = fpath.relative_to(workspace.data_dir).as_posix()
            ext = fpath.suffix.lower()
            disp_name, exp_tag = privacy_guard.sanitize_asset_display_name(fpath.name)
            cat = (
                "tabular_data"
                if ext in {".csv", ".tsv", ".xlsx"}
                else ("protocol_or_doc" if ext in {".md", ".txt", ".docx", ".pdf"} else "other")
            )
            inv_rows.append(
                {
                    "asset_alias": disp_name,
                    "ext": ext,
                    "bytes": fpath.stat().st_size,
                    "category": cat,
                    "exposure_tag": exp_tag,
                }
            )
            if ext in {".csv", ".tsv", ".xlsx"}:
                tabular_rels.append(rel)
                if ext == ".xlsx":
                    xlsx_struct_profiles.append(
                        ptd.profile_table(
                            fpath,
                            structure_only=True,
                            design_columns=list(_DESIGN_UNIT_CANDIDATE_COLS),
                        )
                    )
            elif ext in {".md", ".txt", ".docx", ".pdf"}:
                design_records.append(privacy_guard.extract_design_only_facts(fpath))

        state_store.write_csv_view(
            "01_DATA_ASSETS/DATA_INVENTORY.csv",
            ["asset_alias", "ext", "bytes", "category", "exposure_tag"],
            inv_rows,
            state=state,
        )

        # Use the SAME canonical hierarchy unit selection rule as Long-Term Memory (site_id over plot_id, E-P1-05)!
        unit_col = str(config.get("unit_column") or "").strip()
        if not unit_col and tabular_rels:
            _u_ids, _u_span, _u_type, _u_periods, resolved_u_col = _extract_design_unit_meta_with_col(workspace, None)
            unit_col = str(resolved_u_col or "").strip()
            if unit_col:
                config["unit_column"] = unit_col

        rev_now = int((state.get("execution_disclosure") or {}).get("state_revision", 0))
        if unit_col and tabular_rels:
            split_meta = workspace.plan_and_materialize_holdout_split(
                tabular_relpaths=tabular_rels,
                unit_column=unit_col,
            )
            if split_meta["status"] == HoldoutStatus.LOCKED.value:
                ledgers.append_holdout_event(
                    action="LOCK_HOLDOUT",
                    status=HoldoutStatus.LOCKED.value,
                    unit_column=unit_col,
                    discovery_manifest_sha256=split_meta["discovery_manifest_sha256"],
                    holdout_units_sha256=split_meta["holdout_units_sha256"],
                    note=f"Linked-table split locked ({split_meta['holdout_unit_count']} holdout units).",
                    state_revision=rev_now,
                )
            else:
                ledgers.append_holdout_event(
                    action="MARK_NOT_FEASIBLE",
                    status=HoldoutStatus.NOT_FEASIBLE.value,
                    unit_column=unit_col,
                    note=str(split_meta.get("reason", "Insufficient units for split.")),
                    state_revision=rev_now,
                )
        elif tabular_rels:
            ledgers.append_holdout_event(
                action="MARK_NOT_FEASIBLE",
                status=HoldoutStatus.NOT_FEASIBLE.value,
                unit_column="",
                note="No sampling-unit column resolved; withholding unpartitioned outcome profiling until design unit is clarified (E-P1-17).",
                state_revision=rev_now,
            )

        disc_profiles: list[dict[str, Any]] = list(xlsx_struct_profiles)
        part_dir = workspace.workspace_root / "_internal" / "partitions" / "discovery"
        if part_dir.is_dir():
            for dfile in sorted(part_dir.rglob("*")):
                if dfile.is_file() and dfile.suffix.lower() in {".csv", ".tsv"}:
                    prof = ptd.profile_table(dfile, group_col=unit_col or None)
                    disc_profiles.append(prof)
                    ledgers.append_look(
                        kind="PHASE_1_DISCOVERY_PROFILE",
                        partition="discovery",
                        variables=[str(c.get("name")) for c in (prof.get("columns") or [])],
                        data_lineage_ids=["discovery"],
                        result_visible=True,
                        summary=f"Profiled discovery partition {dfile.name}",
                    )
        elif unit_col:
            # Known unit column had insufficient total units (<8) for holdout split; record honest full-dataset exposure!
            for rel in tabular_rels:
                if Path(rel).suffix.lower() == ".xlsx":
                    continue
                prof = ptd.profile_table(workspace.data_dir / rel, group_col=unit_col)
                disc_profiles.append(prof)
                ledgers.append_look(
                    kind="PHASE_1_UNSPLIT_FULL_DATA_PROFILE",
                    partition="full_dataset_no_holdout",
                    variables=[str(c.get("name")) for c in (prof.get("columns") or [])],
                    data_lineage_ids=["discovery", "full_dataset_no_holdout"],
                    result_visible=True,
                    summary=f"Profiled {Path(rel).name} (holdout split not feasible; full dataset exposed)",
                )
        else:
            # No sampling-unit column resolved: withhold raw outcome values using structure_only=True (E-P1-17)!
            for rel in tabular_rels:
                if Path(rel).suffix.lower() == ".xlsx":
                    continue
                prof = ptd.profile_table(workspace.data_dir / rel, structure_only=True)
                disc_profiles.append(prof)
                ledgers.append_look(
                    kind="PHASE_1_UNPARTITIONED_STRUCTURE_ONLY",
                    partition="raw_headers_only",
                    variables=[str(c.get("name")) for c in (prof.get("columns") or [])],
                    data_lineage_ids=[Path(rel).name],
                    result_visible=False,
                    summary=f"Structure-only scan of {Path(rel).name} (outcomes withheld pending unit_column clarification)",
                )

        design_facts_dict: dict[str, Any] = {
            "independent_unit": unit_col or "unspecified",
            "protocol_design_statements": [
                stmt
                for rec in design_records
                for stmt in (rec.get("design_statements") or [])
            ],
            "detected_units": sorted(
                {u for rec in design_records for u in (rec.get("detected_units") or [])}
            ),
            "instruments_and_products": sorted(
                {p for rec in design_records for p in (rec.get("instruments_and_products") or [])}
            ),
        }

        brief_md = build_facts_only_brief(
            design_facts=design_facts_dict,
            discovery_profiles=disc_profiles,
            provenance={
                "exposure_status": "PARTIAL"
                if any(d.get("exposure_status") == "PARTIAL" for d in design_records)
                else "COLD",
                "unopened_files": [r["asset_alias"] for r in inv_rows if r["category"] == "other"],
                "holdout_status": ledgers.derive_holdout_state()["status"],
            },
        )
        atomic_write_bytes(
            workspace.workspace_root / "01_DATA_ASSETS" / "FACTS_ONLY_BRIEF.md",
            brief_md.encode("utf-8"),
        )
        state["next_actions"] = [
            "FACTS_ONLY_BRIEF.md ready; authorize discovery providers or run resume to enter Phase 2."
        ]
        state_store.save(state)

    return state, _status_to_exit_code(state, registry)


def _list_rejected_control_messages(ws_root: Path) -> list[dict[str, str]]:
    rej_dir = ws_root / "_internal" / "control" / "rejected"
    if not rej_dir.is_dir():
        return []
    out: list[dict[str, str]] = []
    for f in sorted(rej_dir.glob("*.json")):
        try:
            obj = json.loads(f.read_text(encoding="utf-8"))
            err = str(obj.get("rejection_error") or "rejected") if isinstance(obj, dict) else "rejected"
        except (OSError, json.JSONDecodeError):
            err = "malformed_json"
        out.append({"file": f.name, "error": err})
    return out


def _consume_inbox_commands(
    ws_root: Path,
    state: dict[str, Any],
    state_store: StateStore,
    governance: PIGovernance,
    scheduler: DAGScheduler,
) -> tuple[bool, list[str], list[dict[str, str]]]:
    """Apply queued out-of-band pause or decide commands one file at a time with reject reporting (B-P1-10)."""
    paused_requested = False
    applied_notes: list[str] = []
    before_rej = {x["file"] for x in _list_rejected_control_messages(ws_root)}

    def _apply_one(cmd: dict[str, Any]) -> None:
        nonlocal paused_requested
        kind = str(cmd.get("command_kind", "")).lower()
        payload = cmd.get("payload") if isinstance(cmd.get("payload"), dict) else {}
        if kind == "pause":
            cur_st = str(state.get("project_status") or "")
            if cur_st == ProjectStatus.BLOCKED.value:
                # Never overwrite persistent BLOCKED status via queued pause (E-P1-22)
                applied_notes.append("Ignored queued pause because project_status is BLOCKED.")
                return
            paused_requested = True
            reason = str(payload.get("reason") or "Out-of-band pause command")
            if cur_st != ProjectStatus.PAUSED.value:
                state.setdefault("execution_disclosure", {})["pre_pause_status"] = cur_st
            state["project_status"] = ProjectStatus.PAUSED.value
            state["next_actions"] = [f"Paused ({reason}). Run 'resume' to continue."]
            applied_notes.append(f"Applied queued pause: {reason}")
        elif kind == "decide":
            did = str(payload.get("decision_id") or "").strip()
            raw_rep = payload.get("reply_text") if payload.get("reply_text") is not None else payload.get("choice")
            rep_verbatim = "" if raw_rep is None else str(raw_rep)
            opt = payload.get("chosen_option")
            src = str(payload.get("reply_source") or ReplySource.DIRECT_TERMINAL.value)
            exp_app = payload.get("explicit_approved")
            if not did or not rep_verbatim.strip():
                raise PIDecisionValidationError("Control decide message lacks decision_id or reply_text.")
            res = governance.record_decision_reply(
                state,
                decision_id=did,
                reply_text=rep_verbatim,
                chosen_option=opt,
                reply_source=src,
                scheduler=scheduler,
                explicit_approved=(exp_app if isinstance(exp_app, bool) else None),
            )
            applied_notes.append(str(res.get("confirmation_echo", f"Settled {did}")))
        else:
            raise ValueError(f"Unsupported control command_kind '{kind}'.")

    process_control_commands(ws_root, _apply_one)
    if applied_notes:
        state_store.save(state)
    newly_rejected = [x for x in _list_rejected_control_messages(ws_root) if x["file"] not in before_rej]
    return paused_requested, applied_notes, newly_rejected


def _archive_prior_version_dirs_preserving_ledgers(ws_root: Path, prev_label: str) -> Path:
    """Archive prior 00_PROJECT..09_HANDOFF dirs + stale DAG/freeze state safely inside archived_versions (R2-P2-1, R3-P1-4, E-P0-04)."""
    safe_label = re.sub(r"[^A-Za-z0-9._-]+", "_", str(prev_label or "prior").strip()).strip("._-") or "prior"
    if ".." in safe_label:
        safe_label = safe_label.replace("..", "_")
    ts_slug = re.sub(r"[^0-9A-Za-z]+", "", utc_now_iso())
    arch_parent = (ws_root / "_internal" / "archived_versions").resolve()
    arch_parent.mkdir(parents=True, exist_ok=True)

    candidate_name = f"{safe_label}_{ts_slug}"
    arch_dir = (arch_parent / candidate_name).resolve()
    suffix_idx = 2
    while arch_dir.exists():
        arch_dir = (arch_parent / f"{candidate_name}_{suffix_idx}").resolve()
        suffix_idx += 1
    if arch_dir.parent != arch_parent:
        raise OrchestrationError("Archive destination escaped _internal/archived_versions containment (E-P0-04).")

    arch_dir.mkdir(parents=False, exist_ok=False)
    for dname in EXPORT_ALLOWED_TOP_DIRS:
        src_dir = ws_root / dname
        if src_dir.is_dir():
            shutil.move(str(src_dir), str(arch_dir / dname))

    # Archive version-specific internal DAG, memory scan/report, and design/figure sidecars while keeping _internal/ledgers intact (R3-P1-4, E-P2)
    internal_arch = arch_dir / "_internal_state"
    for sidecar_name in (
        "dag_nodes.json",
        "memory_startup_scan.json",
        "memory_startup_pi_report.md",
        "released_memory_candidates.json",
        "design_freeze_digests.json",
        "verified_figure_aggregations.json",
        "confirmatory_family_locks.json",
    ):
        sidecar_path = ws_root / "_internal" / sidecar_name
        if sidecar_path.is_file():
            internal_arch.mkdir(parents=True, exist_ok=True)
            shutil.move(str(sidecar_path), str(internal_arch / sidecar_name))
    return arch_dir


# --- Subcommand Handlers ---


def cmd_doctor(args: argparse.Namespace) -> int:
    extra_cfg = _load_extra_config_json(args.config_json)
    cfg: dict[str, Any] = dict(extra_cfg)
    if args.allow_providers is not None:
        cfg["allow_providers"] = args.allow_providers
    else:
        cfg.setdefault("allow_providers", "gemini,claude,codex")
    cfg.setdefault("gemini_transport", args.gemini_transport)
    if args.codex_quota_exhausted:
        cfg["codex_quota_exhausted"] = True
    prov = cfg.setdefault("providers", {})
    if isinstance(prov, dict):
        g_cfg = prov.setdefault("gemini", {})
        if isinstance(g_cfg, dict) and args.gemini_model:
            g_cfg.setdefault("model", args.gemini_model)

    ws_path = Path(args.workspace).resolve() if args.workspace else None
    reg = AdapterRegistry(cfg, workspace_root=ws_path)
    probe = reg.probe_all()
    voices = reg.get_voice_count()

    data_ok: bool | None = None
    file_count: int | None = None
    if args.data_dir:
        dpath = Path(args.data_dir).resolve()
        data_ok = dpath.is_dir() and os.access(dpath, os.R_OK)
        if data_ok:
            wm = WorkspaceManager(dpath, ws_path)
            file_count = len(wm.iter_raw_files())

    report = {
        "skill_version": SKILL_VERSION,
        "python_version": platform.python_version(),
        "platform": sys.platform,
        "profiler_available": (SCRIPT_DIR / "profile_tabular_data.py").is_file(),
        "verified_family_voices": voices,
        "single_agent_fallback_active": voices <= 1,
        "data_dir_readable": data_ok,
        "raw_file_count": file_count,
        "providers": probe,
        "execution_disclosure": EXECUTION_DISCLOSURE_LINE,
    }
    lines = [
        f"ecology-discovery-promax ({SKILL_VERSION}) doctor probe (0 billable calls)",
        f"  Python: {report['python_version']} ({report['platform']}) | Verified family voices: {voices}",
    ]
    for pname, pinfo in probe.items():
        lines.append(
            f"  - {pname}: availability={pinfo.get('availability')} | transport={pinfo.get('transport')} "
            f"| family={pinfo.get('verified_family')} | consent={pinfo.get('consent_tier')}"
        )
    if data_ok is not None:
        lines.append(f"  Data directory readable: {data_ok} (raw_files={file_count})")
    lines.append(f"  {EXECUTION_DISCLOSURE_LINE}")
    _emit_output(report, as_json=args.json, human_lines=lines)
    return EXIT_OK


def cmd_start(args: argparse.Namespace) -> int:
    validated_req_proj_name = _validate_safe_project_label(args.project_name)
    data_dir = Path(args.data_dir).resolve()
    if not data_dir.is_dir():
        if getattr(args, "json", False):
            _emit_output(
                {"status": "ERROR", "error_type": "FileNotFoundError", "message": f"Data directory not found: {data_dir.name}"},
                as_json=True,
            )
        else:
            sys.stderr.write(f"Error: data directory not found: {data_dir.name}\n")
        return EXIT_ERROR

    extra_cfg = _load_extra_config_json(args.config_json)
    ws_root = Path(args.workspace).resolve() if args.workspace else resolve_default_workspace(data_dir)
    workspace = WorkspaceManager(data_dir, ws_root)
    workspace.ensure_base()

    ledgers = LedgerStore(ws_root)
    state_store = StateStore(ws_root, ledgers=ledgers)

    # Acquire CoordinatorLock BEFORE reading mutable state, config, or enabling memory (E-P1-14)!
    with CoordinatorLock(ws_root):
        resuming_existing = False
        prior_existing_state: dict[str, Any] | None = None
        proj_name = validated_req_proj_name
        if state_store.state_path.is_file():
            prior_existing_state = state_store.load()
            if not args.fresh_version and prior_existing_state.get("project_status") != ProjectStatus.COMPLETED.value:
                resuming_existing = True
            else:
                m = re.match(r"^v(\d+)$", str(prior_existing_state.get("project_name", "v01")).strip())
                if m and validated_req_proj_name == "v01":
                    proj_name = f"v{int(m.group(1)) + 1:02d}"
        proj_name = _validate_safe_project_label(proj_name)

        saved_cfg: dict[str, Any] = {}
        cfg_file = ws_root / "00_PROJECT" / "PROJECT_CONFIG.json"
        if resuming_existing and cfg_file.is_file():
            try:
                loaded_c = json.loads(cfg_file.read_text(encoding="utf-8"))
                if isinstance(loaded_c, dict):
                    saved_cfg = loaded_c
            except (OSError, json.JSONDecodeError):
                saved_cfg = {}

        merged_base: dict[str, Any] = dict(saved_cfg)
        merged_base.update(extra_cfg)

        allow_scripts = bool(
            args.allow_pilot_scripts is True
            or merged_base.get("pi_pilot_script_consent") is True
            or merged_base.get("allow_pilot_execution") is True
        )
        resolved_mode = ExecutionMode.from_any(args.mode or merged_base.get("mode") or "Standard").value
        requested_consent_tier = args.consent_tier or str(merged_base.get("default_consent_tier") or "BRIEF_AND_AGGREGATES")
        resolved_gemini_transport = args.gemini_transport or str(merged_base.get("gemini_transport") or "agy")
        resolved_gemini_model = args.gemini_model or "gemini-3.1-pro"
        resolved_claude_model = args.claude_model or "opus"
        resolved_memory_dir = str(Path(args.memory_dir).resolve()) if args.memory_dir else merged_base.get("memory_dir")

        # Always check raw-data baseline with force_rehash=True BEFORE initializing/resuming or mutating memory (B-P0-6, E-P1-16)
        if (
            prior_existing_state is not None
            and prior_existing_state.get("project_status") == ProjectStatus.BLOCKED.value
            and not args.rebaseline_raw
        ):
            _emit_output(
                {
                    "project_id": prior_existing_state["project_id"],
                    "status": "BLOCKED",
                    "project_status": ProjectStatus.BLOCKED.value,
                    "next_actions": prior_existing_state.get("next_actions", []),
                    "exit_code": EXIT_BLOCKED,
                },
                as_json=args.json,
                human_lines=["BLOCKED: workspace is blocked due to prior raw data modification/deletion. Pass --rebaseline-raw only if intentional."],
            )
            return EXIT_BLOCKED

        prior_baseline = _load_raw_baseline_manifest(ws_root, prior_existing_state)
        # A registered project whose raw baseline cannot be recovered must never silently adopt a new baseline (E-P1-16)!
        if (
            prior_existing_state is not None
            and prior_existing_state.get("data_versions")
            and prior_baseline is None
            and not args.rebaseline_raw
        ):
            prior_existing_state["project_status"] = ProjectStatus.BLOCKED.value
            prior_existing_state["next_actions"] = [
                "Raw-data baseline manifest is missing or unreadable for a registered project; "
                "pass --rebaseline-raw only after confirming the raw files are intentional (records a new data version)."
            ]
            state_store.save(prior_existing_state)
            _emit_output(
                {
                    "project_id": prior_existing_state.get("project_id", "UNINITIALIZED"),
                    "status": "BLOCKED",
                    "project_status": ProjectStatus.BLOCKED.value,
                    "reason": "RAW_BASELINE_MISSING",
                    "exit_code": EXIT_BLOCKED,
                },
                as_json=args.json,
                human_lines=["BLOCKED: raw-data baseline missing for registered project. Pass --rebaseline-raw only if intentional."],
            )
            return EXIT_BLOCKED
        raw_fp = workspace.fingerprint_raw_assets(
            prior_baseline,
            force_rehash=True,
            version_index=(len((prior_existing_state or {}).get("data_versions", [])) + 1),
        )
        if prior_baseline is not None and (raw_fp["modified_files"] or raw_fp["removed_files"]) and not args.rebaseline_raw:
            if prior_existing_state is not None:
                prior_existing_state["project_status"] = ProjectStatus.BLOCKED.value
                prior_existing_state["next_actions"] = [
                    f"Raw data changed unexpectedly: modified={raw_fp['modified_files']}, removed={raw_fp['removed_files']}"
                ]
                state_store.save(prior_existing_state)
            _emit_output(
                {
                    "project_id": (prior_existing_state or {}).get("project_id", "UNINITIALIZED"),
                    "status": "BLOCKED",
                    "project_status": ProjectStatus.BLOCKED.value,
                    "modified": raw_fp["modified_files"],
                    "removed": raw_fp["removed_files"],
                    "exit_code": EXIT_BLOCKED,
                },
                as_json=args.json,
                human_lines=[
                    f"BLOCKED: raw data modified or removed (modified={raw_fp['modified_files']}, removed={raw_fp['removed_files']})."
                ],
            )
            return EXIT_BLOCKED

        # Only turn on Long-Term Memory on disk when --enable-memory is explicitly passed on THIS command (R2-P1-10)
        mem_check = LongTermMemory(
            resolved_memory_dir,
            data_dir=data_dir,
            workspace_root=ws_root,
            enabled=(True if args.enable_memory is True else None),
        )
        mem_is_active = mem_check.is_enabled()
        # Persist resolved memory directory and store_id when opted in so later env changes cannot switch stores (E1-R2-P1-02)!
        persisted_memory_dir = (
            str(mem_check.memory_dir)
            if (mem_is_active or resolved_memory_dir is not None)
            else None
        )
        persisted_memory_store_id = (
            str((mem_check._load_index_raw(strict=False) or {}).get("store_id") or "")
            if mem_is_active
            else str(merged_base.get("memory_store_id") or "")
        )
        # Never silently adopt a replacement store identity on repeated start of the same project (E1-R2-P1-02 B)!
        prior_expected_store_id = str(saved_cfg.get("memory_store_id") or "").strip()
        prior_saved_mem_dir = str(saved_cfg.get("memory_dir") or "").strip()
        if (
            resuming_existing
            and mem_is_active
            and prior_expected_store_id
            and not args.memory_dir
            and persisted_memory_store_id.strip() != prior_expected_store_id
        ):
            raise OrchestrationError(
                f"Bound Long-Term Memory store_id changed ('{prior_expected_store_id}' -> "
                f"'{persisted_memory_store_id.strip() or 'MISSING'}'); pass an explicit --memory-dir to switch stores "
                "deliberately (E1-R2-P1-02)."
            )
        explicit_memory_store_switched = bool(
            resuming_existing
            and args.memory_dir
            and (
                (prior_expected_store_id and persisted_memory_store_id.strip() != prior_expected_store_id)
                or (prior_saved_mem_dir and str(persisted_memory_dir or "").strip() != prior_saved_mem_dir)
            )
        )

        _u_ids_early, _u_span_early, _u_type_early, _u_periods_early, resolved_canon_u_col = _extract_design_unit_meta_with_col(
            workspace,
            args.unit_column or merged_base.get("unit_column"),
        )
        effective_unit_col = args.unit_column or merged_base.get("unit_column") or resolved_canon_u_col

        cfg: dict[str, Any] = dict(merged_base)
        cfg.update(
            {
                "data_dir": str(data_dir),
                "mode": resolved_mode,
                "allow_providers": (
                    args.allow_providers
                    if args.allow_providers is not None
                    else merged_base.get("allow_providers", "")
                ),
                "default_consent_tier": requested_consent_tier,
                "allow_env_api_keys": args.allow_env_api_key or merged_base.get("allow_env_api_keys", ""),
                "pi_pilot_script_consent": allow_scripts,
                "allow_pilot_execution": allow_scripts,
                "gemini_transport": resolved_gemini_transport,
                "unit_column": effective_unit_col,
                "memory_dir": persisted_memory_dir,
                "memory_store_id": persisted_memory_store_id,
                "memory_enabled": mem_is_active,
            }
        )
        if args.codex_quota_exhausted:
            cfg["codex_quota_exhausted"] = True
        provs = cfg.setdefault("providers", {})
        if isinstance(provs, dict):
            g_p = provs.setdefault("gemini", {})
            if isinstance(g_p, dict):
                if args.gemini_transport is not None or "transport" not in g_p:
                    g_p["transport"] = resolved_gemini_transport
                if args.gemini_model is not None or "model" not in g_p:
                    g_p["model"] = resolved_gemini_model
            c_p = provs.setdefault("claude", {})
            if isinstance(c_p, dict):
                if args.claude_model is not None or "model" not in c_p:
                    c_p["model"] = resolved_claude_model

        if not resuming_existing and prior_existing_state is not None:
            _archive_prior_version_dirs_preserving_ledgers(
                ws_root,
                str(prior_existing_state.get("project_name", "v01")),
            )
            workspace.ensure_base()

        if resuming_existing:
            state = state_store.recover_from_crash_or_checkpoint()
        else:
            state = state_store.initialize(
                project_name=proj_name,
                project_root_rel="_RESEARCH_DISCOVERY",
                mode=resolved_mode,
                memory_dir=("configured" if (mem_is_active or cfg.get("memory_dir")) else None),
            )
            limits_init = BudgetLimits.for_mode(resolved_mode)
            atomic_write_json(ws_root / "00_PROJECT" / "RESOURCE_LIMITS.json", limits_init.to_dict())
            brief_init = (
                f"# Research Discovery Project Brief (`{state['project_id']}` — `{proj_name}`)\n\n"
                f"- **Execution Mode**: `{limits_init.mode}` (`max_agent_calls={limits_init.max_agent_calls}`, `falsification_reserve={limits_init.falsification_reserve_calls}`)\n"
                f"- **Execution Disclosure**: {EXECUTION_DISCLOSURE_LINE}\n"
            )
            atomic_write_bytes(ws_root / "00_PROJECT" / "PROJECT_BRIEF.md", brief_init.encode("utf-8"))

        if args.mode is not None and resuming_existing:
            limits_override = BudgetLimits.for_mode(resolved_mode)
            state.setdefault("resource_usage", {})["limits"] = limits_override.to_dict()
            atomic_write_json(ws_root / "00_PROJECT" / "RESOURCE_LIMITS.json", limits_override.to_dict())

        atomic_write_json(ws_root / "_internal" / "raw_asset_manifest.json", raw_fp)
        if not state.get("data_versions") or raw_fp["added_files"] or args.rebaseline_raw:
            state.setdefault("data_versions", []).append(raw_fp)

        governance = PIGovernance(ws_root, state_store=state_store, ledgers=ledgers)
        cur_pid = str(state.get("project_id") or "")

        # Gate ROW_LEVEL provider consent (global AND per-provider in --config-json) on scoped Decision G (R2-P0-2, R3-P1-4)
        any_row_level_requested = cfg.get("default_consent_tier") == "ROW_LEVEL"
        if isinstance(cfg.get("providers"), dict):
            for pmeta in cfg["providers"].values():
                if isinstance(pmeta, dict) and str(pmeta.get("consent_tier") or "").upper() == "ROW_LEVEL":
                    any_row_level_requested = True

        if any_row_level_requested:
            dec_g_row = PIGovernance.check_authorization(
                ledgers,
                category=DecisionCategory.DECISION_G,
                required_grant="ROW_LEVEL_CONSENT",
                target_id="PROVIDER_PACKETS",
                project_id=cur_pid,
            )
            if dec_g_row is None:
                if cfg.get("default_consent_tier") == "ROW_LEVEL":
                    cfg["default_consent_tier"] = "BRIEF_AND_AGGREGATES"
                if isinstance(cfg.get("providers"), dict):
                    for pmeta in cfg["providers"].values():
                        if isinstance(pmeta, dict) and str(pmeta.get("consent_tier") or "").upper() == "ROW_LEVEL":
                            pmeta["consent_tier"] = "BRIEF_AND_AGGREGATES"
                already_open_g = any(
                    isinstance(d, dict)
                    and d.get("category") == DecisionCategory.DECISION_G.value
                    and d.get("status", "PENDING") == "PENDING"
                    and "ROW_LEVEL_CONSENT" in (d.get("requested_grants") or [])
                    for d in state.get("pending_pi_decisions", [])
                )
                if not already_open_g:
                    governance.raise_decision(
                        state,
                        category=DecisionCategory.DECISION_G,
                        summary="ROW_LEVEL external provider sharing requested; held at BRIEF_AND_AGGREGATES pending scoped PI Decision G.",
                        questions_for_pi=[
                            "Do you authorize transmitting row-level unpublished project data to external model providers (ROW_LEVEL)?"
                        ],
                        options=[
                            {
                                "option_id": "Opt_Authorize_RowLevel",
                                "label": "Authorize ROW_LEVEL sharing",
                                "description": "Permit row-level excerpts in provider packets",
                                "cost_or_risk": "External provider exposure of row-level values",
                            },
                            {
                                "option_id": "Opt_HOLD",
                                "label": "Keep BRIEF_AND_AGGREGATES (HOLD)",
                                "description": "Restrict packets to sanitized design facts and discovery aggregates",
                                "cost_or_risk": "Zero row-level external transmission",
                            },
                        ],
                        requested_grants=["ROW_LEVEL_CONSENT"],
                        scope_ids=["PROVIDER_PACKETS"],
                    )

        # Gate --allow-env-api-key metered API billing on an approved Decision D (B-P1-13, R3-P1-4)
        if str(cfg.get("allow_env_api_keys") or "").strip():
            dec_d_api = PIGovernance.check_authorization(
                ledgers,
                category=DecisionCategory.DECISION_D,
                required_grant="PAID_API_KEY_CONSENT",
                project_id=cur_pid,
            )
            if dec_d_api is None:
                requested_keys_str = str(cfg.get("allow_env_api_keys")).strip()
                cfg["allow_env_api_keys"] = ""
                already_open_d = any(
                    isinstance(d, dict)
                    and d.get("category") == DecisionCategory.DECISION_D.value
                    and d.get("status", "PENDING") == "PENDING"
                    and "PAID_API_KEY_CONSENT" in (d.get("requested_grants") or [])
                    for d in state.get("pending_pi_decisions", [])
                )
                if not already_open_d:
                    governance.raise_decision(
                        state,
                        category=DecisionCategory.DECISION_D,
                        summary=f"Metered environment API key usage requested for '{requested_keys_str}'; held disabled pending PI Decision D.",
                        questions_for_pi=[
                            f"Do you authorize passing metered environment API keys to provider(s) '{requested_keys_str}'?"
                        ],
                        options=[
                            {
                                "option_id": "Opt_Authorize_ApiKey",
                                "label": "Authorize metered API key",
                                "description": f"Enable env API key forwarding for {requested_keys_str}",
                                "cost_or_risk": "Direct per-token API billing",
                            },
                            {
                                "option_id": "Opt_HOLD",
                                "label": "Keep API keys stripped (HOLD)",
                                "description": "Use local subscription login only without env API keys",
                                "cost_or_risk": "Zero metered env-key spend",
                            },
                        ],
                        requested_grants=["PAID_API_KEY_CONSENT"],
                        scope_ids=["ENV_API_KEYS"],
                    )

        atomic_write_json(ws_root / "00_PROJECT" / "PROJECT_CONFIG.json", cfg)
        workspace.plant_and_get_canary()

        registry = AdapterRegistry(cfg, workspace_root=ws_root)
        state["available_agents"] = registry.probe_all()

        former_store_placeholders: list[str] = []
        prior_reused_warnings: list[str] = list((state.get("memory_sync") or {}).get("reused_data_warnings") or [])
        authoritative_cached_scan: dict[str, Any] | None = None
        authoritative_pi_matches: list[str] = []
        authoritative_reused_warnings: list[str] = []
        if explicit_memory_store_switched:
            # Invalidate former store's record IDs while preserving historical exposure provenance (E1-R2-P1-02)!
            old_sw_matches = [str(r) for r in ((state.get("memory_sync") or {}).get("startup_pi_matches") or [])]
            former_store_placeholders = [
                r if (r.startswith("UNAVAILABLE_") or r == "HOST_DECLARED_MEMORY_EXPOSURE") else f"UNAVAILABLE_FORMER_STORE_MATCH_{idx_sw:03d}"
                for idx_sw, r in enumerate(old_sw_matches, start=1)
            ]
            state.setdefault("memory_sync", {})["startup_pi_matches"] = list(former_store_placeholders)
            for stale_sc in ("memory_startup_scan.json", "memory_startup_pi_report.md"):
                (ws_root / "_internal" / stale_sc).unlink(missing_ok=True)
            if (state.get("frozen_proposals") or {}).get("cycle_1_closed") is not True:
                (ws_root / "_internal" / "released_memory_candidates.json").unlink(missing_ok=True)

        if mem_check.is_enabled() and (not resuming_existing or explicit_memory_store_switched):
            hdr_vars, tot_rows, scanned_names = _scan_structure_headers_and_rows(workspace)
            if scanned_names and not resuming_existing:
                ledgers.append_look(
                    kind="PHASE0_STRUCTURE_ONLY_HEADER_SCAN",
                    partition="raw_headers_only",
                    variables=[],
                    data_lineage_ids=scanned_names,
                    result_visible=False,
                    summary="Phase 0 structure-only header scan for PI startup memory matching (outcomes withheld).",
                )
            unit_ids_found, temporal_span_found, detected_utype, periods_cnt = _extract_design_unit_meta(
                workspace,
                str(cfg.get("unit_column") or "") or None,
            )
            ds_mem_prof = build_dataset_memory_profile(
                hdr_vars,
                row_count=tot_rows,
                unit_ids=unit_ids_found,
                independent_unit_type=detected_utype,
                n_independent_units=(len(unit_ids_found) if unit_ids_found else None),
                temporal_periods=periods_cnt,
                temporal_span=temporal_span_found,
                explicit_unit_column=(str(cfg.get("unit_column") or "") or None),
            )
            tabular_shas = [
                str(m["sha256"])
                for rel_k, m in (raw_fp.get("files") or {}).items()
                if isinstance(m, dict)
                and m.get("sha256")
                and Path(str(rel_k)).suffix.lower() in {".csv", ".tsv", ".xlsx"}
            ]
            mem_scan = mem_check.startup_scan_for_pi(
                ds_mem_prof,
                asset_fingerprint={
                    "manifest_sha256": raw_fp["manifest_sha256"],
                    "file_hashes": [m["sha256"] for m in raw_fp.get("files", {}).values()],
                    "tabular_file_hashes": tabular_shas,
                    "row_count": tot_rows,
                    "unit_ids": unit_ids_found,
                    "temporal_span": temporal_span_found,
                    "resolved_concepts": list((ds_mem_prof.get("resolved_concepts") or {}).keys()),
                },
                current_project_id=state["project_id"],
                workspace_root=ws_root,
            )
            # Explicit allow-list for pre-freeze startup cache (withholds question statements, anomaly narratives & rejection prose, E-P1-12)!
            q_allow_keys = {
                "record_id",
                "table",
                "confidentiality",
                "verdict",
                "satisfied",
                "missing",
                "uncertain",
                "rarity_score",
                "dataset_independence",
            }
            anom_allow_keys = {"record_id", "verdict", "satisfied", "missing", "uncertain", "rarity_score"}
            trap_allow_keys = {"record_id", "advisory_kind", "scope_limits"}
            sanitized_q_matches = [
                {mk: mv for mk, mv in m.items() if mk in q_allow_keys}
                for m in (mem_scan.get("question_matches") or [])
                if isinstance(m, dict)
            ]
            cached_scan_payload = {
                "enabled": bool(mem_scan.get("enabled", True)),
                "memory_store_id": str(mem_scan.get("memory_store_id") or ""),
                "current_project_id": mem_scan.get("current_project_id"),
                "independence_check": mem_scan.get("independence_check") or {},
                "question_matches": sanitized_q_matches,
                "matched_questions": list(sanitized_q_matches),
                "anomaly_matches": [
                    {ak: av for ak, av in am.items() if ak in anom_allow_keys}
                    for am in (mem_scan.get("anomaly_matches") or [])
                    if isinstance(am, dict)
                ],
                "trap_advisories": [
                    {tk: tv for tk, tv in tr.items() if tk in trap_allow_keys}
                    for tr in (mem_scan.get("trap_advisories") or [])
                    if isinstance(tr, dict)
                ],
                "pi_report_relpath": mem_scan.get("pi_report_relpath"),
            }
            atomic_write_json(ws_root / "_internal" / "memory_startup_scan.json", cached_scan_payload)
            ind_chk = mem_scan.get("independence_check") or {}
            if ind_chk.get("status") == "NOT_INDEPENDENT":
                existing_orig_tids = {
                    str(lk.get("task_id") or "")
                    for lk in ledgers.read_all("looks")
                    if lk.get("kind") == "INHERITED_PRIOR_PROJECT_LOOK"
                }
                existing_unres_cnt = sum(
                    1
                    for lk in ledgers.read_all("looks")
                    if lk.get("kind") == "INHERITED_PRIOR_PROJECT_LOOK"
                    and str(lk.get("task_id") or "") == "ORIG_LOOK:LEGACY_AGGREGATE_UNRESOLVED"
                )
                inh_events = [ev for ev in (ind_chk.get("inherited_look_events") or []) if isinstance(ev, dict)]
                inh_cnt = int(ind_chk.get("inherited_looks", len(inh_events)))
                if inh_events:
                    for idx_inh, ev_inh in enumerate(inh_events, start=1):
                        safe_lid = str(ev_inh.get("look_id") or f"PRIOR_LOOK_{idx_inh:04d}")
                        orig_tid = f"ORIG_LOOK:{safe_lid}"
                        if orig_tid in existing_orig_tids:
                            continue
                        existing_orig_tids.add(orig_tid)
                        ledgers.append_look(
                            kind="INHERITED_PRIOR_PROJECT_LOOK",
                            partition=str(ev_inh.get("partition") or "discovery"),
                            variables=list(ev_inh.get("variables") or ["*"]),
                            data_lineage_ids=list(ev_inh.get("data_lineage_ids") or ["discovery"]),
                            task_id=orig_tid,
                            result_visible=True,
                            summary=f"Inherited prior-project look {idx_inh}/{len(inh_events)} ({safe_lid}) from overlapping dataset in Long-Term Memory (D46).",
                        )
                # Use reconciled lower-bound unresolved_aggregate_looks gap instead of adding agg_floor to identifiable events (E-P0-05 D)!
                unresolved_agg = int(ind_chk.get("unresolved_aggregate_looks", max(0, inh_cnt - len(inh_events))))
                if unresolved_agg == 0 and ind_chk.get("exposure_unknown") and not inh_events:
                    unresolved_agg = 1
                add_unres = max(0, unresolved_agg - existing_unres_cnt)
                for idx_inh in range(1, add_unres + 1):
                    ledgers.append_look(
                        kind="INHERITED_PRIOR_PROJECT_LOOK",
                        partition="all",
                        variables=["*"],
                        data_lineage_ids=["*"],
                        task_id="ORIG_LOOK:LEGACY_AGGREGATE_UNRESOLVED",
                        result_visible=True,
                        visibility_status="PENDING",
                        summary=(
                            f"Inherited unresolved aggregate prior-project exposure {idx_inh}/{add_unres} "
                            "(exposure_unknown=true; original event IDs, variables and dataset version unavailable; "
                            "unseen-data determinations stay blocked until resolved) (D46)."
                        ),
                    )
            state["memory_sync"]["enabled"] = True
            state["memory_sync"]["memory_dir_configured"] = True
            new_match_ids = [m["record_id"] for m in (mem_scan.get("question_matches") or []) if m.get("record_id")]
            merged_matches: list[str] = []
            for mid_item in [*former_store_placeholders, *new_match_ids]:
                if mid_item not in merged_matches:
                    merged_matches.append(mid_item)
            state["memory_sync"]["startup_pi_matches"] = merged_matches
            merged_warns: list[str] = []
            for w_item in [*prior_reused_warnings, *(ind_chk.get("warnings") or [])]:
                if w_item and w_item not in merged_warns:
                    merged_warns.append(w_item)
            state["memory_sync"]["reused_data_warnings"] = merged_warns
            authoritative_cached_scan = dict(cached_scan_payload)
            authoritative_pi_matches = list(merged_matches)
            authoritative_reused_warnings = list(merged_warns)
        elif not mem_check.is_enabled():
            state["memory_sync"]["enabled"] = False

        state_store.save(state)

        scheduler = DAGScheduler(workspace_root=ws_root)
        pilot_runner = PilotRunner(workspace, state_store, ledgers=ledgers)
        packager = HandoffPackager(workspace, state_store, ledgers=ledgers)

        controller = _try_instantiate_phase_controller(
            workspace=workspace,
            state_store=state_store,
            ledgers=ledgers,
            registry=registry,
            scheduler=scheduler,
            memory=mem_check,
            governance=governance,
            pilot_runner=pilot_runner,
            packager=packager,
            config=cfg,
        )
        # Always supply initialized state when PhaseController is absent so offline Phase 0-1 fallback never crashes (E-P0-08)!
        pass_state_to_driver = (
            state
            if (resuming_existing or controller is None or not hasattr(controller, "run_autonomous_pipeline"))
            else None
        )
        state, exit_code = _run_phase_controller_or_local_phase1(
            controller=controller,
            state=pass_state_to_driver,
            workspace=workspace,
            state_store=state_store,
            ledgers=ledgers,
            registry=registry,
            config=cfg,
            project_name=proj_name,
            mode=resolved_mode,
            max_phase=int(args.advance_to_phase),
        )
        if authoritative_cached_scan is not None:
            # Preserve cmd_start's full CSV/TSV/XLSX unit-ID + temporal-span reuse scan and E-P1-12 allow-list scrubbing
            # so PhaseController's header-only fallback never overwrites _internal/memory_startup_scan.json!
            authoritative_cached_scan["current_project_id"] = state["project_id"]
            atomic_write_json(ws_root / "_internal" / "memory_startup_scan.json", authoritative_cached_scan)
            ms_post = state.setdefault("memory_sync", {})
            ms_post["enabled"] = True
            ms_post["memory_dir_configured"] = True
            comb_matches: list[str] = []
            for mid_p in [*authoritative_pi_matches, *(ms_post.get("startup_pi_matches") or [])]:
                if mid_p and mid_p not in comb_matches:
                    comb_matches.append(str(mid_p))
            ms_post["startup_pi_matches"] = comb_matches
            comb_warns: list[str] = []
            for w_p in [*authoritative_reused_warnings, *(ms_post.get("reused_data_warnings") or [])]:
                if w_p and w_p not in comb_warns:
                    comb_warns.append(str(w_p))
            ms_post["reused_data_warnings"] = comb_warns
            state_store.save(state)

    payload = {
        "project_id": state["project_id"],
        "project_name": state["project_name"],
        "current_phase": state["current_phase"],
        "project_status": state["project_status"],
        "verified_voices": registry.get_voice_count(),
        "pending_host_packets": registry.list_pending_host_packets(),
        "pending_pi_decisions": state.get("pending_pi_decisions", []),
        "exit_code": exit_code,
        "execution_disclosure": EXECUTION_DISCLOSURE_LINE,
    }
    lines = [
        EXECUTION_DISCLOSURE_LINE,
        f"Project {state['project_id']} ({state['project_name']}) -> phase={state['current_phase']}, status={state['project_status']}, exit={exit_code}",
    ]
    _emit_output(payload, as_json=args.json, human_lines=lines)
    return exit_code


def cmd_status(args: argparse.Namespace) -> int:
    ws_root, _, cfg = _resolve_workspace_and_config(args.workspace, args.data_dir)
    store = StateStore(ws_root)
    state = store.load()
    reg = AdapterRegistry(cfg, workspace_root=ws_root)
    pending_host = reg.list_pending_host_packets()
    queued_ctrl = poll_control_commands(ws_root, consume=False)
    rejected_ctrl = _list_rejected_control_messages(ws_root)

    summary = {
        "project_id": state["project_id"],
        "project_name": state["project_name"],
        "current_phase": state["current_phase"],
        "project_status": state["project_status"],
        "epistemic_ledger_summary": state["epistemic_ledger_summary"],
        "reserved_validation_data": state["reserved_validation_data"],
        "candidate_questions_count": len(state.get("candidate_questions", [])),
        "pending_pi_decisions": state.get("pending_pi_decisions", []),
        "pending_host_packets": pending_host,
        "queued_control_items": len(queued_ctrl),
        "rejected_control_items": rejected_ctrl,
        "next_actions": state.get("next_actions", []),
        "execution_disclosure": state.get("execution_disclosure", {}),
    }
    lines = [
        f"Project: {state['project_id']} ({state['project_name']}) | Phase: {state['current_phase']} | Status: {state['project_status']}",
        f"Looks taken: {state['epistemic_ledger_summary'].get('total_looks', 0)} | Pilots: {len(state.get('pilot_experiments', []))} | Holdout: {state['reserved_validation_data'].get('status')}",
        f"Candidates: {len(state.get('candidate_questions', []))} | Pending PI decisions: {len(state.get('pending_pi_decisions', []))} | Pending host packets: {len(pending_host)}",
    ]
    if rejected_ctrl:
        lines.append(f"Warning: {len(rejected_ctrl)} rejected control message(s) in _internal/control/rejected/.")
    lines.append(EXECUTION_DISCLOSURE_LINE)
    _emit_output(summary, as_json=args.json, human_lines=lines)
    return EXIT_OK


def cmd_resume(args: argparse.Namespace) -> int:
    ws_root, data_dir, cfg = _resolve_workspace_and_config(args.workspace, args.data_dir)
    cfg = _merge_resume_runtime_config(cfg, _load_extra_config_json(getattr(args, "config_json", None)))
    workspace = WorkspaceManager(data_dir, ws_root)
    ledgers = LedgerStore(ws_root)
    state_store = StateStore(ws_root, ledgers=ledgers)
    scheduler = DAGScheduler(workspace_root=ws_root)
    governance = PIGovernance(ws_root, state_store=state_store, ledgers=ledgers)
    pilot_runner = PilotRunner(workspace, state_store, ledgers=ledgers)
    packager = HandoffPackager(workspace, state_store, ledgers=ledgers)

    with CoordinatorLock(ws_root):
        state = state_store.recover_from_crash_or_checkpoint(
            checkpoint_id=args.checkpoint,
            new_coordinator=args.coordinator,
        )

        if state.get("project_status") == ProjectStatus.BLOCKED.value and not args.rebaseline_raw:
            _emit_output(
                {
                    "project_id": state["project_id"],
                    "current_phase": state["current_phase"],
                    "project_status": ProjectStatus.BLOCKED.value,
                    "next_actions": state.get("next_actions", []),
                    "exit_code": EXIT_BLOCKED,
                },
                as_json=args.json,
                human_lines=["BLOCKED: workspace remains blocked due to raw data modification or deletion."],
            )
            return EXIT_BLOCKED

        # Mandatory raw-data integrity verification BEFORE processing queued inbox pause so altered raw files are never bypassed (E-P1-16)!
        baseline = _load_raw_baseline_manifest(ws_root, state)
        if baseline is None and state.get("data_versions") and not args.rebaseline_raw:
            state["project_status"] = ProjectStatus.BLOCKED.value
            state["next_actions"] = [
                "Raw data integrity failure on resume: authoritative raw_asset_manifest.json is missing or corrupted."
            ]
            state_store.save(state)
            _emit_output(
                {
                    "project_id": state["project_id"],
                    "current_phase": state["current_phase"],
                    "project_status": ProjectStatus.BLOCKED.value,
                    "exit_code": EXIT_BLOCKED,
                },
                as_json=args.json,
                human_lines=["BLOCKED on resume: authoritative raw-asset baseline manifest is missing or corrupted."],
            )
            return EXIT_BLOCKED
        if (baseline is not None or args.rebaseline_raw or state.get("data_versions")) and not data_dir.is_dir():
            state["project_status"] = ProjectStatus.BLOCKED.value
            state["next_actions"] = [
                f"Raw data integrity failure on resume: bound data_dir '{data_dir}' is missing or deleted."
            ]
            state_store.save(state)
            _emit_output(
                {
                    "project_id": state["project_id"],
                    "current_phase": state["current_phase"],
                    "project_status": ProjectStatus.BLOCKED.value,
                    "removed": sorted(((baseline or {}).get("files") or {}).keys()),
                    "exit_code": EXIT_BLOCKED,
                },
                as_json=args.json,
                human_lines=[f"BLOCKED on resume: raw data directory '{data_dir}' is missing or deleted."],
            )
            return EXIT_BLOCKED
        if (baseline is not None or args.rebaseline_raw) and data_dir.is_dir():
            latest_fp = workspace.fingerprint_raw_assets(
                baseline,
                force_rehash=True,
                version_index=len(state.get("data_versions", [])) + 1,
            )
            if baseline is not None and (latest_fp["modified_files"] or latest_fp["removed_files"]) and not args.rebaseline_raw:
                state["project_status"] = ProjectStatus.BLOCKED.value
                state["next_actions"] = [
                    f"Raw data integrity failure on resume: modified={latest_fp['modified_files']}, removed={latest_fp['removed_files']}"
                ]
                state_store.save(state)
                _emit_output(
                    {
                        "project_id": state["project_id"],
                        "current_phase": state["current_phase"],
                        "project_status": ProjectStatus.BLOCKED.value,
                        "modified": latest_fp["modified_files"],
                        "removed": latest_fp["removed_files"],
                        "exit_code": EXIT_BLOCKED,
                    },
                    as_json=args.json,
                    human_lines=[
                        f"BLOCKED on resume: raw data modified={latest_fp['modified_files']}, removed={latest_fp['removed_files']}."
                    ],
                )
                return EXIT_BLOCKED
            if baseline is None or latest_fp["added_files"] or args.rebaseline_raw:
                atomic_write_json(ws_root / "_internal" / "raw_asset_manifest.json", latest_fp)
                if args.rebaseline_raw and state.get("project_status") == ProjectStatus.BLOCKED.value:
                    state["project_status"] = PHASE_DEFAULT_STATUS.get(
                        str(state.get("current_phase")),
                        ProjectStatus.DATA_AUDIT.value,
                    )
                state.setdefault("data_versions", []).append(
                    {
                        "version_id": latest_fp["version_id"],
                        "recorded_utc": latest_fp["recorded_utc"],
                        "file_count": latest_fp["file_count"],
                        "manifest_sha256": latest_fp["manifest_sha256"],
                        "files": latest_fp["files"],
                        "added_files": latest_fp["added_files"],
                        "modified_files": latest_fp["modified_files"],
                    }
                )
                state_store.save(state)
            elif latest_fp.get("mtime_touched_only"):
                updated_base = dict(baseline)
                if isinstance(updated_base.get("files"), dict):
                    updated_files = dict(updated_base["files"])
                    for rel_touch in latest_fp["mtime_touched_only"]:
                        if rel_touch in updated_files and rel_touch in latest_fp["files"]:
                            entry_cp = dict(updated_files[rel_touch])
                            entry_cp["mtime_ns"] = latest_fp["files"][rel_touch]["mtime_ns"]
                            updated_files[rel_touch] = entry_cp
                    updated_base["files"] = updated_files
                    atomic_write_json(ws_root / "_internal" / "raw_asset_manifest.json", updated_base)

        paused_hit, inbox_notes, inbox_rejected = _consume_inbox_commands(
            ws_root, state, state_store, governance, scheduler
        )
        if paused_hit:
            _emit_output(
                {
                    "project_id": state["project_id"],
                    "project_status": state["project_status"],
                    "notes": inbox_notes,
                    "inbox_rejected": inbox_rejected,
                },
                as_json=args.json,
                human_lines=[f"Paused per control inbox: {inbox_notes}"],
            )
            return EXIT_OK

        if state["project_status"] == ProjectStatus.PAUSED.value:
            disc = state.get("execution_disclosure") or {}
            saved_pre = str(disc.get("pre_pause_status") or "").strip()
            has_pending_pi = bool(state.get("pending_pi_decisions"))
            has_work = bool(state.get("pending_tasks") or state.get("running_tasks"))
            if has_pending_pi and not has_work:
                state["project_status"] = ProjectStatus.WAITING_FOR_PI.value
            elif saved_pre and saved_pre not in {ProjectStatus.PAUSED.value, ProjectStatus.WAITING_FOR_PI.value, ProjectStatus.BLOCKED.value}:
                state["project_status"] = saved_pre
            else:
                state["project_status"] = PHASE_DEFAULT_STATUS.get(
                    str(state.get("current_phase")),
                    ProjectStatus.SCIENTIFIC_DISCUSSION.value,
                )
            state_store.save(state)

        registry = AdapterRegistry(cfg, workspace_root=ws_root)
        mem = LongTermMemory(
            cfg.get("memory_dir"),
            data_dir=(data_dir if data_dir.is_dir() else None),
            workspace_root=ws_root,
        )
        expected_store_id = str(cfg.get("memory_store_id") or "").strip()
        if expected_store_id and mem.is_enabled():
            actual_store_id = str((mem._load_index_raw(strict=False) or {}).get("store_id") or "").strip()
            if actual_store_id != expected_store_id:
                raise OrchestrationError(
                    f"Bound Long-Term Memory store_id changed ('{expected_store_id}' -> '{actual_store_id or 'MISSING'}'); "
                    "pass explicit --memory-dir on start to switch stores (E1-R2-P1-02)."
                )
        # Drop cached startup matches whose memory records were purged/superseded/closed OR come from a different store_id (E-P1-12, E1-R2-P1-02)!
        ms_resume = state.get("memory_sync")
        actual_live_store_id = (
            str((mem._load_index_raw(strict=False) or {}).get("store_id") or "").strip()
            if mem.is_enabled()
            else ""
        )
        scan_cache_p = ws_root / "_internal" / "memory_startup_scan.json"
        scan_cache: dict[str, Any] | None = None
        if scan_cache_p.is_file():
            try:
                loaded_sc = json.loads(scan_cache_p.read_text(encoding="utf-8"))
                if isinstance(loaded_sc, dict):
                    scan_cache = loaded_sc
            except (OSError, json.JSONDecodeError):
                scan_cache = None
        scan_store_mismatch = bool(
            scan_cache is not None
            and (
                not actual_live_store_id
                or str(scan_cache.get("memory_store_id") or "").strip() != actual_live_store_id
            )
        )
        if isinstance(ms_resume, dict) and (ms_resume.get("startup_pi_matches") or scan_store_mismatch):
            live_mem_ids: set[str] = set()
            if mem.is_enabled() and not scan_store_mismatch:
                for tbl_r in ("scientific_questions", "data_gaps", "research_opportunities"):
                    for rec_r in mem.active_records(tbl_r, current_project_id=str(state.get("project_id") or "") or None):
                        rid_r = str(rec_r.get("record_id") or "").strip()
                        if rid_r:
                            live_mem_ids.add(rid_r)
            old_matches = [str(r) for r in (ms_resume.get("startup_pi_matches") or [])]
            kept_matches = [
                r
                if (r in live_mem_ids or r.startswith("UNAVAILABLE_") or r == "HOST_DECLARED_MEMORY_EXPOSURE")
                else f"UNAVAILABLE_MEMORY_MATCH_{i_m:03d}"
                for i_m, r in enumerate(old_matches, start=1)
            ]
            if kept_matches != old_matches or scan_store_mismatch:
                ms_resume["startup_pi_matches"] = kept_matches
                if isinstance(scan_cache, dict):
                    for qm_key in ("question_matches", "matched_questions"):
                        if isinstance(scan_cache.get(qm_key), list):
                            scan_cache[qm_key] = [
                                m
                                for m in scan_cache[qm_key]
                                if isinstance(m, dict) and str(m.get("record_id") or "") in live_mem_ids
                            ]
                    atomic_write_json(scan_cache_p, scan_cache)
                state_store.save(state)
        controller = _try_instantiate_phase_controller(
            workspace=workspace,
            state_store=state_store,
            ledgers=ledgers,
            registry=registry,
            scheduler=scheduler,
            memory=mem,
            governance=governance,
            pilot_runner=pilot_runner,
            packager=packager,
            config=cfg,
        )
        state, exit_code = _run_phase_controller_or_local_phase1(
            controller=controller,
            state=state,
            workspace=workspace,
            state_store=state_store,
            ledgers=ledgers,
            registry=registry,
            config=cfg,
            project_name=str(state.get("project_name", "v01")),
            mode=str(cfg.get("mode", "Standard")),
            max_phase=int(args.advance_to_phase),
        )

    payload = {
        "project_id": state["project_id"],
        "current_phase": state["current_phase"],
        "project_status": state["project_status"],
        "epistemic_ledger_summary": state["epistemic_ledger_summary"],
        "inbox_applied": inbox_notes,
        "inbox_rejected": inbox_rejected,
        "exit_code": exit_code,
    }
    human = [
        f"Resumed {state['project_id']} -> phase={state['current_phase']}, status={state['project_status']}, looks={state['epistemic_ledger_summary'].get('total_looks', 0)}"
    ]
    if inbox_rejected:
        human.append(f"Rejected control inbox items: {inbox_rejected}")
    _emit_output(payload, as_json=args.json, human_lines=human)
    return exit_code


def cmd_disagreements(args: argparse.Namespace) -> int:
    ws_root, _, _ = _resolve_workspace_and_config(args.workspace, args.data_dir)
    state = StateStore(ws_root).load()
    items = list(state.get("unresolved_disagreements") or [])
    if args.question:
        q_target = args.question.strip()
        items = [d for d in items if isinstance(d, dict) and str(d.get("question_id")) == q_target]

    payload = {
        "project_id": state["project_id"],
        "count": len(items),
        "unresolved_disagreements": items,
    }
    lines = [f"Open disagreements ({len(items)}):"]
    for idx, item in enumerate(items, start=1):
        lines.append(f"  {idx}. [{item.get('question_id', 'GLOBAL')}] {item.get('summary', json.dumps(item, ensure_ascii=False))}")
    if not items:
        lines.append("  None recorded.")
    _emit_output(payload, as_json=args.json, human_lines=lines)
    return EXIT_OK


def cmd_explore(args: argparse.Namespace) -> int:
    if args.confirm_holdout and args.independent_data_dir:
        raise OrchestrationError("--confirm-holdout and --independent-data-dir are mutually exclusive (R2-P2-4).")

    ws_root, data_dir, cfg = _resolve_workspace_and_config(args.workspace, args.data_dir)
    workspace = WorkspaceManager(data_dir, ws_root)
    ledgers = LedgerStore(ws_root)
    state_store = StateStore(ws_root, ledgers=ledgers)
    pilot_runner = PilotRunner(workspace, state_store, ledgers=ledgers)

    with CoordinatorLock(ws_root):
        state = state_store.load()
        if state.get("project_status") == ProjectStatus.BLOCKED.value:
            raise RawDataModifiedError("Workspace is BLOCKED due to raw data modification or deletion.")
        usage = state.get("resource_usage") or {}
        limits = BudgetLimits.from_dict(usage.get("limits") or BudgetLimits.for_mode("Standard").to_dict())
        wall_used = float(usage.get("wall_clock_s", 0.0))
        pilot_cpu_used = float(usage.get("pilot_cpu_s", 0.0))
        is_confirmatory = bool(args.confirm_holdout or args.independent_data_dir)
        executed_pilots_cnt = len(
            [
                t
                for t in ledgers.get_latest_pilot_experiments()
                if t.get("status") not in {"REGISTERED_PLAN", "PLANNED_UNEXECUTED"}
                and str(t.get("partition") or "discovery") == "discovery"
            ]
        )
        wall_remaining = float(limits.max_wall_clock_s) - wall_used
        cpu_remaining = float(limits.max_wall_clock_s) - pilot_cpu_used
        rem_allowance_s = min(wall_remaining, cpu_remaining)
        if (
            not args.register_plan_only
            and (
                rem_allowance_s < 1.0
                or (not is_confirmatory and executed_pilots_cnt >= limits.max_pilot_tests)
            )
        ):
            gov = PIGovernance(ws_root, state_store=state_store, ledgers=ledgers)
            existing_d = next(
                (
                    d
                    for d in state.get("pending_pi_decisions", [])
                    if isinstance(d, dict)
                    and d.get("category") == DecisionCategory.DECISION_D.value
                    and d.get("status", "PENDING") == "PENDING"
                    and "BUDGET_EXPAND" in (d.get("requested_grants") or [])
                    # Unscoped budget decisions are NOT treated as pilot-applicable; require explicit PILOT_BUDGET/GLOBAL/question scope (E-P1-21)!
                    and (
                        "PILOT_BUDGET" in (d.get("scope_ids") or [])
                        or "GLOBAL" in (d.get("scope_ids") or [])
                        or (args.question and args.question in (d.get("scope_ids") or []))
                    )
                ),
                None,
            )
            if existing_d is not None:
                dec_id = str(existing_d["decision_id"])
            else:
                rec, _ = gov.raise_decision(
                    state,
                    category=DecisionCategory.DECISION_D,
                    summary="Pilot test count or wall-clock/CPU budget reached 100% cap; running additional pilots requires PI Decision D.",
                    questions_for_pi=["Do you authorize expanding the pilot test / CPU budget?"],
                    options=[
                        {"option_id": "Opt_Expand", "label": "Expand budget", "description": "Double pilot & wall-clock caps"},
                        {"option_id": "Opt_HOLD", "label": "Keep cap (HOLD)", "description": "Stop opening additional pilots"},
                    ],
                    requested_grants=["BUDGET_EXPAND"],
                    scope_ids=["PILOT_BUDGET"],
                )
                dec_id = rec.decision_id
            _emit_output(
                {"status": "BUDGET_GATED", "decision_id": dec_id},
                as_json=args.json,
                human_lines=[f"Pilot budget limit reached; see {dec_id} in PENDING_DECISIONS.md."],
            )
            return EXIT_WAITING_FOR_PI

        known_cands = {
            str(q.get("question_id")): q
            for q in state.get("candidate_questions", [])
            if isinstance(q, dict) and q.get("question_id")
        }

        target_partition = (
            "independent"
            if args.independent_data_dir
            else ("holdout" if args.confirm_holdout else "discovery")
        )
        custom_code = Path(args.script_file).read_text(encoding="utf-8") if args.script_file else None

        # On confirmatory execution (not --register-plan-only), load the pre-registered plan & script and enforce exact CLI digest parity (R2-P1-1, E-P1-18)
        if is_confirmatory and not args.register_plan_only:
            reg_plan_dict, locked_script_code = pilot_runner.load_registered_plan(
                partition=target_partition,
                test_id=args.test_id,
                question_id=args.question,
                project_id=str(state.get("project_id") or ""),
            )
            if custom_code is not None and sha256_text(custom_code) != sha256_text(locked_script_code):
                raise HoldoutViolationError(
                    "Confirmatory --script-file SHA-256 mismatches pre-registered locked script; "
                    "confirmatory replacement scripts are forbidden (E-P1-18)."
                )
            spec_dict = dict(reg_plan_dict)
            spec_dict.pop("plan_revision", None)
            spec_dict.pop("run_revision", None)
            if args.pilot_spec_json:
                caller_spec = _load_extra_config_json(args.pilot_spec_json)
                caller_spec.pop("plan_revision", None)
                caller_spec.pop("run_revision", None)
                caller_spec.setdefault("test_id", reg_plan_dict["test_id"])
                caller_spec["partition"] = target_partition
                locked_fields = (
                    "test_id",
                    "question_id",
                    "hypothesis",
                    "competing_explanations",
                    "expected_observations",
                    "primary_metric",
                    "data_requirements",
                    "negative_control",
                    "validation_design",
                    "stop_condition",
                    "parent_test_id",
                    "estimand_version",
                    "decision_rule",
                    "expected_direction",
                    "equivalence_bound",
                    "table_name",
                    "driver_col",
                    "response_col",
                    "target_level",
                    "block_col",
                )
                for lf in locked_fields:
                    if lf in caller_spec and caller_spec[lf] is not None and lf in reg_plan_dict:
                        if caller_spec[lf] != reg_plan_dict[lf]:
                            raise HoldoutViolationError(
                                f"Confirmatory execution cannot modify frozen registered field '{lf}' "
                                f"(registered={reg_plan_dict[lf]!r}, supplied={caller_spec[lf]!r})."
                            )
            for opt_k, opt_v in (
                ("table_name", args.table_name),
                ("driver_col", args.driver_col),
                ("response_col", args.response_col),
                ("target_level", args.target_level),
            ):
                if opt_v and reg_plan_dict.get(opt_k) and str(opt_v) != str(reg_plan_dict.get(opt_k)):
                    raise HoldoutViolationError(
                        f"Confirmatory execution cannot override frozen registered '{opt_k}' "
                        f"(registered={reg_plan_dict.get(opt_k)!r}, supplied={opt_v!r})."
                    )
            run_code = locked_script_code
        else:
            if args.pilot_spec_json:
                spec_dict = _load_extra_config_json(args.pilot_spec_json)
                # Strip any caller-supplied plan_revision/run_revision so revisions come solely from tests.jsonl (R2-P0-1)
                spec_dict.pop("plan_revision", None)
                spec_dict.pop("run_revision", None)
                qid_spec = str(spec_dict.get("question_id") or spec_dict.get("QUESTION_ID") or args.question or "").strip()
                if known_cands and qid_spec not in known_cands:
                    raise OrchestrationError(f"Unknown candidate question_id '{qid_spec}'. Known: {sorted(known_cands)}")
                if args.test_id:
                    spec_dict["test_id"] = args.test_id
                if is_confirmatory:
                    spec_dict["partition"] = target_partition
            else:
                if is_confirmatory and custom_code is None and not (args.driver_col and args.response_col):
                    raise OrchestrationError(
                        "Confirmatory plan registration requires --pilot-spec-json, --script-file, "
                        "or explicit --driver-col and --response-col (no heuristic column guessing)."
                    )
                if not known_cands:
                    raise OrchestrationError(
                        "No candidate questions exist in RESEARCH_STATE.json yet; complete Phase 3 or pass --pilot-spec-json."
                    )
                qid = (args.question or next(iter(known_cands.keys()))).strip()
                if qid not in known_cands:
                    raise OrchestrationError(f"Unknown candidate question_id '{qid}'. Known: {sorted(known_cands)}")
                q_obj = known_cands[qid]
                q_est_ver = int(q_obj.get("estimand_version", 1))
                q_unit = str(q_obj.get("independent_unit") or cfg.get("unit_column") or "independent_unit")
                q_est_def = str(q_obj.get("estimand") or q_obj.get("primary_metric") or "").strip().lower()
                # Require an explicit, unambiguous mapping to a supported built-in OLS linear slope or Pearson correlation
                # estimand AND matching comparison level whenever auto-generating spec_dict (E-P1-19)!
                unsupported_estimand_re = re.compile(
                    r"\b(?:covariance|covary|spearman|kendall|intraclass|icc|robust|theil|sen|huber|bisquare|tukey|"
                    r"deming|rma|orthogonal|wls|gls|ridge|lasso|bayesian|glmm|lmm|gamm|autoregressive|ar1|arma|arima|"
                    r"mantel|procrustes|multivariable|multivariate|hysteresis|loop[_ ]area|logistic|poisson|binomial|"
                    r"cox|survival|random[_ ]forest|xgboost|neural|structural[_ ]equation|ordination|permanova|anova|"
                    r"piecewise|breakpoint|threshold|quadratic|polynomial|nonlinear|non-linear|spline|gam|median|medians|"
                    r"quantile|quantiles|percentile|percentiles|iqr|variance|variances|ratio|ratios|odds|hazard)\b"
                    r"|(?:rank|partial|semipartial|canonical)[_\s-]+(?:correlation|corr|regression|slope)"
                    r"|(?:major|reduced[_\s-]+major|standardized[_\s-]+major)[_\s-]+axis"
                    r"|(?:total|weighted|generalized)[_\s-]+least[_\s-]+squares"
                    r"|weighted[_\s-]+(?:regression|slope|correlation)"
                    r"|elastic[_\s-]+net"
                    r"|(?:mixed|random)[_\s-]+(?:effect|effects|model|regression|slope|intercept)"
                    r"|spatial[_\s-]+(?:lag|error|regression|sar|car)"
                    r"|multiple[_\s-]+regression"
                    r"|difference\s+in\s+(?:mean|means|median|medians|quantile|variance|proportion)"
                    r"|(?:treatment|group)\s+(?:contrast|difference)",
                    re.IGNORECASE,
                )
                has_positive_slope = bool(
                    re.search(
                        r"\b(?:slope|(?:ols|ordinary[_\s-]+least[_\s-]+squares|simple[_\s-]+linear|linear)[_\s-]+regression)\b",
                        q_est_def,
                    )
                )
                has_positive_corr = bool(
                    re.search(r"\b(?:pearson[_\s-]+)?(?:linear[_\s-]+)?(?:correlation|corr)\b", q_est_def)
                )
                est_mentions_within = bool(re.search(r"\bwithin\b", q_est_def))
                est_mentions_between = bool(re.search(r"\bbetween\b", q_est_def))
                ambiguous_level = bool(
                    not args.target_level and (est_mentions_within and est_mentions_between)
                )
                contradictory_level = bool(
                    (args.target_level == "within_unit" and est_mentions_between and not est_mentions_within)
                    or (args.target_level == "between_unit" and est_mentions_within and not est_mentions_between)
                )
                if (
                    not q_est_def
                    or bool(unsupported_estimand_re.search(q_est_def))
                    or (has_positive_slope == has_positive_corr)
                    or ambiguous_level
                    or contradictory_level
                ):
                    raise OrchestrationError(
                        f"Automatic pilot generation requires an unambiguous OLS linear slope or Pearson correlation estimand "
                        f"with matching comparison level; candidate '{qid}' estimand ('{q_obj.get('estimand')}') is unsupported "
                        "or conflicts with --target-level, requiring explicit --pilot-spec-json (E-P1-19)."
                    )
                wants_slope = has_positive_slope
                next_num = len(ledgers.read_all("tests")) + 1
                tid_val = args.test_id or (
                    f"CONF_{qid}_v{q_est_ver}_{target_partition.upper()}"
                    if is_confirmatory
                    else f"TEST_{qid}_{next_num:02d}"
                )
                eff_level = str(args.target_level or ("between_unit" if "between" in q_est_def and "within" not in q_est_def else "within_unit"))
                if eff_level == "between_unit":
                    comp_expl = ["H0_no_between_unit_gradient", "H1_between_unit_mechanism"]
                    exp_obs = (
                        {"H0": "slope_between ~= 0", "H1": "slope_between != 0"}
                        if wants_slope
                        else {"H0": "r_between ~= 0", "H1": "r_between != 0"}
                    )
                    prim_metric = "between_unit_ols_slope" if wants_slope else "between_unit_mean_correlation"
                    nc_threat = "unit_label_exchangeability_under_null"
                    val_design = f"{target_partition.capitalize()}-partition unit-mean contrast + unit permutation"
                else:
                    comp_expl = ["H0_between_unit_sorting", "H1_within_unit_mechanism"]
                    exp_obs = (
                        {"H0": "slope_within ~= 0", "H1": "slope_within != 0"}
                        if wants_slope
                        else {"H0": "r_within ~= 0", "H1": "r_within != 0"}
                    )
                    prim_metric = "within_unit_ols_slope" if wants_slope else "within_vs_between_unit_correlation"
                    nc_threat = "pseudoreplicated_between_unit_confounding"
                    val_design = f"{target_partition.capitalize()}-partition hierarchical decomposition + unit permutation"
                default_rule = (
                    "SUPPORTS if |slope| > 0 and p_perm <= 0.05"
                    if wants_slope
                    else "SUPPORTS if |stat| >= 0.25 and p_perm <= 0.05"
                )
                spec_dict = {
                    "test_id": tid_val,
                    "question_id": qid,
                    "hypothesis": str(q_obj.get("question") or q_obj.get("title") or f"Focal contrast for {qid}"),
                    "competing_explanations": comp_expl,
                    "expected_observations": exp_obs,
                    "primary_metric": prim_metric,
                    "data_requirements": [args.table_name or f"{target_partition}_partition_tables"],
                    "negative_control": {
                        "target_threat": nc_threat,
                        "unit_of_permutation_or_comparison": q_unit,
                        "expected_bias_signature": "null_distribution_centered_near_zero",
                    },
                    "validation_design": val_design,
                    "resource_cost": "Pure-stdlib < 30s CPU",
                    "stop_condition": "Inconclusive or null contrast",
                    "parent_test_id": None,
                    "partition": target_partition,
                    "estimand_version": q_est_ver,
                    "decision_rule": default_rule,
                }
            for opt_k, opt_v in (
                ("table_name", args.table_name),
                ("driver_col", args.driver_col),
                ("response_col", args.response_col),
                ("target_level", args.target_level),
            ):
                if opt_v:
                    spec_dict[opt_k] = opt_v
            run_code = custom_code

        if args.register_plan_only:
            reg_out = pilot_runner.register_pilot_plan(
                state,
                spec_dict,
                script_source=run_code,
                allow_holdout_after_decision_f=is_confirmatory,
            )
            _emit_output(
                reg_out,
                as_json=args.json,
                human_lines=[
                    f"Registered frozen plan {reg_out['test_id']} ({reg_out['question_id']}) at rev={reg_out['plan_revision']} (sha256={reg_out['script_sha256'][:16]}...)"
                ],
            )
            return EXIT_OK

        baseline_fp = _load_raw_baseline_manifest(ws_root, state)
        cur_phase_idx = PHASE_ORDER_MAP.get(str(state.get("current_phase")), 0)
        if cur_phase_idx < 6:
            state["current_phase"] = PhaseId.PHASE_6_PILOT.value
            state["project_status"] = ProjectStatus.PILOT_TESTING.value

        # Bound timeout strictly by actual remaining wall/CPU allowance without exceeding remaining budget (E-P1-21)!
        rem_timeout_s = max(
            1,
            int(min(float(limits.pilot_timeout_s), rem_allowance_s)),
        )
        res = pilot_runner.run_pilot(
            state,
            spec_dict,
            script_source=run_code,
            allow_holdout_after_decision_f=is_confirmatory,
            baseline_raw_manifest=baseline_fp,
            timeout_s=rem_timeout_s,
            independent_data_dir=args.independent_data_dir,
            error_source_check=args.error_source_check,
        )

    _emit_output(
        res,
        as_json=args.json,
        human_lines=[f"Pilot {res['test_id']} ({res['question_id']}) -> executed={res['executed']}, label={res['outcome_label']}"],
    )
    return EXIT_OK


def cmd_falsify(args: argparse.Namespace) -> int:
    ws_root, data_dir, cfg = _resolve_workspace_and_config(args.workspace, args.data_dir)
    workspace = WorkspaceManager(data_dir, ws_root)
    ledgers = LedgerStore(ws_root)
    state_store = StateStore(ws_root, ledgers=ledgers)
    packager = HandoffPackager(workspace, state_store, ledgers=ledgers)

    with CoordinatorLock(ws_root):
        state = state_store.load()
        verify_freeze_gate(
            state.get("frozen_proposals") or {},
            state.get("available_agents"),
            raise_on_error=True,
        )

        registry = AdapterRegistry(cfg, workspace_root=ws_root)
        scheduler = DAGScheduler(workspace_root=ws_root)
        governance = PIGovernance(ws_root, state_store=state_store, ledgers=ledgers)
        pilot_runner = PilotRunner(workspace, state_store, ledgers=ledgers)
        mem = LongTermMemory(
            cfg.get("memory_dir"),
            data_dir=(data_dir if data_dir.is_dir() else None),
            workspace_root=ws_root,
        )
        controller = _try_instantiate_phase_controller(
            workspace=workspace,
            state_store=state_store,
            ledgers=ledgers,
            registry=registry,
            scheduler=scheduler,
            memory=mem,
            governance=governance,
            pilot_runner=pilot_runner,
            packager=packager,
            config=cfg,
        )

        if controller is None or not hasattr(controller, "run_phase_7"):
            raise OrchestrationError(
                "PhaseController.run_phase_7 is unavailable; refusing to report unexecuted Phase 7 falsification (E-P1-20)."
            )

        fn7 = getattr(controller, "run_phase_7")
        sig = inspect.signature(fn7)
        kw7: dict[str, Any] = {}
        if "state" in sig.parameters:
            kw7["state"] = state
        if "config" in sig.parameters:
            kw7["config"] = cfg
        if "question_ids" in sig.parameters and args.question:
            kw7["question_ids"] = [args.question]
        elif "question_id" in sig.parameters and args.question:
            kw7["question_id"] = args.question
        p7_res = fn7(**kw7)
        state = state_store.load()
        ran_controller = True

        p7_exit_code: int | None = None
        if isinstance(p7_res, int):
            p7_exit_code = p7_res
        elif hasattr(p7_res, "exit_code"):
            p7_exit_code = int(getattr(p7_res, "exit_code"))
        elif isinstance(p7_res, dict) and "exit_code" in p7_res:
            p7_exit_code = int(p7_res["exit_code"])

        derived_code = _status_to_exit_code(state, registry)
        code = p7_exit_code if (p7_exit_code is not None and p7_exit_code != EXIT_OK) else derived_code

        handoff_out: dict[str, Any] | None = None
        if args.prepare_review_handoff and code == EXIT_OK:
            # Default to False; require explicit --human-authorized for cross-skill handoff (R2-P1-9)
            effective_auth = bool(args.human_authorized and not args.no_human_authorized)
            handoff_out = packager.write_handoff_documents(
                state,
                hop=int(args.hop),
                human_authorized=effective_auth,
                new_information_since_last_hop=args.new_info,
            )

        state_store.save(state)

    payload = {
        "project_id": state["project_id"],
        "phase7_controller_executed": ran_controller,
        "review_handoff_emitted": handoff_out is not None,
        "project_status": state["project_status"],
        "exit_code": code,
    }
    _emit_output(
        payload,
        as_json=args.json,
        human_lines=[f"Phase 7 falsification status={state['project_status']} (handoff={handoff_out is not None})"],
    )
    return code


def cmd_select(args: argparse.Namespace) -> int:
    if args.approve and args.reject:
        raise PIDecisionValidationError("--approve and --reject are mutually exclusive.")
    explicit_app: bool | None = True if args.approve else (False if args.reject else None)

    ws_root, data_dir, _ = _resolve_workspace_and_config(args.workspace, args.data_dir)
    qids = [q.strip() for part in args.questions for q in str(part).split(",") if q.strip()]
    workspace = WorkspaceManager(data_dir, ws_root)
    ledgers = LedgerStore(ws_root)
    state_store = StateStore(ws_root, ledgers=ledgers)
    governance = PIGovernance(ws_root, state_store=state_store, ledgers=ledgers)
    packager = HandoffPackager(workspace, state_store, ledgers=ledgers)

    with CoordinatorLock(ws_root):
        state = state_store.load()
        sched_sel = DAGScheduler(workspace_root=ws_root) if (ws_root / "_internal" / "dag_nodes.json").is_file() else None
        sel_res = governance.select_questions_for_phase9(
            state,
            question_ids=qids,
            reply_text=args.reply,
            reply_source=args.reply_source,
            unlock_holdout=bool(args.unlock_holdout),
            scheduler=sched_sel,
            allow_gate_override=bool(args.allow_gate_override),
            explicit_approved=explicit_app,
            error_source_independent_attested=bool(args.attest_independent_error_source),
        )
        design_res = packager.generate_research_design_suite(
            state,
            question_ids=qids,
            require_decision_f=True,
        )
        state_store.save(state)

    out = {
        "selection": sel_res,
        "research_design": design_res,
    }
    _emit_output(
        out,
        as_json=args.json,
        human_lines=[
            sel_res["confirmation_echo"],
            f"Generated {design_res['design_relpath']} ({design_res['version']}) + companion plans.",
        ],
    )
    return EXIT_OK


def _resolve_memory_cli_context(args: argparse.Namespace) -> tuple[Path | None, Path | None, Path | None]:
    """Resolve (memory_dir, data_dir, workspace_root) for 'memory' and 'portfolio' commands (E-P0-01)."""
    ws_root: Path | None = Path(args.workspace).resolve() if getattr(args, "workspace", None) else None
    mem_dir: Path | None = Path(args.memory_dir).resolve() if getattr(args, "memory_dir", None) else None
    data_dir: Path | None = Path(args.data_dir).resolve() if getattr(args, "data_dir", None) else None

    if ws_root is None and data_dir is not None:
        cand_ws = resolve_default_workspace(data_dir)
        if (cand_ws / "00_PROJECT" / "PROJECT_CONFIG.json").is_file():
            ws_root = cand_ws
    if ws_root is None:
        cwd_p = Path.cwd().resolve()
        for anc in (cwd_p, *cwd_p.parents):
            if (anc / "00_PROJECT" / "PROJECT_CONFIG.json").is_file():
                ws_root = anc
                break
            sib_ws = anc / "_RESEARCH_DISCOVERY"
            if (sib_ws / "00_PROJECT" / "PROJECT_CONFIG.json").is_file():
                ws_root = sib_ws
                break

    if ws_root is not None and (ws_root / "00_PROJECT" / "PROJECT_CONFIG.json").is_file():
        try:
            cfg = json.loads((ws_root / "00_PROJECT" / "PROJECT_CONFIG.json").read_text(encoding="utf-8"))
            if isinstance(cfg, dict):
                if data_dir is None and cfg.get("data_dir"):
                    data_dir = Path(str(cfg["data_dir"])).resolve()
                if mem_dir is None and cfg.get("memory_dir"):
                    mem_dir = Path(str(cfg["memory_dir"])).resolve()
        except (OSError, json.JSONDecodeError):
            pass

    return mem_dir, data_dir, ws_root


def cmd_portfolio(args: argparse.Namespace) -> int:
    mem_dir, data_dir, ws_root = _resolve_memory_cli_context(args)
    mem = LongTermMemory(mem_dir, data_dir=data_dir, workspace_root=ws_root)
    if args.connect:
        if not mem.is_enabled():
            raise OrchestrationError(
                "Long-Term Research Memory is disabled; run 'memory enable' explicitly before recording portfolio connections."
            )
        parts = [p.strip() for p in args.connect.split(",") if p.strip()]
        if len(parts) != 2:
            raise ValueError("--connect requires exactly two comma-separated project IDs: PROJ_A,PROJ_B")
        rec = mem.append_record(
            "cross_project_connections",
            {
                "project_a": parts[0],
                "project_b": parts[1],
                "link_type": args.link_type,
                "shared_currency_or_seam": args.shared_currency or "Documented cross-project comparison",
                "differences_in_construct_scale_design": (
                    args.differences
                    or "Explicitly verify differences in construct, spatial/temporal grain, and sampling hierarchy."
                ),
                "validation_plan": args.validation_plan or "Test mechanism vs shared-math isomorphism separately.",
            },
        )
        _emit_output(
            {"created_connection": rec},
            as_json=args.json,
            human_lines=[f"Recorded Entry F connection {rec['record_id']} ({rec['link_type']}): {parts[0]} <-> {parts[1]}"],
        )
        return EXIT_OK

    summary = mem.inspect_summary()
    connections = mem.active_records("cross_project_connections") if mem.is_enabled() else []
    assets = mem.active_records("research_assets") if mem.is_enabled() else []
    payload = {
        "memory_enabled": summary["enabled"],
        "projects_tracked": len(assets),
        "connections_count": len(connections),
        "allowed_link_types": list(PORTFOLIO_LINK_TYPES_3),
        "connections": connections,
    }
    lines = [
        f"Entry F Portfolio Overview (memory_enabled={summary['enabled']}, projects={len(assets)}, connections={len(connections)})"
    ]
    for c in connections:
        lines.append(
            f"  - {c.get('record_id')}: {c.get('project_a')} <-> {c.get('project_b')} [{c.get('link_type')}] "
            f"| differences: {c.get('differences_in_construct_scale_design')}"
        )
    _emit_output(payload, as_json=args.json, human_lines=lines)
    return EXIT_OK


def cmd_pause(args: argparse.Namespace) -> int:
    ws_root, _, _ = _resolve_workspace_and_config(args.workspace, args.data_dir)
    try:
        with CoordinatorLock(ws_root):
            store = StateStore(ws_root)
            state = store.load()
            cur_st = str(state.get("project_status") or "")
            if cur_st == ProjectStatus.BLOCKED.value:
                _emit_output(
                    {
                        "mode": "REFUSED_WHILE_BLOCKED",
                        "project_status": ProjectStatus.BLOCKED.value,
                        "exit_code": EXIT_BLOCKED,
                    },
                    as_json=args.json,
                    human_lines=["BLOCKED: cannot overwrite BLOCKED workspace status with PAUSED (E-P1-22)."],
                )
                return EXIT_BLOCKED
            if cur_st != ProjectStatus.PAUSED.value:
                state.setdefault("execution_disclosure", {})["pre_pause_status"] = cur_st
            state["project_status"] = ProjectStatus.PAUSED.value
            state["next_actions"] = [f"Paused by PI ({args.reason}). Run 'resume' to continue."]
            ckpt = store.create_checkpoint(state, label="pi_pause")
            payload = {
                "mode": "DIRECT_STATE_PAUSE",
                "project_status": state["project_status"],
                "checkpoint_id": ckpt["checkpoint_id"],
            }
            _emit_output(
                payload,
                as_json=args.json,
                human_lines=[f"Project paused cleanly at checkpoint {ckpt['checkpoint_id']}."],
            )
            return EXIT_OK
    except LockAcquisitionError:
        inbox_file = submit_control_command(ws_root, "pause", {"reason": args.reason})
        payload = {
            "mode": "QUEUED_IN_CONTROL_INBOX",
            "control_file": inbox_file.name,
        }
        _emit_output(
            payload,
            as_json=args.json,
            human_lines=[f"Active coordinator detected; queued out-of-band pause in {inbox_file.name}."],
        )
        return EXIT_OK


def _sync_completed_project_to_memory(
    state: dict[str, Any],
    workspace: WorkspaceManager,
    ledgers: LedgerStore,
    cfg: dict[str, Any],
) -> None:
    """Record or update completed project asset fingerprint (including distinct look IDs & xlsx metadata) into Memory."""
    mem = LongTermMemory(
        cfg.get("memory_dir"),
        data_dir=(workspace.data_dir if workspace.data_dir.is_dir() else None),
        workspace_root=workspace.workspace_root,
    )
    if not mem.is_enabled():
        return
    expected_store_id = str(cfg.get("memory_store_id") or "").strip()
    if expected_store_id:
        actual_store_id = str((mem._load_index_raw(strict=False) or {}).get("store_id") or "").strip()
        # Missing actual identity is rejected when an expected identity exists (E1-R2-P1-02 A)!
        if actual_store_id != expected_store_id:
            raise OrchestrationError(
                f"Bound Long-Term Memory store_id changed ('{expected_store_id}' -> '{actual_store_id or 'MISSING'}') before handoff sync (E1-R2-P1-02)."
            )

    pid = str(state.get("project_id") or "")
    if pid:
        hdr_vars, tot_rows, _ = (
            _scan_structure_headers_and_rows(workspace)
            if workspace.data_dir.is_dir()
            else ([], 0, [])
        )
        unit_ids, span, detected_utype, periods_cnt = (
            _extract_design_unit_meta(workspace, str(cfg.get("unit_column") or "") or None)
            if workspace.data_dir.is_dir()
            else ([], "", None, None)
        )
        ds_mem_prof = build_dataset_memory_profile(
            hdr_vars,
            row_count=tot_rows,
            unit_ids=unit_ids,
            independent_unit_type=detected_utype,
            n_independent_units=(len(unit_ids) if unit_ids else None),
            temporal_periods=periods_cnt,
            temporal_span=span,
            explicit_unit_column=(str(cfg.get("unit_column") or "") or None),
        )
        all_dvs = [dv for dv in (state.get("data_versions") or []) if isinstance(dv, dict)]
        latest_dv = all_dvs[-1] if all_dvs else {}
        dv_files = latest_dv.get("files") if isinstance(latest_dv.get("files"), dict) else {}
        tabular_shas = [
            str(m["sha256"])
            for rel_k, m in dv_files.items()
            if isinstance(m, dict)
            and m.get("sha256")
            and Path(str(rel_k)).suffix.lower() in {".csv", ".tsv", ".xlsx"}
        ]
        dv_timeline: list[tuple[str, list[str]]] = []
        all_historical_tabular_shas: list[str] = []
        for dv_entry in all_dvs:
            dv_fmap = dv_entry.get("files") if isinstance(dv_entry.get("files"), dict) else {}
            dv_t_shas = [
                str(m["sha256"])
                for rel_k, m in dv_fmap.items()
                if isinstance(m, dict)
                and m.get("sha256")
                and Path(str(rel_k)).suffix.lower() in {".csv", ".tsv", ".xlsx"}
            ]
            for h_hist in dv_t_shas:
                if h_hist not in all_historical_tabular_shas:
                    all_historical_tabular_shas.append(h_hist)
            if dv_t_shas:
                dv_timeline.append((str(dv_entry.get("recorded_utc") or ""), dv_t_shas))
        for h_cur in tabular_shas:
            if h_cur not in all_historical_tabular_shas:
                all_historical_tabular_shas.append(h_cur)
        inherited_tab_by_lid: dict[str, list[str]] = {}
        scan_cache_p = workspace.workspace_root / "_internal" / "memory_startup_scan.json"
        if scan_cache_p.is_file():
            try:
                sc_obj = json.loads(scan_cache_p.read_text(encoding="utf-8"))
                for inh_ev in ((sc_obj.get("independence_check") or {}).get("inherited_look_events") or []):
                    if isinstance(inh_ev, dict) and inh_ev.get("look_id") and inh_ev.get("tabular_hashes"):
                        inherited_tab_by_lid[str(inh_ev["look_id"])] = [
                            str(h) for h in inh_ev["tabular_hashes"] if str(h).strip()
                        ]
            except (OSError, json.JSONDecodeError):
                pass

        visible_lks = [lk for lk in ledgers.get_effective_looks() if bool(lk.get("result_visible", True))]
        visible_look_ids: list[str] = []
        visible_look_events: list[dict[str, Any]] = []
        # Preserve unresolved aggregate exposure separately across handoffs instead of discarding it (E-P0-05 C)!
        unresolved_aggregate_looks = 0
        for idx_lk, lk in enumerate(visible_lks, start=1):
            tid_s = str(lk.get("task_id") or "")
            if tid_s == "ORIG_LOOK:LEGACY_AGGREGATE_UNRESOLVED":
                unresolved_aggregate_looks += 1
                continue
            if tid_s.startswith("ORIG_LOOK:") and tid_s[len("ORIG_LOOK:") :].strip():
                lid = tid_s[len("ORIG_LOOK:") :].strip()
            else:
                rec_id = str(lk.get("record_id") or lk.get("look_id") or f"LOOK_{idx_lk:04d}").strip()
                lid = f"{pid}:{rec_id}"
            if lid not in visible_look_ids:
                visible_look_ids.append(lid)
                lk_tabs = [str(h) for h in (lk.get("tabular_hashes") or []) if str(h).strip()]
                if not lk_tabs and lid in inherited_tab_by_lid:
                    lk_tabs = list(inherited_tab_by_lid[lid])
                if not lk_tabs and len(dv_timeline) > 1:
                    lk_ts = str(lk.get("recorded_utc") or lk.get("timestamp_utc") or lk.get("created_utc") or "")
                    if lk_ts:
                        eligible_dvs = [shas for rec_ts, shas in dv_timeline if rec_ts and rec_ts <= lk_ts]
                        if eligible_dvs:
                            lk_tabs = list(eligible_dvs[-1])
                if not lk_tabs and tabular_shas:
                    lk_tabs = list(tabular_shas)
                ev_payload: dict[str, Any] = {
                    "look_id": lid,
                    "partition": str(lk.get("partition") or "discovery"),
                    "variables": list(lk.get("variables") or lk.get("key_variables") or ["*"]),
                    "data_lineage_ids": list(lk.get("data_lineage_ids") or ["discovery"]),
                    "kind": str(lk.get("kind") or "VISIBLE_LOOK"),
                }
                if lk_tabs:
                    ev_payload["tabular_hashes"] = lk_tabs
                visible_look_events.append(ev_payload)

        for ev_h in visible_look_events:
            for eh_v in (ev_h.get("tabular_hashes") or []):
                if eh_v and eh_v not in all_historical_tabular_shas:
                    all_historical_tabular_shas.append(str(eh_v))

        mem.upsert_project_asset(
            pid,
            {
                "project_id": pid,
                "independent_unit_type": str(detected_utype or "unspecified"),
                "n_units": len(unit_ids),
                "row_count": tot_rows,
                "unit_ids": unit_ids,
                "resolved_concepts": list((ds_mem_prof.get("resolved_concepts") or {}).keys()),
                "temporal_span": span,
                "manifest_sha256": latest_dv.get("manifest_sha256", ""),
                "file_hashes": [
                    m.get("sha256")
                    for m in dv_files.values()
                    if isinstance(m, dict) and m.get("sha256")
                ],
                "tabular_file_hashes": tabular_shas,
                "historical_tabular_hashes": all_historical_tabular_shas,
                "looks_taken": len(visible_look_ids) + unresolved_aggregate_looks,
                "visible_look_ids": visible_look_ids,
                "visible_look_events": visible_look_events,
                "unresolved_aggregate_looks": unresolved_aggregate_looks,
                "confidentiality": "PROJECT_ONLY",
            },
        )

    existing_q_keys = {
        (str(r.get("project_id")), str(r.get("local_question_id") or r.get("question_id")))
        for r in mem._all_non_superseded_raw("scientific_questions")
    }
    for q in state.get("candidate_questions", []):
        if not isinstance(q, dict) or str(q.get("source") or "").upper() == "MEMORY":
            continue
        qid = str(q.get("question_id") or "")
        verdict = str(q.get("verdict") or "")
        if verdict == "HOLD" and (pid, qid) not in existing_q_keys:
            mem.append_record(
                "scientific_questions",
                {
                    "project_id": pid,
                    "local_question_id": qid,
                    "question_id": qid,
                    "status": "HOLD",
                    "statement": str(q.get("question") or q.get("question_text") or q.get("title") or qid),
                    "requires": dict(q.get("requires") or {}),
                    "confidentiality": "PRIVATE",
                },
            )


def cmd_handoff(args: argparse.Namespace) -> int:
    ws_root, data_dir, cfg = _resolve_workspace_and_config(args.workspace, args.data_dir)
    workspace = WorkspaceManager(data_dir, ws_root)
    ledgers = LedgerStore(ws_root)
    state_store = StateStore(ws_root, ledgers=ledgers)
    packager = HandoffPackager(workspace, state_store, ledgers=ledgers)

    prev_handoff_obj = _load_extra_config_json(args.previous_handoff) if args.previous_handoff else None
    extra_terms = [t.strip() for t in str(args.private_terms or "").split(",") if t.strip()] or None

    with CoordinatorLock(ws_root):
        state = state_store.load()
        if state.get("project_status") == ProjectStatus.BLOCKED.value:
            raise RawDataModifiedError("Workspace is BLOCKED due to raw data modification or deletion.")

        baseline_fp = _load_raw_baseline_manifest(ws_root, state)
        if baseline_fp is None and state.get("data_versions"):
            state["project_status"] = ProjectStatus.BLOCKED.value
            state["next_actions"] = [
                "Raw data integrity failure on handoff: authoritative raw_asset_manifest.json is missing or corrupted."
            ]
            state_store.save(state)
            raise RawDataModifiedError(
                "Authoritative raw-asset baseline manifest is missing or corrupted on handoff (E-P1-16)."
            )
        if baseline_fp is not None:
            if not data_dir.is_dir():
                state["project_status"] = ProjectStatus.BLOCKED.value
                state["next_actions"] = [
                    f"Raw data integrity failure on handoff: bound data_dir '{data_dir}' is missing or deleted."
                ]
                state_store.save(state)
                raise RawDataModifiedError(f"Bound raw data directory '{data_dir}' is missing or deleted on handoff.")
            raw_ok, raw_viols = workspace.verify_raw_assets_untouched(baseline_fp, force_rehash=True)
            if not raw_ok:
                state["project_status"] = ProjectStatus.BLOCKED.value
                state["next_actions"] = [f"Raw data integrity failure on handoff: {raw_viols}"]
                state_store.save(state)
                raise RawDataModifiedError(f"Raw data modified or deleted before handoff: {raw_viols}")

        approved_dec_f = PIGovernance.check_authorization(
            ledgers,
            category=DecisionCategory.DECISION_F,
            required_grant="DESIGN_FREEZE",
            project_id=str(state.get("project_id") or ""),
        )
        has_approved_dec_f = approved_dec_f is not None

        # Require explicit --human-authorized for cross-skill handoff; never infer from Decision F (R2-P1-9)
        effective_human_auth = bool(args.human_authorized and not args.no_human_authorized)

        design_info: dict[str, Any] | None = None
        if has_approved_dec_f and state.get("candidate_questions"):
            design_info = packager.generate_research_design_suite(state, require_decision_f=True)

        # Snapshot 09_HANDOFF documents so a failed ZIP validation rolls back DISCOVERY_HANDOFF.json cleanly (R3-P1-3)
        handoff_targets = [
            ws_root / "09_HANDOFF" / "DISCOVERY_HANDOFF.json",
            ws_root / "09_HANDOFF" / "PI_EXECUTIVE_SUMMARY.md",
            ws_root / "09_HANDOFF" / "NEXT_ACTIONS.md",
        ]
        prior_handoff_snapshots: list[tuple[Path, bytes | None]] = [
            (hp, hp.read_bytes() if hp.is_file() else None) for hp in handoff_targets
        ]
        try:
            handoff_doc = packager.write_handoff_documents(
                state,
                hop=int(args.hop),
                human_authorized=effective_human_auth,
                new_information_since_last_hop=args.new_info,
                previous_handoff=prev_handoff_obj,
                commit_to_disk=True,
            )
            zip_info: dict[str, Any] | None = None
            if not args.skip_zip:
                zip_info = packager.build_handoff_zip(
                    state,
                    baseline_raw_manifest=(baseline_fp if data_dir.is_dir() else None),
                    extra_private_terms=extra_terms,
                )
        except Exception:
            for hp, prev_bytes in prior_handoff_snapshots:
                if prev_bytes is None:
                    hp.unlink(missing_ok=True)
                else:
                    atomic_write_bytes(hp, prev_bytes)
            raise

        if has_approved_dec_f:
            state["current_phase"] = PhaseId.PHASE_9_HANDOFF.value
            state["project_status"] = ProjectStatus.COMPLETED.value
            _sync_completed_project_to_memory(state, workspace, ledgers, cfg)
            state_store.save(state)

    payload = {
        "project_id": state["project_id"],
        "project_status": state["project_status"],
        "design": design_info,
        "discovery_handoff": handoff_doc,
        "zip_bundle": zip_info,
    }
    lines = [
        f"Handoff ready for {state['project_id']} (status={state['project_status']})",
        f"  DISCOVERY_HANDOFF.json: hop={handoff_doc['hop']}/{handoff_doc['max_hops']}, open_after_cold_read={handoff_doc['open_after_cold_read']}",
    ]
    if zip_info:
        lines.append(f"  Archive: {zip_info['zip_relpath']} ({zip_info['file_count']} files, sha256={zip_info['zip_sha256'][:16]}...)")
    _emit_output(payload, as_json=args.json, human_lines=lines)
    return EXIT_OK


def cmd_submit(args: argparse.Namespace) -> int:
    raw_tid = str(args.task_id or "").strip()
    if (
        not raw_tid
        or ".." in raw_tid
        or "/" in raw_tid
        or "\\" in raw_tid
        or ":" in raw_tid
        or not _SAFE_TASK_ID_RE.fullmatch(raw_tid)
    ):
        raise ValueError(
            f"Invalid host-bridge task_id '{args.task_id}': must be a single canonical identifier without path separators (E1-R4-P0-02)."
        )

    ws_root, _, cfg = _resolve_workspace_and_config(args.workspace, args.data_dir)
    if args.file:
        text = Path(args.file).read_text(encoding="utf-8")
    elif args.text is not None:
        text = args.text
    else:
        raise ValueError("submit requires either --file <PATH> or --text <RESPONSE>.")

    if not text.strip():
        raise ValueError("Submitted host response cannot be empty.")

    with CoordinatorLock(ws_root):
        reg = AdapterRegistry(cfg, workspace_root=ws_root)
        # Validate task_id path containment, pending packet existence, metadata & mandatory revision binding under CoordinatorLock (E-P1-15, E1-R4-P0-02)!
        # Validate bridge directories stay strictly inside ws_root BEFORE mkdir or writing (E1-R4-P0-02)!
        ws_root_res = ws_root.resolve()
        hb_root_raw = ws_root / "_internal" / "host_bridge"
        pkt_dir_raw = hb_root_raw / "packets"
        resp_dir_raw = hb_root_raw / "responses"
        hb_root_res = hb_root_raw.resolve()
        pkt_dir = pkt_dir_raw.resolve()
        resp_dir = resp_dir_raw.resolve()
        for label_d, d_res in (("host_bridge", hb_root_res), ("packets", pkt_dir), ("responses", resp_dir)):
            if ws_root_res not in d_res.parents:
                raise ValueError(
                    f"Host-bridge '{label_d}' directory escapes workspace containment (symlink/junction rejected, E1-R4-P0-02)."
                )
        meta_path = (pkt_dir / f"{raw_tid}.meta.json").resolve()
        pkt_md_path = (pkt_dir / f"{raw_tid}.md").resolve()
        resp_dir.mkdir(parents=True, exist_ok=True)
        saved_path = (resp_dir / f"{raw_tid}.json").resolve()
        if (
            meta_path.parent != pkt_dir
            or pkt_md_path.parent != pkt_dir
            or saved_path.parent != resp_dir
            or ws_root_res not in saved_path.parents
        ):
            raise ValueError(
                f"Host-bridge path containment violation for task_id '{raw_tid}' (E1-R4-P0-02)."
            )

        if not meta_path.is_file():
            raise ValueError(f"No pending host-bridge packet metadata found for task_id '{raw_tid}' (E-P1-15).")
        if not pkt_md_path.is_file():
            raise ValueError(f"No pending host-bridge packet Markdown found for task_id '{raw_tid}' (E-P1-15).")
        try:
            meta_obj = json.loads(meta_path.read_text(encoding="utf-8"))
        except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc_m:
            raise ValueError(f"Pending host-bridge metadata for '{raw_tid}' is unreadable: {exc_m}") from exc_m
        if not isinstance(meta_obj, dict):
            raise ValueError(f"Pending host-bridge metadata for '{raw_tid}' must be a JSON object.")
        if str(meta_obj.get("task_id") or "").strip() != raw_tid:
            raise ValueError(
                f"Pending host-bridge metadata task_id ('{meta_obj.get('task_id')}') mismatches requested '{raw_tid}' (E1-R4-P0-02)."
            )

        pending_tids = {
            str(p.get("task_id") or "").strip()
            for p in reg.list_pending_host_packets()
            if isinstance(p, dict)
        }
        if raw_tid not in pending_tids:
            raise ValueError(
                f"Task '{raw_tid}' is not an authorized pending host-bridge task (E1-R4-P0-02)."
            )

        meta_sha = str(meta_obj.get("packet_sha256") or "").strip()
        if not meta_sha or not re.fullmatch(r"[0-9a-fA-F]{64}", meta_sha):
            raise ValueError(
                f"Pending host-bridge metadata for '{raw_tid}' lacks a valid 64-hex packet_sha256 (E-P1-15)."
            )
        meta_rep = str(meta_obj.get("replication_id") or "").strip() or None

        raw_pkt_bytes = pkt_md_path.read_bytes()
        disk_pkt_bytes_sha = sha256_bytes(raw_pkt_bytes)
        disk_pkt_text_sha = sha256_text(pkt_md_path.read_text(encoding="utf-8"))
        if meta_sha not in {disk_pkt_bytes_sha, disk_pkt_text_sha}:
            raise ValueError(
                f"Pending packet '{pkt_md_path.name}' SHA-256 ({disk_pkt_text_sha}) mismatches metadata ({meta_sha}) (E-P1-15)."
            )

        arg_sha = str(getattr(args, "packet_sha256", None) or "").strip() or None
        arg_rep = str(getattr(args, "replication_id", None) or "").strip() or None
        if not arg_sha:
            raise ValueError(
                f"submit requires explicit --packet-sha256 ({meta_sha}) to bind response to the exact pending packet revision (E-P1-15)."
            )
        if arg_sha != meta_sha:
            raise ValueError(
                f"Submitted packet_sha256 ({arg_sha}) mismatches pending packet ({meta_sha}) (E-P1-15)."
            )
        if meta_rep and not arg_rep:
            raise ValueError(
                f"Pending host packet for task '{raw_tid}' carries replication_id '{meta_rep}'; "
                "explicit --replication-id is required (E-P1-15)."
            )
        if arg_rep and arg_rep != (meta_rep or ""):
            raise ValueError(
                f"Submitted replication_id ({arg_rep}) mismatches pending packet ({meta_rep}) (E-P1-15)."
            )

        bound_sha = meta_sha
        bound_rep = meta_rep

        # Preserve context_kind (e.g. SHARED -> LOW isolation) independently of exposure_status & memory provenance (E-P1-13, E1-R4-P1-01)!
        raw_ctx_kind = str(args.context_kind or "FRESH_SUBAGENT_DECLARED").strip() or "FRESH_SUBAGENT_DECLARED"
        is_mem_exposed = bool(getattr(args, "memory_exposed", False))
        explicit_exp_arg = str(getattr(args, "exposure", None) or "").strip().upper() or None

        has_startup_matches = False
        st_path = ws_root / "00_PROJECT" / "RESEARCH_STATE.json"
        if st_path.is_file():
            try:
                st_live = json.loads(st_path.read_text(encoding="utf-8"))
                has_startup_matches = bool(((st_live.get("memory_sync") or {}).get("startup_pi_matches")))
            except (OSError, json.JSONDecodeError):
                has_startup_matches = False

        if is_mem_exposed:
            exposure_declared = True
            declared_exposure = ExposureStatus.EXPOSED.value if explicit_exp_arg == "EXPOSED" else ExposureStatus.PARTIAL.value
            eff_exposure_status = declared_exposure
        elif explicit_exp_arg in {"COLD", "PARTIAL", "EXPOSED"}:
            exposure_declared = True
            declared_exposure = explicit_exp_arg
            eff_exposure_status = (
                ExposureStatus.PARTIAL.value
                if (explicit_exp_arg == "COLD" and has_startup_matches)
                else explicit_exp_arg
            )
        else:
            exposure_declared = False
            declared_exposure = "UNDECLARED"
            # Undeclared host exposure defaults conservatively to PARTIAL (or EXPOSED for SHARED) without fabricating memory exposure (E-P1-13, E1-R4-P1-01)!
            eff_exposure_status = (
                ExposureStatus.EXPOSED.value
                if raw_ctx_kind == "SHARED"
                else ExposureStatus.PARTIAL.value
            )

        if is_mem_exposed and st_path.is_file() and not has_startup_matches:
            st_store_sub = StateStore(ws_root, ledgers=LedgerStore(ws_root))
            st_sub = st_store_sub.load()
            ms_sub = st_sub.setdefault("memory_sync", {})
            cur_ms = list(ms_sub.get("startup_pi_matches") or [])
            if "HOST_DECLARED_MEMORY_EXPOSURE" not in cur_ms:
                cur_ms.append("HOST_DECLARED_MEMORY_EXPOSURE")
                ms_sub["startup_pi_matches"] = cur_ms
                st_store_sub.save(st_sub)

        verified_fam = verify_gemini_model_family(args.model)
        response_payload = {
            "task_id": raw_tid,
            "output_text": text,
            "reported_model": args.model,
            "verified_family": verified_fam,
            "context_kind": raw_ctx_kind,
            "exposure_status": eff_exposure_status,
            "exposure": eff_exposure_status,
            "exposure_declared": exposure_declared,
            "declared_exposure": declared_exposure,
            "memory_exposed_pre_freeze": bool(is_mem_exposed),
            "packet_sha256": bound_sha,
            "replication_id": bound_rep,
            "submitted_utc": utc_now_iso(),
        }
        atomic_write_json(saved_path, response_payload)
        rem_pending = len(reg.list_pending_host_packets())
    payload = {
        "task_id": raw_tid,
        "reported_model": args.model,
        "saved_relpath": saved_path.relative_to(ws_root).as_posix(),
        "remaining_pending_host_packets": rem_pending,
    }
    _emit_output(
        payload,
        as_json=args.json,
        human_lines=[
            f"Submitted host response for task '{raw_tid}' (model={args.model}). Run 'resume' to continue."
        ],
    )
    return EXIT_OK


def cmd_decide(args: argparse.Namespace) -> int:
    if args.approve and args.reject:
        raise PIDecisionValidationError("--approve and --reject are mutually exclusive.")
    explicit_app: bool | None = True if args.approve else (False if args.reject else None)

    ws_root, _, _ = _resolve_workspace_and_config(args.workspace, args.data_dir)
    ledgers = LedgerStore(ws_root)
    store = StateStore(ws_root, ledgers=ledgers)
    governance = PIGovernance(ws_root, state_store=store, ledgers=ledgers)

    try:
        with CoordinatorLock(ws_root):
            state = store.load()
            sched_dec = DAGScheduler(workspace_root=ws_root) if (ws_root / "_internal" / "dag_nodes.json").is_file() else None
            res = governance.record_decision_reply(
                state,
                decision_id=args.decision_id,
                reply_text=args.reply,
                chosen_option=args.option,
                reply_source=args.reply_source,
                scheduler=sched_dec,
                explicit_approved=explicit_app,
            )
            _emit_output(
                res,
                as_json=args.json,
                human_lines=[res["confirmation_echo"]],
            )
            return EXIT_OK
    except LockAcquisitionError:
        queued = governance.submit_control_inbox_reply(
            decision_id=args.decision_id,
            reply_text=args.reply,
            chosen_option=args.option,
            reply_source=args.reply_source,
            explicit_approved=explicit_app,
        )
        _emit_output(
            {"mode": "QUEUED_IN_CONTROL_INBOX", "control_file": queued.name},
            as_json=args.json,
            human_lines=[f"Coordinator active; queued PI reply in {queued.name}."],
        )
        return EXIT_OK


def cmd_memory(args: argparse.Namespace) -> int:
    mem_dir, data_dir, ws_root = _resolve_memory_cli_context(args)
    mem = LongTermMemory(mem_dir, data_dir=data_dir, workspace_root=ws_root)

    action = args.memory_action
    # E1-R5-P1-01: Verify workspace-bound memory_store_id before administrative mutation when inheriting workspace config!
    if action in {"disable", "purge"} and not getattr(args, "memory_dir", None) and ws_root is not None:
        cfg_file_m = ws_root / "00_PROJECT" / "PROJECT_CONFIG.json"
        if cfg_file_m.is_file():
            try:
                cfg_m = json.loads(cfg_file_m.read_text(encoding="utf-8"))
            except (OSError, UnicodeDecodeError, json.JSONDecodeError):
                cfg_m = {}
            exp_sid = str(cfg_m.get("memory_store_id") or "").strip() if isinstance(cfg_m, dict) else ""
            if exp_sid:
                live_idx = mem._load_index_raw(strict=False)
                live_sid = str((live_idx or {}).get("store_id") or "").strip()
                if live_sid != exp_sid:
                    raise OrchestrationError(
                        f"Refusing workspace-bound 'memory {action}': bound memory_store_id ('{exp_sid}') "
                        f"mismatches live store ('{live_sid or 'MISSING'}'); pass explicit --memory-dir if intentional (E1-R5-P1-01)."
                    )
    if action == "enable":
        # LongTermMemory.enable() validates full ancestry up to home/temp/filesystem root before any mkdir or lock (D45, E-P0-01)!
        idx = mem.enable()
        _emit_output(
            {"action": "enable", "enabled": True, "index": idx},
            as_json=args.json,
            human_lines=["Long-Term Research Memory enabled (9 JSONL + CSV tables initialized)."],
        )
        return EXIT_OK
    if action == "disable":
        idx = mem.disable()
        _emit_output(
            {"action": "disable", "enabled": False, "index": idx},
            as_json=args.json,
            human_lines=["Long-Term Research Memory disabled."],
        )
        return EXIT_OK
    if action == "purge":
        if not args.id:
            raise ValueError("memory purge requires --id <MEM_ID>.")
        res = mem.purge(args.id)
        _emit_output(
            res,
            as_json=args.json,
            human_lines=[f"Purged {res['purged_id']}: removed {res['removed_count']} record(s) across {res['tables_touched']}."],
        )
        return EXIT_OK

    summary = mem.inspect_summary(current_project_id=args.project_id)
    lines = [
        f"Long-Term Research Memory: enabled={summary['enabled']}, configured={summary['memory_dir_configured']}",
    ]
    for tbl, cnt in summary["table_counts"].items():
        lines.append(f"  - {tbl}: {cnt} active record(s)")
    _emit_output(summary, as_json=args.json, human_lines=lines)
    return EXIT_OK


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="orchestrate_discovery.py",
        description=(
            "Pure-stdlib Phase 0-9 Multi-Agent Scientific Discovery Orchestrator & "
            "Long-Term Research Memory CLI for ecology-discovery-promax (v0.1-trial)."
        ),
    )
    sub = parser.add_subparsers(dest="command", required=True)

    def _add_ws_args(p: argparse.ArgumentParser, *, require_data: bool = False) -> None:
        p.add_argument("--data-dir", required=require_data, default=None, help="Read-only raw project data directory")
        p.add_argument("--workspace", default=None, help="Explicit _RESEARCH_DISCOVERY workspace path")
        p.add_argument("--json", action="store_true", help="Emit structured UTF-8 JSON to stdout")

    # 1. start
    p_start = sub.add_parser("start", help="Initialize or resume an autonomous research discovery workspace")
    _add_ws_args(p_start, require_data=True)
    p_start.add_argument("--project-name", default="v01", help="Working version label (default: v01)")
    p_start.add_argument("--mode", default=None, help="Quick | Standard | Deep | Continuous (default: Standard)")
    p_start.add_argument("--allow-providers", default=None, help="Comma-separated consented providers (gemini,claude,codex)")
    p_start.add_argument(
        "--consent-tier",
        default=None,
        choices=["NONE", "BRIEF_ONLY", "BRIEF_AND_AGGREGATES", "ROW_LEVEL"],
        help="External content-sharing tier (ROW_LEVEL requires approved Decision G)",
    )
    p_start.add_argument("--allow-env-api-key", default="", help="Decision D authorized env API key providers")
    p_start.add_argument("--allow-pilot-scripts", action="store_true", help="Grant one-time PI consent to execute generated pilot Python scripts")
    p_start.add_argument("--gemini-transport", default=None, choices=["agy", "host_bridge"], help="Gemini execution route")
    p_start.add_argument("--gemini-model", default=None, help="Explicit Gemini model ID (default: gemini-3.1-pro)")
    p_start.add_argument("--claude-model", default=None, help="Explicit Claude model ID (default: opus)")
    p_start.add_argument("--codex-quota-exhausted", action="store_true", help="Pre-declare Codex quota exhausted (0 subprocess calls)")
    p_start.add_argument("--unit-column", default=None, help="Independent sampling unit column for Phase 1 holdout split")
    p_start.add_argument("--memory-dir", default=None, help="External Long-Term Research Memory folder")
    p_start.add_argument("--enable-memory", action="store_true", help="Opt in to Long-Term Research Memory")
    p_start.add_argument("--fresh-version", action="store_true", help="Start a fresh version instead of resuming unfinished state")
    p_start.add_argument("--rebaseline-raw", action="store_true", help="Explicitly re-baseline raw data manifest after intentional PI data update")
    p_start.add_argument("--config-json", default=None, help="Optional JSON string or file path with extra provider settings")
    p_start.add_argument(
        "--advance-to-phase",
        type=int,
        default=8,
        choices=range(0, 9),
        help="Maximum phase index (0..8) to run automatically",
    )
    p_start.set_defaults(func=cmd_start)

    # 2. status
    p_status = sub.add_parser("status", help="Inspect current research phase, ledgers, and next actions (lock-free)")
    _add_ws_args(p_status)
    p_status.set_defaults(func=cmd_status)

    # 3. resume
    p_resume = sub.add_parser("resume", help="Recover from crash/checkpoint or continue after host/PI input")
    _add_ws_args(p_resume)
    p_resume.add_argument("--checkpoint", default=None, help="Optional checkpoint_id (never rolls back append-only ledgers)")
    p_resume.add_argument("--coordinator", default=None, help="Optional new coordinator identifier on handoff")
    p_resume.add_argument("--rebaseline-raw", action="store_true", help="Explicitly re-baseline raw data manifest after intentional PI data update")
    p_resume.add_argument(
        "--config-json",
        default=None,
        help="Optional JSON string or file path with extra runtime provider settings (cannot change data/memory binding or consent)",
    )
    p_resume.add_argument(
        "--advance-to-phase",
        type=int,
        default=8,
        choices=range(0, 9),
        help="Maximum phase index (0..8) to advance through",
    )
    p_resume.set_defaults(func=cmd_resume)

    # 4. disagreements
    p_dis = sub.add_parser("disagreements", help="List open inter-agent scientific or methodological disputes")
    _add_ws_args(p_dis)
    p_dis.add_argument("--question", default=None, help="Filter disputes by question_id (e.g., Q001)")
    p_dis.set_defaults(func=cmd_disagreements)

    # 5. explore
    p_exp = sub.add_parser("explore", help="Run a bounded Phase 6 discovery pilot or pre-registered Decision F confirmation")
    _add_ws_args(p_exp)
    p_exp.add_argument("--question", default=None, help="Target candidate question_id (e.g., Q001)")
    p_exp.add_argument("--test-id", default=None, help="Explicit test_id for plan registration or execution")
    p_exp.add_argument("--pilot-spec-json", default=None, help="15-field PilotTestSpec JSON file or inline JSON")
    p_exp.add_argument("--script-file", default=None, help="Optional custom Python pilot script")
    p_exp.add_argument("--table-name", default=None, help="Target staged table name for built-in pilot script")
    p_exp.add_argument("--driver-col", default=None, help="Explicit driver column for built-in pilot script")
    p_exp.add_argument("--response-col", default=None, help="Explicit response column for built-in pilot script")
    p_exp.add_argument("--target-level", default=None, choices=["within_unit", "between_unit"], help="Target contrast level for built-in pilot script")
    p_exp.add_argument("--register-plan-only", action="store_true", help="Freeze and hash-lock test plan/script BEFORE Decision F without executing")
    p_exp.add_argument("--confirm-holdout", action="store_true", help="Execute pre-registered one-time holdout confirmation after approved Decision F")
    p_exp.add_argument("--independent-data-dir", default=None, help="External independent dataset directory for pre-registered confirmatory validation")
    p_exp.add_argument("--error-source-check", default=None, help="Error-source independence check status (requires Decision F attestation)")
    p_exp.set_defaults(func=cmd_explore)

    # 6. falsify
    p_fal = sub.add_parser("falsify", help="Run Phase 7 context-stripped independent falsification")
    _add_ws_args(p_fal)
    p_fal.add_argument("--question", default=None, help="Optional target question_id")
    p_fal.add_argument("--prepare-review-handoff", action="store_true", help="Emit unilateral DISCOVERY_HANDOFF.json")
    p_fal.add_argument("--human-authorized", action="store_true", help="Explicit human PI authorization for review handoff")
    p_fal.add_argument("--no-human-authorized", action="store_true", help="Mark review handoff unauthorized")
    p_fal.add_argument("--hop", type=int, default=1, help="Unilateral handoff hop counter (1 or 2)")
    p_fal.add_argument("--new-info", default=None, help="New evidence summary since prior hop (required when --hop 2)")
    p_fal.set_defaults(func=cmd_falsify)

    # 7. select
    p_sel = sub.add_parser("select", help="Record PI Decision F question selection and freeze 24-section RESEARCH_DESIGN_v01.md")
    _add_ws_args(p_sel)
    p_sel.add_argument("--questions", nargs="+", required=True, help="Selected question ID(s), e.g., Q001 or Q001,Q002")
    p_sel.add_argument("--reply", "--pi-rationale", dest="reply", required=True, help="Verbatim PI authorization statement")
    p_sel.add_argument("--reply-source", default="DIRECT_TERMINAL", choices=["DIRECT_TERMINAL", "HOST_RELAYED"])
    p_sel.add_argument("--unlock-holdout", action="store_true", help="Lock pre-registered holdout script(s) and authorize one-time holdout run")
    p_sel.add_argument("--attest-independent-error-source", action="store_true", help="PI Decision F attestation that external dataset has independent error sources")
    p_sel.add_argument("--allow-gate-override", action="store_true", help="Explicit PI override to select a hard-gate failed question")
    p_sel.add_argument("--approve", action="store_true", help="Explicitly mark reply as APPROVED")
    p_sel.add_argument("--reject", action="store_true", help="Explicitly mark reply as REJECTED")
    p_sel.set_defaults(func=cmd_select)

    # 8. portfolio
    p_port = sub.add_parser("portfolio", help="Compare projects or record Entry F 3-way cross-project links")
    p_port.add_argument("--memory-dir", default=None, help="External Long-Term Research Memory folder")
    p_port.add_argument("--data-dir", default=None, help="Optional raw data directory for isolation check")
    p_port.add_argument("--workspace", default=None, help="Optional _RESEARCH_DISCOVERY workspace path")
    p_port.add_argument("--connect", default=None, help="Comma-separated pair PROJ_A,PROJ_B to link")
    p_port.add_argument("--link-type", default="Shared Ecological Mechanism", choices=list(PORTFOLIO_LINK_TYPES_3))
    p_port.add_argument("--shared-currency", default=None, help="Shared physical currency or identification seam")
    p_port.add_argument("--differences", default=None, help="Construct, scale, and design differences")
    p_port.add_argument("--validation-plan", default=None, help="Plan to verify transferability")
    p_port.add_argument("--json", action="store_true", help="Emit structured UTF-8 JSON")
    p_port.set_defaults(func=cmd_portfolio)

    # 9. pause
    p_pause = sub.add_parser("pause", help="Checkpoint and pause workspace (or drop out-of-band pause if running)")
    _add_ws_args(p_pause)
    p_pause.add_argument("--reason", default="Paused by PI", help="Pause note")
    p_pause.set_defaults(func=cmd_pause)

    # 10. handoff
    p_hand = sub.add_parser("handoff", help="Verify 6-file figures and build clean allow-listed RESEARCH_HANDOFF.zip")
    _add_ws_args(p_hand)
    p_hand.add_argument("--hop", type=int, default=1, help="Unilateral handoff hop counter (1 or 2)")
    p_hand.add_argument("--new-info", default=None, help="New evidence summary since prior hop (required when --hop 2)")
    p_hand.add_argument("--human-authorized", action="store_true", help="Explicit human PI authorization for cross-skill handoff")
    p_hand.add_argument("--no-human-authorized", action="store_true", help="Explicitly mark handoff as lacking human authorization")
    p_hand.add_argument("--previous-handoff", default=None, help="Optional path or JSON of previous DISCOVERY_HANDOFF.json")
    p_hand.add_argument("--private-terms", default=None, help="Optional comma-separated extra project terms to block in export scan")
    p_hand.add_argument("--skip-zip", action="store_true", help="Write handoff markdown/JSON without building ZIP")
    p_hand.set_defaults(func=cmd_handoff)

    # 11. doctor (support)
    p_doc = sub.add_parser("doctor", help="Non-billable runtime, CLI adapter, and consent capability probe")
    _add_ws_args(p_doc)
    p_doc.add_argument("--allow-providers", default=None, help="Comma-separated providers to probe as authorized")
    p_doc.add_argument("--gemini-transport", default="agy", choices=["agy", "host_bridge"])
    p_doc.add_argument("--gemini-model", default="gemini-3.1-pro")
    p_doc.add_argument("--codex-quota-exhausted", action="store_true")
    p_doc.add_argument("--config-json", default=None)
    p_doc.set_defaults(func=cmd_doctor)

    # 12. submit (support)
    p_sub = sub.add_parser("submit", help="Submit a host-bridge packet response before resuming")
    _add_ws_args(p_sub)
    p_sub.add_argument("--task-id", required=True, help="Pending host-bridge task ID")
    p_sub.add_argument("--file", default=None, help="Path to markdown/text response file")
    p_sub.add_argument("--text", default=None, help="Inline response string")
    p_sub.add_argument("--model", required=True, help="Canonical reported model ID (e.g., gemini-3.1-pro)")
    p_sub.add_argument("--context-kind", default="FRESH_SUBAGENT_DECLARED")
    p_sub.add_argument("--packet-sha256", default=None, help="Optional expected SHA-256 digest of pending packet")
    p_sub.add_argument("--replication-id", default=None, help="Optional expected replication_id of pending packet")
    p_sub.add_argument(
        "--memory-exposed",
        action="store_true",
        help="Disclose that the host responder had pre-freeze Long-Term Memory context visible",
    )
    p_sub.add_argument(
        "--exposure",
        default=None,
        choices=["COLD", "PARTIAL", "EXPOSED"],
        help="Explicitly declare host responder exposure status (omitted remains UNDECLARED)",
    )
    p_sub.set_defaults(func=cmd_submit)

    # 13. decide (support)
    p_dec = sub.add_parser("decide", help="Record verbatim PI reply for an active Decision A-G brief")
    _add_ws_args(p_dec)
    p_dec.add_argument("--decision-id", required=True, help="Pending decision ID (e.g., DEC-001)")
    p_dec.add_argument("--reply", "--pi-rationale", dest="reply", required=True, help="Verbatim PI decision text")
    p_dec.add_argument("--option", default=None, help="Optional chosen option ID")
    p_dec.add_argument("--reply-source", default="DIRECT_TERMINAL", choices=["DIRECT_TERMINAL", "HOST_RELAYED"])
    p_dec.add_argument("--approve", action="store_true", help="Explicitly mark authorization gate reply as APPROVED")
    p_dec.add_argument("--reject", action="store_true", help="Explicitly mark authorization gate reply as REJECTED")
    p_dec.set_defaults(func=cmd_decide)

    # 14. memory (support)
    p_mem = sub.add_parser("memory", help="Inspect, enable, disable, or purge opt-in Long-Term Research Memory")
    p_mem.add_argument("memory_action", choices=["inspect", "enable", "disable", "purge"])
    p_mem.add_argument("--memory-dir", default=None, help="External Long-Term Research Memory directory")
    p_mem.add_argument("--data-dir", default=None, help="Optional raw data directory for isolation check")
    p_mem.add_argument("--workspace", default=None, help="Optional _RESEARCH_DISCOVERY workspace path")
    p_mem.add_argument("--id", default=None, help="Record ID (MEM-xxxx) for purge")
    p_mem.add_argument("--project-id", default=None, help="Optional project_id context for PROJECT_ONLY visibility")
    p_mem.add_argument("--json", action="store_true", help="Emit structured UTF-8 JSON")
    p_mem.set_defaults(func=cmd_memory)

    return parser


def main(argv: list[str] | None = None) -> int:
    configure_utf8_stdio()
    parser = build_parser()
    args = parser.parse_args(argv)
    try:
        return int(args.func(args))
    except (
        OrchestrationError,
        StateInvariantError,
        FreezeGateViolationError,
        HoldoutViolationError,
        RawDataModifiedError,
        SearchPrivacyError,
        ProvenanceLaunderingError,
        IncompleteFigureBundleError,
        PIDecisionValidationError,
        HandoffHopLimitError,
        ValueError,
        FileNotFoundError,
        OSError,
    ) as exc:
        if getattr(args, "json", False):
            sys.stdout.write(
                json.dumps({"status": "ERROR", "error_type": type(exc).__name__, "message": str(exc)}, ensure_ascii=False)
                + "\n"
            )
        else:
            sys.stderr.write(f"[{type(exc).__name__}] {exc}\n")
        if isinstance(exc, RawDataModifiedError):
            return EXIT_BLOCKED
        return EXIT_ERROR


if __name__ == "__main__":
    raise SystemExit(main())
