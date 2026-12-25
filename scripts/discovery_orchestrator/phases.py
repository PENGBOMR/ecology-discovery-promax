"""Deterministic Phases 0-8 controller for ecology-discovery-promax Layer 2 orchestration.

Implements D05-D08, D13, D18, D24-D42, and D46-D49 using only the Python 3.10+
standard library. Holds zero scientific tie-breaking vote: all scientific proposals,
critiques, and falsifications come from verified agent adapters or deterministic
ledger/gate rules.
"""

from __future__ import annotations

import copy
import csv
import dataclasses
import inspect
import io
import json
import math
import re
import sys
import time
import unicodedata
import uuid
from pathlib import Path
from typing import Any

from .adapters import AdapterRegistry
from .dag import DAGScheduler, make_cache_key
from .ledgers import LedgerStore
from .models import (
    CONSENT_TIER_RANK,
    DATA_STATUSES_11,
    EVIDENCE_SOURCES_6,
    EXIT_BLOCKED,
    EXIT_ERROR,
    EXIT_HOST_ACTION_REQUIRED,
    EXIT_OK,
    EXIT_WAITING_FOR_PI,
    READING_DEPTHS_4,
    TEST_STATUSES_5,
    AgentResult,
    AgentTask,
    Availability,
    BudgetLimits,
    CandidateVerdict,
    ConsentTier,
    ConservationError,
    DAGNode,
    DecisionCategory,
    ExistingStudyVerdict,
    ExposureStatus,
    FalsificationCheckOutcome,
    FreezeGateViolationError,
    GateStatus,
    HoldoutStatus,
    IndependenceRecord,
    MaturityTier,
    NegativeControlSpec,
    OrchestrationError,
    PhaseId,
    PilotTestSpec,
    ProjectStatus,
    QuestionOrigin,
    StateInvariantError,
    TaskStatus,
    sha256_bytes,
    sha256_text,
    utc_now_iso,
)
from .privacy_guard import (
    build_construct_only_query,
    extract_design_only_facts,
    is_tabular_text_or_json,
    sanitize_asset_display_name,
    screen_query,
    strip_code_comments_and_docstrings,
)
from .state import (
    StateStore,
    atomic_write_bytes,
    atomic_write_json,
    poll_control_commands,
    process_control_commands,
)
from .workspace import WorkspaceManager

_SECRET_CONFIG_KEYS: frozenset[str] = frozenset(
    {
        "anthropic_api_key",
        "openai_api_key",
        "gemini_api_key",
        "google_api_key",
        "anthropic_auth_token",
        "codex_api_key",
        "api_secret",
        "secret_key",
    }
)

_READING_DEPTH_RANK: dict[str, int] = {
    "NONE": 0,
    "MEMORY": 1,
    "RECORD-ONLY": 2,
    "ABSTRACT": 3,
    "FULL-TEXT": 4,
}

UNIT_CANDIDATE_PRIORITY: tuple[str, ...] = (
    "watershed_id",
    "watershed_code",
    "watershed",
    "catchment_id",
    "catchment_code",
    "catchment",
    "basin_id",
    "basin_code",
    "site_id",
    "site_code",
    "site",
    "station_id",
    "station_code",
    "station",
    "block_id",
    "block_code",
    "block",
    "grid_cell_id",
    "grid_cell_code",
    "plot_id",
    "plot_code",
    "plot",
    "transect_id",
    "transect_code",
    "mesocosm_id",
    "mesocosm_code",
    "chamber_id",
    "chamber_code",
    "sample_unit_id",
    "unit_id",
    "unit_code",
    "样地",
    "站点",
    "区组",
    "流域",
)

_OBSERVATION_ID_BLACKLIST: frozenset[str] = frozenset(
    {
        "id",
        "row_id",
        "rowid",
        "obs_id",
        "observation_id",
        "record_id",
        "sample_id",
        "subsample_id",
        "measurement_id",
        "reading_id",
        "entry_id",
        "specimen_id",
        "replicate_id",
        "rep_id",
        "index",
        "uuid",
    }
)

_PHASE4_DIRECTIONAL_NOISE: frozenset[str] = frozenset(
    {
        "increase",
        "increases",
        "increased",
        "increasing",
        "decrease",
        "decreases",
        "decreased",
        "decreasing",
        "suppress",
        "suppresses",
        "suppressed",
        "suppressing",
        "enhance",
        "enhances",
        "enhanced",
        "enhancing",
        "attenuate",
        "attenuates",
        "attenuated",
        "accelerate",
        "accelerates",
        "accelerated",
        "decline",
        "declines",
        "declined",
        "rise",
        "rises",
        "rose",
        "fall",
        "falls",
        "fell",
        "drive",
        "drives",
        "driven",
        "cause",
        "causes",
        "caused",
        "reduce",
        "reduces",
        "reduced",
        "induce",
        "induces",
        "induced",
        "inhibit",
        "inhibits",
        "inhibited",
        "stimulate",
        "stimulates",
        "stimulated",
        "amplify",
        "amplifies",
        "amplified",
        "amplifying",
        "dampen",
        "dampens",
        "dampened",
        "dampening",
        "asymmetrically",
        "asymmetric",
        "symmetrically",
        "symmetric",
        "nonlinear",
        "nonlinearly",
        "monotonically",
        "monotonic",
        "steeply",
        "gradually",
        "markedly",
        "modestly",
        "substantially",
        "consistently",
        "divergent",
        "convergent",
        "elevated",
        "depressed",
        "sharply",
        "strongly",
        "weakly",
        "rapidly",
        "slowly",
        "higher",
        "lower",
        "positive",
        "negative",
        "significant",
        "significantly",
        "slope",
        "slopes",
        "correlation",
        "correlated",
        "regression",
        "effect",
        "effects",
        "impact",
        "impacts",
        "influence",
        "shift",
        "shifts",
        "alter",
        "alters",
        "within",
        "between",
        "across",
        "plot",
        "plots",
        "site",
        "sites",
        "block",
        "blocks",
        "unit",
        "units",
        "mean",
        "total",
        "ratio",
    }
)

_UNCHARGED_UNAVAILABLE_STATUSES: frozenset[str] = frozenset(
    {
        Availability.QUOTA_EXHAUSTED.value,
        Availability.AUTH_REQUIRED.value,
        Availability.NOT_INSTALLED.value,
        Availability.NOT_AUTHORIZED.value,
        Availability.DISABLED_BY_USER.value,
    }
)

CANDIDATE_MATRIX_COLUMNS: list[str] = [
    "question_id",
    "title",
    "question_text",
    "origin",
    "maturity",
    "independent_unit",
    "estimand_id",
    "estimand_version",
    "mechanism_summary",
    "prediction_wedge",
    "identifiability",
    "null_value_mde",
    "protected_lanes",
    "audit_flag",
    "branch_status",
    "verdict",
]

DECISION_MATRIX_15_COLUMNS: list[str] = [
    "question_id",
    "estimand_version",
    "G1_construct_estimand_validity",
    "G2_artifact_turnover_separation",
    "G3_identifiability",
    "G4_falsification_survival",
    "D05_scientific_importance",
    "D06_belief_revision_potential",
    "D07_informative_null_mde",
    "D08_substantive_novelty_depth",
    "D09_hypothesis_wedge_strength",
    "D10_error_source_replication",
    "D11_pilot_control_robustness",
    "D12_confirmatory_availability",
    "D13_feasibility_reversibility",
    "D14_management_decision_leverage",
    "D15_program_connectivity_context_only",
    "verdict",
]

PHASE7_CHECK_NAMES_10: tuple[str, ...] = (
    "C01_construct_indicator_estimand_fidelity",
    "C02_dgp_selection_and_missingness_bias",
    "C03_algebraic_closure_and_shared_product_circularity",
    "C04_pseudoreplication_and_independent_error_sources",
    "C05_unmeasured_spatiotemporal_confounding_and_scale",
    "C06_compositional_turnover_vs_within_unit_process",
    "C07_auxiliary_assumptions_and_negative_control_unit",
    "C08_sensitivity_and_multiplicity_looks_accounting",
    "C09_equal_power_h0_or_abiotic_rival_sufficiency",
    "C10_sign_flip_vulnerability_scope_and_triviality",
)


def _load_profile_table_fn() -> Any:
    scripts_dir = Path(__file__).resolve().parent.parent
    if str(scripts_dir) not in sys.path:
        sys.path.insert(0, str(scripts_dir))
    import profile_tabular_data as ptd  # noqa: PLC0415

    return ptd.profile_table


def _try_import_packets() -> Any:
    try:
        from . import packets  # noqa: PLC0415

        return packets
    except ImportError:
        return None


def _try_import_safeguards() -> Any:
    try:
        from . import safeguards  # noqa: PLC0415

        return safeguards
    except ImportError:
        return None


def _call_flexible(fn: Any, *args: Any, **kwargs: Any) -> Any:
    """Invoke sibling module helper adapting cleanly to positional or keyword signatures."""
    sig = inspect.signature(fn)
    params = sig.parameters
    has_var_kw = any(p.kind == inspect.Parameter.VAR_KEYWORD for p in params.values())
    if has_var_kw:
        return fn(*args, **kwargs)
    accepted_kw = {k: v for k, v in kwargs.items() if k in params}
    return fn(*args, **accepted_kw)


def _norm_compare_key(raw: str) -> str:
    cleaned = re.sub(r"[^a-z0-9\u4e00-\u9fff]+", " ", str(raw or "").lower()).strip()
    return re.sub(r"\s+", " ", cleaned)


_CASE_SENSITIVE_SI_SPEC_RE = re.compile(
    r"(?<![A-Za-z])(?:[TGMkhdmu\u03bcnpf](?:g|m|J|W|Pa|mol|L|l|Hz|V|A|N|S|C|Bq|Gy|Sv|kat))(?=(?:[\-\^/\d\s.,;)\]]|$))"
)


def _contains_unpaired_surrogate(obj: Any) -> bool:
    """Iterative unpaired UTF-16 surrogate check immune to deeply nested JSON RecursionError (R5-NEW-P0-01, R5-NEW-P0-02)."""
    stack: list[Any] = [obj]
    seen_ids: set[int] = set()
    while stack:
        cur = stack.pop()
        if isinstance(cur, str):
            if any(0xD800 <= ord(ch) <= 0xDFFF for ch in cur):
                return True
        elif isinstance(cur, dict):
            cid = id(cur)
            if cid in seen_ids:
                continue
            seen_ids.add(cid)
            for k, v in cur.items():
                stack.append(k)
                stack.append(v)
        elif isinstance(cur, (list, tuple, set)):
            cid = id(cur)
            if cid in seen_ids:
                continue
            seen_ids.add(cid)
            stack.extend(cur)
    return False


def _scrub_utf8_surrogates(text: Any) -> str:
    s = str(text or "")
    if any(0xD800 <= ord(ch) <= 0xDFFF for ch in s):
        return s.encode("utf-8", "replace").decode("utf-8")
    return s


def _scrub_surrogates_obj(obj: Any, *, _depth: int = 0) -> Any:
    if _depth > 64:
        return "[NESTING_DEPTH_EXCEEDED]"
    if isinstance(obj, str):
        return _scrub_utf8_surrogates(obj)
    if isinstance(obj, dict):
        return {
            _scrub_utf8_surrogates(k): _scrub_surrogates_obj(v, _depth=_depth + 1)
            for k, v in obj.items()
        }
    if isinstance(obj, list):
        return [_scrub_surrogates_obj(x, _depth=_depth + 1) for x in obj]
    return obj


def _norm_math_spec(raw: Any) -> str:
    """Normalize whitespace while preserving math/arrow symbols (~, ↑, ↓, ≥, ≤, ≠, ±, +, -, *, /, ^, =, <, >, %, .) and case-sensitive SI prefixes (R3-NEW-P0-01, R6-1)."""
    raw_s = unicodedata.normalize("NFKC", str(raw or "")).replace("\u2212", "-")
    if not raw_s.strip():
        return ""
    si_sig = ",".join(_CASE_SENSITIVE_SI_SPEC_RE.findall(raw_s))
    cleaned = re.sub(
        r"[^a-z0-9\u4e00-\u9fff+\-*/^=<>%~.\u00b1\u2190-\u21ff\u2248\u2260\u2264\u2265()_]+",
        " ",
        raw_s.lower(),
    ).strip()
    base = re.sub(r"\s+", " ", cleaned)
    return f"{base}|si:{si_sig}" if si_sig else base


_MISSING_CELL_TOKENS: frozenset[str] = frozenset(
    {"", "na", "n/a", "nan", "null", "none", "nil", ".", "-", "--", "missing", "nd"}
)


def _scan_delimited_structure_only(
    fpath: Path,
    *,
    explicit_unit_col: str | None = None,
) -> dict[str, Any]:
    """Pure-stdlib pre-split header & unit-column cardinality scan for CSV/TSV/TXT without parsing outcome values (C-P1-05)."""
    if not fpath.is_file():
        return {"status": "error", "row_count": 0, "column_count": 0, "columns": []}

    raw_bytes = fpath.read_bytes()
    text = raw_bytes.decode("utf-8-sig", errors="replace")
    lines = [ln for ln in text.splitlines() if ln.strip()]
    if not lines:
        return {"status": "complete", "row_count": 0, "column_count": 0, "columns": []}

    ext = fpath.suffix.lower()
    if ext == ".tsv":
        delim = "\t"
    elif ext == ".csv":
        delim = ","
    else:
        sample = "\n".join(lines[:10])
        if "\t" in lines[0]:
            delim = "\t"
        elif ";" in lines[0] and "," not in lines[0]:
            delim = ";"
        else:
            try:
                dialect = csv.Sniffer().sniff(sample, delimiters=",\t;|")
                delim = dialect.delimiter
            except csv.Error:
                delim = ","

    reader = csv.reader(lines, delimiter=delim)
    raw_headers = next(reader, [])
    headers = [h.strip() for h in raw_headers]
    while headers and not headers[-1]:
        headers.pop()
    if not headers:
        return {"status": "complete", "row_count": 0, "column_count": 0, "columns": []}

    approved_lower = {u.lower() for u in UNIT_CANDIDATE_PRIORITY}
    if explicit_unit_col and explicit_unit_col.strip():
        approved_lower.add(explicit_unit_col.strip().lower())

    n_cols = len(headers)
    missing_counts = [0] * n_cols
    exp_low_clean = explicit_unit_col.strip().lower() if (explicit_unit_col and explicit_unit_col.strip()) else ""
    approved_levels: dict[int, set[str]] = {
        idx: set()
        for idx, h in enumerate(headers)
        if (h.lower() in approved_lower and h.lower() not in _OBSERVATION_ID_BLACKLIST)
        or (exp_low_clean and h.lower() == exp_low_clean)
    }
    row_count = 0
    for row in reader:
        if not any(cell.strip() for cell in row):
            continue
        row_count += 1
        for idx in range(n_cols):
            val = row[idx].strip() if idx < len(row) else ""
            if val.lower() in _MISSING_CELL_TOKENS:
                missing_counts[idx] += 1
            elif idx in approved_levels:
                approved_levels[idx].add(re.sub(r"\s+", " ", val).casefold())

    cols_out: list[dict[str, Any]] = []
    for idx, h in enumerate(headers):
        miss_rate = round(missing_counts[idx] / row_count, 4) if row_count > 0 else 0.0
        eff_levels: int | None = len(approved_levels[idx]) if idx in approved_levels else None
        cols_out.append(
            {
                "name": h,
                "inferred_kind": "identifier_or_text" if idx in approved_levels else "structure_only_redacted",
                "missing_count": missing_counts[idx],
                "missing_rate": miss_rate,
                "effective_distinct_levels": eff_levels,
                "is_constant": (eff_levels == 1) if (eff_levels is not None and row_count > 0) else None,
                "suspected_sentinel_count": 0,
                "unparsed_token_count": 0,
                "numeric_summary": None,
            }
        )

    return {
        "status": "complete",
        "format": "csv",
        "row_count": row_count,
        "column_count": n_cols,
        "columns": cols_out,
        "candidate_structures": [],
        "xlsx_formulas": [],
    }


class PhaseController:
    """Deterministic orchestrator driving Phases 0 through 8 across workspace, ledgers, and DAG."""

    def __init__(
        self,
        workspace: WorkspaceManager,
        state_store: StateStore,
        ledgers: LedgerStore,
        registry: AdapterRegistry,
        scheduler: DAGScheduler | None = None,
        *,
        pilot_runner: Any | None = None,
        pi_governance: Any | None = None,
        memory_store: Any | None = None,
    ) -> None:
        self.workspace = workspace
        self.state_store = state_store
        self.ledgers = ledgers
        self.registry = registry
        self.scheduler = scheduler or _call_flexible(DAGScheduler, workspace_root=workspace.workspace_root)
        if (
            getattr(self.scheduler, "workspace_root", None) is None
            and getattr(self.scheduler, "_workspace_root", None) is None
            and hasattr(self.scheduler, "bind_workspace")
        ):
            self.scheduler.bind_workspace(workspace.workspace_root)
        self.pilot_runner = pilot_runner
        self.pi_governance = pi_governance
        self.memory_store = memory_store

    def _get_pi_governance(self) -> Any:
        if self.pi_governance is not None:
            return self.pi_governance
        from .pi_governance import PIGovernance  # noqa: PLC0415

        self.pi_governance = PIGovernance(
            self.workspace.workspace_root,
            state_store=self.state_store,
            ledgers=self.ledgers,
        )
        return self.pi_governance

    def _effective_config(self, config: dict[str, Any] | None = None) -> dict[str, Any]:
        """Merge persisted 00_PROJECT/PROJECT_CONFIG.json with caller config overrides (A-P1-27)."""
        cfg_file = self.workspace.workspace_root / "00_PROJECT" / "PROJECT_CONFIG.json"
        persisted: dict[str, Any] = {}
        if cfg_file.is_file():
            try:
                loaded = json.loads(cfg_file.read_text(encoding="utf-8"))
                if isinstance(loaded, dict):
                    persisted = loaded
            except (OSError, json.JSONDecodeError):
                persisted = {}
        incoming = dict(config or {})
        merged = {**persisted, **incoming}
        if isinstance(persisted.get("providers"), dict) and isinstance(incoming.get("providers"), dict):
            merged_provs = dict(persisted["providers"])
            for pname, pval in incoming["providers"].items():
                if isinstance(merged_provs.get(pname), dict) and isinstance(pval, dict):
                    merged_provs[pname] = {**merged_provs[pname], **pval}
                else:
                    merged_provs[pname] = pval
            merged["providers"] = merged_provs
        return merged

    def _refresh_available_agents(self, state: dict[str, Any], cfg: dict[str, Any]) -> dict[str, dict[str, Any]]:
        """Probe adapters and sync availability into state while preserving outputs counters (A-P0-8)."""
        probed = self.registry.probe_all(cfg)
        prev_agents = state.get("available_agents") or {}
        for name, meta in probed.items():
            old_outputs = 0
            if isinstance(prev_agents.get(name), dict):
                old_outputs = int(prev_agents[name].get("outputs", 0))
            meta["outputs"] = old_outputs
        state["available_agents"] = probed
        return probed

    @staticmethod
    def _mark_phase_completed(state: dict[str, Any], phase: PhaseId) -> None:
        state.setdefault("execution_disclosure", {})["last_completed_phase"] = phase.value

    def _get_memory_store(self, config: dict[str, Any] | None = None) -> Any | None:
        if self.memory_store is not None:
            return self.memory_store
        cfg = config or {}
        mem_dir = cfg.get("memory_dir")
        mem_enabled = bool(cfg.get("memory_enabled", bool(mem_dir)))
        if not mem_enabled and not mem_dir:
            return None
        from .memory import LongTermMemory  # noqa: PLC0415

        try:
            self.memory_store = LongTermMemory(
                memory_dir=Path(mem_dir) if mem_dir else None,
                enabled=mem_enabled,
                data_dir=self.workspace.data_dir,
            )
            return self.memory_store
        except Exception:  # noqa: BLE001
            if mem_enabled:
                raise
            return None

    def _get_pilot_runner(self) -> Any:
        if self.pilot_runner is not None:
            return self.pilot_runner
        from .pilot_runner import PilotRunner  # noqa: PLC0415

        self.pilot_runner = PilotRunner(
            workspace=self.workspace,
            state_store=self.state_store,
            ledgers=self.ledgers,
        )
        return self.pilot_runner

    def _provider_consent_tier(self, provider: str, cfg: dict[str, Any] | None = None) -> str:
        """Resolve effective outbound consent tier for provider (B11)."""
        c_override = str((cfg or {}).get("packet_delivery_tier") or "").strip().upper()
        if c_override == ConsentTier.BRIEF_ONLY.value:
            return ConsentTier.BRIEF_ONLY.value
        try:
            p_tier = self.registry.get_adapter(provider).get_consent_tier()
        except KeyError:
            p_tier = ConsentTier.BRIEF_AND_AGGREGATES.value
        if p_tier == ConsentTier.BRIEF_ONLY.value:
            return ConsentTier.BRIEF_ONLY.value
        return ConsentTier.BRIEF_AND_AGGREGATES.value

    def _poll_pause_or_control(self, state: dict[str, Any]) -> bool:
        """Process _internal/control/ inbox per-message via process_control_commands (B8)."""
        paused = False

        def _apply_cmd(cmd: dict[str, Any]) -> None:
            nonlocal paused
            kind = str(cmd.get("command_kind", "")).lower()
            payload = cmd.get("payload") if isinstance(cmd.get("payload"), dict) else {}
            if kind == "pause":
                state["project_status"] = ProjectStatus.PAUSED.value
                state["next_actions"] = ["Project paused by PI control message; run 'resume' to continue."]
                paused = True
            elif kind in {"decide", "decision_reply"} and payload.get("decision_id") and payload.get("reply_text"):
                gov = self._get_pi_governance()
                _call_flexible(
                    gov.record_decision_reply,
                    state,
                    decision_id=str(payload["decision_id"]),
                    reply_text=str(payload["reply_text"]),
                    chosen_option=payload.get("chosen_option"),
                    reply_source=str(payload.get("reply_source", "DIRECT_TERMINAL")),
                    explicit_approved=payload.get("explicit_approved"),
                    scheduler=self.scheduler,
                )

        process_control_commands(self.workspace.workspace_root, _apply_cmd)
        if paused:
            self.state_store.save(state)
        return paused

    def _load_baseline_manifest(self) -> dict[str, Any] | None:
        mpath = self.workspace.workspace_root / "_internal" / "raw_asset_manifest.json"
        if mpath.is_file():
            try:
                loaded = json.loads(mpath.read_text(encoding="utf-8"))
                if isinstance(loaded, dict) and isinstance(loaded.get("files"), dict):
                    return loaded
            except (OSError, json.JSONDecodeError):
                return None
        return None

    def _verify_raw_untouched_or_block(
        self,
        state: dict[str, Any],
        *,
        force_rehash: bool = False,
    ) -> tuple[bool, list[str]]:
        mpath = self.workspace.workspace_root / "_internal" / "raw_asset_manifest.json"
        baseline = self._load_baseline_manifest()
        if baseline is None:
            if mpath.exists() or state.get("data_versions"):
                state["project_status"] = ProjectStatus.BLOCKED.value
                state["next_actions"] = [
                    "Baseline _internal/raw_asset_manifest.json is missing or unreadable; restore integrity manifest."
                ]
                self.state_store.save(state)
                return False, ["_internal/raw_asset_manifest.json"]
            return True, []
        ok, changed = self.workspace.verify_raw_assets_untouched(baseline, force_rehash=force_rehash)
        if not ok:
            state["project_status"] = ProjectStatus.BLOCKED.value
            state["next_actions"] = [
                f"Raw data integrity tripwire triggered on {changed}; verify files before resuming."
            ]
            self.state_store.save(state)
        return ok, changed

    def _record_agent_session(
        self,
        state: dict[str, Any],
        task: AgentTask,
        res: AgentResult,
        *,
        is_falsification: bool = False,
    ) -> None:
        sessions = state.setdefault("agent_sessions", [])
        sessions.append(
            {
                "session_id": f"ses_{len(sessions) + 1:04d}_{uuid.uuid4().hex[:6]}",
                "task_id": task.task_id,
                "agent": res.agent_name,
                "family": res.family,
                "reported_model": res.reported_model,
                "packet_sha256": task.packet_sha256,
                "raw_log_relpath": res.raw_stdout_path,
                "status": res.status,
                "duration_s": round(float(res.duration_s), 4),
                "recorded_utc": utc_now_iso(),
            }
        )
        if res.succeeded:
            ag_map = state.setdefault("available_agents", {})
            ag_entry = ag_map.setdefault(res.agent_name, {"availability": Availability.AVAILABLE.value, "outputs": 0})
            if isinstance(ag_entry, dict):
                ag_entry["outputs"] = int(ag_entry.get("outputs", 0)) + 1
        elif res.status in {Availability.QUOTA_EXHAUSTED.value, Availability.AUTH_REQUIRED.value}:
            ag_map = state.setdefault("available_agents", {})
            ag_entry = ag_map.setdefault(res.agent_name, {"availability": res.status, "outputs": 0})
            if isinstance(ag_entry, dict):
                ag_entry["availability"] = res.status
                ag_entry["circuit_open"] = True
        if res.transport != "host_bridge" and float(res.duration_s or 0.0) > 0.0:
            usage = state.setdefault("resource_usage", {})
            usage["wall_clock_s"] = round(float(usage.get("wall_clock_s", 0.0)) + float(res.duration_s), 4)
        if (
            res.status != TaskStatus.AWAITING_HOST.value
            and res.transport != "host_bridge"
            and res.exit_code is not None
            and res.status not in _UNCHARGED_UNAVAILABLE_STATUSES
        ):
            billable_attempts = max(1, int(res.attempts or 1))
            extra_retries = max(0, billable_attempts - 1)
            usage = state.setdefault("resource_usage", {})
            usage["agent_calls_used"] = int(usage.get("agent_calls_used", 0)) + billable_attempts
            usage["retries_used"] = int(usage.get("retries_used", 0)) + extra_retries
            if is_falsification:
                usage["falsification_calls_used"] = int(usage.get("falsification_calls_used", 0)) + billable_attempts
                limits = (
                    BudgetLimits.from_dict(usage.get("limits", {}))
                    if usage.get("limits")
                    else BudgetLimits.for_mode(usage.get("mode", "Standard"))
                )
                usage["falsification_reserve_remaining"] = max(
                    0,
                    limits.falsification_reserve_calls - int(usage["falsification_calls_used"]),
                )

    def _cached_turn_integrity_ok(self, cached_entry: dict[str, Any]) -> bool:
        """Verify cached scientific response digest AND archived raw CLI/host log SHA-256 on disk before reuse (C-P1-03)."""
        out_txt = cached_entry.get("output_text")
        if not isinstance(out_txt, str) or not out_txt.strip() or _contains_unpaired_surrogate(out_txt):
            return False
        exp_out_sha = str(cached_entry.get("output_sha256") or "").strip()
        if not exp_out_sha or sha256_text(out_txt) != exp_out_sha:
            return False
        transport = str(cached_entry.get("transport") or "").strip().lower()
        raw_p = str(cached_entry.get("raw_stdout_path") or "").strip()
        raw_sha = str(cached_entry.get("raw_stdout_sha256") or "").strip()
        if transport == "host_bridge":
            if raw_p:
                p_hb = Path(raw_p)
                res_hb = p_hb if p_hb.is_absolute() else (self.workspace.workspace_root / p_hb)
                if not res_hb.is_file():
                    return False
                if raw_sha:
                    try:
                        if sha256_bytes(res_hb.read_bytes()) != raw_sha:
                            return False
                    except OSError:
                        return False
            return True
        if not raw_p or not raw_sha:
            return False
        p_cand = Path(raw_p)
        resolved = p_cand if p_cand.is_absolute() else (self.workspace.workspace_root / p_cand)
        if not resolved.is_file():
            return False
        try:
            return sha256_bytes(resolved.read_bytes()) == raw_sha
        except OSError:
            return False

    def _dispatch_agent_task(
        self,
        provider: str,
        task: AgentTask,
        *,
        state: dict[str, Any],
        limits: BudgetLimits,
        is_falsification: bool = False,
    ) -> AgentResult:
        """Execute an adapter task under exact reserve/wall-clock retry guards and verify raw log SHA-256 integrity (C-P1-03, NEW-P1-01, B-P1-15, C-P1-23)."""
        usage = state.setdefault("resource_usage", {})
        calls_used = int(usage.get("agent_calls_used", 0))
        fals_used = int(usage.get("falsification_calls_used", 0))
        wall_used = float(usage.get("wall_clock_s", 0.0))
        total_calls_left = max(0, int(limits.max_agent_calls) - calls_used)
        if is_falsification:
            permitted_calls_left = total_calls_left
        else:
            reserve_rem = max(0, int(limits.falsification_reserve_calls) - fals_used)
            permitted_calls_left = max(0, total_calls_left - reserve_rem)
            if task.metadata.get("is_new_exploration"):
                exp_cap = max(1, int(limits.max_agent_calls * limits.exploration_freeze_fraction))
                permitted_calls_left = min(permitted_calls_left, max(0, exp_cap - calls_used))

        wall_left = float(limits.max_wall_clock_s) - wall_used
        if wall_left <= 0.0 or permitted_calls_left <= 0:
            return AgentResult(
                task_id=task.task_id,
                agent_name=provider,
                family="UNVERIFIED",
                status=Availability.TIMEOUT.value if wall_left <= 0.0 else Availability.RATE_LIMITED_TRANSIENT.value,
                output_text=None,
                exit_code=None,
                requested_model=None,
                reported_model=None,
                transport="budget_guard",
                context_kind="FRESH_PROCESS",
                file_reach="NONE",
                error_detail="BUDGET_EXHAUSTED_DECISION_D: zero remaining wall-clock or non-reserve call budget.",
                attempts=0,
            )

        capped_timeout = max(1, min(int(task.timeout_s), int(math.ceil(wall_left))))
        updated_meta = {
            **dict(task.metadata),
            "allow_transient_retry": bool(permitted_calls_left >= 2 and wall_left > 5.0),
            "remaining_call_allowance": permitted_calls_left,
        }
        task = dataclasses.replace(task, timeout_s=capped_timeout, metadata=updated_meta)

        res = self.registry.run_task(provider, task)

        # C-P1-03 & NEW-P1-01: Require verified on-disk raw log & SHA-256 on succeeded CLI runs using dataclasses.replace
        if res.succeeded:
            if res.transport != "host_bridge" and (not res.raw_stdout_path or not res.raw_stdout_sha256):
                res = dataclasses.replace(
                    res,
                    status=Availability.FAILED_UNCLASSIFIED.value,
                    output_text=None,
                    error_detail="RAW_LOG_MISSING: succeeded CLI task lacked raw_stdout_path or raw_stdout_sha256",
                )
            elif res.raw_stdout_path:
                raw_cand = Path(res.raw_stdout_path)
                resolved_log = (
                    raw_cand if raw_cand.is_absolute() else (self.workspace.workspace_root / raw_cand)
                )
                if not resolved_log.is_file():
                    res = dataclasses.replace(
                        res,
                        status=Availability.FAILED_UNCLASSIFIED.value,
                        output_text=None,
                        error_detail=f"RAW_LOG_MISSING: expected raw log at {res.raw_stdout_path}",
                    )
                elif res.raw_stdout_sha256:
                    raw_bytes = resolved_log.read_bytes()
                    actual_log_sha = sha256_bytes(raw_bytes)
                    if actual_log_sha != res.raw_stdout_sha256:
                        res = dataclasses.replace(
                            res,
                            status=Availability.FAILED_UNCLASSIFIED.value,
                            output_text=None,
                            error_detail=(
                                f"RAW_LOG_SHA256_MISMATCH: expected {res.raw_stdout_sha256}, got {actual_log_sha}"
                            ),
                        )
                    else:
                        ws_resolved = self.workspace.workspace_root.resolve()
                        try:
                            rel_log = resolved_log.resolve().relative_to(ws_resolved).as_posix()
                        except ValueError:
                            safe_tid = re.sub(r"[^A-Za-z0-9_.\-]+", "_", str(task.task_id))[:80]
                            arch_rel = f"_internal/raw_logs/{safe_tid}_{actual_log_sha[:12]}.log"
                            atomic_write_bytes(self.workspace.workspace_root / arch_rel, raw_bytes)
                            rel_log = arch_rel
                        res = dataclasses.replace(res, raw_stdout_path=rel_log)

        self._record_agent_session(state, task, res, is_falsification=is_falsification)
        return res

    def bump_question_estimand_version(
        self,
        state: dict[str, Any],
        question_id: str,
        new_estimand: str,
        *,
        reason: str = "Reframed estimand specification",
        actor: str = "coordinator",
        adopted_hypotheses: list[dict[str, Any]] | None = None,
    ) -> int:
        """Persist estimand bump to journal FIRST, then clear version-scoped literature/pilot/confirmation/verdict state (NEW-P1-02, C-P1-20)."""
        del actor
        clean_est = str(new_estimand or "").strip()
        if not clean_est:
            raise ValueError("new_estimand must be non-empty when bumping estimand_version.")
        target_q = next(
            (q for q in state.get("candidate_questions", []) if q.get("question_id") == question_id),
            None,
        )
        if target_q is None:
            raise KeyError(f"Unknown question_id '{question_id}' in candidate_questions.")
        prev_ver = int(target_q.get("estimand_version", 1))
        prev_est = str(target_q.get("estimand") or "")
        next_ver = prev_ver + 1
        rev_now = int(state.get("execution_disclosure", {}).get("state_revision", 0))

        # NEW-B-P0-02, NEW-P1-02 & R6-2: Write durable estimand revision (with adopted_hypotheses) to append-only journal BEFORE mutating state!
        self.ledgers.append_estimand_revision(
            question_id=question_id,
            previous_version=prev_ver,
            estimand_version=next_ver,
            estimand=clean_est,
            previous_estimand=prev_est,
            independent_unit=target_q.get("independent_unit"),
            estimand_id=str(target_q.get("estimand_id") or f"EST_{question_id}"),
            prediction_wedge=target_q.get("prediction_wedge"),
            adopted_hypotheses=adopted_hypotheses,
            reason=reason,
            project_id=state.get("project_id"),
            state_revision=rev_now,
        )

        target_q["estimand"] = clean_est
        target_q["estimand_version"] = next_ver
        target_q.pop("estimand_recovery_incomplete", None)
        for stale_design_k in (
            "phase5_decision_rule",
            "mvt_and_negative_control",
            "driver_col",
            "response_col",
            "table_name",
            "target_level",
            "test_design_incomplete",
        ):
            target_q.pop(stale_design_k, None)
        target_q["literature_status"] = "PENDING"
        target_q["originality_status"] = "UNVERIFIED"
        target_q["pilot_screening_status"] = "UNTESTED"
        target_q["pilot_estimand_version"] = None
        target_q["confirmation_status"] = "UNCONFIRMED"
        target_q["falsification_completed"] = False
        target_q["falsified_estimand_version"] = None
        target_q["falsification_checks"] = {}
        target_q["verdict"] = None
        target_q["gates_g1_g4"] = {
            "G1": GateStatus.UNKNOWN.value,
            "G2": GateStatus.UNKNOWN.value,
            "G3": GateStatus.UNKNOWN.value,
            "G4": GateStatus.UNKNOWN.value,
        }
        target_q["diagnostics_d05_d15"] = {}

        # C-P1-20: Clear stale unversioned or prior-version disagreements for question_id
        state["unresolved_disagreements"] = [
            d
            for d in state.get("unresolved_disagreements", [])
            if d.get("question_id") != question_id or int(d.get("estimand_version") or prev_ver) == next_ver
        ]

        # C-P1-20: Only adopt explicitly supplied revised hypotheses for next_ver (never silently clone stale predictions!)
        if adopted_hypotheses:
            active_hyps = state.setdefault("active_hypotheses", [])
            existing_next = {
                str(h.get("hypothesis_id"))
                for h in active_hyps
                if h.get("question_id") == question_id and int(h.get("estimand_version", 0)) == next_ver
            }
            for idx_h, hyp in enumerate(adopted_hypotheses, start=1):
                if isinstance(hyp, dict) and str(hyp.get("statement") or "").strip():
                    new_hid = str(hyp.get("hypothesis_id") or f"{question_id}_H{idx_h}_V{next_ver}")
                    if new_hid not in existing_next:
                        active_hyps.append(
                            {
                                **dict(hyp),
                                "hypothesis_id": new_hid,
                                "question_id": question_id,
                                "estimand_version": next_ver,
                            }
                        )
                        existing_next.add(new_hid)

        self.state_store.save(state)
        return next_ver

    def _outcome(
        self,
        phase: PhaseId,
        exit_code: int,
        state: dict[str, Any],
        artifacts: list[str],
        summary: str,
    ) -> dict[str, Any]:
        return {
            "phase": phase.value,
            "exit_code": exit_code,
            "status": state.get("project_status"),
            "state": state,
            "artifacts_written": artifacts,
            "summary": summary,
        }

    # =========================================================================
    # PHASE 0: Startup, Read-Only Fingerprint, Capability Probe & PI Memory Scan
    # =========================================================================

    def run_phase_0(
        self,
        state: dict[str, Any] | None = None,
        config: dict[str, Any] | None = None,
        *,
        project_name: str = "v01",
        mode: str = "Standard",
        pi_notes: str = "",
    ) -> dict[str, Any]:
        cfg = dict(config or {})
        self.workspace.ensure_base()
        artifacts: list[str] = []

        if state is None:
            if self.state_store.state_path.is_file():
                state = self.state_store.load()
            else:
                state = self.state_store.initialize(
                    project_name=project_name,
                    mode=cfg.get("mode", mode),
                    memory_dir=cfg.get("memory_dir"),
                )

        state["current_phase"] = PhaseId.PHASE_0_INIT.value
        state["project_status"] = ProjectStatus.INITIALIZING.value

        limits = BudgetLimits.for_mode(state.get("resource_usage", {}).get("mode", cfg.get("mode", mode)))
        state["resource_usage"]["limits"] = limits.to_dict()

        cfg_file = self.workspace.workspace_root / "00_PROJECT" / "PROJECT_CONFIG.json"
        existing_cfg: dict[str, Any] = {}
        if cfg_file.is_file():
            try:
                loaded_existing = json.loads(cfg_file.read_text(encoding="utf-8"))
                if isinstance(loaded_existing, dict):
                    existing_cfg = loaded_existing
            except (OSError, json.JSONDecodeError):
                existing_cfg = {}

        def _is_secret_cfg_key(k_raw: str) -> bool:
            kl = k_raw.lower()
            if kl in {"allow_env_api_key", "allow_env_api_keys"}:
                return False
            return kl in _SECRET_CONFIG_KEYS or kl.endswith(("_api_key", "_auth_token", "_secret"))

        merged_cfg = self._effective_config(cfg)
        safe_cfg = {k: v for k, v in merged_cfg.items() if not _is_secret_cfg_key(k)}
        if "providers" in safe_cfg and isinstance(safe_cfg["providers"], dict):
            cleaned_provs: dict[str, Any] = {}
            for pname, pval in safe_cfg["providers"].items():
                if isinstance(pval, dict):
                    cleaned_provs[pname] = {
                        pk: (str(pv) if isinstance(pv, Path) else pv)
                        for pk, pv in pval.items()
                        if not callable(pv) and not _is_secret_cfg_key(pk)
                    }
            safe_cfg["providers"] = cleaned_provs

        atomic_write_json(cfg_file, safe_cfg)
        atomic_write_json(
            self.workspace.workspace_root / "00_PROJECT" / "RESOURCE_LIMITS.json",
            limits.to_dict(),
        )
        artifacts.extend(["00_PROJECT/PROJECT_CONFIG.json", "00_PROJECT/RESOURCE_LIMITS.json"])

        brief_path = self.workspace.workspace_root / "00_PROJECT" / "PROJECT_BRIEF.md"
        brief_md = (
            f"# Project Brief (`{state['project_id']}` · `{state['project_name']}`)\n\n"
            f"- **Execution Mode**: `{limits.mode}` (`max_agent_calls={limits.max_agent_calls}`, "
            f"`falsification_reserve={limits.falsification_reserve_calls}`)\n"
            f"- **Skill Version**: `{state['skill_version']}`\n"
            f"- **PI Scope & Notes**: {pi_notes.strip() or 'Standard autonomous ecological discovery survey.'}\n"
        )
        atomic_write_bytes(brief_path, brief_md.encode("utf-8"))
        artifacts.append("00_PROJECT/PROJECT_BRIEF.md")

        self.workspace.plant_and_get_canary()

        mpath = self.workspace.workspace_root / "_internal" / "raw_asset_manifest.json"
        prev_manifest = self._load_baseline_manifest()
        if (mpath.exists() or state.get("data_versions")) and prev_manifest is None:
            state["project_status"] = ProjectStatus.BLOCKED.value
            state["next_actions"] = [
                "Baseline _internal/raw_asset_manifest.json is missing or corrupted; inspect raw data integrity before resuming."
            ]
            self.state_store.save(state)
            return self._outcome(
                PhaseId.PHASE_0_INIT,
                EXIT_BLOCKED,
                state,
                artifacts,
                "Blocked: missing or unreadable _internal/raw_asset_manifest.json.",
            )

        next_ver = len(state.get("data_versions", [])) + 1
        fp = self.workspace.fingerprint_raw_assets(
            prev_manifest,
            force_rehash=(prev_manifest is not None),
            version_index=next_ver,
        )
        if prev_manifest is not None and (fp["modified_files"] or fp["removed_files"]):
            violations = sorted(set(fp["modified_files"]) | set(fp["removed_files"]))
            state["project_status"] = ProjectStatus.BLOCKED.value
            state["next_actions"] = [
                f"Raw data integrity tripwire triggered on {violations}; verify raw files before resuming."
            ]
            self.state_store.save(state)
            return self._outcome(
                PhaseId.PHASE_0_INIT,
                EXIT_BLOCKED,
                state,
                artifacts,
                f"Blocked: raw data modified or removed since baseline ({violations}).",
            )

        atomic_write_json(mpath, fp)

        if not prev_manifest or fp["manifest_sha256"] != prev_manifest.get("manifest_sha256"):
            state.setdefault("data_versions", []).append(
                {
                    "version_id": fp["version_id"],
                    "recorded_utc": fp["recorded_utc"],
                    "file_count": fp["file_count"],
                    "manifest_sha256": fp["manifest_sha256"],
                    "added_files": fp["added_files"],
                    "modified_files": fp["modified_files"],
                }
            )

        self._refresh_available_agents(state, merged_cfg)

        if isinstance(state.get("memory_sync"), dict):
            raw_m_cfg = state["memory_sync"].get("memory_dir_configured")
            if isinstance(raw_m_cfg, str):
                state["memory_sync"]["memory_dir_configured"] = bool(raw_m_cfg.strip())

        mem = self._get_memory_store(cfg)
        if mem is not None and mem.is_enabled():
            header_files = [
                f.relative_to(self.workspace.data_dir).as_posix()
                for f in self.workspace.iter_raw_files()
                if f.suffix.lower() in {".csv", ".tsv", ".xlsx"}
            ]
            self.ledgers.append_look(
                kind="PHASE0_STRUCTURE_ONLY_HEADER_SCAN",
                partition="raw_headers_only",
                variables=[],
                data_lineage_ids=header_files,
                result_visible=False,
                actor="memory_reuse_guard",
                summary="Phase 0 structure-only header and unit-count scan for PI memory matching (A-P2-15).",
                state_revision=int(state["execution_disclosure"].get("state_revision", 0)),
            )
            ds_prof = self._build_quick_header_memory_profile(cfg)
            asset_fp = {
                "file_hashes": [m["sha256"] for m in fp.get("files", {}).values()],
                "row_count": ds_prof.get("row_count"),
                "unit_ids": ds_prof.get("unit_ids", []),
                "resolved_concepts": list((ds_prof.get("resolved_concepts") or {}).keys()),
            }
            scan = mem.startup_scan_for_pi(
                ds_prof,
                asset_fingerprint=asset_fp,
                current_project_id=state["project_id"],
                workspace_root=self.workspace.workspace_root,
            )
            atomic_write_json(
                self.workspace.workspace_root / "_internal" / "memory_startup_scan.json",
                {k: v for k, v in scan.items() if k != "pi_report_markdown"},
            )
            indep = scan.get("independence_check") or {}
            inherited = int(indep.get("inherited_looks", 0) or 0)
            if indep.get("status") == "NOT_INDEPENDENT" and inherited > 0:
                existing_inh = [
                    lk
                    for lk in self.ledgers.read_all("looks")
                    if lk.get("kind") == "INHERITED_PRIOR_PROJECT_LOOK"
                ]
                for _ in range(max(0, inherited - len(existing_inh))):
                    self.ledgers.append_look(
                        kind="INHERITED_PRIOR_PROJECT_LOOK",
                        partition="all",
                        variables=["*"],
                        data_lineage_ids=["*"],
                        result_visible=True,
                        actor="memory_reuse_guard",
                        summary=f"Inherited look from non-independent reused dataset ({indep.get('match_kind')}).",
                        state_revision=int(state["execution_disclosure"].get("state_revision", 0)),
                    )
            state["memory_sync"] = {
                "enabled": True,
                "memory_dir_configured": bool(getattr(mem, "memory_dir", None) or cfg.get("memory_dir")),
                "startup_pi_matches": [m.get("record_id") for m in scan.get("question_matches", [])],
                "released_post_freeze": bool(state.get("memory_sync", {}).get("released_post_freeze", False)),
                "reused_data_warnings": list(indep.get("warnings") or []),
                "last_synced_revision": int(state["execution_disclosure"].get("state_revision", 0)),
            }

        state["next_actions"] = ["Proceed to Phase 1 holdout-first data asset audit."]
        self._mark_phase_completed(state, PhaseId.PHASE_0_INIT)
        self.state_store.save(state)
        self.state_store.create_checkpoint(state, "phase0_init")
        return self._outcome(
            PhaseId.PHASE_0_INIT,
            EXIT_OK,
            state,
            artifacts,
            f"Initialized workspace with {fp['file_count']} raw files and {self.registry.get_voice_count()} active verified family voice(s).",
        )

    def _build_quick_header_memory_profile(self, cfg: dict[str, Any] | None = None) -> dict[str, Any]:
        """Extract unit-checked header concepts and unit counts without computing outcome correlations (C-P1-05)."""
        profile_table = _load_profile_table_fn()
        explicit_u = str((cfg or {}).get("unit_column") or (cfg or {}).get("holdout_unit_column") or "").strip() or None
        variables: list[dict[str, Any]] = []
        structure_profiles: dict[str, dict[str, Any]] = {}
        total_rows = 0
        for fpath in self.workspace.iter_raw_files():
            ext = fpath.suffix.lower()
            is_tab_txt = False
            if ext == ".txt":
                is_tab_txt, _ = is_tabular_text_or_json(fpath)
            if ext in {".csv", ".tsv", ".xlsx"} or is_tab_txt:
                rel = fpath.relative_to(self.workspace.data_dir).as_posix()
                if ext == ".xlsx":
                    res = _call_flexible(
                        profile_table,
                        fpath,
                        group_col=explicit_u,
                        design_columns=list(UNIT_CANDIDATE_PRIORITY),
                        structure_only=True,
                    )
                else:
                    res = _scan_delimited_structure_only(fpath, explicit_unit_col=explicit_u)
                structure_profiles[rel] = res
                if res.get("status") == "complete":
                    total_rows += int(res.get("row_count") or 0)
                    for col in res.get("columns", []):
                        cname = str(col.get("name", ""))
                        unit_hint, stripped_stem = _infer_unit_and_stem_from_colname(cname)
                        variables.append({"name": cname, "unit": unit_hint})
                        if stripped_stem and stripped_stem.lower() != cname.lower():
                            variables.append({"name": stripped_stem, "unit": unit_hint})

        unit_col = self._select_independent_unit_column(structure_profiles, cfg or {})
        ind_unit_type: str | None = None
        n_ind_units: int | None = None
        if unit_col:
            ind_unit_type = re.sub(r"_?ids?$", "", unit_col.strip().lower()).strip("_") or unit_col.strip().lower()
            max_lv = 0
            for prof in structure_profiles.values():
                for col in prof.get("columns", []):
                    if str(col.get("name", "")).lower() == unit_col.lower():
                        max_lv = max(max_lv, int(col.get("effective_distinct_levels") or 0))
            if max_lv > 0:
                n_ind_units = max_lv

        try:
            from .memory import LongTermMemory  # noqa: PLC0415

            prof_out = LongTermMemory.build_dataset_concept_profile(
                variables,
                independent_unit_type=ind_unit_type,
                n_independent_units=n_ind_units,
            )
            prof_out["row_count"] = total_rows
            return prof_out
        except Exception:  # noqa: BLE001
            return {
                "resolved_concepts": {},
                "row_count": total_rows,
                "independent_unit_type": ind_unit_type,
                "n_independent_units": n_ind_units,
            }

    # =========================================================================
    # PHASE 1: Holdout-First Asset Audit & Allow-List FACTS_ONLY_BRIEF.md
    # =========================================================================

    def run_phase_1(
        self,
        state: dict[str, Any],
        config: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        if self._poll_pause_or_control(state):
            return self._outcome(PhaseId.PHASE_1_DATA_AUDIT, EXIT_OK, state, [], "Paused before Phase 1.")
        ok_pre, changed_pre = self._verify_raw_untouched_or_block(state)
        if not ok_pre:
            return self._outcome(
                PhaseId.PHASE_1_DATA_AUDIT,
                EXIT_BLOCKED,
                state,
                [],
                f"Blocked: raw data modified before Phase 1 ({changed_pre}).",
            )

        cfg = self._effective_config(config)
        self.workspace.ensure_dirs("data_assets")
        state["current_phase"] = PhaseId.PHASE_1_DATA_AUDIT.value
        state["project_status"] = ProjectStatus.DATA_AUDIT.value
        profile_table = _load_profile_table_fn()
        order_trace: list[str] = []
        artifacts: list[str] = []

        # Step 1: File inventory with sensor-token-preserving display sanitization
        order_trace.append("1_file_inventory")
        raw_files = self.workspace.iter_raw_files()
        inventory_rows: list[dict[str, Any]] = []
        csv_relpaths: list[str] = []
        xlsx_relpaths: list[str] = []
        tabular_json_relpaths: list[str] = []
        doc_paths: list[Path] = []
        overall_exposure = ExposureStatus.COLD.value

        for fpath in raw_files:
            rel = fpath.relative_to(self.workspace.data_dir).as_posix()
            ext = fpath.suffix.lower()
            disp_name, name_exp = sanitize_asset_display_name(fpath.name)
            if name_exp == ExposureStatus.PARTIAL.value:
                overall_exposure = ExposureStatus.PARTIAL.value
            if ext in {".csv", ".tsv"}:
                cat = "tabular_csv_tsv"
                csv_relpaths.append(rel)
            elif ext == ".xlsx":
                cat = "tabular_xlsx"
                xlsx_relpaths.append(rel)
            elif ext in {".txt", ".json"}:
                is_tab, tab_fmt = is_tabular_text_or_json(fpath)
                if is_tab and ext == ".txt":
                    cat = tab_fmt
                    csv_relpaths.append(rel)
                elif is_tab and ext == ".json":
                    cat = tab_fmt
                    tabular_json_relpaths.append(rel)
                else:
                    cat = "protocol_or_metadata"
                    doc_paths.append(fpath)
            elif ext in {".md", ".docx", ".pdf"}:
                cat = "protocol_or_metadata"
                doc_paths.append(fpath)
            else:
                cat = "other_asset"
            inventory_rows.append(
                {
                    "asset_id": f"AST_{len(inventory_rows) + 1:03d}",
                    "display_name": disp_name,
                    "extension": ext,
                    "category": cat,
                    "size_bytes": fpath.stat().st_size,
                    "filename_exposure": name_exp,
                }
            )

        self.state_store.write_csv_view(
            "01_DATA_ASSETS/DATA_INVENTORY.csv",
            ["asset_id", "display_name", "extension", "category", "size_bytes", "filename_exposure"],
            inventory_rows,
            state=state,
        )
        artifacts.append("01_DATA_ASSETS/DATA_INVENTORY.csv")

        # Step 2: Protocol / README design-only extraction (quarantining conclusions)
        order_trace.append("2_protocol_design_only_extraction")
        design_facts_list: list[dict[str, Any]] = []
        for dpath in doc_paths:
            dfact = extract_design_only_facts(dpath)
            if dfact.get("exposure_status") == ExposureStatus.PARTIAL.value:
                overall_exposure = ExposureStatus.PARTIAL.value
            design_facts_list.append(dfact)

        # Step 3: Log structure-only look BEFORE running header/unit scan (A-P2-15)
        order_trace.append("3_structure_only_and_unit_join_graph")
        rev_now = int(state["execution_disclosure"].get("state_revision", 0))
        all_tabular_candidates = sorted(csv_relpaths + xlsx_relpaths)
        self.ledgers.append_look(
            kind="PHASE1_STRUCTURE_ONLY_SCAN",
            partition="raw_headers_only",
            variables=[],
            data_lineage_ids=all_tabular_candidates,
            result_visible=False,
            actor="coordinator",
            summary="Structure-only header, missingness, formula, and unit-column scan prior to holdout split.",
            state_revision=rev_now,
        )

        explicit_u = str(cfg.get("unit_column") or cfg.get("holdout_unit_column") or "").strip() or None
        structure_profiles: dict[str, dict[str, Any]] = {}
        for rel in csv_relpaths:
            structure_profiles[rel] = _scan_delimited_structure_only(
                self.workspace.data_dir / rel,
                explicit_unit_col=explicit_u,
            )
        for rel in xlsx_relpaths:
            structure_profiles[rel] = _call_flexible(
                profile_table,
                self.workspace.data_dir / rel,
                group_col=explicit_u,
                design_columns=list(UNIT_CANDIDATE_PRIORITY),
                structure_only=True,
            )

        chosen_unit_col = self._select_independent_unit_column(structure_profiles, cfg)

        # Steps 4 & 5: Linked-table independent-unit holdout split across CSV/TSV/XLSX (B9, C-P0-06, C-P0-07)
        order_trace.append("4_independent_unit_holdout_split")
        hold_state = self.ledgers.derive_holdout_state()
        splittable_relpaths = sorted(csv_relpaths + xlsx_relpaths)
        split_meta: dict[str, Any]
        if hold_state["status"] == HoldoutStatus.NONE.value:
            if chosen_unit_col and splittable_relpaths:
                split_kwargs: dict[str, Any] = {
                    "tabular_relpaths": splittable_relpaths,
                    "unit_column": chosen_unit_col,
                    "holdout_fraction": float(cfg.get("holdout_fraction", 0.25)),
                    "min_total_units": int(cfg.get("min_total_units", 8)),
                }
                if isinstance(cfg.get("join_key_map"), dict):
                    split_kwargs["join_key_map"] = dict(cfg["join_key_map"])
                if isinstance(cfg.get("unit_column_aliases"), dict):
                    split_kwargs["unit_column_aliases"] = dict(cfg["unit_column_aliases"])
                if cfg.get("holdout_seed") is not None:
                    split_kwargs["seed"] = int(cfg["holdout_seed"])
                split_meta = self.workspace.plan_and_materialize_holdout_split(**split_kwargs)
                order_trace.append("5_materialize_discovery_partition")
                self.ledgers.append_holdout_event(
                    action="INIT_SPLIT",
                    status=split_meta["status"],
                    unit_column=chosen_unit_col,
                    discovery_manifest_sha256=split_meta.get("discovery_manifest_sha256"),
                    holdout_units_sha256=split_meta.get("holdout_units_sha256"),
                    note=str(split_meta.get("reason", "Linked-table discovery/holdout split completed.")),
                    state_revision=rev_now,
                )
                if split_meta["status"] == HoldoutStatus.LOCKED.value:
                    self.workspace.verify_discovery_partition_manifest()
            else:
                order_trace.append("5_materialize_discovery_partition_not_feasible")
                split_meta = {
                    "status": HoldoutStatus.NOT_FEASIBLE.value,
                    "unit_column": chosen_unit_col,
                    "materialized_discovery_files": [],
                    "unsplittable_files": sorted(splittable_relpaths + tabular_json_relpaths),
                    "reason": "No splittable tabular unit column identified; external data required for confirmation.",
                }
                self.ledgers.append_holdout_event(
                    action="INIT_SPLIT",
                    status=HoldoutStatus.NOT_FEASIBLE.value,
                    unit_column=chosen_unit_col,
                    note=split_meta["reason"],
                    state_revision=rev_now,
                )
        else:
            order_trace.append("5_reuse_existing_holdout_partition")
            if hold_state["status"] in {
                HoldoutStatus.LOCKED.value,
                HoldoutStatus.OPENED.value,
                HoldoutStatus.SPENT.value,
            }:
                try:
                    verified_disc = self.workspace.verify_discovery_partition_manifest()
                except (ValueError, OrchestrationError) as exc:
                    state["project_status"] = ProjectStatus.BLOCKED.value
                    state["next_actions"] = [f"Sealed discovery partition integrity check failed: {exc}"]
                    self.state_store.save(state)
                    return self._outcome(
                        PhaseId.PHASE_1_DATA_AUDIT,
                        EXIT_BLOCKED,
                        state,
                        artifacts,
                        f"Blocked: sealed discovery partition manifest verification failed ({exc}).",
                    )
                mat_files = sorted(verified_disc.get("files", {}).keys())
                rel_map = dict(verified_disc.get("materialized_relpath_map") or {})
                covered_by_map = set(rel_map.keys()) | set(mat_files)
                split_meta = {
                    "status": hold_state["status"],
                    "unit_column": verified_disc.get("unit_column") or hold_state["unit_column"],
                    "materialized_discovery_files": mat_files,
                    "materialized_relpath_map": rel_map,
                    "discovery_unit_count": verified_disc.get("discovery_unit_count", "N/A"),
                    "holdout_unit_count": verified_disc.get("holdout_unit_count", 0),
                    "unsplittable_files": [
                        r for r in (splittable_relpaths + tabular_json_relpaths) if r not in covered_by_map
                    ],
                }
            else:
                split_meta = {
                    "status": hold_state["status"],
                    "unit_column": hold_state["unit_column"],
                    "materialized_discovery_files": [],
                    "unsplittable_files": sorted(splittable_relpaths + tabular_json_relpaths),
                }

        inv_rel_map = {
            str(mat_r): str(src_r)
            for src_r, mat_r in (split_meta.get("materialized_relpath_map") or {}).items()
        }
        mat_list = list(split_meta.get("materialized_discovery_files") or [])
        mat_to_source: dict[str, str] = {}
        covered_sources: set[str] = set()
        for m_rel in mat_list:
            src_rel = inv_rel_map.get(m_rel) or _resolve_source_rel_for_materialized(m_rel, structure_profiles)
            if src_rel is not None:
                mat_to_source[m_rel] = src_rel
                covered_sources.add(src_rel)

        raw_unsplittable = sorted(
            (set(split_meta.get("unsplittable_files") or []) | set(tabular_json_relpaths) | set(splittable_relpaths))
            - covered_sources
            - set(mat_list)
        )
        split_meta["unsplittable_files"] = [
            sanitize_asset_display_name(Path(r).name)[0] for r in raw_unsplittable
        ]

        # Step 6: Profile ONLY discovery-partition files for numeric & algebraic structure (D24, B9, A-P2-15)
        order_trace.append("6_profile_discovery_partition_only")
        discovery_profiles: dict[str, dict[str, Any]] = {}
        part_root = self.workspace.workspace_root / "_internal" / "partitions" / "discovery"
        holdout_locked = split_meta["status"] in {
            HoldoutStatus.LOCKED.value,
            HoldoutStatus.OPENED.value,
            HoldoutStatus.SPENT.value,
        }

        value_profile_targets = sorted(mat_list) if holdout_locked else sorted(splittable_relpaths)
        pre_looked_vars = sorted(
            {
                str(col.get("name"))
                for rel in value_profile_targets
                for col in (structure_profiles.get(mat_to_source.get(rel, rel)) or {}).get("columns", [])
                if col.get("name")
            }
        )
        self.ledgers.append_look(
            kind="PHASE1_DISCOVERY_PROFILE",
            partition="discovery" if holdout_locked else "full_no_holdout",
            variables=pre_looked_vars,
            data_lineage_ids=value_profile_targets,
            result_visible=bool(value_profile_targets),
            actor="coordinator",
            summary="Univariate summary and two-operand algebraic structure scan on discovery partition.",
            state_revision=rev_now,
        )

        if holdout_locked:
            for rel in mat_list:
                dprof = profile_table(part_root / rel, group_col=split_meta.get("unit_column"), structure_only=False)
                src_rel = mat_to_source.get(rel, rel)
                if src_rel in structure_profiles:
                    for xlsx_meta_key in ("xlsx_formulas", "active_sheet", "worksheets"):
                        if structure_profiles[src_rel].get(xlsx_meta_key):
                            dprof[xlsx_meta_key] = structure_profiles[src_rel][xlsx_meta_key]
                disp, _ = sanitize_asset_display_name(Path(src_rel).name)
                dprof["display_name"] = disp
                dprof["partition_profiled"] = "discovery"
                discovery_profiles[src_rel] = dprof
            for rel in sorted(set(splittable_relpaths) - covered_sources):
                s_only = dict(structure_profiles[rel])
                disp, _ = sanitize_asset_display_name(Path(rel).name)
                s_only["display_name"] = disp
                s_only["partition_profiled"] = "structure_only_withheld"
                discovery_profiles[rel] = s_only
        else:
            if splittable_relpaths:
                overall_exposure = ExposureStatus.PARTIAL.value
            for rel in splittable_relpaths:
                dprof = profile_table(
                    self.workspace.data_dir / rel,
                    group_col=chosen_unit_col,
                    structure_only=False,
                )
                disp, _ = sanitize_asset_display_name(Path(rel).name)
                dprof["display_name"] = disp
                dprof["partition_profiled"] = "full_no_holdout"
                discovery_profiles[rel] = dprof

        var_rows, anomaly_rows = self._build_variable_and_raw_anomaly_tables(discovery_profiles)
        self.state_store.write_csv_view(
            "01_DATA_ASSETS/VARIABLE_DICTIONARY.csv",
            [
                "source_table",
                "variable",
                "inferred_kind",
                "unit_hint",
                "missing_rate",
                "effective_distinct_levels",
                "data_status_hint",
                "xlsx_formula_pattern",
            ],
            var_rows,
            state=state,
        )
        self.state_store.write_csv_view(
            "01_DATA_ASSETS/ANOMALY_REGISTRY.csv",
            [
                "anomaly_id",
                "source_table",
                "location_or_column",
                "raw_observation",
                "structural_check_performed",
                "phase2_triage_status",
            ],
            anomaly_rows,
            state=state,
        )
        artifacts.extend(
            [
                "01_DATA_ASSETS/VARIABLE_DICTIONARY.csv",
                "01_DATA_ASSETS/ANOMALY_REGISTRY.csv",
            ]
        )

        dropped_rows_clean = {
            sanitize_asset_display_name(Path(k).name)[0]: int(v)
            for k, v in (split_meta.get("dropped_missing_unit_rows") or {}).items()
            if v
        }
        # P2-3: Emit integer merge counts only so raw holdout unit IDs never leak into FACTS_ONLY_BRIEF.md or DATA_LIMITATIONS.md
        merges_clean = {
            sanitize_asset_display_name(Path(k).name)[0]: (len(v) if isinstance(v, (dict, list, set, tuple)) else int(bool(v)))
            for k, v in (split_meta.get("canonical_unit_merges") or {}).items()
            if v
        }
        split_meta["dropped_missing_unit_rows_clean"] = dropped_rows_clean
        split_meta["canonical_unit_merges_clean"] = merges_clean

        self._write_phase1_companion_markdowns(design_facts_list, discovery_profiles, split_meta)
        artifacts.extend(
            [
                "01_DATA_ASSETS/DATA_LINEAGE.md",
                "01_DATA_ASSETS/SAMPLING_DESIGN.md",
                "01_DATA_ASSETS/DATA_LIMITATIONS.md",
            ]
        )

        # Step 7: Structured allow-list FACTS_ONLY_BRIEF.md + BRIEF_ONLY structure-only companion (D25, B11, A-P2-12)
        order_trace.append("7_structured_facts_only_brief")
        provenance_meta = {
            "exposure_status": overall_exposure,
            "holdout_status": split_meta["status"],
            "unit_column": split_meta.get("unit_column"),
            "unsplittable_files": split_meta.get("unsplittable_files", []),
            "dropped_missing_unit_rows": dropped_rows_clean,
            "canonical_unit_merges": merges_clean,
            "total_files": len(inventory_rows),
        }
        facts_brief = self._build_facts_only_brief(design_facts_list, discovery_profiles, provenance_meta)
        brief_only_profiles = _strip_numeric_aggregates_from_profiles(discovery_profiles)
        facts_brief_no_agg = self._build_facts_only_brief(design_facts_list, brief_only_profiles, provenance_meta)

        mem = self._get_memory_store(cfg)
        if mem is not None and (
            not mem.verify_pre_freeze_packet_clean(facts_brief)
            or not mem.verify_pre_freeze_packet_clean(facts_brief_no_agg)
        ):
            raise FreezeGateViolationError("Pre-freeze memory text detected inside FACTS_ONLY_BRIEF.md.")

        atomic_write_bytes(
            self.workspace.workspace_root / "01_DATA_ASSETS" / "FACTS_ONLY_BRIEF.md",
            facts_brief.encode("utf-8"),
        )
        atomic_write_bytes(
            self.workspace.workspace_root / "_internal" / "facts_only_brief_no_aggregates.md",
            facts_brief_no_agg.encode("utf-8"),
        )
        artifacts.append("01_DATA_ASSETS/FACTS_ONLY_BRIEF.md")

        atomic_write_json(
            self.workspace.workspace_root / "_internal" / "phase1_execution_order.json",
            {
                "steps": order_trace,
                "overall_exposure": overall_exposure,
                "holdout_status": split_meta["status"],
                "unit_column": split_meta.get("unit_column"),
            },
        )

        ok, changed = self._verify_raw_untouched_or_block(state)
        if not ok:
            return self._outcome(
                PhaseId.PHASE_1_DATA_AUDIT,
                EXIT_BLOCKED,
                state,
                artifacts,
                f"Blocked: raw data files changed during Phase 1 ({changed}).",
            )

        state["next_actions"] = ["Run Phase 2 blind independent discovery and SHA-256 proposal freeze."]
        self._mark_phase_completed(state, PhaseId.PHASE_1_DATA_AUDIT)
        self.state_store.save(state)
        self.state_store.create_checkpoint(state, "phase1_data_audit")
        return self._outcome(
            PhaseId.PHASE_1_DATA_AUDIT,
            EXIT_OK,
            state,
            artifacts,
            f"Completed holdout-first Phase 1 audit ({len(var_rows)} variables, holdout={split_meta['status']}).",
        )

    def _select_independent_unit_column(
        self,
        structure_profiles: dict[str, dict[str, Any]],
        cfg: dict[str, Any],
    ) -> str | None:
        obs_token_blacklist = {
            "row",
            "rowid",
            "obs",
            "observation",
            "record",
            "measurement",
            "reading",
            "entry",
            "specimen",
            "subsample",
            "uuid",
            "guid",
            "index",
            "seq",
        }
        priority_low = {u.lower() for u in UNIT_CANDIDATE_PRIORITY}
        unit_stem_set = {
            "watershed",
            "catchment",
            "basin",
            "site",
            "station",
            "block",
            "transect",
            "plot",
            "subplot",
            "quadrat",
            "chamber",
            "collar",
            "core",
            "mesocosm",
            "microcosm",
            "lake",
            "reach",
            "paddock",
            "enclosure",
            "stand",
        }

        col_max_levels: dict[str, int] = {}
        col_has_obs_row_eq: dict[str, bool] = {}
        col_has_repeated_rows: dict[str, bool] = {}
        original_case: dict[str, str] = {}

        for prof in structure_profiles.values():
            if prof.get("status") != "complete":
                continue
            r_cnt = int(prof.get("row_count") or 0)
            for col in prof.get("columns", []):
                cname = str(col.get("name", "")).strip()
                if not cname:
                    continue
                clow = cname.lower()
                original_case.setdefault(clow, cname)
                raw_lv = col.get("effective_distinct_levels")
                lv = int(raw_lv) if isinstance(raw_lv, int) and not isinstance(raw_lv, bool) else 0
                col_max_levels[clow] = max(col_max_levels.get(clow, 0), lv)
                if r_cnt >= 2 and lv == r_cnt:
                    col_has_obs_row_eq[clow] = True
                elif r_cnt >= 2 and 2 <= lv < r_cnt:
                    col_has_repeated_rows[clow] = True

        # A metadata lookup table where plot_id is 1-row-per-plot must NOT poison plot_id when a measurement table has repeated rows per plot!
        col_is_obs_cardinality = {
            clow: bool(is_eq and not col_has_repeated_rows.get(clow, False))
            for clow, is_eq in col_has_obs_row_eq.items()
        }

        has_coarser_priority_unit = any(
            u_cand.lower() in col_max_levels
            and col_max_levels[u_cand.lower()] >= 2
            and not col_is_obs_cardinality.get(u_cand.lower(), False)
            for u_cand in UNIT_CANDIDATE_PRIORITY
        )

        explicit = cfg.get("unit_column") or cfg.get("holdout_unit_column")
        if explicit:
            exp_clean = str(explicit).strip()
            exp_low = exp_clean.lower()
            exp_tokens = {t for t in re.split(r"[^a-z0-9]+", exp_low) if t}
            if cfg.get("pi_attested_unit_column") is True:
                return exp_clean
            # C-P0-06: Reject observation/UUID identifiers or unattested non-sampling-unit columns!
            if exp_low in _OBSERVATION_ID_BLACKLIST or bool(exp_tokens & obs_token_blacklist):
                return None
            has_recognized_unit_stem = exp_low in priority_low or bool(exp_tokens & unit_stem_set)
            if not has_recognized_unit_stem:
                return None
            if col_is_obs_cardinality.get(exp_low, False) and has_coarser_priority_unit:
                return None
            return exp_clean

        for cand in UNIT_CANDIDATE_PRIORITY:
            clow = cand.lower()
            if clow in col_max_levels and col_max_levels[clow] >= 2:
                if has_coarser_priority_unit and col_is_obs_cardinality.get(clow, False):
                    continue
                return original_case[clow]

        # C-P0-06: Do NOT fall back to arbitrary *_id columns (e.g. row_id / obs_id / measurement_uuid)
        return None

    def _build_variable_and_raw_anomaly_tables(
        self,
        discovery_profiles: dict[str, dict[str, Any]],
    ) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
        var_rows: list[dict[str, Any]] = []
        anomaly_rows: list[dict[str, Any]] = []

        for rel, prof in sorted(discovery_profiles.items()):
            disp_table = str(prof.get("display_name") or Path(rel).name)
            f_map = {str(f.get("column")): "; ".join(f.get("normalized_patterns", [])) for f in prof.get("xlsx_formulas", [])}
            for col in prof.get("columns", []):
                cname = str(col.get("name", ""))
                f_pat = f_map.get(cname, "")
                status_hint = _infer_data_status_hint(disp_table, cname, f_pat)
                var_rows.append(
                    {
                        "source_table": disp_table,
                        "variable": cname,
                        "inferred_kind": col.get("inferred_kind", "unknown"),
                        "unit_hint": _infer_unit_from_colname(cname) or "",
                        "missing_rate": col.get("missing_rate", 0.0),
                        "effective_distinct_levels": col.get("effective_distinct_levels", 0),
                        "data_status_hint": status_hint,
                        "xlsx_formula_pattern": f_pat,
                    }
                )
                if int(col.get("suspected_sentinel_count") or 0) > 0:
                    anomaly_rows.append(
                        {
                            "anomaly_id": f"ANM_{len(anomaly_rows) + 1:03d}",
                            "source_table": disp_table,
                            "location_or_column": cname,
                            "raw_observation": f"{int(col.get('suspected_sentinel_count') or 0)} cell(s) match numeric sentinel code values.",
                            "structural_check_performed": "numeric_sentinel_value_scan",
                            "phase2_triage_status": "PENDING_PHASE2_AGENT_TRIAGE",
                        }
                    )
                if int(col.get("unparsed_token_count") or 0) > 0:
                    anomaly_rows.append(
                        {
                            "anomaly_id": f"ANM_{len(anomaly_rows) + 1:03d}",
                            "source_table": disp_table,
                            "location_or_column": cname,
                            "raw_observation": f"{int(col.get('unparsed_token_count') or 0)} non-numeric token(s) in numeric column.",
                            "structural_check_performed": "mixed_token_censoring_scan",
                            "phase2_triage_status": "PENDING_PHASE2_AGENT_TRIAGE",
                        }
                    )

            for cstruct in prof.get("candidate_structures", []):
                expr = cstruct.get("expression") or ", ".join(cstruct.get("columns", []))
                anomaly_rows.append(
                    {
                        "anomaly_id": f"ANM_{len(anomaly_rows) + 1:03d}",
                        "source_table": disp_table,
                        "location_or_column": str(expr),
                        "raw_observation": f"Candidate algebraic structure ({cstruct.get('kind')}): {expr}",
                        "structural_check_performed": "two_operand_and_closure_permutation_scan",
                        "phase2_triage_status": "PENDING_PHASE2_AGENT_TRIAGE",
                    }
                )

        return var_rows, anomaly_rows

    def _write_phase1_companion_markdowns(
        self,
        design_facts_list: list[dict[str, Any]],
        discovery_profiles: dict[str, dict[str, Any]],
        split_meta: dict[str, Any],
    ) -> None:
        products = sorted(
            {
                prod
                for df in design_facts_list
                for prod in df.get("instruments_and_products", [])
            }
            | {
                tok.upper()
                for rel in discovery_profiles
                for tok in re.split(r"[_\-\s.]+", Path(rel).stem)
                if tok.lower() in {"mod17", "mod13", "modis", "era5", "cru", "worldclim", "fluxnet"}
            }
        )
        lineage_md = (
            "# Data Lineage & Shared Upstream Products\n\n"
            f"- **Detected Sensor / Gridded Products**: {', '.join(products) if products else 'None detected in filenames/protocols'}\n"
            f"- **Holdout Split Status**: `{split_meta.get('status')}` (unit column: `{split_meta.get('unit_column')}`)\n"
            f"- **Profiled Tables**: {len(discovery_profiles)}\n"
        )
        units = sorted({u for df in design_facts_list for u in df.get("detected_units", [])})
        counts = [c for df in design_facts_list for c in df.get("detected_counts", [])]
        sampling_md = (
            "# Sampling Design Facts (Design-Only Extraction)\n\n"
            f"- **Candidate Hierarchical Units**: {', '.join(units) if units else (split_meta.get('unit_column') or 'To be verified')}\n"
            f"- **Protocol Count Mentions**: {', '.join(counts[:15]) if counts else 'None extracted'}\n"
            f"- **Discovery Partition Unit Count**: `{split_meta.get('discovery_unit_count', 'N/A')}`\n"
            f"- **Reserved Holdout Unit Count**: `{split_meta.get('holdout_unit_count', 0)}`\n"
        )
        unsplittable = split_meta.get("unsplittable_files") or []
        dropped_rows = split_meta.get("dropped_missing_unit_rows_clean") or {
            sanitize_asset_display_name(Path(k).name)[0]: int(v)
            for k, v in (split_meta.get("dropped_missing_unit_rows") or {}).items()
            if v
        }
        canon_merges = split_meta.get("canonical_unit_merges_clean") or {
            sanitize_asset_display_name(Path(k).name)[0]: (len(v) if isinstance(v, (dict, list, set, tuple)) else int(bool(v)))
            for k, v in (split_meta.get("canonical_unit_merges") or {}).items()
            if v
        }
        quarantined_total = sum(int(df.get("quarantined_count", 0)) for df in design_facts_list)
        limits_md = (
            "# Data Limitations & Contamination Audit\n\n"
            f"- **Quarantined Conclusion/Outcome Sentences in Docs**: `{quarantined_total}`\n"
            f"- **Unsplittable / Structure-Only Withheld Files**: {', '.join(unsplittable) if unsplittable else 'None'}\n"
            f"- **Rows Excluded From Split Due to Missing Unit Key**: `{dropped_rows}`\n"
            f"- **Canonicalized Multi-Spelling Unit Merge Counts**: `{canon_merges}`\n"
        )
        base = self.workspace.workspace_root / "01_DATA_ASSETS"
        atomic_write_bytes(base / "DATA_LINEAGE.md", lineage_md.encode("utf-8"))
        atomic_write_bytes(base / "SAMPLING_DESIGN.md", sampling_md.encode("utf-8"))
        atomic_write_bytes(base / "DATA_LIMITATIONS.md", limits_md.encode("utf-8"))

    def _build_facts_only_brief(
        self,
        design_facts_list: list[dict[str, Any]],
        discovery_profiles: dict[str, dict[str, Any]],
        provenance_meta: dict[str, Any],
    ) -> str:
        packets_mod = _try_import_packets()
        if packets_mod is not None and hasattr(packets_mod, "build_facts_only_brief"):
            design_map = {"protocol_documents": design_facts_list}
            prof_seq = [
                {
                    "display_name": prof.get("display_name") or Path(rel).name,
                    "partition": str(prof.get("partition_profiled") or "discovery"),
                    **prof,
                }
                for rel, prof in sorted(discovery_profiles.items())
            ]
            built = packets_mod.build_facts_only_brief(design_map, prof_seq, provenance_meta)
            if isinstance(built, str) and built.strip():
                return built

        lines: list[str] = [
            "# FACTS_ONLY_BRIEF (Structured Allow-List Record — D25)",
            "",
            "## Part A: Design & Protocol Facts",
            f"- Exposure Status: `{provenance_meta.get('exposure_status', 'COLD')}`",
            f"- Holdout Partition Status: `{provenance_meta.get('holdout_status')}` (unit_column=`{provenance_meta.get('unit_column')}`)",
        ]
        for df in design_facts_list:
            lines.append(
                f"- Protocol `{df['file_name']}` (`{df['doc_format']}`): units={df['detected_units']}, "
                f"counts={df['detected_counts']}, products={df['instruments_and_products']}, "
                f"quarantined_sentences={df['quarantined_count']}"
            )
            for stmt in df.get("design_statements", [])[:10]:
                lines.append(f"  - Design statement: {stmt}")

        lines.extend(["", "## Part B: Discovery-Partition Univariate & Algebraic Structure"])
        for rel, prof in sorted(discovery_profiles.items()):
            disp = prof.get("display_name") or Path(rel).name
            lines.append(
                f"### Table `{disp}` (partition=`{prof.get('partition_profiled')}`, "
                f"rows={prof.get('row_count', 0)}, cols={prof.get('column_count', 0)})"
            )
            for col in prof.get("columns", []):
                nsum = col.get("numeric_summary")
                nsum_str = (
                    f"min={nsum['min']}, median={nsum['median']}, max={nsum['max']}"
                    if isinstance(nsum, dict)
                    else "summary_omitted_or_structure_only"
                )
                lines.append(
                    f"- `{col['name']}` ({col.get('inferred_kind')}): distinct={col.get('effective_distinct_levels')}, "
                    f"missing_rate={col.get('missing_rate')}, {nsum_str}"
                )
            for f_item in prof.get("xlsx_formulas", []):
                lines.append(f"- XLSX formula on `{f_item.get('column')}`: `{f_item.get('normalized_patterns')}`")
            for cs in prof.get("candidate_structures", []):
                expr = cs.get("expression") or cs.get("columns")
                lines.append(f"- Raw algebraic departure `{cs.get('kind')}`: `{expr}` (match_rate={cs.get('match_rate')})")

        lines.extend(
            [
                "",
                "## Part C: Provenance, Unopened Files & Unknowns",
                f"- Unsplittable / Unopened Value Files: {provenance_meta.get('unsplittable_files', [])}",
                "- Zero outcome-predictor correlations or scientific anomaly classifications performed in Phase 1.",
            ]
        )
        return "\n".join(lines) + "\n"

    # =========================================================================
    # PHASE 2: Blind Independent Discovery & Cycle-Closed SHA-256 Freeze Gate
    # =========================================================================

    def run_phase_2(
        self,
        state: dict[str, Any],
        config: dict[str, Any] | None = None,
        *,
        addendum_cycle: bool = False,
    ) -> dict[str, Any]:
        if self._poll_pause_or_control(state):
            return self._outcome(PhaseId.PHASE_2_INDEPENDENT_DISCOVERY, EXIT_OK, state, [], "Paused before Phase 2.")
        ok_pre, changed_pre = self._verify_raw_untouched_or_block(state)
        if not ok_pre:
            return self._outcome(
                PhaseId.PHASE_2_INDEPENDENT_DISCOVERY,
                EXIT_BLOCKED,
                state,
                [],
                f"Blocked: raw data modified before Phase 2 ({changed_pre}).",
            )

        cfg = self._effective_config(config)
        fp_state = state.setdefault("frozen_proposals", {})
        cycle_1_already_closed = bool(fp_state.get("cycle_1_closed", False))

        if cycle_1_already_closed and not addendum_cycle:
            self._mark_phase_completed(state, PhaseId.PHASE_2_INDEPENDENT_DISCOVERY)
            return self._outcome(
                PhaseId.PHASE_2_INDEPENDENT_DISCOVERY,
                EXIT_OK,
                state,
                [],
                "Cycle 1 proposal freeze already sealed; skipping re-freeze (INV-05).",
            )

        self.workspace.ensure_dirs(
            "02_INDEPENDENT_DISCOVERY/gemini",
            "02_INDEPENDENT_DISCOVERY/claude",
            "02_INDEPENDENT_DISCOVERY/codex",
            "02_INDEPENDENT_DISCOVERY/frozen",
        )
        state["current_phase"] = PhaseId.PHASE_2_INDEPENDENT_DISCOVERY.value
        state["project_status"] = ProjectStatus.INDEPENDENT_DISCOVERY.value

        facts_path = self.workspace.workspace_root / "01_DATA_ASSETS" / "FACTS_ONLY_BRIEF.md"
        if not facts_path.is_file():
            raise FreezeGateViolationError("FACTS_ONLY_BRIEF.md missing; run Phase 1 before Phase 2.")

        probed = self._refresh_available_agents(state, cfg)
        active_tiers = {
            self._provider_consent_tier(p, cfg)
            for p in ("gemini", "claude", "codex")
            if probed.get(p, {}).get("availability") == Availability.AVAILABLE.value
        }
        use_brief_only = (
            str(cfg.get("packet_delivery_tier", "")).upper() == ConsentTier.BRIEF_ONLY.value
            or ConsentTier.BRIEF_ONLY.value in active_tiers
        )
        delivery_tier = (
            ConsentTier.BRIEF_ONLY.value if use_brief_only else ConsentTier.BRIEF_AND_AGGREGATES.value
        )
        no_agg_path = self.workspace.workspace_root / "_internal" / "facts_only_brief_no_aggregates.md"
        if use_brief_only and no_agg_path.is_file():
            facts_brief = no_agg_path.read_text(encoding="utf-8")
        elif use_brief_only:
            facts_brief = _strip_numeric_lines_fallback(facts_path.read_text(encoding="utf-8"))
        else:
            facts_brief = facts_path.read_text(encoding="utf-8")

        packet_text, packet_sha = self._build_phase2_packet(facts_brief, state)
        mem = self._get_memory_store(cfg)
        if mem is not None and not mem.verify_pre_freeze_packet_clean(packet_text):
            raise FreezeGateViolationError("Memory contamination detected in Phase 2 blind discovery packet (D46).")

        # Order providers with host_bridge (or already-submitted host response) FIRST (freeze_order = 1, D13)
        hb_resp_dir = self.workspace.workspace_root / "_internal" / "host_bridge" / "responses"
        ordered_providers = sorted(
            ("gemini", "claude", "codex"),
            key=lambda n: (
                0
                if (
                    probed.get(n, {}).get("transport") == "host_bridge"
                    or (hb_resp_dir / f"P2_PROPOSAL_{n.upper()}.json").is_file()
                )
                else 1
            ),
        )

        canary_token = self.workspace.plant_and_get_canary()
        phase1_order_path = self.workspace.workspace_root / "_internal" / "phase1_execution_order.json"
        # C-P2-03: Default conservatively to PARTIAL if phase1_execution_order.json is absent or unreadable
        base_exposure = ExposureStatus.PARTIAL.value
        if phase1_order_path.is_file():
            try:
                base_exposure = str(
                    json.loads(phase1_order_path.read_text(encoding="utf-8")).get(
                        "overall_exposure", ExposureStatus.PARTIAL.value
                    )
                )
            except (OSError, json.JSONDecodeError):
                base_exposure = ExposureStatus.PARTIAL.value

        limits = BudgetLimits.from_dict(state["resource_usage"]["limits"])
        artifacts: list[str] = []

        if cycle_1_already_closed and addendum_cycle:
            return self._run_phase2_addendum(
                state,
                ordered_providers,
                probed,
                packet_text,
                packet_sha,
                canary_token,
                base_exposure,
                limits,
                delivery_tier=delivery_tier,
                cfg=cfg,
            )

        c1_pkt_archive = self.workspace.workspace_root / "_internal" / "phase2_cycle1_packet.md"
        c1_pkt_meta = self.workspace.workspace_root / "_internal" / "phase2_cycle1_packet.meta.json"
        proposals_map: dict[str, dict[str, Any]] = dict(fp_state.get("proposals") or {})
        has_existing_c1_frozen = any(
            isinstance(v, dict) and v.get("status") == "FROZEN" for v in proposals_map.values()
        )
        if has_existing_c1_frozen:
            if not c1_pkt_archive.is_file():
                raise FreezeGateViolationError(
                    "Cannot resume Cycle 1: frozen proposals already exist in state, "
                    "but archived _internal/phase2_cycle1_packet.md is missing (C-P1-01)."
                )
            # C-P1-01: Restore archived Cycle 1 blind packet on resume so every Cycle 1 provider receives the identical packet!
            archived_c1_txt = c1_pkt_archive.read_text(encoding="utf-8")
            archived_c1_sha = sha256_text(archived_c1_txt)
            for ex_prov, ex_rec in proposals_map.items():
                if isinstance(ex_rec, dict) and ex_rec.get("status") == "FROZEN":
                    ex_pkt_sha = str(ex_rec.get("packet_sha256") or "").strip()
                    if ex_pkt_sha and ex_pkt_sha != archived_c1_sha:
                        raise FreezeGateViolationError(
                            f"Cannot resume Cycle 1: frozen proposal '{ex_prov}' packet_sha256 ({ex_pkt_sha}) "
                            f"conflicts with archived Cycle 1 packet ({archived_c1_sha}) (C-P1-01)."
                        )
            archived_c1_tier = ConsentTier.BRIEF_AND_AGGREGATES.value
            meta_tier_valid = False
            if c1_pkt_meta.is_file():
                try:
                    m_obj = json.loads(c1_pkt_meta.read_text(encoding="utf-8"))
                    if isinstance(m_obj, dict) and str(m_obj.get("delivery_tier") or "") in CONSENT_TIER_RANK:
                        archived_c1_tier = str(m_obj["delivery_tier"])
                        meta_tier_valid = True
                except (OSError, json.JSONDecodeError):
                    meta_tier_valid = False
            if not meta_tier_valid and no_agg_path.is_file():
                no_agg_pkt, _ = self._build_phase2_packet(no_agg_path.read_text(encoding="utf-8"), state)
                if sha256_text(no_agg_pkt) == archived_c1_sha:
                    archived_c1_tier = ConsentTier.BRIEF_ONLY.value
            if CONSENT_TIER_RANK.get(delivery_tier, 0) < CONSENT_TIER_RANK.get(archived_c1_tier, 0):
                raise FreezeGateViolationError(
                    f"Cannot resume Cycle 1: present consent tier '{delivery_tier}' is below archived Cycle 1 packet tier '{archived_c1_tier}' (C-P1-01)."
                )
            packet_text = archived_c1_txt
            packet_sha = archived_c1_sha
            delivery_tier = archived_c1_tier
        else:
            atomic_write_bytes(c1_pkt_archive, packet_text.encode("utf-8"))
            atomic_write_json(
                c1_pkt_meta,
                {"cycle_id": 1, "packet_sha256": packet_sha, "delivery_tier": delivery_tier},
            )
        seen_families: set[str] = set()
        for existing in proposals_map.values():
            if isinstance(existing, dict) and existing.get("status") == "FROZEN":
                irec = existing.get("independence_record") or {}
                if irec.get("family") in {"gemini", "claude", "codex"}:
                    seen_families.add(str(irec["family"]))

        freeze_counter = sum(
            1 for v in proposals_map.values() if isinstance(v, dict) and v.get("status") == "FROZEN"
        )
        budget_exhausted_seen = False

        for provider in ordered_providers:
            existing_rec = proposals_map.get(provider)
            if isinstance(existing_rec, dict) and existing_rec.get("status") == "FROZEN":
                continue

            task_id = f"P2_PROPOSAL_{provider.upper()}"
            if task_id not in self.scheduler.nodes:
                self.scheduler.add_node(
                    DAGNode(
                        task_id=task_id,
                        phase=PhaseId.PHASE_2_INDEPENDENT_DISCOVERY.value,
                        task_type="INDEPENDENT_PROPOSAL",
                        assigned_agent=provider,
                        role="INDEPENDENT_DISCOVERER",
                    )
                )

            p_info = probed.get(provider, {})
            if p_info.get("availability") != Availability.AVAILABLE.value:
                proposals_map[provider] = {
                    "status": "ABSENT",
                    "reason": p_info.get("availability", Availability.NOT_AUTHORIZED.value),
                    "sha256": None,
                    "frozen_relpath": None,
                    "packet_sha256": packet_sha,
                    "independence_record": None,
                }
                self.scheduler.mark_completed(task_id, absent_recorded=True, state=state)
                continue

            can_run, budget_reason = self.scheduler.can_dispatch_task(
                self.scheduler.get_node(task_id),
                state["resource_usage"],
                limits,
            )
            if not can_run:
                if budget_reason == "BUDGET_EXHAUSTED_DECISION_D":
                    budget_exhausted_seen = True
                if budget_reason == "BUDGET_EXHAUSTED_DECISION_D" and not self._is_decision_d_held_by_pi(
                    state.get("project_id")
                ):
                    proposals_map.pop(provider, None)
                    continue
                proposals_map[provider] = {
                    "status": "ABSENT",
                    "reason": budget_reason,
                    "sha256": None,
                    "frozen_relpath": None,
                    "packet_sha256": packet_sha,
                    "independence_record": None,
                }
                self.scheduler.mark_completed(task_id, absent_recorded=True, state=state)
                continue

            staging = self.workspace.create_external_staging_dir(prefix=f"eco_task_p2_{provider}_")
            try:
                task = AgentTask(
                    task_id=task_id,
                    agent_name=provider,
                    role="INDEPENDENT_DISCOVERER",
                    phase=PhaseId.PHASE_2_INDEPENDENT_DISCOVERY.value,
                    packet_text=packet_text,
                    packet_sha256=packet_sha,
                    staging_dir=staging,
                    timeout_s=limits.agent_timeout_s,
                    metadata={"required_consent_tier": delivery_tier},
                )
                self.scheduler.mark_running(task_id, state=state)
                res = self._dispatch_agent_task(provider, task, state=state, limits=limits)
            finally:
                self.workspace.cleanup_staging_dir(staging)

            if res.status == TaskStatus.AWAITING_HOST.value:
                # D13: Exit cleanly without blocking and BEFORE launching external CLIs
                self.scheduler.mark_awaiting_host(task_id, state=state)
                fp_state["proposals"] = proposals_map
                state["next_actions"] = [
                    f"Host pre-commit required (freeze_order=1): submit response for '{task_id}' then run 'resume'."
                ]
                self.state_store.save(state)
                return self._outcome(
                    PhaseId.PHASE_2_INDEPENDENT_DISCOVERY,
                    EXIT_HOST_ACTION_REQUIRED,
                    state,
                    artifacts,
                    f"Awaiting host pre-commit proposal for {task_id} before running external CLIs.",
                )

            if not res.succeeded or res.output_text is None:
                state["available_agents"][provider]["availability"] = res.status
                proposals_map[provider] = {
                    "status": "ABSENT",
                    "reason": res.status,
                    "sha256": None,
                    "frozen_relpath": None,
                    "packet_sha256": packet_sha,
                    "independence_record": None,
                }
                self.scheduler.mark_completed(task_id, absent_recorded=True, state=state)
                continue

            # C-P1-06 & C-P1-10: Distinguish archived provider output from a valid structured scientific proposal!
            try:
                self._parse_single_proposal_text(provider, 1, res.output_text)
            except ConservationError as parse_exc:
                rej_rel = f"02_INDEPENDENT_DISCOVERY/{provider}/{provider.upper()}_UNPARSEABLE_OUTPUT.md"
                atomic_write_bytes(self.workspace.workspace_root / rej_rel, res.output_text.encode("utf-8"))
                artifacts.append(rej_rel)
                proposals_map[provider] = {
                    "status": "ABSENT",
                    "reason": f"INVALID_PROPOSAL_STRUCTURE: {parse_exc}",
                    "sha256": None,
                    "frozen_relpath": None,
                    "packet_sha256": packet_sha,
                    "independence_record": None,
                }
                self.scheduler.mark_failed(task_id, f"INVALID_PROPOSAL_STRUCTURE: {parse_exc}", state=state)
                continue

            canary_clean = not self._detect_canary_leak(res.output_text, canary_token)
            freeze_counter += 1
            agent_exposure = base_exposure
            if res.transport == "host_bridge" and state.get("memory_sync", {}).get("startup_pi_matches"):
                agent_exposure = ExposureStatus.PARTIAL.value

            fam_repeated = res.family in seen_families and res.family in {"gemini", "claude", "codex"}
            if res.family in {"gemini", "claude", "codex"}:
                seen_families.add(res.family)

            indep_rec = IndependenceRecord.compute(
                agent=provider,
                family=res.family,
                reported_model=res.reported_model,
                context_kind=res.context_kind,
                exposure=agent_exposure,
                file_reach=res.file_reach,
                freeze_order=freeze_counter,
                cycle_id=1,
                family_repeated=fam_repeated,
                canary_clean=canary_clean,
            )

            fname = f"{provider.upper()}_INDEPENDENT_PROPOSAL.md"
            agent_rel = f"02_INDEPENDENT_DISCOVERY/{provider}/{fname}"
            frozen_rel = f"02_INDEPENDENT_DISCOVERY/frozen/{fname}"
            frozen_disk_path = self.workspace.workspace_root / frozen_rel
            raw_bytes = res.output_text.encode("utf-8")
            response_sha = sha256_bytes(raw_bytes)
            if frozen_disk_path.is_file():
                digest = sha256_bytes(frozen_disk_path.read_bytes())
                if digest != response_sha:
                    raise FreezeGateViolationError(
                        f"Existing frozen file '{frozen_rel}' SHA-256 ({digest}) conflicts with new Phase 2 response ({response_sha})."
                    )
            else:
                atomic_write_bytes(self.workspace.workspace_root / agent_rel, raw_bytes)
                digest = atomic_write_bytes(frozen_disk_path, raw_bytes)
            artifacts.extend([agent_rel, frozen_rel])

            proposals_map[provider] = {
                "status": "FROZEN",
                "reason": "OK",
                "sha256": digest,
                "frozen_relpath": frozen_rel,
                "packet_sha256": packet_sha,
                "frozen_utc": utc_now_iso(),
                "independence_record": indep_rec.to_dict(),
            }
            fp_state["proposals"] = proposals_map
            self.scheduler.mark_completed(task_id, output_relpaths=[agent_rel, frozen_rel], state=state)
            self.state_store.save(state)

        frozen_count = sum(1 for v in proposals_map.values() if v.get("status") == "FROZEN")
        fp_state["proposals"] = proposals_map

        # C-P1-23: If budget exhaustion prevented remaining available providers from executing Cycle 1,
        # pause for Decision D BEFORE sealing FREEZE_MANIFEST.json unless PI already held budget!
        if budget_exhausted_seen and not self._is_decision_d_held_by_pi(state.get("project_id")):
            self._raise_decision_d_budget(state, PhaseId.PHASE_2_INDEPENDENT_DISCOVERY.value)
            self.state_store.save(state)
            return self._outcome(
                PhaseId.PHASE_2_INDEPENDENT_DISCOVERY,
                EXIT_WAITING_FOR_PI,
                state,
                artifacts,
                "Exploration budget exhausted during Cycle 1 proposal freeze; raised Decision D for PI before sealing manifest.",
            )

        if frozen_count == 0:
            if budget_exhausted_seen:
                self._raise_decision_d_budget(state, PhaseId.PHASE_2_INDEPENDENT_DISCOVERY.value)
                self.state_store.save(state)
                return self._outcome(
                    PhaseId.PHASE_2_INDEPENDENT_DISCOVERY,
                    EXIT_WAITING_FOR_PI,
                    state,
                    artifacts,
                    "Exploration budget exhausted before freezing proposals; raised Decision D for PI.",
                )
            state["project_status"] = ProjectStatus.BLOCKED.value
            state["next_actions"] = [
                "Zero authorized discovery agents produced a Phase 2 proposal; authorize >=1 provider or restore CLI quota."
            ]
            self.state_store.save(state)
            return self._outcome(
                PhaseId.PHASE_2_INDEPENDENT_DISCOVERY,
                EXIT_BLOCKED,
                state,
                artifacts,
                "Blocked: 0 frozen proposals available (coordinator holds zero scientific generation vote per D07).",
            )

        manifest_rel = "02_INDEPENDENT_DISCOVERY/frozen/FREEZE_MANIFEST.json"
        manifest_payload = {
            "cycle_id": 1,
            "closed": True,
            "closed_utc": utc_now_iso(),
            "packet_sha256": packet_sha,
            "frozen_proposal_count": frozen_count,
            "distinct_verified_voices": len(seen_families),
            "proposals": proposals_map,
        }
        atomic_write_json(self.workspace.workspace_root / manifest_rel, manifest_payload)
        artifacts.append(manifest_rel)

        fp_state["cycle_1_closed"] = True
        fp_state["cross_review_unlocked"] = True
        fp_state["manifest_relpath"] = manifest_rel
        state["next_actions"] = ["Proceed to Phase 3 idea conservation and estimand-equivalence consolidation."]
        self._mark_phase_completed(state, PhaseId.PHASE_2_INDEPENDENT_DISCOVERY)
        self.state_store.save(state)
        self.state_store.create_checkpoint(state, "phase2_frozen")
        return self._outcome(
            PhaseId.PHASE_2_INDEPENDENT_DISCOVERY,
            EXIT_OK,
            state,
            artifacts,
            f"Sealed Cycle 1 FREEZE_MANIFEST.json with {frozen_count} frozen proposal(s).",
        )

    def _run_phase2_addendum(
        self,
        state: dict[str, Any],
        ordered_providers: list[str],
        probed: dict[str, dict[str, Any]],
        packet_text: str,
        packet_sha: str,
        canary_token: str,
        base_exposure: str,
        limits: BudgetLimits,
        *,
        delivery_tier: str = ConsentTier.BRIEF_AND_AGGREGATES.value,
        cfg: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        """Run Addendum Cycle k for agents previously ABSENT in Cycle 1 without re-opening Cycle 1 (D27/INV-05, C-P1-02, C-P2-03)."""
        fp_state = state["frozen_proposals"]
        c1_manifest_rel = fp_state.get("manifest_relpath")
        archived_tier = delivery_tier
        if c1_manifest_rel:
            c1_mpath = self.workspace.workspace_root / str(c1_manifest_rel)
            if c1_mpath.is_file():
                try:
                    c1_manifest = json.loads(c1_mpath.read_text(encoding="utf-8"))
                except (OSError, json.JSONDecodeError) as exc:
                    raise FreezeGateViolationError(f"Unreadable Cycle 1 FREEZE_MANIFEST.json: {exc}") from exc
                expected_c1_pkt_sha = str(c1_manifest.get("packet_sha256") or "")
                c1_pkt_archive = self.workspace.workspace_root / "_internal" / "phase2_cycle1_packet.md"
                c1_pkt_meta = self.workspace.workspace_root / "_internal" / "phase2_cycle1_packet.meta.json"
                if c1_pkt_archive.is_file():
                    archived_txt = c1_pkt_archive.read_text(encoding="utf-8")
                    archived_sha = sha256_text(archived_txt)
                    if expected_c1_pkt_sha and archived_sha != expected_c1_pkt_sha:
                        raise FreezeGateViolationError(
                            "Archived Cycle 1 blind packet SHA-256 does not match sealed FREEZE_MANIFEST.json."
                        )
                    # C-P1-02: Default conservatively to BRIEF_AND_AGGREGATES unless metadata or structure-only SHA-256 proves BRIEF_ONLY!
                    archived_tier = ConsentTier.BRIEF_AND_AGGREGATES.value
                    meta_tier_found = False
                    if c1_pkt_meta.is_file():
                        try:
                            m_obj = json.loads(c1_pkt_meta.read_text(encoding="utf-8"))
                            if isinstance(m_obj, dict) and str(m_obj.get("delivery_tier") or "") in CONSENT_TIER_RANK:
                                archived_tier = str(m_obj["delivery_tier"])
                                meta_tier_found = True
                        except (OSError, json.JSONDecodeError):
                            meta_tier_found = False
                    if not meta_tier_found:
                        no_agg_path = self.workspace.workspace_root / "_internal" / "facts_only_brief_no_aggregates.md"
                        if no_agg_path.is_file():
                            no_agg_pkt, _ = self._build_phase2_packet(no_agg_path.read_text(encoding="utf-8"), state)
                            if sha256_text(no_agg_pkt) == archived_sha:
                                archived_tier = ConsentTier.BRIEF_ONLY.value
                    packet_text = archived_txt
                    packet_sha = archived_sha
                elif expected_c1_pkt_sha and packet_sha != expected_c1_pkt_sha:
                    raise FreezeGateViolationError(
                        "Cannot execute Addendum Cycle: current blind packet differs from sealed Cycle 1 packet_sha256."
                    )

        c1_props = fp_state.get("proposals") or {}
        addenda: list[dict[str, Any]] = list(fp_state.get("addendum_cycles") or [])
        cycle_k = len(addenda) + 2
        addendum_entries: dict[str, Any] = {}
        artifacts: list[str] = []

        for idx, provider in enumerate(ordered_providers, start=1):
            c1_rec = c1_props.get(provider) or {}
            if c1_rec.get("status") == "FROZEN":
                continue
            if any(provider in (ac.get("proposals") or {}) for ac in addenda if isinstance(ac, dict)):
                continue
            if probed.get(provider, {}).get("availability") != Availability.AVAILABLE.value:
                continue
            prov_tier = self._provider_consent_tier(provider, cfg)
            if CONSENT_TIER_RANK.get(prov_tier, 0) < CONSENT_TIER_RANK.get(archived_tier, 0):
                raise FreezeGateViolationError(
                    f"Addendum provider '{provider}' consent tier '{prov_tier}' cannot cover archived Cycle 1 packet tier '{archived_tier}' (C-P1-02)."
                )

            task_id = f"P2_ADDENDUM_C{cycle_k}_{provider.upper()}"
            if task_id not in self.scheduler.nodes:
                self.scheduler.add_node(
                    DAGNode(
                        task_id=task_id,
                        phase=PhaseId.PHASE_2_INDEPENDENT_DISCOVERY.value,
                        task_type="INDEPENDENT_PROPOSAL_ADDENDUM",
                        assigned_agent=provider,
                        role="INDEPENDENT_DISCOVERER_ADDENDUM",
                    )
                )
            can_run, budget_reason = self.scheduler.can_dispatch_task(
                self.scheduler.get_node(task_id),
                state["resource_usage"],
                limits,
            )
            if not can_run:
                self.scheduler.mark_completed(task_id, absent_recorded=True, state=state)
                if budget_reason == "BUDGET_EXHAUSTED_DECISION_D" and not self._is_decision_d_held_by_pi(
                    state.get("project_id")
                ):
                    self._raise_decision_d_budget(state, PhaseId.PHASE_2_INDEPENDENT_DISCOVERY.value)
                    self.state_store.save(state)
                    return self._outcome(
                        PhaseId.PHASE_2_INDEPENDENT_DISCOVERY,
                        EXIT_WAITING_FOR_PI,
                        state,
                        artifacts,
                        f"Budget exhausted before addendum {task_id}; raised Decision D.",
                    )
                continue

            staging = self.workspace.create_external_staging_dir(prefix=f"eco_task_p2add_{provider}_")
            try:
                task = AgentTask(
                    task_id=task_id,
                    agent_name=provider,
                    role="INDEPENDENT_DISCOVERER_ADDENDUM",
                    phase=PhaseId.PHASE_2_INDEPENDENT_DISCOVERY.value,
                    packet_text=packet_text,
                    packet_sha256=packet_sha,
                    staging_dir=staging,
                    timeout_s=limits.agent_timeout_s,
                    metadata={"required_consent_tier": archived_tier},
                )
                self.scheduler.mark_running(task_id, state=state)
                res = self._dispatch_agent_task(provider, task, state=state, limits=limits)
            finally:
                self.workspace.cleanup_staging_dir(staging)

            if res.status == TaskStatus.AWAITING_HOST.value:
                self.scheduler.mark_awaiting_host(task_id, state=state)
                self.state_store.save(state)
                return self._outcome(
                    PhaseId.PHASE_2_INDEPENDENT_DISCOVERY,
                    EXIT_HOST_ACTION_REQUIRED,
                    state,
                    artifacts,
                    f"Awaiting host submission for addendum task {task_id}.",
                )
            if not res.succeeded or res.output_text is None:
                self.scheduler.mark_completed(task_id, absent_recorded=True, state=state)
                continue

            try:
                self._parse_single_proposal_text(provider, cycle_k, res.output_text)
            except ConservationError as parse_exc:
                self.scheduler.mark_failed(task_id, f"INVALID_ADDENDUM_PROPOSAL: {parse_exc}", state=state)
                continue

            canary_clean = not self._detect_canary_leak(res.output_text, canary_token)
            add_exposure = base_exposure
            if res.transport == "host_bridge" and state.get("memory_sync", {}).get("startup_pi_matches"):
                add_exposure = ExposureStatus.PARTIAL.value
            indep = IndependenceRecord.compute(
                agent=provider,
                family=res.family,
                reported_model=res.reported_model,
                context_kind=res.context_kind,
                exposure=add_exposure,
                file_reach=res.file_reach,
                freeze_order=idx,
                cycle_id=cycle_k,
                canary_clean=canary_clean,
            )
            frozen_rel = f"02_INDEPENDENT_DISCOVERY/frozen/ADDENDUM_CYCLE_{cycle_k}_{provider.upper()}_PROPOSAL.md"
            digest = atomic_write_bytes(
                self.workspace.workspace_root / frozen_rel,
                res.output_text.encode("utf-8"),
            )
            self.scheduler.mark_completed(task_id, output_relpaths=[frozen_rel], state=state)
            artifacts.append(frozen_rel)
            addendum_entries[provider] = {
                "status": "LATE_FROZEN",
                "sha256": digest,
                "frozen_relpath": frozen_rel,
                "packet_sha256": packet_sha,
                "frozen_utc": utc_now_iso(),
                "independence_record": indep.to_dict(),
            }

        if addendum_entries:
            add_manifest_rel = f"02_INDEPENDENT_DISCOVERY/frozen/ADDENDUM_CYCLE_{cycle_k}_MANIFEST.json"
            add_payload = {
                "cycle_id": cycle_k,
                "closed_utc": utc_now_iso(),
                "packet_sha256": packet_sha,
                "proposals": addendum_entries,
            }
            atomic_write_json(self.workspace.workspace_root / add_manifest_rel, add_payload)
            artifacts.append(add_manifest_rel)
            addenda.append({"cycle_id": cycle_k, "manifest_relpath": add_manifest_rel, "proposals": addendum_entries})
            fp_state["addendum_cycles"] = addenda
            self.state_store.save(state)

        return self._outcome(
            PhaseId.PHASE_2_INDEPENDENT_DISCOVERY,
            EXIT_OK,
            state,
            artifacts,
            f"Completed Addendum Cycle {cycle_k} ({len(addendum_entries)} late proposal(s)) while keeping Cycle 1 immutable.",
        )

    def _build_phase2_packet(self, facts_brief: str, state: dict[str, Any], cycle_id: int = 1) -> tuple[str, str]:
        packets_mod = _try_import_packets()
        if packets_mod is not None and hasattr(packets_mod, "build_phase2_packet"):
            usage = state.get("resource_usage") or {}
            limits_dict = usage.get("limits") or {}
            constraints = {
                "mode": usage.get("mode", "Standard"),
                "max_questions": limits_dict.get("max_questions_discussed", 5),
                "max_pilot_tests": limits_dict.get("max_pilot_tests", 6),
                "pilot_timeout_s": limits_dict.get("pilot_timeout_s", 180),
            }
            res = packets_mod.build_phase2_packet(
                facts_brief,
                constraints,
                cycle_id=cycle_id,
            )
            if isinstance(res, tuple) and len(res) == 2:
                return str(res[0]), str(res[1])
            if isinstance(res, str):
                return res, sha256_text(res)

        pkt = (
            "# Phase 2 Blind Independent Scientific Discovery Packet (12 Mandatory Items)\n\n"
            "Answer all 12 items independently using ONLY the structured facts below.\n"
            "Explicitly state 'No new question needed — KEEP existing design' if an existing study passes KEEP.\n"
            "For each candidate question (1-3 candidates plus optional 1 SPARK), emit a structured JSON block or "
            "`### Candidate C01` markdown block specifying: `source_local_id`, `title`, `question_text`, `maturity` "
            "(`SPARK|TENSION|QUESTION`), `origin` (`POST-DATA`), `independent_unit`, `estimand`, `mechanism`, "
            "`competing_hypotheses` (`H0` + rivals), `prediction_wedge`, `identifiability`, `mvt_and_negative_control`, "
            "`null_value_mde`, and `strongest_reason_not_to_pursue`.\n\n"
            f"{facts_brief}\n"
        )
        return pkt, sha256_text(pkt)

    def _detect_canary_leak(self, text: str, canary_token: str) -> bool:
        if not canary_token:
            return False
        sg = _try_import_safeguards()
        if sg is not None and hasattr(sg, "detect_canary_leak"):
            out = sg.detect_canary_leak(text or "", [canary_token])
            if isinstance(out, tuple) and len(out) >= 1:
                return bool(out[0])
            if isinstance(out, bool):
                return out
        return bool(canary_token in (text or ""))

    def _verify_freeze_gate(self, state: dict[str, Any]) -> None:
        sg = _try_import_safeguards()
        fp = state.get("frozen_proposals") or {}
        if not fp.get("cycle_1_closed") or not fp.get("manifest_relpath"):
            raise FreezeGateViolationError("Phase 2 Cycle 1 proposal freeze is not closed.")
        manifest_path = self.workspace.workspace_root / str(fp["manifest_relpath"])
        if not manifest_path.is_file():
            raise FreezeGateViolationError("FREEZE_MANIFEST.json is missing on disk.")
        try:
            manifest_data = json.loads(manifest_path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError) as exc:
            raise FreezeGateViolationError(f"FREEZE_MANIFEST.json is corrupted: {exc}") from exc
        if not isinstance(manifest_data, dict) or manifest_data.get("closed") is not True:
            raise FreezeGateViolationError("FREEZE_MANIFEST.json is not marked closed=true.")
        manifest_props = manifest_data.get("proposals")
        if not isinstance(manifest_props, dict) or not manifest_props:
            raise FreezeGateViolationError("FREEZE_MANIFEST.json missing or empty proposals mapping (C-P1-01).")
        if int(manifest_data.get("cycle_id", 1) or 1) != 1:
            raise FreezeGateViolationError("FREEZE_MANIFEST.json cycle_id must equal 1 (C-P1-01).")
        c1_pkt_sha = str(manifest_data.get("packet_sha256") or "")

        state_props = fp.get("proposals") or {}
        c1_state_props = {
            ag_k: s_v
            for ag_k, s_v in state_props.items()
            if isinstance(s_v, dict)
            and int(s_v.get("cycle_id", 1) or 1) == 1
            and str(s_v.get("status", "")).upper() != "LATE_FROZEN"
        }
        if set(manifest_props.keys()) != set(c1_state_props.keys()):
            raise FreezeGateViolationError(
                f"Bidirectional proposal set mismatch between state ({sorted(c1_state_props)}) and FREEZE_MANIFEST.json ({sorted(manifest_props)}) (C-P1-01)."
            )
        for agent, m_rec in manifest_props.items():
            s_rec = c1_state_props.get(agent)
            if not isinstance(m_rec, dict) or not isinstance(s_rec, dict):
                raise FreezeGateViolationError(f"State frozen_proposals out of sync with FREEZE_MANIFEST.json for '{agent}'.")
            if (
                m_rec.get("status") != s_rec.get("status")
                or m_rec.get("sha256") != s_rec.get("sha256")
                or m_rec.get("frozen_relpath") != s_rec.get("frozen_relpath")
                or m_rec.get("packet_sha256") != s_rec.get("packet_sha256")
            ):
                raise FreezeGateViolationError(
                    f"Proposal status/hash/path/packet mismatch between state and FREEZE_MANIFEST.json for '{agent}' (C-P1-01)."
                )
            if c1_pkt_sha and m_rec.get("packet_sha256") and str(m_rec["packet_sha256"]) != c1_pkt_sha:
                raise FreezeGateViolationError(
                    f"Proposal '{agent}' packet_sha256 disagrees with sealed Cycle 1 packet_sha256 (C-P1-01)."
                )

        for agent, rec in state_props.items():
            if isinstance(rec, dict) and rec.get("status") == "FROZEN":
                rel = rec.get("frozen_relpath")
                expected_sha = rec.get("sha256")
                fpath = self.workspace.workspace_root / str(rel)
                if not rel or not fpath.is_file():
                    raise FreezeGateViolationError(f"Frozen proposal file missing for '{agent}'.")
                actual_sha = sha256_bytes(fpath.read_bytes())
                if actual_sha != expected_sha:
                    raise FreezeGateViolationError(
                        f"Frozen proposal SHA-256 mismatch for '{agent}': expected {expected_sha}, got {actual_sha}."
                    )

        # C-P1-02: Require manifest_relpath and full bidirectional reconciliation on every Addendum Cycle!
        for add_cyc in fp.get("addendum_cycles") or []:
            if not isinstance(add_cyc, dict):
                raise FreezeGateViolationError("Malformed entry in frozen_proposals.addendum_cycles.")
            add_mrel = str(add_cyc.get("manifest_relpath") or "").strip()
            if not add_mrel:
                raise FreezeGateViolationError("Addendum cycle entry missing mandatory manifest_relpath (C-P1-02).")
            add_mpath = self.workspace.workspace_root / add_mrel
            if not add_mpath.is_file():
                raise FreezeGateViolationError(f"Addendum manifest missing on disk: {add_mrel}")
            try:
                add_mdata = json.loads(add_mpath.read_text(encoding="utf-8"))
            except (OSError, json.JSONDecodeError) as exc:
                raise FreezeGateViolationError(f"Addendum manifest corrupted ({add_mrel}): {exc}") from exc
            if not isinstance(add_mdata, dict) or not isinstance(add_mdata.get("proposals"), dict) or not add_mdata["proposals"]:
                raise FreezeGateViolationError(f"Addendum manifest '{add_mrel}' lacks proposals mapping (C-P1-02).")
            if int(add_mdata.get("cycle_id", 0) or 0) != int(add_cyc.get("cycle_id", -1) or -1):
                raise FreezeGateViolationError(f"Addendum manifest '{add_mrel}' cycle_id disagrees with state (C-P1-02).")
            if c1_pkt_sha and str(add_mdata.get("packet_sha256") or "") != c1_pkt_sha:
                raise FreezeGateViolationError(
                    f"Addendum manifest '{add_mrel}' packet_sha256 disagrees with Cycle 1 packet_sha256 (C-P1-02)."
                )
            st_add_props = add_cyc.get("proposals") if isinstance(add_cyc.get("proposals"), dict) else {}
            m_add_props = add_mdata["proposals"]
            if set(st_add_props.keys()) != set(m_add_props.keys()):
                raise FreezeGateViolationError(f"Addendum proposal set mismatch on '{add_mrel}' (C-P1-02).")
            for agent, rec in st_add_props.items():
                m_add_rec = m_add_props.get(agent)
                if not isinstance(rec, dict) or not isinstance(m_add_rec, dict):
                    raise FreezeGateViolationError(f"Malformed addendum proposal record for '{agent}'.")
                if (
                    rec.get("status") != m_add_rec.get("status")
                    or rec.get("sha256") != m_add_rec.get("sha256")
                    or rec.get("frozen_relpath") != m_add_rec.get("frozen_relpath")
                    or rec.get("packet_sha256") != m_add_rec.get("packet_sha256")
                ):
                    raise FreezeGateViolationError(f"Addendum proposal metadata mismatch for '{agent}' (C-P1-02).")
                if rec.get("status") in {"LATE_FROZEN", "FROZEN"}:
                    rel = rec.get("frozen_relpath")
                    expected_sha = rec.get("sha256")
                    fpath = self.workspace.workspace_root / str(rel)
                    if not rel or not fpath.is_file():
                        raise FreezeGateViolationError(f"Addendum frozen proposal missing for '{agent}'.")
                    actual_sha = sha256_bytes(fpath.read_bytes())
                    if actual_sha != expected_sha:
                        raise FreezeGateViolationError(
                            f"Addendum proposal SHA-256 mismatch for '{agent}': expected {expected_sha}, got {actual_sha}."
                        )

        if sg is not None and hasattr(sg, "verify_freeze_gate"):
            sg.verify_freeze_gate(fp, state.get("available_agents"), raise_on_error=True)

    # =========================================================================
    # PHASE 3: Idea Conservation, Estimand Merge, Memory Release & Shortlist
    # =========================================================================

    def _raise_decision_d_budget(self, state: dict[str, Any], phase_name: str) -> None:
        self.scheduler.sync_to_state(state)
        if any(
            isinstance(d, dict)
            and d.get("category") == DecisionCategory.DECISION_D.value
            and d.get("status", "PENDING") == "PENDING"
            for d in state.get("pending_pi_decisions", [])
        ):
            state["project_status"] = ProjectStatus.WAITING_FOR_PI.value
            return
        unrun_roots = [
            tid
            for tid, n in self.scheduler.nodes.items()
            if n.status in {TaskStatus.PENDING.value, TaskStatus.READY.value}
        ]
        gov = self._get_pi_governance()
        gov.raise_decision(
            state,
            category=DecisionCategory.DECISION_D,
            summary=f"阶段 {phase_name} 达到探索调用预算上限（80% 探索配额或非否证配额已用尽，已保留阶段 7 独立否证配额）。",
            questions_for_pi=["是否批准追加探索预算，或维持现有预算上限直接进入阶段 7 独立否证与阶段 8 综合裁决？"],
            options=[
                {
                    "option_id": "Option_Hold_Budget",
                    "label": "维持现有预算上限（HOLD），不追加探索配额",
                    "description": "使用预留否证预算直接完成阶段 7 与阶段 8。",
                },
                {
                    "option_id": "Option_Extend_Budget",
                    "label": "批准扩展预算模式",
                    "description": "切换更高配额模式后继续当前探索阶段。",
                },
            ],
            question_ids=[],
            blocked_root_tasks=unrun_roots or None,
            scheduler=self.scheduler,
        )
        state["project_status"] = ProjectStatus.WAITING_FOR_PI.value

    def _is_decision_d_held_by_pi(self, project_id: str | None = None) -> bool:
        # P2-7 & Claude R5 P2: Inspect latest project-scoped settled Decision D so v01 holds never bleed into v02
        cur_pid = str(project_id or "").strip()
        for dec in reversed(self.ledgers.read_all("decisions")):
            dec_pid = str(dec.get("project_id") or "").strip()
            if cur_pid and dec_pid and dec_pid != cur_pid:
                continue
            if (
                str(dec.get("category", "")) == DecisionCategory.DECISION_D.value
                and str(dec.get("status", "")).upper() in {"SETTLED", "RESOLVED", "RECORDED"}
            ):
                opt = str(dec.get("chosen_option") or "").lower()
                disp = str(dec.get("disposition") or "").upper()
                return bool("hold" in opt or disp == "REJECTED")
        return False

    def run_phase_3(
        self,
        state: dict[str, Any],
        config: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        if self._poll_pause_or_control(state):
            return self._outcome(PhaseId.PHASE_3_CONSOLIDATION, EXIT_OK, state, [], "Paused before Phase 3.")

        self._verify_freeze_gate(state)
        cfg = self._effective_config(config)
        self.workspace.ensure_dirs("scientific_discussion")
        state["current_phase"] = PhaseId.PHASE_3_CONSOLIDATION.value
        state["project_status"] = ProjectStatus.SCIENTIFIC_DISCUSSION.value
        artifacts: list[str] = []

        parsed_ideas = self._parse_all_frozen_proposals(state)

        # D46: Release post-freeze Long-Term Memory matches ONLY after Cycle 1 freeze (persisted for idempotent resume)
        mem = self._get_memory_store(cfg)
        scan_path = self.workspace.workspace_root / "_internal" / "memory_startup_scan.json"
        rel_cache_path = self.workspace.workspace_root / "_internal" / "released_memory_candidates.json"
        released: list[dict[str, Any]] = []
        if rel_cache_path.is_file():
            try:
                loaded_rel = json.loads(rel_cache_path.read_text(encoding="utf-8"))
                if isinstance(loaded_rel, list):
                    released = loaded_rel
            except (OSError, json.JSONDecodeError):
                released = []
        elif mem is not None and mem.is_enabled() and scan_path.is_file():
            scan_data = json.loads(scan_path.read_text(encoding="utf-8"))
            released = mem.release_post_freeze_candidates(state["frozen_proposals"], scan_data)
            atomic_write_json(rel_cache_path, released)
            state.setdefault("memory_sync", {})["released_post_freeze"] = True

        for m_item in released:
            m_rec_id = str(m_item.get("memory_record_id") or "")
            m_est = str(m_item.get("estimand") or "").strip()
            m_unit = str(m_item.get("independent_unit") or "").strip()
            m_wedge = str(m_item.get("prediction_wedge") or m_item.get("discriminating_prediction") or "").strip()
            m_mech = str(m_item.get("mechanism") or "").strip()
            raw_m_mat = str(m_item.get("maturity") or "").strip().upper()
            m_mat = (
                MaturityTier.QUESTION.value
                if (raw_m_mat == MaturityTier.QUESTION.value and m_est and m_unit and m_wedge)
                else MaturityTier.SPARK.value
            )
            m_ident = (
                _normalize_identifiability(m_item.get("identifiability"))
                if m_item.get("identifiability")
                else "UNKNOWN"
            )
            m_hyps: list[str] = []
            m_comp_exps: list[dict[str, str]] = []
            if m_mech:
                m_comp_exps.append({"id": "H1", "statement": m_mech, "relation": "competing"})
                m_hyps = ["H0: structural or sampling baseline", f"H1: {m_mech}"]
            parsed_ideas.append(
                {
                    "source_id": str(m_item["source_id"]),
                    "source_idea_id": str(m_item["source_id"]),
                    "agent": "memory",
                    "cycle_id": 1,
                    "disposition": "MAPPED",
                    "split_from": None,
                    "title": str(m_item.get("title") or f"Held Memory Spark ({m_rec_id})"),
                    "question_text": str(m_item.get("statement") or "Held memory question."),
                    "maturity": m_mat,
                    "origin": QuestionOrigin.POST_DATA.value,
                    "independent_unit": m_unit,
                    "estimand": m_est,
                    "mechanism": m_mech,
                    "null_hypothesis_h0": str(m_item.get("null_hypothesis_h0") or ""),
                    "competing_explanations": m_comp_exps,
                    "competing_hypotheses": m_hyps,
                    "prediction_wedge": m_wedge,
                    "discriminating_prediction": m_wedge,
                    "identifiability": m_ident,
                    "null_value_mde": str(m_item.get("null_value_mde") or ""),
                    "strongest_reason_not_to_pursue": f"Missing/uncertain requirements: {m_item.get('missing_requirements')}",
                    "high_risk": False,
                    "confidentiality": str(m_item.get("confidentiality") or "PROJECT_ONLY"),
                    "memory_record_id": m_rec_id,
                }
            )

        questions, active_hyps, prov_entries = self._merge_and_conserve_candidates(parsed_ideas)

        # A-P0-7, B7 & C-P1-07: Validate conservation against sealed frozen proposal count BEFORE appending to permanent provenance.jsonl!
        self._enforce_conservation_check(parsed_ideas, questions, prov_entries, state=state)

        consol_id = f"cons_{uuid.uuid4().hex[:10]}"
        for p_ent in prov_entries:
            _call_flexible(
                self.ledgers.append_provenance,
                source_id=p_ent["source_id"],
                agent=p_ent["agent"],
                cycle_id=p_ent["cycle_id"],
                mapped_question_ids=p_ent["mapped_question_ids"],
                split_from=p_ent.get("split_from"),
                disposition=p_ent["disposition"],
                raw_title=p_ent.get("raw_title", ""),
                consolidation_id=consol_id,
            )
        expected_srcs_now = [str(item["source_id"]) for item in parsed_ideas]
        # B-P1-13: Persist immutable consolidation inventory record in journal.jsonl bound to consolidation_id
        self.ledgers.append_journal(
            "CONSOLIDATION_INVENTORY",
            {
                "project_id": state.get("project_id"),
                "consolidation_id": consol_id,
                "expected_source_idea_ids": expected_srcs_now,
            },
            state_revision=int(state.get("execution_disclosure", {}).get("state_revision", 0)),
        )
        exec_disc = state.setdefault("execution_disclosure", {})
        exec_disc["active_consolidation_id"] = consol_id
        exec_disc["expected_source_idea_ids"] = expected_srcs_now
        keep_sources = [
            str(item["source_id"])
            for item in parsed_ideas
            if item.get("disposition") == "NO_NEW_QUESTION_KEEP"
        ]
        # D40 & C-P1-10: Evaluate existing-study KEEP recommendation independently of whether new candidates also exist!
        if keep_sources:
            exec_disc["existing_study_evaluated_first"] = True
            exec_disc["existing_study_keep_sources"] = keep_sources
            exec_disc["existing_study_verdict"] = ExistingStudyVerdict.KEEP.value

        limits = BudgetLimits.from_dict(state["resource_usage"]["limits"])
        self._apply_fair_shortlist(questions, prov_entries, limits.max_questions_discussed)

        prev_questions_before_replace = [q for q in state.get("candidate_questions", []) if isinstance(q, dict)]
        prev_hyps_before_replace = [h for h in state.get("active_hypotheses", []) if isinstance(h, dict)]
        state["candidate_questions"] = questions
        state["active_hypotheses"] = active_hyps

        # Claude R5-2, R6-2 & Codex NEW-P0-01 / C-P1-20: Reconcile durable estimand revisions and rehydrate
        # renumbered estimand versions & explicitly adopted v2+ hypotheses WITHOUT stamping v1 frozen hypotheses as v2!
        self.state_store._reconcile_estimand_and_budget_from_ledgers(state)
        self._rehydrate_durable_question_history(
            state,
            questions,
            prev_questions=prev_questions_before_replace,
            prev_hypotheses=prev_hyps_before_replace,
        )

        csv_rows = [
            {
                "question_id": q["question_id"],
                "title": q["title"],
                "question_text": q["question_text"],
                "origin": q["origin"],
                "maturity": q["maturity"],
                "independent_unit": q["independent_unit"],
                "estimand_id": q["estimand_id"],
                "estimand_version": q["estimand_version"],
                "mechanism_summary": q["mechanism_summary"],
                "prediction_wedge": q["prediction_wedge"],
                "identifiability": q["identifiability"],
                "null_value_mde": q["null_value_mde"],
                "protected_lanes": "|".join(q.get("protected_lanes", [])),
                "audit_flag": q.get("audit_flag", ""),
                "branch_status": q["branch_status"],
                "verdict": q["verdict"] or "PENDING",
            }
            for q in questions
        ]
        self.state_store.write_csv_view(
            "04_SCIENTIFIC_DISCUSSION/CANDIDATE_QUESTION_MATRIX.csv",
            CANDIDATE_MATRIX_COLUMNS,
            csv_rows,
            state=state,
        )
        artifacts.append("04_SCIENTIFIC_DISCUSSION/CANDIDATE_QUESTION_MATRIX.csv")

        md_lines = [
            "# Consolidated Candidate Scientific Questions (Popularity-Stripped — D28/D29)",
            "",
        ]
        for q in questions:
            md_lines.extend(
                [
                    f"## `{q['question_id']}` — {q['title']}",
                    f"- **Question**: {q['question_text']}",
                    f"- **Origin / Maturity**: `{q['origin']}` / `{q['maturity']}`",
                    f"- **Independent Unit & Estimand**: `{q['independent_unit']}` | `{q['estimand_id']}` (`v{q['estimand_version']}`): {q['estimand']}",
                    f"- **Prediction Wedge**: {q['prediction_wedge']}",
                    f"- **Branch Status**: `{q['branch_status']}` (Protected lanes: `{q.get('protected_lanes')}`)",
                    f"- **Strongest Case Against Pursuing**: {q.get('strongest_reason_not_to_pursue', '')}",
                    "",
                ]
            )
        atomic_write_bytes(
            self.workspace.workspace_root / "04_SCIENTIFIC_DISCUSSION" / "CANDIDATE_QUESTIONS.md",
            _scrub_utf8_surrogates("\n".join(md_lines) + "\n").encode("utf-8"),
        )
        artifacts.append("04_SCIENTIFIC_DISCUSSION/CANDIDATE_QUESTIONS.md")

        state["next_actions"] = ["Proceed to Phase 4 3-register + reverse novelty killer literature screening."]
        self._mark_phase_completed(state, PhaseId.PHASE_3_CONSOLIDATION)
        self.state_store.save(state)
        self.state_store.create_checkpoint(state, "phase3_consolidated")
        return self._outcome(
            PhaseId.PHASE_3_CONSOLIDATION,
            EXIT_OK,
            state,
            artifacts,
            f"Conserved {len(parsed_ideas)} source idea record(s) into {len(questions)} candidate question(s).",
        )

    def _settled_pre_data_attestations(self, project_id: str | None = None) -> set[str]:
        cur_pid = str(project_id or "").strip()
        attested: set[str] = set()
        for dec in self.ledgers.read_all("decisions"):
            dec_pid = str(dec.get("project_id") or "").strip()
            if cur_pid and dec_pid and dec_pid != cur_pid:
                continue
            if str(dec.get("status", "")).upper() in {"SETTLED", "RESOLVED", "RECORDED"} and dec.get("pi_attested_pre_data") is True:
                for sid in dec.get("source_idea_ids") or dec.get("question_ids") or []:
                    if sid:
                        attested.add(str(sid))
        return attested

    def _parse_all_frozen_proposals(self, state: dict[str, Any]) -> list[dict[str, Any]]:
        fp = state.get("frozen_proposals") or {}
        sources: list[tuple[str, int, Path]] = []
        for agent, rec in (fp.get("proposals") or {}).items():
            if isinstance(rec, dict) and rec.get("status") == "FROZEN" and rec.get("frozen_relpath"):
                sources.append((agent, 1, self.workspace.workspace_root / str(rec["frozen_relpath"])))
        for add_cyc in fp.get("addendum_cycles") or []:
            cid = int(add_cyc.get("cycle_id", 2))
            for agent, rec in (add_cyc.get("proposals") or {}).items():
                if isinstance(rec, dict) and rec.get("frozen_relpath"):
                    sources.append((agent, cid, self.workspace.workspace_root / str(rec["frozen_relpath"])))

        attested_pre = self._settled_pre_data_attestations(state.get("project_id"))
        all_parsed: list[dict[str, Any]] = []
        for agent, cycle_id, fpath in sources:
            if not fpath.is_file():
                raise FreezeGateViolationError(f"Frozen proposal file missing during Phase 3 consolidation: {fpath}")
            raw = fpath.read_text(encoding="utf-8")
            all_parsed.extend(
                self._parse_single_proposal_text(agent, cycle_id, raw, attested_pre_data_ids=attested_pre)
            )
        return all_parsed

    def _parse_single_proposal_text(
        self,
        agent: str,
        cycle_id: int,
        text: str,
        *,
        attested_pre_data_ids: set[str] | None = None,
    ) -> list[dict[str, Any]]:
        """Parse CANDIDATE_BLOCKS_JSON, fenced JSON, or Markdown candidate sections without double-decoding (B1)."""
        prefix = f"{agent}:C" if cycle_id == 1 else f"{agent}\x40c{cycle_id}:C"
        attested_ids = attested_pre_data_ids or set()

        # 1. Decode CANDIDATE_BLOCKS_JSON first; record decoded span so fallback fence loop never re-decodes it (B1)!
        json_objects: list[Any] = []
        seen_canonical_json: set[str] = set()
        decoded_spans: list[tuple[int, int]] = []
        decoder = json.JSONDecoder()
        marker_idx = text.find("CANDIDATE_BLOCKS_JSON")
        if marker_idx >= 0:
            tail_offset = marker_idx + len("CANDIDATE_BLOCKS_JSON")
            tail = text[tail_offset:]
            brace_match = re.search(r"[\{\[]", tail)
            if brace_match:
                abs_start = tail_offset + brace_match.start()
                try:
                    obj_m, rel_end = decoder.raw_decode(text[abs_start:])
                    if _contains_unpaired_surrogate(obj_m):
                        raise ConservationError(
                            f"Proposal from '{agent}' (cycle {cycle_id}) contains unpaired UTF-16 surrogates (R5-NEW-P0-01)."
                        )
                    canon_s = json.dumps(obj_m, sort_keys=True, ensure_ascii=False)
                    seen_canonical_json.add(canon_s)
                    json_objects.append(obj_m)
                    decoded_spans.append((abs_start, abs_start + rel_end))
                except (json.JSONDecodeError, RecursionError, ValueError):
                    pass

        for fmatch in re.finditer(r"```[A-Za-z0-9_-]*\s*(.*?)\s*```", text, re.DOTALL):
            f_start, f_end = fmatch.span(1)
            if any(not (f_end <= d_s or f_start >= d_e) for d_s, d_e in decoded_spans):
                continue
            snippet = fmatch.group(1).strip()
            if not snippet or snippet[0] not in "{[":
                continue
            try:
                obj_f, _ = decoder.raw_decode(snippet)
                if _contains_unpaired_surrogate(obj_f):
                    raise ConservationError(
                        f"Proposal from '{agent}' (cycle {cycle_id}) contains unpaired UTF-16 surrogates (R5-NEW-P0-01)."
                    )
                canon_f = json.dumps(obj_f, sort_keys=True, ensure_ascii=False)
                if canon_f not in seen_canonical_json:
                    seen_canonical_json.add(canon_f)
                    json_objects.append(obj_f)
            except (json.JSONDecodeError, RecursionError, ValueError):
                continue

        if not json_objects:
            stripped_all = text.strip()
            if stripped_all.startswith(("{", "[")):
                try:
                    obj_b, _ = decoder.raw_decode(stripped_all)
                    if _contains_unpaired_surrogate(obj_b):
                        raise ConservationError(
                            f"Proposal from '{agent}' (cycle {cycle_id}) contains unpaired UTF-16 surrogates (R5-NEW-P0-01)."
                        )
                    json_objects.append(obj_b)
                except (json.JSONDecodeError, RecursionError, ValueError):
                    pass

        collected_json_cands: list[dict[str, Any]] = []
        seen_sids: set[str] = set()
        explicit_json_keep: str | None = None
        declared_expected_count = 0
        saw_malformed_json_cand = False

        for jobj in json_objects:
            if isinstance(jobj, dict) and jobj.get("no_new_question_keep") is True and not jobj.get("candidates"):
                explicit_json_keep = str(jobj.get("keep_reason") or "KEEP existing study design")
                continue
            if isinstance(jobj, dict) and isinstance(jobj.get("candidate_count"), int) and jobj["candidate_count"] > 0:
                declared_expected_count += int(jobj["candidate_count"])
            cand_list = jobj.get("candidates") if isinstance(jobj, dict) else (jobj if isinstance(jobj, list) else None)
            if isinstance(cand_list, list):
                for idx, item in enumerate(cand_list, start=1):
                    if not isinstance(item, dict):
                        saw_malformed_json_cand = True
                        continue
                    t_raw = str(item.get("title") or "").strip()
                    q_raw = str(item.get("question") or item.get("question_text") or "").strip()
                    e_raw = str(item.get("estimand") or "").strip()
                    has_substantive_proposal_field = bool(
                        q_raw
                        or e_raw
                        or str(item.get("independent_unit") or "").strip()
                        or str(item.get("mechanism") or "").strip()
                        or str(item.get("prediction_wedge") or item.get("discriminating_prediction") or "").strip()
                        or str(item.get("strongest_reason_not_to_pursue") or "").strip()
                        or str(item.get("null_hypothesis_h0") or "").strip()
                        or item.get("competing_hypotheses")
                        or item.get("competing_explanations")
                    )
                    if (not t_raw and not q_raw and not e_raw) or not has_substantive_proposal_field:
                        saw_malformed_json_cand = True
                        continue
                    loc_id = str(
                        item.get("source_idea_id")
                        or item.get("candidate_id")
                        or item.get("source_local_id")
                        or f"C{idx:02d}"
                    ).strip()
                    sid = f"{agent}:{loc_id}" if not loc_id.startswith(f"{agent}:") else loc_id
                    if cycle_id > 1 and f"\x40c{cycle_id}" not in sid:
                        sid = f"{agent}\x40c{cycle_id}:{loc_id}"
                    if sid in seen_sids:
                        sid = f"{sid}_{len(collected_json_cands) + 1}"
                    seen_sids.add(sid)
                    collected_json_cands.append(
                        _normalize_parsed_idea_dict(sid, agent, cycle_id, item, attested_pre_data_ids=attested_ids)
                    )

        # 2. Parse Markdown candidate headings (including ### C1: ... only when followed by structured KV fields!)
        heading_re = re.compile(
            r"^#{2,4}\s*\*{0,2}\s*(?:"
            r"(?:Candidate|Question|Direction|Idea)\s+#?(C\d+|Q\d+|\d+)\b"
            r"|(SPARK(?:[_\-\s]*#?\d+)?)\b"
            r"|(C0\d+|Q0\d+)\b(?=\s*\*{0,2}\s*(?:[:\-—]|$))"
            r"|([CQ]\d+)\b(?=\s*\*{0,2}\s*[:\-—])"
            r")\s*\*{0,2}\s*[:\s\-—]*(.*?)\s*\*{0,2}\s*$",
            re.IGNORECASE | re.MULTILINE,
        )
        raw_matches = list(heading_re.finditer(text))
        valid_md_blocks: list[tuple[re.Match[str], str, dict[str, Any]]] = []
        for idx, m in enumerate(raw_matches):
            if any(d_s <= m.start() < d_e for d_s, d_e in decoded_spans):
                continue
            start = m.end()
            end = raw_matches[idx + 1].start() if (idx + 1) < len(raw_matches) else len(text)
            overlapping_starts = [d_s for d_s, d_e in decoded_spans if start < d_s < end and d_e > start]
            if overlapping_starts:
                cat_marker = text.rfind("CANDIDATE_BLOCKS_JSON", start, min(overlapping_starts))
                end = cat_marker if cat_marker >= start else min(overlapping_starts)
            body = text[start:end].strip()
            body = re.sub(r"```[A-Za-z0-9_-]*\s*$", "", body).strip()
            fields = _extract_markdown_kv_fields(body)
            # Short unpadded C1/Q1 (group 4) requires >=1 structured KV field so '### C4: grass' prose never false-matches!
            if m.group(4) and not fields:
                continue
            valid_md_blocks.append((m, body, fields))

        md_ideas: list[dict[str, Any]] = []
        if valid_md_blocks:
            for idx, (m, body, fields) in enumerate(valid_md_blocks, start=1):
                raw_tag = (m.group(1) or m.group(2) or m.group(3) or m.group(4) or f"C{idx:02d}").strip().upper()
                raw_tag = re.sub(r"[\s\-]+", "_", raw_tag.lstrip("#"))
                if raw_tag.isdigit():
                    raw_tag = f"C{int(raw_tag):02d}"
                heading_title = (m.group(5) or "").strip().strip("*").strip()
                if (heading_title.startswith("<") and heading_title.endswith(">")) or (
                    heading_title.startswith("[") and heading_title.endswith("]")
                ):
                    heading_title = ""
                if heading_title:
                    fields.setdefault("title", heading_title)
                if "SPARK" in raw_tag:
                    fields.setdefault("maturity", MaturityTier.SPARK.value)
                if not fields.get("title") and not fields.get("question_text") and not fields.get("estimand"):
                    continue
                sid = f"{agent}:{raw_tag}" if cycle_id == 1 else f"{agent}\x40c{cycle_id}:{raw_tag}"
                md_ideas.append(
                    _normalize_parsed_idea_dict(
                        sid,
                        agent,
                        cycle_id,
                        fields,
                        fallback_body=body,
                        attested_pre_data_ids=attested_ids,
                    )
                )

        # C-P1-06: Fail closed on unresolved candidate_count deficits, malformed candidate entries, or conflicting JSON/Markdown specs!
        if saw_malformed_json_cand:
            raise ConservationError(
                f"Proposal from '{agent}' (cycle {cycle_id}) contains an empty or malformed candidate block (C-P1-06)."
            )
        if collected_json_cands:
            json_by_sid = {c["source_id"]: c for c in collected_json_cands}
            seen_keys = {
                (
                    _norm_compare_key(c.get("independent_unit", "")),
                    _norm_compare_key(c.get("estimand", "")),
                    _norm_compare_key(c.get("prediction_wedge", "")),
                    _norm_compare_key(c.get("title", "")),
                )
                for c in collected_json_cands
            }
            for md_c in md_ideas:
                md_sid = md_c["source_id"]
                md_key = (
                    _norm_compare_key(md_c.get("independent_unit", "")),
                    _norm_compare_key(md_c.get("estimand", "")),
                    _norm_compare_key(md_c.get("prediction_wedge", "")),
                    _norm_compare_key(md_c.get("title", "")),
                )
                if md_sid in json_by_sid:
                    jc = json_by_sid[md_sid]
                    for spec_f in ("independent_unit", "estimand", "prediction_wedge"):
                        jv = _norm_compare_key(jc.get(spec_f, ""))
                        mv = _norm_compare_key(md_c.get(spec_f, ""))
                        if jv and mv and jv != mv:
                            raise ConservationError(
                                f"Conflicting JSON vs Markdown '{spec_f}' on '{md_sid}' in proposal from '{agent}' (C-P1-06)."
                            )
                elif md_key not in seen_keys:
                    seen_sids.add(md_sid)
                    seen_keys.add(md_key)
                    collected_json_cands.append(md_c)
            if declared_expected_count > 0 and len(collected_json_cands) != declared_expected_count:
                raise ConservationError(
                    f"Proposal from '{agent}' (cycle {cycle_id}) declared candidate_count={declared_expected_count} "
                    f"but yielded {len(collected_json_cands)} candidate(s) (C-P1-06)."
                )
            return collected_json_cands

        if declared_expected_count > 0 and not md_ideas:
            raise ConservationError(
                f"Proposal from '{agent}' (cycle {cycle_id}) declared candidate_count={declared_expected_count} with 0 parseable candidates (C-P1-06)."
            )

        if md_ideas:
            dedup_md: list[dict[str, Any]] = []
            for idx, md_c in enumerate(md_ideas, start=1):
                sid = md_c["source_id"]
                if sid in seen_sids:
                    sid = f"{sid}_{idx}"
                    md_c["source_id"] = sid
                    md_c["source_idea_id"] = sid
                seen_sids.add(sid)
                dedup_md.append(md_c)
            if declared_expected_count > 0 and len(dedup_md) != declared_expected_count:
                raise ConservationError(
                    f"Proposal from '{agent}' (cycle {cycle_id}) declared candidate_count={declared_expected_count} "
                    f"but yielded {len(dedup_md)} Markdown candidate(s) (C-P1-06)."
                )
            return dedup_md

        if explicit_json_keep is not None:
            return [
                {
                    "source_id": f"{prefix}00_KEEP",
                    "source_idea_id": f"{prefix}00_KEEP",
                    "agent": agent,
                    "cycle_id": cycle_id,
                    "disposition": "NO_NEW_QUESTION_KEEP",
                    "split_from": None,
                    "title": explicit_json_keep,
                }
            ]

        # 3. Accept standalone exact KEEP declaration line ONLY when explicit KEEP disposition is stated (C-P1-10)
        keep_line_re = re.compile(
            r"^(?:"
            r"no_new_question_keep"
            r"|no\s+(?:worthwhile\s+)?new\s+question(?:\s+needed)?"
            r"\s*[\-—:,;]+\s*(?:keep(?:\s+existing(?:\s+study)?(?:\s+design)?)?|existing\s+(?:study\s+)?design\s+passes\s+keep)"
            r"|existing\s+(?:study\s+)?design\s+passes\s+keep"
            r")\.?$",
            re.IGNORECASE,
        )
        for raw_line in text.splitlines():
            ln = re.sub(r"^(?:[-*+>]|\d+\.)\s+", "", raw_line.strip()).strip("\"'`*_ ").strip()
            if keep_line_re.fullmatch(ln):
                return [
                    {
                        "source_id": f"{prefix}00_KEEP",
                        "source_idea_id": f"{prefix}00_KEEP",
                        "agent": agent,
                        "cycle_id": cycle_id,
                        "disposition": "NO_NEW_QUESTION_KEEP",
                        "split_from": None,
                        "title": "KEEP existing study design",
                    }
                ]

        # C-P1-06 & C-P1-10: Never invent a synthetic SPARK from unstructured free prose (e.g. 'Interesting data.')!
        raise ConservationError(
            f"Proposal from '{agent}' (cycle {cycle_id}) contains neither structured candidate sections nor an explicit KEEP declaration (C-P1-06 / C-P1-10)."
        )

    def _estimands_compatible_for_merge(self, q_existing: dict[str, Any], idea: dict[str, Any]) -> bool:
        sg = _try_import_safeguards()
        if sg is not None and hasattr(sg, "verify_estimand_merge_compatibility"):
            try:
                res = _call_flexible(sg.verify_estimand_merge_compatibility, q_existing, idea)
                if isinstance(res, bool):
                    return res
                if isinstance(res, tuple) and len(res) >= 1 and isinstance(res[0], bool):
                    return res[0]
            except TypeError:
                pass

        unit_a = _norm_compare_key(q_existing.get("independent_unit", ""))
        unit_b = _norm_compare_key(idea.get("independent_unit", ""))
        est_a = _norm_compare_key(q_existing.get("estimand", ""))
        est_b = _norm_compare_key(idea.get("estimand", ""))
        wedge_a = _norm_compare_key(q_existing.get("prediction_wedge", ""))
        wedge_b = _norm_compare_key(idea.get("prediction_wedge", ""))
        return bool(unit_a and est_a and wedge_a and unit_a == unit_b and est_a == est_b and wedge_a == wedge_b)

    def _merge_and_conserve_candidates(
        self,
        parsed_ideas: list[dict[str, Any]],
    ) -> tuple[list[dict[str, Any]], list[dict[str, Any]], list[dict[str, Any]]]:
        questions: list[dict[str, Any]] = []
        active_hyps: list[dict[str, Any]] = []
        prov_entries: list[dict[str, Any]] = []
        agents_by_qid: dict[str, set[str]] = {}

        for idea in parsed_ideas:
            if idea.get("disposition") == "NO_NEW_QUESTION_KEEP":
                prov_entries.append(
                    {
                        "source_id": idea["source_id"],
                        "agent": idea["agent"],
                        "cycle_id": idea.get("cycle_id", 1),
                        "mapped_question_ids": [],
                        "split_from": None,
                        "disposition": "NO_NEW_QUESTION_KEEP",
                        "raw_title": idea.get("title", "KEEP"),
                    }
                )
                continue

            matched_q: dict[str, Any] | None = None
            for q_cand in questions:
                if self._estimands_compatible_for_merge(q_cand, idea):
                    matched_q = q_cand
                    break

            if matched_q is None:
                q_num = len(questions) + 1
                qid = f"Q{q_num:03d}"
                est_id = f"EST_{q_num:03d}"
                matched_q = {
                    "question_id": qid,
                    "title": idea["title"],
                    "question_text": idea["question_text"],
                    "origin": idea["origin"],
                    "maturity": idea["maturity"],
                    "independent_unit": idea["independent_unit"],
                    "estimand_id": est_id,
                    "estimand": idea["estimand"],
                    "estimand_version": 1,
                    "mechanism_summary": idea["mechanism"],
                    "construct": idea.get("construct", ""),
                    "mechanism_class": idea.get("mechanism_class", ""),
                    "study_design_class": idea.get("study_design_class", ""),
                    "estimand_generic": idea.get("estimand_generic", ""),
                    "prediction_wedge": idea["prediction_wedge"],
                    "identifiability": idea["identifiability"],
                    "identifiability_raw": idea.get("identifiability_raw", idea["identifiability"]),
                    "mvt_and_negative_control": idea.get("mvt_and_negative_control", ""),
                    "negative_control": idea.get("negative_control"),
                    "null_value_mde": idea["null_value_mde"],
                    "strongest_reason_not_to_pursue": idea.get("strongest_reason_not_to_pursue", ""),
                    "high_risk": bool(idea.get("high_risk", False)),
                    "source": "MEMORY" if idea["agent"] == "memory" else "AGENT_PROPOSAL",
                    "confidentiality": idea.get("confidentiality", "PROJECT_ONLY"),
                    "memory_record_id": idea.get("memory_record_id", ""),
                    "protected_lanes": list(
                        dict.fromkeys(
                            list(idea.get("protected_lanes") or [])
                            + ([MaturityTier.SPARK.value] if idea["maturity"] == MaturityTier.SPARK.value else [])
                        )
                    ),
                    "source_assessments": [
                        {
                            "source_id": idea["source_id"],
                            "agent": idea["agent"],
                            "origin": idea["origin"],
                            "identifiability": idea["identifiability"],
                            "identifiability_raw": idea.get("identifiability_raw", idea["identifiability"]),
                        }
                    ],
                    "identifiability_disagreement": False,
                    "audit_flag": str(idea.get("parse_warning") or ""),
                    "gates_g1_g4": {
                        "G1": GateStatus.UNKNOWN.value,
                        "G2": GateStatus.UNKNOWN.value,
                        "G3": GateStatus.UNKNOWN.value,
                        "G4": GateStatus.UNKNOWN.value,
                    },
                    "diagnostics_d05_d15": {},
                    "falsification_completed": False,
                    "falsified_estimand_version": None,
                    "pilot_screening_status": "UNTESTED",
                    "pilot_estimand_version": 1,
                    "confirmation_status": "UNCONFIRMED",
                    "literature_status": "PENDING",
                    "originality_status": "UNVERIFIED",
                    "verdict": None,
                    "branch_status": "CANDIDATE",
                }
                questions.append(matched_q)
                agents_by_qid[qid] = {idea["agent"]}

                first_hyp = str(idea["competing_hypotheses"][0]).strip() if idea.get("competing_hypotheses") else ""
                h0_stmt = (
                    str(idea.get("null_hypothesis_h0") or "").strip()
                    or (first_hyp if first_hyp.upper().startswith("H0") else "")
                    or "No-new-mechanism baseline / sampling or measurement structure."
                )
                active_hyps.append(
                    {
                        "hypothesis_id": f"{qid}_H0",
                        "question_id": qid,
                        "estimand_version": 1,
                        "kind": "H0_NULL_OR_ARTIFACT",
                        "relation": "competing",
                        "statement": h0_stmt,
                    }
                )
                seen_h_keys: set[str] = {_norm_compare_key(h0_stmt)}
                if str(idea.get("mechanism") or "").strip():
                    m_key = _norm_compare_key(idea["mechanism"])
                    seen_h_keys.add(m_key)
                    active_hyps.append(
                        {
                            "hypothesis_id": f"{qid}_H1",
                            "question_id": qid,
                            "estimand_version": 1,
                            "kind": "FOCAL_MECHANISM",
                            "relation": "competing",
                            "statement": idea["mechanism"],
                        }
                    )
                for comp_entry in idea.get("competing_explanations") or []:
                    c_stmt = str(comp_entry.get("statement") or "").strip() if isinstance(comp_entry, dict) else str(comp_entry).strip()
                    c_rel = str(comp_entry.get("relation") or "competing").strip().lower() if isinstance(comp_entry, dict) else "competing"
                    if c_stmt and _norm_compare_key(c_stmt) not in seen_h_keys:
                        seen_h_keys.add(_norm_compare_key(c_stmt))
                        h_idx = sum(1 for h in active_hyps if h["question_id"] == qid)
                        active_hyps.append(
                            {
                                "hypothesis_id": f"{qid}_H{h_idx}",
                                "question_id": qid,
                                "estimand_version": 1,
                                "kind": "COEXISTING_MECHANISM" if "coexist" in c_rel else "COMPETING_MECHANISM",
                                "relation": "coexisting" if "coexist" in c_rel else "competing",
                                "statement": c_stmt,
                            }
                        )
            else:
                qid = matched_q["question_id"]
                agents_by_qid.setdefault(qid, set()).add(idea["agent"])
                real_agents = {a for a in agents_by_qid[qid] if a in {"gemini", "claude", "codex"}}
                if len(real_agents) >= 2:
                    matched_q["audit_flag"] = "CONVERGENT_AUDIT_SHARED_PRIOR"
                if not matched_q.get("negative_control") and idea.get("negative_control"):
                    matched_q["negative_control"] = idea["negative_control"]
                if not matched_q.get("mvt_and_negative_control") and idea.get("mvt_and_negative_control"):
                    matched_q["mvt_and_negative_control"] = idea["mvt_and_negative_control"]
                for gen_k in ("construct", "mechanism_class", "study_design_class", "estimand_generic"):
                    if not matched_q.get(gen_k) and idea.get(gen_k):
                        matched_q[gen_k] = idea[gen_k]
                # C-P1-08 & C-P1-09: Order-invariant conservative origin (POST-DATA dominates PRE-DATA),
                # preserved protected_lanes (including CONTESTED), and preserved identifiability dissent!
                if idea.get("origin") == QuestionOrigin.POST_DATA.value:
                    matched_q["origin"] = QuestionOrigin.POST_DATA.value
                if idea.get("high_risk"):
                    matched_q["high_risk"] = True
                for pl_tok in list(idea.get("protected_lanes") or []) + (
                    [MaturityTier.SPARK.value] if idea.get("maturity") == MaturityTier.SPARK.value else []
                ):
                    if pl_tok and pl_tok not in matched_q["protected_lanes"]:
                        matched_q["protected_lanes"].append(pl_tok)
                if not matched_q.get("null_value_mde") and idea.get("null_value_mde"):
                    matched_q["null_value_mde"] = idea["null_value_mde"]
                if not matched_q.get("strongest_reason_not_to_pursue") and idea.get("strongest_reason_not_to_pursue"):
                    matched_q["strongest_reason_not_to_pursue"] = idea["strongest_reason_not_to_pursue"]
                matched_q.setdefault("source_assessments", []).append(
                    {
                        "source_id": idea["source_id"],
                        "agent": idea["agent"],
                        "origin": idea["origin"],
                        "identifiability": idea["identifiability"],
                        "identifiability_raw": idea.get("identifiability_raw", idea["identifiability"]),
                    }
                )
                ident_rank = {"UNIDENTIFIABLE": 0, "UNKNOWN": 1, "CONDITIONAL": 2, "IDENTIFIABLE": 3}
                cur_id_norm = str(matched_q.get("identifiability") or "UNKNOWN")
                new_id_norm = str(idea.get("identifiability") or "UNKNOWN")
                if new_id_norm != cur_id_norm:
                    matched_q["identifiability_disagreement"] = True
                    existing_flags = [f for f in str(matched_q.get("audit_flag") or "").split("|") if f]
                    if "IDENTIFIABILITY_DISSENT" not in existing_flags:
                        existing_flags.append("IDENTIFIABILITY_DISSENT")
                    matched_q["audit_flag"] = "|".join(existing_flags)
                if ident_rank.get(new_id_norm, 1) < ident_rank.get(cur_id_norm, 1):
                    matched_q["identifiability"] = new_id_norm
                    matched_q["identifiability_raw"] = idea.get("identifiability_raw", new_id_norm)

                existing_mechs = {
                    _norm_compare_key(h["statement"])
                    for h in active_hyps
                    if h["question_id"] == qid
                }
                candidates_to_add: list[tuple[str, str]] = []
                if str(idea.get("mechanism") or "").strip():
                    candidates_to_add.append((idea["mechanism"], "competing"))
                for comp_entry in idea.get("competing_explanations") or []:
                    if isinstance(comp_entry, dict):
                        candidates_to_add.append(
                            (str(comp_entry.get("statement") or "").strip(), str(comp_entry.get("relation") or "competing"))
                        )
                    elif str(comp_entry).strip():
                        candidates_to_add.append((str(comp_entry).strip(), "competing"))
                for stmt_cand, rel_cand in candidates_to_add:
                    if stmt_cand and _norm_compare_key(stmt_cand) not in existing_mechs:
                        existing_mechs.add(_norm_compare_key(stmt_cand))
                        h_idx = sum(1 for h in active_hyps if h["question_id"] == qid)
                        active_hyps.append(
                            {
                                "hypothesis_id": f"{qid}_H{h_idx}",
                                "question_id": qid,
                                "estimand_version": 1,
                                "kind": "COEXISTING_MECHANISM" if "coexist" in rel_cand.lower() else "COMPETING_MECHANISM",
                                "relation": "coexisting" if "coexist" in rel_cand.lower() else "competing",
                                "statement": stmt_cand,
                            }
                        )

            prov_entries.append(
                {
                    "source_id": idea["source_id"],
                    "agent": idea["agent"],
                    "cycle_id": idea.get("cycle_id", 1),
                    "mapped_question_ids": [matched_q["question_id"]],
                    "split_from": idea.get("split_from"),
                    "disposition": "SPLIT" if idea.get("split_from") else "MAPPED",
                    "raw_title": idea["title"],
                }
            )

        return questions, active_hyps, prov_entries

    def _enforce_conservation_check(
        self,
        parsed_ideas: list[dict[str, Any]],
        questions: list[dict[str, Any]],
        prov_entries: list[dict[str, Any]],
        *,
        state: dict[str, Any] | None = None,
    ) -> None:
        known_qids = {q["question_id"] for q in questions}
        by_src: dict[str, dict[str, Any]] = {p["source_id"]: p for p in prov_entries}
        for idea in parsed_ideas:
            sid = idea["source_id"]
            if sid not in by_src:
                raise ConservationError(f"Source idea '{sid}' missing from provenance mapping.")
            prec = by_src[sid]
            if prec["disposition"] == "NO_NEW_QUESTION_KEEP":
                continue
            mapped = prec.get("mapped_question_ids") or []
            if not mapped or not all(qid in known_qids for qid in mapped):
                raise ConservationError(f"Source idea '{sid}' lacks valid target question in candidate matrix.")

        expected_frozen_agents: set[str] = set()
        if isinstance(state, dict):
            fp = state.get("frozen_proposals") or {}
            for ag_k, rec_v in (fp.get("proposals") or {}).items():
                if isinstance(rec_v, dict) and rec_v.get("status") == "FROZEN":
                    expected_frozen_agents.add(str(ag_k))
            for add_c in fp.get("addendum_cycles") or []:
                if isinstance(add_c, dict):
                    for ag_k, rec_v in (add_c.get("proposals") or {}).items():
                        if isinstance(rec_v, dict) and rec_v.get("status") in {"LATE_FROZEN", "FROZEN"}:
                            expected_frozen_agents.add(f"{ag_k}\x40c{int(add_c.get('cycle_id', 2))}")

        sg = _try_import_safeguards()
        if sg is not None and hasattr(sg, "check_idea_conservation"):
            ideas_for_sg = [
                {
                    **item,
                    "source_idea_id": item["source_id"],
                    "agent": (
                        f"{item['agent']}\x40c{int(item.get('cycle_id', 1))}"
                        if int(item.get("cycle_id", 1)) > 1
                        else item["agent"]
                    ),
                }
                for item in parsed_ideas
            ]
            prov_for_sg = [
                {
                    **p,
                    "source_idea_id": p["source_id"],
                    "question_ids": p.get("mapped_question_ids") or [],
                    "relation": "SPLIT_FROM" if p.get("split_from") else p.get("disposition", "MAPPED"),
                }
                for p in prov_entries
            ]
            sg.check_idea_conservation(
                ideas_for_sg,
                questions,
                prov_for_sg,
                expected_frozen_proposals=len(expected_frozen_agents),
                raise_on_error=True,
            )

    def _apply_fair_shortlist(
        self,
        questions: list[dict[str, Any]],
        prov_entries: list[dict[str, Any]],
        max_slots: int,
    ) -> None:
        """Reserve >=1 per frozen proposal + 1 informative-null + 1 contested/high-risk slot within max_slots (D29, C-P1-09)."""
        if not questions:
            return
        cap = max(1, int(max_slots))
        q_by_id = {q["question_id"]: q for q in questions}

        agents_for_qid: dict[str, list[str]] = {q["question_id"]: [] for q in questions}
        proposals_seen: list[str] = []
        for p in prov_entries:
            ag = str(p.get("agent", ""))
            if ag in {"gemini", "claude", "codex"}:
                if ag not in proposals_seen and (p.get("mapped_question_ids") or []):
                    proposals_seen.append(ag)
                for qid in p.get("mapped_question_ids") or []:
                    if qid in agents_for_qid and ag not in agents_for_qid[qid]:
                        agents_for_qid[qid].append(ag)

        sg = _try_import_safeguards()
        if sg is not None and hasattr(sg, "build_protected_shortlist"):
            enriched: list[dict[str, Any]] = []
            for q in questions:
                qid = q["question_id"]
                enriched.append(
                    {
                        **q,
                        "source_proposals": agents_for_qid.get(qid, []),
                        "informative_null_mde": q.get("null_value_mde", ""),
                    }
                )
            short_rows = sg.build_protected_shortlist(
                enriched,
                max_questions=cap,
            )
            short_set = {
                str(s["question_id"])
                for s in (short_rows if isinstance(short_rows, list) else [])
                if isinstance(s, dict) and s.get("shortlisted") is True
            }
            for s in short_rows if isinstance(short_rows, list) else []:
                if not isinstance(s, dict) or not s.get("shortlisted"):
                    continue
                l_qid = str(s.get("question_id") or "")
                if l_qid not in q_by_id:
                    continue
                for lane_tok in s.get("shortlist_lanes") or []:
                    if lane_tok == "PROPOSAL_SOURCE":
                        tag = "PER_PROPOSAL_VOICE"
                    elif lane_tok == "INFORMATIVE_NULL":
                        tag = "INFORMATIVE_NULL"
                    elif "CONTESTED" in str(lane_tok) or "HIGH_RISK" in str(lane_tok):
                        tag = "HIGH_RISK_OR_SPARK"
                    else:
                        continue
                    if tag not in q_by_id[l_qid]["protected_lanes"]:
                        q_by_id[l_qid]["protected_lanes"].append(tag)
        else:
            shortlisted: list[str] = []
            for ag in proposals_seen:
                if len(shortlisted) >= cap:
                    break
                ag_qids = [qid for qid, ags in agents_for_qid.items() if ag in ags]
                if not ag_qids:
                    continue
                chosen_qid = next((qid for qid in ag_qids if qid in shortlisted), ag_qids[0])
                if chosen_qid not in shortlisted:
                    shortlisted.append(chosen_qid)
                if "PER_PROPOSAL_VOICE" not in q_by_id[chosen_qid]["protected_lanes"]:
                    q_by_id[chosen_qid]["protected_lanes"].append("PER_PROPOSAL_VOICE")
            if len(shortlisted) < cap:
                null_cand = next(
                    (
                        q["question_id"]
                        for q in questions
                        if q["question_id"] not in shortlisted and str(q.get("null_value_mde", "")).strip()
                    ),
                    None,
                )
                if null_cand:
                    shortlisted.append(null_cand)
                    q_by_id[null_cand]["protected_lanes"].append("INFORMATIVE_NULL")
            if len(shortlisted) < cap:
                risk_cand = next(
                    (
                        q["question_id"]
                        for q in questions
                        if q["question_id"] not in shortlisted
                        and (q.get("high_risk") or q.get("maturity") == MaturityTier.SPARK.value)
                    ),
                    None,
                )
                if risk_cand:
                    shortlisted.append(risk_cand)
                    q_by_id[risk_cand]["protected_lanes"].append("HIGH_RISK_OR_SPARK")
            for q in questions:
                if len(shortlisted) >= cap:
                    break
                if q["question_id"] not in shortlisted:
                    shortlisted.append(q["question_id"])
            short_set = set(shortlisted)

        for q in questions:
            if q["question_id"] in short_set:
                q["branch_status"] = "SHORTLISTED"
                q["shortlisted"] = True
            else:
                q["branch_status"] = "HOLD: BUDGET"
                q["shortlisted"] = False
                q["verdict"] = CandidateVerdict.HOLD.value

    @staticmethod
    def _is_question_shortlisted(q: dict[str, Any]) -> bool:
        return q.get("branch_status") == "SHORTLISTED" or q.get("shortlisted") is True

    # =========================================================================
    # PHASE 4: 3-Register + Reverse Literature, Query Broker & FULL-TEXT Veto
    # =========================================================================

    def run_phase_4(
        self,
        state: dict[str, Any],
        config: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        if self._poll_pause_or_control(state):
            return self._outcome(PhaseId.PHASE_4_LITERATURE, EXIT_OK, state, [], "Paused before Phase 4.")

        self._verify_freeze_gate(state)
        cfg = self._effective_config(config)
        self.workspace.ensure_dirs("literature")
        state["current_phase"] = PhaseId.PHASE_4_LITERATURE.value
        state["project_status"] = ProjectStatus.LITERATURE_REVIEW.value
        artifacts: list[str] = []

        forbidden_tokens, private_numbers, rare_tuples, privacy_inv_ok = self._build_query_privacy_filters_checked(cfg)
        supplied_records: list[dict[str, Any]] = list(cfg.get("literature_records") or [])
        search_receipts: dict[str, Any] = (
            dict(cfg["search_receipts"]) if isinstance(cfg.get("search_receipts"), dict) else {}
        )

        novelty_rows: list[dict[str, Any]] = []
        bib_entries: list[str] = []
        lit_map_lines = ["# Literature Landscape & Reverse Novelty Audit (D30/D31)", ""]
        conflict_lines = ["# Conflicting Evidence & Reverse-Search Counterexamples", ""]

        shortlisted = [q for q in state.get("candidate_questions", []) if self._is_question_shortlisted(q)]
        forb_lower = {f.lower() for f in forbidden_tokens}
        active_cons_p4 = state.get("execution_disclosure", {}).get("active_consolidation_id")
        prov_p4 = [
            p
            for p in self.ledgers.read_all("provenance")
            if not active_cons_p4 or p.get("consolidation_id") == active_cons_p4
        ]
        avail_p4 = [
            ag_n
            for ag_n, ag_m in (state.get("available_agents") or {}).items()
            if isinstance(ag_m, dict) and ag_m.get("availability") == Availability.AVAILABLE.value
        ]

        _recognized_search_routes = {
            "openalex",
            "crossref",
            "pubmed",
            "europe_pmc",
            "europepmc",
            "semantic_scholar",
            "semanticscholar",
            "scholar",
            "local_corpus",
            "mcp",
        }
        _recognized_scholarly_hosts_re = re.compile(
            r"^https?://(?:[\w\-]+\.)?(?:"
            r"doi\.org|openalex\.org|crossref\.org|ncbi\.nlm\.nih\.gov|europepmc\.org|"
            r"semanticscholar\.org|arxiv\.org|biorxiv\.org|ecorxiv\.org|zenodo\.org|"
            r"gbif\.org|pangaea\.de|nature\.com|science\.org|wiley\.com|springer\.com|"
            r"sciencedirect\.com|elsevier\.com|oup\.com|tandfonline\.com|mdpi\.com|"
            r"frontiersin\.org|plos\.org|jstor\.org|lternet\.edu|[\w\-]+\.gov|[\w\-]+\.edu"
            r")/\S+$",
            re.IGNORECASE,
        )

        def _is_verified_receipt(r_val: Any) -> tuple[bool, str]:
            """C-P1-11: Require structured dict execution receipt with explicit recognized route (never bare strings or route-less dicts!)."""
            if isinstance(r_val, dict) and r_val.get("executed") is True:
                rt = str(r_val.get("route") or r_val.get("source") or "").strip()
                rt_low = rt.lower()
                rc_cnt = r_val.get("result_count")
                if rc_cnt is not None and (isinstance(rc_cnt, bool) or not isinstance(rc_cnt, int) or rc_cnt < 0):
                    return False, "offline_screened_only"
                if rt and (
                    rt_low in _recognized_search_routes
                    or bool(_recognized_scholarly_hosts_re.match(rt))
                ):
                    return True, rt
            return False, "offline_screened_only"

        def _has_scholarly_id(rec_item: dict[str, Any]) -> bool:
            raw_id = str(
                rec_item.get("verified_identifier")
                or rec_item.get("doi")
                or rec_item.get("url")
                or rec_item.get("identifier")
                or ""
            ).strip()
            if not raw_id:
                return False
            return bool(
                re.match(r"^10\.\d{4,9}/\S+$", raw_id)
                or re.match(
                    r"^(?:doi:\s*10\.\d{4,9}/\S+|pmid:\s*\d{4,10}|pmcid:\s*pmc\d{4,10}|arxiv:\s*\d{4}\.\d{4,5}(?:v\d+)?|isbn:\s*[0-9\-xX]{10,17})$",
                    raw_id,
                    re.IGNORECASE,
                )
                or _recognized_scholarly_hosts_re.match(raw_id)
            )

        for q in shortlisted:
            qid = q["question_id"]
            q_proposers = {
                str(p.get("agent"))
                for p in prov_p4
                if qid in (p.get("mapped_question_ids") or [])
            }
            non_prop_reviewers = [a for a in avail_p4 if a not in q_proposers]
            rev_owner = non_prop_reviewers[0] if non_prop_reviewers else (avail_p4[0] if avail_p4 else "coordinator_offline")

            # B12, C-P1-11 & C-P1-12: Prefer controlled generic construct/mechanism fields before scrubbed prose tokens
            controlled_fields = [
                str(q.get(k) or "").strip()
                for k in ("construct", "mechanism_class", "study_design_class", "estimand_generic")
                if isinstance(q.get(k), str) and str(q.get(k)).strip()
            ]
            generic_source = (
                " ".join(controlled_fields)
                if controlled_fields
                else f"{q.get('mechanism_summary', '')} {q.get('estimand', '')}"
            )
            raw_words = re.findall(r"[A-Za-z\u4e00-\u9fff]{4,}", generic_source)
            constructs: list[str] = []
            for w in raw_words:
                wl = w.lower()
                if (
                    wl in forb_lower
                    or wl in _PHASE4_DIRECTIONAL_NOISE
                    or (w[0].isupper() and w[1:].islower() and w.isascii())
                    or wl in constructs
                ):
                    continue
                constructs.append(wl)
                if len(constructs) >= 4:
                    break
            if not constructs:
                constructs = ["ecological", "process"]

            registers = (
                ("subfield", build_construct_only_query(constructs, register="subfield")),
                ("quantitative", build_construct_only_query(constructs, register="quantitative")),
                ("physical_process", build_construct_only_query(constructs, register="physical_process")),
                ("REVERSE_NOVELTY_KILLER", build_construct_only_query(constructs, ["contradiction", "null", "artifact"])),
            )
            allowed_queries: list[str] = []
            any_executed_for_q = False
            for reg_name, q_str in registers:
                if not privacy_inv_ok:
                    ok, reason = False, "privacy_inventory_incomplete_withheld"
                else:
                    ok, reason = screen_query(q_str, forbidden_tokens, private_numbers, rare_tuples)
                receipt_ok, route_str = _is_verified_receipt(search_receipts.get(q_str))
                query_executed = bool(ok and receipt_ok)
                if query_executed:
                    any_executed_for_q = True
                eff_route = (
                    f"{route_str}|reviewer={rev_owner}"
                    if reg_name == "REVERSE_NOVELTY_KILLER"
                    else route_str
                )
                self.ledgers.append_query(
                    query=q_str,
                    allowed=ok,
                    reason=reason,
                    question_id=qid,
                    register=reg_name,
                    executed=query_executed,
                    route=eff_route,
                )
                if ok:
                    owner_note = f" (assigned_reviewer={rev_owner})" if reg_name == "REVERSE_NOVELTY_KILLER" else ""
                    allowed_queries.append(f"[{reg_name}{owner_note}] {q_str}")

            q_lit = [r for r in supplied_records if r.get("question_id") in {None, qid}]
            verified_non_memory_lit = [
                r
                for r in q_lit
                if str(r.get("reading_depth", "RECORD-ONLY")).upper().replace("_", "-") != "MEMORY"
                and str(r.get("source", "")).upper() != "MEMORY"
                and _has_scholarly_id(r)
            ]
            if not verified_non_memory_lit and not any_executed_for_q:
                q["literature_status"] = "LITERATURE_UNAVAILABLE"
                q["originality_status"] = "UNVERIFIED"
            else:
                q["literature_status"] = "SCREENED"

            novelty_veto = False
            max_depth = "NONE"
            for rec in q_lit:
                depth = str(rec.get("reading_depth", "RECORD-ONLY")).upper().replace("_", "-")
                if depth not in READING_DEPTHS_4 and depth != "MEMORY":
                    depth = "RECORD-ONLY"
                if _READING_DEPTH_RANK.get(depth, 0) > _READING_DEPTH_RANK.get(max_depth, 0):
                    max_depth = depth
                # D30: Exclude MEMORY from REFERENCES.bib
                rec_id = rec.get("verified_identifier") or rec.get("doi") or rec.get("url") or rec.get("identifier")
                if depth != "MEMORY" and str(rec.get("source", "")).upper() != "MEMORY" and rec_id:
                    cite_key = re.sub(r"[^A-Za-z0-9_]", "_", str(rec.get("cite_key") or f"ref_{qid}_{len(bib_entries)+1}"))
                    bib_entries.append(
                        f"\x40article{{{cite_key},\n"
                        f"  title = {{{rec.get('title', 'Untitled')}}},\n"
                        f"  author = {{{rec.get('author', 'Unknown')}}},\n"
                        f"  year = {{{rec.get('year', 'n.d.')}}},\n"
                        f"  note = {{ID: {rec_id}; depth: {depth}}}\n"
                        f"}}"
                    )
                if rec.get("claims_already_solved"):
                    # C-P0-08: Require explicit question_id and estimand_version match so unscoped/stale records never veto!
                    if rec.get("question_id") == qid and self._validate_novelty_stop_fulltext(rec, q):
                        novelty_veto = True
                        conflict_lines.append(
                            f"- `{qid}` FULL-TEXT verified prior solution: {rec.get('title')} ({rec_id})"
                        )
                    else:
                        conflict_lines.append(
                            f"- `{qid}` unverified novelty challenge (insufficient depth `{depth}`, missing question/estimand binding, or missing quote_verified; veto blocked): {rec.get('title')}"
                        )

            if novelty_veto:
                q["originality_status"] = "SOLVED_IN_FULLTEXT"
                q["verdict"] = CandidateVerdict.STOP.value
            elif verified_non_memory_lit or any_executed_for_q:
                q["originality_status"] = "SCREENED_OPEN"

            novelty_rows.append(
                {
                    "question_id": qid,
                    "literature_status": q["literature_status"],
                    "originality_status": q["originality_status"],
                    "max_reading_depth": max_depth,
                    "novelty_stop_triggered": novelty_veto,
                    "queries_logged": len(registers),
                }
            )
            lit_map_lines.append(
                f"## `{qid}` — Status: `{q['literature_status']}` (`Originality={q['originality_status']}`)"
            )
            for aq in allowed_queries:
                lit_map_lines.append(f"- Screened query: `{aq}`")
            lit_map_lines.append("")

        self.state_store.write_csv_view(
            "03_LITERATURE/NOVELTY_MATRIX.csv",
            [
                "question_id",
                "literature_status",
                "originality_status",
                "max_reading_depth",
                "novelty_stop_triggered",
                "queries_logged",
            ],
            novelty_rows,
            state=state,
        )
        atomic_write_bytes(
            self.workspace.workspace_root / "03_LITERATURE" / "LITERATURE_MAP.md",
            ("\n".join(lit_map_lines) + "\n").encode("utf-8"),
        )
        atomic_write_bytes(
            self.workspace.workspace_root / "03_LITERATURE" / "CONFLICTING_EVIDENCE.md",
            ("\n".join(conflict_lines) + "\n").encode("utf-8"),
        )
        atomic_write_bytes(
            self.workspace.workspace_root / "03_LITERATURE" / "REFERENCES.bib",
            ("\n\n".join(bib_entries) + ("\n" if bib_entries else "")).encode("utf-8"),
        )
        artifacts.extend(
            [
                "03_LITERATURE/NOVELTY_MATRIX.csv",
                "03_LITERATURE/LITERATURE_MAP.md",
                "03_LITERATURE/CONFLICTING_EVIDENCE.md",
                "03_LITERATURE/REFERENCES.bib",
            ]
        )

        state["next_actions"] = ["Proceed to Phase 5 role-rotating scientific debate."]
        self._mark_phase_completed(state, PhaseId.PHASE_4_LITERATURE)
        self.state_store.save(state)
        self.state_store.create_checkpoint(state, "phase4_literature")
        return self._outcome(
            PhaseId.PHASE_4_LITERATURE,
            EXIT_OK,
            state,
            artifacts,
            f"Screened literature queries for {len(shortlisted)} shortlisted question(s) (receipts={len(search_receipts)}).",
        )

    def _build_query_privacy_filters(
        self,
        cfg: dict[str, Any],
    ) -> tuple[set[str], set[str], list[set[str]]]:
        forb, priv, rare, _ = self._build_query_privacy_filters_checked(cfg)
        return forb, priv, rare

    def _build_query_privacy_filters_checked(
        self,
        cfg: dict[str, Any],
    ) -> tuple[set[str], set[str], list[set[str]], bool]:
        forbidden = {str(x) for x in (cfg.get("forbidden_query_tokens") or []) if str(x).strip()}
        priv_nums = {str(x) for x in (cfg.get("private_dataset_numbers") or []) if str(x).strip()}
        inventory_ok = True

        for fpath in self.workspace.iter_raw_files():
            stem = fpath.stem
            if len(stem) >= 4 and stem.lower() not in {"data", "soil", "flux", "plot", "site", "readme"}:
                forbidden.add(stem)

        # B12 & C-P1-12: Load ALL unit IDs (including numeric IDs!) from holdout_sealed.json & discovery tables
        unit_col_hint: str | None = None
        sealed_path = self.workspace.workspace_root / "_internal" / "partitions" / "holdout_sealed.json"
        if sealed_path.is_file():
            try:
                sm = json.loads(sealed_path.read_text(encoding="utf-8"))
                unit_col_hint = str(sm.get("unit_column") or "").strip() or None
                for uid in (
                    list(sm.get("holdout_units") or [])
                    + list(sm.get("holdout_canon_units") or [])
                    + list(sm.get("discovery_units") or [])
                    + list(sm.get("discovery_canon_units") or [])
                ):
                    u_str = str(uid).strip()
                    if not u_str:
                        continue
                    if u_str.isdigit():
                        if len(u_str) >= 2:
                            priv_nums.add(u_str)
                    elif len(u_str) >= 2:
                        forbidden.add(u_str)
            except (OSError, json.JSONDecodeError):
                inventory_ok = False

        # C-P1-12: Scan all tabular discovery files sniffing actual delimiter across ALL identifier/label columns!
        part_dir = self.workspace.workspace_root / "_internal" / "partitions" / "discovery"
        priority_lower = {u.lower() for u in UNIT_CANDIDATE_PRIORITY}
        id_col_suffixes = (
            "_id",
            "_code",
            "_name",
            "_label",
            "_tag",
            "_key",
            "station",
            "site",
            "plot",
            "location",
            "locality",
            "village",
            "county",
            "province",
            "region",
            "reserve",
            "forest",
            "farm",
            "ranch",
            "pasture",
            "paddock",
            "transect",
            "watershed",
            "catchment",
            "block",
            "collar",
            "chamber",
        )
        raw_has_tabular = any(
            f.suffix.lower() in {".csv", ".tsv", ".xlsx"} for f in self.workspace.iter_raw_files()
        )
        scan_dir = part_dir if part_dir.is_dir() else self.workspace.data_dir
        scanned_table_count = 0
        if scan_dir.is_dir():
            for p_tab in sorted(scan_dir.rglob("*")):
                if not p_tab.is_file() or p_tab.suffix.lower() not in {".csv", ".tsv", ".txt", ".xlsx"}:
                    continue
                if scan_dir == self.workspace.data_dir and self.workspace.workspace_root in p_tab.parents:
                    continue
                try:
                    if p_tab.suffix.lower() == ".xlsx":
                        xlsx_parsed = self.workspace._read_xlsx_rows_for_split(p_tab)
                        if xlsx_parsed is None:
                            continue
                        headers, x_rows = xlsx_parsed
                        dict_rows = [
                            {headers[ci]: (xr[ci] if ci < len(xr) else "") for ci in range(len(headers))}
                            for xr in x_rows
                        ]
                    else:
                        raw_b = p_tab.read_bytes()
                        txt_tab, _ = self.workspace._decode_csv_text(raw_b)
                        delim = self.workspace._sniff_delimiter(txt_tab, p_tab.suffix)
                        reader = csv.DictReader(io.StringIO(txt_tab), delimiter=delim)
                        headers = list(reader.fieldnames or [])
                        dict_rows = list(reader)
                    scanned_table_count += 1
                    id_headers = [
                        h
                        for h in headers
                        if h
                        and (
                            (unit_col_hint and h.strip().casefold() == unit_col_hint.casefold())
                            or h.strip().lower() in priority_lower
                            or h.strip().lower().endswith(id_col_suffixes)
                            or h.strip().lower().startswith(
                                ("location_", "locality_", "site_", "plot_", "station_", "id_", "region_", "reserve_")
                            )
                        )
                    ]
                    if id_headers:
                        for row in dict_rows:
                            for th in id_headers:
                                u_str = str(row.get(th) or "").strip()
                                if not u_str:
                                    continue
                                if u_str.isdigit():
                                    if len(u_str) >= 2:
                                        priv_nums.add(u_str)
                                elif len(u_str) >= 2:
                                    forbidden.add(u_str)
                except (OSError, csv.Error):
                    inventory_ok = False
                    continue
        if raw_has_tabular and part_dir.is_dir() and scanned_table_count == 0:
            inventory_ok = False

        brief_path = self.workspace.workspace_root / "01_DATA_ASSETS" / "FACTS_ONLY_BRIEF.md"
        if brief_path.is_file():
            try:
                btxt = brief_path.read_text(encoding="utf-8")
                for n_match in re.findall(r"\b\d+\.\d+\b", btxt):
                    if len(n_match.replace(".", "")) >= 4:
                        priv_nums.add(n_match)
            except OSError:
                inventory_ok = False
        rare_tuples = [
            {str(item) for item in tup if str(item).strip()}
            for tup in (cfg.get("rare_identifying_tuples") or [])
            if isinstance(tup, (list, set, tuple))
        ]
        return forbidden, priv_nums, rare_tuples, inventory_ok

    def _validate_novelty_stop_fulltext(self, rec: dict[str, Any], q_record: dict[str, Any]) -> bool:
        cur_ev = int(q_record.get("estimand_version", 1))
        rec_for_eval = dict(rec)
        if rec_for_eval.get("estimand_version") is None and cur_ev == 1:
            rec_for_eval["estimand_version"] = 1
        sg = _try_import_safeguards()
        if sg is None or not hasattr(sg, "validate_novelty_stop_fulltext"):
            # C-P0-08: Fail closed whenever safeguards fulltext validator is unavailable!
            return False
        out = sg.validate_novelty_stop_fulltext(
            [rec_for_eval],
            target_estimand=q_record.get("estimand"),
            target_question_id=q_record.get("question_id"),
            target_estimand_version=cur_ev,
        )
        if isinstance(out, tuple) and len(out) >= 1:
            return bool(out[0])
        return bool(out) if isinstance(out, bool) else False

    # =========================================================================
    # PHASE 5: Role-Rotating Debate, Stored-Stance Gate & Mandatory Test Step
    # =========================================================================

    def _load_turn_cache(self, filename: str) -> dict[str, dict[str, Any]]:
        cpath = self.workspace.workspace_root / "_internal" / filename
        if cpath.is_file():
            try:
                loaded = json.loads(cpath.read_text(encoding="utf-8"))
                if isinstance(loaded, dict):
                    return loaded
            except (OSError, json.JSONDecodeError):
                return {}
        return {}

    def _save_turn_cache(self, filename: str, cache: dict[str, dict[str, Any]]) -> None:
        cpath = self.workspace.workspace_root / "_internal" / filename
        atomic_write_json(cpath, cache)

    def run_phase_5(
        self,
        state: dict[str, Any],
        config: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        if self._poll_pause_or_control(state):
            return self._outcome(PhaseId.PHASE_5_DISCUSSION, EXIT_OK, state, [], "Paused before Phase 5.")

        self._verify_freeze_gate(state)
        cfg = self._effective_config(config)
        self.workspace.ensure_dirs("scientific_discussion")
        state["current_phase"] = PhaseId.PHASE_5_DISCUSSION.value
        state["project_status"] = ProjectStatus.SCIENTIFIC_DISCUSSION.value

        self._refresh_available_agents(state, cfg)
        active_agents = self.registry.get_active_discovery_agents()
        limits = BudgetLimits.from_dict(state["resource_usage"]["limits"])
        max_rounds = min(3, max(1, int(limits.max_debate_rounds)))
        budget_held_by_pi = self._is_decision_d_held_by_pi(state.get("project_id"))

        shortlisted = [
            q
            for q in state.get("candidate_questions", [])
            if self._is_question_shortlisted(q) and q.get("verdict") != CandidateVerdict.STOP.value
        ]

        cross_review_lines = ["# Role-Rotating Scientific Debate Log (D32/D33)", ""]
        disagreements: list[dict[str, Any]] = list(state.get("unresolved_disagreements") or [])
        blocked_qids = self._questions_blocked_on_pi(state)
        turn_cache = self._load_turn_cache("phase5_turn_cache.json")
        artifacts: list[str] = []

        for q_idx, q in enumerate(shortlisted):
            qid = q["question_id"]
            if qid in blocked_qids:
                continue
            active_agents = self.registry.get_active_discovery_agents()
            if not active_agents:
                break

            est_ver = int(q.get("estimand_version", 1))
            # N1 & P2-4 & C-P1-20: Key frozen question snapshot by (qid, estimand_version) so version bumps refresh packets!
            frozen_q_key = f"_FROZEN_Q_{qid}_V{est_ver}"
            legacy_q_key = f"_FROZEN_Q_{qid}"
            if isinstance(turn_cache.get(frozen_q_key), dict):
                q_frozen = copy.deepcopy(turn_cache[frozen_q_key])
            elif est_ver == 1 and isinstance(turn_cache.get(legacy_q_key), dict):
                q_frozen = copy.deepcopy(turn_cache[legacy_q_key])
                turn_cache[frozen_q_key] = copy.deepcopy(q_frozen)
            else:
                q_frozen = copy.deepcopy(q)
                turn_cache[frozen_q_key] = copy.deepcopy(q_frozen)
                self._save_turn_cache("phase5_turn_cache.json", turn_cache)

            pending_mvt_text: str | None = None
            pending_nc_dict: dict[str, Any] | None = None
            pending_decision_rule: str | None = None
            pending_binding: dict[str, str] = {}

            # C-P1-14 & P2-3: Order active agents so distinct verified_family voices rotate across roles first
            avail_meta = state.get("available_agents") or {}
            distinct_fam_agents: list[str] = []
            extra_fam_agents: list[str] = []
            seen_role_fams: set[str] = set()
            for cand_ag in active_agents:
                ag_info = avail_meta.get(cand_ag) or {}
                fam_cand = str(ag_info.get("verified_family") or ag_info.get("family") or cand_ag)
                if fam_cand not in seen_role_fams:
                    seen_role_fams.add(fam_cand)
                    distinct_fam_agents.append(cand_ag)
                else:
                    extra_fam_agents.append(cand_ag)
            ordered_role_pool = distinct_fam_agents + extra_fam_agents

            all_roles = ("ADVOCATE", "SKEPTIC", "METHOD_VERIFIER")
            # C-P1-15: Always schedule all three roles (including regular METHOD_VERIFIER in Quick mode with [SAME_MODEL_ROLE] disclosure)
            roles = all_roles

            stored_stances: dict[tuple[str, str], str] = {}
            agent_primary_stance: dict[str, str] = {}
            last_seen_rev_by_slot: dict[tuple[str, str], int] = {}
            dispute_open = False
            prior_cycle_stances: dict[tuple[str, str], str] = {}
            prior_cycle_primary: dict[str, str] = {}
            prior_cycle_last_rev: dict[tuple[str, str], int] = {}
            prior_cycle_dispute = False
            persisted_stance_state = turn_cache.get(f"_STANCE_STATE_{qid}_V{est_ver}")
            if isinstance(persisted_stance_state, dict):
                for sk_raw, sv_raw in (persisted_stance_state.get("stored_stances") or {}).items():
                    if "::" in str(sk_raw) and sv_raw:
                        ag_p, rl_p = str(sk_raw).split("::", 1)
                        prior_cycle_stances[(ag_p, rl_p)] = str(sv_raw)
                for ag_p, sv_raw in (persisted_stance_state.get("agent_primary_stance") or {}).items():
                    if ag_p and sv_raw:
                        prior_cycle_primary[str(ag_p)] = str(sv_raw)
                for sk_raw, rv_raw in (persisted_stance_state.get("last_seen_rev_by_slot") or {}).items():
                    if "::" in str(sk_raw) and isinstance(rv_raw, int):
                        ag_p, rl_p = str(sk_raw).split("::", 1)
                        prior_cycle_last_rev[(ag_p, rl_p)] = int(rv_raw)
                prior_cycle_dispute = bool(persisted_stance_state.get("dispute_open", False))

            # C-P1-13: Seed immediately if no cached R1 turns exist, AND also seed unplayed slots as soon as any stale R1 cache misses!
            has_cached_r1_turns = any(
                isinstance(turn_cache.get(f"P5_{qid}_R1_{rl}"), dict)
                and bool((turn_cache.get(f"P5_{qid}_R1_{rl}") or {}).get("output_text"))
                for rl in roles
            )
            replaying_cached_prefix = has_cached_r1_turns
            if not has_cached_r1_turns:
                stored_stances.update(prior_cycle_stances)
                agent_primary_stance.update(prior_cycle_primary)
                last_seen_rev_by_slot.update(prior_cycle_last_rev)
                dispute_open = prior_cycle_dispute

            prior_statements: list[dict[str, Any]] = []
            q_hyps = [
                h
                for h in state.get("active_hypotheses", [])
                if h.get("question_id") == qid and int(h.get("estimand_version", est_ver)) == est_ver
            ]
            seen_evidence_ids: set[str] = set()
            structured_test_step_done = False
            cur_pid = str(state.get("project_id") or "").strip()

            q_heading = q_frozen.get("title") or q_frozen.get("question_text") or q_frozen.get("question") or qid
            cross_review_lines.append(f"## `{qid}` — {q_heading}")

            for rnd in range(1, max_rounds + 1):
                round_new_evidence: set[str] = set()
                # C-P1-15: In Deep mode Round >= 2 with an open dispute, swap ADVOCATE and SKEPTIC directly
                base_ags = [
                    ordered_role_pool[(q_idx + r_i) % len(ordered_role_pool)]
                    for r_i in range(len(roles))
                ]
                if limits.mode == "Deep" and rnd >= 2 and dispute_open and len(base_ags) >= 2 and (rnd % 2) == 0:
                    base_ags[0], base_ags[1] = base_ags[1], base_ags[0]

                role_assignment: list[tuple[str, str, bool]] = []
                assigned_fams_in_rnd: set[str] = set()
                for r_i, role_name in enumerate(roles):
                    ag = base_ags[r_i]
                    ag_info = avail_meta.get(ag) or {}
                    ag_fam = str(ag_info.get("verified_family") or ag_info.get("family") or ag)
                    same_model_role = any(a == ag for _, a, _ in role_assignment) or (
                        ag_fam != "UNVERIFIED" and ag_fam in assigned_fams_in_rnd
                    )
                    assigned_fams_in_rnd.add(ag_fam)
                    role_assignment.append((role_name, ag, same_model_role))

                for role_name, ag, same_role in role_assignment:
                    tid = f"P5_{qid}_R{rnd}_{role_name}"
                    cached_entry = turn_cache.get(tid)

                    # R3-1: Restore cached actual executing agent BEFORE building packet so fallback replies
                    # never mis-attribute to a 0-output exhausted provider on fresh-process resume (INV-04)!
                    if isinstance(cached_entry, dict) and cached_entry.get("agent") and cached_entry.get("output_text"):
                        ag = str(cached_entry["agent"])
                        same_role = bool(cached_entry.get("same_role", same_role))
                    else:
                        live_turn_agents = self.registry.get_active_discovery_agents()
                        if ag not in live_turn_agents and live_turn_agents:
                            ag = live_turn_agents[0]
                            same_role = True

                    slot_key = (ag, role_name)
                    node = DAGNode(
                        task_id=tid,
                        phase=PhaseId.PHASE_5_DISCUSSION.value,
                        task_type="DEBATE_TURN",
                        assigned_agent=ag,
                        role=role_name,
                        question_id=qid,
                        is_new_exploration=(rnd >= 2),
                    )
                    self.scheduler.add_node(node)

                    # C-P1-13 & R4-P1-2: Refresh project-scoped pre-falsification evidence ledger snapshot before each turn
                    all_ev_records = [
                        ev
                        for ev in self.ledgers.read_all("evidence")
                        if (not cur_pid or not ev.get("project_id") or str(ev.get("project_id")) == cur_pid)
                        and str(ev.get("basis_and_location") or "") != "06_FALSIFICATION/COUNTEREXAMPLES.md"
                    ]
                    q_ev_records = [
                        ev
                        for ev in all_ev_records
                        if ev.get("question_id") in {None, qid}
                        and (
                            (ev.get("estimand_version") is None and est_ver == 1)
                            or int(ev.get("estimand_version") or -1) == est_ver
                        )
                    ]
                    known_ev_ids = {
                        str(ev.get("record_id") or ev.get("claim_id"))
                        for ev in all_ev_records
                        if (ev.get("record_id") or ev.get("claim_id"))
                    }
                    current_max_ev_seq = max(
                        (int(ev.get("ledger_seq", i + 1)) for i, ev in enumerate(all_ev_records)),
                        default=0,
                    )

                    ag_tier = self._provider_consent_tier(ag, cfg)
                    ev_for_pkt = (
                        _strip_numeric_aggregates_from_tests(q_ev_records)
                        if ag_tier == ConsentTier.BRIEF_ONLY.value
                        else q_ev_records
                    )
                    pkt = self._build_phase5_packet(
                        q_frozen,
                        role_name,
                        rnd,
                        same_role,
                        competing_hypotheses=q_hyps,
                        registered_evidence=ev_for_pkt,
                        prior_round_statements=prior_statements,
                        stored_prior_stance=stored_stances.get(slot_key),
                    )
                    pkt_sha = sha256_text(pkt)
                    turn_ev_seq_recorded = current_max_ev_seq

                    if (
                        replaying_cached_prefix
                        and isinstance(cached_entry, dict)
                        and cached_entry.get("packet_sha256") == pkt_sha
                        and cached_entry.get("output_text") is not None
                        and int(cached_entry.get("estimand_version", est_ver)) == est_ver
                        and self._cached_turn_integrity_ok(cached_entry)
                    ):
                        raw_out_txt = str(cached_entry.get("output_text") or "")
                        turn_ev_seq_recorded = int(cached_entry.get("max_ev_seq_at_turn", current_max_ev_seq))
                        self.scheduler.mark_completed(tid, state=state)
                    else:
                        if replaying_cached_prefix:
                            replaying_cached_prefix = False
                            for p_sk, p_st in prior_cycle_stances.items():
                                stored_stances.setdefault(p_sk, p_st)
                            for p_ag, p_pr in prior_cycle_primary.items():
                                agent_primary_stance.setdefault(p_ag, p_pr)
                            for p_sk, p_rv in prior_cycle_last_rev.items():
                                last_seen_rev_by_slot.setdefault(p_sk, p_rv)
                            dispute_open = dispute_open or prior_cycle_dispute
                            if slot_key in stored_stances:
                                pkt = self._build_phase5_packet(
                                    q_frozen,
                                    role_name,
                                    rnd,
                                    same_role,
                                    competing_hypotheses=q_hyps,
                                    registered_evidence=ev_for_pkt,
                                    prior_round_statements=prior_statements,
                                    stored_prior_stance=stored_stances.get(slot_key),
                                )
                                pkt_sha = sha256_text(pkt)
                        can_run, budget_reason = self.scheduler.can_dispatch_task(node, state["resource_usage"], limits)
                        if not can_run:
                            if budget_reason in {
                                "BUDGET_EXHAUSTED_DECISION_D",
                                "EXPLORATION_FROZEN_AT_80_PCT",
                                "RESERVED_FOR_PHASE_7_FALSIFICATION",
                            } and not budget_held_by_pi:
                                self._raise_decision_d_budget(state, PhaseId.PHASE_5_DISCUSSION.value)
                                self.state_store.save(state)
                                return self._outcome(
                                    PhaseId.PHASE_5_DISCUSSION,
                                    EXIT_WAITING_FOR_PI,
                                    state,
                                    artifacts,
                                    f"Exploration budget cap ({budget_reason}) reached on {tid}; raised Decision D for PI.",
                                )
                            self.scheduler.mark_completed(tid, absent_recorded=True, state=state)
                            continue

                        staging = self.workspace.create_external_staging_dir(prefix=f"eco_task_p5_{qid}_")
                        try:
                            task = AgentTask(
                                task_id=tid,
                                agent_name=ag,
                                role=role_name,
                                phase=PhaseId.PHASE_5_DISCUSSION.value,
                                packet_text=pkt,
                                packet_sha256=pkt_sha,
                                staging_dir=staging,
                                timeout_s=limits.agent_timeout_s,
                                question_id=qid,
                                metadata={"required_consent_tier": ag_tier},
                            )
                            self.scheduler.mark_running(tid, state=state)
                            res = self._dispatch_agent_task(ag, task, state=state, limits=limits)
                        finally:
                            self.workspace.cleanup_staging_dir(staging)

                        if res.status in _UNCHARGED_UNAVAILABLE_STATUSES:
                            fb_agents = self.registry.get_active_discovery_agents()
                            if fb_agents and fb_agents[0] != ag:
                                ag = fb_agents[0]
                                same_role = True
                                slot_key = (ag, role_name)
                                node.assigned_agent = ag
                                can_fb, _ = self.scheduler.can_dispatch_task(node, state["resource_usage"], limits)
                                if can_fb:
                                    ag_tier = self._provider_consent_tier(ag, cfg)
                                    ev_for_pkt = (
                                        _strip_numeric_aggregates_from_tests(q_ev_records)
                                        if ag_tier == ConsentTier.BRIEF_ONLY.value
                                        else q_ev_records
                                    )
                                    pkt = self._build_phase5_packet(
                                        q_frozen,
                                        role_name,
                                        rnd,
                                        same_role,
                                        competing_hypotheses=q_hyps,
                                        registered_evidence=ev_for_pkt,
                                        prior_round_statements=prior_statements,
                                        stored_prior_stance=stored_stances.get(slot_key),
                                    )
                                    pkt_sha = sha256_text(pkt)
                                    staging_fb = self.workspace.create_external_staging_dir(prefix=f"eco_task_p5fb_{qid}_")
                                    try:
                                        fb_task = AgentTask(
                                            task_id=tid,
                                            agent_name=ag,
                                            role=role_name,
                                            phase=PhaseId.PHASE_5_DISCUSSION.value,
                                            packet_text=pkt,
                                            packet_sha256=pkt_sha,
                                            staging_dir=staging_fb,
                                            timeout_s=limits.agent_timeout_s,
                                            question_id=qid,
                                            metadata={"required_consent_tier": ag_tier},
                                        )
                                        res = self._dispatch_agent_task(ag, fb_task, state=state, limits=limits)
                                    finally:
                                        self.workspace.cleanup_staging_dir(staging_fb)

                        if res.status == TaskStatus.AWAITING_HOST.value:
                            self.scheduler.mark_awaiting_host(tid, state=state)
                            self.state_store.save(state)
                            return self._outcome(
                                PhaseId.PHASE_5_DISCUSSION,
                                EXIT_HOST_ACTION_REQUIRED,
                                state,
                                artifacts,
                                f"Awaiting host debate response for {tid}.",
                            )
                        if not res.succeeded or res.output_text is None:
                            self.scheduler.mark_completed(tid, absent_recorded=True, state=state)
                            continue

                        raw_out_txt = res.output_text
                        turn_cache[tid] = {
                            "agent": ag,
                            "reported_model": res.reported_model,
                            "transport": res.transport,
                            "raw_stdout_path": res.raw_stdout_path,
                            "raw_stdout_sha256": res.raw_stdout_sha256,
                            "output_sha256": sha256_text(raw_out_txt),
                            "role": role_name,
                            "same_role": same_role,
                            "estimand_version": est_ver,
                            "packet_sha256": pkt_sha,
                            "max_ev_seq_at_turn": current_max_ev_seq,
                            "output_text": raw_out_txt,
                        }
                        self._save_turn_cache("phase5_turn_cache.json", turn_cache)
                        self.scheduler.mark_completed(tid, state=state)

                    turn = _parse_debate_turn(raw_out_txt, default_role=role_name)
                    verified_ev_ids = [eid for eid in turn["evidence_ids"] if eid in known_ev_ids]
                    new_ev_ids = {eid for eid in verified_ev_ids if eid not in seen_evidence_ids}
                    round_new_evidence |= new_ev_ids
                    seen_evidence_ids |= new_ev_ids
                    if turn["discriminating_test"]:
                        pending_mvt_text = turn["discriminating_test"]
                    if role_name == "METHOD_VERIFIER" and limits.mode == "Quick":
                        parsed_mv = _try_extract_json_dict(raw_out_txt)
                        mv_nc_ok = False
                        mv_turn_contributed = bool(turn["discriminating_test"])
                        if isinstance(parsed_mv, dict) and isinstance(
                            parsed_mv.get("NEGATIVE_CONTROL") or parsed_mv.get("negative_control"), dict
                        ):
                            nc_mv_raw = parsed_mv.get("NEGATIVE_CONTROL") or parsed_mv.get("negative_control")
                            try:
                                nc_mv_chk = NegativeControlSpec.from_any(nc_mv_raw, strict=True)
                                if (
                                    nc_mv_chk.target_threat.strip()
                                    and nc_mv_chk.unit_of_permutation_or_comparison.strip()
                                    and nc_mv_chk.expected_bias_signature.strip()
                                ):
                                    pending_nc_dict = nc_mv_raw
                                    mv_nc_ok = True
                                    mv_turn_contributed = True
                            except ValueError:
                                mv_nc_ok = False
                        elif isinstance(q.get("negative_control"), dict):
                            try:
                                nc_q_chk = NegativeControlSpec.from_any(q["negative_control"], strict=True)
                                mv_nc_ok = bool(
                                    nc_q_chk.target_threat.strip()
                                    and nc_q_chk.unit_of_permutation_or_comparison.strip()
                                    and nc_q_chk.expected_bias_signature.strip()
                                )
                            except ValueError:
                                mv_nc_ok = False
                        if isinstance(parsed_mv, dict) and (
                            parsed_mv.get("DECISION_RULE")
                            or parsed_mv.get("decision_rule")
                            or parsed_mv.get("test_that_would_settle_it")
                        ):
                            mv_turn_contributed = True
                        mv_settle = str(
                            turn["discriminating_test"]
                            or (
                                (
                                    parsed_mv.get("test_that_would_settle_it")
                                    or parsed_mv.get("DECISION_RULE")
                                    or parsed_mv.get("decision_rule")
                                )
                                if isinstance(parsed_mv, dict)
                                else ""
                            )
                            or ""
                        ).strip()
                        mv_wedge = bool(str(q.get("prediction_wedge") or "").strip())
                        if mv_turn_contributed and mv_nc_ok and len(mv_settle) >= 16 and mv_wedge:
                            structured_test_step_done = True

                    # N5: Never fabricate a role-based stance when agent output lacks an explicit valid stance token!
                    cur_stance = turn["stance"]
                    role_tag = " [SAME_MODEL_ROLE]" if same_role else ""
                    if cur_stance is None:
                        last_seen_rev_by_slot[slot_key] = turn_ev_seq_recorded
                        cross_review_lines.append(
                            f"- Round {rnd} `{role_name}` (`{ag}`{role_tag}): `UNPARSED_TURN` (no explicit stance token) | {turn['summary']}"
                        )
                        continue

                    # D33: Stored-stance shift gate against real registered evidence ledger (A-P1-17)
                    prev_stance = stored_stances.get(slot_key)
                    slot_last_rev = last_seen_rev_by_slot.get(slot_key, 0)
                    if prev_stance and prev_stance != cur_stance:
                        shift_ok = self._validate_stance_shift(
                            position_before=prev_stance,
                            position_after=cur_stance,
                            new_evidence_ids=verified_ev_ids,
                            logical_defect=turn["logical_defect"],
                            last_seen_revision=slot_last_rev,
                            question_id=qid,
                            project_id=cur_pid or None,
                            estimand_version=est_ver,
                        )
                        if shift_ok:
                            stored_stances[slot_key] = cur_stance
                        else:
                            dispute_open = True
                            cross_review_lines.append(
                                f"- Round {rnd} `{role_name}` (`{ag}`): `UNSUPPORTED_SHIFT` ({prev_stance} -> {cur_stance} without new registered evidence or LOGICAL_DEFECT); retaining both stances."
                            )
                    else:
                        stored_stances[slot_key] = cur_stance

                    last_seen_rev_by_slot[slot_key] = turn_ev_seq_recorded
                    if not same_role or ag not in agent_primary_stance:
                        agent_primary_stance[ag] = stored_stances[slot_key]

                    prior_statements.append(
                        {
                            "round": rnd,
                            "role": role_name,
                            "stance": stored_stances[slot_key],
                            "argument": turn["summary"],
                            "cited_evidence_ids": verified_ev_ids,
                            "logical_defect": turn["logical_defect"],
                            "test_proposal": turn["discriminating_test"],
                        }
                    )
                    # C-P1-13: Persist question stance state on disk for crash/resume auditability
                    turn_cache[f"_STANCE_STATE_{qid}_V{est_ver}"] = {
                        "stored_stances": {f"{k[0]}::{k[1]}": v for k, v in stored_stances.items()},
                        "agent_primary_stance": dict(agent_primary_stance),
                        "last_seen_rev_by_slot": {f"{k[0]}::{k[1]}": v for k, v in last_seen_rev_by_slot.items()},
                        "dispute_open": dispute_open,
                    }
                    self._save_turn_cache("phase5_turn_cache.json", turn_cache)
                    cross_review_lines.append(
                        f"- Round {rnd} `{role_name}` (`{ag}`{role_tag}): stance=`{stored_stances[slot_key]}` | {turn['summary']}"
                    )

                distinct_stances = set(stored_stances.values())
                dispute_open = dispute_open or (len(distinct_stances) >= 2) or ("OPPOSES" in distinct_stances)

                # D32 & A-P1-19: Free-text turn notes do NOT suppress the structured 15-field mandatory test-design turn!
                stop_arg, run_test_turn = self._check_early_stop_with_test_step(
                    round_index=rnd,
                    max_rounds=max_rounds,
                    new_evidence_count=len(round_new_evidence),
                    dispute_open=dispute_open,
                    has_discriminating_test=structured_test_step_done,
                )
                if stop_arg:
                    active_agents = self.registry.get_active_discovery_agents()
                    if run_test_turn and active_agents:
                        td_tid = f"P5_{qid}_MANDATORY_TEST_DESIGN"
                        td_cached = turn_cache.get(td_tid)
                        if isinstance(td_cached, dict) and td_cached.get("agent") and td_cached.get("output_text"):
                            verifier_ag = str(td_cached["agent"])
                        else:
                            cand_verifier = (
                                role_assignment[2][1]
                                if len(role_assignment) >= 3
                                else active_agents[(q_idx + len(role_assignment)) % len(active_agents)]
                            )
                            verifier_ag = cand_verifier if cand_verifier in active_agents else active_agents[0]
                        td_tier = self._provider_consent_tier(verifier_ag, cfg)
                        td_node = DAGNode(
                            task_id=td_tid,
                            phase=PhaseId.PHASE_5_DISCUSSION.value,
                            task_type="MANDATORY_TEST_DESIGN",
                            assigned_agent=verifier_ag,
                            role="METHOD_VERIFIER",
                            question_id=qid,
                        )
                        self.scheduler.add_node(td_node)
                        all_ev_td = [
                            ev
                            for ev in self.ledgers.read_all("evidence")
                            if (not cur_pid or not ev.get("project_id") or str(ev.get("project_id")) == cur_pid)
                            and str(ev.get("basis_and_location") or "") != "06_FALSIFICATION/COUNTEREXAMPLES.md"
                        ]
                        q_ev_td = [
                            ev
                            for ev in all_ev_td
                            if ev.get("question_id") in {None, qid}
                            and (
                                (ev.get("estimand_version") is None and est_ver == 1)
                                or int(ev.get("estimand_version") or -1) == est_ver
                            )
                        ]
                        ev_td_pkt = (
                            _strip_numeric_aggregates_from_tests(q_ev_td)
                            if td_tier == ConsentTier.BRIEF_ONLY.value
                            else q_ev_td
                        )
                        td_pkt = self._build_phase5_packet(
                            q_frozen,
                            "METHOD_VERIFIER",
                            rnd,
                            False,
                            competing_hypotheses=q_hyps,
                            registered_evidence=ev_td_pkt,
                            prior_round_statements=prior_statements,
                            test_design_only=True,
                        )
                        td_sha = sha256_text(td_pkt)
                        td_out_txt: str | None = None

                        if (
                            isinstance(td_cached, dict)
                            and td_cached.get("packet_sha256") == td_sha
                            and td_cached.get("output_text") is not None
                            and int(td_cached.get("estimand_version", est_ver)) == est_ver
                            and self._cached_turn_integrity_ok(td_cached)
                        ):
                            td_out_txt = str(td_cached.get("output_text") or "")
                            self.scheduler.mark_completed(td_tid, state=state)
                        else:
                            can_td, td_budget_reason = self.scheduler.can_dispatch_task(
                                td_node, state["resource_usage"], limits
                            )
                            if not can_td:
                                if td_budget_reason in {
                                    "BUDGET_EXHAUSTED_DECISION_D",
                                    "EXPLORATION_FROZEN_AT_80_PCT",
                                    "RESERVED_FOR_PHASE_7_FALSIFICATION",
                                } and not budget_held_by_pi:
                                    self._raise_decision_d_budget(state, PhaseId.PHASE_5_DISCUSSION.value)
                                    self.state_store.save(state)
                                    return self._outcome(
                                        PhaseId.PHASE_5_DISCUSSION,
                                        EXIT_WAITING_FOR_PI,
                                        state,
                                        artifacts,
                                        f"Exploration budget cap ({td_budget_reason}) reached before {td_tid}; raised Decision D.",
                                    )
                                self.scheduler.mark_completed(td_tid, absent_recorded=True, state=state)
                            else:
                                staging = self.workspace.create_external_staging_dir(prefix=f"eco_task_p5td_{qid}_")
                                try:
                                    td_task = AgentTask(
                                        task_id=td_tid,
                                        agent_name=verifier_ag,
                                        role="METHOD_VERIFIER",
                                        phase=PhaseId.PHASE_5_DISCUSSION.value,
                                        packet_text=td_pkt,
                                        packet_sha256=td_sha,
                                        staging_dir=staging,
                                        timeout_s=limits.agent_timeout_s,
                                        question_id=qid,
                                        metadata={"required_consent_tier": td_tier},
                                    )
                                    self.scheduler.mark_running(td_tid, state=state)
                                    res_td = self._dispatch_agent_task(verifier_ag, td_task, state=state, limits=limits)
                                finally:
                                    self.workspace.cleanup_staging_dir(staging)

                                if res_td.status in _UNCHARGED_UNAVAILABLE_STATUSES:
                                    fb_td_agents = self.registry.get_active_discovery_agents()
                                    if fb_td_agents and fb_td_agents[0] != verifier_ag:
                                        verifier_ag = fb_td_agents[0]
                                        td_node.assigned_agent = verifier_ag
                                        can_td_fb, _ = self.scheduler.can_dispatch_task(
                                            td_node, state["resource_usage"], limits
                                        )
                                        if can_td_fb:
                                            td_tier = self._provider_consent_tier(verifier_ag, cfg)
                                            ev_td_pkt = (
                                                _strip_numeric_aggregates_from_tests(q_ev_td)
                                                if td_tier == ConsentTier.BRIEF_ONLY.value
                                                else q_ev_td
                                            )
                                            td_pkt = self._build_phase5_packet(
                                                q_frozen,
                                                "METHOD_VERIFIER",
                                                rnd,
                                                False,
                                                competing_hypotheses=q_hyps,
                                                registered_evidence=ev_td_pkt,
                                                prior_round_statements=prior_statements,
                                                test_design_only=True,
                                            )
                                            td_sha = sha256_text(td_pkt)
                                            staging_tdfb = self.workspace.create_external_staging_dir(
                                                prefix=f"eco_task_p5tdfb_{qid}_"
                                            )
                                            try:
                                                fb_td_task = AgentTask(
                                                    task_id=td_tid,
                                                    agent_name=verifier_ag,
                                                    role="METHOD_VERIFIER",
                                                    phase=PhaseId.PHASE_5_DISCUSSION.value,
                                                    packet_text=td_pkt,
                                                    packet_sha256=td_sha,
                                                    staging_dir=staging_tdfb,
                                                    timeout_s=limits.agent_timeout_s,
                                                    question_id=qid,
                                                    metadata={"required_consent_tier": td_tier},
                                                )
                                                res_td = self._dispatch_agent_task(
                                                    verifier_ag, fb_td_task, state=state, limits=limits
                                                )
                                            finally:
                                                self.workspace.cleanup_staging_dir(staging_tdfb)

                                if res_td.status == TaskStatus.AWAITING_HOST.value:
                                    self.scheduler.mark_awaiting_host(td_tid, state=state)
                                    self.state_store.save(state)
                                    return self._outcome(
                                        PhaseId.PHASE_5_DISCUSSION,
                                        EXIT_HOST_ACTION_REQUIRED,
                                        state,
                                        artifacts,
                                        f"Awaiting host mandatory test-design response for {td_tid}.",
                                    )
                                if res_td.succeeded and res_td.output_text:
                                    td_out_txt = res_td.output_text
                                    turn_cache[td_tid] = {
                                        "agent": verifier_ag,
                                        "reported_model": res_td.reported_model,
                                        "transport": res_td.transport,
                                        "raw_stdout_path": res_td.raw_stdout_path,
                                        "raw_stdout_sha256": res_td.raw_stdout_sha256,
                                        "output_sha256": sha256_text(td_out_txt),
                                        "estimand_version": est_ver,
                                        "packet_sha256": td_sha,
                                        "output_text": td_out_txt,
                                    }
                                    self._save_turn_cache("phase5_turn_cache.json", turn_cache)
                                    self.scheduler.mark_completed(td_tid, state=state)
                                else:
                                    self.scheduler.mark_completed(td_tid, absent_recorded=True, state=state)

                        if td_out_txt:
                            parsed_td = _try_extract_json_dict(td_out_txt)
                            has_structured_design = False
                            if isinstance(parsed_td, dict):
                                nc_cand = parsed_td.get("NEGATIVE_CONTROL") or parsed_td.get("negative_control")
                                valid_nc_found = False
                                if isinstance(nc_cand, dict):
                                    try:
                                        nc_obj_chk = NegativeControlSpec.from_any(nc_cand, strict=True)
                                        if (
                                            nc_obj_chk.target_threat.strip()
                                            and nc_obj_chk.unit_of_permutation_or_comparison.strip()
                                            and nc_obj_chk.expected_bias_signature.strip()
                                        ):
                                            pending_nc_dict = nc_cand
                                            valid_nc_found = True
                                    except ValueError:
                                        valid_nc_found = False
                                elif isinstance(q.get("negative_control"), dict):
                                    valid_nc_found = True
                                dec_r = parsed_td.get("DECISION_RULE") or parsed_td.get("decision_rule")
                                valid_dec_rule = False
                                if dec_r and str(dec_r).strip():
                                    dr_txt = str(dec_r).strip()
                                    if re.search(
                                        r"(?:[<=>]|\bp\b|\balpha\b|\bslope\b|\br\b|\bpermut\w*|\bcontrol\b|\bnull\b|\bmde\b|\beffect\b|\binterval\b|\bci\b)",
                                        dr_txt,
                                        re.IGNORECASE,
                                    ):
                                        pending_decision_rule = dr_txt
                                        valid_dec_rule = True
                                settle_txt = str(
                                    parsed_td.get("test_that_would_settle_it")
                                    or parsed_td.get("discriminating_test")
                                    or q.get("mvt_and_negative_control")
                                    or ""
                                ).strip()
                                has_wedge = bool(
                                    str(
                                        parsed_td.get("expected_observations")
                                        or q.get("prediction_wedge")
                                        or ""
                                    ).strip()
                                )
                                has_structured_design = bool(
                                    valid_nc_found and (valid_dec_rule or len(settle_txt) >= 16) and has_wedge
                                )
                                for b_key in ("table_name", "driver_col", "response_col", "target_level"):
                                    b_val = parsed_td.get(b_key) or parsed_td.get(b_key.upper())
                                    if isinstance(b_val, str) and b_val.strip():
                                        pending_binding[b_key] = b_val.strip()
                            clean_mvt_summary = (
                                (str(pending_decision_rule) if pending_decision_rule else settle_txt)
                                if isinstance(parsed_td, dict) and (pending_decision_rule or settle_txt)
                                else td_out_txt.strip()
                            )
                            pending_mvt_text = clean_mvt_summary[:400]
                            structured_test_step_done = has_structured_design
                            cross_review_lines.append(
                                f"- Mandatory test-design step (`{verifier_ag}`, structured={has_structured_design}): {pending_mvt_text}"
                            )
                    if run_test_turn and not structured_test_step_done:
                        # C-P1-14: Mandatory settling test-design failure holds Phase 6 even if Phase 2 carried a pre-debate negative_control!
                        q["test_design_incomplete"] = True
                    elif structured_test_step_done:
                        q.pop("test_design_incomplete", None)
                    break

            # N1: Write accumulated test design back onto q ONLY after qid's entire debate completes!
            if pending_nc_dict is not None:
                q["negative_control"] = pending_nc_dict
            if pending_decision_rule is not None:
                q["phase5_decision_rule"] = pending_decision_rule
            if pending_mvt_text is not None:
                q["mvt_and_negative_control"] = pending_mvt_text
            for b_key, b_val in pending_binding.items():
                q[b_key] = b_val

            if dispute_open:
                # INV-04: Only record positions for actually active/participating agents
                pos_map: dict[str, str] = {}
                for p_name in ("gemini", "claude", "codex"):
                    if p_name in agent_primary_stance:
                        pos_map[p_name] = agent_primary_stance[p_name]
                    else:
                        pos_map[p_name] = "ABSENT"
                disagreements = [
                    d
                    for d in disagreements
                    if not (d.get("question_id") == qid and int(d.get("estimand_version", est_ver)) == est_ver)
                ]
                est_ref = q.get("estimand_id") or q.get("estimand") or qid
                disagreements.append(
                    {
                        "disagreement_id": f"DIS_{qid}_V{est_ver}",
                        "question_id": qid,
                        "estimand_version": est_ver,
                        "topic": f"Identifiability and competing mechanism wedge on {est_ref}",
                        "agent_positions": pos_map,
                        "settling_test_id": f"TST_{qid}_01",
                        "status": "OPEN",
                    }
                )
            cross_review_lines.append("")

        state["unresolved_disagreements"] = disagreements
        base_disc = self.workspace.workspace_root / "04_SCIENTIFIC_DISCUSSION"
        atomic_write_bytes(
            base_disc / "CROSS_REVIEW.md",
            _scrub_utf8_surrogates("\n".join(cross_review_lines) + "\n").encode("utf-8"),
        )
        atomic_write_bytes(
            base_disc / "DISAGREEMENTS.md",
            self._render_disagreements_md(disagreements).encode("utf-8"),
        )
        atomic_write_bytes(
            base_disc / "COMPETING_HYPOTHESES.md",
            self._render_hypotheses_md(state.get("active_hypotheses", [])).encode("utf-8"),
        )
        atomic_write_bytes(
            base_disc / "RESEARCH_PRIORITIES.md",
            "# Research Priorities (Pre-Pilot)\n\nProceeding to Phase 6 discovery-only MVT pilots.\n".encode("utf-8"),
        )
        artifacts.extend(
            [
                "04_SCIENTIFIC_DISCUSSION/CROSS_REVIEW.md",
                "04_SCIENTIFIC_DISCUSSION/DISAGREEMENTS.md",
                "04_SCIENTIFIC_DISCUSSION/COMPETING_HYPOTHESES.md",
                "04_SCIENTIFIC_DISCUSSION/RESEARCH_PRIORITIES.md",
            ]
        )

        state["next_actions"] = ["Proceed to Phase 6 discovery-partition pilot screening."]
        self._mark_phase_completed(state, PhaseId.PHASE_5_DISCUSSION)
        self.state_store.save(state)
        self.state_store.create_checkpoint(state, "phase5_discussion")
        return self._outcome(
            PhaseId.PHASE_5_DISCUSSION,
            EXIT_OK,
            state,
            artifacts,
            f"Completed role-rotating debate across {len(shortlisted)} shortlisted question(s).",
        )

    def _build_phase5_packet(
        self,
        q: dict[str, Any],
        role: str,
        rnd: int,
        same_role: bool,
        *,
        competing_hypotheses: list[dict[str, Any]] | None = None,
        registered_evidence: list[dict[str, Any]] | None = None,
        prior_round_statements: list[dict[str, Any]] | None = None,
        stored_prior_stance: str | None = None,
        test_design_only: bool = False,
    ) -> str:
        del same_role
        packets_mod = _try_import_packets()
        if packets_mod is not None and hasattr(packets_mod, "build_phase5_debate_packet"):
            built = packets_mod.build_phase5_debate_packet(
                q,
                role=role,
                round_number=min(3, max(1, rnd)),
                competing_hypotheses=competing_hypotheses or (),
                registered_evidence=registered_evidence or (),
                prior_round_statements=prior_round_statements or (),
                stored_prior_stance=stored_prior_stance,
                test_design_only=test_design_only,
            )
            if isinstance(built, str) and built.strip():
                return built
        q_text_fb = q.get("question_text") or q.get("question") or q.get("title") or q["question_id"]
        return (
            f"# Phase 5 Debate Packet — `{q['question_id']}` (Round {rnd}, Role: `{role}`)\n\n"
            f"- **Question**: {q_text_fb}\n"
            f"- **Independent Unit**: `{q.get('independent_unit', '')}`\n"
            f"- **Estimand (`v{q.get('estimand_version', 1)}`)**: {q.get('estimand', '')}\n"
            f"- **Mechanism**: {q.get('mechanism_summary', '')}\n"
            f"- **Prediction Wedge**: {q.get('prediction_wedge', '')}\n\n"
            "Return JSON or structured fields: `stance` (`SUPPORTS|OPPOSES|CONDITIONAL|UNIDENTIFIABLE`), "
            "`evidence_ids` (list), `logical_defect` (optional named premise contradiction), "
            "`discriminating_test` (unit-matched MVT + negative control), and `summary`.\n"
        )

    def _validate_stance_shift(
        self,
        *,
        position_before: str,
        position_after: str,
        new_evidence_ids: list[str],
        logical_defect: Any,
        last_seen_revision: int,
        question_id: str | None = None,
        project_id: str | None = None,
        estimand_version: int | None = None,
    ) -> bool:
        sg = _try_import_safeguards()
        if sg is not None and hasattr(sg, "validate_stance_shift"):
            ev_ledger = [
                {
                    "evidence_id": ev.get("record_id") or ev.get("claim_id"),
                    "revision": ev.get("ledger_seq", idx + 1),
                    "question_id": ev.get("question_id"),
                    "estimand_version": ev.get("estimand_version"),
                }
                for idx, ev in enumerate(self.ledgers.read_all("evidence"))
                if (not project_id or not ev.get("project_id") or str(ev.get("project_id")) == str(project_id))
                and (
                    estimand_version is None
                    or (ev.get("estimand_version") is None and int(estimand_version) == 1)
                    or int(ev.get("estimand_version") or -1) == int(estimand_version)
                )
            ]
            res = _call_flexible(
                sg.validate_stance_shift,
                position_before,
                position_after,
                cited_evidence_ids=new_evidence_ids,
                evidence_ledger=ev_ledger,
                last_seen_revision=last_seen_revision,
                logical_defect=logical_defect,
                question_id=question_id,
                target_estimand_version=estimand_version,
            )
            if isinstance(res, dict) and "accepted" in res:
                return bool(res["accepted"])
        return False

    def _check_early_stop_with_test_step(
        self,
        *,
        round_index: int,
        max_rounds: int,
        new_evidence_count: int,
        dispute_open: bool,
        has_discriminating_test: bool,
    ) -> tuple[bool, bool]:
        sg = _try_import_safeguards()
        if sg is not None and hasattr(sg, "check_debate_early_stop_with_test_step"):
            fake_ev_ids = [f"EV_R{round_index}_{i}" for i in range(max(0, new_evidence_count))]
            out = sg.check_debate_early_stop_with_test_step(
                round_index,
                fake_ev_ids,
                has_unresolved_dispute=dispute_open,
                test_step_completed=has_discriminating_test,
                max_rounds=max_rounds,
            )
            if isinstance(out, dict):
                return bool(out.get("stop_argument")), bool(out.get("run_discriminating_test_step"))
        if new_evidence_count == 0 and round_index >= 2:
            return True, bool(dispute_open and not has_discriminating_test)
        if round_index >= max_rounds:
            return True, bool(dispute_open and not has_discriminating_test)
        return False, False

    # =========================================================================
    # PHASE 6: Discovery-Only Minimum Viable Pilots (SURVIVED_PILOT_SCREENING Cap)
    # =========================================================================

    def run_phase_6(
        self,
        state: dict[str, Any],
        config: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        if self._poll_pause_or_control(state):
            return self._outcome(PhaseId.PHASE_6_PILOT, EXIT_OK, state, [], "Paused before Phase 6.")

        self._verify_freeze_gate(state)
        cfg = self._effective_config(config)
        self.workspace.ensure_dirs(
            "05_PILOT_EXPERIMENTS/scripts",
            "05_PILOT_EXPERIMENTS/results",
            "05_PILOT_EXPERIMENTS/figures",
        )
        state["current_phase"] = PhaseId.PHASE_6_PILOT.value
        state["project_status"] = ProjectStatus.PILOT_TESTING.value
        artifacts: list[str] = []

        limits = BudgetLimits.from_dict(state["resource_usage"]["limits"])
        shortlisted = [
            q
            for q in state.get("candidate_questions", [])
            if self._is_question_shortlisted(q) and q.get("verdict") != CandidateVerdict.STOP.value
        ]
        blocked_qids = self._questions_blocked_on_pi(state)
        runner = self._get_pilot_runner()
        # R4-NEW-P1-01: Require strict boolean True (never treat string 'false'/'no'/'0' as authorization!)
        allow_exec = cfg.get("allow_pilot_execution") is True

        plan_lines = ["# Phase 6 Minimum Viable Pilot Test Plan (15-Field Contract — D34/D35)", ""]
        auto_pilot_cap = max(1, int(limits.max_pilot_tests * limits.exploration_freeze_fraction))
        tests_run = 0

        for q in shortlisted:
            qid = q["question_id"]
            if qid in blocked_qids or tests_run >= auto_pilot_cap:
                continue

            unit_name = str(q.get("independent_unit") or "").strip()
            est_text = str(q.get("estimand") or "").strip()
            if not unit_name or unit_name.upper() == "UNKNOWN" or not est_text or est_text.upper() == "UNKNOWN":
                q["pilot_screening_status"] = "SPEC_INCOMPLETE"
                plan_lines.extend(
                    [
                        f"## `{qid}` — Skipped (`SPEC_INCOMPLETE`)",
                        "- Missing explicit `independent_unit` or `estimand` in candidate specification.",
                        "",
                    ]
                )
                continue

            # Claude R5-1: Filter parent lineage to current project_id while numbering globally so test_ids never collide!
            prior_q_tests = self.ledgers.get_family_tests(qid, project_id=state.get("project_id"))
            next_t_num = len(self.ledgers.get_family_tests(qid)) + 1
            test_id = f"TST_{qid}_{next_t_num:02d}"
            parent_tid = str(prior_q_tests[-1].get("test_id")) if prior_q_tests else None

            raw_nc = q.get("negative_control")
            nc_spec: NegativeControlSpec | None = None
            if raw_nc is not None:
                try:
                    cand_nc = NegativeControlSpec.from_any(raw_nc, strict=True)
                    if (
                        cand_nc.target_threat.strip()
                        and cand_nc.unit_of_permutation_or_comparison.strip()
                        and cand_nc.expected_bias_signature.strip()
                    ):
                        nc_spec = cand_nc
                except ValueError:
                    nc_spec = None
            if nc_spec is None or q.get("test_design_incomplete") is True:
                # A-P1-20 & C-P1-16 & C-P1-17: Never invent unstructured negative controls; mark SPEC_INCOMPLETE
                q["pilot_screening_status"] = "SPEC_INCOMPLETE"
                plan_lines.extend(
                    [
                        f"## `{qid}` — Skipped (`SPEC_INCOMPLETE`)",
                        "- Candidate lacks agent-specified structured `negative_control` (target_threat, unit_of_permutation_or_comparison, expected_bias_signature).",
                        "",
                    ]
                )
                continue

            # C-P1-17 & C-P1-20: Require agent-authored prediction_wedge and decision_rule/MVT (never invent coordinator commitments!)
            cur_est_ver = int(q.get("estimand_version", 1))
            raw_wedge = str(q.get("prediction_wedge") or "").strip()
            raw_agent_rule = str(q.get("phase5_decision_rule") or q.get("mvt_and_negative_control") or "").strip()
            if not raw_wedge or not raw_agent_rule:
                q["pilot_screening_status"] = "SPEC_INCOMPLETE"
                plan_lines.extend(
                    [
                        f"## `{qid}` — Skipped (`SPEC_INCOMPLETE`)",
                        "- Candidate lacks agent-authored `prediction_wedge` or `decision_rule` / `minimum_viable_test` commitment (C-P1-17).",
                        "",
                    ]
                )
                continue

            q_hyps_ver = [
                h
                for h in state.get("active_hypotheses", [])
                if h.get("question_id") == qid and int(h.get("estimand_version", 1)) == cur_est_ver
            ]
            competing_stmts = [str(h["statement"]).strip() for h in q_hyps_ver if str(h.get("statement") or "").strip()]
            if not competing_stmts:
                q["pilot_screening_status"] = "SPEC_INCOMPLETE"
                plan_lines.extend(
                    [
                        f"## `{qid}` — Skipped (`SPEC_INCOMPLETE`)",
                        f"- Candidate lacks version-matched competing hypotheses for estimand_version={cur_est_ver} (C-P1-20).",
                        "",
                    ]
                )
                continue

            hyp_text = str(q.get("mechanism_summary") or q.get("question_text") or est_text).strip()
            h0_stmt_obs = next(
                (str(h["statement"]).strip() for h in q_hyps_ver if str(h.get("kind") or "").startswith("H0")),
                competing_stmts[0],
            )
            exp_obs_map: dict[str, str] = {
                "H0": f"Null/baseline ({h0_stmt_obs}): {nc_spec.expected_bias_signature}",
                "H1_focal": raw_wedge,
            }

            est_id_val = q.get("estimand_id") or f"EST_{qid}"
            raw_stop_cond = str(q.get("stop_condition") or "").strip()
            raw_mde_val = str(q.get("null_value_mde") or "").strip()
            if raw_stop_cond:
                eff_stop_cond = raw_stop_cond
            elif raw_mde_val:
                eff_stop_cond = (
                    f"Stop or classify as informative null under MDE bound ({raw_mde_val}), "
                    f"or refute if {nc_spec.unit_of_permutation_or_comparison} negative control reproduces focal wedge"
                )
            else:
                eff_stop_cond = (
                    f"Refute if {nc_spec.unit_of_permutation_or_comparison} negative control reproduces focal wedge"
                )
            spec = PilotTestSpec(
                test_id=test_id,
                question_id=qid,
                hypothesis=hyp_text,
                competing_explanations=competing_stmts,
                expected_observations=exp_obs_map,
                primary_metric=str(q.get("primary_metric") or f"Natural-unit contrast on {est_id_val}"),
                data_requirements=["discovery_partition_tables"],
                negative_control=nc_spec,
                validation_design=f"Discovery-only screening holding out locked validation units ({unit_name})",
                resource_cost="<=60s CPU pure stdlib Python",
                stop_condition=eff_stop_cond,
                parent_test_id=parent_tid,
                partition="discovery",
                estimand_version=cur_est_ver,
                decision_rule=raw_agent_rule,
            )

            spec_ok, spec_errs = self._validate_pilot_spec_15(spec, study_independent_unit=unit_name)
            if not spec_ok:
                q["pilot_screening_status"] = "INVALID_PILOT_SPEC"
                plan_lines.extend(
                    [
                        f"## `{test_id}` (`{qid}`) — Rejected (`INVALID_PILOT_SPEC`)",
                        f"- Validation errors: {spec_errs}",
                        "",
                    ]
                )
                continue

            has_explicit_col_claim = bool(
                str(q.get("driver_col") or "").strip()
                or str(q.get("response_col") or "").strip()
                or str(q.get("target_level") or "").strip()
            )
            pilot_binding = self._resolve_discovery_pilot_binding(q, unit_name)
            # C-P0-12: Hold contradictory explicit bindings or unresolved executable bindings BEFORE invoking runner.run_pilot!
            if not pilot_binding and (has_explicit_col_claim or allow_exec):
                q["pilot_screening_status"] = "INVALID_PILOT_SPEC" if has_explicit_col_claim else "AMBIGUOUS_PILOT_BINDING"
                plan_lines.extend(
                    [
                        f"## `{test_id}` (`{qid}`) — Held (`{q['pilot_screening_status']}`)",
                        "- Declared estimand and table/driver/response/analysis-level binding could not be uniquely & consistently verified (C-P0-12).",
                        "",
                    ]
                )
                continue
            p6_dag_tid = f"P6_{test_id}"
            self.scheduler.add_node(
                DAGNode(
                    task_id=p6_dag_tid,
                    phase=PhaseId.PHASE_6_PILOT.value,
                    task_type="DISCOVERY_PILOT",
                    question_id=qid,
                )
            )
            self.scheduler.mark_running(p6_dag_tid, state=state)
            try:
                if runner is not None:
                    outcome_label = self._invoke_pilot_runner(
                        runner,
                        spec,
                        state,
                        allow_exec,
                        limits.pilot_timeout_s,
                        study_independent_unit=unit_name,
                        pilot_binding=pilot_binding,
                    )
                else:
                    outcome_label = self._fallback_record_pilot(spec, state)
                self.scheduler.mark_completed(p6_dag_tid, state=state)
            except StateInvariantError:
                self.scheduler.mark_failed(p6_dag_tid, "STATE_INVARIANT_ERROR", state=state)
                raise
            except (ValueError, OrchestrationError) as exc:
                # R3-2: Record rejected pilot specification cleanly rather than crashing Phase 6
                self.scheduler.mark_failed(p6_dag_tid, f"INVALID_PILOT_SPEC: {exc}", state=state)
                q["pilot_screening_status"] = "INVALID_PILOT_SPEC"
                plan_lines.extend(
                    [
                        f"## `{test_id}` (`{qid}`) — Rejected (`INVALID_PILOT_SPEC`)",
                        f"- Runner validation error: {exc}",
                        "",
                    ]
                )
                continue
            tests_run += 1

            # D36: Phase 6 max label is strictly SURVIVED_PILOT_SCREENING (never CONFIRMED!)
            if outcome_label in {"CONFIRMED", "CONFIRMED_WITHIN_SCOPE"}:
                outcome_label = "SURVIVED_PILOT_SCREENING"

            q["pilot_screening_status"] = outcome_label
            q["pilot_estimand_version"] = int(q.get("estimand_version", 1))
            spec_full = spec.to_dict()
            was_executed = allow_exec and outcome_label not in {"EMITTED_UNEXECUTED", "PLANNED"}
            has_prior_decomp = any(
                "decomp" in str(pt.get("summary") or pt.get("test_id") or "").lower()
                for pt in prior_q_tests
            )
            decomp_stage_lbl = (
                "COMPLETED_IN_PRIOR_TEST"
                if has_prior_decomp
                else ("TARGET_LEVEL_BOUND_FOR_PILOT" if pilot_binding.get("target_level") else "NOT_SEPARATELY_EXECUTED")
            )
            nc_stage_lbl = "EXECUTED_WITH_PILOT" if was_executed else "SPECIFIED_UNEXECUTED"
            mvt_stage_lbl = "EXECUTED" if was_executed else "PLANNED_UNEXECUTED"
            plan_lines.extend(
                [
                    f"## `{test_id}` (`{qid}`, `estimand_version={spec.estimand_version}`)",
                    f"- **Outcome Label**: `{outcome_label}` | **Bound Columns**: `{pilot_binding}`",
                    f"- **D34 Ordered Stage Prerequisites**: `1_algebraic_closure=CHECKED_IN_PHASE1`, `2_physical_decomposition={decomp_stage_lbl}`, `3_unit_permutation_null={nc_stage_lbl}`, `4_discovery_mvt={mvt_stage_lbl}`",
                    *[f"- **{fk}**: `{fv}`" for fk, fv in spec_full.items()],
                    "",
                ]
            )

        atomic_write_bytes(
            self.workspace.workspace_root / "05_PILOT_EXPERIMENTS" / "TEST_PLAN.md",
            ("\n".join(plan_lines) + "\n").encode("utf-8"),
        )
        artifacts.append("05_PILOT_EXPERIMENTS/TEST_PLAN.md")

        ok, changed = self._verify_raw_untouched_or_block(state, force_rehash=True)
        if not ok:
            return self._outcome(
                PhaseId.PHASE_6_PILOT,
                EXIT_BLOCKED,
                state,
                artifacts,
                f"Blocked: raw data modified during Phase 6 ({changed}).",
            )

        state["next_actions"] = ["Proceed to Phase 7 context-stripped allow-list independent falsification."]
        self._mark_phase_completed(state, PhaseId.PHASE_6_PILOT)
        self.state_store.save(state)
        self.state_store.create_checkpoint(state, "phase6_pilot")
        return self._outcome(
            PhaseId.PHASE_6_PILOT,
            EXIT_OK,
            state,
            artifacts,
            f"Processed {tests_run} discovery-partition pilot specification(s).",
        )

    def _validate_pilot_spec_15(
        self,
        spec: PilotTestSpec,
        *,
        study_independent_unit: str | None = None,
    ) -> tuple[bool, list[str]]:
        sg = _try_import_safeguards()
        if sg is None or not hasattr(sg, "validate_pilot_spec_15"):
            return False, ["Safeguards module validate_pilot_spec_15 is unavailable (fail-closed per C-P1-17)."]
        res = sg.validate_pilot_spec_15(
            spec,
            study_independent_unit=study_independent_unit,
            phase=6,
            decision_f_approved=False,
        )
        if isinstance(res, tuple) and len(res) >= 2:
            return bool(res[0]), list(res[1])
        return False, ["Invalid return payload from validate_pilot_spec_15."]

    def _resolve_discovery_pilot_binding(
        self,
        q: dict[str, Any],
        unit_name: str,
    ) -> dict[str, str]:
        """Resolve explicit discovery column/level bindings when uniquely determined by q + schema (R2-P0-4, C-P0-12)."""
        table_name = str(q.get("table_name") or "").strip()
        driver_col = str(q.get("driver_col") or "").strip()
        response_col = str(q.get("response_col") or "").strip()
        target_level = str(q.get("target_level") or "").strip()

        q_prose = " ".join(
            str(q.get(k) or "")
            for k in ("estimand", "question_text", "question", "title", "prediction_wedge", "mvt_and_negative_control")
        ).lower()

        # C-P0-12: Strip subordinate conditioning clauses ('adjusted for within-site...', 'controlling for...') before level inference
        focal_level_text = re.sub(
            r"(?:,\s*|\s+)(?:adjusted|adjusting|controlling|controlled|conditioned|conditioning|accounting|stratified)\s+for\b[^.;]*",
            " ",
            f"{q.get('estimand', '')} {q.get('question_text', '')} {q.get('question', '')}".lower(),
        )
        inferred_within = bool(re.search(r"\bwithin[\s\-]", focal_level_text))
        inferred_between = bool(re.search(r"\b(?:between|across)[\s\-]", focal_level_text))
        if target_level in {"within_unit", "between_unit"}:
            if target_level == "between_unit" and inferred_within and not inferred_between:
                return {}
            if target_level == "within_unit" and inferred_between and not inferred_within:
                return {}
        else:
            if inferred_within and not inferred_between:
                target_level = "within_unit"
            elif inferred_between and not inferred_within:
                target_level = "between_unit"
            else:
                target_level = ""

        disc_dir = self.workspace.workspace_root / "_internal" / "partitions" / "discovery"
        search_root = disc_dir if disc_dir.is_dir() else self.workspace.data_dir
        candidate_tables: list[tuple[str, list[str]]] = []
        u_low = unit_name.strip().lower()
        for fpath in sorted(search_root.rglob("*")):
            if not fpath.is_file() or fpath.suffix.lower() not in {".csv", ".tsv"}:
                continue
            if search_root == self.workspace.data_dir and self.workspace.workspace_root in fpath.parents:
                continue
            delim = "\t" if fpath.suffix.lower() == ".tsv" else ","
            try:
                with fpath.open("r", encoding="utf-8-sig", errors="replace", newline="") as fh:
                    first_row = next(csv.reader(fh, delimiter=delim), [])
            except OSError:
                continue
            headers = [h.strip() for h in first_row if h.strip()]
            if not headers:
                continue
            has_unit = any(
                h.lower() == u_low
                or h.lower() == f"{u_low}_id"
                or h.lower() == f"{u_low}_code"
                or h.lower().rstrip("s") == u_low.rstrip("s")
                for h in headers
            )
            if has_unit:
                candidate_tables.append((fpath.relative_to(search_root).as_posix(), headers))

        if not candidate_tables:
            return {}

        chosen_headers: list[str] = []
        if table_name:
            for t_rel, hdrs in candidate_tables:
                if t_rel == table_name or Path(t_rel).name == table_name:
                    table_name = t_rel
                    chosen_headers = hdrs
                    break
        elif len(candidate_tables) == 1:
            table_name, chosen_headers = candidate_tables[0]
        else:
            named = [
                (t_rel, hdrs)
                for t_rel, hdrs in candidate_tables
                if Path(t_rel).stem.lower() in q_prose
            ]
            if len(named) == 1:
                table_name, chosen_headers = named[0]

        if not table_name or not chosen_headers:
            return {}

        header_by_low = {h.lower(): h for h in chosen_headers}
        id_skip = {
            u_low,
            *_OBSERVATION_ID_BLACKLIST,
            "plot_id",
            "plot_code",
            "site_id",
            "site_code",
            "block_id",
            "block_code",
            "unit_id",
            "unit_code",
            "station_id",
            "station_code",
            "watershed_id",
            "watershed_code",
            "catchment_id",
            "catchment_code",
            "rep",
            "replicate",
            "year",
            "month",
            "day",
            "doy",
            "date",
            "timestamp",
        }
        meas_cols = [
            h
            for h in chosen_headers
            if h.lower() not in id_skip
            and not h.lower().endswith(("_id", "_code"))
            and not h.lower().startswith("id_")
        ]

        unit_suffix_noise = {"degc", "mg", "kg", "ha", "yr", "m2", "cm", "mm", "pct", "val", "num", "umol", "mmol"}
        concept_synonyms: dict[str, tuple[str, ...]] = {
            "tair": ("warming", "temperature", "air temperature", "thermal"),
            "temp": ("warming", "temperature", "thermal"),
            "soil_temp": ("warming", "temperature", "soil temperature"),
            "resp": ("respiration", "efflux", "co2"),
            "no3": ("nitrate", "leaching"),
            "nitrate": ("no3", "leaching"),
            "nh4": ("ammonium",),
            "swc": ("moisture", "drought", "water"),
            "moist": ("moisture", "drought"),
            "biom": ("biomass", "growth", "production"),
            "flux": ("flux", "respiration", "exchange"),
        }
        treatment_forcing_words_re = re.compile(
            r"\b(?:warming|heating|cooling|drought|irrigation|watering|fertiliz\w*|grazing|mowing|"
            r"clipping|thinning|burning|shading|liming|acidification|addition|enrichment|treatment)\b"
        )

        def _strip_clause_tail(seg: str) -> str:
            cleaned = re.sub(
                r"^(?:within|between|across)[\s\-]+[a-z0-9_]+\s+",
                "",
                seg.strip(),
            )
            return re.sub(
                r"(?:,\s*|\s+)(?:within|between|across|among|adjusted|adjusting|controlling|controlled|conditioned)\b.*$",
                " ",
                cleaned,
            ).strip()

        def _col_matches_text(col: str, text_seg: str) -> bool:
            cl = col.lower()
            if re.search(rf"(?<![a-z0-9_]){re.escape(cl)}(?![a-z0-9_])", text_seg):
                return True
            parts = [p for p in re.split(r"[^a-z0-9]+", cl) if len(p) >= 3 and p not in unit_suffix_noise]
            for pt in parts:
                if re.search(rf"\b{re.escape(pt)}\b", text_seg):
                    return True
                for syn in concept_synonyms.get(pt, ()):
                    if syn in text_seg:
                        return True
            for syn in concept_synonyms.get(cl, ()):
                if syn in text_seg:
                    return True
            return False

        def _infer_directional_cols_from_stmt(stmt: str) -> tuple[str, str]:
            if len(meas_cols) < 2 or not stmt.strip():
                return "", ""
            # Pattern 0 (C-P0-12): Wilkinson/R formula or structural equation "<Y> ~ <X>" or "<Y> = f(<X>)" (Y on LHS, X on RHS!)
            m_tilde = re.search(r"([^;,.~=]+?)\s*~\s*([^;,.?]+)", stmt)
            if m_tilde:
                y_seg = _strip_clause_tail(m_tilde.group(1))
                x_seg = _strip_clause_tail(m_tilde.group(2))
                y_hits = [c for c in meas_cols if _col_matches_text(c, y_seg)]
                x_hits = [c for c in meas_cols if _col_matches_text(c, x_seg) and c not in y_hits]
                if len(y_hits) == 1 and len(x_hits) == 1:
                    return x_hits[0], y_hits[0]

            m_eq_fn = re.search(r"([^;,.~=]+?)\s*=\s*(?:f\s*\(|b0\s*\+|beta0\s*\+|alpha\s*\+)([^;,.?]+)", stmt)
            if m_eq_fn:
                y_seg = _strip_clause_tail(m_eq_fn.group(1))
                x_seg = _strip_clause_tail(m_eq_fn.group(2))
                y_hits = [c for c in meas_cols if _col_matches_text(c, y_seg)]
                x_hits = [c for c in meas_cols if _col_matches_text(c, x_seg) and c not in y_hits]
                if len(y_hits) == 1 and len(x_hits) == 1:
                    return x_hits[0], y_hits[0]

            # Pattern 1 (C-P0-12): "<regression|slope|dependence|response|gradient|model|fit> of <Y> on/against/vs <X>" (Y first, X second!)
            m_y_on_x = re.search(
                r"\b(?:regression|slope|gradient|dependence|response|sensitivity|elasticity|model|fit)\s+of\s+(.+?)\s+(?:on|against|versus|vs\.?)\s+([^;,.]+)",
                stmt,
            )
            if m_y_on_x:
                y_seg = _strip_clause_tail(m_y_on_x.group(1))
                x_seg = _strip_clause_tail(m_y_on_x.group(2))
                y_hits = [c for c in meas_cols if _col_matches_text(c, y_seg)]
                x_hits = [c for c in meas_cols if _col_matches_text(c, x_seg) and c not in y_hits]
                if len(y_hits) == 1 and len(x_hits) == 1:
                    return x_hits[0], y_hits[0]

            # Pattern 2 (C-P0-12): "<effect|impact|influence|forcing|control|contribution> of <X> on <Y>" (X first, Y second!)
            m_x_on_y = re.search(
                r"\b(?:effect|impact|influence|forcing|control|role|contribution)s?\s+of\s+(.+?)\s+(?:on|upon|over)\s+([^;,.]+)",
                stmt,
            )
            if m_x_on_y:
                x_seg = _strip_clause_tail(m_x_on_y.group(1))
                y_seg = _strip_clause_tail(m_x_on_y.group(2))
                x_hits = [c for c in meas_cols if _col_matches_text(c, x_seg)]
                y_hits = [c for c in meas_cols if _col_matches_text(c, y_seg) and c not in x_hits]
                if len(x_hits) == 1 and len(y_hits) == 1:
                    return x_hits[0], y_hits[0]

            # Pattern 2b (C-P0-12): "<A> slope [b_...] on/against/vs <B>":
            # In standard regression notation ('respiration slope b_B on temperature'), <A> is Y (response) and <B> is X (driver),
            # EXCEPT when <A> explicitly names a manipulation/forcing ('warming slope b_W on soil respiration' -> X=warming, Y=respiration).
            m_noun_slope = re.search(
                r"\b([^;,.]+?)\s+slope(?:\s+b_[a-z0-9_]+)?\s+(?:on|against|versus|vs\.?)\s+([^;,.?]+)",
                stmt,
            )
            if m_noun_slope:
                seg_a = _strip_clause_tail(m_noun_slope.group(1))
                seg_b = _strip_clause_tail(m_noun_slope.group(2))
                a_hits = [c for c in meas_cols if _col_matches_text(c, seg_a)]
                b_hits = [c for c in meas_cols if _col_matches_text(c, seg_b) and c not in a_hits]
                if len(a_hits) == 1 and len(b_hits) == 1:
                    if treatment_forcing_words_re.search(seg_a) and not treatment_forcing_words_re.search(seg_b):
                        return a_hits[0], b_hits[0]
                    return b_hits[0], a_hits[0]

            # Pattern 3 (C-P0-12): "does/how <X> <directional_verb> <Y>" or "<X> effect/impact on <Y>"
            m_verb = re.search(
                r"\b(?:does|do|whether|how)?\s*([^;,.]+?)\s+"
                r"(?:increase|increases|decrease|decreases|shift|shifts|alter|alters|drive|drives|affect|affects|"
                r"change|changes|reduce|reduces|enhance|enhances|suppress|suppresses|covary\s+with|"
                r"(?:effect|impact|influence)\s+on)\s+([^;,?]+)",
                stmt,
            )
            if m_verb:
                x_seg = _strip_clause_tail(m_verb.group(1))
                y_seg = _strip_clause_tail(m_verb.group(2))
                x_hits = [c for c in meas_cols if _col_matches_text(c, x_seg)]
                y_hits = [c for c in meas_cols if _col_matches_text(c, y_seg) and c not in x_hits]
                if len(x_hits) == 1 and len(y_hits) == 1:
                    return x_hits[0], y_hits[0]
            return "", ""

        est_low = str(q.get("estimand") or "").lower()
        q_low = str(q.get("question_text") or q.get("question") or "").lower()
        est_only_d, est_only_r = _infer_directional_cols_from_stmt(est_low)

        # C-P0-12: Verify explicit bindings against BOTH actual discovery schema headers AND declared estimand direction!
        if driver_col or response_col:
            if not (driver_col and response_col):
                return {}
            d_match = header_by_low.get(driver_col.lower())
            r_match = header_by_low.get(response_col.lower())
            if not d_match or not r_match or d_match == r_match or not target_level:
                return {}
            if est_only_d and est_only_r and (d_match != est_only_d or r_match != est_only_r):
                return {}
            est_and_q_d, est_and_q_r = _infer_directional_cols_from_stmt(f"{est_low} ; {q_low}")
            if est_and_q_d and est_and_q_r and (d_match != est_and_q_d or r_match != est_and_q_r):
                return {}
            mentioned_meas = [c for c in meas_cols if _col_matches_text(c, f"{est_low} {q_low}")]
            if len(mentioned_meas) >= 2 and (d_match not in mentioned_meas or r_match not in mentioned_meas):
                return {}
            return {
                "table_name": table_name,
                "unit_column": unit_name,
                "driver_col": d_match,
                "response_col": r_match,
                "target_level": target_level,
            }

        if len(meas_cols) < 2:
            return {}

        if est_only_d and est_only_r:
            driver_col, response_col = est_only_d, est_only_r
        else:
            driver_col, response_col = _infer_directional_cols_from_stmt(f"{est_low} ; {q_low}")

        # C-P0-12: Fail closed if directional syntax cannot uniquely resolve driver vs response (never guess by word position!)
        if not (table_name and driver_col and response_col and target_level) or driver_col == response_col:
            return {}
        return {
            "table_name": table_name,
            "unit_column": unit_name,
            "driver_col": driver_col,
            "response_col": response_col,
            "target_level": target_level,
        }

    def _invoke_pilot_runner(
        self,
        runner: Any,
        spec: PilotTestSpec,
        state: dict[str, Any],
        allow_exec: bool,
        timeout_s: int,
        *,
        study_independent_unit: str | None = None,
        pilot_binding: dict[str, str] | None = None,
    ) -> str:
        if hasattr(runner, "run_pilot"):
            # N8: Pass the question's actual independent_unit column name, not free-text negative-control description
            spec_arg: PilotTestSpec | dict[str, Any] = spec
            if pilot_binding:
                merged_dict = spec.to_dict()
                for k, v in pilot_binding.items():
                    if v:
                        merged_dict[k] = v
                spec_arg = merged_dict
            res = runner.run_pilot(
                state,
                spec_arg,
                independent_unit=study_independent_unit,
                script_execution_authorized=allow_exec,
                baseline_raw_manifest=self._load_baseline_manifest(),
                timeout_s=timeout_s,
            )
            if isinstance(res, dict):
                return str(res.get("outcome_label") or res.get("status") or "FAILED_NO_OUTCOME")
        return self._fallback_record_pilot(spec, state)

    def _fallback_record_pilot(self, spec: PilotTestSpec, state: dict[str, Any]) -> str:
        """Emit an unexecuted plan only; NEVER fabricate SURVIVED_PILOT_SCREENING (A-P0-10)."""
        script_path = (
            self.workspace.workspace_root
            / "05_PILOT_EXPERIMENTS"
            / "scripts"
            / f"{spec.test_id.lower()}.py"
        )
        script_src = (
            "import json\n"
            f"print(json.dumps({{'test_id': {spec.test_id!r}, 'partition': 'discovery', 'status': 'PLANNED'}}))\n"
        )
        script_sha = atomic_write_bytes(script_path, script_src.encode("utf-8"))
        rev = int(state["execution_disclosure"].get("state_revision", 0))
        self.ledgers.append_look(
            kind="PHASE6_DISCOVERY_PILOT_UNEXECUTED",
            partition="discovery",
            variables=["*"],
            data_lineage_ids=["discovery_partition"],
            question_ids=[spec.question_id],
            task_id=spec.test_id,
            result_visible=False,
            actor="pilot_runner",
            summary=f"Planned pilot {spec.test_id} emitted without execution.",
            state_revision=rev,
        )
        label = "EMITTED_UNEXECUTED"
        self.ledgers.append_test(
            test_id=spec.test_id,
            question_id=spec.question_id,
            partition="discovery",
            status="PLANNED",
            outcome_label=label,
            parent_test_id=spec.parent_test_id,
            estimand_version=spec.estimand_version,
            script_sha256=script_sha,
            plan_revision=rev,
            run_revision=rev,
            decision_result=None,
            spec_snapshot=spec.to_dict(),
            summary=f"Planned discovery screening pilot for {spec.question_id} (unexecuted).",
            project_id=state.get("project_id"),
        )
        return label

    @staticmethod
    def _estimand_spec_digest(q: dict[str, Any]) -> str:
        """Math- and SI-preserving digest of (independent_unit, estimand, prediction_wedge) with SPARK/incomplete-spec identity guard (R3-NEW-P0-01, R6-1)."""
        u_m = _norm_math_spec(q.get("independent_unit", ""))
        e_m = _norm_math_spec(q.get("estimand", ""))
        w_m = _norm_math_spec(q.get("prediction_wedge", ""))
        incomplete_tokens = {"", "-", "unknown", "none", "null", "n/a", "na", "tbd", "not specified"}
        if any(v in incomplete_tokens for v in (u_m, e_m, w_m)):
            t_m = _norm_math_spec(q.get("title", ""))
            qt_m = _norm_math_spec(q.get("question_text") or q.get("question") or "")
            sid_m = ",".join(sorted(str(s) for s in (q.get("source_idea_ids") or []) if s))
            qid_fb = _norm_math_spec(q.get("question_id", ""))
            identity_tail = f"{t_m}||{qt_m}||{sid_m}" if (t_m or qt_m or sid_m) else qid_fb
            return sha256_text(f"incomplete::{u_m}||{e_m}||{w_m}||{identity_tail}")[:24]
        return sha256_text(f"{u_m}||{e_m}||{w_m}")[:24]

    @classmethod
    def _estimand_fatal_fingerprint(
        cls,
        q: dict[str, Any],
        est_ver: int,
        *,
        project_id: str | None = None,
    ) -> str:
        """Bind durable fatal findings to project, question, estimand, prediction_wedge, math operators, & version (R3-NEW-P0-01)."""
        pid_s = str(project_id or q.get("project_id") or "").strip()
        qid_s = str(q.get("question_id") or "").strip()
        spec_d = cls._estimand_spec_digest(q)
        return f"{pid_s}::{qid_s}::v{int(est_ver)}::{spec_d}"

    @classmethod
    def _estimand_lineage_fatal_key(
        cls,
        q: dict[str, Any],
        est_ver: int,
        *,
        project_id: str | None = None,
    ) -> str:
        """Exact specification lineage key used across Phase 3 reconsolidation renumbering (NEW-P0-01, R3-NEW-P0-01)."""
        pid_s = str(project_id or q.get("project_id") or "").strip()
        spec_d = cls._estimand_spec_digest(q)
        return f"{pid_s}::spec::v{int(est_ver)}::{spec_d}"

    def _load_journal_proven_fatals(
        self,
        *,
        project_id: str | None,
    ) -> dict[str, dict[str, dict[str, Any]]]:
        """Load durable PROVEN_FATAL_CHECK records from journal.jsonl keyed by question + exact spec fingerprint (NEW-P0-01, R3-NEW-P0-01)."""
        by_fp: dict[str, dict[str, dict[str, Any]]] = {}
        cur_pid = str(project_id or "").strip()
        for jrn in self.ledgers.read_all("journal"):
            if jrn.get("event_type") != "PROVEN_FATAL_CHECK":
                continue
            pld = jrn.get("payload")
            if not isinstance(pld, dict):
                continue
            rec_pid = str(pld.get("project_id") or "").strip()
            if cur_pid and rec_pid and rec_pid != cur_pid:
                continue
            fp_k = str(pld.get("estimand_fingerprint") or "").strip()
            lin_k = str(pld.get("lineage_spec_key") or "").strip()
            chk_k = str(pld.get("check_key") or "").strip()
            chk_rec = pld.get("check_record")
            if fp_k and chk_k and isinstance(chk_rec, dict):
                by_fp.setdefault(fp_k, {})[chk_k] = dict(chk_rec)
                if lin_k:
                    by_fp.setdefault(lin_k, {})[chk_k] = dict(chk_rec)
        return by_fp

    def _rehydrate_durable_question_history(
        self,
        state: dict[str, Any],
        new_questions: list[dict[str, Any]],
        *,
        prev_questions: list[dict[str, Any]] | None = None,
        prev_hypotheses: list[dict[str, Any]] | None = None,
    ) -> None:
        """Preserve revised estimand_version/definition, adopted v2+ hypotheses, and exact-spec proven_fatal_checks across Phase 3 reconsolidation (NEW-P0-01, R3-NEW-P0-01, R6-2)."""
        cur_pid = str(state.get("project_id") or "").strip() or None
        prev_qs = prev_questions if prev_questions is not None else [q for q in state.get("candidate_questions", []) if isinstance(q, dict)]
        prev_hyps = prev_hypotheses if prev_hypotheses is not None else []
        est_defs = self.ledgers.get_latest_estimand_definitions(project_id=cur_pid)
        journal_fatals = self._load_journal_proven_fatals(project_id=cur_pid)
        directly_reconciled_j_qids = {
            str(q.get("question_id"))
            for q in new_questions
            if str(q.get("question_id")) in est_defs
            and int(q.get("estimand_version", 1)) == int(est_defs[str(q.get("question_id"))].get("estimand_version", 1))
        }
        active_hyps_list = state.setdefault("active_hypotheses", [])

        for nq in new_questions:
            nq_qid = str(nq.get("question_id") or "")
            matched_j_qid: str | None = nq_qid if nq_qid in est_defs and int(nq.get("estimand_version", 1)) > 1 else None
            # 1. If question was renumbered during reconsolidation after an estimand bump, match unique (initial_estimand, unit, prediction_wedge) from journal (R6-2)
            nq_est_math = _norm_math_spec(nq.get("estimand", ""))
            nq_unit_math = _norm_math_spec(nq.get("independent_unit", ""))
            nq_wedge_math = _norm_math_spec(nq.get("prediction_wedge", ""))
            if int(nq.get("estimand_version", 1)) == 1 and nq_est_math:
                cand_j_matches: list[tuple[str, dict[str, Any]]] = []
                for j_qid, j_def in est_defs.items():
                    if j_qid in directly_reconciled_j_qids and j_qid != nq_qid:
                        continue
                    init_est_m = _norm_math_spec(j_def.get("initial_estimand") or "")
                    j_unit_m = _norm_math_spec(j_def.get("independent_unit") or "")
                    j_wedge_m = _norm_math_spec(j_def.get("prediction_wedge") or "")
                    j_ver = int(j_def.get("estimand_version", 1))
                    if (
                        j_ver > 1
                        and init_est_m
                        and init_est_m == nq_est_math
                        and (not j_unit_m or j_unit_m == nq_unit_math)
                        and (not j_wedge_m or not nq_wedge_math or j_wedge_m == nq_wedge_math)
                        and j_def.get("estimand")
                    ):
                        cand_j_matches.append((j_qid, j_def))
                if len(cand_j_matches) == 1:
                    m_jqid, j_def = cand_j_matches[0]
                    matched_j_qid = m_jqid
                    directly_reconciled_j_qids.add(m_jqid)
                    nq["estimand_version"] = int(j_def["estimand_version"])
                    nq["estimand"] = str(j_def["estimand"])
                    if j_def.get("prediction_wedge"):
                        nq["prediction_wedge"] = str(j_def["prediction_wedge"])

            # 1b. Rehydrate ONLY explicitly adopted hypotheses for revised estimand_version > 1 (R6-2 & C-P1-20)
            ev_now = int(nq.get("estimand_version", 1))
            if ev_now > 1:
                adopted_pool: list[dict[str, Any]] = []
                if matched_j_qid and matched_j_qid in est_defs:
                    adopted_pool.extend(est_defs[matched_j_qid].get("adopted_hypotheses") or [])
                for ph in prev_hyps:
                    if str(ph.get("question_id") or "") in {nq_qid, matched_j_qid} and int(ph.get("estimand_version") or 0) == ev_now:
                        adopted_pool.append(ph)
                existing_ver_hids = {
                    str(h.get("hypothesis_id"))
                    for h in active_hyps_list
                    if str(h.get("question_id") or "") == nq_qid and int(h.get("estimand_version") or 0) == ev_now
                }
                for idx_ah, ah in enumerate(adopted_pool, start=1):
                    if not isinstance(ah, dict):
                        continue
                    stmt_ah = str(ah.get("statement") or "").strip()
                    if not stmt_ah:
                        continue
                    hid_ah = str(ah.get("hypothesis_id") or f"{nq_qid}_H{idx_ah}_V{ev_now}")
                    if matched_j_qid and matched_j_qid != nq_qid and hid_ah.startswith(f"{matched_j_qid}_"):
                        hid_ah = f"{nq_qid}_{hid_ah[len(matched_j_qid) + 1:]}"
                    if hid_ah not in existing_ver_hids:
                        active_hyps_list.append(
                            {
                                **dict(ah),
                                "hypothesis_id": hid_ah,
                                "question_id": nq_qid,
                                "estimand_version": ev_now,
                            }
                        )
                        existing_ver_hids.add(hid_ah)

            # 2. Rehydrate proven_fatal_checks ONLY when exact (unit, estimand, prediction_wedge) spec digest matches!
            nq_spec_d = self._estimand_spec_digest(nq)
            for pq in prev_qs:
                if self._estimand_spec_digest(pq) == nq_spec_d:
                    prev_pfc = pq.get("proven_fatal_checks")
                    if isinstance(prev_pfc, dict) and prev_pfc:
                        dst_pfc = nq.setdefault("proven_fatal_checks", {})
                        for vk, vmap in prev_pfc.items():
                            if isinstance(vmap, dict):
                                dst_pfc.setdefault(str(vk), {}).update(copy.deepcopy(vmap))
                    break

            fp_now = self._estimand_fatal_fingerprint(nq, ev_now, project_id=cur_pid)
            lin_now = self._estimand_lineage_fatal_key(nq, ev_now, project_id=cur_pid)
            for cand_fp in (lin_now, fp_now):
                if cand_fp in journal_fatals:
                    nq.setdefault("proven_fatal_checks", {}).setdefault(str(ev_now), {}).update(
                        copy.deepcopy(journal_fatals[cand_fp])
                    )

    # =========================================================================
    # PHASE 7: Context-Stripped Allow-List Independent Falsification
    # =========================================================================

    def run_phase_7(
        self,
        state: dict[str, Any],
        config: dict[str, Any] | None = None,
        *,
        question_ids: list[str] | None = None,
    ) -> dict[str, Any]:
        if self._poll_pause_or_control(state):
            return self._outcome(PhaseId.PHASE_7_FALSIFICATION, EXIT_OK, state, [], "Paused before Phase 7.")

        self._verify_freeze_gate(state)
        cfg = self._effective_config(config)
        self.workspace.ensure_dirs("falsification")
        state["current_phase"] = PhaseId.PHASE_7_FALSIFICATION.value
        state["project_status"] = ProjectStatus.FALSIFICATION.value
        artifacts: list[str] = []

        self._refresh_available_agents(state, cfg)
        active_agents = self.registry.get_active_discovery_agents()
        limits = BudgetLimits.from_dict(state["resource_usage"]["limits"])
        facts_brief_full = (self.workspace.workspace_root / "01_DATA_ASSETS" / "FACTS_ONLY_BRIEF.md").read_text(
            encoding="utf-8"
        )
        no_agg_path = self.workspace.workspace_root / "_internal" / "facts_only_brief_no_aggregates.md"
        facts_brief_no_agg = (
            no_agg_path.read_text(encoding="utf-8")
            if no_agg_path.is_file()
            else _strip_numeric_lines_fallback(facts_brief_full)
        )

        blocked_qids = self._questions_blocked_on_pi(state)
        target_set = set(question_ids) if question_ids else None

        targets = [
            q
            for q in state.get("candidate_questions", [])
            if (
                (target_set is not None and q["question_id"] in target_set)
                or (target_set is None and self._is_question_shortlisted(q))
            )
            and q["question_id"] not in blocked_qids
            and q.get("verdict") != CandidateVerdict.STOP.value
        ]

        verif_lines = ["# Independent Falsification Verification Log", ""]

        cur_pid = str(state.get("project_id") or "").strip()
        active_cons_id_p7 = state.get("execution_disclosure", {}).get("active_consolidation_id")
        prov_all = [
            p
            for p in self.ledgers.read_all("provenance")
            if not active_cons_id_p7 or p.get("consolidation_id") == active_cons_id_p7
        ]
        existing_ev_all = [
            ev
            for ev in self.ledgers.read_all("evidence")
            if not cur_pid or not ev.get("project_id") or str(ev.get("project_id")) == cur_pid
        ]
        looks_summary = self.ledgers.compute_epistemic_summary(project_id=cur_pid or None)
        journal_fatals_by_fp = self._load_journal_proven_fatals(project_id=cur_pid or None)
        p7_cache = self._load_turn_cache("phase7_turn_cache.json")
        explicit_reaudit = question_ids is not None

        for q in targets:
            qid = q["question_id"]
            est_ver = int(q.get("estimand_version", 1))
            ver_key = str(est_ver)
            fp_key = self._estimand_fatal_fingerprint(q, est_ver, project_id=cur_pid or None)
            lin_key = self._estimand_lineage_fatal_key(q, est_ver, project_id=cur_pid or None)

            # B10, C-P0-11, NEW-P0-01 & R3-NEW-P0-01: Persist proven FAIL_FATAL checks keyed to exact question + spec digest!
            proven_store = q.setdefault("proven_fatal_checks", {})
            if not isinstance(proven_store, dict):
                proven_store = {}
                q["proven_fatal_checks"] = proven_store
            ver_proven_map: dict[str, dict[str, Any]] = dict(journal_fatals_by_fp.get(lin_key) or {})
            ver_proven_map.update(dict(journal_fatals_by_fp.get(fp_key) or {}))
            ver_proven_map.update(dict(proven_store.get(ver_key) or {}))
            if ver_proven_map:
                proven_store[ver_key] = dict(ver_proven_map)

            def _harvest_proven_fatals(source_checks: dict[str, Any] | None) -> None:
                if not isinstance(source_checks, dict):
                    return
                for ck_name, ck_val in source_checks.items():
                    if (
                        isinstance(ck_val, dict)
                        and ck_val.get("outcome") == FalsificationCheckOutcome.FAIL_FATAL.value
                        and ck_val.get("verified_proof") is True
                    ):
                        c_idx = _check_index_from_key(ck_name)
                        norm_k = f"C{c_idx:02d}" if c_idx is not None else str(ck_name)
                        rec_to_save = {**dict(ck_val), "_source_key": str(ck_name)}
                        is_new_journal = norm_k not in (journal_fatals_by_fp.get(fp_key) or {})
                        ver_proven_map[norm_k] = rec_to_save
                        if is_new_journal:
                            journal_fatals_by_fp.setdefault(fp_key, {})[norm_k] = dict(rec_to_save)
                            journal_fatals_by_fp.setdefault(lin_key, {})[norm_k] = dict(rec_to_save)
                            self.ledgers.append_journal(
                                "PROVEN_FATAL_CHECK",
                                {
                                    "project_id": cur_pid or None,
                                    "question_id": qid,
                                    "estimand_version": est_ver,
                                    "estimand_fingerprint": fp_key,
                                    "lineage_spec_key": lin_key,
                                    "check_key": norm_k,
                                    "check_record": rec_to_save,
                                },
                                state_revision=int(state.get("execution_disclosure", {}).get("state_revision", 0)),
                            )
                if ver_proven_map:
                    proven_store[ver_key] = dict(ver_proven_map)

            if q.get("falsified_estimand_version") in {est_ver, None} and isinstance(q.get("falsification_checks"), dict):
                _harvest_proven_fatals(q.get("falsification_checks"))

            def _overlay_sticky_fatals(target_checks: dict[str, dict[str, Any]]) -> dict[str, dict[str, Any]]:
                if not ver_proven_map:
                    return target_checks
                merged = dict(target_checks)
                key_by_idx: dict[int, str] = {}
                for existing_k in merged:
                    e_idx = _check_index_from_key(existing_k)
                    if e_idx is not None:
                        key_by_idx[e_idx] = existing_k
                for norm_k, fatal_rec in ver_proven_map.items():
                    f_idx = _check_index_from_key(norm_k)
                    clean_rec = {k: v for k, v in fatal_rec.items() if k != "_source_key"}
                    if f_idx is not None and f_idx in key_by_idx:
                        cur_k = key_by_idx[f_idx]
                        src_k = str(fatal_rec.get("_source_key") or "")
                        if src_k and src_k != cur_k and cur_k == PHASE7_CHECK_NAMES_10[f_idx - 1]:
                            del merged[cur_k]
                            merged[src_k] = clean_rec
                            key_by_idx[f_idx] = src_k
                        else:
                            merged[cur_k] = clean_rec
                    else:
                        dst_k = str(fatal_rec.get("_source_key") or norm_k)
                        merged[dst_k] = clean_rec
                return merged

            proposer_rows = [
                p
                for p in prov_all
                if qid in (p.get("mapped_question_ids") or [])
            ]
            proposers = {str(p.get("agent")) for p in proposer_rows if p.get("agent")}
            avail_p7 = state.get("available_agents") or {}
            fp_obj_p7 = state.get("frozen_proposals") or {}
            frozen_c1_props = fp_obj_p7.get("proposals") or {}
            addendum_cycles_p7 = fp_obj_p7.get("addendum_cycles") or []

            def _proposer_fam_p7(ag_n: str, cyc_id: int = 1) -> str:
                if cyc_id > 1:
                    for ac in addendum_cycles_p7:
                        if isinstance(ac, dict) and int(ac.get("cycle_id", 0)) == cyc_id:
                            f_add = (((ac.get("proposals") or {}).get(ag_n) or {}).get("independence_record") or {}).get("family")
                            if f_add in {"gemini", "claude", "codex"}:
                                return str(f_add)
                f_c1 = ((frozen_c1_props.get(ag_n) or {}).get("independence_record") or {}).get("family")
                if f_c1 in {"gemini", "claude", "codex"}:
                    return str(f_c1)
                for ac in addendum_cycles_p7:
                    if isinstance(ac, dict):
                        f_any = (((ac.get("proposals") or {}).get(ag_n) or {}).get("independence_record") or {}).get("family")
                        if f_any in {"gemini", "claude", "codex"}:
                            return str(f_any)
                cand_f = str((avail_p7.get(ag_n) or {}).get("verified_family") or (avail_p7.get(ag_n) or {}).get("family") or "UNVERIFIED")
                return cand_f if cand_f in {"gemini", "claude", "codex"} else "UNVERIFIED"

            def _active_falsifier_fam_p7(ag_n: str) -> str:
                # C-P1-18: Resolve active falsifier family strictly from live probe state (never stale Cycle 1 provider mapping!)
                cand_f = str((avail_p7.get(ag_n) or {}).get("verified_family") or (avail_p7.get(ag_n) or {}).get("family") or "UNVERIFIED")
                return cand_f if cand_f in {"gemini", "claude", "codex"} else "UNVERIFIED"

            proposer_fams = {
                _proposer_fam_p7(str(pr.get("agent")), int(pr.get("cycle_id", 1) or 1))
                for pr in proposer_rows
                if pr.get("agent")
            } - {"UNVERIFIED"}
            active_agents = self.registry.get_active_discovery_agents()
            # C-P1-18: Prefer verified independent families BEFORE unverified families, then same-family non-proposers, then proposers!
            ordered_falsifiers = (
                [
                    a
                    for a in active_agents
                    if a not in proposers and _active_falsifier_fam_p7(a) != "UNVERIFIED" and _active_falsifier_fam_p7(a) not in proposer_fams
                ]
                + [
                    a
                    for a in active_agents
                    if a not in proposers and _active_falsifier_fam_p7(a) == "UNVERIFIED"
                ]
                + [
                    a
                    for a in active_agents
                    if a not in proposers and _active_falsifier_fam_p7(a) != "UNVERIFIED" and _active_falsifier_fam_p7(a) in proposer_fams
                ]
                + [a for a in active_agents if a in proposers]
            )

            tid = f"FALSIFY_{qid}_V{est_ver}"
            raw_cached_entry = p7_cache.get(tid)
            # R3-1 & C-P1-03: Restore cached actual falsifier agent ONLY when raw-log integrity check passes!
            if (
                not explicit_reaudit
                and isinstance(raw_cached_entry, dict)
                and raw_cached_entry.get("output_text")
                and raw_cached_entry.get("agent")
                and self._cached_turn_integrity_ok(raw_cached_entry)
            ):
                falsifier: str | None = str(raw_cached_entry["agent"])
            else:
                falsifier = ordered_falsifiers[0] if ordered_falsifiers else None

            raw_family_tests = self.ledgers.get_family_tests(qid, project_id=cur_pid or None)
            clean_code_map = self._collect_stripped_pilot_code(qid, raw_family_tests)
            q_hyps = [
                h
                for h in state.get("active_hypotheses", [])
                if h.get("question_id") == qid and int(h.get("estimand_version", est_ver)) == est_ver
            ]
            q_for_p7 = dict(q)
            if q.get("identifiability_raw"):
                q_for_p7["identifiability"] = q["identifiability_raw"]

            def _build_p7_for_agent(target_agent: str | None) -> tuple[str, str, str]:
                ag_t = (
                    self._provider_consent_tier(target_agent, cfg)
                    if target_agent is not None
                    else ConsentTier.BRIEF_AND_AGGREGATES.value
                )
                brief_only = ag_t == ConsentTier.BRIEF_ONLY.value
                fam_t = _strip_numeric_aggregates_from_tests(raw_family_tests) if brief_only else raw_family_tests
                facts_t = facts_brief_no_agg if brief_only else facts_brief_full
                built_pkt = self._build_phase7_packet(
                    q_for_p7,
                    facts_t,
                    fam_t,
                    clean_code_map,
                    looks_summary,
                    active_hypotheses=q_hyps,
                )
                return ag_t, built_pkt, sha256_text(built_pkt)

            fals_tier, pkt, pkt_sha = _build_p7_for_agent(falsifier)

            # N7: Reuse pending AWAITING_HOST replication_id even on explicit `falsify --question` so host reply matches!
            if (
                explicit_reaudit
                and isinstance(raw_cached_entry, dict)
                and raw_cached_entry.get("output_text") is None
                and raw_cached_entry.get("packet_sha256") == pkt_sha
            ):
                cached_p7 = raw_cached_entry
            elif explicit_reaudit:
                cached_p7 = None
            else:
                cached_p7 = raw_cached_entry

            rep_id = (
                str(cached_p7["replication_id"])
                if isinstance(cached_p7, dict) and cached_p7.get("replication_id")
                else f"falsify_{qid}_v{est_ver}_{uuid.uuid4().hex[:6]}"
            )
            node = DAGNode(
                task_id=tid,
                phase=PhaseId.PHASE_7_FALSIFICATION.value,
                task_type="INDEPENDENT_FALSIFICATION",
                assigned_agent=falsifier,
                role="INDEPENDENT_FALSIFIER",
                question_id=qid,
                replication_id=rep_id,
                cache_key=make_cache_key(
                    task_type="INDEPENDENT_FALSIFICATION",
                    packet_sha256=pkt_sha,
                    agent=falsifier or "none",
                    model=None,
                    role="INDEPENDENT_FALSIFIER",
                    replication_id=rep_id,
                ),
                is_falsification=True,
            )
            self.scheduler.add_node(node)

            def _clear_unverified_verdict(target_q: dict[str, Any]) -> None:
                # N3 & B10: Reset GO/verdict when falsification is incomplete while preserving sticky proven fatals!
                target_q["falsification_completed"] = False
                target_q["falsified_estimand_version"] = None
                base_unknowns = {
                    cname: {
                        "outcome": FalsificationCheckOutcome.CANNOT_DETERMINE.value,
                        "reason": "Phase 7 independent falsification incomplete or failed.",
                        "verified_proof": False,
                    }
                    for cname in PHASE7_CHECK_NAMES_10
                }
                existing_chks = target_q.get("falsification_checks")
                seed_chks = dict(existing_chks) if isinstance(existing_chks, dict) and len(existing_chks) == 10 else base_unknowns
                target_q["falsification_checks"] = _overlay_sticky_fatals(seed_chks)
                if target_q.get("verdict") != CandidateVerdict.STOP.value:
                    target_q["verdict"] = None
                    target_q["gates_g1_g4"] = {
                        "G1": GateStatus.UNKNOWN.value,
                        "G2": GateStatus.UNKNOWN.value,
                        "G3": GateStatus.UNKNOWN.value,
                        "G4": GateStatus.UNKNOWN.value,
                    }

            if falsifier is None:
                self.scheduler.mark_completed(tid, absent_recorded=True, state=state)
                checks_10 = _overlay_sticky_fatals(
                    {
                        cname: {
                            "outcome": FalsificationCheckOutcome.CANNOT_DETERMINE.value,
                            "reason": "No authorized external agent available for independent falsification.",
                            "verified_proof": False,
                        }
                        for cname in PHASE7_CHECK_NAMES_10
                    }
                )
                _clear_unverified_verdict(q)
                q["falsification_checks"] = checks_10
                continue

            from_cache = False
            raw_p7_out: str | None = None
            if (
                isinstance(cached_p7, dict)
                and cached_p7.get("packet_sha256") == pkt_sha
                and cached_p7.get("output_text")
                and int(cached_p7.get("estimand_version", est_ver)) == est_ver
                and self._cached_turn_integrity_ok(cached_p7)
            ):
                raw_p7_out = str(cached_p7["output_text"])
                from_cache = True
                self.scheduler.mark_completed(tid, state=state)
            else:
                budget_blocked = False
                last_err_detail = "FAILED_UNAVAILABLE"
                for cand_idx, cand_falsifier in enumerate(ordered_falsifiers):
                    if cand_idx > 0 or falsifier != cand_falsifier:
                        falsifier = cand_falsifier
                        fals_tier, pkt, pkt_sha = _build_p7_for_agent(falsifier)
                        node.assigned_agent = falsifier
                        node.cache_key = make_cache_key(
                            task_type="INDEPENDENT_FALSIFICATION",
                            packet_sha256=pkt_sha,
                            agent=falsifier,
                            model=None,
                            role="INDEPENDENT_FALSIFIER",
                            replication_id=rep_id,
                        )
                    can_run, _ = self.scheduler.can_dispatch_task(node, state["resource_usage"], limits)
                    if not can_run:
                        budget_blocked = True
                        break
                    staging = self.workspace.create_external_staging_dir(prefix=f"eco_task_p7_{qid}_")
                    try:
                        task = AgentTask(
                            task_id=tid,
                            agent_name=falsifier,
                            role="INDEPENDENT_FALSIFIER",
                            phase=PhaseId.PHASE_7_FALSIFICATION.value,
                            packet_text=pkt,
                            packet_sha256=pkt_sha,
                            staging_dir=staging,
                            timeout_s=limits.agent_timeout_s,
                            question_id=qid,
                            replication_id=rep_id,
                            metadata={"required_consent_tier": fals_tier},
                        )
                        self.scheduler.mark_running(tid, state=state)
                        res = self._dispatch_agent_task(
                            falsifier,
                            task,
                            state=state,
                            limits=limits,
                            is_falsification=True,
                        )
                    finally:
                        self.workspace.cleanup_staging_dir(staging)

                    if res.status == TaskStatus.AWAITING_HOST.value:
                        p7_cache[tid] = {
                            "agent": falsifier,
                            "estimand_version": est_ver,
                            "packet_sha256": pkt_sha,
                            "replication_id": rep_id,
                            "output_text": None,
                        }
                        self._save_turn_cache("phase7_turn_cache.json", p7_cache)
                        self.scheduler.mark_awaiting_host(tid, state=state)
                        self.state_store.save(state)
                        return self._outcome(
                            PhaseId.PHASE_7_FALSIFICATION,
                            EXIT_HOST_ACTION_REQUIRED,
                            state,
                            artifacts,
                            f"Awaiting host falsification response for {tid}.",
                        )
                    if res.succeeded and res.output_text is not None:
                        raw_p7_out = _scrub_utf8_surrogates(res.output_text)
                        had_raw_surrogate = _contains_unpaired_surrogate(res.output_text)
                        if not had_raw_surrogate:
                            p7_cache[tid] = {
                                "agent": falsifier,
                                "reported_model": res.reported_model,
                                "transport": res.transport,
                                "raw_stdout_path": res.raw_stdout_path,
                                "raw_stdout_sha256": res.raw_stdout_sha256,
                                "output_sha256": sha256_text(raw_p7_out),
                                "estimand_version": est_ver,
                                "packet_sha256": pkt_sha,
                                "replication_id": rep_id,
                                "output_text": raw_p7_out,
                            }
                            self._save_turn_cache("phase7_turn_cache.json", p7_cache)
                        else:
                            # R4-NEW-P0-02: Never cache unpaired-surrogate responses; force audit incomplete below
                            raw_p7_out = res.output_text
                        break
                    last_err_detail = res.error_detail or res.status
                    if res.status in _UNCHARGED_UNAVAILABLE_STATUSES and (cand_idx + 1) < len(ordered_falsifiers):
                        continue
                    break

                if raw_p7_out is None:
                    _clear_unverified_verdict(q)
                    if budget_blocked:
                        self.scheduler.mark_completed(tid, absent_recorded=True, state=state)
                        if not self._is_decision_d_held_by_pi(state.get("project_id")):
                            self._raise_decision_d_budget(state, PhaseId.PHASE_7_FALSIFICATION.value)
                            self.state_store.save(state)
                            return self._outcome(
                                PhaseId.PHASE_7_FALSIFICATION,
                                EXIT_WAITING_FOR_PI,
                                state,
                                artifacts,
                                f"Falsification budget exhausted on {tid}; raised Decision D for PI.",
                            )
                    else:
                        self.scheduler.mark_failed(tid, last_err_detail, state=state)
                    continue

            checks_10, parsed_count = self._parse_and_classify_phase7_checks_with_count(raw_p7_out)
            _harvest_proven_fatals(checks_10)
            checks_10 = _overlay_sticky_fatals(checks_10)

            # C-P1-19: Require all 10 distinct checks before marking falsification_completed = True!
            if parsed_count < len(PHASE7_CHECK_NAMES_10):
                err_code = (
                    "FAILED_UNPARSEABLE_PHASE7_OUTPUT"
                    if parsed_count == 0
                    else f"FAILED_INCOMPLETE_PHASE7_OUTPUT({parsed_count}/10)"
                )
                self.scheduler.mark_failed(tid, err_code, state=state)
                _clear_unverified_verdict(q)
                q["falsification_checks"] = checks_10
                continue

            self.scheduler.mark_completed(tid, state=state)
            verif_lines.append(
                f"- `{qid}` (`v{est_ver}`): audited by `{falsifier}` (`replication_id={rep_id}`, "
                f"non_proposer={falsifier not in proposers}, parsed_checks={parsed_count})."
            )

            q["falsification_completed"] = True
            q["falsified_estimand_version"] = est_ver
            q["falsification_checks"] = checks_10
            if q.get("verdict") != CandidateVerdict.STOP.value:
                q["verdict"] = None

            for cname, cval in checks_10.items():
                if cval["outcome"] == FalsificationCheckOutcome.CONTESTED_FATAL.value:
                    c_idx = _check_index_from_key(cname)
                    short_tag = f"C{c_idx:02d}" if c_idx is not None else cname[:3]
                    dis_id = f"DIS_FALS_{qid}_V{est_ver}_{short_tag}"
                    existing_dis = state.setdefault("unresolved_disagreements", [])
                    existing_dis[:] = [d for d in existing_dis if d.get("disagreement_id") != dis_id]
                    existing_dis.append(
                        {
                            "disagreement_id": dis_id,
                            "question_id": qid,
                            "estimand_version": est_ver,
                            "topic": f"Unverified CONTESTED_FATAL falsification claim on {cname}",
                            "agent_positions": {
                                p: (
                                    "CONTESTED_FATAL_RAISED"
                                    if p == falsifier
                                    else (
                                        "ABSENT"
                                        if state["available_agents"].get(p, {}).get("availability") != "AVAILABLE"
                                        else "PENDING_SECOND_CHECK"
                                    )
                                )
                                for p in ("gemini", "claude", "codex")
                            },
                            "settling_test_id": f"VERIFY_{qid}_{short_tag}",
                            "status": "OPEN",
                        }
                    )

            # A-P0-11 & A-P1-4: LLM text critique is INFERRED & UNTESTED|CONTRADICTED; avoid duplicate ledger append on cached replay
            any_fail = any(c["outcome"] == FalsificationCheckOutcome.FAIL_FATAL.value for c in checks_10.values())
            t_status = "CONTRADICTED" if any_fail else "UNTESTED"
            d_status = "Derived observation"
            e_source = "INFERRED"
            assert d_status in DATA_STATUSES_11 and e_source in EVIDENCE_SOURCES_6 and t_status in TEST_STATUSES_5

            existing_p7_ev = next(
                (
                    ev
                    for ev in reversed(existing_ev_all)
                    if ev.get("claim_id") == f"CLM_{qid}_P7" and int(ev.get("estimand_version", 0)) == est_ver
                ),
                None,
            )
            if from_cache and existing_p7_ev is not None:
                pass
            else:
                self.ledgers.append_evidence(
                    claim_id=f"CLM_{qid}_P7",
                    question_id=qid,
                    estimand_version=est_ver,
                    statement=f"Phase 7 10-point context-stripped falsification audit for {qid}.",
                    data_status=d_status,
                    evidence_source=e_source,
                    test_status=t_status,
                    reproduction_scope="discovery_partition_only",
                    independent_unit_and_n=str(q.get("independent_unit", "")),
                    basis_and_location="06_FALSIFICATION/COUNTEREXAMPLES.md",
                    what_changes_this_status="Holdout or external independent error-source confirmation after Decision F.",
                    state_revision=int(state["execution_disclosure"].get("state_revision", 0)),
                    project_id=cur_pid or None,
                )

        # C-P2-04 & R4-P1-2: Render shared Phase 7 reports scoped to current project_id
        counter_lines = ["# Phase 7 Context-Stripped Independent Falsification Audit (D38/D39)", ""]
        alt_lines = ["# Serious Alternative Explanations & H0 Sufficiency Checks", ""]
        all_ev_now = [
            ev
            for ev in self.ledgers.read_all("evidence")
            if not cur_pid or not ev.get("project_id") or str(ev.get("project_id")) == cur_pid
        ]
        evidence_rows = []
        for q_all in state.get("candidate_questions", []):
            q_all_id = q_all["question_id"]
            q_all_ver = int(q_all.get("estimand_version", 1))
            chks_all = q_all.get("falsification_checks")
            if not isinstance(chks_all, dict) or not chks_all:
                continue
            status_suffix = "" if q_all.get("falsification_completed") else " — INCOMPLETE / UNAUDITED"
            counter_lines.append(f"## `{q_all_id}` (`estimand_version={q_all_ver}`){status_suffix}")
            for cname, cval in chks_all.items():
                if isinstance(cval, dict):
                    counter_lines.append(f"- **{cname}**: `{cval.get('outcome')}` — {cval.get('reason', '')}")
            counter_lines.append("")
            c09_entry = _lookup_phase7_check(chks_all, 9)
            c09_out = c09_entry.get("outcome", "CANNOT_DETERMINE") if isinstance(c09_entry, dict) else "CANNOT_DETERMINE"
            alt_lines.append(f"- `{q_all_id}` H0 / abiotic check (`C09`): `{c09_out}`")

            latest_p7_ev = next(
                (
                    ev
                    for ev in reversed(all_ev_now)
                    if ev.get("claim_id") == f"CLM_{q_all_id}_P7" and int(ev.get("estimand_version", 0)) == q_all_ver
                ),
                None,
            )
            if latest_p7_ev is not None:
                evidence_rows.append(
                    {
                        "evidence_id": str(latest_p7_ev.get("record_id") or latest_p7_ev.get("claim_id")),
                        "claim_id": f"CLM_{q_all_id}_P7",
                        "question_id": q_all_id,
                        "estimand_version": q_all_ver,
                        "data_status": str(latest_p7_ev.get("data_status") or "Derived observation"),
                        "evidence_source": str(latest_p7_ev.get("evidence_source") or "INFERRED"),
                        "test_status": str(latest_p7_ev.get("test_status") or "UNTESTED"),
                        "reproduction_scope": str(latest_p7_ev.get("reproduction_scope") or "discovery_partition_only"),
                    }
                )

        base_f = self.workspace.workspace_root / "06_FALSIFICATION"
        atomic_write_bytes(
            base_f / "COUNTEREXAMPLES.md",
            _scrub_utf8_surrogates("\n".join(counter_lines) + "\n").encode("utf-8"),
        )
        atomic_write_bytes(
            base_f / "ALTERNATIVE_EXPLANATIONS.md",
            _scrub_utf8_surrogates("\n".join(alt_lines) + "\n").encode("utf-8"),
        )
        atomic_write_bytes(
            base_f / "INDEPENDENT_VERIFICATION.md",
            _scrub_utf8_surrogates("\n".join(verif_lines) + "\n").encode("utf-8"),
        )
        self.state_store.write_csv_view(
            "06_FALSIFICATION/EVIDENCE_MATRIX.csv",
            [
                "evidence_id",
                "claim_id",
                "question_id",
                "estimand_version",
                "data_status",
                "evidence_source",
                "test_status",
                "reproduction_scope",
            ],
            evidence_rows,
            state=state,
        )
        artifacts.extend(
            [
                "06_FALSIFICATION/COUNTEREXAMPLES.md",
                "06_FALSIFICATION/ALTERNATIVE_EXPLANATIONS.md",
                "06_FALSIFICATION/INDEPENDENT_VERIFICATION.md",
                "06_FALSIFICATION/EVIDENCE_MATRIX.csv",
            ]
        )

        state["next_actions"] = ["Proceed to Phase 8 per-question 15-column hard-gate synthesis."]
        self._mark_phase_completed(state, PhaseId.PHASE_7_FALSIFICATION)
        self.state_store.save(state)
        self.state_store.create_checkpoint(state, "phase7_falsification")
        return self._outcome(
            PhaseId.PHASE_7_FALSIFICATION,
            EXIT_OK,
            state,
            artifacts,
            f"Completed Phase 7 falsification audit for {len(targets)} unblocked question(s).",
        )

    def _collect_stripped_pilot_code(
        self,
        qid: str,
        family_tests: list[dict[str, Any]] | None = None,
    ) -> dict[str, str]:
        """Collect comment-stripped pilot scripts for qid, verifying registered script_sha256 digests (C-P1-18)."""
        scripts_dir = self.workspace.workspace_root / "05_PILOT_EXPERIMENTS" / "scripts"
        if not scripts_dir.is_dir():
            return {}

        expected_sha_by_name: dict[str, str] = {}
        candidate_files: dict[str, Path] = {}
        for trec in family_tests or []:
            if not isinstance(trec, dict):
                continue
            tid = str(trec.get("test_id") or "").strip()
            exp_sha = str(trec.get("script_sha256") or "").strip()
            rel_s = str(trec.get("script_relpath") or "").strip()
            cand_p: Path | None = None
            if rel_s:
                p_rel = (self.workspace.workspace_root / rel_s).resolve()
                if p_rel.is_file() and scripts_dir.resolve() in p_rel.parents:
                    cand_p = p_rel
            if cand_p is None and tid:
                p_tid = scripts_dir / f"{tid.lower()}.py"
                if p_tid.is_file():
                    cand_p = p_tid
            if cand_p is not None:
                candidate_files[cand_p.name] = cand_p
                if exp_sha:
                    expected_sha_by_name[cand_p.name] = exp_sha

        # C-P1-18: Include unregistered globbed scripts ONLY when no family_tests registry exists at all;
        # when family_tests are registered, strictly require verified script_sha256!
        if family_tests is None:
            for py in sorted(scripts_dir.glob("*.py")):
                if qid.lower() in py.name.lower() and py.name not in candidate_files:
                    candidate_files[py.name] = py

        out: dict[str, str] = {}
        for fname, py_path in sorted(candidate_files.items()):
            raw_bytes = py_path.read_bytes()
            exp_sha = expected_sha_by_name.get(fname)
            if family_tests is not None and not exp_sha:
                out[fname] = "# SCRIPT_UNREGISTERED_SHA256_WITHHELD"
                continue
            if exp_sha:
                actual_sha = sha256_bytes(raw_bytes)
                if actual_sha != exp_sha:
                    out[fname] = (
                        f"# SCRIPT_SHA256_MISMATCH_WITHHELD: expected={exp_sha}, actual={actual_sha}"
                    )
                    continue
            raw_txt = raw_bytes.decode("utf-8", errors="replace")
            out[fname] = strip_code_comments_and_docstrings(raw_txt)
        return out

    def _build_phase7_packet(
        self,
        q_record: dict[str, Any],
        facts_brief: str,
        tests_in_family: list[dict[str, Any]],
        clean_code_map: dict[str, str],
        looks_summary: dict[str, Any],
        *,
        active_hypotheses: list[dict[str, Any]] | None = None,
    ) -> str:
        packets_mod = _try_import_packets()
        if packets_mod is not None and hasattr(packets_mod, "build_phase7_allowlist_packet"):
            built = packets_mod.build_phase7_allowlist_packet(
                q_record,
                facts_brief,
                tests_in_family,
                clean_code_map,
                looks_summary,
                active_hypotheses=active_hypotheses or (),
            )
            if isinstance(built, str) and built.strip():
                return built

        allow_q = {
            "question_id": q_record["question_id"],
            "independent_unit": q_record.get("independent_unit", ""),
            "estimand_id": q_record.get("estimand_id") or f"EST_{q_record['question_id']}",
            "estimand": q_record.get("estimand", ""),
            "estimand_version": q_record.get("estimand_version", 1),
            "mechanism_summary": q_record.get("mechanism_summary", ""),
            "prediction_wedge": q_record.get("prediction_wedge", ""),
            "identifiability": q_record.get("identifiability", "UNKNOWN"),
            "hypotheses": active_hypotheses or [],
        }
        return (
            "# Phase 7 Allow-List Context-Stripped Falsification Packet (D38)\n\n"
            "Evaluate all 10 mandatory falsification checks (`C01`..`C10`). Return JSON mapping each check to "
            "`{outcome: PASS|FAIL_FATAL|CONTESTED_FATAL|MINOR_LIMITATION|CANNOT_DETERMINE|NOT_APPLICABLE, "
            "reason: str, reproducible_evidence: str|null}`.\n\n"
            f"## Fixed-Field Hypothesis & Estimand\n```json\n{json.dumps(allow_q, ensure_ascii=False, indent=2)}\n```\n\n"
            f"## All Family Pilot Runs (Including Nulls/Variants)\n```json\n{json.dumps(tests_in_family, ensure_ascii=False, indent=2)}\n```\n\n"
            f"## Typed Epistemic Looks Taken\n```json\n{json.dumps(looks_summary, ensure_ascii=False, indent=2)}\n```\n\n"
            f"## Comment-Stripped Pilot Scripts\n```json\n{json.dumps(clean_code_map, ensure_ascii=False, indent=2)}\n```\n\n"
            f"## Structured Data Facts\n{facts_brief}\n"
        )

    def _parse_and_classify_phase7_checks(self, raw_output: str) -> dict[str, dict[str, Any]]:
        results, _ = self._parse_and_classify_phase7_checks_with_count(raw_output)
        return results

    def _parse_and_classify_phase7_checks_with_count(
        self,
        raw_output: str,
    ) -> tuple[dict[str, dict[str, Any]], int]:
        """Parse Phase 7 structured JSON or numbered C01..C10 lines fail-closed, catching duplicate JSON keys (NEW-P0-02, C-P0-09, C-P1-19)."""

        def _preserve_dup_keys_hook(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
            out_d: dict[str, Any] = {}
            dup_counter = 0
            for k, v in pairs:
                if k in out_d:
                    dup_counter += 1
                    out_d[f"{k}__dup_{dup_counter}"] = v
                else:
                    out_d[k] = v
            return out_d

        had_malformed_or_extra_check = _contains_unpaired_surrogate(raw_output)
        had_duplicate_checks_container = False

        payloads_to_inspect: list[Any] = []
        decoder = json.JSONDecoder(object_pairs_hook=_preserve_dup_keys_hook)
        for fmatch in re.finditer(r"```[A-Za-z0-9_-]*\s*(.*?)\s*```", raw_output, re.DOTALL):
            snippet = fmatch.group(1).strip()
            if not snippet or snippet[0] not in "{[":
                continue
            pos_s = 0
            while pos_s < len(snippet):
                m_sub = re.search(r"[\{\[]", snippet[pos_s:])
                if not m_sub:
                    break
                abs_s = pos_s + m_sub.start()
                try:
                    cand, end_rel = decoder.raw_decode(snippet[abs_s:])
                    if _contains_unpaired_surrogate(cand):
                        had_malformed_or_extra_check = True
                        cand = _scrub_surrogates_obj(cand)
                    if isinstance(cand, (dict, list)):
                        payloads_to_inspect.append(cand)
                    pos_s = abs_s + max(1, end_rel)
                except (json.JSONDecodeError, RecursionError, ValueError) as exc_p7f:
                    if not isinstance(exc_p7f, json.JSONDecodeError):
                        had_malformed_or_extra_check = True
                        break
                    pos_s = abs_s + 1

        if not payloads_to_inspect:
            pos_r = 0
            while pos_r < len(raw_output):
                bmatch = re.search(r"[\{\[]", raw_output[pos_r:])
                if not bmatch:
                    break
                abs_r = pos_r + bmatch.start()
                try:
                    cand, end_rel_r = decoder.raw_decode(raw_output[abs_r:])
                    is_audit_payload = (
                        isinstance(cand, dict)
                        and (
                            any(re.fullmatch(r"checks(?:__dup_\d+)?", str(k)) for k in cand)
                            or any(_check_index_from_key(re.sub(r"__dup_\d+$", "", str(k).strip())) is not None for k in cand)
                        )
                    ) or (isinstance(cand, list) and bool(cand) and isinstance(cand[0], dict))
                    if is_audit_payload:
                        if _contains_unpaired_surrogate(cand):
                            had_malformed_or_extra_check = True
                            cand = _scrub_surrogates_obj(cand)
                        payloads_to_inspect.append(cand)
                        pos_r = abs_r + max(1, end_rel_r)
                        continue
                except (json.JSONDecodeError, RecursionError, ValueError) as exc_p7r:
                    if not isinstance(exc_p7r, json.JSONDecodeError):
                        had_malformed_or_extra_check = True
                        break
                pos_r = abs_r + 1

        if len(payloads_to_inspect) > 1:
            # R4-NEW-P0-01: Multiple JSON audit blocks in one response fail completion while harvesting all proven fatals!
            had_duplicate_checks_container = True

        entries_by_num: dict[int, list[tuple[str, Any]]] = {}
        check_containers: list[tuple[Any, bool]] = []
        for p_item in payloads_to_inspect:
            if isinstance(p_item, dict):
                dup_chk_keys = [k for k in p_item if re.fullmatch(r"checks(?:__dup_\d+)?", str(k))]
                if dup_chk_keys:
                    if len(dup_chk_keys) > 1:
                        had_duplicate_checks_container = True
                    for dck in dup_chk_keys:
                        check_containers.append((p_item[dck], False))
                    # R4-NEW-P0-01: Also inspect any sibling top-level check keys alongside 'checks'!
                    extra_top_checks: dict[str, Any] = {}
                    benign_wrapper_keys = {
                        "summary",
                        "notes",
                        "overall_summary",
                        "audit_summary",
                        "replication_id",
                        "question_id",
                        "estimand_version",
                    }
                    for tk, tv in p_item.items():
                        if tk in dup_chk_keys:
                            continue
                        tk_base = re.sub(r"__dup_\d+$", "", str(tk).strip())
                        if (
                            _check_index_from_key(tk_base) is not None
                            or re.match(r"^(?:C\d+|check_\d+|[0-9]{1,2})$", tk_base, re.IGNORECASE)
                        ):
                            had_duplicate_checks_container = True
                            extra_top_checks[tk] = tv
                        elif tk_base.lower() not in benign_wrapper_keys:
                            had_malformed_or_extra_check = True
                    if extra_top_checks:
                        check_containers.append((extra_top_checks, False))
                else:
                    check_containers.append((p_item, True))
            elif p_item is not None:
                check_containers.append((p_item, False))

        def _resolve_id_to_cnum(raw_id_str: str) -> int | None:
            c_idx = _check_index_from_key(raw_id_str)
            if c_idx is None and re.fullmatch(r"[0-9]{1,2}", raw_id_str):
                v_i = int(raw_id_str)
                c_idx = v_i if 1 <= v_i <= 10 else None
            return c_idx

        benign_top_dict_keys = {
            "summary",
            "notes",
            "overall_summary",
            "audit_summary",
            "replication_id",
            "question_id",
            "estimand_version",
        }

        for raw_checks, is_top_dict in check_containers:
            if isinstance(raw_checks, list):
                for entry in raw_checks:
                    if not isinstance(entry, dict):
                        had_malformed_or_extra_check = True
                        continue
                    # C-P1-19 & R3-NEW-P0-02: Inspect ALL present check-ID fields and reject disagreements!
                    present_id_vals: list[str] = []
                    bad_id_type = False
                    for id_field in ("check_id", "check_name", "check_number", "id"):
                        if id_field in entry and entry[id_field] is not None:
                            iv = entry[id_field]
                            if isinstance(iv, bool) or not isinstance(iv, (str, int)):
                                bad_id_type = True
                            else:
                                present_id_vals.append(str(iv).strip())
                    if bad_id_type or not present_id_vals:
                        had_malformed_or_extra_check = True
                        continue
                    resolved_ids = [_resolve_id_to_cnum(s) for s in present_id_vals]
                    if any(r is None for r in resolved_ids) or len({r for r in resolved_ids if r is not None}) != 1:
                        had_malformed_or_extra_check = True
                        for r_cand in {r for r in resolved_ids if r is not None}:
                            entries_by_num.setdefault(r_cand, []).append((PHASE7_CHECK_NAMES_10[r_cand - 1], entry))
                        continue
                    cnum = resolved_ids[0]
                    assert cnum is not None
                    raw_cid = present_id_vals[0]
                    cname_key = (
                        raw_cid
                        if re.match(rf"^C0?{cnum}_[A-Za-z0-9_]+$", raw_cid, re.IGNORECASE)
                        else PHASE7_CHECK_NAMES_10[cnum - 1]
                    )
                    entries_by_num.setdefault(cnum, []).append((cname_key, entry))
            elif isinstance(raw_checks, dict):
                for k_raw, val_raw in raw_checks.items():
                    k_str = str(k_raw).strip()
                    if re.search(r"__dup_\d+$", k_str):
                        had_malformed_or_extra_check = True
                    k_base = re.sub(r"__dup_\d+$", "", k_str)
                    cnum = _resolve_id_to_cnum(k_base)
                    if cnum is not None:
                        cname_key = (
                            k_base
                            if (k_base in PHASE7_CHECK_NAMES_10 or re.match(rf"^C0?{cnum}_[A-Za-z0-9_]+$", k_base))
                            else PHASE7_CHECK_NAMES_10[cnum - 1]
                        )
                        entries_by_num.setdefault(cnum, []).append((cname_key, val_raw))
                    elif is_top_dict and k_base.lower() in benign_top_dict_keys and not re.search(r"__dup_\d+$", k_str):
                        continue
                    else:
                        had_malformed_or_extra_check = True

        # Structured numbered plain-text C01..C10 fallback (e.g. '1. C01_...: FAIL_FATAL | Reproducible calculation...')
        if not entries_by_num:
            line_re = re.compile(
                r"^\s*(?:[-*+]|\d+[.)])?\s*\*{0,2}\s*"
                r"(C(?:0?[1-9]|10)(?:_[A-Za-z0-9_]+)?)\s*\*{0,2}\s*[:\-—]\s*\*{0,2}\s*"
                r"(PASS|FAIL_FATAL|CONTESTED_FATAL|MINOR_LIMITATION|CANNOT_DETERMINE|NOT_APPLICABLE)\b"
                r"\s*\*{0,2}(?:\s*\|\s*(.*))?$",
                re.IGNORECASE,
            )
            for raw_ln in raw_output.splitlines():
                m_ln = line_re.match(raw_ln)
                if not m_ln:
                    continue
                raw_ckey = m_ln.group(1).strip()
                raw_out_tok = m_ln.group(2).strip().upper()
                tail_reason = (m_ln.group(3) or "").strip()
                cnum = _check_index_from_key(raw_ckey)
                if cnum is None:
                    continue
                cname_key = (
                    raw_ckey
                    if re.match(rf"^C0?{cnum}_[A-Za-z0-9_]+$", raw_ckey)
                    else PHASE7_CHECK_NAMES_10[cnum - 1]
                )
                f_dict: dict[str, Any] = {"outcome": raw_out_tok, "reason": tail_reason}
                # C-P0-09: Extract reproducible_calculation ONLY when concrete numeric calculation proof is explicitly stated!
                if (
                    re.search(r"\breproducible\s+calculation\b", tail_reason, re.IGNORECASE)
                    and re.search(r"\d", tail_reason)
                    and re.search(r"[=<>+\-*/^%]", tail_reason)
                ):
                    f_dict["reproducible_calculation"] = tail_reason
                elif (
                    re.search(r"\b(?:mathematical|design)\s+contradiction\b", tail_reason, re.IGNORECASE)
                    and len(tail_reason) >= 25
                ):
                    f_dict["mathematical_or_design_contradiction"] = tail_reason
                entries_by_num.setdefault(cnum, []).append((cname_key, f_dict))

        valid_raw_outcome_tokens = {
            *(e.value for e in FalsificationCheckOutcome),
            "FATAL",
            "FAIL",
            "MINOR",
            "UNKNOWN",
            "N/A",
            "NOT APPLICABLE",
            "MINOR LIMITATION",
            "CANNOT DETERMINE",
            "FAIL FATAL",
            "CONTESTED FATAL",
        }

        def _extract_valid_outcome_token(obj: Any) -> str | None:
            if isinstance(obj, str):
                tok = re.sub(r"[\s\-]+", "_", obj.strip().upper())
                return tok if (tok in valid_raw_outcome_tokens or obj.strip().upper() in valid_raw_outcome_tokens) else None
            if isinstance(obj, dict):
                for ok_k in ("outcome", "status", "result", "verdict", "severity"):
                    ov = obj.get(ok_k)
                    if isinstance(ov, str) and ov.strip():
                        tok = re.sub(r"[\s\-]+", "_", ov.strip().upper())
                        if tok in valid_raw_outcome_tokens or ov.strip().upper() in valid_raw_outcome_tokens:
                            return tok
            return None

        def _has_nested_dup_keys(node: Any) -> bool:
            """Iterative duplicate-key scan immune to deeply nested JSON RecursionError (R5-NEW-P0-02)."""
            stack: list[Any] = [node]
            seen_ids: set[int] = set()
            while stack:
                cur = stack.pop()
                if isinstance(cur, dict):
                    cid = id(cur)
                    if cid in seen_ids:
                        continue
                    seen_ids.add(cid)
                    for nk, nv in cur.items():
                        if re.search(r"__dup_\d+$", str(nk)):
                            return True
                        stack.append(nv)
                elif isinstance(cur, list):
                    cid = id(cur)
                    if cid in seen_ids:
                        continue
                    seen_ids.add(cid)
                    stack.extend(cur)
            return False

        def _strip_dup_suffix_dict(d: dict[str, Any]) -> dict[str, Any]:
            return {k: v for k, v in d.items() if not re.search(r"__dup_\d+$", str(k))}

        def _classify_single_clean_dict(finding_obj: dict[str, Any], tok: str) -> tuple[dict[str, Any], bool]:
            if sg is not None and hasattr(sg, "classify_fatal_falsification"):
                norm_finding = sg.classify_fatal_falsification(finding_obj)
                if norm_finding.get("alias_conflict") is True:
                    # Conflicting outcome aliases (e.g. outcome='PASS', status='FAIL_FATAL'):
                    # preserve proven FAIL_FATAL if present, but never count as a clean completed check (C-P1-19)!
                    return (
                        {
                            "outcome": str(norm_finding["outcome"]),
                            "reason": str(finding_obj.get("reason") or "Conflicting outcome aliases in Phase 7 check."),
                            "verified_proof": bool(norm_finding.get("proof_basis")),
                        },
                        False,
                    )
                return (
                    {
                        "outcome": str(norm_finding["outcome"]),
                        "reason": str(finding_obj.get("reason") or ""),
                        "verified_proof": bool(norm_finding.get("proof_basis")),
                    },
                    True,
                )
            final_out = self._classify_fatal_bar(
                str(finding_obj.get("outcome", tok)).upper(),
                False,
                str(finding_obj.get("reason", "")),
            )
            return (
                {
                    "outcome": final_out,
                    "reason": str(finding_obj.get("reason", "")),
                    "verified_proof": False,
                },
                True,
            )

        def _classify_one_entry(raw_ent: Any) -> tuple[dict[str, Any], bool]:
            # NEW-P0-02 & C-P1-19: Reject nested duplicate JSON keys recursively while preserving any proven FAIL_FATAL!
            if isinstance(raw_ent, dict) and _has_nested_dup_keys(raw_ent):
                outcome_like_vals: list[Any] = []
                proof_variants: list[tuple[str, Any]] = []
                for rk, rv in raw_ent.items():
                    base_rk = re.sub(r"__dup_\d+$", "", str(rk)).strip().lower()
                    if base_rk in {"outcome", "status", "result", "verdict", "severity"}:
                        outcome_like_vals.append(rv)
                    elif base_rk in {
                        "reproducible_calculation",
                        "mathematical_or_design_contradiction",
                        "citation",
                        "fulltext_citation",
                        "full_text_citation",
                        "verified_citation",
                    }:
                        proof_variants.append((base_rk, rv))
                base_clean = _strip_dup_suffix_dict(raw_ent)
                for ok_alias in ("outcome", "status", "result", "verdict", "severity"):
                    base_clean.pop(ok_alias, None)
                cand_dicts: list[dict[str, Any]] = []
                for ov in outcome_like_vals or ["CANNOT_DETERMINE"]:
                    d_try = {**base_clean, "outcome": ov}
                    cand_dicts.append(d_try)
                    for pk_b, pv_b in proof_variants:
                        if not (isinstance(pv_b, (dict, list)) and _has_nested_dup_keys(pv_b)):
                            cand_dicts.append({**d_try, pk_b: pv_b})
                for c_try in cand_dicts:
                    c_tok = _extract_valid_outcome_token(c_try)
                    if c_tok is not None:
                        c_res, _ = _classify_single_clean_dict(c_try, c_tok)
                        if c_res["outcome"] == FalsificationCheckOutcome.FAIL_FATAL.value and c_res.get("verified_proof") is True:
                            return c_res, False
                return (
                    {
                        "outcome": FalsificationCheckOutcome.CANNOT_DETERMINE.value,
                        "reason": "Duplicate nested JSON keys detected in Phase 7 check object (NEW-P0-02).",
                        "verified_proof": False,
                    },
                    False,
                )

            tok = _extract_valid_outcome_token(raw_ent)
            if tok is None:
                return (
                    {
                        "outcome": FalsificationCheckOutcome.CANNOT_DETERMINE.value,
                        "reason": "Check entry missing valid outcome token in Phase 7 output.",
                        "verified_proof": False,
                    },
                    False,
                )
            finding_obj = dict(raw_ent) if isinstance(raw_ent, dict) else {"outcome": tok, "reason": str(raw_ent).strip()}
            return _classify_single_clean_dict(finding_obj, tok)

        results: dict[str, dict[str, Any]] = {}
        sg = _try_import_safeguards()
        parsed_count = 0

        for idx, default_cname in enumerate(PHASE7_CHECK_NAMES_10, start=1):
            cand_entries = entries_by_num.get(idx) or []
            if not cand_entries:
                results[default_cname] = {
                    "outcome": FalsificationCheckOutcome.CANNOT_DETERMINE.value,
                    "reason": "Check missing or unparseable in Phase 7 structured output.",
                    "verified_proof": False,
                }
                continue

            # NEW-P0-02 & C-P1-19: Evaluate all duplicate entries for check idx;
            # preserve any proven FAIL_FATAL for durable harvesting, while duplicate keys keep audit incomplete!
            if len(cand_entries) > 1:
                classified_dups = [(_ck, *_classify_one_entry(_ev)) for _ck, _ev in cand_entries]
                proven_fatals_in_dups = [
                    (_ck, _res)
                    for _ck, _res, _valid in classified_dups
                    if _res["outcome"] == FalsificationCheckOutcome.FAIL_FATAL.value and _res.get("verified_proof") is True
                ]
                if proven_fatals_in_dups:
                    win_k, win_res = proven_fatals_in_dups[0]
                    results[win_k] = win_res
                    continue
                results[cand_entries[0][0]] = {
                    "outcome": FalsificationCheckOutcome.CANNOT_DETERMINE.value,
                    "reason": "Duplicate check keys in Phase 7 output (NEW-P0-02).",
                    "verified_proof": False,
                }
                continue

            chosen_key, raw_entry = cand_entries[0]
            classified_res, valid_entry = _classify_one_entry(raw_entry)
            results[chosen_key] = classified_res
            if valid_entry:
                parsed_count += 1

        if had_malformed_or_extra_check or had_duplicate_checks_container:
            parsed_count = min(parsed_count, len(PHASE7_CHECK_NAMES_10) - 1)

        return results, parsed_count

    def _classify_fatal_bar(self, raw_outcome: str, has_proof: bool, reason: str) -> str:
        """D39 & C-P2-05: Fail-closed fallback when safeguards is unavailable (never elevate unverified FAIL_FATAL)."""
        del reason
        valid_outcomes = {e.value for e in FalsificationCheckOutcome}
        norm = str(raw_outcome or "").strip().upper()
        if norm not in valid_outcomes:
            return FalsificationCheckOutcome.CANNOT_DETERMINE.value
        if norm == FalsificationCheckOutcome.FAIL_FATAL.value and not has_proof:
            return FalsificationCheckOutcome.CONTESTED_FATAL.value
        return norm

    # =========================================================================
    # PHASE 8: Per-Question SYNTH_Qxxx 15-Column Hard-Gate Synthesis (D40/D41)
    # =========================================================================

    def run_phase_8(
        self,
        state: dict[str, Any],
        config: dict[str, Any] | None = None,
        *,
        question_ids: list[str] | None = None,
    ) -> dict[str, Any]:
        if self._poll_pause_or_control(state):
            return self._outcome(PhaseId.PHASE_8_SYNTHESIS, EXIT_OK, state, [], "Paused before Phase 8.")

        self._verify_freeze_gate(state)
        self.workspace.ensure_dirs("scientific_discussion")
        state["current_phase"] = PhaseId.PHASE_8_SYNTHESIS.value
        artifacts: list[str] = []

        blocked_qids = self._questions_blocked_on_pi(state)
        target_set = set(question_ids) if question_ids else None
        contested_triples: list[tuple[str, int, str]] = []
        go_qids: list[str] = []
        synthesized_count = 0

        for q in state.get("candidate_questions", []):
            qid = q["question_id"]
            if target_set is not None and qid not in target_set:
                continue

            cur_ev = int(q.get("estimand_version", 1))
            fals_tid = f"FALSIFY_{qid}_V{cur_ev}"
            deps = [fals_tid] if fals_tid in self.scheduler.nodes else []
            synth_tid = f"SYNTH_{qid}"
            if synth_tid not in self.scheduler.nodes:
                self.scheduler.add_node(
                    DAGNode(
                        task_id=synth_tid,
                        phase=PhaseId.PHASE_8_SYNTHESIS.value,
                        task_type="PER_QUESTION_SYNTHESIS",
                        question_id=qid,
                        depends_on=deps,
                    )
                )
            else:
                s_node = self.scheduler.get_node(synth_tid)
                if deps and s_node.depends_on != deps:
                    s_node.depends_on = deps
            self.scheduler.refresh_ready(state=state)

            # D41: Per-question DAG synthesis — blocked Q001 never stalls sibling Q002!
            if qid in blocked_qids:
                dec_id = blocked_qids[qid]
                self.scheduler.block_branch_on_pi(dec_id, [synth_tid], state=state)
                continue

            if q.get("branch_status") == "HOLD: BUDGET":
                q["verdict"] = CandidateVerdict.HOLD.value
                self.scheduler.mark_completed(synth_tid, state=state)
                continue

            synth_node = self.scheduler.get_node(synth_tid)
            prereq_not_succeeded = synth_node.status in {
                TaskStatus.BLOCKED_BY_FAILURE.value,
                TaskStatus.FAILED.value,
            } or any(
                dep_id in self.scheduler.nodes
                and self.scheduler.nodes[dep_id].status != TaskStatus.SUCCEEDED.value
                for dep_id in synth_node.depends_on
            )

            gates, verdict = self._evaluate_question_hard_gates(q, project_id=state.get("project_id"))
            q["gates_g1_g4"] = gates
            # A-P0-12: Do NOT bump estimand_version or clear failed audits until a new estimand is actually proposed!
            q["verdict"] = verdict
            if verdict == CandidateVerdict.GO.value:
                go_qids.append(qid)

            if q.get("falsified_estimand_version") == cur_ev:
                checks = q.get("falsification_checks") or {}
                for ck_k, ck_v in checks.items():
                    if isinstance(ck_v, dict) and ck_v.get("outcome") == FalsificationCheckOutcome.CONTESTED_FATAL.value:
                        c_idx = _check_index_from_key(ck_k)
                        c_tag = f"C{c_idx:02d}" if c_idx is not None else str(ck_k)[:3].upper()
                        contested_triples.append((qid, cur_ev, c_tag))

            diag = self._compute_qualitative_diagnostics_11(q, state)
            q["diagnostics_d05_d15"] = diag
            # C-P1-21 & R4-2: Do NOT mark SYNTH_Qxxx SUCCEEDED when falsification prerequisite did not succeed!
            if prereq_not_succeeded:
                self.scheduler.sync_to_state(state)
            else:
                self.scheduler.mark_completed(synth_tid, state=state)
                synthesized_count += 1

        # C-P2-04: Render shared DECISION_MATRIX_15.csv across ALL evaluated questions in state (including historical PI-blocked ones)
        matrix_15_rows: list[dict[str, Any]] = []
        for q_all in state.get("candidate_questions", []):
            if q_all.get("branch_status") == "HOLD: BUDGET":
                continue
            g_all = q_all.get("gates_g1_g4") or {}
            d_all = q_all.get("diagnostics_d05_d15") or {}
            v_all = q_all.get("verdict")
            if not v_all or not d_all:
                continue
            matrix_15_rows.append(
                {
                    "question_id": q_all["question_id"],
                    "estimand_version": q_all.get("estimand_version", 1),
                    "G1_construct_estimand_validity": g_all.get("G1", GateStatus.UNKNOWN.value),
                    "G2_artifact_turnover_separation": g_all.get("G2", GateStatus.UNKNOWN.value),
                    "G3_identifiability": g_all.get("G3", GateStatus.UNKNOWN.value),
                    "G4_falsification_survival": g_all.get("G4", GateStatus.UNKNOWN.value),
                    **{col: d_all.get(col, "UNKNOWN") for col in DECISION_MATRIX_15_COLUMNS[6:-1]},
                    "verdict": v_all,
                }
            )

        self.state_store.write_csv_view(
            "04_SCIENTIFIC_DISCUSSION/DECISION_MATRIX_15.csv",
            DECISION_MATRIX_15_COLUMNS,
            matrix_15_rows,
            state=state,
        )
        artifacts.append("04_SCIENTIFIC_DISCUSSION/DECISION_MATRIX_15.csv")

        # Refresh CANDIDATE_QUESTION_MATRIX.csv view with updated Phase 8 verdicts
        updated_cand_rows = [
            {
                "question_id": q["question_id"],
                "title": q.get("title") or q["question_id"],
                "question_text": q.get("question_text") or q.get("question") or "",
                "origin": q.get("origin", "POST-DATA"),
                "maturity": q.get("maturity", "QUESTION"),
                "independent_unit": q.get("independent_unit", ""),
                "estimand_id": q.get("estimand_id") or f"EST_{q['question_id']}",
                "estimand_version": q.get("estimand_version", 1),
                "mechanism_summary": q.get("mechanism_summary", ""),
                "prediction_wedge": q.get("prediction_wedge", ""),
                "identifiability": q.get("identifiability", "UNKNOWN"),
                "null_value_mde": q.get("null_value_mde") or q.get("informative_null_value") or "",
                "protected_lanes": "|".join(q.get("protected_lanes", [])),
                "audit_flag": q.get("audit_flag", ""),
                "branch_status": q.get("branch_status") or ("SHORTLISTED" if q.get("shortlisted") else "PENDING"),
                "verdict": q.get("verdict") or "PENDING",
            }
            for q in state.get("candidate_questions", [])
        ]
        self.state_store.write_csv_view(
            "04_SCIENTIFIC_DISCUSSION/CANDIDATE_QUESTION_MATRIX.csv",
            CANDIDATE_MATRIX_COLUMNS,
            updated_cand_rows,
            state=state,
        )

        # A-P1-6 & C-P1-21: Isolate settled AND pending Decision C per structured (question_id, estimand_version, check_tag)!
        settled_dec_c_triples = self._settled_decision_c_triples(state)
        cur_ver_map = {
            str(q.get("question_id")): int(q.get("estimand_version", 1))
            for q in state.get("candidate_questions", [])
            if q.get("question_id")
        }
        pending_dec_c_triples: set[tuple[str, int, str]] = set()
        for d in state.get("pending_pi_decisions", []) or []:
            if (
                isinstance(d, dict)
                and d.get("category") == DecisionCategory.DECISION_C.value
                and d.get("status", "PENDING") == "PENDING"
            ):
                pending_dec_c_triples |= self._extract_decision_c_triples_from_record(d, cur_ver_map, allow_current_default=True)

        unsettled_contested_qids: list[str] = []
        unsettled_check_tags_by_q: dict[str, list[str]] = {}
        for qid, ev_num, c_tag in contested_triples:
            if (
                (qid, ev_num, c_tag) not in settled_dec_c_triples
                and (qid, ev_num, c_tag) not in pending_dec_c_triples
            ):
                if qid not in unsettled_contested_qids:
                    unsettled_contested_qids.append(qid)
                unsettled_check_tags_by_q.setdefault(qid, []).append(c_tag)

        active_pending_ids = [
            d["decision_id"]
            for d in state.get("pending_pi_decisions", [])
            if isinstance(d, dict) and d.get("status", "PENDING") == "PENDING"
        ]
        if unsettled_contested_qids:
            gov = self._get_pi_governance()
            structured_q_tags = {
                q_k: sorted(set(unsettled_check_tags_by_q.get(q_k, [])))
                for q_k in unsettled_contested_qids
            }
            structured_q_vers = {q_k: cur_ver_map.get(q_k, 1) for q_k in unsettled_contested_qids}
            tag_desc = ", ".join(
                f"{q_k}[v{structured_q_vers[q_k]}]({','.join(structured_q_tags[q_k])})"
                for q_k in unsettled_contested_qids
            )
            dec_rec, _ = gov.raise_decision(
                state,
                category=DecisionCategory.DECISION_C,
                summary=f"候选问题 {tag_desc} 存在未经复现实验或全文引文证实的否证争议（CONTESTED_FATAL）。",
                questions_for_pi=[
                    f"针对 {', '.join(unsettled_contested_qids)} 的识别与替代解释争议，是否安排补充核验或维持 HOLD？"
                ],
                options=[
                    {
                        "option_id": "Option_Hold",
                        "label": "维持 HOLD（保守基线）",
                        "description": "保留该问题于 HOLD 状态，不进入正式确认性研究。",
                    },
                    {
                        "option_id": "Option_Verify",
                        "label": "补充定向核验后重审",
                        "description": "补充独立计算或现场记录以裁决该项争议。",
                    },
                ],
                question_ids=unsettled_contested_qids,
                scheduler=self.scheduler,
            )
            for p_d in state.get("pending_pi_decisions", []):
                if isinstance(p_d, dict) and p_d.get("decision_id") == dec_rec.decision_id:
                    p_d["contested_checks_by_question"] = structured_q_tags
                    p_d["estimand_versions_by_question"] = structured_q_vers
            active_pending_ids.append(dec_rec.decision_id)
            artifacts.append("07_PI_DECISIONS/PENDING_DECISIONS.md")

        # A-P1-21, B-P1-08 & C-P1-10: Record existing_study_verdict inside execution_disclosure even in mixed projects
        exec_disc = state.setdefault("execution_disclosure", {})
        active_cons_p8 = exec_disc.get("active_consolidation_id")
        if any(
            p.get("disposition") == "NO_NEW_QUESTION_KEEP"
            and (not active_cons_p8 or p.get("consolidation_id") == active_cons_p8)
            for p in self.ledgers.read_all("provenance")
        ):
            exec_disc["existing_study_evaluated_first"] = True
            exec_disc["existing_study_verdict"] = ExistingStudyVerdict.KEEP.value

        self.scheduler.refresh_ready(state=state)
        runnable_ready = [n for n in self.scheduler.nodes.values() if n.status == TaskStatus.READY.value]
        if active_pending_ids and not state.get("running_tasks") and not runnable_ready:
            state["project_status"] = ProjectStatus.WAITING_FOR_PI.value
            exit_code = EXIT_WAITING_FOR_PI
            state["next_actions"] = [
                "Review 07_PI_DECISIONS/PENDING_DECISIONS.md and reply via 'decide' or 'select'."
            ]
        else:
            state["project_status"] = ProjectStatus.READY_FOR_DECISION.value
            exit_code = EXIT_OK
            if exec_disc.get("existing_study_verdict") == ExistingStudyVerdict.KEEP.value and not state.get("candidate_questions"):
                state["next_actions"] = [
                    "Discovery agents concluded 'No new question needed — KEEP existing design'; proceed with existing study or run 'handoff'."
                ]
            else:
                state["next_actions"] = [
                    "Review Phase 8 synthesis matrix (DECISION_MATRIX_15.csv) and run 'select --questions <QID>' to enter Phase 9."
                ]

        self._mark_phase_completed(state, PhaseId.PHASE_8_SYNTHESIS)
        self.state_store.save(state)
        self.state_store.create_checkpoint(state, "phase8_synthesis")
        return self._outcome(
            PhaseId.PHASE_8_SYNTHESIS,
            exit_code,
            state,
            artifacts,
            f"Synthesized {synthesized_count} unblocked question(s) ({len(go_qids)} GO, {len(blocked_qids)} still waiting on PI).",
        )

    def _extract_decision_c_triples_from_record(
        self,
        dec: dict[str, Any],
        cur_ver_by_q: dict[str, int],
        *,
        latest_rev_state_by_q: dict[str, int] | None = None,
        allow_current_default: bool = False,
    ) -> set[tuple[str, int, str]]:
        """Extract exact per-question (qid, estimand_version, check_tag) associations without cross-product contamination (C-P1-21)."""
        triples: set[tuple[str, int, str]] = set()
        dec_ev = dec.get("estimand_version")
        vers_by_q = dec.get("estimand_versions_by_question") if isinstance(dec.get("estimand_versions_by_question"), dict) else {}
        checks_by_q = dec.get("contested_checks_by_question") if isinstance(dec.get("contested_checks_by_question"), dict) else {}
        dec_srev = int(dec.get("state_revision") or 0)
        summary_txt = str(dec.get("summary") or "")

        # Parse scoped 'Q001[v1](C03)' or 'Q001(C03,C07)' tokens per question (never cross-multiplying across questions!)
        parsed_by_q: dict[str, set[str]] = {}
        parsed_ver_by_q: dict[str, int] = {}
        for q_m, v_m, tags_blob in re.findall(r"\b(Q\d+)(?:\[v(\d+)\])?\s*\(([^)]+)\)", summary_txt):
            q_tags = {f"C{int(cm):02d}" for cm in re.findall(r"\bC(0?[1-9]|10)\b", tags_blob)}
            if q_tags:
                parsed_by_q.setdefault(q_m, set()).update(q_tags)
                if v_m:
                    parsed_ver_by_q[q_m] = int(v_m)

        qids_list = [str(q).strip() for q in (dec.get("question_ids") or []) if str(q).strip()]
        global_tags: set[str] = set()
        if len(qids_list) == 1 and not checks_by_q and not parsed_by_q:
            global_tags = {f"C{int(m):02d}" for m in re.findall(r"\bC(0?[1-9]|10)\b", summary_txt)}
            for ct in dec.get("contested_checks") or []:
                c_i = _check_index_from_key(ct)
                if c_i is not None:
                    global_tags.add(f"C{c_i:02d}")

        for q_str in qids_list:
            q_tags_raw = checks_by_q.get(q_str)
            if isinstance(q_tags_raw, list) and q_tags_raw:
                eff_tags = {
                    f"C{_check_index_from_key(t):02d}"
                    for t in q_tags_raw
                    if _check_index_from_key(t) is not None
                }
            elif q_str in parsed_by_q:
                eff_tags = parsed_by_q[q_str]
            else:
                eff_tags = set(global_tags)
            if not eff_tags:
                continue

            eff_ver: int | None = None
            if q_str in vers_by_q and vers_by_q[q_str] is not None:
                eff_ver = int(vers_by_q[q_str])
            elif q_str in parsed_ver_by_q:
                eff_ver = parsed_ver_by_q[q_str]
            elif dec_ev is not None:
                eff_ver = int(dec_ev)
            elif allow_current_default or (
                latest_rev_state_by_q is not None and dec_srev >= latest_rev_state_by_q.get(q_str, 0)
            ):
                eff_ver = cur_ver_by_q.get(q_str, 1)
            if eff_ver is not None:
                for ct_s in eff_tags:
                    triples.add((q_str, eff_ver, ct_s))
        return triples

    def _settled_decision_c_triples(self, state: dict[str, Any]) -> set[tuple[str, int, str]]:
        cur_pid = str(state.get("project_id") or "").strip()
        latest_rev_state_by_q: dict[str, int] = {}
        for er in self.ledgers.read_all("journal"):
            if er.get("event_type") != "ESTIMAND_VERSION_BUMP":
                continue
            pld = er.get("payload") if isinstance(er.get("payload"), dict) else {}
            er_pid = str(pld.get("project_id") or "").strip()
            if cur_pid and er_pid and er_pid != cur_pid:
                continue
            q_er = str(pld.get("question_id") or "")
            if q_er:
                latest_rev_state_by_q[q_er] = max(
                    latest_rev_state_by_q.get(q_er, 0),
                    int(er.get("state_revision") or 0),
                )
        cur_ver_by_q = {
            str(q.get("question_id")): int(q.get("estimand_version", 1))
            for q in state.get("candidate_questions", [])
            if q.get("question_id")
        }
        settled: set[tuple[str, int, str]] = set()
        for dec in self.ledgers.read_all("decisions"):
            dec_pid = str(dec.get("project_id") or "").strip()
            if cur_pid and dec_pid and dec_pid != cur_pid:
                continue
            if (
                str(dec.get("category", "")) == DecisionCategory.DECISION_C.value
                and str(dec.get("status", "")).upper() in {"SETTLED", "RESOLVED", "RECORDED"}
            ):
                settled |= self._extract_decision_c_triples_from_record(
                    dec,
                    cur_ver_by_q,
                    latest_rev_state_by_q=latest_rev_state_by_q,
                    allow_current_default=False,
                )
        return settled

    def _questions_blocked_on_pi(self, state: dict[str, Any]) -> dict[str, str]:
        cur_ver_by_q = {
            str(q.get("question_id")): int(q.get("estimand_version", 1))
            for q in state.get("candidate_questions", [])
            if isinstance(q, dict) and q.get("question_id")
        }
        blocked_map: dict[str, str] = {}
        for dec in state.get("pending_pi_decisions", []):
            if isinstance(dec, dict) and dec.get("status", "PENDING") == "PENDING":
                did = str(dec.get("decision_id", ""))
                vers_map = (
                    dec.get("estimand_versions_by_question")
                    if isinstance(dec.get("estimand_versions_by_question"), dict)
                    else {}
                )
                scalar_ev = dec.get("estimand_version")
                for qid in dec.get("question_ids", []):
                    if not qid:
                        continue
                    q_s = str(qid)
                    if q_s in vers_map and vers_map[q_s] is not None:
                        if q_s in cur_ver_by_q and int(vers_map[q_s]) != cur_ver_by_q[q_s]:
                            continue
                    elif scalar_ev is not None and q_s in cur_ver_by_q and int(scalar_ev) != cur_ver_by_q[q_s]:
                        continue
                    blocked_map[q_s] = did
        for blk in state.get("blocked_tasks", []):
            if isinstance(blk, dict) and blk.get("reason") == "BLOCKED_ON_PI" and blk.get("question_id"):
                q_b = str(blk["question_id"])
                blk_ev = blk.get("estimand_version")
                if blk_ev is not None and q_b in cur_ver_by_q and int(blk_ev) != cur_ver_by_q[q_b]:
                    continue
                blocked_map[q_b] = str(blk.get("decision_id", ""))
        return blocked_map

    def _evaluate_question_hard_gates(
        self,
        q: dict[str, Any],
        *,
        project_id: str | None = None,
    ) -> tuple[dict[str, str], str]:
        if q.get("estimand_recovery_incomplete") is True:
            return (
                {
                    "G1": GateStatus.UNKNOWN.value,
                    "G2": GateStatus.UNKNOWN.value,
                    "G3": GateStatus.UNKNOWN.value,
                    "G4": GateStatus.UNKNOWN.value,
                },
                CandidateVerdict.HOLD.value,
            )
        cur_ev = int(q.get("estimand_version", 1))
        fals_done = bool(q.get("falsification_completed")) and q.get("falsified_estimand_version") == cur_ev
        raw_checks = q.get("falsification_checks") if isinstance(q.get("falsification_checks"), dict) else {}
        fp_key = self._estimand_fatal_fingerprint(q, cur_ev, project_id=project_id)
        lin_key = self._estimand_lineage_fatal_key(q, cur_ev, project_id=project_id)
        all_j_fatals = self._load_journal_proven_fatals(project_id=project_id)
        journal_fatals = {**(all_j_fatals.get(lin_key) or {}), **(all_j_fatals.get(fp_key) or {})}
        state_proven = (
            (q.get("proven_fatal_checks") or {}).get(str(cur_ev))
            if isinstance(q.get("proven_fatal_checks"), dict)
            else None
        )
        proven_for_ver: dict[str, Any] = {**journal_fatals, **(state_proven if isinstance(state_proven, dict) else {})}
        checks: dict[str, Any] = dict(raw_checks) if (fals_done or proven_for_ver) else {}
        if proven_for_ver:
            for pk, pv in proven_for_ver.items():
                if isinstance(pv, dict) and pv.get("outcome") == FalsificationCheckOutcome.FAIL_FATAL.value:
                    checks[pk] = pv

        # C-P1-22: On Phase 4 novelty STOP, keep unevaluated G1..G4 as UNKNOWN instead of fabricating G1/G4=FAIL
        if q.get("originality_status") == "SOLVED_IN_FULLTEXT" or (
            q.get("verdict") == CandidateVerdict.STOP.value and not fals_done and not proven_for_ver
        ):
            existing_gates = q.get("gates_g1_g4") if isinstance(q.get("gates_g1_g4"), dict) else {}
            return (
                {
                    "G1": str(existing_gates.get("G1") or GateStatus.UNKNOWN.value),
                    "G2": str(existing_gates.get("G2") or GateStatus.UNKNOWN.value),
                    "G3": str(existing_gates.get("G3") or GateStatus.UNKNOWN.value),
                    "G4": str(existing_gates.get("G4") or GateStatus.UNKNOWN.value),
                },
                CandidateVerdict.STOP.value,
            )

        adjudicated_minor = {
            str(x).strip().upper()
            for x in (q.get("adjudicated_minor_limitations") or [])
            if str(x).strip()
        }

        def _check_to_gate(
            check_nums: tuple[int, ...],
            fallback_ok: bool,
            *,
            forbid_not_applicable_nums: tuple[int, ...] = (),
            require_positive_pass: bool = True,
        ) -> str:
            if not checks:
                return GateStatus.UNKNOWN.value
            entries = [_lookup_phase7_check(checks, n) for n in check_nums]
            outcomes = [
                str(ent.get("outcome", "CANNOT_DETERMINE")) if isinstance(ent, dict) else "CANNOT_DETERMINE"
                for ent in entries
            ]
            # B10 / C-P0-11: Proven FAIL_FATAL fails the gate immediately even if an intermediate re-audit timed out!
            if any(o == FalsificationCheckOutcome.FAIL_FATAL.value for o in outcomes):
                return GateStatus.FAIL.value
            if not fals_done:
                return GateStatus.UNKNOWN.value
            if any(
                o in {FalsificationCheckOutcome.CONTESTED_FATAL.value, FalsificationCheckOutcome.CANNOT_DETERMINE.value}
                for o in outcomes
            ):
                return GateStatus.UNKNOWN.value

            # C-P0-10: Forbid NOT_APPLICABLE on universal checks; require >=20-char applicability justification on domain checks;
            # and hold un-adjudicated MINOR_LIMITATION as UNKNOWN so caveats cannot auto-promote to GO!
            positive_count = 0
            for c_num, ent, out_val in zip(check_nums, entries, outcomes):
                if out_val == FalsificationCheckOutcome.PASS.value:
                    positive_count += 1
                elif out_val == FalsificationCheckOutcome.MINOR_LIMITATION.value:
                    is_adj = bool(
                        (isinstance(ent, dict) and ent.get("limitation_adjudicated") is True)
                        or f"C{c_num:02d}" in adjudicated_minor
                        or PHASE7_CHECK_NAMES_10[c_num - 1].upper() in adjudicated_minor
                    )
                    if not is_adj:
                        return GateStatus.UNKNOWN.value
                    positive_count += 1
                elif out_val == FalsificationCheckOutcome.NOT_APPLICABLE.value:
                    if c_num in forbid_not_applicable_nums:
                        return GateStatus.UNKNOWN.value
                    just_txt = (
                        str(ent.get("applicability_justification") or ent.get("reason") or "").strip()
                        if isinstance(ent, dict)
                        else ""
                    )
                    just_low = just_txt.lower()
                    evasive_na = bool(
                        re.search(
                            r"\b(?:not\s+examined|not\s+checked|not\s+evaluated|not\s+tested|unexamined|"
                            r"skipped|did\s+not|have\s+not|haven't|unable|cannot|unknown|deferred|tbd|todo)\b",
                            just_low,
                        )
                    )
                    structural_g2_na_ok = True
                    if c_num == 3 and not (isinstance(ent, dict) and ent.get("applicability_justified") is True):
                        structural_g2_na_ok = bool(
                            re.search(
                                r"\b(?:non[\s\-]?ratio|no\s+ratio|no\s+product|no\s+shared\s+(?:operand|denominator|input|product)|"
                                r"no\s+quotient|no\s+derived\s+index|no\s+algebraic\s+closure|"
                                r"direct\s+(?:raw\s+)?measurement|single\s+measured\s+variable)\b",
                                just_low,
                            )
                        )
                    elif c_num == 6 and not (isinstance(ent, dict) and ent.get("applicability_justified") is True):
                        structural_g2_na_ok = bool(
                            re.search(
                                r"\b(?:non[\s\-]?compositional|no\s+composition|no\s+community|no\s+species(?:\s+turnover)?|"
                                r"no\s+taxonomic|monoculture|abiotic|single[\s\-]species|fixed\s+(?:individual\s+)?cohort)\b",
                                just_low,
                            )
                        )
                    is_just = bool(
                        not evasive_na
                        and structural_g2_na_ok
                        and (
                            (isinstance(ent, dict) and ent.get("applicability_justified") is True)
                            or (len(just_txt) >= 20 and just_low not in {"n/a", "na", "not applicable", "none"})
                        )
                    )
                    if not is_just:
                        return GateStatus.UNKNOWN.value
                else:
                    return GateStatus.UNKNOWN.value

            if require_positive_pass and positive_count == 0:
                return GateStatus.UNKNOWN.value
            return GateStatus.PASS.value if fallback_ok else GateStatus.UNKNOWN.value

        est_clean = str(q.get("estimand", "")).strip()
        unit_clean = str(q.get("independent_unit", "")).strip()
        has_est = bool(
            est_clean
            and est_clean.upper() != "UNKNOWN"
            and unit_clean
            and unit_clean.upper() != "UNKNOWN"
        )
        raw_ident_val = q.get("identifiability_raw") or q.get("identifiability")
        norm_ident = _normalize_identifiability(raw_ident_val)

        g1 = _check_to_gate(
            (1,),
            has_est,
            forbid_not_applicable_nums=(1,),
            require_positive_pass=True,
        )
        # C-P0-10: If BOTH C03 and C06 are NOT_APPLICABLE (zero affirmative PASS checks), require explicit design-level g2_exempt_cleared!
        g2 = _check_to_gate(
            (3, 6),
            True,
            forbid_not_applicable_nums=(),
            require_positive_pass=not (q.get("g2_exempt_cleared") is True),
        )
        g3 = (
            GateStatus.FAIL.value
            if norm_ident == "UNIDENTIFIABLE"
            else _check_to_gate(
                (4, 5),
                norm_ident == "IDENTIFIABLE",
                forbid_not_applicable_nums=(4,),
                require_positive_pass=True,
            )
        )
        has_all_10 = sum(1 for n in range(1, 11) if _lookup_phase7_check(checks, n) is not None) == 10
        g4_fatal_seen = any(
            isinstance(_lookup_phase7_check(checks, n), dict)
            and (_lookup_phase7_check(checks, n) or {}).get("outcome") == FalsificationCheckOutcome.FAIL_FATAL.value
            for n in (2, 7, 8, 9, 10)
        )
        if g4_fatal_seen:
            g4 = GateStatus.FAIL.value
        elif not fals_done or not has_all_10:
            g4 = GateStatus.UNKNOWN.value
        else:
            g4 = _check_to_gate(
                (2, 7, 8, 9, 10),
                True,
                forbid_not_applicable_nums=(8, 9),
                require_positive_pass=True,
            )

        gates = {"G1": g1, "G2": g2, "G3": g3, "G4": g4}

        sg = _try_import_safeguards()
        if sg is not None and hasattr(sg, "evaluate_phase8_hard_gates"):
            res = sg.evaluate_phase8_hard_gates(
                gates,
                phase7_completed_for_estimand=fals_done,
            )
            if isinstance(res, dict) and res.get("recommended_verdict") in {v.value for v in CandidateVerdict}:
                return gates, str(res["recommended_verdict"])

        # D40 / INV-03: ONLY explicit PASS on all four G1..G4 + completed falsification permits GO
        if fals_done and all(gates[k] == GateStatus.PASS.value for k in ("G1", "G2", "G3", "G4")):
            return gates, CandidateVerdict.GO.value
        if any(gates[k] == GateStatus.FAIL.value for k in ("G1", "G2", "G3", "G4")):
            if gates["G3"] == GateStatus.FAIL.value or gates["G4"] == GateStatus.FAIL.value:
                return gates, CandidateVerdict.STOP.value
            return gates, CandidateVerdict.REFRAME.value
        return gates, CandidateVerdict.HOLD.value

    def _compute_qualitative_diagnostics_11(
        self,
        q: dict[str, Any],
        state: dict[str, Any],
    ) -> dict[str, str]:
        """Populate D05..D15 strictly in {LOW, MEDIUM, HIGH, UNKNOWN} backed by (project_id, qid, estimand_version) evidence (C-P1-22, R4-P1-2)."""
        cur_pid = str(state.get("project_id") or "").strip()
        qid = str(q.get("question_id") or "")
        cur_ev = int(q.get("estimand_version", 1))
        supplied_diag = q.get("agent_diagnostics") if isinstance(q.get("agent_diagnostics"), dict) else {}
        valid_ev_ids = {
            str(ev.get("record_id") or ev.get("claim_id"))
            for ev in self.ledgers.read_all("evidence")
            if (ev.get("record_id") or ev.get("claim_id"))
            and (not cur_pid or not ev.get("project_id") or str(ev.get("project_id")) == cur_pid)
            and str(ev.get("question_id") or "") == qid
            and int(ev.get("estimand_version", cur_ev)) == cur_ev
        }
        allowed_ratings = {"LOW", "MEDIUM", "HIGH"}

        def _agent_diag_or_unknown(col_key: str) -> str:
            raw_item = supplied_diag.get(col_key)
            if isinstance(raw_item, dict):
                ev_refs = raw_item.get("evidence_ids") or []
                val = str(raw_item.get("rating") or "").strip().upper()
                if (
                    val in allowed_ratings
                    and isinstance(ev_refs, list)
                    and len(ev_refs) >= 1
                    and all(str(e) in valid_ev_ids for e in ev_refs)
                ):
                    return val
            return "UNKNOWN"

        return {col: _agent_diag_or_unknown(col) for col in DECISION_MATRIX_15_COLUMNS[6:-1]}

    # =========================================================================
    # END-TO-END AUTONOMOUS PIPELINE RUNNER (Phases 0 -> 8)
    # =========================================================================

    def run_autonomous_pipeline(
        self,
        state: dict[str, Any] | None = None,
        config: dict[str, Any] | None = None,
        *,
        project_name: str = "v01",
        mode: str = "Standard",
        pi_notes: str = "",
        stop_after_phase: str | None = None,
    ) -> dict[str, Any]:
        """Advance deterministically from current_phase through Phase 8 or until host/PI/block exit."""
        cfg = self._effective_config(config)
        if state is None:
            out0 = self.run_phase_0(None, cfg, project_name=project_name, mode=mode, pi_notes=pi_notes)
            state = out0["state"]
            if out0["exit_code"] != EXIT_OK or stop_after_phase == PhaseId.PHASE_0_INIT.value:
                return out0
        else:
            if state.get("project_status") == ProjectStatus.BLOCKED.value:
                ok_raw, _ = self._verify_raw_untouched_or_block(state, force_rehash=True)
                if not ok_raw:
                    cur_p = str(state.get("current_phase", PhaseId.PHASE_0_INIT.value))
                    p_enum = PhaseId(cur_p) if cur_p in {e.value for e in PhaseId} else PhaseId.PHASE_0_INIT
                    return self._outcome(p_enum, EXIT_BLOCKED, state, [], "Project remains BLOCKED by raw data tamper.")
            else:
                ok_raw, changed_raw = self._verify_raw_untouched_or_block(state, force_rehash=True)
                if not ok_raw:
                    cur_p = str(state.get("current_phase", PhaseId.PHASE_0_INIT.value))
                    p_enum = PhaseId(cur_p) if cur_p in {e.value for e in PhaseId} else PhaseId.PHASE_0_INIT
                    return self._outcome(
                        p_enum,
                        EXIT_BLOCKED,
                        state,
                        [],
                        f"Blocked: raw data modified or removed ({changed_raw}).",
                    )

        cur = str(state.get("current_phase", PhaseId.PHASE_0_INIT.value))
        if cur == PhaseId.PHASE_9_HANDOFF.value or state.get("project_status") == ProjectStatus.COMPLETED.value:
            p_enum = PhaseId(cur) if cur in {e.value for e in PhaseId} else PhaseId.PHASE_9_HANDOFF
            return self._outcome(p_enum, EXIT_OK, state, [], f"Already at terminal phase {cur}.")

        ordered_runners = [
            (PhaseId.PHASE_0_INIT.value, lambda s: self.run_phase_0(s, cfg, project_name=project_name, mode=mode, pi_notes=pi_notes)),
            (PhaseId.PHASE_1_DATA_AUDIT.value, lambda s: self.run_phase_1(s, cfg)),
            (PhaseId.PHASE_2_INDEPENDENT_DISCOVERY.value, lambda s: self.run_phase_2(s, cfg)),
            (PhaseId.PHASE_3_CONSOLIDATION.value, lambda s: self.run_phase_3(s, cfg)),
            (PhaseId.PHASE_4_LITERATURE.value, lambda s: self.run_phase_4(s, cfg)),
            (PhaseId.PHASE_5_DISCUSSION.value, lambda s: self.run_phase_5(s, cfg)),
            (PhaseId.PHASE_6_PILOT.value, lambda s: self.run_phase_6(s, cfg)),
            (PhaseId.PHASE_7_FALSIFICATION.value, lambda s: self.run_phase_7(s, cfg)),
            (PhaseId.PHASE_8_SYNTHESIS.value, lambda s: self.run_phase_8(s, cfg)),
        ]

        phase_names = [p for p, _ in ordered_runners]
        last_completed = state.get("execution_disclosure", {}).get("last_completed_phase")
        if cur in phase_names:
            cur_idx = phase_names.index(cur)
            if last_completed == cur:
                start_idx = cur_idx + 1
            elif cur == PhaseId.PHASE_0_INIT.value and state.get("data_versions"):
                start_idx = 1
            else:
                start_idx = cur_idx
        else:
            start_idx = 0

        # If Phase 8 already completed previously, check whether newly unblocked shortlisted questions or Continuous cycle k+1 should run
        limits_pre = BudgetLimits.from_dict(state.get("resource_usage", {}).get("limits") or {})
        if start_idx >= len(ordered_runners):
            blocked_now = self._questions_blocked_on_pi(state)
            needs_branch_resume = any(
                q.get("branch_status") == "SHORTLISTED"
                and q.get("question_id") not in blocked_now
                and q.get("verdict") in {None, "PENDING"}
                for q in state.get("candidate_questions", [])
            )
            exec_disc_pre = state.setdefault("execution_disclosure", {})
            has_pending_dec = any(
                isinstance(d, dict) and d.get("status", "PENDING") == "PENDING"
                for d in state.get("pending_pi_decisions", [])
            )
            can_advance_continuous_cycle = (
                limits_pre.mode == "Continuous"
                and not has_pending_dec
                and not exec_disc_pre.get("continuous_stopped_no_gain")
                and int(exec_disc_pre.get("continuous_no_gain_cycles", 0)) < max(1, int(limits_pre.max_continuous_no_gain_cycles))
                and any(
                    self._is_question_shortlisted(q)
                    and q.get("question_id") not in blocked_now
                    and q.get("verdict") in {CandidateVerdict.HOLD.value, CandidateVerdict.REFRAME.value, None, "PENDING"}
                    for q in state.get("candidate_questions", [])
                )
            )
            if needs_branch_resume and (
                stop_after_phase is None or phase_names.index(stop_after_phase) >= phase_names.index(PhaseId.PHASE_5_DISCUSSION.value)
            ):
                start_idx = phase_names.index(PhaseId.PHASE_5_DISCUSSION.value)
            elif can_advance_continuous_cycle and (
                stop_after_phase is None or phase_names.index(stop_after_phase) >= phase_names.index(PhaseId.PHASE_5_DISCUSSION.value)
            ):
                # C-P1-23: Autonomously advance Continuous mode to cycle k+1 with clean cycle-scoped budget counters!
                r_use = state.setdefault("resource_usage", {})
                prev_cyc = int(r_use.get("continuous_cycle_id", 1) or 1)
                exec_disc_pre["lifetime_agent_calls_used"] = int(exec_disc_pre.get("lifetime_agent_calls_used", 0)) + int(
                    r_use.get("agent_calls_used", 0)
                )
                r_use["continuous_cycle_id"] = prev_cyc + 1
                r_use["agent_calls_used"] = 0
                r_use["falsification_calls_used"] = 0
                r_use["retries_used"] = 0
                r_use["falsification_reserve_remaining"] = int(limits_pre.falsification_reserve_calls)
                start_idx = phase_names.index(PhaseId.PHASE_5_DISCUSSION.value)
            else:
                code = (
                    EXIT_WAITING_FOR_PI
                    if (state.get("project_status") == ProjectStatus.WAITING_FOR_PI.value and has_pending_dec)
                    else EXIT_OK
                )
                cur_enum = PhaseId(cur) if cur in {e.value for e in PhaseId} else PhaseId.PHASE_8_SYNTHESIS
                return self._outcome(cur_enum, code, state, [], f"Already completed through {cur}.")

        if stop_after_phase in phase_names and start_idx > phase_names.index(stop_after_phase):
            has_pending_dec = any(
                isinstance(d, dict) and d.get("status", "PENDING") == "PENDING"
                for d in state.get("pending_pi_decisions", [])
            )
            code = (
                EXIT_WAITING_FOR_PI
                if (state.get("project_status") == ProjectStatus.WAITING_FOR_PI.value and has_pending_dec)
                else EXIT_OK
            )
            cur_enum = PhaseId(cur) if cur in {e.value for e in PhaseId} else PhaseId.PHASE_8_SYNTHESIS
            return self._outcome(cur_enum, code, state, [], f"Already past {stop_after_phase} (at {cur}).")

        # C-P1-23: Track per-question decision state & orchestration elapsed wall-clock time across cycles!
        t_pipe_0 = time.monotonic()
        wall_base = float((state.get("resource_usage") or {}).get("wall_clock_s", 0.0))
        last_out: dict[str, Any] = self._outcome(PhaseId.PHASE_0_INIT, EXIT_OK, state, [], "Ready.")
        cur_start_idx = start_idx
        auto_cycles_executed = 0
        max_auto_cycles = max(1, int(limits_pre.max_continuous_no_gain_cycles) + 6)

        while True:
            auto_cycles_executed += 1
            prev_q_state = {
                str(q.get("question_id")): (
                    q.get("verdict"),
                    q.get("pilot_screening_status"),
                    q.get("confirmation_status"),
                    int(q.get("estimand_version", 1)),
                    len(
                        (q.get("proven_fatal_checks") or {}).get(str(int(q.get("estimand_version", 1))), {})
                        if isinstance(q.get("proven_fatal_checks"), dict)
                        else {}
                    ),
                )
                for q in state.get("candidate_questions", [])
                if q.get("question_id")
            }

            for phase_id_str, runner_fn in ordered_runners[cur_start_idx:]:
                t_ph = time.monotonic()
                last_out = runner_fn(state)
                state = last_out["state"]
                ph_elapsed = max(0.0, time.monotonic() - t_ph)
                r_u_now = state.setdefault("resource_usage", {})
                r_u_now["wall_clock_s"] = round(
                    max(float(r_u_now.get("wall_clock_s", 0.0)), wall_base + (time.monotonic() - t_pipe_0), ph_elapsed),
                    4,
                )
                if last_out["exit_code"] != EXIT_OK:
                    self.state_store.save(state)
                    return last_out
                if state.get("project_status") in {
                    ProjectStatus.PAUSED.value,
                    ProjectStatus.BLOCKED.value,
                    ProjectStatus.FAILED.value,
                }:
                    self.state_store.save(state)
                    return last_out
                if stop_after_phase == phase_id_str:
                    self.state_store.save(state)
                    return last_out

            # C-P1-23: Enforce Continuous-mode 2-cycle no-gain stop rule using both favorable AND adverse decision-changing evidence!
            limits_now = BudgetLimits.from_dict(state.get("resource_usage", {}).get("limits") or {})
            if (
                limits_now.mode == "Continuous"
                and limits_now.max_continuous_no_gain_cycles > 0
                and state.get("current_phase") == PhaseId.PHASE_8_SYNTHESIS.value
            ):
                per_question_gain = False
                for q in state.get("candidate_questions", []):
                    qid_c = str(q.get("question_id") or "")
                    if not qid_c:
                        continue
                    old_v, old_p, old_c, old_ev, old_pf_cnt = prev_q_state.get(qid_c, (None, None, None, 0, 0))
                    new_v = q.get("verdict")
                    new_ev = int(q.get("estimand_version", 1))
                    new_pf_cnt = len(
                        (q.get("proven_fatal_checks") or {}).get(str(new_ev), {})
                        if isinstance(q.get("proven_fatal_checks"), dict)
                        else {}
                    )
                    if new_v == CandidateVerdict.GO.value and old_v != CandidateVerdict.GO.value:
                        per_question_gain = True
                        break
                    if (
                        old_ev > 0
                        and new_v in {CandidateVerdict.STOP.value, CandidateVerdict.REFRAME.value}
                        and old_v not in {CandidateVerdict.STOP.value, CandidateVerdict.REFRAME.value}
                    ):
                        per_question_gain = True
                        break
                    if old_ev > 0 and new_pf_cnt > old_pf_cnt:
                        per_question_gain = True
                        break
                    if (
                        q.get("pilot_screening_status") == "SURVIVED_PILOT_SCREENING"
                        and old_p != "SURVIVED_PILOT_SCREENING"
                    ):
                        per_question_gain = True
                        break
                    if (
                        q.get("confirmation_status") == "CONFIRMED_WITHIN_SCOPE"
                        and old_c != "CONFIRMED_WITHIN_SCOPE"
                    ):
                        per_question_gain = True
                        break
                    if old_ev > 0 and new_ev > old_ev:
                        per_question_gain = True
                        break

                exec_disc = state.setdefault("execution_disclosure", {})
                no_gain = 0 if per_question_gain else (int(exec_disc.get("continuous_no_gain_cycles", 0)) + 1)
                exec_disc["continuous_no_gain_cycles"] = no_gain
                if no_gain >= limits_now.max_continuous_no_gain_cycles:
                    exec_disc["continuous_stopped_no_gain"] = True
                    state["project_status"] = ProjectStatus.READY_FOR_DECISION.value
                self.state_store.save(state)

                has_pending_after = any(
                    isinstance(d, dict) and d.get("status", "PENDING") == "PENDING"
                    for d in state.get("pending_pi_decisions", [])
                )
                blocked_after = self._questions_blocked_on_pi(state)
                unresolved_shortlisted = any(
                    self._is_question_shortlisted(q)
                    and q.get("question_id") not in blocked_after
                    and q.get("verdict") in {CandidateVerdict.HOLD.value, CandidateVerdict.REFRAME.value, None, "PENDING"}
                    for q in state.get("candidate_questions", [])
                )
                wall_left_after = float(limits_now.max_wall_clock_s) - float(
                    (state.get("resource_usage") or {}).get("wall_clock_s", 0.0)
                )
                if (
                    stop_after_phase is None
                    and not exec_disc.get("continuous_stopped_no_gain")
                    and not has_pending_after
                    and unresolved_shortlisted
                    and wall_left_after > 1.0
                    and auto_cycles_executed < max_auto_cycles
                ):
                    r_use_nxt = state.setdefault("resource_usage", {})
                    prev_cyc_n = int(r_use_nxt.get("continuous_cycle_id", 1) or 1)
                    exec_disc["lifetime_agent_calls_used"] = int(exec_disc.get("lifetime_agent_calls_used", 0)) + int(
                        r_use_nxt.get("agent_calls_used", 0)
                    )
                    r_use_nxt["continuous_cycle_id"] = prev_cyc_n + 1
                    r_use_nxt["agent_calls_used"] = 0
                    r_use_nxt["falsification_calls_used"] = 0
                    r_use_nxt["retries_used"] = 0
                    r_use_nxt["falsification_reserve_remaining"] = int(limits_now.falsification_reserve_calls)
                    self.state_store.save(state)
                    cur_start_idx = phase_names.index(PhaseId.PHASE_5_DISCUSSION.value)
                    continue
            else:
                self.state_store.save(state)
            break
        return last_out

    @staticmethod
    def _render_disagreements_md(disagreements: list[dict[str, Any]]) -> str:
        lines = ["# Unresolved Scientific & Methodological Disagreements", ""]
        if not disagreements:
            lines.append("- None open.")
        for dis in disagreements:
            lines.append(
                f"- **{dis.get('disagreement_id')}** (`{dis.get('question_id')}`): {dis.get('topic')} "
                f"| positions={dis.get('agent_positions')} | settling_test=`{dis.get('settling_test_id')}`"
            )
        return "\n".join(lines) + "\n"

    @staticmethod
    def _render_hypotheses_md(hypotheses: list[dict[str, Any]]) -> str:
        lines = ["# Active Competing & Coexisting Hypotheses (H0..Hk)", ""]
        for hyp in hypotheses:
            lines.append(
                f"- **{hyp.get('hypothesis_id')}** (`{hyp.get('question_id')}`, `{hyp.get('kind')}`): {hyp.get('statement')}"
            )
        return "\n".join(lines) + "\n"


def _check_index_from_key(raw_key: Any) -> int | None:
    s = str(raw_key or "").strip()
    m = re.match(r"^C(0?[1-9]|10)(?:_|$)", s, re.IGNORECASE)
    if m:
        return int(m.group(1))
    return None


def _lookup_phase7_check(checks: dict[str, Any], check_num: int) -> dict[str, Any] | None:
    if not isinstance(checks, dict):
        return None
    canonical = PHASE7_CHECK_NAMES_10[check_num - 1]
    if isinstance(checks.get(canonical), dict):
        return checks[canonical]
    short_k = f"C{check_num:02d}"
    if isinstance(checks.get(short_k), dict):
        return checks[short_k]
    alt_k = f"C{check_num}"
    if isinstance(checks.get(alt_k), dict):
        return checks[alt_k]
    for k, val in checks.items():
        if _check_index_from_key(k) == check_num and isinstance(val, dict):
            return val
    return None


def _infer_unit_and_stem_from_colname(colname: str) -> tuple[str | None, str | None]:
    # C-P2-02: Preserve case-sensitive SI prefixes (Mg vs mg) before lowercasing!
    exact_case_suffixes = (
        ("_Mg_m2_s", "Mg m-2 s-1"),
        ("_mg_m2_s", "mg m-2 s-1"),
        ("_Mg_ha", "Mg ha-1"),
        ("_mg_ha", "mg ha-1"),
        ("_Mg_kg", "Mg kg-1"),
        ("_mg_kg", "mg kg-1"),
        ("_Mg_L", "Mg L-1"),
        ("_Mg_l", "Mg L-1"),
        ("_mg_L", "mg L-1"),
        ("_mg_l", "mg L-1"),
    )
    for csuf, cunit in exact_case_suffixes:
        if colname.endswith(csuf) and len(colname) > len(csuf):
            return cunit, colname[: -len(csuf)]
    low = colname.lower()
    suffix_map = (
        ("_umol_m2_s", "umol m-2 s-1"),
        ("_mmol_m2_s", "mmol m-2 s-1"),
        ("_nmol_m2_s", "nmol m-2 s-1"),
        ("_mg_m2_s", "mg m-2 s-1"),
        ("_g_m2_s", "g m-2 s-1"),
        ("_mmol_kg", "mmol kg-1"),
        ("_umol_kg", "umol kg-1"),
        ("_mg_kg", "mg kg-1"),
        ("_degc", "degC"),
        ("_g_cm3", "g cm-3"),
        ("_g_kg", "g kg-1"),
        ("_mg_l", "mg L-1"),
        ("_pct", "%"),
        ("_mm", "mm"),
        ("_cm", "cm"),
        ("_c", "degC"),
    )
    for suf, unit in suffix_map:
        if low.endswith(suf) and len(colname) > len(suf):
            return unit, colname[: -len(suf)]
    m = re.search(r"^(.+?)\s*\(([^)]+)\)\s*$", colname)
    if m:
        return m.group(2).strip(), m.group(1).strip()
    return None, None


def _infer_unit_from_colname(colname: str) -> str | None:
    unit, _ = _infer_unit_and_stem_from_colname(colname)
    return unit


def _infer_data_status_hint(table_name: str, col_name: str, formula_pattern: str) -> str:
    if formula_pattern:
        return "Derived observation"
    tlow = f"{table_name} {col_name}".lower()
    if any(tok in tlow for tok in ("mod17", "mod13", "modis", "landsat", "sentinel", "ndvi", "gedi")):
        return "Remote sensing estimate"
    if any(tok in tlow for tok in ("era5", "cru", "ncep", "merra")):
        return "Reanalysis"
    if any(tok in tlow for tok in ("id", "date", "year", "site", "plot", "block", "treatment", "样地")):
        return "Metadata"
    return "Direct observation"


def _resolve_source_rel_for_materialized(
    mat_rel: str,
    structure_profiles: dict[str, dict[str, Any]],
) -> str | None:
    if mat_rel in structure_profiles:
        return mat_rel
    p = Path(mat_rel)
    xlsx_cand = p.with_suffix(".xlsx").as_posix()
    if xlsx_cand in structure_profiles:
        return xlsx_cand
    if p.stem.endswith(("__xlsx", "_xlsx")):
        base_stem = re.sub(r"__?xlsx$", "", p.stem)
        alt_cand = p.with_name(base_stem + ".xlsx").as_posix()
        if alt_cand in structure_profiles:
            return alt_cand
    if p.stem.lower().endswith(".xlsx"):
        alt2 = p.with_name(p.stem).as_posix()
        if alt2 in structure_profiles:
            return alt2
    return None


def _strip_numeric_aggregates_from_profiles(
    profiles: dict[str, dict[str, Any]],
) -> dict[str, dict[str, Any]]:
    """Remove all numeric summary statistics from discovery profiles for BRIEF_ONLY consent (B11)."""
    stripped: dict[str, dict[str, Any]] = {}
    for rel, prof in profiles.items():
        p_copy = copy.deepcopy(prof)
        for col in p_copy.get("columns", []):
            if isinstance(col, dict):
                for num_k in ("numeric_summary", "quantiles", "min", "max", "median", "mean", "sd"):
                    col.pop(num_k, None)
        for cs in p_copy.get("candidate_structures", []):
            if isinstance(cs, dict):
                cs.pop("match_rate", None)
                cs.pop("null_permutation_match_rate", None)
        stripped[rel] = p_copy
    return stripped


def _strip_numeric_aggregates_from_tests(records: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Remove numeric estimates, intervals, p-values, and metrics from test/evidence records for BRIEF_ONLY (B11)."""
    agg_keys = {
        "metrics",
        "estimate",
        "effect_estimate",
        "interval",
        "confidence_interval",
        "p_value",
        "n_units",
        "independent_units",
        "result",
        "results",
    }
    cleaned: list[dict[str, Any]] = []
    for rec in records:
        if isinstance(rec, dict):
            cleaned.append({k: v for k, v in rec.items() if k not in agg_keys})
    return cleaned


def _strip_numeric_lines_fallback(brief_text: str) -> str:
    return re.sub(
        r"(?m)^\s*-\s*(?:numeric_summary|min|max|median|quantiles?|q25|q75|match_rate)\b.*$\n?",
        "",
        brief_text,
    )


def _normalize_identifiability(raw: Any) -> str:
    """Return IDENTIFIABLE only on unnegated, unconditional positive verdicts; qualifying/negated forms fail closed (NEW-P1-04)."""
    txt = str(raw or "").strip()
    if not txt:
        return "UNKNOWN"
    low = re.sub(r"[\s_]+", " ", txt.lower()).strip(" .;,")
    if not low or "|" in low or low in {"unknown", "cannot determine", "tbd", "n/a"}:
        return "UNKNOWN"
    if re.fullmatch(r"(?:structurally\s+and\s+practically\s+)?identifiable|pass", low):
        return "IDENTIFIABLE"
    # Strip benign protective clauses ('without additional assumptions', 'no further sampling is needed', etc.) before failure scan
    scrubbed = re.sub(
        r"\b(?:without|no|zero|free\s+of|absence\s+of|needs?\s+no|requires?\s+no)\s+"
        r"(?:any\s+|additional\s+|unmeasured\s+|strong\s+|extra\s+|further\s+|obvious\s+|detected\s+|external\s+|auxiliary\s+|new\s+)*"
        r"(?:assumptions?|confounding|confounders?|collinearity|bias|leakage|pseudoreplication|ambiguity|circularity|"
        r"measurements?|data|sampling|samples?|observations?|variables?|predictors?|proxies|covariates?|controls?|"
        r"calibration|instruments?|tracers?|assays?|replicates?|experiments?|trials?|manipulations?)"
        r"(?:\s+(?:are|is|were|was))?"
        r"(?:\s+(?:detected|found|present|observed|needed|required|necessary))?\b",
        " ",
        low,
    )
    scrubbed = re.sub(r"\s+", " ", scrubbed).strip(" .;,")
    if re.fullmatch(r"(?:structurally\s+and\s+practically\s+)?identifiable|pass", scrubbed):
        return "IDENTIFIABLE"
    if re.search(
        r"\b(?:unidentifiable|non[\s\-]?identifiable|not|no|neither|nor|never|cannot|can't|hardly|barely|"
        r"inseparable|confounded|fail|failed|lack|lacks|without|impossible|insufficient)\b",
        scrubbed,
    ):
        return "UNIDENTIFIABLE"
    if re.search(
        r"\b(?:only\s+if|if\s+|conditional|partially|practically[\s\-]?limited|limited|uncertain|assuming|provided|"
        r"requires?|subject\s+to|contingent\s+(?:on|upon)|depend(?:ent|ing)\s+(?:on|upon)|given\b|pending\b|"
        r"after\b|once\b|following\b|upon\b|when\b|in\s+theory|in\s+principle|theoretically|"
        r"under\s+(?:the\s+)?assumption|up\s+to\b|unless\b|"
        r"with\s+(?:auxiliary|additional|external|independent|extra|further|new|supplementary))\b",
        scrubbed,
    ):
        return "CONDITIONAL"
    if re.fullmatch(
        r"(?:structurally\s+and\s+practically\s+)?identifiable"
        r"(?:\s+(?:in|on|from|across|within)\s+(?:this|the|current|discovery|observed|existing|present|available)?\s*"
        r"(?:data|dataset|study|design|blocks?|sites?|plots?|units?|sample|partition|panel))?",
        scrubbed,
    ):
        return "IDENTIFIABLE"
    return "UNKNOWN"


def _extract_markdown_kv_fields(body: str) -> dict[str, Any]:
    fields: dict[str, Any] = {}
    key_aliases = {
        "title": "title",
        "question": "question_text",
        "scientific question": "question_text",
        "question_text": "question_text",
        "maturity": "maturity",
        "origin": "origin",
        "independent unit": "independent_unit",
        "independent_unit": "independent_unit",
        "sampling unit": "independent_unit",
        "estimand": "estimand",
        "mechanism": "mechanism",
        "proposed mechanism": "mechanism",
        "null hypothesis": "null_hypothesis_h0",
        "null_hypothesis_h0": "null_hypothesis_h0",
        "h0": "null_hypothesis_h0",
        "competing hypotheses": "competing_hypotheses",
        "competing_hypotheses": "competing_hypotheses",
        "competing explanations": "competing_hypotheses",
        "prediction wedge": "prediction_wedge",
        "prediction_wedge": "prediction_wedge",
        "discriminating prediction": "prediction_wedge",
        "discriminating_prediction": "prediction_wedge",
        "falsifiable predictions": "prediction_wedge",
        "identifiability": "identifiability",
        "mvt": "mvt_and_negative_control",
        "minimum viable test": "mvt_and_negative_control",
        "mvt_and_negative_control": "mvt_and_negative_control",
        "decisive test": "mvt_and_negative_control",
        "informative null": "null_value_mde",
        "informative_null_value": "null_value_mde",
        "informative_null_mde": "null_value_mde",
        "informative null mde": "null_value_mde",
        "null_value_mde": "null_value_mde",
        "mde": "null_value_mde",
        "protected lanes": "protected_lanes",
        "protected_lanes": "protected_lanes",
        "lanes": "protected_lanes",
        "strongest reason not to pursue": "strongest_reason_not_to_pursue",
        "strongest_reason_not_to_pursue": "strongest_reason_not_to_pursue",
        "split_from": "split_from",
    }
    for line in body.splitlines():
        clean = re.sub(r"^(?:[-*+]|\d+\.)\s+", "", line.strip())
        m = (
            re.match(r"^\*\*([^*:]+?)(?::\*\*|\*\*\s*:)\s*(.+)$", clean)
            or re.match(r"^([A-Za-z_][A-Za-z0-9_\s/]{1,40}?)\s*:\s*(.+)$", clean)
        )
        if m:
            raw_k = re.sub(r"\s+", " ", m.group(1).strip().lower())
            val = m.group(2).strip().strip("`").strip()
            if (val.startswith("<") and val.endswith(">")) or (
                val.startswith("[")
                and val.endswith("]")
                and not (raw_k in {"protected lanes", "protected_lanes", "lanes"} and ('"' in val or "'" in val))
            ):
                continue
            if raw_k in key_aliases and val:
                fields[key_aliases[raw_k]] = val
    return fields


def _normalize_parsed_idea_dict(
    source_id: str,
    agent: str,
    cycle_id: int,
    item: dict[str, Any],
    fallback_body: str = "",
    *,
    attested_pre_data_ids: set[str] | None = None,
) -> dict[str, Any]:
    raw_mat = str(item.get("maturity") or MaturityTier.QUESTION.value).strip().upper()
    if raw_mat not in {m.value for m in MaturityTier}:
        raw_mat = MaturityTier.SPARK.value if "SPARK" in source_id.upper() else MaturityTier.QUESTION.value

    ind_unit = str(item.get("independent_unit") or "").strip()
    estimand = str(item.get("estimand") or "").strip()
    mechanism = str(item.get("mechanism") or "").strip()
    if raw_mat == MaturityTier.QUESTION.value and (not ind_unit or not estimand):
        raw_mat = MaturityTier.SPARK.value

    # A-P1-14: Sticky POST-DATA origin unless settled PI attestation exists in decisions.jsonl (never trust model JSON)
    raw_orig = str(item.get("origin") or QuestionOrigin.POST_DATA.value).strip().upper()
    attested_set = attested_pre_data_ids or set()
    if raw_orig == QuestionOrigin.PRE_DATA.value and source_id in attested_set:
        final_origin = QuestionOrigin.PRE_DATA.value
    else:
        final_origin = QuestionOrigin.POST_DATA.value

    raw_q_text = item.get("question_text") or item.get("question")
    title = str(item.get("title") or raw_q_text or source_id).strip()[:140]
    fb_first = next((ln.strip() for ln in fallback_body.splitlines() if ln.strip()), "") if fallback_body else ""
    q_text = str(raw_q_text or fb_first or title).strip()[:400]
    if not q_text:
        q_text = title

    h0_text = str(item.get("null_hypothesis_h0") or "").strip()
    hyps_raw = item.get("competing_explanations") if item.get("competing_explanations") is not None else item.get("competing_hypotheses")
    competing_exps: list[dict[str, str]] = []
    hyps: list[str] = []
    if h0_text:
        hyps.append(h0_text)
    if isinstance(hyps_raw, list):
        for x in hyps_raw:
            if isinstance(x, dict):
                stmt = str(x.get("statement") or x.get("mechanism") or "").strip()
                rel = str(x.get("relation") or "competing").strip().lower()
                if stmt:
                    hyps.append(stmt)
                    competing_exps.append({"statement": stmt, "relation": "coexisting" if "coexist" in rel else "competing"})
            elif str(x).strip():
                s_val = str(x).strip()
                hyps.append(s_val)
                competing_exps.append({"statement": s_val, "relation": "competing"})
    elif isinstance(hyps_raw, str) and hyps_raw.strip():
        for seg in re.split(r"[;|]", hyps_raw):
            if seg.strip():
                hyps.append(seg.strip())
                competing_exps.append({"statement": seg.strip(), "relation": "competing"})
    if not hyps:
        hyps = ["H0: structural, turnover, or measurement baseline"]

    wedge = str(item.get("prediction_wedge") or item.get("discriminating_prediction") or "").strip()
    mvt = str(item.get("mvt_and_negative_control") or item.get("minimum_viable_test") or "").strip()
    null_mde = str(
        item.get("null_value_mde")
        or item.get("informative_null_value")
        or item.get("informative_null_mde")
        or ""
    ).strip()
    nc_raw = item.get("negative_control") if isinstance(item.get("negative_control"), dict) else None
    raw_ident_str = str(item.get("identifiability") or "").strip()

    lanes_raw = item.get("protected_lanes") or []
    if isinstance(lanes_raw, str):
        lr_strip = lanes_raw.strip()
        if lr_strip.startswith("[") and lr_strip.endswith("]"):
            try:
                decoded_lanes = json.loads(lr_strip)
                lanes_seq = [str(x).strip() for x in decoded_lanes if str(x).strip()] if isinstance(decoded_lanes, list) else []
            except json.JSONDecodeError:
                lanes_seq = [s.strip().strip("\"'") for s in re.split(r"[,;|]+", lr_strip.strip("[]")) if s.strip().strip("\"'")]
        else:
            lanes_seq = [s.strip().strip("\"'") for s in re.split(r"[,;|]+", lr_strip) if s.strip().strip("\"'")]
    elif isinstance(lanes_raw, (list, tuple, set)):
        lanes_seq = [str(x).strip() for x in lanes_raw if str(x).strip()]
    else:
        lanes_seq = []
    preserved_lanes: list[str] = []
    for ln_item in lanes_seq:
        ln_u = re.sub(r"[\s\-]+", "_", ln_item.upper()).strip("_")
        if ln_u in {
            "CONTESTED",
            "CONTESTED_OR_HIGH_RISK_HIGH_REWARD",
            "HIGH_RISK_HIGH_REWARD",
            "HIGH_RISK",
            "HIGH_RISK_OR_SPARK",
            "INFORMATIVE_NULL",
            "SPARK",
        } and ln_u not in preserved_lanes:
            preserved_lanes.append(ln_u)
    if item.get("contested") is True and "CONTESTED" not in preserved_lanes:
        preserved_lanes.append("CONTESTED")
    if item.get("informative_null") is True and "INFORMATIVE_NULL" not in preserved_lanes:
        preserved_lanes.append("INFORMATIVE_NULL")
    high_risk = bool(
        item.get("high_risk", raw_mat == MaturityTier.SPARK.value)
        or any("HIGH_RISK" in ln or "CONTESTED" in ln for ln in preserved_lanes)
    )

    return {
        "source_id": source_id,
        "source_idea_id": source_id,
        "agent": agent,
        "cycle_id": cycle_id,
        "disposition": "SPLIT" if item.get("split_from") else "MAPPED",
        "split_from": str(item["split_from"]).strip() if item.get("split_from") else None,
        "title": title,
        "question_text": q_text,
        "maturity": raw_mat,
        "origin": final_origin,
        "independent_unit": ind_unit,
        "estimand": estimand,
        "mechanism": mechanism,
        "construct": str(item.get("construct") or "").strip(),
        "mechanism_class": str(item.get("mechanism_class") or "").strip(),
        "study_design_class": str(item.get("study_design_class") or "").strip(),
        "estimand_generic": str(item.get("estimand_generic") or "").strip(),
        "null_hypothesis_h0": h0_text,
        "competing_explanations": competing_exps,
        "competing_hypotheses": hyps,
        "prediction_wedge": wedge,
        "discriminating_prediction": wedge,
        "identifiability": _normalize_identifiability(raw_ident_str),
        "identifiability_raw": raw_ident_str or "UNKNOWN",
        "mvt_and_negative_control": mvt,
        "negative_control": nc_raw,
        "null_value_mde": null_mde,
        "protected_lanes": preserved_lanes,
        "strongest_reason_not_to_pursue": str(item.get("strongest_reason_not_to_pursue") or "").strip(),
        "high_risk": high_risk,
    }


def _try_extract_json_dict(raw_text: str) -> dict[str, Any] | None:
    decoder = json.JSONDecoder()
    for fmatch in re.finditer(r"```[A-Za-z0-9_-]*\s*(.*?)\s*```", raw_text, re.DOTALL):
        snippet = fmatch.group(1).strip()
        if snippet.startswith("{"):
            try:
                obj, _ = decoder.raw_decode(snippet)
                if isinstance(obj, dict):
                    return obj
            except json.JSONDecodeError:
                continue
    for bmatch in re.finditer(r"\{", raw_text):
        try:
            obj, _ = decoder.raw_decode(raw_text[bmatch.start() :])
            if isinstance(obj, dict):
                return obj
        except json.JSONDecodeError:
            continue
    return None


def _try_extract_fenced_or_whole_json_dict(raw_text: str) -> dict[str, Any] | None:
    """Extract JSON dict ONLY from fenced code blocks or whole-response JSON, ignoring quoted inline `{...}` in prose (C-P1-15)."""
    decoder = json.JSONDecoder()
    for fmatch in re.finditer(r"```[A-Za-z0-9_-]*\s*(.*?)\s*```", raw_text, re.DOTALL):
        snippet = fmatch.group(1).strip()
        if snippet.startswith("{"):
            try:
                obj, end_idx = decoder.raw_decode(snippet)
                if isinstance(obj, dict) and not snippet[end_idx:].strip():
                    return obj
            except json.JSONDecodeError:
                continue
    stripped = raw_text.strip()
    if stripped.startswith("{"):
        try:
            obj, end_idx = decoder.raw_decode(stripped)
            if isinstance(obj, dict) and not stripped[end_idx:].strip():
                return obj
        except json.JSONDecodeError:
            return None
    return None


def _parse_debate_turn(raw_text: str, default_role: str = "ADVOCATE") -> dict[str, Any]:
    del default_role
    labeled_hits = [
        m.upper()
        for m in re.findall(
            r"(?m)^\s*(?:[-*+]\s*)?\*{0,2}(?:MY[_\s]+)?(?:STANCE|POSITION)\*{0,2}\s*[:=\-]\s*`?\*?\*?(SUPPORTS|OPPOSES|CONDITIONAL|UNIDENTIFIABLE)\b",
            raw_text,
            re.IGNORECASE,
        )
    ]
    distinct_labeled = set(labeled_hits)
    line_stance: str | None = labeled_hits[0] if len(distinct_labeled) == 1 else None
    had_line_conflict = len(distinct_labeled) > 1

    obj = _try_extract_fenced_or_whole_json_dict(raw_text)
    if isinstance(obj, dict):
        norm_d = _normalize_turn_dict(obj)
        if had_line_conflict or (line_stance is not None and norm_d["stance"] is not None and norm_d["stance"] != line_stance):
            norm_d["stance"] = None
        elif norm_d["stance"] is None and line_stance is not None:
            norm_d["stance"] = line_stance
        return norm_d

    # N5 & C-P1-15: Require unambiguous line-anchored respondent STANCE:/POSITION: header (never match mid-sentence quoted JSON/prose!)
    stance_val: str | None = None if had_line_conflict else line_stance

    ev_ids = re.findall(r"\bEV[_-]?\d{3,6}\b", raw_text)
    m_def = re.search(r"LOGICAL_DEFECT\s*[:\-]\s*(.+)", raw_text, re.IGNORECASE)
    m_tst = re.search(r"(?:DISCRIMINATING_TEST|MVT)\s*[:\-]\s*(.+)", raw_text, re.IGNORECASE)
    return {
        "stance": stance_val,
        "evidence_ids": sorted(set(ev_ids)),
        "logical_defect": m_def.group(1).strip() if m_def else "",
        "discriminating_test": m_tst.group(1).strip() if m_tst else "",
        "summary": re.sub(r"\s+", " ", raw_text.strip())[:220],
    }


def _normalize_turn_dict(obj: dict[str, Any], default_role: str = "ADVOCATE") -> dict[str, Any]:
    del default_role
    raw_st = str(obj.get("stance") or obj.get("position") or "").strip().upper()
    st: str | None = raw_st if raw_st in {"SUPPORTS", "OPPOSES", "CONDITIONAL", "UNIDENTIFIABLE"} else None
    raw_evs = obj.get("evidence_ids") if obj.get("evidence_ids") is not None else obj.get("cited_evidence_ids")
    if isinstance(raw_evs, str):
        evs = [s.strip() for s in re.split(r"[,;\s]+", raw_evs) if s.strip()]
    elif isinstance(raw_evs, (list, tuple, set)):
        evs = [str(x).strip() for x in raw_evs if str(x).strip()]
    else:
        evs = []
    raw_def = obj.get("logical_defect")
    if isinstance(raw_def, dict):
        logical_def: Any = raw_def
    else:
        logical_def = str(raw_def or "").strip()
    disc_test = str(
        obj.get("discriminating_test")
        or obj.get("test_that_would_settle_it")
        or ""
    ).strip()
    return {
        "stance": st,
        "evidence_ids": evs,
        "logical_defect": logical_def,
        "discriminating_test": disc_test,
        "summary": str(obj.get("summary") or obj.get("argument") or st or "UNPARSED_TURN").strip()[:220],
    }
