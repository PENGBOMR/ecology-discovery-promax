"""Deterministic Phases 0-8 controller for ecology-discovery-promax Layer 2 orchestration.

Implements D05-D08, D13, D18, D24-D42, and D46-D49 using only the Python 3.10+
standard library. Holds zero scientific tie-breaking vote: all scientific proposals,
critiques, and falsifications come from verified agent adapters or deterministic
ledger/gate rules.
"""

from __future__ import annotations

import copy
import csv
import inspect
import json
import re
import sys
import uuid
from pathlib import Path
from typing import Any

from .adapters import AdapterRegistry
from .dag import DAGScheduler, make_cache_key
from .ledgers import LedgerStore
from .models import (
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
    PhaseId,
    PilotTestSpec,
    ProjectStatus,
    QuestionOrigin,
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
    "watershed",
    "catchment_id",
    "catchment",
    "basin_id",
    "site_id",
    "site",
    "station_id",
    "station",
    "block_id",
    "block",
    "grid_cell_id",
    "plot_id",
    "plot",
    "transect_id",
    "mesocosm_id",
    "chamber_id",
    "样地",
    "站点",
    "区组",
    "流域",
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
                gov.record_decision_reply(
                    state,
                    decision_id=str(payload["decision_id"]),
                    reply_text=str(payload["reply_text"]),
                    chosen_option=payload.get("chosen_option"),
                    reply_source=str(payload.get("reply_source", "DIRECT_TERMINAL")),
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
        if (
            res.status != TaskStatus.AWAITING_HOST.value
            and res.transport != "host_bridge"
            and res.exit_code is not None
            and res.status not in _UNCHARGED_UNAVAILABLE_STATUSES
        ):
            usage = state.setdefault("resource_usage", {})
            usage["agent_calls_used"] = int(usage.get("agent_calls_used", 0)) + 1
            usage["wall_clock_s"] = round(float(usage.get("wall_clock_s", 0.0)) + float(res.duration_s), 4)
            if is_falsification:
                usage["falsification_calls_used"] = int(usage.get("falsification_calls_used", 0)) + 1
                limits = (
                    BudgetLimits.from_dict(usage.get("limits", {}))
                    if usage.get("limits")
                    else BudgetLimits.for_mode(usage.get("mode", "Standard"))
                )
                usage["falsification_reserve_remaining"] = max(
                    0,
                    limits.falsification_reserve_calls - int(usage["falsification_calls_used"]),
                )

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
        if mpath.exists() and prev_manifest is None:
            state["project_status"] = ProjectStatus.BLOCKED.value
            state["next_actions"] = [
                "Baseline _internal/raw_asset_manifest.json is corrupted; inspect raw data integrity before resuming."
            ]
            self.state_store.save(state)
            return self._outcome(
                PhaseId.PHASE_0_INIT,
                EXIT_BLOCKED,
                state,
                artifacts,
                "Blocked: unreadable _internal/raw_asset_manifest.json.",
            )

        next_ver = len(state.get("data_versions", [])) + 1
        fp = self.workspace.fingerprint_raw_assets(prev_manifest, version_index=next_ver)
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
        """Extract unit-checked header concepts and unit counts without computing outcome correlations."""
        profile_table = _load_profile_table_fn()
        variables: list[dict[str, Any]] = []
        structure_profiles: dict[str, dict[str, Any]] = {}
        total_rows = 0
        for fpath in self.workspace.iter_raw_files():
            if fpath.suffix.lower() in {".csv", ".tsv", ".xlsx"}:
                rel = fpath.relative_to(self.workspace.data_dir).as_posix()
                res = profile_table(fpath, structure_only=True)
                structure_profiles[rel] = res
                if res.get("status") == "complete":
                    total_rows += int(res.get("row_count", 0))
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
                        max_lv = max(max_lv, int(col.get("effective_distinct_levels", 0)))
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

        structure_profiles: dict[str, dict[str, Any]] = {}
        for rel in csv_relpaths + xlsx_relpaths:
            sprof = profile_table(self.workspace.data_dir / rel, structure_only=True)
            structure_profiles[rel] = sprof

        chosen_unit_col = self._select_independent_unit_column(structure_profiles, cfg)

        # Steps 4 & 5: Linked-table independent-unit holdout split across CSV/TSV/XLSX (B9)
        order_trace.append("4_independent_unit_holdout_split")
        hold_state = self.ledgers.derive_holdout_state()
        splittable_relpaths = sorted(csv_relpaths + xlsx_relpaths)
        split_meta: dict[str, Any]
        if hold_state["status"] == HoldoutStatus.NONE.value:
            if chosen_unit_col and splittable_relpaths:
                split_meta = self.workspace.plan_and_materialize_holdout_split(
                    tabular_relpaths=splittable_relpaths,
                    unit_column=chosen_unit_col,
                    holdout_fraction=float(cfg.get("holdout_fraction", 0.25)),
                    min_total_units=int(cfg.get("min_total_units", 8)),
                )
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
            part_dir = self.workspace.workspace_root / "_internal" / "partitions" / "discovery"
            mat_files = (
                [p.relative_to(part_dir).as_posix() for p in sorted(part_dir.rglob("*")) if p.is_file()]
                if part_dir.is_dir()
                else []
            )
            split_meta = {
                "status": hold_state["status"],
                "unit_column": hold_state["unit_column"],
                "materialized_discovery_files": mat_files,
                "unsplittable_files": [
                    r for r in (splittable_relpaths + tabular_json_relpaths) if r not in mat_files
                ],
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
        dropped_rows_clean = {
            sanitize_asset_display_name(Path(k).name)[0]: v
            for k, v in (split_meta.get("dropped_missing_unit_rows") or {}).items()
            if v
        }
        merges_clean = {
            sanitize_asset_display_name(Path(k).name)[0]: v
            for k, v in (split_meta.get("canonical_unit_merges") or {}).items()
            if v
        }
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
        explicit = cfg.get("unit_column") or cfg.get("holdout_unit_column")
        if explicit:
            return str(explicit).strip()

        col_table_counts: dict[str, int] = {}
        col_max_levels: dict[str, int] = {}
        original_case: dict[str, str] = {}

        for prof in structure_profiles.values():
            if prof.get("status") != "complete":
                continue
            for col in prof.get("columns", []):
                cname = str(col.get("name", ""))
                clow = cname.lower()
                original_case.setdefault(clow, cname)
                col_table_counts[clow] = col_table_counts.get(clow, 0) + 1
                col_max_levels[clow] = max(col_max_levels.get(clow, 0), int(col.get("effective_distinct_levels", 0)))

        for cand in UNIT_CANDIDATE_PRIORITY:
            clow = cand.lower()
            if clow in col_max_levels and col_max_levels[clow] >= 2:
                return original_case[clow]

        for clow, levels in sorted(col_max_levels.items(), key=lambda kv: (-col_table_counts[kv[0]], -kv[1])):
            if (clow.endswith("_id") or clow.endswith("id")) and 4 <= levels <= 5000:
                return original_case[clow]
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
                if int(col.get("suspected_sentinel_count", 0)) > 0:
                    anomaly_rows.append(
                        {
                            "anomaly_id": f"ANM_{len(anomaly_rows) + 1:03d}",
                            "source_table": disp_table,
                            "location_or_column": cname,
                            "raw_observation": f"{col['suspected_sentinel_count']} cell(s) match numeric sentinel code values.",
                            "structural_check_performed": "numeric_sentinel_value_scan",
                            "phase2_triage_status": "PENDING_PHASE2_AGENT_TRIAGE",
                        }
                    )
                if int(col.get("unparsed_token_count", 0)) > 0:
                    anomaly_rows.append(
                        {
                            "anomaly_id": f"ANM_{len(anomaly_rows) + 1:03d}",
                            "source_table": disp_table,
                            "location_or_column": cname,
                            "raw_observation": f"{col['unparsed_token_count']} non-numeric token(s) in numeric column.",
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
        dropped_rows = split_meta.get("dropped_missing_unit_rows") or {}
        canon_merges = split_meta.get("canonical_unit_merges") or {}
        quarantined_total = sum(int(df.get("quarantined_count", 0)) for df in design_facts_list)
        limits_md = (
            "# Data Limitations & Contamination Audit\n\n"
            f"- **Quarantined Conclusion/Outcome Sentences in Docs**: `{quarantined_total}`\n"
            f"- **Unsplittable / Structure-Only Withheld Files**: {', '.join(unsplittable) if unsplittable else 'None'}\n"
            f"- **Rows Excluded From Split Due to Missing Unit Key**: `{dropped_rows}`\n"
            f"- **Canonicalized Multi-Spelling Unit Merges**: `{canon_merges}`\n"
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
        base_exposure = ExposureStatus.COLD.value
        if phase1_order_path.is_file():
            try:
                base_exposure = str(
                    json.loads(phase1_order_path.read_text(encoding="utf-8")).get("overall_exposure", "COLD")
                )
            except json.JSONDecodeError:
                base_exposure = ExposureStatus.COLD.value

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
            )

        proposals_map: dict[str, dict[str, Any]] = dict(fp_state.get("proposals") or {})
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
                res = self.registry.run_task(provider, task)
                self._record_agent_session(state, task, res)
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
            if frozen_disk_path.is_file():
                digest = sha256_bytes(frozen_disk_path.read_bytes())
            else:
                raw_bytes = res.output_text.encode("utf-8")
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
    ) -> dict[str, Any]:
        """Run Addendum Cycle k for agents previously ABSENT in Cycle 1 without re-opening Cycle 1 (D27/INV-05)."""
        fp_state = state["frozen_proposals"]
        c1_props = fp_state.get("proposals") or {}
        addenda: list[dict[str, Any]] = list(fp_state.get("addendum_cycles") or [])
        cycle_k = len(addenda) + 2
        addendum_entries: dict[str, Any] = {}
        artifacts: list[str] = []

        for idx, provider in enumerate(ordered_providers, start=1):
            c1_rec = c1_props.get(provider) or {}
            if c1_rec.get("status") == "FROZEN":
                continue
            if probed.get(provider, {}).get("availability") != Availability.AVAILABLE.value:
                continue

            task_id = f"P2_ADDENDUM_C{cycle_k}_{provider.upper()}"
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
                    metadata={"required_consent_tier": delivery_tier},
                )
                res = self.registry.run_task(provider, task)
                self._record_agent_session(state, task, res)
            finally:
                self.workspace.cleanup_staging_dir(staging)

            if res.status == TaskStatus.AWAITING_HOST.value:
                self.state_store.save(state)
                return self._outcome(
                    PhaseId.PHASE_2_INDEPENDENT_DISCOVERY,
                    EXIT_HOST_ACTION_REQUIRED,
                    state,
                    artifacts,
                    f"Awaiting host submission for addendum task {task_id}.",
                )
            if not res.succeeded or res.output_text is None:
                continue

            canary_clean = not self._detect_canary_leak(res.output_text, canary_token)
            indep = IndependenceRecord.compute(
                agent=provider,
                family=res.family,
                reported_model=res.reported_model,
                context_kind=res.context_kind,
                exposure=base_exposure,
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

        for agent, rec in (fp.get("proposals") or {}).items():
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

        if sg is not None and hasattr(sg, "verify_freeze_gate"):
            sg.verify_freeze_gate(fp, state.get("available_agents"), raise_on_error=True)

    # =========================================================================
    # PHASE 3: Idea Conservation, Estimand Merge, Memory Release & Shortlist
    # =========================================================================

    def _raise_decision_d_budget(self, state: dict[str, Any], phase_name: str) -> None:
        if any(
            isinstance(d, dict)
            and d.get("category") == DecisionCategory.DECISION_D.value
            and d.get("status", "PENDING") == "PENDING"
            for d in state.get("pending_pi_decisions", [])
        ):
            state["project_status"] = ProjectStatus.WAITING_FOR_PI.value
            return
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
            scheduler=self.scheduler,
        )
        state["project_status"] = ProjectStatus.WAITING_FOR_PI.value

    def _is_decision_d_held_by_pi(self) -> bool:
        for dec in self.ledgers.read_all("decisions"):
            if (
                str(dec.get("category", "")) == DecisionCategory.DECISION_D.value
                and str(dec.get("status", "")).upper() in {"SETTLED", "RESOLVED", "RECORDED"}
            ):
                opt = str(dec.get("chosen_option") or "").lower()
                disp = str(dec.get("disposition") or "").upper()
                if "hold" in opt or disp == "REJECTED":
                    return True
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

        default_mem_unit = str(state.get("reserved_validation_data", {}).get("unit_column") or "").strip()
        for m_item in released:
            w_key = f"held_wedge_{m_item['memory_record_id'].lower()}"
            parsed_ideas.append(
                {
                    "source_id": str(m_item["source_id"]),
                    "source_idea_id": str(m_item["source_id"]),
                    "agent": "memory",
                    "cycle_id": 1,
                    "disposition": "MAPPED",
                    "split_from": None,
                    "title": f"Held Memory Question ({m_item['memory_record_id']})",
                    "question_text": str(m_item.get("statement") or "Held memory question."),
                    "maturity": MaturityTier.QUESTION.value if default_mem_unit else MaturityTier.SPARK.value,
                    "origin": QuestionOrigin.POST_DATA.value,
                    "independent_unit": default_mem_unit,
                    "estimand": f"memory_estimand_{m_item['memory_record_id'].lower()}",
                    "mechanism": "Historical held mechanism candidate",
                    "null_hypothesis_h0": "H0: structural or sampling baseline",
                    "competing_explanations": [{"id": "H1", "statement": "Historical held mechanism candidate", "relation": "competing"}],
                    "competing_hypotheses": ["H0: structural or sampling baseline", "H1: focal mechanism"],
                    "prediction_wedge": w_key,
                    "discriminating_prediction": w_key,
                    "identifiability": "CONDITIONAL",
                    "null_value_mde": "",
                    "strongest_reason_not_to_pursue": f"Missing/uncertain requirements: {m_item.get('missing_requirements')}",
                    "high_risk": False,
                    "confidentiality": str(m_item.get("confidentiality") or "PROJECT_ONLY"),
                    "memory_record_id": str(m_item.get("memory_record_id") or ""),
                }
            )

        questions, active_hyps, prov_entries = self._merge_and_conserve_candidates(parsed_ideas)

        # A-P0-7 & B7: Validate conservation BEFORE appending to permanent provenance.jsonl under a transaction consolidation_id!
        self._enforce_conservation_check(parsed_ideas, questions, prov_entries)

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
        state.setdefault("execution_disclosure", {})["active_consolidation_id"] = consol_id

        limits = BudgetLimits.from_dict(state["resource_usage"]["limits"])
        self._apply_fair_shortlist(questions, prov_entries, limits.max_questions_discussed)

        state["candidate_questions"] = questions
        state["active_hypotheses"] = active_hyps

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
            ("\n".join(md_lines) + "\n").encode("utf-8"),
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

    def _settled_pre_data_attestations(self) -> set[str]:
        attested: set[str] = set()
        for dec in self.ledgers.read_all("decisions"):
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

        attested_pre = self._settled_pre_data_attestations()
        all_parsed: list[dict[str, Any]] = []
        for agent, cycle_id, fpath in sources:
            if not fpath.is_file():
                continue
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
                    canon_s = json.dumps(obj_m, sort_keys=True, ensure_ascii=False)
                    seen_canonical_json.add(canon_s)
                    json_objects.append(obj_m)
                    decoded_spans.append((abs_start, abs_start + rel_end))
                except json.JSONDecodeError:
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
                canon_f = json.dumps(obj_f, sort_keys=True, ensure_ascii=False)
                if canon_f not in seen_canonical_json:
                    seen_canonical_json.add(canon_f)
                    json_objects.append(obj_f)
            except json.JSONDecodeError:
                continue

        if not json_objects:
            stripped_all = text.strip()
            if stripped_all.startswith(("{", "[")):
                try:
                    obj_b, _ = decoder.raw_decode(stripped_all)
                    json_objects.append(obj_b)
                except json.JSONDecodeError:
                    pass

        collected_json_cands: list[dict[str, Any]] = []
        seen_sids: set[str] = set()
        explicit_json_keep: str | None = None
        declared_expected_count = 0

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
                        continue
                    t_raw = str(item.get("title") or "").strip()
                    q_raw = str(item.get("question") or item.get("question_text") or "").strip()
                    e_raw = str(item.get("estimand") or "").strip()
                    if not t_raw and not q_raw and not e_raw:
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

        if collected_json_cands:
            if declared_expected_count > len(collected_json_cands):
                for c_rec in collected_json_cands:
                    c_rec["parse_warning"] = (
                        f"PARSE_INCOMPLETE({len(collected_json_cands)}/{declared_expected_count})"
                    )
            return collected_json_cands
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
            start = m.end()
            end = raw_matches[idx + 1].start() if (idx + 1) < len(raw_matches) else len(text)
            body = text[start:end].strip()
            fields = _extract_markdown_kv_fields(body)
            # Short unpadded C1/Q1 (group 4) requires >=1 structured KV field so '### C4: grass' prose never false-matches!
            if m.group(4) and not fields:
                continue
            valid_md_blocks.append((m, body, fields))

        if valid_md_blocks:
            md_ideas: list[dict[str, Any]] = []
            for idx, (m, body, fields) in enumerate(valid_md_blocks, start=1):
                raw_tag = (m.group(1) or m.group(2) or m.group(3) or m.group(4) or f"C{idx:02d}").strip().upper()
                raw_tag = re.sub(r"[\s\-]+", "_", raw_tag.lstrip("#"))
                if raw_tag.isdigit():
                    raw_tag = f"C{int(raw_tag):02d}"
                heading_title = (m.group(5) or "").strip().strip("*").strip()
                if heading_title.startswith("<") and heading_title.endswith(">"):
                    heading_title = ""
                if heading_title:
                    fields.setdefault("title", heading_title)
                if "SPARK" in raw_tag:
                    fields.setdefault("maturity", MaturityTier.SPARK.value)
                if not fields.get("title") and not fields.get("question_text") and not fields.get("estimand"):
                    continue
                sid = f"{agent}:{raw_tag}" if cycle_id == 1 else f"{agent}\x40c{cycle_id}:{raw_tag}"
                if sid in seen_sids:
                    sid = f"{sid}_{idx}"
                seen_sids.add(sid)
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
            if md_ideas:
                return md_ideas

        # 3. Accept standalone exact KEEP declaration line ONLY (never matching '"...KEEP" was considered but rejected')
        keep_line_re = re.compile(
            r"^(?:no_new_question_keep|no\s+new\s+question\s+needed(?:\s*[\-—:]+\s*keep(?:\s+existing(?:\s+study)?\s+design)?)?\.?)$",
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

        # 4. Fallback single-proposal conservation flagged PARSE_INCOMPLETE (downgraded to SPARK)
        first_line = next((ln.strip("# -*\t") for ln in text.splitlines() if ln.strip()), f"{agent} proposal")
        fb_rec = _normalize_parsed_idea_dict(
            f"{prefix}01",
            agent,
            cycle_id,
            {"title": first_line[:100], "question_text": first_line[:240], "maturity": MaturityTier.SPARK.value},
            fallback_body=text,
            attested_pre_data_ids=attested_ids,
        )
        fb_rec["parse_warning"] = "PARSE_INCOMPLETE_FALLBACK"
        return [fb_rec]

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
                    "protected_lanes": [MaturityTier.SPARK.value] if idea["maturity"] == MaturityTier.SPARK.value else [],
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

        sg = _try_import_safeguards()
        if sg is not None and hasattr(sg, "check_idea_conservation"):
            ideas_for_sg = [{**item, "source_idea_id": item["source_id"]} for item in parsed_ideas]
            prov_for_sg = [
                {
                    **p,
                    "source_idea_id": p["source_id"],
                    "question_ids": p.get("mapped_question_ids") or [],
                    "relation": "SPLIT_FROM" if p.get("split_from") else p.get("disposition", "MAPPED"),
                }
                for p in prov_entries
            ]
            sg.check_idea_conservation(ideas_for_sg, questions, prov_for_sg, raise_on_error=True)

    def _apply_fair_shortlist(
        self,
        questions: list[dict[str, Any]],
        prov_entries: list[dict[str, Any]],
        max_slots: int,
    ) -> None:
        """Reserve >=1 per frozen proposal + 1 informative-null + 1 contested/high-risk slot (D29)."""
        if not questions:
            return
        cap = max(1, int(max_slots))
        shortlisted: list[str] = []
        q_by_id = {q["question_id"]: q for q in questions}

        # 1. Per-proposal voice reservation (at least 1 eligible idea from each frozen agent proposal, A-P2-17)
        proposals_seen: list[str] = []
        for p in prov_entries:
            ag = str(p.get("agent", ""))
            if ag in {"gemini", "claude", "codex"} and ag not in proposals_seen:
                proposals_seen.append(ag)
        cap = max(cap, len(proposals_seen))

        for ag in proposals_seen:
            if len(shortlisted) >= cap:
                break
            ag_qids = [
                qid
                for p in prov_entries
                if p.get("agent") == ag
                for qid in (p.get("mapped_question_ids") or [])
                if qid in q_by_id
            ]
            if not ag_qids:
                continue
            already = next((qid for qid in ag_qids if qid in shortlisted), None)
            chosen_qid = already or ag_qids[0]
            if chosen_qid not in shortlisted:
                shortlisted.append(chosen_qid)
            if "PER_PROPOSAL_VOICE" not in q_by_id[chosen_qid]["protected_lanes"]:
                q_by_id[chosen_qid]["protected_lanes"].append("PER_PROPOSAL_VOICE")

        # 2. Informative-null reservation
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

        # 3. Contested / high-risk / SPARK reservation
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

        # 4. Fill remaining budget slots in stable order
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

        forbidden_tokens, private_numbers, rare_tuples = self._build_query_privacy_filters(cfg)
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

        for q in shortlisted:
            qid = q["question_id"]
            # B12: Build generic construct terms from estimand & mechanism (excluding forbidden/site proper nouns)
            generic_source = f"{q.get('estimand', '')} {q.get('mechanism_summary', '')}"
            raw_words = re.findall(r"[A-Za-z\u4e00-\u9fff]{4,}", generic_source)
            constructs = [
                w.lower()
                for w in raw_words
                if w.lower() not in forb_lower and not (w[0].isupper() and w[1:].islower() and w.isascii())
            ][:4]
            if not constructs:
                constructs = ["ecological", "mechanism"]

            registers = (
                ("subfield", build_construct_only_query(constructs, register="subfield")),
                ("quantitative", build_construct_only_query(constructs, register="quantitative")),
                ("physical_process", build_construct_only_query(constructs, register="physical_process")),
                ("REVERSE_NOVELTY_KILLER", build_construct_only_query(constructs, ["contradiction", "null", "artifact"])),
            )
            allowed_queries: list[str] = []
            for reg_name, q_str in registers:
                ok, reason = screen_query(q_str, forbidden_tokens, private_numbers, rare_tuples)
                # B5: Never log executed=True unless a real search receipt exists for that screened query!
                query_executed = bool(ok and q_str in search_receipts)
                self.ledgers.append_query(
                    query=q_str,
                    allowed=ok,
                    reason=reason,
                    question_id=qid,
                    register=reg_name,
                    executed=query_executed,
                    route=str(search_receipts.get(q_str) or "offline_screened_only"),
                )
                if ok:
                    allowed_queries.append(f"[{reg_name}] {q_str}")

            q_lit = [r for r in supplied_records if r.get("question_id") in {None, qid}]
            if not q_lit:
                q["literature_status"] = "LITERATURE_UNAVAILABLE"
                q["originality_status"] = "UNVERIFIED"
            else:
                q["literature_status"] = "SCREENED"

            novelty_veto = False
            max_depth = "NONE"
            for rec in q_lit:
                depth = str(rec.get("reading_depth", "RECORD-ONLY")).upper().replace("_", "-")
                if depth not in READING_DEPTHS_4:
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
                    if self._validate_novelty_stop_fulltext(rec, q):
                        novelty_veto = True
                        conflict_lines.append(
                            f"- `{qid}` FULL-TEXT verified prior solution: {rec.get('title')} ({rec_id})"
                        )
                    else:
                        conflict_lines.append(
                            f"- `{qid}` unverified novelty challenge (insufficient depth `{depth}` or missing quote_verified; veto blocked): {rec.get('title')}"
                        )

            if novelty_veto:
                q["originality_status"] = "SOLVED_IN_FULLTEXT"
                q["verdict"] = CandidateVerdict.STOP.value
            elif q_lit:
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
        forbidden = {str(x) for x in (cfg.get("forbidden_query_tokens") or []) if str(x).strip()}
        for fpath in self.workspace.iter_raw_files():
            stem = fpath.stem
            if len(stem) >= 4 and stem.lower() not in {"data", "soil", "flux", "plot", "site", "readme"}:
                forbidden.add(stem)

        # B12: Load unit IDs from holdout_sealed.json and materialized discovery partition tables
        unit_col_hint: str | None = None
        sealed_path = self.workspace.workspace_root / "_internal" / "partitions" / "holdout_sealed.json"
        if sealed_path.is_file():
            try:
                sm = json.loads(sealed_path.read_text(encoding="utf-8"))
                unit_col_hint = str(sm.get("unit_column") or "").strip() or None
                for uid in list(sm.get("holdout_units") or []) + list(sm.get("holdout_canon_units") or []):
                    u_str = str(uid).strip()
                    if len(u_str) >= 2 and not u_str.isdigit():
                        forbidden.add(u_str)
            except (OSError, json.JSONDecodeError):
                pass

        part_dir = self.workspace.workspace_root / "_internal" / "partitions" / "discovery"
        if part_dir.is_dir():
            for p_csv in sorted(part_dir.rglob("*.csv")):
                try:
                    with p_csv.open("r", encoding="utf-8", errors="replace", newline="") as fh:
                        reader = csv.DictReader(fh)
                        headers = reader.fieldnames or []
                        target_h = next(
                            (
                                h
                                for h in headers
                                if (unit_col_hint and h.strip().casefold() == unit_col_hint.casefold())
                                or h.strip().lower().endswith("_id")
                            ),
                            None,
                        )
                        if target_h:
                            for row_i, row in enumerate(reader):
                                if row_i >= 500:
                                    break
                                u_str = str(row.get(target_h) or "").strip()
                                if len(u_str) >= 2 and not u_str.isdigit():
                                    forbidden.add(u_str)
                except OSError:
                    continue

        priv_nums = {str(x) for x in (cfg.get("private_dataset_numbers") or []) if str(x).strip()}
        brief_path = self.workspace.workspace_root / "01_DATA_ASSETS" / "FACTS_ONLY_BRIEF.md"
        if brief_path.is_file():
            try:
                btxt = brief_path.read_text(encoding="utf-8")
                for n_match in re.findall(r"\b\d+\.\d{2,}\b", btxt):
                    if len(n_match.replace(".", "")) >= 4:
                        priv_nums.add(n_match)
            except OSError:
                pass
        rare_tuples = [
            {str(item) for item in tup if str(item).strip()}
            for tup in (cfg.get("rare_identifying_tuples") or [])
            if isinstance(tup, (list, set, tuple))
        ]
        return forbidden, priv_nums, rare_tuples

    def _validate_novelty_stop_fulltext(self, rec: dict[str, Any], q_record: dict[str, Any]) -> bool:
        sg = _try_import_safeguards()
        if sg is not None and hasattr(sg, "validate_novelty_stop_fulltext"):
            out = sg.validate_novelty_stop_fulltext([rec], target_estimand=q_record.get("estimand"))
            if isinstance(out, tuple) and len(out) >= 1:
                return bool(out[0])
            if isinstance(out, bool):
                return out

        return (
            str(rec.get("reading_depth", "")).upper() == "FULL-TEXT"
            and bool(str(rec.get("verified_identifier") or rec.get("doi") or rec.get("url") or "").strip())
            and bool(rec.get("quote_verified") is True)
            and bool(str(rec.get("verified_quote", "")).strip())
            and bool(rec.get("estimand_matches", True))
        )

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
        budget_held_by_pi = self._is_decision_d_held_by_pi()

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

            # N1: Freeze an immutable copy of q in turn_cache so packet_sha256 NEVER drifts across host_bridge resumes!
            frozen_q_key = f"_FROZEN_Q_{qid}"
            if isinstance(turn_cache.get(frozen_q_key), dict):
                q_frozen = copy.deepcopy(turn_cache[frozen_q_key])
            else:
                q_frozen = copy.deepcopy(q)
                turn_cache[frozen_q_key] = copy.deepcopy(q_frozen)
                self._save_turn_cache("phase5_turn_cache.json", turn_cache)

            pending_mvt_text: str | None = None
            pending_nc_dict: dict[str, Any] | None = None
            pending_decision_rule: str | None = None
            pending_binding: dict[str, str] = {}

            all_roles = ("ADVOCATE", "SKEPTIC", "METHOD_VERIFIER")
            roles = (
                all_roles[: min(3, max(2, len(active_agents)))]
                if limits.mode == "Quick"
                else all_roles
            )
            role_assignment: list[tuple[str, str, bool]] = []
            for r_i, role_name in enumerate(roles):
                ag = active_agents[(q_idx + r_i) % len(active_agents)]
                same_model_role = len(active_agents) < 3 and any(a == ag for _, a, _ in role_assignment)
                role_assignment.append((role_name, ag, same_model_role))

            stored_stances: dict[tuple[str, str], str] = {}
            agent_primary_stance: dict[str, str] = {}
            prior_statements: list[dict[str, Any]] = []
            q_hyps = [h for h in state.get("active_hypotheses", []) if h.get("question_id") == qid]
            all_ev_records = self.ledgers.read_all("evidence")
            q_ev_records = [ev for ev in all_ev_records if ev.get("question_id") in {None, qid}]
            known_ev_ids: set[str] = {
                str(ev.get("record_id") or ev.get("claim_id"))
                for ev in all_ev_records
                if (ev.get("record_id") or ev.get("claim_id"))
            }
            seen_evidence_ids: set[str] = set()
            last_seen_rev_by_slot: dict[tuple[str, str], int] = {}
            current_max_ev_seq = max(
                (int(ev.get("ledger_seq", i + 1)) for i, ev in enumerate(all_ev_records)),
                default=0,
            )
            structured_test_step_done = False
            dispute_open = False

            q_heading = q_frozen.get("title") or q_frozen.get("question_text") or q_frozen.get("question") or qid
            cross_review_lines.append(f"## `{qid}` — {q_heading}")

            for rnd in range(1, max_rounds + 1):
                round_new_evidence: set[str] = set()
                for role_name, ag, same_role in role_assignment:
                    live_turn_agents = self.registry.get_active_discovery_agents()
                    if ag not in live_turn_agents and live_turn_agents:
                        ag = live_turn_agents[0]
                        same_role = True
                    slot_key = (ag, role_name)
                    tid = f"P5_{qid}_R{rnd}_{role_name}"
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
                    cached_entry = turn_cache.get(tid)

                    if isinstance(cached_entry, dict) and cached_entry.get("packet_sha256") == pkt_sha:
                        raw_out_txt = str(cached_entry.get("output_text") or "")
                        self.scheduler.mark_completed(tid, state=state)
                    else:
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
                            res = self.registry.run_task(ag, task)
                            self._record_agent_session(state, task, res)
                        finally:
                            self.workspace.cleanup_staging_dir(staging)

                        if res.status in _UNCHARGED_UNAVAILABLE_STATUSES:
                            fb_agents = self.registry.get_active_discovery_agents()
                            if fb_agents and fb_agents[0] != ag:
                                ag = fb_agents[0]
                                same_role = True
                                slot_key = (ag, role_name)
                                node.assigned_agent = ag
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
                                    res = self.registry.run_task(ag, fb_task)
                                    self._record_agent_session(state, fb_task, res)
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
                        turn_cache[tid] = {"packet_sha256": pkt_sha, "output_text": raw_out_txt}
                        self._save_turn_cache("phase5_turn_cache.json", turn_cache)
                        self.scheduler.mark_completed(tid, state=state)

                    turn = _parse_debate_turn(raw_out_txt, default_role=role_name)
                    verified_ev_ids = [eid for eid in turn["evidence_ids"] if eid in known_ev_ids]
                    new_ev_ids = {eid for eid in verified_ev_ids if eid not in seen_evidence_ids}
                    round_new_evidence |= new_ev_ids
                    seen_evidence_ids |= new_ev_ids
                    if turn["discriminating_test"]:
                        pending_mvt_text = turn["discriminating_test"]

                    # N5: Never fabricate a role-based stance when agent output lacks an explicit valid stance token!
                    cur_stance = turn["stance"]
                    role_tag = " [SAME_MODEL_ROLE]" if same_role else ""
                    if cur_stance is None:
                        last_seen_rev_by_slot[slot_key] = current_max_ev_seq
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

                    last_seen_rev_by_slot[slot_key] = current_max_ev_seq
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
                        cand_verifier = (
                            role_assignment[2][1]
                            if len(role_assignment) >= 3
                            else active_agents[(q_idx + len(role_assignment)) % len(active_agents)]
                        )
                        verifier_ag = cand_verifier if cand_verifier in active_agents else active_agents[0]
                        td_tier = self._provider_consent_tier(verifier_ag, cfg)
                        td_tid = f"P5_{qid}_MANDATORY_TEST_DESIGN"
                        td_node = DAGNode(
                            task_id=td_tid,
                            phase=PhaseId.PHASE_5_DISCUSSION.value,
                            task_type="MANDATORY_TEST_DESIGN",
                            assigned_agent=verifier_ag,
                            role="METHOD_VERIFIER",
                            question_id=qid,
                        )
                        self.scheduler.add_node(td_node)
                        ev_td_pkt = (
                            _strip_numeric_aggregates_from_tests(q_ev_records)
                            if td_tier == ConsentTier.BRIEF_ONLY.value
                            else q_ev_records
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
                        td_cached = turn_cache.get(td_tid)
                        td_out_txt: str | None = None

                        if isinstance(td_cached, dict) and td_cached.get("packet_sha256") == td_sha:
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
                                    res_td = self.registry.run_task(verifier_ag, td_task)
                                    self._record_agent_session(state, td_task, res_td)
                                finally:
                                    self.workspace.cleanup_staging_dir(staging)

                                if res_td.status in _UNCHARGED_UNAVAILABLE_STATUSES:
                                    fb_td_agents = self.registry.get_active_discovery_agents()
                                    if fb_td_agents and fb_td_agents[0] != verifier_ag:
                                        verifier_ag = fb_td_agents[0]
                                        td_node.assigned_agent = verifier_ag
                                        td_tier = self._provider_consent_tier(verifier_ag, cfg)
                                        ev_td_pkt = (
                                            _strip_numeric_aggregates_from_tests(q_ev_records)
                                            if td_tier == ConsentTier.BRIEF_ONLY.value
                                            else q_ev_records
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
                                            res_td = self.registry.run_task(verifier_ag, fb_td_task)
                                            self._record_agent_session(state, fb_td_task, res_td)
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
                                    turn_cache[td_tid] = {"packet_sha256": td_sha, "output_text": td_out_txt}
                                    self._save_turn_cache("phase5_turn_cache.json", turn_cache)
                                    self.scheduler.mark_completed(td_tid, state=state)
                                else:
                                    self.scheduler.mark_completed(td_tid, absent_recorded=True, state=state)

                        if td_out_txt:
                            parsed_td = _try_extract_json_dict(td_out_txt)
                            if isinstance(parsed_td, dict):
                                nc_cand = parsed_td.get("NEGATIVE_CONTROL") or parsed_td.get("negative_control")
                                if isinstance(nc_cand, dict):
                                    pending_nc_dict = nc_cand
                                dec_r = parsed_td.get("DECISION_RULE") or parsed_td.get("decision_rule")
                                if dec_r:
                                    pending_decision_rule = str(dec_r).strip()
                                for b_key in ("table_name", "driver_col", "response_col", "target_level"):
                                    b_val = parsed_td.get(b_key) or parsed_td.get(b_key.upper())
                                    if isinstance(b_val, str) and b_val.strip():
                                        pending_binding[b_key] = b_val.strip()
                            pending_mvt_text = td_out_txt.strip()[:400]
                            structured_test_step_done = True
                            cross_review_lines.append(
                                f"- Mandatory test-design step (`{verifier_ag}`): {pending_mvt_text}"
                            )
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
                disagreements = [d for d in disagreements if d.get("question_id") != qid]
                est_ref = q.get("estimand_id") or q.get("estimand") or qid
                disagreements.append(
                    {
                        "disagreement_id": f"DIS_{qid}",
                        "question_id": qid,
                        "topic": f"Identifiability and competing mechanism wedge on {est_ref}",
                        "agent_positions": pos_map,
                        "settling_test_id": f"TST_{qid}_01",
                        "status": "OPEN",
                    }
                )
            cross_review_lines.append("")

        state["unresolved_disagreements"] = disagreements
        base_disc = self.workspace.workspace_root / "04_SCIENTIFIC_DISCUSSION"
        atomic_write_bytes(base_disc / "CROSS_REVIEW.md", ("\n".join(cross_review_lines) + "\n").encode("utf-8"))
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
    ) -> bool:
        sg = _try_import_safeguards()
        if sg is not None and hasattr(sg, "validate_stance_shift"):
            ev_ledger = [
                {
                    "evidence_id": ev.get("record_id") or ev.get("claim_id"),
                    "revision": ev.get("ledger_seq", idx + 1),
                    "question_id": ev.get("question_id"),
                }
                for idx, ev in enumerate(self.ledgers.read_all("evidence"))
            ]
            res = sg.validate_stance_shift(
                position_before,
                position_after,
                cited_evidence_ids=new_evidence_ids,
                evidence_ledger=ev_ledger,
                last_seen_revision=last_seen_revision,
                logical_defect=logical_defect,
                question_id=question_id,
            )
            if isinstance(res, dict) and "accepted" in res:
                return bool(res["accepted"])
        if isinstance(logical_defect, dict):
            has_def = bool(str(logical_defect.get("contradicted_premise") or logical_defect.get("explanation") or "").strip())
        else:
            has_def = bool(logical_defect and len(str(logical_defect).strip()) >= 4)
        return bool(has_def)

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
        allow_exec = bool(cfg.get("allow_pilot_execution", False))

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

            prior_q_tests = self.ledgers.get_family_tests(qid)
            next_t_num = len(prior_q_tests) + 1
            test_id = f"TST_{qid}_{next_t_num:02d}"
            parent_tid = str(prior_q_tests[-1].get("test_id")) if prior_q_tests else None

            raw_nc = q.get("negative_control")
            nc_spec: NegativeControlSpec | None = None
            if isinstance(raw_nc, dict):
                t_thr = str(raw_nc.get("target_threat") or "").strip()
                u_perm = str(
                    raw_nc.get("unit_of_permutation_or_comparison")
                    or raw_nc.get("unit")
                    or ""
                ).strip()
                e_sig = str(raw_nc.get("expected_bias_signature") or "").strip()
                if t_thr and u_perm and e_sig:
                    nc_spec = NegativeControlSpec(
                        target_threat=t_thr,
                        unit_of_permutation_or_comparison=u_perm,
                        expected_bias_signature=e_sig,
                    )
            if nc_spec is None:
                # A-P1-20: Never invent a negative control in the coordinator; mark SPEC_INCOMPLETE
                q["pilot_screening_status"] = "SPEC_INCOMPLETE"
                plan_lines.extend(
                    [
                        f"## `{qid}` — Skipped (`SPEC_INCOMPLETE`)",
                        "- Candidate lacks agent-specified structured `negative_control` (target_threat, unit_of_permutation_or_comparison, expected_bias_signature).",
                        "",
                    ]
                )
                continue

            hyp_text = str(q.get("mechanism_summary") or q.get("question_text") or est_text).strip()
            exp_obs = str(q.get("prediction_wedge") or f"Contrast on {est_text}").strip()
            dec_rule = str(
                q.get("phase5_decision_rule")
                or q.get("mvt_and_negative_control")
                or "Focal wedge exceeds unit-permuted negative control without algebraic circularity"
            ).strip()

            est_id_val = q.get("estimand_id") or f"EST_{qid}"
            spec = PilotTestSpec(
                test_id=test_id,
                question_id=qid,
                hypothesis=hyp_text,
                competing_explanations=[
                    h["statement"] for h in state.get("active_hypotheses", []) if h.get("question_id") == qid
                ]
                or ["H0: structural or sampling baseline"],
                expected_observations=exp_obs,
                primary_metric=f"Natural-unit contrast on {est_id_val}",
                data_requirements=["discovery_partition_tables"],
                negative_control=nc_spec,
                validation_design=f"Discovery-only screening holding out locked validation units ({unit_name})",
                resource_cost="<=60s CPU pure stdlib Python",
                stop_condition="Refute or reframe if unit-permuted null reproduces focal contrast or variance collapses",
                parent_test_id=parent_tid,
                partition="discovery",
                estimand_version=int(q.get("estimand_version", 1)),
                decision_rule=dec_rule,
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

            pilot_binding = self._resolve_discovery_pilot_binding(q, unit_name)
            tests_run += 1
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

            # D36: Phase 6 max label is strictly SURVIVED_PILOT_SCREENING (never CONFIRMED!)
            if outcome_label in {"CONFIRMED", "CONFIRMED_WITHIN_SCOPE"}:
                outcome_label = "SURVIVED_PILOT_SCREENING"

            q["pilot_screening_status"] = outcome_label
            q["pilot_estimand_version"] = int(q.get("estimand_version", 1))
            plan_lines.extend(
                [
                    f"## `{test_id}` (`{qid}`, `estimand_version={spec.estimand_version}`)",
                    f"- **Partition**: `{spec.partition}` | **Outcome Label**: `{outcome_label}`",
                    f"- **Negative Control Unit**: `{nc_spec.unit_of_permutation_or_comparison}`",
                    f"- **Decision Rule**: {spec.decision_rule}",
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
        if sg is not None and hasattr(sg, "validate_pilot_spec_15"):
            res = sg.validate_pilot_spec_15(
                spec,
                study_independent_unit=study_independent_unit,
                phase=6,
                decision_f_approved=False,
            )
            if isinstance(res, tuple) and len(res) >= 2:
                return bool(res[0]), list(res[1])
        return True, []

    def _resolve_discovery_pilot_binding(
        self,
        q: dict[str, Any],
        unit_name: str,
    ) -> dict[str, str]:
        """Resolve explicit discovery column/level bindings when uniquely determined by q + schema (R2-P0-4)."""
        table_name = str(q.get("table_name") or "").strip()
        driver_col = str(q.get("driver_col") or "").strip()
        response_col = str(q.get("response_col") or "").strip()
        target_level = str(q.get("target_level") or "").strip()

        q_prose = " ".join(
            str(q.get(k) or "")
            for k in ("estimand", "question_text", "question", "title", "prediction_wedge", "mvt_and_negative_control")
        ).lower()

        if target_level not in {"within_unit", "between_unit"}:
            if "within-" in q_prose or "within " in q_prose:
                target_level = "within_unit"
            elif "between-" in q_prose or "between " in q_prose or "across " in q_prose:
                target_level = "between_unit"
            else:
                target_level = ""

        if table_name and driver_col and response_col and target_level:
            return {
                "table_name": table_name,
                "unit_column": unit_name,
                "driver_col": driver_col,
                "response_col": response_col,
                "target_level": target_level,
            }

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

        id_skip = {
            u_low,
            "id",
            "plot_id",
            "site_id",
            "block_id",
            "unit_id",
            "station_id",
            "watershed_id",
            "catchment_id",
            "sample_id",
            "row_id",
            "record_id",
            "rep",
            "replicate",
            "index",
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
            if h.lower() not in id_skip and not h.lower().endswith("_id") and not h.lower().startswith("id_")
        ]
        if len(meas_cols) < 2:
            return {}

        unit_suffix_noise = {"degc", "mg", "kg", "ha", "yr", "m2", "cm", "mm", "pct", "val", "num"}
        concept_synonyms: dict[str, tuple[str, ...]] = {
            "tair": ("warming", "temperature", "air temperature", "thermal"),
            "temp": ("warming", "temperature", "thermal"),
            "soil_temp": ("warming", "temperature", "soil temperature"),
            "resp": ("respiration", "efflux", "co2"),
            "no3": ("nitrate", "leaching"),
            "nh4": ("ammonium",),
            "swc": ("moisture", "drought", "water"),
            "moist": ("moisture", "drought"),
            "biom": ("biomass", "growth", "production"),
            "flux": ("flux", "respiration", "exchange"),
        }

        def _col_matches_text(col: str, text_seg: str) -> bool:
            cl = col.lower()
            if cl in text_seg:
                return True
            parts = [p for p in re.split(r"[^a-z0-9]+", cl) if len(p) >= 3 and p not in unit_suffix_noise]
            for pt in parts:
                if pt in text_seg:
                    return True
                for syn in concept_synonyms.get(pt, ()):
                    if syn in text_seg:
                        return True
            for syn in concept_synonyms.get(cl, ()):
                if syn in text_seg:
                    return True
            return False

        est_low = str(q.get("estimand") or "").lower()
        if not (driver_col and response_col):
            # Case 1: "slope of <Y> on <X>"
            m_of_on = re.search(r"slope\s+of\s+(.+?)\s+on\s+(.+)", est_low)
            if m_of_on:
                y_seg, x_seg = m_of_on.group(1), m_of_on.group(2)
                y_hits = [c for c in meas_cols if _col_matches_text(c, y_seg)]
                x_hits = [c for c in meas_cols if _col_matches_text(c, x_seg) and c not in y_hits]
                if len(y_hits) == 1 and len(x_hits) == 1:
                    response_col, driver_col = y_hits[0], x_hits[0]

        if not (driver_col and response_col):
            # Case 2: "<X> slope ... on <Y>" or "does <X> shift/alter/increase <Y>"
            m_on = re.search(r"\bon\s+([a-z0-9_\-\s]+)", est_low)
            if m_on:
                y_seg = m_on.group(1)
                x_seg = est_low[: m_on.start()] + " " + str(q.get("question_text") or q.get("question") or "").lower()
                y_hits = [c for c in meas_cols if _col_matches_text(c, y_seg)]
                x_hits = [c for c in meas_cols if _col_matches_text(c, x_seg) and c not in y_hits]
                if len(y_hits) == 1 and len(x_hits) == 1:
                    response_col, driver_col = y_hits[0], x_hits[0]
                elif len(y_hits) == 1 and len(meas_cols) == 2:
                    other = [c for c in meas_cols if c != y_hits[0]][0]
                    if _col_matches_text(other, q_prose):
                        response_col, driver_col = y_hits[0], other

        if not (driver_col and response_col) and len(meas_cols) == 2:
            c0_hit = _col_matches_text(meas_cols[0], q_prose)
            c1_hit = _col_matches_text(meas_cols[1], q_prose)
            if c0_hit and c1_hit:
                pos0 = min(
                    (q_prose.find(tok) for tok in re.split(r"[^a-z0-9]+", meas_cols[0].lower()) if len(tok) >= 3 and tok in q_prose),
                    default=0,
                )
                pos1 = min(
                    (q_prose.find(tok) for tok in re.split(r"[^a-z0-9]+", meas_cols[1].lower()) if len(tok) >= 3 and tok in q_prose),
                    default=1,
                )
                driver_col, response_col = (meas_cols[0], meas_cols[1]) if pos0 <= pos1 else (meas_cols[1], meas_cols[0])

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
            summary=f"Planned discovery screening pilot for {spec.question_id} (unexecuted).",
        )
        return label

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

        counter_lines = ["# Phase 7 Context-Stripped Independent Falsification Audit (D38/D39)", ""]
        alt_lines = ["# Serious Alternative Explanations & H0 Sufficiency Checks", ""]
        verif_lines = ["# Independent Falsification Verification Log", ""]
        evidence_rows: list[dict[str, Any]] = []

        prov_all = self.ledgers.read_all("provenance")
        existing_ev_all = self.ledgers.read_all("evidence")
        p7_cache = self._load_turn_cache("phase7_turn_cache.json")
        explicit_reaudit = question_ids is not None

        for q in targets:
            qid = q["question_id"]
            est_ver = int(q.get("estimand_version", 1))
            prior_same_ver_checks = (
                dict(q.get("falsification_checks"))
                if q.get("falsified_estimand_version") == est_ver and isinstance(q.get("falsification_checks"), dict)
                else {}
            )
            proposers = {
                str(p.get("agent"))
                for p in prov_all
                if qid in (p.get("mapped_question_ids") or [])
            }
            active_agents = self.registry.get_active_discovery_agents()
            ordered_falsifiers = [a for a in active_agents if a not in proposers] + [
                a for a in active_agents if a in proposers
            ]
            falsifier = ordered_falsifiers[0] if ordered_falsifiers else None

            raw_family_tests = self.ledgers.get_family_tests(qid)
            clean_code_map = self._collect_stripped_pilot_code(qid)
            looks_summary = self.ledgers.compute_epistemic_summary()
            q_hyps = [h for h in state.get("active_hypotheses", []) if h.get("question_id") == qid]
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

            tid = f"FALSIFY_{qid}_V{est_ver}"
            raw_cached_entry = p7_cache.get(tid)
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
                # N3: Reset GO/verdict & gates whenever falsification is incomplete so INV-03 never trips!
                target_q["falsification_completed"] = False
                target_q["falsified_estimand_version"] = None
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
                checks_10 = {
                    cname: {
                        "outcome": FalsificationCheckOutcome.CANNOT_DETERMINE.value,
                        "reason": "No authorized external agent available for independent falsification.",
                        "verified_proof": False,
                    }
                    for cname in PHASE7_CHECK_NAMES_10
                }
                _clear_unverified_verdict(q)
                q["falsification_checks"] = checks_10
                counter_lines.append(f"## `{qid}` (`estimand_version={est_ver}`) — UNAUDITED (No Active Agent)")
                counter_lines.append("")
                continue

            from_cache = False
            raw_p7_out: str | None = None
            if isinstance(cached_p7, dict) and cached_p7.get("packet_sha256") == pkt_sha and cached_p7.get("output_text"):
                raw_p7_out = str(cached_p7["output_text"])
                from_cache = True
                self.scheduler.mark_completed(tid, state=state)
            else:
                budget_blocked = False
                last_err_detail = "FAILED_UNAVAILABLE"
                for cand_idx, cand_falsifier in enumerate(ordered_falsifiers):
                    if cand_idx > 0:
                        falsifier = cand_falsifier
                        fals_tier, pkt, pkt_sha = _build_p7_for_agent(falsifier)
                        node.assigned_agent = falsifier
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
                        res = self.registry.run_task(falsifier, task)
                        self._record_agent_session(state, task, res, is_falsification=True)
                    finally:
                        self.workspace.cleanup_staging_dir(staging)

                    if res.status == TaskStatus.AWAITING_HOST.value:
                        p7_cache[tid] = {"packet_sha256": pkt_sha, "replication_id": rep_id, "output_text": None}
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
                        raw_p7_out = res.output_text
                        p7_cache[tid] = {"packet_sha256": pkt_sha, "replication_id": rep_id, "output_text": raw_p7_out}
                        self._save_turn_cache("phase7_turn_cache.json", p7_cache)
                        break
                    last_err_detail = res.error_detail or res.status
                    if res.status in _UNCHARGED_UNAVAILABLE_STATUSES and (cand_idx + 1) < len(ordered_falsifiers):
                        continue
                    break

                if raw_p7_out is None:
                    if budget_blocked:
                        self.scheduler.mark_completed(tid, absent_recorded=True, state=state)
                    else:
                        self.scheduler.mark_failed(tid, last_err_detail, state=state)
                    _clear_unverified_verdict(q)
                    continue

            checks_10, parsed_count = self._parse_and_classify_phase7_checks_with_count(raw_p7_out)
            if parsed_count == 0:
                self.scheduler.mark_failed(tid, "FAILED_UNPARSEABLE_PHASE7_OUTPUT", state=state)
                _clear_unverified_verdict(q)
                q["falsification_checks"] = checks_10
                continue

            # B10: Proven FAIL_FATAL on the same estimand_version cannot be erased by re-rolling Phase 7!
            for cname, prev_c in prior_same_ver_checks.items():
                if (
                    isinstance(prev_c, dict)
                    and prev_c.get("outcome") == FalsificationCheckOutcome.FAIL_FATAL.value
                    and prev_c.get("verified_proof") is True
                ):
                    checks_10[cname] = dict(prev_c)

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

            counter_lines.append(f"## `{qid}` (`estimand_version={est_ver}`)")
            for cname, cval in checks_10.items():
                counter_lines.append(f"- **{cname}**: `{cval['outcome']}` — {cval.get('reason', '')}")
                if cval["outcome"] == FalsificationCheckOutcome.CONTESTED_FATAL.value:
                    dis_id = f"DIS_FALS_{qid}_{cname[:3]}"
                    existing_dis = state.setdefault("unresolved_disagreements", [])
                    existing_dis[:] = [d for d in existing_dis if d.get("disagreement_id") != dis_id]
                    existing_dis.append(
                        {
                            "disagreement_id": dis_id,
                            "question_id": qid,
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
                            "settling_test_id": f"VERIFY_{qid}_{cname[:3]}",
                            "status": "OPEN",
                        }
                    )
            counter_lines.append("")
            alt_lines.append(
                f"- `{qid}` H0 / abiotic check (`C09`): `{checks_10['C09_equal_power_h0_or_abiotic_rival_sufficiency']['outcome']}`"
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
                ev_id = str(existing_p7_ev.get("record_id") or existing_p7_ev.get("claim_id"))
            else:
                ev_id = self.ledgers.append_evidence(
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
                )
            evidence_rows.append(
                {
                    "evidence_id": ev_id,
                    "claim_id": f"CLM_{qid}_P7",
                    "question_id": qid,
                    "estimand_version": est_ver,
                    "data_status": d_status,
                    "evidence_source": e_source,
                    "test_status": t_status,
                    "reproduction_scope": "discovery_partition_only",
                }
            )

        base_f = self.workspace.workspace_root / "06_FALSIFICATION"
        atomic_write_bytes(base_f / "COUNTEREXAMPLES.md", ("\n".join(counter_lines) + "\n").encode("utf-8"))
        atomic_write_bytes(base_f / "ALTERNATIVE_EXPLANATIONS.md", ("\n".join(alt_lines) + "\n").encode("utf-8"))
        atomic_write_bytes(base_f / "INDEPENDENT_VERIFICATION.md", ("\n".join(verif_lines) + "\n").encode("utf-8"))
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

    def _collect_stripped_pilot_code(self, qid: str) -> dict[str, str]:
        scripts_dir = self.workspace.workspace_root / "05_PILOT_EXPERIMENTS" / "scripts"
        if not scripts_dir.is_dir():
            return {}
        out: dict[str, str] = {}
        for py in sorted(scripts_dir.glob("*.py")):
            if qid.lower() in py.name.lower():
                raw = py.read_text(encoding="utf-8", errors="replace")
                out[py.name] = strip_code_comments_and_docstrings(raw)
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
        """Parse Phase 7 structured JSON fail-closed: missing/unparseable checks -> CANNOT_DETERMINE (A-P0-1)."""
        parsed_payload: Any = None
        decoder = json.JSONDecoder()
        for fmatch in re.finditer(r"```[A-Za-z0-9_-]*\s*(.*?)\s*```", raw_output, re.DOTALL):
            snippet = fmatch.group(1).strip()
            if not snippet or snippet[0] not in "{[":
                continue
            try:
                cand, _ = decoder.raw_decode(snippet)
                if isinstance(cand, (dict, list)):
                    parsed_payload = cand
                    break
            except json.JSONDecodeError:
                continue

        if parsed_payload is None:
            for bmatch in re.finditer(r"[\{\[]", raw_output):
                try:
                    cand, _ = decoder.raw_decode(raw_output[bmatch.start() :])
                    if isinstance(cand, dict) and (
                        "checks" in cand
                        or any(k in cand for k in ("C01", "1", PHASE7_CHECK_NAMES_10[0]))
                    ):
                        parsed_payload = cand
                        break
                    if isinstance(cand, list) and cand and isinstance(cand[0], dict):
                        parsed_payload = cand
                        break
                except json.JSONDecodeError:
                    continue

        raw_checks = parsed_payload.get("checks") if isinstance(parsed_payload, dict) else parsed_payload
        list_by_num: dict[int, dict[str, Any]] = {}
        checks_map: dict[str, Any] = {}
        if isinstance(raw_checks, list):
            for pos_idx, entry in enumerate(raw_checks, start=1):
                if isinstance(entry, dict):
                    raw_cnum = entry.get("check_number", entry.get("check_id", pos_idx))
                    m_num = re.search(r"\d+", str(raw_cnum))
                    cnum = int(m_num.group(0)) if m_num else pos_idx
                    list_by_num[cnum] = entry
        elif isinstance(raw_checks, dict):
            checks_map = raw_checks
        elif isinstance(parsed_payload, dict):
            checks_map = parsed_payload

        results: dict[str, dict[str, Any]] = {}
        sg = _try_import_safeguards()
        parsed_count = 0

        for idx, cname in enumerate(PHASE7_CHECK_NAMES_10, start=1):
            short_key = f"C{idx:02d}"
            alt_short = f"C{idx}"
            raw_entry = (
                list_by_num.get(idx)
                or checks_map.get(cname)
                or checks_map.get(short_key)
                or checks_map.get(alt_short)
                or checks_map.get(str(idx))
            )

            if isinstance(raw_entry, dict):
                parsed_count += 1
                finding_obj = dict(raw_entry)
                if not finding_obj.get("reproducible_calculation") and finding_obj.get("reproducible_evidence"):
                    finding_obj["reproducible_calculation"] = finding_obj["reproducible_evidence"]
            elif isinstance(raw_entry, str) and raw_entry.strip():
                parsed_count += 1
                finding_obj = {"outcome": raw_entry.strip().upper(), "reason": raw_entry.strip()}
            else:
                # Fail closed: NEVER default missing or unparseable checks to PASS or raw-prose substring hits!
                results[cname] = {
                    "outcome": FalsificationCheckOutcome.CANNOT_DETERMINE.value,
                    "reason": "Check missing or unparseable in Phase 7 structured output.",
                    "verified_proof": False,
                }
                continue

            if sg is not None and hasattr(sg, "classify_fatal_falsification"):
                norm_finding = sg.classify_fatal_falsification(finding_obj)
                results[cname] = {
                    "outcome": str(norm_finding["outcome"]),
                    "reason": str(finding_obj.get("reason") or ""),
                    "verified_proof": bool(norm_finding.get("proof_basis")),
                }
            else:
                has_proof = bool(
                    finding_obj.get("reproducible_calculation")
                    or finding_obj.get("mathematical_or_design_contradiction")
                )
                final_out = self._classify_fatal_bar(
                    str(finding_obj.get("outcome", "CANNOT_DETERMINE")).upper(),
                    has_proof,
                    str(finding_obj.get("reason", "")),
                )
                results[cname] = {
                    "outcome": final_out,
                    "reason": str(finding_obj.get("reason", "")),
                    "verified_proof": has_proof,
                }

        return results, parsed_count

    def _classify_fatal_bar(self, raw_outcome: str, has_proof: bool, reason: str) -> str:
        """D39: FAIL_FATAL requires reproducible calculation, verified FULL-TEXT source, or math/design contradiction."""
        sg = _try_import_safeguards()
        if sg is not None and hasattr(sg, "classify_fatal_falsification"):
            try:
                out = _call_flexible(
                    sg.classify_fatal_falsification,
                    claimed_outcome=raw_outcome,
                    has_reproducible_evidence=has_proof,
                    rationale=reason,
                )
                if isinstance(out, str) and out in {e.value for e in FalsificationCheckOutcome}:
                    return out
            except TypeError:
                pass

        if raw_outcome == FalsificationCheckOutcome.FAIL_FATAL.value and not has_proof:
            return FalsificationCheckOutcome.CONTESTED_FATAL.value
        return raw_outcome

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
        matrix_15_rows: list[dict[str, Any]] = []
        contested_qids: list[str] = []
        go_qids: list[str] = []

        for q in state.get("candidate_questions", []):
            qid = q["question_id"]
            if target_set is not None and qid not in target_set:
                continue

            synth_tid = f"SYNTH_{qid}"
            if synth_tid not in self.scheduler.nodes:
                self.scheduler.add_node(
                    DAGNode(
                        task_id=synth_tid,
                        phase=PhaseId.PHASE_8_SYNTHESIS.value,
                        task_type="PER_QUESTION_SYNTHESIS",
                        question_id=qid,
                    )
                )

            # D41: Per-question DAG synthesis — blocked Q001 never stalls sibling Q002!
            if qid in blocked_qids:
                dec_id = blocked_qids[qid]
                self.scheduler.block_branch_on_pi(dec_id, [synth_tid], state=state)
                continue

            if q.get("branch_status") == "HOLD: BUDGET":
                q["verdict"] = CandidateVerdict.HOLD.value
                self.scheduler.mark_completed(synth_tid, state=state)
                continue

            gates, verdict = self._evaluate_question_hard_gates(q)
            q["gates_g1_g4"] = gates
            # A-P0-12: Do NOT bump estimand_version or clear failed audits until a new estimand is actually proposed!
            q["verdict"] = verdict
            if verdict == CandidateVerdict.GO.value:
                go_qids.append(qid)

            checks = q.get("falsification_checks") or {}
            if any(
                isinstance(c, dict) and c.get("outcome") == FalsificationCheckOutcome.CONTESTED_FATAL.value
                for c in checks.values()
            ):
                contested_qids.append(qid)

            diag = self._compute_qualitative_diagnostics_11(q, state)
            q["diagnostics_d05_d15"] = diag
            self.scheduler.mark_completed(synth_tid, state=state)

            matrix_15_rows.append(
                {
                    "question_id": qid,
                    "estimand_version": q["estimand_version"],
                    "G1_construct_estimand_validity": gates["G1"],
                    "G2_artifact_turnover_separation": gates["G2"],
                    "G3_identifiability": gates["G3"],
                    "G4_falsification_survival": gates["G4"],
                    **diag,
                    "verdict": verdict,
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

        # A-P1-6: Exclude questions whose Decision C has already been settled in decisions.jsonl
        settled_dec_c_qids = self._settled_decision_c_qids()
        unsettled_contested_qids = [qid for qid in contested_qids if qid not in settled_dec_c_qids]

        # Raise Decision C on unresolved CONTESTED_FATAL; otherwise transition cleanly to READY_FOR_DECISION (D41)
        active_pending_ids = [
            d["decision_id"]
            for d in state.get("pending_pi_decisions", [])
            if isinstance(d, dict) and d.get("status", "PENDING") == "PENDING"
        ]
        if unsettled_contested_qids and not any(
            d.get("category") == DecisionCategory.DECISION_C.value
            and d.get("status", "PENDING") == "PENDING"
            for d in state.get("pending_pi_decisions", [])
        ):
            gov = self._get_pi_governance()
            dec_rec, _ = gov.raise_decision(
                state,
                category=DecisionCategory.DECISION_C,
                summary=f"候选问题 {', '.join(unsettled_contested_qids)} 存在未经复现实验或全文引文证实的否证争议（CONTESTED_FATAL）。",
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
            active_pending_ids.append(dec_rec.decision_id)
            artifacts.append("07_PI_DECISIONS/PENDING_DECISIONS.md")

        # A-P1-21: Handle unanimous NO_NEW_QUESTION_KEEP (0 candidate questions) cleanly
        if not state.get("candidate_questions") and any(
            p.get("disposition") == "NO_NEW_QUESTION_KEEP" for p in self.ledgers.read_all("provenance")
        ):
            state["existing_study_verdict"] = ExistingStudyVerdict.KEEP.value

        if active_pending_ids and not state.get("running_tasks"):
            state["project_status"] = ProjectStatus.WAITING_FOR_PI.value
            exit_code = EXIT_WAITING_FOR_PI
            state["next_actions"] = [
                "Review 07_PI_DECISIONS/PENDING_DECISIONS.md and reply via 'decide' or 'select'."
            ]
        else:
            state["project_status"] = ProjectStatus.READY_FOR_DECISION.value
            exit_code = EXIT_OK
            if state.get("existing_study_verdict") == ExistingStudyVerdict.KEEP.value and not state.get("candidate_questions"):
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
            f"Synthesized {len(matrix_15_rows)} unblocked question(s) ({len(go_qids)} GO, {len(blocked_qids)} still waiting on PI).",
        )

    def _settled_decision_c_qids(self) -> set[str]:
        settled: set[str] = set()
        for dec in self.ledgers.read_all("decisions"):
            if (
                str(dec.get("category", "")) == DecisionCategory.DECISION_C.value
                and str(dec.get("status", "")).upper() in {"SETTLED", "RESOLVED", "RECORDED"}
            ):
                for qid in dec.get("question_ids") or []:
                    if qid:
                        settled.add(str(qid))
        return settled

    def _questions_blocked_on_pi(self, state: dict[str, Any]) -> dict[str, str]:
        blocked_map: dict[str, str] = {}
        for dec in state.get("pending_pi_decisions", []):
            if isinstance(dec, dict) and dec.get("status", "PENDING") == "PENDING":
                did = str(dec.get("decision_id", ""))
                for qid in dec.get("question_ids", []):
                    if qid:
                        blocked_map[str(qid)] = did
        for blk in state.get("blocked_tasks", []):
            if isinstance(blk, dict) and blk.get("reason") == "BLOCKED_ON_PI" and blk.get("question_id"):
                blocked_map[str(blk["question_id"])] = str(blk.get("decision_id", ""))
        return blocked_map

    def _evaluate_question_hard_gates(self, q: dict[str, Any]) -> tuple[dict[str, str], str]:
        if q.get("verdict") == CandidateVerdict.STOP.value or q.get("originality_status") == "SOLVED_IN_FULLTEXT":
            return (
                {
                    "G1": GateStatus.FAIL.value,
                    "G2": GateStatus.UNKNOWN.value,
                    "G3": GateStatus.UNKNOWN.value,
                    "G4": GateStatus.FAIL.value,
                },
                CandidateVerdict.STOP.value,
            )

        cur_ev = int(q.get("estimand_version", 1))
        fals_done = bool(q.get("falsification_completed")) and q.get("falsified_estimand_version") == cur_ev
        checks = q.get("falsification_checks") if fals_done and isinstance(q.get("falsification_checks"), dict) else {}

        def _check_to_gate(
            check_keys: tuple[str, ...],
            fallback_ok: bool,
            *,
            forbid_not_applicable: tuple[str, ...] = (),
        ) -> str:
            if not fals_done or not checks:
                return GateStatus.UNKNOWN.value
            outcomes = [str((checks.get(k) or {}).get("outcome", "CANNOT_DETERMINE")) for k in check_keys]
            if any(o == FalsificationCheckOutcome.FAIL_FATAL.value for o in outcomes):
                return GateStatus.FAIL.value
            if any(
                o in {FalsificationCheckOutcome.CONTESTED_FATAL.value, FalsificationCheckOutcome.CANNOT_DETERMINE.value}
                for o in outcomes
            ):
                return GateStatus.UNKNOWN.value
            # N6: Forbid NOT_APPLICABLE on core checks (e.g. C01), and require >=1 explicit PASS or MINOR_LIMITATION!
            for f_key in forbid_not_applicable:
                if str((checks.get(f_key) or {}).get("outcome", "")) == FalsificationCheckOutcome.NOT_APPLICABLE.value:
                    return GateStatus.UNKNOWN.value
            if not any(
                o in {FalsificationCheckOutcome.PASS.value, FalsificationCheckOutcome.MINOR_LIMITATION.value}
                for o in outcomes
            ):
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
            ("C01_construct_indicator_estimand_fidelity",),
            has_est,
            forbid_not_applicable=("C01_construct_indicator_estimand_fidelity",),
        )
        g2 = _check_to_gate(
            (
                "C03_algebraic_closure_and_shared_product_circularity",
                "C06_compositional_turnover_vs_within_unit_process",
            ),
            True,
        )
        g3 = (
            GateStatus.FAIL.value
            if norm_ident == "UNIDENTIFIABLE"
            else _check_to_gate(
                (
                    "C04_pseudoreplication_and_independent_error_sources",
                    "C05_unmeasured_spatiotemporal_confounding_and_scale",
                ),
                norm_ident == "IDENTIFIABLE",
            )
        )
        if not fals_done or not checks or len(checks) < len(PHASE7_CHECK_NAMES_10):
            g4 = GateStatus.UNKNOWN.value
        else:
            g4 = _check_to_gate(
                (
                    "C02_dgp_selection_and_missingness_bias",
                    "C07_auxiliary_assumptions_and_negative_control_unit",
                    "C08_sensitivity_and_multiplicity_looks_accounting",
                    "C09_equal_power_h0_or_abiotic_rival_sufficiency",
                    "C10_sign_flip_vulnerability_scope_and_triviality",
                ),
                True,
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
        """Populate D05..D15 without coordinator-invented qualitative merit scores (A-P1-15)."""
        hold_status = state.get("reserved_validation_data", {}).get("status", HoldoutStatus.NONE.value)
        pilot_status = str(q.get("pilot_screening_status") or "UNTESTED")
        supplied_diag = q.get("agent_diagnostics") if isinstance(q.get("agent_diagnostics"), dict) else {}
        known_ev_ids = {
            str(ev.get("record_id") or ev.get("claim_id"))
            for ev in self.ledgers.read_all("evidence")
            if (ev.get("record_id") or ev.get("claim_id"))
        }

        def _agent_diag_or_unknown(col_key: str) -> str:
            raw_item = supplied_diag.get(col_key)
            if isinstance(raw_item, dict):
                ev_refs = raw_item.get("evidence_ids") or []
                val = str(raw_item.get("rating") or "").strip().upper()
                if val and isinstance(ev_refs, list) and any(str(e) in known_ev_ids for e in ev_refs):
                    return val
            return "UNKNOWN"

        d11 = (
            "SURVIVED_PILOT_SCREENING"
            if pilot_status == "SURVIVED_PILOT_SCREENING"
            else ("UNKNOWN" if pilot_status in {"", "UNTESTED", "EMITTED_UNEXECUTED"} else pilot_status)
        )
        d12 = (
            "HOLDOUT_LOCKED"
            if hold_status == HoldoutStatus.LOCKED.value
            else ("EXTERNAL_REQUIRED" if hold_status == HoldoutStatus.NOT_FEASIBLE.value else str(hold_status or "UNKNOWN"))
        )
        return {
            "D05_scientific_importance": _agent_diag_or_unknown("D05_scientific_importance"),
            "D06_belief_revision_potential": _agent_diag_or_unknown("D06_belief_revision_potential"),
            "D07_informative_null_mde": "SPECIFIED" if str(q.get("null_value_mde") or "").strip() else "UNKNOWN",
            "D08_substantive_novelty_depth": (
                "SCREENED_OPEN"
                if q.get("originality_status") == "SCREENED_OPEN"
                else ("SOLVED_IN_FULLTEXT" if q.get("originality_status") == "SOLVED_IN_FULLTEXT" else "UNKNOWN")
            ),
            "D09_hypothesis_wedge_strength": "SPECIFIED" if str(q.get("prediction_wedge") or "").strip() else "UNKNOWN",
            "D10_error_source_replication": _agent_diag_or_unknown("D10_error_source_replication"),
            "D11_pilot_control_robustness": d11,
            "D12_confirmatory_availability": d12,
            "D13_feasibility_reversibility": _agent_diag_or_unknown("D13_feasibility_reversibility"),
            "D14_management_decision_leverage": _agent_diag_or_unknown("D14_management_decision_leverage"),
            "D15_program_connectivity_context_only": "MEMORY_LINKED" if q.get("source") == "MEMORY" else "UNKNOWN",
        }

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

        # If Phase 8 already completed previously, check whether newly unblocked shortlisted questions need Phases 5-8
        if start_idx >= len(ordered_runners):
            blocked_now = self._questions_blocked_on_pi(state)
            needs_branch_resume = any(
                q.get("branch_status") == "SHORTLISTED"
                and q.get("question_id") not in blocked_now
                and q.get("verdict") in {None, "PENDING"}
                for q in state.get("candidate_questions", [])
            )
            if needs_branch_resume and (
                stop_after_phase is None or phase_names.index(stop_after_phase) >= phase_names.index(PhaseId.PHASE_5_DISCUSSION.value)
            ):
                start_idx = phase_names.index(PhaseId.PHASE_5_DISCUSSION.value)
            else:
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

        last_out: dict[str, Any] = self._outcome(PhaseId.PHASE_0_INIT, EXIT_OK, state, [], "Ready.")
        for phase_id_str, runner_fn in ordered_runners[start_idx:]:
            last_out = runner_fn(state)
            state = last_out["state"]
            if last_out["exit_code"] != EXIT_OK:
                return last_out
            if state.get("project_status") in {
                ProjectStatus.PAUSED.value,
                ProjectStatus.BLOCKED.value,
                ProjectStatus.FAILED.value,
            }:
                return last_out
            if stop_after_phase == phase_id_str:
                return last_out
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


def _infer_unit_and_stem_from_colname(colname: str) -> tuple[str | None, str | None]:
    low = colname.lower()
    suffix_map = (
        ("_mmol_kg", "mmol kg-1"),
        ("_umol_kg", "umol kg-1"),
        ("_degc", "degC"),
        ("_g_cm3", "g cm-3"),
        ("_g_kg", "g kg-1"),
        ("_mg_l", "mg L-1"),
        ("_mg_ha", "Mg ha-1"),
        ("_m2_s", "umol m-2 s-1"),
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
    """Return IDENTIFIABLE only on unnegated exact positive verdict; negated forms -> UNIDENTIFIABLE (B2)."""
    txt = str(raw or "").strip()
    if not txt:
        return "UNKNOWN"
    low = re.sub(r"\s+", " ", txt.lower()).strip(" .;,")
    if not low or "|" in low or low in {"unknown", "cannot_determine", "cannot determine", "tbd", "n/a"}:
        return "UNKNOWN"
    if re.fullmatch(r"(?:structurally\s+and\s+practically\s+)?identifiable|pass", low):
        return "IDENTIFIABLE"
    if re.search(
        r"\b(?:unidentifiable|non[\s_\-]?identifiable|not|no|neither|nor|never|cannot|can't|hardly|barely|"
        r"inseparable|confounded|fail|failed|lack|lacks|without|impossible|insufficient)\b",
        low,
    ):
        return "UNIDENTIFIABLE"
    if re.search(
        r"\b(?:identifiable|practically[\s_\-]?limited|conditional|partially|limited|uncertain|only\s+if|if\s+)\b",
        low,
    ):
        return "CONDITIONAL"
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
            if val.startswith("<") and val.endswith(">"):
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
    high_risk = bool(
        item.get("high_risk", raw_mat == MaturityTier.SPARK.value)
        or any("HIGH_RISK" in str(ln).upper() for ln in (lanes_raw if isinstance(lanes_raw, list) else []))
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


def _parse_debate_turn(raw_text: str, default_role: str = "ADVOCATE") -> dict[str, Any]:
    del default_role
    obj = _try_extract_json_dict(raw_text)
    if isinstance(obj, dict):
        return _normalize_turn_dict(obj)

    # N5: Return stance=None when no explicit valid stance token exists (never fabricate role-based stance!)
    m_st = re.search(r"\b(SUPPORTS|OPPOSES|CONDITIONAL|UNIDENTIFIABLE)\b", raw_text)
    ev_ids = re.findall(r"\bEV\d{3,5}\b", raw_text)
    m_def = re.search(r"LOGICAL_DEFECT\s*[:\-]\s*(.+)", raw_text, re.IGNORECASE)
    m_tst = re.search(r"(?:DISCRIMINATING_TEST|MVT)\s*[:\-]\s*(.+)", raw_text, re.IGNORECASE)
    return {
        "stance": m_st.group(1) if m_st else None,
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
