"""Shared enums, constants, exceptions, and typed dataclasses for Layer 2 coordination."""

from __future__ import annotations

import hashlib
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
from enum import Enum
from pathlib import Path
from typing import Any

SKILL_VERSION = "0.1-trial"

EXIT_OK = 0
EXIT_ERROR = 1
EXIT_WAITING_FOR_PI = 10
EXIT_HOST_ACTION_REQUIRED = 20
EXIT_BLOCKED = 30

REQUIRED_STATE_KEYS_28: tuple[str, ...] = (
    "project_id",
    "project_name",
    "project_root",
    "skill_version",
    "current_phase",
    "project_status",
    "available_agents",
    "agent_sessions",
    "completed_tasks",
    "running_tasks",
    "pending_tasks",
    "failed_tasks",
    "blocked_tasks",
    "pending_pi_decisions",
    "frozen_proposals",
    "candidate_questions",
    "active_hypotheses",
    "rejected_hypotheses",
    "unresolved_disagreements",
    "pilot_experiments",
    "reserved_validation_data",
    "resource_usage",
    "data_versions",
    "last_checkpoint",
    "next_actions",
    "epistemic_ledger_summary",
    "memory_sync",
    "execution_disclosure",
)

WORKSPACE_DIRS: dict[str, str] = {
    "project": "00_PROJECT",
    "data_assets": "01_DATA_ASSETS",
    "independent_discovery": "02_INDEPENDENT_DISCOVERY",
    "literature": "03_LITERATURE",
    "scientific_discussion": "04_SCIENTIFIC_DISCUSSION",
    "pilot_experiments": "05_PILOT_EXPERIMENTS",
    "falsification": "06_FALSIFICATION",
    "pi_decisions": "07_PI_DECISIONS",
    "research_design": "08_RESEARCH_DESIGN",
    "handoff": "09_HANDOFF",
    "internal": "_internal",
}

MEMORY_TABLES_9: tuple[str, ...] = (
    "research_assets",
    "scientific_questions",
    "rejected_hypotheses",
    "unresolved_anomalies",
    "research_opportunities",
    "mechanism_library",
    "data_gaps",
    "personal_decisions",
    "cross_project_connections",
)

PORTFOLIO_LINK_TYPES_3: tuple[str, ...] = (
    "Shared Ecological Mechanism",
    "Shared Methodological / Identification Seam",
    "Shared Mathematical Form Only",
)

DATA_STATUSES_11: frozenset[str] = frozenset(
    {
        "Direct observation",
        "Derived observation",
        "Metadata",
        "Proxy",
        "Remote sensing estimate",
        "Model output",
        "Reanalysis",
        "Imputed value",
        "Assumed parameter",
        "Counterfactual scenario",
        "Unknown",
    }
)

EVIDENCE_SOURCES_6: frozenset[str] = frozenset(
    {"OBSERVED", "DERIVED", "MODELLED", "DOCUMENTED", "INFERRED", "HYPOTHESIZED"}
)

TEST_STATUSES_5: frozenset[str] = frozenset(
    {"UNTESTED", "REPRODUCED", "CONTRADICTED", "UNIDENTIFIABLE", "UNAVAILABLE"}
)

READING_DEPTHS_4: frozenset[str] = frozenset(
    {"FULL-TEXT", "ABSTRACT", "RECORD-ONLY", "MEMORY"}
)

ANOMALY_CLASSES_3: frozenset[str] = frozenset(
    {
        "Artifact",
        "Real Phenomenon — Re-attributed Level/Mechanism",
        "Currently Inseparable",
    }
)


def utc_now_iso() -> str:
    """Return current UTC timestamp in compact ISO-8601 Z format."""
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def sha256_bytes(data: bytes) -> str:
    """Return lowercase hex SHA-256 digest of bytes."""
    return hashlib.sha256(data).hexdigest()


def sha256_text(text: str) -> str:
    """Return lowercase hex SHA-256 digest of UTF-8 encoded text."""
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


class ProjectStatus(str, Enum):
    INITIALIZING = "INITIALIZING"
    DATA_AUDIT = "DATA_AUDIT"
    INDEPENDENT_DISCOVERY = "INDEPENDENT_DISCOVERY"
    LITERATURE_REVIEW = "LITERATURE_REVIEW"
    SCIENTIFIC_DISCUSSION = "SCIENTIFIC_DISCUSSION"
    PILOT_TESTING = "PILOT_TESTING"
    FALSIFICATION = "FALSIFICATION"
    WAITING_FOR_PI = "WAITING_FOR_PI"
    READY_FOR_DECISION = "READY_FOR_DECISION"
    RESEARCH_DESIGN = "RESEARCH_DESIGN"
    COMPLETED = "COMPLETED"
    PAUSED = "PAUSED"
    BLOCKED = "BLOCKED"
    FAILED = "FAILED"


class PhaseId(str, Enum):
    PHASE_0_INIT = "PHASE_0_INIT"
    PHASE_1_DATA_AUDIT = "PHASE_1_DATA_AUDIT"
    PHASE_2_INDEPENDENT_DISCOVERY = "PHASE_2_INDEPENDENT_DISCOVERY"
    PHASE_3_CONSOLIDATION = "PHASE_3_CONSOLIDATION"
    PHASE_4_LITERATURE = "PHASE_4_LITERATURE"
    PHASE_5_DISCUSSION = "PHASE_5_DISCUSSION"
    PHASE_6_PILOT = "PHASE_6_PILOT"
    PHASE_7_FALSIFICATION = "PHASE_7_FALSIFICATION"
    PHASE_8_SYNTHESIS = "PHASE_8_SYNTHESIS"
    PHASE_9_HANDOFF = "PHASE_9_HANDOFF"


class ExecutionMode(str, Enum):
    QUICK = "Quick"
    STANDARD = "Standard"
    DEEP = "Deep"
    CONTINUOUS = "Continuous"

    @classmethod
    def from_any(cls, raw: str | ExecutionMode) -> ExecutionMode:
        if isinstance(raw, cls):
            return raw
        norm = str(raw).strip().lower()
        mapping = {
            "quick": cls.QUICK,
            "standard": cls.STANDARD,
            "deep": cls.DEEP,
            "continuous": cls.CONTINUOUS,
        }
        if norm not in mapping:
            raise ValueError(f"Unsupported execution mode '{raw}'. Expected Quick, Standard, Deep, or Continuous.")
        return mapping[norm]


class Availability(str, Enum):
    AVAILABLE = "AVAILABLE"
    NOT_INSTALLED = "NOT_INSTALLED"
    NOT_AUTHORIZED = "NOT_AUTHORIZED"
    DISABLED_BY_USER = "DISABLED_BY_USER"
    AUTH_REQUIRED = "AUTH_REQUIRED"
    QUOTA_EXHAUSTED = "QUOTA_EXHAUSTED"
    RATE_LIMITED_TRANSIENT = "RATE_LIMITED_TRANSIENT"
    TIMEOUT = "TIMEOUT"
    FAILED_UNCLASSIFIED = "FAILED_UNCLASSIFIED"


class TaskStatus(str, Enum):
    PENDING = "PENDING"
    READY = "READY"
    RUNNING = "RUNNING"
    AWAITING_HOST = "AWAITING_HOST"
    SUCCEEDED = "SUCCEEDED"
    ABSENT_RECORDED = "ABSENT_RECORDED"
    FAILED = "FAILED"
    BLOCKED_ON_PI = "BLOCKED_ON_PI"
    BLOCKED_BY_FAILURE = "BLOCKED_BY_FAILURE"
    NOT_SELECTED = "NOT_SELECTED"
    SKIPPED = "SKIPPED"


class ConsentTier(str, Enum):
    NONE = "NONE"
    BRIEF_ONLY = "BRIEF_ONLY"
    BRIEF_AND_AGGREGATES = "BRIEF_AND_AGGREGATES"
    ROW_LEVEL = "ROW_LEVEL"


CONSENT_TIER_RANK: dict[str, int] = {
    ConsentTier.NONE.value: 0,
    ConsentTier.BRIEF_ONLY.value: 1,
    ConsentTier.BRIEF_AND_AGGREGATES.value: 2,
    ConsentTier.ROW_LEVEL.value: 3,
}


class ExposureStatus(str, Enum):
    COLD = "COLD"
    PARTIAL = "PARTIAL"
    EXPOSED = "EXPOSED"


class QuestionOrigin(str, Enum):
    PRE_DATA = "PRE-DATA"
    POST_DATA = "POST-DATA"


class MaturityTier(str, Enum):
    SPARK = "SPARK"
    TENSION = "TENSION"
    QUESTION = "QUESTION"


class DecisionCategory(str, Enum):
    DECISION_A = "Decision A"
    DECISION_B = "Decision B"
    DECISION_C = "Decision C"
    DECISION_D = "Decision D"
    DECISION_E = "Decision E"
    DECISION_F = "Decision F"
    DECISION_G = "Decision G"


class CandidateVerdict(str, Enum):
    GO = "GO"
    REFRAME = "REFRAME"
    HOLD = "HOLD"
    STOP = "STOP"


class ExistingStudyVerdict(str, Enum):
    KEEP = "KEEP"
    REVISE = "REVISE"
    REFRAME = "REFRAME"
    SPLIT = "SPLIT"
    STOP = "STOP"


class GateStatus(str, Enum):
    PASS = "PASS"
    FAIL = "FAIL"
    UNKNOWN = "UNKNOWN"
    NOT_APPLICABLE = "NOT_APPLICABLE"


class FalsificationCheckOutcome(str, Enum):
    PASS = "PASS"
    FAIL_FATAL = "FAIL_FATAL"
    CONTESTED_FATAL = "CONTESTED_FATAL"
    MINOR_LIMITATION = "MINOR_LIMITATION"
    CANNOT_DETERMINE = "CANNOT_DETERMINE"
    NOT_APPLICABLE = "NOT_APPLICABLE"


class HoldoutStatus(str, Enum):
    NONE = "NONE"
    LOCKED = "LOCKED"
    OPENED = "OPENED"
    SPENT = "SPENT"
    NOT_FEASIBLE = "NOT_FEASIBLE"


class SafeguardTier(str, Enum):
    ENFORCED = "ENFORCED"
    DETECTED = "DETECTED"
    PROCEDURAL = "PROCEDURAL"


class IsolationGrade(str, Enum):
    PROCEDURALLY_ISOLATED = "PROCEDURALLY_ISOLATED"
    CONTEXT_ISOLATED_FILE_ACCESS_POSSIBLE = "CONTEXT_ISOLATED_FILE_ACCESS_POSSIBLE"
    LIMITED = "LIMITED"
    LOW = "LOW"


class ReplySource(str, Enum):
    DIRECT_TERMINAL = "DIRECT_TERMINAL"
    HOST_RELAYED = "HOST_RELAYED"


# --- Exceptions ---


class OrchestrationError(Exception):
    """Base exception for Layer 2 orchestration failures."""


class LockAcquisitionError(OrchestrationError):
    """Raised when another active coordinator process holds the workspace lock."""


class StateInvariantError(OrchestrationError):
    """Raised when RESEARCH_STATE.json violates schema keys, state enums, or INV-01..10."""


class FreezeGateViolationError(OrchestrationError):
    """Raised when cross-review or post-Phase-2 work runs without intact frozen proposals."""


class ConservationError(OrchestrationError):
    """Raised when Phase 3 consolidation drops, duplicates, or fabricates source ideas."""


class HoldoutViolationError(OrchestrationError):
    """Raised on unauthorized holdout access, re-opening a SPENT holdout, or invalid confirm."""


class RawDataModifiedError(OrchestrationError):
    """Raised when raw user data assets fail post-operation read-only fingerprint verification."""


class SearchPrivacyError(OrchestrationError):
    """Raised when a search query or outbound bundle contains private data or identifiers."""


class ProvenanceLaunderingError(OrchestrationError):
    """Raised when POST-DATA provenance or looks_taken history is altered or misrepresented."""


class IncompleteFigureBundleError(OrchestrationError):
    """Raised when a figure folder lacks any of its 6 required reproducible bundle files."""


class PIDecisionValidationError(OrchestrationError):
    """Raised when a PI decision brief violates the 8-section contract or 1..3 question cap."""


class HandoffHopLimitError(OrchestrationError):
    """Raised when unilateral cross-skill handoff exceeds max_hops=2 or lacks authorization."""


# --- Typed Dataclasses ---


@dataclass(frozen=True)
class BudgetLimits:
    mode: str
    max_agent_calls: int
    falsification_reserve_calls: int
    max_wall_clock_s: int
    max_concurrent_calls: int
    max_questions_discussed: int
    max_debate_rounds: int
    max_pilot_tests: int
    max_pilot_variants_per_q: int
    pilot_timeout_s: int
    agent_timeout_s: int = 180
    max_retries: int = 1
    exploration_freeze_fraction: float = 0.80
    paid_api_allowed: bool = False
    max_continuous_no_gain_cycles: int = 2

    @classmethod
    def for_mode(cls, mode: str | ExecutionMode) -> BudgetLimits:
        resolved = ExecutionMode.from_any(mode)
        if resolved == ExecutionMode.QUICK:
            return cls(
                mode=resolved.value,
                max_agent_calls=10,
                falsification_reserve_calls=2,
                max_wall_clock_s=15 * 60,
                max_concurrent_calls=2,
                max_questions_discussed=2,
                max_debate_rounds=1,
                max_pilot_tests=2,
                max_pilot_variants_per_q=1,
                pilot_timeout_s=60,
                agent_timeout_s=120,
            )
        if resolved == ExecutionMode.STANDARD:
            return cls(
                mode=resolved.value,
                max_agent_calls=40,
                falsification_reserve_calls=6,
                max_wall_clock_s=60 * 60,
                max_concurrent_calls=3,
                max_questions_discussed=5,
                max_debate_rounds=2,
                max_pilot_tests=6,
                max_pilot_variants_per_q=2,
                pilot_timeout_s=180,
                agent_timeout_s=180,
            )
        if resolved == ExecutionMode.DEEP:
            return cls(
                mode=resolved.value,
                max_agent_calls=100,
                falsification_reserve_calls=15,
                max_wall_clock_s=180 * 60,
                max_concurrent_calls=3,
                max_questions_discussed=8,
                max_debate_rounds=3,
                max_pilot_tests=15,
                max_pilot_variants_per_q=3,
                pilot_timeout_s=300,
                agent_timeout_s=240,
            )
        return cls(
            mode=resolved.value,
            max_agent_calls=40,
            falsification_reserve_calls=6,
            max_wall_clock_s=240 * 60,
            max_concurrent_calls=3,
            max_questions_discussed=4,
            max_debate_rounds=2,
            max_pilot_tests=5,
            max_pilot_variants_per_q=2,
            pilot_timeout_s=300,
            agent_timeout_s=240,
        )

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> BudgetLimits:
        allowed = {f.name for f in cls.__dataclass_fields__.values()}
        return cls(**{k: v for k, v in data.items() if k in allowed})


@dataclass
class IndependenceRecord:
    agent: str
    family: str
    reported_model: str | None
    context_kind: str  # FRESH_PROCESS | FRESH_SUBAGENT_DECLARED | SHARED
    exposure: str  # COLD | PARTIAL | EXPOSED
    file_reach: str  # NONE | STAGING_DECLARED | UNRESTRICTED_READ_POSSIBLE
    freeze_order: int
    cycle_id: int = 1
    isolation_grade: str = IsolationGrade.PROCEDURALLY_ISOLATED.value
    canary_clean: bool = True
    same_model_role: bool = False

    @classmethod
    def compute(
        cls,
        *,
        agent: str,
        family: str,
        reported_model: str | None,
        context_kind: str,
        exposure: str,
        file_reach: str,
        freeze_order: int,
        cycle_id: int = 1,
        family_repeated: bool = False,
        canary_clean: bool = True,
        same_model_role: bool = False,
    ) -> IndependenceRecord:
        family_known = bool(family and family not in {"UNKNOWN", "UNVERIFIED"})
        if not canary_clean or context_kind == "SHARED" or exposure == ExposureStatus.EXPOSED.value:
            grade = IsolationGrade.LOW.value
        elif (
            family_repeated
            or same_model_role
            or not family_known
            or exposure == ExposureStatus.PARTIAL.value
            or context_kind != "FRESH_PROCESS"
        ):
            grade = IsolationGrade.LIMITED.value
        elif file_reach == "NONE":
            grade = IsolationGrade.PROCEDURALLY_ISOLATED.value
        else:
            grade = IsolationGrade.CONTEXT_ISOLATED_FILE_ACCESS_POSSIBLE.value
        return cls(
            agent=agent,
            family=family if family_known else "UNVERIFIED",
            reported_model=reported_model,
            context_kind=context_kind,
            exposure=exposure,
            file_reach=file_reach,
            freeze_order=freeze_order,
            cycle_id=cycle_id,
            isolation_grade=grade,
            canary_clean=canary_clean,
            same_model_role=same_model_role,
        )

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> IndependenceRecord:
        allowed = {f.name for f in cls.__dataclass_fields__.values()}
        return cls(**{k: v for k, v in data.items() if k in allowed})


@dataclass(frozen=True)
class AgentTask:
    task_id: str
    agent_name: str
    role: str
    phase: str
    packet_text: str
    packet_sha256: str
    staging_dir: Path
    timeout_s: int = 180
    question_id: str | None = None
    replication_id: str | None = None
    allow_read_tools: bool = False
    max_budget_usd: float | None = None
    metadata: dict[str, Any] = field(default_factory=dict)


@dataclass
class AgentResult:
    task_id: str
    agent_name: str
    family: str
    status: str  # COMPLETED | AWAITING_HOST | Availability values
    output_text: str | None
    exit_code: int | None
    requested_model: str | None
    reported_model: str | None
    transport: str
    context_kind: str
    file_reach: str
    raw_stdout_path: str | None = None
    raw_stderr_path: str | None = None
    raw_stdout_sha256: str | None = None
    raw_stderr_sha256: str | None = None
    duration_s: float = 0.0
    cost_usd: float = 0.0
    usage: dict[str, Any] = field(default_factory=dict)
    error_detail: str | None = None
    attempts: int = 1

    @property
    def succeeded(self) -> bool:
        return (
            self.status == "COMPLETED"
            and isinstance(self.output_text, str)
            and bool(self.output_text.strip())
        )

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass
class DAGNode:
    task_id: str
    phase: str
    task_type: str
    assigned_agent: str | None = None
    role: str | None = None
    question_id: str | None = None
    status: str = TaskStatus.PENDING.value
    depends_on: list[str] = field(default_factory=list)
    decision_deps: list[str] = field(default_factory=list)
    blocking_decision_id: str | None = None
    failed_dep_id: str | None = None
    replication_id: str | None = None
    cache_key: str | None = None
    retry_count: int = 0
    is_falsification: bool = False
    is_new_exploration: bool = False
    output_relpaths: list[str] = field(default_factory=list)
    error_message: str | None = None
    metadata: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> DAGNode:
        allowed = {f.name for f in cls.__dataclass_fields__.values()}
        return cls(**{k: v for k, v in data.items() if k in allowed})


@dataclass
class PIDecisionRecord:
    decision_id: str
    category: str
    phase: str
    question_ids: list[str]
    blocked_tasks: list[str]
    continuing_tasks: list[str]
    summary: str
    options: list[dict[str, Any]]
    questions_for_pi: list[str]
    brief_relpath: str
    status: str = "PENDING"  # PENDING | SETTLED
    created_utc: str = field(default_factory=utc_now_iso)
    settled_utc: str | None = None
    pi_reply_verbatim: str | None = None
    chosen_option: str | None = None
    reply_source: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> PIDecisionRecord:
        allowed = {f.name for f in cls.__dataclass_fields__.values()}
        return cls(**{k: v for k, v in data.items() if k in allowed})


@dataclass
class NegativeControlSpec:
    target_threat: str
    unit_of_permutation_or_comparison: str
    expected_bias_signature: str

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    @classmethod
    def from_any(
        cls, raw: dict[str, Any] | NegativeControlSpec, *, strict: bool = False
    ) -> NegativeControlSpec:
        if isinstance(raw, cls):
            spec = raw
        elif isinstance(raw, dict):
            lower = {str(k).strip().lower().replace("-", "_"): v for k, v in raw.items()}
            threat = (
                lower.get("target_threat")
                if lower.get("target_threat") is not None
                else lower.get("target_bias_or_rival", "")
            )
            unit = (
                lower.get("unit_of_permutation_or_comparison")
                if lower.get("unit_of_permutation_or_comparison") is not None
                else lower.get("permutation_or_comparison_unit", "")
            )
            sig = (
                lower.get("expected_bias_signature")
                if lower.get("expected_bias_signature") is not None
                else lower.get("expected_null_signature", "")
            )
            spec = cls(
                target_threat=str(threat or "").strip(),
                unit_of_permutation_or_comparison=str(unit or "").strip(),
                expected_bias_signature=str(sig or "").strip(),
            )
        else:
            raise ValueError("negative_control must be a NegativeControlSpec or structured dict.")

        if strict and (
            not spec.target_threat
            or not spec.unit_of_permutation_or_comparison
            or not spec.expected_bias_signature
        ):
            raise ValueError(
                "NegativeControlSpec requires non-empty target_threat, "
                "unit_of_permutation_or_comparison, and expected_bias_signature."
            )
        return spec


@dataclass
class PilotTestSpec:
    test_id: str
    question_id: str
    hypothesis: str
    competing_explanations: list[str] | str
    expected_observations: dict[str, str] | str
    primary_metric: str
    data_requirements: list[str] | str
    negative_control: NegativeControlSpec | dict[str, Any]
    validation_design: str
    resource_cost: str
    stop_condition: str
    parent_test_id: str | None = None
    partition: str = "discovery"
    estimand_version: int = 1
    decision_rule: str = ""
    script_sha256: str | None = None

    def to_dict(self) -> dict[str, Any]:
        d = asdict(self)
        if isinstance(self.negative_control, NegativeControlSpec):
            d["negative_control"] = self.negative_control.to_dict()
        return d

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> PilotTestSpec:
        nc_raw = data.get("negative_control", {})
        nc = NegativeControlSpec.from_any(nc_raw) if isinstance(nc_raw, (dict, NegativeControlSpec)) else nc_raw
        allowed = {f.name for f in cls.__dataclass_fields__.values()}
        filtered = {k: v for k, v in data.items() if k in allowed}
        filtered["negative_control"] = nc
        return cls(**filtered)


@dataclass
class ConfirmationCheckResult:
    permitted: bool
    label: str  # CONFIRMED_WITHIN_SCOPE | SURVIVED_PILOT_SCREENING | REJECTED_CONFIRMATION
    failed_checks: list[str]
    question_id: str
    test_id: str
    partition: str
    estimand_version: int
    plan_revision: int | None = None
    run_revision: int | None = None
    script_sha256: str | None = None
    decision_id: str | None = None

    def to_dict(self) -> dict[str, Any]:
        d = asdict(self)
        return {k: v for k, v in d.items() if v is not None or k in {
            "permitted",
            "label",
            "failed_checks",
            "question_id",
            "test_id",
            "partition",
            "estimand_version",
        }}
