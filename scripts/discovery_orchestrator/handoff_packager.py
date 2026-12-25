"""Phase 9 24-section RESEARCH_DESIGN_v01.md generator and allow-listed RESEARCH_HANDOFF.zip builder.

Implements D43, D44, and INV-03/07 using the Python 3.10+ standard library only:
- Renders the 24-section research design deterministically from append-only ledgers and
  recorded commitments, checking every commitment section, titling incomplete designs
  'Provisional Research Design — Incomplete Pre-Commitments', marking absent items
  'MISSING — NOT PRE-COMMITTED', and incrementing v01 -> v02 only when canonical digest changes.
- Audits provenance integrity against POST-DATA -> PRE-DATA laundering and false confirmation.
- Writes consistent ANALYSIS_PLAN.md, VALIDATION_PLAN.md, RESEARCH_ROADMAP.md,
  PI_EXECUTIVE_SUMMARY.md, NEXT_ACTIONS.md, and unilateral DISCOVERY_HANDOFF.json
  (human_authorized defaulting to False, auto-compared against any prior handoff file).
- Validates 6-file figures/FIGxxx/ reproducible bundles, requiring a figure-scoped approved
  Decision G for any row-level, unit-tagged, coordinate, or >25-row figure data.csv.
- Builds allow-listed RESEARCH_HANDOFF.zip in an external temp folder, structurally removing
  PRIVATE and cross-project PROJECT_ONLY memory records from JSON/CSV/Markdown copies and
  verifying zero normalized private text survives before atomic move.
"""

from __future__ import annotations

import csv
import hashlib
import io
import json
import math
import os
import re
import shutil
import zipfile
from pathlib import Path
from typing import Any

from .ledgers import LedgerStore
from .models import (
    DATA_STATUSES_11,
    DecisionCategory,
    EVIDENCE_SOURCES_6,
    HandoffHopLimitError,
    OrchestrationError,
    PIDecisionValidationError,
    ProjectStatus,
    ProvenanceLaunderingError,
    QuestionOrigin,
    RawDataModifiedError,
    SKILL_VERSION,
    SearchPrivacyError,
    TEST_STATUSES_5,
    sha256_bytes,
    sha256_text,
    utc_now_iso,
)
from .pi_governance import PIGovernance
from .pilot_runner import REQUIRED_FIGURE_TEXT_FILES_5, verify_six_file_figure_bundle
from .privacy_guard import scan_text_for_privacy_leaks
from .state import StateStore, atomic_write_bytes, atomic_write_json
from .workspace import WorkspaceManager, _canonicalize_unit_id

DESIGN_SECTIONS_24: tuple[str, ...] = (
    "1. Decision Authority & Study Status",
    "2. Core Scientific Question",
    "3. Theoretical Background, FULL-TEXT Literature Synthesis & Scientific Tension",
    "4. Question Origin & Append-Only looks_taken Ledger",
    "5. Participant Exposure History & Multi-Agent Independence Record",
    "6. Ecological Constructs & Operational Definitions",
    "7. Formal Statistical / Physical Estimands",
    "8. Primary Mechanistic Hypothesis & System Axioms",
    "9. Competing & Coexisting Hypotheses (H0..Hk)",
    "10. Orthogonal Prediction Wedge Matrix & Forbidden Observations",
    "11. Data Assets, Lineage & 11-Class Relational Data-Status Table",
    "12. Sampling Hierarchy & 4-Number Information Count",
    "13. Target vs. Sampled Population, Spatiotemporal Support & Inclusion/Exclusion Rules",
    "14. Variable Dictionary, Units, Measurement Error & Missing-Data Mechanism",
    "15. Structural/Practical Identification Assumptions & Scale/Turnover Accounting Plan",
    "16. Confirmatory Validation & Holdout Protocol",
    "17. Primary Confirmatory Model Specification vs. Secondary/Exploratory Analyses",
    "18. Positive Controls, Unit-Matched Negative Controls & Pre-Committed Auxiliary Checks",
    "19. Missing-Data Handling & Estimand-Preserving Sensitivity Suite",
    "20. Family-Wise Multiplicity Accounting (PARENT_TEST_ID Tree & Adjustment Rule)",
    "21. Unresolved Disagreements, Limitations & Version Change Log",
    "22. Minimum Detectable Effect (MDE), Pre-Committed Result -> Action Map & Hard Stop/Failure Rules",
    "23. Compute/Fieldwork Roadmap, Permits, Ethics, Provider-Sharing Consent & Privacy Rules",
    "24. Six-File Scientific Figure (figures/FIGxxx/) & Deliverable Blueprint",
)

BANNED_HANDOFF_KEYS: frozenset[str] = frozenset(
    {"score", "total_score", "acceptance_probability", "target_journal"}
)

EXPORT_ALLOWED_TOP_DIRS: tuple[str, ...] = (
    "00_PROJECT",
    "01_DATA_ASSETS",
    "02_INDEPENDENT_DISCOVERY",
    "03_LITERATURE",
    "04_SCIENTIFIC_DISCUSSION",
    "05_PILOT_EXPERIMENTS",
    "06_FALSIFICATION",
    "07_PI_DECISIONS",
    "08_RESEARCH_DESIGN",
    "09_HANDOFF",
)

EXPORT_EXCLUDED_RELPATHS: frozenset[str] = frozenset(
    {
        "00_PROJECT/PROJECT_CONFIG.json",
        "09_HANDOFF/RESEARCH_HANDOFF.zip",
        "09_HANDOFF/MANIFEST.json",
        "MANIFEST.json",
    }
)

# Explicit deliverable registry per top-level directory blocking arbitrary raw CSV/TSV drops (D-P0-14)
EXPORT_EXACT_ALLOWED_FILES: frozenset[str] = frozenset(
    {
        "00_PROJECT/PROJECT_BRIEF.md",
        "00_PROJECT/RESEARCH_STATE.json",
        "00_PROJECT/RESOURCE_LIMITS.json",
        "01_DATA_ASSETS/ANOMALY_REGISTRY.csv",
        "01_DATA_ASSETS/DATA_INVENTORY.csv",
        "01_DATA_ASSETS/DATA_LIMITATIONS.md",
        "01_DATA_ASSETS/DATA_LINEAGE.md",
        "01_DATA_ASSETS/FACTS_ONLY_BRIEF.md",
        "01_DATA_ASSETS/SAMPLING_DESIGN.md",
        "01_DATA_ASSETS/VARIABLE_DICTIONARY.csv",
        "02_INDEPENDENT_DISCOVERY/frozen/FREEZE_MANIFEST.json",
        "03_LITERATURE/CONFLICTING_EVIDENCE.md",
        "03_LITERATURE/LITERATURE_MAP.md",
        "03_LITERATURE/NOVELTY_MATRIX.csv",
        "03_LITERATURE/REFERENCES.bib",
        "03_LITERATURE/SEARCH_LOG.md",
        "04_SCIENTIFIC_DISCUSSION/CANDIDATE_QUESTION_MATRIX.csv",
        "04_SCIENTIFIC_DISCUSSION/CANDIDATE_QUESTIONS.md",
        "04_SCIENTIFIC_DISCUSSION/COMPETING_HYPOTHESES.md",
        "04_SCIENTIFIC_DISCUSSION/CROSS_REVIEW.md",
        "04_SCIENTIFIC_DISCUSSION/DECISION_MATRIX_15.csv",
        "04_SCIENTIFIC_DISCUSSION/DISAGREEMENTS.md",
        "04_SCIENTIFIC_DISCUSSION/RESEARCH_PRIORITIES.md",
        "05_PILOT_EXPERIMENTS/TEST_PLAN.md",
        "06_FALSIFICATION/ALTERNATIVE_EXPLANATIONS.md",
        "06_FALSIFICATION/COUNTEREXAMPLES.md",
        "06_FALSIFICATION/EVIDENCE_MATRIX.csv",
        "06_FALSIFICATION/INDEPENDENT_VERIFICATION.md",
        "07_PI_DECISIONS/DECISION_HISTORY.md",
        "07_PI_DECISIONS/PENDING_DECISIONS.md",
        "08_RESEARCH_DESIGN/ANALYSIS_PLAN.md",
        "08_RESEARCH_DESIGN/RESEARCH_ROADMAP.md",
        "08_RESEARCH_DESIGN/VALIDATION_PLAN.md",
        "09_HANDOFF/DISCOVERY_HANDOFF.json",
        "09_HANDOFF/NEXT_ACTIONS.md",
        "09_HANDOFF/PI_EXECUTIVE_SUMMARY.md",
    }
)

_EXPORT_DYNAMIC_PATTERNS: tuple[re.Pattern[str], ...] = (
    re.compile(
        r"^02_INDEPENDENT_DISCOVERY/(?:gemini|claude|codex)/(?:PROPOSAL|INDEPENDENT_PROPOSAL|CYCLE_\d+_PROPOSAL|RESPONSE)(?:_[A-Za-z0-9_-]+)?\.md$"
    ),
    re.compile(r"^02_INDEPENDENT_DISCOVERY/frozen/(?:GEMINI|CLAUDE|CODEX)[A-Za-z0-9_-]*\.md$"),
    re.compile(r"^02_INDEPENDENT_DISCOVERY/frozen/ADDENDUM_CYCLE_\d+_MANIFEST\.json$"),
    # D-P0-14: directory-wide 03/04/06 Markdown/bibliography admission removed; only registered filenames above qualify
    re.compile(r"^05_PILOT_EXPERIMENTS/plans/[A-Za-z0-9_-]+_plan\.json$"),
    re.compile(r"^05_PILOT_EXPERIMENTS/scripts/[A-Za-z0-9_-]+\.(?:py|r)$", re.IGNORECASE),
    re.compile(r"^05_PILOT_EXPERIMENTS/results/[A-Za-z0-9_-]+_result\.json$"),
    re.compile(r"^07_PI_DECISIONS/DEC-[A-Za-z0-9_-]+\.md$"),
    re.compile(r"^08_RESEARCH_DESIGN/RESEARCH_DESIGN_v\d+\.md$"),
)

_APPROVED_FIGURE_BUNDLE_FILENAMES: frozenset[str] = frozenset(
    set(REQUIRED_FIGURE_TEXT_FILES_5) | {"figure.png", "figure.svg"}
)

EXPORT_ALLOWED_EXTENSIONS: frozenset[str] = frozenset(
    {".md", ".csv", ".tsv", ".json", ".bib", ".py", ".r", ".txt", ".png", ".svg"}
)

TEXT_SCAN_EXTENSIONS: frozenset[str] = frozenset(
    {".md", ".csv", ".tsv", ".json", ".bib", ".py", ".r", ".txt", ".svg"}
)

_COORD_FULL_HEADERS: frozenset[str] = frozenset(
    {
        "x",
        "y",
        "coord_x",
        "coord_y",
        "x_coord",
        "y_coord",
        "utm_x",
        "utm_y",
        "gps_x",
        "gps_y",
    }
)

_COORD_EXACT_TOKENS: frozenset[str] = frozenset(
    {
        "lat",
        "latitude",
        "decimallatitude",
        "lon",
        "lng",
        "long",
        "longitude",
        "decimallongitude",
        "utm",
        "utmx",
        "utmy",
        "utme",
        "utmn",
        "easting",
        "northing",
        "coord",
        "coords",
        "coordinate",
        "coordinates",
        "gps",
        "经度",
        "纬度",
        "东经",
        "北纬",
    }
)

# Sampling-unit, quadrat, plot, and date/observation headers always mark row-level figure data (R2-P0-5)
_ROW_UNIT_OR_OBS_TOKENS: frozenset[str] = frozenset(
    {
        "plot",
        "plots",
        "plot_id",
        "site",
        "sites",
        "site_id",
        "quadrat",
        "quadrats",
        "quadrat_id",
        "sample",
        "samples",
        "sample_id",
        "unit",
        "unit_id",
        "station",
        "stations",
        "station_id",
        "watershed",
        "watersheds",
        "watershed_id",
        "catchment",
        "catchments",
        "catchment_id",
        "tree",
        "trees",
        "tree_id",
        "individual",
        "individuals",
        "individual_id",
        "collar",
        "collars",
        "collar_id",
        "core",
        "cores",
        "core_id",
        "chamber",
        "chambers",
        "chamber_id",
        "transect",
        "transects",
        "transect_id",
        "mesocosm",
        "microcosm",
        "replicate",
        "rep",
        "observation",
        "observation_id",
        "record_id",
        "row_id",
        "day",
        "doy",
        "date",
        "datetime",
        "timestamp",
    }
)

_SAFE_NON_OBS_ID_HEADERS: frozenset[str] = frozenset(
    {
        "figure_id",
        "group_id",
        "model_id",
        "hypothesis_id",
        "question_id",
        "test_id",
        "treatment_id",
        "stratum_id",
        "guild_id",
        "class_id",
    }
)

# Note: 'count' and 'n' are intentionally EXCLUDED so raw count tables like 'quadrat,species,count'
# never bypass row-level protection (R2-P0-5).
_STRICT_SUMMARY_METRIC_TOKENS: frozenset[str] = frozenset(
    {
        "mean",
        "avg",
        "median",
        "sd",
        "se",
        "sem",
        "ci",
        "lower",
        "upper",
        "quantile",
        "percentile",
        "summary",
        "stat",
        "estimate",
        "effect",
        "slope",
        "p",
        "pvalue",
        "r",
        "r2",
        "rsq",
        "aic",
        "bic",
        "df",
    }
)

_GROUPING_FACTOR_TOKENS: frozenset[str] = frozenset(
    {
        "group",
        "groups",
        "group_id",
        "treatment",
        "treatments",
        "treatment_id",
        "stratum",
        "strata",
        "stratum_id",
        "category",
        "class",
        "class_id",
        "guild",
        "guild_id",
        "level",
        "bin",
        "bins",
        "model",
        "model_id",
        "hypothesis",
        "hypothesis_id",
        "question_id",
        "test_id",
        "figure_id",
        "regime",
        "biome",
        "panel",
        "series",
        "factor",
        "season",
        "horizon",
        "depth_class",
    }
)

MISSING_COMMITMENT_MARKER = "MISSING — NOT PRE-COMMITTED"


def _split_header_words(header: str) -> list[str]:
    camel_spaced = re.sub(r"([a-z0-9])([A-Z])", r"\1_\2", header.strip())
    return [tok.lower() for tok in re.split(r"[^A-Za-z0-9\u4e00-\u9fff]+", camel_spaced) if tok]


def _normalize_alnum_phrase(text: str) -> str:
    return re.sub(r"[^a-z0-9\u4e00-\u9fff]+", " ", str(text or "").lower()).strip()


def validate_discovery_handoff_payload(
    payload: dict[str, Any],
    *,
    previous_handoff: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Validate unilateral DISCOVERY_HANDOFF.json contract (max_hops=2, cold-read gate, zero scores)."""
    if not isinstance(payload, dict):
        raise HandoffHopLimitError("DISCOVERY_HANDOFF payload must be a JSON object.")

    from . import safeguards as _sg

    _sg.validate_handoff_hop(
        payload,
        previous_handoff=previous_handoff,
        require_human_authorized=True,
        raise_on_error=True,
    )

    required_keys = (
        "schema_version",
        "from",
        "to",
        "hop",
        "max_hops",
        "human_authorized",
        "new_information_since_last_hop",
        "open_after_cold_read",
        "question",
        "estimand",
        "independent_unit",
        "question_origin",
        "exposure_status",
        "evidence",
    )
    for k in required_keys:
        if k not in payload:
            raise ValueError(f"DISCOVERY_HANDOFF.json missing required key '{k}'.")

    for banned in BANNED_HANDOFF_KEYS:
        if banned in payload:
            raise ValueError(f"DISCOVERY_HANDOFF.json contains prohibited key '{banned}'.")

    max_hops = int(payload.get("max_hops", 2))
    hop = int(payload.get("hop", 1))
    if max_hops != 2 or hop < 1 or hop > 2:
        raise HandoffHopLimitError(
            f"Unilateral handoff requires 1 <= hop <= 2 and max_hops == 2 (got hop={hop}, max_hops={max_hops})."
        )
    if payload.get("human_authorized") is not True:
        raise HandoffHopLimitError("Unilateral handoff requires explicit human_authorized=True (--human-authorized).")
    if payload.get("open_after_cold_read") is not True:
        raise ValueError("DISCOVERY_HANDOFF.json must enforce open_after_cold_read=True.")
    if hop == 2 and not str(payload.get("new_information_since_last_hop") or "").strip():
        raise HandoffHopLimitError(
            "Second handoff hop (hop=2) requires non-empty 'new_information_since_last_hop'."
        )

    ev_list = payload.get("evidence")
    if not isinstance(ev_list, list) or not ev_list:
        raise ValueError("DISCOVERY_HANDOFF.json 'evidence' must be a non-empty list.")
    for item in ev_list:
        if not isinstance(item, dict) or "reproduction_scope" not in item:
            raise ValueError("Every handoff evidence entry must specify 'reproduction_scope'.")

    return payload


class HandoffPackager:
    """Builds 24-section RESEARCH_DESIGN_v01.md, companion plans, and clean RESEARCH_HANDOFF.zip."""

    def __init__(
        self,
        workspace: WorkspaceManager,
        state_store: StateStore,
        ledgers: LedgerStore | None = None,
    ) -> None:
        self.workspace = workspace
        self.state_store = state_store
        self.ledgers = ledgers or state_store.ledgers
        self.design_dir = self.workspace.workspace_root / "08_RESEARCH_DESIGN"
        self.handoff_dir = self.workspace.workspace_root / "09_HANDOFF"

    def _find_approved_decision_f(self, project_id: str | None = None) -> dict[str, Any] | None:
        return PIGovernance.check_authorization(
            self.ledgers,
            category=DecisionCategory.DECISION_F,
            required_grant="DESIGN_FREEZE",
            project_id=project_id,
        )

    def _ledger_has_prior_projects(self, active_pid: str | None) -> bool:
        clean_pid = str(active_pid or "").strip()
        if not clean_pid:
            return False
        for lname in ("decisions", "tests", "evidence"):
            for rec in self.ledgers.read_all(lname):
                r_pid = str(rec.get("project_id") or "").strip()
                if r_pid and r_pid != clean_pid:
                    return True
        return False

    @staticmethod
    def _record_matches_project(
        rec: dict[str, Any],
        active_pid: str | None,
        *,
        has_prior_projects: bool = False,
    ) -> bool:
        clean_pid = str(active_pid or "").strip()
        if not clean_pid:
            return True
        r_pid = str(rec.get("project_id") or "").strip()
        if r_pid:
            return r_pid == clean_pid
        return not has_prior_projects

    @property
    def _freeze_digests_path(self) -> Path:
        return self.workspace.workspace_root / "_internal" / "design_freeze_digests.json"

    def _load_freeze_digests(self) -> dict[str, dict[str, str]]:
        p = self._freeze_digests_path
        if not p.is_file():
            return {}
        try:
            obj = json.loads(p.read_text(encoding="utf-8"))
            return obj if isinstance(obj, dict) else {}
        except (OSError, UnicodeDecodeError, json.JSONDecodeError):
            return {}

    def _record_freeze_digest(self, filename: str, *, canonical_sha256: str, file_bytes: bytes) -> None:
        digests = self._load_freeze_digests()
        digests[filename] = {
            "canonical_sha256": canonical_sha256,
            "file_sha256": sha256_bytes(file_bytes),
            "recorded_utc": utc_now_iso(),
        }
        atomic_write_json(self._freeze_digests_path, digests)

    def _determine_design_version(self, canonical_sha256: str) -> tuple[str, Path, list[str], bool]:
        """Determine next or unchanged design version, treating missing/corrupt freeze digests as unverifiable (D-P0-17, NEW D-R2-P1-04)."""
        self.design_dir.mkdir(parents=True, exist_ok=True)
        ver_re = re.compile(r"^RESEARCH_DESIGN_v(\d+)\.md$")
        numbered_files: list[tuple[int, Path]] = []
        for p in self.design_dir.iterdir():
            if p.is_file():
                m_v = ver_re.match(p.name)
                if m_v:
                    numbered_files.append((int(m_v.group(1)), p))
        numbered_files.sort(key=lambda pair: (pair[0], pair[1].name))

        if not numbered_files:
            return "v01", self.design_dir / "RESEARCH_DESIGN_v01.md", ["v01: Initial design snapshot after Decision F."], False

        cur_num, latest_file = numbered_files[-1]
        prev_bytes = latest_file.read_bytes()
        prev_text = prev_bytes.decode("utf-8", errors="replace")
        disk_file_sha = sha256_bytes(prev_bytes)

        m_sha = re.search(r"<!--\s*canonical_design_sha256:\s*([0-9a-f]{64})\s*-->", prev_text)
        prev_sha = m_sha.group(1) if m_sha else ""

        digests = self._load_freeze_digests()
        recorded_meta = digests.get(latest_file.name) if isinstance(digests.get(latest_file.name), dict) else {}
        expected_file_sha = str((recorded_meta or {}).get("file_sha256") or "")
        expected_canon_sha = str((recorded_meta or {}).get("canonical_sha256") or "")
        # Require intact authoritative digest record matching disk bytes; missing/corrupt digest never silently authenticates (NEW D-R2-P1-04)!
        unverified_or_edited = (
            (not expected_file_sha)
            or (expected_file_sha != disk_file_sha)
            or (bool(expected_canon_sha) and expected_canon_sha != prev_sha)
        )

        changelog = [f"v{v_num:02d}: Design snapshot ({f_obj.name})." for v_num, f_obj in numbered_files]
        if (not unverified_or_edited) and prev_sha and prev_sha == canonical_sha256:
            ver = f"v{cur_num:02d}"
            return ver, latest_file, changelog, True

        next_num = cur_num + 1
        while (self.design_dir / f"RESEARCH_DESIGN_v{next_num:02d}.md").exists():
            next_num += 1
        next_ver = f"v{next_num:02d}"
        if unverified_or_edited:
            changelog.append(
                f"{next_ver}: Post-freeze manual edit or missing digest detected on {latest_file.name}; preserved snapshot and allocated new version."
            )
        else:
            changelog.append(f"{next_ver}: Post-freeze revision regenerated from updated authoritative ledgers.")
        return next_ver, self.design_dir / f"RESEARCH_DESIGN_{next_ver}.md", changelog, False

    def audit_provenance_integrity(
        self,
        selected_questions: list[dict[str, Any]],
        *,
        claimed_origins_override: dict[str, str] | None = None,
        project_id: str | None = None,
    ) -> dict[str, str]:
        looks = self.ledgers.get_effective_looks()
        has_any_visible_look = any(bool(lk.get("result_visible", True)) for lk in looks)
        has_prior_pids = self._ledger_has_prior_projects(project_id)

        completed_confirmatory_tests: dict[str, dict[str, Any]] = {}
        for t in self.ledgers.read_all("tests"):
            if not self._record_matches_project(t, project_id, has_prior_projects=has_prior_pids):
                continue
            if (
                t.get("status") == "COMPLETED"
                and t.get("partition") in {"holdout", "independent"}
                and t.get("outcome_label") == "CONFIRMED_WITHIN_SCOPE"
            ):
                tid_s = str(t.get("test_id") or "").strip()
                if tid_s:
                    completed_confirmatory_tests[tid_s] = t

        valid_confirmed_pairs: set[tuple[str, int]] = set()
        for ev in self.ledgers.read_all("evidence"):
            if not self._record_matches_project(ev, project_id, has_prior_projects=has_prior_pids):
                continue
            crec = ev.get("confirmation_record")
            if (
                isinstance(crec, dict)
                and crec.get("permitted") is True
                and crec.get("label") == "CONFIRMED_WITHIN_SCOPE"
                and (crec.get("partition") or crec.get("validation_partition")) in {"holdout", "independent"}
            ):
                ev_qid = str(crec.get("question_id") or ev.get("question_id") or "").strip()
                ev_ver = int(crec.get("estimand_version") or ev.get("estimand_version") or 1)
                ev_tid = str(crec.get("test_id") or "").strip()
                ev_part = str(crec.get("partition") or crec.get("validation_partition") or "").strip()
                ev_sha = str(crec.get("script_sha256") or "").strip()
                if not ev_tid:
                    continue
                t_match = completed_confirmatory_tests.get(ev_tid)
                if t_match is None:
                    continue
                if (
                    str(t_match.get("question_id") or "") != ev_qid
                    or int(t_match.get("estimand_version", 1)) != ev_ver
                    or str(t_match.get("partition") or "") != ev_part
                ):
                    continue
                if ev_sha and t_match.get("script_sha256") and str(t_match["script_sha256"]) != ev_sha:
                    continue
                if ev_qid:
                    valid_confirmed_pairs.add((ev_qid, ev_ver))

        # D-P1-15: accept only pairs the authoritative ledger verifier also confirms (project-scoped, no broad TypeError fallback)
        auth_verified = self.ledgers.get_verified_confirmations(project_id=project_id)
        auth_pairs = {
            (str(v.get("question_id") or ""), int(v.get("estimand_version") or 0))
            for v in auth_verified
            if isinstance(v, dict)
        }
        valid_confirmed_pairs &= auth_pairs

        verified_origins: dict[str, str] = {}
        for q in selected_questions:
            qid = str(q.get("question_id", ""))
            q_ver = int(q.get("estimand_version", 1))
            stored_origin = str(q.get("origin") or QuestionOrigin.POST_DATA.value).strip()
            claimed_origin = (
                str(claimed_origins_override[qid]).strip()
                if (claimed_origins_override and qid in claimed_origins_override and claimed_origins_override[qid] is not None)
                else stored_origin
            )
            if claimed_origin not in {QuestionOrigin.PRE_DATA.value, QuestionOrigin.POST_DATA.value}:
                raise ProvenanceLaunderingError(f"Invalid question origin '{claimed_origin}' for '{qid}'.")
            if stored_origin == QuestionOrigin.POST_DATA.value and claimed_origin == QuestionOrigin.PRE_DATA.value:
                raise ProvenanceLaunderingError(
                    f"Anti-HARKing violation: POST-DATA question '{qid}' cannot be relabeled PRE-DATA."
                )
            # Reject conflicting origin override on an unverified PRE-DATA candidate so audit and rendered origin never diverge (NEW D-R4-P1-01)!
            if claimed_origins_override and qid in claimed_origins_override and claimed_origin != stored_origin:
                raise ProvenanceLaunderingError(
                    f"Conflicting origin override for '{qid}': stored origin is '{stored_origin}' while override supplied '{claimed_origin}'; "
                    "update the authoritative candidate origin before freezing design (NEW D-R4-P1-01)."
                )
            if claimed_origin == QuestionOrigin.PRE_DATA.value:
                reg_ok = (
                    q.get("registered_before_variable_looks") is True
                    or q.get("pre_data_registered_before_look") is True
                )
                att_ok = (
                    q.get("pi_pre_data_attestation") is True
                    or q.get("pi_attested_pre_data") is True
                )
                if has_any_visible_look and not reg_ok:
                    raise ProvenanceLaunderingError(
                        f"Anti-HARKing violation: '{qid}' claims PRE-DATA after visible dataset looks without prior registration."
                    )
                if not att_ok:
                    raise ProvenanceLaunderingError(
                        f"Anti-HARKing violation: '{qid}' claims PRE-DATA without explicit PI attestation (D36)."
                    )
            if q.get("confirmation_status") == "CONFIRMED_WITHIN_SCOPE" and (qid, q_ver) not in valid_confirmed_pairs:
                raise ProvenanceLaunderingError(
                    f"INV-07 violation: '{qid}' (estimand_version={q_ver}) claims CONFIRMED_WITHIN_SCOPE "
                    "without matching-version unseen holdout/independent ledger proof (D-P1-15)."
                )
            verified_origins[qid] = claimed_origin
        return verified_origins

    def _read_optional_workspace_text(self, relpath: str, max_chars: int = 800) -> str | None:
        fpath = self.workspace.workspace_root / relpath
        if not fpath.is_file():
            return None
        txt = fpath.read_text(encoding="utf-8", errors="replace").strip()
        if not txt:
            return None
        return txt[:max_chars]

    def generate_research_design_suite(
        self,
        state: dict[str, Any],
        *,
        question_ids: list[str] | None = None,
        claimed_origins_override: dict[str, str] | None = None,
        require_decision_f: bool = True,
    ) -> dict[str, Any]:
        """Generate 24-section RESEARCH_DESIGN_v01.md (or v02) + 3 companion planning documents (D43, R2-P1-8)."""
        cur_pid = str(state.get("project_id") or "").strip() or None
        dec_f = self._find_approved_decision_f(project_id=cur_pid)
        if require_decision_f and dec_f is None:
            raise PIDecisionValidationError(
                "Phase 9 RESEARCH_DESIGN generation requires an approved PI Decision F record granting DESIGN_FREEZE for the current project_id."
            )

        all_qs = [q for q in state.get("candidate_questions", []) if isinstance(q, dict)]
        dec_f_scope = {
            str(x).strip()
            for x in ((dec_f or {}).get("scope_ids") or (dec_f or {}).get("question_ids") or [])
            if str(x).strip() and str(x).strip() != "*"
        }

        if question_ids:
            q_filter = {str(x).strip() for x in question_ids if str(x).strip()}
            if require_decision_f and dec_f_scope and not q_filter.issubset(dec_f_scope):
                unauth = sorted(q_filter - dec_f_scope)
                raise PIDecisionValidationError(
                    f"Question(s) {unauth} were not authorized in PI Decision F scope {sorted(dec_f_scope)}."
                )
            selected = [q for q in all_qs if str(q.get("question_id")) in q_filter]
        elif require_decision_f and dec_f_scope:
            selected = [q for q in all_qs if str(q.get("question_id")) in dec_f_scope]
        else:
            selected = [q for q in all_qs if q.get("pi_selected_for_design") is True]

        if not selected:
            raise OrchestrationError("No PI-selected candidate questions available for Phase 9 research design.")

        verified_origins = self.audit_provenance_integrity(
            selected,
            claimed_origins_override=claimed_origins_override,
            project_id=cur_pid,
        )
        # Bind audited origin uniformly across canonical_payload and every rendered section (NEW D-R4-P1-01)!
        selected = [
            dict(q, origin=verified_origins.get(str(q.get("question_id", "")), str(q.get("origin") or QuestionOrigin.POST_DATA.value)))
            for q in selected
        ]

        has_prior_pids = self._ledger_has_prior_projects(cur_pid)
        auth_verified_confs = self.ledgers.get_verified_confirmations(project_id=cur_pid)
        verified_conf_test_keys: set[tuple[str, int, str, str]] = {
            (
                str(v.get("question_id") or "").strip(),
                int(v.get("estimand_version") or 0),
                str(v.get("test_id") or "").strip(),
                str(v.get("partition") or "").strip(),
            )
            for v in auth_verified_confs
            if isinstance(v, dict)
        }
        looks = self.ledgers.get_effective_looks()
        raw_looks_all = self.ledgers.read_all("looks")
        all_test_events = [
            t
            for t in self.ledgers.read_all("tests")
            if self._record_matches_project(t, cur_pid, has_prior_projects=has_prior_pids)
        ]
        tests_latest = [
            t
            for t in self.ledgers.get_latest_pilot_experiments()
            if self._record_matches_project(t, cur_pid, has_prior_projects=has_prior_pids)
        ]
        holdout = self.ledgers.derive_holdout_state()
        prov = self.ledgers.read_all("provenance")
        disagreements = state.get("unresolved_disagreements") or []
        active_hyps = state.get("active_hypotheses") or []

        lit_excerpt = self._read_optional_workspace_text("03_LITERATURE/LITERATURE_MAP.md")
        sampling_excerpt = self._read_optional_workspace_text("01_DATA_ASSETS/SAMPLING_DESIGN.md")
        lineage_excerpt = self._read_optional_workspace_text("01_DATA_ASSETS/DATA_LINEAGE.md")
        limitations_excerpt = self._read_optional_workspace_text("01_DATA_ASSETS/DATA_LIMITATIONS.md")
        vardict_path = self.workspace.workspace_root / "01_DATA_ASSETS/VARIABLE_DICTIONARY.csv"
        inv_path = self.workspace.workspace_root / "01_DATA_ASSETS/DATA_INVENTORY.csv"
        limits_path = self.workspace.workspace_root / "00_PROJECT/RESOURCE_LIMITS.json"
        proj_cfg_path = self.workspace.workspace_root / "00_PROJECT/PROJECT_CONFIG.json"
        sealed_hold_path = self.workspace.workspace_root / "_internal/partitions/holdout_sealed.json"
        if not sealed_hold_path.is_file():
            sealed_hold_path = self.workspace.workspace_root / "_internal/holdout_sealed.json"
        vardict_exists = vardict_path.is_file()
        inv_exists = inv_path.is_file()
        limits_exists = limits_path.is_file()

        # Bound inventory row counts to [0, 10**12] and validate missingness in finite [0.0, 1.0] (NEW D-R4-P0-03)!
        _MAX_SAFE_ROW_COUNT = 10**12
        inv_total_rows = 0
        inv_count_invalid = False
        if inv_exists:
            try:
                with inv_path.open("r", encoding="utf-8-sig", errors="replace", newline="") as fh_inv:
                    for r_inv in csv.DictReader(fh_inv):
                        rc_s = str(r_inv.get("row_count") or r_inv.get("n_rows") or "").strip()
                        if not rc_s:
                            continue
                        if re.fullmatch(r"[0-9]{1,12}", rc_s):
                            rc_v = int(rc_s)
                            if 0 <= rc_v <= _MAX_SAFE_ROW_COUNT and (inv_total_rows + rc_v) <= _MAX_SAFE_ROW_COUNT:
                                inv_total_rows += rc_v
                            else:
                                inv_count_invalid = True
                        else:
                            inv_count_invalid = True
            except (OSError, csv.Error):
                inv_total_rows = 0
        if inv_count_invalid:
            inv_total_rows = 0
        if inv_total_rows == 0 and not inv_count_invalid:
            disc_part_dir = self.workspace.workspace_root / "_internal/partitions/discovery"
            if disc_part_dir.is_dir():
                for dp_tbl in sorted(list(disc_part_dir.rglob("*.csv")) + list(disc_part_dir.rglob("*.tsv"))):
                    if dp_tbl.is_file() and not dp_tbl.is_symlink():
                        try:
                            dp_delim = "\t" if dp_tbl.suffix.lower() == ".tsv" else ","
                            with dp_tbl.open("r", encoding="utf-8-sig", errors="replace", newline="") as fh_dp:
                                dp_rows = [r for r in csv.reader(fh_dp, delimiter=dp_delim) if any(c.strip() for c in r)]
                            if len(dp_rows) >= 2:
                                inv_total_rows = min(_MAX_SAFE_ROW_COUNT, inv_total_rows + (len(dp_rows) - 1))
                        except (OSError, csv.Error):
                            pass

        vardict_by_name: dict[str, dict[str, str]] = {}
        if vardict_exists:
            try:
                with vardict_path.open("r", encoding="utf-8-sig", errors="replace", newline="") as fh_vd:
                    for r_vd in csv.DictReader(fh_vd):
                        v_nm = str(r_vd.get("variable") or r_vd.get("name") or "").strip()
                        v_st = str(r_vd.get("data_status_hint") or r_vd.get("data_status") or "").strip()
                        v_mr = str(r_vd.get("missing_rate") or "").strip()
                        if not (v_nm and v_st and v_mr != ""):
                            continue
                        try:
                            mr_float = float(v_mr)
                        except (TypeError, ValueError, OverflowError):
                            continue
                        if not math.isfinite(mr_float) or not (0.0 <= mr_float <= 1.0):
                            continue
                        vardict_by_name[v_nm.lower()] = {
                            "variable": v_nm,
                            "data_status": v_st,
                            "missing_rate": f"{mr_float:.6g}",
                            "distinct_levels": str(r_vd.get("effective_distinct_levels") or "").strip(),
                            "unit_hint": str(r_vd.get("unit_hint") or "").strip(),
                        }
            except (OSError, csv.Error):
                vardict_by_name = {}

        disc_u_cnt: int | None = None
        hold_u_cnt: int | None = None
        m_du = re.search(r"Discovery Partition Unit Count\*\*:\s*`?([0-9]{1,9})`?", sampling_excerpt or "")
        m_hu = re.search(r"Reserved Holdout Unit Count\*\*:\s*`?([0-9]{1,9})`?", sampling_excerpt or "")
        if m_du:
            disc_u_cnt = int(m_du.group(1))
        if m_hu:
            hold_u_cnt = int(m_hu.group(1))

        sealed_split_verified = False
        sealed_split_summary = ""
        if sealed_hold_path.is_file():
            try:
                sh_obj = json.loads(sealed_hold_path.read_text(encoding="utf-8"))
                if isinstance(sh_obj, dict):
                    s_ucol = str(sh_obj.get("unit_column") or "").strip()
                    s_du = sh_obj.get("discovery_unit_count")
                    if s_du is None and isinstance(sh_obj.get("discovery_units"), list):
                        s_du = len(sh_obj["discovery_units"])
                    s_hu = sh_obj.get("holdout_unit_count")
                    if s_hu is None and isinstance(sh_obj.get("holdout_units"), list):
                        s_hu = len(sh_obj["holdout_units"])
                    has_rel_map = isinstance(sh_obj.get("materialized_relpath_map"), dict) and bool(sh_obj.get("materialized_relpath_map"))
                    if (
                        s_ucol
                        and isinstance(s_du, int)
                        and not isinstance(s_du, bool)
                        and 0 < s_du <= 10**9
                        and isinstance(s_hu, int)
                        and not isinstance(s_hu, bool)
                        and 0 <= s_hu <= 10**9
                        and has_rel_map
                    ):
                        sealed_split_verified = True
                        if disc_u_cnt is None:
                            disc_u_cnt = s_du
                        if hold_u_cnt is None:
                            hold_u_cnt = s_hu
                        sealed_split_summary = f"unit_column={s_ucol}, discovery_units={s_du}, holdout_units={s_hu}, tables={len(sh_obj['materialized_relpath_map'])}"
            except (OSError, UnicodeDecodeError, json.JSONDecodeError):
                sealed_split_verified = False

        res_limits_summary = ""
        if limits_exists:
            try:
                rl_obj = json.loads(limits_path.read_text(encoding="utf-8"))
                if isinstance(rl_obj, dict) and rl_obj.get("mode"):
                    res_limits_summary = f"mode={rl_obj.get('mode')}, max_agent_calls={rl_obj.get('max_agent_calls')}, max_pilot_tests={rl_obj.get('max_pilot_tests')}"
            except (OSError, UnicodeDecodeError, json.JSONDecodeError):
                res_limits_summary = ""

        # Verify authoritative D06 provider-specific consent from PROJECT_CONFIG.json + scoped Decision G per ROW_LEVEL provider (D-P1-14, Claude R6 P2)!
        valid_consent_tiers = {"NONE", "BRIEF_ONLY", "BRIEF_AND_AGGREGATES", "ROW_LEVEL"}
        d06_consent_items: list[str] = []
        row_level_targets: list[str] = []
        cfg_consent_valid = False
        if proj_cfg_path.is_file():
            try:
                pc_obj = json.loads(proj_cfg_path.read_text(encoding="utf-8"))
                if isinstance(pc_obj, dict):
                    def_tier = str(pc_obj.get("default_consent_tier") or "").strip().upper()
                    if def_tier in valid_consent_tiers:
                        cfg_consent_valid = True
                        d06_consent_items.append(f"default_tier={def_tier}")
                        if def_tier == "ROW_LEVEL":
                            row_level_targets.append("PROVIDER_PACKETS")
                        allow_raw = str(pc_obj.get("allow_providers") or "")
                        allowed_provs = [p.strip().lower() for p in allow_raw.split(",") if p.strip()]
                        cfg_provs = pc_obj.get("providers") if isinstance(pc_obj.get("providers"), dict) else {}
                        all_cfg_prov_names = sorted(set(allowed_provs) | {str(k).strip().lower() for k in cfg_provs.keys() if str(k).strip()})
                        for p_nm in all_cfg_prov_names:
                            p_meta = cfg_provs.get(p_nm) if isinstance(cfg_provs.get(p_nm), dict) else {}
                            raw_pt = str((p_meta or {}).get("consent_tier") or def_tier).strip().upper()
                            if raw_pt not in valid_consent_tiers:
                                cfg_consent_valid = False
                                break
                            d06_consent_items.append(f"{p_nm}={raw_pt}")
                            if raw_pt == "ROW_LEVEL":
                                row_level_targets.append(p_nm)
            except (OSError, UnicodeDecodeError, json.JSONDecodeError):
                cfg_consent_valid = False

        avail_ag_state = state.get("available_agents") if isinstance(state.get("available_agents"), dict) else {}
        for p_nm in ("gemini", "claude", "codex", "agora"):
            p_info = avail_ag_state.get(p_nm)
            if isinstance(p_info, dict) and p_info.get("consent_tier") is not None:
                p_tier = str(p_info.get("consent_tier") or "").strip().upper()
                if p_tier not in valid_consent_tiers:
                    cfg_consent_valid = False
                else:
                    tag_entry = f"{p_nm}={p_tier}"
                    if tag_entry not in d06_consent_items:
                        d06_consent_items.append(tag_entry)
                    if p_tier == "ROW_LEVEL" and p_nm not in row_level_targets:
                        row_level_targets.append(p_nm)

        def _has_row_level_dec_g_for_target(tgt_name: str) -> bool:
            aliases = [tgt_name, "PROVIDER_PACKETS"] if tgt_name != "PROVIDER_PACKETS" else ["PROVIDER_PACKETS"]
            for grant_alias in ("ROW_LEVEL_CONSENT", "PROVIDER_ROW_LEVEL"):
                hit_g = PIGovernance.check_authorization(
                    self.ledgers,
                    category=DecisionCategory.DECISION_G,
                    required_grant=grant_alias,
                    target_aliases=aliases,
                    project_id=(cur_pid or None),
                )
                if hit_g is not None:
                    return True
            return False

        row_level_auth_ok = all(_has_row_level_dec_g_for_target(rt) for rt in set(row_level_targets))
        d06_consent_verified = cfg_consent_valid and bool(d06_consent_items) and row_level_auth_ok
        d06_consent_summary = ", ".join(d06_consent_items) if d06_consent_items else ""

        selected_q_ver_map: dict[str, int] = {
            str(q.get("question_id")): int(q.get("estimand_version", 1) or 1)
            for q in selected
        }

        def _hyp_matches_current_version(h_obj: dict[str, Any], qid_k: str, q_ver_k: int) -> bool:
            if str(h_obj.get("question_id") or "").strip() != qid_k:
                return False
            if "estimand_version" in h_obj and h_obj.get("estimand_version") is not None:
                hv = h_obj["estimand_version"]
                if isinstance(hv, bool):
                    return False
                try:
                    return int(hv) == q_ver_k
                except (TypeError, ValueError):
                    return False
            # Unversioned hypotheses belong exclusively to initial estimand_version == 1; revised questions require explicit version binding (NEW D-R4-P1-02)!
            return q_ver_k == 1

        relevant_active_hyps = [
            h
            for h in active_hyps
            if isinstance(h, dict)
            and str(h.get("question_id") or "").strip() in selected_q_ver_map
            and _hyp_matches_current_version(
                h,
                str(h.get("question_id") or "").strip(),
                selected_q_ver_map[str(h.get("question_id") or "").strip()],
            )
        ]

        def _has_valid_named_info_count_4(val: Any) -> bool:
            """Require all 4 named §3.5 quantities (rows, independent units, effective driver levels, independent error sources) as positive integers (D-P1-14)."""
            if not isinstance(val, dict):
                return False
            required_groups = (
                ("n_rows", "rows", "n_total_observations", "total_rows"),
                ("n_independent_units", "independent_units", "n_units"),
                ("n_effective_driver_levels", "effective_driver_levels"),
                ("n_independent_error_sources", "independent_error_sources"),
            )
            for key_group in required_groups:
                matched_v = next((val.get(k) for k in key_group if k in val and val.get(k) is not None), None)
                if not isinstance(matched_v, int) or isinstance(matched_v, bool) or not (1 <= matched_v <= _MAX_SAFE_ROW_COUNT):
                    return False
            return True

        def _has_substantive_commitment(val: Any) -> bool:
            if isinstance(val, dict):
                return any(v not in (None, "", [], {}) and str(v).strip() != MISSING_COMMITMENT_MARKER for v in val.values())
            if isinstance(val, str):
                s = val.strip()
                return len(s) >= 8 and s != MISSING_COMMITMENT_MARKER
            return False

        # Check ALL pre-commitment sections strictly per question without substituting derived proxies (R2-P1-8, R3-P1-2, D-P1-14)!
        missing_commitments: list[str] = []
        if dec_f is None:
            missing_commitments.append("workspace:decision_f_authorization")
        if not lit_excerpt:
            missing_commitments.append("workspace:literature_synthesis")
        if not all(_has_valid_named_info_count_4(q.get("information_count_4")) for q in selected):
            missing_commitments.append("workspace:sampling_hierarchy_and_information_count")

        def _question_has_measurement_error_commitment(q_item: dict[str, Any]) -> bool:
            if not _has_substantive_commitment(q_item.get("measurement_error_assessment")):
                return False
            if vardict_by_name:
                kvs = q_item.get("key_variables")
                if isinstance(kvs, list) and kvs:
                    return all(str(kv).strip().lower() in vardict_by_name for kv in kvs if str(kv).strip())
            return True

        if not all(_question_has_measurement_error_commitment(q) for q in selected):
            missing_commitments.append("workspace:variable_dictionary_and_measurement_error")
        if not res_limits_summary or not d06_consent_verified:
            missing_commitments.append("workspace:resource_limits_and_consent")

        def _question_has_explicit_permit_decision(q_item: dict[str, Any]) -> bool:
            req_fp = q_item.get("requires_field_permits")
            if not isinstance(req_fp, bool):
                return False
            if req_fp is True:
                return bool(str(q_item.get("permit_terms") or "").strip())
            return bool(
                str(
                    q_item.get("permit_exemption_reason")
                    or q_item.get("permits_not_applicable_reason")
                    or q_item.get("permit_terms")
                    or ""
                ).strip()
            )

        if not all(_question_has_explicit_permit_decision(q) for q in selected):
            missing_commitments.append("workspace:field_and_ethics_permits")

        prereg_confirmatory_q_vers: set[tuple[str, int]] = set()
        for t_ev in all_test_events:
            if t_ev.get("status") == "REGISTERED_PLAN" and t_ev.get("partition") in {"holdout", "independent"}:
                tq_s = str(t_ev.get("question_id") or "").strip()
                try:
                    tv_i = int(t_ev.get("estimand_version", 0) or 0)
                except (TypeError, ValueError):
                    tv_i = 0
                if tq_s and tv_i > 0:
                    prereg_confirmatory_q_vers.add((tq_s, tv_i))

        def _question_has_validation_and_independence_commitment(q_item: dict[str, Any]) -> bool:
            qid_v = str(q_item.get("question_id") or "").strip()
            q_ver = int(q_item.get("estimand_version", 1) or 1)
            gates_map = q_item.get("gates_g1_g4") if isinstance(q_item.get("gates_g1_g4"), dict) else {}
            gates_all_pass = all(str(gates_map.get(gk) or "").upper() == "PASS" for gk in ("G1", "G2", "G3", "G4"))
            fals_ok = bool(q_item.get("falsification_completed") is True) and int(q_item.get("falsified_estimand_version") or 0) == q_ver
            if not (gates_all_pass and fals_ok):
                return False
            has_val_proto = (
                _has_substantive_commitment(q_item.get("validation_protocol"))
                or ((qid_v, q_ver) in prereg_confirmatory_q_vers)
            )
            if not has_val_proto:
                return False
            explicit_err_ok = bool((dec_f or {}).get("error_source_independent_attested") is True) or (
                str(q_item.get("error_source_check") or "").strip().upper() == "PASS"
                and int(q_item.get("error_source_assessed_estimand_version") or 0) == q_ver
                and str(q_item.get("error_source_assessed_partition") or "").strip().lower() in {"holdout", "independent"}
            )
            if not explicit_err_ok:
                return False
            hold_st = str(holdout.get("status") or "NONE")
            uses_indep_only = str(q_item.get("error_source_assessed_partition") or "").strip().lower() == "independent"
            if not uses_indep_only and not (hold_st in {"LOCKED", "OPENED", "SPENT"} and sealed_split_verified):
                return False
            return True

        if not all(_question_has_validation_and_independence_commitment(q) for q in selected):
            missing_commitments.append("workspace:validation_and_independence_protocol")
        for q in selected:
            qid_s = str(q.get("question_id"))
            q_ver_cur = int(q.get("estimand_version", 1) or 1)
            if not (q.get("construct") or q.get("title")):
                missing_commitments.append(f"{qid_s}:construct")
            if not str(q.get("estimand") or "").strip():
                missing_commitments.append(f"{qid_s}:estimand")
            if not q.get("independent_unit"):
                missing_commitments.append(f"{qid_s}:independent_unit")
            if str(q.get("identifiability") or "").strip().upper() != "IDENTIFIABLE":
                missing_commitments.append(f"{qid_s}:identifiability")
            if not (q.get("mechanism") or q.get("mechanism_summary")):
                missing_commitments.append(f"{qid_s}:mechanism")
            q_matched_hyps = [
                h
                for h in active_hyps
                if isinstance(h, dict) and _hyp_matches_current_version(h, qid_s, q_ver_cur)
            ]
            inline_hyps_ver_ok = (
                q_ver_cur == 1
                or (
                    q.get("competing_explanations_estimand_version") is not None
                    and not isinstance(q.get("competing_explanations_estimand_version"), bool)
                    and int(q.get("competing_explanations_estimand_version") or 0) == q_ver_cur
                )
            )
            has_q_rivals = bool(
                q_matched_hyps
                or (inline_hyps_ver_ok and (q.get("null_hypothesis_h0") or q.get("competing_explanations")))
            )
            if not has_q_rivals:
                missing_commitments.append(f"{qid_s}:competing_hypotheses")
            if not (q.get("discriminating_prediction") or q.get("prediction_wedge")):
                missing_commitments.append(f"{qid_s}:prediction_wedge")
            if not q.get("forbidden_observations"):
                missing_commitments.append(f"{qid_s}:forbidden_observations")
            if not (q.get("inclusion_exclusion_rules") or q.get("scope")):
                missing_commitments.append(f"{qid_s}:inclusion_exclusion_rules")
            if not q.get("key_variables"):
                missing_commitments.append(f"{qid_s}:key_variables")
            if not (q.get("model_equation") or q.get("confirmatory_model")):
                missing_commitments.append(f"{qid_s}:confirmatory_model_specification")
            if not q.get("negative_control"):
                missing_commitments.append(f"{qid_s}:negative_control")
            if not q.get("sensitivity_plan"):
                missing_commitments.append(f"{qid_s}:sensitivity_plan")
            if not (q.get("mde") or q.get("informative_null_value") or q.get("null_value_mde")):
                missing_commitments.append(f"{qid_s}:minimum_detectable_effect")
            # Never treat strongest_reason_not_to_pursue as an operational stop rule (R4 P2, D-P1-14)!
            if not (q.get("stop_condition") or q.get("stop_rule")):
                missing_commitments.append(f"{qid_s}:stop_rule")

        is_complete = len(missing_commitments) == 0
        readiness_status = (
            "FROZEN_CONFIRMATORY_READY"
            if is_complete
            else f"PROVISIONAL_INCOMPLETE_COMMITMENTS ({len(missing_commitments)} item(s) marked {MISSING_COMMITMENT_MARKER})"
        )
        design_title_prefix = (
            "Frozen Confirmatory Research Design"
            if is_complete
            else "Provisional Research Design — Incomplete Pre-Commitments"
        )

        def _sanitize_test_outcome_label(t_obj: dict[str, Any]) -> str:
            raw_lbl = str(t_obj.get("outcome_label") or "").strip()
            t_key = (
                str(t_obj.get("question_id") or "").strip(),
                int(t_obj.get("estimand_version") or 0),
                str(t_obj.get("test_id") or "").strip(),
                str(t_obj.get("partition") or "").strip(),
            )
            if any(tok in raw_lbl.upper() for tok in ("CONFIRMED", "REPRODUCED")) and t_key not in verified_conf_test_keys:
                return "UNVERIFIED_HISTORICAL_CLAIM_QUARANTINED"
            return raw_lbl

        # Include EVERY readiness-determining input, sanitized test outcomes, missing_commitments, & effective readiness in canonical_payload (NEW D-R3-P1-04, NEW D-R4-P0-02)!
        canonical_payload = {
            "project_id": state.get("project_id"),
            "decision_f_id": (dec_f or {}).get("decision_id"),
            "decision_f_option": (dec_f or {}).get("chosen_option"),
            "decision_f_error_attested": bool((dec_f or {}).get("error_source_independent_attested") is True),
            "selected_questions": selected,
            "looks_seqs": [(lk.get("record_id"), lk.get("state_revision"), lk.get("kind"), lk.get("partition"), lk.get("result_visible"), lk.get("visibility_status"), lk.get("question_ids")) for lk in looks],
            "raw_looks_count": len(raw_looks_all),
            "test_events_count": len(all_test_events),
            "tests_latest": [(t.get("test_id"), t.get("status"), _sanitize_test_outcome_label(t), t.get("script_sha256"), t.get("estimand_version")) for t in tests_latest],
            "holdout": holdout,
            "sealed_split_summary": sealed_split_summary,
            "provenance_count": len(prov),
            "frozen_proposals": (state.get("frozen_proposals") or {}).get("proposals") or {},
            "active_hypotheses": relevant_active_hyps,
            "unresolved_disagreements": disagreements,
            "lit_excerpt": lit_excerpt,
            "sampling_excerpt": sampling_excerpt,
            "lineage_excerpt": lineage_excerpt,
            "limitations_excerpt": limitations_excerpt,
            "vardict_exists": vardict_exists,
            "vardict_entries": sorted(vardict_by_name.items()),
            "inv_exists": inv_exists,
            "inv_total_rows": inv_total_rows,
            "limits_exists": limits_exists,
            "res_limits_summary": res_limits_summary,
            "d06_consent_summary": d06_consent_summary,
            "d06_consent_verified": d06_consent_verified,
            "missing_commitments": list(missing_commitments),
            "readiness_status": readiness_status,
        }
        canonical_sha = sha256_text(json.dumps(canonical_payload, sort_keys=True, ensure_ascii=False))
        ver_tag, design_path, changelog, reuse_existing_unchanged = self._determine_design_version(canonical_sha)

        now = utc_now_iso()
        q_titles = "; ".join(
            f"{q.get('question_id')}: {q.get('question') or q.get('question_text') or q.get('title') or q.get('working_title') or q.get('estimand_id') or MISSING_COMMITMENT_MARKER}"
            for q in selected
        )
        origins_summary = ", ".join(
            f"{q.get('question_id')}={q.get('origin', 'POST-DATA')} (estimand_v={q.get('estimand_version', 1)}, screening={q.get('pilot_screening_status', 'UNSCREENED')}, confirm={q.get('confirmation_status', 'UNCONFIRMED')})"
            for q in selected
        )

        visible_looks_cnt = sum(1 for lk in looks if bool(lk.get("result_visible", True)))
        look_lines = [
            f"- `{lk.get('record_id')}` | rev=`{lk.get('state_revision')}` | kind=`{lk.get('kind')}` | partition=`{lk.get('partition')}` | visible=`{lk.get('result_visible')}` (`{lk.get('visibility_status', 'VISIBLE')}`) | questions=`{lk.get('question_ids')}`"
            for lk in looks
        ] or ["- Zero effective data looks recorded in `looks.jsonl`."]

        fp_props = (state.get("frozen_proposals") or {}).get("proposals") or {}
        indep_lines: list[str] = []
        for ag, meta in sorted(fp_props.items()):
            if isinstance(meta, dict):
                indep_rec = meta.get("independence_record") or {}
                indep_lines.append(
                    f"- Agent `{ag}`: status=`{meta.get('status')}`, sha256=`{meta.get('sha256')}`, "
                    f"grade=`{indep_rec.get('isolation_grade', 'UNVERIFIED')}`, exposure=`{indep_rec.get('exposure', 'UNVERIFIED')}`, "
                    f"file_reach=`{indep_rec.get('file_reach', 'UNVERIFIED')}`"
                )
        if not indep_lines:
            indep_lines.append(f"- Multi-agent proposal freeze records: none recorded (`provenance.jsonl` entries=`{len(prov)}`).")

        all_questions_val_verified = all(_question_has_validation_and_independence_commitment(q) for q in selected)
        hold_indep_line = (
            f"- **Verified Sealed Split & Error-Source Independence**: `{sealed_split_summary or 'external_independent_dataset'}` | pi_error_source_attested=`{bool((dec_f or {}).get('error_source_independent_attested') is True)}`"
            if all_questions_val_verified
            else f"- **Verified Sealed Split & Error-Source Independence**: `{MISSING_COMMITMENT_MARKER}`"
        )
        hold_block = (
            f"- **Holdout Ledger Status**: `{holdout['status']}` (`openings_count={holdout['openings_count']}`, `distinct_visible_results={holdout['distinct_visible_results']}`)\n"
            f"- **Splitting Unit Column**: `{holdout.get('unit_column') or 'not_applicable'}`\n"
            f"{hold_indep_line}\n"
            f"- **Registered Question Families**: `{holdout.get('registered_families')}`\n"
            f"- **Locked Per-Question Scripts**: `{holdout.get('scripts_by_question') or holdout.get('latest_script_sha256')}`\n"
            f"- **Scope Limit**: Internal study holdout tests out-of-sample generalization within the sampled hierarchy only, not cross-biome transportability."
        )

        # Reconcile launch and terminal events per attempt in ledger order so mixed histories never undercount (D-P1-17)!
        terminal_statuses_7 = {
            "COMPLETED",
            "FAILED",
            "TIMED_OUT",
            "TIMEOUT",
            "ABANDONED",
            "INCONCLUSIVE",
            "REJECTED_CONFIRMATION",
        }
        reg_plans = [t for t in all_test_events if t.get("status") == "REGISTERED_PLAN"]
        adjudication_events = [
            t
            for t in all_test_events
            if bool((t.get("metrics") or {}).get("family_adjudication_update") is True)
        ]
        terminal_runs = [
            t
            for t in all_test_events
            if t.get("status") in terminal_statuses_7
            and not bool((t.get("metrics") or {}).get("family_adjudication_update") is True)
        ]
        open_launches_by_tid: dict[str, int] = {}
        exec_attempts_count = 0
        executed_distinct_tid_set: set[str] = set()
        for t_ev_ord in all_test_events:
            if bool((t_ev_ord.get("metrics") or {}).get("family_adjudication_update") is True):
                continue
            tid_ord = str(t_ev_ord.get("test_id") or "").strip()
            st_ord = str(t_ev_ord.get("status") or "").strip()
            if st_ord == "RUNNING":
                exec_attempts_count += 1
                if tid_ord:
                    open_launches_by_tid[tid_ord] = open_launches_by_tid.get(tid_ord, 0) + 1
                    executed_distinct_tid_set.add(tid_ord)
            elif st_ord in terminal_statuses_7:
                if tid_ord:
                    executed_distinct_tid_set.add(tid_ord)
                if tid_ord and open_launches_by_tid.get(tid_ord, 0) > 0:
                    open_launches_by_tid[tid_ord] -= 1
                else:
                    exec_attempts_count += 1

        mult_lines: list[str] = []
        for t in tests_latest:
            t_m = t.get("metrics") if isinstance(t.get("metrics"), dict) else {}
            raw_p_disp = t_m.get("raw_p_value", "n/a")
            adj_p_disp = t_m.get("holm_family_adjusted_p_value", t_m.get("adjusted_p_value", "n/a"))
            fam_n_disp = t_m.get("family_total_tests", "n/a")
            safe_lbl_disp = _sanitize_test_outcome_label(t)
            mult_lines.append(
                f"- `{t.get('test_id')}` (parent=`{t.get('parent_test_id') or 'ROOT'}`, q=`{t.get('question_id')}`, "
                f"v=`{t.get('estimand_version')}`, partition=`{t.get('partition')}`) -> status=`{t.get('status')}`, "
                f"label=`{safe_lbl_disp}`, family_m=`{fam_n_disp}`, raw_p=`{raw_p_disp}`, adj_p=`{adj_p_disp}`"
            )
        if not mult_lines:
            mult_lines = ["- Zero registered or executed test records in `tests.jsonl`."]

        hyp_lines = [
            f"- `{h.get('hypothesis_id', f'H{idx}')}` (`{h.get('question_id', '')}`, `v={h.get('estimand_version', 1)}`, `{h.get('relation', 'competing')}`): {h.get('statement', '')}"
            for idx, h in enumerate(relevant_active_hyps, start=1)
        ]
        if not hyp_lines:
            for q in selected:
                q_ver_cur = int(q.get("estimand_version", 1) or 1)
                inline_ok = q_ver_cur == 1 or (
                    q.get("competing_explanations_estimand_version") is not None
                    and not isinstance(q.get("competing_explanations_estimand_version"), bool)
                    and int(q.get("competing_explanations_estimand_version") or 0) == q_ver_cur
                )
                h0_q = q.get("null_hypothesis_h0") if inline_ok else None
                comp_q = q.get("competing_explanations") if inline_ok else None
                if h0_q or comp_q:
                    hyp_lines.append(
                        f"- `{q.get('question_id')}` (`v={q_ver_cur}`): H0=`{h0_q or MISSING_COMMITMENT_MARKER}` | Competing=`{comp_q or MISSING_COMMITMENT_MARKER}`"
                    )
        if not hyp_lines:
            hyp_lines = [f"- Competing hypothesis matrix: `{MISSING_COMMITMENT_MARKER}`."]

        wedge_lines = [
            f"- `{q.get('question_id')}`: discriminating_prediction=`{q.get('discriminating_prediction') or q.get('prediction_wedge') or MISSING_COMMITMENT_MARKER}` | forbidden_observations=`{q.get('forbidden_observations') or MISSING_COMMITMENT_MARKER}`"
            for q in selected
        ]

        mech_lines = [
            f"- `{q.get('question_id')}` (`unit={q.get('independent_unit') or MISSING_COMMITMENT_MARKER}`): `{q.get('mechanism') or q.get('mechanism_summary') or MISSING_COMMITMENT_MARKER}`"
            for q in selected
        ]

        model_lines = [
            f"- `{q.get('question_id')}` primary confirmatory specification: `{q.get('model_equation') or q.get('confirmatory_model') or MISSING_COMMITMENT_MARKER}`"
            + (f" (screening MVT note: `{q.get('minimum_viable_test')}`)" if (not (q.get("model_equation") or q.get("confirmatory_model")) and q.get("minimum_viable_test")) else "")
            for q in selected
        ]

        # Do NOT invent fallback negative control prose when unrecorded (R2-P1-8)
        nc_lines = [
            f"- `{q.get('question_id')}` negative control: `{q.get('negative_control') or MISSING_COMMITMENT_MARKER}`"
            for q in selected
        ]

        mde_lines = [
            f"- `{q.get('question_id')}` MDE / informative null & stop rule: MDE=`{q.get('mde') or q.get('informative_null_value') or q.get('null_value_mde') or MISSING_COMMITMENT_MARKER}` | stop_rule=`{q.get('stop_condition') or q.get('stop_rule') or MISSING_COMMITMENT_MARKER}`"
            for q in selected
        ]

        inc_exc_lines = [
            f"- `{q.get('question_id')}` population & inclusion/exclusion rules: `{q.get('inclusion_exclusion_rules') or q.get('scope') or MISSING_COMMITMENT_MARKER}` (post-hoc outlier dropping prohibited)."
            for q in selected
        ]

        dis_lines = [
            f"- `{d.get('disagreement_id', 'DIS')}` (`{d.get('question_id', 'GLOBAL')}`): {d.get('summary', str(d))}"
            for d in disagreements
            if isinstance(d, dict)
        ] or ["- No unresolved load-bearing inter-agent disputes recorded in `RESEARCH_STATE.json`."]

        dec_f_info = (
            f"Decision `{dec_f.get('decision_id')}` (`{dec_f.get('category')}`, disposition=`{dec_f.get('disposition', 'APPROVED')}`, "
            f"grants=`{dec_f.get('authorizes')}`, gate_override=`{bool(dec_f.get('allow_gate_override', False))}`, "
            f"source=`{dec_f.get('reply_source')}`, settled=`{dec_f.get('settled_utc')}`): `{dec_f.get('chosen_option')}`"
            if dec_f
            else "Unverified preview (Decision F not required by caller)"
        )

        lit_sec = (
            f"Recorded literature synthesis (`03_LITERATURE/LITERATURE_MAP.md`):\n\n{lit_excerpt}"
            if lit_excerpt
            else f"`03_LITERATURE/LITERATURE_MAP.md`: `{MISSING_COMMITMENT_MARKER}` (`MEMORY` items excluded from `REFERENCES.bib`)."
        )
        info_count_lines = "\n".join(
            f"- `{q.get('question_id')}` four-number information count: `{q.get('information_count_4') if _has_valid_named_info_count_4(q.get('information_count_4')) else MISSING_COMMITMENT_MARKER}`"
            for q in selected
        )
        samp_sec = (
            (
                f"Recorded sampling hierarchy (`01_DATA_ASSETS/SAMPLING_DESIGN.md`):\n\n{sampling_excerpt}\n\n{info_count_lines}"
                if sampling_excerpt
                else "\n".join(
                    f"- `{q.get('question_id')}` declared independent unit: `{q.get('independent_unit') or MISSING_COMMITMENT_MARKER}` (`01_DATA_ASSETS/SAMPLING_DESIGN.md` not yet materialized)."
                    for q in selected
                )
                + f"\n{info_count_lines}"
            )
        )

        sections: list[tuple[str, str]] = [
            (
                DESIGN_SECTIONS_24[0],
                f"- **Version**: `{ver_tag}` | **Generated UTC**: `{now}` | **Project ID**: `{state.get('project_id')}`\n"
                f"- **Study Commitment Readiness**: `{readiness_status}`\n"
                f"- **PI Authorization**: {dec_f_info}\n"
                f"- **Epistemic Status**: `{origins_summary}` (Phase 6 pilot screening never constitutes confirmation).",
            ),
            (
                DESIGN_SECTIONS_24[1],
                f"Selected focal question(s): {q_titles}.",
            ),
            (
                DESIGN_SECTIONS_24[2],
                lit_sec,
            ),
            (
                DESIGN_SECTIONS_24[3],
                f"- **Origin Classification (`ENFORCED`)**: {origins_summary}\n"
                f"- **Effective Looks (`looks.jsonl`)**: `{len(looks)}` (`visible={visible_looks_cnt}`, `raw_events={len(raw_looks_all)}`)\n"
                + "\n".join(look_lines),
            ),
            (
                DESIGN_SECTIONS_24[4],
                "\n".join(indep_lines),
            ),
            (
                DESIGN_SECTIONS_24[5],
                "\n".join(
                    f"- `{q.get('question_id')}` construct: `{q.get('construct') or q.get('title') or MISSING_COMMITMENT_MARKER}` (explicitly separated from proxy/product/model outputs)."
                    for q in selected
                ),
            ),
            (
                DESIGN_SECTIONS_24[6],
                "\n".join(
                    f"- `{q.get('question_id')}`: `estimand_id={q.get('estimand_id', q.get('question_id'))}`, `estimand_version={q.get('estimand_version', 1)}`, definition=`{q.get('estimand') or MISSING_COMMITMENT_MARKER}`."
                    for q in selected
                ),
            ),
            (
                DESIGN_SECTIONS_24[7],
                "\n".join(mech_lines),
            ),
            (
                DESIGN_SECTIONS_24[8],
                "\n".join(hyp_lines),
            ),
            (
                DESIGN_SECTIONS_24[9],
                "\n".join(wedge_lines),
            ),
            (
                DESIGN_SECTIONS_24[10],
                f"- **Data Inventory Present**: `{inv_exists}` (`01_DATA_ASSETS/DATA_INVENTORY.csv`)\n"
                "- Maps input variables across the 11 relational data-status classes (`Direct observation`, `Derived observation`, `Metadata`, `Proxy`, `Remote sensing estimate`, `Model output`, `Reanalysis`, `Imputed value`, `Assumed parameter`, `Counterfactual scenario`, `Unknown`).",
            ),
            (
                DESIGN_SECTIONS_24[11],
                samp_sec,
            ),
            (
                DESIGN_SECTIONS_24[12],
                "\n".join(inc_exc_lines),
            ),
            (
                DESIGN_SECTIONS_24[13],
                f"- **Variable Dictionary Present**: `{vardict_exists}` (`01_DATA_ASSETS/VARIABLE_DICTIONARY.csv`, `verified_variables={len(vardict_by_name)}`, `limitations_audited={bool(limitations_excerpt or lineage_excerpt)}`)\n"
                + "\n".join(
                    f"- `{q.get('question_id')}` key variables & measurement-error/missingness assessment: "
                    f"vars=`{q.get('key_variables') or MISSING_COMMITMENT_MARKER}` | "
                    f"measurement_error=`{q.get('measurement_error_assessment') if _question_has_measurement_error_commitment(q) else MISSING_COMMITMENT_MARKER}`"
                    for q in selected
                ),
            ),
            (
                DESIGN_SECTIONS_24[14],
                "\n".join(
                    f"- `{q.get('question_id')}` identifiability status: `{q.get('identifiability') or 'UNKNOWN'}` | gates=`{q.get('gates_g1_g4') or MISSING_COMMITMENT_MARKER}`"
                    for q in selected
                ),
            ),
            (
                DESIGN_SECTIONS_24[15],
                hold_block,
            ),
            (
                DESIGN_SECTIONS_24[16],
                "\n".join(model_lines),
            ),
            (
                DESIGN_SECTIONS_24[17],
                "\n".join(nc_lines),
            ),
            (
                DESIGN_SECTIONS_24[18],
                "\n".join(
                    f"- `{q.get('question_id')}` missing-data & sensitivity suite: `{q.get('sensitivity_plan') or MISSING_COMMITMENT_MARKER}` (must preserve `estimand_version={q.get('estimand_version', 1)}`)."
                    for q in selected
                ),
            ),
            (
                DESIGN_SECTIONS_24[19],
                f"- **Family-Wise Adjustment Rule**: `{holdout.get('multiplicity_rule') or (dec_f or {}).get('multiplicity_rule', 'holm_bonferroni_familywise')}` "
                f"(`registered_plans={len(reg_plans)}`, `launch_attempts={exec_attempts_count}`, `terminal_runs={len(terminal_runs)}`, `family_adjudications={len(adjudication_events)}`, `executed_distinct_tests={len(executed_distinct_tid_set)}`).\n"
                + "\n".join(mult_lines),
            ),
            (
                DESIGN_SECTIONS_24[20],
                "### Open Disagreements & Scope Limits\n"
                + "\n".join(dis_lines)
                + "\n\n### Version Change Log\n"
                + "\n".join(f"- {cl}" for cl in changelog),
            ),
            (
                DESIGN_SECTIONS_24[21],
                "\n".join(mde_lines),
            ),
            (
                DESIGN_SECTIONS_24[22],
                f"- **Resource Limits (`00_PROJECT/RESOURCE_LIMITS.json`)**: `{res_limits_summary or MISSING_COMMITMENT_MARKER}`\n"
                f"- **Authoritative D06 Provider-Sharing Consent**: `{d06_consent_summary if d06_consent_verified else MISSING_COMMITMENT_MARKER}` (row-level external transmission requires Decision G)\n"
                + "\n".join(
                    f"- `{q.get('question_id')}` site/ethics permit terms: "
                    f"`{(q.get('permit_terms') if q.get('requires_field_permits') is True else (q.get('permit_exemption_reason') or q.get('permits_not_applicable_reason') or q.get('permit_terms'))) if _question_has_explicit_permit_decision(q) else MISSING_COMMITMENT_MARKER}`"
                    for q in selected
                ),
            ),
            (
                DESIGN_SECTIONS_24[23],
                "Every deliverable figure in `figures/FIGxxx/` must ship as a verified 6-file bundle: `figure.png|figure.svg`, `data.csv`, `plot.py`, `caption.md`, `statistics.csv`, and `conclusion.md`.",
            ),
        ]

        rendered_body_only = "\n".join(f"## {heading}\n\n{content}\n" for heading, content in sections)
        if MISSING_COMMITMENT_MARKER in rendered_body_only and is_complete:
            missing_commitments.append("rendered_section_placeholder")
            is_complete = False
            readiness_status = (
                f"PROVISIONAL_INCOMPLETE_COMMITMENTS ({len(missing_commitments)} item(s) marked {MISSING_COMMITMENT_MARKER})"
            )
            design_title_prefix = "Provisional Research Design — Incomplete Pre-Commitments"
            canonical_payload["missing_commitments"] = list(missing_commitments)
            canonical_payload["readiness_status"] = readiness_status
            canonical_sha = sha256_text(json.dumps(canonical_payload, sort_keys=True, ensure_ascii=False))
            ver_tag, design_path, changelog, reuse_existing_unchanged = self._determine_design_version(canonical_sha)
            sections[0] = (
                DESIGN_SECTIONS_24[0],
                f"- **Version**: `{ver_tag}` | **Generated UTC**: `{now}` | **Project ID**: `{state.get('project_id')}`\n"
                f"- **Study Commitment Readiness**: `{readiness_status}`\n"
                f"- **PI Authorization**: {dec_f_info}\n"
                f"- **Epistemic Status**: `{origins_summary}` (Phase 6 pilot screening never constitutes confirmation).",
            )
            sections[20] = (
                DESIGN_SECTIONS_24[20],
                "### Open Disagreements & Scope Limits\n"
                + "\n".join(dis_lines)
                + "\n\n### Version Change Log\n"
                + "\n".join(f"- {cl}" for cl in changelog),
            )

        out_parts = [f"# {design_title_prefix} (`RESEARCH_DESIGN_{ver_tag}.md`)\n"]
        for heading, content in sections:
            out_parts.append(f"## {heading}\n\n{content}\n")
        out_parts.append(f"<!-- canonical_design_sha256: {canonical_sha} -->\n")
        final_design_md = "\n".join(out_parts)

        leaks = scan_text_for_privacy_leaks(final_design_md)
        if leaks:
            raise SearchPrivacyError(f"Privacy leak blocked in RESEARCH_DESIGN_{ver_tag}.md: {leaks[0]}")

        if not reuse_existing_unchanged:
            final_bytes = final_design_md.encode("utf-8")
            atomic_write_bytes(design_path, final_bytes)
            self._record_freeze_digest(design_path.name, canonical_sha256=canonical_sha, file_bytes=final_bytes)
        else:
            digests_now = self._load_freeze_digests()
            if design_path.name not in digests_now and design_path.is_file():
                self._record_freeze_digest(
                    design_path.name,
                    canonical_sha256=canonical_sha,
                    file_bytes=design_path.read_bytes(),
                )

        analysis_md = (
            f"# Primary & Secondary Analysis Plan (`ANALYSIS_PLAN.md` — aligned with `{design_path.name}`)\n\n"
            f"- **Selected Questions**: `{[q.get('question_id') for q in selected]}`\n"
            f"- **Commitment Readiness**: `{readiness_status}`\n"
            f"- **Recorded Specifications**:\n"
            + "\n".join(model_lines)
            + f"\n- **Multiplicity Ledger Count**: `{len(executed_distinct_tid_set)}` executed test(s) (`{exec_attempts_count}` execution attempt(s), `{len(reg_plans)}` registered plan(s), `{len(adjudication_events)}` family adjudication(s)) accounted in `tests.jsonl`.\n"
        )
        validation_md = (
            f"# Confirmatory Validation & Holdout Plan (`VALIDATION_PLAN.md` — aligned with `{design_path.name}`)\n\n"
            f"- **Holdout Status**: `{holdout['status']}` (`openings_count={holdout['openings_count']}`)\n"
            f"- **Confirmation Gate (`ENFORCED`)**: `CONFIRMED_WITHIN_SCOPE` is granted exclusively by `may_confirm()` on pre-registered unseen `holdout` or `independent` error-source datasets for both `PRE-DATA` and `POST-DATA` claims.\n"
        )
        roadmap_md = (
            f"# Execution & Verification Roadmap (`RESEARCH_ROADMAP.md` — aligned with `{design_path.name}`)\n\n"
            f"1. Complete any item marked `{MISSING_COMMITMENT_MARKER}` and register primary analysis plan & script SHA-256 BEFORE `Decision F`.\n"
            f"2. Execute single pre-committed confirmatory validation on unseen holdout or external independent data.\n"
            f"3. Assemble verified 6-file `figures/FIGxxx/` bundles and export `09_HANDOFF/RESEARCH_HANDOFF.zip`.\n"
        )
        atomic_write_bytes(self.design_dir / "ANALYSIS_PLAN.md", analysis_md.encode("utf-8"))
        atomic_write_bytes(self.design_dir / "VALIDATION_PLAN.md", validation_md.encode("utf-8"))
        atomic_write_bytes(self.design_dir / "RESEARCH_ROADMAP.md", roadmap_md.encode("utf-8"))

        return {
            "version": ver_tag,
            "is_complete": is_complete,
            "readiness_status": readiness_status,
            "missing_commitments": missing_commitments,
            "design_relpath": f"08_RESEARCH_DESIGN/{design_path.name}",
            "companion_relpaths": [
                "08_RESEARCH_DESIGN/ANALYSIS_PLAN.md",
                "08_RESEARCH_DESIGN/VALIDATION_PLAN.md",
                "08_RESEARCH_DESIGN/RESEARCH_ROADMAP.md",
            ],
            "selected_question_ids": [str(q.get("question_id")) for q in selected],
        }

    def _derive_honest_exposure_status(self, state: dict[str, Any], focal: dict[str, Any]) -> str:
        if focal.get("exposure"):
            return str(focal["exposure"])
        fp_props = (state.get("frozen_proposals") or {}).get("proposals") or {}
        exposures: list[str] = []
        for meta in fp_props.values():
            if isinstance(meta, dict) and isinstance(meta.get("independence_record"), dict):
                exp = str(meta["independence_record"].get("exposure") or "").strip().upper()
                if exp:
                    exposures.append(exp)
        if "EXPOSED" in exposures:
            return "EXPOSED"
        if "PARTIAL" in exposures:
            return "PARTIAL"
        if "COLD" in exposures:
            return "COLD"
        return "UNVERIFIED"

    def write_handoff_documents(
        self,
        state: dict[str, Any],
        *,
        hop: int = 1,
        human_authorized: bool = False,
        new_information_since_last_hop: str | None = None,
        previous_handoff: dict[str, Any] | None = None,
        commit_to_disk: bool = True,
    ) -> dict[str, Any]:
        """Write PI_EXECUTIVE_SUMMARY.md, NEXT_ACTIONS.md, and validated DISCOVERY_HANDOFF.json (R2-P1-9, R3-P1-3, D-P1-16)."""
        self.handoff_dir.mkdir(parents=True, exist_ok=True)
        existing_handoff_path = self.handoff_dir / "DISCOVERY_HANDOFF.json"
        resolved_previous = previous_handoff
        auto_loaded_from_disk = False
        # Always load and verify any existing authoritative DISCOVERY_HANDOFF.json on disk, even if previous_handoff was passed (NEW D-R3-P1-03)!
        if existing_handoff_path.is_file():
            try:
                loaded_prev = json.loads(existing_handoff_path.read_text(encoding="utf-8"))
            except (OSError, UnicodeDecodeError, ValueError) as exc:
                raise HandoffHopLimitError(
                    f"Existing 09_HANDOFF/DISCOVERY_HANDOFF.json is unreadable ({exc}); hop progression cannot be verified (NEW D-R3-P1-03)."
                ) from exc
            if not isinstance(loaded_prev, dict):
                raise HandoffHopLimitError(
                    "Existing 09_HANDOFF/DISCOVERY_HANDOFF.json is not a JSON object; hop progression cannot be verified (NEW D-R3-P1-03)."
                )
            if previous_handoff is not None:
                if not isinstance(previous_handoff, dict) or previous_handoff != loaded_prev:
                    raise HandoffHopLimitError(
                        "Caller-supplied previous_handoff mismatches authoritative 09_HANDOFF/DISCOVERY_HANDOFF.json on disk; "
                        "predecessor substitution or history rollback is forbidden (NEW D-R3-P1-03)."
                    )
            else:
                auto_loaded_from_disk = True
            resolved_previous = loaded_prev

        cands = [q for q in state.get("candidate_questions", []) if isinstance(q, dict)]
        cur_pid = str(state.get("project_id") or "").strip() or None
        dec_f = self._find_approved_decision_f(project_id=cur_pid)
        dec_f_qids = {
            str(x)
            for x in ((dec_f or {}).get("scope_ids") or (dec_f or {}).get("question_ids") or [])
            if str(x).strip() and str(x).strip() != "*"
        }
        focal = next(
            (q for q in cands if str(q.get("question_id")) in dec_f_qids),
            next(
                (q for q in cands if q.get("pi_selected_for_design") is True or q.get("verdict") == "GO"),
                cands[0] if cands else {},
            ),
        )
        focal_qid = str(focal.get("question_id") or "").strip()
        focal_ver = int(focal.get("estimand_version", 1)) if focal else 1

        has_prior_pids = self._ledger_has_prior_projects(cur_pid)
        all_ev_records = [
            ev
            for ev in self.ledgers.read_all("evidence")
            if self._record_matches_project(ev, cur_pid, has_prior_projects=has_prior_pids)
        ]
        ev_records = [
            ev
            for ev in all_ev_records
            if not focal_qid
            or not str(ev.get("question_id") or "").strip()
            or (
                str(ev.get("question_id") or "").strip() == focal_qid
                and int(ev.get("estimand_version", focal_ver)) == focal_ver
            )
        ]

        # Prioritize focal-question records and negative/contradictory evidence ahead of global records so truncation never hides contradictions (D-P1-16)!
        def _ev_priority(item_idx_ev: tuple[int, dict[str, Any]]) -> tuple[int, int, int]:
            orig_idx, ev_obj = item_idx_ev
            raw_eq = str(ev_obj.get("question_id") or "").strip()
            is_focal = 0 if (focal_qid and raw_eq == focal_qid) else 1
            ts_u = str(ev_obj.get("test_status") or "").strip().upper()
            is_neg = 0 if ts_u in {"CONTRADICTED", "FALSIFIED", "FAILED", "REFUTED"} else 1
            return (is_neg, is_focal, orig_idx)

        ordered_ev = [ev_obj for _i, ev_obj in sorted(enumerate(ev_records), key=_ev_priority)]
        max_ev_export = 50
        # D-P1-16: NEVER truncate contradictory/negative evidence; the cap applies only to lower-priority records
        neg_status = {"CONTRADICTED", "FALSIFIED", "FAILED", "REFUTED"}
        neg_records = [e for e in ordered_ev if str(e.get("test_status") or "").strip().upper() in neg_status]
        other_records = [e for e in ordered_ev if str(e.get("test_status") or "").strip().upper() not in neg_status]
        export_records = neg_records + other_records[: max(0, max_ev_export - len(neg_records))]
        handoff_evidence: list[dict[str, Any]] = []
        for ev in export_records:
            ds = str(ev.get("data_status") or "Derived observation")
            es = str(ev.get("evidence_source") or "DERIVED")
            ts = str(ev.get("test_status") or "UNTESTED")
            raw_ev_qid = str(ev.get("question_id") or "").strip()
            ev_entry: dict[str, Any] = {
                "claim_id": str(ev.get("claim_id", "C1")),
                # Preserve GLOBAL scope explicitly; never reassign global evidence to focal_qid (D-P1-16)!
                "question_id": raw_ev_qid if raw_ev_qid else "GLOBAL",
                "estimand_version": int(ev.get("estimand_version", focal_ver)) if raw_ev_qid else 0,
                "statement": str(ev.get("statement", "Empirical or structural observation.")),
                "data_status": ds if ds in DATA_STATUSES_11 else "Unknown",
                "evidence_source": es if es in EVIDENCE_SOURCES_6 else "INFERRED",
                "test_status": ts if ts in TEST_STATUSES_5 else "UNTESTED",
                "reproduction_scope": str(ev.get("reproduction_scope") or "same-data"),
            }
            handoff_evidence.append(ev_entry)
        if not handoff_evidence:
            handoff_evidence.append(
                {
                    "claim_id": "C_META_01",
                    "question_id": focal_qid or "GLOBAL",
                    "estimand_version": focal_ver,
                    "statement": "No empirical or pilot claim records logged for focal question/estimand in evidence.jsonl at handoff time.",
                    "data_status": "Metadata",
                    "evidence_source": "DOCUMENTED",
                    "test_status": "UNTESTED",
                    "reproduction_scope": "none",
                }
            )

        resolved_new_info = (
            new_information_since_last_hop
            if new_information_since_last_hop is not None
            else ("Initial upstream discovery handoff package." if int(hop) == 1 else "")
        )

        handoff_json = {
            "schema_version": SKILL_VERSION,
            "from": "ecology-discovery-promax",
            "to": "ecology-review-promax",
            "hop": int(hop),
            "max_hops": 2,
            "human_authorized": bool(human_authorized),
            "new_information_since_last_hop": str(resolved_new_info),
            "open_after_cold_read": True,
            "question": str(
                focal.get("question")
                or focal.get("question_text")
                or focal.get("title")
                or focal.get("working_title")
                or "Candidate ecological question"
            ),
            "estimand": str(focal.get("estimand") or focal.get("estimand_id") or MISSING_COMMITMENT_MARKER),
            "independent_unit": str(focal.get("independent_unit") or "independent_sampling_unit"),
            "question_origin": str(focal.get("origin") or QuestionOrigin.POST_DATA.value),
            "exposure_status": self._derive_honest_exposure_status(state, focal),
            "has_empirical_evidence": bool(
                focal_qid
                and any(
                    str(e.get("question_id") or "").strip() == focal_qid
                    and int(e.get("estimand_version", 0) or 0) == focal_ver
                    and str(e.get("data_status") or "").strip() in {"Direct observation", "Derived observation"}
                    and str(e.get("evidence_source") or "").strip().upper() in {"OBSERVED", "DERIVED"}
                    and str(e.get("test_status") or "").strip().upper()
                    in {
                        "REPRODUCED",
                        "CONTRADICTED",
                        "SUPPORTED",
                        "SURVIVED_PILOT_SCREENING",
                        "CONFIRMED_WITHIN_SCOPE",
                        "INFORMATIVE_NULL",
                    }
                    for e in ev_records
                )
            ),
            "evidence_total_count": len(ev_records),
            "evidence_truncated": len(ev_records) > len(export_records),
            "evidence_omitted_count": max(0, len(ev_records) - len(export_records)),
            "evidence_omitted_contradictions": 0,
            "evidence": handoff_evidence,
        }

        # Permit idempotent same-hop re-emission ONLY when the ENTIRE canonical handoff payload is unchanged (R3-P1-3, NEW D-R2-P1-03)!
        prev_for_check = resolved_previous
        if auto_loaded_from_disk and isinstance(resolved_previous, dict) and handoff_json == resolved_previous:
            prev_for_check = None

        validate_discovery_handoff_payload(handoff_json, previous_handoff=prev_for_check)

        if commit_to_disk:
            atomic_write_json(existing_handoff_path, handoff_json)
            summary_md = (
                f"# PI Executive Summary (`PI_EXECUTIVE_SUMMARY.md`)\n\n"
                f"- **Project ID**: `{state.get('project_id')}` | **Status**: `{state.get('project_status')}`\n"
                f"- **Evaluated Candidate Questions**: `{len(cands)}`\n"
                f"- **Effective Data Looks (`looks.jsonl`)**: `{len(self.ledgers.get_effective_looks())}`\n"
                f"- **Holdout Validation Partition Status**: `{(state.get('reserved_validation_data') or {}).get('status', 'NONE')}`\n"
                f"- **Focal Question**: {handoff_json['question']} (`origin={handoff_json['question_origin']}`)\n"
            )
            next_md = (
                "# Recommended Next Scientific Actions (`NEXT_ACTIONS.md`)\n\n"
                + "\n".join(f"{idx}. {act}" for idx, act in enumerate(state.get("next_actions") or ["Review frozen research design and confirmatory plan."], start=1))
                + "\n"
            )
            atomic_write_bytes(self.handoff_dir / "PI_EXECUTIVE_SUMMARY.md", summary_md.encode("utf-8"))
            atomic_write_bytes(self.handoff_dir / "NEXT_ACTIONS.md", next_md.encode("utf-8"))
        return handoff_json

    def _has_authenticated_figure_aggregation(
        self,
        *,
        rel_dir: str,
        project_id: str | None,
        data_sha256: str,
        headers: list[str],
        data_rows: list[list[str]],
        grouping_col_indices: list[int],
    ) -> bool:
        """Verify coordinator-authenticated multi-unit aggregation provenance in _internal/verified_figure_aggregations.json (D-P0-16)."""
        reg_path = self.workspace.workspace_root / "_internal" / "verified_figure_aggregations.json"
        if not reg_path.is_file():
            return False
        try:
            reg_obj = json.loads(reg_path.read_text(encoding="utf-8"))
        except (OSError, UnicodeDecodeError, json.JSONDecodeError):
            return False
        if not isinstance(reg_obj, dict):
            return False
        entry = reg_obj.get(rel_dir)
        if not isinstance(entry, dict):
            return False

        clean_pid = str(project_id or "").strip()
        entry_pid = str(entry.get("project_id") or "").strip()
        if clean_pid and entry_pid != clean_pid:
            return False
        if str(entry.get("data_sha256") or "").strip() != data_sha256:
            return False

        test_id = str(entry.get("test_id") or "").strip()
        src_part = str(entry.get("source_partition") or "").strip()
        if not test_id or src_part not in {"discovery", "holdout", "independent"}:
            return False

        has_prior_pids = self._ledger_has_prior_projects(clean_pid or None)
        terminal_st = {"COMPLETED", "FAILED", "TIMED_OUT", "TIMEOUT", "INCONCLUSIVE", "REJECTED_CONFIRMATION"}
        matching_exec_test = any(
            str(t.get("test_id") or "").strip() == test_id
            and str(t.get("status") or "").strip() in terminal_st
            and str(t.get("partition") or "discovery").strip() == src_part
            and self._record_matches_project(t, clean_pid or None, has_prior_projects=has_prior_pids)
            for t in self.ledgers.read_all("tests")
        )
        if not matching_exec_test:
            return False

        expected_g_cols = [headers[i] for i in grouping_col_indices]
        rec_g_cols = entry.get("grouping_columns")
        if not isinstance(rec_g_cols, list) or [str(c) for c in rec_g_cols] != expected_g_cols:
            return False

        contrib_by_row = entry.get("contributing_units_by_row")
        if not isinstance(contrib_by_row, list) or len(contrib_by_row) != len(data_rows) or not contrib_by_row:
            return False

        allowed_partition_units: set[str] | None = None
        if src_part in {"discovery", "holdout"}:
            sealed_p = self.workspace.workspace_root / "_internal" / "partitions" / "holdout_sealed.json"
            if not sealed_p.is_file():
                sealed_p = self.workspace.workspace_root / "_internal" / "holdout_sealed.json"
            if sealed_p.is_file():
                try:
                    sh_d = json.loads(sealed_p.read_text(encoding="utf-8"))
                    if isinstance(sh_d, dict):
                        u_key = "discovery_units" if src_part == "discovery" else "holdout_units"
                        raw_ulist = sh_d.get(u_key)
                        if isinstance(raw_ulist, list):
                            allowed_partition_units = {
                                _canonicalize_unit_id(str(u)) or str(u).strip()
                                for u in raw_ulist
                                if str(u).strip()
                            }
                except (OSError, UnicodeDecodeError, json.JSONDecodeError):
                    return False

        for row_units in contrib_by_row:
            if not isinstance(row_units, list):
                return False
            canon_row_units = {
                _canonicalize_unit_id(str(u)) or str(u).strip()
                for u in row_units
                if isinstance(u, str) and str(u).strip()
            }
            if len(canon_row_units) < 2:
                return False
            if allowed_partition_units is not None and not canon_row_units.issubset(allowed_partition_units):
                return False

        return True

    def _figure_data_has_sensitive_rows(
        self,
        fig_dir: Path,
        *,
        data_bytes: bytes | None = None,
        rel_dir: str | None = None,
        project_id: str | None = None,
    ) -> bool:
        """Require Decision G unless data.csv is <=25 rows, free of coordinates/units, and backed by coordinator-authenticated multi-unit aggregation (R2-P0-5, D-P0-16, NEW D-R4-P0-03)."""
        data_csv_path = fig_dir / "data.csv"
        try:
            raw_b = data_bytes if data_bytes is not None else data_csv_path.read_bytes()
            text = raw_b.decode("utf-8")
        except (OSError, UnicodeDecodeError):
            return True
        if scan_text_for_privacy_leaks(text):
            return True

        meta_path = fig_dir / "metadata.json"
        if meta_path.is_file():
            try:
                mobj = json.loads(meta_path.read_text(encoding="utf-8"))
                if not isinstance(mobj, dict) or str(mobj.get("data_granularity") or "").strip().upper() == "ROW_LEVEL":
                    return True
            except (OSError, UnicodeDecodeError, json.JSONDecodeError):
                return True

        non_empty_lines = [ln for ln in text.splitlines() if ln.strip()]
        if not non_empty_lines:
            return False
        try:
            rows = list(csv.reader(io.StringIO("\n".join(non_empty_lines))))
        except csv.Error:
            return True
        if not rows:
            return False
        raw_headers = [h.strip() for h in rows[0]]
        if not raw_headers or any(not h for h in raw_headers):
            return True
        headers = raw_headers
        data_rows = rows[1:]
        data_row_count = len(data_rows)

        # Hard row-count ceiling NEVER disabled by column names or metadata (R2-P0-5)
        if data_row_count > 25:
            return True

        summary_col_indices: list[int] = []
        grouping_col_indices: list[int] = []
        unit_count_col_indices: list[int] = []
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

        for col_idx, h in enumerate(headers):
            h_low = h.lower()
            words = _split_header_words(h)
            word_set = set(words)
            if h_low in _COORD_FULL_HEADERS or (word_set & _COORD_EXACT_TOKENS):
                return True
            if h_low in unit_count_headers:
                unit_count_col_indices.append(col_idx)
                summary_col_indices.append(col_idx)
                continue
            if h_low not in _SAFE_NON_OBS_ID_HEADERS:
                if h_low in _ROW_UNIT_OR_OBS_TOKENS or bool(word_set & _ROW_UNIT_OR_OBS_TOKENS):
                    return True
                if h_low.endswith("_id"):
                    return True
            if word_set & _STRICT_SUMMARY_METRIC_TOKENS:
                summary_col_indices.append(col_idx)
            elif h_low in _GROUPING_FACTOR_TOKENS or bool(word_set & _GROUPING_FACTOR_TOKENS):
                grouping_col_indices.append(col_idx)
            else:
                for r in data_rows:
                    cell = r[col_idx].strip() if col_idx < len(r) else ""
                    if not cell:
                        continue
                    try:
                        float(cell)
                        return True
                    except ValueError:
                        pass
                grouping_col_indices.append(col_idx)

        if not summary_col_indices or not data_rows:
            return True

        if unit_count_col_indices:
            uc_idx = unit_count_col_indices[0]
            for r in data_rows:
                cell = r[uc_idx].strip() if uc_idx < len(r) else ""
                n_val = int(cell) if re.fullmatch(r"[0-9]{1,9}", cell) else 0
                if n_val < 2:
                    return True

        if data_row_count > 1:
            if not grouping_col_indices:
                return True
            seen_group_keys: set[tuple[str, ...]] = set()
            for r in data_rows:
                gkey = tuple(r[i].strip() if i < len(r) else "" for i in grouping_col_indices)
                if gkey in seen_group_keys:
                    return True
                seen_group_keys.add(gkey)

        eff_rel_dir = rel_dir
        if not eff_rel_dir:
            try:
                eff_rel_dir = fig_dir.resolve().relative_to(self.workspace.workspace_root.resolve()).as_posix()
            except ValueError:
                eff_rel_dir = ""

        # Self-reported CSV unit counts and unauthenticated metadata NEVER exempt sensitive data; require coordinator-authenticated provenance (D-P0-16)!
        if not eff_rel_dir or not self._has_authenticated_figure_aggregation(
            rel_dir=eff_rel_dir,
            project_id=project_id,
            data_sha256=sha256_bytes(raw_b),
            headers=headers,
            data_rows=data_rows,
            grouping_col_indices=grouping_col_indices,
        ):
            return True

        return False

    @staticmethod
    def _iter_figure_bundle_dirs(fig_root: Path) -> list[Path]:
        """Discover leaf or bundle directories under figures/ (including figures/<test_id>/FIGxxx)."""
        if not fig_root.is_dir():
            return []
        found: list[Path] = []
        bundle_markers = set(REQUIRED_FIGURE_TEXT_FILES_5) | {"figure.png", "figure.svg"}
        for sub in sorted(fig_root.iterdir()):
            if not sub.is_dir() or sub.is_symlink():
                continue
            child_files = {p.name for p in sub.iterdir() if p.is_file() and not p.is_symlink()}
            child_dirs = [p for p in sorted(sub.iterdir()) if p.is_dir() and not p.is_symlink()]
            if child_files & bundle_markers or not child_dirs:
                found.append(sub)
            else:
                for nested in child_dirs:
                    found.append(nested)
        return found

    def _snapshot_and_verify_workspace_figures(
        self,
        *,
        sensitive_figure_ids: set[str] | None = None,
        project_id: str | None = None,
    ) -> tuple[list[str], dict[str, str], dict[str, dict[str, bytes]], dict[str, str]]:
        """Capture ONE immutable byte snapshot per figure bundle, verify 6-file single-image contract, and enforce single-pass multi-alias Decision G (D-P0-15, NEW D-R3-P0-01)."""
        sens_ids = set(sensitive_figure_ids or set())

        approved_fig_dirs: list[str] = []
        omitted_figures: dict[str, str] = {}
        fig_byte_snapshots: dict[str, dict[str, bytes]] = {}
        fig_pi_bound_data_sha: dict[str, str] = {}

        fig_roots = [
            self.workspace.workspace_root / "05_PILOT_EXPERIMENTS" / "figures",
            self.workspace.workspace_root / "09_HANDOFF" / "figures",
        ]
        discovered_bundles: list[tuple[Path, Path, str, str]] = []
        rel_id_counts: dict[str, int] = {}
        leaf_counts: dict[str, int] = {}
        for froot in fig_roots:
            for sub in self._iter_figure_bundle_dirs(froot):
                fig_rel_id = sub.relative_to(froot).as_posix()
                rel_dir = sub.relative_to(self.workspace.workspace_root).as_posix()
                discovered_bundles.append((froot, sub, fig_rel_id, rel_dir))
                rel_id_counts[fig_rel_id] = rel_id_counts.get(fig_rel_id, 0) + 1
                leaf_counts[sub.name] = leaf_counts.get(sub.name, 0) + 1

        for _froot, sub, fig_rel_id, rel_dir in discovered_bundles:
            verify_six_file_figure_bundle(sub)
            member_bytes: dict[str, bytes] = {}
            for child_p in sorted(sub.iterdir()):
                if child_p.is_file() and not child_p.is_symlink() and child_p.name in _APPROVED_FIGURE_BUNDLE_FILENAMES:
                    member_bytes[child_p.name] = child_p.read_bytes()
            img_members = [nm for nm in member_bytes if nm in {"figure.png", "figure.svg"}]
            if len(img_members) != 1 or not all(req in member_bytes for req in REQUIRED_FIGURE_TEXT_FILES_5):
                omitted_figures[rel_dir] = (
                    f"Omitted from export: '{rel_dir}' must contain the 5 required text files and exactly 1 image file (found images={img_members})."
                )
                continue

            data_snap_bytes = member_bytes["data.csv"]
            actual_data_sha = sha256_bytes(data_snap_bytes)

            aliases_for_fig = [rel_dir]
            if rel_id_counts.get(fig_rel_id, 0) == 1 and fig_rel_id not in aliases_for_fig:
                aliases_for_fig.append(fig_rel_id)
            if leaf_counts.get(sub.name, 0) == 1 and sub.name not in aliases_for_fig:
                aliases_for_fig.append(sub.name)

            is_sens = (
                (sub.name in sens_ids)
                or (fig_rel_id in sens_ids)
                or (rel_dir in sens_ids)
                or self._figure_data_has_sensitive_rows(
                    sub,
                    data_bytes=data_snap_bytes,
                    rel_dir=rel_dir,
                    project_id=project_id,
                )
            )
            # Single-pass multi-alias authorization check so a later refusal on ANY alias supersedes older approvals (NEW D-R3-P0-01)!
            dec_g = PIGovernance.check_authorization(
                self.ledgers,
                category=DecisionCategory.DECISION_G,
                required_grant="FIGURE_EXPORT",
                target_id=rel_dir,
                target_aliases=aliases_for_fig,
                project_id=project_id,
            )
            expected_data_sha = ""
            if dec_g is not None and is_sens:
                scope_digs = dec_g.get("scope_data_sha256") if isinstance(dec_g.get("scope_data_sha256"), dict) else {}
                for al_key in aliases_for_fig:
                    if scope_digs.get(al_key):
                        expected_data_sha = str(scope_digs[al_key]).strip()
                        break
                if not expected_data_sha:
                    expected_data_sha = str(dec_g.get("figure_data_sha256") or dec_g.get("data_sha256") or "").strip()
                if not expected_data_sha or actual_data_sha != expected_data_sha:
                    dec_g = None
            has_scoped_dec_g = dec_g is not None
            if is_sens and not has_scoped_dec_g:
                omitted_figures[rel_dir] = (
                    f"Omitted from export: '{rel_dir}/data.csv' contains coordinate, sampling-unit, "
                    f"or unpublished/unauthenticated figure data without a content-bound approved PI Decision G granting FIGURE_EXPORT for '{fig_rel_id}'."
                )
            else:
                approved_fig_dirs.append(rel_dir)
                fig_byte_snapshots[rel_dir] = member_bytes
                if is_sens and expected_data_sha:
                    fig_pi_bound_data_sha[rel_dir] = expected_data_sha

        return approved_fig_dirs, omitted_figures, fig_byte_snapshots, fig_pi_bound_data_sha

    def verify_all_workspace_figures(
        self,
        *,
        sensitive_figure_ids: set[str] | None = None,
        project_id: str | None = None,
    ) -> tuple[list[str], dict[str, str]]:
        """Validate every figures/FIGxxx/ 6-file bundle; omit row-level/coordinate figures lacking exact-path Decision G (D-P0-15)."""
        approved_fig_dirs, omitted_figures, _snaps, _bound_shas = self._snapshot_and_verify_workspace_figures(
            sensitive_figure_ids=sensitive_figure_ids,
            project_id=project_id,
        )
        return approved_fig_dirs, omitted_figures

    def _collect_private_memory_identifiers(
        self,
        state: dict[str, Any],
    ) -> tuple[set[str], set[str], list[str]]:
        """Collect (question_ids, memory_record_ids, raw_statements) for PRIVATE or cross-project PROJECT_ONLY memory (R2-P0-6)."""
        cur_pid = str(state.get("project_id") or "")
        priv_qids: set[str] = set()
        priv_rids: set[str] = set()
        priv_statements: list[str] = []

        for q in state.get("candidate_questions", []):
            if not isinstance(q, dict):
                continue
            if str(q.get("source") or "").upper() == "MEMORY":
                conf = str(q.get("confidentiality") or "PRIVATE").upper()
                src_pid = str(q.get("source_project_id") or "")
                if conf == "PRIVATE" or (conf == "PROJECT_ONLY" and src_pid != cur_pid):
                    if q.get("question_id"):
                        priv_qids.add(str(q["question_id"]))
                    if q.get("memory_record_id"):
                        priv_rids.add(str(q["memory_record_id"]))
                    for key in ("question", "question_text", "title", "statement", "working_title"):
                        val = str(q.get(key) or "").strip()
                        if len(val) >= 6 and val not in priv_statements:
                            priv_statements.append(val)

        scan_file = self.workspace.workspace_root / "_internal" / "memory_startup_scan.json"
        if scan_file.is_file():
            try:
                scan_obj = json.loads(scan_file.read_text(encoding="utf-8"))
                if not isinstance(scan_obj, dict):
                    raise SearchPrivacyError(
                        "Malformed _internal/memory_startup_scan.json (expected JSON object); refusing export (NEW D-R5-P0-02)."
                    )
                q_matches = scan_obj.get("question_matches")
                if q_matches is not None and not isinstance(q_matches, list):
                    raise SearchPrivacyError(
                        "Malformed _internal/memory_startup_scan.json question_matches (expected list); refusing export (NEW D-R5-P0-02)."
                    )
                for match in q_matches or []:
                    if not isinstance(match, dict):
                        continue
                    conf = str(match.get("confidentiality") or "PRIVATE").upper()
                    src_pid = str(match.get("source_project_id") or "")
                    if conf == "PRIVATE" or (conf == "PROJECT_ONLY" and src_pid != cur_pid):
                        if match.get("record_id"):
                            priv_rids.add(str(match["record_id"]))
                        val = str(match.get("statement") or "").strip()
                        if len(val) >= 6 and val not in priv_statements:
                            priv_statements.append(val)
            except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc_sc:
                raise SearchPrivacyError(
                    f"Unreadable _internal/memory_startup_scan.json ({type(exc_sc).__name__}); refusing export (NEW D-R5-P0-02)."
                ) from exc_sc

        return priv_qids, priv_rids, priv_statements

    def _scrub_private_memory_structured(
        self,
        rel_posix: str,
        text: str,
        *,
        cur_project_id: str,
        priv_qids: set[str],
        priv_rids: set[str],
        priv_statements: list[str],
    ) -> str:
        """Structurally scrub PRIVATE / cross-project PROJECT_ONLY memory from JSON, CSV/TSV, and Markdown (R2-P0-6)."""
        if not (priv_qids or priv_rids or priv_statements):
            return text

        norm_priv_phrases = [
            _normalize_alnum_phrase(s)
            for s in priv_statements
            if len(_normalize_alnum_phrase(s)) >= 8
        ]
        all_escaped_variants: list[str] = []
        for s in list(priv_rids) + priv_statements:
            for variant in (s, json.dumps(s, ensure_ascii=False)[1:-1], s.replace('"', '""')):
                if variant and variant not in all_escaped_variants:
                    all_escaped_variants.append(variant)

        def _string_has_private(val: str) -> bool:
            if any(v in val for v in all_escaped_variants):
                return True
            norm_v = _normalize_alnum_phrase(val)
            return any(np in norm_v for np in norm_priv_phrases)

        ext = Path(rel_posix).suffix.lower()
        if ext == ".json":
            try:
                parsed = json.loads(text)

                def _clean_json(node: Any) -> Any:
                    if isinstance(node, dict):
                        if str(node.get("source") or "").upper() == "MEMORY":
                            conf = str(node.get("confidentiality") or "PRIVATE").upper()
                            src_p = str(node.get("source_project_id") or "")
                            if conf == "PRIVATE" or (conf == "PROJECT_ONLY" and src_p != cur_project_id):
                                return None
                        if node.get("question_id") in priv_qids or node.get("memory_record_id") in priv_rids or node.get("record_id") in priv_rids:
                            return None
                        out_d: dict[str, Any] = {}
                        for k, v in node.items():
                            if k == "startup_pi_matches" and isinstance(v, list):
                                out_d[k] = [x for x in v if str(x) not in priv_rids]
                                continue
                            cleaned_v = _clean_json(v)
                            if cleaned_v is not None or v is None:
                                out_d[k] = cleaned_v
                        return out_d
                    if isinstance(node, list):
                        out_l = []
                        for item in node:
                            if isinstance(item, str) and (item in priv_rids or _string_has_private(item)):
                                continue
                            cleaned_item = _clean_json(item)
                            if cleaned_item is not None:
                                out_l.append(cleaned_item)
                        return out_l
                    if isinstance(node, str) and _string_has_private(node):
                        return "[REDACTED_PRIVATE_MEMORY]"
                    return node

                cleaned_obj = _clean_json(parsed)
                return json.dumps(cleaned_obj, ensure_ascii=False, indent=2) + "\n"
            except json.JSONDecodeError:
                pass

        if ext in {".csv", ".tsv"}:
            delim = "\t" if ext == ".tsv" else ","
            try:
                rows = list(csv.reader(io.StringIO(text), delimiter=delim))
                if rows:
                    buf = io.StringIO()
                    writer = csv.writer(buf, delimiter=delim, lineterminator="\n")
                    writer.writerow(rows[0])
                    for row in rows[1:]:
                        if any(
                            c.strip() in priv_qids
                            or c.strip() in priv_rids
                            or _string_has_private(c)
                            for c in row
                        ):
                            continue
                        writer.writerow(row)
                    return buf.getvalue()
            except csv.Error:
                pass

        kept_lines: list[str] = []
        for ln in text.splitlines():
            if _string_has_private(ln):
                continue
            kept_lines.append(ln)
        out_txt = "\n".join(kept_lines) + ("\n" if text.endswith("\n") else "")
        for variant in all_escaped_variants:
            out_txt = out_txt.replace(variant, "[REDACTED_PRIVATE_MEMORY]")
        return out_txt

    @staticmethod
    def _stream_file_sha256(fpath: Path) -> str:
        h = hashlib.sha256()
        with fpath.open("rb") as fh:
            while True:
                chunk = fh.read(1024 * 1024)
                if not chunk:
                    break
                h.update(chunk)
        return h.hexdigest()

    @staticmethod
    def _is_explicitly_allowlisted_deliverable(
        rel_posix: str,
        *,
        approved_fig_set: set[str],
        known_test_ids: set[str] | None = None,
        executed_test_ids: set[str] | None = None,
        known_decision_ids: set[str] | None = None,
        frozen_design_names: set[str] | None = None,
    ) -> bool:
        """Admit only ledger/freeze-verified dynamic deliverables and exact 6-file members of approved figure bundles (D-P0-14, D-P0-15)."""
        if rel_posix in EXPORT_EXCLUDED_RELPATHS:
            return False
        fname_low = Path(rel_posix).name.lower()
        if ("config" in fname_low or "setting" in fname_low) and fname_low.endswith(".json"):
            return False

        if rel_posix.startswith("05_PILOT_EXPERIMENTS/figures/") or rel_posix.startswith("09_HANDOFF/figures/"):
            parent_posix = Path(rel_posix).parent.as_posix()
            base_name = Path(rel_posix).name
            return (parent_posix in approved_fig_set) and (base_name in _APPROVED_FIGURE_BUNDLE_FILENAMES)

        m_plan = re.match(r"^05_PILOT_EXPERIMENTS/plans/([A-Za-z0-9_-]+)_plan\.json$", rel_posix)
        if m_plan is not None:
            return (known_test_ids is not None) and (m_plan.group(1) in known_test_ids)

        m_scr = re.match(r"^05_PILOT_EXPERIMENTS/scripts/([A-Za-z0-9_-]+)\.(?:py|r)$", rel_posix, re.IGNORECASE)
        if m_scr is not None:
            return (known_test_ids is not None) and (m_scr.group(1) in known_test_ids)

        m_res = re.match(r"^05_PILOT_EXPERIMENTS/results/([A-Za-z0-9_-]+)_result\.json$", rel_posix)
        if m_res is not None:
            # A PLANNED / REGISTERED_PLAN test registration NEVER authorizes a results/<tid>_result.json file (D-P0-14)!
            eff_exec = executed_test_ids if executed_test_ids is not None else set()
            return m_res.group(1) in eff_exec

        m_dec = re.match(r"^07_PI_DECISIONS/(DEC-[A-Za-z0-9_-]+)\.md$", rel_posix)
        if m_dec is not None:
            return (known_decision_ids is not None) and (m_dec.group(1) in known_decision_ids)

        m_des = re.match(r"^08_RESEARCH_DESIGN/(RESEARCH_DESIGN_v\d+\.md)$", rel_posix)
        if m_des is not None:
            return (frozen_design_names is not None) and (m_des.group(1) in frozen_design_names)

        if rel_posix in EXPORT_EXACT_ALLOWED_FILES:
            return True
        return any(pat.match(rel_posix) is not None for pat in _EXPORT_DYNAMIC_PATTERNS)

    def _collect_raw_data_digests(
        self,
        state: dict[str, Any],
        baseline_raw_manifest: dict[str, Any] | None,
    ) -> set[str]:
        """Collect all known raw-data file SHA-256 digests across ALL file sizes (no 64 MiB cap) (D-P0-14)."""
        digests: set[str] = set()
        manifests = [baseline_raw_manifest, *(state.get("data_versions") or [])]
        for man in manifests:
            if isinstance(man, dict) and isinstance(man.get("files"), dict):
                for fmeta in man["files"].values():
                    if isinstance(fmeta, dict) and fmeta.get("sha256"):
                        digests.add(str(fmeta["sha256"]))
        if self.workspace.data_dir.is_dir():
            for rf in self.workspace.iter_raw_files():
                try:
                    digests.add(self._stream_file_sha256(rf))
                except OSError:
                    continue
        return digests

    def build_handoff_zip(
        self,
        state: dict[str, Any],
        *,
        baseline_raw_manifest: dict[str, Any] | None = None,
        sensitive_figure_ids: set[str] | None = None,
        extra_private_terms: list[str] | None = None,
    ) -> dict[str, Any]:
        """Build allow-listed, privacy-scanned RESEARCH_HANDOFF.zip in external temp staging (D44, R2-P0-5/6, D-P0-14..16)."""
        effective_baseline = baseline_raw_manifest
        if effective_baseline is None:
            disk_man = self.workspace.workspace_root / "_internal" / "raw_asset_manifest.json"
            if disk_man.is_file():
                try:
                    loaded_m = json.loads(disk_man.read_text(encoding="utf-8"))
                    if isinstance(loaded_m, dict) and isinstance(loaded_m.get("files"), dict):
                        effective_baseline = loaded_m
                except (OSError, UnicodeDecodeError, json.JSONDecodeError):
                    effective_baseline = None
            if effective_baseline is None:
                for dv in reversed(state.get("data_versions") or []):
                    if isinstance(dv, dict) and isinstance(dv.get("files"), dict):
                        effective_baseline = dv
                        break

        # Require an authoritative raw baseline whenever data_versions exist so missing raw_asset_manifest.json never disables integrity checks (D-P1-06)!
        if effective_baseline is None and state.get("data_versions"):
            state["project_status"] = ProjectStatus.BLOCKED.value
            self.state_store.save(state)
            raise RawDataModifiedError(
                "Authoritative raw-asset baseline manifest (_internal/raw_asset_manifest.json) is missing or corrupted; "
                "refusing unverified handoff export (D-P1-06)."
            )

        if effective_baseline is not None:
            if not self.workspace.data_dir.is_dir():
                state["project_status"] = ProjectStatus.BLOCKED.value
                self.state_store.save(state)
                raise RawDataModifiedError("Raw data directory is missing at handoff export.")
            ok_raw, violations = self.workspace.verify_raw_assets_untouched(
                effective_baseline,
                force_rehash=True,
            )
            if not ok_raw:
                state["project_status"] = ProjectStatus.BLOCKED.value
                self.state_store.save(state)
                raise RawDataModifiedError(f"Raw data integrity check failed at handoff: {violations}")

        cur_pid = str(state.get("project_id") or "")
        has_prior_pids_zip = self._ledger_has_prior_projects(cur_pid or None)
        terminal_exec_statuses = {
            "COMPLETED",
            "FAILED",
            "TIMED_OUT",
            "TIMEOUT",
            "ABANDONED",
            "INCONCLUSIVE",
            "REJECTED_CONFIRMATION",
        }
        known_test_ids: set[str] = set()
        registered_script_shas: dict[str, str] = {}
        executed_test_records: dict[str, dict[str, Any]] = {}
        for t in self.ledgers.read_all("tests"):
            if not self._record_matches_project(t, cur_pid or None, has_prior_projects=has_prior_pids_zip):
                continue
            tid_k = str(t.get("test_id") or "").strip()
            if not tid_k:
                continue
            known_test_ids.add(tid_k)
            if t.get("script_sha256"):
                registered_script_shas[tid_k] = str(t["script_sha256"]).strip()
            if str(t.get("status") or "").strip() in terminal_exec_statuses and not bool(
                (t.get("metrics") or {}).get("family_adjudication_update") is True
            ):
                executed_test_records[tid_k] = t

        known_decision_ids: set[str] = {
            str(d.get("decision_id")).strip()
            for d in self.ledgers.read_all("decisions")
            if str(d.get("decision_id") or "").strip()
            and self._record_matches_project(d, cur_pid or None, has_prior_projects=has_prior_pids_zip)
        }
        freeze_digests_map = self._load_freeze_digests()
        frozen_design_shas: dict[str, str] = {
            str(fname): str(dmeta.get("file_sha256") or "").strip()
            for fname, dmeta in freeze_digests_map.items()
            if isinstance(dmeta, dict) and str(dmeta.get("file_sha256") or "").strip()
        }

        approved_fig_dirs, omitted_fig_dirs, fig_byte_snapshots, fig_pi_bound_data_sha = (
            self._snapshot_and_verify_workspace_figures(
                sensitive_figure_ids=sensitive_figure_ids,
                project_id=(cur_pid or None),
            )
        )
        approved_fig_set = set(approved_fig_dirs)
        raw_data_digests = self._collect_raw_data_digests(state, effective_baseline)

        priv_qids, priv_rids, priv_statements = self._collect_private_memory_identifiers(state)
        norm_priv_phrases = [
            _normalize_alnum_phrase(s)
            for s in priv_statements
            if len(_normalize_alnum_phrase(s)) >= 8
        ]

        ws_root = self.workspace.workspace_root
        ws_resolved = ws_root.resolve()
        staged_payloads: list[tuple[str, bytes]] = []
        omitted_items: dict[str, str] = dict(omitted_fig_dirs)
        incomplete_figs: set[str] = set()

        def _verify_and_stage_member(rel_posix: str, orig_bytes: bytes, ext: str) -> bytes | None:
            if sha256_bytes(orig_bytes) in raw_data_digests:
                omitted_items[rel_posix] = "Excluded file matching raw-data SHA-256 identity (D-P0-14)."
                return None

            m_des_chk = re.match(r"^08_RESEARCH_DESIGN/(RESEARCH_DESIGN_v\d+\.md)$", rel_posix)
            if m_des_chk is not None:
                exp_des_sha = frozen_design_shas.get(m_des_chk.group(1), "")
                if not exp_des_sha or sha256_bytes(orig_bytes) != exp_des_sha:
                    omitted_items[rel_posix] = "Excluded unverified or post-freeze altered RESEARCH_DESIGN snapshot (D-P0-14)."
                    return None

            m_plan_chk = re.match(r"^05_PILOT_EXPERIMENTS/plans/([A-Za-z0-9_-]+)_plan\.json$", rel_posix)
            if m_plan_chk is not None:
                try:
                    p_obj = json.loads(orig_bytes.decode("utf-8"))
                except (UnicodeDecodeError, json.JSONDecodeError):
                    p_obj = None
                if not isinstance(p_obj, dict) or str(p_obj.get("test_id") or "").strip() != m_plan_chk.group(1):
                    omitted_items[rel_posix] = "Excluded pilot plan JSON failing test_id content verification (D-P0-14)."
                    return None

            m_scr_chk = re.match(r"^05_PILOT_EXPERIMENTS/scripts/([A-Za-z0-9_-]+)\.(?:py|r)$", rel_posix, re.IGNORECASE)
            if m_scr_chk is not None:
                exp_scr_sha = registered_script_shas.get(m_scr_chk.group(1), "")
                if exp_scr_sha:
                    scr_txt = orig_bytes.decode("utf-8", errors="replace")
                    if exp_scr_sha not in {sha256_bytes(orig_bytes), sha256_text(scr_txt)}:
                        omitted_items[rel_posix] = "Excluded pilot script mismatching ledger script_sha256 (D-P0-14)."
                        return None

            m_res_chk = re.match(r"^05_PILOT_EXPERIMENTS/results/([A-Za-z0-9_-]+)_result\.json$", rel_posix)
            if m_res_chk is not None:
                tid_res = m_res_chk.group(1)
                rec_res = executed_test_records.get(tid_res)
                if rec_res is None:
                    omitted_items[rel_posix] = "Excluded result JSON lacking terminal execution record in tests.jsonl (D-P0-14)."
                    return None
                try:
                    r_obj = json.loads(orig_bytes.decode("utf-8"))
                except (UnicodeDecodeError, json.JSONDecodeError):
                    r_obj = None
                rec_metrics = rec_res.get("metrics") if isinstance(rec_res.get("metrics"), dict) else {}
                exp_res_sha = str(rec_metrics.get("result_artifact_sha256") or "").strip()
                if exp_res_sha and sha256_bytes(orig_bytes) != exp_res_sha:
                    omitted_items[rel_posix] = "Excluded result JSON mismatching recorded result_artifact_sha256 (D-P0-14)."
                    return None
                forbidden_raw_keys = {"raw_rows", "raw_data", "observations", "data_rows", "records"}
                allowed_result_keys = {
                    "test_id",
                    "question_id",
                    "status",
                    "decision_result",
                    "outcome_label",
                    "p_value",
                    "raw_p_value",
                    "adjusted_p_value",
                    "holm_family_adjusted_p_value",
                    "observed_statistic",
                    "effect_size",
                    "ci_95",
                    "metrics",
                    "summary",
                    "partition",
                    "estimand_version",
                    "script_sha256",
                    "recorded_utc",
                    "completed_utc",
                    "return_code",
                    "error",
                }
                if (
                    not isinstance(r_obj, dict)
                    or bool(set(r_obj.keys()) & forbidden_raw_keys)
                    or not set(r_obj.keys()).issubset(allowed_result_keys)
                    or (r_obj.get("test_id") is not None and str(r_obj.get("test_id")).strip() != tid_res)
                    or (
                        r_obj.get("decision_result") is not None
                        and rec_res.get("decision_result") is not None
                        and str(r_obj.get("decision_result")).strip() != str(rec_res.get("decision_result")).strip()
                    )
                    or (
                        r_obj.get("status") is not None
                        and rec_res.get("status") is not None
                        and str(r_obj.get("status")).strip() != str(rec_res.get("status")).strip()
                    )
                ):
                    omitted_items[rel_posix] = "Excluded unverified or substituted pilot result JSON (D-P0-14)."
                    return None

            path_leaks = scan_text_for_privacy_leaks(rel_posix, extra_terms=extra_private_terms)
            if path_leaks:
                raise SearchPrivacyError(
                    f"Export privacy scan blocked filename '{rel_posix}' due to {path_leaks[0]}."
                )

            if ext in TEXT_SCAN_EXTENSIONS:
                txt = orig_bytes.decode("utf-8", errors="replace")
                txt = self._scrub_private_memory_structured(
                    rel_posix,
                    txt,
                    cur_project_id=cur_pid,
                    priv_qids=priv_qids,
                    priv_rids=priv_rids,
                    priv_statements=priv_statements,
                )
                norm_staged = _normalize_alnum_phrase(txt)
                for np_phrase in norm_priv_phrases:
                    if np_phrase in norm_staged:
                        raise SearchPrivacyError(
                            f"Export privacy scan blocked '{rel_posix}': private/cross-project memory content survived scrubbing."
                        )
                for rid in priv_rids:
                    if rid in txt:
                        raise SearchPrivacyError(
                            f"Export privacy scan blocked '{rel_posix}': private memory record_id '{rid}' survived scrubbing."
                        )
                leaks = scan_text_for_privacy_leaks(txt, extra_terms=extra_private_terms)
                if leaks:
                    raise SearchPrivacyError(
                        f"Export privacy scan blocked '{rel_posix}' due to {leaks[0]}."
                    )
                return txt.encode("utf-8")
            return orig_bytes

        for top_dir_name in EXPORT_ALLOWED_TOP_DIRS:
            top_dir = ws_root / top_dir_name
            if not top_dir.is_dir() or top_dir.is_symlink():
                continue
            for fpath in sorted(top_dir.rglob("*")):
                if fpath.is_symlink():
                    rel_sym = fpath.relative_to(ws_root).as_posix()
                    omitted_items[rel_sym] = "Excluded symbolic link (D-P0-14)."
                    continue
                if not fpath.is_file():
                    continue
                resolved_f = fpath.resolve()
                if ws_resolved not in resolved_f.parents:
                    continue
                rel_posix = fpath.relative_to(ws_root).as_posix()
                if any(p.is_symlink() for p in fpath.parents if ws_root in p.parents):
                    omitted_items[rel_posix] = "Excluded file beneath symbolic-link directory (D-P0-14)."
                    continue
                if rel_posix.startswith("_internal/") or "/_internal/" in rel_posix:
                    continue
                if rel_posix in EXPORT_EXCLUDED_RELPATHS or fpath.name == "RESEARCH_HANDOFF.zip":
                    omitted_items[rel_posix] = "Excluded by allow-list (local config, manifest, or self-ZIP)."
                    continue
                # Figure trees are archived EXCLUSIVELY from the single immutable byte snapshots captured during verification (D-P0-15)!
                if rel_posix.startswith("05_PILOT_EXPERIMENTS/figures/") or rel_posix.startswith("09_HANDOFF/figures/"):
                    par_fig = Path(rel_posix).parent.as_posix()
                    if par_fig not in approved_fig_set and not any(
                        rel_posix == odir or rel_posix.startswith(odir + "/") for odir in omitted_fig_dirs
                    ):
                        omitted_items[rel_posix] = "Excluded unapproved figure member outside verified bundle snapshot (D-P0-15)."
                    elif par_fig in approved_fig_set and fpath.name not in _APPROVED_FIGURE_BUNDLE_FILENAMES:
                        omitted_items[rel_posix] = "Excluded non-standard figure bundle file (D-P0-14/15)."
                    continue
                ext = fpath.suffix.lower()
                if ext not in EXPORT_ALLOWED_EXTENSIONS:
                    omitted_items[rel_posix] = f"Excluded extension '{ext}' (e.g., full-text PDF or binary)."
                    continue
                if not self._is_explicitly_allowlisted_deliverable(
                    rel_posix,
                    approved_fig_set=approved_fig_set,
                    known_test_ids=known_test_ids,
                    executed_test_ids=set(executed_test_records.keys()),
                    known_decision_ids=known_decision_ids,
                    frozen_design_names=set(frozen_design_shas.keys()),
                ):
                    omitted_items[rel_posix] = "Excluded non-deliverable or unverified dynamic artifact by deliverable registry (D-P0-14/15)."
                    continue

                staged_b = _verify_and_stage_member(rel_posix, fpath.read_bytes(), ext)
                if staged_b is not None:
                    staged_payloads.append((rel_posix, staged_b))

        # Stage approved figure bundles directly from their single immutable byte snapshots without a second disk read (D-P0-15)!
        for fig_rel in sorted(approved_fig_set):
            snap_members = fig_byte_snapshots.get(fig_rel) or {}
            pi_bound_sha = fig_pi_bound_data_sha.get(fig_rel, "")
            bundle_staged: list[tuple[str, bytes]] = []
            bundle_aborted_reason = ""
            for member_name, snap_bytes in sorted(snap_members.items()):
                rel_fig_file = f"{fig_rel}/{member_name}"
                ext_fig = Path(member_name).suffix.lower()
                if pi_bound_sha and member_name == "data.csv":
                    # Preserve exact PI-authorized bytes when free of private memory/privacy leaks; omit bundle if altered!
                    staged_csv = _verify_and_stage_member(rel_fig_file, snap_bytes, ext_fig)
                    if staged_csv is None:
                        bundle_aborted_reason = omitted_items.get(rel_fig_file, "Figure data.csv excluded during staging.")
                        break
                    if sha256_bytes(staged_csv) != pi_bound_sha:
                        bundle_aborted_reason = (
                            f"Omitted entire figure bundle '{fig_rel}': final exported data.csv digest differs from "
                            "PI-authorized Decision G digest after scrubbing/encoding (D-P0-15)."
                        )
                        break
                    bundle_staged.append((rel_fig_file, snap_bytes))
                else:
                    staged_m = _verify_and_stage_member(rel_fig_file, snap_bytes, ext_fig)
                    if staged_m is None:
                        bundle_aborted_reason = omitted_items.get(rel_fig_file, f"Figure member '{member_name}' excluded.")
                        break
                    bundle_staged.append((rel_fig_file, staged_m))

            if bundle_aborted_reason:
                incomplete_figs.add(fig_rel)
                omitted_items[fig_rel] = bundle_aborted_reason
            else:
                staged_payloads.extend(bundle_staged)

        staged_payloads.sort(key=lambda pair: pair[0])

        # NEW D-R3-P1-02 & Single-Image P2: publish each figure as one unit with exact 5 text files + 1 image
        staged_by_fig: dict[str, set[str]] = {}
        for rel_posix, _raw in staged_payloads:
            par = Path(rel_posix).parent.as_posix()
            if par in approved_fig_set:
                staged_by_fig.setdefault(par, set()).add(Path(rel_posix).name)
        for fig_rel in approved_fig_set:
            members = staged_by_fig.get(fig_rel, set())
            if not members:
                continue
            has_all_text = all(req in members for req in REQUIRED_FIGURE_TEXT_FILES_5)
            img_cnt = len(members & {"figure.png", "figure.svg"})
            if not (has_all_text and img_cnt == 1):
                incomplete_figs.add(fig_rel)
        if incomplete_figs:
            kept_payloads: list[tuple[str, bytes]] = []
            for rel_posix, raw_b in staged_payloads:
                par = Path(rel_posix).parent.as_posix()
                if par in incomplete_figs:
                    omitted_items[rel_posix] = omitted_items.get(
                        par,
                        "Omitted entire figure bundle: a required member was excluded or altered (NEW D-R3-P1-02).",
                    )
                    continue
                kept_payloads.append((rel_posix, raw_b))
            staged_payloads = kept_payloads
        manifest_entries: list[dict[str, Any]] = []
        for rel_posix, raw_b in staged_payloads:
            manifest_entries.append(
                {
                    "path": rel_posix,
                    "bytes": len(raw_b),
                    "sha256": sha256_bytes(raw_b),
                }
            )

        manifest_payload = {
            "schema_version": SKILL_VERSION,
            "project_id": state.get("project_id"),
            "generated_utc": utc_now_iso(),
            "file_count": len(manifest_entries),
            "files": manifest_entries,
            "omitted": omitted_items,
            "excluded_roots": ["_internal", "00_PROJECT/PROJECT_CONFIG.json", "raw_data_dir"],
        }
        manifest_text = json.dumps(manifest_payload, ensure_ascii=False, indent=2) + "\n"
        manifest_leaks = scan_text_for_privacy_leaks(manifest_text, extra_terms=extra_private_terms)
        if manifest_leaks:
            raise SearchPrivacyError(
                f"Export privacy scan blocked MANIFEST.json due to {manifest_leaks[0]}."
            )
        manifest_bytes = manifest_text.encode("utf-8")

        staging_dir = self.workspace.create_external_staging_dir(prefix="eco_handoff_zip_")
        local_tmp: Path | None = None
        try:
            temp_zip = staging_dir / "RESEARCH_HANDOFF.zip"
            with zipfile.ZipFile(temp_zip, "w", compression=zipfile.ZIP_DEFLATED) as zf:
                for rel_posix, raw_b in staged_payloads:
                    zf.writestr(rel_posix, raw_b)
                zf.writestr("MANIFEST.json", manifest_bytes)

            self.handoff_dir.mkdir(parents=True, exist_ok=True)
            final_zip_path = self.handoff_dir / "RESEARCH_HANDOFF.zip"
            local_tmp = self.handoff_dir / f".RESEARCH_HANDOFF.{os.getpid()}.{sha256_bytes(manifest_bytes)[:8]}.tmp.zip"
            shutil.copy2(temp_zip, local_tmp)
            os.replace(local_tmp, final_zip_path)
            local_tmp = None
            zip_sha = self._stream_file_sha256(final_zip_path)
            # Publish standalone MANIFEST.json ONLY after ZIP replacement succeeds (D-P2-05)
            atomic_write_bytes(self.handoff_dir / "MANIFEST.json", manifest_bytes)
        finally:
            if local_tmp is not None and local_tmp.exists():
                try:
                    local_tmp.unlink()
                except OSError:
                    pass
            self.workspace.cleanup_staging_dir(staging_dir)

        return {
            "zip_relpath": "09_HANDOFF/RESEARCH_HANDOFF.zip",
            "zip_sha256": zip_sha,
            "file_count": len(manifest_entries),
            "omitted": omitted_items,
            "manifest": manifest_payload,
        }
