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
import io
import json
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
from .workspace import WorkspaceManager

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

    def _find_approved_decision_f(self) -> dict[str, Any] | None:
        return PIGovernance.check_authorization(
            self.ledgers,
            category=DecisionCategory.DECISION_F,
            required_grant="DESIGN_FREEZE",
        )

    def _determine_design_version(self, canonical_sha256: str) -> tuple[str, Path, list[str]]:
        self.design_dir.mkdir(parents=True, exist_ok=True)
        existing_files = sorted(self.design_dir.glob("RESEARCH_DESIGN_v*.md"))
        if not existing_files:
            return "v01", self.design_dir / "RESEARCH_DESIGN_v01.md", ["v01: Initial design snapshot after Decision F."]

        latest_file = existing_files[-1]
        m = re.search(r"_v(\d+)\.md$", latest_file.name)
        cur_num = int(m.group(1)) if m else len(existing_files)
        prev_text = latest_file.read_text(encoding="utf-8")

        m_sha = re.search(r"<!--\s*canonical_design_sha256:\s*([0-9a-f]{64})\s*-->", prev_text)
        prev_sha = m_sha.group(1) if m_sha else ""

        changelog = [f"v{idx:02d}: Design snapshot ({f.name})." for idx, f in enumerate(existing_files, start=1)]
        if prev_sha and prev_sha == canonical_sha256:
            ver = f"v{cur_num:02d}"
            return ver, latest_file, changelog

        next_num = cur_num + 1
        next_ver = f"v{next_num:02d}"
        changelog.append(f"{next_ver}: Post-freeze revision regenerated from updated authoritative ledgers.")
        return next_ver, self.design_dir / f"RESEARCH_DESIGN_{next_ver}.md", changelog

    def audit_provenance_integrity(
        self,
        selected_questions: list[dict[str, Any]],
        *,
        claimed_origins_override: dict[str, str] | None = None,
    ) -> None:
        looks = self.ledgers.read_all("looks")
        has_any_visible_look = any(bool(lk.get("result_visible", True)) for lk in looks)
        valid_confirmed_qids: set[str] = set()
        for ev in self.ledgers.read_all("evidence"):
            crec = ev.get("confirmation_record")
            if (
                isinstance(crec, dict)
                and crec.get("permitted") is True
                and crec.get("label") == "CONFIRMED_WITHIN_SCOPE"
                and crec.get("partition") in {"holdout", "independent"}
            ):
                valid_confirmed_qids.add(str(crec.get("question_id")))

        for q in selected_questions:
            qid = str(q.get("question_id", ""))
            stored_origin = str(q.get("origin") or QuestionOrigin.POST_DATA.value)
            claimed_origin = (
                claimed_origins_override.get(qid, stored_origin)
                if claimed_origins_override
                else stored_origin
            )
            if stored_origin == QuestionOrigin.POST_DATA.value and claimed_origin == QuestionOrigin.PRE_DATA.value:
                raise ProvenanceLaunderingError(
                    f"Anti-HARKing violation: POST-DATA question '{qid}' cannot be relabeled PRE-DATA."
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
            if q.get("confirmation_status") == "CONFIRMED_WITHIN_SCOPE" and qid not in valid_confirmed_qids:
                raise ProvenanceLaunderingError(
                    f"INV-07 violation: '{qid}' claims CONFIRMED_WITHIN_SCOPE without unseen holdout/independent ledger proof."
                )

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
        dec_f = self._find_approved_decision_f()
        if require_decision_f and dec_f is None:
            raise PIDecisionValidationError(
                "Phase 9 RESEARCH_DESIGN generation requires an approved PI Decision F record granting DESIGN_FREEZE."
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

        self.audit_provenance_integrity(selected, claimed_origins_override=claimed_origins_override)

        looks = self.ledgers.read_all("looks")
        tests_latest = self.ledgers.get_latest_pilot_experiments()
        holdout = self.ledgers.derive_holdout_state()
        prov = self.ledgers.read_all("provenance")
        disagreements = state.get("unresolved_disagreements") or []
        active_hyps = state.get("active_hypotheses") or []

        lit_excerpt = self._read_optional_workspace_text("03_LITERATURE/LITERATURE_MAP.md")
        sampling_excerpt = self._read_optional_workspace_text("01_DATA_ASSETS/SAMPLING_DESIGN.md")
        vardict_exists = (self.workspace.workspace_root / "01_DATA_ASSETS/VARIABLE_DICTIONARY.csv").is_file()
        inv_exists = (self.workspace.workspace_root / "01_DATA_ASSETS/DATA_INVENTORY.csv").is_file()

        selected_qids_set = {str(q.get("question_id")) for q in selected}
        relevant_active_hyps = [
            h
            for h in active_hyps
            if isinstance(h, dict) and (not h.get("question_id") or str(h.get("question_id")) in selected_qids_set)
        ]

        # Check ALL pre-commitment sections honestly (R2-P1-8)
        missing_commitments: list[str] = []
        if not lit_excerpt:
            missing_commitments.append("workspace:literature_synthesis")
        for q in selected:
            qid_s = str(q.get("question_id"))
            if not (q.get("construct") or q.get("title")):
                missing_commitments.append(f"{qid_s}:construct")
            if not (q.get("estimand") or q.get("estimand_id")):
                missing_commitments.append(f"{qid_s}:estimand")
            if not q.get("independent_unit"):
                missing_commitments.append(f"{qid_s}:independent_unit")
            if not (q.get("mechanism") or q.get("mechanism_summary")):
                missing_commitments.append(f"{qid_s}:mechanism")
            has_q_rivals = bool(relevant_active_hyps or q.get("null_hypothesis_h0") or q.get("competing_explanations"))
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
            if not (q.get("model_equation") or q.get("confirmatory_model") or q.get("minimum_viable_test")):
                missing_commitments.append(f"{qid_s}:confirmatory_model_specification")
            if not q.get("negative_control"):
                missing_commitments.append(f"{qid_s}:negative_control")
            if not q.get("sensitivity_plan"):
                missing_commitments.append(f"{qid_s}:sensitivity_plan")
            if not (q.get("mde") or q.get("informative_null_value") or q.get("null_value_mde")):
                missing_commitments.append(f"{qid_s}:minimum_detectable_effect")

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

        canonical_payload = {
            "project_id": state.get("project_id"),
            "decision_f_id": (dec_f or {}).get("decision_id"),
            "decision_f_option": (dec_f or {}).get("chosen_option"),
            "selected_questions": selected,
            "looks_seqs": [(lk.get("record_id"), lk.get("state_revision"), lk.get("kind"), lk.get("partition"), lk.get("result_visible"), lk.get("question_ids")) for lk in looks],
            "tests_latest": [(t.get("test_id"), t.get("status"), t.get("outcome_label"), t.get("script_sha256"), t.get("estimand_version")) for t in tests_latest],
            "holdout": holdout,
            "provenance_count": len(prov),
            "frozen_proposals": (state.get("frozen_proposals") or {}).get("proposals") or {},
            "active_hypotheses": relevant_active_hyps,
            "unresolved_disagreements": disagreements,
            "lit_excerpt": lit_excerpt,
            "sampling_excerpt": sampling_excerpt,
            "vardict_exists": vardict_exists,
            "inv_exists": inv_exists,
        }
        canonical_sha = sha256_text(json.dumps(canonical_payload, sort_keys=True, ensure_ascii=False))
        ver_tag, design_path, changelog = self._determine_design_version(canonical_sha)

        now = utc_now_iso()
        q_titles = "; ".join(
            f"{q.get('question_id')}: {q.get('question') or q.get('question_text') or q.get('title') or q.get('working_title') or q.get('estimand_id') or MISSING_COMMITMENT_MARKER}"
            for q in selected
        )
        origins_summary = ", ".join(
            f"{q.get('question_id')}={q.get('origin', 'POST-DATA')} (estimand_v={q.get('estimand_version', 1)}, screening={q.get('pilot_screening_status', 'UNSCREENED')}, confirm={q.get('confirmation_status', 'UNCONFIRMED')})"
            for q in selected
        )

        look_lines = [
            f"- `{lk.get('record_id')}` | rev=`{lk.get('state_revision')}` | kind=`{lk.get('kind')}` | partition=`{lk.get('partition')}` | visible=`{lk.get('result_visible')}` | questions=`{lk.get('question_ids')}`"
            for lk in looks
        ] or ["- Zero visible data looks recorded in `looks.jsonl`."]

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

        hold_block = (
            f"- **Holdout Ledger Status**: `{holdout['status']}` (`openings_count={holdout['openings_count']}`, `distinct_visible_results={holdout['distinct_visible_results']}`)\n"
            f"- **Splitting Unit Column**: `{holdout.get('unit_column') or 'not_applicable'}`\n"
            f"- **Registered Question Families**: `{holdout.get('registered_families')}`\n"
            f"- **Locked Per-Question Scripts**: `{holdout.get('scripts_by_question') or holdout.get('latest_script_sha256')}`\n"
            f"- **Scope Limit**: Internal study holdout tests out-of-sample generalization within the sampled hierarchy only, not cross-biome transportability."
        )

        mult_lines = [
            f"- `{t.get('test_id')}` (parent=`{t.get('parent_test_id') or 'ROOT'}`, q=`{t.get('question_id')}`, v=`{t.get('estimand_version')}`, partition=`{t.get('partition')}`) -> status=`{t.get('status')}`, label=`{t.get('outcome_label')}`"
            for t in tests_latest
        ] or ["- Zero exploratory or confirmatory test runs executed yet (`tests.jsonl` empty)."]

        hyp_lines = [
            f"- `{h.get('hypothesis_id', f'H{idx}')}` (`{h.get('question_id', '')}`, `{h.get('relation', 'competing')}`): {h.get('statement', '')}"
            for idx, h in enumerate(relevant_active_hyps, start=1)
        ]
        if not hyp_lines:
            for q in selected:
                h0_q = q.get("null_hypothesis_h0")
                comp_q = q.get("competing_explanations")
                if h0_q or comp_q:
                    hyp_lines.append(
                        f"- `{q.get('question_id')}`: H0=`{h0_q or MISSING_COMMITMENT_MARKER}` | Competing=`{comp_q or MISSING_COMMITMENT_MARKER}`"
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
            f"- `{q.get('question_id')}` primary confirmatory specification: `{q.get('model_equation') or q.get('confirmatory_model') or q.get('minimum_viable_test') or MISSING_COMMITMENT_MARKER}`"
            for q in selected
        ]

        # Do NOT invent fallback negative control prose when unrecorded (R2-P1-8)
        nc_lines = [
            f"- `{q.get('question_id')}` negative control: `{q.get('negative_control') or MISSING_COMMITMENT_MARKER}`"
            for q in selected
        ]

        mde_lines = [
            f"- `{q.get('question_id')}` MDE / informative null & stop rule: MDE=`{q.get('mde') or q.get('informative_null_value') or q.get('null_value_mde') or MISSING_COMMITMENT_MARKER}` | stop_rule=`{q.get('stop_condition') or q.get('strongest_reason_not_to_pursue') or MISSING_COMMITMENT_MARKER}`"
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
        samp_sec = (
            f"Recorded sampling hierarchy (`01_DATA_ASSETS/SAMPLING_DESIGN.md`):\n\n{sampling_excerpt}"
            if sampling_excerpt
            else "\n".join(
                f"- `{q.get('question_id')}` declared independent unit: `{q.get('independent_unit') or MISSING_COMMITMENT_MARKER}` (`01_DATA_ASSETS/SAMPLING_DESIGN.md` not yet materialized)."
                for q in selected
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
                f"- **Total Recorded Looks (`looks.jsonl`)**: `{len(looks)}`\n" + "\n".join(look_lines),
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
                f"- **Variable Dictionary Present**: `{vardict_exists}` (`01_DATA_ASSETS/VARIABLE_DICTIONARY.csv`)\n"
                + "\n".join(
                    f"- `{q.get('question_id')}` key variables & missing-data notes: `{q.get('key_variables') or MISSING_COMMITMENT_MARKER}`"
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
                f"- **Family-Wise Adjustment Rule**: `{(dec_f or {}).get('multiplicity_rule', 'holm_bonferroni_familywise')}` across `{len(tests_latest)}` logged runs.\n"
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
                "Records compute/fieldwork milestones, site/ethics permits, provider content-sharing consent tiers (`00_PROJECT/RESOURCE_LIMITS.json`), and repository privacy redaction rules.",
            ),
            (
                DESIGN_SECTIONS_24[23],
                "Every deliverable figure in `figures/FIGxxx/` must ship as a verified 6-file bundle: `figure.png|figure.svg`, `data.csv`, `plot.py`, `caption.md`, `statistics.csv`, and `conclusion.md`.",
            ),
        ]

        out_parts = [f"# {design_title_prefix} (`RESEARCH_DESIGN_{ver_tag}.md`)\n"]
        for heading, content in sections:
            out_parts.append(f"## {heading}\n\n{content}\n")
        out_parts.append(f"<!-- canonical_design_sha256: {canonical_sha} -->\n")
        final_design_md = "\n".join(out_parts)

        leaks = scan_text_for_privacy_leaks(final_design_md)
        if leaks:
            raise SearchPrivacyError(f"Privacy leak blocked in RESEARCH_DESIGN_{ver_tag}.md: {leaks[0]}")

        atomic_write_bytes(design_path, final_design_md.encode("utf-8"))

        analysis_md = (
            f"# Primary & Secondary Analysis Plan (`ANALYSIS_PLAN.md` — aligned with `{design_path.name}`)\n\n"
            f"- **Selected Questions**: `{[q.get('question_id') for q in selected]}`\n"
            f"- **Commitment Readiness**: `{readiness_status}`\n"
            f"- **Recorded Specifications**:\n"
            + "\n".join(model_lines)
            + f"\n- **Multiplicity Ledger Count**: `{len(tests_latest)}` total pilot/family runs accounted in `tests.jsonl`.\n"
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
    ) -> dict[str, Any]:
        """Write PI_EXECUTIVE_SUMMARY.md, NEXT_ACTIONS.md, and validated DISCOVERY_HANDOFF.json (R2-P1-9)."""
        self.handoff_dir.mkdir(parents=True, exist_ok=True)
        existing_handoff_path = self.handoff_dir / "DISCOVERY_HANDOFF.json"
        resolved_previous = previous_handoff
        if resolved_previous is None and existing_handoff_path.is_file():
            try:
                loaded_prev = json.loads(existing_handoff_path.read_text(encoding="utf-8"))
                if isinstance(loaded_prev, dict):
                    resolved_previous = loaded_prev
            except (OSError, json.JSONDecodeError):
                resolved_previous = None

        cands = [q for q in state.get("candidate_questions", []) if isinstance(q, dict)]
        dec_f = self._find_approved_decision_f()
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

        ev_records = self.ledgers.read_all("evidence")
        max_ev_export = 50
        handoff_evidence: list[dict[str, Any]] = []
        for ev in ev_records[:max_ev_export]:
            ds = str(ev.get("data_status") or "Derived observation")
            es = str(ev.get("evidence_source") or "DERIVED")
            ts = str(ev.get("test_status") or "UNTESTED")
            handoff_evidence.append(
                {
                    "claim_id": str(ev.get("claim_id", "C1")),
                    "statement": str(ev.get("statement", "Empirical or structural observation.")),
                    "data_status": ds if ds in DATA_STATUSES_11 else "Unknown",
                    "evidence_source": es if es in EVIDENCE_SOURCES_6 else "INFERRED",
                    "test_status": ts if ts in TEST_STATUSES_5 else "UNTESTED",
                    "reproduction_scope": str(ev.get("reproduction_scope") or "same-data"),
                }
            )
        if not handoff_evidence:
            handoff_evidence.append(
                {
                    "claim_id": "C1",
                    "statement": "Discovery asset audit and candidate estimand screening completed.",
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
            "evidence_total_count": len(ev_records),
            "evidence_truncated": len(ev_records) > max_ev_export,
            "evidence": handoff_evidence,
        }
        validate_discovery_handoff_payload(handoff_json, previous_handoff=resolved_previous)
        atomic_write_json(existing_handoff_path, handoff_json)

        summary_md = (
            f"# PI Executive Summary (`PI_EXECUTIVE_SUMMARY.md`)\n\n"
            f"- **Project ID**: `{state.get('project_id')}` | **Status**: `{state.get('project_status')}`\n"
            f"- **Evaluated Candidate Questions**: `{len(cands)}`\n"
            f"- **Total Recorded Data Looks (`looks.jsonl`)**: `{len(self.ledgers.read_all('looks'))}`\n"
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

    def _figure_data_has_sensitive_rows(self, fig_dir: Path) -> bool:
        """Require Decision G unless data.csv is <=25 rows, free of coordinates/units, and aggregated (R2-P0-5)."""
        data_csv_path = fig_dir / "data.csv"
        try:
            text = data_csv_path.read_text(encoding="utf-8", errors="replace")
        except OSError:
            return True
        if scan_text_for_privacy_leaks(text):
            return True

        declared_granularity = ""
        meta_path = fig_dir / "metadata.json"
        if meta_path.is_file():
            try:
                mobj = json.loads(meta_path.read_text(encoding="utf-8"))
                if isinstance(mobj, dict):
                    declared_granularity = str(mobj.get("data_granularity") or "").strip().upper()
            except (OSError, json.JSONDecodeError):
                return True
        if declared_granularity == "ROW_LEVEL":
            return True

        non_empty_lines = [ln for ln in text.splitlines() if ln.strip()]
        if not non_empty_lines:
            return False
        rows = list(csv.reader(io.StringIO("\n".join(non_empty_lines))))
        if not rows:
            return False
        headers = [h.strip() for h in rows[0] if h.strip()]
        data_row_count = max(0, len(rows) - 1)

        # Hard row-count ceiling NEVER disabled by column names (R2-P0-5)
        if data_row_count > 25:
            return True

        has_strict_summary_metric = False
        for h in headers:
            h_low = h.lower()
            words = _split_header_words(h)
            word_set = set(words)
            if h_low in _COORD_FULL_HEADERS or (word_set & _COORD_EXACT_TOKENS):
                return True
            if h_low not in _SAFE_NON_OBS_ID_HEADERS:
                if h_low in _ROW_UNIT_OR_OBS_TOKENS or bool(word_set & _ROW_UNIT_OR_OBS_TOKENS):
                    return True
                if h_low.endswith("_id"):
                    return True
            if word_set & _STRICT_SUMMARY_METRIC_TOKENS:
                has_strict_summary_metric = True

        # Require either an explicit aggregate summary metric header or declared AGGREGATED_SUMMARY metadata
        if not has_strict_summary_metric and declared_granularity != "AGGREGATED_SUMMARY":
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
            if not sub.is_dir():
                continue
            child_files = {p.name for p in sub.iterdir() if p.is_file()}
            child_dirs = [p for p in sorted(sub.iterdir()) if p.is_dir()]
            if child_files & bundle_markers or not child_dirs:
                found.append(sub)
            else:
                for nested in child_dirs:
                    found.append(nested)
        return found

    def verify_all_workspace_figures(
        self,
        *,
        sensitive_figure_ids: set[str] | None = None,
    ) -> tuple[list[str], dict[str, str]]:
        """Validate every figures/FIGxxx/ 6-file bundle; omit row-level/coordinate figures lacking scoped Decision G."""
        sens_ids = set(sensitive_figure_ids or set())

        approved_fig_dirs: list[str] = []
        omitted_figures: dict[str, str] = {}

        fig_roots = [
            self.workspace.workspace_root / "05_PILOT_EXPERIMENTS" / "figures",
            self.workspace.workspace_root / "09_HANDOFF" / "figures",
        ]
        for froot in fig_roots:
            for sub in self._iter_figure_bundle_dirs(froot):
                verify_six_file_figure_bundle(sub)
                rel_dir = sub.relative_to(self.workspace.workspace_root).as_posix()
                is_sens = (sub.name in sens_ids) or (rel_dir in sens_ids) or self._figure_data_has_sensitive_rows(sub)
                has_scoped_dec_g = (
                    PIGovernance.check_authorization(
                        self.ledgers,
                        category=DecisionCategory.DECISION_G,
                        required_grant="FIGURE_EXPORT",
                        target_id=sub.name,
                    )
                    is not None
                )
                if is_sens and not has_scoped_dec_g:
                    omitted_figures[rel_dir] = (
                        f"Omitted from export: '{rel_dir}/data.csv' contains coordinate, sampling-unit, "
                        "or unpublished row-level data without an approved PI Decision G granting FIGURE_EXPORT for this figure."
                    )
                else:
                    approved_fig_dirs.append(rel_dir)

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
                for match in scan_obj.get("question_matches") or []:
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
            except (OSError, json.JSONDecodeError):
                pass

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

    def build_handoff_zip(
        self,
        state: dict[str, Any],
        *,
        baseline_raw_manifest: dict[str, Any] | None = None,
        sensitive_figure_ids: set[str] | None = None,
        extra_private_terms: list[str] | None = None,
    ) -> dict[str, Any]:
        """Build allow-listed, privacy-scanned RESEARCH_HANDOFF.zip in external temp staging (D44, R2-P0-5/6)."""
        if baseline_raw_manifest is not None:
            ok_raw, violations = self.workspace.verify_raw_assets_untouched(
                baseline_raw_manifest,
                force_rehash=True,
            )
            if not ok_raw:
                state["project_status"] = ProjectStatus.BLOCKED.value
                self.state_store.save(state)
                raise RawDataModifiedError(f"Raw data integrity check failed at handoff: {violations}")

        _, omitted_fig_dirs = self.verify_all_workspace_figures(
            sensitive_figure_ids=sensitive_figure_ids
        )
        cur_pid = str(state.get("project_id") or "")
        priv_qids, priv_rids, priv_statements = self._collect_private_memory_identifiers(state)
        norm_priv_phrases = [
            _normalize_alnum_phrase(s)
            for s in priv_statements
            if len(_normalize_alnum_phrase(s)) >= 8
        ]

        ws_root = self.workspace.workspace_root
        staged_payloads: list[tuple[str, bytes]] = []
        omitted_items: dict[str, str] = dict(omitted_fig_dirs)

        for top_dir_name in EXPORT_ALLOWED_TOP_DIRS:
            top_dir = ws_root / top_dir_name
            if not top_dir.is_dir():
                continue
            for fpath in sorted(top_dir.rglob("*")):
                if not fpath.is_file():
                    continue
                rel_posix = fpath.relative_to(ws_root).as_posix()
                if rel_posix.startswith("_internal/") or "/_internal/" in rel_posix:
                    continue
                if rel_posix in EXPORT_EXCLUDED_RELPATHS or fpath.name == "RESEARCH_HANDOFF.zip":
                    omitted_items[rel_posix] = "Excluded by allow-list (local config, manifest, or self-ZIP)."
                    continue
                if any(rel_posix == odir or rel_posix.startswith(odir + "/") for odir in omitted_fig_dirs):
                    continue
                ext = fpath.suffix.lower()
                if ext not in EXPORT_ALLOWED_EXTENSIONS:
                    omitted_items[rel_posix] = f"Excluded extension '{ext}' (e.g., full-text PDF or binary)."
                    continue

                path_leaks = scan_text_for_privacy_leaks(rel_posix, extra_terms=extra_private_terms)
                if path_leaks:
                    raise SearchPrivacyError(
                        f"Export privacy scan blocked filename '{rel_posix}' due to {path_leaks[0]}."
                    )

                if ext in TEXT_SCAN_EXTENSIONS:
                    txt = fpath.read_text(encoding="utf-8", errors="replace")
                    txt = self._scrub_private_memory_structured(
                        rel_posix,
                        txt,
                        cur_project_id=cur_pid,
                        priv_qids=priv_qids,
                        priv_rids=priv_rids,
                        priv_statements=priv_statements,
                    )
                    # Hard post-scrub normalized check ensuring escaped quotes cannot leak private memory (R2-P0-6)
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
                    raw_b = txt.encode("utf-8")
                else:
                    raw_b = fpath.read_bytes()

                staged_payloads.append((rel_posix, raw_b))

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
        try:
            temp_zip = staging_dir / "RESEARCH_HANDOFF.zip"
            with zipfile.ZipFile(temp_zip, "w", compression=zipfile.ZIP_DEFLATED) as zf:
                for rel_posix, raw_b in staged_payloads:
                    zf.writestr(rel_posix, raw_b)
                zf.writestr("MANIFEST.json", manifest_bytes)

            self.handoff_dir.mkdir(parents=True, exist_ok=True)
            atomic_write_bytes(self.handoff_dir / "MANIFEST.json", manifest_bytes)
            final_zip_path = self.handoff_dir / "RESEARCH_HANDOFF.zip"
            local_tmp = self.handoff_dir / f".RESEARCH_HANDOFF.{os.getpid()}.tmp.zip"
            shutil.copy2(temp_zip, local_tmp)
            os.replace(local_tmp, final_zip_path)
            zip_sha = sha256_bytes(final_zip_path.read_bytes())
        finally:
            self.workspace.cleanup_staging_dir(staging_dir)

        return {
            "zip_relpath": "09_HANDOFF/RESEARCH_HANDOFF.zip",
            "zip_sha256": zip_sha,
            "file_count": len(manifest_entries),
            "omitted": omitted_items,
            "manifest": manifest_payload,
        }
