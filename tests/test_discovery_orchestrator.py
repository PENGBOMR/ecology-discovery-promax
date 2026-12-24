#!/usr/bin/env python3
"""Offline pure-stdlib verification suite for Layer 2 Research Orchestration & Memory.

Covers ORCHESTRATION_DECISIONS.md §5 Release-Gate Contracts (1)-(10) and all 18
workflow acceptance checks using deterministic fake-CLI Python stubs (zero live
or paid LLM invocations, zero external network traffic, zero private paths).
"""

from __future__ import annotations

import ast
import copy
import csv
import io
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import time
import unittest
from unittest import mock
import zipfile
from pathlib import Path
from typing import Any

REPO_ROOT = Path(__file__).resolve().parent.parent
SCRIPTS_DIR = REPO_ROOT / "scripts"
if str(SCRIPTS_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPTS_DIR))

import profile_tabular_data as ptd  # noqa: E402
import orchestrate_discovery as cli_orch  # noqa: E402
from discovery_orchestrator import (  # noqa: E402
    EXIT_BLOCKED,
    EXIT_ERROR,
    EXIT_HOST_ACTION_REQUIRED,
    EXIT_OK,
    EXIT_WAITING_FOR_PI,
    MEMORY_TABLES_9,
    PORTFOLIO_LINK_TYPES_3,
    REQUIRED_STATE_KEYS_28,
    SKILL_VERSION,
    AgentResult,
    AgentTask,
    Availability,
    BudgetLimits,
    CandidateVerdict,
    ConsentTier,
    CoordinatorLock,
    DAGNode,
    DAGScheduler,
    DecisionCategory,
    ExecutionMode,
    ExistingStudyVerdict,
    ExposureStatus,
    FalsificationCheckOutcome,
    FreezeGateViolationError,
    GateStatus,
    HoldoutStatus,
    HoldoutViolationError,
    IndependenceRecord,
    IsolationGrade,
    LedgerStore,
    LockAcquisitionError,
    NegativeControlSpec,
    OrchestrationError,
    PIDecisionRecord,
    PhaseId,
    PilotTestSpec,
    ProjectStatus,
    QuestionOrigin,
    SafeguardTier,
    SearchPrivacyError,
    StateInvariantError,
    StateStore,
    TaskStatus,
    WorkspaceManager,
    compute_effective_concurrency,
    http_transport,
    make_cache_key,
    poll_control_requests,
    privacy_guard,
    resolve_default_workspace,
    sha256_text,
    submit_control_request,
    validate_state_invariants,
)
from discovery_orchestrator.adapters import (  # noqa: E402
    AGY_PACKET_INSTRUCTION,
    AdapterRegistry,
    AgoraAdapter,
    ClaudeAdapter,
    CodexAdapter,
    GeminiAdapter,
    SingleAgentFallback,
    build_scrubbed_child_env,
    run_process_with_tree_kill,
)
from discovery_orchestrator.memory import (  # noqa: E402
    LongTermMemory,
    normalize_variable_with_unit,
)
from discovery_orchestrator.models import (  # noqa: E402
    ConservationError,
    HandoffHopLimitError,
    IncompleteFigureBundleError,
    PIDecisionValidationError,
    ProvenanceLaunderingError,
    RawDataModifiedError,
    ReplySource,
)
from discovery_orchestrator.handoff_packager import (  # noqa: E402
    DESIGN_SECTIONS_24,
    HandoffPackager,
    validate_discovery_handoff_payload,
)
from discovery_orchestrator.packets import (  # noqa: E402
    PHASE2_ITEMS_12,
    PHASE7_CHECKS_10,
    build_facts_only_brief,
    build_phase2_packet,
    build_phase4_query_packet,
    build_phase5_debate_packet,
    build_phase7_allowlist_packet,
    strip_python_comments_and_docstrings,
)
from discovery_orchestrator.pi_governance import (  # noqa: E402
    PIGovernance,
    REQUIRED_BRIEF_SECTIONS_8,
    validate_pi_brief,
)
from discovery_orchestrator.pilot_runner import (  # noqa: E402
    PilotRunner,
    evaluate_confirmation_gate,
    validate_pilot_test_spec,
    verify_six_file_figure_bundle,
)
from discovery_orchestrator.phases import PhaseController  # noqa: E402
from discovery_orchestrator import safeguards  # noqa: E402


def _synthetic_win_user_path() -> str:
    return "C:" + "\\Users\\" + "synthetic_researcher\\study.csv"


def _synthetic_posix_user_path() -> str:
    return "/" + "home" + "/synthetic_researcher/study.csv"


def _synthetic_email() -> str:
    return "researcher" + "\x40" + "institute.org"


def _synthetic_token() -> str:
    return "ghp_" + ("X" * 24)


def _write_fake_cli_stub(stub_path: Path) -> Path:
    """Write a deterministic cross-platform fake CLI script supporting claude, agy, and codex modes."""
    code = '''#!/usr/bin/env python3
import json
import os
import sys
from pathlib import Path

mode = os.environ.get("FAKE_CLI_MODE", "claude_ok")
argv = sys.argv[1:]
stdin_text = ""
if not sys.stdin.isatty():
    try:
        stdin_text = sys.stdin.read()
    except Exception:
        stdin_text = ""

# Record invocation diagnostics in cwd if requested
marker = os.environ.get("FAKE_CLI_LOG_JSON", "")
if marker:
    log_entry = {
        "argv": argv,
        "cwd": os.getcwd(),
        "packet_exists": Path("packet.md").is_file(),
        "packet_head": Path("packet.md").read_text(encoding="utf-8")[:120] if Path("packet.md").is_file() else "",
        "stdin_len": len(stdin_text),
        "env_keys_present": [
            k for k in ("ANTHROPIC_API_KEY", "OPENAI_API_KEY", "GEMINI_API_KEY", "GOOGLE_API_KEY")
            if os.environ.get(k)
        ],
    }
    logs = []
    mp = Path(marker)
    if mp.is_file():
        try:
            logs = json.loads(mp.read_text(encoding="utf-8"))
        except Exception:
            logs = []
    logs.append(log_entry)
    mp.write_text(json.dumps(logs, ensure_ascii=False), encoding="utf-8")

if mode == "claude_ok":
    payload = {
        "type": "result",
        "subtype": "success",
        "is_error": False,
        "api_error_status": None,
        "terminal_reason": "completed",
        "total_cost_usd": 0.0025,
        "usage": {"input_tokens": 120, "output_tokens": 45},
        "modelUsage": {"claude-opus-5-6": {"canonicalModel": "claude-opus-5-6"}},
        "result": "Fisheries catch quota and metabolic rate limit show orthogonal predictions.",
    }
    sys.stdout.write(json.dumps(payload) + "\\n")
    sys.exit(0)

if mode == "claude_429_then_ok":
    cnt_file = Path(os.environ["FAKE_CLI_COUNTER_FILE"])
    n = int(cnt_file.read_text(encoding="utf-8")) + 1 if cnt_file.is_file() else 1
    cnt_file.write_text(str(n), encoding="utf-8")
    if n == 1:
        payload = {"is_error": True, "api_error_status": 429, "result": "429 rate_limit overloaded"}
        sys.stdout.write(json.dumps(payload) + "\\n")
        sys.exit(1)
    payload = {
        "is_error": False,
        "api_error_status": None,
        "total_cost_usd": 0.001,
        "modelUsage": {"claude-opus-5-6": {"canonicalModel": "claude-opus-5-6"}},
        "result": "RECOVERED_AFTER_TRANSIENT_429",
    }
    sys.stdout.write(json.dumps(payload) + "\\n")
    sys.exit(0)

if mode == "claude_auth_err":
    sys.stderr.write("Error: authentication failed (401 not logged in)\\n")
    sys.exit(1)

if mode == "agy_ok":
    pkt_txt = Path("packet.md").read_text(encoding="utf-8") if Path("packet.md").is_file() else "MISSING"
    payload = {
        "conversation_id": "conv-fake-001",
        "status": "SUCCESS",
        "response": "AGY_READ_OK:" + pkt_txt.splitlines()[0][:60] + " catch quota & rate limit ok",
        "duration_seconds": 1.1,
        "num_turns": 1,
        "usage": {"input_tokens": 100, "output_tokens": 30, "total_tokens": 130},
    }
    sys.stdout.write(json.dumps(payload) + "\\n")
    sys.exit(0)

if mode == "agy_timeout_rc3":
    sys.stderr.write(
        \'AGY_ERROR: {"status":"DEADLINE_EXCEEDED","reason":"print_timeout"}\\n\'
    )
    sys.exit(3)

if mode == "codex_ok":
    Path("last_message.txt").write_text("CODEX_PROPOSAL_OK: catch quota & rate limit", encoding="utf-8")
    sys.stdout.write(json.dumps({"type": "turn.completed", "model": "gpt-5.3-codex", "usage": {"total_tokens": 88}}) + "\\n")
    sys.exit(0)

sys.stderr.write("Unknown FAKE_CLI_MODE\\n")
sys.exit(2)
'''
    stub_path.write_text(code, encoding="utf-8")
    return stub_path


class TestGate01Layer1StandaloneDeletionIndependence(unittest.TestCase):
    """Release Gate 1: Deleting Layer 2 orchestrator leaves Layer 1 100% functional."""

    def test_layer1_copy_without_orchestrator_preserves_links_caps_and_profiler(self) -> None:
        with tempfile.TemporaryDirectory(prefix="eco_layer1_only_") as tmp:
            dst = Path(tmp) / "skill_copy"
            dst.mkdir(parents=True, exist_ok=True)

            for rel_item in ("SKILL.md", "README.md", "CHANGELOG.md", "LICENSE"):
                src_file = REPO_ROOT / rel_item
                if src_file.is_file():
                    shutil.copy2(src_file, dst / rel_item)

            for rel_dir in ("references", "templates", "agents"):
                src_dir = REPO_ROOT / rel_dir
                if src_dir.is_dir():
                    shutil.copytree(src_dir, dst / rel_dir)

            dst_scripts = dst / "scripts"
            dst_scripts.mkdir(parents=True, exist_ok=True)
            shutil.copy2(SCRIPTS_DIR / "profile_tabular_data.py", dst_scripts / "profile_tabular_data.py")

            self.assertFalse((dst_scripts / "orchestrate_discovery.py").exists())
            self.assertFalse((dst_scripts / "discovery_orchestrator").exists())

            skill_lines = (dst / "SKILL.md").read_text(encoding="utf-8").splitlines()
            self.assertLessEqual(len(skill_lines), 195, f"SKILL.md exceeded 195-line target ({len(skill_lines)})")

            ref14 = dst / "references" / "14-autonomous-orchestration.md"
            self.assertTrue(ref14.is_file(), "Missing required references/14-autonomous-orchestration.md")
            ref14_lines = ref14.read_text(encoding="utf-8").splitlines()
            self.assertLessEqual(
                len(ref14_lines),
                155,
                f"references/14-autonomous-orchestration.md exceeded 155-line target ({len(ref14_lines)})",
            )

            link_re = re.compile(r"\[[^\]]+\]\((?!https?://|mailto:|#)([^)]+)\)")
            layer1_mds = [dst / "SKILL.md"] + sorted((dst / "references").glob("*.md"))
            for md_file in layer1_mds:
                content = md_file.read_text(encoding="utf-8")
                for raw_target in link_re.findall(content):
                    clean_target = raw_target.split("#", 1)[0].strip()
                    if not clean_target:
                        continue
                    resolved = (md_file.parent / clean_target).resolve()
                    self.assertTrue(
                        resolved.exists(),
                        f"Layer 1 standalone broken link '{raw_target}' in {md_file.relative_to(dst)} "
                        f"when Layer 2 scripts are deleted",
                    )

            sample_csv = Path(tmp) / "standalone_check.csv"
            sample_csv.write_text("plot_id,soc_g_kg,bd_g_cm3\nP1,14.2,1.12\nP2,18.6,1.05\n", encoding="utf-8")
            proc = subprocess.run(
                [sys.executable, "-B", str(dst_scripts / "profile_tabular_data.py"), str(sample_csv)],
                capture_output=True,
                text=True,
                encoding="utf-8",
                check=False,
            )
            self.assertEqual(proc.returncode, 0, proc.stderr)
            parsed = json.loads(proc.stdout)
            self.assertEqual(parsed["status"], "complete")
            self.assertEqual(parsed["row_count"], 2)


class TestModelsHttpFirewallAndPrivacyGuard(unittest.TestCase):
    """Core contracts for models.py, http_transport.py (D17), and privacy_guard.py (D24/D25/D31/D38)."""

    def test_models_enums_constants_budgets_and_independence_grades(self) -> None:
        self.assertEqual(SKILL_VERSION, "0.1-trial")
        self.assertEqual(len(REQUIRED_STATE_KEYS_28), 28)
        self.assertEqual(len(set(REQUIRED_STATE_KEYS_28)), 28)
        self.assertEqual(len(list(ProjectStatus)), 14)
        self.assertEqual(len(list(PhaseId)), 10)
        self.assertEqual(len(MEMORY_TABLES_9), 9)
        self.assertEqual(len(PORTFOLIO_LINK_TYPES_3), 3)
        self.assertEqual(
            (EXIT_OK, EXIT_ERROR, EXIT_WAITING_FOR_PI, EXIT_HOST_ACTION_REQUIRED, EXIT_BLOCKED),
            (0, 1, 10, 20, 30),
        )

        q_lim = BudgetLimits.for_mode("Quick")
        s_lim = BudgetLimits.for_mode(ExecutionMode.STANDARD)
        d_lim = BudgetLimits.for_mode("deep")
        c_lim = BudgetLimits.for_mode("Continuous")
        self.assertEqual(
            (q_lim.max_agent_calls, s_lim.max_agent_calls, d_lim.max_agent_calls, c_lim.max_agent_calls),
            (10, 40, 100, 40),
        )
        self.assertGreater(q_lim.falsification_reserve_calls, 0)
        self.assertFalse(s_lim.paid_api_allowed)

        rec_claude = IndependenceRecord.compute(
            agent="claude",
            family="claude",
            reported_model="claude-opus-5-6",
            context_kind="FRESH_PROCESS",
            exposure=ExposureStatus.COLD.value,
            file_reach="NONE",
            freeze_order=2,
        )
        self.assertEqual(rec_claude.isolation_grade, IsolationGrade.PROCEDURALLY_ISOLATED.value)

        rec_agy = IndependenceRecord.compute(
            agent="gemini",
            family="gemini",
            reported_model="gemini-3.1-pro",
            context_kind="FRESH_PROCESS",
            exposure=ExposureStatus.COLD.value,
            file_reach="UNRESTRICTED_READ_POSSIBLE",
            freeze_order=1,
        )
        self.assertEqual(rec_agy.isolation_grade, IsolationGrade.CONTEXT_ISOLATED_FILE_ACCESS_POSSIBLE.value)

        rec_unverified = IndependenceRecord.compute(
            agent="gemini",
            family="UNVERIFIED",
            reported_model=None,
            context_kind="FRESH_PROCESS",
            exposure=ExposureStatus.COLD.value,
            file_reach="UNRESTRICTED_READ_POSSIBLE",
            freeze_order=1,
        )
        self.assertEqual(rec_unverified.family, "UNVERIFIED")
        self.assertEqual(rec_unverified.isolation_grade, IsolationGrade.LIMITED.value)

        rec_canary_hit = IndependenceRecord.compute(
            agent="gemini",
            family="gemini",
            reported_model="gemini-3.1-pro",
            context_kind="FRESH_PROCESS",
            exposure=ExposureStatus.COLD.value,
            file_reach="UNRESTRICTED_READ_POSSIBLE",
            freeze_order=1,
            canary_clean=False,
        )
        self.assertEqual(rec_canary_hit.isolation_grade, IsolationGrade.LOW.value)

    def test_http_transport_loopback_lock_and_no_redirect(self) -> None:
        self.assertEqual(
            http_transport.validate_loopback_url("http://127.0.0.1:8766/health"),
            "http://127.0.0.1:8766/health",
        )
        for forbidden in (
            "",
            "https://127.0.0.1:8766/health",
            "http://user:secret" + "\x40" + "127.0.0.1:8766/health",
            "http://localhost:8766/health",
            "http://192.168.1.50:8766/health",
            "http://10.0.0.1/health",
            "http://127.0.0.1.attacker.invalid/health",
            "file:///tmp/test",
        ):
            with self.subTest(url=forbidden):
                with self.assertRaises(ValueError):
                    http_transport.validate_loopback_url(forbidden)

        handler = http_transport._NoRedirectHandler()
        with self.assertRaises(ValueError):
            handler.redirect_request(None, None, 302, "Found", {}, "http://example.com/")  # type: ignore[arg-type]

    def test_privacy_guard_filename_product_preservation_and_protocol_extraction(self) -> None:
        disp1, exp1 = privacy_guard.sanitize_asset_display_name("MOD17_GPP_ERA5_daily_2020.csv")
        self.assertEqual(disp1, "MOD17_GPP_ERA5_daily_2020.csv")
        self.assertEqual(exp1, "COLD")

        disp2, exp2 = privacy_guard.sanitize_asset_display_name(
            "MOD17_ERA5_warming_significantly_reduces_GPP_manuscript.csv"
        )
        self.assertEqual(exp2, "PARTIAL")
        self.assertIn("MOD17", disp2)
        self.assertIn("ERA5", disp2)
        self.assertNotIn("reduces", disp2.lower())

        with tempfile.TemporaryDirectory(prefix="eco_priv_") as tmp:
            md_proto = Path(tmp) / "README_protocol.md"
            md_proto.write_text(
                "Sampling followed a randomized block design across 12 plots and 4 blocks.\n"
                "Soil cores were collected to 30 cm depth using calibrated collars and MOD17 / ERA5 inputs.\n"
                "Warming significantly increased respiration by 42% (p = 0.003, R2 = 0.78), confirming our hypothesis.\n"
                "Species richness fell in all warmed plots compared to control.\n",
                encoding="utf-8",
            )
            facts = privacy_guard.extract_design_only_facts(md_proto)
            self.assertEqual(facts["exposure_status"], "PARTIAL")
            self.assertGreaterEqual(facts["quarantined_count"], 2)
            self.assertIn("plot", facts["detected_units"])
            self.assertIn("block", facts["detected_units"])
            self.assertIn("MOD17", facts["instruments_and_products"])
            self.assertIn("ERA5", facts["instruments_and_products"])
            joined_design = " ".join(facts["design_statements"])
            self.assertIn("12 plots", joined_design)
            self.assertNotIn("confirming our hypothesis", joined_design)
            self.assertNotIn("0.003", joined_design)

            docx_proto = Path(tmp) / "field_protocol.docx"
            doc_xml = (
                '<?xml version="1.0" encoding="UTF-8"?>'
                '<w:document xmlns:w="http://schemas.openxmlformats.org/wordprocessingml/2006/main">'
                "<w:body>"
                "<w:p><w:r><w:t>Paired watershed sampling across 8 watersheds over 6 years.</w:t></w:r></w:p>"
                "<w:p><w:r><w:t>Results showed biomass increased by 35% (p &lt; 0.01).</w:t></w:r></w:p>"
                "</w:body></w:document>"
            )
            with zipfile.ZipFile(docx_proto, "w") as zf:
                zf.writestr("word/document.xml", doc_xml)
            docx_facts = privacy_guard.extract_design_only_facts(docx_proto)
            self.assertEqual(docx_facts["doc_format"], "docx")
            self.assertEqual(docx_facts["exposure_status"], "PARTIAL")
            self.assertIn("watershed", docx_facts["detected_units"])
            self.assertNotIn("35%", " ".join(docx_facts["design_statements"]))

    def test_privacy_guard_query_broker_code_stripping_and_leak_scanner(self) -> None:
        q_ok = privacy_guard.build_construct_only_query(
            ["soil respiration", "thermal acclimation"],
            method_terms=["mixed-effects within-site centering"],
            register="quantitative",
        )
        allowed, reason = privacy_guard.screen_query(
            q_ok,
            forbidden_tokens={"Site_XZ09"},
            private_numbers={"18.437"},
            rare_tuples=[{"kobresia", "haibei", "warming", "2019-2024"}],
        )
        self.assertTrue(allowed, reason)

        bad_queries = [
            "soil respiration 37.84912 -119.53842 warming",
            "soil carbon " + _synthetic_win_user_path(),
            "Site_XZ09 nitrogen addition soil flux",
            "specific flux slope 18.437 warming response",
            "kobresia haibei warming 2019-2024 alpine meadow",
            "respiration significantly increased p = 0.004 under warming",
        ]
        for bq in bad_queries:
            with self.subTest(query=bq):
                ok, why = privacy_guard.screen_query(
                    bq,
                    forbidden_tokens={"Site_XZ09"},
                    private_numbers={"18.437"},
                    rare_tuples=[{"kobresia", "haibei", "warming", "2019-2024"}],
                )
                self.assertFalse(ok, f"Expected query to be blocked: {bq} -> {why}")

        raw_py = '''"""Author brilliant groundbreaking Nature-bound analysis!"""
import math  # target journal: Nature Ecology & Evolution


def fit_slope(xs: list[float]) -> float:
    """Proposer: senior chair; this confirms our pet theory 100%."""
    label = "keep # literal hash inside string"
    # Sunk cost: 3 years of fieldwork!
    return sum(xs) / max(len(xs), 1)
'''
        stripped = privacy_guard.strip_code_comments_and_docstrings(raw_py)
        self.assertNotIn("Nature-bound", stripped)
        self.assertNotIn("target journal", stripped)
        self.assertNotIn("pet theory", stripped)
        self.assertNotIn("Sunk cost", stripped)
        self.assertIn('label = "keep # literal hash inside string"', stripped)
        ast.parse(stripped)

        leaks = privacy_guard.scan_text_for_privacy_leaks(
            f"{_synthetic_win_user_path()} {_synthetic_posix_user_path()} {_synthetic_email()} {_synthetic_token()}",
            extra_terms=["UnpublishedProjectAlpha"],
        )
        for expected_hit in (
            "windows_user_home_path",
            "posix_user_home_path",
            "email_address",
            "github_token",
        ):
            self.assertIn(expected_hit, leaks)


class TestGate02StateSchema28KeysAndInvariants10(unittest.TestCase):
    """Release Gate 2: 28-key RESEARCH_STATE.json, 14 states, and all 10 INV-01..10 invariants."""

    def test_28_keys_14_states_and_all_10_invariants(self) -> None:
        with tempfile.TemporaryDirectory(prefix="eco_state_") as tmp:
            ws = Path(tmp) / "_RESEARCH_DISCOVERY"
            ledgers = LedgerStore(ws)
            store = StateStore(ws, ledgers=ledgers)
            state = store.initialize(project_name="v01", mode="Standard")

            self.assertEqual(set(state.keys()), set(REQUIRED_STATE_KEYS_28))
            self.assertFalse(state["execution_disclosure"]["has_background_daemon"])

            # All 14 states accepted when invariants are satisfied
            for st in ProjectStatus:
                probe_state = copy.deepcopy(state)
                probe_state["project_status"] = st.value
                if st == ProjectStatus.WAITING_FOR_PI:
                    probe_state["pending_pi_decisions"] = [
                        {"decision_id": "DEC_01", "status": "PENDING", "category": "Decision A"}
                    ]
                    probe_state["blocked_tasks"] = [
                        {"task_id": "T_Q1", "reason": "BLOCKED_ON_PI", "decision_id": "DEC_01"}
                    ]
                validate_state_invariants(probe_state, ledgers=ledgers)

            # Missing key -> StateInvariantError
            bad_missing = copy.deepcopy(state)
            del bad_missing["next_actions"]
            with self.assertRaises(StateInvariantError):
                validate_state_invariants(bad_missing, ledgers=ledgers)

            # INV-01: Ledger-State Parity (looks & pilot_experiments count mismatch)
            ledgers.append_look(kind="phase1_discovery_profile", variables=["soc_g_kg"])
            stale_state = copy.deepcopy(state)  # still has total_looks == 0
            with self.assertRaises(StateInvariantError):
                validate_state_invariants(stale_state, ledgers=ledgers)
            store.sync_from_ledgers(state)
            validate_state_invariants(state, ledgers=ledgers)

            # INV-02: PI Block Referential Integrity
            bad_inv02_a = copy.deepcopy(state)
            bad_inv02_a["blocked_tasks"] = [
                {"task_id": "T1", "reason": "BLOCKED_ON_PI", "decision_id": "NON_EXISTENT_DEC"}
            ]
            with self.assertRaises(StateInvariantError):
                validate_state_invariants(bad_inv02_a, ledgers=ledgers)

            bad_inv02_b = copy.deepcopy(state)
            bad_inv02_b["project_status"] = ProjectStatus.WAITING_FOR_PI.value
            bad_inv02_b["pending_pi_decisions"] = [
                {"decision_id": "DEC_01", "status": "PENDING"}
            ]
            bad_inv02_b["running_tasks"] = ["STILL_RUNNING_TASK"]
            with self.assertRaises(StateInvariantError):
                validate_state_invariants(bad_inv02_b, ledgers=ledgers)

            # INV-03: Hard-Gate GO Invariant (UNKNOWN on G1..G4 or missing falsification blocks GO)
            bad_inv03 = copy.deepcopy(state)
            bad_inv03["candidate_questions"] = [
                {
                    "question_id": "Q001",
                    "estimand_version": 1,
                    "falsification_completed": True,
                    "falsified_estimand_version": 1,
                    "gates_g1_g4": {"G1": "PASS", "G2": "PASS", "G3": "UNKNOWN", "G4": "PASS"},
                    "verdict": "GO",
                }
            ]
            with self.assertRaises(StateInvariantError):
                validate_state_invariants(bad_inv03, ledgers=ledgers)

            ok_inv03 = copy.deepcopy(bad_inv03)
            ok_inv03["candidate_questions"][0]["gates_g1_g4"]["G3"] = "PASS"
            validate_state_invariants(ok_inv03, ledgers=ledgers)

            # INV-04: Zero Absent-Agent Fabrication
            bad_inv04 = copy.deepcopy(state)
            bad_inv04["available_agents"] = {
                "codex": {"availability": Availability.QUOTA_EXHAUSTED.value, "outputs": 0}
            }
            bad_inv04["frozen_proposals"]["proposals"] = {
                "codex": {"status": "FROZEN", "sha256": "deadbeef" * 8}
            }
            with self.assertRaises(StateInvariantError):
                validate_state_invariants(bad_inv04, ledgers=ledgers)

            bad_inv04_dis = copy.deepcopy(state)
            bad_inv04_dis["available_agents"] = {
                "codex": {"availability": Availability.QUOTA_EXHAUSTED.value, "outputs": 0}
            }
            bad_inv04_dis["unresolved_disagreements"] = [
                {"question_id": "Q001", "agent_positions": {"codex": "Strongly supports H1"}}
            ]
            with self.assertRaises(StateInvariantError):
                validate_state_invariants(bad_inv04_dis, ledgers=ledgers)

            # INV-05: Monotonic Cycle 1 Freeze
            prev_closed = copy.deepcopy(state)
            prev_closed["frozen_proposals"] = {
                "cycle_1_closed": True,
                "proposals": {"claude": {"status": "FROZEN", "sha256": "a" * 64}},
            }
            reopened = copy.deepcopy(prev_closed)
            reopened["frozen_proposals"]["cycle_1_closed"] = False
            with self.assertRaises(StateInvariantError):
                validate_state_invariants(reopened, ledgers=ledgers, previous_state=prev_closed)

            mutated_hash = copy.deepcopy(prev_closed)
            mutated_hash["frozen_proposals"]["proposals"]["claude"]["sha256"] = "b" * 64
            with self.assertRaises(StateInvariantError):
                validate_state_invariants(mutated_hash, ledgers=ledgers, previous_state=prev_closed)

            # INV-06: Monotonic Holdout Spend
            prev_spent = copy.deepcopy(state)
            prev_spent["reserved_validation_data"]["status"] = HoldoutStatus.SPENT.value
            unspent = copy.deepcopy(prev_spent)
            unspent["reserved_validation_data"]["status"] = HoldoutStatus.LOCKED.value
            with self.assertRaises(StateInvariantError):
                validate_state_invariants(unspent, ledgers=ledgers, previous_state=prev_spent)

            # INV-07: Confirmation Provenance
            bad_inv07 = copy.deepcopy(state)
            bad_inv07["candidate_questions"] = [
                {"question_id": "Q001", "confirmation_status": "CONFIRMED_WITHIN_SCOPE"}
            ]
            with self.assertRaises(StateInvariantError):
                validate_state_invariants(bad_inv07, ledgers=ledgers)

            ledgers.append_evidence(
                claim_id="C001",
                question_id="Q001",
                statement="Holdout replication passed",
                data_status="Direct observation",
                evidence_source="OBSERVED",
                test_status="REPRODUCED",
                confirmation_record={
                    "permitted": True,
                    "label": "CONFIRMED_WITHIN_SCOPE",
                    "question_id": "Q001",
                    "partition": "holdout",
                },
            )
            store.sync_from_ledgers(bad_inv07)
            validate_state_invariants(bad_inv07, ledgers=ledgers)

            # INV-08: Idea Conservation After Phase 3
            ledgers.append_provenance(
                source_id="claude:C02",
                agent="claude",
                mapped_question_ids=["Q999_DROPPED"],
                disposition="MAPPED",
            )
            with self.assertRaises(StateInvariantError):
                validate_state_invariants(state, ledgers=ledgers)
            state["candidate_questions"] = [{"question_id": "Q999_DROPPED", "estimand_version": 1}]
            validate_state_invariants(state, ledgers=ledgers)

            # INV-09: Estimand Version Binding
            bad_inv09 = copy.deepcopy(state)
            bad_inv09["candidate_questions"] = [
                {
                    "question_id": "Q999_DROPPED",
                    "estimand_version": 2,
                    "pilot_screening_status": "SURVIVED_PILOT_SCREENING",
                    "pilot_estimand_version": 1,
                }
            ]
            with self.assertRaises(StateInvariantError):
                validate_state_invariants(bad_inv09, ledgers=ledgers)

            # INV-10: Disjoint Task Buckets & No Silent DAG Deadlock
            bad_inv10_overlap = copy.deepcopy(state)
            bad_inv10_overlap["completed_tasks"] = ["TASK_DUP"]
            bad_inv10_overlap["pending_tasks"] = ["TASK_DUP"]
            with self.assertRaises(StateInvariantError):
                validate_state_invariants(bad_inv10_overlap, ledgers=ledgers)

            bad_inv10_deadlock = copy.deepcopy(state)
            bad_inv10_deadlock["project_status"] = ProjectStatus.FALSIFICATION.value
            bad_inv10_deadlock["blocked_tasks"] = [
                {"task_id": "T_STUCK", "reason": "BLOCKED_BY_FAILURE", "failed_dep_id": "T_UP"}
            ]
            bad_inv10_deadlock["pending_tasks"] = []
            bad_inv10_deadlock["running_tasks"] = []
            with self.assertRaises(StateInvariantError):
                validate_state_invariants(bad_inv10_deadlock, ledgers=ledgers)


class TestGate03NeverRolledBackAppendOnlyLedgers(unittest.TestCase):
    """Release Gate 3: Checkpoint rollback never erases looks, tests, or SPENT holdout."""

    def test_checkpoint_recovery_preserves_looks_tests_and_spent_holdout(self) -> None:
        with tempfile.TemporaryDirectory(prefix="eco_ledger_") as tmp:
            ws = Path(tmp) / "_RESEARCH_DISCOVERY"
            ledgers = LedgerStore(ws)
            store = StateStore(ws, ledgers=ledgers)
            state = store.initialize(project_name="v01", mode="Standard")

            # Lock holdout and create early checkpoint at revision ~2 before opening holdout
            ledgers.append_holdout_event(
                action="LOCK_HOLDOUT",
                status=HoldoutStatus.LOCKED.value,
                unit_column="plot_id",
                discovery_manifest_sha256="disc123",
                holdout_units_sha256="hold123",
            )
            state["running_tasks"] = ["TASK_INTERRUPTED_01"]
            ckpt = store.create_checkpoint(state, label="pre_pilot")

            # Later at higher revisions: log 3 looks, 2 pilot variants, and OPEN + SPEND holdout
            ledgers.append_look(kind="pilot_run", variables=["gpp", "ta"], question_ids=["Q001"])
            ledgers.append_look(kind="pilot_variant", variables=["gpp", "vpd"], question_ids=["Q001"])
            ledgers.append_look(kind="holdout_confirm", partition="holdout", variables=["gpp"], question_ids=["Q001"])
            ledgers.append_test(
                test_id="TEST_001",
                question_id="Q001",
                status="COMPLETED",
                outcome_label="SURVIVED_PILOT_SCREENING",
            )
            ledgers.append_test(
                test_id="TEST_001_V2",
                question_id="Q001",
                parent_test_id="TEST_001",
                status="COMPLETED",
                outcome_label="NULL_RESULT",
            )
            ledgers.append_holdout_event(
                action="OPEN_HOLDOUT",
                status=HoldoutStatus.OPENED.value,
                question_ids=["Q001"],
                script_sha256="sha_script_1",
                decision_id="DEC_F_01",
            )
            ledgers.append_holdout_event(
                action="COMPLETE_HOLDOUT",
                status=HoldoutStatus.SPENT.value,
                question_ids=["Q001"],
                script_sha256="sha_script_1",
                distinct_visible_results=1,
            )
            state["running_tasks"] = []
            store.save(state)

            # Attempt to roll back to pre_pilot checkpoint!
            restored = store.recover_from_crash_or_checkpoint(
                checkpoint_id=ckpt["checkpoint_id"],
                new_coordinator="claude-opus-5-6",
            )
            self.assertEqual(restored["epistemic_ledger_summary"]["total_looks"], 3)
            self.assertEqual(len(restored["pilot_experiments"]), 2)
            self.assertEqual(restored["reserved_validation_data"]["status"], HoldoutStatus.SPENT.value)
            self.assertEqual(restored["reserved_validation_data"]["openings_count"], 1)
            # Interrupted running task from checkpoint was safely requeued into pending_tasks
            self.assertEqual(restored["running_tasks"], [])
            self.assertIn("TASK_INTERRUPTED_01", restored["pending_tasks"])

            # Attempting to open a SPENT holdout again must raise HoldoutViolationError
            with self.assertRaises(HoldoutViolationError):
                ledgers.append_holdout_event(
                    action="OPEN_HOLDOUT",
                    status=HoldoutStatus.OPENED.value,
                    question_ids=["Q001"],
                )


class TestGate04EmpiricalAdapterContractsP1ToP9(unittest.TestCase):
    """Release Gate 4: Empirical CLI contracts P1-P9, transport-only errors, & paths, quota=0 calls."""

    def test_agy_claude_codex_argv_json_fisheries_quota_prose_and_env_scrubbing(self) -> None:
        with tempfile.TemporaryDirectory(prefix="eco_adapt_") as tmp:
            # Put data & workspace inside a path with '&', spaces, and Chinese chars: R&D_样地 1
            torture_root = Path(tmp) / "R&D_样地 1"
            data_dir = torture_root / "raw_data"
            ws_dir = torture_root / "_RESEARCH_DISCOVERY"
            data_dir.mkdir(parents=True, exist_ok=True)
            ws_dir.mkdir(parents=True, exist_ok=True)

            stub_py = _write_fake_cli_stub(Path(tmp) / "fake_cli.py")
            log_json = Path(tmp) / "cli_invocations.json"
            stub_cmd = [sys.executable, "-B", str(stub_py)]

            cfg: dict[str, Any] = {
                "allow_providers": "gemini,claude,codex",
                "providers": {
                    "gemini": {
                        "transport": "agy",
                        "model": "gemini-3.1-pro",
                        "custom_command": stub_cmd,
                        "retry_backoff_s": 0.01,
                    },
                    "claude": {
                        "model": "opus",
                        "custom_command": stub_cmd,
                        "max_budget_usd": 0.5,
                        "retry_backoff_s": 0.01,
                    },
                    "codex": {
                        "quota_exhausted": True,
                        "custom_command": stub_cmd,
                    },
                },
            }
            reg = AdapterRegistry(cfg, workspace_root=ws_dir)
            probe = reg.probe_all()
            self.assertEqual(probe["gemini"]["availability"], Availability.AVAILABLE.value)
            self.assertEqual(probe["claude"]["availability"], Availability.AVAILABLE.value)
            self.assertEqual(probe["codex"]["availability"], Availability.QUOTA_EXHAUSTED.value)
            self.assertEqual(reg.get_voice_count(), 2)

            # 1. Codex quota_exhausted -> 0 subprocess calls and output_text is None
            codex_task = AgentTask(
                task_id="P2_CODEX",
                agent_name="codex",
                role="INDEPENDENT_DISCOVERER",
                phase=PhaseId.PHASE_2_INDEPENDENT_DISCOVERY.value,
                packet_text=" Blind packet line 1\n",
                packet_sha256=sha256_text(" Blind packet line 1\n"),
                staging_dir=ws_dir / "unsafe_inside_ws",
            )
            res_codex = reg.run_task("codex", codex_task)
            self.assertEqual(res_codex.status, Availability.QUOTA_EXHAUSTED.value)
            self.assertIsNone(res_codex.output_text)
            self.assertEqual(reg.codex.subprocess_call_count, 0)

            # 2. ClaudeAdapter: P5/P8b JSON, --tools "" at tail, API key stripping, fisheries "catch quota"/"rate limit" prose
            saved_env = {k: os.environ.get(k) for k in ("ANTHROPIC_API_KEY", "FAKE_CLI_MODE", "FAKE_CLI_LOG_JSON")}
            try:
                os.environ["ANTHROPIC_API_KEY"] = "sk" + "-ant-synthetic-should-be-stripped"
                os.environ["FAKE_CLI_MODE"] = "claude_ok"
                os.environ["FAKE_CLI_LOG_JSON"] = str(log_json)

                claude_task = AgentTask(
                    task_id="P2_CLAUDE",
                    agent_name="claude",
                    role="INDEPENDENT_DISCOVERER",
                    phase=PhaseId.PHASE_2_INDEPENDENT_DISCOVERY.value,
                    packet_text="PHASE2_PACKET_HEADER\nAnalyze fisheries catch quota & metabolic rate limit.",
                    packet_sha256=sha256_text("claude_pkt"),
                    staging_dir=ws_dir / "inside_torture_path",
                )
                res_claude = reg.run_task("claude", claude_task)
                self.assertTrue(res_claude.succeeded, res_claude.error_detail)
                assert res_claude.output_text is not None
                self.assertIn("catch quota", res_claude.output_text)
                self.assertIn("rate limit", res_claude.output_text)
                self.assertEqual(res_claude.reported_model, "claude-opus-5-6")
                self.assertAlmostEqual(res_claude.cost_usd, 0.0025)
                self.assertEqual(res_claude.file_reach, "NONE")
                # Circuit breaker MUST NOT open on scientific prose mentioning "catch quota" / "rate limit"!
                self.assertNotIn("claude", reg._circuit_breakers)

                assert reg.claude.last_argv is not None
                self.assertEqual(reg.claude.last_argv[-2:], ["--tools", ""])
                self.assertIn("--restricted", reg.claude.last_argv)

                # 3. GeminiAdapter (agy): P1-P4/P8a flags before -p, no --mode plan, print-timeout "<N>s", external staging
                os.environ["FAKE_CLI_MODE"] = "agy_ok"
                gem_task = AgentTask(
                    task_id="P2_GEMINI",
                    agent_name="gemini",
                    role="INDEPENDENT_DISCOVERER",
                    phase=PhaseId.PHASE_2_INDEPENDENT_DISCOVERY.value,
                    packet_text="PACKET_TOKEN_991\nDetails...",
                    packet_sha256=sha256_text("gem_pkt"),
                    staging_dir=ws_dir / "inside_torture_path",
                    timeout_s=45,
                )
                res_gem = reg.run_task("gemini", gem_task)
                self.assertTrue(res_gem.succeeded, res_gem.error_detail)
                assert res_gem.output_text is not None
                self.assertIn("AGY_READ_OK:PACKET_TOKEN_991", res_gem.output_text)
                self.assertEqual(res_gem.family, "gemini")

                assert reg.gemini.last_argv is not None
                g_argv = reg.gemini.last_argv
                self.assertNotIn("--mode", g_argv)
                self.assertNotIn("plan", g_argv)
                p_idx = g_argv.index("-p")
                # Every flag (--sandbox, --disable-slash-commands, --no-server, --print-timeout, --add-dir) precedes -p
                for flag in ("--sandbox", "--disable-slash-commands", "--no-server", "--print-timeout", "--add-dir"):
                    self.assertLess(g_argv.index(flag), p_idx)
                self.assertEqual(g_argv[g_argv.index("--print-timeout") + 1], "45s")
                self.assertEqual(g_argv[p_idx + 1], AGY_PACKET_INSTRUCTION)

                # Verify external eco_task_* staging cwd had no '&' or '样地' and stripped ANTHROPIC_API_KEY
                inv_logs = json.loads(log_json.read_text(encoding="utf-8"))
                self.assertEqual(len(inv_logs), 2)
                for entry in inv_logs:
                    self.assertEqual(entry["env_keys_present"], [])
                    self.assertNotIn("&", entry["cwd"])
                    self.assertNotIn("样地", entry["cwd"])
                    self.assertTrue(entry["packet_exists"])

                # 4. agy exit=3 DEADLINE_EXCEEDED -> TIMEOUT
                os.environ["FAKE_CLI_MODE"] = "agy_timeout_rc3"
                res_to = reg.run_task("gemini", gem_task)
                self.assertEqual(res_to.status, Availability.TIMEOUT.value)
                self.assertIsNone(res_to.output_text)

                # 5. Transient 429 retries once and succeeds on attempt 2
                counter_file = Path(tmp) / "retry_429.cnt"
                os.environ["FAKE_CLI_COUNTER_FILE"] = str(counter_file)
                os.environ["FAKE_CLI_MODE"] = "claude_429_then_ok"
                before_calls = reg.claude.subprocess_call_count
                res_retry = reg.run_task("claude", claude_task)
                self.assertTrue(res_retry.succeeded)
                self.assertEqual(res_retry.output_text, "RECOVERED_AFTER_TRANSIENT_429")
                self.assertEqual(reg.claude.subprocess_call_count - before_calls, 2)

                # 6. Stripped key diagnostic hint on AUTH_REQUIRED
                os.environ["FAKE_CLI_MODE"] = "claude_auth_err"
                res_auth = reg.run_task("claude", claude_task)
                self.assertEqual(res_auth.status, Availability.AUTH_REQUIRED.value)
                self.assertIn("--allow-env-api-key claude", res_auth.error_detail or "")

                # 7. Codex authentic CLI flags when quota is available
                os.environ["FAKE_CLI_MODE"] = "codex_ok"
                codex_live = CodexAdapter(
                    {
                        "allow_providers": "codex",
                        "providers": {"codex": {"quota_exhausted": False, "custom_command": stub_cmd}},
                    },
                    workspace_root=ws_dir,
                )
                res_cx_ok = codex_live.run_task(codex_task)
                self.assertTrue(res_cx_ok.succeeded, res_cx_ok.error_detail)
                self.assertIn("CODEX_PROPOSAL_OK", res_cx_ok.output_text or "")
                assert codex_live.last_argv is not None
                for req_flag in ("exec", "--sandbox", "read-only", "--ephemeral", "--ignore-user-config", "--ignore-rules", "-"):
                    self.assertIn(req_flag, codex_live.last_argv)
            finally:
                os.environ.pop("FAKE_CLI_COUNTER_FILE", None)
                for k, v in saved_env.items():
                    if v is None:
                        os.environ.pop(k, None)
                    else:
                        os.environ[k] = v

    def test_unverified_agy_model_host_bridge_single_agent_fallback_agora_and_p9_tree_kill(self) -> None:
        with tempfile.TemporaryDirectory(prefix="eco_hb_") as tmp:
            ws = Path(tmp) / "_RESEARCH_DISCOVERY"
            ws.mkdir(parents=True, exist_ok=True)
            stub_py = _write_fake_cli_stub(Path(tmp) / "fake_cli.py")
            stub_cmd = [sys.executable, "-B", str(stub_py)]

            # Unverified agy --model (missing/non-gemini) gets family='UNVERIFIED' and voice_count=0
            unv_reg = AdapterRegistry(
                {
                    "allow_providers": "gemini,claude",
                    "providers": {
                        "gemini": {"transport": "agy", "model": "unknown-custom", "custom_command": stub_cmd},
                        "claude": {"model": "opus", "custom_command": stub_cmd},
                    },
                },
                workspace_root=ws,
            )
            p_unv = unv_reg.probe_all()
            self.assertEqual(p_unv["gemini"]["verified_family"], "UNVERIFIED")
            self.assertEqual(p_unv["gemini"]["voice_count"], 0)
            self.assertEqual(unv_reg.get_voice_count(), 1)  # Only Claude counts as verified voice!

            # SingleAgentFallback counts strictly as 1 voice
            only_claude_reg = AdapterRegistry(
                {
                    "allow_providers": "claude",
                    "providers": {"claude": {"model": "opus", "custom_command": stub_cmd}},
                },
                workspace_root=ws,
            )
            only_claude_reg.probe_all()
            self.assertEqual(only_claude_reg.get_voice_count(), 1)
            fb = only_claude_reg.get_single_agent_fallback()
            self.assertIsNotNone(fb)
            assert fb is not None
            self.assertEqual(fb.voice_count, 1)

            # Host bridge: freeze_order=1 first, emits AWAITING_HOST, then completes after submit_host_response
            hb_reg = AdapterRegistry(
                {
                    "allow_providers": "gemini,claude",
                    "providers": {
                        "gemini": {"transport": "host_bridge", "model": "gemini-3.1-pro"},
                        "claude": {"model": "opus", "custom_command": stub_cmd},
                    },
                },
                workspace_root=ws,
            )
            hb_reg.probe_all()
            self.assertEqual(hb_reg.get_active_discovery_agents()[0], "gemini")
            hb_task = AgentTask(
                task_id="HB_PHASE2_GEMINI",
                agent_name="gemini",
                role="INDEPENDENT_DISCOVERER",
                phase=PhaseId.PHASE_2_INDEPENDENT_DISCOVERY.value,
                packet_text="Host bridge blind Phase 2 packet",
                packet_sha256=sha256_text("hb_pkt"),
                staging_dir=ws,
            )
            hb_wait = hb_reg.run_task("gemini", hb_task)
            self.assertEqual(hb_wait.status, TaskStatus.AWAITING_HOST.value)
            self.assertIsNone(hb_wait.output_text)
            self.assertEqual(len(hb_reg.list_pending_host_packets()), 1)

            hb_reg.submit_host_response(
                task_id="HB_PHASE2_GEMINI",
                output_text="## Host Frozen Proposal\n1. KEEP check...",
                reported_model="gemini-3.1-pro",
            )
            self.assertEqual(len(hb_reg.list_pending_host_packets()), 0)
            hb_done = hb_reg.run_task("gemini", hb_task)
            self.assertTrue(hb_done.succeeded)
            self.assertIn("Host Frozen Proposal", hb_done.output_text or "")

            # AgoraAdapter: 0 slots at capacity (never max(1, ...)) + metadata-only outbox notice
            agora = AgoraAdapter(
                {"agora": {"enabled": True, "per_account_limit": 6, "total_limit": 12}},
                workspace_root=ws,
            )
            self.assertEqual(agora.compute_available_slots(acct_load=6, total_load=6), 0)
            self.assertEqual(agora.compute_available_slots(acct_load=2, total_load=12), 0)
            self.assertEqual(agora.compute_available_slots(acct_load=2, total_load=5), 4)
            notice_file = agora.emit_metadata_notice(
                project_id="prj_20261224_abcd1234",
                phase=PhaseId.PHASE_7_FALSIFICATION.value,
                event_kind="DECISION_REQUIRED",
                decision_id="DEC_01",
            )
            self.assertIsNotNone(notice_file)
            assert notice_file is not None
            notice_obj = json.loads(notice_file.read_text(encoding="utf-8"))
            self.assertEqual(
                set(notice_obj.keys()),
                {"project_id", "phase", "event_kind", "decision_id", "created_utc"},
            )

            # P9 process-tree timeout kill: child spawns sleeping grandchild, timeout kills both cleanly!
            gchild_pid_file = Path(tmp) / "grandchild.pid"
            tree_script = Path(tmp) / "spawn_tree.py"
            tree_script.write_text(
                "import subprocess, sys, time\n"
                "from pathlib import Path\n"
                "gp = subprocess.Popen([sys.executable, '-B', '-c', 'import time; time.sleep(30)'])\n"
                f"Path({str(gchild_pid_file)!r}).write_text(str(gp.pid), encoding='utf-8')\n"
                "time.sleep(30)\n",
                encoding="utf-8",
            )
            env_clean, _ = build_scrubbed_child_env("claude")
            rc, _, _, timed_out, _ = run_process_with_tree_kill(
                [sys.executable, "-B", str(tree_script)],
                cwd=Path(tmp),
                env=env_clean,
                timeout_s=2,
            )
            self.assertTrue(timed_out)
            self.assertTrue(gchild_pid_file.is_file(), "Grandchild PID file must be written before timeout kill")
            gpid = int(gchild_pid_file.read_text(encoding="utf-8").strip())
            time.sleep(0.2)
            if os.name == "nt":
                chk = subprocess.run(
                    ["tasklist", "/FI", f"PID eq {gpid}", "/NH"],
                    capture_output=True,
                    text=True,
                    check=False,
                )
                self.assertNotIn(str(gpid), chk.stdout)
            else:
                with self.assertRaises(ProcessLookupError):
                    os.kill(gpid, 0)


class TestGate05KernelLockControlInboxAndExcelCsvResilience(unittest.TestCase):
    """Release Gate 5: Non-inheritable OS CoordinatorLock, _internal/control/, and VIEW_SYNC_PENDING."""

    def test_os_kernel_lock_blocks_second_process_and_control_inbox_works_out_of_band(self) -> None:
        with tempfile.TemporaryDirectory(prefix="eco_lock_") as tmp:
            ws = Path(tmp) / "_RESEARCH_DISCOVERY"
            ledgers = LedgerStore(ws)
            store = StateStore(ws, ledgers=ledgers)
            store.initialize(project_name="v01")

            with CoordinatorLock(ws) as lock:
                self.assertTrue(lock.owner_path.is_file())
                # Spawn a separate child process trying to acquire CoordinatorLock -> MUST fail!
                probe_code = (
                    f"import sys; sys.path.insert(0, {str(SCRIPTS_DIR)!r}); "
                    "from pathlib import Path; "
                    "from discovery_orchestrator import CoordinatorLock, LockAcquisitionError\n"
                    "try:\n"
                    f"    CoordinatorLock(Path({str(ws)!r})).acquire()\n"
                    "    sys.exit(0)\n"
                    "except LockAcquisitionError:\n"
                    "    sys.exit(42)\n"
                )
                child = subprocess.run(
                    [sys.executable, "-B", "-c", probe_code],
                    capture_output=True,
                    text=True,
                    check=False,
                )
                self.assertEqual(child.returncode, 42, f"Expected LockAcquisitionError (42); got {child.returncode}: {child.stderr}")

                # While lock is held: lock-free state read + out-of-band pause/decide control dropbox succeed
                loaded = store.load()
                self.assertEqual(loaded["project_name"], "v01")
                submit_control_request(ws, "pause", {"reason": "PI lunch break"})
                submit_control_request(ws, "decide", {"decision_id": "DEC_01", "choice": "Option 2"})
                msgs = poll_control_requests(ws, consume=True)
                self.assertEqual([m["command_kind"] for m in msgs], ["pause", "decide"])
                self.assertEqual(poll_control_requests(ws, consume=True), [])

            # After context exit, lock is released and owner file removed
            self.assertFalse((ws / "_internal" / "coordinator.owner.json").exists())
            with CoordinatorLock(ws):
                pass

    def test_excel_locked_csv_view_logs_view_sync_pending_without_crashing(self) -> None:
        with tempfile.TemporaryDirectory(prefix="eco_csvlock_") as tmp:
            ws = Path(tmp) / "_RESEARCH_DISCOVERY"
            store = StateStore(ws)
            state = store.initialize(project_name="v01")
            rel_csv = "04_SCIENTIFIC_DISCUSSION/CANDIDATE_QUESTION_MATRIX.csv"
            rows = [{"question_id": "Q001", "verdict": "HOLD"}]

            orig_replace = os.replace

            def _locked_csv_replace(src: Any, dst: Any) -> None:
                if str(dst).endswith(".csv"):
                    raise PermissionError("Simulated Excel exclusive lock on CSV view")
                orig_replace(src, dst)

            with mock.patch("os.replace", side_effect=_locked_csv_replace):
                ok = store.write_csv_view(rel_csv, ["question_id", "verdict"], rows, state=state)
                self.assertFalse(ok)
                self.assertIn(rel_csv, state["execution_disclosure"]["view_sync_pending"])
                # Authoritative RESEARCH_STATE.json commit still succeeds!
                store.save(state)

            # Once Excel closes the CSV, saving state automatically flushes pending CSV views!
            store.save(state)
            self.assertEqual(state["execution_disclosure"]["view_sync_pending"], [])
            self.assertTrue((ws / rel_csv).is_file())
            self.assertIn("Q001", (ws / rel_csv).read_text(encoding="utf-8"))


class TestGate06HoldoutFirstSplitStructureOnlyAndRawIntegrity(unittest.TestCase):
    """Release Gate 6: --structure-only profiler, linked-table holdout split BEFORE profiling, & D23."""

    def test_structure_only_profiler_linked_holdout_split_and_raw_fingerprints(self) -> None:
        with tempfile.TemporaryDirectory(prefix="eco_p1_") as tmp:
            data_dir = Path(tmp) / "alpine_project"
            data_dir.mkdir(parents=True, exist_ok=True)

            # Default workspace resolves outside data_dir to prevent sibling collisions (D05)
            default_ws = resolve_default_workspace(data_dir)
            self.assertEqual(default_ws.parent.name, "alpine_project__discovery")
            self.assertNotIn(data_dir, default_ws.parents)

            # Write 2 linked tables sharing plot_id across 12 plots (P01..P12)
            plots_csv = data_dir / "plots.csv"
            flux_csv = data_dir / "MOD17_ERA5_fluxes.csv"
            with plots_csv.open("w", encoding="utf-8", newline="") as f1:
                w1 = csv.writer(f1)
                w1.writerow(["plot_id", "elevation_m", "block_id"])
                for idx in range(1, 13):
                    w1.writerow([f"P{idx:02d}", 3200 + idx * 15, f"B{(idx - 1) // 3 + 1}"])

            with flux_csv.open("w", encoding="utf-8", newline="") as f2:
                w2 = csv.writer(f2)
                w2.writerow(["plot_id", "conc_g_kg", "bd_g_cm3", "stock_mg_ha"])
                for idx in range(1, 13):
                    for day in (1, 2):
                        c = 10.0 + idx * 1.5 + day * 0.2
                        b = 1.1
                        # Inject an extreme holdout-only sentinel value on every plot; discovery profiling must never see holdout plots!
                        w2.writerow([f"P{idx:02d}", f"{c:.2f}", f"{b:.2f}", f"{2.0 * c * b:.2f}"])

            wm = WorkspaceManager(data_dir)
            wm.ensure_base()
            base_fp = wm.fingerprint_raw_assets()
            self.assertEqual(base_fp["file_count"], 2)

            # Step 1: --structure-only scan suppresses numeric_summary & candidate_structures
            struct_prof = ptd.profile_table(flux_csv, structure_only=True)
            self.assertTrue(struct_prof["structure_only"])
            self.assertEqual(struct_prof["candidate_structures"], [])
            for col in struct_prof["columns"]:
                self.assertNotIn("numeric_summary", col)

            cli_struct = subprocess.run(
                [sys.executable, "-B", str(SCRIPTS_DIR / "profile_tabular_data.py"), str(flux_csv), "--structure-only"],
                capture_output=True,
                text=True,
                encoding="utf-8",
                check=False,
            )
            self.assertEqual(cli_struct.returncode, 0, cli_struct.stderr)
            self.assertTrue(json.loads(cli_struct.stdout)["structure_only"])

            # Step 2: Linked-table holdout split BEFORE discovery outcome profiling
            split_meta = wm.plan_and_materialize_holdout_split(
                tabular_relpaths=["plots.csv", "MOD17_ERA5_fluxes.csv"],
                unit_column="plot_id",
                holdout_fraction=0.25,
                seed=20261224,
            )
            self.assertEqual(split_meta["status"], HoldoutStatus.LOCKED.value)
            self.assertEqual(split_meta["total_units"], 12)
            self.assertEqual(split_meta["holdout_unit_count"], 3)
            self.assertEqual(split_meta["discovery_unit_count"], 9)

            sealed = json.loads(
                (wm.workspace_root / "_internal" / "partitions" / "holdout_sealed.json").read_text(encoding="utf-8")
            )
            holdout_set = set(sealed["holdout_units"])
            self.assertEqual(len(holdout_set), 3)
            self.assertTrue(holdout_set.isdisjoint(set(split_meta["discovery_units"])))

            # Verify discovery-only pilot staging excludes 100% of holdout unit rows across BOTH tables
            pilot_stage = Path(tmp) / "pilot_stage"
            staged_rels = wm.stage_discovery_only_files(pilot_stage)
            self.assertEqual(sorted(staged_rels), ["MOD17_ERA5_fluxes.csv", "plots.csv"])
            for rel in staged_rels:
                with (pilot_stage / rel).open("r", encoding="utf-8", newline="") as fh:
                    staged_units = {row["plot_id"] for row in csv.DictReader(fh)}
                self.assertTrue(holdout_set.isdisjoint(staged_units))
                self.assertEqual(staged_units, set(split_meta["discovery_units"]))

            # Step 3: Tiered raw-data integrity check (mtime touch passes; content change detected)
            os.utime(plots_csv, None)
            ok_touch, changed_touch = wm.verify_raw_assets_untouched(base_fp)
            self.assertTrue(ok_touch, changed_touch)

            plots_csv.write_text(plots_csv.read_text(encoding="utf-8") + "P99,4000,B9\n", encoding="utf-8")
            ok_mod, changed_mod = wm.verify_raw_assets_untouched(base_fp)
            self.assertFalse(ok_mod)
            self.assertEqual(changed_mod, ["plots.csv"])


class TestGate07And10PerQuestionDagAndMemory9Tables(unittest.TestCase):
    """Release Gates 7, 9, 10: Per-question non-blocking DAG, budget reserve, and 9-table Memory."""

    def test_per_question_non_blocking_dag_failure_propagation_and_falsification_reserve(self) -> None:
        with tempfile.TemporaryDirectory(prefix="eco_dag_") as tmp:
            ws = Path(tmp) / "_RESEARCH_DISCOVERY"
            store = StateStore(ws)
            state = store.initialize(project_name="v01", mode="Quick")

            sched = DAGScheduler(
                [
                    DAGNode(task_id="PILOT_Q001", phase="PHASE_6_PILOT", task_type="pilot", question_id="Q001"),
                    DAGNode(
                        task_id="FALSIFY_Q001",
                        phase="PHASE_7_FALSIFICATION",
                        task_type="falsify",
                        question_id="Q001",
                        depends_on=["PILOT_Q001"],
                        is_falsification=True,
                    ),
                    DAGNode(
                        task_id="SYNTH_Q001",
                        phase="PHASE_8_SYNTHESIS",
                        task_type="synth",
                        question_id="Q001",
                        depends_on=["FALSIFY_Q001"],
                    ),
                    DAGNode(task_id="PILOT_Q002", phase="PHASE_6_PILOT", task_type="pilot", question_id="Q002"),
                    DAGNode(
                        task_id="FALSIFY_Q002",
                        phase="PHASE_7_FALSIFICATION",
                        task_type="falsify",
                        question_id="Q002",
                        depends_on=["PILOT_Q002"],
                        is_falsification=True,
                    ),
                    DAGNode(
                        task_id="SYNTH_Q002",
                        phase="PHASE_8_SYNTHESIS",
                        task_type="synth",
                        question_id="Q002",
                        depends_on=["FALSIFY_Q002"],
                    ),
                    DAGNode(task_id="PILOT_Q003", phase="PHASE_6_PILOT", task_type="pilot", question_id="Q003"),
                    DAGNode(
                        task_id="SYNTH_Q003",
                        phase="PHASE_8_SYNTHESIS",
                        task_type="synth",
                        question_id="Q003",
                        depends_on=["PILOT_Q003"],
                    ),
                ]
            )

            state["pending_pi_decisions"] = [
                {"decision_id": "DEC_A_Q1", "status": "PENDING", "category": "Decision A"}
            ]
            blocked, continuing = sched.block_branch_on_pi("DEC_A_Q1", ["PILOT_Q001"], state=state)
            self.assertEqual(blocked, ["PILOT_Q001", "FALSIFY_Q001", "SYNTH_Q001"])
            self.assertIn("PILOT_Q002", continuing)

            # Q003 fails -> propagates BLOCKED_BY_FAILURE to SYNTH_Q003 without touching Q002
            prop = sched.mark_failed("PILOT_Q003", "Missing covariate column", state=state)
            self.assertEqual(prop, ["SYNTH_Q003"])

            # Q002 is completely unblocked and advances all the way through Phase 7 & Phase 8 verdict!
            ready1 = [n.task_id for n in sched.refresh_ready(state=state)]
            self.assertEqual(ready1, ["PILOT_Q002"])
            self.assertIsNone(sched.compute_project_wait_state())

            sched.mark_completed("PILOT_Q002", state=state)
            ready2 = [n.task_id for n in sched.refresh_ready(state=state)]
            self.assertEqual(ready2, ["FALSIFY_Q002"])
            sched.mark_completed("FALSIFY_Q002", state=state)
            ready3 = [n.task_id for n in sched.refresh_ready(state=state)]
            self.assertEqual(ready3, ["SYNTH_Q002"])
            sched.mark_completed("SYNTH_Q002", state=state)
            sched.refresh_ready(state=state)

            # Only AFTER Q002 completes does project enter WAITING_FOR_PI!
            self.assertEqual(sched.compute_project_wait_state(), "WAITING_FOR_PI")
            state["project_status"] = ProjectStatus.WAITING_FOR_PI.value
            validate_state_invariants(state, ledgers=store.ledgers)

            # Resolving DEC_A_Q1 unblocks PILOT_Q001
            state["pending_pi_decisions"][0]["status"] = "SETTLED"
            ready_after = [n.task_id for n in sched.resolve_pi_decision("DEC_A_Q1", state=state)]
            self.assertEqual(ready_after, ["PILOT_Q001"])

            # Falsification budget reserve & 80% exploration freeze (Quick: max=10, reserve=2)
            limits = BudgetLimits.for_mode("Quick")
            exp_node = DAGNode(
                task_id="EXP_LATE",
                phase="PHASE_5_DISCUSSION",
                task_type="debate",
                is_new_exploration=True,
                is_falsification=False,
            )
            fals_node = DAGNode(
                task_id="FALS_LATE",
                phase="PHASE_7_FALSIFICATION",
                task_type="falsify",
                is_falsification=True,
            )
            # At 8/10 calls used (80%), non-falsification tasks are blocked by reserve, while Phase 7 falsification runs!
            usage_80 = {"agent_calls_used": 8, "falsification_calls_used": 0, "wall_clock_s": 10.0}
            self.assertEqual(sched.can_dispatch_task(exp_node, usage_80, limits), (False, "EXPLORATION_FROZEN_AT_80_PCT"))
            non_exp_node = DAGNode(task_id="DEB_R2", phase="PHASE_5_DISCUSSION", task_type="debate")
            self.assertEqual(
                sched.can_dispatch_task(non_exp_node, usage_80, limits),
                (False, "RESERVED_FOR_PHASE_7_FALSIFICATION"),
            )
            self.assertEqual(sched.can_dispatch_task(fals_node, usage_80, limits), (True, "OK"))

            # Cache keys distinguish agents/roles/replication_ids and compute_effective_concurrency honors 0
            k1 = make_cache_key(task_type="p7", packet_sha256="abc", agent="claude", model="opus", role="falsifier")
            k2 = make_cache_key(
                task_type="p7",
                packet_sha256="abc",
                agent="claude",
                model="opus",
                role="falsifier",
                replication_id="rep2",
            )
            self.assertNotEqual(k1, k2)
            self.assertEqual(compute_effective_concurrency(limits, agora_acct_load=6, per_account_limit=6), 0)

    def test_memory_9_tables_ta_unit_guard_dataset_reuse_deanchoring_and_purge(self) -> None:
        with tempfile.TemporaryDirectory(prefix="eco_mem_") as tmp:
            data_dir = Path(tmp) / "raw_study"
            data_dir.mkdir(parents=True, exist_ok=True)
            mem_dir = Path(tmp) / "_LONG_TERM_MEMORY"

            # Reject memory inside raw data_dir
            with self.assertRaises(OrchestrationError):
                LongTermMemory(data_dir / "_mem", data_dir=data_dir, enabled=True)

            # Disabled by default until enabled
            mem = LongTermMemory(mem_dir, data_dir=data_dir)
            self.assertFalse(mem.is_enabled())
            mem.enable()
            self.assertTrue(mem.is_enabled())
            for tbl in MEMORY_TABLES_9:
                self.assertTrue((mem_dir / f"{tbl}.jsonl").is_file())
                self.assertTrue((mem_dir / f"{tbl}.csv").is_file())

            # Unit guard: 'Ta' in '°C' -> air_temperature (NEVER total_alkalinity); unitless 'Ta' -> AMBIGUOUS
            ta_temp = normalize_variable_with_unit("Ta", "°C")
            self.assertEqual(ta_temp["resolved_concept"], "air_temperature")
            ta_alk = normalize_variable_with_unit("Ta", "mmol kg-1")
            self.assertEqual(ta_alk["resolved_concept"], "total_alkalinity")
            ta_bare = normalize_variable_with_unit("Ta", None)
            self.assertIsNone(ta_bare["resolved_concept"])
            self.assertEqual(ta_bare["status"], "AMBIGUOUS_UNIT_REQUIRED")

            # Seed prior asset, held marine alkalinity question, terrestrial growth question, trap, and portfolio link
            mem.append_record(
                "research_assets",
                {
                    "project_id": "prj_old_01",
                    "biome": "temperate_forest",
                    "independent_unit_type": "plot",
                    "n_units": 12,
                    "row_count": 120,
                    "unit_ids": [f"P{i:02d}" for i in range(1, 13)],
                    "resolved_concepts": ["individual_growth", "species_abundance", "air_temperature"],
                    "temporal_span": "2018-2023",
                    "manifest_sha256": "sha_old_dataset_001",
                    "looks_taken": 4,
                },
            )
            alk_q = mem.append_record(
                "scientific_questions",
                {
                    "project_id": "prj_marine_01",
                    "status": "HOLD",
                    "statement": "Does coastal upwelling carbonate buffering shift calcification threshold?",
                    "requires": {
                        "constructs": [{"concept": "total_alkalinity", "unit": "mmol kg-1"}],
                        "independent_unit_type": "site",
                        "min_independent_units": 6,
                    },
                },
            )
            forest_q = mem.append_record(
                "scientific_questions",
                {
                    "project_id": "prj_forest_00",
                    "status": "HOLD",
                    "statement": "Separating individual tree growth plasticity from demographic abundance turnover",
                    "requires": {
                        "constructs": ["individual_growth", "species_abundance"],
                        "design": ["repeated_individuals"],
                        "independent_unit_type": "plot",
                        "min_independent_units": 8,
                        "temporal": {"min_periods": 2},
                    },
                },
            )
            secret_q = mem.append_record(
                "scientific_questions",
                {
                    "project_id": "prj_private_99",
                    "confidentiality": "PROJECT_ONLY",
                    "status": "HOLD",
                    "statement": "Strictly private project-only question",
                    "requires": {"constructs": ["air_temperature"]},
                },
            )
            mem.append_record(
                "rejected_hypotheses",
                {
                    "project_id": "prj_trap_01",
                    "hypothesis": "Relative guild share decline implies absolute guild mortality",
                    "rejection_cause": "COMPOSITIONAL_CLOSURE_ARTIFACT",
                    "structural_trap_signature": "percent_closure",
                    "scope_limits": {"taxon": "fungi", "biome": "grassland", "scale": "plot", "estimand": "relative_share"},
                },
            )
            with self.assertRaises(ValueError):
                mem.append_record("cross_project_connections", {"project_a": "p1", "project_b": "p2", "link_type": "InvalidLink"})
            mem.append_record(
                "cross_project_connections",
                {
                    "project_a": "prj_old_01",
                    "project_b": "prj_forest_00",
                    "link_type": "Shared Ecological Mechanism",
                    "shared_currency_or_seam": "Carbon allocation vs mortality",
                },
            )

            # Build new terrestrial dataset with 'Ta' in '°C', individual_growth, species_abundance, 10 plots, 3 periods
            ds_prof = mem.build_dataset_concept_profile(
                [
                    {"name": "Ta", "unit": "°C"},
                    {"name": "dbh_growth", "unit": "mm yr-1"},
                    {"name": "abundance_count", "unit": "ind m-2"},
                ],
                design_tags=["repeated_individuals"],
                independent_unit_type="plot",
                n_independent_units=10,
                temporal_periods=3,
                structural_signatures=["percent_closure"],
            )

            # Re-exported fuzzy dataset fingerprint (118 rows vs 120, 11/12 shared plot IDs, same span) -> NOT_INDEPENDENT!
            fuzzy_fp = {
                "manifest_sha256": "sha_reexported_different_bytes",
                "row_count": 118,
                "unit_ids": [f"P{i:02d}" for i in range(1, 12)],
                "resolved_concepts": ["individual_growth", "species_abundance", "air_temperature"],
                "temporal_span": "2018-2023",
            }
            ws = Path(tmp) / "_RESEARCH_DISCOVERY"
            scan = mem.startup_scan_for_pi(
                ds_prof,
                asset_fingerprint=fuzzy_fp,
                current_project_id="prj_new_02",
                workspace_root=ws,
            )
            self.assertEqual(scan["independence_check"]["status"], "NOT_INDEPENDENT")
            self.assertEqual(scan["independence_check"]["inherited_looks"], 4)

            matched_ids = {m["record_id"]: m["verdict"] for m in scan["question_matches"]}
            # Terrestrial 'Ta' (°C) MUST NOT match marine total_alkalinity question!
            self.assertNotIn(alk_q["record_id"], matched_ids)
            # PROJECT_ONLY record from another project MUST NOT leak!
            self.assertNotIn(secret_q["record_id"], matched_ids)
            # All-mandatory forest growth question matches completely!
            self.assertEqual(matched_ids.get(forest_q["record_id"]), "MEETS_LISTED_REQUIREMENTS")
            # Trap advisory is CHECK_STRUCTURAL_TRAP (not blanket dead end)
            self.assertEqual(scan["trap_advisories"][0]["advisory_kind"], "CHECK_STRUCTURAL_TRAP")

            # Missing 1 mandatory requirement (e.g. n_independent_units=4 < 8) downgrades to PARTIAL_MATCH
            ds_small = dict(ds_prof, n_independent_units=4)
            scan_small = mem.match_dataset_against_memory(ds_small, current_project_id="prj_new_02")
            small_map = {m["record_id"]: m["verdict"] for m in scan_small["question_matches"]}
            self.assertEqual(small_map.get(forest_q["record_id"]), "PARTIAL_MATCH")

            # Pre-freeze de-anchoring: cannot release before Cycle 1 freeze closes, and packet validator catches leaks
            self.assertTrue(mem.verify_pre_freeze_packet_clean("Neutral Phase 2 blind packet", [forest_q]))
            self.assertFalse(mem.verify_pre_freeze_packet_clean(f"Hint: see {forest_q['record_id']}", [forest_q]))
            with self.assertRaises(FreezeGateViolationError):
                mem.release_post_freeze_candidates({"cycle_1_closed": False}, scan)

            released = mem.release_post_freeze_candidates({"cycle_1_closed": True}, scan)
            self.assertEqual(len(released), 1)
            self.assertEqual(released[0]["source"], "MEMORY")
            self.assertEqual(released[0]["priority_boost"], 0)
            self.assertEqual(released[0]["inherited_looks"], 4)

            # Hard physical purge removes record from both .jsonl and .csv
            purge_res = mem.purge(forest_q["record_id"])
            self.assertEqual(purge_res["removed_count"], 1)
            self.assertNotIn(
                forest_q["record_id"],
                (mem_dir / "scientific_questions.jsonl").read_text(encoding="utf-8"),
            )
            self.assertNotIn(
                forest_q["record_id"],
                (mem_dir / "scientific_questions.csv").read_text(encoding="utf-8"),
            )

    def test_pi_governance_8_section_brief_1_to_3_q_cap_inv04_and_reply_provenance(self) -> None:
        with tempfile.TemporaryDirectory(prefix="eco_pigov_") as tmp:
            ws = Path(tmp) / "_RESEARCH_DISCOVERY"
            ledgers = LedgerStore(ws)
            store = StateStore(ws, ledgers=ledgers)
            state = store.initialize(project_name="v01", mode="Standard")
            state["current_phase"] = PhaseId.PHASE_6_PILOT.value
            state["project_status"] = ProjectStatus.PILOT_TESTING.value
            state["available_agents"] = {
                "gemini": {"availability": Availability.AVAILABLE.value, "transport": "agy", "verified_model": "gemini-3.1-pro", "outputs": 1},
                "claude": {"availability": Availability.AVAILABLE.value, "transport": "cli", "verified_model": "claude-opus-5-6", "outputs": 1},
                "codex": {"availability": Availability.QUOTA_EXHAUSTED.value, "transport": "cli", "outputs": 0},
            }
            state["candidate_questions"] = [
                {"question_id": "Q001", "origin": "POST-DATA", "estimand_version": 1, "verdict": "HOLD"},
                {
                    "question_id": "Q002",
                    "origin": "POST-DATA",
                    "estimand_version": 1,
                    "falsification_completed": True,
                    "falsified_estimand_version": 1,
                    "gates_g1_g4": {"G1": "PASS", "G2": "PASS", "G3": "PASS", "G4": "PASS"},
                    "verdict": "GO",
                },
            ]

            sched = DAGScheduler(
                [
                    DAGNode(task_id="PILOT_Q001", phase="PHASE_6_PILOT", task_type="pilot", question_id="Q001"),
                    DAGNode(task_id="FALSIFY_Q001", phase="PHASE_7_FALSIFICATION", task_type="falsify", question_id="Q001", depends_on=["PILOT_Q001"]),
                    DAGNode(task_id="PILOT_Q002", phase="PHASE_6_PILOT", task_type="pilot", question_id="Q002", status=TaskStatus.READY.value),
                ]
            )
            sched.refresh_ready(state=state)
            gov = PIGovernance(ws, state_store=store, ledgers=ledgers)

            # Enforce 1..3 question cap (0 questions and 4 questions both fail!)
            for invalid_qs in ([], ["Q1?", "Q2?", "Q3?", "Q4?"]):
                with self.assertRaises(PIDecisionValidationError):
                    gov.raise_decision(
                        state,
                        category=DecisionCategory.DECISION_A,
                        summary="Missing depth metadata",
                        questions_for_pi=invalid_qs,
                        options=[{"option_id": "Opt1", "label": "Confirm 30cm", "description": "Use 0-30cm"}],
                    )

            # Raise Decision A on Q001 while Q002 is still runnable -> immediate brief write, status stays PILOT_TESTING!
            rec, brief_md = gov.raise_decision(
                state,
                category=DecisionCategory.DECISION_A,
                summary="Soil core sampling depth across 2019 vs 2022 campaigns needs PI confirmation.",
                questions_for_pi=[
                    "Were 2019 and 2022 cores both sampled to 0-30 cm mineral soil depth?",
                    "Was surface litter removed prior to bulk-density coring in both years?",
                ],
                options=[
                    {"option_id": "Opt_SameDepth", "label": "Consistent 0-30cm", "description": "Proceed with stock comparison"},
                    {"option_id": "Opt_HOLD", "label": "HOLD Q001", "description": "Hold Q001 until field logs checked"},
                ],
                question_ids=["Q001"],
                blocked_root_tasks=["PILOT_Q001"],
                scheduler=sched,
                agent_opinions={
                    "gemini": "Depth shift could explain apparent stock jump.",
                    "claude": "Require exact mineral depth boundary before pilot.",
                    "codex": "Fabricated codex opinion that MUST be ignored because codex is QUOTA_EXHAUSTED!",
                },
            )
            self.assertTrue(gov.pending_brief_path.is_file())
            self.assertEqual(state["project_status"], ProjectStatus.PILOT_TESTING.value)
            for heading in REQUIRED_BRIEF_SECTIONS_8:
                self.assertIn(heading, brief_md)
            self.assertIn("PILOT_Q001, FALSIFY_Q001", brief_md)
            self.assertIn("PILOT_Q002", brief_md)
            # Codex fabricated opinion must NOT appear; real QUOTA_EXHAUSTED / 未参与 status appears instead!
            self.assertNotIn("Fabricated codex opinion", brief_md)
            self.assertIn("QUOTA_EXHAUSTED", brief_md)

            # Tampering Section 四 to attribute fake opinion to absent Codex raises PIDecisionValidationError
            tampered_md = brief_md.replace(
                "未参与（当前真实状态 `QUOTA_EXHAUSTED`，无模型输出记录，绝不代拟意见）",
                "Codex 认为该假设成立",
            )
            with self.assertRaises(PIDecisionValidationError):
                validate_pi_brief(tampered_md, available_agents=state["available_agents"])

            # Silence / empty reply rejected
            with self.assertRaises(PIDecisionValidationError):
                gov.record_decision_reply(state, decision_id=rec.decision_id, reply_text="   ")

            # Valid HOST_RELAYED reply recorded verbatim into decisions.jsonl and DECISION_HISTORY.md
            rep_out = gov.record_decision_reply(
                state,
                decision_id=rec.decision_id,
                reply_text="Confirmed from field notebook: both years cored 0-30 cm mineral soil after litter removal.",
                chosen_option="Opt_SameDepth",
                reply_source=ReplySource.HOST_RELAYED,
                scheduler=sched,
            )
            self.assertEqual(rep_out["remaining_pending_count"], 0)
            self.assertTrue(gov.history_path.is_file())
            hist_txt = gov.history_path.read_text(encoding="utf-8")
            self.assertIn("HOST_RELAYED", hist_txt)
            self.assertIn("Confirmed from field notebook", hist_txt)

            # Select Q002 for Phase 9 (Decision F) -> Q001 becomes NOT_SELECTED; Q002 keeps sticky POST-DATA origin!
            gov.select_questions_for_phase9(
                state,
                question_ids=["Q002"],
                reply_text="Approve Q002 for formal Phase 9 design.",
                reply_source=ReplySource.DIRECT_TERMINAL,
                scheduler=sched,
            )
            q_by_id = {q["question_id"]: q for q in state["candidate_questions"]}
            self.assertEqual(q_by_id["Q002"]["branch_status"], "PI_SELECTED")
            self.assertEqual(q_by_id["Q002"]["origin"], "POST-DATA")
            self.assertEqual(q_by_id["Q001"]["branch_status"], "NOT_SELECTED")


class TestGate06To09PacketsAndAll15Safeguards(unittest.TestCase):
    """Release Gates 6, 7, 8, 9: Allow-list packets and all 15 deterministic epistemic safeguards."""

    def test_facts_only_brief_and_phase2_packet_allowlist_mod17_era5_no_verdicts_no_memory(self) -> None:
        self.assertEqual(len(safeguards.SAFEGUARD_CATALOG), 15)
        self.assertEqual(len(PHASE2_ITEMS_12), 12)
        self.assertEqual(len(PHASE7_CHECKS_10), 10)

        # Holdout profile passed to build_facts_only_brief must raise HoldoutViolationError
        with self.assertRaises(HoldoutViolationError):
            build_facts_only_brief(
                design_facts={"independent_unit": "plot"},
                discovery_profiles=[{"file_name": "plots.csv", "partition": "holdout", "row_count": 30}],
                provenance={},
            )

        # Memory matches injected before freeze must raise ProvenanceLaunderingError
        with self.assertRaises(ProvenanceLaunderingError):
            build_facts_only_brief(
                design_facts={"startup_pi_matches": ["MEM-0001"]},
                discovery_profiles=[],
                provenance={},
            )

        brief = build_facts_only_brief(
            design_facts={
                "sampling_hierarchy": "12 plots nested in 4 blocks",
                "preferred_hypothesis": "Warming drives carbon loss (MUST BE WITHHELD)",
                "anomaly_triage": "Artifact",
            },
            discovery_profiles=[
                {
                    "file_name": "MOD17_GPP_ERA5_met.csv",
                    "partition": "discovery",
                    "row_count": 180,
                    "column_count": 6,
                    "candidate_structures": [{"kind": "percent_closure", "columns": ["sand", "silt", "clay"]}],
                    "outcome_pearson_correlation": 0.91,
                    "classification": "Real Phenomenon — Re-attributed Level/Mechanism",
                }
            ],
            provenance={"unopened_holdout_units": 3},
        )
        # Preserves MOD17 & ERA5 product tokens, withholds correlations, preferred hypothesis, & Phase 1 anomaly verdicts!
        self.assertIn("MOD17_GPP_ERA5_met.csv", brief)
        self.assertIn("percent_closure", brief)
        self.assertNotIn("0.91", brief)
        self.assertNotIn("Warming drives carbon loss", brief)
        self.assertNotIn("Real Phenomenon", brief)
        self.assertNotIn("Artifact", brief)

        # Phase 2 packet is byte-identical across agents and contains all 12 items
        pkt_gem, sha_gem = build_phase2_packet(
            brief,
            {"mode": "Standard", "max_pilot_tests": 6},
            agent_name="gemini",
            cycle_id=1,
        )
        pkt_clu, sha_clu = build_phase2_packet(
            brief,
            {"mode": "Standard", "max_pilot_tests": 6},
            agent_name="claude",
            cycle_id=1,
        )
        self.assertEqual(sha_gem, sha_clu)
        self.assertEqual(pkt_gem, pkt_clu)
        self.assertIn("CANDIDATE_BLOCKS_JSON", pkt_gem)
        self.assertIn("No new question needed — KEEP existing design", pkt_gem)

    def test_phase2_freeze_gate_late_addendum_phase3_conservation_merge_and_shortlist(self) -> None:
        # Unclosed Cycle 1 fails verify_freeze_gate
        with self.assertRaises(FreezeGateViolationError):
            safeguards.verify_freeze_gate(
                {"cycle_1_closed": False, "proposals": {}},
                raise_on_error=True,
            )

        # Closed Cycle 1 with Gemini + Claude frozen, Codex QUOTA_EXHAUSTED, plus Cycle 2 LATE_FROZEN addendum
        frozen_state = {
            "cycle_1_closed": True,
            "proposals": {
                "gemini": {
                    "status": "FROZEN",
                    "sha256": "a" * 64,
                    "frozen_relpath": "02_INDEPENDENT_DISCOVERY/frozen/GEMINI.md",
                },
                "claude": {
                    "status": "FROZEN",
                    "sha256": "b" * 64,
                    "frozen_relpath": "02_INDEPENDENT_DISCOVERY/frozen/CLAUDE.md",
                },
                "codex": {
                    "status": "QUOTA_EXHAUSTED",
                    "sha256": None,
                },
            },
            "addendum_cycle_2": {
                "codex": {
                    "status": "LATE_FROZEN",
                    "cycle_id": 2,
                    "sha256": "c" * 64,
                    "frozen_relpath": "02_INDEPENDENT_DISCOVERY/frozen/CODEX_CYCLE2.md",
                }
            },
        }
        avail = {
            "gemini": {"availability": "AVAILABLE"},
            "claude": {"availability": "AVAILABLE"},
            "codex": {"availability": "AVAILABLE"},  # returned quota in Cycle 2 without reopening Cycle 1!
        }
        ok_fg, fg_errs = safeguards.verify_freeze_gate(frozen_state, avail, raise_on_error=True)
        self.assertTrue(ok_fg, fg_errs)

        # Idea conservation: dropping 1 of 4 parsed ideas raises ConservationError
        parsed_ideas = [
            {"source_idea_id": "gemini:C01"},
            {"source_idea_id": "gemini:C02"},
            {"source_idea_id": "claude:C01"},
            {"source_idea_id": "claude:SPARK01"},
        ]
        incomplete_cands = [
            {"question_id": "Q001", "source_idea_ids": ["gemini:C01", "claude:C01"]},
            {"question_id": "Q002", "source_idea_ids": ["gemini:C02"]},
            # claude:SPARK01 dropped!
        ]
        with self.assertRaises(ConservationError):
            safeguards.check_idea_conservation(parsed_ideas, incomplete_cands, raise_on_error=True)

        # Exposing proposer_count in candidate row also fails conservation / anti-popularity rule!
        with self.assertRaises(ConservationError):
            safeguards.check_idea_conservation(
                [{"source_idea_id": "gemini:C01"}],
                [{"question_id": "Q001", "source_idea_ids": ["gemini:C01"], "proposer_count": 2}],
                raise_on_error=True,
            )

        # Full conservation with SPLIT_FROM and SPARK passes!
        conserved_cands = [
            {"question_id": "Q001", "source_idea_ids": ["gemini:C01", "claude:C01"]},
            {"question_id": "Q002A", "source_idea_ids": ["gemini:C02"], "split_from": ["gemini:C02"]},
            {"question_id": "Q002B", "source_idea_ids": ["gemini:C02"], "split_from": ["gemini:C02"]},
            {"question_id": "Q003", "source_idea_ids": ["claude:SPARK01"], "maturity": "SPARK"},
        ]
        ok_cons, cons_errs = safeguards.check_idea_conservation(parsed_ideas, conserved_cands, raise_on_error=True)
        self.assertTrue(ok_cons, cons_errs)

        # Estimand-equivalence merge rule: same unit + estimand + prediction wedge merges & tags CONVERGENT_AUDIT_SHARED_PRIOR
        idea_gem = {
            "source_idea_id": "gemini:C01",
            "family": "gemini",
            "independent_unit": "plot",
            "estimand": "within-plot warming slope b_W on soil respiration",
            "discriminating_prediction": "b_W attenuates >40% after Year 3 while substrate pool stays constant",
            "mechanism": "Microbial thermal enzyme acclimation",
        }
        idea_clu_same_est = {
            "source_idea_id": "claude:C01",
            "family": "claude",
            "independent_unit": "plots",
            "estimand": "within-plot warming slope b_W on soil respiration",
            "discriminating_prediction": "b_W attenuates >40% after Year 3 while substrate pool stays constant",
            "mechanism": "Fine-root rhizosphere allocation shift",
        }
        can_merge, merge_info = safeguards.verify_estimand_merge_compatibility(idea_gem, idea_clu_same_est)
        self.assertTrue(can_merge)
        self.assertEqual(merge_info["convergent_audit_tag"], "CONVERGENT_AUDIT_SHARED_PRIOR")
        self.assertEqual(len(merge_info["distinct_mechanisms"]), 2)

        # Different estimand (between-plot b_B vs within-plot b_W) MUST NOT merge!
        idea_clu_diff_est = dict(idea_clu_same_est, estimand="between-plot elevation slope b_B on soil respiration")
        cannot_merge, diff_info = safeguards.verify_estimand_merge_compatibility(idea_gem, idea_clu_diff_est)
        self.assertFalse(cannot_merge)
        self.assertIn("estimand", diff_info["mismatches"])

        # Protected shortlist: reserves >=1 per proposal source, INFORMATIVE_NULL, CONTESTED, and keeps rest as HOLD: BUDGET
        shortlist_out = safeguards.build_protected_shortlist(
            [
                {"question_id": "Q1", "source_idea_ids": ["gemini:C01"]},
                {"question_id": "Q2", "source_idea_ids": ["gemini:C02"]},
                {"question_id": "Q3", "source_idea_ids": ["claude:SPARK01"], "maturity": "SPARK"},
                {"question_id": "Q4", "source_idea_ids": ["gemini:C03"], "protected_lanes": ["INFORMATIVE_NULL"]},
                {"question_id": "Q5", "source_idea_ids": ["claude:C02"], "protected_lanes": ["CONTESTED"]},
            ],
            max_questions=4,
        )
        by_q = {r["question_id"]: r for r in shortlist_out}
        shortlisted_qids = {qid for qid, r in by_q.items() if r["shortlisted"]}
        self.assertEqual(len(shortlisted_qids), 4)
        self.assertIn("Q4", shortlisted_qids)
        self.assertIn("Q5", shortlisted_qids)
        unshortlisted = [r for r in shortlist_out if not r["shortlisted"]]
        self.assertEqual(len(unshortlisted), 1)
        self.assertEqual(unshortlisted[0]["shortlist_status"], "HOLD: BUDGET")

    def test_phase4_fulltext_gate_phase5_stance_and_early_stop_and_phase7_phase8_gates(self) -> None:
        # Phase 4 packet builders block private coordinates/filenames and build 3-register / reverse killer packets
        with self.assertRaises(SearchPrivacyError):
            build_phase4_query_packet({"question_id": "Q001", "construct": "flux from plots_2024.csv"})
        p4_land = build_phase4_query_packet(
            {"question_id": "Q001", "construct": "thermal acclimation", "study_design_class": "paired block"},
            task_kind="LANDSCAPE",
        )
        p4_rev = build_phase4_query_packet(
            {"question_id": "Q001", "construct": "thermal acclimation"},
            task_kind="REVERSE_NOVELTY_KILLER",
        )
        self.assertIn("ECOLOGICAL_SUBFIELD", p4_land)
        self.assertIn("ADJACENT_QUANTITATIVE", p4_land)
        self.assertIn("PLAIN_PROCESS", p4_land)
        self.assertIn("REFUTING_EVIDENCE", p4_rev)

        # Novelty STOP requires FULL-TEXT + verified_identifier + quote_verified + matching estimand; MEMORY barred from .bib
        lit_records = [
            {
                "verified_identifier": "10.1000/abstract-only",
                "reading_depth": "ABSTRACT",
                "quote_verified": True,
                "verified_quote": "Warming acclimation observed.",
                "estimand_matches": True,
            },
            {
                "verified_identifier": "MEM-0001",
                "reading_depth": "MEMORY",
                "source": "MEMORY",
                "quote_verified": True,
                "verified_quote": "Prior note.",
                "estimand_matches": True,
            },
        ]
        can_stop, _ = safeguards.validate_novelty_stop_fulltext(lit_records)
        self.assertFalse(can_stop)
        bib_clean = safeguards.filter_bib_eligible_references(lit_records)
        self.assertEqual(len(bib_clean), 1)
        self.assertEqual(bib_clean[0]["reading_depth"], "ABSTRACT")

        can_stop_ft, ft_errs = safeguards.validate_novelty_stop_fulltext(
            [
                {
                    "verified_identifier": "10.1038/s41559-024-00001-x",
                    "reading_depth": "FULL-TEXT",
                    "quote_verified": True,
                    "verified_quote": "Within-plot respiration slope b_W declined by 44% across 14 blocks.",
                    "estimand_matches": True,
                    "scope_matches": True,
                }
            ]
        )
        self.assertTrue(can_stop_ft, ft_errs)

        # Phase 5 stance-shift gate: opinion-only capitulation rejected; new evidence or named LOGICAL_DEFECT accepted
        rej_shift = safeguards.validate_stance_shift(
            "Supports H0 substrate depletion",
            "Agrees with H1 enzyme acclimation",
            cited_evidence_ids=["EV_OLD"],
            evidence_ledger=[{"evidence_id": "EV_OLD", "registered_revision": 2}],
            last_seen_revision=3,
        )
        self.assertFalse(rej_shift["accepted"])
        self.assertEqual(rej_shift["status"], "UNSUPPORTED_SHIFT")
        self.assertEqual(len(rej_shift["retained_positions"]), 2)

        acc_ev = safeguards.validate_stance_shift(
            "Supports H0 substrate depletion",
            "Shifts to H1 given unchanged labile C pool",
            cited_evidence_ids=["EV_NEW"],
            evidence_ledger=[{"evidence_id": "EV_NEW", "registered_revision": 5, "question_id": "Q001"}],
            last_seen_revision=3,
            question_id="Q001",
        )
        self.assertTrue(acc_ev["accepted"])
        self.assertEqual(acc_ev["basis"], "NEW_EVIDENCE")

        acc_logic = safeguards.validate_stance_shift(
            "Supports H1",
            "Retracts H1 due to mass-balance contradiction",
            logical_defect={"contradicted_premise": "Assumed constant bulk density while compaction rose 22%"},
            last_seen_revision=3,
        )
        self.assertTrue(acc_logic["accepted"])
        self.assertEqual(acc_logic["basis"], "LOGICAL_DEFECT")

        # Phase 5 early stop on 0 new evidence in round 2 STILL runs mandatory discriminating test-design step!
        stop_check = safeguards.check_debate_early_stop_with_test_step(
            round_number=2,
            new_evidence_ids_in_round=[],
            has_unresolved_dispute=True,
            test_step_completed=False,
        )
        self.assertTrue(stop_check["stop_argument"])
        self.assertTrue(stop_check["run_discriminating_test_step"])
        self.assertFalse(stop_check["debate_complete"])

        p5_test_pkt = build_phase5_debate_packet(
            {"question_id": "Q001", "question": "Does b_W attenuate?", "proposer_count": 3, "proposal_agent": "gemini"},
            role="METHOD_VERIFIER",
            round_number=2,
            test_design_only=True,
        )
        self.assertIn("Discriminating Test Design", p5_test_pkt)
        self.assertNotIn("proposer_count", p5_test_pkt)
        self.assertNotIn("gemini", p5_test_pkt.lower())

        # Phase 7 allow-list packet strips comments, docstrings, proposer names, journal, praise, and keeps ALL family tests/nulls
        p7_pkt = build_phase7_allowlist_packet(
            q_record={
                "question_id": "Q001",
                "question": "Within-plot respiration attenuation",
                "origin": "POST-DATA",
                "estimand_version": 1,
                "independent_unit": "plot",
                "proposal_agent": "gemini",
                "proposer_count": 2,
                "target_journal": "Nature",
                "self_assessment": "Landmark paper after 5 years of sunk effort!",
            },
            facts_brief="12 plots in 4 blocks.",
            tests_in_family=[
                {"test_id": "T1", "question_id": "Q001", "outcome_label": "SURVIVED_PILOT_SCREENING", "p_value": 0.03},
                {"test_id": "T1_NULL_SUB", "parent_test_id": "T1", "question_id": "Q001", "outcome_label": "NULL_RESULT", "p_value": 0.64},
            ],
            clean_code_map={
                "fit.py": '"""Groundbreaking Nature analysis by famous PI!"""\nx = 1 + 1  # praise comment\n'
            },
            looks_summary={"total_looks": 4, "total_looks_by_kind": {"PILOT_SCREENING": 4}},
        )
        self.assertIn("Total runs listed: 2", p7_pkt)
        self.assertIn("T1_NULL_SUB", p7_pkt)
        self.assertIn("total_looks: 4", p7_pkt)
        self.assertIn("x = 1 + 1", p7_pkt)
        self.assertNotIn("Groundbreaking", p7_pkt)
        self.assertNotIn("praise comment", p7_pkt)
        self.assertNotIn("Nature", p7_pkt)
        self.assertNotIn("sunk effort", p7_pkt)
        self.assertNotIn("proposer_count", p7_pkt)

        # Phase 7 evidentiary bar: unverified fatal claim -> CONTESTED_FATAL; reproducible proof -> FAIL_FATAL
        unproven = safeguards.classify_fatal_falsification(
            {"outcome": "FAIL_FATAL", "reason": "I intuitively suspect unmeasured microbes explain everything."}
        )
        self.assertEqual(unproven["outcome"], FalsificationCheckOutcome.CONTESTED_FATAL.value)
        self.assertTrue(unproven["downgraded"])
        self.assertTrue(unproven["triggers_hold"])

        proven = safeguards.classify_fatal_falsification(
            {
                "outcome": "FAIL_FATAL",
                "reproducible_calculation": "stock = 2 * conc * bd algebraically shares bd with predictor 1/bd (r = -0.71 under iid noise).",
            }
        )
        self.assertEqual(proven["outcome"], FalsificationCheckOutcome.FAIL_FATAL.value)
        self.assertFalse(proven["downgraded"])

        # Canary leak detector + Phase 8 hard gates (UNKNOWN blocks GO -> HOLD)
        leaked, hits = safeguards.detect_canary_leak("Found token CANARY_ABCDEF123456 in context", ["CANARY_ABCDEF123456"])
        self.assertTrue(leaked)
        self.assertEqual(hits, ["CANARY_ABCDEF123456"])

        g_hold = safeguards.evaluate_phase8_hard_gates(
            {"G1": "PASS", "G2": "PASS", "G3": "UNKNOWN", "G4": "PASS"},
            phase7_completed_for_estimand=True,
            existing_study_gate="KEEP",
        )
        self.assertFalse(g_hold["go_permitted"])
        self.assertEqual(g_hold["recommended_verdict"], "HOLD")
        self.assertEqual(g_hold["existing_study_verdict"], "KEEP")

        g_go = safeguards.evaluate_phase8_hard_gates(
            {"G1": "PASS", "G2": "PASS", "G3": "PASS", "G4": "PASS"},
            phase7_completed_for_estimand=True,
        )
        self.assertTrue(g_go["go_permitted"])
        self.assertEqual(g_go["recommended_verdict"], "GO")


class TestGate09And10PilotRunnerMayConfirmAndHandoffPackager(unittest.TestCase):
    """Release Gates 8, 9, 10: PilotRunner, universal may_confirm, 1-time holdout, 24-section design & ZIP."""

    def test_pilot_runner_staging_consent_may_confirm_for_both_origins_and_one_time_holdout(self) -> None:
        with tempfile.TemporaryDirectory(prefix="eco_pilot_suite_") as tmp:
            data_dir = Path(tmp) / "study_data"
            data_dir.mkdir(parents=True, exist_ok=True)
            csv_path = data_dir / "flux_plots.csv"
            with csv_path.open("w", encoding="utf-8", newline="") as fh:
                w = csv.writer(fh)
                w.writerow(["plot_id", "driver_x", "resp_y"])
                for idx in range(1, 13):
                    for rep in (1, 2, 3):
                        x = float(idx) + rep * 0.5
                        y = 2.5 * x + (0.1 if rep == 2 else -0.1)
                        w.writerow([f"P{idx:02d}", f"{x:.3f}", f"{y:.3f}"])

            wm = WorkspaceManager(data_dir)
            wm.ensure_base()
            base_fp = wm.fingerprint_raw_assets()
            split = wm.plan_and_materialize_holdout_split(
                tabular_relpaths=["flux_plots.csv"],
                unit_column="plot_id",
                holdout_fraction=0.25,
                seed=99,
            )
            self.assertEqual(split["status"], HoldoutStatus.LOCKED.value)

            ledgers = LedgerStore(wm.workspace_root)
            ledgers.append_holdout_event(
                action="LOCK_HOLDOUT",
                status=HoldoutStatus.LOCKED.value,
                unit_column="plot_id",
                discovery_manifest_sha256=split["discovery_manifest_sha256"],
                holdout_units_sha256=split["holdout_units_sha256"],
            )
            store = StateStore(wm.workspace_root, ledgers=ledgers)
            state = store.initialize(project_name="v01", mode="Standard")
            state["candidate_questions"] = [
                {
                    "question_id": "Q001",
                    "origin": "POST-DATA",
                    "estimand_version": 1,
                    "independent_unit": "plot",
                    "identifiability": "IDENTIFIABLE",
                    "verdict": "GO",
                    "falsification_completed": True,
                    "falsified_estimand_version": 1,
                    "gates_g1_g4": {"G1": "PASS", "G2": "PASS", "G3": "PASS", "G4": "PASS"},
                },
                {
                    "question_id": "Q002_PRE",
                    "origin": "PRE-DATA",
                    "pre_data_registered_before_look": True,
                    "pi_attested_pre_data": True,
                    "estimand_version": 1,
                    "independent_unit": "plot",
                    "identifiability": "IDENTIFIABLE",
                },
            ]
            store.save(state)
            runner = PilotRunner(wm, store, ledgers=ledgers)

            # Row-level negative control on clustered 'plot' unit MUST be rejected!
            bad_row_spec = {
                "test_id": "T_BAD_NC",
                "question_id": "Q001",
                "hypothesis": "x increases y",
                "competing_explanations": ["H0 noise", "H1 x effect"],
                "expected_observations": {"H0": "slope ~ 0", "H1": "slope > 0"},
                "primary_metric": "within_plot_r",
                "data_requirements": ["flux_plots.csv"],
                "negative_control": {
                    "target_threat": "autocorrelation",
                    "unit_of_permutation_or_comparison": "row_level random shuffle",
                    "expected_bias_signature": "null ~ 0",
                },
                "validation_design": "within-plot decomposition",
                "resource_cost": "<5s CPU",
                "stop_condition": "p > 0.20",
                "partition": "discovery",
                "estimand_version": 1,
                "decision_rule": "r > 0.3 and p < 0.10",
            }
            with self.assertRaises(ValueError):
                validate_pilot_test_spec(bad_row_spec, independent_unit="plot")

            good_spec = copy.deepcopy(bad_row_spec)
            good_spec["test_id"] = "T_DISC_01"
            good_spec["negative_control"]["unit_of_permutation_or_comparison"] = "whole plot level permutation"

            # Without PI script execution consent -> emitted unexecuted (PLANNED_UNEXECUTED)
            unexec = runner.run_pilot(state, good_spec, script_execution_authorized=False)
            self.assertFalse(unexec["executed"])
            self.assertEqual(unexec["status"], "PLANNED_UNEXECUTED")

            # Universal may_confirm blocks confirmation on 'discovery' partition for BOTH POST-DATA and PRE-DATA!
            for q_obj in state["candidate_questions"]:
                res_mc = safeguards.may_confirm(
                    question=q_obj,
                    test_run={
                        "test_id": "T_SAME_DATA",
                        "partition": "discovery",
                        "estimand_version": 1,
                        "plan_revision": 1,
                        "run_revision": 2,
                        "identifiability": "IDENTIFIABLE",
                        "data_lineage_ids": ["discovery"],
                        "key_variables": ["resp_y"],
                        "error_source_check": "PASS",
                        "decision_result": "SUPPORTS",
                    },
                )
                self.assertFalse(res_mc.permitted)
                self.assertIn("unseen_partition", res_mc.failed_checks)
                self.assertEqual(res_mc.label, "SURVIVED_PILOT_SCREENING")

            # Execute pilot on discovery partition WITH consent: verifies only discovery units are staged & capped at SURVIVED_PILOT_SCREENING!
            sealed = json.loads(
                (wm.workspace_root / "_internal" / "partitions" / "holdout_sealed.json").read_text(encoding="utf-8")
            )
            holdout_units = set(sealed["holdout_units"])
            pilot_code = (
                "import csv, json\n"
                "from pathlib import Path\n"
                "with open('flux_plots.csv', 'r', encoding='utf-8') as f:\n"
                "    units = sorted({r['plot_id'] for r in csv.DictReader(f)})\n"
                "fig = Path('figures/FIG001')\n"
                "fig.mkdir(parents=True, exist_ok=True)\n"
                "(fig / 'figure.svg').write_text('<svg xmlns=\"http://www.w3.org/2000/svg\"/>', encoding='utf-8')\n"
                "(fig / 'data.csv').write_text('group,mean_y\\nA,12.4\\n', encoding='utf-8')\n"
                "(fig / 'plot.py').write_text('x = 1\\n', encoding='utf-8')\n"
                "(fig / 'caption.md').write_text('Figure 1 caption.\\ndata_granularity: AGGREGATE_SUMMARY\\n', encoding='utf-8')\n"
                "(fig / 'statistics.csv').write_text('stat,p\\n2.4,0.02\\n', encoding='utf-8')\n"
                "(fig / 'conclusion.md').write_text('Exploratory within-plot trend.\\ndata_granularity: AGGREGATE_SUMMARY\\n', encoding='utf-8')\n"
                "print(json.dumps({'status': 'COMPLETED', 'decision_result': 'SUPPORTS', 'p_value': 0.02, 'metrics': {'staged_units': units, 'n_units': len(units)}}))\n"
            )
            disc_res = runner.run_pilot(
                state,
                good_spec,
                script_source=pilot_code,
                key_variables=["resp_y"],
                script_execution_authorized=True,
                baseline_raw_manifest=base_fp,
            )
            self.assertTrue(disc_res["executed"])
            self.assertEqual(disc_res["outcome_label"], "SURVIVED_PILOT_SCREENING")
            self.assertTrue(holdout_units.isdisjoint(set(disc_res["metrics"]["staged_units"])))
            self.assertEqual(len(disc_res["verified_figures"]), 1)

            # Incomplete 5-file figure bundle raises IncompleteFigureBundleError at creation
            incomplete_fig_dir = Path(tmp) / "FIG_BAD"
            incomplete_fig_dir.mkdir()
            (incomplete_fig_dir / "figure.svg").write_text("<svg/>", encoding="utf-8")
            (incomplete_fig_dir / "data.csv").write_text("a,b\n1,2\n", encoding="utf-8")
            with self.assertRaises(IncompleteFigureBundleError):
                verify_six_file_figure_bundle(incomplete_fig_dir)

            # Attempting holdout before settled Decision F raises HoldoutViolationError
            hold_spec = copy.deepcopy(good_spec)
            hold_spec["test_id"] = "T_HOLD_01"
            hold_spec["partition"] = "holdout"
            with self.assertRaises(HoldoutViolationError):
                runner.run_pilot(
                    state,
                    hold_spec,
                    script_source=pilot_code,
                    key_variables=["resp_y"],
                    script_execution_authorized=True,
                    allow_holdout_after_decision_f=True,
                )

            # Register frozen holdout plan BEFORE Decision F, verify unregistered script fails, then settle Decision F & confirm!
            hold_code = (
                "import csv, json\n"
                "with open('flux_plots.csv', 'r', encoding='utf-8') as f:\n"
                "    rows = list(csv.DictReader(f))\n"
                "assert len(rows) > 0\n"
                "units = sorted({r['plot_id'] for r in rows})\n"
                "print(json.dumps({'status': 'COMPLETED', 'decision_result': 'SUPPORTS', 'p_value': 0.01, "
                "'data_rows_evaluated': len(rows), 'error_source_check': 'PASS', "
                "'metrics': {'p_value': 0.01, 'staged_units': units, 'n_units': len(units), 'data_rows_evaluated': len(rows)}}))\n"
            )
            runner.register_pilot_plan(
                state,
                hold_spec,
                script_source=hold_code,
                allow_holdout_after_decision_f=True,
            )
            gov = PIGovernance(wm.workspace_root, state_store=store, ledgers=ledgers)
            gov.select_questions_for_phase9(
                state,
                question_ids=["Q001"],
                reply_text="Approve Q001 for Phase 9 and 1-time holdout confirmation.",
                unlock_holdout=True,
            )
            # Attempting an unregistered holdout test_id MUST fail closed (R2-P0-1 / R2-P1-11)!
            unreg_hold = copy.deepcopy(hold_spec)
            unreg_hold["test_id"] = "T_HOLD_UNREGISTERED"
            with self.assertRaises(HoldoutViolationError):
                runner.run_pilot(
                    state,
                    unreg_hold,
                    script_source=hold_code,
                    key_variables=["resp_y"],
                    script_execution_authorized=True,
                    allow_holdout_after_decision_f=True,
                    baseline_raw_manifest=base_fp,
                )
            hold_res = runner.run_pilot(
                state,
                hold_spec,
                script_source=hold_code,
                key_variables=["resp_y"],
                script_execution_authorized=True,
                allow_holdout_after_decision_f=True,
                baseline_raw_manifest=base_fp,
            )
            self.assertEqual(hold_res["outcome_label"], "CONFIRMED_WITHIN_SCOPE")
            self.assertEqual(set(hold_res["metrics"]["staged_units"]), holdout_units)
            self.assertEqual(state["reserved_validation_data"]["status"], HoldoutStatus.SPENT.value)

            # Second holdout attempt after SPENT MUST raise HoldoutViolationError!
            hold_spec_2 = copy.deepcopy(hold_spec)
            hold_spec_2["test_id"] = "T_HOLD_02_CHEAT"
            with self.assertRaises(HoldoutViolationError):
                runner.run_pilot(
                    state,
                    hold_spec_2,
                    script_source=hold_code + "# tweaked\n",
                    key_variables=["resp_y"],
                    script_execution_authorized=True,
                    allow_holdout_after_decision_f=True,
                )

            # Phase 9: 24-section RESEARCH_DESIGN_v01.md (and v02 on revision), anti-HARKing gate, & clean RESEARCH_HANDOFF.zip
            packager = HandoffPackager(wm, store, ledgers=ledgers)
            with self.assertRaises(ProvenanceLaunderingError):
                packager.generate_research_design_suite(
                    state,
                    question_ids=["Q001"],
                    claimed_origins_override={"Q001": "PRE-DATA"},
                )

            d_v1 = packager.generate_research_design_suite(state, question_ids=["Q001"])
            self.assertEqual(d_v1["version"], "v01")
            v1_text = (wm.workspace_root / d_v1["design_relpath"]).read_text(encoding="utf-8")
            for sec_heading in DESIGN_SECTIONS_24:
                self.assertIn(sec_heading, v1_text)

            # Regenerating without any scientific or ledger change MUST stay v01 (B-P1-16 / B-P1-19)
            d_v1_repeat = packager.generate_research_design_suite(state, question_ids=["Q001"])
            self.assertEqual(d_v1_repeat["version"], "v01")

            # Post-freeze edit (adding a new look) increments version to RESEARCH_DESIGN_v02.md!
            ledgers.append_look(kind="sensitivity_check", variables=["driver_x"], question_ids=["Q001"])
            store.save(state)
            d_v2 = packager.generate_research_design_suite(state, question_ids=["Q001"])
            self.assertEqual(d_v2["version"], "v02")
            self.assertTrue((wm.workspace_root / "08_RESEARCH_DESIGN/RESEARCH_DESIGN_v02.md").is_file())

            # Handoff JSON hop validation
            handoff_doc = packager.write_handoff_documents(state, hop=1, human_authorized=True)
            self.assertTrue(handoff_doc["open_after_cold_read"])
            bad_hop = dict(handoff_doc, hop=3)
            with self.assertRaises(HandoffHopLimitError):
                validate_discovery_handoff_payload(bad_hop)

            # Add a sensitive coordinate figure FIG002 without Decision G -> omitted with reason while FIG001 is packed!
            sens_fig = wm.workspace_root / "05_PILOT_EXPERIMENTS" / "figures" / "FIG002_SENSITIVE"
            sens_fig.mkdir(parents=True, exist_ok=True)
            (sens_fig / "figure.svg").write_text("<svg/>", encoding="utf-8")
            (sens_fig / "data.csv").write_text("plot_id,decimalLatitude,decimalLongitude\nP01,35.1,101.2\n", encoding="utf-8")
            (sens_fig / "plot.py").write_text("x = 1\n", encoding="utf-8")
            (sens_fig / "caption.md").write_text("Sensitive map.\n", encoding="utf-8")
            (sens_fig / "statistics.csv").write_text("n\n1\n", encoding="utf-8")
            (sens_fig / "conclusion.md").write_text("Map note.\n", encoding="utf-8")

            # Also create a PROJECT_CONFIG.json with local settings to verify it is excluded from RESEARCH_HANDOFF.zip
            (wm.workspace_root / "00_PROJECT" / "PROJECT_CONFIG.json").write_text(
                '{"local_machine_note": "do_not_export"}\n',
                encoding="utf-8",
            )

            zip_info = packager.build_handoff_zip(state, baseline_raw_manifest=base_fp)
            zip_file = wm.workspace_root / zip_info["zip_relpath"]
            self.assertTrue(zip_file.is_file())
            # Rebuild a second time when RESEARCH_HANDOFF.zip already exists to prove zero self-ZIP!
            zip_info_2 = packager.build_handoff_zip(state, baseline_raw_manifest=base_fp)
            with zipfile.ZipFile(wm.workspace_root / zip_info_2["zip_relpath"], "r") as zf:
                names = set(zf.namelist())
                self.assertIn("MANIFEST.json", names)
                self.assertIn("08_RESEARCH_DESIGN/RESEARCH_DESIGN_v01.md", names)
                self.assertIn("08_RESEARCH_DESIGN/RESEARCH_DESIGN_v02.md", names)
                self.assertIn("09_HANDOFF/DISCOVERY_HANDOFF.json", names)
                self.assertTrue(any(n.endswith("FIG001/figure.svg") for n in names), f"Missing FIG001 in {names}")
                # Exclusions: no _internal/, no PROJECT_CONFIG.json, no sensitive FIG002, no nested .zip!
                self.assertFalse(any(n.startswith("_internal/") or "/_internal/" in n for n in names))
                self.assertNotIn("00_PROJECT/PROJECT_CONFIG.json", names)
                self.assertFalse(any("FIG002_SENSITIVE" in n for n in names))
                self.assertFalse(any(n.endswith(".zip") for n in names))
                # MANIFEST.json paths must match actual ZIP entries 1-to-1 (excluding MANIFEST.json itself)
                manifest_in_zip = json.loads(zf.read("MANIFEST.json").decode("utf-8"))
                manifest_paths = {item["path"] for item in manifest_in_zip["files"]}
                self.assertEqual(manifest_paths, names - {"MANIFEST.json"})


def _write_e2e_phase_stub(stub_path: Path) -> Path:
    """Write a deterministic phase-aware fake CLI stub driving Phases 2, 5, and 7 offline."""
    code = '''#!/usr/bin/env python3
import json
import os
import sys
from pathlib import Path

argv = sys.argv[1:]
is_agy = "--add-dir" in argv
if is_agy:
    pkt = Path("packet.md").read_text(encoding="utf-8") if Path("packet.md").is_file() else ""
else:
    pkt = sys.stdin.read()

if "Phase 2" in pkt or "CANDIDATE_BLOCKS_JSON" in pkt:
    if is_agy:
        cands = {
            "no_new_question_keep": False,
            "keep_reason": "",
            "candidate_count": 2,
            "candidates": [
                {
                    "source_idea_id": "C01",
                    "title": "Within-plot thermal acclimation of respiration",
                    "maturity": "QUESTION",
                    "origin": "POST-DATA",
                    "question": "Does within-plot warming slope b_W attenuate over time?",
                    "independent_unit": "plot_id",
                    "estimand": "within-plot warming slope b_W on soil respiration",
                    "mechanism": "Microbial enzyme thermal acclimation",
                    "null_hypothesis_h0": "Substrate depletion alone explains attenuation",
                    "competing_explanations": [{"id": "H1", "statement": "Root allocation shift", "relation": "competing"}],
                    "discriminating_prediction": "b_W attenuates >35% while labile C stays unchanged",
                    "forbidden_observations": ["b_W increases monotonically"],
                    "identifiability": "IDENTIFIABLE",
                    "minimum_viable_test": "Within-plot vs between-plot decomposition with whole-plot permutation",
                    "negative_control": {
                        "target_threat": "block clustering",
                        "unit_of_permutation_or_comparison": "plot_id",
                        "expected_bias_signature": "null slope ~ 0",
                    },
                    "protected_lanes": ["INFORMATIVE_NULL"],
                    "informative_null_value": "MDE < 0.08 g C m-2 d-1 degC-1 rules out acclimation",
                    "strongest_reason_not_to_pursue": "Only 9 discovery plots after holdout split.",
                },
                {
                    "source_idea_id": "SPARK01",
                    "title": "Nocturnal moisture hysteresis spark",
                    "maturity": "SPARK",
                    "origin": "POST-DATA",
                    "question": "Do dry-down vs re-wetting loops flip nighttime temperature sensitivity?",
                    "independent_unit": "plot_id",
                    "estimand": "hysteresis loop area per plot",
                    "mechanism": "Birch-effect pulse asymmetry",
                    "discriminating_prediction": "Re-wetting pulse exceeds dry-down at matched moisture",
                    "identifiability": "IDENTIFIABLE",
                    "protected_lanes": ["HIGH_RISK_HIGH_REWARD"],
                    "strongest_reason_not_to_pursue": "Sub-daily moisture timing may be coarse.",
                },
            ],
        }
        text = "## Independent Gemini Proposal\\n\\nCANDIDATE_BLOCKS_JSON\\n```json\\n" + json.dumps(cands) + "\\n```\\n"
        sys.stdout.write(json.dumps({"status": "SUCCESS", "response": text, "usage": {"total_tokens": 200}}) + "\\n")
        sys.exit(0)
    else:
        cands = {
            "no_new_question_keep": False,
            "keep_reason": "",
            "candidate_count": 1,
            "candidates": [
                {
                    "source_idea_id": "C01",
                    "title": "Rhizosphere vs microbial driver of within-plot respiration attenuation",
                    "maturity": "QUESTION",
                    "origin": "POST-DATA",
                    "question": "Does within-plot warming slope b_W attenuate via root shift?",
                    "independent_unit": "plot_id",
                    "estimand": "within-plot warming slope b_W on soil respiration",
                    "mechanism": "Fine-root rhizosphere turnover shift",
                    "discriminating_prediction": "b_W attenuates >35% while labile C stays unchanged",
                    "identifiability": "IDENTIFIABLE",
                    "minimum_viable_test": "Within-plot vs between-plot decomposition with whole-plot permutation",
                    "negative_control": {
                        "target_threat": "block clustering",
                        "unit_of_permutation_or_comparison": "plot_id",
                        "expected_bias_signature": "null slope ~ 0",
                    },
                    "informative_null_value": "MDE < 0.08 rules out effect",
                    "strongest_reason_not_to_pursue": "Root biomass proxy uncertainty.",
                }
            ],
        }
        text = "## Independent Claude Proposal\\n\\nCANDIDATE_BLOCKS_JSON\\n```json\\n" + json.dumps(cands) + "\\n```\\n"
        sys.stdout.write(json.dumps({
            "is_error": False,
            "total_cost_usd": 0.002,
            "modelUsage": {"claude-opus-5-6": {"canonicalModel": "claude-opus-5-6"}},
            "result": text,
        }) + "\\n")
        sys.exit(0)

if "Phase 5" in pkt or "Mandatory Discriminating Test-Design" in pkt:
    turn = {
        "position": "CONDITIONAL" if "METHOD_VERIFIER" in pkt else ("OPPOSES" if "SKEPTIC" in pkt else "SUPPORTS"),
        "argument": "Evaluate within-plot centered slope against whole-plot permutation control.",
        "cited_evidence_ids": [],
        "logical_defect": {"contradicted_premise": "", "explanation": ""},
        "unresolved_dispute": "Separating root turnover from microbial enzyme shift",
        "test_that_would_settle_it": "Compare within-plot b_W under plot-level permutation negative control",
    }
    txt = "```json\\n" + json.dumps(turn) + "\\n```"
    if is_agy:
        sys.stdout.write(json.dumps({"status": "SUCCESS", "response": txt, "usage": {"total_tokens": 90}}) + "\\n")
    else:
        sys.stdout.write(json.dumps({
            "is_error": False,
            "modelUsage": {"claude-opus-5-6": {"canonicalModel": "claude-opus-5-6"}},
            "result": txt,
        }) + "\\n")
    sys.exit(0)

# Phase 7 falsification response: all 10 checks PASS
checks = {f"C{i:02d}": {"outcome": "PASS", "reason": "Verified clean on discovery partition"} for i in range(1, 11)}
txt = "```json\\n" + json.dumps({"checks": checks}) + "\\n```"
if is_agy:
    sys.stdout.write(json.dumps({"status": "SUCCESS", "response": txt, "usage": {"total_tokens": 110}}) + "\\n")
else:
    sys.stdout.write(json.dumps({
        "is_error": False,
        "modelUsage": {"claude-opus-5-6": {"canonicalModel": "claude-opus-5-6"}},
        "result": txt,
    }) + "\\n")
sys.exit(0)
'''
    stub_path.write_text(code, encoding="utf-8")
    return stub_path


class TestGate10EndToEndPhaseControllerAndHostBridge(unittest.TestCase):
    """End-to-end PhaseController (Phases 0->8), memory post-freeze release, and host_bridge exit=20."""

    def test_e2e_phases_0_to_8_with_memory_and_non_blocking_pi_branch(self) -> None:
        with tempfile.TemporaryDirectory(prefix="eco_e2e_") as tmp:
            data_dir = Path(tmp) / "meadow_study"
            data_dir.mkdir(parents=True, exist_ok=True)
            (data_dir / "README_protocol.md").write_text(
                "Randomized block warming study across 12 plots and 4 blocks using MOD17 and ERA5.\n"
                "Warming significantly increased respiration (p = 0.002), confirming our hypothesis.\n",
                encoding="utf-8",
            )
            with (data_dir / "MOD17_ERA5_respiration.csv").open("w", encoding="utf-8", newline="") as fh:
                w = csv.writer(fh)
                w.writerow(["plot_id", "tair_degc", "resp_m2_s"])
                for idx in range(1, 13):
                    for obs in (1, 2, 3):
                        t = 10.0 + idx * 0.5 + obs * 1.2
                        r = 1.5 + 0.35 * t
                        w.writerow([f"P{idx:02d}", f"{t:.2f}", f"{r:.3f}"])

            mem_dir = Path(tmp) / "_LONG_TERM_MEMORY"
            mem = LongTermMemory(mem_dir, data_dir=data_dir, enabled=True)
            held_q = mem.append_record(
                "scientific_questions",
                {
                    "project_id": "prj_prior_00",
                    "status": "HOLD",
                    "statement": "Prior held question on soil temperature respiration threshold",
                    "requires": {
                        "constructs": [{"concept": "air_temperature", "unit": "degC"}],
                        "min_independent_units": 8,
                    },
                },
            )

            stub_py = _write_e2e_phase_stub(Path(tmp) / "e2e_stub.py")
            stub_cmd = [sys.executable, "-B", str(stub_py)]
            cfg: dict[str, Any] = {
                "mode": "Standard",
                "allow_providers": "gemini,claude,codex",
                "allow_pilot_execution": True,
                "memory_dir": str(mem_dir),
                "memory_enabled": True,
                "providers": {
                    "gemini": {"transport": "agy", "model": "gemini-3.1-pro", "custom_command": stub_cmd},
                    "claude": {"model": "opus", "custom_command": stub_cmd},
                    "codex": {"quota_exhausted": True, "custom_command": stub_cmd},
                },
            }

            wm = WorkspaceManager(data_dir)
            ledgers = LedgerStore(wm.workspace_root)
            store = StateStore(wm.workspace_root, ledgers=ledgers)
            reg = AdapterRegistry(cfg, workspace_root=wm.workspace_root)
            ctrl = PhaseController(wm, store, ledgers, reg, memory_store=mem)

            # Run Phases 0 -> 3 first
            out3 = ctrl.run_autonomous_pipeline(None, cfg, stop_after_phase=PhaseId.PHASE_3_CONSOLIDATION.value)
            self.assertEqual(out3["exit_code"], EXIT_OK, out3["summary"])
            st = out3["state"]
            self.assertTrue(st["frozen_proposals"]["cycle_1_closed"])
            # Pre-freeze FACTS_ONLY_BRIEF.md must have zero memory IDs and preserve MOD17/ERA5
            brief_txt = (wm.workspace_root / "01_DATA_ASSETS/FACTS_ONLY_BRIEF.md").read_text(encoding="utf-8")
            self.assertIn("MOD17_ERA5_respiration.csv", brief_txt)
            self.assertNotIn(held_q["record_id"], brief_txt)
            # Phase 0 PI-only startup scan matched held_q and Phase 3 released it post-freeze as source='MEMORY'!
            self.assertIn(held_q["record_id"], st["memory_sync"]["startup_pi_matches"])
            # Gemini C01 and Claude C01 share unit+estimand+prediction -> merged with CONVERGENT_AUDIT_SHARED_PRIOR!
            cands = st["candidate_questions"]
            self.assertGreaterEqual(len(cands), 3)
            self.assertTrue(any(q.get("source") == "MEMORY" for q in cands))
            self.assertTrue(any(q.get("audit_flag") == "CONVERGENT_AUDIT_SHARED_PRIOR" for q in cands))

            # Block Q002 on PI Decision A, then run Phases 4 -> 8 and verify Q001 still completes Phase 7 & Phase 8 GO verdict!
            gov = PIGovernance(wm.workspace_root, state_store=store, ledgers=ledgers)
            if len(cands) >= 2:
                q_blocked_id = cands[1]["question_id"]
                gov.raise_decision(
                    st,
                    category=DecisionCategory.DECISION_A,
                    summary="Need sub-daily logger interval confirmation for Q002.",
                    questions_for_pi=["Were moisture sensors logged at 30-min intervals?"],
                    options=[{"option_id": "Opt_30m", "label": "30-min", "description": "Proceed"}, {"option_id": "Opt_HOLD", "label": "HOLD", "description": "Hold"}],
                    question_ids=[q_blocked_id],
                    scheduler=ctrl.scheduler,
                )

            out4 = ctrl.run_phase_4(st, cfg)
            self.assertEqual(out4["exit_code"], EXIT_OK)
            out5 = ctrl.run_phase_5(st, cfg)
            self.assertEqual(out5["exit_code"], EXIT_OK)
            out6 = ctrl.run_phase_6(st, cfg)
            self.assertEqual(out6["exit_code"], EXIT_OK)
            # Verify Phase 6 capped at SURVIVED_PILOT_SCREENING
            self.assertEqual(cands[0]["pilot_screening_status"], "SURVIVED_PILOT_SCREENING")
            out7 = ctrl.run_phase_7(st, cfg)
            self.assertEqual(out7["exit_code"], EXIT_OK)
            out8 = ctrl.run_phase_8(st, cfg)
            # Q001 reached GO verdict even while Q002 remained blocked on PI Decision A!
            self.assertEqual(cands[0]["verdict"], CandidateVerdict.GO.value)
            if len(cands) >= 2:
                self.assertEqual(out8["exit_code"], EXIT_WAITING_FOR_PI)

    def test_host_bridge_phase2_exits_20_before_external_cli_then_resumes_after_submit(self) -> None:
        with tempfile.TemporaryDirectory(prefix="eco_hb_e2e_") as tmp:
            data_dir = Path(tmp) / "hb_study"
            data_dir.mkdir(parents=True, exist_ok=True)
            (data_dir / "plots.csv").write_text(
                "\n".join(["plot_id,x,y"] + [f"P{i:02d},{i},{i*2}" for i in range(1, 11)]) + "\n",
                encoding="utf-8",
            )
            stub_py = _write_e2e_phase_stub(Path(tmp) / "e2e_stub.py")
            stub_cmd = [sys.executable, "-B", str(stub_py)]
            cfg: dict[str, Any] = {
                "mode": "Quick",
                "allow_providers": "gemini,claude",
                "providers": {
                    "gemini": {"transport": "host_bridge", "model": "gemini-3.1-pro"},
                    "claude": {"model": "opus", "custom_command": stub_cmd},
                },
            }
            wm = WorkspaceManager(data_dir)
            ledgers = LedgerStore(wm.workspace_root)
            store = StateStore(wm.workspace_root, ledgers=ledgers)
            reg = AdapterRegistry(cfg, workspace_root=wm.workspace_root)
            ctrl = PhaseController(wm, store, ledgers, reg)

            out_wait = ctrl.run_autonomous_pipeline(None, cfg, stop_after_phase=PhaseId.PHASE_2_INDEPENDENT_DISCOVERY.value)
            self.assertEqual(out_wait["exit_code"], EXIT_HOST_ACTION_REQUIRED)
            # Claude external CLI MUST NOT have run yet because host must freeze first (freeze_order=1)!
            self.assertEqual(reg.claude.subprocess_call_count, 0)
            pending_pkts = reg.list_pending_host_packets()
            self.assertEqual(len(pending_pkts), 1)
            tid = pending_pkts[0]["task_id"]

            reg.submit_host_response(
                task_id=tid,
                output_text='## Host Proposal\n\nCANDIDATE_BLOCKS_JSON\n```json\n{"no_new_question_keep": false, "candidate_count": 1, "candidates": [{"source_idea_id": "C01", "title": "Host idea", "maturity": "QUESTION", "origin": "POST-DATA", "question": "Does x shift y?", "independent_unit": "plot_id", "estimand": "slope of y on x", "mechanism": "Direct flux", "discriminating_prediction": "y rises with x", "identifiability": "IDENTIFIABLE"}]}\n```\n',
                reported_model="gemini-3.1-pro",
            )
            out_resumed = ctrl.run_phase_2(out_wait["state"], cfg)
            self.assertEqual(out_resumed["exit_code"], EXIT_OK)
            self.assertTrue(out_resumed["state"]["frozen_proposals"]["cycle_1_closed"])
            self.assertEqual(
                out_resumed["state"]["frozen_proposals"]["proposals"]["gemini"]["independence_record"]["freeze_order"],
                1,
            )


class TestAll14CliCommandsEndToEnd(unittest.TestCase):
    """End-to-end verification of all 10 daily + 4 support CLI commands in orchestrate_discovery.py."""

    def _run_cli(self, argv: list[str]) -> tuple[int, dict[str, Any]]:
        buf_out = io.StringIO()
        buf_err = io.StringIO()
        with mock.patch("sys.stdout", buf_out), mock.patch("sys.stderr", buf_err):
            code = cli_orch.main([*argv, "--json"])
        raw = buf_out.getvalue().strip()
        payload = json.loads(raw) if raw else {"stderr": buf_err.getvalue()}
        return code, payload

    def test_all_10_daily_and_4_support_cli_commands_including_host_submit_and_checkpoint_resume(self) -> None:
        with tempfile.TemporaryDirectory(prefix="eco_cli14_") as tmp:
            data_dir = Path(tmp) / "watershed_data"
            data_dir.mkdir(parents=True, exist_ok=True)
            with (data_dir / "MOD17_ERA5_stream.csv").open("w", encoding="utf-8", newline="") as fh:
                w = csv.writer(fh)
                w.writerow(["plot_id", "temp_degc", "no3_mg_l"])
                for idx in range(1, 13):
                    for rep in (1, 2):
                        w.writerow([f"P{idx:02d}", f"{8.0 + idx * 0.6 + rep:.2f}", f"{1.2 + idx * 0.15:.3f}"])

            ws_dir = Path(tmp) / "ws_cli" / "_RESEARCH_DISCOVERY"
            mem_dir = Path(tmp) / "_CLI_MEMORY"
            stub_py = _write_e2e_phase_stub(Path(tmp) / "e2e_cli_stub.py")
            stub_cmd = [sys.executable, "-B", str(stub_py)]
            extra_cfg_file = Path(tmp) / "extra_cfg.json"
            extra_cfg_file.write_text(
                json.dumps(
                    {
                        "providers": {
                            "gemini": {"transport": "host_bridge", "model": "gemini-3.1-pro"},
                            "claude": {"model": "opus", "custom_command": stub_cmd},
                            "codex": {"quota_exhausted": True, "custom_command": stub_cmd},
                        }
                    }
                ),
                encoding="utf-8",
            )

            # 1. memory enable / inspect / disable / enable
            c_me, p_me = self._run_cli(["memory", "enable", "--memory-dir", str(mem_dir), "--data-dir", str(data_dir)])
            self.assertEqual(c_me, EXIT_OK)
            self.assertTrue(p_me["enabled"])
            c_mi, p_mi = self._run_cli(["memory", "inspect", "--memory-dir", str(mem_dir)])
            self.assertEqual(c_mi, EXIT_OK)
            self.assertEqual(len(p_mi["table_counts"]), 9)
            c_md, p_md = self._run_cli(["memory", "disable", "--memory-dir", str(mem_dir)])
            self.assertEqual(c_md, EXIT_OK)
            self.assertFalse(p_md["enabled"])
            self._run_cli(["memory", "enable", "--memory-dir", str(mem_dir)])

            # 2. portfolio connect & overview + memory purge
            c_pf, p_pf = self._run_cli(
                [
                    "portfolio",
                    "--memory-dir",
                    str(mem_dir),
                    "--connect",
                    "prj_a,prj_b",
                    "--link-type",
                    "Shared Methodological / Identification Seam",
                ]
            )
            self.assertEqual(c_pf, EXIT_OK)
            conn_id = p_pf["created_connection"]["record_id"]
            c_pfo, p_pfo = self._run_cli(["portfolio", "--memory-dir", str(mem_dir)])
            self.assertEqual(c_pfo, EXIT_OK)
            self.assertEqual(p_pfo["connections_count"], 1)
            c_mp, p_mp = self._run_cli(["memory", "purge", "--memory-dir", str(mem_dir), "--id", conn_id])
            self.assertEqual(c_mp, EXIT_OK)
            self.assertEqual(p_mp["removed_count"], 1)

            # 3. doctor (real subprocess check too!)
            doc_proc = subprocess.run(
                [
                    sys.executable,
                    "-B",
                    str(SCRIPTS_DIR / "orchestrate_discovery.py"),
                    "doctor",
                    "--data-dir",
                    str(data_dir),
                    "--codex-quota-exhausted",
                    "--json",
                ],
                capture_output=True,
                text=True,
                encoding="utf-8",
                check=False,
            )
            self.assertEqual(doc_proc.returncode, EXIT_OK, doc_proc.stderr)
            doc_json = json.loads(doc_proc.stdout)
            self.assertEqual(doc_json["providers"]["codex"]["availability"], Availability.QUOTA_EXHAUSTED.value)

            # 4. start with host_bridge -> runs Phase 0 & 1, pauses at Phase 2 with EXIT_HOST_ACTION_REQUIRED (20)!
            c_st, p_st = self._run_cli(
                [
                    "start",
                    "--data-dir",
                    str(data_dir),
                    "--workspace",
                    str(ws_dir),
                    "--mode",
                    "Quick",
                    "--allow-providers",
                    "gemini,claude,codex",
                    "--gemini-transport",
                    "host_bridge",
                    "--codex-quota-exhausted",
                    "--allow-pilot-scripts",
                    "--memory-dir",
                    str(mem_dir),
                    "--enable-memory",
                    "--config-json",
                    str(extra_cfg_file),
                ]
            )
            self.assertEqual(c_st, EXIT_HOST_ACTION_REQUIRED)
            self.assertEqual(len(p_st["pending_host_packets"]), 1)
            hb_tid = p_st["pending_host_packets"][0]["task_id"]

            # 5. status
            c_stat, p_stat = self._run_cli(["status", "--workspace", str(ws_dir)])
            self.assertEqual(c_stat, EXIT_OK)
            self.assertEqual(len(p_stat["pending_host_packets"]), 1)

            # 6. submit host response + switch gemini transport to agy stub for remaining phases + resume!
            host_prop = (
                '## Host Frozen Proposal\n\nCANDIDATE_BLOCKS_JSON\n```json\n'
                '{"no_new_question_keep": false, "candidate_count": 1, "candidates": ['
                '{"source_idea_id": "C01", "title": "Within-plot nitrate temperature response", '
                '"maturity": "QUESTION", "origin": "POST-DATA", "question": "Does temp shift NO3 within plots?", '
                '"independent_unit": "plot_id", "estimand": "within-plot slope of no3_mg_l on temp_degc", '
                '"mechanism": "Nitrification pulse", "discriminating_prediction": "Positive within-plot slope", '
                '"identifiability": "IDENTIFIABLE", "minimum_viable_test": "Within-plot slope with plot_id permutation", '
                '"negative_control": {"target_threat": "clustering", "unit_of_permutation_or_comparison": "plot_id", "expected_bias_signature": "0"}, '
                '"informative_null_value": "MDE < 0.05 mg L-1"}'
                ']}\n```\n'
            )
            c_sub, _ = self._run_cli(
                [
                    "submit",
                    "--workspace",
                    str(ws_dir),
                    "--task-id",
                    hb_tid,
                    "--text",
                    host_prop,
                    "--model",
                    "gemini-3.1-pro",
                ]
            )
            self.assertEqual(c_sub, EXIT_OK)

            # Update saved PROJECT_CONFIG.json so post-Phase-2 Gemini turns use our offline agy stub
            cfg_saved = json.loads((ws_dir / "00_PROJECT/PROJECT_CONFIG.json").read_text(encoding="utf-8"))
            cfg_saved["gemini_transport"] = "agy"
            cfg_saved["providers"]["gemini"] = {
                "transport": "agy",
                "model": "gemini-3.1-pro",
                "custom_command": stub_cmd,
            }
            (ws_dir / "00_PROJECT/PROJECT_CONFIG.json").write_text(
                json.dumps(cfg_saved, indent=2),
                encoding="utf-8",
            )

            # 7. resume -> completes Phase 2 freeze through Phase 8 synthesis!
            c_res, p_res = self._run_cli(["resume", "--workspace", str(ws_dir)])
            self.assertIn(c_res, {EXIT_OK, EXIT_WAITING_FOR_PI})
            self.assertEqual(p_res["current_phase"], PhaseId.PHASE_8_SYNTHESIS.value)

            # 8. pause & checkpoint + explore + resume --checkpoint (verifying looks never roll back!)
            c_pa, p_pa = self._run_cli(["pause", "--workspace", str(ws_dir), "--reason", "Test pause"])
            self.assertEqual(c_pa, EXIT_OK)
            ckpt_id = p_pa["checkpoint_id"]

            c_ex, p_ex = self._run_cli(["explore", "--workspace", str(ws_dir), "--question", "Q001"])
            self.assertEqual(c_ex, EXIT_OK)
            self.assertEqual(p_ex["question_id"], "Q001")
            self.assertTrue(p_ex["executed"])
            self.assertIn(
                p_ex["outcome_label"],
                {"SURVIVED_PILOT_SCREENING", "INCONCLUSIVE", "CONTRADICTED", "ARTIFACTUAL"},
            )

            looks_before_rb = StateStore(ws_dir).load()["epistemic_ledger_summary"]["total_looks"]
            c_rb, p_rb = self._run_cli(
                ["resume", "--workspace", str(ws_dir), "--checkpoint", ckpt_id, "--advance-to-phase", "3"]
            )
            self.assertIn(c_rb, {EXIT_OK, EXIT_WAITING_FOR_PI})
            self.assertGreaterEqual(p_rb["epistemic_ledger_summary"]["total_looks"], looks_before_rb)

            # 9. disagreements + falsify
            c_dis, p_dis = self._run_cli(["disagreements", "--workspace", str(ws_dir)])
            self.assertEqual(c_dis, EXIT_OK)
            self.assertIn("unresolved_disagreements", p_dis)

            c_fal, p_fal = self._run_cli(
                [
                    "falsify",
                    "--workspace",
                    str(ws_dir),
                    "--question",
                    "Q001",
                    "--prepare-review-handoff",
                    "--human-authorized",
                ]
            )
            self.assertIn(c_fal, {EXIT_OK, EXIT_WAITING_FOR_PI})
            self.assertTrue(p_fal["review_handoff_emitted"])

            # 10. Raise a pending Decision A and settle via CLI 'decide'
            st_live = StateStore(ws_dir).load()
            prior_pending = len(
                [d for d in st_live.get("pending_pi_decisions", []) if d.get("status", "PENDING") == "PENDING"]
            )
            gov = PIGovernance(ws_dir)
            dec_rec, _ = gov.raise_decision(
                st_live,
                category=DecisionCategory.DECISION_A,
                summary="Verify stream sampler intake depth.",
                questions_for_pi=["Was intake fixed 10 cm above streambed?"],
                options=[{"option_id": "Opt_Yes", "label": "Yes 10cm", "description": "Proceed"}],
                question_ids=["Q001"],
            )
            c_dec, p_dec = self._run_cli(
                [
                    "decide",
                    "--workspace",
                    str(ws_dir),
                    "--decision-id",
                    dec_rec.decision_id,
                    "--reply",
                    "Yes, fixed at 10 cm above bed across all 12 plots.",
                    "--reply-source",
                    "DIRECT_TERMINAL",
                ]
            )
            self.assertEqual(c_dec, EXIT_OK)
            self.assertEqual(p_dec["remaining_pending_count"], prior_pending)

            # 11. select Q001 -> settles any remaining Decision B/F and freezes 24-section RESEARCH_DESIGN_v01.md
            c_sel, p_sel = self._run_cli(
                [
                    "select",
                    "--workspace",
                    str(ws_dir),
                    "--questions",
                    "Q001",
                    "--reply",
                    "Approve Q001 for Phase 9 formal design.",
                ]
            )
            self.assertEqual(c_sel, EXIT_OK)
            self.assertEqual(p_sel["research_design"]["version"], "v01")
            self.assertEqual(len(StateStore(ws_dir).load().get("pending_pi_decisions", [])), 0)

            # 12. handoff -> builds clean allow-listed RESEARCH_HANDOFF.zip (hop=2 after falsify review handoff!)
            c_ho, p_ho = self._run_cli(
                [
                    "handoff",
                    "--workspace",
                    str(ws_dir),
                    "--human-authorized",
                    "--hop",
                    "2",
                    "--new-info",
                    "PI settled Decision A and approved Q001 Phase 9 formal design.",
                ]
            )
            self.assertEqual(c_ho, EXIT_OK)
            self.assertEqual(p_ho["project_status"], ProjectStatus.COMPLETED.value)
            self.assertTrue((ws_dir / "09_HANDOFF/RESEARCH_HANDOFF.zip").is_file())


class TestRound1CrossReviewRegressions(unittest.TestCase):
    """Hard regression tests for all P0 and key P1 defects from Round 1 Non-Author Cross-Reviews (#32, #33)."""

    def test_r1_claude_7_files_safeguards_packets_templates_and_ref14(self) -> None:
        # 1. C-P0-1: may_confirm fails CLOSED on PRE-DATA lacking explicit registration + PI attestation
        pre_unattested = safeguards.may_confirm(
            question={
                "question_id": "Q_PRE_FAKE",
                "origin": "PRE-DATA",
                "estimand_version": 1,
                "identifiability": "IDENTIFIABLE",
            },
            test_run={
                "test_id": "T_HOLD",
                "partition": "independent",
                "estimand_version": 1,
                "plan_revision": 1,
                "run_revision": 2,
                "identifiability": "IDENTIFIABLE",
                "data_lineage_ids": ["ext_ds"],
                "key_variables": ["gpp"],
                "error_source_check": "PASS",
                "decision_result": "SUPPORTS",
            },
        )
        self.assertFalse(pre_unattested.permitted)
        self.assertTrue(
            {"pre_data_registered_before_look", "pi_attested_pre_data"} & set(pre_unattested.failed_checks)
        )

        # 2. C-P0-2 & C-P1-1: may_confirm handles LedgerStore's result_visible/task_id, PHASE1_STRUCTURE_ONLY_SCAN,
        # crash reruns (distinct_visible_results=0), and derive_holdout_state() registered_families/latest_script_sha256
        with tempfile.TemporaryDirectory(prefix="eco_r1_mc_") as tmp:
            ws = Path(tmp) / "_RESEARCH_DISCOVERY"
            ledgers = LedgerStore(ws)
            ledgers.append_look(
                kind="PHASE1_STRUCTURE_ONLY_SCAN",
                partition="raw_headers_only",
                variables=[],
                data_lineage_ids=["flux.csv"],
                result_visible=False,
                state_revision=1,
            )
            # Pre-launch look of a crashed holdout attempt (result_visible=False, task_id='T_CONF_1')
            ledgers.append_look(
                kind="CONFIRMATORY_RUN",
                partition="holdout",
                variables=["gpp"],
                data_lineage_ids=["holdout"],
                task_id="T_CONF_1",
                result_visible=False,
                state_revision=3,
            )
            ledgers.append_holdout_event(
                action="LOCK_HOLDOUT",
                status=HoldoutStatus.LOCKED.value,
                unit_column="plot_id",
            )
            ledgers.append_holdout_event(
                action="OPEN_HOLDOUT",
                status=HoldoutStatus.OPENED.value,
                question_ids=["Q001"],
                script_sha256="sha_exact_v1",
                decision_id="DEC-001",
                distinct_visible_results=0,
            )
            derived_hold = ledgers.derive_holdout_state()
            derived_hold["decision_f_approved"] = True
            mc_crash_ok = safeguards.may_confirm(
                question={"question_id": "Q001", "origin": "POST-DATA", "estimand_version": 1, "identifiability": "IDENTIFIABLE"},
                test_run={
                    "test_id": "T_CONF_1",
                    "partition": "holdout",
                    "estimand_version": 1,
                    "plan_revision": 2,
                    "run_revision": 4,
                    "identifiability": "IDENTIFIABLE",
                    "data_lineage_ids": ["holdout"],
                    "key_variables": ["gpp"],
                    "error_source_check": "PASS",
                    "decision_result": "SUPPORTS",
                    "script_sha256": "sha_exact_v1",
                },
                holdout_opening=derived_hold,
                looks_ledger=ledgers.read_all("looks"),
            )
            self.assertTrue(mc_crash_ok.permitted, mc_crash_ok.failed_checks)

        # 3. C-P0-3: check_idea_conservation rejects fabricated source IDs and empty parsed_source_ideas
        with self.assertRaises(ConservationError):
            safeguards.check_idea_conservation(
                [{"source_idea_id": "claude:C01"}],
                [{"question_id": "Q001", "source_idea_ids": ["claude:C01", "codex:C99_FABRICATED"]}],
                raise_on_error=True,
            )
        with self.assertRaises(ConservationError):
            safeguards.check_idea_conservation(
                [],
                [{"question_id": "Q001", "source_idea_ids": []}],
                raise_on_error=True,
            )

        # 4. C-P0-4, C-P0-5, C-P1-4, C-P1-5: packets path scrubber, artifacts noun, warnings, and Phase 7 keys
        priv_home = "C:" + "\\Users\\" + "researcher\\PrivateReserveStudy"
        f_brief = build_facts_only_brief(
            design_facts={
                "note": f"Compare mg/L and g/m2/yr across /data/flux_a and /opt/model/b. Archeological artifacts excluded. {priv_home}"
            },
            discovery_profiles=[
                {
                    "file_name": "flux.csv",
                    "partition": "discovery",
                    "row_count": 20,
                    "warnings": ["Column 'no3' has 7 unparsed censoring tokens '<0.05'"],
                }
            ],
            provenance={},
        )
        self.assertIn("Compare mg/L and g/m2/yr", f_brief)
        self.assertIn("Archeological artifacts excluded", f_brief)
        self.assertNotIn("[classification withheld]", f_brief)
        self.assertNotIn("PrivateReserveStudy", f_brief)
        self.assertIn("censoring tokens", f_brief)

        p7_live = build_phase7_allowlist_packet(
            q_record={
                "question_id": "Q001",
                "question_text": "Does within-plot warming attenuate respiration?",
                "origin": "POST-DATA",
                "estimand_id": "EST_001",
                "estimand": "within-plot slope b_W",
                "estimand_version": 1,
                "independent_unit": "plot_id",
                "mechanism_summary": "Microbial thermal enzyme acclimation",
                "prediction_wedge": "b_W drops >35% after Year 3",
                "identifiability": "IDENTIFIABLE",
            },
            facts_brief="9 discovery plots.",
            tests_in_family=[],
            clean_code_map={},
            looks_summary={"total_looks": 2},
        )
        self.assertIn("Does within-plot warming attenuate respiration?", p7_live)
        self.assertIn("within-plot slope b_W", p7_live)
        self.assertIn("Microbial thermal enzyme acclimation", p7_live)

        # 5. C-P1-2 & C-P1-3: row-shuffle mentioning 'whole plot_id' rejected; G3=FAIL -> STOP; NOT_APPLICABLE gate ok
        ok_nc, _ = safeguards.validate_pilot_spec_15(
            {
                "test_id": "T1",
                "question_id": "Q1",
                "hypothesis": "H1",
                "competing_explanations": ["H0", "H1"],
                "expected_observations": {"H0": "flat", "H1": "up"},
                "primary_metric": "slope",
                "data_requirements": ["flux.csv"],
                "negative_control": {
                    "target_threat": "clustering",
                    "unit_of_permutation_or_comparison": "permute row labels across whole plot_id table",
                    "expected_bias_signature": "0",
                },
                "validation_design": "within-plot",
                "resource_cost": "1s",
                "stop_condition": "null",
                "parent_test_id": None,
                "partition": "discovery",
                "estimand_version": 1,
                "decision_rule": "p < 0.05",
            },
            study_independent_unit="plot_id",
        )
        self.assertFalse(ok_nc)

        g3_fail = safeguards.evaluate_phase8_hard_gates(
            {"G1": "PASS", "G2": "PASS", "G3": "FAIL", "G4": "PASS"},
            phase7_completed_for_estimand=True,
            existing_study_gate="NOT_APPLICABLE",
        )
        self.assertEqual(g3_fail["recommended_verdict"], CandidateVerdict.STOP.value)

        # 6. C-P0-6, C-P1-8, C-P1-9: templates/independent-discovery-12.md, pi-decision-brief.md, and references/14
        tmpl12 = (REPO_ROOT / "templates/independent-discovery-12.md").read_text(encoding="utf-8")
        self.assertIn("CANDIDATE_BLOCKS_JSON", tmpl12)
        with tempfile.TemporaryDirectory(prefix="eco_r1_t12_") as tmp:
            d_dir = Path(tmp) / "d"
            d_dir.mkdir()
            wm = WorkspaceManager(d_dir)
            ledgers = LedgerStore(wm.workspace_root)
            store = StateStore(wm.workspace_root, ledgers=ledgers)
            ctrl = PhaseController(wm, store, ledgers, AdapterRegistry({}, workspace_root=wm.workspace_root))
            # Even when the template text is filled with 2 candidates, parser extracts >=2 candidates (not C00_KEEP!)
            filled_12 = re.sub(
                r"CANDIDATE_BLOCKS_JSON.*",
                'CANDIDATE_BLOCKS_JSON\n```json\n{"no_new_question_keep": false, "candidate_count": 2, "candidates": ['
                '{"source_idea_id": "C01", "title": "Idea 1", "question": "Q1?", "independent_unit": "plot_id", "estimand": "e1", "discriminating_prediction": "p1"},'
                '{"source_idea_id": "C02", "title": "Idea 2", "question": "Q2?", "independent_unit": "plot_id", "estimand": "e2", "discriminating_prediction": "p2"}'
                ']}\n```\n',
                tmpl12,
                flags=re.DOTALL,
            )
            parsed_t12 = ctrl._parse_single_proposal_text("claude", 1, filled_12)
            self.assertGreaterEqual(len(parsed_t12), 2)
            self.assertTrue(all(p.get("disposition") != "NO_NEW_QUESTION_KEEP" for p in parsed_t12))

        tmpl_pi = (REPO_ROOT / "templates/pi-decision-brief.md").read_text(encoding="utf-8")
        for req_sec in REQUIRED_BRIEF_SECTIONS_8:
            self.assertIn(req_sec, tmpl_pi)

        ref14_txt = (REPO_ROOT / "references/14-autonomous-orchestration.md").read_text(encoding="utf-8").lower()
        self.assertTrue("field" in ref14_txt or "现场" in ref14_txt)

    def test_r1_group_a_core_store_holdout_canonicalization_chinese_dirs_and_recovery(self) -> None:
        # 1. A-P0-3: AgentResult.succeeded rejects empty or whitespace-only output_text
        empty_res = AgentResult(
            task_id="T1",
            agent_name="claude",
            family="claude",
            status="COMPLETED",
            output_text="   \n  ",
            exit_code=0,
            requested_model="opus",
            reported_model="claude-opus-5-6",
            transport="cli",
            context_kind="FRESH_PROCESS",
            file_reach="NONE",
        )
        self.assertFalse(empty_res.succeeded)

        with tempfile.TemporaryDirectory(prefix="eco_r1_ga_") as tmp:
            # 2. A-P0-14: Sibling Chinese directories '样地一' and '样地二' must NEVER collide in resolve_default_workspace!
            dir_cn_1 = Path(tmp) / "样地一"
            dir_cn_2 = Path(tmp) / "样地二"
            dir_cn_1.mkdir()
            dir_cn_2.mkdir()
            ws_cn_1 = resolve_default_workspace(dir_cn_1)
            ws_cn_2 = resolve_default_workspace(dir_cn_2)
            self.assertNotEqual(ws_cn_1, ws_cn_2)

            # 3. A-P0-5: Mixed-case Site_ID vs site_id AND '1' vs '1.0' / 'S01' vs 's01' canonical holdout split
            split_dir = Path(tmp) / "canonical_split"
            split_dir.mkdir()
            t_a = split_dir / "table_a.csv"
            t_b = split_dir / "table_b.csv"
            rows_a = ["site_id,x"] + [f"{i},10" for i in range(1, 6)] + [f"S0{i},10" for i in range(6, 11)]
            rows_b = ["Site_ID,y"] + [f"{i}.0,20" for i in range(1, 6)] + [f"s0{i},20" for i in range(6, 11)]
            t_a.write_text("\n".join(rows_a) + "\n", encoding="utf-8")
            t_b.write_text("\n".join(rows_b) + "\n", encoding="utf-8")

            wm = WorkspaceManager(split_dir)
            wm.ensure_base()
            sp = wm.plan_and_materialize_holdout_split(
                tabular_relpaths=["table_a.csv", "table_b.csv"],
                unit_column="site_id",
                holdout_fraction=0.3,
                min_total_units=8,
                seed=7,
            )
            self.assertEqual(sp["status"], HoldoutStatus.LOCKED.value)
            self.assertEqual(sp["total_units"], 10)  # 1/1.0 and S06/s06 unified to 10 physical units, NOT 20!
            self.assertEqual(sp["unsplittable_files"], [])
            # Verify canonical unit sets across discovery table_a and table_b match 100%
            part_dir = wm.workspace_root / "_internal" / "partitions" / "discovery"

            def _canon_u(val: str) -> str:
                v = val.strip().lower()
                return v[:-2] if v.endswith(".0") and v[:-2].isdigit() else v

            with (part_dir / "table_a.csv").open("r", encoding="utf-8") as fa:
                u_a = {_canon_u(r["site_id"]) for r in csv.DictReader(fa)}
            with (part_dir / "table_b.csv").open("r", encoding="utf-8") as fb:
                u_b = {_canon_u(r["Site_ID"]) for r in csv.DictReader(fb)}
            self.assertEqual(u_a, u_b)

            # 4. A-P0-7 & A-P0-8: Checkpoint rollback to Phase 1 after Phase 3 provenance does NOT brick INV-08;
            # and Phase 2 TIMEOUT agent later succeeding in Phase 7 does NOT crash INV-04!
            ws_rec = Path(tmp) / "ws_rec" / "_RESEARCH_DISCOVERY"
            ledgers = LedgerStore(ws_rec)
            store = StateStore(ws_rec, ledgers=ledgers)
            st = store.initialize(project_name="v01")
            st["current_phase"] = PhaseId.PHASE_1_DATA_AUDIT.value
            st["project_status"] = ProjectStatus.DATA_AUDIT.value
            ckpt_p1 = store.create_checkpoint(st, label="phase1_snap")

            # Advance to Phase 3 and record provenance
            st["current_phase"] = PhaseId.PHASE_3_CONSOLIDATION.value
            st["candidate_questions"] = [{"question_id": "Q001", "estimand_version": 1}]
            ledgers.append_provenance(source_id="claude:C01", agent="claude", mapped_question_ids=["Q001"])
            store.save(st)

            # Roll back to Phase 1 checkpoint -> must NOT raise StateInvariantError (INV-08)!
            restored_p1 = store.recover_from_crash_or_checkpoint(checkpoint_id=ckpt_p1["checkpoint_id"])
            self.assertEqual(restored_p1["current_phase"], PhaseId.PHASE_1_DATA_AUDIT.value)

            # Phase 2 TIMEOUT agent (sha256=None in Cycle 1) later succeeds in Phase 7 (outputs>=1) -> valid under INV-04!
            restored_p1["available_agents"] = {
                "claude": {"availability": Availability.AVAILABLE.value, "outputs": 1}
            }
            restored_p1["frozen_proposals"]["proposals"] = {
                "claude": {"status": "ABSENT", "reason": "TIMEOUT", "sha256": None}
            }
            restored_p1["unresolved_disagreements"] = [
                {"question_id": "Q001", "agent_positions": {"claude": "CONTESTED_FATAL_RAISED"}}
            ]
            store.save(restored_p1)

    def test_r1_group_a_adapters_and_phases_anti_false_go_and_protocol_quarantine(self) -> None:
        with tempfile.TemporaryDirectory(prefix="eco_r1_phases_") as tmp:
            # 1. A-P0-3: Empty stdout or error envelope without result/response -> succeeded=False, output_text=None
            bad_stub = Path(tmp) / "bad_cli.py"
            bad_stub.write_text(
                "import os, sys\n"
                "m = os.environ.get('BAD_MODE', 'empty')\n"
                "if m == 'agy_err_env':\n"
                "    sys.stdout.write('{\"is_error\": true, \"error\": \"backend fault\"}\\n')\n"
                "elif m == 'claude_no_res':\n"
                "    sys.stdout.write('{\"type\": \"error\", \"message\": \"bad\"}\\n')\n"
                "sys.exit(0)\n",
                encoding="utf-8",
            )
            b_cmd = [sys.executable, "-B", str(bad_stub)]
            ws = Path(tmp) / "ws_bad" / "_RESEARCH_DISCOVERY"
            ws.mkdir(parents=True)
            reg = AdapterRegistry(
                {
                    "allow_providers": "gemini,claude",
                    "providers": {
                        "gemini": {"transport": "agy", "model": "gemini-3.1-pro", "custom_command": b_cmd},
                        "claude": {"model": "opus", "custom_command": b_cmd},
                    },
                },
                workspace_root=ws,
            )
            dummy_task = AgentTask(
                task_id="T_BAD",
                agent_name="claude",
                role="TEST",
                phase="PHASE_2_INDEPENDENT_DISCOVERY",
                packet_text="hello",
                packet_sha256=sha256_text("hello"),
                staging_dir=ws,
            )
            old_bm = os.environ.get("BAD_MODE")
            try:
                os.environ["BAD_MODE"] = "empty"
                r_empty = reg.run_task("claude", dummy_task)
                self.assertFalse(r_empty.succeeded)
                self.assertIsNone(r_empty.output_text)

                os.environ["BAD_MODE"] = "claude_no_res"
                r_nores = reg.run_task("claude", dummy_task)
                self.assertFalse(r_nores.succeeded)
                self.assertIsNone(r_nores.output_text)

                os.environ["BAD_MODE"] = "agy_err_env"
                r_agy_err = reg.run_task("gemini", dummy_task)
                self.assertFalse(r_agy_err.succeeded)
                self.assertIsNone(r_agy_err.output_text)
            finally:
                if old_bm is None:
                    os.environ.pop("BAD_MODE", None)
                else:
                    os.environ["BAD_MODE"] = old_bm

            # 2. A-P0-6 + B-P1-19: Holdout-only sentinel value, tabular .txt logger rows, and % comparative conclusions
            # must NEVER leak into Phase 1 FACTS_ONLY_BRIEF.md!
            data_dir = Path(tmp) / "leak_check_study"
            data_dir.mkdir()
            (data_dir / "protocol.md").write_text(
                "Randomized block experiment across 12 plots and 4 blocks.\n"
                "Warming plots had 40% less biomass than control plots.\n",
                encoding="utf-8",
            )
            (data_dir / "logger_raw.txt").write_text(
                "plot_id\ttreatment\tflux_val\nP01\tcontrol\t3.4192\nP02\twarming\t5.8821\n",
                encoding="utf-8",
            )
            with (data_dir / "measurements.csv").open("w", encoding="utf-8", newline="") as fh:
                w = csv.writer(fh)
                w.writerow(["plot_id", "resp_val"])
                for idx in range(1, 13):
                    # First determine which plots land in holdout under default seed, or plant unique per-plot sentinels!
                    w.writerow([f"P{idx:02d}", f"{10000 + idx * 111}.77"])

            wm = WorkspaceManager(data_dir)
            ledgers = LedgerStore(wm.workspace_root)
            store = StateStore(wm.workspace_root, ledgers=ledgers)
            ctrl = PhaseController(wm, store, ledgers, AdapterRegistry({}, workspace_root=wm.workspace_root))
            out0 = ctrl.run_phase_0(None, {})
            out1 = ctrl.run_phase_1(out0["state"], {})
            self.assertEqual(out1["exit_code"], EXIT_OK)
            brief_p1 = (wm.workspace_root / "01_DATA_ASSETS/FACTS_ONLY_BRIEF.md").read_text(encoding="utf-8")
            self.assertNotIn("40% less biomass", brief_p1)
            self.assertNotIn("3.4192", brief_p1)
            sealed_p1 = json.loads(
                (wm.workspace_root / "_internal/partitions/holdout_sealed.json").read_text(encoding="utf-8")
            )
            for h_unit in sealed_p1["holdout_units"]:
                # Extract plot index and verify neither the holdout unit ID nor its unique value appears in brief!
                p_num = int(re.sub(r"\D+", "", h_unit))
                sentinel_val = f"{10000 + p_num * 111}.77"
                self.assertNotIn(sentinel_val, brief_p1)

            # 3. A-P0-1 & A-P0-4: Unparseable Phase 7 prose -> CANNOT_DETERMINE (blocks GO);
            # 'No FAIL_FATAL issues found' does NOT mark FAIL_FATAL; 'UNIDENTIFIABLE: confounded' fails G3!
            unparsed_checks = ctrl._parse_and_classify_phase7_checks("I cannot evaluate this packet without raw logs.")
            self.assertTrue(
                all(v["outcome"] == FalsificationCheckOutcome.CANNOT_DETERMINE.value for v in unparsed_checks.values())
            )
            negated_fatal = ctrl._parse_and_classify_phase7_checks("Summary: No FAIL_FATAL issues found in review.")
            self.assertTrue(
                all(v["outcome"] != FalsificationCheckOutcome.FAIL_FATAL.value for v in negated_fatal.values())
            )

            gates_unid, verd_unid = ctrl._evaluate_question_hard_gates(
                {
                    "question_id": "Q_UNID",
                    "estimand": "confounded slope",
                    "independent_unit": "plot_id",
                    "identifiability": "UNIDENTIFIABLE: treatment confounded with site",
                    "estimand_version": 1,
                    "falsification_completed": True,
                    "falsified_estimand_version": 1,
                    "falsification_checks": {
                        k: {"outcome": "PASS", "reason": "ok"} for k in unparsed_checks
                    },
                }
            )
            self.assertEqual(gates_unid["G3"], GateStatus.FAIL.value)
            self.assertNotEqual(verd_unid, CandidateVerdict.GO.value)

    def test_r1_group_b_pilot_no_json_pi_refusal_raw_tamper_persistence_and_handoff_zip_privacy(self) -> None:
        with tempfile.TemporaryDirectory(prefix="eco_r1_gb_") as tmp:
            data_dir = Path(tmp) / "gb_study"
            data_dir.mkdir()
            f_main = data_dir / "plots.csv"
            f_extra = data_dir / "extra.csv"
            f_main.write_text(
                "\n".join(["plot_id,x,y"] + [f"P{i:02d},{i},{i * 2}" for i in range(1, 13)]) + "\n",
                encoding="utf-8",
            )
            f_extra.write_text("plot_id,z\nP01,1\n", encoding="utf-8")

            wm = WorkspaceManager(data_dir)
            wm.ensure_base()
            base_fp = wm.fingerprint_raw_assets()
            split = wm.plan_and_materialize_holdout_split(
                tabular_relpaths=["plots.csv"],
                unit_column="plot_id",
                seed=11,
            )
            ledgers = LedgerStore(wm.workspace_root)
            ledgers.append_holdout_event(
                action="LOCK_HOLDOUT",
                status=HoldoutStatus.LOCKED.value,
                unit_column="plot_id",
                discovery_manifest_sha256=split["discovery_manifest_sha256"],
                holdout_units_sha256=split["holdout_units_sha256"],
            )
            store = StateStore(wm.workspace_root, ledgers=ledgers)
            st = store.initialize(project_name="v01")
            st["candidate_questions"] = [
                {
                    "question_id": "Q001",
                    "origin": "POST-DATA",
                    "estimand_version": 1,
                    "independent_unit": "plot_id",
                    "identifiability": "IDENTIFIABLE",
                    "verdict": "GO",
                    "falsification_completed": True,
                    "falsified_estimand_version": 1,
                    "gates_g1_g4": {"G1": "PASS", "G2": "PASS", "G3": "PASS", "G4": "PASS"},
                }
            ]
            store.save(st)
            runner = PilotRunner(wm, store, ledgers=ledgers)

            # 1. B-P0-1: Exit-0 pilot script printing plain 'done' (no structured decision_result) -> INCONCLUSIVE, never SUPPORTS!
            spec_plain = {
                "test_id": "T_PLAIN_STDOUT",
                "question_id": "Q001",
                "hypothesis": "x -> y",
                "competing_explanations": ["H0", "H1"],
                "expected_observations": {"H0": "0", "H1": "+"},
                "primary_metric": "r",
                "data_requirements": ["plots.csv"],
                "negative_control": {
                    "target_threat": "clustering",
                    "unit_of_permutation_or_comparison": "plot_id",
                    "expected_bias_signature": "0",
                },
                "validation_design": "discovery",
                "resource_cost": "1s",
                "stop_condition": "null",
                "parent_test_id": None,
                "partition": "discovery",
                "estimand_version": 1,
                "decision_rule": "p < 0.05",
            }
            res_plain = runner.run_pilot(
                st,
                spec_plain,
                script_source="print('done without structured json')\n",
                script_execution_authorized=True,
                baseline_raw_manifest=base_fp,
            )
            self.assertNotEqual(res_plain["decision_result"], "SUPPORTS")
            self.assertEqual(res_plain["outcome_label"], "INCONCLUSIVE")

            # 2. B-P0-2: Refused Decision F ('No, HOLD') and select with unlock_holdout=False MUST NOT unlock holdout or freeze design!
            gov = PIGovernance(wm.workspace_root, state_store=store, ledgers=ledgers)
            dec_f_refused, _ = gov.raise_decision(
                st,
                category=DecisionCategory.DECISION_F,
                summary="Enter Phase 9?",
                questions_for_pi=["Approve Q001 for Phase 9 and holdout?"],
                options=[
                    {"option_id": "Option_Approve", "label": "Approve", "description": "Freeze design"},
                    {"option_id": "Option_HOLD", "label": "HOLD", "description": "Do not freeze"},
                ],
                question_ids=["Q001"],
            )
            gov.record_decision_reply(
                st,
                decision_id=dec_f_refused.decision_id,
                reply_text="No, HOLD for now; do not freeze design or open holdout.",
                chosen_option="Option_HOLD",
            )
            packager = HandoffPackager(wm, store, ledgers=ledgers)
            with self.assertRaises((PIDecisionValidationError, OrchestrationError)):
                packager.generate_research_design_suite(st, question_ids=["Q001"], require_decision_f=True)

            # Select Q001 with unlock_holdout=False -> allows design freeze, but STILL blocks holdout opening!
            gov.select_questions_for_phase9(
                st,
                question_ids=["Q001"],
                reply_text="Approve Q001 design text only; do NOT unlock holdout yet.",
                unlock_holdout=False,
            )
            hold_try = copy.deepcopy(spec_plain)
            hold_try["test_id"] = "T_HOLD_BLOCKED"
            hold_try["partition"] = "holdout"
            with self.assertRaises(HoldoutViolationError):
                runner.run_pilot(
                    st,
                    hold_try,
                    script_source="import json\nprint(json.dumps({'status':'COMPLETED','decision_result':'SUPPORTS'}))\n",
                    script_execution_authorized=True,
                    allow_holdout_after_decision_f=True,
                )

            # 3. B-P0-3, B-P1-4 & B-P0-5: register_pilot_plan script_sha256 lock + 2-question holdout family + 2-unit built-in INCONCLUSIVE
            st["candidate_questions"].append(
                {
                    "question_id": "Q002",
                    "origin": "POST-DATA",
                    "estimand_version": 1,
                    "independent_unit": "plot_id",
                    "identifiability": "IDENTIFIABLE",
                    "verdict": "GO",
                    "falsification_completed": True,
                    "falsified_estimand_version": 1,
                    "gates_g1_g4": {"G1": "PASS", "G2": "PASS", "G3": "PASS", "G4": "PASS"},
                }
            )
            store.save(st)

            conf_code_q1 = (
                "import csv, json\n"
                "rows = list(csv.DictReader(open('plots.csv', encoding='utf-8')))\n"
                "assert len(rows) > 0\n"
                "units = sorted({r['plot_id'] for r in rows})\n"
                "print(json.dumps({'status':'COMPLETED','decision_result':'SUPPORTS','p_value':0.008,"
                "'n_rows':len(rows),'n_units':len(units),'data_rows_evaluated':len(rows),"
                "'metrics':{'p_value':0.008,'effect':0.61,'n_rows':len(rows),'n_units':len(units),'data_rows_evaluated':len(rows)},"
                "'error_source_check':'PASS'}))\n"
            )
            conf_code_q2 = (
                "import csv, json\n"
                "rows = list(csv.DictReader(open('plots.csv', encoding='utf-8')))\n"
                "assert len(rows) > 0\n"
                "units = sorted({r['plot_id'] for r in rows})\n"
                "print(json.dumps({'status':'COMPLETED','decision_result':'SUPPORTS','p_value':0.019,"
                "'n_rows':len(rows),'n_units':len(units),'data_rows_evaluated':len(rows),"
                "'metrics':{'p_value':0.019,'effect':0.54,'n_rows':len(rows),'n_units':len(units),'data_rows_evaluated':len(rows)},"
                "'error_source_check':'PASS'}))\n"
            )
            hold_q1 = copy.deepcopy(spec_plain)
            hold_q1["test_id"] = "T_FAM_HOLD_Q1"
            hold_q1["question_id"] = "Q001"
            hold_q1["partition"] = "holdout"
            hold_q2 = copy.deepcopy(spec_plain)
            hold_q2["test_id"] = "T_FAM_HOLD_Q2"
            hold_q2["question_id"] = "Q002"
            hold_q2["partition"] = "holdout"

            reg_q1 = runner.register_pilot_plan(
                st,
                hold_q1,
                script_source=conf_code_q1,
                allow_holdout_after_decision_f=True,
            )
            reg_q2 = runner.register_pilot_plan(
                st,
                hold_q2,
                script_source=conf_code_q2,
                allow_holdout_after_decision_f=True,
            )
            gov.select_questions_for_phase9(
                st,
                question_ids=["Q001", "Q002"],
                reply_text="Approve Q001 and Q002 holdout family together and unlock holdout.",
                unlock_holdout=True,
            )
            # Tampered script after register_pilot_plan MUST fail with HoldoutViolationError!
            with self.assertRaises(HoldoutViolationError):
                runner.run_pilot(
                    st,
                    hold_q1,
                    script_source=conf_code_q1 + "# post-registration tamper\n",
                    script_execution_authorized=True,
                    allow_holdout_after_decision_f=True,
                    baseline_raw_manifest=base_fp,
                )
            # Matching registered scripts succeed for BOTH Q001 and Q002 in the 2-question holdout family!
            r_hq1 = runner.run_pilot(
                st,
                hold_q1,
                script_source=conf_code_q1,
                script_execution_authorized=True,
                allow_holdout_after_decision_f=True,
                baseline_raw_manifest=base_fp,
            )
            self.assertEqual(r_hq1["outcome_label"], "CONFIRMED_WITHIN_SCOPE")
            self.assertLess(reg_q1["plan_revision"], r_hq1["run_revision"])

            r_hq2 = runner.run_pilot(
                st,
                hold_q2,
                script_source=conf_code_q2,
                script_execution_authorized=True,
                allow_holdout_after_decision_f=True,
                baseline_raw_manifest=base_fp,
            )
            self.assertEqual(r_hq2["outcome_label"], "CONFIRMED_WITHIN_SCOPE")
            self.assertLess(reg_q2["plan_revision"], r_hq2["run_revision"])
            self.assertEqual(ledgers.derive_holdout_state()["status"], HoldoutStatus.SPENT.value)

            # Built-in pilot on a 2-unit dataset -> INCONCLUSIVE (never SURVIVED_PILOT_SCREENING!)
            tiny_dir = Path(tmp) / "tiny_2unit"
            tiny_dir.mkdir()
            (tiny_dir / "tiny.csv").write_text(
                "plot_id,x,y\nP01,1,2\nP01,2,4\nP01,3,6\nP02,10,20\nP02,20,40\nP02,30,60\n",
                encoding="utf-8",
            )
            wm_tiny = WorkspaceManager(tiny_dir)
            wm_tiny.ensure_base()
            wm_tiny.plan_and_materialize_holdout_split(tabular_relpaths=["tiny.csv"], unit_column="plot_id", min_total_units=8)
            led_tiny = LedgerStore(wm_tiny.workspace_root)
            st_tiny_store = StateStore(wm_tiny.workspace_root, ledgers=led_tiny)
            st_tiny = st_tiny_store.initialize(project_name="v01")
            st_tiny["candidate_questions"] = [{"question_id": "Q001", "origin": "POST-DATA", "estimand_version": 1, "independent_unit": "plot_id"}]
            st_tiny_store.save(st_tiny)
            run_tiny = PilotRunner(wm_tiny, st_tiny_store, ledgers=led_tiny)
            spec_tiny = copy.deepcopy(spec_plain)
            spec_tiny["test_id"] = "T_TINY_BUILTIN"
            spec_tiny["data_requirements"] = ["tiny.csv"]
            res_tiny = run_tiny.run_pilot(st_tiny, spec_tiny, script_source=None, script_execution_authorized=True)
            self.assertEqual(res_tiny["outcome_label"], "INCONCLUSIVE")

            # 4. B-P0-7 & B-P0-8: Unapproved row-level figure data (30 rows with plot_id, no lat/lon) & PRIVATE cross-project memory omitted from ZIP!
            priv_secret = "CONFIDENTIAL_PRIVATE_SITE_NOTE_9941"
            st["candidate_questions"].append(
                {
                    "question_id": "Q_MEM_PRIV",
                    "source": "MEMORY",
                    "confidentiality": "PRIVATE",
                    "source_project_id": "PRJ_OLD_PRIVATE",
                    "statement": priv_secret,
                    "estimand_version": 1,
                }
            )
            store.save(st)
            (wm.workspace_root / "07_DECISION_SYNTHESIS").mkdir(parents=True, exist_ok=True)
            (wm.workspace_root / "07_DECISION_SYNTHESIS" / "MEMORY_CROSS_NOTE.md").write_text(
                f"Prior note: {priv_secret}\n",
                encoding="utf-8",
            )
            mem_gb = LongTermMemory(Path(tmp) / "gb_mem", data_dir=data_dir, enabled=True)
            mem_gb.append_record(
                "research_assets",
                {
                    "project_id": "PRJ_OLD_SHARED_RAW",
                    "confidentiality": "PROJECT_ONLY",
                    "manifest_sha256": base_fp["manifest_sha256"],
                    "file_hashes": [m["sha256"] for m in base_fp["files"].values()],
                    "row_count": 13,
                    "unit_ids": [f"P{i:02d}" for i in range(1, 13)],
                    "looks_taken": 2,
                },
            )
            packager_mem = HandoffPackager(wm, store, ledgers=ledgers)

            row_fig = wm.workspace_root / "05_PILOT_EXPERIMENTS" / "figures" / "FIG003_ROWLEVEL"
            row_fig.mkdir(parents=True, exist_ok=True)
            (row_fig / "figure.svg").write_text("<svg/>", encoding="utf-8")
            (row_fig / "data.csv").write_text(
                "\n".join(["plot_id,day,resp_y"] + [f"P{(i % 9)+1:02d},{i},1.23" for i in range(1, 35)]) + "\n",
                encoding="utf-8",
            )
            (row_fig / "plot.py").write_text("x = 1\n", encoding="utf-8")
            (row_fig / "caption.md").write_text("Row-level plot.\n", encoding="utf-8")
            (row_fig / "statistics.csv").write_text("n\n34\n", encoding="utf-8")
            (row_fig / "conclusion.md").write_text("Note.\n", encoding="utf-8")

            z_res = packager_mem.build_handoff_zip(st, baseline_raw_manifest=base_fp)
            with zipfile.ZipFile(wm.workspace_root / z_res["zip_relpath"], "r") as zf:
                z_names = set(zf.namelist())
                self.assertFalse(
                    any("FIG003_ROWLEVEL" in n for n in z_names),
                    "Row-level unpublished figure data.csv exported without approved Decision G!",
                )
                for zn in z_names:
                    self.assertNotIn(
                        priv_secret,
                        zf.read(zn).decode("utf-8", errors="replace"),
                        f"PRIVATE cross-project memory leaked into {zn}!",
                    )

            # 5. B-P0-6 & B-P1-18: start --enable-memory logs INHERITED_PRIOR_PROJECT_LOOK on PROJECT_ONLY overlap;
            # and deleting a raw file blocks CLI start/resume and stays BLOCKED on subsequent resume!
            cli_ws = Path(tmp) / "cli_tamper_ws" / "_RESEARCH_DISCOVERY"
            buf_o, buf_e = io.StringIO(), io.StringIO()
            with mock.patch("sys.stdout", buf_o), mock.patch("sys.stderr", buf_e):
                c0 = cli_orch.main(
                    [
                        "start",
                        "--data-dir",
                        str(data_dir),
                        "--workspace",
                        str(cli_ws),
                        "--memory-dir",
                        str(Path(tmp) / "gb_mem"),
                        "--enable-memory",
                        "--advance-to-phase",
                        "1",
                        "--json",
                    ]
                )
            self.assertEqual(c0, EXIT_OK)
            cli_looks = LedgerStore(cli_ws).read_all("looks")
            self.assertTrue(
                any(lk.get("kind") == "INHERITED_PRIOR_PROJECT_LOOK" for lk in cli_looks),
                f"Expected INHERITED_PRIOR_PROJECT_LOOK in looks.jsonl, got {[lk.get('kind') for lk in cli_looks]}",
            )
            # Delete f_extra -> both start and subsequent resume MUST return EXIT_BLOCKED (30)!
            f_extra.unlink()
            with mock.patch("sys.stdout", io.StringIO()), mock.patch("sys.stderr", io.StringIO()):
                c_blk1 = cli_orch.main(["start", "--data-dir", str(data_dir), "--workspace", str(cli_ws), "--advance-to-phase", "1", "--json"])
            self.assertEqual(c_blk1, EXIT_BLOCKED)
            with mock.patch("sys.stdout", io.StringIO()), mock.patch("sys.stderr", io.StringIO()):
                c_blk2 = cli_orch.main(["resume", "--workspace", str(cli_ws), "--advance-to-phase", "1", "--json"])
            self.assertEqual(c_blk2, EXIT_BLOCKED)


def _build_minimal_xlsx_fixture(xlsx_path: Path, headers: list[str], rows: list[list[str]]) -> Path:
    """Create a pure-stdlib OOXML .xlsx workbook with inlineStr cells for Phase 1 / holdout tests."""
    import xml.sax.saxutils as saxutils

    all_rows = [headers, *rows]
    row_xml_parts: list[str] = []
    for r_idx, r_vals in enumerate(all_rows, start=1):
        cells: list[str] = []
        for c_idx, val in enumerate(r_vals):
            col_letter = chr(ord("A") + c_idx)
            esc = saxutils.escape(str(val))
            cells.append(f'<c r="{col_letter}{r_idx}" t="inlineStr"><is><t>{esc}</t></is></c>')
        row_xml_parts.append(f'<row r="{r_idx}">{"".join(cells)}</row>')

    sheet_xml = (
        '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
        '<worksheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main">'
        f'<sheetData>{"".join(row_xml_parts)}</sheetData>'
        "</worksheet>"
    )
    wb_xml = (
        '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
        '<workbook xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main" '
        'xmlns:r="http://schemas.openxmlformats.org/officeDocument/2006/relationships">'
        '<sheets><sheet name="Sheet1" sheetId="1" r:id="rId1"/></sheets>'
        "</workbook>"
    )
    wb_rels = (
        '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
        '<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">'
        '<Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/worksheet" '
        'Target="worksheets/sheet1.xml"/>'
        "</Relationships>"
    )
    root_rels = (
        '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
        '<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">'
        '<Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/officeDocument" '
        'Target="xl/workbook.xml"/>'
        "</Relationships>"
    )
    ctypes = (
        '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
        '<Types xmlns="http://schemas.openxmlformats.org/package/2006/content-types">'
        '<Default Extension="rels" ContentType="application/vnd.openxmlformats-package.relationships+xml"/>'
        '<Default Extension="xml" ContentType="application/xml"/>'
        '<Override PartName="/xl/workbook.xml" '
        'ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet.main+xml"/>'
        '<Override PartName="/xl/worksheets/sheet1.xml" '
        'ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.worksheet+xml"/>'
        "</Types>"
    )
    with zipfile.ZipFile(xlsx_path, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr("[Content_Types].xml", ctypes)
        zf.writestr("_rels/.rels", root_rels)
        zf.writestr("xl/workbook.xml", wb_xml)
        zf.writestr("xl/_rels/workbook.xml.rels", wb_rels)
        zf.writestr("xl/worksheets/sheet1.xml", sheet_xml)
    return xlsx_path


class TestRound2CrossReviewRegressions(unittest.TestCase):
    """Hard regression tests for all Round 2 Non-Author Cross-Review findings (#48 and #49)."""

    def _run_cli(self, argv: list[str]) -> tuple[int, dict[str, Any]]:
        buf_out = io.StringIO()
        buf_err = io.StringIO()
        with mock.patch("sys.stdout", buf_out), mock.patch("sys.stderr", buf_err):
            code = cli_orch.main([*argv, "--json"])
        raw = buf_out.getvalue().strip()
        payload = json.loads(raw) if raw else {"stderr": buf_err.getvalue()}
        return code, payload

    def test_r2_claude_7_files_multi_question_scripts_by_question_and_template12_exact_schema(self) -> None:
        # 1. R2-P1-1 (#48): 2-question OPEN_HOLDOUT with LedgerStore's scripts_by_question resolves per-question hashes
        with tempfile.TemporaryDirectory(prefix="eco_r2_c7_") as tmp:
            ws = Path(tmp) / "_RESEARCH_DISCOVERY"
            ledgers = LedgerStore(ws)
            ledgers.append_holdout_event(
                action="LOCK_HOLDOUT",
                status=HoldoutStatus.LOCKED.value,
                unit_column="plot_id",
            )
            sha_q1 = "a" * 64
            sha_q2 = "b" * 64
            ledgers.append_holdout_event(
                action="OPEN_HOLDOUT",
                status=HoldoutStatus.OPENED.value,
                question_ids=["Q001", "Q002"],
                scripts_by_question={"Q001": sha_q1, "Q002": sha_q2},
                script_sha256=sha_q2,
                decision_id="DEC-F-01",
                distinct_visible_results=0,
            )
            derived = ledgers.derive_holdout_state()
            derived["decision_f_approved"] = True
            q1 = {"question_id": "Q001", "origin": "POST-DATA", "estimand_version": 1, "identifiability": "IDENTIFIABLE"}
            q2 = {"question_id": "Q002", "origin": "POST-DATA", "estimand_version": 1, "identifiability": "IDENTIFIABLE"}
            run_q1_good = {
                "test_id": "T_Q1",
                "partition": "holdout",
                "estimand_version": 1,
                "plan_revision": 1,
                "run_revision": 3,
                "identifiability": "IDENTIFIABLE",
                "data_lineage_ids": ["holdout"],
                "key_variables": ["resp_y"],
                "error_source_check": "PASS",
                "decision_result": "SUPPORTS",
                "script_sha256": sha_q1,
                "staged_file_count": 1,
                "data_rows_evaluated": 9,
            }
            mc_q1 = safeguards.may_confirm(q1, run_q1_good, holdout_opening=derived, looks_ledger=[])
            self.assertTrue(mc_q1.permitted, mc_q1.failed_checks)

            run_q2_good = dict(run_q1_good, test_id="T_Q2", script_sha256=sha_q2)
            mc_q2 = safeguards.may_confirm(q2, run_q2_good, holdout_opening=derived, looks_ledger=[])
            self.assertTrue(mc_q2.permitted, mc_q2.failed_checks)

            # Q001 presented with Q002's hash MUST fail holdout_script_matches!
            run_q1_wrong = dict(run_q1_good, script_sha256=sha_q2)
            mc_q1_wrong = safeguards.may_confirm(q1, run_q1_wrong, holdout_opening=derived, looks_ledger=[])
            self.assertFalse(mc_q1_wrong.permitted)
            self.assertIn("holdout_script_matches", mc_q1_wrong.failed_checks)

            # 2. R2-P1-2 (#48) + B1 (#49): templates/independent-discovery-12.md CANDIDATE_BLOCKS_JSON aligns 1-to-1
            # with packets.py and PhaseController (preserving question, null_value_mde, C04 ID, and 0 duplicate parse!)
            tmpl12 = (REPO_ROOT / "templates/independent-discovery-12.md").read_text(encoding="utf-8")
            marker_tail = tmpl12[tmpl12.index("CANDIDATE_BLOCKS_JSON") :]
            self.assertIn('"source_idea_id"', marker_tail)
            self.assertIn('"question"', marker_tail)
            self.assertIn('"informative_null_value"', marker_tail)

            d_dir = Path(tmp) / "d_t12"
            d_dir.mkdir()
            wm = WorkspaceManager(d_dir)
            store = StateStore(wm.workspace_root, ledgers=ledgers)
            ctrl = PhaseController(wm, store, ledgers, AdapterRegistry({}, workspace_root=wm.workspace_root))
            compliant_prop = (
                "## Independent Proposal\n"
                "Note: 'No new question needed — KEEP' was considered but rejected due to unmodeled drainage.\n\n"
                "CANDIDATE_BLOCKS_JSON\n```json\n"
                + json.dumps(
                    {
                        "no_new_question_keep": False,
                        "keep_reason": "",
                        "candidate_count": 2,
                        "candidates": [
                            {
                                "source_idea_id": "C01",
                                "title": "Drainage Pathway Nitrogen Tradeoff",
                                "maturity": "QUESTION",
                                "origin": "POST-DATA",
                                "question": "Does tile drainage shift N loss from surface runoff to subsurface leaching across plots?",
                                "independent_unit": "plot_id",
                                "estimand": "within-block contrast in subsurface/surface N ratio",
                                "mechanism": "Macropore bypass leaching",
                                "discriminating_prediction": "Subsurface NO3 rises while surface runoff N drops",
                                "identifiability": "IDENTIFIABLE",
                                "informative_null_value": "2.5 kg N ha-1 yr-1",
                            },
                            {
                                "source_idea_id": "C04",
                                "title": "Wildcard freeze-thaw N2O pulse spark",
                                "maturity": "SPARK",
                                "origin": "POST-DATA",
                                "question": "Do spring thaw windows dominate annual N2O?",
                                "independent_unit": "",
                                "estimand": "",
                            },
                        ],
                    }
                )
                + "\n```\n"
            )
            parsed = ctrl._parse_single_proposal_text("claude", 1, compliant_prop)
            # B1: Must parse strictly 2 items (NO double-decoding of fenced block, NO KEEP false trigger!)
            self.assertEqual(len(parsed), 2, f"Expected 2 parsed candidates without duplication, got {[p.get('source_idea_id') for p in parsed]}")
            by_id = {p["source_idea_id"]: p for p in parsed}
            self.assertIn("claude:C01", by_id)
            self.assertIn("claude:C04", by_id)
            self.assertIn("tile drainage shift N loss", by_id["claude:C01"].get("question_text") or by_id["claude:C01"].get("question") or "")
            self.assertIn("2.5 kg N ha-1 yr-1", by_id["claude:C01"].get("null_value_mde") or by_id["claude:C01"].get("informative_null_value") or "")

    def test_r2_part_a_core_store_leading_zero_units_and_freeze_manifest_crash_recovery(self) -> None:
        with tempfile.TemporaryDirectory(prefix="eco_r2_core_") as tmp:
            # 1. B3 (#49): site_id='01'..'10' in table_a.csv vs '1'..'10' in table_b.csv must unify to 10 physical units!
            d_lz = Path(tmp) / "leading_zero_sites"
            d_lz.mkdir()
            (d_lz / "table_a.csv").write_text(
                "\n".join(["site_id,flux_a"] + [f"{i:02d},{i * 1.5}" for i in range(1, 11)]) + "\n",
                encoding="utf-8",
            )
            (d_lz / "table_b.csv").write_text(
                "\n".join(["site_id,flux_b"] + [f"{i},{i * 2.5}" for i in range(1, 11)]) + "\n",
                encoding="utf-8",
            )
            wm = WorkspaceManager(d_lz)
            wm.ensure_base()
            sp = wm.plan_and_materialize_holdout_split(
                tabular_relpaths=["table_a.csv", "table_b.csv"],
                unit_column="site_id",
                holdout_fraction=0.3,
                min_total_units=8,
                seed=19,
            )
            self.assertEqual(sp["status"], HoldoutStatus.LOCKED.value)
            self.assertEqual(sp["total_units"], 10)
            disc_dir = wm.workspace_root / "_internal" / "partitions" / "discovery"
            sealed = json.loads(
                (wm.workspace_root / "_internal" / "partitions" / "holdout_sealed.json").read_text(encoding="utf-8")
            )
            with (disc_dir / "table_a.csv").open("r", encoding="utf-8") as fa:
                disc_ints_a = {int(r["site_id"]) for r in csv.DictReader(fa)}
            with (disc_dir / "table_b.csv").open("r", encoding="utf-8") as fb:
                disc_ints_b = {int(r["site_id"]) for r in csv.DictReader(fb)}
            hold_ints = {int(u) for u in sealed["holdout_units"]}
            self.assertEqual(disc_ints_a, disc_ints_b)
            # Zero overlap between discovery sites and holdout sites across '01' vs '1'!
            self.assertTrue(disc_ints_a.isdisjoint(hold_ints), f"Overlap across 01 vs 1: {disc_ints_a & hold_ints}")

            # 2. N2 (#49): Process crash right after writing sealed FREEZE_MANIFEST.json before RESEARCH_STATE.json save
            ws_cr = Path(tmp) / "ws_freeze_crash" / "_RESEARCH_DISCOVERY"
            ledgers = LedgerStore(ws_cr)
            store = StateStore(ws_cr, ledgers=ledgers)
            st = store.initialize(project_name="v01")
            st["current_phase"] = PhaseId.PHASE_2_INDEPENDENT_DISCOVERY.value
            st["project_status"] = ProjectStatus.INDEPENDENT_DISCOVERY.value
            st["available_agents"] = {"claude": {"availability": Availability.AVAILABLE.value, "outputs": 1}}
            store.save(st)

            prop_dir = ws_cr / "02_INDEPENDENT_DISCOVERY" / "frozen"
            prop_dir.mkdir(parents=True, exist_ok=True)
            prop_file = prop_dir / "PROPOSAL_claude_cycle1.md"
            prop_bytes = b"## Frozen Claude Proposal\n"
            prop_file.write_bytes(prop_bytes)
            prop_sha = sha256_text(prop_bytes.decode("utf-8"))
            freeze_manifest = {
                "cycle_1_closed": True,
                "sealed_utc": "2026-12-24T12:00:00Z",
                "proposals": {
                    "claude": {
                        "status": "FROZEN",
                        "sha256": prop_sha,
                        "frozen_relpath": "02_INDEPENDENT_DISCOVERY/frozen/PROPOSAL_claude_cycle1.md",
                    }
                },
            }
            (prop_dir / "FREEZE_MANIFEST.json").write_text(json.dumps(freeze_manifest, indent=2), encoding="utf-8")

            # Must recover cleanly without raising INV-05 StateInvariantError!
            recovered = store.recover_from_crash_or_checkpoint()
            self.assertTrue(recovered["frozen_proposals"]["cycle_1_closed"])

    def test_r2_part_a_adapters_and_phases_b2_b4_b5_b6_b9_b10_b11_n1_n3_n5_n6(self) -> None:
        with tempfile.TemporaryDirectory(prefix="eco_r2_pa_") as tmp:
            # 1. B6: Exit-0 plain text ('Please run /login') or JSON array must fail closed for claude and agy!
            plain_stub = Path(tmp) / "plain_cli.py"
            plain_stub.write_text(
                "import os, sys\n"
                "m = os.environ.get('PLAIN_MODE', 'login')\n"
                "if m == 'array':\n"
                "    sys.stdout.write('[\"not\", \"an\", \"object\"]\\n')\n"
                "else:\n"
                "    sys.stdout.write('Please run /login to authenticate first.\\n')\n"
                "sys.exit(0)\n",
                encoding="utf-8",
            )
            p_cmd = [sys.executable, "-B", str(plain_stub)]
            ws_b6 = Path(tmp) / "ws_b6" / "_RESEARCH_DISCOVERY"
            ws_b6.mkdir(parents=True)
            reg_b6 = AdapterRegistry(
                {
                    "allow_providers": "gemini,claude",
                    "providers": {
                        "gemini": {"transport": "agy", "model": "gemini-3.1-pro", "custom_command": p_cmd},
                        "claude": {"model": "opus", "custom_command": p_cmd},
                    },
                },
                workspace_root=ws_b6,
            )
            t_b6 = AgentTask(
                task_id="T_B6",
                agent_name="claude",
                role="INDEPENDENT_DISCOVERER",
                phase=PhaseId.PHASE_2_INDEPENDENT_DISCOVERY.value,
                packet_text="blind packet",
                packet_sha256=sha256_text("blind packet"),
                staging_dir=ws_b6,
            )
            old_pm = os.environ.get("PLAIN_MODE")
            try:
                for mode_val in ("login", "array"):
                    os.environ["PLAIN_MODE"] = mode_val
                    rc_cl = reg_b6.run_task("claude", t_b6)
                    self.assertFalse(rc_cl.succeeded, f"Claude accepted {mode_val} non-envelope output!")
                    self.assertIsNone(rc_cl.output_text)
                    rc_ag = reg_b6.run_task("gemini", t_b6)
                    self.assertFalse(rc_ag.succeeded, f"agy accepted {mode_val} non-envelope output!")
                    self.assertIsNone(rc_ag.output_text)
            finally:
                if old_pm is None:
                    os.environ.pop("PLAIN_MODE", None)
                else:
                    os.environ["PLAIN_MODE"] = old_pm

            # 2. B4 & B9: .xlsx-only 10-site project splits into LOCKED holdout in Phase 1, and active conclusion prose /
            # semicolon rows / nested {"data": [...]} records NEVER leak into FACTS_ONLY_BRIEF.md!
            xlsx_dir = Path(tmp) / "xlsx_only_study"
            xlsx_dir.mkdir()
            _build_minimal_xlsx_fixture(
                xlsx_dir / "flux_sites.xlsx",
                headers=["site_id", "soil_temp", "resp_flux"],
                rows=[[f"S{i:02d}", f"{10.0 + i}", f"{2.0 + 0.3 * i}"] for i in range(1, 11)],
            )
            (xlsx_dir / "notes.md").write_text(
                "Randomized block design across 10 sites.\n"
                "Warming reduced biomass in all treatment plots.\n"
                "增温降低了样地生物量。\n"
                "P12;control;341\n",
                encoding="utf-8",
            )
            (xlsx_dir / "nested_records.json").write_text(
                json.dumps({"data": [{"plot": "P12", "biomass": 991.4}, {"plot": "P13", "biomass": 812.7}]}),
                encoding="utf-8",
            )
            wm_x = WorkspaceManager(xlsx_dir)
            led_x = LedgerStore(wm_x.workspace_root)
            st_x = StateStore(wm_x.workspace_root, ledgers=led_x)
            ctrl_x = PhaseController(wm_x, st_x, led_x, AdapterRegistry({}, workspace_root=wm_x.workspace_root))
            o0 = ctrl_x.run_phase_0(None, {"unit_column": "site_id"})
            o1 = ctrl_x.run_phase_1(o0["state"], {"unit_column": "site_id"})
            self.assertEqual(o1["exit_code"], EXIT_OK)
            self.assertEqual(o1["state"]["reserved_validation_data"]["status"], HoldoutStatus.LOCKED.value)
            brief_x = (wm_x.workspace_root / "01_DATA_ASSETS/FACTS_ONLY_BRIEF.md").read_text(encoding="utf-8")
            self.assertNotIn("Warming reduced biomass", brief_x)
            self.assertNotIn("增温降低了样地生物量", brief_x)
            self.assertNotIn("P12;control;341", brief_x)
            self.assertNotIn("991.4", brief_x)

            # 3. B2 & N6: 'Not structurally identifiable' / 'not yet identifiable' / 'neither ... nor ... identifiable'
            # and 10x NOT_APPLICABLE checks MUST NOT pass G3 or produce GO!
            all_pass_checks = {f"C{i:02d}": {"outcome": "PASS", "reason": "ok"} for i in range(1, 11)}
            for bad_ident in (
                "Not structurally identifiable",
                "not yet identifiable without tracer",
                "neither structurally nor practically identifiable",
                "identifiable only if sites were randomized",
            ):
                g_map, verd = ctrl_x._evaluate_question_hard_gates(
                    {
                        "question_id": "Q_B2",
                        "estimand": "slope b",
                        "independent_unit": "site_id",
                        "identifiability": bad_ident,
                        "estimand_version": 1,
                        "falsification_completed": True,
                        "falsified_estimand_version": 1,
                        "falsification_checks": all_pass_checks,
                    }
                )
                self.assertNotEqual(g_map["G3"], GateStatus.PASS.value, f"'{bad_ident}' falsely passed G3!")
                self.assertNotEqual(verd, CandidateVerdict.GO.value)

            na_checks = {f"C{i:02d}": {"outcome": "NOT_APPLICABLE", "reason": "n/a"} for i in range(1, 11)}
            _, verd_na = ctrl_x._evaluate_question_hard_gates(
                {
                    "question_id": "Q_N6",
                    "estimand": "slope b",
                    "independent_unit": "site_id",
                    "identifiability": "IDENTIFIABLE",
                    "estimand_version": 1,
                    "falsification_completed": True,
                    "falsified_estimand_version": 1,
                    "falsification_checks": na_checks,
                }
            )
            self.assertNotEqual(verd_na, CandidateVerdict.GO.value)

            # 4. N1 + B5: Run Phase 2 freeze -> Phase 3 -> Phase 4 (executed=False) -> two-agent host_bridge Phase 5 debate
            # pausing >= 2 times and completing WITHOUT hash-invalidation loop!
            stub_p5 = _write_e2e_phase_stub(Path(tmp) / "p5_stub.py")
            cfg_hb5: dict[str, Any] = {
                "mode": "Quick",
                "allow_providers": "gemini,claude",
                "verified_search_route_active": True,
                "providers": {
                    "gemini": {"transport": "host_bridge", "model": "gemini-3.1-pro"},
                    "claude": {"model": "opus", "custom_command": [sys.executable, "-B", str(stub_p5)]},
                },
            }
            reg_hb5 = AdapterRegistry(cfg_hb5, workspace_root=wm_x.workspace_root)
            ctrl_hb5 = PhaseController(wm_x, st_x, led_x, reg_hb5)
            st_p2 = o1["state"]
            st_p2["available_agents"] = reg_hb5.probe_all()
            st_x.save(st_p2)

            out_p2_wait = ctrl_hb5.run_phase_2(st_p2, cfg_hb5)
            self.assertEqual(out_p2_wait["exit_code"], EXIT_HOST_ACTION_REQUIRED)
            hb_p2_tid = reg_hb5.list_pending_host_packets()[0]["task_id"]
            reg_hb5.submit_host_response(
                task_id=hb_p2_tid,
                output_text=(
                    "## Host Proposal\n\nCANDIDATE_BLOCKS_JSON\n```json\n"
                    '{"no_new_question_keep": false, "keep_reason": "", "candidate_count": 1, "candidates": ['
                    '{"source_idea_id": "C01", "title": "Within-site temperature response", "maturity": "QUESTION", '
                    '"origin": "POST-DATA", "question": "Does soil_temp shift resp_flux within sites?", '
                    '"independent_unit": "site_id", "estimand": "within-site slope", "mechanism": "Thermal flux", '
                    '"discriminating_prediction": "resp_flux rises with soil_temp within sites", '
                    '"identifiability": "IDENTIFIABLE", "minimum_viable_test": "Within-site slope vs site permutation", '
                    '"negative_control": {"target_threat": "clustering", "unit_of_permutation_or_comparison": "site_id", "expected_bias_signature": "0"}}'
                    "]}\n```\n"
                ),
                reported_model="gemini-3.1-pro",
            )
            out_p2_done = ctrl_hb5.run_phase_2(out_p2_wait["state"], cfg_hb5)
            self.assertEqual(out_p2_done["exit_code"], EXIT_OK)
            out_p3 = ctrl_hb5.run_phase_3(out_p2_done["state"], cfg_hb5)
            self.assertEqual(out_p3["exit_code"], EXIT_OK)

            # B5: Unexecuted Phase 4 queries log executed=False in queries.jsonl!
            out_p4 = ctrl_hb5.run_phase_4(out_p3["state"], cfg_hb5)
            self.assertEqual(out_p4["exit_code"], EXIT_OK)
            q_logs = led_x.read_all("queries")
            self.assertGreaterEqual(len(q_logs), 1)
            for ql in q_logs:
                self.assertFalse(ql.get("executed", False), f"Unexecuted Phase 4 query falsely logged executed=True: {ql}")

            st_p5 = out_p4["state"]
            # Keep only Q001 shortlisted so Quick-mode Phase 5 tests Q001's multi-pause host_bridge debate cleanly
            for idx_q, cq in enumerate(st_p5["candidate_questions"]):
                cq["shortlisted"] = idx_q == 0
                cq["branch_status"] = "SHORTLISTED" if idx_q == 0 else "DEFERRED"
            st_x.save(st_p5)

            host_pauses = 0
            for step_idx in range(1, 10):
                out_p5 = ctrl_hb5.run_phase_5(st_p5, cfg_hb5)
                st_p5 = out_p5["state"]
                if out_p5["exit_code"] == EXIT_OK:
                    break
                self.assertEqual(out_p5["exit_code"], EXIT_HOST_ACTION_REQUIRED)
                host_pauses += 1
                pend = reg_hb5.list_pending_host_packets()
                self.assertGreaterEqual(len(pend), 1)
                for hp in pend:
                    turn_json = json.dumps(
                        {
                            "stance": "SUPPORTS" if step_idx == 1 else "CONDITIONAL",
                            "position": "SUPPORTS" if step_idx == 1 else "CONDITIONAL",
                            "argument": f"Host step {step_idx} argument.",
                            "cited_evidence_ids": [],
                            "unresolved_dispute": "Boundary check",
                            "test_that_would_settle_it": f"Host permutation test step {step_idx} on site_id",
                        }
                    )
                    reg_hb5.submit_host_response(
                        task_id=hp["task_id"],
                        output_text=f"```json\n{turn_json}\n```",
                        reported_model="gemini-3.1-pro",
                    )
            self.assertEqual(out_p5["exit_code"], EXIT_OK, "Phase 5 host_bridge debate looped instead of completing!")
            self.assertGreaterEqual(host_pauses, 2)

    def test_r2_part_b_confirm_gates_pi_dispositions_export_scrub_fuzzy_reuse_and_cli_routes(self) -> None:
        with tempfile.TemporaryDirectory(prefix="eco_r2_pb_") as tmp:
            data_dir = Path(tmp) / "pb_study"
            data_dir.mkdir()
            with (data_dir / "plots.csv").open("w", encoding="utf-8", newline="") as fh:
                w = csv.writer(fh)
                w.writerow(["plot_id", "tair_degc", "resp_m2_s"])
                for idx in range(1, 13):
                    for rep in (1, 2, 3):
                        t = 10.0 + idx * 0.8 + rep * 0.5
                        w.writerow([f"P{idx:02d}", f"{t:.2f}", f"{1.2 + 0.4 * t:.3f}"])

            wm = WorkspaceManager(data_dir)
            wm.ensure_base()
            base_fp = wm.fingerprint_raw_assets()
            sp = wm.plan_and_materialize_holdout_split(
                tabular_relpaths=["plots.csv"],
                unit_column="plot_id",
                seed=23,
            )
            ledgers = LedgerStore(wm.workspace_root)
            ledgers.append_holdout_event(
                action="LOCK_HOLDOUT",
                status=HoldoutStatus.LOCKED.value,
                unit_column="plot_id",
                discovery_manifest_sha256=sp["discovery_manifest_sha256"],
                holdout_units_sha256=sp["holdout_units_sha256"],
            )
            store = StateStore(wm.workspace_root, ledgers=ledgers)
            st = store.initialize(project_name="v01")
            st["candidate_questions"] = [
                {
                    "question_id": "Q001",
                    "title": "Within-plot respiration slope",
                    "question": "Does tair_degc increase resp_m2_s within plots?",
                    "origin": "POST-DATA",
                    "estimand": "within-plot slope of resp_m2_s on tair_degc",
                    "estimand_version": 1,
                    "independent_unit": "plot_id",
                    "identifiability": "IDENTIFIABLE",
                    "verdict": "GO",
                    "falsification_completed": True,
                    "falsified_estimand_version": 1,
                    "gates_g1_g4": {"G1": "PASS", "G2": "PASS", "G3": "PASS", "G4": "PASS"},
                }
            ]
            store.save(st)
            gov = PIGovernance(wm.workspace_root, state_store=store, ledgers=ledgers)
            runner = PilotRunner(wm, store, ledgers=ledgers)
            packager = HandoffPackager(wm, store, ledgers=ledgers)

            # 1. R2-P0-2 & R2-P1-12:
            # (a) Factual "No, the sensor was only offline in 2022." on Decision A is ANSWERED (not REJECTED, unrun task NOT marked completed!)
            sched = DAGScheduler(
                [DAGNode(task_id="Q001:PHASE_6_PILOT", phase=PhaseId.PHASE_6_PILOT.value, task_type="pilot", question_id="Q001")],
                workspace_root=wm.workspace_root,
            )
            dec_a, _ = gov.raise_decision(
                st,
                category=DecisionCategory.DECISION_A,
                summary="Was surface litter removed during chamber collar measurements?",
                questions_for_pi=["Was surface litter removed inside collars?"],
                options=[{"option_id": "Opt_Info", "label": "Provide field log answer", "description": "Record context"}],
                question_ids=["Q001"],
                scheduler=sched,
            )
            rep_a = gov.record_decision_reply(
                st,
                decision_id=dec_a.decision_id,
                reply_text="No, only in 2022 during collar installation.",
                scheduler=sched,
            )
            self.assertNotEqual(rep_a.get("disposition"), "REJECTED")
            self.assertNotIn("Q001:PHASE_6_PILOT", st.get("completed_tasks", []))

            # (b) Negated / unclear replies ("Not approved", "不要开启", "Keep the cap") on Decision D / F / G MUST NOT approve!
            orig_max_calls = st["resource_usage"]["limits"]["max_agent_calls"]
            dec_d, _ = gov.raise_decision(
                st,
                category=DecisionCategory.DECISION_D,
                summary="Expand agent call budget?",
                questions_for_pi=["Authorize budget doubling?"],
                options=[
                    {"option_id": "Option_Extend_Budget", "label": "Extend", "description": "Double"},
                    {"option_id": "Option_Hold_Budget", "label": "Hold", "description": "Keep cap"},
                ],
            )
            gov.record_decision_reply(st, decision_id=dec_d.decision_id, reply_text="Keep the cap; do not expand.")
            self.assertEqual(st["resource_usage"]["limits"]["max_agent_calls"], orig_max_calls)

            for bad_reply in ("Not approved", "不要开启"):
                dec_f_try, _ = gov.raise_decision(
                    st,
                    category=DecisionCategory.DECISION_F,
                    summary="Approve Q001 and unlock holdout?",
                    questions_for_pi=["Approve Q001 holdout?"],
                    options=[{"option_id": "Opt_Yes", "label": "Yes", "description": "Approve"}],
                    question_ids=["Q001"],
                )
                gov.record_decision_reply(st, decision_id=dec_f_try.decision_id, reply_text=bad_reply)
                self.assertIsNone(
                    PIGovernance.check_authorization(ledgers, category=DecisionCategory.DECISION_F, target_id="Q001"),
                    f"Reply '{bad_reply}' falsely granted Decision F!",
                )

            # (c) Decision G approved for ROW_LEVEL_CONSENT must NOT authorize FIGURE_EXPORT of sensitive figures!
            dec_g_row, _ = gov.raise_decision(
                st,
                category=DecisionCategory.DECISION_G,
                summary="Authorize ROW_LEVEL external provider sharing?",
                questions_for_pi=["Authorize ROW_LEVEL sharing?"],
                options=[{"option_id": "Opt_Authorize_RowLevel", "label": "Authorize", "description": "Allow ROW_LEVEL"}],
            )
            gov.record_decision_reply(
                st,
                decision_id=dec_g_row.decision_id,
                reply_text="Approved: authorize ROW_LEVEL provider sharing only.",
                chosen_option="Opt_Authorize_RowLevel",
            )
            self.assertIsNone(
                PIGovernance.check_authorization(
                    ledgers,
                    category=DecisionCategory.DECISION_G,
                    required_grant="FIGURE_EXPORT",
                    target_id="FIG_COUNT_RAW",
                )
            )

            # 2. R2-P0-3 & R2-P1-5: Copied raw directory rejected as --independent-data-dir; stale estimand_version rejected before staging!
            copied_raw = Path(tmp) / "copied_raw_cheat"
            shutil.copytree(data_dir, copied_raw)

            stale_spec = {
                "test_id": "T_STALE_VER",
                "question_id": "Q001",
                "hypothesis": "tair -> resp",
                "competing_explanations": ["H0", "H1"],
                "expected_observations": {"H0": "0", "H1": "+"},
                "primary_metric": "slope",
                "data_requirements": ["plots.csv"],
                "negative_control": {
                    "target_threat": "clustering",
                    "unit_of_permutation_or_comparison": "plot_id",
                    "expected_bias_signature": "0",
                },
                "validation_design": "within-plot",
                "resource_cost": "1s",
                "stop_condition": "null",
                "parent_test_id": None,
                "partition": "discovery",
                "estimand_version": 99,  # mismatched!
                "decision_rule": "p < 0.05",
            }
            with self.assertRaises((OrchestrationError, HoldoutViolationError, ValueError)):
                runner.register_pilot_plan(st, stale_spec)

            # Register & approve Decision F, then verify copied_raw is REJECTED on independent partition!
            ind_spec = dict(stale_spec, test_id="T_IND_COPY", partition="independent", estimand_version=1)
            ind_code = (
                "import csv, json\n"
                "rows = list(csv.DictReader(open('plots.csv', encoding='utf-8')))\n"
                "print(json.dumps({'status':'COMPLETED','decision_result':'SUPPORTS','p_value':0.01,"
                "'data_rows_evaluated':len(rows),'error_source_check':'PASS','metrics':{'p_value':0.01}}))\n"
            )
            runner.register_pilot_plan(st, ind_spec, script_source=ind_code, allow_holdout_after_decision_f=True)
            gov.select_questions_for_phase9(
                st,
                question_ids=["Q001"],
                reply_text="Approve Q001 design and confirmatory testing.",
                unlock_holdout=True,
            )
            with self.assertRaises((HoldoutViolationError, OrchestrationError)):
                runner.run_pilot(
                    st,
                    ind_spec,
                    script_source=ind_code,
                    script_execution_authorized=True,
                    allow_holdout_after_decision_f=True,
                    independent_data_dir=copied_raw,
                    error_source_check="PASS",
                )

            # 3. R2-P0-5 & R2-P0-6: 'quadrat,species,count' (40 rows) omitted without figure-scoped Decision G;
            # and private cross-project memory with quotes ('Does "legacy" nitrogen shift flux?') never leaks into ZIP!
            quoted_priv = 'Does "legacy" nitrogen shift flux in secret watershed_77?'
            st["candidate_questions"].append(
                {
                    "question_id": "Q_MEM_QUOTED",
                    "source": "MEMORY",
                    "confidentiality": "PRIVATE",
                    "source_project_id": "PRJ_OTHER_99",
                    "question": quoted_priv,
                    "statement": quoted_priv,
                    "estimand_version": 1,
                }
            )
            store.save(st)

            cnt_fig = wm.workspace_root / "05_PILOT_EXPERIMENTS" / "figures" / "FIG_COUNT_RAW"
            cnt_fig.mkdir(parents=True, exist_ok=True)
            (cnt_fig / "figure.svg").write_text("<svg/>", encoding="utf-8")
            (cnt_fig / "data.csv").write_text(
                "\n".join(["quadrat,species,count"] + [f"Q{i:02d},sp_a,{i}" for i in range(1, 41)]) + "\n",
                encoding="utf-8",
            )
            (cnt_fig / "plot.py").write_text("x = 1\n", encoding="utf-8")
            (cnt_fig / "caption.md").write_text("Raw species count table.\n", encoding="utf-8")
            (cnt_fig / "statistics.csv").write_text("n\n40\n", encoding="utf-8")
            (cnt_fig / "conclusion.md").write_text("Note.\n", encoding="utf-8")

            packager.generate_research_design_suite(st, question_ids=["Q001"])
            z_out = packager.build_handoff_zip(st, baseline_raw_manifest=base_fp)
            with zipfile.ZipFile(wm.workspace_root / z_out["zip_relpath"], "r") as zf:
                z_entries = set(zf.namelist())
                self.assertFalse(
                    any("FIG_COUNT_RAW" in n for n in z_entries),
                    "Unapproved 40-row quadrat,species,count data.csv leaked into RESEARCH_HANDOFF.zip!",
                )
                for zn in z_entries:
                    txt_entry = zf.read(zn).decode("utf-8", errors="replace")
                    self.assertNotIn("watershed_77", txt_entry, f"Quoted PRIVATE memory leaked into {zn}!")

            # 4. R2-P1-9, R2-P1-6, R2-P1-7 & R2-P1-10:
            # Unauthorized handoff rejected; authorized handoff succeeds; fuzzy re-export detection; tombstone purge; memory disable sticky!
            mem_r2_dir = Path(tmp) / "r2_mem"
            (wm.workspace_root / "00_PROJECT" / "PROJECT_CONFIG.json").write_text(
                json.dumps({"data_dir": str(data_dir), "memory_dir": str(mem_r2_dir), "memory_enabled": True}),
                encoding="utf-8",
            )
            self._run_cli(["memory", "enable", "--memory-dir", str(mem_r2_dir), "--data-dir", str(data_dir)])
            c_ho_unauth, _ = self._run_cli(["handoff", "--workspace", str(wm.workspace_root)])
            self.assertNotEqual(c_ho_unauth, EXIT_OK, "handoff without --human-authorized must fail closed (R2-P1-9)!")
            c_ho, _ = self._run_cli(["handoff", "--workspace", str(wm.workspace_root), "--human-authorized"])
            self.assertEqual(c_ho, EXIT_OK)

            # Create a fuzzy re-exported dataset (different formatting/precision -> DIFFERENT SHA-256, same 12 plot_ids & columns!)
            reexport_dir = Path(tmp) / "reexported_study"
            reexport_dir.mkdir()
            with (reexport_dir / "plots_reexported.csv").open("w", encoding="utf-8", newline="") as fh:
                w = csv.writer(fh)
                w.writerow(["plot_id", "tair_degc", "resp_m2_s"])
                for idx in range(1, 13):
                    for rep in (1, 2, 3):
                        t = 10.0 + idx * 0.8 + rep * 0.5
                        w.writerow([f"P{idx:02d}", f"{t:.4f}", f"{1.2 + 0.4 * t:.5f}"])

            reexp_ws = Path(tmp) / "ws_reexp" / "_RESEARCH_DISCOVERY"
            c_rx, _ = self._run_cli(
                [
                    "start",
                    "--data-dir",
                    str(reexport_dir),
                    "--workspace",
                    str(reexp_ws),
                    "--memory-dir",
                    str(mem_r2_dir),
                    "--enable-memory",
                    "--advance-to-phase",
                    "1",
                ]
            )
            self.assertEqual(c_rx, EXIT_OK)
            rx_looks = LedgerStore(reexp_ws).read_all("looks")
            self.assertTrue(
                any(lk.get("kind") == "INHERITED_PRIOR_PROJECT_LOOK" for lk in rx_looks),
                f"Fuzzy re-export after handoff missed INHERITED_PRIOR_PROJECT_LOOK: {rx_looks}",
            )

            # R2-P1-7: Superseding v1 with v2 and purging v2 MUST NOT resurrect v1!
            mem_obj = LongTermMemory(mem_r2_dir, data_dir=data_dir, enabled=True)
            r_v1 = mem_obj.append_record(
                "rejected_hypotheses",
                {"project_id": "PRJ_P", "claim": "Old superseded secret v1"},
            )
            r_v2 = mem_obj.append_record(
                "rejected_hypotheses",
                {"project_id": "PRJ_P", "claim": "Updated secret v2", "supersedes": r_v1["record_id"]},
            )
            mem_obj.purge(r_v2["record_id"])
            active_claims = [r.get("claim") for r in mem_obj.active_records("rejected_hypotheses", current_project_id="PRJ_P")]
            self.assertNotIn("Old superseded secret v1", active_claims)
            self.assertNotIn("Updated secret v2", active_claims)

            # R2-P1-10: memory disable followed by start WITHOUT --enable-memory keeps memory disabled!
            self._run_cli(["memory", "disable", "--memory-dir", str(mem_r2_dir)])
            self._run_cli(
                [
                    "start",
                    "--data-dir",
                    str(reexport_dir),
                    "--workspace",
                    str(reexp_ws),
                    "--memory-dir",
                    str(mem_r2_dir),
                    "--advance-to-phase",
                    "1",
                ]
            )
            self.assertFalse(LongTermMemory(mem_r2_dir).is_enabled())

    def test_r2_remaining_p1_cli_confirm_routes_fig_collision_timeout_spend_and_provisional_design(self) -> None:
        with tempfile.TemporaryDirectory(prefix="eco_r2_rem_") as tmp:
            # 1. Mixed .csv + .xlsx project (R2-P1-13) + CLI explore --register-plan-only -> select --unlock-holdout -> explore --confirm-holdout
            # + FIG001 in both discovery & holdout without collision (R2-P1-3) + provisional design label when incomplete (R2-P1-8)!
            data_dir = Path(tmp) / "mixed_study"
            data_dir.mkdir()
            with (data_dir / "flux.csv").open("w", encoding="utf-8", newline="") as fh:
                w = csv.writer(fh)
                w.writerow(["plot_id", "tair_degc", "resp_m2_s"])
                for idx in range(1, 13):
                    for rep in (1, 2):
                        t = 9.0 + idx * 0.7 + rep
                        w.writerow([f"P{idx:02d}", f"{t:.2f}", f"{1.0 + 0.5 * t:.3f}"])
            _build_minimal_xlsx_fixture(
                data_dir / "soil_cov.xlsx",
                headers=["Plot_ID", "soc_g_kg"],
                rows=[[f"P{idx:02d}", f"{20.0 + idx}"] for idx in range(1, 13)],
            )

            ws_dir = Path(tmp) / "ws_rem" / "_RESEARCH_DISCOVERY"
            c_st, _ = self._run_cli(
                [
                    "start",
                    "--data-dir",
                    str(data_dir),
                    "--workspace",
                    str(ws_dir),
                    "--unit-column",
                    "plot_id",
                    "--allow-pilot-scripts",
                    "--advance-to-phase",
                    "1",
                ]
            )
            self.assertEqual(c_st, EXIT_OK)

            store = StateStore(ws_dir)
            st = store.load()
            # Question intentionally missing negative_control / rivals initially to test R2-P1-8 provisional design heading!
            st["candidate_questions"] = [
                {
                    "question_id": "Q001",
                    "title": "Incomplete commitment question",
                    "question": "Does tair_degc increase resp_m2_s within plots?",
                    "origin": "POST-DATA",
                    "estimand": "within-plot slope",
                    "estimand_version": 1,
                    "independent_unit": "plot_id",
                    "identifiability": "IDENTIFIABLE",
                    "verdict": "GO",
                    "falsification_completed": True,
                    "falsified_estimand_version": 1,
                    "gates_g1_g4": {"G1": "PASS", "G2": "PASS", "G3": "PASS", "G4": "PASS"},
                }
            ]
            store.save(st)

            # Write discovery + holdout script that BOTH emit figures/FIG001 and verify soil_cov staged table exists!
            both_fig_script = Path(tmp) / "both_fig_script.py"
            both_fig_script.write_text(
                "import csv, json\n"
                "from pathlib import Path\n"
                "rows = list(csv.DictReader(open('flux.csv', encoding='utf-8')))\n"
                "assert len(rows) > 0\n"
                "has_cov = any(p.stem.startswith('soil_cov') for p in Path('.').iterdir())\n"
                "assert has_cov, 'Mixed xlsx table soil_cov not staged!'\n"
                "fig = Path('figures/FIG001')\n"
                "fig.mkdir(parents=True, exist_ok=True)\n"
                "(fig / 'figure.svg').write_text('<svg/>', encoding='utf-8')\n"
                "(fig / 'data.csv').write_text('group,mean_y\\nA,2.5\\n', encoding='utf-8')\n"
                "(fig / 'plot.py').write_text('x = 1\\n', encoding='utf-8')\n"
                "(fig / 'caption.md').write_text('Aggregate plot.\\ndata_granularity: AGGREGATE_SUMMARY\\n', encoding='utf-8')\n"
                "(fig / 'statistics.csv').write_text('p\\n0.01\\n', encoding='utf-8')\n"
                "(fig / 'conclusion.md').write_text('Summary.\\ndata_granularity: AGGREGATE_SUMMARY\\n', encoding='utf-8')\n"
                "print(json.dumps({'status':'COMPLETED','decision_result':'SUPPORTS','p_value':0.01,"
                "'n_rows':len(rows),'data_rows_evaluated':len(rows),'error_source_check':'PASS',"
                "'metrics':{'p_value':0.01,'n_rows':len(rows),'data_rows_evaluated':len(rows)}}))\n",
                encoding="utf-8",
            )

            # Run discovery explore (writes FIG001)
            c_disc, p_disc = self._run_cli(
                ["explore", "--workspace", str(ws_dir), "--question", "Q001", "--script-file", str(both_fig_script)]
            )
            self.assertEqual(c_disc, EXIT_OK)
            self.assertEqual(p_disc["outcome_label"], "SURVIVED_PILOT_SCREENING")

            # Register holdout plan via CLI BEFORE select --unlock-holdout!
            c_reg, p_reg = self._run_cli(
                [
                    "explore",
                    "--workspace",
                    str(ws_dir),
                    "--question",
                    "Q001",
                    "--confirm-holdout",
                    "--register-plan-only",
                    "--script-file",
                    str(both_fig_script),
                ]
            )
            self.assertEqual(c_reg, EXIT_OK)
            self.assertEqual(p_reg["status"], "REGISTERED_PLAN")

            # Select Q001 (generating RESEARCH_DESIGN_v01.md) & unlock holdout
            c_sel, p_sel = self._run_cli(
                [
                    "select",
                    "--workspace",
                    str(ws_dir),
                    "--questions",
                    "Q001",
                    "--unlock-holdout",
                    "--reply",
                    "Approve Q001 and unlock holdout.",
                ]
            )
            self.assertEqual(c_sel, EXIT_OK)
            design_txt = (ws_dir / p_sel["research_design"]["design_relpath"]).read_text(encoding="utf-8")
            # R2-P1-8: Incomplete question (missing rival hypotheses / pre-committed equation / MDE) must NOT claim FROZEN_CONFIRMATORY_READY!
            self.assertNotIn("FROZEN_CONFIRMATORY_READY", design_txt)
            self.assertIn("MISSING", design_txt)

            # Confirm on holdout via CLI (also writes FIG001 -> must NOT crash on figure collision, R2-P1-1 & R2-P1-3 & R2-P1-13!)
            c_conf, p_conf = self._run_cli(
                [
                    "explore",
                    "--workspace",
                    str(ws_dir),
                    "--question",
                    "Q001",
                    "--confirm-holdout",
                    "--script-file",
                    str(both_fig_script),
                ]
            )
            self.assertEqual(c_conf, EXIT_OK)
            self.assertEqual(p_conf["outcome_label"], "CONFIRMED_WITHIN_SCOPE")

            # 2. R2-P1-2: Holdout script writing to stderr and exiting 1 MUST still record visible look & SPENT holdout!
            ws_err = Path(tmp) / "ws_err_spend" / "_RESEARCH_DISCOVERY"
            self._run_cli(
                [
                    "start",
                    "--data-dir",
                    str(data_dir),
                    "--workspace",
                    str(ws_err),
                    "--unit-column",
                    "plot_id",
                    "--allow-pilot-scripts",
                    "--advance-to-phase",
                    "1",
                ]
            )
            st_e_store = StateStore(ws_err)
            st_e = st_e_store.load()
            st_e["candidate_questions"] = copy.deepcopy(st["candidate_questions"])
            st_e_store.save(st_e)

            err_script = Path(tmp) / "stderr_leak.py"
            err_script.write_text(
                "import sys\nsys.stderr.write('Holdout slope = 0.42 before crash\\n')\nsys.exit(1)\n",
                encoding="utf-8",
            )
            self._run_cli(
                [
                    "explore",
                    "--workspace",
                    str(ws_err),
                    "--question",
                    "Q001",
                    "--confirm-holdout",
                    "--register-plan-only",
                    "--script-file",
                    str(err_script),
                ]
            )
            self._run_cli(
                [
                    "select",
                    "--workspace",
                    str(ws_err),
                    "--questions",
                    "Q001",
                    "--unlock-holdout",
                    "--reply",
                    "Approve Q001 holdout.",
                ]
            )
            self._run_cli(
                [
                    "explore",
                    "--workspace",
                    str(ws_err),
                    "--question",
                    "Q001",
                    "--confirm-holdout",
                    "--script-file",
                    str(err_script),
                ]
            )
            self.assertEqual(LedgerStore(ws_err).derive_holdout_state()["status"], HoldoutStatus.SPENT.value)

    def test_r3_claude_5hour_quota_limit_and_workspace_dag_and_timed_out_ledger(self) -> None:
        with tempfile.TemporaryDirectory(prefix="eco_r3_") as tmp:
            # 1. Empirical Claude CLI 2.1.358 5-hour limit stdout (rc=1, stderr="", stdout="You've hit your 5-hour limit...")
            # must classify as QUOTA_EXHAUSTED with output_text=None and open circuit breaker, while rc=0 JSON prose passes!
            quota_stub = Path(tmp) / "claude_5h_stub.py"
            quota_stub.write_text(
                "import json, os, sys\n"
                "if os.environ.get('CLAUDE_5H_MODE') == 'prose_ok':\n"
                "    sys.stdout.write(json.dumps({'is_error': False, 'modelUsage': {'claude-opus-5-6': {}}, "
                "'result': \"Bag-limit notice: You've hit your 5-hour limit in recreational angler survey.\"}) + '\\n')\n"
                "    sys.exit(0)\n"
                "sys.stdout.write(\"You've hit your 5-hour limit \\u00b7 resets 3:30pm (America/New_York)\\n\")\n"
                "sys.exit(1)\n",
                encoding="utf-8",
            )
            ws = Path(tmp) / "ws_q" / "_RESEARCH_DISCOVERY"
            ws.mkdir(parents=True)
            reg_ok = AdapterRegistry(
                {
                    "allow_providers": "claude",
                    "providers": {"claude": {"model": "opus", "custom_command": [sys.executable, "-B", str(quota_stub)]}},
                },
                workspace_root=ws,
            )
            t_q = AgentTask(
                task_id="T_5H",
                agent_name="claude",
                role="INDEPENDENT_DISCOVERER",
                phase=PhaseId.PHASE_2_INDEPENDENT_DISCOVERY.value,
                packet_text="blind packet",
                packet_sha256=sha256_text("blind packet"),
                staging_dir=ws,
            )
            old_m = os.environ.get("CLAUDE_5H_MODE")
            try:
                os.environ["CLAUDE_5H_MODE"] = "prose_ok"
                r_prose = reg_ok.run_task("claude", t_q)
                self.assertTrue(r_prose.succeeded)
                self.assertIn("5-hour limit", r_prose.output_text or "")

                os.environ["CLAUDE_5H_MODE"] = "exhausted"
                reg_ex = AdapterRegistry(
                    {
                        "allow_providers": "claude",
                        "providers": {"claude": {"model": "opus", "custom_command": [sys.executable, "-B", str(quota_stub)]}},
                    },
                    workspace_root=ws,
                )
                r_ex1 = reg_ex.run_task("claude", t_q)
                self.assertEqual(r_ex1.status, Availability.QUOTA_EXHAUSTED.value)
                self.assertIsNone(r_ex1.output_text)
                self.assertIn("claude", reg_ex._circuit_breakers)
                self.assertEqual(reg_ex.claude.subprocess_call_count, 1)

                # Second call must short-circuit via circuit breaker (0 extra subprocess calls)!
                r_ex2 = reg_ex.run_task("claude", t_q)
                self.assertEqual(r_ex2.status, Availability.QUOTA_EXHAUSTED.value)
                self.assertIsNone(r_ex2.output_text)
                self.assertEqual(reg_ex.claude.subprocess_call_count, 1)
            finally:
                if old_m is None:
                    os.environ.pop("CLAUDE_5H_MODE", None)
                else:
                    os.environ["CLAUDE_5H_MODE"] = old_m

            # 2. R2-P2-2: LedgerStore.get_family_tests() retains TIMED_OUT terminal runs alongside later COMPLETED runs
            led = LedgerStore(ws)
            led.append_test(
                test_id="T_REUSED",
                question_id="Q001",
                partition="discovery",
                status="TIMED_OUT",
                outcome_label="TIMED_OUT",
            )
            led.append_test(
                test_id="T_REUSED",
                question_id="Q001",
                partition="discovery",
                status="COMPLETED",
                outcome_label="INCONCLUSIVE",
            )
            fam = led.get_family_tests("Q001")
            self.assertEqual([r["status"] for r in fam], ["TIMED_OUT", "COMPLETED"])

            # 3. A-P1-2 [verify]: CLI start/resume binds DAGScheduler to workspace_root so _internal/dag_nodes.json persists!
            d_dir = Path(tmp) / "dag_persist_study"
            d_dir.mkdir()
            (d_dir / "plots.csv").write_text(
                "\n".join(["plot_id,x,y"] + [f"P{i:02d},{i},{i * 2}" for i in range(1, 11)]) + "\n",
                encoding="utf-8",
            )
            stub_py = _write_e2e_phase_stub(Path(tmp) / "dag_stub.py")
            ws_dag = Path(tmp) / "ws_dag" / "_RESEARCH_DISCOVERY"
            cfg_file = Path(tmp) / "dag_cfg.json"
            cfg_file.write_text(
                json.dumps(
                    {
                        "providers": {
                            "claude": {"model": "opus", "custom_command": [sys.executable, "-B", str(stub_py)]},
                        }
                    }
                ),
                encoding="utf-8",
            )
            c_dag, _ = self._run_cli(
                [
                    "start",
                    "--data-dir",
                    str(d_dir),
                    "--workspace",
                    str(ws_dag),
                    "--mode",
                    "Quick",
                    "--allow-providers",
                    "claude",
                    "--advance-to-phase",
                    "2",
                    "--config-json",
                    str(cfg_file),
                ]
            )
            self.assertEqual(c_dag, EXIT_OK)
            self.assertTrue((ws_dag / "_internal" / "dag_nodes.json").is_file())

            # 4. Live E2E edge case (#77/#78): In Quick mode (falsification_reserve_calls=2), when non-proposer claude
            # hits 5-hour QUOTA_EXHAUSTED mid-Phase-7, 0 falsification budget is wasted and gemini audits BOTH Q001 & Q002!
            p7_dir = Path(tmp) / "p7_fallback_study"
            p7_dir.mkdir()
            (p7_dir / "plots.csv").write_text(
                "\n".join(["plot_id,x,y"] + [f"P{i:02d},{i},{i * 2}" for i in range(1, 11)]) + "\n",
                encoding="utf-8",
            )
            cfg_p7_fb: dict[str, Any] = {
                "mode": "Quick",
                "allow_providers": "gemini,claude",
                "providers": {
                    "gemini": {
                        "transport": "agy",
                        "model": "gemini-3.1-pro",
                        "custom_command": [sys.executable, "-B", str(stub_py)],
                    },
                    "claude": {
                        "model": "opus",
                        "custom_command": [sys.executable, "-B", str(quota_stub)],
                    },
                },
            }
            wm_fb = WorkspaceManager(p7_dir)
            led_fb = LedgerStore(wm_fb.workspace_root)
            st_fb_store = StateStore(wm_fb.workspace_root, ledgers=led_fb)
            # First run Phases 0..3 with gemini only so gemini is sole proposer of Q001 & Q002
            cfg_gem_only = copy.deepcopy(cfg_p7_fb)
            cfg_gem_only["allow_providers"] = "gemini"
            ctrl_init = PhaseController(
                wm_fb,
                st_fb_store,
                led_fb,
                AdapterRegistry(cfg_gem_only, workspace_root=wm_fb.workspace_root),
            )
            o_p3 = ctrl_init.run_autonomous_pipeline(None, cfg_gem_only, mode="Quick", stop_after_phase=PhaseId.PHASE_3_CONSOLIDATION.value)
            self.assertEqual(o_p3["exit_code"], EXIT_OK)
            st_fb = o_p3["state"]
            # Consume all non-reserve calls (8 of 10 in Quick mode), leaving strictly the 2 falsification_reserve_calls!
            st_fb["resource_usage"]["agent_calls_used"] = 8
            st_fb["resource_usage"]["falsification_calls_used"] = 0
            st_fb_store.save(st_fb)

            # Fresh process registry with BOTH gemini and claude enabled -> claude hits 5h limit once, gemini audits Q001 & Q002!
            reg_fb = AdapterRegistry(cfg_p7_fb, workspace_root=wm_fb.workspace_root)
            ctrl_fb = PhaseController(wm_fb, st_fb_store, led_fb, reg_fb)
            o_p7 = ctrl_fb.run_phase_7(st_fb, cfg_p7_fb)
            self.assertEqual(o_p7["exit_code"], EXIT_OK)
            self.assertEqual(reg_fb.claude.subprocess_call_count, 1)
            short_qs = [q for q in o_p7["state"]["candidate_questions"] if q.get("shortlisted")]
            self.assertEqual(len(short_qs), 2)
            self.assertTrue(all(q.get("falsification_completed") is True for q in short_qs))


if __name__ == "__main__":
    unittest.main()
