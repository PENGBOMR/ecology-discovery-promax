"""Atomic 28-key RESEARCH_STATE.json store, INV-01..10 validator, and OS kernel lock."""

from __future__ import annotations

import csv
import hashlib
import io
import json
import math
import os
import platform
import tempfile
import time
import uuid
from collections.abc import Callable
from pathlib import Path
from typing import Any

from .ledgers import LedgerStore
from .models import (
    Availability,
    BudgetLimits,
    CandidateVerdict,
    ExecutionMode,
    GateStatus,
    HoldoutStatus,
    LockAcquisitionError,
    PhaseId,
    ProjectStatus,
    REQUIRED_STATE_KEYS_28,
    SKILL_VERSION,
    StateInvariantError,
    sha256_text,
    utc_now_iso,
)

_PHASE_ORDER: dict[str, int] = {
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


def _fsync_parent_dir_posix(path: Path) -> None:
    if os.name == "nt":
        return
    try:
        dir_fd = os.open(str(path.parent), os.O_RDONLY)
        try:
            os.fsync(dir_fd)
        finally:
            os.close(dir_fd)
    except OSError:
        pass


def atomic_write_bytes(path: Path, data: bytes, max_attempts: int = 6) -> str:
    """Write bytes to temp file, fsync, and os.replace atomically with retry backoff."""
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_str = tempfile.mkstemp(dir=str(path.parent), prefix=".tmp-")
    tmp_path = Path(tmp_str)
    try:
        with os.fdopen(fd, "wb") as fh:
            fh.write(data)
            fh.flush()
            os.fsync(fh.fileno())
        for attempt in range(max_attempts):
            try:
                os.replace(str(tmp_path), str(path))
                break
            except PermissionError:
                if attempt == max_attempts - 1:
                    raise
                time.sleep(0.05 * (2**attempt))
        _fsync_parent_dir_posix(path)
    finally:
        if tmp_path.exists():
            try:
                tmp_path.unlink()
            except OSError:
                pass
    return hashlib.sha256(data).hexdigest()


def atomic_write_json(path: Path, payload: Any) -> str:
    raw = (json.dumps(payload, ensure_ascii=False, indent=2) + "\n").encode("utf-8")
    json.loads(raw.decode("utf-8"))
    return atomic_write_bytes(path, raw)


def _sanitize_csv_cell(value: Any) -> Any:
    """Neutralize spreadsheet formula-injection prefixes while preserving negative numbers (A-P2-6)."""
    if value is None:
        return ""
    if isinstance(value, (int, float, bool)):
        return value
    s = str(value)
    if not s:
        return ""
    stripped = s.lstrip(" \t\r\n")
    if not stripped:
        return s
    first = stripped[0]
    if first in {"=", "@"} or s[0] in {"\t", "\r"} and stripped.startswith(("=", "+", "-", "@")):
        return f"'{s}"
    if first in {"+", "-"}:
        try:
            num = float(stripped)
            if math.isfinite(num):
                return s
        except ValueError:
            pass
        return f"'{s}"
    return s


class CoordinatorLock:
    """Non-inheritable OS kernel file lock + nonce-guarded owner file + control inbox."""

    def __init__(self, workspace_root: Path) -> None:
        self.workspace_root = Path(workspace_root)
        self.internal_dir = self.workspace_root / "_internal"
        self.lock_path = self.internal_dir / "coordinator.lock"
        self.owner_path = self.internal_dir / "coordinator.owner.json"
        self._fh: Any = None
        self._acquired = False
        self._owner_nonce: str | None = None

    def acquire(self) -> CoordinatorLock:
        if self._acquired:
            return self
        self.internal_dir.mkdir(parents=True, exist_ok=True)
        fh = self.lock_path.open("a+b")
        try:
            os.set_inheritable(fh.fileno(), False)
            if os.name == "nt":
                import msvcrt

                fh.seek(0)
                msvcrt.locking(fh.fileno(), msvcrt.LK_NBLCK, 1)
            else:
                import fcntl

                fcntl.flock(fh.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError as exc:
            fh.close()
            owner_info = ""
            if self.owner_path.is_file():
                try:
                    owner_info = f" Owner: {self.owner_path.read_text(encoding='utf-8').strip()}"
                except OSError:
                    owner_info = ""
            raise LockAcquisitionError(
                f"Another active coordinator holds workspace lock '{self.lock_path}'.{owner_info}"
            ) from exc

        self._fh = fh
        self._acquired = True
        self._owner_nonce = uuid.uuid4().hex
        owner_payload = {
            "pid": os.getpid(),
            "host": platform.node(),
            "acquired_utc": utc_now_iso(),
            "nonce": self._owner_nonce,
        }
        try:
            atomic_write_json(self.owner_path, owner_payload)
        except OSError:
            pass
        return self

    def release(self) -> None:
        if not self._acquired or self._fh is None:
            return
        # Delete owner metadata BEFORE unlocking so we never unlink the next owner's file (A-P2-1)
        if self.owner_path.is_file():
            try:
                cur_owner = json.loads(self.owner_path.read_text(encoding="utf-8"))
                if not self._owner_nonce or cur_owner.get("nonce") == self._owner_nonce:
                    self.owner_path.unlink()
            except (OSError, json.JSONDecodeError):
                pass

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
            try:
                self._fh.close()
            finally:
                self._fh = None
                self._acquired = False
                self._owner_nonce = None

    def __enter__(self) -> CoordinatorLock:
        return self.acquire()

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        self.release()


def submit_control_command(
    workspace_root: Path, command_kind: str, payload: dict[str, Any] | None = None
) -> Path:
    """Drop an out-of-band pause or decision message without acquiring CoordinatorLock."""
    ctrl_dir = Path(workspace_root) / "_internal" / "control"
    ctrl_dir.mkdir(parents=True, exist_ok=True)
    ts = int(time.time() * 1000)
    target = ctrl_dir / f"{ts:015d}_{uuid.uuid4().hex[:8]}_{command_kind}.json"
    msg = {
        "command_kind": command_kind,
        "submitted_utc": utc_now_iso(),
        "payload": dict(payload or {}),
    }
    atomic_write_json(target, msg)
    return target


def ack_control_command(workspace_root: Path, file_name: str) -> None:
    """Acknowledge and archive a successfully applied control message (A-P1-8)."""
    ctrl_dir = Path(workspace_root) / "_internal" / "control"
    src = ctrl_dir / file_name
    if not src.is_file():
        return
    processed_dir = ctrl_dir / "processed"
    processed_dir.mkdir(parents=True, exist_ok=True)
    try:
        os.replace(str(src), str(processed_dir / src.name))
    except OSError:
        pass


def reject_control_command(workspace_root: Path, file_name: str, error_reason: str) -> None:
    """Quarantine a failed control message into rejected/ without losing sibling messages (A-P1-8)."""
    ctrl_dir = Path(workspace_root) / "_internal" / "control"
    src = ctrl_dir / file_name
    rejected_dir = ctrl_dir / "rejected"
    rejected_dir.mkdir(parents=True, exist_ok=True)
    if src.is_file():
        try:
            data = json.loads(src.read_text(encoding="utf-8"))
            if not isinstance(data, dict):
                data = {"raw": data}
        except (OSError, json.JSONDecodeError):
            data = {}
        data["rejected_utc"] = utc_now_iso()
        data["rejection_error"] = str(error_reason)
        try:
            atomic_write_json(rejected_dir / src.name, data)
            src.unlink()
            return
        except OSError:
            pass


def process_control_commands(
    workspace_root: Path,
    handler: Callable[[dict[str, Any]], None],
) -> list[dict[str, Any]]:
    """Apply pending control commands one at a time, acknowledging only after handler succeeds (A-P1-8)."""
    pending = poll_control_commands(workspace_root, consume=False)
    applied: list[dict[str, Any]] = []
    for cmd in pending:
        fname = str(cmd.get("_file_name", ""))
        try:
            handler(cmd)
        except Exception as exc:  # noqa: BLE001
            if fname:
                reject_control_command(workspace_root, fname, f"{type(exc).__name__}: {exc}")
            continue
        if fname:
            ack_control_command(workspace_root, fname)
        applied.append(cmd)
    return applied


def poll_control_commands(workspace_root: Path, consume: bool = True) -> list[dict[str, Any]]:
    """Read pending out-of-band control messages in chronological order."""
    ctrl_dir = Path(workspace_root) / "_internal" / "control"
    if not ctrl_dir.is_dir():
        return []
    items: list[dict[str, Any]] = []
    for p in sorted(ctrl_dir.glob("*.json")):
        try:
            data = json.loads(p.read_text(encoding="utf-8"))
            if not isinstance(data, dict):
                raise ValueError("Control payload must be a JSON object")
        except (OSError, json.JSONDecodeError, ValueError) as exc:
            if consume:
                reject_control_command(workspace_root, p.name, str(exc))
            continue
        data["_file_name"] = p.name
        items.append(data)
        if consume:
            ack_control_command(workspace_root, p.name)
    return items


# Compatibility aliases matching ORCHESTRATION_DECISIONS.md §4 Slice 1
submit_control_request = submit_control_command
poll_control_requests = poll_control_commands


def validate_state_invariants(
    state: dict[str, Any],
    ledgers: LedgerStore | None = None,
    previous_state: dict[str, Any] | None = None,
) -> None:
    """Validate all 28 required keys, 14 states, and 10 cross-field invariants (INV-01..10)."""
    if not isinstance(state, dict):
        raise StateInvariantError("RESEARCH_STATE payload must be a JSON object.")

    missing = [k for k in REQUIRED_STATE_KEYS_28 if k not in state]
    if missing:
        raise StateInvariantError(f"Missing required RESEARCH_STATE keys: {missing}")

    valid_statuses = {s.value for s in ProjectStatus}
    proj_status = state.get("project_status")
    if proj_status not in valid_statuses:
        raise StateInvariantError(
            f"Invalid project_status '{proj_status}'. Must be one of {sorted(valid_statuses)}."
        )

    valid_phases = {p.value for p in PhaseId}
    cur_phase = state.get("current_phase")
    if cur_phase not in valid_phases:
        raise StateInvariantError(
            f"Invalid current_phase '{cur_phase}'. Must be one of {sorted(valid_phases)}."
        )

    # INV-01: Ledger-State Parity (including per-kind counts, A-P2-5)
    if ledgers is not None:
        expected_summary = ledgers.compute_epistemic_summary()
        actual_summary = state.get("epistemic_ledger_summary", {})
        if actual_summary.get("total_looks") != expected_summary["total_looks"]:
            raise StateInvariantError(
                f"INV-01 violation: state total_looks ({actual_summary.get('total_looks')}) "
                f"!= looks.jsonl count ({expected_summary['total_looks']})."
            )
        if actual_summary.get("total_looks_by_kind") is not None and (
            dict(actual_summary.get("total_looks_by_kind") or {})
            != expected_summary["total_looks_by_kind"]
        ):
            raise StateInvariantError(
                "INV-01 violation: state total_looks_by_kind mismatches looks.jsonl breakdown."
            )
        if len(state.get("pilot_experiments", [])) != expected_summary["unique_pilot_tests_count"]:
            raise StateInvariantError(
                f"INV-01 violation: pilot_experiments count ({len(state.get('pilot_experiments', []))}) "
                f"!= unique tests in tests.jsonl ({expected_summary['unique_pilot_tests_count']})."
            )

    # INV-02: PI Block Referential Integrity
    pending_decisions = state.get("pending_pi_decisions", [])
    active_dec_ids = {
        str(d.get("decision_id"))
        for d in pending_decisions
        if isinstance(d, dict) and d.get("status", "PENDING") == "PENDING"
    }
    blocked_tasks = state.get("blocked_tasks", [])
    has_pi_blocked_task = False
    for blk in blocked_tasks:
        if isinstance(blk, dict) and blk.get("reason") == "BLOCKED_ON_PI":
            has_pi_blocked_task = True
            did = str(blk.get("decision_id", ""))
            if did not in active_dec_ids:
                raise StateInvariantError(
                    f"INV-02 violation: BLOCKED_ON_PI task '{blk.get('task_id')}' "
                    f"references missing/settled decision '{did}'."
                )
    if proj_status == ProjectStatus.WAITING_FOR_PI.value:
        if state.get("running_tasks"):
            raise StateInvariantError("INV-02 violation: WAITING_FOR_PI cannot have running_tasks.")
        if not active_dec_ids:
            raise StateInvariantError(
                "INV-02 violation: WAITING_FOR_PI requires at least one active pending_pi_decisions item."
            )
        if int((state.get("execution_disclosure") or {}).get("runnable_ready_tasks", 0)) > 0:
            raise StateInvariantError(
                "INV-02 violation: WAITING_FOR_PI cannot be entered while runnable READY tasks remain."
            )

    # INV-03: Hard-Gate GO Invariant (all 4 G1..G4 must explicitly equal PASS, and Phase 7 done)
    for q in state.get("candidate_questions", []):
        if not isinstance(q, dict):
            continue
        if q.get("verdict") == CandidateVerdict.GO.value:
            gates = q.get("gates_g1_g4") or {}
            req_gates = ("G1", "G2", "G3", "G4")
            non_pass = [g for g in req_gates if gates.get(g) != GateStatus.PASS.value]
            if non_pass or not q.get("falsification_completed", False):
                raise StateInvariantError(
                    f"INV-03 violation: question '{q.get('question_id')}' has GO verdict "
                    f"without completed falsification and 4 PASS hard gates (failed/unknown: {non_pass})."
                )
            if q.get("falsified_estimand_version") != q.get("estimand_version", 1):
                raise StateInvariantError(
                    f"INV-03/INV-09 violation: question '{q.get('question_id')}' GO verdict "
                    "belongs to a stale estimand_version."
                )

    # INV-04: Zero Absent-Agent Fabrication (distinguishing Phase 2 timeout -> later Phase 5/7 success, A-P0-8)
    avail_map = state.get("available_agents", {})
    frozen_props = (state.get("frozen_proposals") or {}).get("proposals", {})
    completed_sessions_by_agent: dict[str, int] = {}
    phase2_sessions_by_agent: dict[str, int] = {}
    for ses in state.get("agent_sessions", []):
        if isinstance(ses, dict) and ses.get("status") == "COMPLETED" and ses.get("agent"):
            ag_name = str(ses["agent"])
            completed_sessions_by_agent[ag_name] = completed_sessions_by_agent.get(ag_name, 0) + 1
            if str(ses.get("task_id", "")).startswith("P2_"):
                phase2_sessions_by_agent[ag_name] = phase2_sessions_by_agent.get(ag_name, 0) + 1

    for agent_name, agent_meta in avail_map.items():
        if not isinstance(agent_meta, dict) or agent_name == "agora":
            continue
        is_avail = agent_meta.get("availability") == Availability.AVAILABLE.value
        outputs_cnt = int(agent_meta.get("outputs", 0))
        logged_completed = completed_sessions_by_agent.get(agent_name, 0)
        logged_p2 = phase2_sessions_by_agent.get(agent_name, 0)

        f_rec = frozen_props.get(agent_name)
        if not is_avail and outputs_cnt == 0 and logged_p2 == 0 and isinstance(f_rec, dict):
            if f_rec.get("sha256") is not None or f_rec.get("status") == "FROZEN":
                raise StateInvariantError(
                    f"INV-04 violation: unavailable agent '{agent_name}' cannot have a frozen proposal hash."
                )
        if not is_avail and outputs_cnt == 0 and logged_completed == 0:
            for dis in state.get("unresolved_disagreements", []):
                positions = dis.get("agent_positions", {}) if isinstance(dis, dict) else {}
                pos_val = positions.get(agent_name)
                if pos_val and pos_val not in {"ABSENT", "NOT_PARTICIPATING"}:
                    raise StateInvariantError(
                        f"INV-04 violation: unavailable agent '{agent_name}' has fabricated opinion in disagreements."
                    )

    # INV-05: Monotonic Cycle 1 Freeze (against previous_state AND on-disk FREEZE_MANIFEST.json, A-P2-5)
    curr_fp = state.get("frozen_proposals") or {}
    if previous_state is not None:
        prev_fp = previous_state.get("frozen_proposals") or {}
        if prev_fp.get("cycle_1_closed") is True:
            if curr_fp.get("cycle_1_closed") is not True:
                raise StateInvariantError("INV-05 violation: closed Cycle 1 proposal freeze cannot reopen.")
            prev_hashes = {
                k: v.get("sha256")
                for k, v in (prev_fp.get("proposals") or {}).items()
                if isinstance(v, dict)
            }
            curr_hashes = {
                k: v.get("sha256")
                for k, v in (curr_fp.get("proposals") or {}).items()
                if isinstance(v, dict)
            }
            if prev_hashes != curr_hashes:
                raise StateInvariantError(
                    "INV-05 violation: Cycle 1 frozen proposal SHA-256 digests cannot mutate after closure."
                )
    if ledgers is not None:
        manifest_disk = ledgers.workspace_root / "02_INDEPENDENT_DISCOVERY" / "frozen" / "FREEZE_MANIFEST.json"
        if manifest_disk.is_file():
            try:
                disk_obj = json.loads(manifest_disk.read_text(encoding="utf-8"))
            except (OSError, json.JSONDecodeError):
                disk_obj = {}
            if disk_obj.get("closed") is True:
                if curr_fp.get("cycle_1_closed") is not True:
                    raise StateInvariantError(
                        "INV-05 violation: FREEZE_MANIFEST.json is sealed on disk, so cycle_1_closed cannot be False."
                    )
                disk_hashes = {
                    k: v.get("sha256")
                    for k, v in (disk_obj.get("proposals") or {}).items()
                    if isinstance(v, dict)
                }
                curr_hashes = {
                    k: v.get("sha256")
                    for k, v in (curr_fp.get("proposals") or {}).items()
                    if isinstance(v, dict)
                }
                if disk_hashes and curr_hashes != disk_hashes:
                    raise StateInvariantError(
                        "INV-05 violation: state frozen_proposals digests diverge from sealed FREEZE_MANIFEST.json."
                    )

    # INV-06: Monotonic Holdout Spend
    hold_data = state.get("reserved_validation_data") or {}
    h_status = hold_data.get("status", HoldoutStatus.NONE.value)
    valid_hold_statuses = {h.value for h in HoldoutStatus}
    if h_status not in valid_hold_statuses:
        raise StateInvariantError(f"INV-06 violation: invalid holdout status '{h_status}'.")
    if ledgers is not None:
        ledger_hold = ledgers.derive_holdout_state()
        if ledger_hold["status"] in {HoldoutStatus.OPENED.value, HoldoutStatus.SPENT.value}:
            if h_status != ledger_hold["status"]:
                raise StateInvariantError(
                    f"INV-06 violation: holdout status '{h_status}' mismatches ledger '{ledger_hold['status']}'."
                )
    if previous_state is not None:
        prev_h = (previous_state.get("reserved_validation_data") or {}).get("status")
        if prev_h == HoldoutStatus.SPENT.value and h_status != HoldoutStatus.SPENT.value:
            raise StateInvariantError("INV-06 violation: SPENT holdout cannot become unspent.")
        if prev_h == HoldoutStatus.OPENED.value and h_status in {
            HoldoutStatus.NONE.value,
            HoldoutStatus.LOCKED.value,
        }:
            raise StateInvariantError("INV-06 violation: OPENED holdout cannot revert to LOCKED/NONE.")

    # INV-07: Confirmation Provenance (bound to estimand_version, A-P1-15)
    valid_confirms: set[tuple[str, int]] = set()
    if ledgers is not None:
        for ev in ledgers.read_all("evidence"):
            crec = ev.get("confirmation_record")
            if (
                isinstance(crec, dict)
                and crec.get("permitted") is True
                and crec.get("label") == "CONFIRMED_WITHIN_SCOPE"
                and crec.get("partition") in {"holdout", "independent"}
            ):
                ev_ver = int(crec.get("estimand_version") or ev.get("estimand_version") or 1)
                valid_confirms.add((str(crec.get("question_id")), ev_ver))
    for q in state.get("candidate_questions", []):
        if isinstance(q, dict) and q.get("confirmation_status") == "CONFIRMED_WITHIN_SCOPE":
            qid = str(q.get("question_id"))
            q_ver = int(q.get("estimand_version", 1))
            if ledgers is not None and (qid, q_ver) not in valid_confirms:
                raise StateInvariantError(
                    f"INV-07 violation: question '{qid}' (estimand_version={q_ver}) marked CONFIRMED_WITHIN_SCOPE "
                    "without valid matching-version holdout/independent ledger confirmation."
                )

    # INV-08: Idea Conservation After Phase 3 (rollback-safe & consolidation_id-aware, A-P0-7, B7)
    disc_meta = state.get("execution_disclosure") or {}
    phase_idx = _PHASE_ORDER.get(str(cur_phase), 0)
    rolled_back_pre_p3 = bool(disc_meta.get("rolled_back_to_pre_phase3")) and phase_idx < 3
    if ledgers is not None and not rolled_back_pre_p3:
        prov = ledgers.read_all("provenance")
        active_cons_id = disc_meta.get("active_consolidation_id")
        if prov:
            known_qids = {
                str(q.get("question_id"))
                for q in state.get("candidate_questions", [])
                if isinstance(q, dict) and q.get("question_id")
            }
            for prec in prov:
                rec_cons = prec.get("consolidation_id")
                if rec_cons != active_cons_id:
                    continue
                disp = prec.get("disposition", "MAPPED")
                if disp == "NO_NEW_QUESTION_KEEP":
                    continue
                mapped_qids = [str(x) for x in prec.get("mapped_question_ids", []) if x]
                if not mapped_qids or not all(mq in known_qids for mq in mapped_qids):
                    raise StateInvariantError(
                        f"INV-08 violation: source idea '{prec.get('source_id')}' lacks conserved mapping in candidate_questions."
                    )

    # INV-09: Estimand Version Binding across Pilot / Verdict Records
    q_est_versions = {
        str(q.get("question_id")): int(q.get("estimand_version", 1))
        for q in state.get("candidate_questions", [])
        if isinstance(q, dict) and q.get("question_id")
    }
    for q in state.get("candidate_questions", []):
        if not isinstance(q, dict):
            continue
        qid = str(q.get("question_id"))
        cur_ev = q_est_versions.get(qid, 1)
        if q.get("pilot_screening_status") == "SURVIVED_PILOT_SCREENING":
            if int(q.get("pilot_estimand_version", cur_ev)) != cur_ev:
                raise StateInvariantError(
                    f"INV-09 violation: question '{qid}' retains stale SURVIVED_PILOT_SCREENING after estimand_version bump."
                )

    # INV-10: Disjoint Task Buckets & No Silent DAG Deadlock
    comp_ids = {str(t) for t in state.get("completed_tasks", [])}
    run_ids = {str(t) for t in state.get("running_tasks", [])}
    pend_ids = {str(t) for t in state.get("pending_tasks", [])}
    fail_ids = {
        str(t.get("task_id") if isinstance(t, dict) else t)
        for t in state.get("failed_tasks", [])
    }
    blk_ids = {
        str(t.get("task_id") if isinstance(t, dict) else t)
        for t in state.get("blocked_tasks", [])
    }
    buckets = [
        ("completed", comp_ids),
        ("running", run_ids),
        ("pending", pend_ids),
        ("failed", fail_ids),
        ("blocked", blk_ids),
    ]
    for idx_a in range(len(buckets)):
        for idx_b in range(idx_a + 1, len(buckets)):
            overlap = buckets[idx_a][1] & buckets[idx_b][1]
            if overlap:
                raise StateInvariantError(
                    f"INV-10 violation: task IDs {sorted(overlap)} appear in both '{buckets[idx_a][0]}' and '{buckets[idx_b][0]}'."
                )
    if (blk_ids and not pend_ids and not run_ids) and not (
        active_dec_ids
        or has_pi_blocked_task
        or proj_status
        in {
            ProjectStatus.WAITING_FOR_PI.value,
            ProjectStatus.PAUSED.value,
            ProjectStatus.BLOCKED.value,
            ProjectStatus.FAILED.value,
        }
    ):
        raise StateInvariantError(
            "INV-10 violation: blocked tasks remain with no runnable path, no active PI decision, and non-terminal status."
        )


class StateStore:
    """Manages atomic persistence, disk-backed pending CSV views, and ledger-preserving checkpoints."""

    def __init__(self, workspace_root: Path, ledgers: LedgerStore | None = None) -> None:
        self.workspace_root = Path(workspace_root)
        self.ledgers = ledgers or LedgerStore(self.workspace_root)
        self.state_path = self.workspace_root / "00_PROJECT" / "RESEARCH_STATE.json"
        self.checkpoints_dir = self.workspace_root / "_internal" / "checkpoints"
        self.pending_views_dir = self.workspace_root / "_internal" / "pending_views"
        self._pending_csv_views: dict[str, tuple[list[str], list[dict[str, Any]]]] = {}

    def initialize(
        self,
        *,
        project_name: str,
        project_root_rel: str = "_RESEARCH_DISCOVERY",
        mode: str | ExecutionMode = ExecutionMode.STANDARD,
        project_id: str | None = None,
        memory_dir: str | None = None,
        coordinator_id: str = "ecology-discovery-promax/0.1-trial",
    ) -> dict[str, Any]:
        resolved_mode = ExecutionMode.from_any(mode)
        limits = BudgetLimits.for_mode(resolved_mode)
        now = utc_now_iso()
        pid = project_id or f"prj_{now[:10].replace('-', '')}_{uuid.uuid4().hex[:8]}"
        state: dict[str, Any] = {
            "project_id": pid,
            "project_name": project_name,
            "project_root": project_root_rel,
            "skill_version": SKILL_VERSION,
            "current_phase": PhaseId.PHASE_0_INIT.value,
            "project_status": ProjectStatus.INITIALIZING.value,
            "available_agents": {},
            "agent_sessions": [],
            "completed_tasks": [],
            "running_tasks": [],
            "pending_tasks": [],
            "failed_tasks": [],
            "blocked_tasks": [],
            "pending_pi_decisions": [],
            "frozen_proposals": {
                "cycle_1_closed": False,
                "cross_review_unlocked": False,
                "manifest_relpath": None,
                "proposals": {},
                "addendum_cycles": [],
            },
            "candidate_questions": [],
            "active_hypotheses": [],
            "rejected_hypotheses": [],
            "unresolved_disagreements": [],
            "pilot_experiments": [],
            "reserved_validation_data": self.ledgers.derive_holdout_state(),
            "resource_usage": {
                "mode": resolved_mode.value,
                "limits": limits.to_dict(),
                "agent_calls_used": 0,
                "falsification_calls_used": 0,
                "falsification_reserve_remaining": limits.falsification_reserve_calls,
                "wall_clock_s": 0.0,
                "pilot_cpu_s": 0.0,
                "retries_used": 0,
                "paid_api_calls": 0,
            },
            "data_versions": [],
            "last_checkpoint": {
                "checkpoint_id": None,
                "state_revision": 0,
                "phase": PhaseId.PHASE_0_INIT.value,
                "relpath": None,
                "created_utc": None,
            },
            "next_actions": ["Run Phase 0 capability probe and raw asset inventory."],
            "epistemic_ledger_summary": self.ledgers.compute_epistemic_summary(),
            "memory_sync": {
                "enabled": bool(memory_dir),
                "memory_dir_configured": bool(memory_dir),
                "startup_pi_matches": [],
                "released_post_freeze": False,
                "reused_data_warnings": [],
                "last_synced_revision": None,
            },
            "execution_disclosure": {
                "state_revision": 0,
                "created_utc": now,
                "updated_at_utc": now,
                "coordinator_history": [{"coordinator": coordinator_id, "at_utc": now}],
                "has_background_daemon": False,
                "runs_after_process_exit": False,
                "notice": (
                    "Research advances only while an active orchestrate_discovery.py process or host "
                    "session is running; closing the process or sleeping the computer stops execution "
                    "until resume is invoked."
                ),
                "view_sync_pending": [],
            },
        }
        self.save(state)
        return state

    def sync_from_ledgers(self, state: dict[str, Any]) -> dict[str, Any]:
        """Recompute ledger-owned state fields so rollbacks never erase looks or holdout spend."""
        state["epistemic_ledger_summary"] = self.ledgers.compute_epistemic_summary()
        state["pilot_experiments"] = self.ledgers.get_latest_pilot_experiments()
        ledger_holdout = self.ledgers.derive_holdout_state()
        if ledger_holdout["status"] != HoldoutStatus.NONE.value or not state.get(
            "reserved_validation_data"
        ):
            state["reserved_validation_data"] = ledger_holdout

        # Clear pre-Phase-3 rollback exemption as soon as state enters Phase 3+ (A-P0-7)
        disc = state.setdefault("execution_disclosure", {})
        if _PHASE_ORDER.get(str(state.get("current_phase")), 0) >= 3:
            disc.pop("rolled_back_to_pre_phase3", None)
        return state

    def _reconcile_sealed_freeze_manifest(self, state: dict[str, Any]) -> None:
        """Recover Cycle 1 freeze state when FREEZE_MANIFEST.json sealed before save() completed (N2)."""
        manifest_rel = "02_INDEPENDENT_DISCOVERY/frozen/FREEZE_MANIFEST.json"
        manifest_disk = self.workspace_root / manifest_rel
        if not manifest_disk.is_file():
            return
        try:
            disk_obj = json.loads(manifest_disk.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            return
        if not isinstance(disk_obj, dict) or (
            disk_obj.get("closed") is not True and disk_obj.get("cycle_1_closed") is not True
        ):
            return
        disk_props = disk_obj.get("proposals")
        if not isinstance(disk_props, dict) or not disk_props:
            return

        frozen_agents: list[str] = []
        for ag_name, rec in disk_props.items():
            if not isinstance(rec, dict):
                return
            if rec.get("status") == "FROZEN":
                rel = str(rec.get("frozen_relpath") or "").strip()
                expected_sha = str(rec.get("sha256") or "").strip()
                if not rel or not expected_sha or ".." in Path(rel).parts:
                    return
                fpath = (self.workspace_root / rel).resolve()
                try:
                    fpath.relative_to(self.workspace_root.resolve())
                except ValueError:
                    return
                if not fpath.is_file():
                    return
                actual_sha = hashlib.sha256(fpath.read_bytes()).hexdigest()
                if actual_sha != expected_sha:
                    return
                frozen_agents.append(str(ag_name))

        if not frozen_agents:
            return

        fp = state.setdefault("frozen_proposals", {})
        curr_props = fp.get("proposals")
        curr_hashes = {
            k: v.get("sha256")
            for k, v in (curr_props.items() if isinstance(curr_props, dict) else ())
            if isinstance(v, dict)
        }
        disk_hashes = {
            k: v.get("sha256") for k, v in disk_props.items() if isinstance(v, dict)
        }
        if fp.get("cycle_1_closed") is not True or curr_hashes != disk_hashes:
            merged_props = {k: json.loads(json.dumps(v)) for k, v in disk_props.items()}
            if isinstance(curr_props, dict):
                for k, v in curr_props.items():
                    if k not in merged_props and isinstance(v, dict) and int(v.get("cycle_id", 1)) > 1:
                        merged_props[k] = v
            fp["cycle_1_closed"] = True
            fp["cross_review_unlocked"] = True
            fp["manifest_relpath"] = manifest_rel
            fp["proposals"] = merged_props
            if disk_obj.get("packet_sha256") and not fp.get("packet_sha256"):
                fp["packet_sha256"] = disk_obj["packet_sha256"]

            avail = state.setdefault("available_agents", {})
            for ag_name in frozen_agents:
                meta = avail.get(ag_name)
                if isinstance(meta, dict):
                    meta["outputs"] = max(1, int(meta.get("outputs", 0)))

    def load(self) -> dict[str, Any]:
        state: dict[str, Any] | None = None
        if self.state_path.is_file():
            try:
                state = json.loads(self.state_path.read_text(encoding="utf-8"))
            except (OSError, json.JSONDecodeError):
                state = None
        if state is None:
            state = self._load_latest_valid_checkpoint()
        if state is None:
            raise FileNotFoundError(
                f"No valid RESEARCH_STATE.json or checkpoint found under '{self.workspace_root}'."
            )
        self._reload_disk_pending_views()
        self._reconcile_sealed_freeze_manifest(state)
        if (
            _PHASE_ORDER.get(str(state.get("current_phase")), 0) < 3
            and not state.get("candidate_questions")
            and self.ledgers.read_all("provenance")
        ):
            state.setdefault("execution_disclosure", {})["rolled_back_to_pre_phase3"] = True
        self.sync_from_ledgers(state)
        validate_state_invariants(state, ledgers=self.ledgers)
        return state

    def _load_latest_valid_checkpoint(self) -> dict[str, Any] | None:
        if not self.checkpoints_dir.is_dir():
            return None
        for ckpt in sorted(self.checkpoints_dir.glob("ckpt_*.json"), reverse=True):
            try:
                payload = json.loads(ckpt.read_text(encoding="utf-8"))
                snap = payload.get("state") if "state" in payload else payload
                if isinstance(snap, dict) and all(k in snap for k in REQUIRED_STATE_KEYS_28):
                    return snap
            except (OSError, json.JSONDecodeError):
                continue
        return None

    def save(self, state: dict[str, Any]) -> str:
        prev: dict[str, Any] | None = None
        if self.state_path.is_file():
            try:
                prev = json.loads(self.state_path.read_text(encoding="utf-8"))
            except (OSError, json.JSONDecodeError):
                prev = None

        self.sync_from_ledgers(state)
        self.flush_pending_views(state)

        disc = state.setdefault("execution_disclosure", {})
        disc["state_revision"] = int(disc.get("state_revision", 0)) + 1
        disc["updated_at_utc"] = utc_now_iso()
        disc["has_background_daemon"] = False

        validate_state_invariants(state, ledgers=self.ledgers, previous_state=prev)
        return atomic_write_json(self.state_path, state)

    def _pending_view_sidecar(self, rel_path: str) -> Path:
        digest = sha256_text(rel_path)[:16]
        return self.pending_views_dir / f"pending_{digest}.json"

    def _reload_disk_pending_views(self) -> None:
        if not self.pending_views_dir.is_dir():
            return
        for p in sorted(self.pending_views_dir.glob("pending_*.json")):
            try:
                obj = json.loads(p.read_text(encoding="utf-8"))
                rel = str(obj["rel_path"])
                if rel not in self._pending_csv_views:
                    self._pending_csv_views[rel] = (
                        list(obj["fieldnames"]),
                        list(obj["rows"]),
                    )
            except (OSError, json.JSONDecodeError, KeyError):
                continue

    def write_csv_view(
        self,
        rel_path: str,
        fieldnames: list[str],
        rows: list[dict[str, Any]],
        state: dict[str, Any] | None = None,
    ) -> bool:
        """Regenerate a CSV view; persist pending payload on disk when Excel holds lock (D22, A-P2-2)."""
        target = self.workspace_root / rel_path
        buf = io.StringIO()
        writer = csv.DictWriter(buf, fieldnames=fieldnames, extrasaction="ignore", lineterminator="\n")
        writer.writeheader()
        for r in rows:
            writer.writerow({k: _sanitize_csv_cell(r.get(k)) for k in fieldnames})
        raw = buf.getvalue().encode("utf-8")
        sidecar = self._pending_view_sidecar(rel_path)
        try:
            atomic_write_bytes(target, raw, max_attempts=3)
            self._pending_csv_views.pop(rel_path, None)
            if sidecar.exists():
                try:
                    sidecar.unlink()
                except OSError:
                    pass
            if state is not None:
                pending_list = state.setdefault("execution_disclosure", {}).setdefault(
                    "view_sync_pending", []
                )
                if rel_path in pending_list:
                    pending_list.remove(rel_path)
            return True
        except PermissionError:
            self._pending_csv_views[rel_path] = (list(fieldnames), [dict(r) for r in rows])
            try:
                atomic_write_json(
                    sidecar,
                    {"rel_path": rel_path, "fieldnames": list(fieldnames), "rows": [dict(r) for r in rows]},
                )
            except OSError:
                pass
            if state is not None:
                pending_list = state.setdefault("execution_disclosure", {}).setdefault(
                    "view_sync_pending", []
                )
                if rel_path not in pending_list:
                    pending_list.append(rel_path)
            return False

    def flush_pending_views(self, state: dict[str, Any] | None = None) -> None:
        self._reload_disk_pending_views()
        for rel_path, (fnames, rows) in list(self._pending_csv_views.items()):
            self.write_csv_view(rel_path, fnames, rows, state=state)

    def create_checkpoint(self, state: dict[str, Any], label: str = "") -> dict[str, Any]:
        self.checkpoints_dir.mkdir(parents=True, exist_ok=True)
        rev = int(state.get("execution_disclosure", {}).get("state_revision", 0))
        phase = str(state.get("current_phase", PhaseId.PHASE_0_INIT.value))
        clean_label = "".join(ch if ch.isalnum() or ch in "_-" else "_" for ch in label).strip("_")
        suffix = f"_{clean_label}" if clean_label else ""
        ckpt_id = f"ckpt_{rev:04d}_{phase}{suffix}"
        relpath = f"_internal/checkpoints/{ckpt_id}.json"
        now = utc_now_iso()
        ckpt_meta = {
            "checkpoint_id": ckpt_id,
            "state_revision": rev,
            "phase": phase,
            "relpath": relpath,
            "created_utc": now,
        }
        state["last_checkpoint"] = ckpt_meta
        snapshot_payload = {
            "checkpoint_meta": ckpt_meta,
            "state": json.loads(json.dumps(state)),
        }
        atomic_write_json(self.workspace_root / relpath, snapshot_payload)
        self.save(state)
        return ckpt_meta

    def _resolve_checkpoint_file(self, checkpoint_id: str) -> Path:
        """Require an exact checkpoint match or a unique prefix match (A-P2-3)."""
        exact = self.checkpoints_dir / (
            checkpoint_id if checkpoint_id.endswith(".json") else f"{checkpoint_id}.json"
        )
        if exact.is_file():
            return exact
        candidates = sorted(self.checkpoints_dir.glob(f"{checkpoint_id}*.json"))
        if not candidates:
            raise FileNotFoundError(f"Checkpoint '{checkpoint_id}' not found.")
        if len(candidates) > 1:
            names = [c.stem for c in candidates]
            raise ValueError(
                f"Ambiguous checkpoint prefix '{checkpoint_id}' matched {len(candidates)} files: {names}."
            )
        return candidates[0]

    def recover_from_crash_or_checkpoint(
        self,
        checkpoint_id: str | None = None,
        new_coordinator: str | None = None,
    ) -> dict[str, Any]:
        """Restore workflow state while preserving never-rolled-back append-only ledgers."""
        current_live: dict[str, Any] | None = None
        if self.state_path.is_file():
            try:
                current_live = json.loads(self.state_path.read_text(encoding="utf-8"))
            except (OSError, json.JSONDecodeError):
                current_live = None

        if checkpoint_id:
            ckpt_file = self._resolve_checkpoint_file(checkpoint_id)
            raw_ckpt = json.loads(ckpt_file.read_text(encoding="utf-8"))
            restored = raw_ckpt["state"] if "state" in raw_ckpt else raw_ckpt
        elif current_live is not None:
            restored = current_live
        else:
            fallback = self._load_latest_valid_checkpoint()
            if fallback is None:
                raise FileNotFoundError("No valid state or checkpoint available for recovery.")
            restored = fallback

        # Requeue interrupted running_tasks safely
        interrupted = [str(t) for t in restored.get("running_tasks", [])]
        if interrupted:
            pend = [str(t) for t in restored.get("pending_tasks", [])]
            for tid in interrupted:
                if tid not in pend:
                    pend.insert(0, tid)
            restored["pending_tasks"] = pend
            restored["running_tasks"] = []

        # Preserve Cycle 1 monotonic freeze & reconcile agent outputs so INV-04/INV-05 never trip (A-P2-4)
        if current_live is not None:
            live_fp = current_live.get("frozen_proposals") or {}
            if live_fp.get("cycle_1_closed") is True:
                restored["frozen_proposals"] = live_fp
                avail_rest = restored.setdefault("available_agents", {})
                avail_live = current_live.get("available_agents") or {}
                for ag_name, frec in (live_fp.get("proposals") or {}).items():
                    if isinstance(frec, dict) and frec.get("status") == "FROZEN":
                        if ag_name not in avail_rest and ag_name in avail_live:
                            avail_rest[ag_name] = dict(avail_live[ag_name])
                        if isinstance(avail_rest.get(ag_name), dict):
                            avail_rest[ag_name]["outputs"] = max(
                                1, int(avail_rest[ag_name].get("outputs", 0))
                            )

            live_rev = int((current_live.get("execution_disclosure") or {}).get("state_revision", 0))
            rest_disc = restored.setdefault("execution_disclosure", {})
            rest_disc["state_revision"] = max(int(rest_disc.get("state_revision", 0)), live_rev)

        # Reconcile already-settled PI decisions from decisions.jsonl so rollback never resurrects them (A-P2-4)
        settled_in_ledger = {
            str(d.get("decision_id"))
            for d in self.ledgers.read_all("decisions")
            if d.get("status") == "SETTLED" and d.get("decision_id")
        }
        if settled_in_ledger:
            still_pending: list[dict[str, Any]] = []
            for pdec in restored.get("pending_pi_decisions", []):
                if isinstance(pdec, dict) and str(pdec.get("decision_id")) in settled_in_ledger:
                    continue
                still_pending.append(pdec)
            restored["pending_pi_decisions"] = still_pending
            restored["blocked_tasks"] = [
                blk
                for blk in restored.get("blocked_tasks", [])
                if not (
                    isinstance(blk, dict)
                    and blk.get("reason") == "BLOCKED_ON_PI"
                    and str(blk.get("decision_id")) in settled_in_ledger
                )
            ]
            if (
                restored.get("project_status") == ProjectStatus.WAITING_FOR_PI.value
                and not restored["pending_pi_decisions"]
            ):
                restored["project_status"] = ProjectStatus.SCIENTIFIC_DISCUSSION.value

        # Reconcile sealed on-disk FREEZE_MANIFEST.json if process crashed before save() (N2)
        self._reconcile_sealed_freeze_manifest(restored)

        # Mark pre-Phase-3 rollback or crashed Phase-3 start so orphan provenance entries don't brick INV-08 (A-P0-7, B7)
        if _PHASE_ORDER.get(str(restored.get("current_phase")), 0) < 3 and (
            checkpoint_id or not restored.get("candidate_questions")
        ):
            restored.setdefault("execution_disclosure", {})["rolled_back_to_pre_phase3"] = True

        if new_coordinator:
            hist = restored.setdefault("execution_disclosure", {}).setdefault(
                "coordinator_history", []
            )
            hist.append({"coordinator": new_coordinator, "at_utc": utc_now_iso()})

        self.sync_from_ledgers(restored)
        self.ledgers.append_journal(
            "CHECKPOINT_RECOVERY",
            {
                "checkpoint_id": checkpoint_id,
                "requeued_running_tasks": interrupted,
                "new_coordinator": new_coordinator,
            },
            state_revision=int(restored["execution_disclosure"].get("state_revision", 0)),
        )
        self.save(restored)
        return restored
