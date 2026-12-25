"""Atomic 28-key RESEARCH_STATE.json store, INV-01..10 validator, and OS kernel lock."""

from __future__ import annotations

import csv
import hashlib
import io
import json
import math
import os
import platform
import re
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
    OrchestrationError,
    PhaseId,
    ProjectStatus,
    REQUIRED_STATE_KEYS_28,
    SKILL_VERSION,
    StateInvariantError,
    TaskStatus,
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

_STR_KEYS_6: tuple[str, ...] = (
    "project_id",
    "project_name",
    "project_root",
    "skill_version",
    "current_phase",
    "project_status",
)

_DICT_KEYS_8: tuple[str, ...] = (
    "available_agents",
    "frozen_proposals",
    "reserved_validation_data",
    "resource_usage",
    "last_checkpoint",
    "epistemic_ledger_summary",
    "memory_sync",
    "execution_disclosure",
)

_STR_LIST_KEYS_4: tuple[str, ...] = (
    "completed_tasks",
    "running_tasks",
    "pending_tasks",
    "next_actions",
)

_DICT_LIST_KEYS_10: tuple[str, ...] = (
    "agent_sessions",
    "failed_tasks",
    "blocked_tasks",
    "pending_pi_decisions",
    "candidate_questions",
    "active_hypotheses",
    "rejected_hypotheses",
    "unresolved_disagreements",
    "pilot_experiments",
    "data_versions",
)


def _is_non_bool_int(val: Any) -> bool:
    return isinstance(val, int) and not isinstance(val, bool)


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
    if not _is_non_bool_int(max_attempts) or int(max_attempts) < 1:
        raise ValueError("max_attempts must be an integer >= 1.")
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
    raw = (json.dumps(payload, ensure_ascii=False, indent=2, allow_nan=False) + "\n").encode("utf-8")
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
    """Drop an out-of-band pause or decision message with a stable request_id (B-P2-04)."""
    ctrl_dir = Path(workspace_root) / "_internal" / "control"
    ctrl_dir.mkdir(parents=True, exist_ok=True)
    ts = int(time.time() * 1000)
    req_id = f"ctrl_{ts:015d}_{uuid.uuid4().hex[:8]}"
    target = ctrl_dir / f"{req_id}_{command_kind}.json"
    msg = {
        "request_id": req_id,
        "command_kind": command_kind,
        "submitted_utc": utc_now_iso(),
        "payload": dict(payload or {}),
    }
    atomic_write_json(target, msg)
    return target


def ack_control_command(workspace_root: Path, file_name: str) -> None:
    """Acknowledge and archive a successfully applied control message (A-P1-8, B-P2-04)."""
    ctrl_dir = Path(workspace_root) / "_internal" / "control"
    src = ctrl_dir / file_name
    if not src.is_file():
        return
    processed_dir = ctrl_dir / "processed"
    processed_dir.mkdir(parents=True, exist_ok=True)
    os.replace(str(src), str(processed_dir / src.name))


def reject_control_command(workspace_root: Path, file_name: str, error_reason: str) -> None:
    """Quarantine a failed control message into rejected/ without losing sibling messages (A-P1-8, B-P2-04)."""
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
        atomic_write_json(rejected_dir / src.name, data)
        src.unlink(missing_ok=True)


def _load_applied_control_ids(ctrl_dir: Path) -> set[str]:
    reg_file = ctrl_dir / "processed" / "_applied_ids.json"
    if not reg_file.is_file():
        return set()
    try:
        loaded = json.loads(reg_file.read_text(encoding="utf-8"))
        if isinstance(loaded, list):
            return {str(x) for x in loaded if x}
    except (OSError, json.JSONDecodeError):
        return set()
    return set()


def _record_applied_control_id(ctrl_dir: Path, req_id: str) -> None:
    processed_dir = ctrl_dir / "processed"
    processed_dir.mkdir(parents=True, exist_ok=True)
    ids = _load_applied_control_ids(ctrl_dir)
    ids.add(req_id)
    atomic_write_json(processed_dir / "_applied_ids.json", sorted(ids))


def process_control_commands(
    workspace_root: Path,
    handler: Callable[[dict[str, Any]], None],
) -> list[dict[str, Any]]:
    """Apply pending control commands idempotently, quarantining malformed records (A-P1-8, B-P2-04)."""
    ctrl_dir = Path(workspace_root) / "_internal" / "control"
    if not ctrl_dir.is_dir():
        return []
    applied_ids = _load_applied_control_ids(ctrl_dir)
    pending = poll_control_commands(workspace_root, consume=False, quarantine_malformed=True)
    applied: list[dict[str, Any]] = []
    for cmd in pending:
        fname = str(cmd.get("_file_name", ""))
        req_id = str(cmd.get("request_id") or fname)
        if req_id and req_id in applied_ids:
            if fname:
                ack_control_command(workspace_root, fname)
            continue
        try:
            handler(cmd)
        except Exception as exc:  # noqa: BLE001
            if fname:
                reject_control_command(workspace_root, fname, f"{type(exc).__name__}: {exc}")
            continue
        if req_id:
            _record_applied_control_id(ctrl_dir, req_id)
            applied_ids.add(req_id)
        if fname:
            ack_control_command(workspace_root, fname)
        applied.append(cmd)
    return applied


def poll_control_commands(
    workspace_root: Path,
    consume: bool = True,
    *,
    quarantine_malformed: bool = False,
) -> list[dict[str, Any]]:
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
            if consume or quarantine_malformed:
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


def _validate_28_key_schema_types(state: dict[str, Any]) -> None:
    """Enforce exact 28-key set equality and strict nested element types (D19, B-P1-08)."""
    missing = [k for k in REQUIRED_STATE_KEYS_28 if k not in state]
    if missing:
        raise StateInvariantError(f"Missing required RESEARCH_STATE keys: {missing}")

    extra = sorted(set(state.keys()) - set(REQUIRED_STATE_KEYS_28))
    if extra:
        raise StateInvariantError(
            f"Unexpected top-level RESEARCH_STATE keys outside locked 28-key schema: {extra}"
        )

    for sk in _STR_KEYS_6:
        val = state.get(sk)
        if not isinstance(val, str) or not val.strip():
            raise StateInvariantError(f"RESEARCH_STATE key '{sk}' must be a non-empty string.")

    for dk in _DICT_KEYS_8:
        if not isinstance(state.get(dk), dict):
            raise StateInvariantError(f"RESEARCH_STATE key '{dk}' must be a JSON object (dict).")

    for slk in _STR_LIST_KEYS_4:
        val = state.get(slk)
        if not isinstance(val, list) or not all(isinstance(item, str) for item in val):
            raise StateInvariantError(f"RESEARCH_STATE key '{slk}' must be a list of strings.")

    for dlk in _DICT_LIST_KEYS_10:
        val = state.get(dlk)
        if not isinstance(val, list) or not all(isinstance(item, dict) for item in val):
            raise StateInvariantError(f"RESEARCH_STATE key '{dlk}' must be a list of JSON objects (dicts).")

    fp = state["frozen_proposals"]
    if "cycle_1_closed" in fp and not isinstance(fp["cycle_1_closed"], bool):
        raise StateInvariantError("frozen_proposals.cycle_1_closed must be a JSON boolean.")
    if "proposals" in fp and not isinstance(fp["proposals"], dict):
        raise StateInvariantError("frozen_proposals.proposals must be a JSON object.")

    disc = state["execution_disclosure"]
    if "state_revision" in disc and (not _is_non_bool_int(disc["state_revision"]) or disc["state_revision"] < 0):
        raise StateInvariantError("execution_disclosure.state_revision must be a non-negative integer.")
    if "has_background_daemon" in disc and not isinstance(disc["has_background_daemon"], bool):
        raise StateInvariantError("execution_disclosure.has_background_daemon must be a JSON boolean.")

    for q in state["candidate_questions"]:
        qid = q.get("question_id")
        if not isinstance(qid, str) or not qid.strip():
            raise StateInvariantError("Every candidate_questions entry must have a non-empty string question_id.")
        requires_explicit_ver = (
            q.get("verdict") is not None
            or q.get("falsification_completed") is True
            or q.get("confirmation_status") == "CONFIRMED_WITHIN_SCOPE"
            or q.get("pilot_screening_status") not in {None, "", "UNTESTED"}
        )
        if requires_explicit_ver and "estimand_version" not in q:
            raise StateInvariantError(
                f"candidate_questions '{qid}' requires explicit integer estimand_version when carrying verdict/pilot/confirmation status (B-P1-08)."
            )
        if "estimand_version" in q and (not _is_non_bool_int(q["estimand_version"]) or q["estimand_version"] < 1):
            raise StateInvariantError(
                f"candidate_questions '{qid}' estimand_version must be a positive integer."
            )
        if "falsified_estimand_version" in q and q["falsified_estimand_version"] is not None:
            if not _is_non_bool_int(q["falsified_estimand_version"]) or q["falsified_estimand_version"] < 1:
                raise StateInvariantError(
                    f"candidate_questions '{qid}' falsified_estimand_version must be a positive integer or null (B-P1-08)."
                )
        if "pilot_estimand_version" in q and q["pilot_estimand_version"] is not None:
            if not _is_non_bool_int(q["pilot_estimand_version"]) or q["pilot_estimand_version"] < 1:
                raise StateInvariantError(
                    f"candidate_questions '{qid}' pilot_estimand_version must be a positive integer or null (B-P1-08)."
                )
        if "falsification_completed" in q and not isinstance(q["falsification_completed"], bool):
            raise StateInvariantError(
                f"candidate_questions '{qid}' falsification_completed must be a JSON boolean (B-P1-08)."
            )
        if "gates_g1_g4" in q and q["gates_g1_g4"] is not None and not isinstance(q["gates_g1_g4"], dict):
            raise StateInvariantError(
                f"candidate_questions '{qid}' gates_g1_g4 must be a JSON object (B-P1-08)."
            )

    for idx_s, ses in enumerate(state["agent_sessions"]):
        ses_st_val = str(ses.get("status") or "").strip()
        if (
            not str(ses.get("agent") or ses.get("agent_name") or "").strip()
            or not str(ses.get("task_id") or "").strip()
            or not ses_st_val
        ):
            raise StateInvariantError(
                f"agent_sessions[{idx_s}] must contain non-empty 'agent', 'task_id', and 'status' fields (B-P1-08)."
            )
        if ses_st_val == "COMPLETED":
            if (
                not str(ses.get("session_id") or "").strip()
                or not str(ses.get("packet_sha256") or "").strip()
                or ses.get("duration_s") is None
                or isinstance(ses.get("duration_s"), bool)
                or not isinstance(ses.get("duration_s"), (int, float))
            ):
                raise StateInvariantError(
                    f"agent_sessions[{idx_s}] with status='COMPLETED' requires non-empty 'session_id', 'packet_sha256', and numeric 'duration_s' (B-P1-08)."
                )
            try:
                dur_f = float(ses["duration_s"])
            except (OverflowError, ValueError, TypeError) as exc:
                raise StateInvariantError(f"agent_sessions[{idx_s}].duration_s is not representable.") from exc
            if not (math.isfinite(dur_f) and dur_f >= 0.0):
                raise StateInvariantError(f"agent_sessions[{idx_s}].duration_s must be finite and >= 0 (B-P1-08).")

    r_usage = state["resource_usage"]
    for req_rk in ("agent_calls_used", "falsification_calls_used", "retries_used", "wall_clock_s", "pilot_cpu_s", "paid_api_calls"):
        if req_rk in r_usage and r_usage[req_rk] is None:
            raise StateInvariantError(f"resource_usage.{req_rk} cannot be null (B-P1-08).")
    for int_rk in (
        "agent_calls_used",
        "falsification_calls_used",
        "retries_used",
        "falsification_reserve_remaining",
        "continuous_cycle_id",
    ):
        if int_rk in r_usage and r_usage[int_rk] is not None:
            min_v = 1 if int_rk == "continuous_cycle_id" else 0
            if not _is_non_bool_int(r_usage[int_rk]) or int(r_usage[int_rk]) < min_v:
                raise StateInvariantError(
                    f"resource_usage.{int_rk} must be an integer >= {min_v} (B-P1-08)."
                )
            try:
                if not math.isfinite(float(r_usage[int_rk])):
                    raise StateInvariantError(f"resource_usage.{int_rk} exceeds representable numeric bounds (B-P1-08).")
            except OverflowError as exc:
                raise StateInvariantError(f"resource_usage.{int_rk} exceeds representable numeric bounds (B-P1-08).") from exc
    for num_rk in ("wall_clock_s", "pilot_cpu_s", "paid_api_calls"):
        if num_rk in r_usage and r_usage[num_rk] is not None:
            rv = r_usage[num_rk]
            if isinstance(rv, bool) or not isinstance(rv, (int, float)):
                raise StateInvariantError(
                    f"resource_usage.{num_rk} must be a finite non-negative number (B-P1-08)."
                )
            try:
                rf = float(rv)
            except (OverflowError, ValueError, TypeError) as exc:
                raise StateInvariantError(f"resource_usage.{num_rk} is not representable as float.") from exc
            if not (rf >= 0.0 and rf != float("inf") and rf == rf):
                raise StateInvariantError(
                    f"resource_usage.{num_rk} must be finite and >= 0 (B-P1-08)."
                )


def validate_state_invariants(
    state: dict[str, Any],
    ledgers: LedgerStore | None = None,
    previous_state: dict[str, Any] | None = None,
) -> None:
    """Validate all 28 required keys, 14 states, and 10 cross-field invariants (INV-01..10)."""
    if not isinstance(state, dict):
        raise StateInvariantError("RESEARCH_STATE payload must be a JSON object.")

    _validate_28_key_schema_types(state)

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

    # INV-01: Exact Record-Level Ledger-State Parity (B-P1-09)
    expected_summary: dict[str, Any] | None = None
    if ledgers is not None:
        expected_summary = ledgers.compute_epistemic_summary(project_id=state.get("project_id"))
        actual_summary = state["epistemic_ledger_summary"]
        if actual_summary.get("total_looks") != expected_summary["raw_look_events_count"]:
            raise StateInvariantError(
                f"INV-01 violation: state total_looks ({actual_summary.get('total_looks')}) "
                f"!= looks.jsonl authoritative record count ({expected_summary['raw_look_events_count']})."
            )
        if "raw_look_events_count" in actual_summary and (
            actual_summary.get("raw_look_events_count") != expected_summary["raw_look_events_count"]
        ):
            raise StateInvariantError(
                "INV-01 violation: state raw_look_events_count mismatches looks.jsonl raw event count."
            )
        if not isinstance(actual_summary.get("total_looks_by_kind"), dict) or (
            dict(actual_summary["total_looks_by_kind"]) != expected_summary["total_looks_by_kind"]
        ):
            raise StateInvariantError(
                "INV-01 violation: state total_looks_by_kind is missing or mismatches looks.jsonl per-kind record counts."
            )
        raw_tests_ledger = ledgers.read_all("tests")
        if "test_events_count" in actual_summary and (
            actual_summary.get("test_events_count") != len(raw_tests_ledger)
        ):
            raise StateInvariantError(
                "INV-01 violation: state test_events_count mismatches tests.jsonl raw event count."
            )
        actual_pilots = state["pilot_experiments"]
        expected_pilot_keys = [
            str(r.get("record_id") or f"{r.get('test_id')}:{idx}")
            for idx, r in enumerate(raw_tests_ledger)
        ]
        actual_pilot_keys = [
            str(p.get("record_id") or f"{p.get('test_id')}:{idx}")
            for idx, p in enumerate(actual_pilots)
        ]
        if len(actual_pilots) != len(raw_tests_ledger) or actual_pilot_keys != expected_pilot_keys:
            raise StateInvariantError(
                f"INV-01 violation: pilot_experiments ({len(actual_pilots)}) "
                f"mismatches tests.jsonl authoritative record sequence ({len(raw_tests_ledger)})."
            )
        if actual_summary.get("confirmations_granted", 0) != expected_summary["confirmations_granted"]:
            raise StateInvariantError(
                "INV-01/INV-07 violation: state confirmations_granted mismatches verified ledger confirmations."
            )

    # INV-02: PI Block Referential Integrity & Bidirectional WAITING_FOR_PI Equivalence (B-P1-10, R3-B-P1-01)
    pending_decisions = state["pending_pi_decisions"]
    active_pending_objs = [
        d for d in pending_decisions if isinstance(d, dict) and d.get("status", "PENDING") == "PENDING" and d.get("decision_id")
    ]
    active_dec_ids = {str(d["decision_id"]) for d in active_pending_objs}
    blocked_tasks = state["blocked_tasks"]
    has_pi_blocked_task = False
    for blk in blocked_tasks:
        if blk.get("reason") == "BLOCKED_ON_PI":
            has_pi_blocked_task = True
            did = str(blk.get("decision_id", ""))
            if did not in active_dec_ids:
                raise StateInvariantError(
                    f"INV-02 violation: BLOCKED_ON_PI task '{blk.get('task_id')}' "
                    f"references missing/settled decision '{did}'."
                )

    disc_meta = state["execution_disclosure"]
    persisted_dag: Any = None
    persisted_dag_nodes: list[Any] | None = None
    if ledgers is not None and (ledgers.workspace_root / "_internal" / "dag_nodes.json").is_file():
        from .dag import DAGScheduler  # noqa: PLC0415

        persisted_dag = DAGScheduler.load_from_workspace(ledgers.workspace_root)
        persisted_dag_nodes = persisted_dag.all_nodes()

    if persisted_dag_nodes is not None and persisted_dag is not None:
        ready_cnt = sum(1 for n in persisted_dag_nodes if n.status == TaskStatus.READY.value)
        runnable_or_ready_cnt = sum(
            1 for n in persisted_dag_nodes if persisted_dag.is_node_runnable_ready(n.task_id, active_dec_ids)
        )
        host_cnt = sum(1 for n in persisted_dag_nodes if n.status == TaskStatus.AWAITING_HOST.value)
    else:
        ready_cnt = int(disc_meta.get("runnable_ready_tasks", 0)) if _is_non_bool_int(disc_meta.get("runnable_ready_tasks", 0)) else 0
        runnable_or_ready_cnt = ready_cnt
        host_cnt = int(disc_meta.get("awaiting_host_tasks", 0)) if _is_non_bool_int(disc_meta.get("awaiting_host_tasks", 0)) else 0

    if proj_status == ProjectStatus.WAITING_FOR_PI.value:
        if state["running_tasks"]:
            raise StateInvariantError("INV-02 violation: WAITING_FOR_PI cannot have running_tasks.")
        if not active_dec_ids:
            raise StateInvariantError(
                "INV-02 violation: WAITING_FOR_PI requires at least one active pending_pi_decisions item."
            )
        if ready_cnt > 0:
            raise StateInvariantError(
                "INV-02 violation: WAITING_FOR_PI cannot be entered while runnable READY tasks remain."
            )
    elif (
        active_dec_ids
        and not state["running_tasks"]
        and runnable_or_ready_cnt == 0
        and host_cnt == 0
        and proj_status
        not in {
            ProjectStatus.PAUSED.value,
            ProjectStatus.BLOCKED.value,
            ProjectStatus.FAILED.value,
            ProjectStatus.COMPLETED.value,
        }
    ):
        has_global_pending_dec = any(
            not [q for q in (d.get("question_ids") or []) if str(q).strip() and str(q).strip() != "*"]
            for d in active_pending_objs
        )
        blocked_q_set = {
            str(q)
            for d in active_pending_objs
            for q in (d.get("question_ids") or [])
            if q
        } | {
            str(b.get("question_id"))
            for b in blocked_tasks
            if b.get("reason") == "BLOCKED_ON_PI" and b.get("question_id")
        }
        failed_or_done_synth_qs: set[str] = set()
        stalled_cur_phase_qs: set[str] = set()
        if persisted_dag_nodes is not None:
            for dn in persisted_dag_nodes:
                if dn.question_id and (
                    dn.status in {TaskStatus.FAILED.value, TaskStatus.BLOCKED_BY_FAILURE.value}
                    or (dn.task_id == f"SYNTH_{dn.question_id}" and dn.status == TaskStatus.SUCCEEDED.value)
                ):
                    failed_or_done_synth_qs.add(str(dn.question_id))
                if (
                    dn.question_id
                    and str(dn.phase or "") == str(cur_phase)
                    and dn.status
                    not in {
                        TaskStatus.SUCCEEDED.value,
                        TaskStatus.ABSENT_RECORDED.value,
                        TaskStatus.NOT_SELECTED.value,
                        TaskStatus.SKIPPED.value,
                        TaskStatus.READY.value,
                        TaskStatus.RUNNING.value,
                    }
                ):
                    stalled_cur_phase_qs.add(str(dn.question_id))
        phase_to_expected_active_status = {
            PhaseId.PHASE_3_CONSOLIDATION.value: ProjectStatus.SCIENTIFIC_DISCUSSION.value,
            PhaseId.PHASE_4_LITERATURE.value: ProjectStatus.LITERATURE_REVIEW.value,
            PhaseId.PHASE_5_DISCUSSION.value: ProjectStatus.SCIENTIFIC_DISCUSSION.value,
            PhaseId.PHASE_6_PILOT.value: ProjectStatus.PILOT_TESTING.value,
            PhaseId.PHASE_7_FALSIFICATION.value: ProjectStatus.FALSIFICATION.value,
        }
        expected_active_st = phase_to_expected_active_status.get(str(cur_phase))
        has_sibling_branch_awaiting_phase_entry = (
            not has_global_pending_dec
            and expected_active_st is not None
            and proj_status == expected_active_st
            and any(
                (q.get("branch_status") == "SHORTLISTED" or q.get("shortlisted") is True)
                and str(q.get("question_id") or "") not in blocked_q_set
                and str(q.get("question_id") or "") not in failed_or_done_synth_qs
                and str(q.get("question_id") or "") not in stalled_cur_phase_qs
                and q.get("verdict") in {None, "PENDING"}
                for q in state["candidate_questions"]
            )
        )
        if not has_sibling_branch_awaiting_phase_entry:
            raise StateInvariantError(
                f"INV-02 violation: active pending PI decisions exist with 0 running/runnable tasks, "
                f"so project_status must be 'WAITING_FOR_PI' (got '{proj_status}')."
            )

    # INV-03: Hard-Gate GO Invariant (all 4 G1..G4 must explicitly equal PASS, and Phase 7 done; B-P1-08)
    for q in state["candidate_questions"]:
        if q.get("verdict") == CandidateVerdict.GO.value:
            gates = q.get("gates_g1_g4") or {}
            req_gates = ("G1", "G2", "G3", "G4")
            non_pass = [g for g in req_gates if gates.get(g) != GateStatus.PASS.value]
            if non_pass or q.get("falsification_completed") is not True:
                raise StateInvariantError(
                    f"INV-03 violation: question '{q.get('question_id')}' has GO verdict "
                    f"without completed falsification and 4 PASS hard gates (failed/unknown: {non_pass})."
                )
            f_ver = q.get("falsified_estimand_version")
            q_ver = q.get("estimand_version")
            if not _is_non_bool_int(f_ver) or not _is_non_bool_int(q_ver) or int(f_ver) != int(q_ver):
                raise StateInvariantError(
                    f"INV-03/INV-09 violation: question '{q.get('question_id')}' GO verdict "
                    "belongs to a stale, missing, or non-integer estimand_version."
                )
            if q.get("estimand_recovery_incomplete") is True:
                raise StateInvariantError(
                    f"INV-03/INV-09 violation: question '{q.get('question_id')}' has incomplete estimand recovery and cannot be GO."
                )

    # INV-04: Zero Absent-Agent Fabrication across all referenced providers (B-P1-11)
    avail_map = state["available_agents"]
    frozen_props = state["frozen_proposals"].get("proposals") or {}
    completed_sessions_by_agent: dict[str, int] = {}
    phase2_sessions_by_agent: dict[str, int] = {}
    non_opinion_post_freeze_by_agent: dict[str, int] = {}
    opinion_sessions_by_agent: dict[str, int] = {}
    opinion_questions_by_agent: dict[str, set[str]] = {}
    for ses in state["agent_sessions"]:
        ses_ag = ses.get("agent") or ses.get("agent_name")
        ses_st = str(ses.get("status") or "")
        if ses_ag and ses_st in {"COMPLETED", "RECOVERED_ARTIFACT"}:
            ag_name = str(ses_ag)
            tid_s = str(ses.get("task_id", ""))
            if ses_st == "COMPLETED":
                completed_sessions_by_agent[ag_name] = completed_sessions_by_agent.get(ag_name, 0) + 1
            if tid_s.startswith("P2_"):
                phase2_sessions_by_agent[ag_name] = phase2_sessions_by_agent.get(ag_name, 0) + 1
            elif ses_st == "COMPLETED" and tid_s.startswith(("P5_", "FALSIFY_", "P7_")):
                opinion_sessions_by_agent[ag_name] = opinion_sessions_by_agent.get(ag_name, 0) + 1
                m_op_q = re.match(r"^(?:P5|FALSIFY|P7)_(Q\d+[A-Za-z]?)\b", tid_s)
                op_qid = str(ses.get("question_id") or (m_op_q.group(1) if m_op_q else "")).strip()
                if op_qid:
                    opinion_questions_by_agent.setdefault(ag_name, set()).add(op_qid)
            elif ses_st == "COMPLETED":
                non_opinion_post_freeze_by_agent[ag_name] = non_opinion_post_freeze_by_agent.get(ag_name, 0) + 1

    opinion_agents: set[str] = set()
    for dis in state["unresolved_disagreements"]:
        pos_map = dis.get("agent_positions")
        if isinstance(pos_map, dict):
            opinion_agents |= {str(k) for k in pos_map}

    all_referenced_agents = (set(avail_map.keys()) | set(frozen_props.keys()) | opinion_agents) - {"agora"}
    has_any_opinion_sessions = any(v > 0 for v in opinion_sessions_by_agent.values())
    for agent_name in sorted(all_referenced_agents):
        agent_meta = avail_map.get(agent_name) if isinstance(avail_map.get(agent_name), dict) else None
        if agent_meta is not None and "outputs" in agent_meta:
            if not _is_non_bool_int(agent_meta["outputs"]) or int(agent_meta["outputs"]) < 0:
                raise StateInvariantError(
                    f"INV-04 violation: available_agents['{agent_name}']['outputs'] must be a non-negative integer."
                )
        is_avail = bool(agent_meta and agent_meta.get("availability") == Availability.AVAILABLE.value)
        has_outputs_key = bool(agent_meta is not None and "outputs" in agent_meta)
        outputs_cnt = int(agent_meta.get("outputs", 0)) if agent_meta is not None else 0
        logged_p2 = phase2_sessions_by_agent.get(agent_name, 0)
        logged_opinion = opinion_sessions_by_agent.get(agent_name, 0)

        f_rec = frozen_props.get(agent_name)
        holds_frozen_p2 = bool(
            isinstance(f_rec, dict) and (f_rec.get("sha256") is not None or f_rec.get("status") == "FROZEN")
        )
        if holds_frozen_p2:
            if agent_meta is None and logged_p2 == 0:
                raise StateInvariantError(
                    f"INV-04 violation: unprobed agent '{agent_name}' cannot hold a frozen proposal without a completed Phase 2 session."
                )
            if not is_avail and outputs_cnt == 0 and logged_p2 == 0:
                raise StateInvariantError(
                    f"INV-04 violation: unavailable agent '{agent_name}' cannot have a frozen proposal hash."
                )
            if is_avail and has_outputs_key and outputs_cnt == 0 and logged_p2 == 0:
                raise StateInvariantError(
                    f"INV-04 violation: agent '{agent_name}' has outputs=0 and 0 Phase 2 sessions but holds a FROZEN proposal."
                )

        p2_consumed = max(logged_p2, 1 if holds_frozen_p2 else 0)
        non_opinion_consumed = non_opinion_post_freeze_by_agent.get(agent_name, 0)
        post_freeze_opinion_capable_outputs = outputs_cnt - p2_consumed - non_opinion_consumed
        unlogged_opinion_outputs = post_freeze_opinion_capable_outputs - logged_opinion
        ag_op_qids = opinion_questions_by_agent.get(agent_name, set())

        for dis in state["unresolved_disagreements"]:
            positions = dis.get("agent_positions", {}) if isinstance(dis, dict) else {}
            pos_val = positions.get(agent_name)
            if pos_val and str(pos_val).upper() not in {
                "ABSENT",
                "NOT_PARTICIPATING",
                "UNAVAILABLE",
                "QUOTA_EXHAUSTED",
                "PENDING_SECOND_CHECK",
            }:
                if agent_meta is None and logged_opinion == 0:
                    raise StateInvariantError(
                        f"INV-04 violation: unknown agent '{agent_name}' has fabricated opinion in disagreements."
                    )
                if logged_opinion == 0 and (
                    has_any_opinion_sessions
                    or not has_outputs_key
                    or post_freeze_opinion_capable_outputs <= 0
                ):
                    raise StateInvariantError(
                        f"INV-04 violation: agent '{agent_name}' has no verified post-freeze opinion session backing disagreement stance (B-P1-11)."
                    )
                dis_qid = str((dis.get("question_id") if isinstance(dis, dict) else "") or "").strip()
                if dis_qid and logged_opinion > 0 and ag_op_qids and dis_qid not in ag_op_qids and unlogged_opinion_outputs <= 0:
                    raise StateInvariantError(
                        f"INV-04 violation: agent '{agent_name}' has no completed opinion session for question '{dis_qid}' (B-P1-11)."
                    )

    # INV-05: Monotonic Cycle 1 Freeze (complete sealed record + on-disk artifact verification; B-P1-12)
    def _cycle1_seal_projection(fp_obj: dict[str, Any]) -> dict[str, Any]:
        out_p: dict[str, Any] = {}
        for ag_k, rec_v in (fp_obj.get("proposals") or {}).items():
            if not isinstance(rec_v, dict):
                continue
            if int(rec_v.get("cycle_id", 1) or 1) > 1 or str(rec_v.get("status", "")).upper() == "LATE_FROZEN":
                continue
            out_p[str(ag_k)] = {
                "status": rec_v.get("status"),
                "sha256": rec_v.get("sha256"),
                "frozen_relpath": rec_v.get("frozen_relpath"),
                "packet_sha256": rec_v.get("packet_sha256"),
                "independence_record": rec_v.get("independence_record"),
            }
        return out_p

    curr_fp = state["frozen_proposals"]
    if previous_state is not None and isinstance(previous_state.get("frozen_proposals"), dict):
        prev_fp = previous_state["frozen_proposals"]
        if prev_fp.get("cycle_1_closed") is True:
            if curr_fp.get("cycle_1_closed") is not True:
                raise StateInvariantError("INV-05 violation: closed Cycle 1 proposal freeze cannot reopen.")
            if _cycle1_seal_projection(prev_fp) != _cycle1_seal_projection(curr_fp):
                raise StateInvariantError(
                    "INV-05 violation: sealed Cycle 1 proposal status, SHA-256, path, or independence record cannot mutate after closure."
                )

    if ledgers is not None:
        manifest_rel_cfg = str(curr_fp.get("manifest_relpath") or "").strip()
        manifest_disk = (
            (ledgers.workspace_root / manifest_rel_cfg)
            if manifest_rel_cfg
            else (ledgers.workspace_root / "02_INDEPENDENT_DISCOVERY" / "frozen" / "FREEZE_MANIFEST.json")
        )
        if curr_fp.get("cycle_1_closed") is True:
            has_frozen_c1 = any(
                isinstance(rv, dict) and rv.get("status") == "FROZEN"
                for rv in (curr_fp.get("proposals") or {}).values()
            )
            if not has_frozen_c1 or not manifest_disk.is_file():
                raise StateInvariantError(
                    "INV-05 violation: cycle_1_closed is True, but sealed FREEZE_MANIFEST.json or frozen proposals are missing on disk (B-P1-12)."
                )
        if manifest_disk.is_file():
            try:
                disk_obj = json.loads(manifest_disk.read_text(encoding="utf-8"))
            except (OSError, json.JSONDecodeError) as exc:
                raise StateInvariantError(
                    f"INV-05 violation: sealed FREEZE_MANIFEST.json on disk is unreadable or corrupted: {exc}"
                ) from exc
            if not isinstance(disk_obj, dict):
                raise StateInvariantError("INV-05 violation: FREEZE_MANIFEST.json must be a JSON object.")
            disk_is_closed = disk_obj.get("closed") is True or disk_obj.get("cycle_1_closed") is True
            if curr_fp.get("cycle_1_closed") is True and not disk_is_closed:
                raise StateInvariantError(
                    "INV-05 violation: state has cycle_1_closed=True, but FREEZE_MANIFEST.json on disk was reopened (B-P1-12)."
                )
            if disk_is_closed:
                if curr_fp.get("cycle_1_closed") is not True:
                    raise StateInvariantError(
                        "INV-05 violation: FREEZE_MANIFEST.json is sealed on disk, so cycle_1_closed cannot be False."
                    )
                if _cycle1_seal_projection(disk_obj) != _cycle1_seal_projection(curr_fp):
                    raise StateInvariantError(
                        "INV-05 violation: state frozen_proposals diverge from sealed FREEZE_MANIFEST.json."
                    )
                for ag_k, p_rec in (disk_obj.get("proposals") or {}).items():
                    if isinstance(p_rec, dict) and p_rec.get("status") == "FROZEN":
                        f_rel = str(p_rec.get("frozen_relpath") or "").strip()
                        exp_sha = str(p_rec.get("sha256") or "").strip()
                        f_disk = (ledgers.workspace_root / f_rel).resolve() if f_rel else None
                        if (
                            f_disk is None
                            or not f_disk.is_file()
                            or hashlib.sha256(f_disk.read_bytes()).hexdigest() != exp_sha
                        ):
                            raise StateInvariantError(
                                f"INV-05 violation: frozen proposal artifact for '{ag_k}' missing or tampered on disk."
                            )

    # INV-06: Monotonic Holdout Spend
    hold_data = state["reserved_validation_data"]
    h_status = hold_data.get("status", HoldoutStatus.NONE.value)
    valid_hold_statuses = {h.value for h in HoldoutStatus}
    if h_status not in valid_hold_statuses:
        raise StateInvariantError(f"INV-06 violation: invalid holdout status '{h_status}'.")
    if previous_state is not None and isinstance(previous_state.get("reserved_validation_data"), dict):
        prev_h = previous_state["reserved_validation_data"].get("status")
        if prev_h == HoldoutStatus.SPENT.value and h_status != HoldoutStatus.SPENT.value:
            raise StateInvariantError("INV-06 violation: SPENT holdout cannot become unspent.")
        if prev_h == HoldoutStatus.OPENED.value and h_status in {
            HoldoutStatus.NONE.value,
            HoldoutStatus.LOCKED.value,
        }:
            raise StateInvariantError("INV-06 violation: OPENED holdout cannot revert to LOCKED/NONE.")
        if prev_h == HoldoutStatus.LOCKED.value and h_status in {
            HoldoutStatus.NONE.value,
            HoldoutStatus.NOT_FEASIBLE.value,
        }:
            raise StateInvariantError("INV-06 violation: LOCKED holdout cannot revert to NONE/NOT_FEASIBLE.")
    if ledgers is not None:
        ledger_hold = ledgers.derive_holdout_state()
        if h_status != ledger_hold["status"]:
            raise StateInvariantError(
                f"INV-06 violation: holdout status '{h_status}' mismatches authoritative ledger '{ledger_hold['status']}' (NEW-R4-B1-P1-02)."
            )
        if int(hold_data.get("openings_count", 0) or 0) != int(ledger_hold.get("openings_count", 0) or 0):
            raise StateInvariantError(
                "INV-06 violation: holdout openings_count mismatches authoritative holdout.jsonl."
            )

    # INV-07: Confirmation Provenance (verified against plan + Decision F + opening + terminal test + identifiability; B-P0-06)
    valid_confirms: set[tuple[str, int]] = set()
    if ledgers is not None:
        for v_rec in ledgers.get_verified_confirmations(project_id=state.get("project_id")):
            valid_confirms.add((str(v_rec["question_id"]), int(v_rec["estimand_version"])))
    for q in state["candidate_questions"]:
        if q.get("confirmation_status") == "CONFIRMED_WITHIN_SCOPE":
            qid = str(q.get("question_id"))
            q_ver = int(q.get("estimand_version", 1))
            q_ident_u = str(q.get("identifiability") or "").strip().upper()
            if q_ident_u and q_ident_u != "IDENTIFIABLE":
                raise StateInvariantError(
                    f"INV-07 violation: question '{qid}' has identifiability='{q_ident_u}' and cannot be CONFIRMED_WITHIN_SCOPE."
                )
            if str(q.get("origin") or "").strip().upper() == "PRE-DATA" and not (
                q.get("pi_attested_pre_data") is True or q.get("pi_pre_data_attestation") is True
            ):
                raise StateInvariantError(
                    f"INV-07 violation: PRE-DATA question '{qid}' lacks PI pre-data attestation for CONFIRMED_WITHIN_SCOPE."
                )
            if ledgers is None or (qid, q_ver) not in valid_confirms:
                raise StateInvariantError(
                    f"INV-07 violation: question '{qid}' (estimand_version={q_ver}) marked CONFIRMED_WITHIN_SCOPE "
                    "without verified plan + Decision F + opening + terminal test confirmation provenance in ledgers."
                )

    # INV-08: Idea Conservation After Phase 3 (complete source inventory check against immutable journal & disk proposals; B-P1-13)
    phase_idx = _PHASE_ORDER.get(str(cur_phase), 0)
    rolled_back_pre_p3 = bool(disc_meta.get("rolled_back_to_pre_phase3")) and phase_idx < 3
    if ledgers is not None and not rolled_back_pre_p3:
        prov = ledgers.read_all("provenance")
        active_cons_id = disc_meta.get("active_consolidation_id")
        state_expected_sources = [
            str(s) for s in (disc_meta.get("expected_source_idea_ids") or []) if str(s).strip()
        ]
        journal_expected_sources: list[str] = []
        for jrn_inv in reversed(ledgers.read_all("journal")):
            if jrn_inv.get("event_type") == "CONSOLIDATION_INVENTORY" and isinstance(jrn_inv.get("payload"), dict):
                j_pld = jrn_inv["payload"]
                if not active_cons_id or j_pld.get("consolidation_id") == active_cons_id:
                    journal_expected_sources = [
                        str(s) for s in (j_pld.get("expected_source_idea_ids") or []) if str(s).strip()
                    ]
                    break
        if state_expected_sources and journal_expected_sources and set(state_expected_sources) != set(journal_expected_sources):
            raise StateInvariantError(
                "INV-08 violation: mutable state expected_source_idea_ids conflicts with immutable CONSOLIDATION_INVENTORY journal (B-P1-13)."
            )
        expected_sources = list(dict.fromkeys(journal_expected_sources + state_expected_sources))
        has_non_mem_candidates = any(
            str(q.get("source") or "").upper() != "MEMORY" for q in state["candidate_questions"]
        )
        freeze_sealed_on_disk = (
            ledgers.workspace_root / "02_INDEPENDENT_DISCOVERY" / "frozen" / "FREEZE_MANIFEST.json"
        ).is_file()
        if (
            active_cons_id
            or expected_sources
            or (phase_idx >= 3 and has_non_mem_candidates and freeze_sealed_on_disk)
        ) and not prov:
            raise StateInvariantError(
                "INV-08 violation: post-Phase-3 consolidation requires provenance records, but provenance.jsonl is empty."
            )
        if prov:
            active_prov = (
                [p for p in prov if p.get("consolidation_id") == active_cons_id]
                if active_cons_id
                else list(prov)
            )
            if active_cons_id and not active_prov:
                raise StateInvariantError(
                    f"INV-08 violation: active_consolidation_id '{active_cons_id}' has zero records in provenance.jsonl."
                )
            known_qids = {
                str(q.get("question_id"))
                for q in state["candidate_questions"]
                if q.get("question_id")
            }
            known_src_ids = {str(p.get("source_id")) for p in active_prov if p.get("source_id")}
            # B-P1-13: Always cross-check sealed frozen proposals on disk even when state expected_source_idea_ids is populated!
            disk_declared_sources: set[str] = set()
            for ag_p, frec_p in (curr_fp.get("proposals") or {}).items():
                if isinstance(frec_p, dict) and frec_p.get("status") == "FROZEN" and frec_p.get("frozen_relpath"):
                    p_disk = ledgers.workspace_root / str(frec_p["frozen_relpath"])
                    if p_disk.is_file():
                        try:
                            p_txt = p_disk.read_text(encoding="utf-8")
                            for cid_m in re.findall(
                                r'"(?:source_idea_id|candidate_id|source_local_id)"\s*:\s*"([^"]+)"',
                                p_txt,
                            ):
                                c_clean = cid_m.strip()
                                if c_clean:
                                    disk_declared_sources.add(
                                        c_clean if c_clean.startswith(f"{ag_p}:") else f"{ag_p}:{c_clean}"
                                    )
                            for md_m in re.findall(
                                r"(?m)^#{2,4}\s*(?:Candidate|Question|Direction|Idea)\s+#?(C\d+|SPARK\w*)\b",
                                p_txt,
                                re.IGNORECASE,
                            ):
                                tag_u = md_m.strip().upper()
                                if tag_u.isdigit():
                                    tag_u = f"C{int(tag_u):02d}"
                                disk_declared_sources.add(f"{ag_p}:{tag_u}")
                        except OSError:
                            pass
            if disk_declared_sources and not disk_declared_sources.issubset(known_src_ids):
                missing_disk = sorted(disk_declared_sources - known_src_ids)
                raise StateInvariantError(
                    f"INV-08 violation: frozen proposal source idea(s) missing from provenance ledger: {missing_disk} (B-P1-13)."
                )
            if expected_sources and set(expected_sources) != known_src_ids:
                missing_srcs = sorted(set(expected_sources) - known_src_ids)
                extra_srcs = sorted(known_src_ids - set(expected_sources))
                raise StateInvariantError(
                    f"INV-08 violation: provenance source inventory mismatch (missing={missing_srcs}, extra={extra_srcs})."
                )
            for prec in active_prov:
                disp = prec.get("disposition", "MAPPED")
                split_parent = prec.get("split_from")
                if split_parent is not None:
                    if isinstance(split_parent, bool) or (
                        str(split_parent).strip() not in known_src_ids
                        and str(split_parent).strip() not in known_qids
                    ):
                        raise StateInvariantError(
                            f"INV-08 violation: source idea '{prec.get('source_id')}' has invalid split_from '{split_parent}'."
                        )
                if disp == "NO_NEW_QUESTION_KEEP":
                    if prec.get("mapped_question_ids"):
                        raise StateInvariantError(
                            f"INV-08 violation: KEEP source '{prec.get('source_id')}' cannot also map to candidate questions."
                        )
                    continue
                mapped_qids = [str(x) for x in prec.get("mapped_question_ids", []) if x]
                if not mapped_qids or not all(mq in known_qids for mq in mapped_qids):
                    raise StateInvariantError(
                        f"INV-08 violation: source idea '{prec.get('source_id')}' lacks conserved mapping in candidate_questions."
                    )

    # INV-09: Estimand Version Binding across Pilot / Verdict / Ledger Records (B-P0-07)
    ledger_est_revs = (expected_summary.get("estimand_revisions") or {}) if expected_summary else {}
    for q in state["candidate_questions"]:
        qid = str(q.get("question_id"))
        cur_ev = int(q.get("estimand_version", 1))
        if qid in ledger_est_revs and cur_ev < int(ledger_est_revs[qid]):
            raise StateInvariantError(
                f"INV-09 violation: question '{qid}' has stale estimand_version={cur_ev} "
                f"behind ledger estimand_version={ledger_est_revs[qid]}."
            )
        if q.get("pilot_screening_status") == "SURVIVED_PILOT_SCREENING":
            p_ev = q.get("pilot_estimand_version")
            if not _is_non_bool_int(p_ev) or int(p_ev) != cur_ev:
                raise StateInvariantError(
                    f"INV-09 violation: question '{qid}' retains unverified or stale SURVIVED_PILOT_SCREENING "
                    f"(pilot_estimand_version={p_ev!r}, current={cur_ev})."
                )

    # INV-10: Disjoint Task Buckets, Persisted DAG Completeness & No Silent DAG Deadlock (B-P1-10, R3-B-P1-01)
    comp_ids = {str(t) for t in state["completed_tasks"]}
    run_ids = {str(t) for t in state["running_tasks"]}
    pend_ids = {str(t) for t in state["pending_tasks"]}
    fail_ids = {str(t.get("task_id")) for t in state["failed_tasks"]}
    blk_ids = {str(t.get("task_id")) for t in state["blocked_tasks"]}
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

    if persisted_dag_nodes is not None:
        all_accounted_ids = comp_ids | run_ids | pend_ids | fail_ids | blk_ids
        unfinished_dag_nodes = [
            n
            for n in persisted_dag_nodes
            if n.task_id not in all_accounted_ids
            and n.status
            not in {
                TaskStatus.SUCCEEDED.value,
                TaskStatus.ABSENT_RECORDED.value,
                TaskStatus.NOT_SELECTED.value,
                TaskStatus.SKIPPED.value,
            }
        ]
        missing_dag_ids = sorted(n.task_id for n in unfinished_dag_nodes)
        active_dec_qids = {
            str(q)
            for d in active_pending_objs
            for q in (d.get("question_ids") or [])
            if q
        }
        all_covered_by_pi_wait = (
            proj_status == ProjectStatus.WAITING_FOR_PI.value
            and not all_accounted_ids
            and bool(active_pending_objs)
            and all(bool(n.question_id and str(n.question_id) in active_dec_qids) for n in unfinished_dag_nodes)
        )
        if missing_dag_ids and not all_covered_by_pi_wait:
            raise StateInvariantError(
                f"INV-10 violation: unfinished persisted DAG task(s) {missing_dag_ids} missing from RESEARCH_STATE task buckets (B-P1-10, R3-B-P1-01)."
            )

    terminal_or_paused = {
        ProjectStatus.WAITING_FOR_PI.value,
        ProjectStatus.PAUSED.value,
        ProjectStatus.BLOCKED.value,
        ProjectStatus.FAILED.value,
        ProjectStatus.READY_FOR_DECISION.value,
        ProjectStatus.COMPLETED.value,
    }
    if (blk_ids and not pend_ids and not run_ids) and not (
        active_dec_ids or has_pi_blocked_task or proj_status in terminal_or_paused
    ):
        raise StateInvariantError(
            "INV-10 violation: blocked tasks remain with no runnable path, no active PI decision, and non-terminal status."
        )
    if (
        pend_ids
        and not run_ids
        and runnable_or_ready_cnt == 0
        and host_cnt == 0
        and not active_dec_ids
        and proj_status
        not in {
            ProjectStatus.WAITING_FOR_PI.value,
            ProjectStatus.PAUSED.value,
            ProjectStatus.BLOCKED.value,
            ProjectStatus.FAILED.value,
        }
    ):
        raise StateInvariantError(
            "INV-10 violation: pending tasks are stalled with zero READY or AWAITING_HOST tasks and no active PI decision (B-P1-10)."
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
        """Recompute ledger-owned state fields with exact record-level parity (INV-01, B-P1-09)."""
        state["epistemic_ledger_summary"] = self.ledgers.compute_epistemic_summary(
            project_id=state.get("project_id")
        )
        state["pilot_experiments"] = self.ledgers.read_all("tests")
        state["reserved_validation_data"] = self.ledgers.derive_holdout_state()

        # Clear pre-Phase-3 rollback exemption as soon as state enters Phase 3+ (A-P0-7)
        disc = state.setdefault("execution_disclosure", {})
        if _PHASE_ORDER.get(str(state.get("current_phase")), 0) >= 3:
            disc.pop("rolled_back_to_pre_phase3", None)
        return state

    @staticmethod
    def _ensure_recovered_p2_session(state: dict[str, Any], ag_name: str, frec: dict[str, Any]) -> None:
        """Record artifact-only Phase 2 recovery without fabricating raw_log_relpath or COMPLETED duration (B-P1-11, R4-4)."""
        irec = frec.get("independence_record") if isinstance(frec.get("independence_record"), dict) else {}
        avail_map = state.setdefault("available_agents", {})
        ag_entry = avail_map.get(ag_name)
        if isinstance(ag_entry, dict):
            cur_out = int(ag_entry.get("outputs", 0) or 0) if _is_non_bool_int(ag_entry.get("outputs", 0)) else 0
            ag_entry["outputs"] = max(1, cur_out)
        else:
            avail_map[ag_name] = {
                "availability": Availability.AVAILABLE.value,
                "verified_family": irec.get("family", "UNVERIFIED"),
                "outputs": 1,
            }

        sessions = state.setdefault("agent_sessions", [])
        has_p2 = any(
            isinstance(s, dict)
            and s.get("agent") == ag_name
            and s.get("status") in {"COMPLETED", "RECOVERED_ARTIFACT"}
            and str(s.get("task_id", "")).startswith("P2_")
            for s in sessions
        )
        if not has_p2:
            sessions.append(
                {
                    "session_id": f"ses_recovered_p2_{ag_name}",
                    "task_id": f"P2_PROPOSAL_{ag_name.upper()}",
                    "agent": ag_name,
                    "family": irec.get("family", "UNVERIFIED"),
                    "reported_model": irec.get("reported_model"),
                    "packet_sha256": frec.get("packet_sha256"),
                    "raw_log_relpath": None,
                    "artifact_relpath": frec.get("frozen_relpath"),
                    "status": "RECOVERED_ARTIFACT",
                    "recovered_from_frozen_artifact": True,
                    "duration_s": None,
                    "recorded_utc": frec.get("frozen_utc") or utc_now_iso(),
                }
            )

    def _reconcile_sealed_freeze_manifest(self, state: dict[str, Any]) -> None:
        """Recover ONLY an incomplete initial Cycle 1 freeze; never overwrite an already-closed state (N2, B-P1-12)."""
        fp = state.setdefault("frozen_proposals", {})
        if fp.get("cycle_1_closed") is True:
            return
        manifest_rel = "02_INDEPENDENT_DISCOVERY/frozen/FREEZE_MANIFEST.json"
        manifest_disk = self.workspace_root / manifest_rel
        if not manifest_disk.is_file():
            return
        try:
            disk_obj = json.loads(manifest_disk.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError) as exc:
            raise StateInvariantError(
                f"INV-05 violation: FREEZE_MANIFEST.json on disk is unreadable or corrupted: {exc}"
            ) from exc
        if not isinstance(disk_obj, dict) or (
            disk_obj.get("closed") is not True and disk_obj.get("cycle_1_closed") is not True
        ):
            return
        disk_props = disk_obj.get("proposals")
        if not isinstance(disk_props, dict) or not disk_props:
            raise StateInvariantError("INV-05 violation: sealed FREEZE_MANIFEST.json contains no proposals.")

        frozen_agents: list[str] = []
        for ag_name, rec in disk_props.items():
            if not isinstance(rec, dict):
                raise StateInvariantError(f"INV-05 violation: malformed proposal entry for '{ag_name}' in FREEZE_MANIFEST.json.")
            if rec.get("status") == "FROZEN":
                rel = str(rec.get("frozen_relpath") or "").strip()
                expected_sha = str(rec.get("sha256") or "").strip()
                if not rel or not expected_sha or ".." in Path(rel).parts:
                    raise StateInvariantError(
                        f"INV-05 violation: invalid frozen_relpath or sha256 for '{ag_name}' in FREEZE_MANIFEST.json."
                    )
                fpath = (self.workspace_root / rel).resolve()
                try:
                    fpath.relative_to(self.workspace_root.resolve())
                except ValueError as exc:
                    raise StateInvariantError(
                        f"INV-05 violation: frozen_relpath '{rel}' escapes workspace root."
                    ) from exc
                if not fpath.is_file():
                    raise StateInvariantError(
                        f"INV-05 violation: sealed frozen proposal '{rel}' is missing on disk."
                    )
                actual_sha = hashlib.sha256(fpath.read_bytes()).hexdigest()
                if actual_sha != expected_sha:
                    raise StateInvariantError(
                        f"INV-05 violation: sealed frozen proposal '{rel}' failed SHA-256 verification on disk."
                    )
                frozen_agents.append(str(ag_name))

        if not frozen_agents:
            raise StateInvariantError("INV-05 violation: sealed FREEZE_MANIFEST.json has zero FROZEN proposals.")

        curr_props = fp.get("proposals")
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

        for ag_name in frozen_agents:
            frec = merged_props.get(ag_name)
            if isinstance(frec, dict):
                self._ensure_recovered_p2_session(state, ag_name, frec)

    def _reconcile_estimand_and_budget_from_ledgers(
        self,
        state: dict[str, Any],
        current_live: dict[str, Any] | None = None,
    ) -> None:
        """Restore newer ledger estimand definitions without live-dict aliasing, & preserve cycle-scoped budgets (B-P0-07, NEW-B-P0-02, B-P1-15)."""
        cur_pid = str(state.get("project_id") or "").strip()
        summary = self.ledgers.compute_epistemic_summary(project_id=cur_pid or None)
        est_revs: dict[str, int] = summary.get("estimand_revisions") or {}
        est_defs: dict[str, dict[str, Any]] = self.ledgers.get_latest_estimand_definitions(
            project_id=cur_pid or None
        )
        verified_conf = {
            (str(c["question_id"]), int(c["estimand_version"]))
            for c in self.ledgers.get_verified_confirmations(project_id=cur_pid or None)
        }
        # NEW-B-P0-02: Snapshot immutable copies of live definitions BEFORE mutating state (and reject self-aliasing!)
        live_q_snapshots: dict[str, dict[str, Any]] = {}
        if (
            isinstance(current_live, dict)
            and current_live is not state
            and (not cur_pid or str(current_live.get("project_id") or "").strip() == cur_pid)
        ):
            for lq in current_live.get("candidate_questions", []):
                if isinstance(lq, dict) and lq.get("question_id") and lq not in state.get("candidate_questions", []):
                    live_q_snapshots[str(lq["question_id"])] = {
                        "estimand_version": int(lq.get("estimand_version", 1)),
                        "estimand": str(lq.get("estimand") or ""),
                        "independent_unit": lq.get("independent_unit"),
                        "estimand_id": lq.get("estimand_id"),
                        "prediction_wedge": lq.get("prediction_wedge"),
                    }

        for q in state.get("candidate_questions", []):
            if not isinstance(q, dict) or not q.get("question_id"):
                continue
            qid = str(q["question_id"])
            orig_ver = int(q.get("estimand_version", 1))
            orig_est = str(q.get("estimand") or "")
            cur_ver = orig_ver
            ledger_ver = int(est_revs.get(qid, cur_ver))
            if ledger_ver > cur_ver:
                q["estimand_version"] = ledger_ver
                cur_ver = ledger_ver
                # NEW-B-P0-02: Restore matching revised estimand text so stale v1 wording never binds to v2+!
                recovered_text = False
                j_def = est_defs.get(qid)
                live_snap = live_q_snapshots.get(qid)
                if isinstance(j_def, dict) and int(j_def.get("estimand_version", 0)) == ledger_ver and j_def.get("estimand"):
                    q["estimand"] = str(j_def["estimand"])
                    if j_def.get("independent_unit"):
                        q["independent_unit"] = str(j_def["independent_unit"])
                    if j_def.get("estimand_id"):
                        q["estimand_id"] = str(j_def["estimand_id"])
                    if j_def.get("prediction_wedge"):
                        q["prediction_wedge"] = str(j_def["prediction_wedge"])
                    q.pop("estimand_recovery_incomplete", None)
                    recovered_text = True
                elif (
                    isinstance(live_snap, dict)
                    and int(live_snap.get("estimand_version", 0)) == ledger_ver
                    and int(live_snap.get("estimand_version", 0)) > orig_ver
                    and bool(live_snap.get("estimand"))
                    and (live_snap["estimand"] != orig_est or not orig_est)
                ):
                    q["estimand"] = str(live_snap["estimand"])
                    for opt_k in ("independent_unit", "estimand_id", "prediction_wedge"):
                        if live_snap.get(opt_k):
                            q[opt_k] = live_snap[opt_k]
                    q.pop("estimand_recovery_incomplete", None)
                    recovered_text = True

                q["pilot_screening_status"] = "UNTESTED"
                q["pilot_estimand_version"] = None
                q["confirmation_status"] = "UNCONFIRMED"
                q["falsification_completed"] = False
                q["falsified_estimand_version"] = None
                q["falsification_checks"] = {}
                q["literature_status"] = "PENDING"
                q["originality_status"] = "UNVERIFIED"
                q["gates_g1_g4"] = {
                    "G1": GateStatus.UNKNOWN.value,
                    "G2": GateStatus.UNKNOWN.value,
                    "G3": GateStatus.UNKNOWN.value,
                    "G4": GateStatus.UNKNOWN.value,
                }
                if not recovered_text:
                    q["estimand_recovery_incomplete"] = True
                    q["branch_status"] = "BLOCKED_ESTIMAND_RECOVERY"
                    if q.get("verdict") != CandidateVerdict.STOP.value:
                        q["verdict"] = CandidateVerdict.HOLD.value
                elif q.get("verdict") != CandidateVerdict.STOP.value:
                    q["verdict"] = None

            # Also invalidate if pilot_estimand_version or falsified_estimand_version is missing/behind cur_ver
            if q.get("pilot_screening_status") == "SURVIVED_PILOT_SCREENING":
                p_ver = q.get("pilot_estimand_version")
                if not _is_non_bool_int(p_ver) or int(p_ver) != cur_ver:
                    q["pilot_screening_status"] = "UNTESTED"
                    q["pilot_estimand_version"] = None
            if q.get("falsification_completed") and q.get("falsified_estimand_version") != cur_ver:
                q["falsification_completed"] = False
                q["falsified_estimand_version"] = None
                q["gates_g1_g4"] = {
                    "G1": GateStatus.UNKNOWN.value,
                    "G2": GateStatus.UNKNOWN.value,
                    "G3": GateStatus.UNKNOWN.value,
                    "G4": GateStatus.UNKNOWN.value,
                }
                if q.get("verdict") != CandidateVerdict.STOP.value:
                    q["verdict"] = None
            if q.get("confirmation_status") == "CONFIRMED_WITHIN_SCOPE" and (qid, cur_ver) not in verified_conf:
                q["confirmation_status"] = "UNCONFIRMED"

        # B-P1-15: Apply continuous_cycle_id filtering to ALL cycle-scoped resource counters!
        usage = state.setdefault("resource_usage", {})
        cur_cycle_id = int(usage.get("continuous_cycle_id", 1) or 1)
        max_calls = int(usage.get("agent_calls_used", 0))
        max_fals = int(usage.get("falsification_calls_used", 0))
        max_wall = float(usage.get("wall_clock_s", 0.0))
        max_cpu = float(usage.get("pilot_cpu_s", 0.0))
        max_retries = int(usage.get("retries_used", 0))
        max_paid = float(usage.get("paid_api_calls", 0)) if isinstance(usage.get("paid_api_calls"), float) else int(usage.get("paid_api_calls", 0))

        sources_to_check: list[dict[str, Any]] = []
        if (
            isinstance(current_live, dict)
            and (not cur_pid or str(current_live.get("project_id") or "").strip() == cur_pid)
            and isinstance(current_live.get("resource_usage"), dict)
        ):
            sources_to_check.append(current_live["resource_usage"])
        for jrn in self.ledgers.read_all("journal"):
            if jrn.get("event_type") == "RESOURCE_USAGE_SNAPSHOT" and isinstance(jrn.get("payload"), dict):
                pld_u = jrn["payload"]
                pld_pid = str(pld_u.get("project_id") or "").strip()
                if cur_pid and pld_pid and pld_pid != cur_pid:
                    continue
                sources_to_check.append(pld_u)

        for u_src in sources_to_check:
            src_cycle = int(u_src.get("continuous_cycle_id", 1) or 1)
            if src_cycle != cur_cycle_id:
                continue
            max_calls = max(max_calls, int(u_src.get("agent_calls_used", 0)))
            max_fals = max(max_fals, int(u_src.get("falsification_calls_used", 0)))
            max_wall = max(max_wall, float(u_src.get("wall_clock_s", 0.0)))
            max_cpu = max(max_cpu, float(u_src.get("pilot_cpu_s", 0.0)))
            max_retries = max(max_retries, int(u_src.get("retries_used", 0)))
            src_paid = u_src.get("paid_api_calls", 0)
            max_paid = max(max_paid, float(src_paid) if isinstance(src_paid, float) else int(src_paid))

        usage["agent_calls_used"] = max_calls
        usage["falsification_calls_used"] = max_fals
        usage["wall_clock_s"] = round(max_wall, 4)
        usage["pilot_cpu_s"] = round(max_cpu, 4)
        usage["retries_used"] = max_retries
        usage["paid_api_calls"] = max_paid
        limits = (
            BudgetLimits.from_dict(usage["limits"])
            if isinstance(usage.get("limits"), dict)
            else BudgetLimits.for_mode(usage.get("mode", "Standard"))
        )
        usage["falsification_reserve_remaining"] = max(
            0,
            limits.falsification_reserve_calls - max_fals,
        )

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
        # Drop any legacy stray 29th top-level existing_study_verdict into execution_disclosure before validation
        if isinstance(state, dict) and "existing_study_verdict" in state:
            ev_keep = state.pop("existing_study_verdict")
            if isinstance(state.get("execution_disclosure"), dict):
                state["execution_disclosure"]["existing_study_verdict"] = ev_keep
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

        if isinstance(state, dict) and "existing_study_verdict" in state:
            ev_keep = state.pop("existing_study_verdict")
            state.setdefault("execution_disclosure", {})["existing_study_verdict"] = ev_keep

        _validate_28_key_schema_types(state)
        self.sync_from_ledgers(state)
        self.flush_pending_views(state)

        disc = state.setdefault("execution_disclosure", {})
        disc["state_revision"] = int(disc.get("state_revision", 0)) + 1
        disc["updated_at_utc"] = utc_now_iso()
        disc["has_background_daemon"] = False

        # Append resource-usage high-water mark to append-only journal when consumption advances or cycle changes (B-P1-15)
        usage = state.get("resource_usage")
        if isinstance(usage, dict):
            prev_u = ((prev or {}).get("resource_usage") or {}) if isinstance(prev, dict) else {}
            same_prev_pid = isinstance(prev, dict) and prev.get("project_id") == state.get("project_id")
            cur_cyc_id = int(usage.get("continuous_cycle_id", 1) or 1)
            prev_cyc_id = int(prev_u.get("continuous_cycle_id", 1) or 1) if isinstance(prev_u, dict) else 1
            same_cycle_ctx = same_prev_pid and (cur_cyc_id == prev_cyc_id)
            usage_keys = (
                "agent_calls_used",
                "falsification_calls_used",
                "wall_clock_s",
                "pilot_cpu_s",
                "retries_used",
                "paid_api_calls",
            )
            advanced = (
                (not same_cycle_ctx and any(float(usage.get(k, 0) or 0) > 0 for k in usage_keys))
                or (
                    same_cycle_ctx
                    and any(float(usage.get(k, 0) or 0) > float(prev_u.get(k, 0) or 0) for k in usage_keys)
                )
            )
            if advanced:
                self.ledgers.append_journal(
                    "RESOURCE_USAGE_SNAPSHOT",
                    {
                        "project_id": state.get("project_id"),
                        "continuous_cycle_id": int(usage.get("continuous_cycle_id", 1) or 1),
                        "agent_calls_used": int(usage.get("agent_calls_used", 0)),
                        "falsification_calls_used": int(usage.get("falsification_calls_used", 0)),
                        "wall_clock_s": float(usage.get("wall_clock_s", 0.0)),
                        "pilot_cpu_s": float(usage.get("pilot_cpu_s", 0.0)),
                        "retries_used": int(usage.get("retries_used", 0)),
                        "paid_api_calls": float(usage.get("paid_api_calls", 0))
                        if isinstance(usage.get("paid_api_calls"), float)
                        else int(usage.get("paid_api_calls", 0)),
                    },
                    state_revision=int(disc["state_revision"]),
                )

        validate_state_invariants(state, ledgers=self.ledgers, previous_state=prev)
        return atomic_write_json(self.state_path, state)

    def _validate_csv_view_destination(self, rel_path: str) -> tuple[str, Path]:
        """Enforce workspace path containment on CSV view writes and restored pending sidecars (NEW-R4-B1-P0-01)."""
        raw_s = str(rel_path or "").strip()
        if not raw_s or ":" in raw_s or raw_s.startswith(("/", "\\")):
            raise StateInvariantError(f"CSV view rel_path '{rel_path}' must be a relative path inside workspace.")
        norm_posix = raw_s.replace("\\", "/")
        parts = [pt for pt in norm_posix.split("/") if pt and pt != "."]
        if not parts or any(pt == ".." for pt in parts):
            raise StateInvariantError(f"CSV view rel_path '{rel_path}' contains forbidden traversal segments.")
        if not parts[-1].lower().endswith(".csv"):
            raise StateInvariantError(f"CSV view rel_path '{rel_path}' must end with '.csv'.")
        ws_res = self.workspace_root.resolve()
        cur_p = self.workspace_root
        for pt in parts:
            cur_p = cur_p / pt
            if cur_p.is_symlink():
                raise StateInvariantError(f"CSV view destination '{rel_path}' traverses a symlink component.")
        target_res = cur_p.resolve()
        try:
            rel_inside = target_res.relative_to(ws_res).as_posix()
        except ValueError as exc:
            raise StateInvariantError(f"CSV view destination '{rel_path}' escapes workspace '{ws_res}'.") from exc
        if rel_inside.startswith("_internal/partitions/"):
            raise StateInvariantError(f"CSV view destination '{rel_path}' cannot target internal data partitions.")
        return rel_inside, target_res

    def _pending_view_sidecar(self, rel_path: str) -> Path:
        digest = sha256_text(rel_path)[:16]
        return self.pending_views_dir / f"pending_{digest}.json"

    def _reload_disk_pending_views(self) -> None:
        if not self.pending_views_dir.is_dir():
            return
        for p in sorted(self.pending_views_dir.glob("pending_*.json")):
            try:
                obj = json.loads(p.read_text(encoding="utf-8"))
                raw_rel = str(obj["rel_path"])
                clean_rel, _ = self._validate_csv_view_destination(raw_rel)
                if clean_rel not in self._pending_csv_views:
                    self._pending_csv_views[clean_rel] = (
                        list(obj["fieldnames"]),
                        list(obj["rows"]),
                    )
            except (OSError, json.JSONDecodeError, KeyError, StateInvariantError):
                try:
                    p.unlink(missing_ok=True)
                except OSError:
                    pass
                continue

    def write_csv_view(
        self,
        rel_path: str,
        fieldnames: list[str],
        rows: list[dict[str, Any]],
        state: dict[str, Any] | None = None,
    ) -> bool:
        """Regenerate a CSV view inside workspace; persist pending payload on disk when Excel holds lock (D22, NEW-R4-B1-P0-01)."""
        clean_rel, target = self._validate_csv_view_destination(rel_path)
        buf = io.StringIO()
        writer = csv.DictWriter(buf, fieldnames=fieldnames, extrasaction="ignore", lineterminator="\n")
        writer.writeheader()
        for r in rows:
            writer.writerow({k: _sanitize_csv_cell(r.get(k)) for k in fieldnames})
        raw = buf.getvalue().encode("utf-8")
        sidecar = self._pending_view_sidecar(clean_rel)
        try:
            atomic_write_bytes(target, raw, max_attempts=3)
            self._pending_csv_views.pop(clean_rel, None)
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
                for rk in {clean_rel, rel_path}:
                    if rk in pending_list:
                        pending_list.remove(rk)
            return True
        except PermissionError:
            self._pending_csv_views[clean_rel] = (list(fieldnames), [dict(r) for r in rows])
            try:
                atomic_write_json(
                    sidecar,
                    {"rel_path": clean_rel, "fieldnames": list(fieldnames), "rows": [dict(r) for r in rows]},
                )
            except OSError:
                pass
            if state is not None:
                pending_list = state.setdefault("execution_disclosure", {}).setdefault(
                    "view_sync_pending", []
                )
                if clean_rel not in pending_list:
                    pending_list.append(clean_rel)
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
        """Restore workflow state while preserving never-rolled-back append-only ledgers (B-P0-07, B-P0-08, B-P1-15)."""
        self.ledgers.repair_all_torn_tails()

        current_live: dict[str, Any] | None = None
        if self.state_path.is_file():
            try:
                current_live = json.loads(self.state_path.read_text(encoding="utf-8"))
            except (OSError, json.JSONDecodeError):
                current_live = None

        if checkpoint_id:
            ckpt_file = self._resolve_checkpoint_file(checkpoint_id)
            raw_ckpt = json.loads(ckpt_file.read_text(encoding="utf-8"))
            restored = json.loads(json.dumps(raw_ckpt["state"] if "state" in raw_ckpt else raw_ckpt))
        elif current_live is not None:
            # NEW-B-P0-02: Never alias current_live in memory!
            restored = json.loads(json.dumps(current_live))
        else:
            fallback = self._load_latest_valid_checkpoint()
            if fallback is None:
                raise FileNotFoundError("No valid state or checkpoint available for recovery.")
            restored = json.loads(json.dumps(fallback))

        if isinstance(restored, dict) and "existing_study_verdict" in restored:
            ev_keep = restored.pop("existing_study_verdict")
            restored.setdefault("execution_disclosure", {})["existing_study_verdict"] = ev_keep

        # 1. Reconcile already-settled PI decisions from decisions.jsonl FIRST (R3-B-P1-01, A-P2-4)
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

        # 2. Requeue interrupted running_tasks & perform full DAG -> state synchronization AFTER PI reconciliation (NEW-B-P1-02, R3-B-P1-01)
        interrupted = [str(t) for t in restored.get("running_tasks", [])]
        if interrupted:
            pend = [str(t) for t in restored.get("pending_tasks", [])]
            for tid in interrupted:
                if tid not in pend:
                    pend.insert(0, tid)
            restored["pending_tasks"] = pend
            restored["running_tasks"] = []

        dag_file = self.workspace_root / "_internal" / "dag_nodes.json"
        if dag_file.is_file():
            from .dag import DAGScheduler  # noqa: PLC0415

            dag_sched = DAGScheduler.load_from_workspace(self.workspace_root)
            if checkpoint_id:
                ckpt_phase_idx = _PHASE_ORDER.get(str(restored.get("current_phase")), 0)
                ckpt_known_tids: set[str] = (
                    {str(x) for x in restored.get("completed_tasks", [])}
                    | {str(x) for x in restored.get("running_tasks", [])}
                    | {str(x) for x in restored.get("pending_tasks", [])}
                    | {
                        str(x.get("task_id"))
                        for x in restored.get("failed_tasks", [])
                        if isinstance(x, dict) and x.get("task_id")
                    }
                    | {
                        str(x.get("task_id"))
                        for x in restored.get("blocked_tasks", [])
                        if isinstance(x, dict) and x.get("task_id")
                    }
                )
                dag_sched.prune_for_checkpoint_rollback(ckpt_phase_idx, ckpt_known_tids)
            dag_sched.recover_interrupted_running_nodes(state=restored)
            existing_pending_dids = {
                str(d.get("decision_id"))
                for d in restored.get("pending_pi_decisions", [])
                if isinstance(d, dict) and d.get("decision_id")
            }
            ledger_decs_by_id = {
                str(d.get("decision_id")): d
                for d in self.ledgers.read_all("decisions")
                if isinstance(d, dict) and d.get("decision_id")
            }
            for dnode in dag_sched.all_nodes():
                if (
                    dnode.status == TaskStatus.BLOCKED_ON_PI.value
                    and dnode.blocking_decision_id
                    and dnode.blocking_decision_id not in settled_in_ledger
                    and dnode.blocking_decision_id not in existing_pending_dids
                ):
                    did_rec = ledger_decs_by_id.get(dnode.blocking_decision_id)
                    restored.setdefault("pending_pi_decisions", []).append(
                        {
                            "decision_id": dnode.blocking_decision_id,
                            "category": str((did_rec or {}).get("category") or "A_SCOPE_LOCK"),
                            "status": "PENDING",
                            "question_ids": list(
                                (did_rec or {}).get("question_ids")
                                or ([dnode.question_id] if dnode.question_id else [])
                            ),
                            "summary": str(
                                (did_rec or {}).get("summary")
                                or f"Recovered pending PI block for task '{dnode.task_id}'."
                            ),
                        }
                    )
                    existing_pending_dids.add(dnode.blocking_decision_id)
            dag_sched.sync_to_state(restored)
            if (
                restored.get("pending_pi_decisions")
                and not restored.get("running_tasks")
                and int(restored.get("execution_disclosure", {}).get("runnable_ready_tasks", 0)) == 0
                and int(restored.get("execution_disclosure", {}).get("awaiting_host_tasks", 0)) == 0
                and restored.get("project_status")
                not in {
                    ProjectStatus.PAUSED.value,
                    ProjectStatus.BLOCKED.value,
                    ProjectStatus.FAILED.value,
                    ProjectStatus.COMPLETED.value,
                }
            ):
                restored["project_status"] = ProjectStatus.WAITING_FOR_PI.value
        elif interrupted:
            r_disc = restored.setdefault("execution_disclosure", {})
            r_disc["runnable_ready_tasks"] = max(int(r_disc.get("runnable_ready_tasks", 0)), len(interrupted))

        # 3. Preserve Cycle 1 monotonic freeze & reconcile session provenance so INV-04/INV-05 hold (A-P2-4, B-P1-11)
        if current_live is not None:
            live_fp = current_live.get("frozen_proposals") or {}
            if live_fp.get("cycle_1_closed") is True:
                restored["frozen_proposals"] = json.loads(json.dumps(live_fp))
                avail_rest = restored.setdefault("available_agents", {})
                avail_live = current_live.get("available_agents") or {}
                for ag_name, frec in (live_fp.get("proposals") or {}).items():
                    if isinstance(frec, dict) and frec.get("status") == "FROZEN":
                        if ag_name not in avail_rest and ag_name in avail_live:
                            avail_rest[ag_name] = dict(avail_live[ag_name])
                        self._ensure_recovered_p2_session(restored, ag_name, frec)

            live_rev = int((current_live.get("execution_disclosure") or {}).get("state_revision", 0))
            rest_disc = restored.setdefault("execution_disclosure", {})
            rest_disc["state_revision"] = max(int(rest_disc.get("state_revision", 0)), live_rev)

        # Reconcile sealed on-disk FREEZE_MANIFEST.json if process crashed before save() (N2)
        self._reconcile_sealed_freeze_manifest(restored)

        # Reconcile newer ledger estimand_versions & preserve cumulative resource budgets (B-P0-07, B-P1-15)
        self._reconcile_estimand_and_budget_from_ledgers(restored, current_live=current_live)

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
