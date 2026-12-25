"""Per-question DAG scheduler, PI branch isolation, failure propagation, and budget reserve."""

from __future__ import annotations

import json
import re
from pathlib import Path
from typing import Any

from .ledgers import LedgerStore
from .models import (
    BudgetLimits,
    DAGNode,
    ExecutionMode,
    PhaseId,
    TaskStatus,
    sha256_text,
)
from .state import atomic_write_json

_TERMINAL_DONE_STATUSES = {
    TaskStatus.SUCCEEDED.value,
    TaskStatus.ABSENT_RECORDED.value,
}

_DAG_PHASE_ORDER: dict[str, int] = {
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


def _parse_dag_phase_order(phase_str: str) -> int:
    clean = str(phase_str or "").strip()
    if clean in _DAG_PHASE_ORDER:
        return _DAG_PHASE_ORDER[clean]
    m = re.match(r"^P(?:HASE_?)?(\d+)\b", clean, re.IGNORECASE)
    if m:
        return int(m.group(1))
    return 0


def make_cache_key(
    *,
    task_type: str,
    packet_sha256: str,
    agent: str,
    model: str | None,
    role: str | None,
    replication_id: str | None = None,
) -> str:
    """Build deduplication key; distinct agents/roles/replication_ids never collide (#9 §2.4)."""
    raw = "|".join(
        [
            task_type,
            packet_sha256,
            agent or "none",
            model or "default",
            role or "none",
            replication_id or "primary",
        ]
    )
    return sha256_text(raw)


def compute_effective_concurrency(
    limits: BudgetLimits,
    *,
    agora_acct_load: int = 0,
    agora_total_load: int = 0,
    per_account_limit: int = 6,
    total_limit: int = 12,
) -> int:
    """Compute runnable worker slots; returns 0 when AGORA capacity is full (D16)."""
    acct_avail = per_account_limit - max(0, int(agora_acct_load))
    tot_avail = total_limit - max(0, int(agora_total_load))
    return max(0, min(int(limits.max_concurrent_calls), acct_avail, tot_avail))


class DAGScheduler:
    """Manages task dependency execution, persisted DAG nodes, PI branch waits, and budget reserve."""

    def __init__(
        self,
        nodes: list[DAGNode] | None = None,
        *,
        workspace_root: Path | None = None,
    ) -> None:
        self.workspace_root = Path(workspace_root) if workspace_root is not None else None
        self.nodes: dict[str, DAGNode] = {}
        self._order: list[str] = []
        self._result_cache: dict[str, Any] = {}
        self.settled_decisions: set[str] = set()

        if self.workspace_root is not None and not nodes:
            self._load_persisted_if_present(self.workspace_root)

        if nodes:
            for node in nodes:
                if node.task_id not in self.nodes:
                    self._order.append(node.task_id)
                self.nodes[node.task_id] = node
            self.save_to_workspace()

    @classmethod
    def load_from_workspace(cls, workspace_root: Path) -> DAGScheduler:
        """Rehydrate persisted DAG nodes and settled decisions across process restarts (A-P1-2)."""
        sched = cls(workspace_root=workspace_root)
        sched._seed_settled_from_ledger(workspace_root)
        return sched

    @property
    def _workspace_root(self) -> Path | None:
        return self.workspace_root

    def bind_workspace(self, workspace_root: Path) -> None:
        """Attach a workspace_root to an in-memory scheduler and merge any persisted DAG state."""
        ws = Path(workspace_root)
        self.workspace_root = ws
        self._load_persisted_if_present(ws, overwrite_existing=False)
        self.save_to_workspace()

    def _dag_file(self, workspace_root: Path | None = None) -> Path | None:
        ws = Path(workspace_root) if workspace_root is not None else self.workspace_root
        if ws is None:
            return None
        return ws / "_internal" / "dag_nodes.json"

    def _seed_settled_from_ledger(self, workspace_root: Path | None = None) -> None:
        ws = Path(workspace_root) if workspace_root is not None else self.workspace_root
        if ws is None:
            return
        for rec in LedgerStore(ws).read_all("decisions"):
            if rec.get("status") == "SETTLED" and rec.get("decision_id"):
                self.settled_decisions.add(str(rec["decision_id"]))

    def _load_persisted_if_present(
        self,
        workspace_root: Path,
        *,
        overwrite_existing: bool = True,
        recover_running: bool = False,
    ) -> None:
        """Load persisted DAG graph atomically in memory without mutating active RUNNING nodes on read (B-P1-14)."""
        self._seed_settled_from_ledger(workspace_root)
        dpath = self._dag_file(workspace_root)
        if dpath is None or not dpath.is_file():
            return
        try:
            payload = json.loads(dpath.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError) as exc:
            raise ValueError(f"Corrupted or unreadable persisted DAG state '{dpath}': {exc}") from exc
        if not isinstance(payload, dict):
            raise ValueError(f"Persisted DAG state '{dpath}' must be a JSON object.")

        raw_settled = payload.get("settled_decisions", [])
        if not isinstance(raw_settled, list):
            raise ValueError(f"Persisted DAG 'settled_decisions' in '{dpath}' must be a JSON array.")
        loaded_settled: set[str] = {str(s_id) for s_id in raw_settled if s_id}

        raw_nodes = payload.get("nodes", [])
        if isinstance(raw_nodes, dict):
            raw_nodes_seq = list(raw_nodes.values())
        elif isinstance(raw_nodes, list):
            raw_nodes_seq = raw_nodes
        else:
            raise ValueError(f"Persisted DAG 'nodes' in '{dpath}' must be a JSON array or object.")

        loaded_nodes: dict[str, DAGNode] = {}
        loaded_order: list[str] = []
        needs_running_recovery_write = False
        valid_task_statuses = {s.value for s in TaskStatus}
        for idx, raw_n in enumerate(raw_nodes_seq):
            if not isinstance(raw_n, dict) or not str(raw_n.get("task_id") or "").strip():
                raise ValueError(f"Malformed DAG node entry at index {idx} in '{dpath}'.")
            tid = str(raw_n["task_id"]).strip()
            if tid in loaded_nodes:
                raise ValueError(f"Duplicate task_id '{tid}' in persisted DAG '{dpath}'.")
            node = DAGNode.from_dict(raw_n)
            if node.status not in valid_task_statuses:
                raise ValueError(
                    f"Unrecognized persisted DAG node status '{node.status}' for task_id '{tid}' in '{dpath}'."
                )
            if recover_running and node.status == TaskStatus.RUNNING.value:
                node.status = TaskStatus.PENDING.value
                needs_running_recovery_write = True
            loaded_order.append(tid)
            loaded_nodes[tid] = node

        self.settled_decisions |= loaded_settled
        for tid in loaded_order:
            if not overwrite_existing and tid in self.nodes:
                continue
            if tid not in self.nodes:
                self._order.append(tid)
            self.nodes[tid] = loaded_nodes[tid]

        if recover_running and needs_running_recovery_write:
            self.save_to_workspace(workspace_root)

    def is_node_runnable_ready(
        self,
        task_id: str,
        active_pending_decisions: set[str] | None = None,
    ) -> bool:
        """Return True if node is READY or PENDING with all prerequisites satisfied and zero unsettled PI blocks."""
        node = self.nodes.get(task_id)
        if node is None:
            return False
        if node.status == TaskStatus.READY.value:
            return True
        if node.status != TaskStatus.PENDING.value:
            return False
        active_set = active_pending_decisions or set()
        settled = set(self.settled_decisions) - active_set
        if node.blocking_decision_id and node.blocking_decision_id not in settled:
            return False
        if any(did in active_set or did not in settled for did in node.decision_deps):
            return False
        return all(
            dep in self.nodes and self.nodes[dep].status in _TERMINAL_DONE_STATUSES
            for dep in node.depends_on
        )

    def prune_for_checkpoint_rollback(
        self,
        max_phase_order: int,
        allowed_task_ids: set[str],
    ) -> list[str]:
        """Remove persisted DAG nodes created after a rolled-back checkpoint phase."""
        pruned: list[str] = []
        kept_order: list[str] = []
        for tid in self._order:
            node = self.nodes[tid]
            p_ord = _parse_dag_phase_order(node.phase)
            if p_ord > max_phase_order or (p_ord == max_phase_order and tid not in allowed_task_ids):
                pruned.append(tid)
                self.nodes.pop(tid, None)
            else:
                kept_order.append(tid)
        self._order = kept_order
        if pruned:
            self.save_to_workspace()
        return pruned

    def recover_interrupted_running_nodes(
        self,
        *,
        state: dict[str, Any] | None = None,
    ) -> list[str]:
        """Coordinator-owned crash recovery normalizing interrupted RUNNING nodes to PENDING and clearing settled PI blocks (B-P1-14, NEW-B-P1-02, R3-B-P1-01)."""
        if self.workspace_root is not None:
            self._seed_settled_from_ledger(self.workspace_root)
        active_pending: set[str] = set()
        if state is not None:
            for d in state.get("pending_pi_decisions", []):
                if isinstance(d, dict) and d.get("decision_id"):
                    did_s = str(d["decision_id"])
                    if d.get("status", "PENDING") == "SETTLED":
                        self.settled_decisions.add(did_s)
                    else:
                        active_pending.add(did_s)
        settled = set(self.settled_decisions) - active_pending

        recovered_ids: list[str] = []
        changed = False
        for tid in self._order:
            node = self.nodes[tid]
            if node.status == TaskStatus.RUNNING.value:
                recovered_ids.append(tid)
                changed = True
                still_blk = next(
                    (d for d in node.decision_deps if d in active_pending or d not in settled),
                    None,
                )
                if node.blocking_decision_id and node.blocking_decision_id not in settled:
                    still_blk = node.blocking_decision_id
                if still_blk is not None:
                    node.status = TaskStatus.BLOCKED_ON_PI.value
                    node.blocking_decision_id = still_blk
                elif all(
                    dep in self.nodes and self.nodes[dep].status in _TERMINAL_DONE_STATUSES
                    for dep in node.depends_on
                ):
                    # NEW-R4-B1-P1-01: Promote interrupted runnable RUNNING tasks directly to READY so wait-state & state counters agree!
                    node.status = TaskStatus.READY.value
                else:
                    node.status = TaskStatus.PENDING.value
            elif node.status == TaskStatus.BLOCKED_ON_PI.value:
                blk_did = node.blocking_decision_id
                still_blocked_dep = next(
                    (d for d in node.decision_deps if d in active_pending or d not in settled),
                    None,
                )
                if blk_did and blk_did in settled:
                    # R3-B-P1-01: Rebind to remaining unsettled decision_dep when primary blocking_decision_id settled!
                    if still_blocked_dep is not None:
                        node.blocking_decision_id = still_blocked_dep
                        changed = True
                    else:
                        node.blocking_decision_id = None
                        if all(
                            dep in self.nodes and self.nodes[dep].status in _TERMINAL_DONE_STATUSES
                            for dep in node.depends_on
                        ):
                            node.status = TaskStatus.READY.value
                        else:
                            node.status = TaskStatus.PENDING.value
                        changed = True
        if changed:
            self.save_to_workspace()
        return recovered_ids

    def save_to_workspace(self, workspace_root: Path | None = None) -> None:
        dpath = self._dag_file(workspace_root)
        if dpath is None:
            return
        payload = {
            "settled_decisions": sorted(self.settled_decisions),
            "nodes": [self.nodes[tid].to_dict() for tid in self._order],
        }
        atomic_write_json(dpath, payload)

    def add_node(self, node: DAGNode) -> DAGNode:
        if node.task_id not in self.nodes:
            self._order.append(node.task_id)
        self.nodes[node.task_id] = node
        self.save_to_workspace()
        return node

    def get_node(self, task_id: str) -> DAGNode:
        if task_id not in self.nodes:
            raise KeyError(f"Unknown DAG task_id '{task_id}'.")
        return self.nodes[task_id]

    def all_nodes(self) -> list[DAGNode]:
        return [self.nodes[tid] for tid in self._order]

    def _descendants_of(self, root_task_ids: list[str]) -> list[str]:
        visited: set[str] = set()
        queue = list(root_task_ids)
        while queue:
            cur = queue.pop(0)
            if cur in visited:
                continue
            visited.add(cur)
            for tid in self._order:
                node = self.nodes[tid]
                if cur in node.depends_on and tid not in visited:
                    queue.append(tid)
        return [tid for tid in self._order if tid in visited]

    def refresh_ready(
        self, settled_decisions: set[str] | None = None, state: dict[str, Any] | None = None
    ) -> list[DAGNode]:
        """Update statuses across the DAG and return all currently runnable READY tasks."""
        if settled_decisions:
            self.settled_decisions |= {str(x) for x in settled_decisions if x}
        if self.workspace_root is not None:
            self._seed_settled_from_ledger(self.workspace_root)

        active_pending: set[str] = set()
        if state is not None:
            for d in state.get("pending_pi_decisions", []):
                if isinstance(d, dict) and d.get("decision_id"):
                    did_s = str(d["decision_id"])
                    if d.get("status", "PENDING") == "SETTLED":
                        self.settled_decisions.add(did_s)
                    else:
                        active_pending.add(did_s)

        settled = set(self.settled_decisions) - active_pending

        ready: list[DAGNode] = []
        for tid in self._order:
            node = self.nodes[tid]
            if node.status in {
                TaskStatus.SUCCEEDED.value,
                TaskStatus.ABSENT_RECORDED.value,
                TaskStatus.FAILED.value,
                TaskStatus.RUNNING.value,
                TaskStatus.AWAITING_HOST.value,
                TaskStatus.NOT_SELECTED.value,
                TaskStatus.SKIPPED.value,
            }:
                continue

            # 0. Missing prerequisite -> BLOCKED_BY_FAILURE (B-P1-10)
            missing_dep = next((dep for dep in node.depends_on if dep not in self.nodes), None)
            if missing_dep is not None:
                node.status = TaskStatus.BLOCKED_BY_FAILURE.value
                node.failed_dep_id = missing_dep
                node.error_message = f"Missing prerequisite task '{missing_dep}'."
                continue

            # 1. Propagate failed prerequisites -> BLOCKED_BY_FAILURE (D41)
            failed_dep = next(
                (
                    dep
                    for dep in node.depends_on
                    if dep in self.nodes
                    and self.nodes[dep].status
                    in {TaskStatus.FAILED.value, TaskStatus.BLOCKED_BY_FAILURE.value}
                ),
                None,
            )
            if failed_dep is not None:
                node.status = TaskStatus.BLOCKED_BY_FAILURE.value
                node.failed_dep_id = failed_dep
                continue

            # 2. Check PI decision blocks -> BLOCKED_ON_PI (preserving previously settled decisions, A-P1-1)
            unsettled_dec: str | None = None
            if node.blocking_decision_id and node.blocking_decision_id not in settled:
                if node.blocking_decision_id in active_pending or not state:
                    unsettled_dec = node.blocking_decision_id
            if unsettled_dec is None:
                for dec_id in node.decision_deps:
                    if dec_id in active_pending or (dec_id not in settled):
                        unsettled_dec = dec_id
                        break

            if unsettled_dec is not None:
                node.status = TaskStatus.BLOCKED_ON_PI.value
                node.blocking_decision_id = unsettled_dec
                continue

            pi_blocked_dep = next(
                (
                    dep
                    for dep in node.depends_on
                    if dep in self.nodes and self.nodes[dep].status == TaskStatus.BLOCKED_ON_PI.value
                ),
                None,
            )
            if pi_blocked_dep is not None:
                node.status = TaskStatus.BLOCKED_ON_PI.value
                node.blocking_decision_id = self.nodes[pi_blocked_dep].blocking_decision_id
                continue

            node.blocking_decision_id = None
            if all(
                dep in self.nodes and self.nodes[dep].status in _TERMINAL_DONE_STATUSES
                for dep in node.depends_on
            ):
                node.status = TaskStatus.READY.value
                ready.append(node)
            else:
                node.status = TaskStatus.PENDING.value

        # Detect dependency cycles iteratively (avoiding recursion depth limits on deep graphs)
        pending_set = {
            tid for tid in self._order if self.nodes[tid].status == TaskStatus.PENDING.value
        }
        if pending_set:
            state_color: dict[str, int] = {}  # 1 = visiting, 2 = clean
            cyclic_nodes: set[str] = set()
            for start_tid in sorted(pending_set):
                if start_tid in state_color or start_tid in cyclic_nodes:
                    continue
                stack: list[tuple[str, int]] = [(start_tid, 0)]
                path_set: set[str] = {start_tid}
                path_list: list[str] = [start_tid]
                state_color[start_tid] = 1
                while stack:
                    cur_tid, dep_idx = stack[-1]
                    deps = [d for d in self.nodes[cur_tid].depends_on if d in pending_set and d in self.nodes]
                    if dep_idx < len(deps):
                        stack[-1] = (cur_tid, dep_idx + 1)
                        nxt = deps[dep_idx]
                        if nxt in path_set or nxt in cyclic_nodes:
                            for p_node in reversed(path_list):
                                cyclic_nodes.add(p_node)
                                if p_node == nxt:
                                    break
                        elif state_color.get(nxt) != 2:
                            state_color[nxt] = 1
                            path_set.add(nxt)
                            path_list.append(nxt)
                            stack.append((nxt, 0))
                    else:
                        stack.pop()
                        path_set.discard(cur_tid)
                        if path_list and path_list[-1] == cur_tid:
                            path_list.pop()
                        if cur_tid not in cyclic_nodes:
                            state_color[cur_tid] = 2
            for ctid in cyclic_nodes:
                cnode = self.nodes[ctid]
                cnode.status = TaskStatus.BLOCKED_BY_FAILURE.value
                cnode.failed_dep_id = cnode.depends_on[0] if cnode.depends_on else ctid
                cnode.error_message = "Cyclic task dependency detected."

        if state is not None:
            self.sync_to_state(state)
        else:
            self.save_to_workspace()
        return ready

    def mark_running(self, task_id: str, state: dict[str, Any] | None = None) -> DAGNode:
        node = self.get_node(task_id)
        node.status = TaskStatus.RUNNING.value
        if state is not None:
            self.sync_to_state(state)
        else:
            self.save_to_workspace()
        return node

    def mark_awaiting_host(self, task_id: str, state: dict[str, Any] | None = None) -> DAGNode:
        node = self.get_node(task_id)
        node.status = TaskStatus.AWAITING_HOST.value
        if state is not None:
            self.sync_to_state(state)
        else:
            self.save_to_workspace()
        return node

    def mark_completed(
        self,
        task_id: str,
        *,
        output_relpaths: list[str] | None = None,
        absent_recorded: bool = False,
        cached_value: Any = None,
        state: dict[str, Any] | None = None,
    ) -> DAGNode:
        node = self.get_node(task_id)
        node.status = (
            TaskStatus.ABSENT_RECORDED.value if absent_recorded else TaskStatus.SUCCEEDED.value
        )
        if output_relpaths is not None:
            node.output_relpaths = list(output_relpaths)
        if node.cache_key and cached_value is not None and not node.replication_id:
            self._result_cache[node.cache_key] = cached_value
        if state is not None:
            self.sync_to_state(state)
        else:
            self.save_to_workspace()
        return node

    def mark_failed(
        self, task_id: str, error_message: str, state: dict[str, Any] | None = None
    ) -> list[str]:
        """Mark task FAILED and propagate BLOCKED_BY_FAILURE to transitive dependents."""
        node = self.get_node(task_id)
        node.status = TaskStatus.FAILED.value
        node.error_message = error_message
        descendants = [tid for tid in self._descendants_of([task_id]) if tid != task_id]
        propagated: list[str] = []
        for desc_id in descendants:
            dnode = self.nodes[desc_id]
            if dnode.status not in _TERMINAL_DONE_STATUSES and dnode.status != TaskStatus.FAILED.value:
                dnode.status = TaskStatus.BLOCKED_BY_FAILURE.value
                dnode.failed_dep_id = task_id
                propagated.append(desc_id)
        if state is not None:
            self.sync_to_state(state)
        else:
            self.save_to_workspace()
        return propagated

    def block_branch_on_pi(
        self,
        decision_id: str,
        root_task_ids: list[str],
        state: dict[str, Any] | None = None,
    ) -> tuple[list[str], list[str]]:
        """Pause ONLY dependent branch tasks on PI while returning continuing sibling tasks."""
        self.settled_decisions.discard(decision_id)
        affected = self._descendants_of(root_task_ids)
        blocked: list[str] = []
        for tid in affected:
            node = self.nodes[tid]
            if node.status in _TERMINAL_DONE_STATUSES or node.status == TaskStatus.FAILED.value:
                continue
            node.status = TaskStatus.BLOCKED_ON_PI.value
            node.blocking_decision_id = decision_id
            if decision_id not in node.decision_deps:
                node.decision_deps.append(decision_id)
            blocked.append(tid)

        continuing = [
            tid
            for tid in self._order
            if tid not in blocked
            and self.nodes[tid].status
            in {TaskStatus.PENDING.value, TaskStatus.READY.value, TaskStatus.RUNNING.value}
        ]
        if state is not None:
            self.sync_to_state(state)
        else:
            self.save_to_workspace()
        return blocked, continuing

    def resolve_pi_decision(
        self,
        decision_id: str,
        *,
        deselect_question_ids: set[str] | None = None,
        settled_decisions: set[str] | None = None,
        state: dict[str, Any] | None = None,
    ) -> list[DAGNode]:
        """Persistently settle decision_id without re-blocking earlier settled branches (A-P1-1)."""
        self.settled_decisions.add(decision_id)
        if settled_decisions:
            self.settled_decisions |= {str(x) for x in settled_decisions if x}
        deselected = set(deselect_question_ids or set())
        for tid in self._order:
            node = self.nodes[tid]
            if node.question_id and node.question_id in deselected:
                if node.status not in _TERMINAL_DONE_STATUSES:
                    node.status = TaskStatus.NOT_SELECTED.value
                    node.blocking_decision_id = None
                continue
            if node.blocking_decision_id == decision_id:
                node.blocking_decision_id = None
                node.status = TaskStatus.PENDING.value
        return self.refresh_ready(settled_decisions=self.settled_decisions, state=state)

    def get_cached_result(self, node: DAGNode) -> tuple[bool, Any]:
        if node.replication_id or not node.cache_key:
            return False, None
        if node.cache_key in self._result_cache:
            return True, self._result_cache[node.cache_key]
        return False, None

    # --- Budget & Falsification Reserve Rules (D49) ---

    @staticmethod
    def reserve_falsification_budget(mode: str | ExecutionMode) -> BudgetLimits:
        return BudgetLimits.for_mode(mode)

    @staticmethod
    def can_open_new_exploration(usage: dict[str, Any], limits: BudgetLimits) -> bool:
        calls_used = int(usage.get("agent_calls_used", 0))
        wall_used = float(usage.get("wall_clock_s", 0.0))
        call_frac = (calls_used / limits.max_agent_calls) if limits.max_agent_calls > 0 else 1.0
        wall_frac = (wall_used / limits.max_wall_clock_s) if limits.max_wall_clock_s > 0 else 1.0
        return (
            call_frac < limits.exploration_freeze_fraction
            and wall_frac < limits.exploration_freeze_fraction
        )

    @staticmethod
    def is_budget_block_requiring_decision_d(reason: str) -> bool:
        """Return True when a budget block requires pausing for PI Decision D (B13)."""
        return reason in {
            "BUDGET_EXHAUSTED_DECISION_D",
            "RESERVED_FOR_PHASE_7_FALSIFICATION",
        }

    def can_dispatch_task(
        self, node: DAGNode, usage: dict[str, Any], limits: BudgetLimits | None = None
    ) -> tuple[bool, str]:
        usage_limits = (
            BudgetLimits.from_dict(usage["limits"])
            if isinstance(usage.get("limits"), dict)
            else None
        )
        if limits is not None:
            if usage_limits is not None and (
                usage_limits.max_agent_calls > limits.max_agent_calls
                or usage_limits.max_wall_clock_s > limits.max_wall_clock_s
            ):
                effective_limits = usage_limits
            else:
                effective_limits = limits
        elif usage_limits is not None:
            effective_limits = usage_limits
        else:
            effective_limits = BudgetLimits.for_mode(usage.get("mode", "Standard"))
        calls_used = int(usage.get("agent_calls_used", 0))
        fals_used = int(usage.get("falsification_calls_used", 0))
        wall_used = float(usage.get("wall_clock_s", 0.0))

        if calls_used >= effective_limits.max_agent_calls or wall_used >= effective_limits.max_wall_clock_s:
            return False, "BUDGET_EXHAUSTED_DECISION_D"

        if node.is_new_exploration and not self.can_open_new_exploration(usage, effective_limits):
            return False, "EXPLORATION_FROZEN_AT_80_PCT"

        if not node.is_falsification:
            reserve_remaining = max(0, effective_limits.falsification_reserve_calls - fals_used)
            non_reserve_left = (effective_limits.max_agent_calls - calls_used) - reserve_remaining
            if non_reserve_left <= 0:
                return False, "RESERVED_FOR_PHASE_7_FALSIFICATION"

        return True, "OK"

    def compute_project_wait_state(self) -> str | None:
        statuses = [self.nodes[tid].status for tid in self._order]
        has_running = TaskStatus.RUNNING.value in statuses
        has_ready = TaskStatus.READY.value in statuses
        has_host = TaskStatus.AWAITING_HOST.value in statuses
        has_pi_wait = TaskStatus.BLOCKED_ON_PI.value in statuses
        has_pending = TaskStatus.PENDING.value in statuses
        has_fail_block = TaskStatus.BLOCKED_BY_FAILURE.value in statuses

        if has_running or has_ready:
            return None
        if has_host:
            return "HOST_ACTION_REQUIRED"
        if has_pi_wait:
            return "WAITING_FOR_PI"
        if has_pending or has_fail_block:
            return "STALLED_BY_FAILURE"
        return "DRAINED"

    def sync_to_state(self, state: dict[str, Any]) -> None:
        """Merge DAG nodes into disjoint RESEARCH_STATE.json task buckets without wiping earlier history (A-P1-2)."""
        known_ids = set(self._order)

        # Preserve prior historical IDs from earlier process invocations not re-added to this scheduler instance
        completed: list[str] = [
            str(tid) for tid in state.get("completed_tasks", []) if str(tid) not in known_ids
        ]
        running: list[str] = []
        pending: list[str] = []
        failed: list[dict[str, Any]] = [
            item
            for item in state.get("failed_tasks", [])
            if isinstance(item, dict) and str(item.get("task_id")) not in known_ids
        ]
        active_dec_ids = {
            str(d.get("decision_id"))
            for d in state.get("pending_pi_decisions", [])
            if isinstance(d, dict) and d.get("status", "PENDING") == "PENDING"
        }
        blocked: list[dict[str, Any]] = [
            item
            for item in state.get("blocked_tasks", [])
            if isinstance(item, dict)
            and str(item.get("task_id")) not in known_ids
            and (
                item.get("reason") != "BLOCKED_ON_PI"
                or str(item.get("decision_id", "")) in active_dec_ids
            )
        ]
        ready_count = 0
        host_count = 0
        ordinary_pending_count = 0

        for tid in self._order:
            n = self.nodes[tid]
            st = n.status
            if st in {
                TaskStatus.SUCCEEDED.value,
                TaskStatus.ABSENT_RECORDED.value,
                TaskStatus.NOT_SELECTED.value,
                TaskStatus.SKIPPED.value,
            }:
                if tid not in completed:
                    completed.append(tid)
            elif st == TaskStatus.RUNNING.value:
                running.append(tid)
            elif st in {
                TaskStatus.PENDING.value,
                TaskStatus.READY.value,
                TaskStatus.AWAITING_HOST.value,
            }:
                if st == TaskStatus.READY.value or self.is_node_runnable_ready(tid, active_dec_ids):
                    ready_count += 1
                elif st == TaskStatus.AWAITING_HOST.value:
                    host_count += 1
                else:
                    ordinary_pending_count += 1
                pending.append(tid)
            elif st == TaskStatus.FAILED.value:
                failed.append(
                    {
                        "task_id": tid,
                        "phase": n.phase,
                        "question_id": n.question_id,
                        "error_message": n.error_message or "Task failed",
                    }
                )
            elif st == TaskStatus.BLOCKED_ON_PI.value:
                blocked.append(
                    {
                        "task_id": tid,
                        "phase": n.phase,
                        "question_id": n.question_id,
                        "reason": "BLOCKED_ON_PI",
                        "decision_id": n.blocking_decision_id,
                    }
                )
            elif st == TaskStatus.BLOCKED_BY_FAILURE.value:
                blocked.append(
                    {
                        "task_id": tid,
                        "phase": n.phase,
                        "question_id": n.question_id,
                        "reason": "BLOCKED_BY_FAILURE",
                        "failed_dep_id": n.failed_dep_id,
                    }
                )

        state["completed_tasks"] = completed
        state["running_tasks"] = running
        state["pending_tasks"] = pending
        state["failed_tasks"] = failed
        state["blocked_tasks"] = blocked
        disc = state.setdefault("execution_disclosure", {})
        disc["dag_synced"] = True
        disc["runnable_ready_tasks"] = ready_count
        disc["awaiting_host_tasks"] = host_count
        disc["ordinary_pending_tasks"] = ordinary_pending_count
        self.save_to_workspace()
