"""Per-question DAG scheduler, PI branch isolation, failure propagation, and budget reserve."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from .ledgers import LedgerStore
from .models import (
    BudgetLimits,
    DAGNode,
    ExecutionMode,
    TaskStatus,
    sha256_text,
)
from .state import atomic_write_json

_TERMINAL_DONE_STATUSES = {
    TaskStatus.SUCCEEDED.value,
    TaskStatus.ABSENT_RECORDED.value,
}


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

        for node in nodes or []:
            self.add_node(node)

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
        self, workspace_root: Path, *, overwrite_existing: bool = True
    ) -> None:
        self._seed_settled_from_ledger(workspace_root)
        dpath = self._dag_file(workspace_root)
        if dpath is None or not dpath.is_file():
            return
        try:
            payload = json.loads(dpath.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            return
        for s_id in payload.get("settled_decisions", []):
            if s_id:
                self.settled_decisions.add(str(s_id))
        for raw_n in payload.get("nodes", []):
            if isinstance(raw_n, dict) and raw_n.get("task_id"):
                tid = str(raw_n["task_id"])
                if not overwrite_existing and tid in self.nodes:
                    continue
                node = DAGNode.from_dict(raw_n)
                if node.status == TaskStatus.RUNNING.value:
                    node.status = TaskStatus.PENDING.value
                self.add_node(node)

    def save_to_workspace(self, workspace_root: Path | None = None) -> None:
        dpath = self._dag_file(workspace_root)
        if dpath is None:
            return
        payload = {
            "settled_decisions": sorted(self.settled_decisions),
            "nodes": [self.nodes[tid].to_dict() for tid in self._order],
        }
        try:
            atomic_write_json(dpath, payload)
        except OSError:
            pass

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
        return node

    def mark_awaiting_host(self, task_id: str, state: dict[str, Any] | None = None) -> DAGNode:
        node = self.get_node(task_id)
        node.status = TaskStatus.AWAITING_HOST.value
        if state is not None:
            self.sync_to_state(state)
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
                if st == TaskStatus.READY.value:
                    ready_count += 1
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
        state.setdefault("execution_disclosure", {})["runnable_ready_tasks"] = ready_count
        self.save_to_workspace()
