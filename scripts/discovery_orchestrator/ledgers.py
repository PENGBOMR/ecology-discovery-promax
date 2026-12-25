"""Append-only, never-rolled-back JSONL epistemic ledgers (D20, INV-01, INV-06..08)."""

from __future__ import annotations

import json
import os
import re
from pathlib import Path
from typing import Any

from .models import (
    DecisionCategory,
    HoldoutStatus,
    HoldoutViolationError,
    PIDecisionRecord,
    utc_now_iso,
)

LEDGER_FILENAMES: dict[str, str] = {
    "looks": "looks.jsonl",
    "tests": "tests.jsonl",
    "evidence": "evidence.jsonl",
    "holdout": "holdout.jsonl",
    "decisions": "decisions.jsonl",
    "queries": "queries.jsonl",
    "provenance": "provenance.jsonl",
    "journal": "journal.jsonl",
}

_TERMINAL_TEST_STATUSES: frozenset[str] = frozenset(
    {
        "COMPLETED",
        "FAILED",
        "TIMEOUT",
        "TIMED_OUT",
        "INCONCLUSIVE",
        "REJECTED_CONFIRMATION",
        "ABANDONED",
    }
)

_PLAN_TEST_STATUSES: frozenset[str] = frozenset(
    {"REGISTERED_PLAN", "PLANNED", "PLANNED_UNEXECUTED"}
)


_SUPPORTED_MULTIPLICITY_RULES: frozenset[str] = frozenset(
    {
        "holm_bonferroni_familywise",
        "bonferroni_familywise",
        "benjamini_hochberg",
        "single_test",
    }
)


def _canonicalize_multiplicity_rule_token(raw_rule: str | None) -> str:
    """Canonicalize multiplicity rule family aliases for Decision F vs caller matching (D37, B-P0-04)."""
    tok = re.sub(r"[^a-z0-9]+", "_", str(raw_rule or "").strip().lower()).strip("_")
    if not tok:
        return ""
    if tok in {"holm", "holm_bonferroni", "holm_bonferroni_familywise", "holm_step_down"}:
        return "holm_bonferroni_familywise"
    if tok in {"bonferroni", "bonferroni_familywise"}:
        return "bonferroni_familywise"
    if tok in {"bh", "benjamini_hochberg", "fdr_bh"}:
        return "benjamini_hochberg"
    if tok in {"none", "single", "single_test", "single_hypothesis_alpha", "unadjusted"}:
        return "single_test"
    return f"UNSUPPORTED:{tok}"

_SPEC_METADATA_KEYS: tuple[str, ...] = (
    "hypothesis",
    "competing_explanations",
    "expected_observations",
    "primary_metric",
    "data_requirements",
    "negative_control",
    "validation_design",
    "resource_cost",
    "stop_condition",
    "parent_test_id",
    "partition",
    "estimand_version",
    "decision_rule",
)


def _split_physical_jsonl_lines(raw_bytes: bytes) -> list[bytes]:
    """Split JSONL strictly on physical LF (b'\\n') so U+2028/U+2029 inside JSON strings stay intact."""
    return re.findall(rb"[^\n]*\n|[^\n]+", raw_bytes)


class LedgerStore:
    """Authoritative append-only JSONL ledger store inside _internal/ledgers/.

    Lock-free readers never mutate or truncate ledger files on disk (B-P0-08).
    Torn-tail quarantine runs only under coordinator-owned append or recovery,
    after re-reading and confirming the invalid final line has no trailing newline
    or remains unchanged.
    """

    def __init__(self, workspace_root: Path) -> None:
        self.workspace_root = Path(workspace_root)
        self.ledgers_dir = self.workspace_root / "_internal" / "ledgers"

    def _ledger_path(self, ledger_name: str) -> Path:
        if ledger_name not in LEDGER_FILENAMES:
            raise ValueError(f"Unknown ledger '{ledger_name}'. Valid: {sorted(LEDGER_FILENAMES)}")
        return self.ledgers_dir / LEDGER_FILENAMES[ledger_name]

    def repair_all_torn_tails(self) -> list[str]:
        """Explicit coordinator-locked recovery of torn final lines across all ledgers (B-P0-08)."""
        repaired: list[str] = []
        for lname in LEDGER_FILENAMES:
            path = self._ledger_path(lname)
            if not path.is_file():
                continue
            before_size = path.stat().st_size
            self.read_all(lname, allow_repair=True)
            if path.stat().st_size != before_size:
                repaired.append(lname)
        return repaired

    def read_all(self, ledger_name: str, *, allow_repair: bool = False) -> list[dict[str, Any]]:
        """Read all valid records; mutate torn final line ONLY when allow_repair=True (B-P0-08)."""
        path = self._ledger_path(ledger_name)
        if not path.is_file():
            return []
        raw_bytes = path.read_bytes()
        if not raw_bytes:
            return []

        raw_lines = _split_physical_jsonl_lines(raw_bytes)
        non_empty_indices = [i for i, b in enumerate(raw_lines) if b.strip()]
        if not non_empty_indices:
            return []

        last_non_empty_idx = non_empty_indices[-1]
        records: list[dict[str, Any]] = []
        valid_prefix_bytes = bytearray()

        for idx, line_bytes in enumerate(raw_lines):
            if not line_bytes.strip():
                valid_prefix_bytes.extend(line_bytes)
                continue
            try:
                decoded = line_bytes.decode("utf-8")
                obj = json.loads(decoded)
                if not isinstance(obj, dict):
                    raise json.JSONDecodeError("Expected JSON object in ledger line", decoded, 0)
                records.append(obj)
                valid_prefix_bytes.extend(line_bytes)
            except (UnicodeDecodeError, json.JSONDecodeError) as exc:
                if idx == last_non_empty_idx and not line_bytes.endswith(b"\n"):
                    # Incomplete final line without trailing newline (crashed or in-flight write):
                    # quarantine ONLY under explicit writer/coordinator allow_repair when tail is unchanged;
                    # NEVER quarantine a newline-terminated corrupt line (B-P0-08)!
                    if allow_repair:
                        if path.read_bytes() == raw_bytes:
                            self._quarantine_torn_tail(path, ledger_name, valid_prefix_bytes, line_bytes)
                            break
                        return self.read_all(ledger_name, allow_repair=True)
                    retry_bytes = path.read_bytes()
                    if retry_bytes != raw_bytes:
                        retry_lines = _split_physical_jsonl_lines(retry_bytes)
                        if idx < len(retry_lines) and retry_lines[idx].endswith(b"\n"):
                            try:
                                retry_obj = json.loads(retry_lines[idx].decode("utf-8"))
                                if isinstance(retry_obj, dict):
                                    records.append(retry_obj)
                            except (UnicodeDecodeError, json.JSONDecodeError):
                                pass
                    break
                raise ValueError(
                    f"Corrupted newline-terminated line {idx + 1} in ledger '{ledger_name}': {exc}"
                ) from exc

        return records

    def _quarantine_torn_tail(
        self,
        path: Path,
        ledger_name: str,
        valid_prefix_bytes: bytearray,
        torn_bytes: bytes,
    ) -> None:
        sidecar = self.ledgers_dir / f"{LEDGER_FILENAMES[ledger_name]}.torn_tail.quarantine"
        with sidecar.open("ab") as qfh:
            qfh.write(torn_bytes if torn_bytes.endswith(b"\n") else (torn_bytes + b"\n"))
            qfh.flush()
            os.fsync(qfh.fileno())
        with path.open("r+b") as rfh:
            rfh.truncate(len(valid_prefix_bytes))
            rfh.flush()
            os.fsync(rfh.fileno())
        if ledger_name != "journal":
            self.append_journal(
                "TORN_LEDGER_TAIL_QUARANTINED",
                {
                    "ledger": ledger_name,
                    "quarantine_file": sidecar.name,
                    "torn_bytes": len(torn_bytes),
                },
            )

    def _append_record(self, ledger_name: str, prefix: str, payload: dict[str, Any]) -> str:
        self.ledgers_dir.mkdir(parents=True, exist_ok=True)
        existing = self.read_all(ledger_name, allow_repair=True)
        seq = len(existing) + 1
        rec_id = payload.get("record_id") or f"{prefix}{seq:04d}"
        entry: dict[str, Any] = {
            "record_id": rec_id,
            "ledger_seq": seq,
            "recorded_utc": utc_now_iso(),
        }
        entry.update(payload)
        entry["record_id"] = rec_id
        encoded = (json.dumps(entry, ensure_ascii=False, sort_keys=False) + "\n").encode("utf-8")
        path = self._ledger_path(ledger_name)

        # Ensure an existing valid final JSON record without trailing newline gets '\n' first (P2-8, B-P0-08)
        needs_leading_newline = False
        if path.is_file():
            st_size = path.stat().st_size
            if st_size > 0:
                with path.open("rb") as rfh:
                    rfh.seek(st_size - 1)
                    needs_leading_newline = rfh.read(1) != b"\n"

        with path.open("ab") as fh:
            if needs_leading_newline:
                fh.write(b"\n")
            fh.write(encoded)
            fh.flush()
            os.fsync(fh.fileno())
        return rec_id

    # --- 1. Looks Ledger (Irreversible observed visibility, B-P0-05) ---

    def append_look(
        self,
        *,
        kind: str,
        partition: str = "discovery",
        variables: list[str] | None = None,
        data_lineage_ids: list[str] | None = None,
        question_ids: list[str] | None = None,
        task_id: str | None = None,
        result_visible: bool = True,
        visibility_status: str | None = None,
        resolves_look_id: str | None = None,
        actor: str = "coordinator",
        summary: str = "",
        state_revision: int = 0,
    ) -> str:
        if str(kind or "").strip().upper() == "LOOK_VISIBILITY_RESOLUTION":
            raise ValueError(
                "LOOK_VISIBILITY_RESOLUTION records can only be written via resolve_pending_look() (B-P0-05)."
            )
        if visibility_status is not None:
            v_status = str(visibility_status).strip().upper()
            if v_status not in {"VISIBLE", "PENDING", "NOT_VISIBLE", "CRASH_NO_VISIBLE_OUTPUT"}:
                raise ValueError(f"Invalid visibility_status '{visibility_status}' (B-P0-05).")
            if v_status == "VISIBLE" and result_visible is False:
                raise ValueError(
                    "Contradictory look visibility: visibility_status='VISIBLE' cannot set result_visible=False (B-P0-05)."
                )
            if v_status in {"NOT_VISIBLE", "CRASH_NO_VISIBLE_OUTPUT"} and result_visible is True:
                raise ValueError(
                    f"Contradictory look visibility: visibility_status='{v_status}' cannot set result_visible=True (B-P0-05)."
                )
        else:
            v_status = "VISIBLE" if result_visible else "NOT_VISIBLE"
        is_vis = bool(result_visible) if v_status == "PENDING" else (v_status == "VISIBLE" or bool(result_visible))
        return self._append_record(
            "looks",
            "L",
            {
                "kind": kind,
                "partition": partition,
                "variables": list(variables or []),
                "data_lineage_ids": list(data_lineage_ids or []),
                "question_ids": list(question_ids or []),
                "task_id": task_id,
                "result_visible": is_vis,
                "outcomes_visible": is_vis,
                "visibility_status": v_status,
                "resolves_look_id": resolves_look_id,
                "actor": actor,
                "summary": summary,
                "state_revision": int(state_revision),
            },
        )

    def resolve_pending_look(
        self,
        look_id: str,
        *,
        result_visible: bool,
        summary: str = "",
        state_revision: int = 0,
    ) -> str:
        """Resolve an existing, unresolved PENDING look; visible looks are irreversible (B-P0-05)."""
        target_id = str(look_id or "").strip()
        if not target_id:
            raise ValueError("look_id must be non-empty.")

        raw = self.read_all("looks", allow_repair=True)
        primary_rec: dict[str, Any] | None = None
        prior_resolutions: list[dict[str, Any]] = []
        for rec in raw:
            if rec.get("kind") == "LOOK_VISIBILITY_RESOLUTION":
                if str(rec.get("resolves_look_id") or "") == target_id:
                    prior_resolutions.append(rec)
            elif str(rec.get("record_id") or "") == target_id:
                primary_rec = rec

        if primary_rec is None:
            raise ValueError(f"Cannot resolve non-existent look_id '{target_id}'.")
        orig_status = str(primary_rec.get("visibility_status") or "").upper()
        if orig_status != "PENDING":
            raise ValueError(
                f"Look '{target_id}' has visibility_status='{orig_status}' (not PENDING) and cannot be retroactively resolved."
            )
        if prior_resolutions:
            prev_vis = bool(prior_resolutions[0].get("result_visible", True))
            if prev_vis == bool(result_visible):
                raise ValueError(f"Look '{target_id}' has already been resolved.")
            raise ValueError(
                f"Look '{target_id}' was already resolved with result_visible={prev_vis}; contradictory resolution rejected."
            )

        return self._append_record(
            "looks",
            "LRES_",
            {
                "kind": "LOOK_VISIBILITY_RESOLUTION",
                "partition": str(primary_rec.get("partition") or "discovery"),
                "resolves_look_id": target_id,
                "result_visible": bool(result_visible),
                "outcomes_visible": bool(result_visible),
                "visibility_status": "VISIBLE" if result_visible else "CRASH_NO_VISIBLE_OUTPUT",
                "summary": summary,
                "state_revision": int(state_revision),
            },
        )

    def get_effective_looks(self) -> list[dict[str, Any]]:
        """Return primary looks with irreversible observed visibility (B-P0-05)."""
        raw = self.read_all("looks")
        resolutions_by_id: dict[str, list[dict[str, Any]]] = {}
        primary: list[dict[str, Any]] = []
        for rec in raw:
            if rec.get("kind") == "LOOK_VISIBILITY_RESOLUTION" and rec.get("resolves_look_id"):
                resolutions_by_id.setdefault(str(rec["resolves_look_id"]), []).append(rec)
            else:
                primary.append(dict(rec))

        def _resolution_is_visible(r: dict[str, Any]) -> tuple[bool, bool]:
            """Return (is_visible, is_contradictory) treating any affirmative visibility marker as irreversible (B-P0-05)."""
            r_st = str(r.get("visibility_status") or "").strip().upper()
            clean_nonvis = (
                r_st in {"NOT_VISIBLE", "CRASH_NO_VISIBLE_OUTPUT"}
                and r.get("result_visible") is False
                and r.get("outcomes_visible") in {False, None}
            )
            has_affirmative = (
                r_st == "VISIBLE"
                or r.get("result_visible") is True
                or r.get("outcomes_visible") is True
            )
            has_negative = (
                r_st in {"NOT_VISIBLE", "CRASH_NO_VISIBLE_OUTPUT"}
                or r.get("result_visible") is False
                or r.get("outcomes_visible") is False
            )
            return (has_affirmative or not clean_nonvis), (has_affirmative and has_negative)

        for item in primary:
            lid = str(item.get("record_id", ""))
            orig_status = str(item.get("visibility_status") or "").upper()
            res_list = resolutions_by_id.get(lid, [])
            if orig_status != "PENDING":
                # Observed visibility on a non-PENDING look is strictly irreversible; any affirmative flag wins (B-P0-05)
                explicit_nonvis = (
                    orig_status in {"NOT_VISIBLE", "CRASH_NO_VISIBLE_OUTPUT"}
                    and item.get("result_visible") is False
                    and item.get("outcomes_visible") in {False, None}
                )
                vis = (
                    (orig_status == "VISIBLE")
                    or (item.get("result_visible") is True)
                    or (item.get("outcomes_visible") is True)
                    or (not explicit_nonvis and bool(item.get("result_visible", True)))
                )
                if any(_resolution_is_visible(r)[0] for r in res_list):
                    vis = True
                item["result_visible"] = vis
                item["outcomes_visible"] = vis
                if vis and orig_status in {"NOT_VISIBLE", "CRASH_NO_VISIBLE_OUTPUT"}:
                    item["visibility_status"] = "VISIBLE"
            elif res_list:
                # For a PENDING look, if ANY resolution observed output, is contradictory, or multiple conflicted -> keep True (B-P0-05)
                if len(res_list) == 1:
                    vis, contrad = _resolution_is_visible(res_list[0])
                    v_st = (
                        "VISIBLE_CONFLICT_CONSERVATIVE"
                        if contrad
                        else str(
                            res_list[0].get("visibility_status")
                            or ("VISIBLE" if vis else "CRASH_NO_VISIBLE_OUTPUT")
                        )
                    )
                else:
                    vis = True
                    v_st = "VISIBLE_CONFLICT_CONSERVATIVE"
                item["result_visible"] = vis
                item["outcomes_visible"] = vis
                item["visibility_status"] = v_st
            else:
                # Unresolved PENDING look counts conservatively as visible
                item["result_visible"] = True
                item["outcomes_visible"] = True
        return primary

    def any_visible_look(
        self,
        data_lineage_ids: list[str] | set[str],
        key_variables: list[str] | set[str],
        *,
        before_revision: int | None = None,
        before_ledger_seq: int | None = None,
        partition: str | None = None,
    ) -> bool:
        """Check whether visible outcome looks already touched the given lineage and variables.

        Missing lineage or variable lists on a visible look are treated conservatively
        as overlapping (B-P0-05).
        """
        lin_set = {str(x).strip().lower() for x in data_lineage_ids if str(x).strip()}
        var_set = {str(v).strip().lower() for v in key_variables if str(v).strip()}
        wildcards = {"*", "all"}
        for rec in self.get_effective_looks():
            if not rec.get("result_visible", True):
                continue
            if before_ledger_seq is not None and int(rec.get("ledger_seq", 0)) >= before_ledger_seq:
                continue
            if (
                before_ledger_seq is None
                and before_revision is not None
                and int(rec.get("state_revision", 0)) >= before_revision
            ):
                continue
            if partition is not None and rec.get("partition") not in {partition, "all", "*"}:
                continue
            rec_lin = {str(x).strip().lower() for x in (rec.get("data_lineage_ids") or []) if str(x).strip()}
            rec_vars = {str(v).strip().lower() for v in (rec.get("variables") or []) if str(v).strip()}
            lin_hit = (
                (not lin_set)
                or (not rec_lin)
                or bool(wildcards & (lin_set | rec_lin))
                or bool(lin_set & rec_lin)
            )
            var_hit = (
                (not var_set)
                or (not rec_vars)
                or bool(wildcards & (var_set | rec_vars))
                or bool(var_set & rec_vars)
            )
            if lin_hit and var_hit:
                return True
        return False

    # --- 2. Pilot & Confirmatory Tests Ledger ---

    def append_test(
        self,
        *,
        test_id: str,
        question_id: str,
        partition: str = "discovery",
        status: str = "PLANNED",
        outcome_label: str = "PENDING",
        parent_test_id: str | None = None,
        estimand_version: int = 1,
        script_sha256: str | None = None,
        plan_revision: int = 0,
        run_revision: int = 0,
        decision_result: str | None = None,
        error_source_check: str | None = None,
        metrics: dict[str, Any] | None = None,
        summary: str = "",
        spec_snapshot: dict[str, Any] | None = None,
        confirmation_check: dict[str, Any] | None = None,
        project_id: str | None = None,
    ) -> str:
        payload: dict[str, Any] = {
            "test_id": test_id,
            "question_id": question_id,
            "partition": partition,
            "status": status,
            "outcome_label": outcome_label,
            "parent_test_id": parent_test_id,
            "estimand_version": int(estimand_version),
            "script_sha256": script_sha256,
            "plan_revision": int(plan_revision),
            "run_revision": int(run_revision),
            "decision_result": decision_result,
            "metrics": dict(metrics or {}),
            "summary": summary,
        }
        if error_source_check is not None and str(error_source_check).strip():
            payload["error_source_check"] = str(error_source_check).strip()
        if project_id is not None and str(project_id).strip():
            payload["project_id"] = str(project_id).strip()
        if isinstance(spec_snapshot, dict) and spec_snapshot:
            payload["spec_snapshot"] = dict(spec_snapshot)
            for sk in _SPEC_METADATA_KEYS:
                if sk in spec_snapshot and sk not in payload:
                    payload[sk] = spec_snapshot[sk]
        if isinstance(confirmation_check, dict) and confirmation_check:
            payload["confirmation_check"] = dict(confirmation_check)
        return self._append_record("tests", "TST_", payload)

    def get_latest_pilot_experiments(self) -> list[dict[str, Any]]:
        """Collapse append-only test events into latest per-test_id snapshots for state summary."""
        by_id: dict[str, dict[str, Any]] = {}
        order: list[str] = []
        for rec in self.read_all("tests"):
            tid = str(rec["test_id"])
            if tid not in by_id:
                order.append(tid)
            merged = dict(by_id.get(tid, {}))
            merged.update(rec)
            by_id[tid] = merged
        return [by_id[tid] for tid in order]

    def get_family_tests(
        self,
        question_id: str,
        *,
        project_id: str | None = None,
    ) -> list[dict[str, Any]]:
        """Return project-scoped terminal or interrupted executions bound strictly to their registered plan snapshot (R5-1, B-P1-16)."""
        pid = str(project_id or "").strip()
        raw_tests = self.read_all("tests")
        has_other_projects = bool(pid) and any(
            str(r.get("project_id") or "").strip() not in {"", pid}
            for r in raw_tests
        )
        all_q_events = [
            r
            for r in raw_tests
            if r.get("question_id") == question_id
            and (
                not pid
                or str(r.get("project_id") or "").strip() == pid
                or (not str(r.get("project_id") or "").strip() and not has_other_projects)
            )
        ]
        latest_plan_by_tid: dict[str, tuple[dict[str, Any], str, str]] = {}
        open_plan_by_tid: dict[str, dict[str, Any]] = {}
        active_attempt_by_tid: dict[str, dict[str, Any]] = {}
        active_exec_binding_by_tid: dict[str, tuple[str, dict[str, Any], str, str]] = {}
        ordered_runs: list[dict[str, Any]] = []

        for rec in all_q_events:
            tid = str(rec.get("test_id", ""))
            if not tid:
                continue
            st = str(rec.get("status", "")).upper()
            snap = rec.get("spec_snapshot") if isinstance(rec.get("spec_snapshot"), dict) else {}

            if st in _PLAN_TEST_STATUSES:
                # B-P1-16: Each new plan snapshot starts fresh (never inherits omitted commitments from an older plan!)
                fresh_plan: dict[str, Any] = {}
                for sk in _SPEC_METADATA_KEYS:
                    if sk in snap and snap[sk] not in (None, ""):
                        fresh_plan[sk] = snap[sk]
                    elif sk in rec and rec[sk] not in (None, ""):
                        fresh_plan[sk] = rec[sk]
                plan_rid = str(rec.get("record_id") or "")
                plan_sha = str(rec.get("script_sha256") or "")
                latest_plan_by_tid[tid] = (fresh_plan, plan_rid, plan_sha)
                enriched_plan = dict(fresh_plan)
                enriched_plan.update(rec)
                if plan_rid:
                    enriched_plan["bound_plan_record_id"] = plan_rid
                enriched_plan["execution_record_id"] = str(rec.get("execution_id") or plan_rid)
                open_plan_by_tid[tid] = enriched_plan
                continue

            # Resolve immutable bound plan snapshot captured when execution started (never a later plan registered mid-run; B-P1-16)!
            active_bind = active_exec_binding_by_tid.get(tid)
            rec_sha = str(rec.get("script_sha256") or "")
            rec_plan_rid = str(rec.get("bound_plan_record_id") or rec.get("plan_record_id") or "")
            use_active_bind = False
            if active_bind is not None:
                _act_eid, _act_pspec, act_prid, act_psha = active_bind
                if rec_plan_rid:
                    use_active_bind = rec_plan_rid == act_prid
                elif rec_sha and act_psha:
                    use_active_bind = rec_sha == act_psha
                else:
                    use_active_bind = True

            if use_active_bind and active_bind is not None:
                bound_eid, bound_pspec, bound_prid, _bound_psha = active_bind
            elif tid in latest_plan_by_tid:
                bound_pspec, bound_prid, bound_psha = latest_plan_by_tid[tid]
                if rec_sha and bound_psha and rec_sha != bound_psha:
                    bound_pspec, bound_prid = {}, ""
                bound_eid = str(rec.get("execution_id") or rec.get("record_id") or "")
            else:
                bound_pspec, bound_prid = {}, ""
                bound_eid = str(rec.get("execution_id") or rec.get("record_id") or "")

            enriched = dict(bound_pspec)
            for sk in _SPEC_METADATA_KEYS:
                if sk in snap and snap[sk] not in (None, ""):
                    enriched[sk] = snap[sk]
            enriched.update(rec)
            if bound_prid:
                enriched["bound_plan_record_id"] = bound_prid

            if st in _TERMINAL_TEST_STATUSES:
                if use_active_bind:
                    active_exec_binding_by_tid.pop(tid, None)
                    active_attempt_by_tid.pop(tid, None)
                if bound_prid and (open_plan_by_tid.get(tid) or {}).get("record_id") == bound_prid:
                    open_plan_by_tid.pop(tid, None)
                elif not bound_prid:
                    open_plan_by_tid.pop(tid, None)
                enriched["execution_record_id"] = bound_eid
                ordered_runs.append(enriched)
            else:
                if bound_prid and (open_plan_by_tid.get(tid) or {}).get("record_id") == bound_prid:
                    open_plan_by_tid.pop(tid, None)
                elif not bound_prid:
                    open_plan_by_tid.pop(tid, None)
                if tid in active_attempt_by_tid:
                    ordered_runs.append(active_attempt_by_tid.pop(tid))
                    active_exec_binding_by_tid.pop(tid, None)
                exec_id = str(rec.get("execution_id") or rec.get("record_id") or "")
                active_exec_binding_by_tid[tid] = (exec_id, dict(bound_pspec), bound_prid, rec_sha or str((latest_plan_by_tid.get(tid) or ({}, "", ""))[2]))
                enriched["execution_record_id"] = exec_id
                active_attempt_by_tid[tid] = enriched

        for rem_attempt in active_attempt_by_tid.values():
            ordered_runs.append(rem_attempt)
        for rem_plan in open_plan_by_tid.values():
            ordered_runs.append(rem_plan)
        return ordered_runs

    # --- 3. Evidence & Verified Confirmation Provenance (B-P0-06, R4-P1-2) ---

    def append_evidence(
        self,
        *,
        claim_id: str,
        statement: str,
        data_status: str,
        evidence_source: str,
        test_status: str,
        question_id: str | None = None,
        estimand_version: int = 1,
        reproduction_scope: str = "none",
        independent_unit_and_n: str = "",
        shared_upstream_inputs: str = "None",
        confirmation_record: dict[str, Any] | None = None,
        basis_and_location: str = "",
        what_changes_this_status: str = "",
        state_revision: int = 0,
        project_id: str | None = None,
    ) -> str:
        payload: dict[str, Any] = {
            "claim_id": claim_id,
            "question_id": question_id,
            "estimand_version": int(estimand_version),
            "statement": statement,
            "data_status": data_status,
            "evidence_source": evidence_source,
            "test_status": test_status,
            "reproduction_scope": reproduction_scope,
            "independent_unit_and_n": independent_unit_and_n,
            "shared_upstream_inputs": shared_upstream_inputs,
            "confirmation_record": confirmation_record,
            "basis_and_location": basis_and_location,
            "what_changes_this_status": what_changes_this_status,
            "state_revision": int(state_revision),
        }
        if project_id is not None and str(project_id).strip():
            payload["project_id"] = str(project_id).strip()
        return self._append_record("evidence", "EV", payload)

    def _active_workspace_project_id(self) -> str:
        for rel_st in ("00_PROJECT/RESEARCH_STATE.json", "RESEARCH_STATE.json"):
            st_p = self.workspace_root / rel_st
            if st_p.is_file():
                try:
                    st_o = json.loads(st_p.read_text(encoding="utf-8"))
                    if isinstance(st_o, dict) and st_o.get("project_id"):
                        return str(st_o["project_id"]).strip()
                except (OSError, json.JSONDecodeError):
                    pass
        return ""

    def get_verified_confirmations(self, *, project_id: str | None = None) -> list[dict[str, Any]]:
        """Revalidate every CONFIRMED_WITHIN_SCOPE evidence entry against authoritative ledgers (B-P0-06, INV-07)."""
        evidence = self.read_all("evidence")
        if not evidence:
            return []
        active_pid = str(project_id or "").strip() or self._active_workspace_project_id()
        tests_all = self.read_all("tests")
        holdout = self.derive_holdout_state()
        decisions = self.read_all("decisions")
        eff_looks = self.get_effective_looks()

        approved_dec_f_by_id: dict[str, dict[str, Any]] = {}
        for d in decisions:
            if (
                str(d.get("category") or "") != DecisionCategory.DECISION_F.value
                or str(d.get("status") or "").upper() != "SETTLED"
                or not d.get("decision_id")
            ):
                continue
            disp_u = str(d.get("disposition") or "").strip().upper()
            is_affirmatively_approved = (
                d.get("approved") is True
                or (d.get("approved") is None and disp_u in {"APPROVED", "APPROVE", "GRANTED"})
            ) and disp_u not in {"REJECTED", "REFUSED", "DEFERRED", "UNCLEAR"}
            if not is_affirmatively_approved:
                continue
            d_pid = str(d.get("project_id") or "").strip()
            if active_pid and d_pid and d_pid != active_pid:
                continue
            if active_pid and not d_pid:
                continue
            approved_dec_f_by_id[str(d["decision_id"])] = d

        plans_by_tid: dict[str, list[dict[str, Any]]] = {}
        completed_by_tid: dict[str, list[dict[str, Any]]] = {}
        non_plan_exec_seqs_by_tid: dict[str, list[int]] = {}
        for tr in tests_all:
            tid_s = str(tr.get("test_id") or "").strip()
            if not tid_s:
                continue
            st_u = str(tr.get("status") or "").upper()
            if st_u in _PLAN_TEST_STATUSES:
                plans_by_tid.setdefault(tid_s, []).append(tr)
            else:
                non_plan_exec_seqs_by_tid.setdefault(tid_s, []).append(int(tr.get("ledger_seq") or 0))
                if st_u == "COMPLETED":
                    completed_by_tid.setdefault(tid_s, []).append(tr)

        verified: list[dict[str, Any]] = []
        for ev in evidence:
            ev_pid = str(ev.get("project_id") or "").strip()
            if project_id and ev_pid and ev_pid != str(project_id).strip():
                continue
            crec = ev.get("confirmation_record")
            if not isinstance(crec, dict):
                continue
            if crec.get("permitted") is not True or crec.get("label") != "CONFIRMED_WITHIN_SCOPE":
                continue
            if crec.get("failed_checks"):
                continue
            part = str(crec.get("partition") or crec.get("validation_partition") or "").strip().lower()
            if part not in {"holdout", "independent"}:
                continue
            qid = str(crec.get("question_id") or "").strip()
            outer_qid = str(ev.get("question_id") or "").strip()
            if not qid or (outer_qid and outer_qid != qid):
                continue
            tid = str(crec.get("test_id") or "").strip()
            if not tid:
                continue
            try:
                est_ver = int(crec.get("estimand_version") or 0)
            except (TypeError, ValueError):
                continue
            if est_ver < 1:
                continue
            if ev.get("estimand_version") is not None and int(ev.get("estimand_version") or 0) != est_ver:
                continue

            matching_runs: list[dict[str, Any]] = []
            for r in completed_by_tid.get(tid, []):
                if (
                    str(r.get("question_id") or "").strip() != qid
                    or str(r.get("partition") or "").strip().lower() != part
                    or int(r.get("estimand_version") or 0) != est_ver
                    or str(r.get("outcome_label") or "") != "CONFIRMED_WITHIN_SCOPE"
                    or int(r.get("plan_revision") or 0) >= int(r.get("run_revision") or 0)
                ):
                    continue
                r_pid = str(r.get("project_id") or "").strip()
                if ev_pid and r_pid and ev_pid != r_pid:
                    continue
                if project_id and r_pid and r_pid != str(project_id).strip():
                    continue
                # B-P0-06: Require affirmative SUPPORTS, affirmative error_source_check == PASS, verified confirmation_check, & positive data!
                if str(r.get("decision_result") or "").strip().upper() != "SUPPORTS":
                    continue
                r_cc = r.get("confirmation_check")
                if not isinstance(r_cc, dict):
                    continue
                err_src_val = str(r.get("error_source_check") or r_cc.get("error_source_check") or "").strip().upper()
                if err_src_val != "PASS":
                    continue
                if (
                    r_cc.get("permitted") is not True
                    or r_cc.get("label") != "CONFIRMED_WITHIN_SCOPE"
                    or bool(r_cc.get("failed_checks"))
                ):
                    continue
                if r_cc.get("question_id") is not None and str(r_cc.get("question_id")).strip() != qid:
                    continue
                if r_cc.get("test_id") is not None and str(r_cc.get("test_id")).strip() != tid:
                    continue
                if r_cc.get("partition") is not None and str(r_cc.get("partition")).strip().lower() != part:
                    continue
                if r_cc.get("estimand_version") is not None and int(r_cc.get("estimand_version") or 0) != est_ver:
                    continue
                if r_cc.get("script_sha256") is not None and str(r_cc.get("script_sha256")).strip() != str(r.get("script_sha256") or "").strip():
                    continue
                has_cc_binding = bool(
                    r_cc.get("checks_passed")
                    or (
                        r_cc.get("script_sha256")
                        and isinstance(r_cc.get("plan_revision"), int)
                        and isinstance(r_cc.get("run_revision"), int)
                        and int(r_cc["plan_revision"]) < int(r_cc["run_revision"])
                    )
                )
                if not has_cc_binding:
                    continue
                r_metrics = r.get("metrics") if isinstance(r.get("metrics"), dict) else {}
                eval_units = r_metrics.get("n_units") if r_metrics.get("n_units") is not None else r_cc.get("n_units")
                eval_rows = r_metrics.get("data_rows_evaluated")
                has_pos_data = (
                    (isinstance(eval_units, int) and not isinstance(eval_units, bool) and eval_units >= 1)
                    or (isinstance(eval_rows, int) and not isinstance(eval_rows, bool) and eval_rows >= 1)
                )
                if not has_pos_data:
                    continue
                if part == "independent":
                    ext_fp_file = self.workspace_root / "_internal" / "external_dataset_fingerprints.json"
                    raw_fp_str = str(
                        r_metrics.get("data_fingerprint")
                        or r_metrics.get("content_fingerprint")
                        or r_metrics.get("independent_data_sha256")
                        or r_cc.get("data_fingerprint")
                        or ""
                    ).strip()
                    has_verified_ind_fp = False
                    if ext_fp_file.is_file():
                        try:
                            ext_obj = json.loads(ext_fp_file.read_text(encoding="utf-8"))
                            ext_blob = json.dumps(ext_obj, sort_keys=True)
                            if raw_fp_str and len(raw_fp_str) >= 16 and raw_fp_str in ext_blob:
                                has_verified_ind_fp = True
                            elif isinstance(ext_obj, (dict, list)) and bool(ext_obj) and tid in ext_blob:
                                has_verified_ind_fp = True
                        except (OSError, json.JSONDecodeError):
                            has_verified_ind_fp = False
                    if not has_verified_ind_fp and re.fullmatch(r"[0-9a-fA-F]{64}", raw_fp_str):
                        has_verified_ind_fp = any(
                            str(lk.get("partition") or "").strip().lower() == "independent"
                            and (str(lk.get("task_id") or lk.get("test_id") or "").strip() == tid or qid in (lk.get("question_ids") or []))
                            for lk in eff_looks
                        )
                    if not has_verified_ind_fp:
                        continue
                matching_runs.append(r)
            if not matching_runs:
                continue
            term_run = matching_runs[-1]
            run_seq = int(term_run.get("ledger_seq") or 0)
            exec_seqs = [sq for sq in non_plan_exec_seqs_by_tid.get(tid, []) if 0 < sq <= run_seq]
            first_exec_seq = min(exec_seqs) if exec_seqs else run_seq
            run_sha = str(term_run.get("script_sha256") or "").strip()
            if not run_sha:
                continue

            # Chronological pre-registration: plan must precede execution start in tests.jsonl with matching script_sha256 (B-P0-06)
            matching_plans = [
                p
                for p in plans_by_tid.get(tid, [])
                if str(p.get("question_id") or "").strip() == qid
                and str(p.get("partition") or "").strip().lower() == part
                and int(p.get("estimand_version") or 0) == est_ver
                and int(p.get("ledger_seq") or 0) < first_exec_seq
                and str(p.get("script_sha256") or "").strip() == run_sha
            ]
            if not matching_plans:
                continue
            if crec.get("script_sha256") and str(crec["script_sha256"]).strip() != run_sha:
                continue

            # B-P0-06: Decision F verification is unconditionally mandatory for BOTH holdout AND independent confirmations!
            if not approved_dec_f_by_id:
                continue
            crec_did = str(
                crec.get("decision_id")
                or (term_run.get("confirmation_check") or {}).get("decision_id")
                or (holdout.get("decision_id") if part == "holdout" else "")
                or ""
            ).strip()
            cand_decs = (
                [approved_dec_f_by_id[crec_did]]
                if (crec_did and crec_did in approved_dec_f_by_id)
                else ([] if crec_did else list(approved_dec_f_by_id.values()))
            )
            valid_dec_f = False
            for dec_obj in cand_decs:
                dec_grants = {str(g).strip().upper() for g in (dec_obj.get("authorizes") or []) if str(g).strip()}
                if part == "holdout" and not (dec_obj.get("unlock_holdout") is True or "HOLDOUT_OPEN" in dec_grants):
                    continue
                dec_scope = {
                    str(x).strip()
                    for x in list(dec_obj.get("scope_ids") or []) + list(dec_obj.get("question_ids") or [])
                    if str(x).strip() and str(x).strip() != "*"
                }
                if not dec_scope or qid not in dec_scope:
                    continue
                valid_dec_f = True
                break
            if not valid_dec_f:
                continue

            active_hold_fam: set[str] = set()
            if part == "holdout":
                if holdout["status"] not in {HoldoutStatus.OPENED.value, HoldoutStatus.SPENT.value}:
                    continue
                if int(holdout.get("openings_count") or 0) != 1:
                    continue
                reg_fams = holdout.get("registered_families") or []
                active_hold_fam = set(reg_fams[-1]) if reg_fams else set()
                if qid not in active_hold_fam:
                    continue
                locked_q_sha = (holdout.get("scripts_by_question") or {}).get(qid)
                if not locked_q_sha or str(locked_q_sha) != run_sha:
                    continue

            # Reject if a contaminating prior visible look on the confirmatory partition preceded this execution (B-P0-06)
            plan_rev = int(matching_plans[-1].get("plan_revision") or 0)
            run_rev = int(term_run.get("run_revision") or 0)
            term_cc = term_run.get("confirmation_check") if isinstance(term_run.get("confirmation_check"), dict) else {}
            raw_bseq = term_cc.get("before_look_seq") if term_cc.get("before_look_seq") is not None else crec.get("before_look_seq")
            cand_bseq = int(raw_bseq) if (raw_bseq is not None and not isinstance(raw_bseq, bool)) else None
            # B-P0-06: Only trust before_look_seq if looks.jsonl actually records tid's own look at that exact ledger_seq!
            verified_own_look_seq: int | None = None
            if cand_bseq is not None:
                for lk_probe in eff_looks:
                    if (
                        int(lk_probe.get("ledger_seq") or 0) == cand_bseq
                        and str(lk_probe.get("partition") or "").strip().lower() == part
                        and str(lk_probe.get("task_id") or lk_probe.get("test_id") or "").strip() == tid
                    ):
                        verified_own_look_seq = cand_bseq
                        break
            own_look_exempted = False
            contaminated_by_look = False
            for lk in eff_looks:
                if not lk.get("result_visible", True):
                    continue
                lk_part = str(lk.get("partition") or "").strip().lower()
                if lk_part not in {part, "all", "*"}:
                    continue
                lk_seq = int(lk.get("ledger_seq") or 0)
                if verified_own_look_seq is not None:
                    if lk_seq >= verified_own_look_seq:
                        continue
                else:
                    lk_tid = str(lk.get("task_id") or lk.get("test_id") or "").strip()
                    lk_rev = int(lk.get("state_revision") or 0)
                    if run_rev > 0 and lk_rev > run_rev:
                        continue
                    # Exempt ONLY the current execution's own single look strictly after plan_rev at run_rev!
                    if (
                        lk_tid == tid
                        and not own_look_exempted
                        and run_rev > plan_rev
                        and lk_rev == run_rev
                    ):
                        own_look_exempted = True
                        continue
                lk_qids = {str(x).strip() for x in (lk.get("question_ids") or []) if str(x).strip()}
                if (
                    part == "holdout"
                    and lk_qids
                    and qid not in lk_qids
                    and lk_qids.issubset(active_hold_fam)
                ):
                    continue
                contaminated_by_look = True
                break
            if contaminated_by_look:
                continue

            verified.append(
                {
                    "claim_id": str(ev.get("claim_id") or ""),
                    "record_id": str(ev.get("record_id") or ""),
                    "question_id": qid,
                    "test_id": tid,
                    "partition": part,
                    "estimand_version": est_ver,
                }
            )
        return verified

    # --- 4. Holdout Lifecycle Ledger (Strict Transition Table INV-06 & B-P0-04) ---

    def derive_holdout_state(self) -> dict[str, Any]:
        events = self.read_all("holdout")
        if not events:
            return {
                "status": HoldoutStatus.NONE.value,
                "unit_column": None,
                "discovery_manifest_sha256": None,
                "holdout_units_sha256": None,
                "openings_count": 0,
                "registered_families": [],
                "multiplicity_rule": None,
                "decision_id": None,
                "latest_script_sha256": None,
                "scripts_by_question": {},
                "per_question_scripts": {},
                "visible_results_by_question": {},
                "distinct_visible_results": 0,
            }
        status = HoldoutStatus.NONE.value
        unit_col: str | None = None
        disc_sha: str | None = None
        hold_sha: str | None = None
        openings = 0
        families: list[list[str]] = []
        mult_rule: str | None = None
        dec_id: str | None = None
        latest_script: str | None = None
        scripts_by_q: dict[str, str] = {}
        visible_by_q: dict[str, int] = {}
        visible_results = 0
        for ev in events:
            if ev.get("status"):
                status = str(ev["status"])
            if ev.get("unit_column"):
                unit_col = str(ev["unit_column"])
            if ev.get("discovery_manifest_sha256"):
                disc_sha = str(ev["discovery_manifest_sha256"])
            if ev.get("holdout_units_sha256"):
                hold_sha = str(ev["holdout_units_sha256"])
            if ev.get("decision_id"):
                dec_id = str(ev["decision_id"])
            if ev.get("multiplicity_rule"):
                mult_rule = str(ev["multiplicity_rule"])
            qids = [str(q) for q in ev.get("question_ids", []) if q]
            if ev.get("action") == "OPEN_HOLDOUT":
                openings += 1
                if qids:
                    families.append(qids)
                if not mult_rule:
                    mult_rule = "holm_step_down"
            # NEW-R5-B1-P0-02: Only bind locked scripts from OPEN_HOLDOUT or post-opening events (never pre-opening NOTE/LOCKED events!)
            if openings >= 1 and status in {HoldoutStatus.OPENED.value, HoldoutStatus.SPENT.value}:
                if isinstance(ev.get("scripts_by_question"), dict):
                    for qk, sv in ev["scripts_by_question"].items():
                        if qk and sv:
                            # Lock scripts_by_question immutably on first authorized opening (B-P0-04)
                            scripts_by_q.setdefault(str(qk), str(sv))
                if ev.get("script_sha256"):
                    latest_script = str(ev["script_sha256"])
                    if len(qids) == 1:
                        scripts_by_q.setdefault(qids[0], latest_script)
            vis_inc = int(ev.get("distinct_visible_results", 0))
            visible_results += vis_inc
            if vis_inc > 0:
                for q in qids:
                    visible_by_q[q] = visible_by_q.get(q, 0) + vis_inc
        dec_f_verified = False
        if status in {HoldoutStatus.OPENED.value, HoldoutStatus.SPENT.value} and dec_id:
            dec_path = self._ledger_path("decisions")
            if dec_path.is_file():
                active_fam = set(families[-1]) if families else set()
                for d in self.read_all("decisions"):
                    grants = {str(g).strip().upper() for g in (d.get("authorizes") or []) if str(g).strip()}
                    unlock_ok = d.get("unlock_holdout") is True or "HOLDOUT_OPEN" in grants
                    approved_ok = d.get("approved") is True or (
                        d.get("approved") is None
                        and str(d.get("disposition") or "").upper() == "APPROVED"
                    )
                    if (
                        str(d.get("decision_id") or "") == dec_id
                        and str(d.get("category") or "") == DecisionCategory.DECISION_F.value
                        and str(d.get("status") or "").upper() == "SETTLED"
                        and approved_ok
                        and unlock_ok
                        and str(d.get("disposition") or "APPROVED").upper() not in {"REJECTED", "DEFERRED", "UNCLEAR"}
                    ):
                        scope_set = {
                            str(x).strip()
                            for x in list(d.get("question_ids") or []) + list(d.get("scope_ids") or [])
                            if str(x).strip() and str(x).strip() != "*"
                        }
                        if active_fam and scope_set and active_fam.issubset(scope_set):
                            dec_f_verified = True
                            if not mult_rule and d.get("multiplicity_rule"):
                                mult_rule = str(d["multiplicity_rule"])
                            break

        return {
            "status": status,
            "unit_column": unit_col,
            "discovery_manifest_sha256": disc_sha,
            "holdout_units_sha256": hold_sha,
            "openings_count": openings,
            "registered_families": families,
            "multiplicity_rule": mult_rule,
            "decision_id": dec_id,
            "decision_f_approved": dec_f_verified,
            "latest_script_sha256": latest_script,
            "scripts_by_question": scripts_by_q,
            "per_question_scripts": dict(scripts_by_q),
            "visible_results_by_question": visible_by_q,
            "distinct_visible_results": visible_results,
        }

    def _verify_decision_f_for_holdout_open(
        self,
        decision_id: str | None,
        family_qids: list[str],
        *,
        supplied_scripts: dict[str, str] | None = None,
        current_holdout: dict[str, Any] | None = None,
    ) -> tuple[str, str | None]:
        clean_did = str(decision_id or "").strip()
        if not clean_did:
            raise HoldoutViolationError(
                "D37/B-P0-04 violation: OPEN_HOLDOUT requires a non-empty approved Decision F decision_id."
            )
        dec_path = self._ledger_path("decisions")
        if not dec_path.is_file():
            raise HoldoutViolationError(
                "D37/B-P0-04 violation: decisions.jsonl is missing; OPEN_HOLDOUT requires a settled Decision F record."
            )
        decisions = self.read_all("decisions")
        if not decisions:
            raise HoldoutViolationError(
                "D37/B-P0-04 violation: decisions.jsonl is empty; OPEN_HOLDOUT requires a settled Decision F record."
            )
        matched: list[dict[str, Any]] = []
        for d in decisions:
            if str(d.get("decision_id") or "") != clean_did:
                continue
            if str(d.get("category") or "") != DecisionCategory.DECISION_F.value:
                continue
            if str(d.get("status") or "").upper() != "SETTLED":
                continue
            matched.append(d)
        if not matched:
            raise HoldoutViolationError(
                f"D37/B-P0-04 violation: decision_id '{clean_did}' is not a settled Decision F record in decisions.jsonl."
            )
        dec_rec = matched[-1]
        active_pid = self._active_workspace_project_id()
        dec_pid = str(dec_rec.get("project_id") or "").strip()
        if active_pid and dec_pid != active_pid:
            raise HoldoutViolationError(
                f"D37/B-P0-04 violation: Decision F '{clean_did}' project_id '{dec_pid}' mismatches active project '{active_pid}'."
            )
        if not active_pid and dec_pid and any(
            str(d.get("project_id") or "").strip() not in {"", dec_pid}
            for d in decisions
        ):
            raise HoldoutViolationError(
                f"D37/B-P0-04 violation: cross-project Decision F '{clean_did}' cannot authorize current holdout opening."
            )
        grants = {str(g).strip().upper() for g in (dec_rec.get("authorizes") or []) if str(g).strip()}
        unlock_ok = dec_rec.get("unlock_holdout") is True or "HOLDOUT_OPEN" in grants
        disp_u = str(dec_rec.get("disposition") or "").strip().upper()
        approved_ok = dec_rec.get("approved") is True or (
            dec_rec.get("approved") is None
            and disp_u == "APPROVED"
        )
        if (
            not approved_ok
            or not unlock_ok
            or disp_u in {"REJECTED", "REFUSED", "DEFERRED", "UNCLEAR"}
        ):
            raise HoldoutViolationError(
                f"D37/B-P0-04 violation: decision_id '{clean_did}' is not an approved, holdout-unlocking Decision F record."
            )
        allowed_scope = {
            str(x).strip()
            for x in list(dec_rec.get("scope_ids") or []) + list(dec_rec.get("question_ids") or [])
            if str(x).strip() and str(x).strip() != "*"
        }
        if not allowed_scope:
            raise HoldoutViolationError(
                f"D37/B-P0-04 violation: Decision F '{clean_did}' has empty or wildcard scope and cannot authorize holdout opening."
            )
        if not set(family_qids).issubset(allowed_scope):
            raise HoldoutViolationError(
                f"D37/B-P0-04 violation: holdout family {family_qids} exceeds Decision F scope {sorted(allowed_scope)}."
            )
        dec_scripts = (
            dec_rec.get("registered_holdout_scripts")
            or dec_rec.get("scripts_by_question")
            or dec_rec.get("per_question_scripts")
        )
        if isinstance(dec_scripts, dict) and dec_scripts:
            if supplied_scripts is not None:
                for q_chk in family_qids:
                    exp_s = str(dec_scripts.get(q_chk) or "").strip()
                    got_s = str(supplied_scripts.get(q_chk) or "").strip()
                    if not exp_s or exp_s != got_s:
                        raise HoldoutViolationError(
                            f"D37/B-P0-04 violation: supplied holdout script for '{q_chk}' mismatches Decision F registered script."
                        )
        else:
            # B-P0-04: Require either explicit registered_holdout_scripts on Decision F OR matching pre-registered holdout plans in tests.jsonl!
            hold_plans_by_q: dict[str, set[str]] = {}
            for tr in self.read_all("tests"):
                if (
                    str(tr.get("status") or "").upper() in _PLAN_TEST_STATUSES
                    and str(tr.get("partition") or "").strip().lower() == "holdout"
                    and tr.get("question_id")
                    and tr.get("script_sha256")
                ):
                    tr_pid = str(tr.get("project_id") or "").strip()
                    if active_pid and tr_pid and tr_pid != active_pid:
                        continue
                    hold_plans_by_q.setdefault(str(tr["question_id"]).strip(), set()).add(
                        str(tr["script_sha256"]).strip()
                    )
            for q_chk in family_qids:
                got_s = str((supplied_scripts or {}).get(q_chk) or "").strip()
                if not got_s or got_s not in hold_plans_by_q.get(q_chk, set()):
                    raise HoldoutViolationError(
                        f"D37/B-P0-04 violation: Decision F '{clean_did}' lacks registered script commitment for '{q_chk}'."
                    )
        if current_holdout:
            for sha_k in ("discovery_manifest_sha256", "holdout_units_sha256"):
                if dec_rec.get(sha_k) and current_holdout.get(sha_k) and str(dec_rec[sha_k]) != str(current_holdout[sha_k]):
                    raise HoldoutViolationError(
                        f"D37/B-P0-04 violation: Decision F '{sha_k}' mismatches sealed holdout ledger."
                    )
        dec_mult = str(dec_rec.get("multiplicity_rule") or "").strip() or None
        return clean_did, dec_mult

    def append_holdout_event(
        self,
        *,
        action: str,
        status: str,
        unit_column: str | None = None,
        discovery_manifest_sha256: str | None = None,
        holdout_units_sha256: str | None = None,
        question_ids: list[str] | None = None,
        script_sha256: str | None = None,
        scripts_by_question: dict[str, str] | None = None,
        decision_id: str | None = None,
        multiplicity_rule: str | None = None,
        distinct_visible_results: int = 0,
        data_version_id: str | None = None,
        note: str = "",
        state_revision: int = 0,
    ) -> dict[str, Any]:
        valid_statuses = {h.value for h in HoldoutStatus}
        if status not in valid_statuses:
            raise HoldoutViolationError(f"Invalid holdout status '{status}'.")
        if int(distinct_visible_results) < 0:
            raise HoldoutViolationError("distinct_visible_results cannot be negative (B-P0-04).")

        prior_events = self.read_all("holdout")
        current = self.derive_holdout_state()
        cur_status = current["status"]
        qids_now = [str(q).strip() for q in (question_ids or []) if str(q).strip()]
        supplied_map = {
            str(k).strip(): str(v).strip()
            for k, v in (scripts_by_question or {}).items()
            if str(k).strip() and str(v).strip()
        }
        clean_script = str(script_sha256 or "").strip() or None
        clean_dv = str(data_version_id or "").strip() or None

        if action == "REINIT_NEW_DATA_VERSION":
            if cur_status != HoldoutStatus.NOT_FEASIBLE.value:
                raise HoldoutViolationError(
                    f"B-P0-04 violation: REINIT_NEW_DATA_VERSION is permitted only from NOT_FEASIBLE (current='{cur_status}')."
                )
            prior_dvs = {str(e.get("data_version_id") or "").strip() for e in prior_events if e.get("data_version_id")}
            has_new_dv = bool(clean_dv and clean_dv not in prior_dvs)
            has_new_disc_sha = bool(
                discovery_manifest_sha256
                and str(discovery_manifest_sha256) != str(current.get("discovery_manifest_sha256") or "")
            )
            if not has_new_dv and not has_new_disc_sha:
                raise HoldoutViolationError(
                    "B-P0-04 violation: REINIT_NEW_DATA_VERSION requires a new data_version_id or changed discovery_manifest_sha256."
                )
            if status == HoldoutStatus.LOCKED.value and (not discovery_manifest_sha256 or not holdout_units_sha256):
                raise HoldoutViolationError(
                    "B-P0-04 violation: REINIT_NEW_DATA_VERSION -> LOCKED requires non-empty discovery and holdout partition digests."
                )
        else:
            if (
                discovery_manifest_sha256
                and current.get("discovery_manifest_sha256")
                and str(discovery_manifest_sha256) != str(current["discovery_manifest_sha256"])
            ):
                raise HoldoutViolationError("INV-06/B-P0-04 violation: sealed discovery_manifest_sha256 cannot be mutated.")
            if (
                holdout_units_sha256
                and current.get("holdout_units_sha256")
                and str(holdout_units_sha256) != str(current["holdout_units_sha256"])
            ):
                raise HoldoutViolationError("INV-06/B-P0-04 violation: sealed holdout_units_sha256 cannot be mutated.")

        if cur_status == HoldoutStatus.NONE.value:
            if status not in {
                HoldoutStatus.NONE.value,
                HoldoutStatus.LOCKED.value,
                HoldoutStatus.NOT_FEASIBLE.value,
            } or action in {
                "OPEN_HOLDOUT",
                "CRASH_RERUN",
                "SPEND_HOLDOUT",
                "COMPLETE_HOLDOUT",
                "RECORD_FAMILY_RESULT",
            }:
                raise HoldoutViolationError(
                    f"INV-06/B-P0-04 violation: holdout cannot transition directly from 'NONE' to '{status}' via '{action}'."
                )

        elif cur_status == HoldoutStatus.NOT_FEASIBLE.value:
            if action == "REINIT_NEW_DATA_VERSION":
                if status not in {HoldoutStatus.LOCKED.value, HoldoutStatus.NOT_FEASIBLE.value}:
                    raise HoldoutViolationError(
                        f"REINIT_NEW_DATA_VERSION must transition to LOCKED or NOT_FEASIBLE, not '{status}'."
                    )
            elif status != HoldoutStatus.NOT_FEASIBLE.value:
                raise HoldoutViolationError(
                    f"INV-06 violation: holdout is NOT_FEASIBLE and cannot transition to '{status}' without new data version."
                )
            elif action == "INIT_SPLIT":
                return current

        elif cur_status == HoldoutStatus.LOCKED.value:
            if status in {HoldoutStatus.NONE.value, HoldoutStatus.NOT_FEASIBLE.value}:
                raise HoldoutViolationError(
                    f"INV-06 violation: LOCKED holdout cannot revert to '{status}'."
                )
            if status == HoldoutStatus.SPENT.value:
                raise HoldoutViolationError(
                    "INV-06/B-P0-04 violation: LOCKED holdout cannot jump directly to SPENT without OPEN_HOLDOUT."
                )
            if status == HoldoutStatus.OPENED.value or action == "OPEN_HOLDOUT":
                if status != HoldoutStatus.OPENED.value or action != "OPEN_HOLDOUT":
                    raise HoldoutViolationError(
                        "B-P0-04 violation: opening a LOCKED holdout requires action='OPEN_HOLDOUT' and status='OPENED'."
                    )
                if not qids_now:
                    raise HoldoutViolationError(
                        "D37/B-P0-04 violation: OPEN_HOLDOUT requires a non-empty question_ids family."
                    )
                if len(qids_now) == 1:
                    if not supplied_map and clean_script:
                        supplied_map = {qids_now[0]: clean_script}
                    elif supplied_map and clean_script and supplied_map.get(qids_now[0]) != clean_script:
                        raise HoldoutViolationError(
                            f"D37/B-P0-04 violation: scalar script_sha256 '{clean_script}' contradicts scripts_by_question for '{qids_now[0]}'."
                        )
                    elif supplied_map and not clean_script:
                        clean_script = supplied_map.get(qids_now[0])
                elif clean_script is not None:
                    distinct_vals = set(supplied_map.values())
                    if supplied_map and clean_script not in distinct_vals:
                        raise HoldoutViolationError(
                            "D37/B-P0-04 violation: scalar script_sha256 contradicts multi-question scripts_by_question."
                        )
                missing_scripts = [q for q in qids_now if not supplied_map.get(q)]
                if missing_scripts:
                    raise HoldoutViolationError(
                        f"D37/B-P0-04 violation: OPEN_HOLDOUT requires a locked script_sha256 for every question in family; missing {missing_scripts}."
                    )
                _clean_did, dec_mult_rule = self._verify_decision_f_for_holdout_open(
                    decision_id,
                    qids_now,
                    supplied_scripts=supplied_map,
                    current_holdout=current,
                )
                canon_caller_mult = _canonicalize_multiplicity_rule_token(multiplicity_rule)
                canon_dec_mult = _canonicalize_multiplicity_rule_token(dec_mult_rule)
                if canon_caller_mult and canon_caller_mult not in _SUPPORTED_MULTIPLICITY_RULES:
                    raise HoldoutViolationError(
                        f"D37/B-P0-04 violation: unsupported multiplicity_rule '{multiplicity_rule}'."
                    )
                if canon_dec_mult and canon_dec_mult not in _SUPPORTED_MULTIPLICITY_RULES:
                    raise HoldoutViolationError(
                        f"D37/B-P0-04 violation: unsupported Decision F multiplicity_rule '{dec_mult_rule}'."
                    )
                if canon_caller_mult and canon_dec_mult and canon_caller_mult != canon_dec_mult:
                    raise HoldoutViolationError(
                        f"D37/B-P0-04 violation: caller multiplicity_rule '{multiplicity_rule}' conflicts with Decision F '{dec_mult_rule}'."
                    )
                if not multiplicity_rule:
                    multiplicity_rule = dec_mult_rule
                eff_canon_mult = _canonicalize_multiplicity_rule_token(multiplicity_rule)
                if len(qids_now) > 1 and (
                    not eff_canon_mult
                    or eff_canon_mult == "single_test"
                    or eff_canon_mult not in _SUPPORTED_MULTIPLICITY_RULES
                ):
                    raise HoldoutViolationError(
                        "D37/B-P0-04 violation: multi-question OPEN_HOLDOUT requires a supported familywise/FDR multiplicity_rule."
                    )
                if not multiplicity_rule:
                    multiplicity_rule = "single_hypothesis_alpha"
            elif (
                status == HoldoutStatus.LOCKED.value
                and action in {"INIT_SPLIT", "LOCK_HOLDOUT"}
                and str(discovery_manifest_sha256 or "") == str(current.get("discovery_manifest_sha256") or "")
                and str(holdout_units_sha256 or "") == str(current.get("holdout_units_sha256") or "")
            ):
                # Idempotent re-confirmation of the exact same sealed partition from workspace + caller
                return current
            elif status == HoldoutStatus.LOCKED.value and (supplied_map or clean_script):
                raise HoldoutViolationError(
                    "NEW-R5-B1-P0-02 violation: pre-opening LOCKED holdout events cannot attach script_sha256 or scripts_by_question."
                )

        elif cur_status == HoldoutStatus.OPENED.value:
            if status in {
                HoldoutStatus.NONE.value,
                HoldoutStatus.LOCKED.value,
                HoldoutStatus.NOT_FEASIBLE.value,
            }:
                raise HoldoutViolationError(
                    f"INV-06 violation: holdout is already 'OPENED' and cannot revert to '{status}'."
                )
            reg_fams = current.get("registered_families") or []
            active_family = set(reg_fams[-1]) if reg_fams else set()
            locked_map = dict(current.get("scripts_by_question") or {})
            if not qids_now or not set(qids_now).issubset(active_family):
                raise HoldoutViolationError(
                    f"D37/B-P0-04 violation: event question_ids {qids_now} are not registered in active holdout family {sorted(active_family)}."
                )
            if (
                multiplicity_rule
                and current.get("multiplicity_rule")
                and _canonicalize_multiplicity_rule_token(multiplicity_rule)
                != _canonicalize_multiplicity_rule_token(str(current["multiplicity_rule"]))
            ):
                raise HoldoutViolationError("D37/B-P0-04 violation: frozen multiplicity_rule cannot be mutated.")

            # Enforce immutable per-question script bindings across all family members (B-P0-04)
            for qk, sv in supplied_map.items():
                if qk not in locked_map or locked_map[qk] != sv:
                    raise HoldoutViolationError(
                        f"D37/B-P0-04 violation: cannot mutate locked scripts_by_question for '{qk}'."
                    )
            if len(qids_now) == 1:
                req_sha = locked_map.get(qids_now[0])
                if clean_script and supplied_map.get(qids_now[0]) and clean_script != supplied_map[qids_now[0]]:
                    raise HoldoutViolationError(
                        f"D37/B-P0-04 violation: scalar script_sha256 contradicts scripts_by_question for '{qids_now[0]}'."
                    )
                eff_sha = clean_script or supplied_map.get(qids_now[0])
                if not req_sha or not eff_sha or eff_sha != req_sha:
                    raise HoldoutViolationError(
                        f"D37/B-P0-04 violation: missing or mismatched script_sha256 for '{qids_now[0]}'."
                    )
            else:
                for q in qids_now:
                    req_sha = locked_map.get(q)
                    eff_sha = supplied_map.get(q)
                    if not req_sha or not eff_sha or eff_sha != req_sha:
                        raise HoldoutViolationError(
                            f"D37/B-P0-04 violation: multi-question holdout event must verify exact per-question script_sha256 for '{q}'."
                        )

            if action == "OPEN_HOLDOUT":
                raise HoldoutViolationError(
                    "D37/B-P0-04 violation: OPENED holdout cannot be opened a second time."
                )
            if action == "CRASH_RERUN":
                any_vis_holdout_look = any(
                    str(lk.get("partition") or "").strip().lower() == "holdout"
                    and bool(lk.get("result_visible", True))
                    for lk in self.get_effective_looks()
                )
                if int(current.get("distinct_visible_results", 0)) > 0 or any_vis_holdout_look:
                    raise HoldoutViolationError(
                        "D37/B-P0-04 violation: CRASH_RERUN is forbidden after any visible holdout output across the family."
                    )

        elif cur_status == HoldoutStatus.SPENT.value:
            raise HoldoutViolationError(
                f"INV-06/B-P0-04 violation: holdout is permanently SPENT; action '{action}' -> '{status}' is forbidden."
            )

        rec_payload: dict[str, Any] = {
            "action": action,
            "status": status,
            "unit_column": unit_column,
            "discovery_manifest_sha256": discovery_manifest_sha256,
            "holdout_units_sha256": holdout_units_sha256,
            "question_ids": qids_now,
            "script_sha256": clean_script,
            "scripts_by_question": supplied_map,
            "decision_id": str(decision_id).strip() if decision_id else None,
            "multiplicity_rule": multiplicity_rule,
            "distinct_visible_results": int(distinct_visible_results),
            "note": note,
            "state_revision": int(state_revision),
        }
        if clean_dv:
            rec_payload["data_version_id"] = clean_dv
        self._append_record("holdout", "HLD", rec_payload)
        return self.derive_holdout_state()

    # --- 5. PI Decisions, Queries, Provenance & Journal Ledgers ---

    def append_decision(
        self, record: dict[str, Any] | PIDecisionRecord, state_revision: int = 0
    ) -> str:
        payload = record.to_dict() if isinstance(record, PIDecisionRecord) else dict(record)
        payload["state_revision"] = int(state_revision)
        return self._append_record("decisions", "DLOG", payload)

    def append_query(
        self,
        *,
        query: str,
        allowed: bool,
        reason: str,
        question_id: str | None = None,
        register: str = "landscape",
        executed: bool = False,
        route: str = "offline",
    ) -> str:
        return self._append_record(
            "queries",
            "QRY",
            {
                "query": query,
                "allowed": bool(allowed),
                "reason": reason,
                "question_id": question_id,
                "register": register,
                "executed": bool(executed),
                "route": route,
            },
        )

    def append_provenance(
        self,
        *,
        source_id: str,
        agent: str,
        cycle_id: int = 1,
        mapped_question_ids: list[str] | None = None,
        split_from: str | None = None,
        disposition: str = "MAPPED",
        raw_title: str = "",
        consolidation_id: str | None = None,
        state_revision: int = 0,
    ) -> str:
        return self._append_record(
            "provenance",
            "PRV",
            {
                "source_id": source_id,
                "agent": agent,
                "cycle_id": int(cycle_id),
                "mapped_question_ids": list(mapped_question_ids or []),
                "split_from": split_from,
                "disposition": disposition,
                "raw_title": raw_title,
                "consolidation_id": consolidation_id,
                "state_revision": int(state_revision),
            },
        )

    def append_journal(
        self, event_type: str, payload: dict[str, Any] | None = None, state_revision: int = 0
    ) -> str:
        return self._append_record(
            "journal",
            "JRN",
            {
                "event_type": event_type,
                "payload": dict(payload or {}),
                "state_revision": int(state_revision),
            },
        )

    def append_estimand_revision(
        self,
        *,
        question_id: str,
        previous_version: int,
        estimand_version: int,
        estimand: str,
        previous_estimand: str | None = None,
        independent_unit: str | None = None,
        estimand_id: str | None = None,
        prediction_wedge: str | None = None,
        adopted_hypotheses: list[dict[str, Any]] | None = None,
        reason: str = "",
        project_id: str | None = None,
        state_revision: int = 0,
    ) -> str:
        """Persist revised estimand definition to append-only journal BEFORE state mutation (NEW-B-P0-02, NEW-P1-02, R6-2)."""
        pld: dict[str, Any] = {
            "question_id": str(question_id),
            "previous_version": int(previous_version),
            "estimand_version": int(estimand_version),
            "estimand": str(estimand),
            "previous_estimand": previous_estimand,
            "independent_unit": independent_unit,
            "estimand_id": estimand_id,
            "prediction_wedge": prediction_wedge,
            "reason": reason,
        }
        if adopted_hypotheses:
            pld["adopted_hypotheses"] = [dict(h) for h in adopted_hypotheses if isinstance(h, dict)]
        if project_id is not None and str(project_id).strip():
            pld["project_id"] = str(project_id).strip()
        return self.append_journal("ESTIMAND_VERSION_BUMP", pld, state_revision=state_revision)

    def get_latest_estimand_definitions(
        self,
        *,
        project_id: str | None = None,
    ) -> dict[str, dict[str, Any]]:
        """Return highest-version persisted estimand definition per question_id from journal.jsonl (NEW-B-P0-02, R6-2)."""
        defs: dict[str, dict[str, Any]] = {}
        first_orig_est: dict[str, str] = {}
        for jrn in self.read_all("journal"):
            if jrn.get("event_type") != "ESTIMAND_VERSION_BUMP":
                continue
            pld = jrn.get("payload")
            if not isinstance(pld, dict) or not pld.get("question_id") or not pld.get("estimand_version"):
                continue
            rec_pid = str(pld.get("project_id") or "").strip()
            if project_id and rec_pid and rec_pid != str(project_id).strip():
                continue
            qid_s = str(pld["question_id"])
            if qid_s not in first_orig_est and pld.get("previous_estimand"):
                first_orig_est[qid_s] = str(pld["previous_estimand"])
            ver = int(pld["estimand_version"])
            cur = defs.get(qid_s)
            if cur is None or ver >= int(cur.get("estimand_version", 0)):
                defs[qid_s] = {
                    "estimand_version": ver,
                    "estimand": pld.get("estimand"),
                    "initial_estimand": first_orig_est.get(qid_s) or pld.get("previous_estimand"),
                    "independent_unit": pld.get("independent_unit"),
                    "estimand_id": pld.get("estimand_id"),
                    "prediction_wedge": pld.get("prediction_wedge"),
                    "adopted_hypotheses": (
                        [dict(h) for h in pld["adopted_hypotheses"] if isinstance(h, dict)]
                        if isinstance(pld.get("adopted_hypotheses"), list)
                        else []
                    ),
                }
        return defs

    def compute_epistemic_summary(self, *, project_id: str | None = None) -> dict[str, Any]:
        raw_looks = self.read_all("looks")
        looks = self.get_effective_looks()
        raw_by_kind: dict[str, int] = {}
        for rlk in raw_looks:
            rk = str(rlk.get("kind", "UNSPECIFIED"))
            raw_by_kind[rk] = raw_by_kind.get(rk, 0) + 1
        eff_by_kind: dict[str, int] = {}
        for lk in looks:
            k = str(lk.get("kind", "UNSPECIFIED"))
            eff_by_kind[k] = eff_by_kind.get(k, 0) + 1

        tests_all = self.read_all("tests")
        tests_latest = self.get_latest_pilot_experiments()
        holdout = self.derive_holdout_state()
        decisions = self.read_all("decisions")
        settled_ids = {
            str(d.get("decision_id"))
            for d in decisions
            if d.get("status") == "SETTLED" and d.get("decision_id")
        }
        verified_confirms = self.get_verified_confirmations(project_id=project_id)

        # Track estimand_revisions per question_id across tests, evidence, and journal (B-P0-07, NEW-B-P0-02)
        evidence = self.read_all("evidence")
        estimand_revisions: dict[str, int] = {}
        for rec in tests_all + evidence:
            rec_pid = str(rec.get("project_id") or "").strip()
            if project_id and rec_pid and rec_pid != str(project_id).strip():
                continue
            qid = rec.get("question_id")
            if qid:
                ver = int(rec.get("estimand_version", 1))
                estimand_revisions[str(qid)] = max(estimand_revisions.get(str(qid), 1), ver)
        for jrn in self.read_all("journal"):
            if jrn.get("event_type") == "ESTIMAND_VERSION_BUMP":
                pld = jrn.get("payload") or {}
                rec_pid = str(pld.get("project_id") or "").strip()
                if project_id and rec_pid and rec_pid != str(project_id).strip():
                    continue
                if pld.get("question_id") and pld.get("estimand_version"):
                    qid_s = str(pld["question_id"])
                    estimand_revisions[qid_s] = max(
                        estimand_revisions.get(qid_s, 1), int(pld["estimand_version"])
                    )

        queries = self.read_all("queries")
        return {
            "raw_look_events_count": len(raw_looks),
            "total_looks": len(raw_looks),
            "total_looks_by_kind": raw_by_kind,
            "effective_looks_count": len(looks),
            "effective_looks_by_kind": eff_by_kind,
            "test_events_count": len(tests_all),
            "unique_pilot_tests_count": len(tests_latest),
            "holdout_openings_count": holdout["openings_count"],
            "holdout_status": holdout["status"],
            "decisions_settled_count": len(settled_ids),
            "confirmations_granted": len(verified_confirms),
            "confirmed_claim_ids": [c["claim_id"] for c in verified_confirms if c.get("claim_id")],
            "queries_screened_count": len(queries),
            "estimand_revisions": estimand_revisions,
        }
