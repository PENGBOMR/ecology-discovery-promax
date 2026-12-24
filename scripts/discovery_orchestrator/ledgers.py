"""Append-only, never-rolled-back JSONL epistemic ledgers (D20, INV-01, INV-06..08)."""

from __future__ import annotations

import json
import os
from pathlib import Path
from typing import Any

from .models import (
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
    {"COMPLETED", "FAILED", "TIMEOUT", "TIMED_OUT", "INCONCLUSIVE", "REJECTED_CONFIRMATION"}
)


class LedgerStore:
    """Authoritative append-only JSONL ledger store inside _internal/ledgers/.

    Checkpoint recovery never truncates or overwrites valid committed records;
    only a power-loss torn final line without valid JSON is quarantined to a
    sidecar before continuing (A-P1-7).
    """

    def __init__(self, workspace_root: Path) -> None:
        self.workspace_root = Path(workspace_root)
        self.ledgers_dir = self.workspace_root / "_internal" / "ledgers"

    def _ledger_path(self, ledger_name: str) -> Path:
        if ledger_name not in LEDGER_FILENAMES:
            raise ValueError(f"Unknown ledger '{ledger_name}'. Valid: {sorted(LEDGER_FILENAMES)}")
        return self.ledgers_dir / LEDGER_FILENAMES[ledger_name]

    def read_all(self, ledger_name: str) -> list[dict[str, Any]]:
        """Read all valid records; quarantine a torn final line on power-loss recovery (A-P1-7)."""
        path = self._ledger_path(ledger_name)
        if not path.is_file():
            return []
        raw_bytes = path.read_bytes()
        if not raw_bytes:
            return []

        raw_lines = raw_bytes.splitlines(keepends=True)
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
                if idx == last_non_empty_idx:
                    # Quarantine torn final line and truncate back to last valid newline
                    sidecar = self.ledgers_dir / f"{LEDGER_FILENAMES[ledger_name]}.torn_tail.quarantine"
                    with sidecar.open("ab") as qfh:
                        qfh.write(line_bytes + b"\n")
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
                                "torn_bytes": len(line_bytes),
                            },
                        )
                    break
                raise ValueError(
                    f"Corrupted interior line {idx + 1} in ledger '{ledger_name}': {exc}"
                ) from exc

        return records

    def _append_record(self, ledger_name: str, prefix: str, payload: dict[str, Any]) -> str:
        self.ledgers_dir.mkdir(parents=True, exist_ok=True)
        existing = self.read_all(ledger_name)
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
        with path.open("ab") as fh:
            fh.write(encoded)
            fh.flush()
            os.fsync(fh.fileno())
        return rec_id

    # --- 1. Looks Ledger (with append-only PENDING -> RESOLVED outcome support for B-P1-2) ---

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
        v_status = visibility_status or ("VISIBLE" if result_visible else "NOT_VISIBLE")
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
                "result_visible": bool(result_visible),
                "outcomes_visible": bool(result_visible),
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
        """Append an outcome-resolution event for a pre-logged PENDING look (B-P1-2)."""
        return self._append_record(
            "looks",
            "LRES_",
            {
                "kind": "LOOK_VISIBILITY_RESOLUTION",
                "resolves_look_id": look_id,
                "result_visible": bool(result_visible),
                "outcomes_visible": bool(result_visible),
                "visibility_status": "VISIBLE" if result_visible else "CRASH_NO_VISIBLE_OUTPUT",
                "summary": summary,
                "state_revision": int(state_revision),
            },
        )

    def get_effective_looks(self) -> list[dict[str, Any]]:
        """Return non-resolution look entries with any PENDING status updated from resolutions."""
        raw = self.read_all("looks")
        resolutions: dict[str, dict[str, Any]] = {}
        primary: list[dict[str, Any]] = []
        for rec in raw:
            if rec.get("kind") == "LOOK_VISIBILITY_RESOLUTION" and rec.get("resolves_look_id"):
                resolutions[str(rec["resolves_look_id"])] = rec
            else:
                primary.append(dict(rec))

        for item in primary:
            lid = str(item.get("record_id", ""))
            if lid in resolutions:
                res = resolutions[lid]
                vis = bool(res.get("result_visible", True))
                item["result_visible"] = vis
                item["outcomes_visible"] = vis
                item["visibility_status"] = res.get("visibility_status", "RESOLVED")
            elif item.get("visibility_status") == "PENDING":
                # Conservative rule (B-P1-2): unresolved PENDING looks count as visible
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
        """Check whether visible outcome looks already touched the given lineage and variables."""
        lin_set = {str(x) for x in data_lineage_ids if x}
        var_set = {str(v) for v in key_variables if v}
        for rec in self.get_effective_looks():
            if not rec.get("result_visible", True):
                continue
            if before_revision is not None and int(rec.get("state_revision", 0)) >= before_revision:
                continue
            if before_ledger_seq is not None and int(rec.get("ledger_seq", 0)) >= before_ledger_seq:
                continue
            if partition is not None and rec.get("partition") != partition:
                continue
            rec_lin = {str(x) for x in rec.get("data_lineage_ids", []) if x}
            rec_vars = {str(v) for v in rec.get("variables", []) if v}
            lin_hit = (not lin_set) or ("*" in rec_lin) or bool(lin_set & rec_lin)
            var_hit = (not var_set) or ("*" in rec_vars) or bool(var_set & rec_vars)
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
        metrics: dict[str, Any] | None = None,
        summary: str = "",
    ) -> str:
        return self._append_record(
            "tests",
            "TST_",
            {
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
            },
        )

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

    def get_family_tests(self, question_id: str) -> list[dict[str, Any]]:
        """Return every terminal test run in question_id's family without hiding reused IDs (A-P1-16)."""
        all_q_events = [r for r in self.read_all("tests") if r.get("question_id") == question_id]
        terminal_runs: list[dict[str, Any]] = []
        seen_terminal_ids: set[str] = set()
        latest_non_terminal: dict[str, dict[str, Any]] = {}
        non_terminal_order: list[str] = []

        for rec in all_q_events:
            tid = str(rec.get("test_id", ""))
            st = str(rec.get("status", "")).upper()
            if st in _TERMINAL_TEST_STATUSES:
                terminal_runs.append(dict(rec))
                seen_terminal_ids.add(tid)
            else:
                if tid not in latest_non_terminal:
                    non_terminal_order.append(tid)
                merged = dict(latest_non_terminal.get(tid, {}))
                merged.update(rec)
                latest_non_terminal[tid] = merged

        pending_only = [
            latest_non_terminal[tid]
            for tid in non_terminal_order
            if tid not in seen_terminal_ids
        ]
        return terminal_runs + pending_only

    # --- 3. Evidence & Confirmation Ledger ---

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
    ) -> str:
        return self._append_record(
            "evidence",
            "EV",
            {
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
            },
        )

    # --- 4. Holdout Lifecycle Ledger (Strict Transition Table INV-06 & A-P2-7) ---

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
            qids = [str(q) for q in ev.get("question_ids", []) if q]
            if ev.get("action") == "OPEN_HOLDOUT":
                openings += 1
                if qids:
                    families.append(qids)
            if ev.get("script_sha256"):
                latest_script = str(ev["script_sha256"])
                for q in qids:
                    scripts_by_q.setdefault(q, latest_script)
            if isinstance(ev.get("scripts_by_question"), dict):
                for qk, sv in ev["scripts_by_question"].items():
                    if sv:
                        scripts_by_q[str(qk)] = str(sv)
            vis_inc = int(ev.get("distinct_visible_results", 0))
            visible_results += vis_inc
            if vis_inc > 0:
                for q in qids:
                    visible_by_q[q] = visible_by_q.get(q, 0) + vis_inc
        return {
            "status": status,
            "unit_column": unit_col,
            "discovery_manifest_sha256": disc_sha,
            "holdout_units_sha256": hold_sha,
            "openings_count": openings,
            "registered_families": families,
            "latest_script_sha256": latest_script,
            "scripts_by_question": scripts_by_q,
            "per_question_scripts": dict(scripts_by_q),
            "visible_results_by_question": visible_by_q,
            "distinct_visible_results": visible_results,
        }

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
        distinct_visible_results: int = 0,
        note: str = "",
        state_revision: int = 0,
    ) -> dict[str, Any]:
        valid_statuses = {h.value for h in HoldoutStatus}
        if status not in valid_statuses:
            raise HoldoutViolationError(f"Invalid holdout status '{status}'.")

        current = self.derive_holdout_state()
        cur_status = current["status"]

        # Strict monotonic transition rules (INV-06 & A-P2-7)
        if cur_status == HoldoutStatus.NOT_FEASIBLE.value:
            if status != HoldoutStatus.NOT_FEASIBLE.value and action != "REINIT_NEW_DATA_VERSION":
                raise HoldoutViolationError(
                    f"INV-06/A-P2-7 violation: holdout is NOT_FEASIBLE and cannot transition to '{status}' without new data version."
                )
        elif cur_status == HoldoutStatus.LOCKED.value:
            if status in {HoldoutStatus.NONE.value, HoldoutStatus.NOT_FEASIBLE.value}:
                raise HoldoutViolationError(
                    f"INV-06 violation: LOCKED holdout cannot revert to '{status}'."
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
            if action in {"OPEN_HOLDOUT", "CRASH_RERUN"}:
                # D37: Re-opening requires 0 visible results; CRASH_RERUN requires 0 visible results for target question(s)
                qids_now = [str(q) for q in (question_ids or []) if q]
                vis_by_q = current.get("visible_results_by_question") or {}
                if action == "OPEN_HOLDOUT" or not qids_now:
                    already_vis = int(current.get("distinct_visible_results", 0)) > 0
                else:
                    already_vis = any(int(vis_by_q.get(q, 0)) > 0 for q in qids_now)
                if already_vis:
                    raise HoldoutViolationError(
                        "D37 violation: OPENED holdout already produced visible results and cannot be re-opened."
                    )
                prev_sha = current.get("latest_script_sha256")
                q_map = current.get("scripts_by_question") or {}
                expected_q_sha = q_map.get(qids_now[0]) if len(qids_now) == 1 else None
                ref_sha = expected_q_sha or prev_sha
                if ref_sha:
                    supplied_map = scripts_by_question or {}
                    effective_sha = script_sha256 or (
                        supplied_map.get(qids_now[0]) if len(qids_now) == 1 else None
                    )
                    if not effective_sha or str(effective_sha) != str(ref_sha):
                        raise HoldoutViolationError(
                            "D37/A-P2-7 violation: cannot re-run an OPENED holdout with a missing or modified script_sha256."
                        )
        elif cur_status == HoldoutStatus.SPENT.value:
            if status != HoldoutStatus.SPENT.value or action == "OPEN_HOLDOUT":
                raise HoldoutViolationError(
                    f"INV-06 violation: holdout is permanently SPENT and cannot transition to '{status}' or re-open."
                )

        self._append_record(
            "holdout",
            "HLD",
            {
                "action": action,
                "status": status,
                "unit_column": unit_column,
                "discovery_manifest_sha256": discovery_manifest_sha256,
                "holdout_units_sha256": holdout_units_sha256,
                "question_ids": list(question_ids or []),
                "script_sha256": script_sha256,
                "scripts_by_question": dict(scripts_by_question or {}),
                "decision_id": decision_id,
                "distinct_visible_results": int(distinct_visible_results),
                "note": note,
                "state_revision": int(state_revision),
            },
        )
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

    def compute_epistemic_summary(self) -> dict[str, Any]:
        looks = self.get_effective_looks()
        by_kind: dict[str, int] = {}
        for lk in looks:
            k = str(lk.get("kind", "UNSPECIFIED"))
            by_kind[k] = by_kind.get(k, 0) + 1

        tests_all = self.read_all("tests")
        tests_latest = self.get_latest_pilot_experiments()
        holdout = self.derive_holdout_state()
        decisions = self.read_all("decisions")
        settled_ids = {
            str(d.get("decision_id"))
            for d in decisions
            if d.get("status") == "SETTLED" and d.get("decision_id")
        }
        evidence = self.read_all("evidence")
        confirmations = [
            ev["claim_id"]
            for ev in evidence
            if isinstance(ev.get("confirmation_record"), dict)
            and ev["confirmation_record"].get("label") == "CONFIRMED_WITHIN_SCOPE"
        ]

        # Track estimand_revisions per question_id across tests, evidence, and journal (A-P2-8)
        estimand_revisions: dict[str, int] = {}
        for rec in tests_all + evidence:
            qid = rec.get("question_id")
            if qid:
                ver = int(rec.get("estimand_version", 1))
                estimand_revisions[str(qid)] = max(estimand_revisions.get(str(qid), 1), ver)
        for jrn in self.read_all("journal"):
            if jrn.get("event_type") == "ESTIMAND_VERSION_BUMP":
                pld = jrn.get("payload") or {}
                if pld.get("question_id") and pld.get("estimand_version"):
                    qid_s = str(pld["question_id"])
                    estimand_revisions[qid_s] = max(
                        estimand_revisions.get(qid_s, 1), int(pld["estimand_version"])
                    )

        queries = self.read_all("queries")
        return {
            "total_looks": len(looks),
            "total_looks_by_kind": by_kind,
            "test_events_count": len(tests_all),
            "unique_pilot_tests_count": len(tests_latest),
            "holdout_openings_count": holdout["openings_count"],
            "holdout_status": holdout["status"],
            "decisions_settled_count": len(settled_ids),
            "confirmations_granted": confirmations,
            "queries_screened_count": len(queries),
            "estimand_revisions": estimand_revisions,
        }
