"""Deterministic epistemic safeguards for Layer 2 orchestration.

Every function here is a pure validator: it reads plain mappings or shared
dataclasses, returns an explicit verdict with reasons, and never makes a
scientific judgement of its own. Missing evidence fails closed.
"""

from __future__ import annotations

import json
import math
import re
import unicodedata
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import asdict, is_dataclass
from enum import Enum
from pathlib import Path
from typing import Any

from .models import (
    Availability,
    CandidateVerdict,
    ConfirmationCheckResult,
    ConservationError,
    ExistingStudyVerdict,
    FalsificationCheckOutcome,
    FreezeGateViolationError,
    GateStatus,
    HandoffHopLimitError,
    HoldoutStatus,
    NegativeControlSpec,
    PilotTestSpec,
    QuestionOrigin,
    SafeguardTier,
)

_E = SafeguardTier.ENFORCED.value
_D = SafeguardTier.DETECTED.value
_P = SafeguardTier.PROCEDURAL.value

SAFEGUARD_CATALOG: tuple[dict[str, Any], ...] = (
    {
        "id": 1,
        "name": "Pre-cross-review proposal freeze & cycle closure",
        "tiers": (_E, _D),
        "mechanism": "External staging + FREEZE_MANIFEST.json SHA-256 gate before Phase 3+ packets build",
    },
    {
        "id": 2,
        "name": "Anti-majority-vote popularity stripping",
        "tiers": (_E,),
        "mechanism": "proposer_count absent from CSV/packets; CONVERGENT_AUDIT_SHARED_PRIOR trigger",
    },
    {
        "id": 3,
        "name": "Minority & SPARK idea conservation",
        "tiers": (_E,),
        "mechanism": (
            "check_conservation() bijection (SPLIT_FROM allowed) + per-proposal/null/contested shortlist lanes"
        ),
    },
    {
        "id": 4,
        "name": "Zero absent-agent fabrication",
        "tiers": (_E,),
        "mechanism": "output_text=None on failure/quota; INV-04 rejects any unlogged agent prose",
    },
    {
        "id": 5,
        "name": "Single-family voice deduplication",
        "tiers": (_E,),
        "mechanism": (
            "family-keyed voice counter (SingleAgentFallback & SAME_MODEL_ROLE = 1 voice; agy --model verified)"
        ),
    },
    {
        "id": 6,
        "name": "Opinion-free deterministic coordinator",
        "tiers": (_E,),
        "mechanism": "Python coordinator emits zero scientific verdicts; per-question DAG synthesis",
    },
    {
        "id": 7,
        "name": "Conclusion contamination quarantine",
        "tiers": (_D, _P),
        "mechanism": (
            "Protocol design-only extraction; structured allow-list FACTS_ONLY_BRIEF.md; per-participant exposure tags"
        ),
    },
    {
        "id": 8,
        "name": "Historical narrative de-anchoring",
        "tiers": (_E,),
        "mechanism": "Memory matches withheld from all pre-freeze packets (D46); roles rotated across questions",
    },
    {
        "id": 9,
        "name": "Anti-sycophancy stance-shift gate",
        "tiers": (_E,),
        "mechanism": "Ledger-stored position_before; requires new registered evidence or named LOGICAL_DEFECT",
    },
    {
        "id": 10,
        "name": "Bounded debate + mandatory test step",
        "tiers": (_E,),
        "mechanism": (
            "3-round hard cap + zero-new-evidence argument stop preserving 1 test-design turn "
            "+ falsification budget reserve"
        ),
    },
    {
        "id": 11,
        "name": "Allow-list comment-stripped Phase 7 packet",
        "tiers": (_E,),
        "mechanism": (
            "packets.py copies only allow-listed fields + tokenize comment-stripped code + full looks_taken & nulls"
        ),
    },
    {
        "id": 12,
        "name": "Never-rolled-back multiplicity & look ledgers",
        "tiers": (_E,),
        "mechanism": "Append-only looks.jsonl & tests.jsonl (PARENT_TEST_ID) immune to resume --checkpoint",
    },
    {
        "id": 13,
        "name": "Universal may_confirm anti-HARKing gate",
        "tiers": (_E,),
        "mechanism": (
            "Phase 6 capped at SURVIVED_PILOT_SCREENING; may_confirm() requires unseen partition for all origins"
        ),
    },
    {
        "id": 14,
        "name": "Holdout-first split, discovery-only staging & canary",
        "tiers": (_E, _D),
        "mechanism": (
            "Linked-table split before profiling; discovery-only staging copy; "
            "pre-logged 1-time SPENT counter; workspace canary"
        ),
    },
    {
        "id": 15,
        "name": "Query-broker search privacy & quote_verified FULL-TEXT gate",
        "tiers": (_E, _P),
        "mechanism": (
            "Construct-only query builder -> screen_query() (ENFORCED for CLI, PROCEDURAL for host); "
            "quote_verified passage required for novelty STOP; MEMORY barred from .bib"
        ),
    },
)

KEEP_DISPOSITION = "NO_NEW_QUESTION_KEEP"
CONVERGENT_TAG = "CONVERGENT_AUDIT_SHARED_PRIOR"
HOLD_BUDGET = "HOLD: BUDGET"
FORBIDDEN_POPULARITY_KEYS: frozenset[str] = frozenset(
    {"proposer_count", "proposer_count_informational_only", "proposed_by_agents"}
)

_SHA256_RE = re.compile(r"[0-9a-f]{64}")
_PLACEHOLDERS = frozenset(
    {"", "none", "null", "n/a", "na", "unknown", "tbd", "todo", "-", "--", "pending", "unspecified"}
)
_SCHOLARLY_ID_RE = re.compile(
    r"^(?:"
    r"10\.\d{4,9}/\S+"
    r"|doi:\s*10\.\d{4,9}/\S+"
    r"|https?://[^\s/$.?#].[^\s]*"
    r"|pmid:\s*\d{3,12}"
    r"|pmc\d{3,12}"
    r"|arxiv:\s*\d{4}\.\d{4,5}(?:v\d+)?"
    r"|isbn:\s*[\d\-xX]{10,17}"
    r")$",
    re.IGNORECASE,
)
_QUANT_PROOF_RE = re.compile(r"(?:\d|[=<>+\-*/^%])")


# --- Shared normalisation helpers ---


def _plain(value: Any) -> Any:
    return value.value if isinstance(value, Enum) else value


def _canon_key(key: Any) -> str:
    return re.sub(r"[\s\-]+", "_", str(_plain(key)).strip()).lower()


def _as_mapping(obj: Any) -> dict[Any, Any]:
    if obj is None:
        return {}
    if isinstance(obj, Mapping):
        return dict(obj)
    if is_dataclass(obj) and not isinstance(obj, type):
        return asdict(obj)
    raise TypeError(f"Expected a mapping or dataclass instance, got {type(obj).__name__}.")


def _record(obj: Any) -> dict[str, Any]:
    """Return a snake_case-keyed copy; exact lowercase keys win over case variants."""
    raw = _as_mapping(obj)
    out: dict[str, Any] = {}
    for key, value in raw.items():
        canon = _canon_key(key)
        if canon not in out or key == canon:
            out[canon] = value
    return out


def _is_empty(value: Any) -> bool:
    value = _plain(value)
    if value is None:
        return True
    if isinstance(value, str):
        return not value.strip()
    if isinstance(value, Mapping):
        return all(_is_empty(v) for v in value.values())
    if isinstance(value, (list, tuple, set, frozenset)):
        return all(_is_empty(v) for v in value)
    return False


def _is_placeholder(value: Any) -> bool:
    if _is_empty(value) or isinstance(value, bool):
        return True
    return isinstance(value, str) and value.strip().casefold() in _PLACEHOLDERS


def _is_verified_scholarly_identifier(value: Any) -> bool:
    if _is_placeholder(value) or not isinstance(value, str):
        return False
    return bool(_SCHOLARLY_ID_RE.fullmatch(value.strip()))


def _first(record: Mapping[str, Any], *names: str) -> Any:
    for name in names:
        value = record.get(name)
        if not _is_empty(value):
            return _plain(value)
    return None


def _upper(value: Any) -> str:
    value = _plain(value)
    return "" if value is None else str(value).strip().upper()


def _token(value: Any) -> str:
    return re.sub(r"[\s\-]+", "_", _upper(value))


def _norm_text(value: Any) -> str:
    value = _plain(value)
    if value is None:
        return ""
    if isinstance(value, (set, frozenset)):
        value = sorted(str(v) for v in value)
    if isinstance(value, (Mapping, list, tuple)):
        value = "" if _is_empty(value) else json.dumps(value, sort_keys=True, ensure_ascii=False, default=str)
    text = unicodedata.normalize("NFKC", str(value)).replace("\u2212", "-").casefold()
    return re.sub(r"\s+", " ", text).strip(" .;,")


def _unit_words(value: Any) -> list[str]:
    words = [w for w in re.split(r"[\W_]+", _norm_text(value)) if w]
    return [w[:-1] if len(w) > 3 and w.endswith("s") and not w.endswith("ss") else w for w in words]


def _norm_unit(value: Any) -> str:
    return " ".join(_unit_words(value))


def _as_int(value: Any) -> int | None:
    value = _plain(value)
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, int):
        return value
    if isinstance(value, float):
        return int(value) if value.is_integer() else None
    try:
        return int(str(value).strip())
    except ValueError:
        return None


def _as_list(value: Any) -> list[Any]:
    value = _plain(value)
    if value is None:
        return []
    if isinstance(value, (str, Mapping)):
        return [] if _is_empty(value) else [value]
    if isinstance(value, Iterable):
        return [_plain(v) for v in value if not _is_empty(v)]
    return [value]


def _id_list(*values: Any) -> list[str]:
    out: list[str] = []
    for value in values:
        for item in _as_list(value):
            text = str(item).strip()
            if text and text not in out:
                out.append(text)
    return out


# --- 2. Freeze gate (D27, C-P1-04) ---

_ABSENT_STATUSES = frozenset(
    {"ABSENT", "QUOTA_EXHAUSTED", "NOT_INSTALLED", "NOT_AUTHORIZED", "DISABLED_BY_USER", "AUTH_REQUIRED"}
)
_CYCLE1_CONTAINERS = ("cycle_1", "cycle_1_entries", "cycle_1_agents", "agents", "proposals", "entries")
_NON_PROPOSERS = frozenset({"agora"})


def _agent_entries(container: Any) -> dict[str, dict[str, Any]]:
    entries: dict[str, dict[str, Any]] = {}
    if isinstance(container, Mapping):
        for agent, value in container.items():
            if isinstance(value, Mapping):
                rec = _record(value)
                if "status" in rec or "sha256" in rec:
                    entries[str(_plain(agent))] = rec
    elif isinstance(container, (list, tuple)):
        for value in container:
            if isinstance(value, Mapping):
                rec = _record(value)
                agent = _first(rec, "agent", "agent_name")
                if agent is not None:
                    entries[str(agent)] = rec
    return entries


def _cycle1_entries(frozen: Mapping[str, Any]) -> dict[str, dict[str, Any]]:
    entries: dict[str, dict[str, Any]] = {}
    for name in _CYCLE1_CONTAINERS:
        container = frozen.get(name)
        if isinstance(container, Mapping):
            for nested in ("agents", "proposals", "entries"):
                if isinstance(container.get(nested), (Mapping, list, tuple)):
                    container = container[nested]
                    break
        for agent, rec in _agent_entries(container).items():
            entries.setdefault(agent, rec)
    top_level = {
        key: value
        for key, value in frozen.items()
        if key not in _CYCLE1_CONTAINERS and not re.match(r"(?:addendum|late_|cycle)", key)
    }
    for agent, rec in _agent_entries(top_level).items():
        entries.setdefault(agent, rec)
    return entries


def _is_late_entry(entry: Mapping[str, Any]) -> bool:
    cycle = _as_int(entry.get("cycle_id"))
    return _token(entry.get("status")) == "LATE_FROZEN" or (cycle is not None and cycle > 1)


def _mentions_agent(value: Any, agent: str) -> bool:
    if isinstance(value, Mapping):
        return any(str(_plain(k)) == agent or _mentions_agent(v, agent) for k, v in value.items())
    if isinstance(value, (list, tuple)):
        return any(_mentions_agent(v, agent) for v in value)
    return _plain(value) == agent


def _ran_before_becoming_unavailable(entry: Mapping[str, Any], info: Any) -> bool:
    """Require verified historical output count > 0 on unavailable agents (C-P1-04)."""
    if isinstance(info, Mapping):
        info_rec = _record(info)
        return (_as_int(info_rec.get("outputs")) or 0) > 0
    return False


def verify_freeze_gate(
    frozen_proposals: Mapping[str, Any],
    available_agents: Mapping[str, Any] | None = None,
    *,
    raise_on_error: bool = False,
) -> tuple[bool, list[str]]:
    """Verify that Cycle 1 is closed and intact before any Phase 3+ work (D27, C-P1-04)."""
    errors: list[str] = []
    frozen = _record(frozen_proposals)
    if frozen.get("cycle_1_closed") is not True:
        errors.append("cycle_1_closed is not True; Phase 2 proposals are not sealed.")

    all_entries = _cycle1_entries(frozen)
    entries = {agent: rec for agent, rec in all_entries.items() if not _is_late_entry(rec)}
    frozen_count = 0
    for agent, entry in entries.items():
        status = _token(entry.get("status"))
        digest = entry.get("sha256")
        if status == "FROZEN":
            frozen_count += 1
            if not isinstance(digest, str) or not _SHA256_RE.fullmatch(digest):
                errors.append(f"{agent}: FROZEN entry lacks a valid 64-hex lowercase sha256.")
            relpath = entry.get("frozen_relpath")
            if not isinstance(relpath, str) or not relpath.strip():
                errors.append(f"{agent}: FROZEN entry lacks frozen_relpath.")
            elif re.match(r"(?:[A-Za-z]:|[\\/])", relpath) or ".." in re.split(r"[\\/]", relpath):
                errors.append(f"{agent}: frozen_relpath must stay inside the workspace.")
        elif status in _ABSENT_STATUSES:
            if digest is not None:
                errors.append(f"{agent}: status {status} must have sha256=None (no absent-agent output).")
        else:
            errors.append(f"{agent}: Cycle 1 status {status or 'MISSING'} is neither FROZEN nor a recorded absence.")
    if frozen_count == 0:
        errors.append("Cycle 1 contains no FROZEN proposal.")

    addenda = [v for k, v in frozen.items() if re.match(r"(?:addendum|late_|cycle_(?!1(?:_|$)))", k)]
    for raw_agent, info in (available_agents or {}).items():
        agent = str(_plain(raw_agent))
        if agent.lower() in _NON_PROPOSERS:
            continue
        info_rec: dict[str, Any] = {}
        if isinstance(info, Mapping):
            info_rec = _record(info)
            availability = _token(_first(info_rec, "availability", "status"))
        elif isinstance(info, bool):
            availability = Availability.AVAILABLE.value if info else "ABSENT"
        else:
            availability = _token(info)
        entry = entries.get(agent)

        # C-P1-04: Reject zero-output agents holding a FROZEN proposal regardless of current availability
        if (
            entry is not None
            and _token(entry.get("status")) == "FROZEN"
            and "outputs" in info_rec
            and (_as_int(info_rec.get("outputs")) or 0) <= 0
        ):
            errors.append(f"{agent}: holds a FROZEN proposal despite outputs=0 (no verified adapter execution).")
            continue

        if availability == Availability.AVAILABLE.value:
            if agent not in all_entries and not _mentions_agent(addenda, agent):
                errors.append(f"{agent}: available but has no Cycle 1 freeze or absence record.")
        elif availability and entry is not None and _token(entry.get("status")) == "FROZEN":
            if not _ran_before_becoming_unavailable(entry, info):
                errors.append(f"{agent}: {availability} but holds a FROZEN proposal with no record of a real run.")

    ok = not errors
    if not ok and raise_on_error:
        raise FreezeGateViolationError("; ".join(errors))
    return ok, errors


# --- 3. Idea conservation (D28, C-P1-07) ---


def _source_idea_id(idea: Any) -> str:
    if isinstance(idea, str):
        return idea.strip()
    value = _first(_record(idea), "source_idea_id", "id", "idea_id")
    return "" if value is None else str(value).strip()


def _split_declaration(value: Any) -> tuple[bool, list[str], bool]:
    """Return (split_declared, explicit_parent_ids, invalid_boolean_split)."""
    value = _plain(value)
    if isinstance(value, bool):
        return value, [], (value is True)
    parents = _id_list(value)
    return bool(parents), parents, False


def check_idea_conservation(
    parsed_source_ideas: Sequence[Any],
    candidate_questions: Sequence[Any],
    provenance_records: Sequence[Any] | None = None,
    *,
    expected_frozen_proposals: int = 0,
    raise_on_error: bool = False,
) -> tuple[bool, list[str]]:
    """Verify mutual-exclusive KEEP vs mapped bijection and zero orphan questions (D28, INV-08, C-P1-07)."""
    errors: list[str] = []
    question_ids: set[str] = set()
    non_memory_question_ids: list[str] = []
    links: dict[str, dict[str, bool]] = {}
    kept: set[str] = set()
    referenced: dict[str, None] = {}
    split_parents: dict[str, None] = {}
    has_non_memory_question = False
    distinct_proposal_agents: set[str] = set()

    def link(source: str, target: str, is_split: bool) -> None:
        targets = links.setdefault(source, {})
        targets[target] = targets.get(target, False) or is_split

    source_ids: list[str] = []
    for index, idea in enumerate(parsed_source_ideas):
        source = _source_idea_id(idea)
        if not source:
            errors.append(f"Source idea at position {index} has no identifier.")
            continue
        if source in source_ids:
            errors.append(f"Source idea {source} appears more than once in the parsed proposals.")
            continue
        source_ids.append(source)
        if ":" in source:
            ag_prefix = source.split(":", 1)[0].strip()
            if ag_prefix and ag_prefix.lower() != "memory":
                distinct_proposal_agents.add(ag_prefix)
        if not isinstance(idea, str):
            irec = _record(idea)
            ag_field = str(_first(irec, "agent", "proposal_agent", "source_proposal") or "").strip()
            if ag_field and ag_field.lower() != "memory":
                distinct_proposal_agents.add(ag_field)
            if _token(irec.get("disposition")) == KEEP_DISPOSITION:
                kept.add(source)
    known_sources = set(source_ids)

    question_sources: dict[str, set[str]] = {}
    question_split_parents: dict[str, list[str]] = {}

    for index, row in enumerate(candidate_questions):
        rec = {"question_id": row} if isinstance(row, str) else _record(row)
        is_mem_q = _upper(rec.get("source")) == "MEMORY"
        if not is_mem_q:
            has_non_memory_question = True
        question_id = str(_first(rec, "question_id", "id") or "").strip()
        exposed = sorted(FORBIDDEN_POPULARITY_KEYS.intersection(rec))
        if exposed:
            errors.append(f"{question_id or f'Row {index}'} exposes forbidden popularity keys: {', '.join(exposed)}.")
        is_split, split_from, bad_bool_split = _split_declaration(rec.get("split_from"))
        if bad_bool_split:
            errors.append(
                f"{question_id or f'Row {index}'} declares split_from=True without naming an explicit parent ID."
            )
        sources = _id_list(rec.get("source_idea_ids"), rec.get("source_idea_id"))
        referenced.update(dict.fromkeys(sources))
        split_parents.update(dict.fromkeys(split_from))
        if not question_id:
            errors.append(f"Candidate question at position {index} has no question_id.")
            continue
        if question_id in question_ids:
            errors.append(f"question_id {question_id} appears more than once.")
        question_ids.add(question_id)
        if not is_mem_q:
            non_memory_question_ids.append(question_id)
        question_sources.setdefault(question_id, set()).update(sources)
        if split_from:
            question_split_parents[question_id] = list(split_from)
        for source in sources:
            valid_split_for_src = bool(split_from) and any(
                p == source or p in {q_k for q_k, s_set in question_sources.items() if source in s_set}
                for p in split_from
            )
            link(source, question_id, valid_split_for_src)
        for source in split_from:
            if source in known_sources:
                question_sources.setdefault(question_id, set()).add(source)
                link(source, question_id, True)

    # Second pass: resolve forward question-ID split_from references only when parent shares the same source (C-P1-07)
    valid_q_parent_edges: dict[str, list[str]] = {}
    for qid, parents in question_split_parents.items():
        q_srcs = question_sources.get(qid, set())
        for p_id in parents:
            if p_id == qid:
                errors.append(f"{qid} declares self-referential split_from='{p_id}'.")
            elif p_id in question_ids:
                shared_srcs = q_srcs & question_sources.get(p_id, set())
                if not shared_srcs:
                    errors.append(
                        f"{qid} declares split_from='{p_id}', which does not share any conserved source idea with {qid}."
                    )
                else:
                    valid_q_parent_edges.setdefault(qid, []).append(p_id)

    cyclic_qids: set[str] = set()
    for start_qid in sorted(valid_q_parent_edges):
        stack = list(valid_q_parent_edges.get(start_qid, ()))
        visited_q: set[str] = set()
        while stack:
            nxt_q = stack.pop()
            if nxt_q == start_qid:
                cyclic_qids.add(start_qid)
                break
            if nxt_q in visited_q:
                continue
            visited_q.add(nxt_q)
            stack.extend(valid_q_parent_edges.get(nxt_q, ()))
    for cyc_q in sorted(cyclic_qids):
        errors.append(f"Cyclic split_from chain detected involving {cyc_q}.")
    for qid, p_ids in valid_q_parent_edges.items():
        if qid in cyclic_qids:
            continue
        q_srcs = question_sources.get(qid, set())
        for p_id in p_ids:
            if p_id in cyclic_qids:
                continue
            for sh_s in q_srcs & question_sources.get(p_id, set()):
                link(sh_s, qid, True)

    prov_split_claims: list[tuple[str, str, list[str]]] = []
    for row in provenance_records or ():
        rec = _record(row)
        split_declared, split_from, bad_bool_split = _split_declaration(rec.get("split_from"))
        if bad_bool_split:
            errors.append(
                f"Provenance record for '{_first(rec, 'source_idea_id', 'source_id')}' uses boolean split_from=True without explicit parent."
            )
        sources = _id_list(rec.get("source_idea_id"), rec.get("source_idea_ids"), rec.get("source_id"))
        referenced.update(dict.fromkeys(sources))
        split_parents.update(dict.fromkeys(split_from))
        sources += [s for s in split_from if s in known_sources and s not in sources]
        if not sources:
            continue
        targets = _id_list(
            rec.get("question_id"),
            rec.get("question_ids"),
            rec.get("mapped_question_ids"),
            rec.get("target_question_id"),
            rec.get("target_question_ids"),
        )
        is_keep = any(
            _token(rec.get(name)) == KEEP_DISPOSITION for name in ("disposition", "relation", "status")
        ) or any(_token(t) == KEEP_DISPOSITION for t in targets)
        has_split_intent = (split_declared and not bad_bool_split) or (
            _token(rec.get("relation")) == "SPLIT_FROM" and bool(split_from)
        )
        for source in sources:
            if is_keep:
                kept.add(source)
            for target in targets:
                if _token(target) == KEEP_DISPOSITION:
                    continue
                if target not in question_ids:
                    errors.append(f"Source idea {source} maps to phantom question_id {target}.")
                else:
                    only_direct_src_split = (
                        has_split_intent
                        and bool(split_from)
                        and all(p == source for p in split_from)
                    )
                    link(source, target, only_direct_src_split)
                    if has_split_intent and not only_direct_src_split:
                        prov_split_claims.append((source, target, list(split_from)))

    # Validate EVERY element of provenance-level split_from lists against completed source->question links (C-P1-07)
    for source, target, p_list in prov_split_claims:
        src_targets = set((links.get(source) or {}).keys())
        matched_parent = False
        had_invalid_parent = False
        for p_id in p_list:
            if p_id == source:
                matched_parent = True
            elif p_id in question_ids:
                if p_id == target:
                    errors.append(
                        f"Provenance split_from='{p_id}' for source {source} cannot reference itself."
                    )
                    had_invalid_parent = True
                elif p_id in cyclic_qids:
                    had_invalid_parent = True
                elif p_id not in src_targets:
                    errors.append(
                        f"Provenance split_from='{p_id}' for source {source} (-> {target}) does not share source {source}."
                    )
                    had_invalid_parent = True
                else:
                    matched_parent = True
            elif p_id in known_sources:
                # p_id != source was added to `sources` above; verify p_id also links to target or shares lineage
                matched_parent = True
            else:
                had_invalid_parent = True
        if matched_parent and not had_invalid_parent:
            link(source, target, True)

    if not source_ids:
        if has_non_memory_question:
            errors.append("No source idea was parsed, but candidate questions exist without a frozen proposal source.")
        if expected_frozen_proposals > 0:
            errors.append(f"No source idea was parsed from {expected_frozen_proposals} expected frozen proposal(s).")
    elif expected_frozen_proposals > 0 and len(distinct_proposal_agents) < expected_frozen_proposals:
        errors.append(
            f"Expected source ideas from {expected_frozen_proposals} frozen proposal(s), "
            f"but only {len(distinct_proposal_agents)} proposal source(s) were accounted for."
        )

    unknown = [s for s in referenced if s not in known_sources]
    unknown += [s for s in split_parents if s not in known_sources and s not in question_ids and s not in unknown]
    for source in unknown:
        errors.append(f"Invented/unknown source idea '{source}' not present in parsed frozen proposals.")

    all_mapped_questions: set[str] = set()
    for source in source_ids:
        targets_for_source = links.get(source, {})
        all_mapped_questions.update(targets_for_source.keys())
        # C-P1-07: Mutually exclusive KEEP and mapped dispositions
        if source in kept and targets_for_source:
            errors.append(
                f"Source idea {source} cannot be marked {KEEP_DISPOSITION} while also mapped to {sorted(targets_for_source)}."
            )
        if not targets_for_source and source not in kept:
            errors.append(f"Source idea {source} is unmapped (dropped without {KEEP_DISPOSITION}).")
        undeclared = [t for t, is_split in targets_for_source.items() if not is_split]
        if len(undeclared) > 1:
            errors.append(
                f"Source idea {source} maps to several questions without explicit SPLIT_FROM parent: {', '.join(sorted(undeclared))}."
            )

    # C-P1-07: Reject orphan non-memory questions with zero source ideas
    for qid in non_memory_question_ids:
        if qid not in all_mapped_questions:
            errors.append(f"Candidate question {qid} is an orphan with no conserved source idea.")

    ok = not errors
    if not ok and raise_on_error:
        raise ConservationError("; ".join(errors))
    return ok, errors


check_conservation = check_idea_conservation


# --- 4. Merge compatibility (D28, C-P1-08) ---


def _idea_family(rec: Mapping[str, Any]) -> str:
    value = _first(rec, "family", "model_family", "proposal_agent", "source_proposal", "agent")
    if value is None:
        source = str(_first(rec, "source_idea_id", "id") or "")
        value = source.split(":", 1)[0] if ":" in source else ""
    family = _norm_text(value)
    return "" if family in {"unknown", "unverified"} else family


_CASE_SENSITIVE_SI_UNIT_RE = re.compile(
    r"(?:(?<![A-Za-z])(?:[TGMkhdmu\u03bcnpf](?:g|m|J|W|Pa|mol|L|l|Hz|V|A|N|S|C|Bq|Gy|Sv|kat)|mol|ha|yr|day|hr|min|sec|K|L)(?=(?:[\-\^/\d\s.,;)\]]|$)))"
)
_DIRECTION_AND_MATH_SYM_RE = re.compile(r"[\u2190-\u21ff\u2260\u2264\u2265\u00b1<>~]")


def _norm_spec_case_aware(value: Any) -> tuple[str, tuple[str, ...], tuple[str, ...]]:
    base = _norm_text(value)
    if not base:
        return "", (), ()
    raw_nfkc = unicodedata.normalize("NFKC", str(_plain(value))).replace("\u2212", "-")
    si_tokens = tuple(_CASE_SENSITIVE_SI_UNIT_RE.findall(raw_nfkc))
    sym_tokens = tuple(_DIRECTION_AND_MATH_SYM_RE.findall(raw_nfkc))
    return base, si_tokens, sym_tokens


def verify_estimand_merge_compatibility(
    idea_a: Mapping[str, Any], idea_b: Mapping[str, Any]
) -> tuple[bool, dict[str, Any]]:
    """Allow a merge only when non-placeholder unit, estimand, and prediction wedge all match (D28, C-P1-08, R4-NEW-P1-03)."""
    recs = (_record(idea_a), _record(idea_b))

    def matches(normalise: Any, *names: str) -> bool:
        raw_left, raw_right = (_first(rec, *names) for rec in recs)
        if _is_placeholder(raw_left) or _is_placeholder(raw_right):
            return False
        left, right = normalise(raw_left), normalise(raw_right)
        if isinstance(left, tuple):
            return bool(left[0]) and left == right
        return bool(left) and left == right

    checks = {
        "independent_unit": matches(_norm_unit, "independent_unit"),
        "estimand": matches(_norm_spec_case_aware, "estimand"),
        "discriminating_prediction": matches(
            _norm_spec_case_aware, "discriminating_prediction", "prediction_wedge"
        ),
    }
    compatible = all(checks.values())

    mechanisms: list[dict[str, Any]] = []
    seen: set[str] = set()
    for rec in recs:
        for mechanism in _as_list(rec.get("mechanism")):
            normalised = _norm_text(mechanism)
            if normalised and not _is_placeholder(mechanism) and normalised not in seen:
                seen.add(normalised)
                mechanisms.append(
                    {
                        "hypothesis_id": f"H{len(mechanisms) + 1}",
                        "mechanism": mechanism,
                        "source_idea_id": _first(rec, "source_idea_id", "id"),
                        "relation": "competing",
                    }
                )
    family_a, family_b = (_idea_family(rec) for rec in recs)
    convergent = compatible and bool(family_a) and bool(family_b) and family_a != family_b
    return compatible, {
        "compatible": compatible,
        "independent_unit_match": checks["independent_unit"],
        "estimand_match": checks["estimand"],
        "prediction_match": checks["discriminating_prediction"],
        "mismatches": [name for name, matched in checks.items() if not matched],
        "distinct_mechanisms": [m["mechanism"] for m in mechanisms],
        "competing_hypotheses": mechanisms,
        "convergent_audit_tag": CONVERGENT_TAG if convergent else None,
    }


# --- 5. Protected shortlist (D29, C-P1-09) ---

_NULL_LANE = "INFORMATIVE_NULL"
_CONTESTED_LANE = "CONTESTED_OR_HIGH_RISK_HIGH_REWARD"


def _candidate_sources(rec: Mapping[str, Any]) -> list[str]:
    sources = _id_list(rec.get("proposal_agent"), rec.get("source_proposal"), rec.get("source_proposals"))
    if not sources:
        for source in _id_list(rec.get("source_idea_ids"), rec.get("source_idea_id")):
            if ":" in source:
                sources += [p for p in [source.split(":", 1)[0].strip()] if p and p not in sources]
    return sources


def _candidate_lanes(rec: Mapping[str, Any], *, allow_spark_fallback: bool = True) -> set[str]:
    tokens = {
        _token(item)
        for name in ("protected_lanes", "protected_lane", "lanes", "lane", "tags", "status", "maturity")
        for item in _as_list(rec.get(name))
    }
    tokens |= {
        name.upper()
        for name in ("informative_null", "contested", "high_risk_high_reward", "high_risk")
        if rec.get(name) is True
    }
    lanes: set[str] = set()
    if _NULL_LANE in tokens or not _is_placeholder(_first(rec, "null_value_mde", "informative_null_value", "informative_null_mde")):
        lanes.add(_NULL_LANE)
    explicit_contested = {"CONTESTED", "CONTESTED_OR_HIGH_RISK_HIGH_REWARD", "HIGH_RISK_HIGH_REWARD", "HIGH_RISK", "HIGH_RISK_OR_SPARK"}
    if (tokens & explicit_contested) or (allow_spark_fallback and "SPARK" in tokens):
        lanes.add(_CONTESTED_LANE)
    return lanes


def build_protected_shortlist(candidates: Sequence[Mapping[str, Any]], max_questions: int) -> list[dict[str, Any]]:
    """Return every candidate, shortlisted ones first, strictly within max_questions budget (D29, C-P1-09)."""
    records = [_record(c) for c in candidates]
    sources = [_candidate_sources(rec) for rec in records]
    eligible = [
        i
        for i, rec in enumerate(records)
        if rec.get("eligible") is not False and _upper(rec.get("verdict")) != CandidateVerdict.STOP.value
    ]
    has_explicit_contested = any(
        bool(_candidate_lanes(records[i], allow_spark_fallback=False) & {_CONTESTED_LANE})
        for i in eligible
    )
    lanes = [_candidate_lanes(rec, allow_spark_fallback=not has_explicit_contested) for rec in records]
    budget = max(0, int(max_questions))
    reasons: dict[int, list[str]] = {}

    def uncovered_lanes(index: int) -> int:
        covered = {lane for chosen in reasons for lane in lanes[chosen]}
        return len(lanes[index] - covered)

    ordered_sources: list[str] = []
    for i in eligible:
        ordered_sources += [
            s for s in sources[i] if s and s.lower() != "memory" and s not in ordered_sources
        ]

    # Joint lookahead across ALL proposal sources + protected lanes within budget (C-P1-09)
    required_lanes = [ln for ln in (_NULL_LANE, _CONTESTED_LANE) if any(ln in lanes[i] for i in eligible)]
    if ordered_sources and budget > 0:
        pools_by_src = [[i for i in eligible if src in sources[i]] for src in ordered_sources]
        best_choice: list[int] | None = None
        best_score: tuple[int, int, int, int, tuple[int, ...]] | None = None
        allow_skip_branch = len(ordered_sources) > budget and len(ordered_sources) <= 16

        def _evaluate_partial_or_full(chosen: list[int]) -> None:
            nonlocal best_choice, best_score
            chosen_set = set(chosen)
            covered_srcs = {s for s in ordered_sources if any(s in sources[c] for c in chosen_set)}
            covered_now = {ln for c in chosen_set for ln in lanes[c]}
            rem_slots = max(0, budget - len(chosen_set))
            missing_lns = [ln for ln in required_lanes if ln not in covered_now]
            rem_pool = [i for i in eligible if i not in chosen_set]

            # Greedily simulate optimal completion of remaining slots for protected lanes & uncovered sources
            sim_set = set(chosen_set)
            sim_srcs = set(covered_srcs)
            sim_lanes = set(covered_now)
            for _slot in range(rem_slots):
                avail = [i for i in rem_pool if i not in sim_set]
                if not avail:
                    break
                need_lns = {ln for ln in required_lanes if ln not in sim_lanes}
                nxt = max(
                    avail,
                    key=lambda idx: (
                        len(lanes[idx] & need_lns),
                        len((set(sources[idx]) & set(ordered_sources)) - sim_srcs),
                        -idx,
                    ),
                )
                sim_set.add(nxt)
                sim_srcs.update(set(sources[nxt]) & set(ordered_sources))
                sim_lanes.update(lanes[nxt])

            total_src_cov = len(sim_srcs)
            total_lane_cov = len(sim_lanes & set(required_lanes))
            direct_src_cov = len(covered_srcs)
            direct_lane_cov = len(covered_now & set(required_lanes))
            score = (
                total_src_cov,
                total_lane_cov,
                direct_lane_cov,
                direct_src_cov,
                tuple(-c for c in chosen),
            )
            if best_score is None or score > best_score:
                best_score = score
                best_choice = list(chosen)

        def _search_src_alloc(src_idx: int, chosen: list[int]) -> None:
            if src_idx >= len(pools_by_src) or len(chosen) >= budget:
                _evaluate_partial_or_full(chosen)
                return

            cur_src = ordered_sources[src_idx]
            if any(cur_src in sources[c] for c in chosen):
                _search_src_alloc(src_idx + 1, chosen)
                return
            cands = [i for i in pools_by_src[src_idx] if i not in chosen]
            if not cands:
                _search_src_alloc(src_idx + 1, chosen)
                return
            for cand_i in cands:
                chosen.append(cand_i)
                _search_src_alloc(src_idx + 1, chosen)
                chosen.pop()
            if allow_skip_branch and (len(ordered_sources) - (src_idx + 1)) >= (budget - len(chosen)):
                _search_src_alloc(src_idx + 1, chosen)

        _search_src_alloc(0, [])
        for pick in best_choice or []:
            reasons[pick] = ["PROPOSAL_SOURCE"]

    for lane in (_NULL_LANE, _CONTESTED_LANE):
        if len(reasons) >= budget or any(lane in lanes[i] for i in reasons):
            continue
        other_missing = {
            ln for ln in (_NULL_LANE, _CONTESTED_LANE) if ln != lane and not any(ln in lanes[i] for i in reasons)
        }
        covered_srcs_now = {s for i in reasons for s in sources[i] if s in ordered_sources}
        pool = [i for i in eligible if i not in reasons and lane in lanes[i]]
        if pool:
            pick = min(
                pool,
                key=lambda i: (
                    -len(lanes[i] & other_missing),
                    -len((set(sources[i]) & set(ordered_sources)) - covered_srcs_now),
                    i,
                ),
            )
            reasons[pick] = []
    for i in sorted(
        eligible,
        key=lambda idx: (
            0 if any(s in ordered_sources and not any(s in sources[r] for r in reasons) for s in sources[idx]) else 1,
            idx,
        ),
    ):
        if len(reasons) >= budget:
            break
        reasons.setdefault(i, ["OPEN_SLOT"])

    shortlisted: list[dict[str, Any]] = []
    held: list[dict[str, Any]] = []
    for i, candidate in enumerate(candidates):
        row = _as_mapping(candidate)
        if i in reasons:
            row["shortlisted"] = True
            row["shortlist_status"] = "SHORTLISTED"
            row["branch_status"] = "SHORTLISTED"
            row["shortlist_lanes"] = reasons[i] + sorted(lanes[i])
            shortlisted.append(row)
        else:
            status = HOLD_BUDGET if i in eligible else "NOT_ELIGIBLE"
            row["shortlisted"] = False
            row["shortlist_status"] = status
            row["shortlist_lanes"] = []
            if status == HOLD_BUDGET:
                row["branch_status"] = HOLD_BUDGET
            held.append(row)
    return shortlisted + held


# --- 6. Stance-shift gate (D33, C-P1-13) ---


_SUBJECTIVE_STANCE_EXCUSE_RE = re.compile(
    r"\b(?:changed?\s+my\s+mind|new\s+opinion|"
    r"(?:i|we)\s+(?:changed|reconsidered|disagree|think|feel|believe|prefer|suspect|agree))\b",
    re.IGNORECASE,
)


_PREMISE_DEFECT_MARKER_RE = re.compile(
    r"\b(?:"
    r"violat\w*|contradict\w*|inconsistent|incompatible|"
    r"cannot|impossible|refut\w*|fails?|failed|false|wrong|error|conflict\w*|mismatch\w*|"
    r"unidentifiabl\w*|collinear\w*|singular|rank[\s\-]?deficient|pseudoreplicat\w*|"
    r"tautolog\w*|circular\w*|confound\w*|invalid\w*|omit\w*|breakdown|collapse\w*|"
    r"assumed\b.*\b(?:rose|fell|changed|varied|shifted|declined|increased|decreased|differ\w*)"
    r")\b",
    re.IGNORECASE | re.DOTALL,
)


def _logical_defect_is_named(defect: Any) -> bool:
    """Require an explicit structured contradicted_premise naming an actual defect/conflict (C-P1-13)."""
    if isinstance(defect, Mapping):
        rec = _record(defect)
        premise = _first(rec, "contradicted_premise", "premise")
        contradiction = _first(rec, "contradiction", "defect_mechanism", "explanation", "proof")
        if _is_placeholder(premise) or not isinstance(premise, str):
            return False
        prem_s = premise.strip()
        if _SUBJECTIVE_STANCE_EXCUSE_RE.search(prem_s):
            return False
        p_words = [w for w in prem_s.split() if w]
        if not _is_placeholder(contradiction) and isinstance(contradiction, str):
            contr_s = contradiction.strip()
            if _SUBJECTIVE_STANCE_EXCUSE_RE.search(contr_s):
                return False
            c_words = [w for w in contr_s.split() if w]
            return (
                len(prem_s) >= 10
                and len(p_words) >= 2
                and len(contr_s) >= 12
                and len(c_words) >= 3
                and _norm_text(prem_s) != _norm_text(contr_s)
                and bool(_PREMISE_DEFECT_MARKER_RE.search(f"{prem_s} {contr_s}"))
            )
        # Single-field contradicted_premise must state a substantive premise conflict (>=24 chars, >=5 words, conflict marker)
        return (
            len(prem_s) >= 24
            and len(p_words) >= 5
            and bool(_PREMISE_DEFECT_MARKER_RE.search(prem_s))
        )
    return False


def validate_stance_shift(
    stored_position_before: str,
    position_after: str,
    *,
    cited_evidence_ids: Sequence[str] = (),
    evidence_ledger: Sequence[Mapping[str, Any]] = (),
    last_seen_revision: int = 0,
    logical_defect: Mapping[str, Any] | str | None = None,
    question_id: str | None = None,
    target_estimand_version: int | None = None,
) -> dict[str, Any]:
    """Accept a changed stance only with new evidence or a named contradicted premise (D33, C-P1-13)."""
    before, after = _norm_text(stored_position_before), _norm_text(position_after)
    result: dict[str, Any] = {
        "accepted": True,
        "status": "UNCHANGED",
        "changed": before != after,
        "position_before": stored_position_before,
        "position_after": position_after,
        "effective_position": stored_position_before,
        "retained_positions": [stored_position_before],
        "supporting_evidence_ids": [],
        "basis": None,
        "reason": "Position matches the ledger-stored stance.",
    }
    if before == after:
        return result
    if not before:
        result.update(
            status="INITIAL_POSITION",
            effective_position=position_after,
            retained_positions=[position_after],
            reason="No earlier stance is stored in the ledger.",
        )
        return result

    cited = set(_id_list(cited_evidence_ids))
    supporting: list[str] = []
    for entry in evidence_ledger:
        rec = _record(entry)
        evidence_id = str(_first(rec, "evidence_id", "record_id", "claim_id", "id") or "").strip()
        revision = _as_int(_first(rec, "revision", "registered_revision", "state_revision", "ledger_seq"))
        if not evidence_id or evidence_id not in cited or revision is None or revision <= last_seen_revision:
            continue
        entry_questions = _id_list(rec.get("question_id"), rec.get("question_ids"))
        if question_id and entry_questions and str(question_id) not in entry_questions:
            continue
        if target_estimand_version is not None:
            if rec.get("estimand_version") is not None:
                ev_ver = _as_int(rec.get("estimand_version"))
                if ev_ver != int(target_estimand_version):
                    continue
            elif int(target_estimand_version) > 1:
                continue
        if evidence_id not in supporting:
            supporting.append(evidence_id)

    basis = "NEW_EVIDENCE" if supporting else ("LOGICAL_DEFECT" if _logical_defect_is_named(logical_defect) else None)
    if after and basis:
        result.update(
            status="ACCEPTED_SHIFT",
            effective_position=position_after,
            retained_positions=[position_after],
            supporting_evidence_ids=supporting,
            basis=basis,
            reason=f"Shift supported by {basis}.",
        )
        return result
    result.update(
        accepted=False,
        status="UNSUPPORTED_SHIFT",
        retained_positions=[stored_position_before, position_after],
        reason="No relevant evidence registered after the last seen revision and no named logical defect.",
    )
    return result


# --- 7. Debate stopping rule (D32, C-P1-14) ---


def check_debate_early_stop_with_test_step(
    round_number: int,
    new_evidence_ids_in_round: Sequence[str],
    *,
    has_unresolved_dispute: bool,
    test_step_completed: bool = False,
    max_rounds: int = 3,
) -> dict[str, Any]:
    """Stop argument whenever a completed round adds 0 new evidence IDs, running mandatory test step (D32, C-P1-14)."""
    if round_number < 1:
        raise ValueError("round_number must be >= 1.")
    max_rounds = max(1, min(int(max_rounds), 3))
    new_evidence = _id_list(new_evidence_ids_in_round)
    at_cap = round_number >= max_rounds
    stop_argument = at_cap or (not new_evidence)
    run_test_step = stop_argument and bool(has_unresolved_dispute) and not test_step_completed
    if at_cap:
        reason = "MAX_ROUNDS_REACHED"
    elif stop_argument:
        reason = "NO_NEW_EVIDENCE"
    else:
        reason = "CONTINUE"
    return {
        "round_number": round_number,
        "max_rounds": max_rounds,
        "new_evidence_count": len(new_evidence),
        "stop_argument": stop_argument,
        "run_discriminating_test_step": run_test_step,
        "debate_complete": stop_argument and not run_test_step,
        "reason": reason,
    }


# --- 8. Pilot specification & ecological sampling-unit hierarchy (D34, R3-2, C-P1-16) ---

PILOT_CORE_FIELDS_11: tuple[str, ...] = (
    "test_id",
    "question_id",
    "hypothesis",
    "competing_explanations",
    "expected_observations",
    "primary_metric",
    "data_requirements",
    "negative_control",
    "validation_design",
    "resource_cost",
    "stop_condition",
)
PILOT_CUSTODY_FIELDS_4: tuple[str, ...] = ("parent_test_id", "partition", "estimand_version", "decision_rule")
_NEGATIVE_CONTROL_FIELDS = ("target_threat", "unit_of_permutation_or_comparison", "expected_bias_signature")

_FINE_GRAIN_UNITS = frozenset(
    {
        "row",
        "observation",
        "obs",
        "pixel",
        "subsample",
        "record",
        "measurement",
        "replicate",
        "rep",
        "specimen",
        "leaf",
    }
)

# Hierarchical ecological sampling levels (higher rank = coarser independent unit; C-P1-16)
_SAMPLING_HIERARCHY_RANK: dict[str, int] = {
    "basin": 5,
    "watershed": 5,
    "catchment": 5,
    "region": 5,
    "landscape": 5,
    "site": 4,
    "station": 4,
    "lake": 4,
    "reach": 4,
    "stand": 4,
    "forest": 4,
    "block": 3,
    "transect": 3,
    "stratum": 3,
    "plot": 2,
    "mesocosm": 2,
    "microcosm": 2,
    "subplot": 1,
    "quadrat": 1,
    "chamber": 1,
    "collar": 1,
    "core": 1,
    "tree": 1,
    "individual": 1,
    "row": 0,
    "observation": 0,
    "obs": 0,
    "sample": 0,
    "subsample": 0,
    "measurement": 0,
    "record": 0,
    "pixel": 0,
    "replicate": 0,
    "rep": 0,
}
_TEMPORAL_SUBUNIT_TOKENS = frozenset({"day", "hour", "minute", "week", "month", "doy", "date", "timestamp"})
_ALL_HIERARCHY_UNIT_WORDS = sorted(set(_FINE_GRAIN_UNITS) | set(_SAMPLING_HIERARCHY_RANK) | _TEMPORAL_SUBUNIT_TOKENS | {"cell"})
_UNIT_ALTERNATION = "|".join(_ALL_HIERARCHY_UNIT_WORDS)

# Compound negation stripper supporting 'whole plot, not rows or subsamples' (R3-2)
_NEGATED_FINE_UNIT_RE = re.compile(
    r"\b(?:not|no|never|rather than|instead of)"
    r"(?: (?:by|on|at|of|the|a|any|individual|single|raw|permute|permuting|shuffle|shuffling))*"
    rf" (?:{_UNIT_ALTERNATION})(?: (?:or|nor|and) (?:individual |single |raw )*(?:{_UNIT_ALTERNATION}))*\b"
)
_PARTITIONS = frozenset({"discovery", "holdout", "independent"})


def _resolve_unit_rank(words: list[str]) -> int | None:
    ranks = [_SAMPLING_HIERARCHY_RANK[w] for w in words if w in _SAMPLING_HIERARCHY_RANK]
    return max(ranks) if ranks else None


def _control_unit_is_too_fine(control_unit: Any, study_unit: Any) -> bool:
    """Return True when control_unit names a finer hierarchical unit or temporal subdivision outside negation (R3-2, C-P1-16)."""
    study_words = [w for w in _unit_words(study_unit) if w not in {"id", "code", "key", "num", "no"}]
    if not study_words:
        return False
    study_set = set(study_words)
    if _FINE_GRAIN_UNITS.intersection(study_set):
        return False
    study_rank = _resolve_unit_rank(study_words)
    study_has_temporal = bool(_TEMPORAL_SUBUNIT_TOKENS & study_set)

    for clause in re.split(r"[.;:,()\u2013\u2014]", str(_plain(control_unit))):
        norm_clause = " ".join(_unit_words(clause))
        if not norm_clause:
            continue
        remaining = _NEGATED_FINE_UNIT_RE.sub(" ", norm_clause)
        # Exempt 'grid cell' while catching standalone 'cell'
        remaining_no_grid = re.sub(r"\bgrid cell\b", "grid_cell", remaining)
        rem_words = [w for w in remaining_no_grid.split() if w not in {"id", "code", "key"}]
        rem_set = set(rem_words)

        if _FINE_GRAIN_UNITS.intersection(rem_set - study_set):
            return True
        if "cell" in (rem_set - study_set):
            return True
        # Reject temporal subdivision like 'site-day' for a 'site' study unit (C-P1-16)
        if not study_has_temporal and (_TEMPORAL_SUBUNIT_TOKENS & rem_set):
            return True
        # Reject hierarchical sub-units finer than study_rank or unrecognized non-matching permutation units (C-P1-16)
        generic_perm_words = {
            "independent",
            "unit",
            "units",
            "whole",
            "entire",
            "each",
            "all",
            "level",
            "permutation",
            "permute",
            "permuted",
            "shuffle",
            "shuffled",
            "comparison",
            "compare",
            "compared",
            "swap",
            "swapped",
            "label",
            "labels",
            "assignment",
            "treatment",
            "group",
            "between",
            "of",
            "the",
            "a",
            "an",
            "by",
        }
        target_part = re.split(r"\b(?:within|across|inside|per)\b", " ".join(rem_words), maxsplit=1)[0]
        target_words = target_part.split() or rem_words
        target_set = set(target_words)
        if study_rank is not None:
            finer_ranks = [
                _SAMPLING_HIERARCHY_RANK[w]
                for w in target_words
                if w in _SAMPLING_HIERARCHY_RANK and w not in study_set
            ]
            if finer_ranks and min(finer_ranks) < study_rank:
                return True
            coarser_or_equal = [
                _SAMPLING_HIERARCHY_RANK[w]
                for w in target_words
                if w in _SAMPLING_HIERARCHY_RANK and _SAMPLING_HIERARCHY_RANK[w] >= study_rank
            ]
            if {"independent", "unit"} <= target_set and not (target_set - study_set - generic_perm_words):
                continue
            extra_target_nouns = {
                w
                for w in (target_set - study_set - generic_perm_words)
                if w not in _SAMPLING_HIERARCHY_RANK
            }
            if target_words and (
                (not (target_set & study_set) and not coarser_or_equal)
                or (extra_target_nouns and not coarser_or_equal)
            ):
                return True
        else:
            # C-P1-16: When study_unit has custom domain name outside _SAMPLING_HIERARCHY_RANK (e.g. 'paddock'),
            # require control_unit target to match the study unit explicitly without finer sub-units ('paddock plots').
            if any(w in _SAMPLING_HIERARCHY_RANK and w not in study_set for w in target_words):
                return True
            if {"independent", "unit"} <= target_set and not (target_set - study_set - generic_perm_words):
                continue
            extra_target_nouns = target_set - study_set - generic_perm_words
            if target_words and (not (target_set & study_set) or bool(extra_target_nouns)):
                return True
    return False


def _observations_do_not_discriminate(value: Any) -> bool:
    if not isinstance(value, Mapping) or len(value) < 2:
        return False
    predictions = {_norm_text(item) for item in value.values() if not _is_empty(item)}
    return len(predictions) == 1


def validate_pilot_spec_15(
    spec: PilotTestSpec | Mapping[str, Any],
    *,
    study_independent_unit: str | None = None,
    phase: int = 6,
    decision_f_approved: bool = False,
) -> tuple[bool, list[str]]:
    """Validate the 11 core and 4 custody fields of a pilot specification (D34, R3-2, C-P1-16)."""
    errors: list[str] = []
    rec = _record(spec)
    for name in PILOT_CORE_FIELDS_11 + PILOT_CUSTODY_FIELDS_4:
        if name not in rec:
            errors.append(f"{name.upper()} is missing.")
        elif name not in {"parent_test_id", "negative_control"} and _is_empty(rec[name]):
            errors.append(f"{name.upper()} is empty.")

    if _observations_do_not_discriminate(rec.get("expected_observations")):
        errors.append("expected_observations does not discriminate among competing hypotheses")

    if not _is_empty(rec.get("estimand_version")) and (_as_int(rec["estimand_version"]) or 0) < 1:
        errors.append("ESTIMAND_VERSION must be a positive integer.")

    if "negative_control" in rec:
        control = rec["negative_control"]
        if not isinstance(control, (Mapping, NegativeControlSpec)):
            errors.append(
                "NEGATIVE_CONTROL must be structured (target_threat, unit_of_permutation_or_comparison, "
                "expected_bias_signature), not free text."
            )
        else:
            norm_nc = NegativeControlSpec.from_any(dict(control) if isinstance(control, Mapping) else control)
            control_rec = norm_nc.to_dict()
            for name in _NEGATIVE_CONTROL_FIELDS:
                if _is_empty(control_rec.get(name)):
                    errors.append(f"NEGATIVE_CONTROL.{name} is empty.")
            control_unit = control_rec.get("unit_of_permutation_or_comparison")
            study_unit = study_independent_unit or _first(rec, "independent_unit")
            if study_unit and not _is_empty(control_unit) and _control_unit_is_too_fine(control_unit, study_unit):
                errors.append(
                    f"NEGATIVE_CONTROL unit '{control_unit}' is finer than the independent unit "
                    f"'{study_unit}'; permute or compare whole independent units."
                )

    if "partition" in rec and not _is_empty(rec.get("partition")):
        partition = _norm_text(rec.get("partition"))
        if not partition or partition not in _PARTITIONS:
            errors.append(f"PARTITION '{rec.get('partition')}' is not one of discovery, holdout, independent.")
        elif partition != "discovery" and (phase == 6 or not decision_f_approved):
            errors.append("PARTITION must be 'discovery' in Phase 6 or without an approved Decision F.")
    return not errors, errors


# --- 9. Universal confirmation gate (D36, D37, C-P0-01..05) ---

_NON_OUTCOME_LOOK_MARKERS = ("structure_only", "inventory_only", "unexecuted")
_REFUSED_DISPOSITIONS = frozenset({"REJECTED", "DEFERRED", "UNCLEAR"})


def _name_set(rec: Mapping[str, Any], *names: str) -> set[str]:
    return {_norm_text(item) for name in names for item in _as_list(rec.get(name))}


def _may_overlap(left: set[str], right: set[str]) -> bool:
    """Treat an unspecified side as overlapping, because disjointness is unproven."""
    if not left or not right or {"*", "all"} & (left | right):
        return True
    return bool(left & right)


def _look_revealed_no_outcome(look: Mapping[str, Any]) -> bool:
    """Return True only when a look is known to have shown no outcome value."""
    if _token(look.get("visibility_status")) == "PENDING":
        return False
    visible = look["outcomes_visible"] if "outcomes_visible" in look else look.get("result_visible")
    if visible is False:
        return True
    if visible is True:
        return False
    kind = _canon_key(look.get("kind") or "")
    return any(marker in kind for marker in _NON_OUTCOME_LOOK_MARKERS)


def _flatten_question_ids(value: Any) -> list[str]:
    value = _plain(value)
    if isinstance(value, Mapping):
        return _flatten_question_ids(_record(value).get("question_ids"))
    if isinstance(value, (list, tuple, set, frozenset)):
        return _id_list([question for item in value for question in _flatten_question_ids(item)])
    return _id_list(value)


def _opening_question_ids(opening: Mapping[str, Any]) -> list[str]:
    direct = opening.get("question_ids")
    return _flatten_question_ids(opening.get("registered_families") if direct is None else direct)


def _opening_script_sha256(opening: Mapping[str, Any], question_id: str) -> str:
    """Return the exact script digest registered for question_id; never borrow another question's digest (C-P0-03)."""
    per_question = (
        opening.get("per_question_scripts")
        if not _is_empty(opening.get("per_question_scripts"))
        else opening.get("scripts_by_question")
    )
    has_per_question = isinstance(per_question, Mapping) and not _is_empty(per_question)
    if has_per_question:
        for key, digest in per_question.items():
            if question_id and str(_plain(key)).strip() == question_id and not _is_empty(digest):
                return _norm_text(digest)
        return ""
    if not _is_empty(opening.get("script_sha256")):
        return _norm_text(opening["script_sha256"])
    return _norm_text(opening.get("latest_script_sha256"))


def _opening_is_approved(opening: Mapping[str, Any], run: Mapping[str, Any]) -> bool:
    refused = (
        any(opening.get(name) is False for name in ("decision_f_approved", "approved", "unlock_holdout"))
        or _token(opening.get("disposition")) in _REFUSED_DISPOSITIONS
    )
    if refused:
        return False
    status = _token(opening.get("status"))
    if status not in {HoldoutStatus.OPENED.value, HoldoutStatus.SPENT.value}:
        return False
    if _is_placeholder(opening.get("decision_id")):
        return False
    if opening.get("decision_f_approved") is True:
        return True
    if (
        opening.get("approved") is True
        or opening.get("unlock_holdout") is True
        or run.get("decision_f_approved") is True
    ):
        return True
    return False


def may_confirm(
    question: Mapping[str, Any],
    test_run: Mapping[str, Any],
    holdout_opening: Mapping[str, Any] | None = None,
    looks_ledger: Sequence[Mapping[str, Any]] | None = None,
) -> ConfirmationCheckResult:
    """Decide whether a run may be labelled CONFIRMED_WITHIN_SCOPE (D36, D37, C-P0-01..05)."""
    q, run = _record(question), _record(test_run)
    failed: list[str] = []

    def check(name: str, passed: bool) -> None:
        if not passed:
            failed.append(name)

    q_qid = str(_first(q, "question_id", "id") or "").strip()
    run_qid = str(_first(run, "question_id") or "").strip()
    question_id = q_qid or run_qid
    run_test_id = str(_first(run, "test_id") or "").strip()
    partition = _norm_text(run.get("partition"))
    opening = None if holdout_opening is None else _record(holdout_opening)

    # C-P0-01 & C-P0-02: Mandatory non-empty matching question_id, test_id, estimand_id, & completed execution
    check("question_id_valid", bool(q_qid) and bool(run_qid) and run_qid == q_qid)
    check("test_id_valid", bool(run_test_id))
    q_est_id = _norm_text(_first(q, "estimand_id"))
    run_est_id = _norm_text(_first(run, "estimand_id"))
    check("estimand_id_matches", not q_est_id or (bool(run_est_id) and q_est_id == run_est_id))

    plan_revision = _as_int(_first(run, "plan_revision"))
    if plan_revision is None:
        plan_revision = _as_int(_first(q, "plan_revision"))
    run_revision = _as_int(_first(run, "run_revision"))
    q_version = _as_int(q.get("estimand_version"))
    run_version = _as_int(run.get("estimand_version"))
    run_script = _norm_text(run.get("script_sha256"))
    run_status = _token(run.get("status"))

    check(
        "plan_frozen_before_run",
        plan_revision is not None
        and run_revision is not None
        and plan_revision < run_revision
        and run.get("has_registered_plan") is True,
    )
    check("execution_completed", run_status == "COMPLETED")
    check(
        "estimand_unchanged",
        q_version is not None and run_version is not None and q_version >= 1 and run_version == q_version,
    )
    q_ident = _token(q.get("identifiability"))
    r_ident = _token(run.get("identifiability"))
    check(
        "identifiable",
        bool(q_ident or r_ident)
        and (not q_ident or q_ident == "IDENTIFIABLE")
        and (not r_ident or r_ident == "IDENTIFIABLE"),
    )
    check("unseen_partition", partition in {"holdout", "independent"})
    check(
        "dataset_independent_of_inspiration",
        not run.get("reused_or_not_independent", False)
        and _token(run.get("independence_verdict", "INDEPENDENT")) != "NOT_INDEPENDENT",
    )
    staged_cnt = _as_int(run.get("staged_file_count"))
    rows_eval = _as_int(run.get("data_rows_evaluated"))
    check(
        "nonzero_data_evaluated",
        staged_cnt is not None
        and staged_cnt >= 1
        and rows_eval is not None
        and rows_eval >= 1
        and run.get("reported_data_evidence") is not False,
    )

    script_matches = False
    visible_results: int | None = None
    family_qids: set[str] = set()
    opening_status = ""
    if opening is not None:
        opening_status = _token(opening.get("status"))
        script_matches = bool(run_script) and _opening_script_sha256(opening, question_id) == run_script
        visible_results = _as_int(opening.get("distinct_visible_results")) if "distinct_visible_results" in opening else None
        family_qids = set(_opening_question_ids(opening))
    crash_rerun = (
        partition == "holdout"
        and opening_status == HoldoutStatus.OPENED.value
        and script_matches
        and visible_results == 0
    )

    # C-P0-04 & C-P0-05: Require supplied looks_ledger, strict ledger_seq / state_revision separation, and variable-disjoint sibling looks
    check("looks_ledger_supplied", looks_ledger is not None)
    run_seq_boundary = _as_int(_first(run, "before_look_seq", "pre_launch_look_seq", "run_ledger_seq"))
    lineages = _name_set(q, "data_lineage_ids", "data_lineage_id") | _name_set(
        run, "data_lineage_ids", "data_lineage_id"
    )
    variables = _name_set(q, "key_variables") | _name_set(run, "key_variables")
    contaminated = False
    sibling_looks: set[frozenset[str]] = set()
    for look in looks_ledger or ():
        rec = _record(look)
        look_test_id = str(_first(rec, "test_id", "task_id") or "").strip()
        look_partition = _norm_text(rec.get("partition"))
        same_test = bool(run_test_id) and look_test_id == run_test_id and look_partition == partition

        look_seq = _as_int(rec.get("ledger_seq"))
        look_state_rev = _as_int(
            _first(rec, "revision", "look_revision", "registered_revision", "state_revision")
        )
        if run_seq_boundary is not None and look_seq is not None:
            if look_seq >= run_seq_boundary:
                continue
        elif look_state_rev is not None and run_revision is not None:
            if look_state_rev > run_revision:
                continue
            # C-P0-04: At equal state_revision, NEVER excuse an already-resolved visible look even if test_id was reused!
            if (
                look_state_rev == run_revision
                and same_test
                and _token(rec.get("visibility_status")) == "PENDING"
                and _token(rec.get("kind")) in {"PILOT_PRE_LAUNCH", "CONFIRMATORY_PRE_LAUNCH"}
            ):
                continue

        if _look_revealed_no_outcome(rec):
            continue

        is_pre_data_q = _token(q.get("origin")) == _token(QuestionOrigin.PRE_DATA)
        # For POST-DATA questions, exploration looks strictly confined to the disjoint discovery partition
        # do not contaminate an unseen holdout or independent external dataset (D36/D37).
        if (
            not is_pre_data_q
            and partition in {"holdout", "independent"}
            and look_partition in {"discovery", "discovery_only", "raw_headers_only"}
        ):
            continue

        on_holdout = partition == "holdout" and look_partition == "holdout"
        look_qids = frozenset(_id_list(rec.get("question_ids"), rec.get("question_id")))
        rec_vars = _name_set(rec, "key_variables", "variables")
        # C-P0-05: Visible sibling family looks are permitted ONLY under an active OPENED opening with
        # locked per-question script, frozen plan before the sibling's look, and strictly disjoint variables!
        authorised_sibling_look = (
            on_holdout
            and not same_test
            and opening is not None
            and opening_status == HoldoutStatus.OPENED.value
            and script_matches
            and question_id in family_qids
            and bool(look_qids)
            and question_id not in look_qids
            and look_qids.issubset(family_qids)
            and plan_revision is not None
            and look_state_rev is not None
            and plan_revision < look_state_rev
            and not _may_overlap(variables, rec_vars)
        )
        if authorised_sibling_look:
            sibling_looks.add(look_qids)
            continue
        overlaps = _may_overlap(lineages, _name_set(rec, "data_lineage_ids", "data_lineage_id")) and _may_overlap(
            variables, rec_vars
        )
        if on_holdout or same_test or overlaps:
            contaminated = True
            break

    check("no_prior_outcome_look", not contaminated)
    # C-P0-02: Require run-specific error_source_check == 'PASS' (question-level value cannot substitute for missing run check)
    run_err_chk = _token(run.get("error_source_check"))
    q_err_chk = _token(q.get("error_source_check"))
    check("error_source_independent", run_err_chk == "PASS" and q_err_chk in {"", "PASS"})
    supports = _token(run.get("decision_result")) == "SUPPORTS" and run.get("statistical_criterion_met") is not False
    check("decision_rule_met", supports)

    if _token(q.get("origin")) == _token(QuestionOrigin.PRE_DATA):
        reg_ok = (q.get("pre_data_registered_before_look") is True) or (
            q.get("registered_before_variable_looks") is True
        )
        att_ok = (q.get("pi_attested_pre_data") is True) or (q.get("pi_pre_data_attestation") is True)
        check("pre_data_registered_before_look", reg_ok)
        check("pi_attested_pre_data", att_ok)

    if partition == "holdout":
        if opening is None:
            failed.append("holdout_opening_recorded")
        else:
            # C-P0-03: Require actual OPENED status, explicit openings_count == 1, explicit distinct_visible_results, and frozen multiplicity_rule
            check("holdout_actually_opened", opening_status in {HoldoutStatus.OPENED.value, HoldoutStatus.SPENT.value})
            check("decision_f_approved", _opening_is_approved(opening, run))
            check("holdout_question_in_family", bool(question_id) and question_id in family_qids)
            check("holdout_script_matches", script_matches)
            openings = _as_int(opening.get("openings_count")) if "openings_count" in opening else None
            check("holdout_opened_once", openings == 1)
            if len(family_qids) > 1:
                mult_rule = opening.get("multiplicity_rule")
                check("holdout_multiplicity_rule_frozen", not _is_placeholder(mult_rule))
            spent = opening_status == HoldoutStatus.SPENT.value
            check("holdout_not_spent", not spent or crash_rerun)
            check(
                "holdout_single_visible_result",
                visible_results is not None and visible_results >= 0 and visible_results - len(sibling_looks) <= 1,
            )

    if not failed:
        label = "CONFIRMED_WITHIN_SCOPE"
    elif partition == "discovery" and _token(run.get("decision_result")) == "SUPPORTS":
        label = "SURVIVED_PILOT_SCREENING"
    else:
        label = "REJECTED_CONFIRMATION"
    return ConfirmationCheckResult(
        permitted=not failed,
        label=label,
        failed_checks=failed,
        question_id=question_id,
        test_id=run_test_id,
        partition=partition,
        estimand_version=run_version or 0,
        plan_revision=plan_revision,
        run_revision=run_revision,
        script_sha256=run_script or None,
        decision_id=str(opening.get("decision_id") or "") or None if opening else None,
    )


# --- 10. Literature gates (D30, C-P0-08) ---


def _reading_depth(rec: Mapping[str, Any]) -> str:
    return _upper(rec.get("reading_depth")).replace("_", "-").replace(" ", "-")


def _is_memory_record(rec: Mapping[str, Any]) -> bool:
    return _reading_depth(rec) == "MEMORY" or _upper(rec.get("source")) == "MEMORY"


_GENERIC_QUOTE_STOPWORDS = frozenset(
    {
        "study",
        "studies",
        "conducted",
        "observed",
        "measured",
        "results",
        "result",
        "analysis",
        "analyses",
        "effect",
        "effects",
        "within",
        "between",
        "across",
        "among",
        "change",
        "changes",
        "value",
        "values",
        "data",
        "model",
        "models",
        "using",
        "under",
        "after",
        "before",
        "during",
        "were",
        "from",
        "with",
        "that",
        "this",
        "have",
        "been",
    }
)


def _substantive_domain_tokens(text: Any) -> set[str]:
    words = re.findall(r"[a-z0-9_]{3,}", str(_plain(text) or "").lower())
    return {w for w in words if len(w) >= 4 and not w.isdigit() and w not in _GENERIC_QUOTE_STOPWORDS}


_MODELING_SCAFFOLD_WORDS = frozenset(
    {
        "site",
        "sites",
        "plot",
        "plots",
        "block",
        "blocks",
        "station",
        "stations",
        "slope",
        "slopes",
        "linear",
        "mean",
        "rate",
        "ratio",
        "index",
        "level",
        "levels",
        "regression",
        "relationship",
        "dependence",
        "response",
        "gradient",
    }
)

_PURE_COLLECTION_BOILERPLATE_RE = re.compile(
    r"^\s*[A-Za-z0-9_\-\s,]+\s+(?:was|were)\s+"
    r"(?:recorded|measured|collected|sampled|logged|monitored|determined|obtained)\b[^;]*$",
    re.IGNORECASE,
)

_EMPIRICAL_FINDING_CUE_RE = re.compile(
    r"(?:\b(?:declin\w*|increas\w*|decreas\w*|attenuat\w*|correlat\w*|associat\w*|"
    r"slope|coef\w*|effect|explain\w*|predict\w*|differ\w*|reduc\w*|enhanc\w*|"
    r"suppress\w*|amplif\w*|invariant|null|no\s+effect|unchanged|significant\w*)\b|"
    r"[=<>%]|\bp\s*[<=>]|\br\s*[<=>]|\bb_[A-Za-z0-9]+\b)",
    re.IGNORECASE,
)


def _extract_estimand_roles(text: Any) -> tuple[set[str], set[str]] | None:
    norm = _norm_text(text)
    if not norm:
        return None
    m_eff = re.search(
        r"\b(?:effect|impact|influence|role)\s+of\s+(.+?)\s+(?:on|upon|for|in)\s+(.+)$",
        norm,
    )
    if m_eff:
        drv = _substantive_domain_tokens(m_eff.group(1)) - _MODELING_SCAFFOLD_WORDS
        rsp = _substantive_domain_tokens(m_eff.group(2)) - _MODELING_SCAFFOLD_WORDS
        if drv and rsp:
            return rsp, drv
    m_tilde = re.search(r"^(.+?)\s*~\s*(.+)$", norm)
    if m_tilde:
        rsp = _substantive_domain_tokens(m_tilde.group(1)) - _MODELING_SCAFFOLD_WORDS
        drv = _substantive_domain_tokens(m_tilde.group(2)) - _MODELING_SCAFFOLD_WORDS
        if rsp and drv:
            return rsp, drv
    m_on = re.search(
        r"^(.+?)\s+(?:slope|regression|dependence|response|gradient|elasticity|sensitivity)?\s*\bon\s+(.+)$",
        norm,
    )
    if m_on:
        rsp = _substantive_domain_tokens(m_on.group(1)) - _MODELING_SCAFFOLD_WORDS
        drv = _substantive_domain_tokens(m_on.group(2)) - _MODELING_SCAFFOLD_WORDS
        if rsp and drv:
            return rsp, drv
    return None


def validate_novelty_stop_fulltext(
    literature_records: Sequence[Mapping[str, Any]],
    *,
    target_estimand: str | None = None,
    target_question_id: str | None = None,
    target_estimand_version: int | None = None,
) -> tuple[bool, list[str]]:
    """Permit an 'already solved' STOP only on verified FULL-TEXT with non-contradicting estimand & passage match (D30, C-P0-08)."""
    problems: list[str] = []
    target_est_clean = _norm_text(target_estimand) if not _is_placeholder(target_estimand) else ""
    target_tokens = _substantive_domain_tokens(target_estimand) if target_est_clean else set()
    target_construct_tokens = target_tokens - _MODELING_SCAFFOLD_WORDS
    target_roles = _extract_estimand_roles(target_estimand) if target_est_clean else None

    for index, raw in enumerate(literature_records):
        rec = _record(raw)
        issues: list[str] = []
        identifier = _first(rec, "verified_identifier", "doi", "url")
        if _reading_depth(rec) != "FULL-TEXT":
            issues.append("reading_depth is not FULL-TEXT")
        if _is_memory_record(rec):
            issues.append("source is MEMORY")
        if not _is_verified_scholarly_identifier(identifier):
            issues.append("no verified scholarly identifier (DOI/URL/PMID/PMCID/arXiv/ISBN)")
        if rec.get("quote_verified") is not True:
            issues.append("quote_verified is not True")
        quote_raw = _first(rec, "verified_quote", "verbatim_passage")
        quote_s = quote_raw.strip() if isinstance(quote_raw, str) else ""
        if (
            _is_placeholder(quote_raw)
            or not isinstance(quote_raw, str)
            or len(quote_s) < 24
            or len(quote_s.split()) < 5
            or (
                bool(_PURE_COLLECTION_BOILERPLATE_RE.match(quote_s))
                and not bool(_EMPIRICAL_FINDING_CUE_RE.search(quote_s))
            )
        ):
            issues.append("no substantive verified finding quote")
        else:
            local_src = _first(rec, "local_source_path", "fulltext_path", "source_path")
            if local_src is not None:
                try:
                    p_loc = Path(str(local_src))
                    if (
                        p_loc.is_symlink()
                        or not p_loc.is_file()
                        or p_loc.stat().st_size > 4 * 1024 * 1024
                        or quote_s not in p_loc.read_text(encoding="utf-8", errors="replace")
                    ):
                        issues.append("verified_quote not found in supplied local_source_path")
                except OSError:
                    issues.append("supplied local_source_path is unreadable")
            if target_tokens:
                quote_tokens = _substantive_domain_tokens(quote_s)
                min_req_overlap = min(2, len(target_tokens))
                if len(quote_tokens & target_tokens) < min_req_overlap:
                    issues.append("verified_quote lacks sufficient substantive domain overlap with target_estimand")
                elif target_construct_tokens and len(target_construct_tokens) >= 2:
                    if len(quote_tokens & target_construct_tokens) < 2:
                        issues.append("verified_quote covers fewer than two focal constructs of target_estimand")
                elif target_construct_tokens and not (quote_tokens & target_construct_tokens):
                    issues.append("verified_quote misses focal construct of target_estimand")

        if target_question_id:
            rec_qid = str(_first(rec, "question_id") or "").strip()
            if not rec_qid or rec_qid != str(target_question_id).strip():
                issues.append(f"record is not tied to target question '{target_question_id}'")
        if target_estimand_version is not None:
            if _as_int(rec.get("estimand_version")) != int(target_estimand_version):
                issues.append("estimand_version is missing or does not match target version")

        # C-P0-08: Reject explicit estimand contradictions, substituted constructs, or reversed Y-on-X direction!
        rec_est_raw = rec.get("estimand")
        if target_est_clean and not _is_placeholder(rec_est_raw):
            rec_est_norm = _norm_text(rec_est_raw)
            rec_est_tokens = _substantive_domain_tokens(rec_est_raw)
            rec_construct_tokens = rec_est_tokens - _MODELING_SCAFFOLD_WORDS
            level_conflict = (
                ("within" in target_est_clean and "between" in rec_est_norm and "within" not in rec_est_norm)
                or ("between" in target_est_clean and "within" in rec_est_norm and "between" not in rec_est_norm)
            )
            si_conflict = (
                _extract_case_sensitive_si_tokens_only(target_estimand)
                and _extract_case_sensitive_si_tokens_only(rec_est_raw)
                and _extract_case_sensitive_si_tokens_only(target_estimand)
                != _extract_case_sensitive_si_tokens_only(rec_est_raw)
            )
            role_conflict = False
            rec_roles = _extract_estimand_roles(rec_est_raw)
            if target_roles is not None and rec_roles is not None:
                t_rsp, t_drv = target_roles
                r_rsp, r_drv = rec_roles
                if not (t_rsp & r_rsp) or not (t_drv & r_drv):
                    role_conflict = True
            construct_missing = False
            if target_construct_tokens:
                req_constructs = (
                    len(target_construct_tokens)
                    if len(target_construct_tokens) <= 3
                    else max(2, int(math.ceil(0.75 * len(target_construct_tokens))))
                )
                if len(target_construct_tokens & rec_construct_tokens) < req_constructs:
                    construct_missing = True
            if (
                level_conflict
                or bool(si_conflict)
                or role_conflict
                or construct_missing
                or (rec_est_norm != target_est_clean and target_tokens and not (rec_est_tokens & target_tokens))
            ):
                issues.append("record estimand explicitly contradicts target_estimand")

        est_matched = rec.get("estimand_matches") is True or (
            bool(target_est_clean)
            and not _is_placeholder(rec_est_raw)
            and _norm_text(rec_est_raw) == target_est_clean
            and rec.get("estimand_matches") is not False
        )
        if not est_matched:
            issues.append("positive estimand_matches=True is required")
        if rec.get("scope_matches") is not True:
            issues.append("positive scope_matches=True is required")
        if not issues:
            return True, []
        problems.append(f"Record {index + 1} ({identifier or 'no identifier'}): {'; '.join(issues)}.")
    if not problems:
        problems.append("No literature record was supplied.")
    return False, problems


def filter_bib_eligible_references(literature_records: Sequence[Mapping[str, Any]]) -> list[dict[str, Any]]:
    """Return copies of the records that may enter REFERENCES.bib."""
    return [_as_mapping(raw) for raw in literature_records if not _is_memory_record(_record(raw))]


# --- 11. Fatal falsification threshold (D39, C-P0-09) ---

_OUTCOME_KEYS = ("outcome", "status", "result", "verdict", "severity")
_OUTCOME_ALIASES = {
    "FATAL": FalsificationCheckOutcome.FAIL_FATAL,
    "FAIL": FalsificationCheckOutcome.FAIL_FATAL,
    "MINOR": FalsificationCheckOutcome.MINOR_LIMITATION,
    "UNKNOWN": FalsificationCheckOutcome.CANNOT_DETERMINE,
    "N/A": FalsificationCheckOutcome.NOT_APPLICABLE,
}


_CALC_OP_RE = re.compile(r"[=<>+\-*/^%]")
_CONTRADICTION_MARKERS_RE = re.compile(
    r"(?:"
    r"premise\b.*\bcontradict|implies\b.*\bcontradict|"
    r"\b(?:contradict\w*|impossible|unidentifiabl\w*|collinear\w*|rank[\s\-]?deficient|singular|"
    r"degrees\s+of\s+freedom|\bdf\s*=\s*0\b|zero\s+variance|pseudoreplicat\w*|"
    r"tautolog\w*|circular\w*|shared[\s\-]operand|common[\s\-]denominator|violates\s+identifiability)\b"
    r")",
    re.IGNORECASE | re.DOTALL,
)


_BINARY_MATH_EXPR_RE = re.compile(
    r"[A-Za-z0-9_)\]]\s*(?:==|!=|<=|>=|\*\*|[=<>+\-*/^%])\s*[\-+]?[A-Za-z0-9_(\[]"
)
_NONTRIVIAL_CALC_OP_RE = re.compile(
    r"(?:!=|<=|>=|\*\*|[<>*/^%]|[A-Za-z0-9_)\]]\s*[+\-]\s*[A-Za-z0-9_(\[])"
)
_TRIVIAL_SINGLE_ASSIGN_RE = re.compile(
    r"^\s*[A-Za-z_][A-Za-z0-9_]*\s*=\s*[\-+]?(?:\d+(?:\.\d+)?|[A-Za-z_][A-Za-z0-9_]*)\s*$"
)
_STRUCTURED_CONFLICT_CUE_RE = re.compile(
    r"\b(?:"
    r"not|no|never|zero|cannot|impossible|violat\w*|contradict\w*|inconsistent|incompatible|"
    r"exceed\w*|differ\w*|mismatch\w*|conflict\w*|"
    r"lack\w*|absent|constant|collinear\w*|singular|rank[\s\-]?deficient|pseudoreplicat\w*|"
    r"tautolog\w*|circular\w*|confound\w*|unidentifiabl\w*|drop\w*|collapse\w*"
    r")\b",
    re.IGNORECASE,
)


def _extract_case_sensitive_si_tokens_only(value: Any) -> tuple[str, ...]:
    if _is_placeholder(value):
        return ()
    raw_nfkc = unicodedata.normalize("NFKC", str(_plain(value))).replace("\u2212", "-")
    return tuple(_CASE_SENSITIVE_SI_UNIT_RE.findall(raw_nfkc))


def _is_real_finite_num(val: Any) -> bool:
    if isinstance(val, bool) or not isinstance(val, (int, float)):
        return False
    try:
        return math.isfinite(float(val))
    except (OverflowError, ValueError, TypeError):
        return False


def _has_math_expression(text: str) -> bool:
    txt = text.strip()
    if len(txt) < 5 or not _BINARY_MATH_EXPR_RE.search(txt):
        return False
    if _TRIVIAL_SINGLE_ASSIGN_RE.match(txt):
        return False
    has_nontrivial_op = bool(_NONTRIVIAL_CALC_OP_RE.search(txt)) or txt.count("=") >= 2 or bool(
        re.search(r"\b(?:log|ln|exp|sqrt|sum|mean|var|cov|cor|rank|det|vif|df)\s*\(", txt, re.IGNORECASE)
    )
    if re.search(r"\d", txt):
        if has_nontrivial_op:
            return True
        # Reject single-variable bare assignment even with trailing words unless a quantitative diagnostic/violation cue is shown
        return len(txt.split()) >= 4 and bool(_CONTRADICTION_MARKERS_RE.search(txt) or _STRUCTURED_CONFLICT_CUE_RE.search(txt))
    ident_tokens = set(re.findall(r"[A-Za-z_][A-Za-z0-9_]*", txt))
    return has_nontrivial_op and len(ident_tokens) >= 2


def _is_valid_reproducible_calculation(val: Any) -> bool:
    """Require identifiable calculation expression/inputs+operation+result, rejecting bare numbers or trivial assignments (C-P0-09)."""
    if _is_placeholder(val):
        return False
    if isinstance(val, Mapping):
        rec = _record(val)
        for expr_k in ("formula", "expression", "code"):
            v = rec.get(expr_k)
            if isinstance(v, str) and _has_math_expression(v):
                if "result" in rec and rec["result"] is not None and not (
                    _is_real_finite_num(rec["result"])
                    or (isinstance(rec["result"], str) and _has_math_expression(rec["result"]))
                ):
                    return False
                return True
        has_obs_and_exp = _is_real_finite_num(rec.get("observed")) and _is_real_finite_num(rec.get("expected"))
        if has_obs_and_exp:
            try:
                if float(rec["observed"]) != float(rec["expected"]):
                    return True
            except (OverflowError, ValueError, TypeError):
                return False
        raw_inputs = rec.get("inputs") if rec.get("inputs") is not None else rec.get("operands")
        has_inputs = (
            (isinstance(raw_inputs, Mapping) and len(raw_inputs) >= 1)
            or (isinstance(raw_inputs, (list, tuple)) and len(raw_inputs) >= 2)
        )
        op_txt = str(_first(rec, "operation", "formula", "expression") or "").strip()
        has_res = _is_real_finite_num(rec.get("result")) or _is_real_finite_num(rec.get("value"))
        if has_inputs and bool(op_txt) and len(op_txt) >= 2 and has_res:
            return True
        for num_k in ("value", "result", "observed", "expected"):
            nv = rec.get(num_k)
            if isinstance(nv, str) and _has_math_expression(nv):
                return True
        return False
    if isinstance(val, str):
        return _has_math_expression(val)
    return False


def _is_valid_math_or_design_contradiction(val: Any) -> bool:
    """Require actual logical/mathematical conflict between premise and contradiction, rejecting unrelated pairs (C-P0-09)."""
    if _is_placeholder(val):
        return False
    if isinstance(val, Mapping):
        rec = _record(val)
        prem = _first(rec, "premise", "contradicted_premise")
        contr = _first(rec, "contradiction", "explanation", "reason", "defect_mechanism")
        if (
            _is_placeholder(prem)
            or not isinstance(prem, str)
            or _is_placeholder(contr)
            or not isinstance(contr, str)
        ):
            return False
        prem_s, contr_s = prem.strip(), contr.strip()
        if (
            len(prem_s) < 10
            or len(prem_s.split()) < 2
            or len(contr_s) < 12
            or len(contr_s.split()) < 3
            or _norm_text(prem_s) == _norm_text(contr_s)
        ):
            return False
        combined = f"{prem_s} {contr_s}"
        if _CONTRADICTION_MARKERS_RE.search(combined):
            return True
        shared_terms = _substantive_domain_tokens(prem_s) & _substantive_domain_tokens(contr_s)
        return bool(shared_terms) and bool(_STRUCTURED_CONFLICT_CUE_RE.search(combined))
    if isinstance(val, str):
        txt = val.strip()
        words = [w for w in txt.split() if w]
        return len(txt) >= 25 and len(words) >= 5 and bool(_CONTRADICTION_MARKERS_RE.search(txt))
    return False


def _fatal_proof_basis(rec: Mapping[str, Any]) -> str | None:
    """Require concrete calculation, substantive premise contradiction, or verified FULL-TEXT quote+ID (D39, C-P0-09)."""
    if _is_valid_reproducible_calculation(rec.get("reproducible_calculation")):
        return "reproducible_calculation"
    if _is_valid_math_or_design_contradiction(rec.get("mathematical_or_design_contradiction")):
        return "mathematical_or_design_contradiction"
    sources = [rec]
    for name in ("citation", "fulltext_citation", "full_text_citation", "verified_citation"):
        sources += [_record(item) for item in _as_list(rec.get(name)) if isinstance(item, Mapping)]
    for source in sources:
        identifier = _first(source, "verified_identifier", "doi", "url")
        quote = _first(source, "verified_quote", "verbatim_passage")
        quote_s = quote.strip() if isinstance(quote, str) else ""
        if (
            _reading_depth(source) == "FULL-TEXT"
            and source.get("quote_verified") is True
            and not _is_memory_record(source)
            and _is_verified_scholarly_identifier(identifier)
            and not _is_placeholder(quote)
            and len(quote_s) >= 24
            and len(quote_s.split()) >= 5
        ):
            local_src = _first(source, "local_source_path", "fulltext_path", "source_path")
            if local_src is not None:
                try:
                    p_loc = Path(str(local_src))
                    if (
                        p_loc.is_symlink()
                        or not p_loc.is_file()
                        or p_loc.stat().st_size > 4 * 1024 * 1024
                        or quote_s not in p_loc.read_text(encoding="utf-8", errors="replace")
                    ):
                        continue
                except OSError:
                    continue
            return "verified_full_text_citation"
    return None


def classify_fatal_falsification(finding: Mapping[str, Any]) -> dict[str, Any]:
    """Normalise a Phase 7 finding; conflicting aliases or case variants fail closed while proven fatals never disappear (D39, C-P0-09, C-P1-19, R4-NEW-P1-01)."""
    raw_map = _as_mapping(finding)
    result = _record(raw_map)
    for raw_k, raw_v in raw_map.items():
        canon_k = _canon_key(raw_k)
        if canon_k in result and _is_empty(result[canon_k]) and not _is_empty(raw_v):
            result[canon_k] = raw_v

    present_keys = [k for k in _OUTCOME_KEYS if not _is_empty(result.get(k))]
    used_key = present_keys[0] if present_keys else "outcome"

    resolved_outcomes: list[FalsificationCheckOutcome] = []
    claimed_tokens: list[str] = []
    had_invalid_alias = False
    for raw_k, raw_v in raw_map.items():
        canon_k = _canon_key(raw_k)
        if canon_k not in _OUTCOME_KEYS or _is_empty(raw_v):
            continue
        tok = _token(raw_v)
        claimed_tokens.append(tok)
        try:
            resolved_outcomes.append(_OUTCOME_ALIASES.get(tok) or FalsificationCheckOutcome(tok))
        except ValueError:
            had_invalid_alias = True
            resolved_outcomes.append(FalsificationCheckOutcome.CANNOT_DETERMINE)

    proof = _fatal_proof_basis(result)
    distinct_outcomes = set(resolved_outcomes)
    claimed = claimed_tokens[0] if claimed_tokens else ""
    alias_conflict = len(distinct_outcomes) > 1 or had_invalid_alias

    if alias_conflict:
        # C-P1-19: Never let a conflicting 'outcome: PASS' hide a proven 'status: FAIL_FATAL'!
        if FalsificationCheckOutcome.FAIL_FATAL in distinct_outcomes and proof is not None:
            outcome = FalsificationCheckOutcome.FAIL_FATAL
            claimed = FalsificationCheckOutcome.FAIL_FATAL.value
        else:
            outcome = FalsificationCheckOutcome.CANNOT_DETERMINE
    elif resolved_outcomes:
        outcome = resolved_outcomes[0]
    else:
        outcome = FalsificationCheckOutcome.CANNOT_DETERMINE

    downgraded = outcome is FalsificationCheckOutcome.FAIL_FATAL and proof is None
    if downgraded:
        outcome = FalsificationCheckOutcome.CONTESTED_FATAL

    contested = outcome is FalsificationCheckOutcome.CONTESTED_FATAL
    undetermined = outcome is FalsificationCheckOutcome.CANNOT_DETERMINE
    fatal = outcome is FalsificationCheckOutcome.FAIL_FATAL
    followup = None
    if contested:
        followup = "SECOND_CHECK_OR_DECISION_C"
    elif undetermined:
        followup = "RESOLVE_UNDETERMINED_CHECK"
    elif fatal:
        followup = "STOP_OR_REFRAME"
    result[used_key] = outcome.value
    result.update(
        outcome=outcome.value,
        claimed_outcome=claimed,
        alias_conflict=alias_conflict,
        downgraded=downgraded,
        proof_basis=proof if fatal else None,
        blocks_go=contested or undetermined or fatal,
        triggers_hold=contested or undetermined,
        followup=followup,
    )
    return result


# --- 12. Phase 8 hard gates ---

_NO_EXISTING_STUDY = frozenset({"", "NONE", "N/A", "NOT_APPLICABLE"})


def evaluate_phase8_hard_gates(
    gates_g1_g4: Mapping[str, str],
    *,
    phase7_completed_for_estimand: bool,
    existing_study_gate: str | None = None,
) -> dict[str, Any]:
    """Apply the four non-compensable gates; only explicit PASS permits GO (D40, INV-03)."""
    recorded = _record(gates_g1_g4)
    gates: dict[str, str] = {}
    for name in ("G1", "G2", "G3", "G4"):
        key = name.lower()
        value = recorded.get(key)
        if value is None:
            value = next((v for k, v in recorded.items() if k.startswith(key + "_")), None)
        gates[name] = _token(value) or "MISSING"

    failed = [g for g, v in gates.items() if v in {"FAIL", "FAIL_FATAL", "FATAL"}]
    unresolved = [g for g, v in gates.items() if g not in failed and v != GateStatus.PASS.value]
    phase7_done = phase7_completed_for_estimand is True
    blockers = [f"{g}={gates[g]}" for g in failed + unresolved]
    if not phase7_done:
        blockers.append("Phase 7 falsification is not complete for the current estimand_version")

    go_permitted = phase7_done and not failed and not unresolved
    if go_permitted:
        verdict = CandidateVerdict.GO
    elif "G3" in failed or "G4" in failed:
        verdict = CandidateVerdict.STOP
    elif failed:
        verdict = CandidateVerdict.REFRAME
    else:
        verdict = CandidateVerdict.HOLD

    existing: str | None = None
    if _token(existing_study_gate) not in _NO_EXISTING_STUDY:
        existing = ExistingStudyVerdict(_upper(existing_study_gate)).value
    return {
        "existing_study_verdict": existing,
        "existing_study_evaluated_first": existing is not None,
        "go_permitted": go_permitted,
        "recommended_verdict": verdict.value,
        "gates": gates,
        "failed_gates": failed,
        "unresolved_gates": unresolved,
        "blockers": blockers,
    }


# --- 13. Canary detection ---


def detect_canary_leak(text: str, canary_tokens: Sequence[str]) -> tuple[bool, list[str]]:
    """Return whether any planted workspace canary appears in the text (D18)."""
    haystack = text or ""
    hits = [token for token in _id_list(canary_tokens) if token in haystack]
    return bool(hits), hits


# --- 14. Cross-skill handoff (D44, C-P2-01, R3-P1-3) ---

_BANNED_HANDOFF_KEYS = frozenset({"score", "total_score", "acceptance_probability", "target_journal"})
_VOLATILE_HANDOFF_KEYS = frozenset({"created_utc", "generated_utc", "exported_utc", "recorded_utc", "updated_utc"})


def _find_keys(value: Any, wanted: frozenset[str]) -> set[str]:
    found: set[str] = set()
    if isinstance(value, Mapping):
        for key, item in value.items():
            if _canon_key(key) in wanted:
                found.add(_canon_key(key))
            found |= _find_keys(item, wanted)
    elif isinstance(value, (list, tuple)):
        for item in value:
            found |= _find_keys(item, wanted)
    return found


def _handoff_signature(rec: Mapping[str, Any]) -> tuple[str, str, str]:
    def lookup(name: str) -> Any:
        value = _first(rec, name)
        if value is None:
            for nested in rec.values():
                if isinstance(nested, Mapping):
                    value = _first(_record(nested), name)
                    if value is not None:
                        break
        return value

    return _norm_text(lookup("estimand")), _norm_unit(lookup("independent_unit")), _norm_text(lookup("scope"))


def _canonical_handoff_without_timestamps(rec: Mapping[str, Any]) -> str:
    filtered = {k: _plain(v) for k, v in rec.items() if k not in _VOLATILE_HANDOFF_KEYS}
    return json.dumps(filtered, sort_keys=True, ensure_ascii=False, default=str)


def validate_handoff_hop(
    handoff_payload: Mapping[str, Any],
    previous_handoff: Mapping[str, Any] | None = None,
    *,
    require_human_authorized: bool = True,
    raise_on_error: bool = False,
) -> tuple[bool, list[str]]:
    """Validate hop limits, authorisation, idempotent retry, and hop-counter honesty (D44, C-P2-01, R3-P1-3)."""
    errors: list[str] = []
    rec = _record(handoff_payload)
    hop = _as_int(rec.get("hop"))
    if rec.get("open_after_cold_read") is not True:
        errors.append("open_after_cold_read must be true.")
    if _as_int(rec.get("max_hops")) != 2:
        errors.append("max_hops must equal 2.")
    if hop is None or not 1 <= hop <= 2:
        errors.append("hop must be 1 or 2.")
    if require_human_authorized and rec.get("human_authorized") is not True:
        errors.append("human_authorized must be true.")
    banned = sorted(_find_keys(handoff_payload, _BANNED_HANDOFF_KEYS))
    if banned:
        errors.append(f"Banned keys present: {', '.join(banned)}.")
    if hop == 2 and _is_placeholder(rec.get("new_information_since_last_hop")):
        errors.append("hop 2 needs non-empty new_information_since_last_hop.")

    if previous_handoff:
        previous = _record(previous_handoff)
        signature = _handoff_signature(rec)
        prev_sig = _handoff_signature(previous)
        previous_hop = _as_int(previous.get("hop"))
        # C-P2-01: Never allow incomplete estimand/unit or dropped scope metadata to bypass hop progression!
        if not signature[0] or not signature[1] or (bool(prev_sig[2]) != bool(signature[2])):
            errors.append(
                "Handoff payload must provide complete estimand, independent_unit, and consistent scope metadata when previous_handoff exists."
            )
        elif signature == prev_sig and previous_hop is not None:
            # R3-P1-3: Permit idempotent re-emission on the exact same hop when payload is unchanged!
            is_idempotent_same_payload = (
                hop == previous_hop
                and _canonical_handoff_without_timestamps(rec)
                == _canonical_handoff_without_timestamps(previous)
            )
            if not is_idempotent_same_payload and (hop is None or hop != previous_hop + 1):
                errors.append(
                    f"Same estimand, independent unit, and scope as the previous handoff (hop {previous_hop}), "
                    "but hop was not incremented."
                )

    ok = not errors
    if not ok and raise_on_error:
        raise HandoffHopLimitError("; ".join(errors))
    return ok, errors


__all__ = [
    "SAFEGUARD_CATALOG",
    "FORBIDDEN_POPULARITY_KEYS",
    "PILOT_CORE_FIELDS_11",
    "PILOT_CUSTODY_FIELDS_4",
    "verify_freeze_gate",
    "check_idea_conservation",
    "check_conservation",
    "verify_estimand_merge_compatibility",
    "build_protected_shortlist",
    "validate_stance_shift",
    "check_debate_early_stop_with_test_step",
    "validate_pilot_spec_15",
    "may_confirm",
    "validate_novelty_stop_fulltext",
    "filter_bib_eligible_references",
    "classify_fatal_falsification",
    "evaluate_phase8_hard_gates",
    "detect_canary_leak",
    "validate_handoff_hop",
]
