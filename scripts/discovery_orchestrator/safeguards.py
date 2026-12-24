"""Deterministic epistemic safeguards for Layer 2 orchestration.

Every function here is a pure validator: it reads plain mappings or shared
dataclasses, returns an explicit verdict with reasons, and never makes a
scientific judgement of its own. Missing evidence fails closed.
"""

from __future__ import annotations

import json
import re
import unicodedata
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import asdict, is_dataclass
from enum import Enum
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
_PLACEHOLDERS = frozenset({"", "none", "null", "n/a", "na", "unknown", "tbd", "todo", "-"})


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


# --- 2. Freeze gate ---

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
    if isinstance(info, Mapping) and (_as_int(_record(info).get("outputs")) or 0) > 0:
        return True
    return _first(entry, "independence_record", "raw_log_relpath", "reported_model", "frozen_utc") is not None


def verify_freeze_gate(
    frozen_proposals: Mapping[str, Any],
    available_agents: Mapping[str, Any] | None = None,
    *,
    raise_on_error: bool = False,
) -> tuple[bool, list[str]]:
    """Verify that Cycle 1 is closed and intact before any Phase 3+ work (D27).

    Late or addendum entries are outside Cycle 1 and never affect the result.
    An agent that is unavailable now may keep its frozen proposal only if the
    record shows that it really ran before it became unavailable.
    """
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
        if isinstance(info, Mapping):
            info_rec = _record(info)
            availability = _token(_first(info_rec, "availability", "status"))
        elif isinstance(info, bool):
            availability = Availability.AVAILABLE.value if info else "ABSENT"
        else:
            availability = _token(info)
        entry = entries.get(agent)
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


# --- 3. Idea conservation ---


def _source_idea_id(idea: Any) -> str:
    if isinstance(idea, str):
        return idea.strip()
    value = _first(_record(idea), "source_idea_id", "id", "idea_id")
    return "" if value is None else str(value).strip()


def _split_declaration(value: Any) -> tuple[bool, list[str]]:
    """Return whether a split is declared, and the parent IDs it names."""
    value = _plain(value)
    if isinstance(value, bool):
        return value, []
    parents = _id_list(value)
    return bool(parents), parents


def check_idea_conservation(
    parsed_source_ideas: Sequence[Any],
    candidate_questions: Sequence[Any],
    provenance_records: Sequence[Any] | None = None,
    *,
    expected_frozen_proposals: int = 0,
    raise_on_error: bool = False,
) -> tuple[bool, list[str]]:
    """Verify that source ideas and questions map onto each other (D28, INV-04, INV-08).

    Every parsed idea must be accounted for, and every referenced idea must
    exist in the parsed frozen proposals. ``split_from`` may also name another
    listed question, because that is question lineage rather than a source.
    """
    errors: list[str] = []
    question_ids: set[str] = set()
    links: dict[str, dict[str, bool]] = {}
    kept: set[str] = set()
    referenced: dict[str, None] = {}
    split_parents: dict[str, None] = {}
    has_non_memory_question = False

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
        if not isinstance(idea, str) and _token(_record(idea).get("disposition")) == KEEP_DISPOSITION:
            kept.add(source)
    known_sources = set(source_ids)

    for index, row in enumerate(candidate_questions):
        rec = {"question_id": row} if isinstance(row, str) else _record(row)
        if _upper(rec.get("source")) != "MEMORY":
            has_non_memory_question = True
        question_id = str(_first(rec, "question_id", "id") or "").strip()
        exposed = sorted(FORBIDDEN_POPULARITY_KEYS.intersection(rec))
        if exposed:
            errors.append(f"{question_id or f'Row {index}'} exposes forbidden popularity keys: {', '.join(exposed)}.")
        is_split, split_from = _split_declaration(rec.get("split_from"))
        sources = _id_list(rec.get("source_idea_ids"), rec.get("source_idea_id"))
        referenced.update(dict.fromkeys(sources))
        split_parents.update(dict.fromkeys(split_from))
        if not question_id:
            errors.append(f"Candidate question at position {index} has no question_id.")
            continue
        if question_id in question_ids:
            errors.append(f"question_id {question_id} appears more than once.")
        question_ids.add(question_id)
        for source in sources:
            link(source, question_id, is_split)
        for source in split_from:
            if source in known_sources:
                link(source, question_id, True)

    for row in provenance_records or ():
        rec = _record(row)
        split_declared, split_from = _split_declaration(rec.get("split_from"))
        sources = _id_list(rec.get("source_idea_id"), rec.get("source_idea_ids"))
        referenced.update(dict.fromkeys(sources))
        split_parents.update(dict.fromkeys(split_from))
        sources += [s for s in split_from if s in known_sources and s not in sources]
        if not sources:
            continue
        targets = _id_list(
            rec.get("question_id"),
            rec.get("question_ids"),
            rec.get("target_question_id"),
            rec.get("target_question_ids"),
        )
        is_keep = any(
            _token(rec.get(name)) == KEEP_DISPOSITION for name in ("disposition", "relation", "status")
        ) or any(_token(t) == KEEP_DISPOSITION for t in targets)
        is_split = split_declared or _token(rec.get("relation")) == "SPLIT_FROM"
        for source in sources:
            if is_keep:
                kept.add(source)
            for target in targets:
                if _token(target) == KEEP_DISPOSITION:
                    continue
                if target not in question_ids:
                    errors.append(f"Source idea {source} maps to phantom question_id {target}.")
                else:
                    link(source, target, is_split)

    if not source_ids:
        if has_non_memory_question:
            errors.append("No source idea was parsed, but candidate questions exist without a frozen proposal source.")
        if expected_frozen_proposals > 0:
            errors.append(f"No source idea was parsed from {expected_frozen_proposals} expected frozen proposal(s).")

    unknown = [s for s in referenced if s not in known_sources]
    unknown += [s for s in split_parents if s not in known_sources and s not in question_ids and s not in unknown]
    for source in unknown:
        errors.append(f"Invented/unknown source idea '{source}' not present in parsed frozen proposals.")

    for source in source_ids:
        targets_for_source = links.get(source, {})
        if not targets_for_source and source not in kept:
            errors.append(f"Source idea {source} is unmapped (dropped without {KEEP_DISPOSITION}).")
        undeclared = [t for t, is_split in targets_for_source.items() if not is_split]
        if len(undeclared) > 1:
            errors.append(
                f"Source idea {source} maps to several questions without SPLIT_FROM: {', '.join(sorted(undeclared))}."
            )

    ok = not errors
    if not ok and raise_on_error:
        raise ConservationError("; ".join(errors))
    return ok, errors


check_conservation = check_idea_conservation


# --- 4. Merge compatibility ---


def _idea_family(rec: Mapping[str, Any]) -> str:
    value = _first(rec, "family", "model_family", "proposal_agent", "source_proposal", "agent")
    if value is None:
        source = str(_first(rec, "source_idea_id", "id") or "")
        value = source.split(":", 1)[0] if ":" in source else ""
    family = _norm_text(value)
    return "" if family in {"unknown", "unverified"} else family


def verify_estimand_merge_compatibility(
    idea_a: Mapping[str, Any], idea_b: Mapping[str, Any]
) -> tuple[bool, dict[str, Any]]:
    """Allow a merge only when unit, estimand, and prediction wedge all match (D28)."""
    recs = (_record(idea_a), _record(idea_b))

    def matches(normalise: Any, *names: str) -> bool:
        left, right = (normalise(_first(rec, *names)) for rec in recs)
        return bool(left) and left == right

    checks = {
        "independent_unit": matches(_norm_unit, "independent_unit"),
        "estimand": matches(_norm_text, "estimand"),
        "discriminating_prediction": matches(_norm_text, "discriminating_prediction", "prediction_wedge"),
    }
    compatible = all(checks.values())

    mechanisms: list[dict[str, Any]] = []
    seen: set[str] = set()
    for rec in recs:
        for mechanism in _as_list(rec.get("mechanism")):
            normalised = _norm_text(mechanism)
            if normalised and normalised not in seen:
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


# --- 5. Protected shortlist ---

_NULL_LANE = "INFORMATIVE_NULL"
_CONTESTED_LANE = "CONTESTED_OR_HIGH_RISK_HIGH_REWARD"


def _candidate_sources(rec: Mapping[str, Any]) -> list[str]:
    sources = _id_list(rec.get("proposal_agent"), rec.get("source_proposal"), rec.get("source_proposals"))
    if not sources:
        for source in _id_list(rec.get("source_idea_ids"), rec.get("source_idea_id")):
            if ":" in source:
                sources += [p for p in [source.split(":", 1)[0].strip()] if p and p not in sources]
    return sources


def _candidate_lanes(rec: Mapping[str, Any]) -> set[str]:
    tokens = {
        _token(item)
        for name in ("protected_lanes", "protected_lane", "lanes", "lane", "tags", "status")
        for item in _as_list(rec.get(name))
    }
    tokens |= {
        name.upper() for name in ("informative_null", "contested", "high_risk_high_reward") if rec.get(name) is True
    }
    lanes: set[str] = set()
    if _NULL_LANE in tokens:
        lanes.add(_NULL_LANE)
    if tokens & {"CONTESTED", "HIGH_RISK_HIGH_REWARD"}:
        lanes.add(_CONTESTED_LANE)
    return lanes


def build_protected_shortlist(candidates: Sequence[Mapping[str, Any]], max_questions: int) -> list[dict[str, Any]]:
    """Return every candidate, shortlisted ones first, with fair reserved lanes (D29).

    Missing design fields never disqualify a candidate, so SPARK ideas compete
    equally. When the budget cannot hold every lane, proposal sources come
    first, then the informative-null lane, then the contested/high-risk lane.
    """
    records = [_record(c) for c in candidates]
    sources = [_candidate_sources(rec) for rec in records]
    lanes = [_candidate_lanes(rec) for rec in records]
    eligible = [
        i
        for i, rec in enumerate(records)
        if rec.get("eligible") is not False and _upper(rec.get("verdict")) != CandidateVerdict.STOP.value
    ]
    budget = max(0, int(max_questions))
    reasons: dict[int, list[str]] = {}

    def uncovered_lanes(index: int) -> int:
        covered = {lane for chosen in reasons for lane in lanes[chosen]}
        return len(lanes[index] - covered)

    ordered_sources: list[str] = []
    for i in eligible:
        ordered_sources += [s for s in sources[i] if s not in ordered_sources]
    for source in ordered_sources:
        if len(reasons) >= budget:
            break
        if any(source in sources[i] for i in reasons):
            continue
        pool = [i for i in eligible if i not in reasons and source in sources[i]]
        if pool:
            pick = min(pool, key=lambda i: (-uncovered_lanes(i), i))
            reasons[pick] = ["PROPOSAL_SOURCE"]
    for lane in (_NULL_LANE, _CONTESTED_LANE):
        if len(reasons) >= budget or any(lane in lanes[i] for i in reasons):
            continue
        pool = [i for i in eligible if i not in reasons and lane in lanes[i]]
        if pool:
            reasons[pool[0]] = []
    for i in eligible:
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


# --- 6. Stance-shift gate ---


def _logical_defect_is_named(defect: Any) -> bool:
    if isinstance(defect, Mapping):
        rec = _record(defect)
        if "contradicted_premise" in rec:
            return not _is_placeholder(rec["contradicted_premise"])
        return any(not _is_placeholder(rec.get(k)) for k in ("premise", "defect", "description", "explanation"))
    return isinstance(defect, str) and not _is_placeholder(defect)


def validate_stance_shift(
    stored_position_before: str,
    position_after: str,
    *,
    cited_evidence_ids: Sequence[str] = (),
    evidence_ledger: Sequence[Mapping[str, Any]] = (),
    last_seen_revision: int = 0,
    logical_defect: Mapping[str, Any] | str | None = None,
    question_id: str | None = None,
) -> dict[str, Any]:
    """Accept a changed stance only with new evidence or a named logical defect (D33)."""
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


# --- 7. Debate stopping rule ---


def check_debate_early_stop_with_test_step(
    round_number: int,
    new_evidence_ids_in_round: Sequence[str],
    *,
    has_unresolved_dispute: bool,
    test_step_completed: bool = False,
    max_rounds: int = 3,
) -> dict[str, Any]:
    """Stop argument on time, but never skip the discriminating test design (D32)."""
    if round_number < 1:
        raise ValueError("round_number must be >= 1.")
    new_evidence = _id_list(new_evidence_ids_in_round)
    at_cap = round_number >= max_rounds
    stop_argument = at_cap or (round_number >= 2 and not new_evidence)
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


# --- 8. Pilot specification ---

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
_FINE_GRAIN_UNITS = frozenset({"row", "observation", "pixel", "subsample", "record", "measurement"})
_FINE_ALTERNATION = "|".join(sorted(_FINE_GRAIN_UNITS))
# Matches singularised, space-joined words such as "not row" or "rather than individual pixel".
_NEGATED_FINE_UNIT_RE = re.compile(
    r"\b(?:not|no|never|rather than|instead of)"
    r"(?: (?:by|on|at|of|the|a|any|individual|single|raw|permute|permuting|shuffle|shuffling))*"
    rf" (?:{_FINE_ALTERNATION})(?: (?:or|nor) (?:{_FINE_ALTERNATION}))*\b"
)
_PARTITIONS = frozenset({"discovery", "holdout", "independent"})


def _control_unit_is_too_fine(control_unit: Any, study_unit: Any) -> bool:
    """Return True when a fine-grain unit is named outside an explicit negation.

    Mentioning the whole study unit elsewhere in the text does not rescue the
    control, because shuffling rows across a whole table still pseudoreplicates.
    """
    study = _norm_unit(study_unit)
    if not study or _FINE_GRAIN_UNITS.intersection(study.split()):
        return False
    # Clauses are checked separately so that a negation cannot reach past punctuation.
    for clause in re.split(r"[.;:,()\u2013\u2014]", str(_plain(control_unit))):
        remaining = _NEGATED_FINE_UNIT_RE.sub(" ", " ".join(_unit_words(clause)))
        if _FINE_GRAIN_UNITS.intersection(remaining.split()):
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
    """Validate the 11 core and 4 custody fields of a pilot specification (D34)."""
    errors: list[str] = []
    rec = _record(spec)
    for name in PILOT_CORE_FIELDS_11 + PILOT_CUSTODY_FIELDS_4:
        if name not in rec:
            errors.append(f"{name.upper()} is missing.")
        elif name not in {"parent_test_id", "negative_control"} and _is_empty(rec[name]):
            # A root test legitimately has PARENT_TEST_ID = None.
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
            control_rec = _record(control)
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

    partition = _norm_text(rec.get("partition"))
    if partition and partition not in _PARTITIONS:
        errors.append(f"PARTITION '{partition}' is not one of discovery, holdout, independent.")
    elif partition != "discovery" and partition and (phase == 6 or not decision_f_approved):
        errors.append("PARTITION must be 'discovery' in Phase 6 or without an approved Decision F.")
    return not errors, errors


# --- 9. Universal confirmation gate ---

_NON_OUTCOME_LOOK_MARKERS = ("structure_only", "inventory_only", "unexecuted")
_REFUSED_DISPOSITIONS = frozenset({"REJECTED", "DEFERRED"})


def _name_set(rec: Mapping[str, Any], *names: str) -> set[str]:
    return {_norm_text(item) for name in names for item in _as_list(rec.get(name))}


def _may_overlap(left: set[str], right: set[str]) -> bool:
    """Treat an unspecified side as overlapping, because disjointness is unproven."""
    if not left or not right or {"*", "all"} & (left | right):
        return True
    return bool(left & right)


def _all_recorded_equal(expected: str, *values: Any) -> bool:
    recorded = [_token(v) for v in values if not _is_empty(v)]
    return bool(recorded) and all(v == expected for v in recorded)


def _version(value: Any) -> Any:
    number = _as_int(value)
    return number if number is not None else (_norm_text(value) or None)


def _look_revealed_no_outcome(look: Mapping[str, Any]) -> bool:
    """Return True only when a look is known to have shown no outcome value."""
    visible = look["outcomes_visible"] if "outcomes_visible" in look else look.get("result_visible")
    if visible is False:
        # Covers header scans, unexecuted plans, and pre-launch logs of crashed runs.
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
    """Return the script digest registered for this question, or an empty string."""
    # The look ledger derives its holdout state under the name scripts_by_question.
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
    if not _is_empty(opening.get("script_sha256")):
        return _norm_text(opening["script_sha256"])
    # With per-question digests present, the latest one may belong to another question.
    return "" if has_per_question else _norm_text(opening.get("latest_script_sha256"))


def _opening_is_approved(opening: Mapping[str, Any], run: Mapping[str, Any]) -> bool:
    refused = (
        any(opening.get(name) is False for name in ("decision_f_approved", "approved", "unlock_holdout"))
        or _token(opening.get("disposition")) in _REFUSED_DISPOSITIONS
    )
    if refused:
        return False
    if opening.get("decision_f_approved") is True or not _is_placeholder(opening.get("decision_id")):
        return True
    if opening.get("approved") is True and opening.get("unlock_holdout") is True:
        return True
    status = _token(opening.get("status"))
    return run.get("decision_f_approved") is True and status in {
        HoldoutStatus.OPENED.value,
        HoldoutStatus.LOCKED.value,
    }


def may_confirm(
    question: Mapping[str, Any],
    test_run: Mapping[str, Any],
    holdout_opening: Mapping[str, Any] | None = None,
    looks_ledger: Sequence[Mapping[str, Any]] = (),
) -> ConfirmationCheckResult:
    """Decide whether a run may be labelled CONFIRMED_WITHIN_SCOPE (D36, D37).

    The same rules apply to PRE-DATA and POST-DATA questions. Lineage IDs must
    identify the partition actually analysed: any earlier outcome look on the
    same lineage and key variables blocks confirmation, whatever its partition.
    The one exception is a holdout look by another question of the same
    registered family, taken after this question's plan was frozen.
    ``holdout_opening`` may be a direct opening record or the holdout state
    derived from the look ledger.
    """
    q, run = _record(question), _record(test_run)
    failed: list[str] = []

    def check(name: str, passed: bool) -> None:
        if not passed:
            failed.append(name)

    question_id = str(_first(q, "question_id", "id") or _first(run, "question_id") or "").strip()
    partition = _norm_text(run.get("partition"))
    opening = None if holdout_opening is None else _record(holdout_opening)
    plan_revision = _as_int(_first(run, "plan_revision"))
    if plan_revision is None:
        plan_revision = _as_int(_first(q, "plan_revision"))
    run_revision = _as_int(_first(run, "run_revision"))
    run_version = _version(run.get("estimand_version"))
    run_script = _norm_text(run.get("script_sha256"))
    run_test_id = str(_first(run, "test_id") or "")

    check(
        "plan_frozen_before_run",
        plan_revision is not None and run_revision is not None and plan_revision < run_revision,
    )
    check("estimand_unchanged", run_version is not None and run_version == _version(q.get("estimand_version")))
    check("identifiable", _all_recorded_equal("IDENTIFIABLE", q.get("identifiability"), run.get("identifiability")))
    check("unseen_partition", partition in {"holdout", "independent"})
    check(
        "dataset_independent_of_inspiration",
        not run.get("reused_or_not_independent", False)
        and _token(run.get("independence_verdict", "INDEPENDENT")) != "NOT_INDEPENDENT",
    )
    check(
        "nonzero_data_evaluated",
        all(_as_int(run.get(name)) != 0 for name in ("staged_file_count", "data_rows_evaluated")),
    )

    script_matches = False
    visible_results: int | None = None
    family_qids: set[str] = set()
    if opening is not None:
        script_matches = bool(run_script) and _opening_script_sha256(opening, question_id) == run_script
        visible_results = _as_int(opening.get("distinct_visible_results"))
        family_qids = set(_opening_question_ids(opening))
    crash_rerun = partition == "holdout" and script_matches and visible_results == 0

    lineages = _name_set(run, "data_lineage_ids", "data_lineage_id") or _name_set(
        q, "data_lineage_ids", "data_lineage_id"
    )
    variables = _name_set(run, "key_variables") or _name_set(q, "key_variables")
    contaminated = False
    # Question groups whose authorised family looks preceded this run, counted once each.
    sibling_looks: set[frozenset[str]] = set()
    for look in looks_ledger:
        rec = _record(look)
        revision = _as_int(
            _first(rec, "revision", "look_revision", "registered_revision", "state_revision", "ledger_seq")
        )
        if revision is not None and run_revision is not None and revision >= run_revision:
            continue
        if _look_revealed_no_outcome(rec):
            continue
        look_partition = _norm_text(rec.get("partition"))
        on_holdout = partition == "holdout" and look_partition == "holdout"
        # An earlier outcome of this very test counts even if its lineage was named differently.
        look_test_id = str(_first(rec, "test_id", "task_id") or "")
        same_test = bool(run_test_id) and look_test_id == run_test_id and look_partition == partition
        look_qids = frozenset(_id_list(rec.get("question_ids"), rec.get("question_id")))
        # A plan frozen before the sibling's result cannot have been shaped by it.
        authorised_sibling_look = (
            on_holdout
            and not same_test
            and opening is not None
            and question_id in family_qids
            and bool(look_qids)
            and question_id not in look_qids
            and look_qids.issubset(family_qids)
            and plan_revision is not None
            and revision is not None
            and plan_revision < revision
        )
        if authorised_sibling_look:
            sibling_looks.add(look_qids)
            continue
        overlaps = _may_overlap(lineages, _name_set(rec, "data_lineage_ids", "data_lineage_id")) and _may_overlap(
            variables, _name_set(rec, "key_variables", "variables")
        )
        if on_holdout or same_test or overlaps:
            contaminated = True
            break
    check("no_prior_outcome_look", not contaminated)
    check(
        "error_source_independent",
        _all_recorded_equal("PASS", run.get("error_source_check"), q.get("error_source_check")),
    )
    supports = _token(run.get("decision_result")) == "SUPPORTS"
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
            check("decision_f_approved", _opening_is_approved(opening, run))
            check("holdout_question_in_family", bool(question_id) and question_id in family_qids)
            check("holdout_script_matches", script_matches)
            openings = _as_int(opening.get("openings_count", 1))
            check("holdout_opened_once", openings is not None and openings <= 1)
            spent = _token(opening.get("status")) == HoldoutStatus.SPENT.value
            # Spending by siblings alone leaves this question's registered single use intact.
            spent_by_siblings_only = (
                bool(sibling_looks)
                and not contaminated
                and script_matches
                and visible_results is not None
                and visible_results <= len(sibling_looks)
            )
            check("holdout_not_spent", not spent or crash_rerun or spent_by_siblings_only)
            results = _as_int(opening.get("distinct_visible_results", 0))
            check(
                "holdout_single_visible_result",
                results is not None and results - len(sibling_looks) <= 1,
            )

    if not failed:
        label = "CONFIRMED_WITHIN_SCOPE"
    elif partition == "discovery" and supports:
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
        estimand_version=_as_int(run.get("estimand_version")) or 0,
    )


# --- 10. Literature gates ---


def _reading_depth(rec: Mapping[str, Any]) -> str:
    return _upper(rec.get("reading_depth")).replace("_", "-").replace(" ", "-")


def _is_memory_record(rec: Mapping[str, Any]) -> bool:
    return _reading_depth(rec) == "MEMORY" or _upper(rec.get("source")) == "MEMORY"


def validate_novelty_stop_fulltext(
    literature_records: Sequence[Mapping[str, Any]], *, target_estimand: str | None = None
) -> tuple[bool, list[str]]:
    """Permit an 'already solved' STOP only on one verified full-text record (D30)."""
    problems: list[str] = []
    for index, raw in enumerate(literature_records):
        rec = _record(raw)
        issues: list[str] = []
        identifier = _first(rec, "verified_identifier", "doi", "url")
        if _reading_depth(rec) != "FULL-TEXT":
            issues.append("reading_depth is not FULL-TEXT")
        if _is_memory_record(rec):
            issues.append("source is MEMORY")
        if _is_placeholder(identifier):
            issues.append("no verified identifier")
        if rec.get("quote_verified") is not True:
            issues.append("quote_verified is not True")
        if _is_placeholder(_first(rec, "verified_quote", "verbatim_passage")):
            issues.append("no verified quote")
        if rec.get("estimand_matches") is False:
            issues.append("estimand does not match")
        elif target_estimand and rec.get("estimand_matches") is not True and not _is_empty(rec.get("estimand")):
            if _norm_text(rec["estimand"]) != _norm_text(target_estimand):
                issues.append("recorded estimand differs from the target estimand")
        if rec.get("scope_matches") is False:
            issues.append("scope does not match")
        if not issues:
            return True, []
        problems.append(f"Record {index + 1} ({identifier or 'no identifier'}): {'; '.join(issues)}.")
    if not problems:
        problems.append("No literature record was supplied.")
    return False, problems


def filter_bib_eligible_references(literature_records: Sequence[Mapping[str, Any]]) -> list[dict[str, Any]]:
    """Return copies of the records that may enter REFERENCES.bib."""
    return [_as_mapping(raw) for raw in literature_records if not _is_memory_record(_record(raw))]


# --- 11. Fatal falsification threshold ---

_OUTCOME_KEYS = ("outcome", "status", "result", "verdict", "severity")
_OUTCOME_ALIASES = {
    "FATAL": FalsificationCheckOutcome.FAIL_FATAL,
    "FAIL": FalsificationCheckOutcome.FAIL_FATAL,
    "MINOR": FalsificationCheckOutcome.MINOR_LIMITATION,
    "UNKNOWN": FalsificationCheckOutcome.CANNOT_DETERMINE,
    "N/A": FalsificationCheckOutcome.NOT_APPLICABLE,
}


def _fatal_proof_basis(rec: Mapping[str, Any]) -> str | None:
    if not _is_placeholder(rec.get("reproducible_calculation")):
        return "reproducible_calculation"
    if not _is_placeholder(rec.get("mathematical_or_design_contradiction")):
        return "mathematical_or_design_contradiction"
    sources = [rec]
    for name in ("citation", "fulltext_citation", "full_text_citation", "verified_citation"):
        sources += [_record(item) for item in _as_list(rec.get(name)) if isinstance(item, Mapping)]
    for source in sources:
        if (
            _reading_depth(source) == "FULL-TEXT"
            and source.get("quote_verified") is True
            and not _is_memory_record(source)
        ):
            return "verified_full_text_citation"
    return None


def classify_fatal_falsification(finding: Mapping[str, Any]) -> dict[str, Any]:
    """Normalise a Phase 7 finding; unproven fatal claims become contested (D39)."""
    result = _record(finding)
    used_key = next((k for k in _OUTCOME_KEYS if not _is_empty(result.get(k))), "outcome")
    claimed = _token(result.get(used_key))
    try:
        outcome = _OUTCOME_ALIASES.get(claimed) or FalsificationCheckOutcome(claimed)
    except ValueError:
        outcome = FalsificationCheckOutcome.CANNOT_DETERMINE

    proof = _fatal_proof_basis(result)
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
        downgraded=downgraded,
        proof_basis=proof,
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
    """Apply the four non-compensable gates; only explicit PASS permits GO (D40, INV-03).

    A failed G3 or G4 recommends STOP. REFRAME is reserved for G1 or G2
    failures, where the construct can be re-attributed under an identifiable
    design.
    """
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


# --- 14. Cross-skill handoff ---

_BANNED_HANDOFF_KEYS = frozenset({"score", "total_score", "acceptance_probability", "target_journal"})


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


def validate_handoff_hop(
    handoff_payload: Mapping[str, Any],
    previous_handoff: Mapping[str, Any] | None = None,
    *,
    require_human_authorized: bool = True,
    raise_on_error: bool = False,
) -> tuple[bool, list[str]]:
    """Validate hop limits, authorisation, and hop-counter honesty (D44)."""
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
        previous_hop = _as_int(previous.get("hop"))
        if signature[0] and signature == _handoff_signature(previous) and previous_hop is not None:
            if hop is None or hop != previous_hop + 1:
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
